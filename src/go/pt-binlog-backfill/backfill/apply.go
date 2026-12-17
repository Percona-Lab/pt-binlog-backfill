// This program is copyright 2026 Percona LLC and/or its affiliates.
//
// THIS PROGRAM IS PROVIDED "AS IS" AND WITHOUT ANY EXPRESS OR IMPLIED
// WARRANTIES, INCLUDING, WITHOUT LIMITATION, THE IMPLIED WARRANTIES OF
// MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE.
//
// This program is free software; you can redistribute it and/or modify it under
// the terms of the GNU General Public License as published by the Free Software
// Foundation, version 2.
//
// You should have received a copy of the GNU General Public License, version 2
// along with this program; if not, see <https://www.gnu.org/licenses/>.

package backfill

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// StateFile in the log directory records what apply has applied.
const StateFile = "apply_state.json"

// Target is the server apply, verify, conflicts and to-sql work on.
type Target struct {
	DB    *sql.DB
	Label string
}

// ApplyUnit says what apply counts as one unit: a BINLOG row block or a plain INSERT/UPDATE/DELETE statement. It
// gives the unit's tables, isFDE for a format description block, or ok=false for anything else.
func ApplyUnit(st *Statement) (tables []string, isFDE, ok bool, err error) {
	switch st.Kind {
	case KindBlock:
		if st.Info == nil {
			if st.Info, err = ParseBlock(st.Lines, false); err != nil {
				return nil, false, false, err
			}
		}
		if st.Info.FDE {
			return nil, true, true, nil
		}
		return st.Info.Tables, false, true, nil
	case KindOther:
		if _, table, isDML := StatementDML(strings.Join(st.Lines, "\n"), ""); isDML {
			return []string{table}, false, true, nil
		}
	}
	return nil, false, false, nil
}

// FileIndex is the units of a SQL file: their lines and tables.
type FileIndex struct {
	Path            string
	Starts, Ends    []int
	Keys            []string // tables of each unit, joined with +
	ServerIDs       map[uint32]bool
	PerKey          *Counter
	Columns         map[string][]byte // db.table -> column types from the table map events
	BinlogBlocks    int
	HeaderLogBinOff bool
}

// NewFileIndex reads a SQL file.
func NewFileIndex(path string) (*FileIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	ix := &FileIndex{Path: path, ServerIDs: map[uint32]bool{}, PerKey: NewCounter(), Columns: map[string][]byte{}}
	err = ReadStatements(f, func(st *Statement) error {
		if st.Kind == KindHeader {
			for _, l := range st.Lines {
				ix.HeaderLogBinOff = ix.HeaderLogBinOff || strings.Contains(l, "SQL_LOG_BIN=0")
			}
		}
		tables, isFDE, ok, err := ApplyUnit(st)
		if err != nil {
			return fmt.Errorf("%s line %d: %w", path, st.Start, err)
		}
		if !ok {
			return nil
		}
		if isFDE {
			ix.ServerIDs[st.Info.ServerID] = true
			return nil
		}
		if st.Kind == KindBlock {
			ix.BinlogBlocks++
			for t, types := range st.Info.Columns {
				if _, seen := ix.Columns[t]; !seen {
					ix.Columns[t] = types
				}
			}
		}
		key := strings.Join(tables, "+")
		if key == "" {
			key = "unknown.unknown"
		}
		ix.Starts = append(ix.Starts, st.Start)
		ix.Ends = append(ix.Ends, st.End)
		ix.Keys = append(ix.Keys, key)
		ix.PerKey.Add(key, 1)
		return nil
	})
	return ix, err
}

// Len is the number of units.
func (ix *FileIndex) Len() int { return len(ix.Starts) }

// unitWord names the units of the file.
func (ix *FileIndex) unitWord() string {
	switch ix.BinlogBlocks {
	case ix.Len():
		return "row blocks"
	case 0:
		return "statements"
	}
	return "row blocks and statements"
}

func queryRow(ctx context.Context, db *sql.DB, query string) ([]string, error) {
	rows, err := queryRows(ctx, db, query)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("no row from %s", query)
	}
	return rows[0], nil
}

// queryRows runs a query and gives every value as a string ("NULL" for NULL).
func queryRows(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, query string, args ...any) ([][]string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]string
	for rows.Next() {
		vals := make([]sql.RawBytes, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := make([]string, len(cols))
		for i, v := range vals {
			if v == nil {
				row[i] = "NULL"
			} else {
				row[i] = string(v)
			}
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// namedRows is queryRows with the column names.
func namedRows(ctx context.Context, db *sql.DB, query string) ([]map[string]string, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []map[string]string
	for rows.Next() {
		vals := make([]sql.RawBytes, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		m := map[string]string{}
		for i, c := range cols {
			if vals[i] == nil {
				m[c] = "NULL"
			} else {
				m[c] = string(vals[i])
			}
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func hexLiteral(s string) string { return fmt.Sprintf("X'%x'", s) }

// SchemaProblems compares the column count and types of the binlog's table map events with the target's tables.
func SchemaProblems(ctx context.Context, db *sql.DB, columns map[string][]byte) ([]string, error) {
	var where []string
	for _, t := range sortedKeys(columns) {
		d, n, _ := strings.Cut(t, ".")
		where = append(where, fmt.Sprintf("(TABLE_SCHEMA = %s AND TABLE_NAME = %s)", hexLiteral(d), hexLiteral(n)))
	}
	rows, err := queryRows(ctx, db, "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS "+
		"WHERE "+strings.Join(where, " OR ")+" ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION")
	if err != nil {
		return nil, err
	}
	target := map[string][][2]string{}
	for _, r := range rows {
		k := strings.ToLower(r[0] + "." + r[1])
		target[k] = append(target[k], [2]string{r[2], strings.ToLower(r[3])})
	}
	var problems []string
	for _, t := range sortedKeys(columns) {
		types := columns[t]
		have := target[strings.ToLower(t)]
		switch {
		case len(have) == 0:
			problems = append(problems, t+": not on the target")
		case len(have) != len(types):
			problems = append(problems, fmt.Sprintf("%s: the binlog has %d columns, the target %d", t, len(types), len(have)))
		default:
			for i, code := range types {
				allowed, known := TypeMatches[code]
				if known && !allowed[have[i][1]] {
					problems = append(problems, fmt.Sprintf("%s: column %d (%s) is %s on the target, %s in the binlog",
						t, i+1, have[i][0], strings.ToUpper(have[i][1]), BinlogTypeNames[code]))
				}
			}
		}
	}
	return problems, nil
}

// Preflight runs read-only checks of the target. It gives ok=false when the file must not be applied.
func Preflight(ctx context.Context, t Target, ix *FileIndex, idempotent bool, schemaCheck string) (bool, []string) {
	row, err := queryRow(ctx, t.DB, "SELECT @@hostname, @@port, @@server_id, @@server_uuid, @@version, @@read_only, "+
		"@@super_read_only, @@log_bin, CURRENT_USER()")
	if err != nil {
		return false, []string{"cannot connect to the target: " + err.Error()}
	}
	grantRows, err := queryRows(ctx, t.DB, "SHOW GRANTS")
	if err != nil {
		return false, []string{"SHOW GRANTS failed: " + err.Error()}
	}
	var grantText []string
	for _, g := range grantRows {
		grantText = append(grantText, g[0])
	}
	grants := strings.ToUpper(strings.Join(grantText, " "))
	has := func(privs ...string) bool {
		for _, p := range privs {
			if strings.Contains(grants, p) {
				return true
			}
		}
		return false
	}
	host, port, serverID, uuid, version, ro, sro, logBin, user := row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8]
	ok := true
	lines := []string{
		fmt.Sprintf("target: %s:%s  version %s  server_id %s  server_uuid %s", host, port, version, serverID, uuid),
		fmt.Sprintf("user: %s  read_only=%s super_read_only=%s log_bin=%s", user, ro, sro, logBin),
	}
	if ro == "1" || sro == "1" {
		ok = false
		lines = append(lines, "STOP: the target is read-only")
	}
	if id, err := strconv.ParseUint(serverID, 10, 32); err == nil && ix.ServerIDs[uint32(id)] {
		ok = false
		lines = append(lines, fmt.Sprintf("STOP: the target's server_id %s is the server_id that wrote these binlogs: "+
			"this looks like the source server", serverID))
	}
	if ix.BinlogBlocks > 0 && !has("ALL PRIVILEGES", "SUPER", "REPLICATION_APPLIER", "BINLOG_ADMIN") {
		lines = append(lines, "WARNING: the user has no REPLICATION_APPLIER (or SUPER, BINLOG_ADMIN): BINLOG statements "+
			"fail with error 1227. Grant it: GRANT REPLICATION_APPLIER ON *.* TO `user`@`host`;")
	}
	if idempotent && !has("ALL PRIVILEGES", "SUPER", "SESSION_VARIABLES_ADMIN", "SYSTEM_VARIABLES_ADMIN") {
		lines = append(lines, "WARNING: --idempotent sets rbr_exec_mode: the user may need SESSION_VARIABLES_ADMIN")
	}
	if len(ix.Columns) > 0 && schemaCheck != "off" {
		problems, err := SchemaProblems(ctx, t.DB, ix.Columns)
		if err != nil {
			problems = []string{"cannot read information_schema: " + err.Error()}
		}
		for _, p := range problems {
			if schemaCheck == "stop" {
				lines = append(lines, "STOP: "+p)
			} else {
				lines = append(lines, "WARNING: "+p)
			}
		}
		switch {
		case len(problems) > 0 && schemaCheck == "stop":
			ok = false
			lines = append(lines, "      the target's tables must have the binlog's columns, in the same order "+
				"(or --schema-check warn)")
		case len(problems) == 0:
			lines = append(lines, fmt.Sprintf("schema: the %d tables have the binlog's column count and types", len(ix.Columns)))
		}
	}
	if ix.HeaderLogBinOff {
		lines = append(lines, "note: the file turns the target's binary logging off (SQL_LOG_BIN=0): its replicas get nothing")
	} else if logBin == "1" {
		lines = append(lines, "note: the changes go to the target's binary log too (its replicas get them)")
	}
	return ok, lines
}

// Failure is a unit that failed.
type Failure struct {
	Code    uint16
	Line    int
	Message string
}

// WriteFailed writes OUTDIR/<db.table>.failed.sql with the failed units, each in its own transaction, after the
// header, format description and session state they need. It gives the files and their unit counts per key.
func WriteFailed(path string, ix *FileIndex, failed map[int]Failure, outdir string) (map[string]string, map[string]int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	writers := map[string]*SQLWriter{}
	var order []string
	var header, trailer []string
	var fde *Statement
	state := NewState()
	unit := -1
	err = ReadStatements(f, func(st *Statement) error {
		switch st.Kind {
		case KindHeader:
			header = st.Lines
			return nil
		case KindTrailer:
			trailer = st.Lines
			return nil
		case KindPersistent:
			state.Set(st)
			return nil
		}
		_, isFDE, ok, err := ApplyUnit(st)
		if err != nil || !ok {
			return err
		}
		if isFDE {
			fde = st
			return nil
		}
		unit++
		fail, isFailed := failed[unit]
		if !isFailed {
			return nil
		}
		key := ix.Keys[unit]
		w, seen := writers[key]
		if !seen {
			keep := "on"
			for _, l := range header {
				if strings.Contains(l, "SQL_LOG_BIN=0") {
					keep = "off"
				}
			}
			w = NewSQLWriter(filepath.Join(outdir, SafeName(key)+".failed.sql"), header, keep)
			writers[key] = w
			order = append(order, key)
		}
		w.Sync(fde, state)
		w.Write(fmt.Sprintf("# ERROR %d at line %d of %s: %s\n", fail.Code, fail.Line, filepath.Base(path), fail.Message))
		w.Write("BEGIN\n/*!*/;\n" + st.Text(true) + "COMMIT/*!*/;\n")
		w.Blocks++
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	files, counts := map[string]string{}, map[string]int{}
	for _, key := range order {
		if err := writers[key].Close(trailer); err != nil {
			return nil, nil, err
		}
		files[key], counts[key] = writers[key].Path, writers[key].Blocks
	}
	return files, counts, nil
}

// FileState is what the state file says about one file.
type FileState struct {
	Path     string `json:"path"`
	Size     int64  `json:"size"`
	MtimeNs  int64  `json:"mtime_ns"`
	Status   string `json:"status"` // done or partial
	DoneLine int    `json:"done_line"`
	Runs     int    `json:"runs"`
	Updated  string `json:"updated"`
}

// LoadState reads the state file of a log directory.
func LoadState(logDir string) (map[string]*FileState, error) {
	data, err := os.ReadFile(filepath.Join(logDir, StateFile))
	if errors.Is(err, os.ErrNotExist) {
		return map[string]*FileState{}, nil
	}
	if err != nil {
		return nil, err
	}
	state := map[string]*FileState{}
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("%s: %w", StateFile, err)
	}
	return state, nil
}

// SaveState writes the state file (atomically).
func SaveState(logDir string, state map[string]*FileState) error {
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(state, "", " ")
	if err != nil {
		return err
	}
	path := filepath.Join(logDir, StateFile)
	if err := os.WriteFile(path+".tmp", data, 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func fileID(path string) (int64, int64, error) {
	st, err := os.Stat(path)
	if err != nil {
		return 0, 0, err
	}
	return st.Size(), st.ModTime().UnixNano(), nil
}

// ThrottleOptions slow down or pause apply between transactions.
type ThrottleOptions struct {
	Sleep             time.Duration
	SleepEvery        int
	MaxLag            int // seconds; -1: not watched
	Replicas          []Target
	MaxThreadsRunning int
	CheckInterval     time.Duration
}

// Throttle pauses between transactions.
type Throttle struct {
	o         ThrottleOptions
	target    *sql.DB
	commits   int
	lastCheck time.Time
	env       Env
}

// Active says whether there is anything to do.
func (t *Throttle) Active() bool {
	return t.o.Sleep > 0 || t.o.MaxLag >= 0 || t.o.MaxThreadsRunning > 0
}

// Describe says what the throttle does.
func (t *Throttle) Describe() string {
	var parts []string
	if t.o.Sleep > 0 {
		parts = append(parts, fmt.Sprintf("sleep %s every %d transaction(s)", t.o.Sleep, t.o.SleepEvery))
	}
	if t.o.MaxLag >= 0 {
		var names []string
		for _, r := range t.o.Replicas {
			names = append(names, r.Label)
		}
		parts = append(parts, fmt.Sprintf("pause while a replica lags more than %ds (%s)", t.o.MaxLag, strings.Join(names, ", ")))
	}
	if t.o.MaxThreadsRunning > 0 {
		parts = append(parts, fmt.Sprintf("pause while the target has more than %d Threads_running", t.o.MaxThreadsRunning))
	}
	return strings.Join(parts, "; ")
}

// Reasons says why to wait now (empty: go on).
func (t *Throttle) Reasons(ctx context.Context) ([]string, error) {
	var found []string
	if t.o.MaxThreadsRunning > 0 {
		row, err := queryRow(ctx, t.target, "SHOW GLOBAL STATUS LIKE 'Threads_running'")
		if err != nil {
			return nil, err
		}
		n, _ := strconv.Atoi(row[1])
		if n > t.o.MaxThreadsRunning {
			found = append(found, fmt.Sprintf("Threads_running %d > %d", n, t.o.MaxThreadsRunning))
		}
	}
	if t.o.MaxLag >= 0 {
		for _, r := range t.o.Replicas {
			lag, running, err := ReplicaLag(ctx, r.DB)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", r.Label, err)
			}
			if !running {
				found = append(found, r.Label+": replication is not running")
			} else if lag > t.o.MaxLag {
				found = append(found, fmt.Sprintf("%s: %ds behind", r.Label, lag))
			}
		}
	}
	return found, nil
}

// ReplicaLag gives the seconds behind the source (the largest of all channels); running=false when replication is
// not running.
func ReplicaLag(ctx context.Context, db *sql.DB) (int, bool, error) {
	for _, q := range [][2]string{{"SHOW REPLICA STATUS", "Seconds_Behind_Source"}, {"SHOW SLAVE STATUS", "Seconds_Behind_Master"}} {
		rows, err := namedRows(ctx, db, q[0])
		if err != nil {
			continue
		}
		if len(rows) == 0 {
			return 0, false, errors.New("not a replica (no replication status)")
		}
		lag := 0
		for _, r := range rows {
			v, present := r[q[1]]
			if !present {
				break
			}
			if v == "NULL" || v == "" {
				return 0, false, nil
			}
			n, _ := strconv.Atoi(v)
			if n > lag {
				lag = n
			}
		}
		if _, present := rows[0][q[1]]; present {
			return lag, true, nil
		}
	}
	return 0, false, errors.New("cannot read the replication status")
}

// atCommit sleeps and waits as the options say.
func (t *Throttle) atCommit(ctx context.Context, stop func() bool) {
	t.commits++
	if t.o.Sleep > 0 && t.commits%max(t.o.SleepEvery, 1) == 0 {
		time.Sleep(t.o.Sleep)
	}
	if (t.o.MaxLag < 0 && t.o.MaxThreadsRunning <= 0) || time.Since(t.lastCheck) < t.o.CheckInterval {
		return
	}
	started := time.Now()
	var said time.Time
	for !stop() {
		why, err := t.Reasons(ctx)
		if err != nil {
			why = []string{"cannot check: " + err.Error()}
		}
		if len(why) == 0 {
			break
		}
		if time.Since(said) >= 30*time.Second {
			t.env.note("  paused: %s", strings.Join(why, "; "))
			said = time.Now()
		}
		time.Sleep(t.o.CheckInterval)
	}
	if waited := time.Since(started); waited >= t.o.CheckInterval {
		t.env.note("  resumed after %.0fs", waited.Seconds())
	}
	t.lastCheck = time.Now()
}

// ApplyOptions are the options of the apply command.
type ApplyOptions struct {
	Files                            []string
	Execute, StopOnError, Idempotent bool
	IncludeFailed, Resume, Restart   bool
	LogDir, SchemaCheck              string
	Throttle                         ThrottleOptions
	Stop                             func() bool // true after the first Ctrl-C
}

// connection errors: the statements after them did not run
var lostCodes = map[uint16]bool{1053: true, 1927: true, 2006: true, 2013: true}

// header statements: everything before DELIMITER /*!*/; ends with ;
func headerStatements(lines []string) []string {
	var out []string
	var cur []string
	for _, l := range lines {
		t := strings.TrimSpace(l)
		if len(cur) == 0 && (t == "" || strings.HasPrefix(t, "#") || strings.HasPrefix(t, "-- ") || t == "--" ||
			strings.HasPrefix(strings.ToUpper(t), "DELIMITER ")) {
			continue
		}
		cur = append(cur, l)
		if strings.HasSuffix(t, ";") {
			s := strings.TrimSuffix(strings.TrimSpace(strings.Join(cur, "\n")), ";")
			out = append(out, s)
			cur = nil
		}
	}
	return out
}

var reCharsetCommand = regexp.MustCompile(`^/\*!\\C\s+(\w+)\s*\*/`)

// sqlOf gives the text to send for a statement of the file (without its delimiter and comments).
func sqlOf(st *Statement) string {
	text := strings.TrimSpace(strings.Join(st.Lines, "\n"))
	text = strings.TrimSpace(strings.TrimSuffix(text, EndMark))
	if m := reCharsetCommand.FindStringSubmatch(text); m != nil { // the mysql client's \C command
		return "SET NAMES " + m[1]
	}
	return text
}

type runResult struct {
	failed      map[int]Failure
	outside     []string
	codes       map[string]int // key + " " + code -> count
	doneLine    int
	firstNotRun int // index of the first unit that did not run (Len when all ran)
	interrupted bool
	lost        string
	stoppedErr  bool
}

func mysqlErr(err error) (*mysql.MySQLError, bool) {
	var me *mysql.MySQLError
	ok := errors.As(err, &me)
	return me, ok
}

// runFile sends the statements of a file over one session, from the transaction after resumeFrom.
func runFile(ctx context.Context, env Env, t Target, path string, ix *FileIndex, o ApplyOptions, resumeFrom int,
	throttle *Throttle) (*runResult, error) {
	res := &runResult{failed: map[int]Failure{}, codes: map[string]int{}, doneLine: resumeFrom, firstNotRun: ix.Len()}
	conn, err := t.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	exec := func(q string) error {
		_, err := conn.ExecContext(ctx, q)
		return err
	}
	if o.Idempotent {
		if err := exec("SET SESSION rbr_exec_mode = IDEMPOTENT"); err != nil {
			return nil, fmt.Errorf("SET rbr_exec_mode: %w", err)
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var header []string
	var fde *Statement
	state := NewState()
	started := resumeFrom == 0
	unit := -1
	inTxn := false
	lastProgress := time.Now()
	errStop := errors.New("stop")
	name := filepath.Base(path)

	// what to do after an error that is not a failure of one unit
	handle := func(st *Statement, q string, err error, isUnit bool) error {
		me, isMySQL := mysqlErr(err)
		if !isMySQL || lostCodes[me.Number] {
			res.lost = err.Error()
			return errStop
		}
		if isUnit {
			res.failed[unit] = Failure{Code: me.Number, Line: st.Start, Message: me.Message}
			res.codes[ix.Keys[unit]+" "+strconv.Itoa(int(me.Number))]++
		} else {
			first := q
			if len(first) > 80 {
				first = first[:80] + "..."
			}
			res.outside = append(res.outside, fmt.Sprintf("ERROR %d at line %d: %s  (%s)", me.Number, st.Start,
				me.Message, strings.ReplaceAll(first, "\n", " ")))
		}
		if o.StopOnError {
			res.stoppedErr = true
			return errStop
		}
		return nil
	}

	err = ReadStatements(f, func(st *Statement) error {
		if st.Kind == KindHeader {
			header = st.Lines
			if started {
				for _, q := range headerStatements(header) {
					if err := exec(q); err != nil {
						if herr := handle(st, q, err, false); herr != nil {
							return herr
						}
					}
				}
			}
			return nil
		}
		if st.Kind == KindTrailer {
			if started {
				for _, q := range headerStatements(st.Lines) {
					_ = exec(q) // restores session settings: the session ends anyway
				}
			}
			return nil
		}
		tables, isFDE, isUnit, err := ApplyUnit(st)
		if err != nil {
			return err
		}
		_ = tables
		if isUnit && !isFDE {
			unit++
		}
		if !started {
			// skip what was applied, but keep what the rest needs
			if st.Start <= resumeFrom {
				if isFDE {
					fde = st
				} else if st.Kind == KindPersistent {
					state.Set(st)
				}
				return nil
			}
			started = true
			for _, q := range headerStatements(header) {
				if err := exec(q); err != nil {
					if herr := handle(st, q, err, false); herr != nil {
						return herr
					}
				}
			}
			if fde != nil && !isFDE {
				if err := exec(sqlOf(fde)); err != nil {
					if herr := handle(fde, "BINLOG (format description)", err, false); herr != nil {
						return herr
					}
				}
			}
			var serr error
			state.Each(func(p *Statement) {
				if serr == nil {
					if err := exec(sqlOf(p)); err != nil {
						serr = handle(p, sqlOf(p), err, false)
					}
				}
			})
			if serr != nil {
				return serr
			}
		}
		if o.Stop != nil && o.Stop() {
			res.interrupted = true
			return errStop
		}
		if isUnit && !isFDE && !inTxn {
			// a unit outside a transaction counts as done when it ran
			defer func() {
				if !inTxn && res.lost == "" && !res.interrupted {
					res.doneLine = st.End
				}
			}()
		}
		q := sqlOf(st)
		switch st.Kind {
		case KindBegin:
			inTxn = true
		case KindCommit:
			if err := exec(q); err != nil {
				if herr := handle(st, q, err, false); herr != nil {
					return herr
				}
			} else {
				res.doneLine = st.End
			}
			inTxn = false
			if throttle != nil {
				throttle.atCommit(ctx, func() bool { return o.Stop != nil && o.Stop() })
			}
			if time.Since(lastProgress) >= 30*time.Second {
				env.note("  %s: %d of %d units sent", name, unit+1, ix.Len())
				lastProgress = time.Now()
			}
			return nil
		}
		if err := exec(q); err != nil {
			return handle(st, q, err, isUnit && !isFDE)
		}
		return nil
	})
	if errors.Is(err, errStop) {
		err = nil
		if inTxn && res.lost == "" {
			_ = exec("ROLLBACK") // what did not commit runs again on resume
		}
	}
	if err != nil {
		return nil, err
	}
	finished := !res.interrupted && res.lost == "" && !res.stoppedErr
	if !finished {
		res.firstNotRun = sort.Search(ix.Len(), func(i int) bool { return ix.Ends[i] > res.doneLine })
		for u := range res.failed {
			if u >= res.firstNotRun { // its transaction did not commit: it runs again on resume
				code := strconv.Itoa(int(res.failed[u].Code))
				res.codes[ix.Keys[u]+" "+code]--
				delete(res.failed, u)
			}
		}
	}
	return res, nil
}

// applyOne applies one file, or with entry (its saved state) the rest of it.
func applyOne(ctx context.Context, env Env, t Target, path, outdir string, o ApplyOptions, entry *FileState,
	throttle *Throttle) (report []string, ok bool, stats map[string]int, newEntry *FileState, err error) {
	stamp := func() string { return time.Now().UTC().Format("2006-01-02 15:04:05") + " UTC" }
	name := filepath.Base(path)
	resumeFrom, runNo := 0, 1
	if entry != nil {
		resumeFrom, runNo = entry.DoneLine, entry.Runs+1
		outdir = filepath.Join(outdir, fmt.Sprintf("resume-%d", runNo))
	}
	ix, err := NewFileIndex(path)
	if err != nil {
		return nil, false, nil, nil, err
	}
	skipped := sort.Search(ix.Len(), func(i int) bool { return ix.Ends[i] > resumeFrom })
	if resumeFrom == 0 {
		skipped = 0
	}
	word := ix.unitWord()
	title := fmt.Sprintf("== %s: %d %s", name, ix.Len(), word)
	if resumeFrom > 0 {
		title = fmt.Sprintf("== %s: %d %s left after line %d (resume run %d; the earlier lines were applied)",
			name, ix.Len()-skipped, word, resumeFrom, runNo)
	}
	report = []string{title}
	left := NewCounter() // units per table still to run
	for u := skipped; u < ix.Len(); u++ {
		left.Add(ix.Keys[u], 1)
	}
	for _, k := range left.Sorted() {
		report = append(report, fmt.Sprintf("   %8d  %s", left.Get(k), k))
	}
	ok, checks := Preflight(ctx, t, ix, o.Idempotent, o.SchemaCheck)
	for _, c := range checks {
		report = append(report, "   "+c)
	}
	if !o.Execute {
		what := path
		if resumeFrom > 0 {
			what = fmt.Sprintf("the rest of %s, from line %d", path, resumeFrom+1)
		}
		report = append(report, fmt.Sprintf("   DRY RUN: nothing was run. Would run %s over one session to %s", what, t.Label))
		return report, ok, nil, nil, nil
	}
	if !ok {
		report = append(report, "   not applied: fix the STOP items above")
		return report, false, nil, nil, nil
	}
	env.printf("%s\n", strings.Join(report, "\n"))
	report = nil
	if err := os.MkdirAll(outdir, 0o755); err != nil {
		return nil, false, nil, nil, err
	}
	start := stamp()
	env.note("  %s: START %s", name, start)
	t0 := time.Now()
	res, err := runFile(ctx, env, t, path, ix, o, resumeFrom, throttle)
	if err != nil {
		return nil, false, nil, nil, err
	}
	end := stamp()
	finished := !res.interrupted && res.lost == "" && !res.stoppedErr
	files, counts := map[string]string{}, map[string]int{}
	if len(res.failed) > 0 {
		if files, counts, err = WriteFailed(path, ix, res.failed, outdir); err != nil {
			return nil, false, nil, nil, err
		}
	}
	perFailed, perNotRun, perSkipped := NewCounter(), NewCounter(), NewCounter()
	for u := range res.failed {
		perFailed.Add(ix.Keys[u], 1)
	}
	for u := 0; u < ix.Len(); u++ {
		if u < skipped {
			perSkipped.Add(ix.Keys[u], 1)
		} else if !finished && u >= res.firstNotRun {
			perNotRun.Add(ix.Keys[u], 1)
		}
	}
	report = append(report, fmt.Sprintf("   START %s  END %s  (%.0fs)", start, end, time.Since(t0).Seconds()))
	report = append(report, fmt.Sprintf("   %-55s %10s %8s %8s %8s  ERRORS", "TABLE", strings.ToUpper(strings.Fields(word)[0]),
		"FAILED", "NOT RUN", "OK"))
	total, totalFailed, totalNotRun := 0, 0, 0
	for _, k := range ix.PerKey.Sorted() {
		n := ix.PerKey.Get(k) - perSkipped.Get(k)
		var errs []string
		for _, ck := range sortedKeys(res.codes) {
			key, code, _ := strings.Cut(ck, " ")
			if key == k && res.codes[ck] > 0 {
				errs = append(errs, fmt.Sprintf("%s x%d", code, res.codes[ck]))
			}
		}
		okN := n - perFailed.Get(k) - perNotRun.Get(k)
		report = append(report, fmt.Sprintf("   %-55s %10d %8d %8d %8d  %s", k, n, perFailed.Get(k), perNotRun.Get(k), okN,
			strings.Join(errs, ", ")))
		total, totalFailed, totalNotRun = total+n, totalFailed+perFailed.Get(k), totalNotRun+perNotRun.Get(k)
	}
	report = append(report, fmt.Sprintf("   %-55s %10d %8d %8d %8d", "TOTAL", total, totalFailed, totalNotRun,
		total-totalFailed-totalNotRun))
	for _, k := range sortedKeys(files) {
		report = append(report, fmt.Sprintf("   failed units of %s: %s (%d)", k, files[k], counts[k]))
	}
	if len(res.outside) > 0 {
		report = append(report, "   ERRORS OUTSIDE ROW CHANGES (check these first):")
		for i, l := range res.outside {
			if i == 50 {
				break
			}
			report = append(report, "     "+l)
		}
	}
	size, mtime, _ := fileID(path)
	abs, _ := filepath.Abs(path)
	newEntry = &FileState{Path: abs, Size: size, MtimeNs: mtime, Runs: runNo, Updated: end}
	if finished {
		newEntry.Status = "done"
	} else {
		newEntry.Status, newEntry.DoneLine = "partial", res.doneLine
		why := "stopped at the first error"
		if res.interrupted {
			why = "interrupted"
		} else if res.lost != "" {
			why = "connection lost: " + res.lost
		}
		report = append(report, "   NOT FINISHED ("+why+")")
		report = append(report, fmt.Sprintf("   committed up to line %d of %s; %d units after it did not run", res.doneLine,
			path, totalNotRun))
		report = append(report, fmt.Sprintf("   to continue: pt-binlog-backfill apply %s --execute --resume --log-dir %s "+
			"--target DSN", path, o.LogDir))
		if res.stoppedErr {
			report = append(report, "   the transaction with the error was rolled back: fix the cause, then resume")
		}
	}
	stats = map[string]int{"units": total, "failed": totalFailed, "outside": len(res.outside), "binlog": ix.BinlogBlocks}
	if !finished {
		stats["unfinished"] = 1
	}
	return report, true, stats, newEntry, nil
}

// Apply runs SQL files on the target, one session per file. Exit code: 0 all applied, 1 failures, 2 stopped by a
// check, 3 a file did not finish.
func Apply(ctx context.Context, env Env, t Target, o ApplyOptions) (int, error) {
	if o.Resume && o.Restart {
		return 0, errors.New("give --resume or --restart, not both")
	}
	var files []string
	for _, v := range o.Files {
		if st, err := os.Stat(v); err == nil && st.IsDir() {
			found, _ := filepath.Glob(filepath.Join(v, "*.sql"))
			sort.Strings(found)
			for _, f := range found {
				// files starting with _ are the filter's side files (skipped statements, mixed blocks)
				if !strings.HasPrefix(filepath.Base(f), "_") {
					files = append(files, f)
				}
			}
		} else {
			found, _ := filepath.Glob(v)
			if len(found) == 0 {
				found = []string{v}
			}
			sort.Strings(found)
			files = append(files, found...)
		}
	}
	var kept []string
	for _, f := range files {
		if !strings.HasSuffix(f, ".failed.sql") || o.IncludeFailed || contains(o.Files, f) {
			kept = append(kept, f)
		}
	}
	files = kept
	if len(files) == 0 {
		return 0, errors.New("no SQL file to apply")
	}
	for _, f := range files {
		if st, err := os.Stat(f); err != nil || !st.Mode().IsRegular() {
			return 0, fmt.Errorf("not a file: %s", f)
		}
	}
	state, err := LoadState(o.LogDir)
	if err != nil {
		return 0, err
	}
	mode := "DRY RUN"
	if o.Execute {
		mode = "EXECUTE"
	}
	lines := []string{fmt.Sprintf("pt-binlog-backfill apply  %s  %d file(s)  target %s", mode, len(files), t.Label)}
	env.printf("%s\n", lines[0])

	type planned struct {
		path, stem string
		entry      *FileState
		what       string // "", done, blocked
	}
	var plan []planned
	var blocked []string
	for _, f := range files {
		abs, _ := filepath.Abs(f)
		entry := state[abs]
		stem := strings.TrimSuffix(filepath.Base(f), ".sql")
		if entry == nil || o.Restart {
			plan = append(plan, planned{f, stem, nil, ""})
			continue
		}
		size, mtime, _ := fileID(f)
		changed := entry.Size != size || entry.MtimeNs != mtime
		what := "applied"
		if entry.Status != "done" {
			what = fmt.Sprintf("partly applied, up to line %d", entry.DoneLine)
		}
		note := fmt.Sprintf("%s: %s on %s (in %s)", f, what, entry.Updated, filepath.Join(o.LogDir, StateFile))
		switch {
		case !o.Resume:
			blocked = append(blocked, note)
			plan = append(plan, planned{f, stem, nil, "blocked"})
		case changed:
			blocked = append(blocked, note+": the file has changed since then")
			plan = append(plan, planned{f, stem, nil, "blocked"})
		case entry.Status == "done":
			plan = append(plan, planned{f, stem, nil, "done"})
		default:
			plan = append(plan, planned{f, stem, entry, ""})
		}
	}
	if len(blocked) > 0 {
		env.printf("these files were applied before:\n")
		for _, b := range blocked {
			env.printf("  %s\n", b)
		}
		if o.Execute {
			env.printf("STOP: nothing was run. Use --resume to skip what is done and continue the rest, or --restart " +
				"to apply these files again from the start (their old logs are kept).\n")
			return 2, nil
		}
	}

	throttle := &Throttle{o: o.Throttle, target: t.DB, env: env}
	if throttle.Active() {
		env.printf("throttle: %s\n", throttle.Describe())
		why, err := throttle.Reasons(ctx)
		if err != nil {
			env.printf("STOP: the throttle checks cannot read a server: %v\n", err)
			return 2, nil
		}
		if len(why) == 0 {
			env.printf("  now: all within limits\n")
		} else {
			env.printf("  now: %s\n", strings.Join(why, "; "))
		}
	}

	totals := map[string]int{}
	allOK := true
	for _, p := range plan {
		if p.what == "done" {
			r := fmt.Sprintf("== %s: already applied (%s): skipped", filepath.Base(p.path), StateFile)
			env.printf("%s\n", r)
			lines = append(lines, r)
			continue
		}
		outdir := filepath.Join(o.LogDir, p.stem)
		if o.Execute && o.Restart {
			if _, err := os.Stat(outdir); err == nil {
				_ = os.Rename(outdir, outdir+".old-"+time.Now().UTC().Format("20060102-150405"))
			}
		}
		report, ok, stats, newEntry, err := applyOne(ctx, env, t, p.path, outdir, o, p.entry, throttle)
		if err != nil {
			return 0, err
		}
		allOK = allOK && ok
		for k, v := range stats {
			totals[k] += v
		}
		env.printf("%s\n", strings.Join(report, "\n"))
		lines = append(lines, report...)
		if newEntry != nil {
			state[newEntry.Path] = newEntry
			if err := SaveState(o.LogDir, state); err != nil {
				return 0, err
			}
			if newEntry.Status != "done" {
				break // the files after it may depend on it
			}
		}
	}
	if o.Execute {
		lines = append(lines, fmt.Sprintf("TOTAL: %d units, %d failed, %d errors outside row changes, %d file(s) not finished",
			totals["units"], totals["failed"], totals["outside"], totals["unfinished"]))
		shown := 1
		if totals["binlog"] > 0 {
			lines = append(lines, "A failed BINLOG block changes none of its rows: the whole statement is rolled back.")
			shown = 2
		}
		env.printf("%s\n", strings.Join(lines[len(lines)-shown:], "\n"))
		if err := os.MkdirAll(o.LogDir, 0o755); err != nil {
			return 0, err
		}
		fh, err := os.OpenFile(filepath.Join(o.LogDir, "summary.txt"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return 0, err
		}
		fmt.Fprintf(fh, "%s\n\n", strings.Join(lines, "\n"))
		fh.Close()
		env.printf("summary: %s\n", filepath.Join(o.LogDir, "summary.txt"))
	}
	switch {
	case !allOK:
		return 2, nil
	case o.Execute && totals["unfinished"] > 0:
		return 3, nil
	case o.Execute && (totals["failed"] > 0 || totals["outside"] > 0):
		return 1, nil
	}
	return 0, nil
}
