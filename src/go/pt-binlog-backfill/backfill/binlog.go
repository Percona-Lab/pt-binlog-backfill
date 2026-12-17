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
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Mysqlbinlog is the mysqlbinlog program to run (--mysqlbinlog).
var Mysqlbinlog = "mysqlbinlog"

func mysqlbinlogPath() (string, error) {
	path, err := exec.LookPath(Mysqlbinlog)
	if err != nil {
		return "", fmt.Errorf("%s is not in PATH (install the MySQL or Percona Server client, or give --mysqlbinlog)",
			Mysqlbinlog)
	}
	return path, nil
}

// utcEnv makes mysqlbinlog print and read times in UTC.
func utcEnv(extra ...string) []string {
	env := []string{}
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "TZ=") {
			env = append(env, e)
		}
	}
	return append(append(env, "TZ=UTC"), extra...)
}

// Range is a set of binlog files and the part of them to read.
type Range struct {
	Files                        []string
	StartFile, StopFile          string
	StartPosition, StopPosition  int64 // 0: not given
	StartDatetime, StopDatetime  string
	IncludeGTIDs, ExcludeGTIDs   string
	TmpDir                       string // for binlogs rebuilt from SQL files
	checkedMysqlbinlogForVersion bool
}

var reNumberSuffix = regexp.MustCompile(`\.(\d+)$`)

// ExpandFiles expands patterns and sorts binlog files by their number.
func ExpandFiles(values []string) ([]string, error) {
	seen := map[string]bool{}
	var files []string
	for _, v := range values {
		matches, _ := filepath.Glob(v)
		if len(matches) == 0 {
			matches = []string{v}
		}
		for _, m := range matches {
			if !seen[m] {
				seen[m] = true
				files = append(files, m)
			}
		}
	}
	key := func(p string) (string, string, int) {
		n := -1
		if m := reNumberSuffix.FindStringSubmatch(p); m != nil {
			n, _ = strconv.Atoi(m[1])
		}
		return filepath.Dir(p), reNumberSuffix.ReplaceAllString(filepath.Base(p), ""), n
	}
	sort.SliceStable(files, func(i, j int) bool {
		di, bi, ni := key(files[i])
		dj, bj, nj := key(files[j])
		if di != dj {
			return di < dj
		}
		if bi != bj {
			return bi < bj
		}
		return ni < nj
	})
	var missing []string
	for _, f := range files {
		if st, err := os.Stat(f); err != nil || !st.Mode().IsRegular() {
			missing = append(missing, f)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("not a file: %s", strings.Join(missing, ", "))
	}
	return files, nil
}

// IsBinaryBinlog says whether a file is a binary log (not mysqlbinlog output).
func IsBinaryBinlog(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	head := make([]byte, 4)
	n, _ := io.ReadFull(f, head)
	return n == 4 && bytes.Equal(head, BinlogMagic)
}

// Select gives the binlog files and the mysqlbinlog options of the range.
func (r *Range) Select(env Env) ([]string, []string, error) {
	files, err := ExpandFiles(r.Files)
	if err != nil {
		return nil, nil, err
	}
	if len(files) > 0 && IsBinaryBinlog(files[0]) && !r.checkedMysqlbinlogForVersion {
		r.checkedMysqlbinlogForVersion = true
		if path, err := mysqlbinlogPath(); err == nil {
			CheckMysqlbinlog(env, path, BinlogServerVersion(files[0]))
		}
	}
	names := make([]string, len(files))
	for i, f := range files {
		names[i] = filepath.Base(f)
	}
	index := func(n string) int {
		for i, x := range names {
			if x == n {
				return i
			}
		}
		return -1
	}
	if r.StartFile != "" {
		i := index(r.StartFile)
		if i < 0 {
			return nil, nil, fmt.Errorf("--start-file %s is not among the files", r.StartFile)
		}
		files, names = files[i:], names[i:]
	}
	if r.StopFile != "" {
		i := index(r.StopFile)
		if i < 0 {
			return nil, nil, fmt.Errorf("--stop-file %s is not among the files", r.StopFile)
		}
		files = files[:i+1]
	}
	if len(files) == 0 {
		return nil, nil, errors.New("no binlog file in the range")
	}
	var options []string
	if r.StartPosition > 0 {
		if r.StartFile == "" && len(files) > 1 {
			env.note("note: --start-position applies to the first file, %s", filepath.Base(files[0]))
		}
		options = append(options, fmt.Sprintf("--start-position=%d", r.StartPosition))
	}
	if r.StopPosition > 0 {
		if r.StopFile == "" && len(files) > 1 {
			env.note("note: --stop-position applies to the last file, %s", filepath.Base(files[len(files)-1]))
		}
		options = append(options, fmt.Sprintf("--stop-position=%d", r.StopPosition))
	}
	for _, d := range []struct{ name, value string }{{"start-datetime", r.StartDatetime}, {"stop-datetime", r.StopDatetime}} {
		if d.value == "" {
			continue
		}
		if _, err := time.Parse("2006-01-02 15:04:05", d.value); err != nil {
			return nil, nil, fmt.Errorf("--%s must be 'YYYY-MM-DD HH:MM:SS' (UTC)", d.name)
		}
		options = append(options, "--"+d.name+"="+d.value)
	}
	if r.IncludeGTIDs != "" {
		options = append(options, "--include-gtids="+r.IncludeGTIDs)
	}
	if r.ExcludeGTIDs != "" {
		options = append(options, "--exclude-gtids="+r.ExcludeGTIDs)
	}
	return files, options, nil
}

// Describe gives the range options as text.
func (r *Range) Describe(options []string) string {
	if len(options) == 0 {
		return "whole files"
	}
	return strings.Join(options, " ")
}

var reVersion = regexp.MustCompile(`(\d+)\.(\d+)(?:\.(\d+))?`)

// VersionTuple gives major, minor and patch of a version string.
func VersionTuple(text string) ([3]int, bool) {
	m := reVersion.FindStringSubmatch(text)
	if m == nil {
		return [3]int{}, false
	}
	var v [3]int
	for i := 0; i < 3; i++ {
		v[i], _ = strconv.Atoi(m[i+1])
	}
	return v, true
}

// BinlogServerVersion gives the server version in the format description event at the start of a binlog file.
func BinlogServerVersion(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	head := make([]byte, 4+EventHeaderLen+52)
	if n, _ := io.ReadFull(f, head); n < len(head) || !bytes.Equal(head[:4], BinlogMagic) ||
		head[4+4] != FormatDescriptionEvent {
		return ""
	}
	body := head[4+EventHeaderLen:]
	return string(bytes.SplitN(body[2:52], []byte{0}, 2)[0])
}

// CheckMysqlbinlog warns when mysqlbinlog is older than the server that wrote the binlogs, or is MariaDB's.
func CheckMysqlbinlog(env Env, path, serverVersion string) {
	if serverVersion == "" {
		return
	}
	out, err := exec.Command(path, "--version").CombinedOutput()
	if err != nil && len(out) == 0 {
		return
	}
	text := strings.ToLower(string(out))
	serverMaria := strings.Contains(strings.ToLower(serverVersion), "mariadb")
	if strings.Contains(text, "mariadb") {
		if !serverMaria {
			env.note("WARNING: %s is MariaDB's mysqlbinlog; the binlogs were written by MySQL %s. Use MySQL's or "+
				"Percona's mysqlbinlog.", path, serverVersion)
		}
		return
	}
	m := regexp.MustCompile(`(?i)Ver\s+(\S+)`).FindStringSubmatch(string(out))
	if m == nil {
		return
	}
	tool, ok1 := VersionTuple(m[1])
	server, ok2 := VersionTuple(serverVersion)
	if !ok1 || !ok2 {
		return
	}
	if tool[0] == 3 && tool[1] == 4 {
		tool = [3]int{5, 7, 0} // MySQL 5.7 and older print "Ver 3.4"
	}
	if tool[0] < server[0] || (tool[0] == server[0] && tool[1] < server[1]) {
		env.note("WARNING: mysqlbinlog %d.%d.%d is older than the server that wrote the binlogs (%s): it may not read "+
			"newer events (compressed transactions, partial JSON updates). Use a mysqlbinlog of the same version or "+
			"newer.", tool[0], tool[1], tool[2], serverVersion)
	}
}

// RebuildBinlog writes the events of the BINLOG blocks of a SQL file as a binary binlog file. With marks, it
// appends (offset in the new file, transaction number) for every row block, so that the transactions of the SQL
// file can be found again in mysqlbinlog's output. It gives the number of row blocks written.
func RebuildBinlog(sqlPath, outPath string, matcher *TableMatcher, marks *[][2]int64) (int, error) {
	in, err := os.Open(sqlPath)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := os.Create(outPath)
	if err != nil {
		return 0, err
	}
	w := bufio.NewWriter(out)
	w.Write(BinlogMagic)
	offset := int64(len(BinlogMagic))
	fdeWritten := false
	blocks, txn := 0, int64(0)
	err = ReadStatements(in, func(st *Statement) error {
		if st.Kind == KindBegin {
			txn++
		}
		if st.Kind != KindBlock {
			return nil
		}
		info, err := ParseBlock(st.Lines, true)
		if err != nil {
			return fmt.Errorf("%s line %d: %w", sqlPath, st.Start, err)
		}
		if info.FDE {
			if !fdeWritten {
				w.Write(info.Raw)
				offset += int64(len(info.Raw))
				fdeWritten = true
			}
			return nil
		}
		if !fdeWritten {
			return fmt.Errorf("%s: no format description block before the first row block", sqlPath)
		}
		if matcher != nil {
			keep := false
			for _, t := range info.Tables {
				keep = keep || matcher.Match(t)
			}
			if !keep {
				return nil
			}
		}
		if marks != nil {
			*marks = append(*marks, [2]int64{offset, txn})
		}
		w.Write(info.Raw)
		offset += int64(len(info.Raw))
		blocks++
		return nil
	})
	if ferr := w.Flush(); err == nil {
		err = ferr
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return blocks, err
}

// SQLInputs gives the SQL files among values (directories expanded, files starting with _ left out), or nil and
// false when one of them is a binary binlog.
func SQLInputs(values []string) ([]string, bool) {
	var files []string
	for _, v := range values {
		st, err := os.Stat(v)
		switch {
		case err == nil && st.IsDir():
			found, _ := filepath.Glob(filepath.Join(v, "*.sql"))
			sort.Strings(found)
			for _, f := range found {
				if !strings.HasPrefix(filepath.Base(f), "_") {
					files = append(files, f)
				}
			}
		case err == nil && st.Mode().IsRegular() && !IsBinaryBinlog(v):
			files = append(files, v)
		default:
			return nil, false
		}
	}
	return files, true
}

// streamCommand runs a command and calls fn for every line of its output (without the newline).
func streamCommand(ctx context.Context, name string, args []string, env []string, fn func(string) error) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	br := bufio.NewReaderSize(pipe, 1<<20)
	var ferr error
	for {
		line, err := br.ReadString('\n')
		if line != "" && ferr == nil {
			ferr = fn(strings.TrimSuffix(line, "\n"))
			if ferr != nil {
				break
			}
		}
		if err != nil {
			break
		}
	}
	if ferr != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return ferr
	}
	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("%s failed: %v %s", filepath.Base(name), err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// DecodedLines calls fn for every line of mysqlbinlog -vv output of the range's binlogs, or of its SQL files. For
// SQL files, each is rebuilt as a binary binlog, and BEGIN and COMMIT/*!*/; lines are put back where the SQL
// file's transactions start and end (a rebuilt binlog has row events only).
func (r *Range) DecodedLines(ctx context.Context, env Env, fn func(string) error) error {
	path, err := mysqlbinlogPath()
	if err != nil {
		return err
	}
	sqlFiles, isSQL := SQLInputs(r.Files)
	if !isSQL {
		files, options, err := r.Select(env)
		if err != nil {
			return err
		}
		args := append(append([]string{"--base64-output=DECODE-ROWS", "-vv"}, options...), files...)
		return streamCommand(ctx, path, args, utcEnv(), fn)
	}
	if len(sqlFiles) == 0 {
		return fmt.Errorf("no SQL file found in %s", strings.Join(r.Files, ", "))
	}
	for _, sqlFile := range sqlFiles {
		rebuilt := filepath.Join(orDefault(r.TmpDir, os.TempDir()), fmt.Sprintf(".pt-binlog-backfill-%d.bin", os.Getpid()))
		var marks [][2]int64
		if _, err := RebuildBinlog(sqlFile, rebuilt, nil, &marks); err != nil {
			os.Remove(rebuilt)
			return err
		}
		starts := make([]int64, len(marks))
		for i, m := range marks {
			starts[i] = m[0]
		}
		current := int64(-1)
		if err := fn("# pt-binlog-backfill: " + sqlFile); err != nil {
			return err
		}
		err := streamCommand(ctx, path, []string{"--base64-output=DECODE-ROWS", "-vv", rebuilt}, utcEnv(),
			func(line string) error {
				if strings.HasPrefix(line, "# at ") && len(starts) > 0 {
					off, perr := strconv.ParseInt(strings.TrimSpace(line[5:]), 10, 64)
					if perr == nil {
						i := sort.Search(len(starts), func(i int) bool { return starts[i] > off }) - 1
						if i >= 0 && marks[i][1] != current {
							if current >= 0 {
								if err := fn("COMMIT/*!*/;"); err != nil {
									return err
								}
							}
							current = marks[i][1]
							if err := fn("BEGIN"); err != nil {
								return err
							}
						}
					}
				}
				return fn(line)
			})
		os.Remove(rebuilt)
		if err != nil {
			return err
		}
		if current >= 0 {
			if err := fn("COMMIT/*!*/;"); err != nil {
				return err
			}
		}
	}
	return nil
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// Extract turns the range's binlogs into one replayable SQL file.
func Extract(ctx context.Context, env Env, r *Range, output string, keepGTIDs bool, targetBinlog string) error {
	path, err := mysqlbinlogPath()
	if err != nil {
		return err
	}
	files, options, err := r.Select(env)
	if err != nil {
		return err
	}
	args := append([]string{}, options...)
	if !keepGTIDs {
		args = append(args, "--skip-gtids")
	}
	args = append(args, files...)
	env.note("running: %s %s", path, strings.Join(args, " "))
	out, err := os.Create(output)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = utcEnv()
	var stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = out, &stderr
	runErr := cmd.Run()
	out.Close()
	if runErr != nil {
		return fmt.Errorf("mysqlbinlog failed: %v %s", runErr, strings.TrimSpace(stderr.String()))
	}
	if s := strings.TrimSpace(stderr.String()); s != "" {
		env.note("%s", s)
	}
	if err := fixSQLLogBin(output, targetBinlog); err != nil {
		return err
	}
	st, _ := os.Stat(output)
	env.printf("written: %s (%.1f MiB) from %d file(s)\n", output, float64(st.Size())/1048576, len(files))
	env.printf("target binary logging when this file is applied: %s\n", targetBinlog)
	env.printf("next: counts and filter this file, then apply the filtered file\n")
	return nil
}

// fixSQLLogBin rewrites only the header and trailer lines about SQL_LOG_BIN.
func fixSQLLogBin(path, targetBinlog string) error {
	tmp := path + ".tmp"
	in, err := os.Open(path)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(out, 1<<20)
	if targetBinlog == "off" {
		w.WriteString(SQLLogBinOff + "\n")
	}
	br := bufio.NewReaderSize(in, 1<<20)
	for {
		line, err := br.ReadString('\n')
		if line != "" && !(strings.Contains(line, "SQL_LOG_BIN") && strings.HasPrefix(strings.TrimLeft(line, " \t"), "/*!32316")) {
			w.WriteString(line)
		}
		if err != nil {
			break
		}
	}
	if targetBinlog == "off" {
		w.WriteString(SQLLogBinRestore + "\n")
	}
	if err := w.Flush(); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// RowLine matches the row lines of mysqlbinlog -vv output.
var RowLine = regexp.MustCompile("^### (INSERT INTO|UPDATE|DELETE FROM) (\\S+)")

// TableCounts counts the rows inserted, updated and deleted per table.
type TableCounts map[string]*[3]int

// Add counts one row line.
func (c TableCounts) Add(table string, verb string) {
	if c[table] == nil {
		c[table] = &[3]int{}
	}
	c[table][strings.Index("IUD", verb[:1])]++
}

// Counts prints the rows inserted, updated and deleted per table, in binlogs or a SQL file.
func Counts(ctx context.Context, env Env, r *Range, m *TableMatcher, allTables bool, output string) error {
	counts := TableCounts{}
	err := r.DecodedLines(ctx, env, func(line string) error {
		if mm := RowLine.FindStringSubmatch(line); mm != nil {
			table := strings.ReplaceAll(mm[2], "`", "")
			if m.Match(table) || allTables {
				counts.Add(table, mm[1])
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	lines := []string{fmt.Sprintf("%-55s %10s %10s %10s   (rows)", "TABLE", "INSERT", "UPDATE", "DELETE")}
	var total [3]int
	for _, t := range sortedKeys(counts) {
		c := counts[t]
		for i := range total {
			total[i] += c[i]
		}
		lines = append(lines, fmt.Sprintf("%-55s %10d %10d %10d", t, c[0], c[1], c[2]))
	}
	lines = append(lines, fmt.Sprintf("%-55s %10d %10d %10d", "TOTAL", total[0], total[1], total[2]))
	report := strings.Join(lines, "\n") + "\n"
	env.printf("%s", report)
	if output != "" {
		return os.WriteFile(output, []byte(report), 0o644)
	}
	return nil
}

var reTypeComment = regexp.MustCompile(`\s*/\*.*\*/\s*$`)

// Decode shows the rows of a SQL file in readable form. It gives false when mysqlbinlog failed.
func Decode(ctx context.Context, env Env, input string, m *TableMatcher, types bool, tmpDir string) error {
	path, err := mysqlbinlogPath()
	if err != nil {
		return err
	}
	rebuilt := filepath.Join(orDefault(tmpDir, os.TempDir()), fmt.Sprintf(".pt-binlog-backfill-%d.bin", os.Getpid()))
	defer os.Remove(rebuilt)
	blocks, err := RebuildBinlog(input, rebuilt, m, nil)
	if err != nil {
		return err
	}
	rows := NewCounter()
	err = streamCommand(ctx, path, []string{"--base64-output=DECODE-ROWS", "-vv", rebuilt}, utcEnv(), func(line string) error {
		if !strings.HasPrefix(line, "###") {
			return nil
		}
		text := strings.TrimPrefix(strings.TrimPrefix(line, "###"), " ")
		if mm := RowLine.FindStringSubmatch(line); mm != nil {
			rows.Add(strings.Fields(mm[1])[0], 1)
			env.printf("\n")
		}
		if !types {
			text = reTypeComment.ReplaceAllString(text, "")
		}
		env.printf("%s\n", text)
		return nil
	})
	parts := []string{}
	for _, k := range rows.Sorted() {
		parts = append(parts, fmt.Sprintf("%s %d", k, rows.Get(k)))
	}
	env.note("row blocks: %d; rows: %s", blocks, strings.Join(parts, ", "))
	return err
}

var (
	reHeaderLine = regexp.MustCompile(`^#(\d{6})\s+(\d{1,2}:\d{2}:\d{2})\s+server id\s+(\d+)\s+end_log_pos\s+(\d+)` +
		`(?:\s+CRC32\s+0x[0-9a-fA-F]+)?\s+(\S+)`)
	reGTIDNext = regexp.MustCompile(`(?i)SET @@SESSION\.GTID_NEXT=\s*'([^']+)'`)
)

// GTIDIn says whether uuid:n is the wanted uuid:n, or inside uuid:a-b.
func GTIDIn(gtid, wanted string) bool {
	i, j := strings.LastIndex(gtid, ":"), strings.LastIndex(wanted, ":")
	if i < 0 || j < 0 || !strings.EqualFold(gtid[:i], wanted[:j]) {
		return false
	}
	n, err := strconv.ParseInt(gtid[i+1:], 10, 64)
	if err != nil {
		return false
	}
	lowS, highS, hasHigh := strings.Cut(wanted[j+1:], "-")
	low, err1 := strconv.ParseInt(lowS, 10, 64)
	high := low
	var err2 error
	if hasHigh {
		high, err2 = strconv.ParseInt(highS, 10, 64)
	}
	return err1 == nil && err2 == nil && low <= n && n <= high
}

// Located is a transaction found by Locate.
type Located struct {
	File     string
	Position int64
	Time     time.Time
	GTID     string
}

var errFound = errors.New("found")

func scanFor(ctx context.Context, path, file, gtid string, when *time.Time) (*Located, error) {
	var pos int64
	var candidate *Located
	var found *Located
	err := streamCommand(ctx, path, []string{"--base64-output=DECODE-ROWS", file}, utcEnv(), func(line string) error {
		if strings.HasPrefix(line, "# at ") {
			pos, _ = strconv.ParseInt(strings.TrimSpace(line[5:]), 10, 64)
			return nil
		}
		if m := reHeaderLine.FindStringSubmatch(line); m != nil {
			if m[5] == "GTID" || m[5] == "Anonymous_GTID" || m[5] == "GTID_TAGGED_LOG_EVENT" {
				stamp, err := time.Parse("060102 15:04:05", m[1]+" "+fmt.Sprintf("%08s", m[2]))
				if err == nil {
					candidate = &Located{File: filepath.Base(file), Position: pos, Time: stamp}
				}
			}
			return nil
		}
		if m := reGTIDNext.FindStringSubmatch(line); m != nil && candidate != nil {
			value := m[1]
			named := !strings.EqualFold(value, "AUTOMATIC") && !strings.EqualFold(value, "ANONYMOUS")
			if gtid != "" && named && GTIDIn(value, gtid) {
				candidate.GTID = value
				found = candidate
			} else if when != nil && !candidate.Time.Before(*when) {
				if named {
					candidate.GTID = value
				}
				found = candidate
			}
			candidate = nil
			if found != nil {
				return errFound
			}
		}
		return nil
	})
	if errors.Is(err, errFound) {
		return found, nil
	}
	return found, err
}

// Locate finds the file and position of a GTID, or of the first transaction at or after a UTC time.
func Locate(ctx context.Context, env Env, files []string, gtid, datetime string) (bool, error) {
	path, err := mysqlbinlogPath()
	if err != nil {
		return false, err
	}
	files, err = ExpandFiles(files)
	if err != nil {
		return false, err
	}
	if (gtid == "") == (datetime == "") {
		return false, errors.New("give --gtid or --datetime")
	}
	var when *time.Time
	if datetime != "" {
		t, err := time.Parse("2006-01-02 15:04:05", datetime)
		if err != nil {
			return false, errors.New("--datetime must be 'YYYY-MM-DD HH:MM:SS' (UTC)")
		}
		when = &t
	}
	for _, f := range files {
		found, err := scanFor(ctx, path, f, gtid, when)
		if err != nil {
			return false, err
		}
		if found != nil {
			env.printf("file:      %s\n", found.File)
			env.printf("position:  %d\n", found.Position)
			env.printf("time:      %s UTC\n", found.Time.Format("2006-01-02 15:04:05"))
			if found.GTID != "" {
				env.printf("gtid:      %s\n", found.GTID)
			}
			env.printf("\nto start there:  pt-binlog-backfill prepare FILES ... --start-file %s --start-position %d "+
				"-o DIR\n", found.File, found.Position)
			return true, nil
		}
	}
	env.printf("not found in these files\n")
	return false, nil
}

// Client is how to run mysqlbinlog against a server: connection options and environment (the password goes in
// MYSQL_PWD, not on the command line).
type Client struct {
	Args []string
	Env  []string
}

// Download copies binary logs from a server (mysqlbinlog --read-from-remote-server --raw); it only reads.
func Download(ctx context.Context, env Env, db *sql.DB, client Client, from, to, dir string, overwrite bool) error {
	path, err := mysqlbinlogPath()
	if err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, "SHOW BINARY LOGS")
	if err != nil {
		return fmt.Errorf("SHOW BINARY LOGS failed: %w", err)
	}
	var logs []string
	cols, _ := rows.Columns()
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			rows.Close()
			return err
		}
		logs = append(logs, asString(vals[0]))
	}
	rows.Close()
	start := indexOf(logs, from)
	if start < 0 {
		first, last := "-", "-"
		if len(logs) > 0 {
			first, last = logs[0], logs[len(logs)-1]
		}
		return fmt.Errorf("%s is not on the server (first: %s, last: %s)", from, first, last)
	}
	chosen := logs[start:]
	if to != "" {
		end := indexOf(chosen, to)
		if end < 0 {
			return fmt.Errorf("%s is not on the server after %s", to, from)
		}
		chosen = chosen[:end+1]
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	current := logs[len(logs)-1]
	env.printf("downloading %d file(s) to %s: %s .. %s\n", len(chosen), dir, chosen[0], chosen[len(chosen)-1])
	for _, n := range chosen {
		target := filepath.Join(dir, n)
		if _, err := os.Stat(target); err == nil && !overwrite && n != current {
			env.printf("  %s: already there, kept (use --overwrite)\n", n)
			continue
		}
		args := append(append([]string{}, client.Args...), "--read-from-remote-server", "--raw",
			"--result-file="+filepath.Join(dir, "")+string(os.PathSeparator), n)
		args = defaultsFirst(args)
		cmd := exec.CommandContext(ctx, path, args...)
		cmd.Env = append(utcEnv(), client.Env...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("%s: %v %s", n, err, strings.TrimSpace(stderr.String()))
		}
		st, err := os.Stat(target)
		if err != nil {
			return err
		}
		env.printf("  %s: %.1f MiB\n", n, float64(st.Size())/1048576)
	}
	if to == "" || chosen[len(chosen)-1] == current {
		env.printf("note: %s is the server's current binlog; it was copied as it is now\n", current)
	}
	return nil
}

// defaultsFirst puts --defaults-file and friends first: mysql programs want them before every other option.
func defaultsFirst(args []string) []string {
	var first, rest []string
	for _, a := range args {
		if strings.HasPrefix(a, "--no-defaults") || strings.HasPrefix(a, "--defaults-") {
			first = append(first, a)
		} else {
			rest = append(rest, a)
		}
	}
	return append(first, rest...)
}

func indexOf(list []string, s string) int {
	for i, x := range list {
		if x == s {
			return i
		}
	}
	return -1
}

func asString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(x)
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}
