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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// TableChoice reads --deletes all, or table patterns: (requested, include patterns).
func TableChoice(values []string) (bool, []string, error) {
	if len(values) == 0 {
		return false, nil, nil
	}
	for _, v := range values {
		if strings.EqualFold(strings.TrimSpace(v), "all") {
			return true, nil, nil
		}
	}
	patterns, err := ReadTableList(values)
	if err != nil {
		return false, nil, err
	}
	if len(patterns) == 0 {
		return false, nil, fmt.Errorf("no table in %s", strings.Join(values, ", "))
	}
	return true, patterns, nil
}

// FilterOptions are the options of the filter command.
type FilterOptions struct {
	Input, Output, Mode string
	Include, Exclude    []string
	Split               bool
	TargetBinlog        string
}

// Filter keeps the row changes of chosen types and tables. It gives exit code 1 when statement-format data
// changes were left out.
func Filter(env Env, o FilterOptions) (int, error) {
	types, ok := Modes[o.Mode]
	if !ok {
		return 0, fmt.Errorf("invalid --mode %q (delete, insert, update, insupd, insdel, all)", o.Mode)
	}
	include, err := ReadTableList(o.Include)
	if err != nil {
		return 0, err
	}
	exclude, err := ReadTableList(o.Exclude)
	if err != nil {
		return 0, err
	}
	if o.Split {
		if err := os.MkdirAll(o.Output, 0o755); err != nil {
			return 0, err
		}
	}
	job := NewJob(o.Mode, types, NewTableMatcher(include, exclude), o.Output, o.Split, o.TargetBinlog)
	skippedPath := job.SidePath("skipped_statements.sql")
	in, err := os.Open(o.Input)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	stats, err := RunEngine(in, []*Job{job}, skippedPath)
	if err != nil {
		return 0, err
	}
	lines := job.Report(fmt.Sprintf("MODE=%s  input=%s", o.Mode, o.Input))
	lines = append(lines[:5], append(stats.Warnings(skippedPath), lines[5:]...)...)
	report := strings.Join(lines, "\n") + "\n"
	env.printf("%s", report)
	if err := os.WriteFile(job.SidePath("filter_summary.txt"), []byte(report), 0o644); err != nil {
		return 0, err
	}
	return dmlExitCode(env, stats), nil
}

func dmlExitCode(env Env, stats *EngineStats) int {
	if stats.DML > 0 {
		env.note("ERROR: %d statement-format data changes are not in the replay files (see the summary)", stats.DML)
		return 1
	}
	return 0
}

// PrepareOptions are the options of the prepare command.
type PrepareOptions struct {
	Range                        *Range
	Output                       string
	Deletes, Insupd, Separate    []string
	DeletesLayout, InsupdLayout  string
	KeepAll, NoCounts, KeepGTIDs bool
	TargetBinlog                 string
	Overwrite                    bool
}

// Prepare reads the binlogs once and writes the replay files: deletes, inserts and updates, the row counts and a
// summary. Only what is asked is written. It gives exit code 1 when statement-format data changes were left out.
func Prepare(ctx context.Context, env Env, o PrepareOptions) (int, error) {
	path, err := mysqlbinlogPath()
	if err != nil {
		return 0, err
	}
	files, options, err := o.Range.Select(env)
	if err != nil {
		return 0, err
	}
	out := o.Output
	if entries, err := os.ReadDir(out); err == nil && len(entries) > 0 && !o.Overwrite {
		return 0, fmt.Errorf("%s is not empty: use another directory, or --overwrite", out)
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return 0, err
	}
	wantDeletes, deleteTables, err := TableChoice(o.Deletes)
	if err != nil {
		return 0, err
	}
	wantInsupd, insupdTables, err := TableChoice(o.Insupd)
	if err != nil {
		return 0, err
	}
	wantSeparate, separateTables, err := TableChoice(o.Separate)
	if err != nil {
		return 0, err
	}
	var jobs []*Job
	if wantDeletes {
		split := o.DeletesLayout != "single"
		p := filepath.Join(out, "deletes.sql")
		if split {
			p = filepath.Join(out, "deletes")
		}
		jobs = append(jobs, NewJob("deletes", Modes["delete"], NewTableMatcher(deleteTables, nil), p, split, o.TargetBinlog))
	}
	if wantInsupd {
		split := o.InsupdLayout == "per-table"
		p := filepath.Join(out, "insupd.sql")
		if split {
			p = filepath.Join(out, "insupd")
		}
		// the separate tables get their own files
		jobs = append(jobs, NewJob("inserts and updates", Modes["insupd"], NewTableMatcher(insupdTables, separateTables),
			p, split, o.TargetBinlog))
	}
	if wantSeparate {
		jobs = append(jobs, NewJob("inserts and updates, one file per table", Modes["insupd"],
			NewTableMatcher(separateTables, nil), filepath.Join(out, "insupd_separate"), true, o.TargetBinlog))
	}
	if len(jobs) == 0 && o.NoCounts {
		return 0, errors.New("nothing to do: give --deletes and/or --insupd, or leave out --no-counts for the counts only")
	}
	for _, j := range jobs {
		if j.Split {
			if err := os.MkdirAll(j.Output, 0o755); err != nil {
				return 0, err
			}
		}
	}
	args := append([]string{}, options...)
	if !o.KeepGTIDs {
		args = append(args, "--skip-gtids")
	}
	args = append(args, files...)
	skippedPath := filepath.Join(out, "skipped_statements.sql")
	started := time.Now()

	// one read for the replay files (it also finds the statement-format changes)
	env.note("reading: %s %s", path, strings.Join(args, " "))
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = utcEnv()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return 0, err
	}
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	var reader io.Reader = pipe
	var all *os.File
	if o.KeepAll {
		if all, err = os.Create(filepath.Join(out, "all.sql")); err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return 0, err
		}
		reader = io.TeeReader(pipe, all)
	}
	stats, engineErr := RunEngine(reader, jobs, skippedPath)
	if engineErr != nil {
		_ = cmd.Process.Kill()
	} else {
		_, _ = io.Copy(io.Discard, reader)
	}
	waitErr := cmd.Wait()
	if all != nil {
		all.Close()
		if engineErr == nil && waitErr == nil && o.TargetBinlog == "off" {
			if err := fixSQLLogBin(all.Name(), o.TargetBinlog); err != nil {
				return 0, err
			}
		}
	}
	if engineErr != nil {
		return 0, engineErr
	}
	if waitErr != nil {
		return 0, fmt.Errorf("mysqlbinlog failed: %v %s", waitErr, strings.TrimSpace(stderr.String()))
	}
	if s := strings.TrimSpace(stderr.String()); s != "" {
		env.note("%s", s)
	}

	report := []string{
		fmt.Sprintf("pt-binlog-backfill prepare  %s UTC", time.Now().UTC().Format("2006-01-02 15:04:05")),
		fmt.Sprintf("binlogs: %d file(s), %s .. %s", len(files), filepath.Base(files[0]), filepath.Base(files[len(files)-1])),
		"range: " + o.Range.Describe(options),
		"mysqlbinlog: " + path + " " + strings.Join(args, " "),
		"target binary logging when applied: " + o.TargetBinlog,
		"",
	}
	if !wantDeletes {
		report = append(report, "deletes: not requested (no --deletes): none written")
	}
	if !wantInsupd && !wantSeparate {
		report = append(report, "inserts and updates: not requested (no --insupd): none written")
	}
	report = append(report, stats.Warnings(skippedPath)...)
	if o.KeepAll {
		report = append(report, "all.sql: every statement of the range in the original order, DDL and "+
			"statement-based statements included (they run when it is applied)")
	}
	for _, j := range jobs {
		report = append(report, "")
		report = append(report, j.Report("== "+j.Name)...)
	}

	if !o.NoCounts {
		env.note("counting rows per table (second read of the binlogs)")
		counts := TableCounts{}
		err := o.Range.DecodedLines(ctx, env, func(line string) error {
			if m := RowLine.FindStringSubmatch(line); m != nil {
				table := strings.ReplaceAll(m[2], "`", "")
				if !System(table) {
					counts.Add(table, m[1])
				}
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
		rows := []string{fmt.Sprintf("%-55s %10s %10s %10s  REPLAYED", "TABLE", "INSERT", "UPDATE", "DELETE")}
		for _, t := range sortedKeys(counts) {
			c := counts[t]
			var replayed []string
			for _, j := range jobs {
				hasRows := false
				for _, k := range j.Types {
					hasRows = hasRows || c[strings.IndexRune("IUD", k)] > 0
				}
				label := "ins/upd"
				if j.Types == Modes["delete"] {
					label = "deletes"
				}
				if j.Matcher.Match(t) && hasRows && !contains(replayed, label) {
					replayed = append(replayed, label)
				}
			}
			r := strings.Join(replayed, ", ")
			if r == "" {
				r = "-"
			}
			rows = append(rows, fmt.Sprintf("%-55s %10d %10d %10d  %s", t, c[0], c[1], c[2], r))
		}
		expected := filepath.Join(out, "expected_rows.txt")
		if err := os.WriteFile(expected, []byte(strings.Join(rows, "\n")+"\n"), 0o644); err != nil {
			return 0, err
		}
		report = append(report, "", "rows per table (all tables of the range): "+expected)
		if len(jobs) == 0 {
			report = append(report, rows...)
		}
	}

	report = append(report, "", fmt.Sprintf("time: %.0fs", time.Since(started).Seconds()), "", "next:")
	var written []string
	for _, j := range jobs {
		if j.Written() {
			written = append(written, j.Output)
		}
	}
	if len(written) > 0 {
		report = append(report, "  pt-binlog-backfill conflicts "+strings.Join(written, " ")+" --target DSN   (read-only)")
	}
	for _, w := range written {
		report = append(report, "  pt-binlog-backfill apply "+w+" --target DSN            (dry run, then add --execute)")
	}
	if len(jobs) > 0 {
		report = append(report, "  pt-binlog-backfill verify <the same binlogs and range> --target DSN   (after applying: read-only)")
	} else {
		report = append(report, "  agree on the tables, then run prepare again with --deletes and/or --insupd")
	}
	text := strings.Join(report, "\n") + "\n"
	env.printf("%s", text)
	if err := os.WriteFile(filepath.Join(out, "summary.txt"), []byte(text), 0o644); err != nil {
		return 0, err
	}
	return dmlExitCode(env, stats), nil
}
