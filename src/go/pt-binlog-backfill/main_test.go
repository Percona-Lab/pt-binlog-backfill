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

package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func runArgs(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestHelpAndVersion(t *testing.T) {
	code, out, _ := runArgs("--help")
	if code != exitOK || !strings.Contains(out, "Commands:") {
		t.Errorf("--help: %d\n%s", code, out)
	}
	for _, c := range commands {
		if !strings.Contains(out, "  "+c.name+" ") {
			t.Errorf("--help does not list %s", c.name)
		}
		code, out, _ := runArgs(c.name, "--help")
		if code != exitOK || !strings.HasPrefix(out, "Usage: pt-binlog-backfill "+c.name) {
			t.Errorf("%s --help: %d\n%s", c.name, code, out)
		}
	}
	code, out, _ = runArgs("--version")
	if code != exitOK || !strings.HasPrefix(out, "pt-binlog-backfill "+Version) {
		t.Errorf("--version: %d %q", code, out)
	}
	if code, _, errOut := runArgs(); code != exitError || !strings.Contains(errOut, "Usage:") {
		t.Errorf("no arguments: %d", code)
	}
}

func TestArgumentErrors(t *testing.T) {
	cases := map[string][]string{
		`unknown command "nope"`:          {"nope"},
		"unknown option --nope":           {"apply", "x.sql", "--nope"},
		"option --target needs a value":   {"apply", "x.sql", "--target"},
		"give -o DIR":                     {"prepare", "b.000001"},
		"give binary log files":           {"prepare", "-o", "x"},
		`invalid --schema-check "maybe"`:  {"apply", "x.sql", "--schema-check", "maybe"},
		"--max-lag needs at least one":    {"apply", "x.sql", "--max-lag", "5"},
		`invalid --target-binlog "maybe"`: {"extract", "b.000001", "-o", "x", "--target-binlog", "maybe"},
		"invalid DSN":                     {"verify", "b.000001", "--target", "nonsense"},
		`invalid --where "all"`:           {"to-sql", "b.000001", "-o", "x", "--where", "all"},
		"give one INPUT file":             {"filter", "-o", "x"},
	}
	for want, args := range cases {
		code, _, errOut := runArgs(args...)
		if code != exitError || !strings.Contains(errOut, want) {
			t.Errorf("%v: exit %d, %q; want %q", args, code, errOut, want)
		}
	}
}

func TestOptionsAfterPositionals(t *testing.T) {
	var o options
	cmd := commands[0]
	for _, c := range commands {
		if c.name == "apply" {
			cmd = c
		}
	}
	fs := newFlagSet(cmd, &o)
	pos, err := parseArgs(fs, []string{"a.sql", "--execute", "b.sql", "-u", "x", "-p", "", "--", "--c.sql"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(pos, []string{"a.sql", "b.sql", "--c.sql"}) || !o.execute || o.user != "x" || !o.passwordSet {
		t.Errorf("positionals %v, options %+v", pos, o)
	}
	var d options
	fs = newFlagSet(cmd, &d)
	if _, err := parseArgs(fs, []string{"a.sql"}); err != nil || d.execute || d.logDir != "apply_logs" || d.maxLag != -1 {
		t.Errorf("defaults: execute %v (a dry run is the default), log dir %q, max lag %d", d.execute, d.logDir, d.maxLag)
	}
}

func TestConfigFileOptionsTheCommandLacksAreIgnored(t *testing.T) {
	dir := t.TempDir()
	conf := filepath.Join(dir, "my.conf")
	os.WriteFile(conf, []byte("user=percona\nexecute\nlog-dir=/x\n# comment\n"), 0o644)
	var o options
	var cmd *command
	for _, c := range commands {
		if c.name == "counts" {
			cmd = c
		}
	}
	fs := newFlagSet(cmd, &o)
	args, err := commandConfigArgs(fs, []string{"--config", conf, "b.000001"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parseArgs(fs, args); err != nil {
		t.Fatalf("%v: %v", args, err)
	}
	if o.user != "percona" {
		t.Errorf("user %q from the configuration file", o.user)
	}
}

func TestReplicaDSN(t *testing.T) {
	target := dsn{Host: "target", Port: "3306", User: "x", Password: "pw", passwordSet: true, DefaultsFile: "/a.cnf"}
	r, err := replicaDSN("r1:3307", target)
	if err != nil || r.Host != "r1" || r.Port != "3307" || r.User != "x" || r.Password != "pw" || r.DefaultsFile != "/a.cnf" {
		t.Errorf("host:port: %+v, %v", r, err)
	}
	r, _ = replicaDSN("r2", target)
	if r.Host != "r2" || r.Port != "" {
		t.Errorf("host alone keeps the target's port: %+v", r)
	}
	r, _ = replicaDSN("h=r3,u=mon", target)
	if r.Host != "r3" || r.User != "mon" || r.Password != "pw" {
		t.Errorf("DSN: %+v", r)
	}
	if _, err := replicaDSN(":3307", target); err == nil {
		t.Error("an empty host must be refused")
	}
}

func TestClientArgsKeepThePasswordOffTheCommandLine(t *testing.T) {
	d := dsn{Host: "h", Port: "3307", User: "u", Password: "secret", passwordSet: true, DefaultsFile: "/a.cnf"}
	args, env, err := d.clientArgs("required")
	if err != nil {
		t.Fatal(err)
	}
	if args[0] != "--defaults-file=/a.cnf" {
		t.Errorf("--defaults-file must be first: %v", args)
	}
	if strings.Contains(strings.Join(args, " "), "secret") || !reflect.DeepEqual(env, []string{"MYSQL_PWD=secret"}) {
		t.Errorf("args %v, env %v", args, env)
	}
	if !strings.Contains(strings.Join(args, " "), "--ssl-mode=REQUIRED") {
		t.Errorf("ssl mode lost: %v", args)
	}
	if _, _, err := d.clientArgs("sometimes"); err == nil {
		t.Error("an invalid --ssl-mode must be refused")
	}
}

func TestCountsCommand(t *testing.T) {
	if _, err := exec.LookPath("mysqlbinlog"); err != nil {
		t.Skip("mysqlbinlog is not installed")
	}
	code, out, errOut := runArgs("counts", "backfill/testdata/mysql-bin.000002", "--include", "app.*")
	if code != exitOK || !strings.Contains(out, "app.parent") || strings.Contains(out, "other.skip") {
		t.Errorf("exit %d\n%s\n%s", code, out, errOut)
	}
}

func TestFilterCommandExitCodes(t *testing.T) {
	dir := t.TempDir()
	code, out, errOut := runArgs("filter", "backfill/testdata/sample.sql", "-o", filepath.Join(dir, "d.sql"), "--mode", "delete")
	if code != exitOK || !strings.Contains(out, "row blocks kept") {
		t.Errorf("exit %d\n%s\n%s", code, out, errOut)
	}
	code, _, errOut = runArgs("filter", "backfill/testdata/sample.sql", "-o", filepath.Join(dir, "x.sql"), "--mode", "sometimes")
	if code != exitError || !strings.Contains(errOut, "mode") {
		t.Errorf("an invalid --mode: exit %d, %q", code, errOut)
	}
}
