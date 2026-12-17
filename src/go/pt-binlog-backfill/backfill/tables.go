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
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"
)

// SystemDBs are never replayed or checked (the RDS heartbeat, for example, writes to mysql).
var SystemDBs = set("mysql", "sys", "performance_schema", "information_schema")

// Modes are the change types the filter keeps.
var Modes = map[string]string{
	"delete": "D", "insert": "I", "update": "U", "insupd": "IU", "insdel": "ID", "all": "IUD",
}

// Env is where a command writes: its report and its progress messages.
type Env struct {
	Out, Err io.Writer
}

func (e Env) printf(format string, a ...any) { fmt.Fprintf(e.Out, format, a...) }
func (e Env) note(format string, a ...any)   { fmt.Fprintf(e.Err, format+"\n", a...) }

// ReadTableList reads db.table patterns from files (one per line) and comma-separated lists.
func ReadTableList(values []string) ([]string, error) {
	var patterns []string
	for _, value := range values {
		var items []string
		if st, err := os.Stat(value); err == nil && st.Mode().IsRegular() {
			data, err := os.ReadFile(value)
			if err != nil {
				return nil, err
			}
			items = strings.Split(string(data), "\n")
		} else {
			items = strings.Split(value, ",")
		}
		for _, item := range items {
			item, _, _ = strings.Cut(item, "#")
			item = strings.ToLower(strings.TrimSpace(strings.ReplaceAll(item, "`", "")))
			if item != "" {
				patterns = append(patterns, item)
			}
		}
	}
	return patterns, nil
}

// TableMatcher says which tables to keep: include and exclude patterns (db.table, db.*), case ignored. Tables of
// the system schemas are never kept.
type TableMatcher struct {
	include, exclude []*regexp.Regexp
	cache            map[string]bool
}

// NewTableMatcher builds a matcher; no include pattern means every table.
func NewTableMatcher(include, exclude []string) *TableMatcher {
	m := &TableMatcher{cache: map[string]bool{}}
	for _, p := range include {
		m.include = append(m.include, globRegexp(p))
	}
	for _, p := range exclude {
		m.exclude = append(m.exclude, globRegexp(p))
	}
	return m
}

// globRegexp turns a shell pattern (*, ?, [...]) into an anchored regular expression, like fnmatch.
func globRegexp(pattern string) *regexp.Regexp {
	pattern = strings.ToLower(strings.TrimSpace(strings.ReplaceAll(pattern, "`", "")))
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(pattern); i++ {
		c := pattern[i]
		switch c {
		case '*':
			b.WriteString(".*")
		case '?':
			b.WriteString(".")
		case '[':
			if j := strings.IndexByte(pattern[i+1:], ']'); j > 0 {
				class := pattern[i+1 : i+1+j]
				if strings.HasPrefix(class, "!") {
					class = "^" + class[1:]
				}
				b.WriteString("[" + strings.ReplaceAll(class, `\`, `\\`) + "]")
				i += j + 1
			} else {
				b.WriteString(`\[`)
			}
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	return regexp.MustCompile("(?s)" + b.String())
}

// System says whether a table is in a system schema.
func System(table string) bool {
	db, _, _ := strings.Cut(table, ".")
	return SystemDBs[strings.ToLower(db)]
}

// Match says whether to keep a table.
func (m *TableMatcher) Match(table string) bool {
	if keep, ok := m.cache[table]; ok {
		return keep
	}
	key := strings.ToLower(table)
	keep := !System(table)
	if keep && len(m.include) > 0 {
		keep = anyMatch(m.include, key)
	}
	if keep && len(m.exclude) > 0 {
		keep = !anyMatch(m.exclude, key)
	}
	m.cache[table] = keep
	return keep
}

func anyMatch(res []*regexp.Regexp, s string) bool {
	for _, re := range res {
		if re.MatchString(s) {
			return true
		}
	}
	return false
}

// Decision on a row block.
const (
	Keep  = "keep"
	Drop  = "drop"
	Mixed = "mixed"
	Sys   = "system"
)

// Decide says what to do with a row block: keep it, drop it, or set it aside (a block that changes a wanted table
// and an unwanted one, or a wanted and an unwanted change type, cannot be split).
func Decide(info *BlockInfo, types string, m *TableMatcher) string {
	if len(info.Events) == 0 {
		return Drop
	}
	wanted := 0
	allSystem := true
	for p := range info.Events {
		if m.Match(p.Table) && strings.IndexByte(types, p.Kind) >= 0 {
			wanted++
		}
		if !System(p.Table) {
			allSystem = false
		}
	}
	switch {
	case wanted == len(info.Events):
		return Keep
	case wanted > 0:
		return Mixed
	case allSystem:
		return Sys
	}
	return Drop
}

// Describe names the changes of a block: "delete db.t1, insert db.t2".
func Describe(info *BlockInfo) string {
	var parts []string
	for _, p := range info.Pairs() {
		parts = append(parts, TypeNames[p.Kind]+" "+p.Table)
	}
	return strings.Join(parts, ", ")
}

// SafeName makes a file name from db.table.
func SafeName(key string) string {
	s := regexp.MustCompile(`[^A-Za-z0-9_.+-]`).ReplaceAllString(key, "_")
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}

func set(items ...string) map[string]bool {
	m := make(map[string]bool, len(items))
	for _, i := range items {
		m[i] = true
	}
	return m
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func sortPairs(p []Pair) {
	sort.Slice(p, func(i, j int) bool {
		if p[i].Table != p[j].Table {
			return p[i].Table < p[j].Table
		}
		return p[i].Kind < p[j].Kind
	})
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Counter counts per string key, in first-seen order when listed.
type Counter struct {
	m     map[string]int
	order []string
}

// NewCounter makes an empty counter.
func NewCounter() *Counter { return &Counter{m: map[string]int{}} }

// Add adds n to key.
func (c *Counter) Add(key string, n int) {
	if _, ok := c.m[key]; !ok {
		c.order = append(c.order, key)
	}
	c.m[key] += n
}

// Get gives the count of key.
func (c *Counter) Get(key string) int { return c.m[key] }

// Keys gives the keys in first-seen order.
func (c *Counter) Keys() []string { return c.order }

// Sorted gives the keys sorted.
func (c *Counter) Sorted() []string {
	out := append([]string(nil), c.order...)
	sort.Strings(out)
	return out
}

// Total gives the sum of the counts.
func (c *Counter) Total() int {
	t := 0
	for _, v := range c.m {
		t += v
	}
	return t
}
