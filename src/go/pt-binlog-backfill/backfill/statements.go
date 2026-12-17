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

// Package backfill reads mysqlbinlog output, keeps the row changes of chosen tables and change types, applies
// them to another server, and checks the result.
package backfill

import (
	"bufio"
	"io"
	"regexp"
	"strings"
)

// EndMark ends every statement in mysqlbinlog output (after "DELIMITER /*!*/;").
const EndMark = "/*!*/;"

// Statement kinds.
const (
	KindHeader     = "header"
	KindBlock      = "block"      // BINLOG '...'
	KindBegin      = "begin"      // BEGIN, XA START
	KindCommit     = "commit"     // COMMIT, ROLLBACK, XA END/PREPARE/COMMIT
	KindPersistent = "persistent" // session state later events need (SET @@session..., use db, charset)
	KindTxn        = "txn"        // session state of one transaction (timestamps, GTID_NEXT 'uuid:n', ...)
	KindOther      = "other"      // DDL or statement-based DML: never replayed as a row change
	KindTrailer    = "trailer"
)

// Statement is one statement of mysqlbinlog output, with the comment lines before it.
type Statement struct {
	Kind     string
	Lines    []string
	Comments []string
	Start    int    // first line number (1-based), comments not counted
	End      int    // last line number
	Pos      string // the last "# at N" seen
	Key      string // for persistent statements: what they set
	Info     *BlockInfo
}

// Text gives the statement as it was, with or without its comment lines.
func (s *Statement) Text(withComments bool) string {
	var b strings.Builder
	if withComments {
		for _, l := range s.Comments {
			b.WriteString(l)
			b.WriteByte('\n')
		}
	}
	for _, l := range s.Lines {
		b.WriteString(l)
		b.WriteByte('\n')
	}
	return b.String()
}

var (
	reSessionSet     = regexp.MustCompile(`(?is)^SET\s+@@session\.([a-z_0-9]+)\s*=\s*(.*)$`)
	reVersionComment = regexp.MustCompile(`(?s)^/\*!\d{5}\s+(.*?)\*/(?:/\*!\*/;)?$`)
	reFirstWord      = regexp.MustCompile(`^([A-Za-z]+)`)
	// Session variables that mysqlbinlog sets again for every transaction.
	perTransactionVars = map[string]bool{
		"original_commit_timestamp": true, "original_server_version": true, "immediate_server_version": true,
	}
)

// Classify gives the kind of a statement from its first line, and its key when it sets session state that later
// events need. mysqlbinlog writes a session setting only when it changes, so a setting must follow the blocks it
// applies to even when the transaction it came with is filtered out.
func Classify(first string) (kind, key string) {
	head := strings.TrimSpace(first)
	if strings.HasPrefix(head, "BINLOG '") {
		return KindBlock, ""
	}
	inner := head
	if m := reVersionComment.FindStringSubmatch(head); m != nil { // /*!50616 SET ... */ : the statement inside
		inner = strings.TrimSpace(m[1])
	}
	word := ""
	if m := reFirstWord.FindStringSubmatch(inner); m != nil {
		word = strings.ToUpper(m[1])
	}
	upper := strings.ToUpper(inner)
	if word == "BEGIN" || strings.HasPrefix(upper, "XA START") {
		return KindBegin, ""
	}
	if word == "COMMIT" || word == "ROLLBACK" || strings.HasPrefix(upper, "XA END") ||
		strings.HasPrefix(upper, "XA PREPARE") || strings.HasPrefix(upper, "XA COMMIT") {
		return KindCommit, ""
	}
	if m := reSessionSet.FindStringSubmatch(inner); m != nil {
		name := strings.ToLower(m[1])
		if name == "gtid_next" {
			// AUTOMATIC stays for every later transaction; a named GTID is for one transaction
			if strings.Contains(strings.ToUpper(m[2]), "AUTOMATIC") {
				return KindPersistent, "gtid_next"
			}
			return KindTxn, ""
		}
		if perTransactionVars[name] {
			return KindTxn, ""
		}
		k, _, _ := strings.Cut(inner, "=")
		return KindPersistent, strings.ToLower(strings.TrimSpace(k))
	}
	if strings.HasPrefix(head, `/*!\C`) {
		return KindPersistent, "charset"
	}
	if strings.HasPrefix(strings.ToLower(inner), "use ") {
		return KindPersistent, "use"
	}
	if word == "SET" || strings.HasPrefix(head, "/*!") {
		return KindTxn, ""
	}
	return KindOther, ""
}

// ReadStatements splits mysqlbinlog output into statements and calls fn for each.
//
// The output has a header (up to the first "# at" line), then statements that end with the /*!*/; delimiter, each
// after its comment lines, then a trailer from "DELIMITER ;". Lines are kept as bytes: Go strings hold any byte.
func ReadStatements(r io.Reader, fn func(*Statement) error) error {
	br := bufio.NewReaderSize(r, 1<<20)
	var header, comments, current, trailer []string
	start, lineNo := 0, 0
	pos := ""
	inHeader, inTrailer := true, false
	emit := func(kind, key string, lines, comm []string, s, e int, p string) error {
		return fn(&Statement{Kind: kind, Key: key, Lines: lines, Comments: comm, Start: s, End: e, Pos: p})
	}
	for {
		raw, err := br.ReadString('\n')
		if raw == "" && err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		lineNo++
		line := strings.TrimSuffix(strings.TrimSuffix(raw, "\n"), "\r")
		switch {
		case inTrailer:
			trailer = append(trailer, line)
			continue
		case inHeader:
			if strings.HasPrefix(line, "# at ") || strings.HasPrefix(line, "BINLOG '") {
				inHeader = false
				if err := emit(KindHeader, "", header, nil, 1, lineNo-1, ""); err != nil {
					return err
				}
			} else {
				header = append(header, line)
				continue
			}
		}
		if len(current) == 0 {
			if strings.HasPrefix(line, "#") {
				comments = append(comments, line)
				if strings.HasPrefix(line, "# at ") {
					pos = strings.TrimSpace(line[5:])
				}
				continue
			}
			if strings.TrimSpace(line) == "" {
				continue
			}
			if strings.HasPrefix(line, "DELIMITER ;") {
				inTrailer = true
				trailer = append(trailer, line)
				continue
			}
			start = lineNo
		}
		current = append(current, line)
		if strings.HasSuffix(strings.TrimRight(line, " \t"), EndMark) {
			kind, key := Classify(current[0])
			if err := emit(kind, key, current, comments, start, lineNo, pos); err != nil {
				return err
			}
			current, comments = nil, nil
		}
	}
	if inHeader {
		if err := emit(KindHeader, "", header, nil, 1, lineNo, ""); err != nil {
			return err
		}
	}
	if len(current) > 0 { // a statement without its delimiter: the file is cut
		kind, key := Classify(current[0])
		if err := emit(kind, key, current, comments, start, lineNo, pos); err != nil {
			return err
		}
	}
	return emit(KindTrailer, "", trailer, nil, lineNo-len(trailer)+1, lineNo, "")
}
