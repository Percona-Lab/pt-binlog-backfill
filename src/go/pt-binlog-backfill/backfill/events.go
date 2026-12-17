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
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
)

// Binary log event types and sizes.
const (
	FormatDescriptionEvent = 15
	TableMapEvent          = 19
	EventHeaderLen         = 19
)

// BinlogMagic starts every binary log file.
var BinlogMagic = []byte("\xfebin")

func isWrite(t byte) bool  { return t == 23 || t == 30 }
func isUpdate(t byte) bool { return t == 24 || t == 31 || t == 39 } // v1, v2, PARTIAL_UPDATE_ROWS
func isDelete(t byte) bool { return t == 25 || t == 32 }

// Change types.
const (
	Insert = 'I'
	Update = 'U'
	Delete = 'D'
)

// TypeNames names the change types.
var TypeNames = map[byte]string{Insert: "insert", Update: "update", Delete: "delete"}

// Pair is a table and a change type.
type Pair struct {
	Table string
	Kind  byte
}

// BlockInfo is what a BINLOG block holds.
type BlockInfo struct {
	FDE           bool
	ServerID      uint32
	ServerVersion string
	Tables        []string          // db.table, in order
	Columns       map[string][]byte // db.table -> column types, as the table map event gives them
	Events        map[Pair]int      // rows events per table and change type
	Raw           []byte
}

// blockBytes decodes the base64 lines of a BINLOG statement into raw event bytes.
func blockBytes(lines []string) ([]byte, error) {
	var raw bytes.Buffer
	var chunk strings.Builder
	flush := func() error {
		if chunk.Len() == 0 {
			return nil
		}
		b, err := base64.StdEncoding.DecodeString(chunk.String())
		if err != nil {
			return err
		}
		raw.Write(b)
		chunk.Reset()
		return nil
	}
	for _, line := range lines[1:] {
		text := strings.TrimSpace(line)
		if strings.HasPrefix(text, "'") {
			break
		}
		chunk.WriteString(text)
		if strings.HasSuffix(text, "=") { // mysqlbinlog encodes each event on its own
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return raw.Bytes(), nil
}

type event struct {
	typ  byte
	data []byte // header and body
}

func iterEvents(raw []byte) []event {
	var out []event
	for off := 0; off+EventHeaderLen <= len(raw); {
		size := int(binary.LittleEndian.Uint32(raw[off+9:]))
		if size < EventHeaderLen || off+size > len(raw) {
			break
		}
		out = append(out, event{raw[off+4], raw[off : off+size]})
		off += size
	}
	return out
}

// ParseBlock decodes a BINLOG statement.
func ParseBlock(lines []string, keepRaw bool) (*BlockInfo, error) {
	raw, err := blockBytes(lines)
	if err != nil {
		return nil, fmt.Errorf("bad BINLOG block: %w", err)
	}
	info := &BlockInfo{Columns: map[string][]byte{}, Events: map[Pair]int{}}
	if keepRaw {
		info.Raw = raw
	}
	tableIDs := map[uint64]string{}
	for _, ev := range iterEvents(raw) {
		body := ev.data[EventHeaderLen:]
		switch {
		case ev.typ == FormatDescriptionEvent:
			info.FDE = true
			info.ServerID = binary.LittleEndian.Uint32(ev.data[5:])
			if len(body) >= 52 {
				info.ServerVersion = string(bytes.SplitN(body[2:52], []byte{0}, 2)[0])
			}
		case ev.typ == TableMapEvent && len(body) > 10:
			id := uint48(body)
			dbLen := int(body[8])
			if 9+dbLen+2 > len(body) {
				continue
			}
			db := string(body[9 : 9+dbLen])
			p := 9 + dbLen + 1
			nameLen := int(body[p])
			if p+1+nameLen > len(body) {
				continue
			}
			table := db + "." + string(body[p+1:p+1+nameLen])
			tableIDs[id] = table
			if !contains(info.Tables, table) {
				info.Tables = append(info.Tables, table)
			}
			if _, ok := info.Columns[table]; !ok {
				if types, err := TableMapColumns(body, p+1+nameLen+1); err == nil {
					info.Columns[table] = types
				}
			}
		case (isWrite(ev.typ) || isUpdate(ev.typ) || isDelete(ev.typ)) && len(body) >= 6:
			table, ok := tableIDs[uint48(body)]
			if !ok {
				table = "unknown.unknown"
			}
			kind := byte(Delete)
			if isWrite(ev.typ) {
				kind = Insert
			} else if isUpdate(ev.typ) {
				kind = Update
			}
			info.Events[Pair{table, kind}]++
		}
	}
	return info, nil
}

// Pairs gives the table and change type pairs of a block, sorted.
func (b *BlockInfo) Pairs() []Pair {
	out := make([]Pair, 0, len(b.Events))
	for p := range b.Events {
		out = append(out, p)
	}
	sortPairs(out)
	return out
}

func uint48(b []byte) uint64 {
	var v uint64
	for i := 5; i >= 0; i-- {
		v = v<<8 | uint64(b[i])
	}
	return v
}

// typeMetadataLen is the number of metadata bytes per column type in a table map event.
var typeMetadataLen = map[byte]int{4: 1, 5: 1, 252: 1, 255: 1, 245: 1, 242: 1, 17: 1, 18: 1, 19: 1, 15: 2, 253: 2,
	16: 2, 246: 2, 254: 2, 247: 2, 248: 2}

// BinlogTypeNames names the column types of a table map event.
var BinlogTypeNames = map[byte]string{
	0: "DECIMAL", 1: "TINYINT", 2: "SMALLINT", 3: "INT", 4: "FLOAT", 5: "DOUBLE", 7: "TIMESTAMP", 8: "BIGINT",
	9: "MEDIUMINT", 10: "DATE", 11: "TIME", 12: "DATETIME", 13: "YEAR", 14: "DATE", 15: "VARCHAR", 16: "BIT",
	17: "TIMESTAMP", 18: "DATETIME", 19: "TIME", 242: "VECTOR", 245: "JSON", 246: "DECIMAL", 247: "ENUM", 248: "SET",
	249: "BLOB/TEXT", 250: "BLOB/TEXT", 251: "BLOB/TEXT", 252: "BLOB/TEXT", 253: "VARCHAR", 254: "CHAR",
	255: "GEOMETRY",
}

var (
	blobTypes     = set("tinytext", "text", "mediumtext", "longtext", "tinyblob", "blob", "mediumblob", "longblob")
	geometryTypes = set("geometry", "point", "linestring", "polygon", "multipoint", "multilinestring",
		"multipolygon", "geomcollection", "geometrycollection")
	// TypeMatches gives the information_schema DATA_TYPEs each binlog column type can be.
	TypeMatches = map[byte]map[string]bool{
		0: set("decimal"), 246: set("decimal"), 1: set("tinyint"), 2: set("smallint"), 9: set("mediumint"),
		3: set("int"), 8: set("bigint"), 4: set("float"), 5: set("double"), 7: set("timestamp"),
		17: set("timestamp"), 10: set("date"), 14: set("date"), 11: set("time"), 19: set("time"),
		12: set("datetime"), 18: set("datetime"), 13: set("year"), 15: set("varchar", "varbinary"),
		253: set("varchar", "varbinary"), 16: set("bit"), 245: set("json"), 247: set("enum"), 248: set("set"),
		254: set("char", "binary"), 249: blobTypes, 250: blobTypes, 251: blobTypes, 252: blobTypes,
		255: geometryTypes, 242: set("vector"),
	}
)

func packedInt(data []byte, pos int) (uint64, int, error) {
	if pos >= len(data) {
		return 0, pos, errors.New("short packed integer")
	}
	first := data[pos]
	if first < 251 {
		return uint64(first), pos + 1, nil
	}
	size := map[byte]int{252: 2, 253: 3, 254: 8}[first]
	if size == 0 || pos+1+size > len(data) {
		return 0, pos, errors.New("bad packed integer")
	}
	var v uint64
	for i := size; i >= 1; i-- {
		v = v<<8 | uint64(data[pos+i])
	}
	return v, pos + 1 + size, nil
}

// TableMapColumns gives the column types of a table map event body, from the column count at pos. CHAR columns
// that are really ENUM or SET get those types (from the metadata).
func TableMapColumns(body []byte, pos int) ([]byte, error) {
	count, pos, err := packedInt(body, pos)
	if err != nil {
		return nil, err
	}
	if pos+int(count) > len(body) {
		return nil, errors.New("short table map event")
	}
	types := append([]byte(nil), body[pos:pos+int(count)]...)
	pos += int(count)
	if _, pos, err = packedInt(body, pos); err != nil {
		return nil, err
	}
	for i, t := range types {
		if t == 254 && pos < len(body) { // STRING: the real type is in the first metadata byte
			if real := body[pos] | 0x30; real == 247 || real == 248 {
				types[i] = real
			}
		}
		pos += typeMetadataLen[t]
	}
	return types, nil
}
