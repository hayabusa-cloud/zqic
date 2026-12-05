// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zqic

import (
	"bytes"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Only u and i need values. Walk the enclosing Structured Fields grammar
// without allocating a dictionary or decoding unrelated values into objects.
func parseH3Priority(data []byte) (H3Priority, bool) {
	p := DefaultH3Priority()
	f := priorityField{data: bytes.TrimLeft(data, " ")}
	for f.pos < len(f.data) {
		key := f.key()
		if len(key) == 0 {
			return DefaultH3Priority(), false
		}
		var value []byte // an implicit dictionary member is Boolean true
		if f.take('=') {
			start := f.pos
			if !f.member() {
				return DefaultH3Priority(), false
			}
			value = f.data[start:f.pos]
		}
		if !f.params() {
			return DefaultH3Priority(), false
		}
		switch string(key) {
		case "u":
			p.Urgency = DefaultH3Priority().Urgency
			if len(value) > 0 && (digit(value[0]) || value[0] == '-') && bytes.IndexByte(value, '.') < 0 {
				// bare() already checked the integer syntax and its 15-digit bound.
				u, _ := strconv.ParseInt(string(value), 10, 64)
				if 0 <= u && u <= 7 {
					p.Urgency = uint8(u)
				}
			}
		case "i":
			p.Incremental = value == nil || string(value) == "?1"
		}
		f.skipOWS()
		if f.pos == len(f.data) {
			break
		}
		if !f.take(',') {
			return DefaultH3Priority(), false
		}
		f.skipOWS()
		if f.pos == len(f.data) {
			return DefaultH3Priority(), false
		}
	}
	return p, true
}

type priorityField struct {
	data []byte
	pos  int
}

func (f *priorityField) take(c byte) bool {
	if f.pos == len(f.data) || f.data[f.pos] != c {
		return false
	}
	f.pos++
	return true
}

func (f *priorityField) skipOWS() {
	for f.take(' ') || f.take('\t') {
	}
}

func lower(c byte) bool { return c >= 'a' && c <= 'z' }
func alpha(c byte) bool { return lower(c) || c >= 'A' && c <= 'Z' }
func digit(c byte) bool { return c >= '0' && c <= '9' }

func (f *priorityField) key() []byte {
	start := f.pos
	if start == len(f.data) || !lower(f.data[start]) && f.data[start] != '*' {
		return nil
	}
	f.pos++
	for f.pos < len(f.data) {
		b := f.data[f.pos]
		if !lower(b) && !digit(b) && strings.IndexByte("_-.*", b) < 0 {
			break
		}
		f.pos++
	}
	return f.data[start:f.pos]
}

func (f *priorityField) params() bool {
	for f.take(';') {
		for f.take(' ') {
		}
		if len(f.key()) == 0 || f.take('=') && !f.bare() {
			return false
		}
	}
	return true
}

func (f *priorityField) member() bool {
	if !f.take('(') {
		return f.bare()
	}
	for {
		for f.take(' ') {
		}
		if f.take(')') {
			return true
		}
		if !f.bare() || !f.params() || f.pos == len(f.data) || f.data[f.pos] != ' ' && f.data[f.pos] != ')' {
			return false
		}
	}
}

func (f *priorityField) digits() int {
	start := f.pos
	for f.pos < len(f.data) && digit(f.data[f.pos]) {
		f.pos++
	}
	return f.pos - start
}

func (f *priorityField) bare() bool {
	if f.pos == len(f.data) {
		return false
	}
	first := f.data[f.pos]
	switch {
	case first == '-' || digit(first) || first == '@':
		date := f.take('@')
		f.take('-')
		n := f.digits()
		if !date && f.take('.') {
			fraction := f.digits()
			return n >= 1 && n <= 12 && fraction >= 1 && fraction <= 3
		}
		return n >= 1 && n <= 15
	case first == '?':
		f.pos++
		return f.take('0') || f.take('1')
	case first == '"' || first == '%':
		display := f.take('%')
		return f.take('"') && f.quoted(display)
	case first == ':':
		f.pos++
		end := bytes.IndexByte(f.data[f.pos:], ':')
		if end < 0 {
			return false
		}
		encoded := f.data[f.pos : f.pos+end]
		f.pos += end + 1
		body := bytes.TrimRight(encoded, "=")
		padding := len(encoded) - len(body)
		for _, b := range body {
			if !alpha(b) && !digit(b) && b != '+' && b != '/' {
				return false
			}
		}
		return len(body)%4 != 1 && (padding == 0 || padding <= 2 && len(encoded)%4 == 0)
	case alpha(first) || first == '*':
		f.pos++
		for f.pos < len(f.data) {
			b := f.data[f.pos]
			if !alpha(b) && !digit(b) && strings.IndexByte("!#$%&'*+-.^_\x60|~:/", b) < 0 {
				break
			}
			f.pos++
		}
		return true
	}
	return false
}

// A display string uses percent-encoded UTF-8. Its quotes and backslashes
// have different escaping rules from an ordinary Structured Fields string.
func (f *priorityField) quoted(display bool) bool {
	var runeBytes [utf8.UTFMax]byte
	n := 0
	for f.pos < len(f.data) {
		b := f.data[f.pos]
		f.pos++
		switch {
		case b == '"':
			return n == 0
		case b < 0x20 || b > 0x7e:
			return false
		case !display && b == '\\':
			if !f.take('"') && !f.take('\\') {
				return false
			}
		case display:
			if b == '%' {
				if len(f.data)-f.pos < 2 {
					return false
				}
				hi := strings.IndexByte("0123456789abcdef", f.data[f.pos])
				lo := strings.IndexByte("0123456789abcdef", f.data[f.pos+1])
				if hi < 0 || lo < 0 {
					return false
				}
				b = byte(hi<<4 | lo)
				f.pos += 2
			}
			runeBytes[n] = b
			n++
			if utf8.FullRune(runeBytes[:n]) {
				if !utf8.Valid(runeBytes[:n]) {
					return false
				}
				n = 0
			}
		}
	}
	return false
}
