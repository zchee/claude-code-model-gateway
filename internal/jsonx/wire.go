// Copyright 2026 The claude-code-model-gateway Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package jsonx

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/text/encoding/unicode"
)

type wireContextKey struct{}

// WithWire returns a derived context carrying a decoded WireValue for read-only reuse across
// request stages. Callers retrieving it via WireFromContext must not mutate the returned
// WireValue or any of its slices.
func WithWire(ctx context.Context, v WireValue) context.Context {
	return context.WithValue(ctx, wireContextKey{}, v)
}

// WireFromContext returns the read-only WireValue attached by WithWire, if any.
func WireFromContext(ctx context.Context) (WireValue, bool) {
	if ctx == nil {
		return WireValue{}, false
	}
	v, ok := ctx.Value(wireContextKey{}).(WireValue)
	return v, ok
}

// WireValue represents a JavaScript JSON value. Kind selects the active field;
// null and the two booleans are represented by their token kinds alone.
// Text holds UTF-16 units, including any unpaired surrogate.
type WireValue struct {
	Kind     jsontext.Kind
	Text     []uint16
	Number   float64
	Elements []WireValue
	Members  []Member
}

// Member holds an object property with its UTF-16 name.
type Member struct {
	Name  []uint16
	Value WireValue
}

// DecodeWire parses exactly one document with Node's UTF-8 and JSON.parse semantics.
func DecodeWire(input []byte) (WireValue, error) {
	if !utf8.Valid(input) {
		var err error
		input, err = unicode.UTF8.NewDecoder().Bytes(input)
		if err != nil {
			return WireValue{}, err
		}
	}
	d := jsontext.NewDecoder(bytes.NewReader(input), jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	v, err := readWire(d)
	if err != nil {
		return WireValue{}, err
	}
	if _, err = d.ReadToken(); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("unexpected trailing JSON value")
		}
		return WireValue{}, err
	}
	return v, nil
}

const maxWireDepth = 10000 // jsontext's maximum number of open containers.

// WireDepthError reports that the wire document exceeds the tokenizer's nesting limit.
type WireDepthError struct{}

func (*WireDepthError) Error() string {
	return fmt.Sprintf("wire JSON exceeds %d nested containers", maxWireDepth)
}

func readWire(d *jsontext.Decoder) (WireValue, error) {
	v := WireValue{Kind: d.PeekKind()}
	switch v.Kind {
	case '{', '[':
		if d.StackDepth() >= maxWireDepth {
			return WireValue{}, &WireDepthError{}
		}
		if _, err := d.ReadToken(); err != nil {
			return WireValue{}, err
		}
		end := jsontext.Kind(']')
		if v.Kind == '{' {
			end = '}'
		}
		for kind := d.PeekKind(); kind != end; kind = d.PeekKind() {
			var name []uint16
			if v.Kind == '{' {
				if kind != '"' {
					_, err := d.ReadToken()
					return WireValue{}, cmp.Or(err, jsontext.ErrNonStringName)
				}
				key, err := d.ReadValue()
				if err != nil {
					return WireValue{}, err
				}
				name = readUnits(key)
			}
			item, err := readWire(d)
			if err != nil {
				return WireValue{}, err
			}
			if v.Kind == '[' {
				v.Elements = append(v.Elements, item)
				continue
			}
			v.Members = append(v.Members, Member{name, item})
		}
		v.Members = NormalizeMembers(v.Members)
		_, err := d.ReadToken()
		return v, err
	default:
		raw, err := d.ReadValue()
		if err != nil {
			return WireValue{}, err
		}
		switch v.Kind {
		case '"':
			v.Text = readUnits(raw)
		case '0':
			v.Number, err = strconv.ParseFloat(string(raw), 64)
			if errors.Is(err, strconv.ErrRange) {
				err = nil
			}
		}
		return v, err
	}
}

func isASCIIBytes(s []byte) bool {
	i := 0
	for ; i+8 <= len(s); i += 8 {
		if binary.LittleEndian.Uint64(s[i:])&0x8080808080808080 != 0 {
			return false
		}
	}
	for ; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// readUnits consumes a string already validated by jsontext. Decoding directly
// to Go runes would collapse an escaped lone surrogate into U+FFFD.
func readUnits(raw []byte) []uint16 {
	s := raw[1 : len(raw)-1]
	if len(s) == 0 {
		return nil
	}
	if bytes.IndexByte(s, '\\') < 0 && isASCIIBytes(s) {
		units := make([]uint16, len(s))
		for i, b := range s {
			units[i] = uint16(b)
		}
		return units
	}
	units := make([]uint16, 0, len(s))
	for len(s) > 0 {
		if s[0] != '\\' {
			if s[0] < utf8.RuneSelf {
				units = append(units, uint16(s[0]))
				s = s[1:]
				continue
			}
			r, n := utf8.DecodeRune(s)
			units = utf16.AppendRune(units, r)
			s = s[n:]
			continue
		}
		c := s[1]
		s = s[2:]
		switch c {
		case 'u':
			v, _ := strconv.ParseUint(string(s[:4]), 16, 16)
			units = append(units, uint16(v))
			s = s[4:]
			continue
		case 'b':
			c = '\b'
		case 'f':
			c = '\f'
		case 'n':
			c = '\n'
		case 'r':
			c = '\r'
		case 't':
			c = '\t'
		}
		units = append(units, uint16(c))
	}
	return units
}

func quoteUnits(dst []byte, units []uint16) []byte {
	dst = slices.Grow(dst, len(units)+2)
	dst = append(dst, '"')
	const hex = "0123456789abcdef"
	for i := 0; i < len(units); {
		if c := units[i]; c >= 0x20 && c < 0x80 && c != '"' && c != '\\' {
			start := i
			i++
			for i < len(units) {
				c := units[i]
				if c < 0x20 || c >= 0x80 || c == '"' || c == '\\' {
					break
				}
				i++
			}
			runLen := i - start
			dst = slices.Grow(dst, runLen)
			n := len(dst)
			dst = dst[:n+runLen]
			out := dst[n:]
			for j, uc := range units[start:i] {
				out[j] = byte(uc)
			}
			continue
		}
		u := rune(units[i])
		i++
		switch u {
		case '"', '\\':
			dst = append(dst, '\\', byte(u))
		case '\n':
			dst = append(dst, `\n`...)
		case '\t':
			dst = append(dst, `\t`...)
		case '\r':
			dst = append(dst, `\r`...)
		case '\b':
			dst = append(dst, `\b`...)
		case '\f':
			dst = append(dst, `\f`...)
		default:
			if utf16.IsSurrogate(u) && i < len(units) {
				if r := utf16.DecodeRune(u, rune(units[i])); r != utf8.RuneError {
					dst = utf8.AppendRune(dst, r)
					i++
					continue
				}
			}
			if u < 0x20 || utf16.IsSurrogate(u) {
				dst = append(dst, '\\', 'u', hex[(u>>12)&15], hex[(u>>8)&15], hex[(u>>4)&15], hex[u&15])
			} else {
				dst = utf8.AppendRune(dst, u)
			}
		}
	}
	return append(dst, '"')
}

func quoteUnitsLen(units []uint16) int {
	n := 2
	for i := 0; i < len(units); {
		if c := units[i]; c >= 0x20 && c < 0x80 && c != '"' && c != '\\' {
			start := i
			i++
			for i < len(units) {
				c := units[i]
				if c < 0x20 || c >= 0x80 || c == '"' || c == '\\' {
					break
				}
				i++
			}
			n += i - start
			continue
		}
		u := rune(units[i])
		i++
		switch u {
		case '"', '\\', '\n', '\t', '\r', '\b', '\f':
			n += 2
		default:
			if utf16.IsSurrogate(u) && i < len(units) {
				if r := utf16.DecodeRune(u, rune(units[i])); r != utf8.RuneError {
					n += utf8.RuneLen(r)
					i++
					continue
				}
			}
			if u < 0x20 || utf16.IsSurrogate(u) {
				n += 6
			} else {
				n += utf8.RuneLen(u)
			}
		}
	}
	return n
}

// propertyIndex puts non-indices after the largest JavaScript array index.
func propertyIndex(s []uint16) uint32 {
	if len(s) == 0 || len(s) > 10 || len(s) > 1 && s[0] == '0' {
		return math.MaxUint32
	}
	var n uint64
	for _, c := range s {
		if c < '0' || c > '9' {
			return math.MaxUint32
		}
		n = n*10 + uint64(c-'0')
	}
	return uint32(min(n, math.MaxUint32))
}

func appendNumber(dst []byte, n float64) []byte {
	switch {
	case math.IsNaN(n) || math.IsInf(n, 0):
		return append(dst, "null"...)
	case n == 0:
		return append(dst, '0')
	default:
		return jsontext.AppendFloat(dst, n, 64)
	}
}

func appendNumberLen(n float64) int {
	switch {
	case math.IsNaN(n) || math.IsInf(n, 0):
		return 4
	case n == 0:
		return 1
	default:
		var buf [40]byte
		return len(jsontext.AppendFloat(buf[:0], n, 64))
	}
}

func hasArrayIndex(name []uint16) bool {
	return len(name) > 0 && len(name) <= 10 && name[0] >= '0' && name[0] <= '9' && propertyIndex(name) != math.MaxUint32
}

func unitsKey(buf []byte, name []uint16) []byte {
	buf = slices.Grow(buf[:0], len(name)*2)
	for _, u := range name {
		buf = append(buf, byte(u), byte(u>>8))
	}
	return buf
}

func isNormalizedSmall(members []Member) bool {
	prevIdx := propertyIndex(members[0].Name)
	for i := 1; i < len(members); i++ {
		idx := propertyIndex(members[i].Name)
		if idx < prevIdx {
			return false
		}
		prevIdx = idx
		for j := range i {
			if slices.Equal(members[j].Name, members[i].Name) {
				return false
			}
		}
	}
	return true
}

// NormalizeMembers applies JSON.parse's object normalization to an owned slice in
// place and returns it: the first occurrence of a name fixes its position, the last
// occurrence supplies its value, and array-index names sort before all other names
// in numeric order. Names compare by exact UTF-16 code units. The result shares the
// input's backing array and the elements past its length are cleared, so the caller
// must own the slice and use only the result afterwards.
func NormalizeMembers(members []Member) []Member {
	if len(members) < 2 {
		return members
	}
	hasIndex := false
	if len(members) <= 16 {
		out := members[:0]
		for _, m := range members {
			pos := -1
			for j := range out {
				if slices.Equal(out[j].Name, m.Name) {
					pos = j
					break
				}
			}
			if pos >= 0 {
				out[pos].Value = m.Value
				continue
			}
			if hasArrayIndex(m.Name) {
				hasIndex = true
			}
			out = append(out, m)
		}
		clear(members[len(out):])
		if hasIndex && len(out) > 1 {
			slices.SortStableFunc(out, func(a, b Member) int { return cmp.Compare(propertyIndex(a.Name), propertyIndex(b.Name)) })
		}
		return out
	}
	positions := make(map[string]int, len(members))
	var keyBuf [128]byte
	kb := keyBuf[:0]
	out := members[:0]
	for _, m := range members {
		kb = unitsKey(kb, m.Name)
		if pos, ok := positions[string(kb)]; ok {
			out[pos].Value = m.Value
			continue
		}
		positions[string(kb)] = len(out)
		if hasArrayIndex(m.Name) {
			hasIndex = true
		}
		out = append(out, m)
	}
	clear(members[len(out):])
	if hasIndex && len(out) > 1 {
		slices.SortStableFunc(out, func(a, b Member) int { return cmp.Compare(propertyIndex(a.Name), propertyIndex(b.Name)) })
	}
	return out
}

// MarshalJSON encodes a wire tree embedded in a typed state record.
func (v WireValue) MarshalJSON() ([]byte, error) { return EncodeWire(v) }

// EncodeWire emits compact JSON.stringify bytes without a trailing newline.
func EncodeWire(value WireValue) ([]byte, error) { return appendWire(nil, value, 0) }

// EncodedLen returns the exact byte length of EncodeWire(value) without allocating output buffers.
func EncodedLen(value WireValue) (int, error) { return encodedLen(value, 0) }

func encodedLen(v WireValue, depth int) (int, error) {
	if depth >= maxWireDepth && (v.Kind == '[' || v.Kind == '{') {
		return 0, &WireDepthError{}
	}
	switch v.Kind {
	case 'n', 't':
		return 4, nil
	case 'f':
		return 5, nil
	case '"':
		return quoteUnitsLen(v.Text), nil
	case '0':
		return appendNumberLen(v.Number), nil
	case '[':
		total := 2
		for i, el := range v.Elements {
			if i != 0 {
				total++
			}
			n, err := encodedLen(el, depth+1)
			if err != nil {
				return 0, err
			}
			total += n
		}
		return total, nil
	case '{':
		members := v.Members
		if len(members) >= 2 && (len(members) > 16 || !isNormalizedSmall(members)) {
			members = NormalizeMembers(slices.Clone(members))
		}
		total := 2
		for i, m := range members {
			if i != 0 {
				total++
			}
			total += quoteUnitsLen(m.Name) + 1
			n, err := encodedLen(m.Value, depth+1)
			if err != nil {
				return 0, err
			}
			total += n
		}
		return total, nil
	default:
		return 0, fmt.Errorf("unknown JSON kind %q", v.Kind)
	}
}

func appendWire(dst []byte, v WireValue, depth int) ([]byte, error) {
	if depth >= maxWireDepth && (v.Kind == '[' || v.Kind == '{') {
		return nil, &WireDepthError{}
	}
	switch v.Kind {
	case 'n':
		return append(dst, "null"...), nil
	case 't':
		return append(dst, "true"...), nil
	case 'f':
		return append(dst, "false"...), nil
	case '"':
		return quoteUnits(dst, v.Text), nil
	case '0':
		return appendNumber(dst, v.Number), nil
	case '[':
		dst = append(dst, '[')
		for i, el := range v.Elements {
			if i != 0 {
				dst = append(dst, ',')
			}
			var err error
			dst, err = appendWire(dst, el, depth+1)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case '{':
		members := NormalizeMembers(slices.Clone(v.Members))
		dst = append(dst, '{')
		for i, m := range members {
			if i != 0 {
				dst = append(dst, ',')
			}
			dst = quoteUnits(dst, m.Name)
			dst = append(dst, ':')
			var err error
			dst, err = appendWire(dst, m.Value, depth+1)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	default:
		return nil, fmt.Errorf("unknown JSON kind %q", v.Kind)
	}
}
