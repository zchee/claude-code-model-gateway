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

package wiring

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

// RewriteReadinessHooks rewrites only owned readiness-hook entries in data to exec form.
func RewriteReadinessHooks(gatewayHome string, data []byte) ([]byte, error) {
	doc, err := parseDocument(data)
	if err != nil {
		return nil, err
	}
	if doc.root.Kind != '{' {
		return nil, errors.New("settings must be a JSON object")
	}
	forms, err := hookFormsForHome(gatewayHome)
	if err != nil {
		return nil, err
	}
	if !forms.hasAnyOwned(doc.root) {
		return bytes.Clone(data), nil
	}
	edits, err := forms.sync(doc.root, true)
	if err != nil {
		return nil, err
	}
	if len(edits) == 0 {
		return bytes.Clone(data), nil
	}
	if err := doc.edit(edits...); err != nil {
		return nil, err
	}
	return doc.data, nil
}

// RestoreReadinessHooks undoes the readiness-hook rewrite in cur, the settings file as rollback finds it, given
// before and after, the file as migration found it and as migration wrote it. Byte-identical cur and after give
// before back verbatim.
//
// Otherwise cur's top-level hooks member is compared with after's as JSON values in which the order of the members
// inside every object is ignored, at every depth. Everything else counts: member names and values, the length and
// the element order of every array, and whether the hooks member is there at all. Any difference is a conflict.
//
// When the two are equal, only the bytes of cur's hooks member change; every other byte of cur is kept as written:
// added, changed and removed members, their order, whitespace and repeated member names. When before has a hooks
// member, the value written is exactly the bytes of before's hooks value, neither re-encoded, re-indented nor given
// other line endings, and placed where cur's value was or, when cur has none, after cur's last member as the
// settings editor adds a member. When before has none, the bytes from the first byte of the member's name through
// the last byte of its value are removed together with one separator comma, the one after the value when another
// member follows, otherwise the one before the name, and none when hooks is the only member; the whitespace on both
// sides of a removed comma stays.
//
// When neither cur nor before has a hooks member, cur is returned as it is. Otherwise, with the hooks equal, cur is
// first checked as the settings editor checks a file it edits: a file that names the top-level hooks member twice,
// even when an earlier, shadowed hooks member names a member twice, or whose root object has a member name with
// invalid UTF-8, returns the editor's error. Then an object anywhere inside cur's hooks that names one member twice
// with values that differ under the comparison above is a conflict, even when the last value equals after, because
// a reader that keeps the first value sees another file. Member names are told apart by UTF-16 code units, as the
// decoder tells them apart.
//
// A conflict returns no bytes, false and a nil error, and the inputs are never modified.
func RestoreReadinessHooks(gatewayHome string, cur, before, after []byte) ([]byte, bool, error) {
	_ = gatewayHome
	if bytes.Equal(cur, after) {
		return bytes.Clone(before), true, nil
	}
	curDoc, err := parseDocument(cur)
	if err != nil {
		return nil, false, err
	}
	beforeDoc, err := parseDocument(before)
	if err != nil {
		return nil, false, err
	}
	afterDoc, err := parseDocument(after)
	if err != nil {
		return nil, false, err
	}
	if curDoc.root.Kind != '{' || beforeDoc.root.Kind != '{' || afterDoc.root.Kind != '{' {
		return nil, false, errors.New("settings must be a JSON object")
	}
	ids := identities{ids: make(map[string]int)}
	curRoot, err := ids.root(curDoc.data, true)
	if err != nil {
		return nil, false, err
	}
	afterRoot, err := ids.root(afterDoc.data, true)
	if err != nil {
		return nil, false, err
	}
	curHooks, afterHooks := curRoot.hooks(), afterRoot.hooks()
	if (curHooks == nil) != (afterHooks == nil) || (curHooks != nil && curHooks.id != afterHooks.id) {
		return nil, false, nil
	}
	beforeRoot, err := ids.root(beforeDoc.data, false)
	if err != nil {
		return nil, false, err
	}
	beforeHooks := beforeRoot.hooks()
	if curHooks == nil && beforeHooks == nil {
		return curDoc.data, true, nil
	}
	if curRoot.refusal != nil {
		return nil, false, curRoot.refusal
	}
	if curRoot.ambiguous {
		return nil, false, nil
	}
	if beforeHooks == nil {
		return curRoot.without(curRoot.last), true, nil
	}
	value := beforeRoot.src[beforeHooks.value:beforeHooks.end]
	if curHooks == nil {
		return curRoot.with(value), true, nil
	}
	data, at := curRoot.data, curRoot.base
	return slices.Concat(data[:at+curHooks.value], value, data[at+curHooks.end:]), true, nil
}

// settingsRoot locates the members of a settings document's root object. Offsets count from the end of the leading
// byte-order mark, which base holds the length of.
type settingsRoot struct {
	data, src []byte
	base      int
	// start is the offset of the opening brace and end the offset just after the closing brace.
	start, end int
	members    []rootMember
	// last is the index of the last member named hooks, the one JSON.parse reads, or -1.
	last int
	// refusal is the error with which the settings editor refuses to edit the hooks member.
	refusal error
	// ambiguous is set when an object inside a hooks value names a member twice with different values.
	ambiguous bool
}

// rootMember is one member of the root object: the offset of its name, the offsets at which its value starts and
// ends, and, for a hooks value that was walked, the value's number.
type rootMember struct {
	name, value, end, id int
}

func (r *settingsRoot) hooks() *rootMember {
	if r.last < 0 {
		return nil
	}
	return &r.members[r.last]
}

// without returns the document with member i removed: the bytes from its name through its value, and one separator
// comma, the one after the value when another member follows, otherwise the one before the name, and none when the
// member is the only one. All whitespace stays.
func (r *settingsRoot) without(i int) []byte {
	m, at := r.members[i], r.base
	switch {
	case i+1 < len(r.members):
		comma := m.end + bytes.IndexByte(r.src[m.end:r.members[i+1].name], ',')
		return slices.Concat(r.data[:at+m.name], r.data[at+m.end:at+comma], r.data[at+comma+1:])
	case i > 0:
		prev := r.members[i-1].end
		comma := prev + bytes.IndexByte(r.src[prev:m.name], ',')
		return slices.Concat(r.data[:at+comma], r.data[at+comma+1:at+m.name], r.data[at+m.end:])
	default:
		return slices.Concat(r.data[:at+m.name], r.data[at+m.end:])
	}
}

// with returns the document with a hooks member holding value added after the last member, placed and separated as
// the settings editor adds a member to the root object: a comma when other members exist, a line break and two
// spaces before the name, and a line break before the closing brace when none follows the new member. The line
// breaks are CRLF when every line break of the document is. value is written as it is.
func (r *settingsRoot) with(value []byte) []byte {
	lineEnd := "\n"
	crlf := bytes.Count(r.src, []byte("\r\n"))
	if crlf > 0 && bytes.Count(r.src, []byte("\r")) == crlf && bytes.Count(r.src, []byte("\n")) == crlf {
		lineEnd = "\r\n"
	}
	at := r.start + 1
	var member []byte
	if n := len(r.members); n > 0 {
		at = r.members[n-1].end
		member = append(member, ',')
	}
	member = append(member, lineEnd+`  "hooks": `...)
	member = append(member, value...)
	if !bytes.Contains(r.src[at:r.end-1], []byte("\n")) {
		member = append(member, lineEnd...)
	}
	return slices.Concat(r.data[:r.base+at], member, r.data[r.base+at:])
}

// identities numbers JSON values so that two values share a number exactly when they are equal with the order of
// the members inside every object ignored. Member names and strings compare by UTF-16 code units, numbers as float64
// values with -0 equal to 0, and the length and element order of every array count. An object that names a member
// twice is numbered by the last value, as JSON.parse reads it.
//
// A value's number is found by a key spelled from its kind and its own text or the numbers of its parts, so each
// token is read once whatever its depth, and two values get one number only when their keys are equal byte for byte.
type identities struct {
	ids     map[string]int
	key     []byte
	members []namedValue
	elems   []int
}

// namedValue is one member of an object being read: the numbers of its name and of its value.
type namedValue struct{ name, value int }

// root locates the members of the root object of the settings document data. With walk set, every hooks value is
// numbered and checked for an object that names a member twice with different values; other values are only
// located.
func (v *identities) root(data []byte, walk bool) (settingsRoot, error) {
	src := stripLeadingBOM(data)
	r := settingsRoot{data: data, src: src, base: len(data) - len(src), last: -1}
	d := jsontext.NewDecoder(bytes.NewReader(src), jsontext.AllowInvalidUTF8(true), jsontext.AllowDuplicateNames(true))
	if _, err := d.ReadToken(); err != nil {
		return r, err
	}
	r.start = int(d.InputOffset()) - 1
	v.key = append(v.key[:0], `"hooks`...)
	hooks := v.intern()
	for d.PeekKind() != '}' {
		raw, err := d.ReadValue()
		if err != nil {
			return r, err
		}
		m := rootMember{name: int(d.InputOffset()) - len(raw)}
		valid := utf8.Valid(raw)
		name, err := v.text(raw)
		if err != nil {
			return r, err
		}
		if name == hooks && walk {
			m.id, m.value, err = v.value(d, &r.ambiguous)
		} else {
			var value jsontext.Value
			value, err = d.ReadValue()
			m.value = int(d.InputOffset()) - len(value)
		}
		if err != nil {
			return r, err
		}
		m.end = int(d.InputOffset())
		// The editor reads the root members in order and stops at the first name it cannot match or finds twice.
		if r.refusal == nil {
			switch {
			case !valid:
				r.refusal = fmt.Errorf("settings %s: %w", pointer("hooks"), &jsonx.InvalidMemberNameError{})
			case name == hooks && r.last >= 0:
				r.refusal = fmt.Errorf("settings %s: duplicate owned key %q", pointer("hooks"), "hooks")
			}
		}
		if name == hooks {
			r.last = len(r.members)
		}
		r.members = append(r.members, m)
	}
	if _, err := d.ReadToken(); err != nil {
		return r, err
	}
	r.end = int(d.InputOffset())
	return r, nil
}

// value numbers the next value of d and returns its number and the offset at which it starts. It sets *ambiguous
// when an object inside the value names a member twice with values of different numbers.
func (v *identities) value(d *jsontext.Decoder, ambiguous *bool) (int, int, error) {
	kind := d.PeekKind()
	if kind != '{' && kind != '[' {
		raw, err := d.ReadValue()
		if err != nil {
			return 0, 0, err
		}
		start := int(d.InputOffset()) - len(raw)
		switch kind {
		case '"':
			id, err := v.text(raw)
			return id, start, err
		case '0':
			n, err := strconv.ParseFloat(string(raw), 64)
			if err != nil && !errors.Is(err, strconv.ErrRange) {
				return 0, 0, err
			}
			if n == 0 {
				n = 0 // -0 equals 0, as JavaScript's === has it.
			}
			v.key = binary.BigEndian.AppendUint64(append(v.key[:0], '0'), math.Float64bits(n))
		default:
			v.key = append(v.key[:0], byte(kind))
		}
		return v.intern(), start, nil
	}
	if _, err := d.ReadToken(); err != nil {
		return 0, 0, err
	}
	start := int(d.InputOffset()) - 1
	if kind == '[' {
		base := len(v.elems)
		for d.PeekKind() != ']' {
			id, _, err := v.value(d, ambiguous)
			if err != nil {
				return 0, 0, err
			}
			v.elems = append(v.elems, id)
		}
		v.key = append(v.key[:0], '[')
		for _, id := range v.elems[base:] {
			v.key = binary.AppendUvarint(v.key, uint64(id))
		}
		v.elems = v.elems[:base]
	} else {
		base := len(v.members)
		for d.PeekKind() != '}' {
			raw, err := d.ReadValue()
			if err != nil {
				return 0, 0, err
			}
			name, err := v.text(raw)
			if err != nil {
				return 0, 0, err
			}
			value, _, err := v.value(d, ambiguous)
			if err != nil {
				return 0, 0, err
			}
			v.members = append(v.members, namedValue{name, value})
		}
		// A stable sort keeps the members of one name in document order, so the last of them is the one JSON.parse
		// reads.
		members := v.members[base:]
		slices.SortStableFunc(members, func(a, b namedValue) int { return cmp.Compare(a.name, b.name) })
		v.key = append(v.key[:0], '{')
		for i, m := range members {
			if i+1 < len(members) && members[i+1].name == m.name {
				if members[i+1].value != m.value {
					*ambiguous = true
				}
				continue
			}
			v.key = binary.AppendUvarint(binary.AppendUvarint(v.key, uint64(m.name)), uint64(m.value))
		}
		v.members = v.members[:base]
	}
	if _, err := d.ReadToken(); err != nil {
		return 0, 0, err
	}
	return v.intern(), start, nil
}

// text numbers the JSON string raw by its UTF-16 code units, spelled as wtf8 spells them. A string without an escape
// and with valid UTF-8 already is that spelling; any other string is decoded as the document decoder decodes it, so
// two strings that differ only in an unpaired surrogate stay apart.
func (v *identities) text(raw []byte) (int, error) {
	v.key = append(v.key[:0], '"')
	if inner := raw[1 : len(raw)-1]; bytes.IndexByte(inner, '\\') < 0 && utf8.Valid(inner) {
		v.key = append(v.key, inner...)
		return v.intern(), nil
	}
	s, ok := decodeRawKey(raw)
	if !ok {
		return 0, errors.New("settings string is not a JSON string")
	}
	v.key = append(v.key, s...)
	return v.intern(), nil
}

// intern returns the number of the value whose key v.key holds, giving a new key the next number.
func (v *identities) intern() int {
	if id, ok := v.ids[string(v.key)]; ok {
		return id
	}
	id := len(v.ids)
	v.ids[string(v.key)] = id
	return id
}

func hookFormsForHome(gatewayHome string) (hookForms, error) {
	if gatewayHome == "" {
		return hookForms{}, errors.New("gateway home is empty")
	}
	if !utf8.ValidString(gatewayHome) {
		return hookForms{}, fmt.Errorf("gateway home %q is not valid UTF-8", gatewayHome)
	}
	forms := hookForms{
		bin:    filepath.Join(gatewayHome, "bin", "model-gateway"),
		legacy: `node "` + filepath.Join(gatewayHome, "model-gateway.js") + `" ` + readinessArg,
	}
	if !filepath.IsAbs(forms.bin) {
		forms.noEmit = fmt.Errorf("gateway home %q is not absolute; the readiness hook must name the absolute gateway binary", gatewayHome)
	}
	return forms, nil
}
