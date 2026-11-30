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

package main

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// rehEvPrivTOriginal is a complete private bootstrap record with its final line feed. Its timestamp is a fixed
// synthetic value, not a measured time; the source commit, source tree and plugin tree are the pinned IDs.
const rehEvPrivTOriginal = `{"schema":1,"revision":"0123456789abcdef0123456789abcdef01234567","sourceCommit":"a8501f25175572071a0d085d34346dcf67e49b23","sourceTree":"22be5dae8859c7307906f938fa364b7ffadf006c","pluginTree":"aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a","runner":"ubuntu-26.04","os":"Linux","runId":7,"attempt":2,"measuredAt":"2000-01-01T00:00:00Z","go":"go1.26.0","node":"v24.11.1","ajv":"8.20.0","stage":{"dev":9,"ino":10},"recipe":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","test":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","transport":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","filter":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd","uid":1001}` + "\n"

// rehEvPrivTOriginalReordered holds the same keys and values as rehEvPrivTOriginal in another order, written by hand
// rather than derived from it, including the order of the two stage keys.
const rehEvPrivTOriginalReordered = `{"uid":1001,"filter":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd","transport":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","test":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","stage":{"ino":10,"dev":9},"ajv":"8.20.0","node":"v24.11.1","go":"go1.26.0","measuredAt":"2000-01-01T00:00:00Z","attempt":2,"runId":7,"os":"Linux","runner":"ubuntu-26.04","pluginTree":"aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a","sourceTree":"22be5dae8859c7307906f938fa364b7ffadf006c","sourceCommit":"a8501f25175572071a0d085d34346dcf67e49b23","revision":"0123456789abcdef0123456789abcdef01234567","schema":1}` + "\n"

// rehEvPrivTWantOriginal returns the record both spellings above denote, written field by field.
func rehEvPrivTWantOriginal() privateOriginal {
	return privateOriginal{
		Schema:       1,
		Revision:     "0123456789abcdef0123456789abcdef01234567",
		SourceCommit: "a8501f25175572071a0d085d34346dcf67e49b23",
		SourceTree:   "22be5dae8859c7307906f938fa364b7ffadf006c",
		PluginTree:   "aaf4f26b527c2ff08dbc47707a5f69e6ec2cf40a",
		Runner:       "ubuntu-26.04",
		OS:           "Linux",
		RunID:        7,
		Attempt:      2,
		MeasuredAt:   "2000-01-01T00:00:00Z",
		Go:           "go1.26.0",
		Node:         "v24.11.1",
		Ajv:          "8.20.0",
		StageDev:     9,
		StageIno:     10,
		Recipe:       "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Test:         "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Transport:    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		Filter:       "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		UID:          1001,
	}
}

// rehEvPrivTEmptyDigest is the SHA-256 of zero bytes, and rehEvPrivTXDigest the SHA-256 of the one byte "x".
const (
	rehEvPrivTEmptyDigest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	rehEvPrivTXDigest     = "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881"
)

// rehEvPrivTRef is a typed reference to the empty stream with its final line feed, and rehEvPrivTRefReordered the
// same reference with its keys in another order, written by hand.
const (
	rehEvPrivTRef          = `{"kind":"stream","digest":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","size":0}` + "\n"
	rehEvPrivTRefReordered = `{"size":0,"digest":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","kind":"stream"}` + "\n"
)

// rehEvPrivTEsc returns the six wire bytes of the JSON unicode escape of the four hexadecimal digits: a backslash,
// the letter u and the digits. The backslash comes from a hexadecimal byte escape, so that no tool that rewrites
// unicode escapes in source text can collapse the wire spelling into the character it denotes;
// rehEvPrivTGuardEscape checks the bytes.
func rehEvPrivTEsc(digits string) string { return "\x5c" + "u" + digits }

// rehEvPrivTGuardEscape stops the row when rehEvPrivTEsc does not give the expected six bytes, compared one by one.
func rehEvPrivTGuardEscape(t *testing.T) {
	t.Helper()
	if want := []byte{0x5c, 0x75, 0x30, 0x30, 0x37, 0x33}; !bytes.Equal([]byte(rehEvPrivTEsc("0073")), want) {
		t.Fatalf("fixture fault: the escape of s is %q, want the bytes % x", rehEvPrivTEsc("0073"), want)
	}
}

// rehEvPrivTEdit replaces the one occurrence of old in a literal with new.
type rehEvPrivTEdit struct{ old, new string }

// rehEvPrivTApply applies each edit to s. An edit whose old text does not occur exactly once is a fault of the row's
// fixture, not of the unit, so the row stops before any call.
func rehEvPrivTApply(t *testing.T, s string, edits ...rehEvPrivTEdit) string {
	t.Helper()
	for _, e := range edits {
		if n := strings.Count(s, e.old); n != 1 {
			t.Fatalf("fixture fault: %q occurs %d times in the literal, want once", e.old, n)
		}
		s = strings.Replace(s, e.old, e.new, 1)
	}
	return s
}

// rehEvPrivTRecover runs call on the calling goroutine and reports whether it returned. A panic fails the row (the
// declarations panic until the unit exists) and is never taken as the refusal a row expects.
func rehEvPrivTRecover(t *testing.T, what string, call func()) (returned bool) {
	t.Helper()
	defer func() {
		if v := recover(); v != nil {
			t.Errorf("%s panicked: %v", what, v)
			returned = false
		}
	}()
	call()
	return true
}

// rehEvPrivTParse calls parse on a private copy of input. It fails the row when the call panics or writes to the
// bytes it borrows, and then overwrites the copy, so a result that still aliases the input shows the overwrite when
// the caller compares it.
func rehEvPrivTParse[T any](t *testing.T, what string, input []byte, parse func([]byte) (T, error)) (got T, returned bool, err error) {
	t.Helper()
	buf := bytes.Clone(input)
	if !rehEvPrivTRecover(t, what, func() { got, err = parse(buf) }) {
		return got, false, nil
	}
	if !bytes.Equal(buf, input) {
		t.Errorf("%s wrote to the bytes it borrows:\n got %q\nwant %q", what, buf, input)
	}
	for i := range buf {
		buf[i] = 0xff
	}
	return got, true, err
}

// rehEvPrivTOriginalCase is one input of parsePrivateOriginal: the literal changed by edits, or base when it is set.
// A nil want means the input must be refused.
type rehEvPrivTOriginalCase struct {
	base  string
	edits []rehEvPrivTEdit
	// wire is a byte sequence the input must contain, checked before the call, for edits whose point is a spelling
	// that a Go string escape would otherwise collapse.
	wire string
	want *privateOriginal
	// escapedControl, when set on a refusal, is a second control: the literal changed by these edits must be
	// admitted as the unchanged record, so the refusal cannot be met by refusing every escaped key.
	escapedControl []rehEvPrivTEdit
}

func rehEvPrivTOriginalWith(edit func(*privateOriginal)) *privateOriginal {
	want := rehEvPrivTWantOriginal()
	edit(&want)
	return &want
}

func TestPrivateEvidenceSchema(t *testing.T) {
	rehEvPrivTGuardEscape(t)
	const (
		revision = `"revision":"0123456789abcdef0123456789abcdef01234567"`
		recipe   = `"recipe":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"`
		test     = `"test":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"`
		filter   = `"filter":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"`
		last     = `"uid":1001}` + "\n"
	)
	edit := func(old, new string) []rehEvPrivTEdit { return []rehEvPrivTEdit{{old, new}} }
	tests := map[string]rehEvPrivTOriginalCase{
		"success: the literal record": {
			want: new(rehEvPrivTWantOriginal()),
		},
		"success: the same keys in another order": {
			base: rehEvPrivTOriginalReordered,
			want: new(rehEvPrivTWantOriginal()),
		},
		// Catches a parser that treats a zero device as absent: only the inode must be positive.
		"success: stage device zero": {
			edits: edit(`"dev":9`, `"dev":0`),
			want:  rehEvPrivTOriginalWith(func(o *privateOriginal) { o.StageDev = 0 }),
		},
		"success: run ID at the largest uint64": {
			edits: edit(`"runId":7`, `"runId":18446744073709551615`),
			want:  rehEvPrivTOriginalWith(func(o *privateOriginal) { o.RunID = 18446744073709551615 }),
		},
		"success: uid at the largest uint32": {
			edits: edit(`"uid":1001`, `"uid":4294967295`),
			want:  rehEvPrivTOriginalWith(func(o *privateOriginal) { o.UID = 4294967295 }),
		},
		"success: os outside the basic multilingual plane": {
			edits: edit(`"os":"Linux"`, `"os":"😀"`),
			want:  rehEvPrivTOriginalWith(func(o *privateOriginal) { o.OS = "\U0001F600" }),
		},
		// The paired surrogate escape decodes to the same scalar value as the raw character above; it stands beside
		// the lone surrogate row, which differs only in the missing low half.
		"success: os as an escaped surrogate pair": {
			edits: edit(`"os":"Linux"`, `"os":"`+rehEvPrivTEsc("d83d")+rehEvPrivTEsc("de00")+`"`),
			wire:  rehEvPrivTEsc("d83d") + rehEvPrivTEsc("de00"),
			want:  rehEvPrivTOriginalWith(func(o *privateOriginal) { o.OS = "\U0001F600" }),
		},

		// Framing and shape.
		"error: a raw string byte is not UTF-8": {edits: edit(`"os":"Linux"`, "\"os\":\"\xffinux\"")},
		"error: the final line feed is a CRLF":  {edits: edit(last, `"uid":1001}`+"\r\n")},
		"error: no final line feed":             {edits: edit(last, `"uid":1001}`)},
		"error: no closing brace":               {edits: edit(last, `"uid":1001`+"\n")},
		"error: a second object after the line feed": {
			edits: edit(last, last+rehEvPrivTOriginal),
		},
		"error: a second object before the line feed": {
			edits: edit(last, `"uid":1001}{"schema":1}`+"\n"),
		},
		"error: a byte after the line feed":          {edits: edit(last, last+"x")},
		"error: a second line feed":                  {edits: edit(last, last+"\n")},
		"error: a line feed inside the object":       {edits: edit(`"schema":1,`, `"schema":1,`+"\n")},
		"error: schema twice with the same spelling": {edits: edit(`{"schema":1,`, `{"schema":1,"schema":1,`)},
		"error: the stage inode twice":               {edits: edit(`"ino":10}`, `"ino":10,"ino":10}`)},
		"error: unknown key":                         {edits: edit(`{"schema":1,`, `{"extra":0,"schema":1,`)},
		"error: filter missing":                      {edits: edit(`,`+filter, ``)},
		"error: the stage inode missing":             {edits: edit(`{"dev":9,"ino":10}`, `{"dev":9}`)},
		"error: run ID as a string":                  {edits: edit(`"runId":7`, `"runId":"7"`)},
		"error: attempt null":                        {edits: edit(`"attempt":2`, `"attempt":null`)},
		"error: stage as an array":                   {edits: edit(`{"dev":9,"ino":10}`, `[9,10]`)},
		// The key is spelled only with an escape that decodes to "schema", with no plain twin, so the record is the
		// same as the literal's.
		"success: schema spelled only with an escape": {
			edits: edit(`{"schema":1,`, `{"`+rehEvPrivTEsc("0073")+`chema":1,`),
			wire:  `"` + rehEvPrivTEsc("0073") + `chema":1`,
			want:  new(rehEvPrivTWantOriginal()),
		},
		"error: schema twice with an escaped spelling": {
			// The escaped key decodes to "schema" while its raw spelling differs from the ordinary key beside it.
			edits:          edit(`{"schema":1,`, `{"`+rehEvPrivTEsc("0073")+`chema":1,"schema":1,`),
			wire:           `"` + rehEvPrivTEsc("0073") + `chema":1`,
			escapedControl: edit(`{"schema":1,`, `{"`+rehEvPrivTEsc("0073")+`chema":1,`),
		},

		// Numeric tokens and domains.
		"error: run ID negative":              {edits: edit(`"runId":7`, `"runId":-7`)},
		"error: run ID with a plus sign":      {edits: edit(`"runId":7`, `"runId":+7`)},
		"error: run ID with a fraction":       {edits: edit(`"runId":7`, `"runId":7.0`)},
		"error: run ID with an exponent":      {edits: edit(`"runId":7`, `"runId":7e0`)},
		"error: run ID above uint64":          {edits: edit(`"runId":7`, `"runId":18446744073709551616`)},
		"error: run ID zero":                  {edits: edit(`"runId":7`, `"runId":0`)},
		"error: attempt zero":                 {edits: edit(`"attempt":2`, `"attempt":0`)},
		"error: stage inode zero":             {edits: edit(`"ino":10`, `"ino":0`)},
		"error: uid zero":                     {edits: edit(`"uid":1001`, `"uid":0`)},
		"error: uid above uint32":             {edits: edit(`"uid":1001`, `"uid":4294967296`)},
		"error: stage device negative":        {edits: edit(`"dev":9`, `"dev":-1`)},
		"error: stage device above uint64":    {edits: edit(`"dev":9`, `"dev":18446744073709551616`)},
		"error: schema 2":                     {edits: edit(`"schema":1`, `"schema":2`)},
		"error: another runner":               {edits: edit(`"runner":"ubuntu-26.04"`, `"runner":"ubuntu-24.04"`)},
		"error: another Node version":         {edits: edit(`"node":"v24.11.1"`, `"node":"v24.11.0"`)},
		"error: another Ajv version":          {edits: edit(`"ajv":"8.20.0"`, `"ajv":"8.19.0"`)},
		"error: revision with an uppercase":   {edits: edit(revision, strings.Replace(revision, "abcdef", "Abcdef", 1))},
		"error: recipe with an uppercase":     {edits: edit(recipe, strings.Replace(recipe, `:"a`, `:"A`, 1))},
		"error: revision one digit short":     {edits: edit(`01234567"`, `0123456"`)},
		"error: test digest one digit long":   {edits: edit(test, strings.TrimSuffix(test, `"`)+`b"`)},
		"error: measuredAt not a date":        {edits: edit(`"2000-01-01T00:00:00Z"`, `"2000-02-30T00:00:00Z"`)},
		"error: measuredAt with an offset":    {edits: edit(`"2000-01-01T00:00:00Z"`, `"2000-01-01T00:00:00+00:00"`)},
		"error: measuredAt with a fraction":   {edits: edit(`"2000-01-01T00:00:00Z"`, `"2000-01-01T00:00:00.1Z"`)},
		"error: measuredAt in year zero":      {edits: edit(`"2000-01-01T00:00:00Z"`, `"0000-01-01T00:00:00Z"`)},
		"error: os empty":                     {edits: edit(`"os":"Linux"`, `"os":""`)},
		"error: go empty":                     {edits: edit(`"go":"go1.26.0"`, `"go":""`)},
		"error: os with an escaped NUL":       {edits: edit(`"os":"Linux"`, `"os":"Li`+rehEvPrivTEsc("0000")+`nux"`), wire: rehEvPrivTEsc("0000")},
		"error: os with an escaped C1 NEL":    {edits: edit(`"os":"Linux"`, `"os":"Li`+rehEvPrivTEsc("0085")+`nux"`), wire: rehEvPrivTEsc("0085")},
		"error: os with a raw C1 NEL":         {edits: edit(`"os":"Linux"`, "\"os\":\"Li\xc2\x85nux\""), wire: "\xc2\x85"},
		"error: os with an escaped DEL":       {edits: edit(`"os":"Linux"`, `"os":"Li`+rehEvPrivTEsc("007f")+`nux"`), wire: rehEvPrivTEsc("007f")},
		"error: os with a lone surrogate":     {edits: edit(`"os":"Linux"`, `"os":"`+rehEvPrivTEsc("d800")+`"`), wire: rehEvPrivTEsc("d800")},
		"error: os replaced by a lone escape": {edits: edit(`"os":"Linux"`, `"os":"`+rehEvPrivTEsc("d83d")+`"`), wire: rehEvPrivTEsc("d83d")},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			base := tt.base
			if base == "" {
				base = rehEvPrivTOriginal
			}
			input := rehEvPrivTApply(t, base, tt.edits...)
			if !strings.Contains(input, tt.wire) {
				t.Fatalf("fixture fault: the input lacks the wire bytes %q: %q", tt.wire, input)
			}
			if tt.want == nil {
				// The refusal stands beside both spellings of the unchanged record, each of which must be admitted.
				for _, control := range []string{rehEvPrivTOriginal, rehEvPrivTOriginalReordered} {
					got, ok, err := rehEvPrivTParse(t, "parsePrivateOriginal", []byte(control), parsePrivateOriginal)
					if !ok {
						return
					}
					if err != nil {
						t.Errorf("parsePrivateOriginal refused the unchanged control %q: %v", control, err)
					}
					if diff := gocmp.Diff(rehEvPrivTWantOriginal(), got); diff != "" {
						t.Errorf("parsePrivateOriginal on the unchanged control (-want +got):\n%s", diff)
					}
				}
				if tt.escapedControl != nil {
					control := rehEvPrivTApply(t, rehEvPrivTOriginal, tt.escapedControl...)
					got, ok, err := rehEvPrivTParse(t, "parsePrivateOriginal", []byte(control), parsePrivateOriginal)
					if !ok {
						return
					}
					if err != nil {
						t.Errorf("parsePrivateOriginal refused the escaped-only control %q: %v", control, err)
					}
					if diff := gocmp.Diff(rehEvPrivTWantOriginal(), got); diff != "" {
						t.Errorf("parsePrivateOriginal on the escaped-only control (-want +got):\n%s", diff)
					}
				}
			}
			got, ok, err := rehEvPrivTParse(t, "parsePrivateOriginal", []byte(input), parsePrivateOriginal)
			if !ok {
				return
			}
			if tt.want == nil {
				if err == nil {
					t.Errorf("parsePrivateOriginal admitted %q as %+v, want an error", input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parsePrivateOriginal(%q) = %v, want the record", input, err)
			}
			if diff := gocmp.Diff(*tt.want, got); diff != "" {
				t.Errorf("parsePrivateOriginal(%q) (-want +got):\n%s", input, diff)
			}
		})
	}
}

// rehEvPrivTObjects is one input of checkPrivateObjects. Each row builds its own references and blobs, so no row
// shares storage with another.
type rehEvPrivTObjects func() ([]*privateObjectRef, map[string][]byte)

// rehEvPrivTCheckObjects calls checkPrivateObjects and fails the row when the call panics or changes the references,
// their pointees, the map or its byte slices.
func rehEvPrivTCheckObjects(t *testing.T, input rehEvPrivTObjects) (returned bool, err error) {
	t.Helper()
	refs, blobs := input()
	wantRefs, wantBlobs := input()
	pointers := slices.Clone(refs)
	if !rehEvPrivTRecover(t, "checkPrivateObjects", func() { err = checkPrivateObjects(refs, blobs) }) {
		return false, nil
	}
	if diff := gocmp.Diff(wantRefs, refs); diff != "" {
		t.Errorf("checkPrivateObjects changed the references it borrows (-before +after):\n%s", diff)
	}
	for i := range refs {
		if refs[i] != pointers[i] {
			t.Errorf("checkPrivateObjects replaced reference %d", i)
		}
	}
	if diff := gocmp.Diff(wantBlobs, blobs); diff != "" {
		t.Errorf("checkPrivateObjects changed the blobs it borrows (-before +after):\n%s", diff)
	}
	return true, err
}

func TestPrivateEvidenceObjects(t *testing.T) {
	rehEvPrivTGuardEscape(t)
	t.Run("reference", func(t *testing.T) {
		wantRef := &privateObjectRef{Kind: "stream", Digest: rehEvPrivTEmptyDigest, Size: 0}
		const digest = `"digest":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"`
		edit := func(old, new string) []rehEvPrivTEdit { return []rehEvPrivTEdit{{old, new}} }
		tests := map[string]struct {
			// input is the literal reference changed by edits, or raw when raw is set; missing passes a nil slice.
			edits   []rehEvPrivTEdit
			raw     string
			missing bool
			wire    string
			// control is the input the refusal stands beside; want is its result, or the result of a success row.
			control string
			// escapedControl, when set on a refusal, is a second control: the literal changed by these edits must
			// be admitted as the literal reference, so the refusal cannot be met by refusing every escaped key.
			escapedControl []rehEvPrivTEdit
			want           *privateObjectRef
			wantErr        bool
		}{
			"success: the literal reference":          {want: wantRef},
			"success: the same keys in another order": {raw: rehEvPrivTRefReordered, want: wantRef},
			"success: explicit null":                  {raw: "null\n", want: nil},
			// The parser admits the size; it does not purport to admit a blob that large.
			"success: size at the largest uint64": {
				edits: edit(`"size":0`, `"size":18446744073709551615`),
				want:  &privateObjectRef{Kind: "stream", Digest: rehEvPrivTEmptyDigest, Size: 18446744073709551615},
			},
			"error: missing input":               {missing: true, control: "null\n", wantErr: true},
			"error: null without its line feed":  {raw: "null", control: "null\n", wantErr: true},
			"error: a raw string byte not UTF-8": {edits: edit(`"stream"`, "\"\xfftream\""), wantErr: true},
			"error: no final line feed":          {edits: edit(`"size":0}`+"\n", `"size":0}`), wantErr: true},
			"error: the final line feed a CRLF":  {edits: edit(`"size":0}`+"\n", `"size":0}`+"\r\n"), wantErr: true},
			"error: no closing brace":            {edits: edit(`"size":0}`+"\n", `"size":0`+"\n"), wantErr: true},
			"error: a second value":              {edits: edit(`"size":0}`+"\n", `"size":0}`+"\n"+"null\n"), wantErr: true},
			"error: a second line feed":          {edits: edit(`"size":0}`+"\n", `"size":0}`+"\n\n"), wantErr: true},
			"error: structural whitespace":       {edits: edit(`"kind":"stream"`, `"kind": "stream"`), wantErr: true},
			"error: size twice with the same spelling": {
				edits: edit(`"size":0}`, `"size":0,"size":0}`), wantErr: true,
			},
			// The key is spelled only with an escape that decodes to "size", with no plain twin.
			"success: size spelled only with an escape": {
				edits: edit(`"size":0}`, `"`+rehEvPrivTEsc("0073")+`ize":0}`),
				wire:  `"` + rehEvPrivTEsc("0073") + `ize":0`,
				want:  wantRef,
			},
			"error: size twice with an escaped spelling": {
				// The escaped key decodes to "size" while its raw spelling differs from the ordinary key beside it.
				edits:          edit(`"size":0}`, `"`+rehEvPrivTEsc("0073")+`ize":0,"size":0}`),
				wire:           `"` + rehEvPrivTEsc("0073") + `ize":0`,
				escapedControl: edit(`"size":0}`, `"`+rehEvPrivTEsc("0073")+`ize":0}`),
				wantErr:        true,
			},
			"error: size missing":             {edits: edit(`,"size":0}`, `}`), wantErr: true},
			"error: unknown key":              {edits: edit(`{"kind"`, `{"extra":0,"kind"`), wantErr: true},
			"error: kind null":                {edits: edit(`"kind":"stream"`, `"kind":null`), wantErr: true},
			"error: digest null":              {edits: edit(digest, `"digest":null`), wantErr: true},
			"error: size null":                {edits: edit(`"size":0`, `"size":null`), wantErr: true},
			"error: kind a number":            {edits: edit(`"kind":"stream"`, `"kind":1`), wantErr: true},
			"error: digest a number":          {edits: edit(digest, `"digest":0`), wantErr: true},
			"error: size a string":            {edits: edit(`"size":0`, `"size":"0"`), wantErr: true},
			"error: kind outside the set":     {edits: edit(`"kind":"stream"`, `"kind":"image"`), wantErr: true},
			"error: size negative":            {edits: edit(`"size":0`, `"size":-1`), wantErr: true},
			"error: size with a plus sign":    {edits: edit(`"size":0`, `"size":+0`), wantErr: true},
			"error: size with a fraction":     {edits: edit(`"size":0`, `"size":0.0`), wantErr: true},
			"error: size with an exponent":    {edits: edit(`"size":0`, `"size":0e0`), wantErr: true},
			"error: size above uint64":        {edits: edit(`"size":0`, `"size":18446744073709551616`), wantErr: true},
			"error: digest with an uppercase": {edits: edit(`"digest":"e3b0`, `"digest":"E3b0`), wantErr: true},
			"error: digest one digit short":   {edits: edit(`b855"`, `b85"`), wantErr: true},
			"error: digest with a non-hex g":  {edits: edit(`"digest":"e3b0`, `"digest":"g3b0`), wantErr: true},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				var input []byte
				switch {
				case tt.missing:
				case tt.raw != "":
					input = []byte(tt.raw)
				default:
					input = []byte(rehEvPrivTApply(t, rehEvPrivTRef, tt.edits...))
				}
				if !bytes.Contains(input, []byte(tt.wire)) {
					t.Fatalf("fixture fault: the input lacks the wire bytes %q: %q", tt.wire, input)
				}
				if tt.wantErr {
					controls := []string{rehEvPrivTRef, rehEvPrivTRefReordered}
					want := wantRef
					if tt.control != "" {
						controls, want = []string{tt.control}, nil
					}
					for _, control := range controls {
						got, ok, err := rehEvPrivTParse(t, "parsePrivateObjectRef", []byte(control), parsePrivateObjectRef)
						if !ok {
							return
						}
						if err != nil {
							t.Errorf("parsePrivateObjectRef refused the unchanged control %q: %v", control, err)
						}
						if diff := gocmp.Diff(want, got); diff != "" {
							t.Errorf("parsePrivateObjectRef on the unchanged control %q (-want +got):\n%s", control, diff)
						}
					}
					if tt.escapedControl != nil {
						control := rehEvPrivTApply(t, rehEvPrivTRef, tt.escapedControl...)
						got, ok, err := rehEvPrivTParse(t, "parsePrivateObjectRef", []byte(control), parsePrivateObjectRef)
						if !ok {
							return
						}
						if err != nil {
							t.Errorf("parsePrivateObjectRef refused the escaped-only control %q: %v", control, err)
						}
						if diff := gocmp.Diff(wantRef, got); diff != "" {
							t.Errorf("parsePrivateObjectRef on the escaped-only control %q (-want +got):\n%s", control, diff)
						}
					}
				}
				got, ok, err := rehEvPrivTParse(t, "parsePrivateObjectRef", input, parsePrivateObjectRef)
				if !ok {
					return
				}
				if tt.wantErr {
					if err == nil {
						t.Errorf("parsePrivateObjectRef admitted %q as %+v, want an error", input, got)
					}
					return
				}
				if err != nil {
					t.Fatalf("parsePrivateObjectRef(%q) = %v, want the reference", input, err)
				}
				if diff := gocmp.Diff(tt.want, got); diff != "" {
					t.Errorf("parsePrivateObjectRef(%q) (-want +got):\n%s", input, diff)
				}
			})
		}
	})

	t.Run("objects", func(t *testing.T) {
		empty := func() *privateObjectRef {
			return &privateObjectRef{Kind: "stream", Digest: rehEvPrivTEmptyDigest, Size: 0}
		}
		x := func() *privateObjectRef { return &privateObjectRef{Kind: "stream", Digest: rehEvPrivTXDigest, Size: 1} }
		emptyAndNil := func() ([]*privateObjectRef, map[string][]byte) {
			return []*privateObjectRef{empty(), nil}, map[string][]byte{rehEvPrivTEmptyDigest: {}}
		}
		repeated := func() ([]*privateObjectRef, map[string][]byte) {
			return []*privateObjectRef{empty(), empty()}, map[string][]byte{rehEvPrivTEmptyDigest: {}}
		}
		onlyNil := func() ([]*privateObjectRef, map[string][]byte) {
			return []*privateObjectRef{nil}, map[string][]byte{}
		}
		onlyX := func() ([]*privateObjectRef, map[string][]byte) {
			return []*privateObjectRef{x()}, map[string][]byte{rehEvPrivTXDigest: []byte("x")}
		}
		tests := map[string]struct {
			// control, when set, must be accepted in the same row; it differs from input in the one thing under test.
			control rehEvPrivTObjects
			input   rehEvPrivTObjects
			wantErr bool
		}{
			"success: one reference, explicit null and its empty blob": {input: emptyAndNil},
			"success: the same reference twice":                        {input: repeated},
			"success: only explicit null and no blob":                  {input: onlyNil},
			"success: the one-byte blob x":                             {input: onlyX},
			"error: the repeated reference with another kind": {
				control: repeated,
				input: func() ([]*privateObjectRef, map[string][]byte) {
					second := empty()
					second.Kind = "stdin"
					return []*privateObjectRef{empty(), second}, map[string][]byte{rehEvPrivTEmptyDigest: {}}
				},
				wantErr: true,
			},
			"error: the repeated reference with another size": {
				control: repeated,
				input: func() ([]*privateObjectRef, map[string][]byte) {
					second := empty()
					second.Size = 1
					return []*privateObjectRef{empty(), second}, map[string][]byte{rehEvPrivTEmptyDigest: {}}
				},
				wantErr: true,
			},
			// Explicit null references nothing, so the empty blob is an extra entry.
			"error: only explicit null beside the empty blob": {
				control: onlyNil,
				input: func() ([]*privateObjectRef, map[string][]byte) {
					return []*privateObjectRef{nil}, map[string][]byte{rehEvPrivTEmptyDigest: {}}
				},
				wantErr: true,
			},
			"error: the referenced empty blob absent": {
				control: emptyAndNil,
				input: func() ([]*privateObjectRef, map[string][]byte) {
					return []*privateObjectRef{empty(), nil}, map[string][]byte{}
				},
				wantErr: true,
			},
			"error: size 1 for empty bytes": {
				control: emptyAndNil,
				input: func() ([]*privateObjectRef, map[string][]byte) {
					ref := empty()
					ref.Size = 1
					return []*privateObjectRef{ref, nil}, map[string][]byte{rehEvPrivTEmptyDigest: {}}
				},
				wantErr: true,
			},
			// Same length as the referenced bytes, so only the digest comparison can refuse it.
			"error: the one-byte blob y under the digest of x": {
				control: onlyX,
				input: func() ([]*privateObjectRef, map[string][]byte) {
					return []*privateObjectRef{x()}, map[string][]byte{rehEvPrivTXDigest: []byte("y")}
				},
				wantErr: true,
			},
			"error: an unreferenced valid blob": {
				control: emptyAndNil,
				input: func() ([]*privateObjectRef, map[string][]byte) {
					refs, blobs := emptyAndNil()
					blobs[rehEvPrivTXDigest] = []byte("x")
					return refs, blobs
				},
				wantErr: true,
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				if tt.control != nil {
					ok, err := rehEvPrivTCheckObjects(t, tt.control)
					if !ok {
						return
					}
					if err != nil {
						refs, blobs := tt.control()
						t.Errorf("checkPrivateObjects refused the control %+v with %d blobs: %v", refs, len(blobs), err)
					}
				}
				ok, err := rehEvPrivTCheckObjects(t, tt.input)
				if !ok {
					return
				}
				refs, blobs := tt.input()
				keys := slices.Sorted(maps.Keys(blobs))
				switch {
				case tt.wantErr && err == nil:
					t.Errorf("checkPrivateObjects accepted %+v with blobs %q, want an error", refs, keys)
				case !tt.wantErr && err != nil:
					t.Errorf("checkPrivateObjects refused %+v with blobs %q: %v", refs, keys, err)
				}
			})
		}
	})
}
