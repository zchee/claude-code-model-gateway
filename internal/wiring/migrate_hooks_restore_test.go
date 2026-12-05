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

package wiring_test

import (
	"bytes"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

// restoreTBOM is the UTF-8 byte order mark a settings file may start with.
const restoreTBOM = "\xef\xbb\xbf"

// restoreTSpare is the spare capacity every input gets, so that a body which appends into an input's array, or
// stages its result behind the input's end, writes inside that array instead of reallocating, and the row sees the
// write.
const restoreTSpare = 4096

// restoreTGuard fills the spare capacity behind every input, so a write there shows.
const restoreTGuard = 0xa5

// restoreTInput is one input as the call received it, with a copy of its full capacity, the caller's bytes and the
// guard bytes behind them, taken before the call.
type restoreTInput struct {
	name         string
	in, snapshot []byte
}

// restoreTResult is what one call of RestoreReadinessHooks returned, with the three inputs the call was handed.
type restoreTResult struct {
	got    []byte
	ok     bool
	err    error
	inputs [3]restoreTInput
}

// restoreTCall calls RestoreReadinessHooks on private copies of the inputs that carry guarded spare capacity, and
// reports every input whose full capacity the call changed.
func restoreTCall(t *testing.T, cur, before, after []byte) restoreTResult {
	t.Helper()
	var r restoreTResult
	for i, in := range [...]struct {
		name string
		data []byte
	}{{"cur", cur}, {"before", before}, {"after", after}} {
		s := make([]byte, len(in.data), len(in.data)+restoreTSpare)
		copy(s, in.data)
		tail := s[len(s):cap(s)]
		for j := range tail {
			tail[j] = restoreTGuard
		}
		r.inputs[i] = restoreTInput{name: in.name, in: s, snapshot: bytes.Clone(s[:cap(s)])}
	}
	home := filepath.Join(t.TempDir(), ".claude", "model-gateway")
	r.got, r.ok, r.err = wiring.RestoreReadinessHooks(home, r.inputs[0].in, r.inputs[1].in, r.inputs[2].in)
	restoreTSameInputs(t, "RestoreReadinessHooks", r)
	return r
}

// restoreTSameInputs reports every input whose full capacity no longer equals the copy taken before the call: a
// changed byte of the input itself, or a write into the guarded spare capacity behind it.
func restoreTSameInputs(t *testing.T, what string, r restoreTResult) {
	t.Helper()
	for _, in := range r.inputs {
		full, n := in.in[:cap(in.in)], len(in.in)
		if bytes.Equal(full, in.snapshot) {
			continue
		}
		if !bytes.Equal(full[:n], in.snapshot[:n]) {
			t.Errorf("%s changed the %s input (-want +got):\n%s", what, in.name, gocmp.Diff(string(in.snapshot[:n]), string(full[:n])))
			continue
		}
		i := n
		for full[i] == in.snapshot[i] {
			i++
		}
		end := len(full)
		for end > i && full[end-1] == restoreTGuard {
			end--
		}
		t.Errorf("%s wrote into the spare capacity behind the %s input: byte %d past its end is %#x, want the guard %#x; bytes %d to %d past its end now hold %q", what, in.name, i-n, full[i], in.snapshot[i], i-n, end-n, full[i:end])
	}
}

// restoreTCheckRestored fails the row unless the call restored: no error, ok true.
func restoreTCheckRestored(t *testing.T, r restoreTResult) {
	t.Helper()
	if r.err != nil || !r.ok {
		t.Fatalf("RestoreReadinessHooks = (ok %v, err %v), want a restore (ok true, err nil); got %q", r.ok, r.err, r.got)
	}
}

// restoreTCheckConflict fails the row unless the call reported a conflict: no error, ok false and no bytes.
func restoreTCheckConflict(t *testing.T, r restoreTResult) {
	t.Helper()
	if r.err != nil || r.ok || len(r.got) != 0 {
		t.Fatalf("RestoreReadinessHooks = (%q, ok %v, err %v), want a conflict (no bytes, ok false, err nil)", r.got, r.ok, r.err)
	}
}

// restoreTCheckRefused fails the row unless the call returned an error and no bytes for the caller to write.
func restoreTCheckRefused(t *testing.T, r restoreTResult) {
	t.Helper()
	if r.err == nil {
		t.Fatalf("RestoreReadinessHooks = (%q, ok %v, err nil), want an error", r.got, r.ok)
	}
	if len(r.got) != 0 {
		t.Errorf("RestoreReadinessHooks returned %q with its error %v, want no bytes", r.got, r.err)
	}
}

// restoreTMember is one top-level member of an object document: its decoded name and the offsets, in the document's
// bytes, of the name's opening quote, of the value's first byte and of the byte after the value.
type restoreTMember struct {
	name              string
	start, value, end int
}

// restoreTMembers lists the top-level members of an object document, after at most one leading byte order mark,
// with the standard library's tokeniser. A repeated name and an escaped lone surrogate are allowed; data after the
// root object is an error.
func restoreTMembers(data []byte) ([]restoreTMember, error) {
	doc := bytes.TrimPrefix(data, []byte(restoreTBOM))
	base := len(data) - len(doc)
	dec := jsontext.NewDecoder(bytes.NewReader(doc), jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	tok, err := dec.ReadToken()
	if err != nil {
		return nil, err
	}
	if tok.Kind() != '{' {
		return nil, fmt.Errorf("the root value is a %v, not an object", tok.Kind())
	}
	var members []restoreTMember
	for dec.PeekKind() != '}' {
		rawName, err := dec.ReadValue()
		if err != nil {
			return nil, err
		}
		m := restoreTMember{start: base + int(dec.InputOffset()) - len(rawName)}
		// The raw name is valid only until the next read, so it is decoded before the value is read.
		if err := json.Unmarshal(rawName, &m.name, jsontext.AllowInvalidUTF8(true)); err != nil {
			return nil, err
		}
		value, err := dec.ReadValue()
		if err != nil {
			return nil, err
		}
		m.end = base + int(dec.InputOffset())
		m.value = m.end - len(value)
		members = append(members, m)
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, err
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("another value follows")
		}
		return nil, fmt.Errorf("data after the root object: %w", err)
	}
	return members, nil
}

// restoreTHooks returns the members named hooks.
func restoreTHooks(members []restoreTMember) []restoreTMember {
	var hooks []restoreTMember
	for _, m := range members {
		if m.name == "hooks" {
			hooks = append(hooks, m)
		}
	}
	return hooks
}

// restoreTFixtureHooks returns every top-level hooks member of a fixture document, failing the row as a fixture
// precondition when the document is not one JSON object.
func restoreTFixtureHooks(t *testing.T, what string, data []byte) []restoreTMember {
	t.Helper()
	members, err := restoreTMembers(data)
	if err != nil {
		t.Fatalf("fixture precondition: %s is not one JSON object: %v\n%q", what, err, data)
	}
	return restoreTHooks(members)
}

// restoreTFixtureHooksValue returns the raw value of a fixture document's only top-level hooks member.
func restoreTFixtureHooksValue(t *testing.T, what string, data []byte) []byte {
	t.Helper()
	hooks := restoreTFixtureHooks(t, what, data)
	if len(hooks) != 1 {
		t.Fatalf("fixture precondition: %s names hooks %d times at the top level, want once:\n%q", what, len(hooks), data)
	}
	return data[hooks[0].value:hooks[0].end]
}

// restoreTCompact is the value without whitespace between its tokens; strings and numbers keep their spelling.
func restoreTCompact(t *testing.T, raw []byte) string {
	t.Helper()
	v := jsontext.Value(bytes.Clone(raw))
	if err := v.Compact(); err != nil {
		t.Fatalf("fixture precondition: compact %q: %v", raw, err)
	}
	return string(v)
}

// restoreTCheckSameHooks fails the row as a fixture precondition unless the hooks values of cur and after hold the
// same tokens, so that every body compares them equal.
func restoreTCheckSameHooks(t *testing.T, cur, after []byte) {
	t.Helper()
	curHooks := restoreTCompact(t, restoreTFixtureHooksValue(t, "the file at rollback", cur))
	afterHooks := restoreTCompact(t, restoreTFixtureHooksValue(t, "the post-image", after))
	if curHooks != afterHooks {
		t.Fatalf("fixture precondition: the hooks of the file at rollback and of the post-image differ in more than whitespace (-after +cur):\n%s", gocmp.Diff(afterHooks, curHooks))
	}
}

// restoreTCheckRemovalFixture fails the row as a fixture precondition unless want, a literal, is cur without the
// bytes from the opening quote of its hooks member's name through the last byte of the value and without one
// separator comma (the comma after the value when another member follows, otherwise the comma before the name, none
// when hooks is the only member), and unless want is one JSON object without a hooks member.
func restoreTCheckRemovalFixture(t *testing.T, cur, want []byte) {
	t.Helper()
	members, err := restoreTMembers(cur)
	if err != nil {
		t.Fatalf("fixture precondition: the file at rollback is not one JSON object: %v\n%q", err, cur)
	}
	if n := len(restoreTHooks(members)); n != 1 {
		t.Fatalf("fixture precondition: the file at rollback names hooks %d times at the top level, want once", n)
	}
	var cut [][2]int
	for i, m := range members {
		if m.name != "hooks" {
			continue
		}
		switch {
		case i+1 < len(members):
			comma := m.end + bytes.IndexByte(cur[m.end:members[i+1].start], ',')
			cut = [][2]int{{m.start, m.end}, {comma, comma + 1}}
		case i > 0:
			comma := members[i-1].end + bytes.IndexByte(cur[members[i-1].end:m.start], ',')
			cut = [][2]int{{comma, comma + 1}, {m.start, m.end}}
		default:
			cut = [][2]int{{m.start, m.end}}
		}
	}
	var derived []byte
	at := 0
	for _, c := range cut {
		derived = append(derived, cur[at:c[0]]...)
		at = c[1]
	}
	derived = append(derived, cur[at:]...)
	if !bytes.Equal(derived, want) {
		t.Fatalf("fixture precondition: the literal result is not the file without its hooks member and one separator comma (-literal +derived):\n%s", gocmp.Diff(string(want), string(derived)))
	}
	if hooks := restoreTFixtureHooks(t, "the literal result", want); len(hooks) != 0 {
		t.Fatalf("fixture precondition: the literal result still names hooks: %q", want)
	}
}

// restoreTNameAndColon matches one JSON string followed by the colon that ends an object member's name.
var restoreTNameAndColon = regexp.MustCompile(`^("(?:[^"\\]|\\.)*")[ \t\r\n]*:[ \t\r\n]*$`)

// restoreTCheckReplaced fails the row unless got is head, then the name hooks and its colon, then value byte for
// byte, then tail.
func restoreTCheckReplaced(t *testing.T, got []byte, head, value, tail string) {
	t.Helper()
	suffix := value + tail
	if len(got) < len(head)+len(suffix) || !bytes.HasPrefix(got, []byte(head)) || !bytes.HasSuffix(got, []byte(suffix)) {
		want := head + `"hooks": ` + suffix
		t.Fatalf("the result is not the file's bytes around its hooks member with the pre-image's hooks value as written (-want +got; the name and its colon may be spelled otherwise):\n%s", gocmp.Diff(want, string(got)))
	}
	between := got[len(head) : len(got)-len(suffix)]
	match := restoreTNameAndColon.FindSubmatch(between)
	var name string
	if match == nil || json.Unmarshal(match[1], &name) != nil || name != "hooks" {
		t.Errorf("the bytes between the file's head and the restored value are %q, want the name hooks and its colon", between)
	}
}

// restoreTCheckInserted fails the row unless got is cur with one contiguous run of bytes inserted, and got is one
// JSON object whose only top-level hooks member has value as its value byte for byte.
func restoreTCheckInserted(t *testing.T, got, cur []byte, value string) {
	t.Helper()
	members, err := restoreTMembers(got)
	if err != nil {
		t.Fatalf("the result is not one JSON object: %v\n%q", err, got)
	}
	hooks := restoreTHooks(members)
	if len(hooks) != 1 {
		t.Fatalf("the result names hooks %d times at the top level, want once:\n%q", len(hooks), got)
	}
	if gotValue := string(got[hooks[0].value:hooks[0].end]); gotValue != value {
		t.Errorf("the inserted hooks value is not the pre-image's value as written (-want +got):\n%s", gocmp.Diff(value, gotValue))
	}
	p := 0
	for p < len(cur) && p < len(got) && cur[p] == got[p] {
		p++
	}
	if len(got) <= len(cur) || !bytes.HasSuffix(got, cur[p:]) {
		t.Errorf("the result is not the file at rollback with one contiguous insertion:\n cur %q\n got %q", cur, got)
	}
}

// TestRestoreReadinessHooksKeepsPreImageHooksBytes covers a restore that replaces the hooks member of the file at
// rollback: the value it puts there is the pre-image's hooks value exactly as the pre-image spells it, so number
// literals, layout, line ends, escapes and a repeated name come back byte for byte, and every byte of the file before
// the member's name and after its value stays.
func TestRestoreReadinessHooksKeepsPreImageHooksBytes(t *testing.T) {
	// The post-image's hooks, and the same value pretty-printed as a file at rollback may hold it.
	const postHooks = `{"SessionStart":[{"hooks":[{"type":"command","command":"/opt/gw/bin/model-gateway","args":["readiness-gate"],"timeout":35}],"matcher":"startup|resume"}]}`
	postHooksLF := "{\n    \"SessionStart\": [\n      {\n        \"hooks\": [{\"type\": \"command\", \"command\": \"/opt/gw/bin/model-gateway\", \"args\": [\"readiness-gate\"], \"timeout\": 35}],\n        \"matcher\": \"startup|resume\"\n      }\n    ]\n  }"
	after := []byte(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:4000"},"hooks":` + postHooks + "}\n")

	// A settings document split around its hooks member: head ends where the member's name starts, name holds the
	// name and its colon, and tail starts right after the value.
	type file struct{ head, name, value, tail string }
	toCRLF := func(f file) file {
		return file{
			head:  strings.ReplaceAll(f.head, "\n", "\r\n"),
			name:  f.name,
			value: strings.ReplaceAll(f.value, "\n", "\r\n"),
			tail:  strings.ReplaceAll(f.tail, "\n", "\r\n"),
		}
	}
	compactFile := file{
		head:  `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:4000","USER_ADDED":"yes"},`,
		name:  `"hooks":`,
		value: postHooks,
		tail:  "}\n",
	}
	prettyLF := file{
		head:  "{\n  \"env\": {\n    \"ANTHROPIC_BASE_URL\": \"http://127.0.0.1:4000\"\n  },\n  ",
		name:  "\"hooks\": ",
		value: postHooksLF,
		tail:  ",\n  \"model\": \"opus\"\n}\n",
	}
	withBOM := file{
		head:  restoreTBOM + "{",
		name:  "\"hooks\": ",
		value: postHooks,
		tail:  ", \"env\": {\"ANTHROPIC_BASE_URL\": \"http://127.0.0.1:4000\"}}",
	}
	beforeLF := func(value string) file {
		return file{head: "{\n  \"env\": {\n    \"ANTHROPIC_BASE_URL\": \"https://api.anthropic.com\"\n  },\n  ", name: "\"hooks\": ", value: value, tail: "\n}\n"}
	}
	beforeCompact := func(value string) file {
		return file{head: `{"env":{"ANTHROPIC_BASE_URL":"https://api.anthropic.com"},`, name: `"hooks":`, value: value, tail: "}\n"}
	}
	legacyLF := "{\n    \"SessionStart\": [\n      {\"matcher\": \"startup|resume\", \"hooks\": [{\"type\": \"command\", \"command\": \"echo legacy\", \"timeout\": 35}]}\n    ]\n  }"

	tests := map[string]struct {
		// cur is the file at rollback and before the pre-image.
		cur, before file
	}{
		"success: number literals 1e999, 1E400, -0 and 1.0 in the pre-image's hooks come back byte for byte": {
			cur:    prettyLF,
			before: beforeCompact(`{"SessionStart":[{"matcher":"startup|resume","hooks":[{"type":"command","command":"node \"/opt/gw/model-gateway.js\" readiness-gate","timeout":1e999}]}],"PreToolUse":[{"hooks":[{"type":"command","command":"echo limits","timeout":1E400,"retries":-0,"weight":1.0}]}]}`),
		},
		"success: pre-image hooks written compactly come back compact into a pretty-printed file": {
			cur:    prettyLF,
			before: beforeCompact(`{"SessionStart":[{"matcher":"startup|resume","hooks":[{"type":"command","command":"node \"/opt/gw/model-gateway.js\" readiness-gate","timeout":35}]}],"UserPromptSubmit":[{"hooks":[{"type":"command","command":"echo prompt"}]}]}`),
		},
		"success: pre-image hooks indented with tabs come back tab-indented into a compact file": {
			cur: compactFile,
			before: file{
				head:  "{\n\t\"env\": {\n\t\t\"ANTHROPIC_BASE_URL\": \"https://api.anthropic.com\"\n\t},\n\t",
				name:  "\"hooks\": ",
				value: "{\n\t\t\"SessionStart\": [\n\t\t\t{\n\t\t\t\t\"matcher\": \"startup|resume\",\n\t\t\t\t\"hooks\": [\n\t\t\t\t\t{\n\t\t\t\t\t\t\"type\": \"command\",\n\t\t\t\t\t\t\"command\": \"node \\\"/opt/gw/model-gateway.js\\\" readiness-gate\",\n\t\t\t\t\t\t\"timeout\": 35\n\t\t\t\t\t}\n\t\t\t\t]\n\t\t\t}\n\t\t]\n\t}",
				tail:  "\n}\n",
			},
		},
		"success: a name the pre-image's hooks repeat with equal values is kept as written": {
			cur:    compactFile,
			before: beforeLF("{\n    \"Stop\": [{\"hooks\": [{\"type\": \"command\", \"command\": \"echo stop\"}]}],\n    \"Stop\": [{\"hooks\": [{\"type\": \"command\", \"command\": \"echo stop\"}]}]\n  }"),
		},
		"success: a name the pre-image's hooks repeat with different values is kept as written": {
			cur:    prettyLF,
			before: beforeCompact(`{"PreToolUse":[{"hooks":[{"type":"command","command":"echo first"}]}],"Stop":[],"PreToolUse":[{"hooks":[{"type":"command","command":"echo second"}]}]}`),
		},
		"success: CRLF line ends inside the pre-image's hooks are kept in a file with LF line ends": {
			cur:    prettyLF,
			before: toCRLF(beforeLF(legacyLF)),
		},
		"success: LF line ends inside the pre-image's hooks are kept in a file with CRLF line ends": {
			cur:    toCRLF(prettyLF),
			before: beforeLF(legacyLF),
		},
		"success: escapes in the pre-image's hooks are kept as written": {
			cur:    compactFile,
			before: beforeCompact(`{"\u0050reToolUse":[{"matcher":"caf\u00e9","hooks":[{"type":"command","command":"\/usr\/bin\/env caf\u00e9 café"}]}]}`),
		},
		"success: a file that starts with a byte order mark keeps it": {
			cur:    withBOM,
			before: beforeLF("{\n    \"SessionStart\": [{\"matcher\": \"startup|resume\", \"hooks\": [{\"type\": \"command\", \"command\": \"echo legacy\", \"timeout\": 35}]}]\n  }"),
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cur := []byte(tt.cur.head + tt.cur.name + tt.cur.value + tt.cur.tail)
			before := []byte(tt.before.head + tt.before.name + tt.before.value + tt.before.tail)
			if bytes.Equal(cur, after) {
				t.Fatalf("fixture precondition: the file at rollback is byte-identical to the post-image")
			}
			for _, doc := range [...]struct {
				what string
				data []byte
				f    file
			}{{"the file at rollback", cur, tt.cur}, {"the pre-image", before, tt.before}} {
				hooks := restoreTFixtureHooks(t, doc.what, doc.data)
				if len(hooks) != 1 || hooks[0].start != len(doc.f.head) || hooks[0].value != len(doc.f.head)+len(doc.f.name) || hooks[0].end != len(doc.data)-len(doc.f.tail) {
					t.Fatalf("fixture precondition: %s is not split around its only hooks member (members %+v):\n%q", doc.what, hooks, doc.data)
				}
			}
			restoreTCheckSameHooks(t, cur, after)

			r := restoreTCall(t, cur, before, after)
			restoreTCheckRestored(t, r)
			restoreTCheckReplaced(t, r.got, tt.cur.head, tt.before.value, tt.cur.tail)
		})
	}
}

// TestRestoreReadinessHooksRemovesHooksMemberAndOneSeparator covers a restore whose pre-image has no hooks member:
// the result is the file at rollback without exactly the bytes from the opening quote of the hooks member's name
// through the last byte of its value and one separator comma, the comma after the value when another member follows,
// otherwise the comma before the name, and none when hooks is the only member. Every other byte stays: spaces, tabs
// and line ends on both sides of that comma, a byte order mark, and a final newline or its absence.
func TestRestoreReadinessHooksRemovesHooksMemberAndOneSeparator(t *testing.T) {
	const postHooks = `{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"echo pretool"}]}]}`
	hooksLF := "{\n    \"PreToolUse\": [\n      {\"matcher\": \"Bash\", \"hooks\": [{\"type\": \"command\", \"command\": \"echo pretool\"}]}\n    ]\n  }"
	hooksCRLF := strings.ReplaceAll(hooksLF, "\n", "\r\n")
	after := []byte(`{"env":{"K":"v"},"model":"opus","hooks":` + postHooks + "}\n")
	before := []byte(`{"env":{"K":"v"},"model":"opus"}` + "\n")

	tests := map[string]struct {
		// cur is the file at rollback and want the literal result, both without a final newline.
		cur, want string
		// lineEnd is the final newline the second run appends to both cur and want.
		lineEnd string
	}{
		"success: hooks as the first member with LF, a space before the comma and a tab and newline after it": {
			cur:     "{\n  \"hooks\": " + hooksLF + " ,\t\n  \"env\": {\"K\": \"v\"},\n  \"model\": \"opus\"\n}",
			want:    "{\n   \t\n  \"env\": {\"K\": \"v\"},\n  \"model\": \"opus\"\n}",
			lineEnd: "\n",
		},
		"success: hooks as a middle member with LF, a tab before the comma in front of it and newlines around the comma after it": {
			cur:     "{\n  \"env\": {\"K\": \"v\"}\t,  \"hooks\":" + hooksLF + "\n  ,\n\t\"model\": \"opus\"\n}",
			want:    "{\n  \"env\": {\"K\": \"v\"}\t,  \n  \n\t\"model\": \"opus\"\n}",
			lineEnd: "\n",
		},
		"success: hooks as the last member with LF, a newline before the comma and a tab after it": {
			cur:     "{\n  \"env\": {\"K\": \"v\"},\n  \"model\": \"opus\" \n ,\t\"hooks\" : " + hooksLF + " \n}",
			want:    "{\n  \"env\": {\"K\": \"v\"},\n  \"model\": \"opus\" \n \t \n}",
			lineEnd: "\n",
		},
		"success: hooks as the only member with LF and tabs around its name": {
			cur:     "{ \n\t\"hooks\":\t" + hooksLF + "\n }",
			want:    "{ \n\t\n }",
			lineEnd: "\n",
		},
		"success: hooks as the first member with CRLF and two line ends after the comma": {
			cur:     "{\r\n\t\"hooks\": " + hooksCRLF + ",\r\n\r\n  \"env\": {\"K\": \"v\"},\r\n  \"model\": \"opus\"\r\n}",
			want:    "{\r\n\t\r\n\r\n  \"env\": {\"K\": \"v\"},\r\n  \"model\": \"opus\"\r\n}",
			lineEnd: "\r\n",
		},
		"success: hooks as a middle member with CRLF and a line end on both sides of the comma after it": {
			cur:     "{\r\n  \"env\": {\"K\": \"v\"} ,\r\n  \"hooks\": " + hooksCRLF + "\r\n,\r\n  \"model\": \"opus\"\r\n}",
			want:    "{\r\n  \"env\": {\"K\": \"v\"} ,\r\n  \r\n\r\n  \"model\": \"opus\"\r\n}",
			lineEnd: "\r\n",
		},
		"success: hooks as the last member with CRLF, a tab before the comma and a tab before the closing line end": {
			cur:     "{\r\n  \"env\": {\"K\": \"v\"},\r\n  \"model\": \"opus\"\r\n\t,\r\n  \"hooks\": " + hooksCRLF + "\t\r\n}",
			want:    "{\r\n  \"env\": {\"K\": \"v\"},\r\n  \"model\": \"opus\"\r\n\t\r\n  \t\r\n}",
			lineEnd: "\r\n",
		},
		"success: hooks as the only member with CRLF and a space before its colon": {
			cur:     "{\r\n  \"hooks\" :" + hooksCRLF + "\r\n}",
			want:    "{\r\n  \r\n}",
			lineEnd: "\r\n",
		},
		"success: hooks as the first member of a compact file that starts with a byte order mark": {
			cur:     restoreTBOM + "{\"hooks\":" + postHooks + " , \"env\":{\"K\":\"v\"},\"model\":\"opus\"}",
			want:    restoreTBOM + "{  \"env\":{\"K\":\"v\"},\"model\":\"opus\"}",
			lineEnd: "\n",
		},
		"success: hooks as a middle member whose name is spelled with an escape": {
			cur:     "{\"env\": {\"K\": \"v\"},\n  \"hook\\u0073\": " + hooksLF + "\n  , \"model\": \"opus\"}",
			want:    "{\"env\": {\"K\": \"v\"},\n  \n   \"model\": \"opus\"}",
			lineEnd: "\n",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for _, final := range [...]struct{ label, suffix string }{{"without a final newline", ""}, {"with a final newline", tt.lineEnd}} {
				t.Run(final.label, func(t *testing.T) {
					cur := []byte(tt.cur + final.suffix)
					want := []byte(tt.want + final.suffix)
					if bytes.Equal(cur, after) {
						t.Fatalf("fixture precondition: the file at rollback is byte-identical to the post-image")
					}
					restoreTCheckSameHooks(t, cur, after)
					restoreTCheckRemovalFixture(t, cur, want)
					if hooks := restoreTFixtureHooks(t, "the pre-image", before); len(hooks) != 0 {
						t.Fatalf("fixture precondition: the pre-image names hooks")
					}

					r := restoreTCall(t, cur, before, after)
					restoreTCheckRestored(t, r)
					if !bytes.Equal(r.got, want) {
						t.Errorf("RestoreReadinessHooks removed other bytes than the hooks member and one separator comma (-want +got):\n%s", gocmp.Diff(string(want), string(r.got)))
					}
				})
			}
		})
	}
}

// TestRestoreReadinessHooksInsertsPreImageHooks covers a restore whose file at rollback and post-image have no hooks
// member while the pre-image has one: the result holds exactly one top-level hooks member whose value is the
// pre-image's hooks value byte for byte, and it is the file at rollback with one contiguous insertion. Where the member
// goes and the whitespace around it are free.
func TestRestoreReadinessHooksInsertsPreImageHooks(t *testing.T) {
	tests := map[string]struct {
		// cur is the file at rollback and after the post-image.
		cur, after string
		// The pre-image is beforeHead, then beforeValue as its hooks value, then beforeTail.
		beforeHead, beforeValue, beforeTail string
	}{
		"success: a file without hooks gets one hooks member holding the pre-image's value as written": {
			cur:         "{\n  \"env\": {\"ANTHROPIC_BASE_URL\": \"https://api.anthropic.com\"},\n  \"model\": \"opus\"\n}\n",
			after:       "{\n  \"env\": {\"ANTHROPIC_BASE_URL\": \"https://api.anthropic.com\"}\n}\n",
			beforeHead:  "{\n  \"env\": {\"ANTHROPIC_BASE_URL\": \"https://api.anthropic.com\"},\n  \"hooks\": ",
			beforeValue: "{\n      \"SessionStart\": [{\"matcher\": \"startup|resume\", \"hooks\": [{\"type\": \"command\", \"command\": \"echo legacy\", \"timeout\": 35.0}]}]\n  }",
			beforeTail:  "\n}\n",
		},
		"success: an empty object gets one hooks member holding the pre-image's compact value": {
			cur:         "{}",
			after:       "{ }\n",
			beforeHead:  `{"hooks":`,
			beforeValue: `{"Stop":[{"hooks":[{"type":"command","command":"echo stop"}]}]}`,
			beforeTail:  "}",
		},
		"success: CRLF line ends inside the pre-image's value are kept when it is inserted into a file with LF line ends": {
			cur:         "{\n  \"env\": {}\n}\n",
			after:       "{\"env\":{}}\n",
			beforeHead:  "{\r\n  \"env\": {},\r\n  \"hooks\": ",
			beforeValue: "{\r\n    \"Stop\": [{\"hooks\": [{\"type\": \"command\", \"command\": \"echo stop\"}]}]\r\n  }",
			beforeTail:  "\r\n}\r\n",
		},
		"success: LF line ends inside the pre-image's value are kept when it is inserted into a file with CRLF line ends": {
			cur:         "{\r\n  \"env\": {}\r\n}\r\n",
			after:       "{\"env\":{}}\n",
			beforeHead:  "{\n  \"env\": {},\n  \"hooks\": ",
			beforeValue: "{\n    \"Stop\": [{\"hooks\": [{\"type\": \"command\", \"command\": \"echo stop\"}]}]\n  }",
			beforeTail:  "\n}\n",
		},
		"success: a file that starts with a byte order mark keeps it in front of the inserted member": {
			cur:         restoreTBOM + "{\"env\": {}}\n",
			after:       "{\"env\":{}}\n",
			beforeHead:  `{"env":{},"hooks":`,
			beforeValue: `{"Stop":[]}`,
			beforeTail:  "}\n",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cur, after := []byte(tt.cur), []byte(tt.after)
			before := []byte(tt.beforeHead + tt.beforeValue + tt.beforeTail)
			if bytes.Equal(cur, after) {
				t.Fatalf("fixture precondition: the file at rollback is byte-identical to the post-image")
			}
			for _, doc := range [...]struct {
				what string
				data []byte
			}{{"the file at rollback", cur}, {"the post-image", after}} {
				if hooks := restoreTFixtureHooks(t, doc.what, doc.data); len(hooks) != 0 {
					t.Fatalf("fixture precondition: %s names hooks", doc.what)
				}
			}
			if value := restoreTFixtureHooksValue(t, "the pre-image", before); string(value) != tt.beforeValue {
				t.Fatalf("fixture precondition: the pre-image's hooks value is %q, not the row's value", value)
			}

			r := restoreTCall(t, cur, before, after)
			restoreTCheckRestored(t, r)
			restoreTCheckInserted(t, r.got, cur, tt.beforeValue)
		})
	}
}

// TestRestoreReadinessHooksRefusesFileNamingHooksTwice covers a file at rollback that names the top-level hooks
// member twice while its last occurrence, the one JSON.parse reads, equals the post-image's hooks: that is an error
// with nothing for the caller to write, not a conflict and not a restore, whatever the shadowed first occurrence holds.
func TestRestoreReadinessHooksRefusesFileNamingHooksTwice(t *testing.T) {
	const postHooks = `{"Stop":[{"hooks":[{"type":"command","command":"echo stop"}]}]}`
	after := []byte(`{"env":{},"hooks":` + postHooks + `}`)
	withHooks := `{"env":{},"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo legacy"}]}]}}`
	withoutHooks := `{"env":{}}`

	tests := map[string]struct {
		// cur is the file at rollback and before the pre-image.
		cur, before string
	}{
		"error: a file naming hooks twice is refused when the pre-image has hooks": {
			cur:    `{"hooks":{"Stop":[]},"env":{"K":"v"},"hooks":` + postHooks + `}`,
			before: withHooks,
		},
		"error: a file naming hooks twice is refused when the pre-image has none": {
			cur:    `{"hooks":{"Stop":[]},"env":{"K":"v"},"hooks":` + postHooks + `}`,
			before: withoutHooks,
		},
		"error: a file naming hooks twice is refused when the shadowed first occurrence repeats a name with different values": {
			cur:    `{"hooks":{"Stop":[{"hooks":[]}],"Stop":[]},"env":{"K":"v"},"hooks":` + postHooks + `}`,
			before: withHooks,
		},
		"error: a file naming hooks twice, once spelled with an escape, is refused": {
			cur:    `{"hooks":{"Stop":[]},"env":{"K":"v"},"hook\u0073":` + postHooks + `}`,
			before: withHooks,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cur, before := []byte(tt.cur), []byte(tt.before)
			if bytes.Equal(cur, after) {
				t.Fatalf("fixture precondition: the file at rollback is byte-identical to the post-image")
			}
			hooks := restoreTFixtureHooks(t, "the file at rollback", cur)
			if len(hooks) != 2 {
				t.Fatalf("fixture precondition: the file at rollback names hooks %d times at the top level, want twice", len(hooks))
			}
			last := hooks[len(hooks)-1]
			if got := restoreTCompact(t, cur[last.value:last.end]); got != postHooks {
				t.Fatalf("fixture precondition: the last hooks occurrence %s does not equal the post-image's hooks %s", got, postHooks)
			}

			restoreTCheckRefused(t, restoreTCall(t, cur, before, after))
		})
	}
}

// TestRestoreReadinessHooksEqualityEdgeCases pins how the hooks of the file at rollback are compared with the
// post-image's. Numbers compare by value, and a number never equals null, not even one outside the float range such
// as 1e999. Null, an empty object, an array and a string are values like any other; two arrays or two strings are
// equal only when their contents are, element by element and in order. A name repeated with equal values is not
// ambiguous, even 200 levels deep, and names are told apart by their UTF-16 code units. The pre-image has no hooks
// member, so a restore removes the member and its separator comma.
func TestRestoreReadinessHooksEqualityEdgeCases(t *testing.T) {
	before := []byte(`{"env":{"K":"v"}}`)
	const restored = `{"env":{"K":"v"}}`

	// Two hooks values nested 200 objects deep; at every level the file's object names d twice with equal values.
	var deepCur, deepAfter strings.Builder
	for range 200 {
		deepCur.WriteString(`{"d":[1,{"x":true}],"d":[1,{"x":true}],"n":`)
		deepAfter.WriteString(`{"d":[1,{"x":true}],"n":`)
	}
	for _, b := range [...]*strings.Builder{&deepCur, &deepAfter} {
		b.WriteString("{}")
		b.WriteString(strings.Repeat("}", 200))
	}

	tests := map[string]struct {
		// cur is the file at rollback and after the post-image.
		cur, after string
		// want is the literal result of a restore; empty for a conflict.
		want string
	}{
		"success: hooks that write the number 1 as 1.0 restore": {
			cur:   `{"env":{"K":"v"},"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop","timeout":1.0}]}]}}`,
			after: `{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop","timeout":1}]}]}}`,
			want:  restored,
		},
		"success: hooks that write the number 1 as 1e0 restore": {
			cur:   `{"env":{"K":"v"},"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop","timeout":1e0}]}]}}`,
			after: `{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop","timeout":1}]}]}}`,
			want:  restored,
		},
		"success: hooks that write the number 1.0 as 1e0 restore": {
			cur:   `{"env":{"K":"v"},"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop","timeout":1e0}]}]}}`,
			after: `{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop","timeout":1.0}]}]}}`,
			want:  restored,
		},
		"success: null hooks equal to the post-image's null hooks restore": {
			cur:   `{"env":{"K":"v"},"hooks":null}`,
			after: `{"hooks":null}`,
			want:  restored,
		},
		"error: a file without hooks while the post-image's hooks are null is a conflict": {
			cur:   `{"env":{"K":"v"}}`,
			after: `{"hooks":null}`,
		},
		"error: null hooks while the post-image has no hooks member is a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":null}`,
			after: `{"env":{}}`,
		},
		"error: null hooks while the post-image's hooks are the number 1e999 are a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":null}`,
			after: `{"hooks":1e999}`,
		},
		"error: hooks that are the number 1e999 while the post-image's hooks are null are a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":1e999}`,
			after: `{"hooks":null}`,
		},
		"success: empty-object hooks equal to the post-image's empty object restore": {
			cur:   `{"env":{"K":"v"},"hooks":{ }}`,
			after: `{"hooks":{}}`,
			want:  restored,
		},
		"error: empty-array hooks while the post-image's hooks are an empty object is a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":[]}`,
			after: `{"hooks":{}}`,
		},
		"success: array hooks equal to the post-image's array restore": {
			cur:   `{"env":{"K":"v"},"hooks":[ "x" , 1 ]}`,
			after: `{"hooks":["x",1]}`,
			want:  restored,
		},
		"success: string hooks equal to the post-image's string restore": {
			cur:   `{"env":{"K":"v"},"hooks":"\u0078"}`,
			after: `{"hooks":"x"}`,
			want:  restored,
		},
		"error: array hooks whose second element differs from the post-image's array are a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":["x",1]}`,
			after: `{"hooks":["x",2]}`,
		},
		"error: array hooks with one element more than the post-image's array are a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":["x",1,1]}`,
			after: `{"hooks":["x",1]}`,
		},
		"error: array hooks with one element fewer than the post-image's array are a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":["x"]}`,
			after: `{"hooks":["x",1]}`,
		},
		"error: array hooks holding the post-image's elements in another order are a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":[1,"x"]}`,
			after: `{"hooks":["x",1]}`,
		},
		"error: string hooks that differ from the post-image's string are a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":"y"}`,
			after: `{"hooks":"x"}`,
		},
		"success: a name the hooks repeat with equal values restores": {
			cur:   `{"env":{"K":"v"},"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop"}]}],"Stop":[{"hooks":[{"type":"command","command":"echo stop"}]}]}}`,
			after: `{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop"}]}]}}`,
			want:  restored,
		},
		"success: a name the hooks repeat with equal objects whose members are ordered differently restores": {
			cur:   `{"env":{"K":"v"},"hooks":{"Stop":[{"hooks":[{"type":"command","command":"echo stop"}]}],"Stop":[{"hooks":[{"command":"echo stop","type":"command"}]}]}}`,
			after: `{"hooks":{"Stop":[{"hooks":[{"command":"echo stop","type":"command"}]}]}}`,
			want:  restored,
		},
		"success: names repeated with equal values at every level of hooks nested 200 objects deep restore": {
			cur:   `{"env":{"K":"v"},"hooks":` + deepCur.String() + `}`,
			after: `{"hooks":` + deepAfter.String() + `}`,
			want:  restored,
		},
		"success: an escaped surrogate pair names the same member as the literal character": {
			cur:   `{"env":{"K":"v"},"hooks":{"\ud83d\ude00":[]}}`,
			after: "{\"hooks\":{\"\U0001f600\":[]}}",
			want:  restored,
		},
		"error: the lone surrogates U+D800 and U+D801 name different members, so the hooks are a conflict": {
			cur:   `{"env":{"K":"v"},"hooks":{"\ud801":[]}}`,
			after: `{"hooks":{"\ud800":[]}}`,
		},
		"error: the lone surrogate U+D800 and U+FFFD name different members, so the hooks are a conflict": {
			cur:   "{\"env\":{\"K\":\"v\"},\"hooks\":{\"\ufffd\":[]}}",
			after: `{"hooks":{"\ud800":[]}}`,
		},
		"success: the lone surrogates U+D800 and U+D801 and U+FFFD name three members, not one repeated name": {
			cur:   "{\"env\":{\"K\":\"v\"},\"hooks\":{\"\\ud800\":1,\"\\ud801\":2,\"\ufffd\":3}}",
			after: "{\"hooks\":{\"\\ud800\":1,\"\\ud801\":2,\"\ufffd\":3}}",
			want:  restored,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cur, after := []byte(tt.cur), []byte(tt.after)
			if bytes.Equal(cur, after) {
				t.Fatalf("fixture precondition: the file at rollback is byte-identical to the post-image")
			}
			if hooks := restoreTFixtureHooks(t, "the pre-image", before); len(hooks) != 0 {
				t.Fatalf("fixture precondition: the pre-image names hooks")
			}
			restoreTFixtureHooks(t, "the post-image", after)
			if tt.want != "" {
				restoreTCheckRemovalFixture(t, cur, []byte(tt.want))
			} else {
				restoreTFixtureHooks(t, "the file at rollback", cur)
			}

			r := restoreTCall(t, cur, before, after)
			if tt.want == "" {
				restoreTCheckConflict(t, r)
				return
			}
			restoreTCheckRestored(t, r)
			if string(r.got) != tt.want {
				t.Errorf("restored settings mismatch (-want +got):\n%s", gocmp.Diff(tt.want, string(r.got)))
			}
		})
	}
}

// TestRestoreReadinessHooksResultSharesNoInput covers the slice a restore returns: neither the call nor a later
// write through every byte the returned slice can reach changes any of the three inputs, on a restore that replaces,
// removes or inserts the hooks member and on the byte-identical path that returns the pre-image.
func TestRestoreReadinessHooksResultSharesNoInput(t *testing.T) {
	// A hooks value written exactly as the package's editor writes a member value, so the expected result holds
	// whichever way a body spells the value it puts in.
	editorValue := "{\n    \"Stop\": []\n  }"

	tests := map[string]struct {
		// cur is the file at rollback, before the pre-image and after the post-image.
		cur, before, after string
		// want is the exact result; insertedValue, when set, replaces it with the check that the result is cur with
		// one insertion holding that hooks value.
		want, insertedValue string
	}{
		"success: a restore that replaces the hooks value shares no input": {
			cur:    `{"env":{"K":"v"},"hooks":{"Stop":[{"hooks":[]}]}}`,
			before: `{"env":{},"hooks":` + editorValue + `}`,
			after:  `{"hooks":{"Stop":[{"hooks":[]}]}}`,
			want:   `{"env":{"K":"v"},"hooks":` + editorValue + `}`,
		},
		"success: a restore that removes the hooks member shares no input": {
			cur:    `{"env":{"K":"v"},"hooks":{"Stop":[]}}`,
			before: `{"env":{}}`,
			after:  `{"hooks":{"Stop":[]}}`,
			want:   `{"env":{"K":"v"}}`,
		},
		"success: a restore that inserts the hooks member shares no input": {
			cur:           `{"env":{"K":"v"}}`,
			before:        `{"env":{},"hooks":` + editorValue + `}`,
			after:         `{"env":{}}`,
			insertedValue: editorValue,
		},
		"success: byte-identical cur and after return the pre-image without sharing it": {
			cur:    `{"env":{},"hooks":{"Stop":[]}}`,
			before: `{"env":{},"hooks":{"Stop":[{"hooks":[]}]}}`,
			after:  `{"env":{},"hooks":{"Stop":[]}}`,
			want:   `{"env":{},"hooks":{"Stop":[{"hooks":[]}]}}`,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cur, before, after := []byte(tt.cur), []byte(tt.before), []byte(tt.after)
			for _, doc := range [...]struct {
				what string
				data []byte
			}{{"the file at rollback", cur}, {"the pre-image", before}, {"the post-image", after}} {
				restoreTFixtureHooks(t, doc.what, doc.data)
			}

			r := restoreTCall(t, cur, before, after)
			restoreTCheckRestored(t, r)
			if tt.insertedValue != "" {
				restoreTCheckInserted(t, r.got, cur, tt.insertedValue)
			} else if string(r.got) != tt.want {
				t.Errorf("restored settings mismatch (-want +got):\n%s", gocmp.Diff(tt.want, string(r.got)))
			}

			reach := r.got[:cap(r.got)]
			for i := range reach {
				reach[i] ^= 0xff
			}
			restoreTSameInputs(t, "overwriting every byte the returned slice reaches", r)
		})
	}
}

// TestRestoreReadinessHooksMalformedInput covers inputs that are not one JSON object. Off the byte-identical path a
// file at rollback, a pre-image or a post-image with data after its root object, or with a malformed member anywhere
// inside it, is an error with nothing to write. On the byte-identical path the pre-image comes back verbatim without
// any input being parsed.
func TestRestoreReadinessHooksMalformedInput(t *testing.T) {
	tests := map[string]struct {
		// cur is the file at rollback, before the pre-image and after the post-image.
		cur, before, after string
		// invalid names the inputs that are not one JSON object.
		invalid []string
		wantErr bool
	}{
		"success: byte-identical cur and after that are not JSON return a pre-image that is not JSON verbatim": {
			cur:     `{"hooks": not json`,
			before:  `also [not json`,
			after:   `{"hooks": not json`,
			invalid: []string{"cur", "before", "after"},
		},
		"success: byte-identical cur and after return a pre-image with data after its root object verbatim": {
			cur:     `{"hooks":{"Stop":[]}}`,
			before:  `{"hooks":{"Stop":[{"hooks":[]}]}} trailing`,
			after:   `{"hooks":{"Stop":[]}}`,
			invalid: []string{"before"},
		},
		"error: a file at rollback with data after its root object is refused": {
			cur:     `{"env":{"K":"v"},"hooks":{"Stop":[]}}}`,
			before:  `{"env":{}}`,
			after:   `{"hooks":{"Stop":[]}}`,
			invalid: []string{"cur"},
			wantErr: true,
		},
		"error: a pre-image with data after its root object is refused": {
			cur:     `{"env":{"K":"v"},"hooks":{"Stop":[]}}`,
			before:  `{"env":{},"hooks":{"Stop":[{"hooks":[]}]}} x`,
			after:   `{"hooks":{"Stop":[]}}`,
			invalid: []string{"before"},
			wantErr: true,
		},
		"error: a post-image with data after its root object is refused": {
			cur:     `{"env":{"K":"v"},"hooks":{"Stop":[]}}`,
			before:  `{"env":{}}`,
			after:   `{"hooks":{"Stop":[]}},`,
			invalid: []string{"after"},
			wantErr: true,
		},
		"error: a file at rollback with a malformed member after the member that follows hooks is refused": {
			cur:     `{"hooks":{"Stop":[]},"env":{"K":"v"},"model":[1,,2]}`,
			before:  `{"env":{}}`,
			after:   `{"hooks":{"Stop":[]}}`,
			invalid: []string{"cur"},
			wantErr: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cur, before, after := []byte(tt.cur), []byte(tt.before), []byte(tt.after)
			if bytes.Equal(cur, after) == tt.wantErr {
				t.Fatalf("fixture precondition: byte-identical cur and after = %v, want %v", bytes.Equal(cur, after), !tt.wantErr)
			}
			for _, doc := range [...]struct {
				name string
				data []byte
			}{{"cur", cur}, {"before", before}, {"after", after}} {
				_, err := restoreTMembers(doc.data)
				if want := slices.Contains(tt.invalid, doc.name); (err != nil) != want {
					t.Fatalf("fixture precondition: %s is not one JSON object = %v, want %v (%v)", doc.name, err != nil, want, err)
				}
			}

			r := restoreTCall(t, cur, before, after)
			if tt.wantErr {
				restoreTCheckRefused(t, r)
				return
			}
			restoreTCheckRestored(t, r)
			if !bytes.Equal(r.got, before) {
				t.Errorf("the byte-identical path did not return the pre-image verbatim (-want +got):\n%s", gocmp.Diff(string(before), string(r.got)))
			}
		})
	}
}
