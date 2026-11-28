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

package shimstate_test

import (
	"encoding/json/jsontext"
	"math"
	"testing"
	"unicode/utf16"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

// shimTParsed is what a case decides about one parsed health document: the four consulted fields, and the document
// itself as JSON.stringify writes it, which shows its members, their last values and its original UTF-16 units.
type shimTParsed struct {
	OK                bool
	HasServingVersion bool
	ServingVersion    string
	ProxyRecovery     bool
	Document          string
}

func shimTParsedOf(h shimstate.Health) shimTParsed {
	doc, err := jsonx.EncodeWire(h.Document)
	text := string(doc)
	if err != nil {
		text = "encode error: " + err.Error()
	}
	return shimTParsed{
		OK:                h.OK,
		HasServingVersion: h.HasServingVersion,
		ServingVersion:    h.ServingVersion,
		ProxyRecovery:     h.ProxyRecovery,
		Document:          text,
	}
}

// shimTWire is what a case decides directly about one number of the parsed document, where JSON.stringify would not
// show it: its sign (a negative zero) and its infinity (an overflowing exponent), both of which stringify loses.
type shimTWire struct {
	// Member names the member of the document; Index is the element of that array member, or -1 for the member.
	Member string
	Index  int
	Kind   jsontext.Kind
	// Negative is the number's sign bit and Inf its infinity: 1, -1 or 0.
	Negative bool
	Inf      int
}

func shimTWireOf(doc jsonx.WireValue, member string, index int) (shimTWire, bool) {
	w := shimTWire{Member: member, Index: index}
	if doc.Kind != '{' {
		return w, false
	}
	for _, m := range doc.Members {
		if string(utf16.Decode(m.Name)) != member {
			continue
		}
		v := m.Value
		if index >= 0 {
			if v.Kind != '[' || index >= len(v.Elements) {
				return w, false
			}
			v = v.Elements[index]
		}
		w.Kind, w.Negative = v.Kind, math.Signbit(v.Number)
		switch {
		case math.IsInf(v.Number, 1):
			w.Inf = 1
		case math.IsInf(v.Number, -1):
			w.Inf = -1
		}
		return w, true
	}
	return w, false
}

// TestParseHealth decides how one /healthz body is read: JavaScript's truthiness for ok and for the selection of the
// serving version, the last of duplicate members, String() of the selected value as JavaScript spells it with every
// unpaired surrogate replaced, proxyRecovery only as the literal true, a document that is not an object having no
// members, and a body that is not one JSON document giving nothing at all.
func TestParseHealth(t *testing.T) {
	tests := map[string]struct {
		body string
		want shimTParsed
		// fails marks a body that is not one JSON document: the result must be (Health{}, false).
		fails bool
		// wire lists numbers of the document whose kind, sign and infinity are decided directly.
		wire []shimTWire
	}{
		"success: a realistic public document": {
			body: `{"ok":true,"version":"0.49.0","supervisorVersion":"0.50.0","supervisorPid":4242,"proxyRecovery":true}`,
			want: shimTParsed{OK: true, HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true, Document: `{"ok":true,"version":"0.49.0","supervisorVersion":"0.50.0","supervisorPid":4242,"proxyRecovery":true}`},
		},
		"success: a worker's own document has a version and no proxyRecovery": {
			body: `{"ok":true,"version":"0.50.0"}`,
			want: shimTParsed{OK: true, HasServingVersion: true, ServingVersion: "0.50.0", Document: `{"ok":true,"version":"0.50.0"}`},
		},
		"success: whitespace around the document is allowed": {
			body: " \r\n\t{\"ok\":true}\n ",
			want: shimTParsed{OK: true, Document: `{"ok":true}`},
		},

		// The truthiness of ok.
		"success: an absent ok is false": {
			body: `{}`,
			want: shimTParsed{Document: `{}`},
		},
		"success: ok null is false": {
			body: `{"ok":null}`,
			want: shimTParsed{Document: `{"ok":null}`},
		},
		"success: ok false is false": {
			body: `{"ok":false}`,
			want: shimTParsed{Document: `{"ok":false}`},
		},
		"success: ok zero is false": {
			body: `{"ok":0}`,
			want: shimTParsed{Document: `{"ok":0}`},
		},
		"success: ok negative zero is false": {
			body: `{"ok":-0}`,
			want: shimTParsed{Document: `{"ok":0}`},
			wire: []shimTWire{{Member: "ok", Index: -1, Kind: '0', Negative: true}},
		},
		"success: ok zero written with a fraction and an exponent is false": {
			body: `{"ok":0.0e5}`,
			want: shimTParsed{Document: `{"ok":0}`},
			wire: []shimTWire{{Member: "ok", Index: -1, Kind: '0'}},
		},
		"success: ok one is true": {
			body: `{"ok":1}`,
			want: shimTParsed{OK: true, Document: `{"ok":1}`},
		},
		"success: ok a negative number is true": {
			body: `{"ok":-0.5}`,
			want: shimTParsed{OK: true, Document: `{"ok":-0.5}`},
		},
		"success: ok an overflowing number is infinite and true": {
			body: `{"ok":1e400}`,
			want: shimTParsed{OK: true, Document: `{"ok":null}`},
			wire: []shimTWire{{Member: "ok", Index: -1, Kind: '0', Inf: 1}},
		},
		"success: ok the empty string is false": {
			body: `{"ok":""}`,
			want: shimTParsed{Document: `{"ok":""}`},
		},
		"success: ok the string 0 is true": {
			body: `{"ok":"0"}`,
			want: shimTParsed{OK: true, Document: `{"ok":"0"}`},
		},
		"success: ok the string false is true": {
			body: `{"ok":"false"}`,
			want: shimTParsed{OK: true, Document: `{"ok":"false"}`},
		},
		"success: ok an empty array is true": {
			body: `{"ok":[]}`,
			want: shimTParsed{OK: true, Document: `{"ok":[]}`},
		},
		"success: ok an empty object is true": {
			body: `{"ok":{}}`,
			want: shimTParsed{OK: true, Document: `{"ok":{}}`},
		},
		"success: the last of two ok members decides when it is true": {
			body: `{"ok":false,"ok":true}`,
			want: shimTParsed{OK: true, Document: `{"ok":true}`},
		},
		"success: the last of two ok members decides when it is false": {
			body: `{"ok":true,"ok":false}`,
			want: shimTParsed{Document: `{"ok":false}`},
		},

		// The selection of the serving version.
		"success: supervisorVersion is selected before version": {
			body: `{"supervisorVersion":"1.2.3","version":"0.9.0"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1.2.3", Document: `{"supervisorVersion":"1.2.3","version":"0.9.0"}`},
		},
		"success: an empty supervisorVersion falls back to version": {
			body: `{"supervisorVersion":"","version":"0.9.0"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "0.9.0", Document: `{"supervisorVersion":"","version":"0.9.0"}`},
		},
		"success: a zero supervisorVersion falls back to version": {
			body: `{"supervisorVersion":0,"version":"0.9.0"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "0.9.0", Document: `{"supervisorVersion":0,"version":"0.9.0"}`},
		},
		"success: a null supervisorVersion falls back to version": {
			body: `{"supervisorVersion":null,"version":"0.9.0"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "0.9.0", Document: `{"supervisorVersion":null,"version":"0.9.0"}`},
		},
		"success: a false supervisorVersion falls back to version": {
			body: `{"supervisorVersion":false,"version":"0.9.0"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "0.9.0", Document: `{"supervisorVersion":false,"version":"0.9.0"}`},
		},
		"success: version alone is selected": {
			body: `{"version":"0.9.0"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "0.9.0", Document: `{"version":"0.9.0"}`},
		},
		"success: two empty versions select nothing": {
			body: `{"supervisorVersion":"","version":""}`,
			want: shimTParsed{Document: `{"supervisorVersion":"","version":""}`},
		},
		"success: a selected empty array is a version whose text is empty": {
			body: `{"supervisorVersion":[],"version":"0.9.0"}`,
			want: shimTParsed{HasServingVersion: true, Document: `{"supervisorVersion":[],"version":"0.9.0"}`},
		},
		"success: the last of two supervisorVersion members decides": {
			body: `{"supervisorVersion":"1.0.0","supervisorVersion":"2.0.0"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "2.0.0", Document: `{"supervisorVersion":"2.0.0"}`},
		},
		"success: an empty last supervisorVersion falls back to version": {
			body: `{"supervisorVersion":"1.0.0","version":"0.5.0","supervisorVersion":""}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "0.5.0", Document: `{"supervisorVersion":"","version":"0.5.0"}`},
		},

		// String() of the selected value.
		"success: a version with a prefix and a suffix is kept as written": {
			body: `{"version":"v1.2.3-dev+abc"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "v1.2.3-dev+abc", Document: `{"version":"v1.2.3-dev+abc"}`},
		},
		"success: a true version is the text true": {
			body: `{"version":true}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "true", Document: `{"version":true}`},
		},
		"success: an integral number has no fraction": {
			body: `{"version":2.0}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "2", Document: `{"version":2}`},
		},
		"success: a number with an exponent below 21 digits is written out": {
			body: `{"version":1E20}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "100000000000000000000", Document: `{"version":100000000000000000000}`},
		},
		"success: a number of 22 digits is written with a signed exponent": {
			body: `{"version":1e21}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1e+21", Document: `{"version":1e+21}`},
		},
		"success: a large number with a fraction of its mantissa": {
			body: `{"version":1.5e300}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1.5e+300", Document: `{"version":1.5e+300}`},
		},
		"success: a small number down to six fractional zeros is written out": {
			body: `{"version":0.000001}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "0.000001", Document: `{"version":0.000001}`},
		},
		"success: a smaller number is written with a negative exponent": {
			body: `{"version":1e-7}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1e-7", Document: `{"version":1e-7}`},
		},
		"success: the smallest subnormal number": {
			body: `{"version":5e-324}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "5e-324", Document: `{"version":5e-324}`},
		},
		"success: a negative fraction": {
			body: `{"version":-1.5}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "-1.5", Document: `{"version":-1.5}`},
		},
		"success: a decimal exponent that makes a fraction": {
			body: `{"version":123e-2}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1.23", Document: `{"version":1.23}`},
		},
		"success: the shortest spelling that reads back as the same number": {
			body: `{"version":0.30000000000000004}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "0.30000000000000004", Document: `{"version":0.30000000000000004}`},
		},
		"success: an integer beyond double precision is rounded to the nearest double": {
			body: `{"version":9007199254740993}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "9007199254740992", Document: `{"version":9007199254740992}`},
		},
		"success: an overflowing exponent is Infinity": {
			body: `{"version":1e400}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "Infinity", Document: `{"version":null}`},
			wire: []shimTWire{{Member: "version", Index: -1, Kind: '0', Inf: 1}},
		},
		"success: a negative overflowing exponent is -Infinity": {
			body: `{"version":-1e400}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "-Infinity", Document: `{"version":null}`},
			wire: []shimTWire{{Member: "version", Index: -1, Kind: '0', Negative: true, Inf: -1}},
		},
		"success: an array joins every element, falsy ones included, with an empty null": {
			body: `{"version":[false,0,null,[true]]}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "false,0,,true", Document: `{"version":[false,0,null,[true]]}`},
		},
		"success: an array of one null is empty text but a selected version": {
			body: `{"version":[null]}`,
			want: shimTParsed{HasServingVersion: true, Document: `{"version":[null]}`},
		},
		"success: an array of two nulls is one comma": {
			body: `{"version":[null,null]}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: ",", Document: `{"version":[null,null]}`},
		},
		"success: nested arrays are flattened by the same conversion": {
			body: `{"version":[[1,[2,[3]]],[],4]}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1,2,3,,4", Document: `{"version":[[1,[2,[3]]],[],4]}`},
		},
		"success: array elements are numbers and strings as String writes them": {
			body: `{"version":["a",true,-0,1e21,1e-7,1e400,-1e400,{}]}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "a,true,0,1e+21,1e-7,Infinity,-Infinity,[object Object]", Document: `{"version":["a",true,0,1e+21,1e-7,null,null,{}]}`},
			wire: []shimTWire{
				{Member: "version", Index: 2, Kind: '0', Negative: true},
				{Member: "version", Index: 5, Kind: '0', Inf: 1},
				{Member: "version", Index: 6, Kind: '0', Negative: true, Inf: -1},
			},
		},
		"success: an object is [object Object]": {
			body: `{"version":{"major":1}}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "[object Object]", Document: `{"version":{"major":1}}`},
		},
		"success: an object with its own toString member is still [object Object]": {
			body: `{"version":{"toString":"1.2.3"}}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "[object Object]", Document: `{"version":{"toString":"1.2.3"}}`},
		},
		"success: an object with its own valueOf member is [object Object]": {
			body: `{"version":{"valueOf":"1.2.3"}}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "[object Object]", Document: `{"version":{"valueOf":"1.2.3"}}`},
		},

		// The text of a selected string.
		"success: escapes in a string are decoded": {
			body: `{"version":"a\"b\\c\né"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "a\"b\\c\né", Document: `{"version":"a\"b\\c\né"}`},
		},
		"success: a surrogate pair is one character": {
			body: `{"version":"1.2.3-😀"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1.2.3-\U0001F600", Document: "{\"version\":\"1.2.3-\U0001F600\"}"},
		},
		"success: an unpaired high surrogate is U+FFFD in the text and kept in the document": {
			body: `{"version":"1.2.3-\ud800"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1.2.3-�", Document: `{"version":"1.2.3-\ud800"}`},
		},
		"success: an unpaired low surrogate is U+FFFD in the text and kept in the document": {
			body: `{"version":"\udc00x"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "�x", Document: `{"version":"\udc00x"}`},
		},
		"success: a reversed surrogate pair is two U+FFFD": {
			body: `{"version":"\ude00\ud83d"}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "��", Document: `{"version":"\ude00\ud83d"}`},
		},
		"success: an unpaired surrogate in an array element is U+FFFD": {
			body: `{"version":["\ud800",1]}`,
			want: shimTParsed{HasServingVersion: true, ServingVersion: "�,1", Document: `{"version":["\ud800",1]}`},
		},
		"success: an invalid UTF-8 byte in the body is read as U+FFFD": {
			body: "{\"version\":\"1.2.\xff\"}",
			want: shimTParsed{HasServingVersion: true, ServingVersion: "1.2.�", Document: "{\"version\":\"1.2.�\"}"},
		},

		// proxyRecovery.
		"success: proxyRecovery true": {
			body: `{"proxyRecovery":true}`,
			want: shimTParsed{ProxyRecovery: true, Document: `{"proxyRecovery":true}`},
		},
		"success: proxyRecovery one is not the literal true": {
			body: `{"proxyRecovery":1}`,
			want: shimTParsed{Document: `{"proxyRecovery":1}`},
		},
		"success: proxyRecovery the string true is not the literal true": {
			body: `{"proxyRecovery":"true"}`,
			want: shimTParsed{Document: `{"proxyRecovery":"true"}`},
		},
		"success: proxyRecovery an array holding true is not the literal true": {
			body: `{"proxyRecovery":[true]}`,
			want: shimTParsed{Document: `{"proxyRecovery":[true]}`},
		},
		"success: proxyRecovery false": {
			body: `{"proxyRecovery":false}`,
			want: shimTParsed{Document: `{"proxyRecovery":false}`},
		},
		"success: the last of two proxyRecovery members decides": {
			body: `{"proxyRecovery":true,"proxyRecovery":1}`,
			want: shimTParsed{Document: `{"proxyRecovery":1}`},
		},

		// Documents that are not objects have no members.
		"success: an array document has no members": {
			body: `[{"ok":true,"version":"1.2.3","proxyRecovery":true}]`,
			want: shimTParsed{Document: `[{"ok":true,"version":"1.2.3","proxyRecovery":true}]`},
		},
		"success: a string document has no members": {
			body: `"ok"`,
			want: shimTParsed{Document: `"ok"`},
		},
		"success: a true document has no members": {
			body: `true`,
			want: shimTParsed{Document: `true`},
		},
		"success: a null document has no members": {
			body: `null`,
			want: shimTParsed{Document: `null`},
		},
		"success: a number document has no members": {
			body: `5`,
			want: shimTParsed{Document: `5`},
		},

		// Bodies that are not one JSON document.
		"error: an empty body":                     {body: ``, fails: true},
		"error: a body of whitespace":              {body: " \n", fails: true},
		"error: an unterminated object":            {body: `{"ok":true`, fails: true},
		"error: a second document after the first": {body: `{"ok":true} {}`, fails: true},
		"error: text after the document":           {body: `{"ok":true}x`, fails: true},
		"error: a truncated literal":               {body: `{"ok":tru}`, fails: true},
		"error: single quotes":                     {body: `{'ok':true}`, fails: true},
		"error: a trailing comma in an object":     {body: `{"ok":true,}`, fails: true},
		"error: a trailing comma in an array":      {body: `[1,]`, fails: true},
		"error: a number with a leading zero":      {body: `01`, fails: true},
		"error: NaN is not JSON":                   {body: `NaN`, fails: true},
		"error: Infinity is not JSON":              {body: `{"version":Infinity}`, fails: true},
		"error: a plain text answer":               {body: `ok`, fails: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			type result struct {
				health shimstate.Health
				ok     bool
			}
			got, ok := shimTRun(t, "ParseHealth", func() result {
				h, ok := shimstate.ParseHealth([]byte(tt.body))
				return result{h, ok}
			})
			if !ok {
				return
			}
			if tt.fails {
				if got.ok {
					t.Errorf("ParseHealth(%q) reported a document; want false", tt.body)
				}
				if diff := gocmp.Diff(shimstate.Health{}, got.health); diff != "" {
					t.Errorf("ParseHealth(%q) returned a filled Health beside false (-want +got):\n%s", tt.body, diff)
				}
				return
			}
			if !got.ok {
				t.Fatalf("ParseHealth(%q) = false; want a document", tt.body)
			}
			if diff := gocmp.Diff(tt.want, shimTParsedOf(got.health)); diff != "" {
				t.Errorf("ParseHealth(%q) (-want +got):\n%s", tt.body, diff)
			}
			for _, want := range tt.wire {
				w, found := shimTWireOf(got.health.Document, want.Member, want.Index)
				if !found {
					t.Errorf("the document of %q has no number at member %q index %d", tt.body, want.Member, want.Index)
					continue
				}
				if diff := gocmp.Diff(want, w); diff != "" {
					t.Errorf("the number at member %q index %d of %q (-want +got):\n%s", want.Member, want.Index, tt.body, diff)
				}
			}
		})
	}
}
