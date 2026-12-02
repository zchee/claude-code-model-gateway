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

package route_test

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

func TestClassifyWireMatchesClassify(t *testing.T) {
	s := listedSnapshot()
	tests := map[string]struct {
		method  string
		target  string
		body    string
		hasWire bool
	}{
		"success: proxy codex":                 {method: "POST", target: "/v1/messages", body: `{"model":"claude-gpt-5.6-sol[1m]"}`, hasWire: true},
		"success: proxy kimi":                  {method: "POST", target: "/v1/messages/count_tokens?beta=1", body: `{"model":"claude-kimi-k3"}`, hasWire: true},
		"success: grok native":                 {method: "POST", target: "/v1/messages", body: `{"model":"claude-grok-4.7[1m]"}`, hasWire: true},
		"success: grok flattened":              {method: "POST", target: "/v1/messages", body: `{"model":"claude-grok-custom-2"}`, hasWire: true},
		"success: anthropic":                   {method: "POST", target: "/v1/messages", body: `{"model":"claude-opus-5-5"}`, hasWire: true},
		"success: duplicate model last wins":   {method: "POST", target: "/v1/messages", body: `{"model":"claude-gpt-9","model":"claude-opus-5"}`, hasWire: true},
		"success: escaped member name":         {method: "POST", target: "/v1/messages", body: `{"mod\u0065l":"claude-gpt-9"}`, hasWire: true},
		"success: non-string model":            {method: "POST", target: "/v1/messages", body: `{"model":123}`, hasWire: true},
		"success: missing model":               {method: "POST", target: "/v1/messages", body: `{"messages":[]}`, hasWire: true},
		"success: array body":                  {method: "POST", target: "/v1/messages", body: `[{"model":"claude-gpt-9"}]`, hasWire: true},
		"success: primitive body":              {method: "POST", target: "/v1/messages", body: `null`, hasWire: true},
		"success: surrogate pair model":        {method: "POST", target: "/v1/messages", body: "{\"model\":\"claude-gpt-\\ud83d\\ude00\"}", hasWire: true},
		"success: ill-formed utf8 in model":    {method: "POST", target: "/v1/messages", body: "{\"model\":\"claude-gpt-\xff\"}", hasWire: true},
		"error: lone high surrogate refused":   {method: "POST", target: "/v1/messages", body: "{\"model\":\"claude-gpt-\\ud800\"}", hasWire: true},
		"error: reversed surrogate refused":    {method: "POST", target: "/v1/messages", body: "{\"model\":\"claude-gpt-\\udc00\\ud800\"}", hasWire: true},
		"success: deepest accepted nesting":    {method: "POST", target: "/v1/messages", body: nestedBody(10000), hasWire: true},
		"error: nesting past limit refused":    {method: "POST", target: "/v1/messages", body: nestedBody(10001), hasWire: false},
		"error: invalid json syntax":           {method: "POST", target: "/v1/messages", body: `{"model":"claude-gpt-9",}`, hasWire: false},
		"error: trailing document":             {method: "POST", target: "/v1/messages", body: `{"model":"claude-gpt-9"} {}`, hasWire: false},
		"error: empty body":                    {method: "POST", target: "/v1/messages", body: "", hasWire: false},
		"success: non-messages path":           {method: "POST", target: "/v1/complete", body: `{"model":"claude-gpt-9"}`, hasWire: false},
		"success: drain bypasses body":         {method: "POST", target: "/drain", body: `{"model":"claude-gpt-9"}`, hasWire: false},
		"success: healthz bypasses body":       {method: "POST", target: "/healthz", body: `{"model":"claude-gpt-9"}`, hasWire: false},
		"success: get models bypasses body":    {method: "GET", target: "/v1/models", body: `{"model":"claude-gpt-9"}`, hasWire: false},
		"success: head bypasses body":          {method: "HEAD", target: "/v1/messages", body: `{"model":"claude-gpt-9"}`, hasWire: false},
		"success: prefix path with query":      {method: "PUT", target: "/v1/messages-test?x=1", body: `{"model":"claude-gpt-9"}`, hasWire: true},
		"success: foreign path with query ref": {method: "POST", target: "/other?path=/v1/messages", body: `{"model":"claude-gpt-9"}`, hasWire: false},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			body := []byte(tt.body)
			orig := bytes.Clone(body)

			want := s.Classify(tt.method, tt.target, body)
			got, wire, hasWire := s.ClassifyWire(tt.method, tt.target, body)
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("ClassifyWire decision (-Classify +ClassifyWire):\n%s", diff)
			}
			if hasWire != tt.hasWire {
				t.Errorf("hasWire = %t, want %t", hasWire, tt.hasWire)
			}
			if !bytes.Equal(orig, body) {
				t.Error("input body was mutated")
			}
			if hasWire {
				wantWire, err := jsonx.DecodeWire(body)
				if err != nil {
					t.Fatalf("DecodeWire failed when hasWire=true: %v", err)
				}
				if !wireEqual(wantWire, wire) {
					t.Errorf("returned WireValue differs from DecodeWire (want kind=%q, got kind=%q)", wantWire.Kind, wire.Kind)
				}
			} else if wire.Kind != 0 {
				t.Errorf("wire.Kind = %q when hasWire=false, want 0", wire.Kind)
			}
		})
	}
}

func wireEqual(a, b jsonx.WireValue) bool {
	type pair struct{ a, b jsonx.WireValue }
	stack := []pair{{a, b}}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		x, y := cur.a, cur.b
		if x.Kind != y.Kind ||
			!slices.Equal(x.Text, y.Text) ||
			math.Float64bits(x.Number) != math.Float64bits(y.Number) ||
			len(x.Elements) != len(y.Elements) ||
			len(x.Members) != len(y.Members) {
			return false
		}
		for i := range x.Elements {
			stack = append(stack, pair{x.Elements[i], y.Elements[i]})
		}
		for i := range x.Members {
			if !slices.Equal(x.Members[i].Name, y.Members[i].Name) {
				return false
			}
			stack = append(stack, pair{x.Members[i].Value, y.Members[i].Value})
		}
	}
	return true
}

func build1MiBRouteBody(b *testing.B) []byte {
	b.Helper()
	var buf bytes.Buffer
	buf.Grow(1<<20 + 4096)
	buf.WriteString(`{"model":"claude-gpt-5.6-sol","messages":[`)
	text := strings.Repeat("payload chunk for route classification benchmark ", 20)
	for i := 0; buf.Len() < 1<<20; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, `{"role":"user","content":"turn %d %s"}`, i, text)
	}
	buf.WriteString(`]}`)
	return buf.Bytes()
}

var (
	benchRouteDecision route.Decision
	benchRouteWire     jsonx.WireValue
	benchRouteHasWire  bool
)

func BenchmarkClassify1MiB(b *testing.B) {
	s := listedSnapshot()
	body := build1MiBRouteBody(b)
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	for b.Loop() {
		benchRouteDecision, benchRouteWire, benchRouteHasWire = s.ClassifyWire("POST", "/v1/messages", body)
	}
}
