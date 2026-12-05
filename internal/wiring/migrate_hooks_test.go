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
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

func migrateHooksTJSONString(t *testing.T, s string) string {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal %q: %v", s, err)
	}
	return string(b)
}

func migrateHooksTParseObject(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal settings JSON %q: %v", string(raw), err)
	}
	return doc
}

func migrateHooksTBinCmd(home string) string {
	return filepath.Join(home, "bin", "model-gateway")
}

func migrateHooksTLegacyCmd(home string) string {
	return `node "` + filepath.Join(home, "model-gateway.js") + `" readiness-gate`
}

func TestMigrateReadinessHooks(t *testing.T) {
	home := filepath.Join(t.TempDir(), ".claude", "model-gateway")
	relHome := filepath.Join("relative", "model-gateway")

	qBin := migrateHooksTJSONString(t, migrateHooksTBinCmd(home))
	qLegacy := migrateHooksTJSONString(t, migrateHooksTLegacyCmd(home))
	qRelLegacy := migrateHooksTJSONString(t, migrateHooksTLegacyCmd(relHome))

	t.Run("RewriteReadinessHooks", func(t *testing.T) {
		tests := map[string]struct {
			gatewayHome   string
			input         string
			wantErr       bool
			wantUnchanged bool
			check         func(t *testing.T, got []byte)
		}{
			"success: rewrites owned legacy command-string hooks preserving env, unrelated hooks, and formatting": {
				gatewayHome: home,
				input: `{
  "env": {
    "ANTHROPIC_BASE_URL": "http://api.anthropic.com",
    "PERSONAL_VAR": "keep"
  },
  "hooks": {
    "SessionStart": [
      {
        "matcher": "startup|resume",
        "hooks": [
          {
            "type": "command",
            "command": ` + qLegacy + `,
            "timeout": 35
          }
        ]
      },
      {
        "matcher": "compact",
        "hooks": [
          {
            "type": "command",
            "command": "echo user-session"
          }
        ]
      }
    ],
    "UserPromptSubmit": [
      {
        "hooks": [
          {
            "type": "command",
            "command": ` + qLegacy + `,
            "timeout": 35
          },
          {
            "type": "command",
            "command": "echo user-prompt"
          }
        ]
      }
    ],
    "PreToolUse": [
      {
        "hooks": [
          {
            "type": "command",
            "command": "echo pretool"
          }
        ]
      }
    ]
  }
}
`,
				check: func(t *testing.T, got []byte) {
					t.Helper()
					text := string(got)
					wantEnvBlock := "  \"env\": {\n    \"ANTHROPIC_BASE_URL\": \"http://api.anthropic.com\",\n    \"PERSONAL_VAR\": \"keep\"\n  },"
					if !strings.Contains(text, wantEnvBlock) {
						t.Errorf("env block formatting or values altered:\n%s", text)
					}
					if !strings.HasSuffix(text, "\n") {
						t.Errorf("trailing newline lost in rewritten settings:\n%s", text)
					}
					if strings.Contains(text, "model-gateway.js") {
						t.Errorf("legacy launcher hook remained after rewrite:\n%s", text)
					}

					want := map[string]any{
						"env": map[string]any{
							"ANTHROPIC_BASE_URL": "http://api.anthropic.com",
							"PERSONAL_VAR":       "keep",
						},
						"hooks": map[string]any{
							"SessionStart": []any{
								map[string]any{
									"matcher": "compact",
									"hooks": []any{
										map[string]any{
											"type":    "command",
											"command": "echo user-session",
										},
									},
								},
								map[string]any{
									"matcher": "startup|resume",
									"hooks": []any{
										map[string]any{
											"type":    "command",
											"command": migrateHooksTBinCmd(home),
											"args":    []any{"readiness-gate"},
											"timeout": float64(35),
										},
									},
								},
							},
							"UserPromptSubmit": []any{
								map[string]any{
									"hooks": []any{
										map[string]any{
											"type":    "command",
											"command": "echo user-prompt",
										},
									},
								},
								map[string]any{
									"hooks": []any{
										map[string]any{
											"type":    "command",
											"command": migrateHooksTBinCmd(home),
											"args":    []any{"readiness-gate"},
											"timeout": float64(35),
										},
									},
								},
							},
							"PreToolUse": []any{
								map[string]any{
									"hooks": []any{
										map[string]any{
											"type":    "command",
											"command": "echo pretool",
										},
									},
								},
							},
						},
					}
					parsed := migrateHooksTParseObject(t, got)
					if diff := gocmp.Diff(want, parsed); diff != "" {
						t.Errorf("rewritten JSON mismatch (-want +got):\n%s", diff)
					}
				},
			},
			"success: rewrites older exec-form readiness hooks to current exec form": {
				gatewayHome: home,
				input: `{
  "env": {
    "ANTHROPIC_BASE_URL": "http://api.anthropic.com"
  },
  "hooks": {
    "SessionStart": [
      {
        "hooks": [
          {
            "type": "command",
            "command": ` + qBin + `,
            "args": ["readiness-gate"],
            "timeout": 10
          }
        ]
      }
    ],
    "UserPromptSubmit": [
      {
        "hooks": [
          {
            "type": "command",
            "command": ` + qBin + `,
            "args": ["readiness-gate"]
          }
        ]
      }
    ]
  }
}
`,
				check: func(t *testing.T, got []byte) {
					t.Helper()
					want := map[string]any{
						"env": map[string]any{
							"ANTHROPIC_BASE_URL": "http://api.anthropic.com",
						},
						"hooks": map[string]any{
							"SessionStart": []any{
								map[string]any{
									"matcher": "startup|resume",
									"hooks": []any{
										map[string]any{
											"type":    "command",
											"command": migrateHooksTBinCmd(home),
											"args":    []any{"readiness-gate"},
											"timeout": float64(35),
										},
									},
								},
							},
							"UserPromptSubmit": []any{
								map[string]any{
									"hooks": []any{
										map[string]any{
											"type":    "command",
											"command": migrateHooksTBinCmd(home),
											"args":    []any{"readiness-gate"},
											"timeout": float64(35),
										},
									},
								},
							},
						},
					}
					parsed := migrateHooksTParseObject(t, got)
					if diff := gocmp.Diff(want, parsed); diff != "" {
						t.Errorf("rewritten older exec-form JSON mismatch (-want +got):\n%s", diff)
					}
				},
			},
			"success: leaves non-wired file bytes unchanged": {
				gatewayHome:   home,
				input:         "{\n  \"env\": {\n    \"OTHER\": \"value\"\n  },\n  \"hooks\": {\n    \"SessionStart\": [\n      {\n        \"hooks\": [\n          {\n            \"type\": \"command\",\n            \"command\": \"custom-user-cmd\"\n          }\n        ]\n      }\n    ]\n  }\n}\n",
				wantUnchanged: true,
			},
			"success: leaves foreign endpoint without owned hooks unchanged": {
				gatewayHome:   home,
				input:         "{\"env\":{\"ANTHROPIC_BASE_URL\":\"https://foreign.example\"}}\n",
				wantUnchanged: true,
			},
			"error: refuses invalid JSON": {
				gatewayHome: home,
				input:       "{not-json",
				wantErr:     true,
			},
			"error: refuses relative gatewayHome when emitting": {
				gatewayHome: relHome,
				input:       `{"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":` + qRelLegacy + `,"timeout":35}]}]}}`,
				wantErr:     true,
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				got, err := wiring.RewriteReadinessHooks(tt.gatewayHome, []byte(tt.input))
				if tt.wantErr {
					if err == nil {
						t.Fatalf("RewriteReadinessHooks(%q) error = nil, want non-nil (got %q)", tt.gatewayHome, string(got))
					}
					return
				}
				if err != nil {
					t.Fatalf("RewriteReadinessHooks(%q) unexpected error: %v", tt.gatewayHome, err)
				}
				if tt.wantUnchanged && !bytes.Equal(got, []byte(tt.input)) {
					t.Errorf("RewriteReadinessHooks changed non-wired bytes (-want +got):\n%s", gocmp.Diff(tt.input, string(got)))
				}
				if tt.check != nil {
					tt.check(t, got)
				}
			})
		}
	})

	t.Run("RestoreReadinessHooks", func(t *testing.T) {
		afterExec := `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"},"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":` + qBin + `,"args":["readiness-gate"],"timeout":35}],"matcher":"startup|resume"}],"UserPromptSubmit":[{"hooks":[{"type":"command","command":` + qBin + `,"args":["readiness-gate"],"timeout":35}]}]}}` + "\n"
		afterCurUserEnv := `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","USER_ADDED":"yes"},"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":` + qBin + `,"args":["readiness-gate"],"timeout":35}],"matcher":"startup|resume"}],"UserPromptSubmit":[{"hooks":[{"type":"command","command":` + qBin + `,"args":["readiness-gate"],"timeout":35}]}]}}` + "\n"
		afterCurHookEdit := `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"},"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"echo edited"}],"matcher":"startup|resume"}],"UserPromptSubmit":[{"hooks":[{"type":"command","command":` + qBin + `,"args":["readiness-gate"],"timeout":35}]}]}}` + "\n"
		beforeLegacy := `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"},"hooks":{"SessionStart":[{"matcher":"startup|resume","hooks":[{"type":"command","command":` + qLegacy + `,"timeout":35}]}],"UserPromptSubmit":[{"hooks":[{"type":"command","command":` + qLegacy + `,"timeout":35}]}]}}` + "\n"
		beforeNoHooks := `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}` + "\n"

		tests := map[string]struct {
			cur    string
			before string
			after  string
			wantOK bool
			check  func(t *testing.T, got []byte)
		}{
			"success: byte-identical cur and after returns before verbatim": {
				cur:    afterExec,
				before: beforeLegacy,
				after:  afterExec,
				wantOK: true,
				check: func(t *testing.T, got []byte) {
					t.Helper()
					if !bytes.Equal(got, []byte(beforeLegacy)) {
						t.Errorf("restored bytes mismatch (-want +got):\n%s", gocmp.Diff(beforeLegacy, string(got)))
					}
				},
			},
			"success: post-migration env edit preserves env and restores before hooks": {
				cur:    afterCurUserEnv,
				before: beforeLegacy,
				after:  afterExec,
				wantOK: true,
				check: func(t *testing.T, got []byte) {
					t.Helper()
					gotObj := migrateHooksTParseObject(t, got)
					beforeObj := migrateHooksTParseObject(t, []byte(beforeLegacy))
					wantObj := map[string]any{
						"env": map[string]any{
							"ANTHROPIC_BASE_URL": "http://api.anthropic.com",
							"USER_ADDED":         "yes",
						},
						"hooks": beforeObj["hooks"],
					}
					if diff := gocmp.Diff(wantObj, gotObj); diff != "" {
						t.Errorf("restored object mismatch (-want +got):\n%s", diff)
					}
				},
			},
			"success: post-migration env edit deletes hooks when before had none": {
				cur:    afterCurUserEnv,
				before: beforeNoHooks,
				after:  afterExec,
				wantOK: true,
				check: func(t *testing.T, got []byte) {
					t.Helper()
					gotObj := migrateHooksTParseObject(t, got)
					wantObj := map[string]any{
						"env": map[string]any{
							"ANTHROPIC_BASE_URL": "http://api.anthropic.com",
							"USER_ADDED":         "yes",
						},
					}
					if diff := gocmp.Diff(wantObj, gotObj); diff != "" {
						t.Errorf("restored object mismatch (-want +got):\n%s", diff)
					}
				},
			},
			"success: post-migration edit inside hooks returns conflict": {
				cur:    afterCurHookEdit,
				before: beforeLegacy,
				after:  afterExec,
				wantOK: false,
				check: func(t *testing.T, got []byte) {
					t.Helper()
					if got != nil {
						t.Errorf("conflict must return nil bytes, got %q", string(got))
					}
				},
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				got, ok, err := wiring.RestoreReadinessHooks(home, []byte(tt.cur), []byte(tt.before), []byte(tt.after))
				if err != nil {
					t.Fatalf("RestoreReadinessHooks unexpected error: %v", err)
				}
				if ok != tt.wantOK {
					t.Fatalf("RestoreReadinessHooks ok = %v, want %v (got=%q)", ok, tt.wantOK, string(got))
				}
				if tt.check != nil {
					tt.check(t, got)
				}
			})
		}
	})
}

// migrateHooksTNode is a JSON value read with the standard library's token decoder instead of the package's own
// decoder. Object members keep their document order and a repeated member name stays repeated, so a row can
// re-encode a settings file as another program would: with another member order, or with a duplicate member.
type migrateHooksTNode struct {
	kind    jsontext.Kind
	raw     jsontext.Value
	members []migrateHooksTMember
	elems   []*migrateHooksTNode
}

// migrateHooksTMember is one object member of a migrateHooksTNode.
type migrateHooksTMember struct {
	name  string
	value *migrateHooksTNode
}

func migrateHooksTDecodeTree(t *testing.T, data []byte) *migrateHooksTNode {
	t.Helper()
	dec := jsontext.NewDecoder(bytes.NewReader(data), jsontext.AllowDuplicateNames(true))
	root, err := migrateHooksTReadTree(dec)
	if err != nil {
		t.Fatalf("decode settings tree %q: %v", data, err)
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		t.Fatalf("decode settings tree %q: trailing data after the root value (%v)", data, err)
	}
	return root
}

func migrateHooksTReadTree(dec *jsontext.Decoder) (*migrateHooksTNode, error) {
	n := &migrateHooksTNode{kind: dec.PeekKind()}
	switch n.kind {
	case '{':
		if _, err := dec.ReadToken(); err != nil {
			return nil, err
		}
		for dec.PeekKind() != '}' {
			tok, err := dec.ReadToken()
			if err != nil {
				return nil, err
			}
			// A token is valid only until the next read, so the name is copied out before the value is read.
			name := tok.String()
			value, err := migrateHooksTReadTree(dec)
			if err != nil {
				return nil, err
			}
			n.members = append(n.members, migrateHooksTMember{name: name, value: value})
		}
	case '[':
		if _, err := dec.ReadToken(); err != nil {
			return nil, err
		}
		for dec.PeekKind() != ']' {
			value, err := migrateHooksTReadTree(dec)
			if err != nil {
				return nil, err
			}
			n.elems = append(n.elems, value)
		}
	default:
		raw, err := dec.ReadValue()
		if err != nil {
			return nil, err
		}
		n.raw = raw.Clone()
		return n, nil
	}
	// The closing delimiter of the object or array.
	_, err := dec.ReadToken()
	return n, err
}

// migrateHooksTEncodeTree writes the tree with the standard library's token encoder, tab-indented, in the tree's
// member order and with any duplicate member it holds.
func migrateHooksTEncodeTree(t *testing.T, root *migrateHooksTNode) []byte {
	t.Helper()
	var out bytes.Buffer
	enc := jsontext.NewEncoder(&out, jsontext.AllowDuplicateNames(true), jsontext.WithIndent("\t"))
	if err := migrateHooksTWriteTree(enc, root); err != nil {
		t.Fatalf("encode settings tree: %v", err)
	}
	return out.Bytes()
}

func migrateHooksTWriteTree(enc *jsontext.Encoder, n *migrateHooksTNode) error {
	switch n.kind {
	case '{':
		if err := enc.WriteToken(jsontext.BeginObject); err != nil {
			return err
		}
		for _, m := range n.members {
			if err := enc.WriteToken(jsontext.String(m.name)); err != nil {
				return err
			}
			if err := migrateHooksTWriteTree(enc, m.value); err != nil {
				return err
			}
		}
		return enc.WriteToken(jsontext.EndObject)
	case '[':
		if err := enc.WriteToken(jsontext.BeginArray); err != nil {
			return err
		}
		for _, e := range n.elems {
			if err := migrateHooksTWriteTree(enc, e); err != nil {
				return err
			}
		}
		return enc.WriteToken(jsontext.EndArray)
	default:
		return enc.WriteValue(n.raw)
	}
}

// migrateHooksTReverseMembers reverses the member order of every object in the tree and leaves every array in
// its order.
func migrateHooksTReverseMembers(n *migrateHooksTNode) {
	slices.Reverse(n.members)
	for _, m := range n.members {
		migrateHooksTReverseMembers(m.value)
	}
	for _, e := range n.elems {
		migrateHooksTReverseMembers(e)
	}
}

func migrateHooksTCloneTree(n *migrateHooksTNode) *migrateHooksTNode {
	c := &migrateHooksTNode{kind: n.kind, raw: n.raw.Clone()}
	for _, m := range n.members {
		c.members = append(c.members, migrateHooksTMember{name: m.name, value: migrateHooksTCloneTree(m.value)})
	}
	for _, e := range n.elems {
		c.elems = append(c.elems, migrateHooksTCloneTree(e))
	}
	return c
}

// migrateHooksTWhere is a path step that selects the first array element that is an object whose member name (its
// last occurrence) is the JSON string value, so a row names a hook or a group by what it is, not by its index.
type migrateHooksTWhere struct{ name, value string }

// migrateHooksTAt follows path from n: a string step selects an object member (its last occurrence, as JSON.parse
// reads it), an int step selects an array element and a migrateHooksTWhere step selects an array element by identity.
func migrateHooksTAt(t *testing.T, n *migrateHooksTNode, path ...any) *migrateHooksTNode {
	t.Helper()
	for _, step := range path {
		switch step := step.(type) {
		case string:
			var found *migrateHooksTNode
			for _, m := range n.members {
				if m.name == step {
					found = m.value
				}
			}
			if n.kind != '{' || found == nil {
				t.Fatalf("fixture precondition: no object member %q on the path %v", step, path)
			}
			n = found
		case int:
			if n.kind != '[' || step < 0 || step >= len(n.elems) {
				t.Fatalf("fixture precondition: no array element %d on the path %v", step, path)
			}
			n = n.elems[step]
		case migrateHooksTWhere:
			var found *migrateHooksTNode
			for _, e := range n.elems {
				var v *migrateHooksTNode
				for _, m := range e.members {
					if m.name == step.name {
						v = m.value
					}
				}
				var s string
				if v != nil && v.kind == '"' && json.Unmarshal(v.raw, &s) == nil && s == step.value {
					found = e
					break
				}
			}
			if n.kind != '[' || found == nil {
				t.Fatalf("fixture precondition: no array element with %s %q on the path %v", step.name, step.value, path)
			}
			n = found
		default:
			t.Fatalf("fixture precondition: path step %v (%T) is not a member name, an index or a migrateHooksTWhere", step, step)
		}
	}
	return n
}

func migrateHooksTNames(n *migrateHooksTNode) []string {
	names := make([]string, 0, len(n.members))
	for _, m := range n.members {
		names = append(names, m.name)
	}
	return names
}

// migrateHooksTMeaning is the value JSON.parse gives the tree: member order is dropped and, for a repeated member
// name, the last value wins.
func migrateHooksTMeaning(t *testing.T, n *migrateHooksTNode) any {
	t.Helper()
	switch n.kind {
	case '{':
		doc := make(map[string]any, len(n.members))
		for _, m := range n.members {
			doc[m.name] = migrateHooksTMeaning(t, m.value)
		}
		return doc
	case '[':
		list := make([]any, 0, len(n.elems))
		for _, e := range n.elems {
			list = append(list, migrateHooksTMeaning(t, e))
		}
		return list
	default:
		var v any
		if err := json.Unmarshal(n.raw, &v); err != nil {
			t.Fatalf("decode JSON scalar %s: %v", n.raw, err)
		}
		return v
	}
}

func migrateHooksTStringNode(t *testing.T, s string) *migrateHooksTNode {
	t.Helper()
	return &migrateHooksTNode{kind: '"', raw: jsontext.Value(migrateHooksTJSONString(t, s))}
}

// migrateHooksTAroundHooks splits a settings document around its top-level hooks member: head is every byte before
// the member's name and tail every byte after its value. It reads the document with the standard library's
// tokeniser, so the expectation never comes from the package's own editor.
func migrateHooksTAroundHooks(t *testing.T, data []byte) (head, tail []byte) {
	t.Helper()
	dec := jsontext.NewDecoder(bytes.NewReader(data), jsontext.AllowDuplicateNames(true))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		t.Fatalf("split %q around hooks: the document is not an object (%v)", data, err)
	}
	start, end := -1, -1
	for dec.PeekKind() != '}' {
		rawName, err := dec.ReadValue()
		if err != nil {
			t.Fatalf("split %q around hooks: read a member name: %v", data, err)
		}
		nameStart := int(dec.InputOffset()) - len(rawName)
		// The raw name is valid only until the next read, so it is decoded before the value is read.
		var name string
		if err := json.Unmarshal(rawName, &name); err != nil {
			t.Fatalf("split %q around hooks: decode the member name %s: %v", data, rawName, err)
		}
		if _, err := dec.ReadValue(); err != nil {
			t.Fatalf("split %q around hooks: read the value of %q: %v", data, name, err)
		}
		if name != "hooks" {
			continue
		}
		if start >= 0 {
			t.Fatalf("split %q around hooks: the document names hooks twice", data)
		}
		start, end = nameStart, int(dec.InputOffset())
	}
	if start < 0 {
		t.Fatalf("split %q around hooks: the document has no hooks member", data)
	}
	return data[:start], data[end:]
}

func migrateHooksTMeaningObject(t *testing.T, n *migrateHooksTNode) map[string]any {
	t.Helper()
	doc, ok := migrateHooksTMeaning(t, n).(map[string]any)
	if !ok {
		t.Fatalf("fixture precondition: settings root is a %v, not an object", n.kind)
	}
	return doc
}

// TestRollbackPreservesReserializedForeignEdit covers rollback of a settings file that another program decoded and
// wrote again after migration. Object member order carries no meaning, so a file whose hooks member equals the
// post-image up to the member order of its objects gets the pre-image's hooks back, and every byte outside the hooks
// member stays as the file has it: added, changed and removed values alike, and a duplicate member there too. Inside
// hooks, array order at any depth and every value carry meaning, for owned and unrelated hooks alike, and an object
// that names one member twice with different values is ambiguous, so each of those ends as a conflict that hands
// the caller nothing to write.
func TestRollbackPreservesReserializedForeignEdit(t *testing.T) {
	type edit = func(t *testing.T, root *migrateHooksTNode)

	home := filepath.Join(t.TempDir(), ".claude", "model-gateway")
	bin := migrateHooksTBinCmd(home)
	qBin := migrateHooksTJSONString(t, bin)
	qLegacy := migrateHooksTJSONString(t, migrateHooksTLegacyCmd(home))

	// The pre-image: owned legacy readiness hooks in their own SessionStart group and in a UserPromptSubmit group
	// shared with a user hook, beside user groups and an unrelated event whose group holds two hooks, one of them
	// with a two-element args array.
	before := []byte(`{
  "env": {
    "ANTHROPIC_BASE_URL": "http://api.anthropic.com",
    "PERSONAL_VAR": "keep"
  },
  "hooks": {
    "SessionStart": [
      {
        "matcher": "startup|resume",
        "hooks": [
          {"type": "command", "command": ` + qLegacy + `, "timeout": 35}
        ]
      },
      {
        "matcher": "compact",
        "hooks": [
          {"type": "command", "command": "echo user-session", "timeout": 5}
        ]
      }
    ],
    "UserPromptSubmit": [
      {
        "hooks": [
          {"type": "command", "command": ` + qLegacy + `, "timeout": 35},
          {"type": "command", "command": "echo user-prompt"}
        ]
      }
    ],
    "PreToolUse": [
      {
        "matcher": "Bash",
        "hooks": [
          {"type": "command", "command": "echo pretool-first", "timeout": 10},
          {"type": "command", "command": "echo pretool-second", "args": ["--one", "--two"]}
        ]
      }
    ]
  }
}
`)
	// The post-image migration wrote: owned hooks taken out and one exec-form group appended to each readiness
	// event, everything else as it was.
	after := []byte(`{
  "env": {
    "ANTHROPIC_BASE_URL": "http://api.anthropic.com",
    "PERSONAL_VAR": "keep"
  },
  "hooks": {
    "SessionStart": [
      {
        "matcher": "compact",
        "hooks": [
          {"type": "command", "command": "echo user-session", "timeout": 5}
        ]
      },
      {
        "hooks": [
          {"type": "command", "command": ` + qBin + `, "args": ["readiness-gate"], "timeout": 35}
        ],
        "matcher": "startup|resume"
      }
    ],
    "UserPromptSubmit": [
      {
        "hooks": [
          {"type": "command", "command": "echo user-prompt"}
        ]
      },
      {
        "hooks": [
          {"type": "command", "command": ` + qBin + `, "args": ["readiness-gate"], "timeout": 35}
        ]
      }
    ],
    "PreToolUse": [
      {
        "matcher": "Bash",
        "hooks": [
          {"type": "command", "command": "echo pretool-first", "timeout": 10},
          {"type": "command", "command": "echo pretool-second", "args": ["--one", "--two"]}
        ]
      }
    ]
  }
}
`)
	// A pre-image and post-image without a hooks member, for the row whose file gained one after migration.
	withoutHooks := []byte(`{
  "env": {
    "ANTHROPIC_BASE_URL": "http://api.anthropic.com",
    "PERSONAL_VAR": "keep"
  }
}
`)
	afterTree := migrateHooksTDecodeTree(t, after)
	for _, event := range []string{"SessionStart", "UserPromptSubmit"} {
		command := migrateHooksTMeaning(t, migrateHooksTAt(t, afterTree, "hooks", event, 1, "hooks", 0, "command"))
		if command != bin {
			t.Fatalf("fixture precondition: post-image hooks.%s[1] does not hold the owned readiness hook (command %v)", event, command)
		}
	}

	// reversedFrom decodes image, reverses the member order of every object, applies the edits in order and
	// encodes the tree again.
	reversedFrom := func(t *testing.T, image []byte, edits ...edit) []byte {
		t.Helper()
		root := migrateHooksTDecodeTree(t, image)
		migrateHooksTReverseMembers(root)
		for _, e := range edits {
			e(t, root)
		}
		return migrateHooksTEncodeTree(t, root)
	}
	reversed := func(t *testing.T, edits ...edit) []byte {
		t.Helper()
		return reversedFrom(t, after, edits...)
	}
	parsed := func(t *testing.T, literal string) *migrateHooksTNode {
		t.Helper()
		return migrateHooksTDecodeTree(t, []byte(literal))
	}
	// shadow puts a second member called name, with the value first, in front of that member of obj. JSON.parse
	// keeps the last value and still reads the original; a reader that keeps the first value reads first.
	shadow := func(t *testing.T, obj *migrateHooksTNode, name, first string) {
		t.Helper()
		i := slices.IndexFunc(obj.members, func(m migrateHooksTMember) bool { return m.name == name })
		if i < 0 {
			t.Fatalf("fixture precondition: no member %q to shadow", name)
		}
		obj.members = slices.Insert(obj.members, i, migrateHooksTMember{name: name, value: migrateHooksTStringNode(t, first)})
	}
	envOf := func(t *testing.T, doc map[string]any) map[string]any {
		t.Helper()
		env, ok := doc["env"].(map[string]any)
		if !ok {
			t.Fatalf("fixture precondition: env is not an object in %v", doc)
		}
		return env
	}

	// Identities of the unrelated hooks and groups, which stay valid whatever array an edit reorders.
	pretoolGroup := []any{"hooks", "PreToolUse", migrateHooksTWhere{"matcher", "Bash"}}
	pretoolFirst := append(slices.Clone(pretoolGroup), "hooks", migrateHooksTWhere{"command", "echo pretool-first"})
	pretoolSecond := append(slices.Clone(pretoolGroup), "hooks", migrateHooksTWhere{"command", "echo pretool-second"})
	promptHook := []any{"hooks", "UserPromptSubmit", 0, "hooks", migrateHooksTWhere{"command", "echo user-prompt"}}
	// Objects that keep their identity in every re-serialised row with hooks and list their members in another
	// order than the post-image. No row edits the members of these objects, except the shadow member some rows
	// put into the first PreToolUse hook, which changes its member names further.
	hooksReordered := [][]any{{"hooks"}, pretoolGroup, pretoolFirst, promptHook}

	addUserAdded := func(t *testing.T, root *migrateHooksTNode) {
		t.Helper()
		env := migrateHooksTAt(t, root, "env")
		env.members = append(env.members, migrateHooksTMember{name: "USER_ADDED", value: migrateHooksTStringNode(t, "yes")})
	}
	userAdded := func(t *testing.T, doc map[string]any) { envOf(t, doc)["USER_ADDED"] = "yes" }
	shadowOwnedCommand := func(t *testing.T, root *migrateHooksTNode) {
		t.Helper()
		shadow(t, migrateHooksTAt(t, root, "hooks", "SessionStart", 1, "hooks", 0), "command", "echo shadow")
	}

	tests := map[string]struct {
		// pre and post are the pre-image and post-image of the migration; nil means before and after above.
		pre, post []byte
		// cur is the settings file as rollback finds it.
		cur func(t *testing.T) []byte
		// foreign applies the row's edit outside hooks to a decoded document; nil when there is none.
		foreign func(t *testing.T, doc map[string]any)
		// reorderedPaths are objects that cur lists in another member order than the post-image.
		reorderedPaths [][]any
		// edited: cur's meaning differs from the post-image plus the foreign edit.
		edited bool
		// duplicate: cur names one member twice somewhere, so a strict decoder rejects it.
		duplicate bool
		wantOK    bool
	}{
		"success: members reversed by a token re-encoder plus a foreign env member restores the owned hooks and keeps the member": {
			cur:            func(t *testing.T) []byte { return reversed(t, addUserAdded) },
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			wantOK:         true,
		},
		"success: keys sorted by a map round trip plus a foreign top-level member restores the owned hooks and keeps the member": {
			cur: func(t *testing.T) []byte {
				t.Helper()
				var doc map[string]any
				if err := json.Unmarshal(after, &doc); err != nil {
					t.Fatalf("fixture precondition: decode the post-image: %v", err)
				}
				doc["model"] = "opus"
				out, err := json.Marshal(doc, json.Deterministic(true), jsontext.WithIndent("  "))
				if err != nil {
					t.Fatalf("fixture precondition: encode the sorted settings: %v", err)
				}
				return out
			},
			foreign:        func(_ *testing.T, doc map[string]any) { doc["model"] = "opus" },
			reorderedPaths: hooksReordered,
			wantOK:         true,
		},
		"success: reordered file whose existing env value changed restores the owned hooks and keeps the change and every byte outside hooks": {
			cur: func(t *testing.T) []byte {
				return reversed(t, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					*migrateHooksTAt(t, root, "env", "PERSONAL_VAR") = *migrateHooksTStringNode(t, "changed")
				})
			},
			foreign:        func(t *testing.T, doc map[string]any) { envOf(t, doc)["PERSONAL_VAR"] = "changed" },
			reorderedPaths: hooksReordered,
			wantOK:         true,
		},
		"success: reordered file whose existing env member was removed restores the owned hooks and keeps the removal and every byte outside hooks": {
			cur: func(t *testing.T) []byte {
				return reversed(t, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					env := migrateHooksTAt(t, root, "env")
					env.members = slices.DeleteFunc(env.members, func(m migrateHooksTMember) bool { return m.name == "PERSONAL_VAR" })
				})
			},
			foreign:        func(t *testing.T, doc map[string]any) { delete(envOf(t, doc), "PERSONAL_VAR") },
			reorderedPaths: hooksReordered,
			wantOK:         true,
		},
		"success: reordered file with a duplicate env member of differing values outside hooks restores the owned hooks and keeps the duplicate bytes": {
			cur: func(t *testing.T) []byte {
				return reversed(t, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					shadow(t, migrateHooksTAt(t, root, "env"), "PERSONAL_VAR", "shadow")
				})
			},
			reorderedPaths: hooksReordered,
			duplicate:      true,
			wantOK:         true,
		},
		"error: reordered file whose owned hook command changed is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					*migrateHooksTAt(t, root, "hooks", "SessionStart", 1, "hooks", 0, "command") = *migrateHooksTStringNode(t, "echo edited")
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file whose owned group matcher changed is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					*migrateHooksTAt(t, root, "hooks", "SessionStart", 1, "matcher") = *migrateHooksTStringNode(t, "startup")
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file whose SessionStart group array is reversed is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					slices.Reverse(migrateHooksTAt(t, root, "hooks", "SessionStart").elems)
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file whose owned UserPromptSubmit group was removed is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					groups := migrateHooksTAt(t, root, "hooks", "UserPromptSubmit")
					groups.elems = groups.elems[:1]
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file whose owned UserPromptSubmit group was duplicated is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					groups := migrateHooksTAt(t, root, "hooks", "UserPromptSubmit")
					groups.elems = append(groups.elems, migrateHooksTCloneTree(groups.elems[1]))
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file whose unrelated PreToolUse hook command changed is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					*migrateHooksTAt(t, root, append(slices.Clone(pretoolSecond), "command")...) = *migrateHooksTStringNode(t, "echo pretool-edited")
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file whose unrelated PreToolUse group lists its two hooks in reverse order is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					slices.Reverse(migrateHooksTAt(t, root, append(slices.Clone(pretoolGroup), "hooks")...).elems)
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file with a new hook added to an existing unrelated group is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					list := migrateHooksTAt(t, root, append(slices.Clone(pretoolGroup), "hooks")...)
					list.elems = append(list.elems, parsed(t, `{"command": "echo pretool-added", "type": "command"}`))
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file with a new group added to an event is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					groups := migrateHooksTAt(t, root, "hooks", "PreToolUse")
					groups.elems = append(groups.elems, parsed(t, `{"hooks": [{"command": "echo new-group", "type": "command"}], "matcher": "Edit"}`))
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file with one hook removed from a two-hook group that stays is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					list := migrateHooksTAt(t, root, append(slices.Clone(pretoolGroup), "hooks")...)
					second := migrateHooksTAt(t, root, pretoolSecond...)
					list.elems = slices.DeleteFunc(list.elems, func(e *migrateHooksTNode) bool { return e == second })
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file with one hook duplicated inside its group is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					list := migrateHooksTAt(t, root, append(slices.Clone(pretoolGroup), "hooks")...)
					list.elems = append(list.elems, migrateHooksTCloneTree(migrateHooksTAt(t, root, pretoolSecond...)))
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file whose unrelated hook args array is reversed is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					slices.Reverse(migrateHooksTAt(t, root, append(slices.Clone(pretoolSecond), "args")...).elems)
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			edited:         true,
		},
		"error: reordered file whose unrelated hook names command twice with different values is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					shadow(t, migrateHooksTAt(t, root, pretoolFirst...), "command", "echo shadow")
				})
			},
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			duplicate:      true,
		},
		"error: reordered file without a hooks member while the post-image has one is a conflict": {
			cur: func(t *testing.T) []byte {
				return reversed(t, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					root.members = slices.DeleteFunc(root.members, func(m migrateHooksTMember) bool { return m.name == "hooks" })
				})
			},
			foreign:        userAdded,
			reorderedPaths: [][]any{{"env"}},
			edited:         true,
		},
		"error: reordered file with a hooks member while the post-image has none is a conflict": {
			pre:  withoutHooks,
			post: withoutHooks,
			cur: func(t *testing.T) []byte {
				return reversedFrom(t, withoutHooks, addUserAdded, func(t *testing.T, root *migrateHooksTNode) {
					t.Helper()
					root.members = append(root.members, migrateHooksTMember{name: "hooks", value: parsed(t, `{"PreToolUse": [{"hooks": [{"command": "echo user-added", "type": "command"}]}]}`)})
				})
			},
			foreign:        userAdded,
			reorderedPaths: [][]any{{"env"}},
			edited:         true,
		},
		"error: reordered file whose owned hook names command twice with different values is a conflict": {
			cur:            func(t *testing.T) []byte { return reversed(t, addUserAdded, shadowOwnedCommand) },
			foreign:        userAdded,
			reorderedPaths: hooksReordered,
			duplicate:      true,
		},
		"error: post-image member order whose owned hook names command twice with different values is a conflict": {
			cur: func(t *testing.T) []byte {
				t.Helper()
				root := migrateHooksTDecodeTree(t, after)
				shadowOwnedCommand(t, root)
				return migrateHooksTEncodeTree(t, root)
			},
			duplicate: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pre, post, postTree := before, after, afterTree
			if tt.pre != nil {
				pre = tt.pre
			}
			if tt.post != nil {
				post, postTree = tt.post, migrateHooksTDecodeTree(t, tt.post)
			}
			cur := tt.cur(t)
			if bytes.Equal(cur, post) {
				t.Fatalf("fixture precondition: the file at rollback is byte-identical to the post-image:\n%s", cur)
			}
			curTree := migrateHooksTDecodeTree(t, cur)
			for _, path := range tt.reorderedPaths {
				postNames := migrateHooksTNames(migrateHooksTAt(t, postTree, path...))
				curNames := migrateHooksTNames(migrateHooksTAt(t, curTree, path...))
				if slices.Equal(postNames, curNames) {
					t.Fatalf("fixture precondition: the object at %v keeps the post-image member order %q", path, curNames)
				}
			}
			postImage := migrateHooksTMeaningObject(t, postTree)
			if tt.foreign != nil {
				tt.foreign(t, postImage)
			}
			diff := gocmp.Diff(postImage, migrateHooksTMeaningObject(t, curTree))
			switch {
			case tt.edited && diff == "":
				t.Fatalf("fixture precondition: the edit leaves the file meaning the post-image plus the foreign edit")
			case !tt.edited && diff != "":
				t.Fatalf("fixture precondition: the file does not mean the post-image plus the foreign edit (-want +got):\n%s", diff)
			}
			var strict any
			if err := json.Unmarshal(cur, &strict); (err != nil) != tt.duplicate {
				t.Fatalf("fixture precondition: strict decode error = %v, want an error exactly when the file names a member twice", err)
			}

			curIn, preIn, postIn := bytes.Clone(cur), bytes.Clone(pre), bytes.Clone(post)
			got, ok, err := wiring.RestoreReadinessHooks(home, curIn, preIn, postIn)
			for _, in := range [...]struct {
				name      string
				got, want []byte
			}{{"cur", curIn, cur}, {"before", preIn, pre}, {"after", postIn, post}} {
				if !bytes.Equal(in.got, in.want) {
					t.Errorf("RestoreReadinessHooks modified its %s input (-want +got):\n%s", in.name, gocmp.Diff(string(in.want), string(in.got)))
				}
			}

			if !tt.wantOK {
				// The caller writes the returned bytes only when the error is nil and ok is true.
				if err == nil && ok {
					t.Fatalf("RestoreReadinessHooks = (ok true, err nil), want a conflict the caller does not write; it would write:\n%s", got)
				}
				if len(got) != 0 {
					t.Errorf("a conflict returns no bytes, got %q (ok %v, err %v)", got, ok, err)
				}
				return
			}

			if err != nil || !ok {
				t.Fatalf("RestoreReadinessHooks = (ok %v, err %v), want a preserved restore (ok true, err nil); got %q", ok, err, got)
			}
			want := migrateHooksTMeaningObject(t, migrateHooksTDecodeTree(t, pre))
			if tt.foreign != nil {
				tt.foreign(t, want)
			}
			if diff := gocmp.Diff(want, migrateHooksTMeaningObject(t, migrateHooksTDecodeTree(t, got))); diff != "" {
				t.Errorf("restored settings mismatch: want the pre-image's hooks and the edits outside hooks (-want +got):\n%s", diff)
			}
			if !tt.duplicate {
				// A restore of a file without a duplicate member must not introduce one.
				migrateHooksTParseObject(t, got)
			}
			curHead, curTail := migrateHooksTAroundHooks(t, cur)
			gotHead, gotTail := migrateHooksTAroundHooks(t, got)
			if !bytes.Equal(gotHead, curHead) {
				t.Errorf("bytes before the hooks member differ from the file at rollback (-want +got):\n%s", gocmp.Diff(string(curHead), string(gotHead)))
			}
			if !bytes.Equal(gotTail, curTail) {
				t.Errorf("bytes after the hooks member differ from the file at rollback (-want +got):\n%s", gocmp.Diff(string(curTail), string(gotTail)))
			}
		})
	}
}
