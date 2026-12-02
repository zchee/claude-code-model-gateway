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
	json "encoding/json/v2"
	"path/filepath"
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
