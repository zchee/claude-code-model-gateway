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

package readiness_test

import (
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/readiness"
)

func startRecTCallSettings(t *testing.T, fn func() []readiness.Settings) ([]readiness.Settings, bool) {
	t.Helper()
	var got []readiness.Settings
	var panicked any
	func() {
		defer func() { panicked = recover() }()
		got = fn()
	}()
	if panicked != nil {
		t.Errorf("ReadSettings panicked: %v", panicked)
		return nil, false
	}
	return got, true
}

func startRecTWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReadSettingsAndPluginEnabled(t *testing.T) {
	const wantID = "model-gateway@claude-code-model-gateway"
	if diff := gocmp.Diff(wantID, readiness.PluginID); diff != "" {
		t.Fatalf("PluginID mismatch (-want +got):\n%s", diff)
	}

	tests := map[string]struct {
		local      string
		shared     string
		user       string
		emptyCwd   bool
		emptyHome  bool
		wantLen    int
		wantEnable bool
		wantOK     bool
		wantPolicy string
	}{
		"success: project local disables over enabled project shared and user": {
			local:      `{"enabledPlugins":{"` + wantID + `":false},"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`,
			shared:     `{"enabledPlugins":{"` + wantID + `":true}}`,
			user:       `{"enabledPlugins":{"` + wantID + `":true}}`,
			wantLen:    3,
			wantEnable: false,
			wantOK:     true,
			wantPolicy: "disabled",
		},
		"success: project local enables over disabled project shared and user": {
			local:      `{"enabledPlugins":{"` + wantID + `":true},"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`,
			shared:     `{"enabledPlugins":{"` + wantID + `":false}}`,
			user:       `{"enabledPlugins":{"` + wantID + `":false}}`,
			wantLen:    3,
			wantEnable: true,
			wantOK:     true,
			wantPolicy: "recover",
		},
		"success: non-boolean entry skipped so lower boolean decides": {
			local:      `{"enabledPlugins":{"` + wantID + `":"false"},"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`,
			shared:     `{"enabledPlugins":{"` + wantID + `":false}}`,
			wantLen:    3,
			wantEnable: false,
			wantOK:     true,
			wantPolicy: "disabled",
		},
		"success: malformed higher file yields empty settings while user file decides": {
			local:      `{not-json`,
			user:       `{"enabledPlugins":{"` + wantID + `":false},"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`,
			wantLen:    3,
			wantEnable: false,
			wantOK:     true,
			wantPolicy: "disabled",
		},
		"success: missing higher files skip to user file": {
			user:       `{"enabledPlugins":{"` + wantID + `":false},"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`,
			wantLen:    3,
			wantEnable: false,
			wantOK:     true,
			wantPolicy: "disabled",
		},
		"success: unrelated plugin id ignored": {
			local:      `{"enabledPlugins":{"model-gateway@eigenwise-toolshed":false},"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`,
			wantLen:    3,
			wantEnable: false,
			wantOK:     false,
			wantPolicy: "recover",
		},
		"success: empty cwd skips project files and reads user file": {
			local:      `{"enabledPlugins":{"` + wantID + `":true}}`,
			user:       `{"enabledPlugins":{"` + wantID + `":false},"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`,
			emptyCwd:   true,
			wantLen:    1,
			wantEnable: false,
			wantOK:     true,
			wantPolicy: "disabled",
		},
		"success: empty home skips user file and reads project files": {
			local:      `{"enabledPlugins":{"` + wantID + `":true},"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`,
			user:       `{"enabledPlugins":{"` + wantID + `":false}}`,
			emptyHome:  true,
			wantLen:    2,
			wantEnable: true,
			wantOK:     true,
			wantPolicy: "recover",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			cwd := filepath.Join(root, "work")
			home := filepath.Join(root, "home")
			if tt.local != "" {
				startRecTWriteFile(t, filepath.Join(cwd, ".claude", "settings.local.json"), tt.local)
			}
			if tt.shared != "" {
				startRecTWriteFile(t, filepath.Join(cwd, ".claude", "settings.json"), tt.shared)
			}
			if tt.user != "" {
				startRecTWriteFile(t, filepath.Join(home, ".claude", "settings.json"), tt.user)
			}
			argCwd, argHome := cwd, home
			if tt.emptyCwd {
				argCwd = ""
			}
			if tt.emptyHome {
				argHome = ""
			}
			settings, ok := startRecTCallSettings(t, func() []readiness.Settings {
				return readiness.ReadSettings(argCwd, argHome)
			})
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantLen, len(settings)); diff != "" {
				t.Errorf("ReadSettings length mismatch (-want +got):\n%s", diff)
			}
			gotEnable, gotOK := readiness.PluginEnabled(settings, readiness.PluginID)
			if diff := gocmp.Diff(tt.wantEnable, gotEnable); diff != "" {
				t.Errorf("PluginEnabled enabled mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantOK, gotOK); diff != "" {
				t.Errorf("PluginEnabled ok mismatch (-want +got):\n%s", diff)
			}
			if tt.wantPolicy != "" {
				gotPolicy := readiness.Policy(nil, settings, readiness.PluginID)
				if diff := gocmp.Diff(tt.wantPolicy, gotPolicy); diff != "" {
					t.Errorf("Policy mismatch (-want +got):\n%s", diff)
				}
			}
		})
	}
}
