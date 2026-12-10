// Copyright 2026 The claude-model-gateway Authors.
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

package paths

import (
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestGatewayDirectoriesHaveSeparateRoles(t *testing.T) {
	tests := map[string]struct {
		goDir, legacyDir      bool
		envHome, claudeConfig bool
		stateOverride         string
	}{
		"success: no installation is needed to resolve either role": {},
		"success: only the Go directory exists and HOME takes precedence": {
			goDir: true, envHome: true,
		},
		"success: only the legacy directory exists despite a config override": {
			legacyDir: true, claudeConfig: true,
		},
		"success: both directories exist and empty state uses Go home": {
			goDir: true, legacyDir: true, envHome: true, claudeConfig: true,
		},
		"success: both directories exist and an independent override wins": {
			goDir: true, legacyDir: true, envHome: true, claudeConfig: true, stateOverride: "state-override",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			fallback := filepath.Join(root, "injected-home")
			home := fallback
			env := map[string]string{"MODEL_GATEWAY_STATE_DIR": ""}
			if tt.envHome {
				home = filepath.Join(root, "env-home")
				env["HOME"] = home
				env["USERPROFILE"] = home
			}
			if tt.claudeConfig {
				env["CLAUDE_CONFIG_DIR"] = filepath.Join(root, "config-override")
			}
			goHome := filepath.Join(home, ".claude", "claude-model-gateway")
			legacyHome := filepath.Join(home, ".claude", "model-gateway")
			state := goHome
			if tt.stateOverride != "" {
				state = filepath.Join(root, tt.stateOverride)
				env["MODEL_GATEWAY_STATE_DIR"] = state
			}
			for path, makeDir := range map[string]bool{goHome: tt.goDir, legacyHome: tt.legacyDir} {
				if makeDir {
					if err := os.MkdirAll(path, 0o700); err != nil {
						t.Fatal(err)
					}
				}
			}
			r := New(func(name string) (string, bool) {
				value, ok := env[name]
				return value, ok
			}, func() (string, error) {
				if tt.envHome {
					t.Fatal("injected fallback consulted despite explicit home")
				}
				return fallback, nil
			}, nil)
			checks := []struct {
				name, want string
				resolve    func() (string, error)
			}{
				{"explicit Go home", goHome, r.GoGatewayHome},
				{"explicit legacy home", legacyHome, r.LegacyGatewayHome},
				{"current default install home", goHome, r.GatewayHome},
				{"effective state directory", state, r.StateDir},
			}
			for _, check := range checks {
				got, err := check.resolve()
				if err != nil {
					t.Errorf("%s: %v", check.name, err)
				} else if diff := gocmp.Diff(check.want, got); diff != "" {
					t.Errorf("%s (-want +got):\n%s", check.name, diff)
				}
			}
		})
	}
}
