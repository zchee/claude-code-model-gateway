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

//go:build process && unix

package env_test

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
)

func TestEnvFreshStateEffects(t *testing.T) {
	tests := map[string]struct {
		flag        string
		independent bool
	}{
		"success: preview creates no Go home":                              {},
		"success: removal with no target creates no Go home":               {flag: "--remove"},
		"success: project write with independent state creates no Go home": {flag: "--write-project", independent: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := envCLITNewFixture(t)
			port := strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
			f.extraEnv["CODEX_GATEWAY_PORT"] = port
			flags := map[string]bool{}
			if tc.flag != "" {
				flags[tc.flag] = true
			}
			if tc.independent {
				state := filepath.Join(f.root, "independent")
				f.mkdir(t, state, 0o700)
				f.extraEnv["MODEL_GATEWAY_STATE_DIR"] = state
				f.registry = filepath.Join(state, "wired-projects.json")
				f.writeFile(t, f.localSettings, fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:%s"}}`, port), 0o600)
			}
			before := f.tree(t)
			got := f.run(t, nil, flags)
			if got.Code != 0 || got.Stderr != "" {
				t.Fatalf("env result = %+v; want success and no diagnostic", got)
			}
			if _, err := os.Lstat(f.gatewayHome); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("Go home %s should be absent: %v", f.gatewayHome, err)
			}
			if tc.independent {
				if diff := gocmp.Diff([]string{f.proj}, f.readProjects(t)); diff != "" {
					t.Errorf("independent project registry (-want +got):\n%s", diff)
				}
				if _, err := os.Lstat(f.legacyHome); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("legacy directory lstat = %v, want absent", err)
				}
				if !strings.Contains(string(f.readBytes(t, f.localSettings)), filepath.Join(f.gatewayHome, "bin", "model-gateway")) {
					t.Error("project settings do not name the stable Go command")
				}
				return
			}
			// Without a write target nothing is created: no launcher, no settings, no registry, no Go home.
			f.checkUnchanged(t, name, before)
		})
	}
}
