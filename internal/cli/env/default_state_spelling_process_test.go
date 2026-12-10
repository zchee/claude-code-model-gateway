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

// TestEnvWriteProjectExplicitDefaultStateSpelling runs a project write whose explicit state directory names the default
// Go home with a different lexical spelling, on a clean home where the Go home is absent and the project is already
// wired in its local settings. The spelling names the same directory the home observation holds, so the write must
// create the Go home through that observation and record the project in the Go home's registry, as it does for the
// clean spelling.
func TestEnvWriteProjectExplicitDefaultStateSpelling(t *testing.T) {
	tests := map[string]struct {
		spell func(gatewayHome string) string
	}{
		"success: the Go home spelled with a trailing separator is created and records the wired project": {
			spell: func(gatewayHome string) string { return gatewayHome + string(filepath.Separator) },
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := envCLITNewFixture(t)
			port := strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
			f.extraEnv["CODEX_GATEWAY_PORT"] = port
			state := tc.spell(f.gatewayHome)
			f.extraEnv["MODEL_GATEWAY_STATE_DIR"] = state
			f.writeFile(t, f.localSettings, fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:%s"}}`, port), 0o600)

			if state == f.gatewayHome || filepath.Clean(state) != f.gatewayHome {
				t.Fatalf("fixture: state directory %q must be a different spelling of the Go home %q", state, f.gatewayHome)
			}
			if _, err := os.Lstat(f.gatewayHome); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("fixture: Go home %s must be absent before the write: %v", f.gatewayHome, err)
			}
			if !strings.Contains(string(f.readBytes(t, f.localSettings)), "127.0.0.1:"+port) {
				t.Fatalf("fixture: local settings %s do not wire the project to port %s", f.localSettings, port)
			}

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			if got.Code != 0 || got.Stderr != "" {
				t.Fatalf("env --write-project with state %q = %+v; want success and no diagnostic", state, got)
			}
			info, err := os.Lstat(f.gatewayHome)
			if err != nil || !info.IsDir() {
				t.Fatalf("Go home %s after the write: info=%v err=%v; want a directory", f.gatewayHome, info, err)
			}
			if diff := gocmp.Diff([]string{f.proj}, f.readProjects(t)); diff != "" {
				t.Errorf("Go home project registry %s (-want +got):\n%s", f.registry, diff)
			}
		})
	}
}
