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

//go:build process && unix

package env_test

import (
	"crypto/sha256"
	json "encoding/json/v2"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestEnvWriteProjectRegistry(t *testing.T) {
	tests := map[string]struct {
		registry         string
		staleFile        bool
		oversized        bool
		lateRegistration bool
	}{
		"success: prunes a registered path that is a regular file": {staleFile: true},
		"success: rewrites a truncated registry":                   {registry: `{"projects":[`},
		"success: rewrites a registry without a projects list":     {registry: `{}`},
		"success: prunes a missing registered directory":           {},
		"error: refuses to write settings registered after observation": {
			registry:         `{"projects":[]}`,
			lateRegistration: true,
		},
		"error: refuses an oversized registry": {registry: `{"projects":[]}`, oversized: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := envCLITNewFixture(t)
			otherProject := filepath.Join(f.root, "old-project")
			quoted, err := json.Marshal(otherProject)
			if err != nil {
				t.Fatal(err)
			}
			registered := `{"projects":[` + string(quoted) + "]}\n"
			registry := tt.registry
			if registry == "" {
				registry = registered
			}
			const staleBody = "not a project directory\n"
			if tt.staleFile {
				f.writeFile(t, otherProject, staleBody, 0o600)
			}
			if tt.oversized {
				const oversized = (16 << 20) + 1
				registry += strings.Repeat(" ", oversized-len(registry))
			}
			const initial = `{"theme":"dark"}` + "\n"
			f.writeFile(t, f.localSettings, initial, 0o600)
			f.writeFile(t, f.registry, registry, 0o600)

			otherSettings := filepath.Join(otherProject, ".claude", "settings.local.json")
			const otherBody = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}` + "\n"
			if tt.lateRegistration {
				f.writeFile(t, otherSettings, otherBody, 0o600)
				f.writeFile(t, filepath.Join(f.gatewayHome, "context-window.json"), `{"claude":500000}`+"\n", 0o600)
				nextRegistry := filepath.Join(f.gatewayHome, "next-registry.json")
				f.writeFile(t, nextRegistry, registered, 0o600)
				probe := filepath.Join(f.root, "bin", "register-project")
				// The version probe runs after observation and before the registered settings scan.
				f.writeFile(t, probe, `#!/bin/sh
if [ "$1" = "--version" ]; then
  exec /bin/mv "$TEST_NEXT_REGISTRY" "$TEST_REGISTRY"
fi
exit 1
`, 0o700)
				f.extraEnv["CODEX_GATEWAY_CLAUDE_BIN"] = probe
				f.extraEnv["TEST_NEXT_REGISTRY"] = nextRegistry
				f.extraEnv["TEST_REGISTRY"] = f.registry
			}

			got := f.run(t, nil, map[string]bool{"--write-project": true})
			if tt.oversized || tt.lateRegistration {
				wantPath, wantReason, wantRegistry := f.registry, "file exceeds snapshot size limit", registry
				if tt.lateRegistration {
					wantPath, wantReason, wantRegistry = otherSettings, "configuration anchor changed", registered
					if diff := gocmp.Diff(otherBody, string(f.readBytes(t, otherSettings))); diff != "" {
						t.Errorf("unobserved settings changed (-before +after):\n%s", diff)
					}
				}
				if got.Code != 1 || got.Stdout != "" || !strings.Contains(got.Stderr, wantPath) || !strings.Contains(got.Stderr, wantReason) {
					t.Errorf("Run() = %+v, want exit 1, no stdout, and a diagnostic naming %s and %q", got, wantPath, wantReason)
				}
				if diff := gocmp.Diff(initial, string(f.readBytes(t, f.localSettings))); diff != "" {
					t.Errorf("current project settings changed (-before +after):\n%s", diff)
				}
				if diff := gocmp.Diff(sha256.Sum256([]byte(wantRegistry)), sha256.Sum256(f.readBytes(t, f.registry))); diff != "" {
					t.Errorf("registry digest (-want +got):\n%s", diff)
				}
				return
			}

			want := envCLITOutcome{Stdout: "written to " + f.localSettings + "\n" + envCLITRestartLine}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("http://127.0.0.1:18764", f.readEnvMap(t, f.localSettings)["ANTHROPIC_BASE_URL"]); diff != "" {
				t.Errorf("project base URL (-want +got):\n%s", diff)
			}
			quoted, err = json.Marshal(f.proj)
			if err != nil {
				t.Fatal(err)
			}
			wantRegistry := "{\n  \"projects\": [\n    " + string(quoted) + "\n  ]\n}\n"
			if diff := gocmp.Diff(wantRegistry, string(f.readBytes(t, f.registry))); diff != "" {
				t.Errorf("registry bytes (-want +got):\n%s", diff)
			}
			if tt.staleFile {
				if diff := gocmp.Diff(staleBody, string(f.readBytes(t, otherProject))); diff != "" {
					t.Errorf("stale file changed (-before +after):\n%s", diff)
				}
			}
		})
	}
}
