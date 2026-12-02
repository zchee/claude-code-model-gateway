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
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestEnvPreviewAndConfirm(t *testing.T) {
	const previewFooter = "project files were not changed. To confirm cleanup, invoke env --write-user --reconcile for the model-gateway-owned entries shown above.\n"

	tests := map[string]struct {
		extraEnv          map[string]string
		projects          []string
		projectBodies     map[string]string
		args              []string
		flags             map[string]bool
		wantPrefix        string
		wantReconcile     string
		wantPreservedOpus string
		wantDroppedFable  bool
		expectCleaned     bool
		jsonOut           bool
	}{
		"success: --write-user preview with zero conflicts writes default URL without reconcile lines": {
			extraEnv: map[string]string{"CODEX_GATEWAY_PORT": "19123"},
			flags:    map[string]bool{"--write-user": true},
		},
		"success: --write-user preview with one legacy conflict uses singular header and leaves project unchanged": {
			projects: []string{"p1"},
			projectBodies: map[string]string{
				"p1": `{"theme":"dark","env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","KEEP":"v1"}}` + "\n",
			},
			flags: map[string]bool{"--write-user": true},
			wantReconcile: "1 recorded project-local wiring entry overrides the user-scoped URL:\n" +
				"  {p1}\n" +
				previewFooter,
		},
		"success: --write-user preview with two conflicts uses plural header and leaves both projects unchanged": {
			projects: []string{"p1", "p2"},
			projectBodies: map[string]string{
				"p1": `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}` + "\n",
				"p2": `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}` + "\n",
			},
			flags: map[string]bool{"--write-user": true},
			wantReconcile: "2 recorded project-local wiring entries override the user-scoped URL:\n" +
				"  {p1}\n" +
				"  {p2}\n" +
				previewFooter,
		},
		"success: --write-user --reconcile with one conflict removes owned wiring and reports singular": {
			projects: []string{"p1"},
			projectBodies: map[string]string{
				"p1": `{"theme":"dark","env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","KEEP":"v1"}}` + "\n",
			},
			flags:         map[string]bool{"--write-user": true, "--reconcile": true},
			expectCleaned: true,
			wantReconcile: "1 recorded project-local wiring entry overrides the user-scoped URL:\n" +
				"  {p1}\n" +
				"removed model-gateway-owned wiring from 1 project\n",
		},
		"success: --write-user --reconcile with two conflicts removes owned wiring and reports plural": {
			projects: []string{"p1", "p2"},
			projectBodies: map[string]string{
				"p1": `{"theme":"dark","env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","KEEP":"v1"}}` + "\n",
				"p2": `{"theme":"light","env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","KEEP":"v2"}}` + "\n",
			},
			flags:         map[string]bool{"--write-user": true, "--reconcile": true},
			expectCleaned: true,
			wantReconcile: "2 recorded project-local wiring entries override the user-scoped URL:\n" +
				"  {p1}\n" +
				"  {p2}\n" +
				"removed model-gateway-owned wiring from 2 projects\n",
		},
		"success: --write-user --json routes all log and preview lines to stderr with empty stdout": {
			projects: []string{"p1"},
			projectBodies: map[string]string{
				"p1": `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}` + "\n",
			},
			args:    []string{"--json"},
			flags:   map[string]bool{"--write-user": true},
			jsonOut: true,
			wantReconcile: "1 recorded project-local wiring entry overrides the user-scoped URL:\n" +
				"  {p1}\n" +
				previewFooter,
		},
		"success: --write-user --reconcile preserves non-owned user pin while removing owned wiring": {
			projects: []string{"p1"},
			projectBodies: map[string]string{
				"p1": `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","ANTHROPIC_DEFAULT_OPUS_MODEL":"user-opus","ANTHROPIC_DEFAULT_FABLE_MODEL":"claude-fable-5-1[1m]","KEEP":"v1"}}` + "\n",
			},
			flags:         map[string]bool{"--write-user": true, "--reconcile": true},
			expectCleaned: true,
			wantPrefix:    "skipped {p1}: ANTHROPIC_DEFAULT_OPUS_MODEL=user-opus (pin value is not gateway-owned)\n",
			wantReconcile: "1 recorded project-local wiring entry overrides the user-scoped URL:\n" +
				"  {p1}\n" +
				"model-gateway: preserved user pins in {p1}: ANTHROPIC_DEFAULT_OPUS_MODEL\n" +
				"removed model-gateway-owned wiring from 1 project\n",
			wantPreservedOpus: "user-opus",
			wantDroppedFable:  true,
		},
		"success: --write-user --reconcile --json routes preserved user pin warning to stderr": {
			projects: []string{"p1"},
			projectBodies: map[string]string{
				"p1": `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com","ANTHROPIC_DEFAULT_OPUS_MODEL":"user-opus","ANTHROPIC_DEFAULT_FABLE_MODEL":"claude-fable-5-1[1m]","KEEP":"v1"}}` + "\n",
			},
			args:          []string{"--json"},
			flags:         map[string]bool{"--write-user": true, "--reconcile": true},
			expectCleaned: true,
			jsonOut:       true,
			wantPrefix:    "skipped {p1}: ANTHROPIC_DEFAULT_OPUS_MODEL=user-opus (pin value is not gateway-owned)\n",
			wantReconcile: "1 recorded project-local wiring entry overrides the user-scoped URL:\n" +
				"  {p1}\n" +
				"model-gateway: preserved user pins in {p1}: ANTHROPIC_DEFAULT_OPUS_MODEL\n" +
				"removed model-gateway-owned wiring from 1 project\n",
			wantPreservedOpus: "user-opus",
			wantDroppedFable:  true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := envCLITNewFixture(t)
			f.extraEnv = tt.extraEnv
			wantPort := "18764"
			if p := tt.extraEnv["CODEX_GATEWAY_PORT"]; p != "" {
				wantPort = p
			}

			var projPaths []string
			localFiles := map[string]string{}
			for _, name := range tt.projects {
				p := filepath.Join(f.root, name)
				projPaths = append(projPaths, p)
				local := filepath.Join(p, ".claude", "settings.local.json")
				localFiles[name] = local
				f.writeFile(t, local, tt.projectBodies[name], 0o600)
			}
			if len(projPaths) > 0 {
				var reg strings.Builder
				reg.WriteString(`{"projects":[`)
				for i, p := range projPaths {
					if i > 0 {
						reg.WriteByte(',')
					}
					reg.WriteString(`"` + p + `"`)
				}
				reg.WriteString("]}\n")
				f.writeFile(t, f.registry, reg.String(), 0o600)
			}

			got := f.run(t, tt.args, tt.flags)
			prefixMsg := tt.wantPrefix
			reconcileMsg := tt.wantReconcile
			for _, name := range tt.projects {
				prefixMsg = strings.ReplaceAll(prefixMsg, "{"+name+"}", localFiles[name])
				reconcileMsg = strings.ReplaceAll(reconcileMsg, "{"+name+"}", localFiles[name])
			}
			wantLog := prefixMsg + "written to " + f.userSettings + "\n" + envCLITRestartLine + reconcileMsg
			want := envCLITOutcome{Code: 0, Stdout: wantLog}
			if tt.jsonOut {
				want = envCLITOutcome{Code: 0, Stderr: wantLog}
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Fatalf("Run() (-want +got):\n%s", diff)
			}

			userEnv := f.readEnvMap(t, f.userSettings)
			if userEnv["ANTHROPIC_BASE_URL"] != "http://127.0.0.1:"+wantPort {
				t.Errorf("user ANTHROPIC_BASE_URL = %v, want http://127.0.0.1:%s", userEnv["ANTHROPIC_BASE_URL"], wantPort)
			}

			for _, name := range tt.projects {
				local := localFiles[name]
				if !tt.expectCleaned {
					if diff := gocmp.Diff(tt.projectBodies[name], string(f.readBytes(t, local))); diff != "" {
						t.Errorf("preview modified conflicting project %s:\n%s", local, diff)
					}
					continue
				}
				envMap := f.readEnvMap(t, local)
				if _, ok := envMap["ANTHROPIC_BASE_URL"]; ok {
					t.Errorf("confirmed reconcile kept ANTHROPIC_BASE_URL in %s", local)
				}
				if envMap["KEEP"] == "" {
					t.Errorf("confirmed reconcile dropped personal KEEP in %s: %v", local, envMap)
				}
				if tt.wantPreservedOpus != "" && envMap["ANTHROPIC_DEFAULT_OPUS_MODEL"] != tt.wantPreservedOpus {
					t.Errorf("confirmed reconcile opus pin in %s = %v, want %q", local, envMap["ANTHROPIC_DEFAULT_OPUS_MODEL"], tt.wantPreservedOpus)
				}
				if tt.wantDroppedFable {
					if _, ok := envMap["ANTHROPIC_DEFAULT_FABLE_MODEL"]; ok {
						t.Errorf("confirmed reconcile kept owned fable pin in %s: %v", local, envMap)
					}
				}
			}
		})
	}
}
