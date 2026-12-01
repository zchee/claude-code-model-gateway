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

package cli

import (
	"bytes"
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/status"
)

func setupCliTWithAdaptedStatus(t *testing.T) []sourceCommand {
	t.Helper()
	commands := slices.Clone(sourceCommands())
	adapted := false
	for i := range commands {
		if commands[i].name == "status" {
			commands[i].handle = adaptStatus(func(ctx context.Context, call cmdctx.Call, _ *commandScan) int {
				return status.Run(ctx, call)
			})
			adapted = true
			break
		}
	}
	if !adapted {
		t.Fatal("status command missing from sourceCommands()")
	}
	return commands
}

// TestStatusCommandRegistration checks status metadata in sourceCommands and verifies --json stream routing through runProcess with an adapted status handler.
func TestStatusCommandRegistration(t *testing.T) {
	var found *sourceCommand
	for _, cmd := range sourceCommands() {
		if cmd.name == "status" {
			c := cmd
			found = &c
			break
		}
	}
	if found == nil {
		t.Fatal("status command missing from sourceCommands()")
	}
	if found.hidden {
		t.Error("status command must not be hidden")
	}
	if found.mode != scanNone {
		t.Errorf("status command scanMode = %v; want scanNone", found.mode)
	}
	if len(found.flags) != 0 {
		t.Errorf("status command flags = %v; want none", found.flags)
	}

	tests := map[string]struct {
		args       []string
		portEnv    string
		wantStdout string
		wantErr    bool
	}{
		"error: plain status routes diagnostic to stderr without corrupting stdout": {
			args:    []string{"status"},
			portEnv: "not-a-port",
			wantErr: true,
		},
		"error: status --json routes Log and errors to stderr leaving stdout empty": {
			args:    []string{"status", "--json", "--unknown-flag"},
			portEnv: "not-a-port",
			wantErr: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := filepath.Join(t.TempDir(), "home")
			env := map[string]string{
				"HOME":               home,
				"USERPROFILE":        home,
				"CODEX_GATEWAY_PORT": tt.portEnv,
			}
			p := Process{
				Lookup: func(k string) (string, bool) {
					v, ok := env[k]
					return v, ok
				},
				Home: func() (string, error) { return home, nil },
				Cwd:  func() (string, error) { return home, nil },
			}
			var stdin, stdout, stderr bytes.Buffer
			argv := append([]string{installedName}, tt.args...)
			code := runProcess(argv, &stdin, &stdout, &stderr, p, setupCliTWithAdaptedStatus(t))
			if tt.wantErr && code != 1 {
				t.Errorf("runProcess(%v) = %d; want 1", argv, code)
			}
			if diff := gocmp.Diff(tt.wantStdout, stdout.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			if !strings.HasPrefix(stderr.String(), "model-gateway: ") {
				t.Errorf("stderr = %q; want model-gateway: diagnostic prefix", stderr.String())
			}
		})
	}
}
