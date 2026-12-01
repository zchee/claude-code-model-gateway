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

//go:build process && (linux || darwin)

package readiness_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/readinessgate"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

func setupCliTWrite(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func setupCliTRunLegacyGate(t *testing.T, ctx context.Context, call cmdctx.Call) (int, bool) {
	t.Helper()
	var code int
	completed := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("readinessgate.Run panicked: %v", r)
			}
		}()
		code = readinessgate.Run(ctx, call)
		completed = true
	}()
	return code, completed
}

// TestLegacyReadinessGate exercises readinessgate.Run externally to avoid package cycles while asserting zero HTTP dials, zero recovery launches, legacy endpoint/home messages, and disabled precedence.
func TestLegacyReadinessGate(t *testing.T) {
	const (
		legacyURLMsg  = "Model Gateway cannot serve the legacy endpoint http://api.anthropic.com. Use an explicit env write to switch it, or env --remove to unwire.\n"
		legacyHomeMsg = "Model Gateway cannot maintain this legacy installation. Run migrate before using the Go readiness gate.\n"
	)
	tests := map[string]struct {
		event          string
		settings       string
		legacyRegistry bool
		symlinkHome    bool
		wantCode       int
		wantErrSub     string
	}{
		"error: legacy URL in project settings refuses with event code 2 and zero dials": {
			event:      "UserPromptSubmit",
			settings:   `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}`,
			wantCode:   2,
			wantErrSub: legacyURLMsg,
		},
		"error: legacy URL on SessionStart returns code 1 and zero dials": {
			event:      "SessionStart",
			settings:   `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}`,
			wantCode:   1,
			wantErrSub: legacyURLMsg,
		},
		"error: default endpoint on uncommitted legacy home refuses maintenance": {
			event:          "UserPromptSubmit",
			settings:       `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:PORT"}}`,
			legacyRegistry: true,
			wantCode:       2,
			wantErrSub:     legacyHomeMsg,
		},
		"success: explicit plugin disable overrides both legacy home and legacy URL": {
			event:          "UserPromptSubmit",
			settings:       `{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"},"enabledPlugins":{"model-gateway@claude-code-model-gateway":false}}`,
			legacyRegistry: true,
			wantCode:       0,
			wantErrSub:     "Model Gateway recovery is explicitly disabled;",
		},
		"error: unwired settings on uncommitted legacy home refuses maintenance": {
			event:          "SessionStart",
			settings:       `{}`,
			legacyRegistry: true,
			wantCode:       1,
			wantErrSub:     legacyHomeMsg,
		},
		"error: symlinked gateway home reports cannot verify installation path": {
			event:       "UserPromptSubmit",
			settings:    `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:PORT"}}`,
			symlinkHome: true,
			wantCode:    2,
			wantErrSub:  "cannot verify model-gateway installation at ",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			home := filepath.Join(root, "home")
			proj := filepath.Join(root, "proj")
			gatewayHome := filepath.Join(home, ".claude", "model-gateway")
			exe := filepath.Join(gatewayHome, "bin", "model-gateway")
			setupCliTWrite(t, exe, "#!/bin/sh\necho 1.2.3\n", 0o700)
			if err := os.MkdirAll(proj, 0o700); err != nil {
				t.Fatal(err)
			}
			if tt.symlinkHome {
				_ = os.RemoveAll(gatewayHome)
				target := filepath.Join(root, "symlink-target")
				if err := os.MkdirAll(target, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, gatewayHome); err != nil {
					t.Fatal(err)
				}
			}
			if tt.legacyRegistry {
				reg := filepath.Join(home, ".claude", "plugins", "installed_plugins.json")
				setupCliTWrite(t, reg, `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]}}`, 0o600)
			}

			var healthDials atomic.Int32
			env := gatewaytest.NewEnv(root, nil, nil, nil)
			base := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				healthDials.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			port := strings.TrimPrefix(base, "http://127.0.0.1:")

			localSettings := filepath.Join(proj, ".claude", "settings.local.json")
			setupCliTWrite(t, localSettings, strings.ReplaceAll(tt.settings, "PORT", port)+"\n", 0o600)

			envMap := map[string]string{
				"HOME":               home,
				"USERPROFILE":        home,
				"CODEX_GATEWAY_PORT": port,
			}
			lookup := func(k string) (string, bool) {
				v, ok := envMap[k]
				return v, ok
			}
			var stdout, stderr bytes.Buffer
			call := cmdctx.Call{
				Paths:      paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return proj, nil }),
				Lookup:     lookup,
				Environ:    func() []string { return nil },
				Executable: func() (string, error) { return exe, nil },
				Version:    func() string { return "1.2.3" },
				Cwd:        func() (string, error) { return proj, nil },
				ReadInput: func(context.Context) ([]byte, error) {
					return fmt.Appendf(nil, `{"hook_event_name":%q}`, tt.event), nil
				},
				Streams: argscan.Streams{Log: &stdout, Output: &stdout, Error: &stderr},
			}

			var recoverCalls atomic.Int32
			lc := readinessgate.Lifecycle{
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					recoverCalls.Add(1)
					return launch.Outcome{OK: true}, nil
				},
			}
			code, ok := setupCliTRunLegacyGate(t, readinessgate.WithLifecycle(t.Context(), lc), call)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, stderr.String())
			}
			if diff := gocmp.Diff("", stdout.String()); diff != "" {
				t.Errorf("stdout must be empty (-want +got):\n%s", diff)
			}
			if !strings.Contains(stderr.String(), tt.wantErrSub) {
				t.Errorf("stderr = %q; want %q", stderr.String(), tt.wantErrSub)
			}
			if healthDials.Load() != 0 {
				t.Errorf("legacy readiness gate dialed supervisor %d times; want 0", healthDials.Load())
			}
			if recoverCalls.Load() != 0 {
				t.Errorf("legacy readiness gate started recovery %d times; want 0", recoverCalls.Load())
			}
		})
	}
}
