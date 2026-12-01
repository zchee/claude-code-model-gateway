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

package ensure_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/ensure"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	statuscore "github.com/zchee/claude-code-model-gateway/internal/status"
)

type setupCliTQuietDoc struct {
	HookSpecificOutput *struct {
		HookEventName     string `json:"hookEventName"`
		AdditionalContext string `json:"additionalContext"`
	} `json:"hookSpecificOutput"`
	SystemMessage string `json:"systemMessage"`
}

func setupCliTBuildCall(t *testing.T, root string, extraEnv map[string]string, stdout, stderr *bytes.Buffer) cmdctx.Call {
	t.Helper()
	home := filepath.Join(root, "home")
	proj := filepath.Join(root, "proj")
	for _, dir := range []string{home, proj} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	exe := filepath.Join(root, "src", "model-gateway")
	if err := os.MkdirAll(filepath.Dir(exe), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(exe, []byte("#!/bin/sh\necho 1.2.3\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"HOME": home, "USERPROFILE": home}
	maps.Copy(env, extraEnv)
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
	return cmdctx.Call{
		Paths:      paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return proj, nil }),
		Lookup:     lookup,
		Environ:    func() []string { return nil },
		Executable: func() (string, error) { return exe, nil },
		Version:    func() string { return "1.2.3" },
		Cwd:        func() (string, error) { return proj, nil },
		Streams:    argscan.Streams{Log: stdout, Output: stdout, Error: stderr},
	}
}

func setupCliTRunSafe(t *testing.T, ctx context.Context, call cmdctx.Call, quiet bool) (int, bool) {
	t.Helper()
	var code int
	completed := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("ensure.Run panicked: %v", r)
			}
		}()
		code = ensure.Run(ctx, call, quiet)
		completed = true
	}()
	return code, completed
}

func TestEnsureNoticeAggregation(t *testing.T) {
	tests := map[string]struct {
		setup        func(t *testing.T, root string, call cmdctx.Call)
		logLine      string
		staleNotice  string
		wantNotices  int
		wantFirstSub string
		wantLogSub   string
	}{
		"success: multiple notices aggregate into single JSON document without trailing LF": {
			setup: func(t *testing.T, root string, _ cmdctx.Call) {
				stateDir := filepath.Join(root, "home", ".claude", "model-gateway")
				proxyBin := filepath.Join(stateDir, "bin", "claude-code-proxy")
				if err := os.MkdirAll(filepath.Dir(proxyBin), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(proxyBin, []byte("#!/bin/sh\necho 0.2.0\n"), 0o700); err != nil {
					t.Fatal(err)
				}
				// Default-wired project left unregistered triggers Store.Repair registration notice before lc.Start.
				projLocal := filepath.Join(root, "proj", ".claude", "settings.local.json")
				if err := os.MkdirAll(filepath.Dir(projLocal), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(projLocal, []byte(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			staleNotice:  "shim supervisor is running an older version",
			wantNotices:  2,
			wantFirstSub: "model-gateway: registered wired project ",
		},
		"success: already wired healthy path with no notices emits lines without systemMessage": {
			setup: func(t *testing.T, root string, _ cmdctx.Call) {
				stateDir := filepath.Join(root, "home", ".claude", "model-gateway")
				proxyBin := filepath.Join(stateDir, "bin", "claude-code-proxy")
				if err := os.MkdirAll(filepath.Dir(proxyBin), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(proxyBin, []byte("#!/bin/sh\necho 0.2.0\n"), 0o700); err != nil {
					t.Fatal(err)
				}
				projDir := filepath.Join(root, "proj")
				projLocal := filepath.Join(projDir, ".claude", "settings.local.json")
				if err := os.MkdirAll(filepath.Dir(projLocal), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(projLocal, []byte(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"}}`+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				regData, err := json.Marshal(struct {
					Projects []string `json:"projects"`
				}{Projects: []string{projDir}})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(stateDir, "wired-projects.json"), append(regData, '\n'), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			logLine:     "gateway healthy\n",
			wantNotices: 0,
			wantLogSub:  "gateway healthy",
		},
		"success: invocation buffers never leak notices across sequential runs": {
			setup: func(t *testing.T, root string, call cmdctx.Call) {
				var out1, err1 bytes.Buffer
				c1 := setupCliTBuildCall(t, filepath.Join(root, "isolated-prior"), nil, &out1, &err1)
				lc1 := ensure.Lifecycle{
					Start: func(_ context.Context, _ cmdctx.Call, _ launch.StartRequest, notice func(string)) (launch.Outcome, error) {
						if notice != nil {
							notice("prior invocation notice that must not leak")
						}
						return launch.Outcome{OK: true}, nil
					},
					ProbeVersion: func(context.Context, string, []string) (string, error) { return "0.2.0", nil },
					ReadStatus: func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
						return statuscore.Snapshot{Shim: shimstate.Shim{State: shimstate.Stopped}, Codex: readiness.CodexReadiness{Ready: true, State: "ready"}}, nil
					},
				}
				_, _ = setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc1), c1, true)
				_ = call
			},
			wantNotices: 1,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			call := setupCliTBuildCall(t, root, nil, &stdout, &stderr)
			if tt.setup != nil {
				tt.setup(t, root, call)
			}

			lc := ensure.Lifecycle{
				Start: func(_ context.Context, c cmdctx.Call, _ launch.StartRequest, notice func(string)) (launch.Outcome, error) {
					if tt.logLine != "" && c.Streams.Log != nil {
						_, _ = c.Streams.Log.Write([]byte(tt.logLine))
					}
					if tt.staleNotice != "" && notice != nil {
						notice(tt.staleNotice)
					}
					return launch.Outcome{OK: true}, nil
				},
				ProbeVersion:   func(context.Context, string, []string) (string, error) { return "0.2.0", nil },
				RunPickerGuard: func(context.Context, cmdctx.Call) error { return nil },
				ReadStatus: func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) {
					return statuscore.Snapshot{Shim: shimstate.Shim{State: shimstate.Stopped}, Codex: readiness.CodexReadiness{Ready: true, State: "ready"}}, nil
				},
			}
			code, ok := setupCliTRunSafe(t, ensure.WithLifecycle(t.Context(), lc), call, true)
			if !ok {
				return
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, stderr.String())
			}
			raw := stdout.String()
			if strings.HasSuffix(raw, "\n") {
				t.Errorf("quiet output must have no trailing LF: %q", raw)
			}
			var doc setupCliTQuietDoc
			if err := json.Unmarshal([]byte(raw), &doc); err != nil {
				t.Fatalf("quiet output must be single JSON document (%v): %q", err, raw)
			}
			if doc.HookSpecificOutput == nil || doc.HookSpecificOutput.HookEventName != "SessionStart" {
				t.Fatalf("missing SessionStart hookSpecificOutput in %q", raw)
			}
			if tt.wantLogSub != "" && !strings.Contains(doc.HookSpecificOutput.AdditionalContext, tt.wantLogSub) {
				t.Errorf("additionalContext = %q; want %q", doc.HookSpecificOutput.AdditionalContext, tt.wantLogSub)
			}
			if tt.wantNotices == 0 && doc.SystemMessage != "" {
				t.Errorf("systemMessage = %q; want empty when no notices emitted", doc.SystemMessage)
			}
			if tt.wantFirstSub != "" && !strings.Contains(doc.SystemMessage, tt.wantFirstSub) {
				t.Errorf("systemMessage = %q; want %q", doc.SystemMessage, tt.wantFirstSub)
			}
			if tt.wantNotices > 1 {
				stable, _ := selfinstall.StableCommandPath(call.Paths)
				suffix := fmt.Sprintf("(+%d more: run `\"%s\" doctor`)", tt.wantNotices-1, stable)
				if !strings.Contains(doc.SystemMessage, suffix) {
					t.Errorf("systemMessage = %q; want plural summary suffix %q", doc.SystemMessage, suffix)
				}
			}
			if strings.Contains(doc.HookSpecificOutput.AdditionalContext, "prior invocation notice") || strings.Contains(doc.SystemMessage, "prior invocation notice") {
				t.Errorf("quiet buffer leaked notice across invocations: %q", raw)
			}
		})
	}
}
