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
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/readinessgate"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

func readinessCopySelf(t *testing.T, dst string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700)
	if err != nil {
		_ = src.Close()
		t.Fatal(err)
	}
	_, cpErr := io.Copy(out, src)
	if err := errors.Join(cpErr, out.Close(), src.Close(), os.Chmod(dst, 0o700)); err != nil {
		t.Fatal(err)
	}
}

func readinessStartFastPathShim(t *testing.T, root, exe, stateDir, ver string) (port string, stop func()) {
	t.Helper()
	readinessCopySelf(t, exe)
	env := gatewaytest.NewEnv(root, nil, map[string]string{
		"READINESS_FAST_PATH_SHIM":      "1",
		"READINESS_FAST_PATH_STATE_DIR": stateDir,
		"READINESS_FAST_PATH_VERSION":   ver,
	}, nil)
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reportR, reportW, err := os.Pipe()
	if err != nil {
		_ = errors.Join(stdinR.Close(), stdinW.Close())
		t.Fatal(err)
	}
	var outBuf bytes.Buffer
	cmd := &exec.Cmd{
		Path:       exe,
		Args:       []string{exe, "serve-shim"},
		Dir:        root,
		WaitDelay:  5 * time.Second,
		Stdin:      stdinR,
		Stdout:     &outBuf,
		Stderr:     &outBuf,
		ExtraFiles: []*os.File{reportW},
	}
	done := make(chan error, 1)
	go func() {
		runErr := env.RunFixtureWithin(cmd, 25*time.Second)
		_ = reportW.Close()
		done <- runErr
	}()
	join := sync.OnceValue(func() error { return <-done })
	stop = sync.OnceFunc(func() {
		_ = stdinW.Close()
		_ = join()
		_ = stdinR.Close()
		_ = reportR.Close()
	})
	t.Cleanup(stop)

	if err := reportR.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		stop()
		t.Fatal(err)
	}
	line, err := bufio.NewReader(reportR).ReadString('\n')
	if err != nil {
		stop()
		t.Fatalf("fast-path shim helper did not report: %v (run=%v out=%q)", err, join(), outBuf.String())
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		stop()
		t.Fatalf("fast-path shim reported %q, want pid port", line)
	}
	return fields[1], stop
}

// TestReadinessNoLockFastPath verifies that a healthy recorded supervisor succeeds on the readiness fast path
// without acquiring the lifecycle lock or creating lifecycle.lock.
func TestReadinessNoLockFastPath(t *testing.T) {
	const testVer = "1.2.3"
	tests := map[string]struct {
		holdLock bool
	}{
		"success: healthy fast path returns zero while lifecycle lock is held": {
			holdLock: true,
		},
		"success: healthy fast path creates no lifecycle.lock when uncontested": {
			holdLock: false,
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
			stateDir := filepath.Join(home, ".claude", "model-gateway")
			exe := filepath.Join(stateDir, "bin", "model-gateway")
			if err := os.MkdirAll(proj, 0o700); err != nil {
				t.Fatal(err)
			}

			port, stop := readinessStartFastPathShim(t, root, exe, stateDir, testVer)
			defer stop()

			setupCliTWrite(t, filepath.Join(proj, ".claude", "settings.local.json"),
				`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+port+`"}}`+"\n", 0o600)

			var lockDone chan error
			var releaseLock func()
			if tt.holdLock {
				lockHeld := make(chan struct{})
				lockRelease := make(chan struct{})
				var releaseOnce sync.Once
				releaseLock = func() {
					releaseOnce.Do(func() {
						close(lockRelease)
					})
				}
				lockDone = make(chan error, 1)
				var lockWaited bool
				holder := lifecycle.Lock{StateDir: stateDir, PID: os.Getpid(), Host: "fast-path-lock-holder"}
				go func(release <-chan struct{}) {
					lockDone <- holder.With(t.Context(), func(context.Context) error {
						close(lockHeld)
						<-release
						return nil
					})
				}(lockRelease)
				defer func() {
					releaseLock()
					if !lockWaited {
						lockWaited = true
						if lockErr := <-lockDone; lockErr != nil && !errors.Is(lockErr, context.Canceled) {
							t.Errorf("holder lock error: %v", lockErr)
						}
					}
				}()
				select {
				case <-lockHeld:
				case holdErr := <-lockDone:
					lockWaited = true
					t.Fatalf("failed to pre-acquire lifecycle lock: %v", holdErr)
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting to pre-acquire lifecycle lock")
				}
			}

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
				Version:    func() string { return testVer },
				Cwd:        func() (string, error) { return proj, nil },
				ReadInput: func(context.Context) ([]byte, error) {
					return []byte(`{"hook_event_name":"UserPromptSubmit"}`), nil
				},
				Streams: argscan.Streams{Log: &stdout, Output: &stdout, Error: &stderr},
			}

			var repairCalls, recoverCalls atomic.Int32
			lc := readinessgate.Lifecycle{
				Repair: func(context.Context, wiring.Store, func(string)) error {
					repairCalls.Add(1)
					return errors.New("repair must not run on healthy fast path")
				},
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					recoverCalls.Add(1)
					return launch.Outcome{}, errors.New("recover must not run on healthy fast path")
				},
			}
			code, ok := setupCliTRunLegacyGate(t, readinessgate.WithLifecycle(t.Context(), lc), call)
			if !ok {
				return
			}
			if releaseLock != nil {
				releaseLock()
			}
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, stderr.String())
			}
			if diff := gocmp.Diff("", stdout.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("", stderr.String()); diff != "" {
				t.Errorf("stderr mismatch (-want +got):\n%s", diff)
			}
			if repairCalls.Load() != 0 || recoverCalls.Load() != 0 {
				t.Errorf("fast path invoked repair=%d recover=%d; want 0/0", repairCalls.Load(), recoverCalls.Load())
			}
			if !tt.holdLock {
				if _, statErr := os.Lstat(filepath.Join(stateDir, "lifecycle.lock")); !errors.Is(statErr, fs.ErrNotExist) {
					t.Errorf("uncontested fast path created lifecycle.lock (stat err=%v)", statErr)
				}
			}
		})
	}
}

// TestReadinessNonGatewayBeforeResolution verifies that non-gateway prompts exit zero before executable resolution,
// recovery launch, or health dialing when no legacy installation is present.
func TestReadinessNonGatewayBeforeResolution(t *testing.T) {
	tests := map[string]struct {
		settings string
		procURL  string
	}{
		"success: explicit non-gateway URL exits zero without installed CLI or recovery": {
			settings: `{"env":{"ANTHROPIC_BASE_URL":"https://api.example.invalid"}}`,
		},
		"success: absent endpoint exits zero without installed CLI or recovery": {
			settings: `{}`,
		},
		"success: non-gateway process env shadows wired file without recovery": {
			settings: `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:PORT"}}`,
			procURL:  "https://override.example.invalid",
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
			stateDir := filepath.Join(home, ".claude", "model-gateway")
			if err := os.MkdirAll(proj, 0o700); err != nil {
				t.Fatal(err)
			}

			var healthDials atomic.Int32
			env := gatewaytest.NewEnv(root, nil, nil, nil)
			base := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				healthDials.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			port := strings.TrimPrefix(base, "http://127.0.0.1:")

			setupCliTWrite(t, filepath.Join(proj, ".claude", "settings.local.json"), strings.ReplaceAll(tt.settings, "PORT", port)+"\n", 0o600)
			if tt.procURL != "" {
				setupCliTWrite(t, filepath.Join(stateDir, "wired-projects.json"), fmt.Sprintf(`{"projects":[%q]}`+"\n", proj), 0o600)
			}

			envMap := map[string]string{
				"HOME":               home,
				"USERPROFILE":        home,
				"CODEX_GATEWAY_PORT": port,
			}
			if tt.procURL != "" {
				envMap["ANTHROPIC_BASE_URL"] = tt.procURL
			}
			lookup := func(k string) (string, bool) {
				v, ok := envMap[k]
				return v, ok
			}
			var exeCalls, recoverCalls atomic.Int32
			var stdout, stderr bytes.Buffer
			call := cmdctx.Call{
				Paths:   paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return proj, nil }),
				Lookup:  lookup,
				Environ: func() []string { return nil },
				Executable: func() (string, error) {
					exeCalls.Add(1)
					return "", errors.New("executable must not be resolved for non-gateway prompts")
				},
				Version: func() string { return "1.2.3" },
				Cwd:     func() (string, error) { return proj, nil },
				ReadInput: func(context.Context) ([]byte, error) {
					return []byte(`{"hook_event_name":"UserPromptSubmit"}`), nil
				},
				Streams: argscan.Streams{Log: &stdout, Output: &stdout, Error: &stderr},
			}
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
			if diff := gocmp.Diff(0, code); diff != "" {
				t.Errorf("exit code (-want +got):\n%s; stderr=%q", diff, stderr.String())
			}
			if diff := gocmp.Diff("", stdout.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("", stderr.String()); diff != "" {
				t.Errorf("stderr mismatch (-want +got):\n%s", diff)
			}
			if exeCalls.Load() != 0 || healthDials.Load() != 0 || recoverCalls.Load() != 0 {
				t.Errorf("non-gateway prompt resolved exe=%d dials=%d recover=%d; want 0/0/0", exeCalls.Load(), healthDials.Load(), recoverCalls.Load())
			}
			if _, statErr := os.Lstat(filepath.Join(stateDir, "lifecycle.lock")); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("non-gateway prompt created lifecycle.lock (stat err=%v)", statErr)
			}
		})
	}
}
