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

//go:build process && (darwin || linux)

package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

const (
	startRecTCliDisabledLine = "Model Gateway recovery is explicitly disabled; re-enable model-gateway@claude-code-model-gateway in enabledPlugins or unwire with env --remove.\n"
	startRecTCliWatchdog     = 20 * time.Second
)

type startRecTCliRoot struct {
	t     *testing.T
	home  string
	cwd   string
	state string
	port  int
	ln    net.Listener
	exe   string
}

type startRecTCliOutcome struct {
	status int
	stdout string
	stderr string
}

func startRecTNewCliRoot(t *testing.T, holdPort, installProxy bool) *startRecTCliRoot {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(base, "home")
	cwd := filepath.Join(base, "cwd")
	state := filepath.Join(base, "state")
	for _, d := range []string{home, cwd, state} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if installProxy {
		proxyPath := filepath.Join(state, "bin", "claude-code-proxy")
		if err := os.MkdirAll(filepath.Dir(proxyPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(proxyPath, []byte("proxy"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if !holdPort {
		_ = ln.Close()
		ln = nil
	} else {
		t.Cleanup(func() { _ = ln.Close() })
	}
	return &startRecTCliRoot{
		t:     t,
		home:  home,
		cwd:   cwd,
		state: state,
		port:  port,
		ln:    ln,
		exe:   filepath.Join(base, "missing-gateway-bin"),
	}
}

func (r *startRecTCliRoot) run(cmd string, extraArgs ...string) startRecTCliOutcome {
	r.t.Helper()
	env := map[string]string{
		"HOME":                    r.home,
		"MODEL_GATEWAY_STATE_DIR": r.state,
		"CODEX_GATEWAY_PORT":      strconv.Itoa(r.port),
	}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	environ := func() []string {
		out := make([]string, 0, len(env))
		for k, v := range env {
			out = append(out, k+"="+v)
		}
		return out
	}
	var stdout, stderr bytes.Buffer
	argv := append([]string{"model-gateway", cmd}, extraArgs...)
	type res struct {
		status   int
		panicked any
	}
	ch := make(chan res, 1)
	go func() {
		defer func() {
			if p := recover(); p != nil {
				ch <- res{panicked: p}
			}
		}()
		status := cli.RunProcess(argv, strings.NewReader(""), &stdout, &stderr, cli.Process{
			Lookup:     lookup,
			Environ:    environ,
			Home:       func() (string, error) { return r.home, nil },
			Cwd:        func() (string, error) { return r.cwd, nil },
			Executable: func() (string, error) { return r.exe, nil },
		})
		ch <- res{status: status}
	}()
	select {
	case out := <-ch:
		if out.panicked != nil {
			r.t.Fatalf("cli.RunProcess(%q) panicked: %v", argv, out.panicked)
		}
		return startRecTCliOutcome{status: out.status, stdout: stdout.String(), stderr: stderr.String()}
	case <-time.After(startRecTCliWatchdog):
		r.t.Fatalf("cli.RunProcess(%q) timed out after %v", argv, startRecTCliWatchdog)
		return startRecTCliOutcome{}
	}
}

func (r *startRecTCliRoot) lockHeldNow(ctx context.Context) bool {
	probeCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	probeLock := lifecycle.Lock{StateDir: r.state, PID: os.Getpid(), Host: "probe-other-host"}
	err := probeLock.With(probeCtx, func(context.Context) error { return nil })
	return errors.Is(err, context.DeadlineExceeded)
}

func (r *startRecTCliRoot) requireLockFree() {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.t.Context(), 2*time.Second)
	defer cancel()
	probeLock := lifecycle.Lock{StateDir: r.state, PID: os.Getpid(), Host: "probe-other-host"}
	if err := probeLock.With(ctx, func(context.Context) error { return nil }); err != nil {
		r.t.Errorf("lifecycle lock remained held after fatal command return: %v", err)
	}
}

func (r *startRecTCliRoot) serveHealth(onReq func(*http.Request)) {
	r.t.Helper()
	srv := &http.Server{Handler: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if onReq != nil {
			onReq(req)
		}
		rw.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(rw, `{"ok":true,"pid":%d}`, os.Getpid())
	})}
	go func() { _ = srv.Serve(r.ln) }()
	r.t.Cleanup(func() { _ = srv.Close() })
}

func (r *startRecTCliRoot) writeSettings(path, content string) {
	r.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		r.t.Fatal(err)
	}
}

func TestStartFatalCommandReleasesLock(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: fatal start with missing proxy leaves lifecycle lock free": {
			run: func(t *testing.T) {
				r := startRecTNewCliRoot(t, false, false)
				out := r.run("start")
				want := startRecTCliOutcome{
					status: 1,
					stderr: "model-gateway: proxy binary missing (run setup)\n",
				}
				if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(startRecTCliOutcome{})); diff != "" {
					t.Errorf("outcome mismatch (-want +got):\n%s", diff)
				}
				r.requireLockFree()
			},
		},
		"error: fatal start with unrunnable executable leaves lifecycle lock free": {
			run: func(t *testing.T) {
				r := startRecTNewCliRoot(t, false, true)
				out := r.run("start")
				if out.status != 1 || !strings.Contains(out.stderr, "model-gateway: guardian launch produced no process id for "+r.exe) {
					t.Errorf("unexpected fatal spawn outcome: %+v", out)
				}
				if strings.Count(out.stderr, "model-gateway: ") != 1 {
					t.Errorf("stderr = %q, want exactly one model-gateway prefix", out.stderr)
				}
				r.requireLockFree()
			},
		},
		"error: refused start on unknown holder held lifecycle lock during check and releases it on exit": {
			run: func(t *testing.T) {
				r := startRecTNewCliRoot(t, true, true)
				var mu sync.Mutex
				var sawHeld bool
				r.serveHealth(func(*http.Request) {
					mu.Lock()
					defer mu.Unlock()
					if !sawHeld {
						sawHeld = r.lockHeldNow(r.t.Context())
					}
				})
				out := r.run("start")
				if out.status != 1 {
					t.Fatalf("start status = %d, want 1; stderr=%q", out.status, out.stderr)
				}
				if strings.HasSuffix(strings.TrimSuffix(out.stderr, "\n"), ".") {
					t.Errorf("start refusal stderr = %q, must not end with a period", out.stderr)
				}
				mu.Lock()
				held := sawHeld
				mu.Unlock()
				if !held {
					t.Errorf("start did not hold lifecycle lock while probing holder")
				}
				r.requireLockFree()
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}

func TestStartRecoverCommandStreams(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: disabled recover returns 0 with notice on stderr before taking lock": {
			run: func(t *testing.T) {
				r := startRecTNewCliRoot(t, false, true)
				r.writeSettings(filepath.Join(r.cwd, ".claude", "settings.local.json"), `{"enabledPlugins":{"model-gateway@claude-code-model-gateway":false}}`)

				// Pre-acquire the lifecycle lock with another owner; disabled recover must still exit 0 immediately.
				heldReady := make(chan struct{})
				heldErr := make(chan error, 1)
				releaseHeld := make(chan struct{})
				doneHeld := make(chan struct{})
				go func() {
					defer close(doneHeld)
					heldLock := lifecycle.Lock{StateDir: r.state, PID: os.Getpid(), Host: "blocker-host"}
					heldErr <- heldLock.With(r.t.Context(), func(context.Context) error {
						close(heldReady)
						<-releaseHeld
						return nil
					})
				}()
				select {
				case <-heldReady:
				case err := <-heldErr:
					t.Fatalf("pre-acquiring blocker lock: %v", err)
				}
				defer func() {
					close(releaseHeld)
					<-doneHeld
					if err := <-heldErr; err != nil && !errors.Is(err, context.Canceled) {
						t.Errorf("blocker lock release: %v", err)
					}
				}()

				out := r.run("recover")
				want := startRecTCliOutcome{
					status: 0,
					stdout: "",
					stderr: startRecTCliDisabledLine,
				}
				if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(startRecTCliOutcome{})); diff != "" {
					t.Errorf("disabled recover mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: local enabled overrides user disabled so recover proceeds to stop marker refusal": {
			run: func(t *testing.T) {
				r := startRecTNewCliRoot(t, false, true)
				r.writeSettings(filepath.Join(r.cwd, ".claude", "settings.local.json"), `{"enabledPlugins":{"model-gateway@claude-code-model-gateway":true}}`)
				r.writeSettings(filepath.Join(r.home, ".claude", "settings.json"), `{"enabledPlugins":{"model-gateway@claude-code-model-gateway":false}}`)
				if err := (lifecycle.Files{StateDir: r.state}).Stop(); err != nil {
					t.Fatal(err)
				}
				out := r.run("recover")
				want := startRecTCliOutcome{
					status: 1,
					stdout: "",
					stderr: "model-gateway: gateway intentionally stopped; run start to resume\n",
				}
				if diff := gocmp.Diff(want, out, gocmp.AllowUnexported(startRecTCliOutcome{})); diff != "" {
					t.Errorf("recover precedence mismatch (-want +got):\n%s", diff)
				}
			},
		},
		"error: start with unknown holder ignores unknown flags prints single prefix without period": {
			run: func(t *testing.T) {
				r := startRecTNewCliRoot(t, true, true)
				r.serveHealth(nil)
				out := r.run("start", "--unknown-flag", "val")
				if out.status != 1 {
					t.Fatalf("status = %d, want 1", out.status)
				}
				if !strings.Contains(out.stdout, fmt.Sprintf("shim (model router) on :%d:", r.port)) {
					t.Errorf("stdout = %q, want Log status line", out.stdout)
				}
				if strings.Count(out.stderr, "model-gateway: ") != 1 || strings.HasSuffix(strings.TrimSuffix(out.stderr, "\n"), ".") {
					t.Errorf("stderr = %q, want one prefix and no trailing period", out.stderr)
				}
			},
		},
		"error: start with --json routes status line to stderr leaving stdout empty": {
			run: func(t *testing.T) {
				r := startRecTNewCliRoot(t, true, true)
				r.serveHealth(nil)
				out := r.run("start", "--json")
				if out.status != 1 || out.stdout != "" {
					t.Errorf("expected status 1 and empty stdout under --json, got %+v", out)
				}
				if !strings.Contains(out.stderr, fmt.Sprintf("shim (model router) on :%d:", r.port)) ||
					!strings.Contains(out.stderr, "model-gateway: ") {
					t.Errorf("stderr = %q, want routed status line and fatal line", out.stderr)
				}
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}
