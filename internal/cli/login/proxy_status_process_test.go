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

//go:build process && (linux || darwin)

package login_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/login"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

const (
	// loginTWatchdog reports a row whose Run has not returned this long after the call. It is hang protection only:
	// after reporting it keeps waiting for the call, and the test binary's own timeout ends a call that never returns.
	loginTWatchdog = 30 * time.Second
	// loginTOutputLimit bounds every read of a captured stream.
	loginTOutputLimit = 1 << 16
	// loginTInstalled is the version the command reports as installed.
	loginTInstalled = "1.4.2"
	// loginTHealthy is a health document that, read after a successful sign-in, would let the credential be picked
	// up: a serving version newer than the installed one with recovery support.
	loginTHealthy = `{"ok":true,"supervisorVersion":"1.5.0","proxyRecovery":true}`
	// loginTNotAProgram is what a proxy file the rows create holds: neither an executable image nor an interpreter
	// line, so the system refuses to execute it. It is a single comment, so it runs no command even when something
	// reads it as a shell script.
	loginTNotAProgram = "# not a program\n"
)

// The command's own lines.
const (
	loginTMissing = "model-gateway: proxy binary missing, run setup first\n"
	loginTUnsafe  = "model-gateway: unsafe proxy executable\n"
)

// The two success lines; a failed sign-in may print neither, on any stream.
var loginTSuccessLines = []string{
	"signed in; the proxy picks up the new credential on the next request",
	"signed in; run setup once more to finish wiring Claude Code",
}

// loginTMkdir creates dir with mode 0700 and sets that mode explicitly, whatever the umask.
func loginTMkdir(t *testing.T, dir string) {
	t.Helper()
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
}

// loginTCreate creates a new file with data and then sets mode explicitly, whatever the umask.
func loginTCreate(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Write(data)
	if err = errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// loginTListener is a health listener a row owns; it records the method and path of every request it receives.
type loginTListener struct {
	port     string
	mu       sync.Mutex
	requests []string
}

// received returns the requests recorded so far, as "METHOD path" lines.
func (l *loginTListener) received() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.requests)
}

// loginTServe starts a health listener on a private loopback port that answers every request with 200 and
// loginTHealthy. The listener is shut down and its serving loop joined at the row's cleanup.
func loginTServe(t *testing.T, env gatewaytest.Environment) *loginTListener {
	t.Helper()
	l := &loginTListener{}
	base := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		l.requests = append(l.requests, r.Method+" "+r.URL.RequestURI())
		l.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, loginTHealthy)
	}))
	port, ok := strings.CutPrefix(base, "http://127.0.0.1:")
	if !ok {
		t.Fatalf("health listener at %q is not on 127.0.0.1", base)
	}
	l.port = port
	return l
}

// loginTCapture is a stream file a row creates, with a read handle opened at creation, so that what is read after
// the call comes from that same file and never from a name looked up again.
type loginTCapture struct {
	write *os.File
	read  *os.File
}

func loginTNewCapture(t *testing.T, path string) *loginTCapture {
	t.Helper()
	w, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	r, err := os.Open(path)
	if err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = errors.Join(w.Close(), r.Close()) })
	wi, werr := w.Stat()
	ri, rerr := r.Stat()
	if err := errors.Join(werr, rerr); err != nil {
		t.Fatal(err)
	}
	if !wi.Mode().IsRegular() || !os.SameFile(wi, ri) {
		t.Fatalf("capture %s: the read handle is not the created regular file", path)
	}
	return &loginTCapture{write: w, read: r}
}

// contents reads the whole file through the read handle, refusing more than loginTOutputLimit bytes.
func (c *loginTCapture) contents(t *testing.T) string {
	t.Helper()
	buf := make([]byte, loginTOutputLimit+1)
	n, err := c.read.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if n > loginTOutputLimit {
		t.Fatalf("capture holds more than %d bytes", loginTOutputLimit)
	}
	return string(buf[:n])
}

// loginTResult is what one call of Run gave.
type loginTResult struct {
	code     int
	panicked any
}

// loginTRun calls Run on its own goroutine and recovers a panic, so that a declaration that panics fails only the
// row. The watchdog reports a call that has not returned in time and then still joins it.
func loginTRun(t *testing.T, ctx context.Context, call cmdctx.Call, device bool) loginTResult {
	t.Helper()
	done := make(chan loginTResult, 1)
	go func() {
		r := loginTResult{code: -1}
		defer func() {
			r.panicked = recover()
			done <- r
		}()
		r.code = login.Run(ctx, call, device)
	}()
	timer := time.NewTimer(loginTWatchdog)
	defer timer.Stop()
	select {
	case r := <-done:
		return r
	case <-timer.C:
		select {
		case r := <-done:
			return r
		default:
		}
		t.Errorf("Run has not returned %v after the call; waiting for it", loginTWatchdog)
		return <-done
	}
}

// TestLoginProxyStatus distinguishes missing and unsafe proxies from failed launches and nonzero child exits.
// Neither health listener may be read and no success line may appear on any stream.
func TestLoginProxyStatus(t *testing.T) {
	tests := map[string]struct {
		binary     string
		linked     bool
		wantCode   int // 0 defaults to the command's refusal status of 1.
		wantStdout string
		// wantStderr is the exact standard error where the command's diagnostic is specified; nil leaves it open.
		wantStderr *string
	}{
		"success: linked proxy receives sign-in arguments and preserves child status": {
			linked: true, binary: "0700", wantCode: 23, wantStdout: "codex\nauth\nlogin\n", wantStderr: new(""),
		},
		"error: a dangling proxy link asks for setup": {
			linked: true, binary: "missing", wantStderr: new(loginTMissing),
		},
		"error: a group-writable linked proxy is unsafe": {
			linked: true, binary: "0720", wantStderr: new(loginTUnsafe),
		},
		"error: a linked proxy without execute permission is unsafe": {
			linked: true, binary: "0600", wantStderr: new(loginTUnsafe),
		},
		// Catches an implementation that does not tell a missing proxy apart from an unsafe one, or that probes with
		// a plain existence check and goes on to start the path.
		"error: a missing proxy asks for setup": {
			binary: "missing", wantStderr: new(loginTMissing),
		},
		// Catches an implementation that reports a directory at the proxy's path as missing, or tries to start it.
		"error: a directory at the proxy's path is unsafe": {
			binary: "directory", wantStderr: new(loginTUnsafe),
		},
		// Catches an implementation that skips the execute permission check and lets the start fail instead of
		// refusing the file.
		"error: a proxy without execute permission is unsafe": {
			binary: "0600", wantStderr: new(loginTUnsafe),
		},
		// Catches an implementation that skips the write permission check: a proxy other users can rewrite is
		// refused, not started.
		"error: a proxy other users can write is unsafe": {
			binary: "0707", wantStderr: new(loginTUnsafe),
		},
		// Catches an implementation that reports success, a success line, or the -1 of a child that never started
		// when the start itself fails. Its diagnostic is not specified, so standard error is left open.
		"error: a proxy that cannot be started returns one": {
			binary: "0700",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			if err := os.Chmod(home, 0o700); err != nil {
				t.Fatal(err)
			}
			sandbox := gatewaytest.NewEnv(home, nil, nil, nil)
			listing := loginTServe(t, sandbox)
			public := loginTServe(t, sandbox)
			env := gatewaytest.NewEnv(home, nil, map[string]string{"CODEX_GATEWAY_PORT": public.port, "CODEX_GATEWAY_WORKER_PORT": listing.port}, nil)
			lookup := func(key string) (string, bool) {
				value, ok := env[key]
				return value, ok
			}

			claude := filepath.Join(home, ".claude")
			state := filepath.Join(claude, "claude-model-gateway")
			bin := filepath.Join(state, "bin")
			project := filepath.Join(home, "project")
			streams := filepath.Join(home, "streams")
			for _, dir := range []string{claude, state, bin, project, streams} {
				loginTMkdir(t, dir)
			}
			// The home is wired to the gateway's public port, so that only the proxy decides each row.
			loginTCreate(t, filepath.Join(claude, "settings.json"), []byte(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+public.port+`"}}`), 0o600)
			proxy := filepath.Join(bin, "claude-code-proxy")
			image := proxy
			body := loginTNotAProgram
			if tt.linked {
				image = filepath.Join(home, "manual-proxy")
				body = "#!/bin/sh\nprintf '%s\\n' \"$@\"\nexit 23\n"
				if err := os.Symlink(image, proxy); err != nil {
					t.Fatal(err)
				}
			}
			switch tt.binary {
			case "missing":
			case "directory":
				loginTMkdir(t, image)
			case "0600":
				loginTCreate(t, image, []byte(body), 0o600)
			case "0707":
				loginTCreate(t, image, []byte(body), 0o707)
			case "0700":
				loginTCreate(t, image, []byte(body), 0o700)
			case "0720":
				loginTCreate(t, image, []byte(body), 0o720)
			default:
				t.Fatalf("unknown proxy kind %q", tt.binary)
			}

			stdout := loginTNewCapture(t, filepath.Join(streams, "stdout"))
			stderr := loginTNewCapture(t, filepath.Join(streams, "stderr"))
			loginTCreate(t, filepath.Join(streams, "stdin"), []byte("fixture-input\n"), 0o600)
			stdin, err := os.Open(filepath.Join(streams, "stdin"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = stdin.Close() })

			var logged bytes.Buffer
			call := cmdctx.Call{
				Paths:  paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil }),
				Lookup: lookup,
				Environ: func() []string {
					entries := make([]string, 0, len(env))
					for _, key := range slices.Sorted(maps.Keys(env)) {
						entries = append(entries, key+"="+env[key])
					}
					return entries
				},
				Executable: func() (string, error) { return filepath.Join(state, "model-gateway"), nil },
				Version:    func() string { return loginTInstalled },
				Cwd:        func() (string, error) { return project, nil },
				Stdin:      stdin,
				ReadInput:  func(context.Context) ([]byte, error) { return nil, errors.New("login reads no gate input") },
				Streams:    argscan.Streams{Log: &logged, Output: stdout.write, Error: stderr.write},
			}

			got := loginTRun(t, t.Context(), call, false)
			if got.panicked != nil {
				t.Fatalf("Run panicked: %v", got.panicked)
			}
			wantCode := 1
			if tt.wantCode != 0 {
				wantCode = tt.wantCode
			}
			if diff := gocmp.Diff(wantCode, got.code); diff != "" {
				t.Errorf("exit status (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantStdout, stdout.contents(t)); diff != "" {
				t.Errorf("proxy stdout (-want +got):\n%s", diff)
			}
			errText := stderr.contents(t)
			if tt.wantStderr != nil {
				if diff := gocmp.Diff(*tt.wantStderr, errText); diff != "" {
					t.Errorf("standard error mismatch (-want +got):\n%s", diff)
				}
			}
			for stream, text := range map[string]string{"log": logged.String(), "direct output": stdout.contents(t), "standard error": errText} {
				for _, line := range loginTSuccessLines {
					if strings.Contains(text, line) {
						t.Errorf("%s holds the success line %q after a failed sign-in:\n%s", stream, line, text)
					}
				}
			}
			requests := map[string][]string{"listing": listing.received(), "public": public.received()}
			if diff := gocmp.Diff(map[string][]string{"listing": nil, "public": nil}, requests); diff != "" {
				t.Errorf("health requests on the listing and public ports mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
