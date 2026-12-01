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

package login_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/login"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

const (
	loginProxyTPickupLine = "signed in; the proxy picks up the new credential on the next request\n"
	loginProxyTSetupLine  = "signed in; run setup once more to finish wiring Claude Code\n"
	loginProxyTHoldWindow = 7 * time.Second
	loginProxyTRow17Limit = 8 * time.Second
)

type loginProxyTListingListener struct {
	port     string
	mu       sync.Mutex
	requests []string
	arrived  chan time.Time
}

func (l *loginProxyTListingListener) received() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.requests)
}

func loginProxyTStartListing(t *testing.T, env gatewaytest.Environment, mode, body string, barrier <-chan struct{}) *loginProxyTListingListener {
	t.Helper()
	l := &loginProxyTListingListener{arrived: make(chan time.Time, 8)}
	base := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		l.requests = append(l.requests, r.Method+" "+r.URL.RequestURI())
		l.mu.Unlock()
		select {
		case l.arrived <- time.Now():
		default:
		}
		switch mode {
		case "body":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, body)
		case "close":
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Errorf("ResponseWriter does not implement http.Hijacker")
				return
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Errorf("Hijack: %v", err)
				return
			}
			_ = conn.Close()
		case "stall":
			select {
			case <-barrier:
			case <-r.Context().Done():
			}
		default:
			t.Errorf("unknown listing listener mode %q", mode)
		}
	}))
	port, ok := strings.CutPrefix(base, "http://127.0.0.1:")
	if !ok {
		t.Fatalf("listing listener %q is not on 127.0.0.1", base)
	}
	l.port = port
	return l
}

func loginProxyTDiffPIDs(before, after []int) []int {
	seen := make(map[int]bool, len(before))
	for _, pid := range before {
		seen[pid] = true
	}
	var added []int
	for _, pid := range after {
		if !seen[pid] {
			added = append(added, pid)
		}
	}
	return added
}

type loginProxyTDescView struct {
	FD     uint32
	Mode   uint32
	Dev    uint64
	Ino    uint64
	Rdev   uint64
	Access uint8
	Append bool
}

func loginProxyTView(slot uint32, d gatewaytest.NativeDescriptor) loginProxyTDescView {
	return loginProxyTDescView{
		FD:     slot,
		Mode:   d.Mode,
		Dev:    d.Dev,
		Ino:    d.Ino,
		Rdev:   d.Rdev,
		Access: d.Access,
		Append: d.Append,
	}
}

func loginProxyTVerifyDescriptors(t *testing.T, rep gatewaytest.NativeLoginReport, stdin, stdout, stderr *os.File) {
	t.Helper()
	files := [3]*os.File{stdin, stdout, stderr}
	accesses := [3]uint8{0, 1, 1}
	for i := range 3 {
		wantRaw, err := gatewaytest.StatDescriptor(files[i], accesses[i], false)
		if err != nil {
			t.Fatalf("StatDescriptor(slot %d): %v", i, err)
		}
		want := loginProxyTView(uint32(i), wantRaw)
		got := loginProxyTView(rep.Descriptors[i].FD, rep.Descriptors[i])
		if diff := gocmp.Diff(want, got); diff != "" {
			t.Errorf("inherited descriptor slot %d mismatch (-want +got):\n%s", i, diff)
		}
	}
}

func loginProxyTHealthDoc(version string, recovery bool) string {
	return fmt.Sprintf(`{"ok":true,"supervisorVersion":%q,"proxyRecovery":%t}`, version, recovery)
}

func TestLoginProxyProtocol(t *testing.T) {
	tests := map[string]struct {
		device      bool
		wiring      string // "", "unwired", "legacy" ("" means default http://127.0.0.1:<public>)
		listingMode string // "body", "close", "stall"
		listingBody string
		action      string // "exit0", "exit3", "kill", "mark", "hold"
		wantCode    int
		wantTail    gatewaytest.NativeLoginTail
		wantLog     string
		wantStdout  string
		wantHealth  []string
	}{
		"error: non-one child exit status is preserved without health check": {
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", true),
			action:      "exit3",
			wantCode:    3,
			wantTail:    gatewaytest.NativeLoginTailLogin,
		},
		"error: killed child returns one without health check": {
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", true),
			action:      "kill",
			wantCode:    1,
			wantTail:    gatewaytest.NativeLoginTailLogin,
		},
		"success: device mode selects codex auth device tail": {
			device:      true,
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", true),
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailDevice,
			wantLog:     loginProxyTPickupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: child stdout mark matches inherited regular descriptor": {
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", true),
			action:      "mark",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTPickupLine,
			wantStdout:  "mgwf stdout\n",
			wantHealth:  []string{"GET /healthz"},
		},
		"success: interactive stdin hold keeps run active before delivering input": {
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", true),
			action:      "hold",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTPickupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: newer serving version with proxyRecovery true advises pickup": {
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", true),
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTPickupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: equal serving version with proxyRecovery true advises pickup": {
			listingMode: "body",
			listingBody: loginProxyTHealthDoc(loginTInstalled, true),
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTPickupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: proxyRecovery false advises setup": {
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", false),
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTSetupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: older serving version advises setup": {
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.4.1", true),
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTSetupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: malformed listing health JSON advises setup": {
			listingMode: "body",
			listingBody: "{",
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTSetupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: closed listing connection without response advises setup": {
			listingMode: "close",
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTSetupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: stalled listing health response times out and advises setup": {
			listingMode: "stall",
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTSetupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: unwired settings advises setup despite healthy listing": {
			wiring:      "unwired",
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", true),
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTSetupLine,
			wantHealth:  []string{"GET /healthz"},
		},
		"success: legacy compat wiring advises setup despite healthy listing": {
			wiring:      "legacy",
			listingMode: "body",
			listingBody: loginProxyTHealthDoc("1.5.0", true),
			action:      "exit0",
			wantCode:    0,
			wantTail:    gatewaytest.NativeLoginTailLogin,
			wantLog:     loginProxyTSetupLine,
			wantHealth:  []string{"GET /healthz"},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(func() {
				pids, err := loginProxyTDirectChildPIDs()
				if err != nil {
					t.Errorf("DirectChildPIDs cleanup: %v", err)
					return
				}
				if len(pids) != 0 {
					t.Errorf("left surviving direct child processes %v", pids)
				}
			})

			trialRoot := t.TempDir()
			if err := os.Chmod(trialRoot, 0o700); err != nil {
				t.Fatal(err)
			}
			trialSub := filepath.Join(trialRoot, "trial")
			loginTMkdir(t, trialSub)

			parentEnv := map[string]string{}
			if imagePath, ok := os.LookupEnv(gatewaytest.NativeImageKey); ok {
				parentEnv[gatewaytest.NativeImageKey] = imagePath
			}
			sandbox := gatewaytest.NewEnv(trialRoot, nil, nil, parentEnv)
			if img, ok := parentEnv[gatewaytest.NativeImageKey]; ok {
				sandbox[gatewaytest.NativeImageKey] = img
			}

			trial, err := gatewaytest.PrepareNativeLoginProxy(sandbox, trialSub)
			if err != nil {
				t.Fatalf("PrepareNativeLoginProxy: %v", err)
			}
			t.Cleanup(func() {
				if closeErr := trial.Close(); closeErr != nil {
					t.Errorf("trial.Close: %v", closeErr)
				}
			})

			home := trial.Home()
			barrier := make(chan struct{})
			var barrierClosed bool
			closeBarrier := func() {
				if !barrierClosed {
					barrierClosed = true
					close(barrier)
				}
			}
			t.Cleanup(closeBarrier)

			listing := loginProxyTStartListing(t, sandbox, tt.listingMode, tt.listingBody, barrier)
			public := loginTServe(t, sandbox)

			env := gatewaytest.NewEnv(home, nil, map[string]string{
				"CODEX_GATEWAY_PORT":        public.port,
				"CODEX_GATEWAY_WORKER_PORT": listing.port,
			}, nil)
			if _, leaked := env[gatewaytest.NativeImageKey]; leaked {
				t.Fatalf("child environment must omit %s", gatewaytest.NativeImageKey)
			}
			lookup := func(key string) (string, bool) {
				v, ok := env[key]
				return v, ok
			}

			claudeDir := filepath.Join(home, ".claude")
			switch tt.wiring {
			case "":
				loginTCreate(t, filepath.Join(claudeDir, "settings.json"), []byte(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+public.port+`"}}`), 0o600)
			case "unwired":
			case "legacy":
				loginTCreate(t, filepath.Join(claudeDir, "settings.json"), []byte(`{"env":{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}}`), 0o600)
			default:
				t.Fatalf("unknown wiring mode %q", tt.wiring)
			}

			project := filepath.Join(trialRoot, "project")
			streams := filepath.Join(trialRoot, "streams")
			loginTMkdir(t, project)
			loginTMkdir(t, streams)

			stdout := loginTNewCapture(t, filepath.Join(streams, "stdout"))
			stderr := loginTNewCapture(t, filepath.Join(streams, "stderr"))

			stdinR, stdinW, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = errors.Join(stdinR.Close(), stdinW.Close()) })
			if tt.action != "hold" {
				if err := stdinW.Close(); err != nil {
					t.Fatal(err)
				}
			}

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
				Executable: func() (string, error) { return filepath.Join(home, ".claude", "model-gateway", "model-gateway"), nil },
				Version:    func() string { return loginTInstalled },
				Cwd:        func() (string, error) { return project, nil },
				Stdin:      stdinR,
				ReadInput: func(context.Context) ([]byte, error) {
					t.Errorf("ReadInput must not be called by login")
					return nil, errors.New("login reads no gate input")
				},
				Streams: argscan.Streams{Log: &logged, Output: stdout.write, Error: stderr.write},
			}

			baseline, err := loginProxyTDirectChildPIDs()
			if err != nil {
				t.Fatalf("baseline DirectChildPIDs: %v", err)
			}
			if len(baseline) != 0 {
				t.Fatalf("non-empty baseline children before Run: %v", baseline)
			}

			acceptCtx, cancelAccept := context.WithCancel(t.Context())
			defer cancelAccept()

			var got loginTResult
			runDone := make(chan struct{})
			go func() {
				defer close(runDone)
				r := loginTResult{code: -1}
				defer func() {
					r.panicked = recover()
					got = r
					cancelAccept()
				}()
				r.code = login.Run(t.Context(), call, tt.device)
			}()
			t.Cleanup(func() {
				cancelAccept()
				_ = stdinW.Close()
				<-runDone
			})

			peer, acceptErr := trial.Accept(acceptCtx)
			if acceptErr != nil {
				select {
				case <-runDone:
					if got.panicked != nil {
						t.Fatalf("Run panicked before child authentication: %v", got.panicked)
					}
					t.Fatalf("Run returned %d before fixture authentication (accept: %v)", got.code, acceptErr)
				default:
				}
				t.Fatalf("trial.Accept: %v", acceptErr)
			}
			t.Cleanup(func() { _ = peer.Close() })

			after, err := loginProxyTDirectChildPIDs()
			if err != nil {
				t.Fatalf("live DirectChildPIDs: %v", err)
			}
			added := loginProxyTDiffPIDs(baseline, after)
			if len(added) != 1 || added[0] != peer.PID() {
				t.Fatalf("unique direct child binding failed: added=%v peer=%d", added, peer.PID())
			}
			if err := peer.Admit(added[0]); err != nil {
				t.Fatalf("peer.Admit: %v", err)
			}

			rep, err := peer.ReadReport(t.Context())
			if err != nil {
				t.Fatalf("peer.ReadReport: %v", err)
			}
			if rep.Argc != 4 || rep.Tail != tt.wantTail || rep.ParentPID != uint32(os.Getpid()) {
				t.Fatalf("report header=%+v, want argc=4 tail=%d parent=%d", rep, tt.wantTail, os.Getpid())
			}
			loginProxyTVerifyDescriptors(t, rep, stdinR, stdout.write, stderr.write)

			if err := peer.ReadReady(t.Context()); err != nil {
				t.Fatalf("peer.ReadReady: %v", err)
			}
			if got := listing.received(); len(got) != 0 {
				t.Fatalf("listing received requests before proxy completion: %v", got)
			}
			if got := public.received(); len(got) != 0 {
				t.Fatalf("public received requests before proxy completion: %v", got)
			}

			switch tt.action {
			case "exit0":
				if err := peer.Exit(t.Context(), 0); err != nil {
					t.Fatalf("peer.Exit(0): %v", err)
				}
			case "exit3":
				if err := peer.Exit(t.Context(), 3); err != nil {
					t.Fatalf("peer.Exit(3): %v", err)
				}
			case "kill":
				if err := peer.Kill(t.Context(), syscall.SIGKILL); err != nil {
					t.Fatalf("peer.Kill(SIGKILL): %v", err)
				}
			case "mark":
				stdoutDesc, err := gatewaytest.StatDescriptor(stdout.write, 1, false)
				if err != nil {
					t.Fatal(err)
				}
				wrote, err := peer.Mark(t.Context(), stdoutDesc.Dev, stdoutDesc.Ino)
				if err != nil || !wrote {
					t.Fatalf("peer.Mark = (%t, %v), want (true, nil)", wrote, err)
				}
				if err := peer.Exit(t.Context(), 0); err != nil {
					t.Fatalf("peer.Exit(0): %v", err)
				}
			case "hold":
				stdinDesc, err := gatewaytest.StatDescriptor(stdinR, 0, false)
				if err != nil {
					t.Fatal(err)
				}
				if err := peer.StartHold(t.Context(), stdinDesc.Dev, stdinDesc.Ino); err != nil {
					t.Fatalf("peer.StartHold: %v", err)
				}
				holdTimer := time.NewTimer(loginProxyTHoldWindow)
				select {
				case <-runDone:
					holdTimer.Stop()
					t.Fatalf("Run returned early during interactive hold: %+v", got)
				case at := <-listing.arrived:
					holdTimer.Stop()
					t.Fatalf("health request arrived prematurely during interactive hold at %v", at)
				case <-holdTimer.C:
				}
				if _, err := io.WriteString(stdinW, "fixture-input\n"); err != nil {
					t.Fatalf("write stdin hold payload: %v", err)
				}
				if err := stdinW.Close(); err != nil {
					t.Fatalf("close held stdin writer: %v", err)
				}
				gotInput, err := peer.ReadInput(t.Context())
				if err != nil {
					t.Fatalf("peer.ReadInput: %v", err)
				}
				if diff := gocmp.Diff("fixture-input\n", string(gotInput)); diff != "" {
					t.Errorf("held stdin payload mismatch (-want +got):\n%s", diff)
				}
				if err := peer.Exit(t.Context(), 0); err != nil {
					t.Fatalf("peer.Exit(0): %v", err)
				}
			default:
				t.Fatalf("unknown action %q", tt.action)
			}

			var arrivalAt time.Time
			if tt.listingMode == "stall" {
				select {
				case arrivalAt = <-listing.arrived:
				case <-time.After(loginTWatchdog):
					t.Fatal("listing did not observe health GET before watchdog")
				}
			}

			timer := time.NewTimer(loginTWatchdog)
			defer timer.Stop()
			select {
			case <-runDone:
			case <-timer.C:
				t.Errorf("Run did not return within %v after proxy completion; waiting", loginTWatchdog)
				<-runDone
			}
			if tt.listingMode == "stall" {
				if elapsed := time.Since(arrivalAt); elapsed > loginProxyTRow17Limit {
					t.Errorf("stalled listing Run took %v from arrival, want <= %v", elapsed, loginProxyTRow17Limit)
				}
				if barrierClosed {
					t.Errorf("stalled listing barrier closed before Run returned")
				}
				closeBarrier()
			}
			if got.panicked != nil {
				t.Fatalf("Run panicked: %v", got.panicked)
			}
			if got.code != tt.wantCode {
				t.Errorf("Run returned %d, want %d", got.code, tt.wantCode)
			}

			outText := stdout.contents(t)
			errText := stderr.contents(t)
			logText := logged.String()

			if diff := gocmp.Diff(tt.wantStdout, outText); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			if tt.wantCode == 0 {
				if errText != "" {
					t.Errorf("unexpected stderr on success: %q", errText)
				}
				if diff := gocmp.Diff(tt.wantLog, logText); diff != "" {
					t.Errorf("log mismatch (-want +got):\n%s", diff)
				}
			} else {
				for streamName, text := range map[string]string{"log": logText, "stdout": outText, "stderr": errText} {
					for _, line := range loginTSuccessLines {
						if strings.Contains(text, line) {
							t.Errorf("%s holds success line %q after failure:\n%s", streamName, line, text)
						}
					}
				}
			}

			if diff := gocmp.Diff(tt.wantHealth, listing.received()); diff != "" {
				t.Errorf("listing requests mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff([]string(nil), public.received()); diff != "" {
				t.Errorf("public listener must receive no requests (-want +got):\n%s", diff)
			}
		})
	}
}
