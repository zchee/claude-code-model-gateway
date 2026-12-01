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
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/login"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const loginTLiveSupervisorHelper = "login-live-supervisor"

func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{
		loginTLiveSupervisorHelper: runLoginLiveSupervisorChild,
	})
}

func runLoginLiveSupervisorChild(t testing.TB, args []string) {
	if len(args) < 2 {
		t.Fatal("login-live-supervisor requires stateDir and version")
	}
	stateDir, ver := args[0], args[1]
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	port := ln.Addr().(*net.TCPAddr).Port

	id, err := procinfo.New(nil).Identity(context.Background(), os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	rec := procinfo.Record{
		Role:       "supervisor",
		PID:        id.PID,
		StartedAt:  procinfo.LegacyStart(id.Birth),
		Command:    strings.Join(id.Argv, " "),
		Port:       uint16(port),
		StateRoot:  stateDir,
		Generation: "login-preserve-gen",
		StartToken: id.StartToken,
		Version:    ver,
		Image: procinfo.Image{
			Path:   id.Image.Path,
			Device: id.Image.Device,
			Inode:  id.Image.Inode,
		},
	}
	wire, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "guardian.pid.json"), append(wire, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "guardian.pid"), fmt.Appendf(nil, "%d\n", id.PID), 0o600); err != nil {
		t.Fatal(err)
	}

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				http.Error(w, "unexpected route "+r.URL.Path, http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"ok":true,"version":%q,"supervisorVersion":%q,"proxyRecovery":true,"supervisorPid":%d}`, ver, ver, os.Getpid())
		}),
	}
	go func() { _ = srv.Serve(ln) }()

	// DispatchHelper reserves fd 3 for cwd; fd 4 is the report pipe.
	report := os.NewFile(4, "report")
	_, _ = fmt.Fprintf(report, "%d %d\n", id.PID, port)
	_ = report.Close()

	_, _ = io.Copy(io.Discard, os.Stdin)
	_ = srv.Shutdown(context.Background())
}

type loginTLiveSupervisor struct {
	pid    int
	port   string
	stdinW *os.File
	done   <-chan error
	stop   func()
}

func loginTStartLiveSupervisor(t *testing.T, root, stateDir, ver string) *loginTLiveSupervisor {
	t.Helper()
	sandbox := gatewaytest.NewEnv(root, nil, nil, nil)
	cmd, err := sandbox.HelperCommand(t, loginTLiveSupervisorHelper, stateDir, ver)
	if err != nil {
		t.Fatal(err)
	}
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
	cmd.Stdin = stdinR
	cmd.Stdout = &outBuf
	cmd.Stderr = &outBuf
	cmd.ExtraFiles = []*os.File{reportW}
	done := make(chan error, 1)
	go func() {
		runErr := sandbox.RunFixtureWithin(cmd, 25*time.Second)
		_ = reportW.Close()
		done <- runErr
	}()
	join := sync.OnceValue(func() error { return <-done })
	stop := sync.OnceFunc(func() {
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
		t.Fatalf("live supervisor helper failed to report: %v (run=%v out=%q)", err, join(), outBuf.String())
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		stop()
		t.Fatalf("live supervisor reported %q, want pid port", line)
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		stop()
		t.Fatal(err)
	}
	return &loginTLiveSupervisor{
		pid:    pid,
		port:   fields[1],
		stdinW: stdinW,
		done:   done,
		stop:   stop,
	}
}

func loginTProbeHealthPID(t *testing.T, port string) int {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:"+port+"/healthz", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		OK            bool `json:"ok"`
		SupervisorPID int  `json:"supervisorPid"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("decode /healthz %q: %v", string(body), err)
	}
	if !doc.OK || doc.SupervisorPID <= 0 {
		t.Fatalf("unexpected /healthz payload: %s", string(body))
	}
	return doc.SupervisorPID
}

// TestLifecycleLoginPreservesListener verifies that a successful wired login leaves the same live supervisor process
// serving the existing listener without restarting or signaling it.
func TestLifecycleLoginPreservesListener(t *testing.T) {
	tests := map[string]struct {
		device   bool
		wantTail gatewaytest.NativeLoginTail
	}{
		"success: standard login preserves live wired supervisor listener": {
			device:   false,
			wantTail: gatewaytest.NativeLoginTailLogin,
		},
		"success: device login preserves live wired supervisor listener": {
			device:   true,
			wantTail: gatewaytest.NativeLoginTailDevice,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			trialRoot, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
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
			claudeDir := filepath.Join(home, ".claude")
			stateDir := filepath.Join(claudeDir, "model-gateway")
			sup := loginTStartLiveSupervisor(t, trialRoot, stateDir, "1.5.0")
			defer sup.stop()

			beforePID := loginTProbeHealthPID(t, sup.port)
			if diff := gocmp.Diff(sup.pid, beforePID); diff != "" {
				t.Fatalf("initial /healthz supervisorPid mismatch (-want +got):\n%s", diff)
			}

			loginTCreate(t, filepath.Join(claudeDir, "settings.json"), []byte(`{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+sup.port+`"}}`), 0o600)

			env := gatewaytest.NewEnv(home, nil, map[string]string{
				"CODEX_GATEWAY_PORT":        sup.port,
				"CODEX_GATEWAY_WORKER_PORT": sup.port,
			}, nil)
			lookup := func(key string) (string, bool) {
				v, ok := env[key]
				return v, ok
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
			if err := stdinW.Close(); err != nil {
				t.Fatal(err)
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
				Executable: func() (string, error) { return filepath.Join(stateDir, "model-gateway"), nil },
				Version:    func() string { return loginTInstalled },
				Cwd:        func() (string, error) { return project, nil },
				Stdin:      stdinR,
				ReadInput:  func(context.Context) ([]byte, error) { return nil, errors.New("login reads no gate input") },
				Streams:    argscan.Streams{Log: &logged, Output: stdout.write, Error: stderr.write},
			}

			baseline, err := loginProxyTDirectChildPIDs()
			if err != nil {
				t.Fatalf("baseline DirectChildPIDs: %v", err)
			}

			acceptCtx, cancelAccept := context.WithCancel(t.Context())
			defer cancelAccept()

			runDone := make(chan loginTResult, 1)
			go func() {
				r := loginTResult{code: -1}
				defer func() {
					r.panicked = recover()
					cancelAccept()
					runDone <- r
				}()
				r.code = login.Run(t.Context(), call, tt.device)
			}()

			peer, acceptErr := trial.Accept(acceptCtx)
			if acceptErr != nil {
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
			if rep.Argc != 4 || rep.Tail != tt.wantTail {
				t.Fatalf("report header=%+v, want argc=4 tail=%d", rep, tt.wantTail)
			}
			if err := peer.ReadReady(t.Context()); err != nil {
				t.Fatalf("peer.ReadReady: %v", err)
			}
			if err := peer.Exit(t.Context(), 0); err != nil {
				t.Fatalf("peer.Exit(0): %v", err)
			}

			got := <-runDone
			if got.panicked != nil {
				t.Fatalf("login.Run panicked: %v", got.panicked)
			}
			if diff := gocmp.Diff(0, got.code); diff != "" {
				t.Fatalf("exit code (-want +got):\n%s\nstderr=%q", diff, stderr.contents(t))
			}
			if diff := gocmp.Diff(loginProxyTPickupLine, logged.String()); diff != "" {
				t.Errorf("log mismatch (-want +got):\n%s", diff)
			}

			select {
			case exitErr := <-sup.done:
				t.Fatalf("supervisor child exited during login: %v", exitErr)
			default:
			}
			pidBytes, err := os.ReadFile(filepath.Join(stateDir, "guardian.pid"))
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(strconv.Itoa(beforePID), strings.TrimSpace(string(pidBytes))); diff != "" {
				t.Errorf("guardian.pid changed after login (-want +got):\n%s", diff)
			}
			afterPID := loginTProbeHealthPID(t, sup.port)
			if diff := gocmp.Diff(beforePID, afterPID); diff != "" {
				t.Errorf("live listener supervisorPid changed after login (-want +got):\n%s", diff)
			}
			sup.stop()
		})
	}
}
