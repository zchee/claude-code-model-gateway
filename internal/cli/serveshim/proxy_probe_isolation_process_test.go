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

package serveshim

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	ppiTStartBound = 15 * time.Second
	ppiTProbeBound = 20 * time.Second
)

type ppiTSyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *ppiTSyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *ppiTSyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// ppiTProcesses replaces live OS listener/identity probing on s.proxy.authority so serveshim tests can
// deterministically observe cancellation and probe budget behavior without modifying production hooks.
type ppiTProcesses struct {
	listener func(context.Context, uint16) (procinfo.Listener, error)
}

func (p ppiTProcesses) Identity(context.Context, int) (procinfo.Identity, error) {
	return procinfo.Identity{}, procinfo.ErrUnknown
}

func (p ppiTProcesses) Table(context.Context) (map[int]procinfo.Identity, error) {
	return nil, procinfo.ErrUnknown
}

func (p ppiTProcesses) Alive(context.Context, int) (bool, error) {
	return true, nil
}

func (p ppiTProcesses) ListenerEvidence(ctx context.Context, port uint16) (procinfo.Listener, error) {
	return p.listener(ctx, port)
}

// ppiTUnhealthyProxy serves HTTP 503 on /v1/models on an isolated loopback port so proxyrecovery always treats the
// bound listener as unhealthy and proceeds to ownership resolution.
func ppiTUnhealthyProxy(t *testing.T, home string) int {
	t.Helper()
	var lc net.ListenConfig
	ln, err := gatewaytest.NewEnv(home, nil, nil, nil).Listen(t.Context(), "tcp4", "127.0.0.1:0", lc.Listen)
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		<-done
	})
	return port
}

func ppiTLauncher(t *testing.T, home string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "darwin" {
		return exe
	}
	path := filepath.Join(home, "ppi-worker-launcher")
	body := "#!/bin/sh\n[ \"$1\" = version ] && { echo 1.2.3; exit 0; }\nexec '" + strings.ReplaceAll(exe, "'", `'\''`) + "' \"$@\"\n"
	if err := os.WriteFile(path, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func ppiTStartRun(t *testing.T, home, state string, proxyPort int, extraEnv map[string]string, hooks Hooks) (publicPort int, cancel context.CancelFunc, done <-chan struct{}, runErr *error, stderr *ppiTSyncBuffer) {
	t.Helper()
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(state, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state, "control-token"), []byte(hex.EncodeToString(raw[:])+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state, "bin", "claude-code-proxy"), []byte("standin"), 0o700); err != nil {
		t.Fatal(err)
	}

	overrides := map[string]string{
		"MODEL_GATEWAY_STATE_DIR":                  state,
		"SERVESHIM_OWNED_FIXTURE_WORKER":           "1",
		"CODEX_GATEWAY_PROXY_PORT":                 strconv.Itoa(proxyPort),
		"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": "1000",
	}
	maps.Copy(overrides, extraEnv)
	envMap := gatewaytest.NewEnv(home, nil, nil, overrides)
	entries := make([]string, 0, len(envMap))
	for k, v := range envMap {
		entries = append(entries, k+"="+v)
	}
	exe := ppiTLauncher(t, home)
	pr, pw := io.Pipe()
	stderr = new(ppiTSyncBuffer)
	ready := make(chan int, 1)
	var watched sync.WaitGroup
	watched.Go(func() {
		sc := bufio.NewScanner(pr)
		for sc.Scan() {
			if v, ok := strings.CutPrefix(sc.Text(), "model-gateway shim supervisor listening on 127.0.0.1:"); ok {
				if p, err := strconv.Atoi(v); err == nil {
					select {
					case ready <- p:
					default:
					}
				}
			}
		}
		_ = pr.Close()
	})
	ctx, cancelFn := context.WithCancel(t.Context())
	doneCh := make(chan struct{})
	var errOut error
	go func() {
		defer close(doneCh)
		errOut = Run(WithHooks(ctx, hooks), Options{
			Environment: entries, Home: func() (string, error) { return home, nil },
			Executable: exe, Version: "1.2.3", Stdout: pw, Stderr: stderr,
		})
		_ = pw.Close()
	}()
	t.Cleanup(func() {
		cancelFn()
		select {
		case <-doneCh:
		case <-time.After(ppiTProbeBound):
		}
		watched.Wait()
	})

	select {
	case publicPort = <-ready:
	case <-doneCh:
		t.Fatalf("supervisor exited before ready: %v; stderr=%s", errOut, stderr.String())
	case <-time.After(ppiTStartBound):
		t.Fatalf("timed out waiting for supervisor readiness; stderr=%s", stderr.String())
	}
	return publicPort, cancelFn, doneCh, &errOut, stderr
}

// TestHealthResponsiveDuringTimedOutProxyProbe verifies that GET /healthz answers HTTP 200 in well under 500 ms
// while an ownership probe for an unhealthy proxy port is actively blocking until the environment-configured
// CODEX_GATEWAY_PROBE_TIMEOUT_MS budget, and that deferred recovery records owner-unknown.
func TestHealthResponsiveDuringTimedOutProxyProbe(t *testing.T) {
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(home, "state")
	proxyPort := ppiTUnhealthyProxy(t, home)

	probeEntered := make(chan time.Time, 1)
	probeExited := make(chan time.Time, 1)
	var enterOnce, exitOnce sync.Once

	hooks := Hooks{
		SupervisorReady: func(s *shim) {
			s.proxy.mu.Lock()
			// Leave s.proxy.authority.Probe as production configured it so CODEX_GATEWAY_PROBE_TIMEOUT_MS must
			// actually propagate from s.env to p.authority (test-first until p.authority receives p.probe).
			s.proxy.authority.Processes = ppiTProcesses{
				listener: func(ctx context.Context, _ uint16) (procinfo.Listener, error) {
					enterOnce.Do(func() { probeEntered <- time.Now() })
					<-ctx.Done()
					exitOnce.Do(func() { probeExited <- time.Now() })
					return procinfo.Listener{State: procinfo.ListenerTimedOut}, ctx.Err()
				},
			}
			s.proxy.mu.Unlock()
		},
	}

	publicPort, cancel, done, runErr, stderr := ppiTStartRun(t, home, state, proxyPort, map[string]string{
		"CODEX_GATEWAY_PROBE_TIMEOUT_MS": "800",
	}, hooks)

	var enteredAt time.Time
	select {
	case enteredAt = <-probeEntered:
	case <-time.After(ppiTStartBound):
		t.Fatalf("timed out waiting for ownership probe entry; stderr=%s", stderr.String())
	}

	// Ensure /healthz answers quickly while the probe is still waiting on its 800 ms budget.
	var status int
	var elapsed time.Duration
	deadline := time.Now().Add(ppiTStartBound)
	for time.Now().Before(deadline) {
		started := time.Now()
		reqCtx, reqCancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/healthz", publicPort), http.NoBody)
		if reqErr == nil {
			tr := &http.Transport{DisableKeepAlives: true}
			resp, doErr := tr.RoundTrip(req)
			tr.CloseIdleConnections()
			elapsed = time.Since(started)
			if doErr == nil {
				status = resp.StatusCode
				_ = resp.Body.Close()
			}
		}
		reqCancel()
		if status == http.StatusOK {
			break
		}
		timer := time.NewTimer(10 * time.Millisecond)
		<-timer.C
		timer.Stop()
	}
	if status != http.StatusOK {
		t.Fatalf("/healthz did not return 200 during probe timeout; status=%d stderr=%s", status, stderr.String())
	}
	if elapsed >= 500*time.Millisecond {
		t.Errorf("/healthz took %v while ownership probe blocked; want < 500ms", elapsed)
	}

	var exitedAt time.Time
	select {
	case exitedAt = <-probeExited:
	case <-time.After(ppiTStartBound):
		t.Fatalf("ownership probe did not finish after timeout; stderr=%s", stderr.String())
	}
	if probeTook := exitedAt.Sub(enteredAt); probeTook >= 1500*time.Millisecond {
		t.Errorf("ownership probe waited %v with CODEX_GATEWAY_PROBE_TIMEOUT_MS=800; want < 1500ms (authority ignored configured probe timeout)", probeTook)
	}

	// Confirm the lifecycle journal recorded owner-unknown for the timed-out probe recovery attempt.
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var seenOwnerUnknown bool
	journalDeadline := time.Now().Add(ppiTStartBound)
	for !seenOwnerUnknown && time.Now().Before(journalDeadline) {
		data, _ := os.ReadFile(filepath.Join(state, "logs", "lifecycle.jsonl"))
		for line := range bytes.SplitSeq(bytes.TrimSpace(data), []byte("\n")) {
			if len(line) == 0 {
				continue
			}
			var ev struct {
				Event   string `json:"event"`
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal(line, &ev) == nil && ev.Event == "proxy-recovery-finished" && ev.Outcome == "owner-unknown" {
				seenOwnerUnknown = true
				break
			}
		}
		if !seenOwnerUnknown {
			<-ticker.C
		}
	}
	if !seenOwnerUnknown {
		t.Errorf("lifecycle.jsonl missing proxy-recovery-finished with outcome owner-unknown")
	}

	cancel()
	<-done
	if *runErr != nil {
		t.Errorf("supervisor Run returned %v; want nil", *runErr)
	}
}

// TestShutdownReapsTimedOutProbeChild verifies at the serveshim boundary that when supervisor shutdown interrupts an
// active ownership probe backed by a NativeStandIn fixture child (properly admitted through Accept/Admit/ReadReady),
// shutdown cancels the probe context and awaits its completion before Run returns.
func TestShutdownReapsTimedOutProbeChild(t *testing.T) {
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: missing %s", gatewaytest.NativeImageKey)
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(home, "state")
	stage := filepath.Join(home, "probe-stage")
	work := filepath.Join(home, "probe-work")
	for _, d := range []string{stage, work} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	proxyPort := ppiTUnhealthyProxy(t, home)

	childStarted := make(chan int, 1)
	childReaped := make(chan error, 1)

	hooks := Hooks{
		SupervisorReady: func(s *shim) {
			s.proxy.mu.Lock()
			s.proxy.authority.Processes = ppiTProcesses{
				listener: func(ctx context.Context, _ uint16) (procinfo.Listener, error) {
					env := gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image})
					trial, err := gatewaytest.PrepareNativeFixture(env, stage, gatewaytest.NativeStandIn, false)
					if err != nil {
						return procinfo.Listener{State: procinfo.ListenerUnknown}, err
					}
					defer func() { _ = trial.Close() }()
					path, err := trial.VerifiedPath()
					if err != nil {
						return procinfo.Listener{State: procinfo.ListenerUnknown}, err
					}
					// A fork elsewhere in this binary may still hold the image's staging writer; the start retries only
					// that refusal, on the same verified image, and stops with the probe.
					cmd, err := trial.StartVerified(ctx, &exec.Cmd{Path: path, Args: []string{path}, Env: []string{}, Dir: work})
					if err != nil {
						return procinfo.Listener{State: procinfo.ListenerUnknown}, err
					}
					pid := cmd.Process.Pid
					hsCtx, hsCancel := context.WithTimeout(ctx, 5*time.Second)
					peer, err := trial.Accept(hsCtx, gatewaytest.NativeStandIn)
					if err == nil {
						if peer.PID() != pid {
							err = fmt.Errorf("accepted PID %d != started PID %d", peer.PID(), pid)
						} else if err = peer.Admit(pid); err == nil {
							_, err = peer.ReadReady(hsCtx)
						}
					}
					hsCancel()
					if err != nil {
						if peer != nil {
							_ = peer.Close()
						}
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
						return procinfo.Listener{State: procinfo.ListenerUnknown}, err
					}
					defer func() { _ = peer.Close() }()
					select {
					case childStarted <- pid:
					default:
					}
					<-ctx.Done()
					relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
					relErr := peer.Release(relCtx)
					relCancel()
					if relErr != nil {
						_ = cmd.Process.Kill()
					}
					waitErr := cmd.Wait()
					select {
					case childReaped <- errors.Join(relErr, waitErr):
					default:
					}
					return procinfo.Listener{State: procinfo.ListenerTimedOut}, ctx.Err()
				},
			}
			s.proxy.mu.Unlock()
		},
	}

	_, cancel, done, runErr, stderr := ppiTStartRun(t, home, state, proxyPort, map[string]string{
		"CODEX_GATEWAY_PROBE_TIMEOUT_MS": "12000",
	}, hooks)
	var probePID int
	select {
	case probePID = <-childStarted:
	case <-time.After(ppiTStartBound):
		t.Fatalf("timed out waiting for probe child start; stderr=%s", stderr.String())
	}
	if probePID <= 0 {
		t.Fatalf("invalid probe child pid %d", probePID)
	}

	// Trigger orderly supervisor shutdown while the admitted probe child is running.
	cancel()
	select {
	case <-done:
		if *runErr != nil {
			t.Errorf("supervisor Run returned %v; want nil", *runErr)
		}
	case <-time.After(ppiTProbeBound):
		t.Fatalf("supervisor Run did not return within %v during probe shutdown", ppiTProbeBound)
	}

	select {
	case reapErr := <-childReaped:
		if reapErr != nil {
			t.Errorf("probe child cleanup returned %v", reapErr)
		}
	default:
		t.Errorf("probe child %d Wait() did not complete before supervisor Run returned", probePID)
	}
	if err := unix.Kill(probePID, 0); !errors.Is(err, unix.ESRCH) {
		t.Errorf("kill(%d, 0) after Run returned = %v; want ESRCH (probe child still alive)", probePID, err)
	}
}
