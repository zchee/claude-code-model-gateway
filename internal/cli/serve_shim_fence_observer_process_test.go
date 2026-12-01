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

package cli_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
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
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

const cliFenceBound = 15 * time.Second

type cliFenceEvent struct {
	Phase     serveshim.WorkerStartFencePhase
	PID       int
	FenceHeld bool
}

type cliFenceStream struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	ready chan int
	seen  bool
}

func (w *cliFenceStream) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, _ = w.buf.Write(p)
	if w.ready != nil && !w.seen {
		if line, _, complete := bytes.Cut(w.buf.Bytes(), []byte("\n")); complete {
			w.seen = true
			if v, ok := strings.CutPrefix(string(line), cliWTReadyPrefix); ok {
				if port, err := strconv.Atoi(v); err == nil {
					select {
					case w.ready <- port:
					default:
					}
				}
			}
		}
	}
	return len(p), nil
}

func (w *cliFenceStream) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

type cliFenceRun struct {
	home, state string
	ready       chan int
	done        chan struct{}
	status      int
	stderr      *cliFenceStream
	port        atomic.Int32
}

func newCLIFenceDirs(t *testing.T) (home, state string) {
	t.Helper()
	// A short home keeps the worker's Unix socket path within sun_path bounds.
	raw, err := os.MkdirTemp("", "mg-clifence-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(raw); err != nil {
			t.Error(err)
		}
	})
	home, err = filepath.EvalSymlinks(raw)
	if err != nil {
		t.Fatal(err)
	}
	state = filepath.Join(home, "state")
	if err := os.MkdirAll(filepath.Join(state, "logs"), 0o700); err != nil {
		t.Fatal(err)
	}
	return home, state
}

func probeCLIFenceHeld(state string) (bool, error) {
	path := filepath.Join(state, "worker-start.lock")
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return false, &os.PathError{Op: "open", Path: path, Err: err}
	}
	defer func() { _ = unix.Close(fd) }()
	for {
		err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EWOULDBLOCK):
			return true, nil
		case err != nil:
			return false, &os.PathError{Op: "flock", Path: path, Err: err}
		}
		return false, unix.Flock(fd, unix.LOCK_UN)
	}
}

func assertCLIFenceReleased(t *testing.T, state string) {
	t.Helper()
	fence, err := lifecycle.NewStartFence(state)
	if err != nil {
		t.Fatalf("NewStartFence(%q): %v", state, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), cliFenceBound)
	defer cancel()
	release, err := fence.Acquire(ctx)
	if err != nil {
		t.Fatalf("start fence remained held after observer return: %v", err)
	}
	if err := release(); err != nil {
		t.Fatalf("release start fence: %v", err)
	}
}

func startCLIFenceServeShim(t *testing.T, home, state string, observe func(serveshim.WorkerStartFencePhase, int)) *cliFenceRun {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	worker, err := verFirst2TCLILauncher(home, exe)
	if err != nil {
		t.Fatal(err)
	}
	values := gatewaytest.NewEnv(home, nil, nil, map[string]string{
		"MODEL_GATEWAY_STATE_DIR": state,
		cliWTWorkerKey:            "1",
	})
	environ := make([]string, 0, len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		environ = append(environ, key+"="+values[key])
	}
	run := &cliFenceRun{
		home:   home,
		state:  state,
		ready:  make(chan int, 1),
		done:   make(chan struct{}),
		stderr: &cliFenceStream{},
	}
	stdout := &cliFenceStream{ready: run.ready}
	process := cli.Process{
		Lookup: func(name string) (string, bool) {
			v, ok := values[name]
			return v, ok
		},
		Environ:                 func() []string { return environ },
		Home:                    func() (string, error) { return home, nil },
		Cwd:                     func() (string, error) { return home, nil },
		Executable:              func() (string, error) { return worker, nil },
		ObserveWorkerStartFence: observe,
	}
	go func() {
		defer close(run.done)
		run.status = cli.RunProcess([]string{"model-gateway", "serve-shim"}, strings.NewReader(""), stdout, run.stderr, process)
	}()
	t.Cleanup(func() {
		select {
		case <-run.done:
			return
		default:
		}
		port := int(run.port.Load())
		if port == 0 {
			timer := time.NewTimer(cliFenceBound)
			select {
			case port = <-run.ready:
				run.port.Store(int32(port))
			case <-run.done:
				timer.Stop()
				return
			case <-timer.C:
			}
			timer.Stop()
		}
		if port > 0 {
			_ = sendCLIStopRequest(t.Context(), state, port)
		}
		timer := time.NewTimer(cliFenceBound)
		defer timer.Stop()
		select {
		case <-run.done:
		case <-timer.C:
			t.Errorf("serve-shim did not return within %v of cleanup stop; stderr: %s", cliFenceBound, run.stderr.String())
		}
	})
	return run
}

func awaitCLIFenceReady(t *testing.T, run *cliFenceRun) int {
	t.Helper()
	timer := time.NewTimer(cliFenceBound)
	defer timer.Stop()
	select {
	case port := <-run.ready:
		run.port.Store(int32(port))
		return port
	case <-run.done:
		t.Fatalf("serve-shim exited with status %d before readiness; stderr: %s", run.status, run.stderr.String())
	case <-timer.C:
		select {
		case port := <-run.ready:
			run.port.Store(int32(port))
			return port
		default:
			t.Fatalf("serve-shim did not print readiness within %v; stderr: %s", cliFenceBound, run.stderr.String())
		}
	}
	return 0
}

func awaitCLIFenceSignal(t *testing.T, ch <-chan struct{}, run *cliFenceRun, what string) bool {
	t.Helper()
	timer := time.NewTimer(cliFenceBound)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-run.done:
		t.Errorf("serve-shim exited with status %d before %s", run.status, what)
		return false
	case <-timer.C:
		select {
		case <-ch:
			return true
		default:
			t.Errorf("timed out after %v waiting for %s", cliFenceBound, what)
			return false
		}
	}
}

func sendCLIStopRequest(ctx context.Context, state string, port int) error {
	headers, err := controlauth.RequestHeaders(filepath.Join(state, "control-token"))
	if err != nil {
		return err
	}
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cliFenceBound)
	defer cancel()
	req, err := http.NewRequestWithContext(stopCtx, http.MethodPost, "http://"+net.JoinHostPort("127.0.0.1", strconv.Itoa(port))+"/stop", strings.NewReader("{}"))
	if err != nil {
		return err
	}
	req.Header = headers
	req.Header.Set("Content-Type", "application/json")
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return errors.New("unexpected stop response status " + strconv.Itoa(resp.StatusCode))
	}
	return nil
}

func awaitCLIFenceStop(t *testing.T, run *cliFenceRun, port int) int {
	t.Helper()
	if err := sendCLIStopRequest(t.Context(), run.state, port); err != nil {
		t.Fatalf("POST /stop: %v", err)
	}
	timer := time.NewTimer(cliFenceBound)
	defer timer.Stop()
	select {
	case <-run.done:
		return run.status
	case <-timer.C:
		t.Fatalf("serve-shim did not exit within %v of POST /stop; stderr: %s", cliFenceBound, run.stderr.String())
		return 1
	}
}

func awaitCLIWorkerHealthy(t *testing.T, run *cliFenceRun, port int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), cliFenceBound)
	defer cancel()
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	target := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) + "/healthz"
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := transport.RoundTrip(req)
		if err != nil {
			t.Fatalf("GET /healthz: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			t.Fatalf("worker /healthz never became ready: last status %d", resp.StatusCode)
		case <-run.done:
			timer.Stop()
			t.Fatalf("serve-shim exited with status %d before /healthz became ready", run.status)
		case <-timer.C:
		}
	}
}

func readCLIWorkerRecordPID(t *testing.T, state string) int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(state, "shim.pid.json"))
	if err != nil {
		t.Fatalf("read shim.pid.json: %v", err)
	}
	var rec struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("decode shim.pid.json: %v", err)
	}
	return rec.PID
}

func readCLIWorkerStartedPIDs(t *testing.T, state string) []int {
	t.Helper()
	var pids []int
	for _, raw := range (lifecycle.Files{StateDir: state}).Records() {
		var rec struct {
			Event string `json:"event"`
			Child struct {
				PID int `json:"pid"`
			} `json:"child"`
		}
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatalf("decode lifecycle record %q: %v", raw, err)
		}
		if rec.Event == "worker-started" {
			pids = append(pids, rec.Child.PID)
		}
	}
	return pids
}

func TestServeShimProcessObserveWorkerStartFence(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: serve-shim live start emits BeforeExec then Started under fence exclusion": {
			run: func(t *testing.T) {
				home, state := newCLIFenceDirs(t)
				beforeEntered := make(chan struct{})
				beforeRelease := make(chan struct{})
				startedEntered := make(chan struct{})
				startedRelease := make(chan struct{})
				var beforeOnce, startedOnce sync.Once
				releaseGates := sync.OnceFunc(func() {
					close(beforeRelease)
					close(startedRelease)
				})

				var mu sync.Mutex
				var observed []cliFenceEvent
				var probeErrs []error

				run := startCLIFenceServeShim(t, home, state, func(phase serveshim.WorkerStartFencePhase, pid int) {
					held, pErr := probeCLIFenceHeld(state)
					mu.Lock()
					observed = append(observed, cliFenceEvent{Phase: phase, PID: pid, FenceHeld: held})
					if pErr != nil {
						probeErrs = append(probeErrs, pErr)
					}
					mu.Unlock()
					switch phase {
					case serveshim.WorkerStartFenceBeforeExec:
						beforeOnce.Do(func() { close(beforeEntered) })
						select {
						case <-beforeRelease:
						case <-t.Context().Done():
						}
					case serveshim.WorkerStartFenceStarted:
						startedOnce.Do(func() { close(startedEntered) })
						select {
						case <-startedRelease:
						case <-t.Context().Done():
						}
					}
				})
				t.Cleanup(releaseGates)

				port := awaitCLIFenceReady(t, run)
				if !awaitCLIFenceSignal(t, beforeEntered, run, "WorkerStartFenceBeforeExec") {
					return
				}
				heldBefore, err := probeCLIFenceHeld(state)
				if err != nil {
					t.Fatalf("probe fence while BeforeExec held: %v", err)
				}
				if !heldBefore {
					t.Error("start fence was not held during WorkerStartFenceBeforeExec")
				}
				close(beforeRelease)

				if !awaitCLIFenceSignal(t, startedEntered, run, "WorkerStartFenceStarted") {
					return
				}
				heldStarted, err := probeCLIFenceHeld(state)
				if err != nil {
					t.Fatalf("probe fence while Started held: %v", err)
				}
				if !heldStarted {
					t.Error("start fence was not held during WorkerStartFenceStarted")
				}
				close(startedRelease)
				assertCLIFenceReleased(t, state)

				awaitCLIWorkerHealthy(t, run, port)
				recordPID := readCLIWorkerRecordPID(t, state)
				if status := awaitCLIFenceStop(t, run, port); status != 0 {
					t.Errorf("serve-shim exit status = %d; want 0; stderr: %s", status, run.stderr.String())
				}

				mu.Lock()
				got := slices.Clone(observed)
				gotProbeErrs := slices.Clone(probeErrs)
				mu.Unlock()
				if len(gotProbeErrs) != 0 {
					t.Errorf("fence probe errors inside observer: %v", gotProbeErrs)
				}
				want := []cliFenceEvent{
					{Phase: serveshim.WorkerStartFenceBeforeExec, PID: 0, FenceHeld: true},
					{Phase: serveshim.WorkerStartFenceStarted, PID: recordPID, FenceHeld: true},
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("observed start-fence phases through cli.RunProcess (-want +got):\n%s", diff)
				}
				if startedPIDs := readCLIWorkerStartedPIDs(t, state); !slices.Equal(startedPIDs, []int{recordPID}) {
					t.Errorf("journal worker-started pids = %v; want [%d]", startedPIDs, recordPID)
				}
			},
		},
		"success: serve-shim with stop marker emits MarkerRefused under fence exclusion": {
			run: func(t *testing.T) {
				home, state := newCLIFenceDirs(t)
				if err := (lifecycle.Files{StateDir: state}).Stop(); err != nil {
					t.Fatal(err)
				}
				refusedEntered := make(chan struct{})
				refusedRelease := make(chan struct{})
				var refusedOnce sync.Once
				releaseGate := sync.OnceFunc(func() { close(refusedRelease) })

				var mu sync.Mutex
				var observed []cliFenceEvent
				var probeErrs []error

				run := startCLIFenceServeShim(t, home, state, func(phase serveshim.WorkerStartFencePhase, pid int) {
					held, pErr := probeCLIFenceHeld(state)
					mu.Lock()
					observed = append(observed, cliFenceEvent{Phase: phase, PID: pid, FenceHeld: held})
					if pErr != nil {
						probeErrs = append(probeErrs, pErr)
					}
					mu.Unlock()
					if phase == serveshim.WorkerStartFenceMarkerRefused {
						refusedOnce.Do(func() { close(refusedEntered) })
						select {
						case <-refusedRelease:
						case <-t.Context().Done():
						}
					}
				})
				t.Cleanup(releaseGate)

				port := awaitCLIFenceReady(t, run)
				if !awaitCLIFenceSignal(t, refusedEntered, run, "WorkerStartFenceMarkerRefused") {
					return
				}
				heldRefused, err := probeCLIFenceHeld(state)
				if err != nil {
					t.Fatalf("probe fence while MarkerRefused held: %v", err)
				}
				if !heldRefused {
					t.Error("start fence was not held during WorkerStartFenceMarkerRefused")
				}
				close(refusedRelease)
				assertCLIFenceReleased(t, state)

				if status := awaitCLIFenceStop(t, run, port); status != 0 {
					t.Errorf("serve-shim exit status = %d; want 0; stderr: %s", status, run.stderr.String())
				}

				mu.Lock()
				got := slices.Clone(observed)
				gotProbeErrs := slices.Clone(probeErrs)
				mu.Unlock()
				if len(gotProbeErrs) != 0 {
					t.Errorf("fence probe errors inside observer: %v", gotProbeErrs)
				}
				want := []cliFenceEvent{{Phase: serveshim.WorkerStartFenceMarkerRefused, PID: 0, FenceHeld: true}}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("observed start-fence phases through cli.RunProcess (-want +got):\n%s", diff)
				}
				if startedPIDs := readCLIWorkerStartedPIDs(t, state); len(startedPIDs) != 0 {
					t.Errorf("journal worker-started pids = %v; want none", startedPIDs)
				}
			},
		},
		"success: serve-shim with nil observer runs unchanged": {
			run: func(t *testing.T) {
				home, state := newCLIFenceDirs(t)
				run := startCLIFenceServeShim(t, home, state, nil)
				port := awaitCLIFenceReady(t, run)
				awaitCLIWorkerHealthy(t, run, port)
				recordPID := readCLIWorkerRecordPID(t, state)
				if status := awaitCLIFenceStop(t, run, port); status != 0 {
					t.Errorf("serve-shim exit status = %d; want 0; stderr: %s", status, run.stderr.String())
				}
				if startedPIDs := readCLIWorkerStartedPIDs(t, state); !slices.Equal(startedPIDs, []int{recordPID}) {
					t.Errorf("journal worker-started pids = %v; want [%d]", startedPIDs, recordPID)
				}
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}
