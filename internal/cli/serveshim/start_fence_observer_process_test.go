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

package serveshim_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"io/fs"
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

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

// fenceObsBound bounds waits for supervisor startup, observer notifications, and orderly shutdown.
const fenceObsBound = 10 * time.Second

type fenceObsEvent struct {
	Phase     serveshim.WorkerStartFencePhase
	PID       int
	FenceHeld bool
}

type fenceObsJournalRecord struct {
	Event string `json:"event"`
	PID   int    `json:"pid"`
	Child struct {
		PID int `json:"pid"`
	} `json:"child"`
	ExitCode *int `json:"exitCode"`
}

type fenceObsStream struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	ready chan int
	seen  bool
}

func (w *fenceObsStream) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, _ = w.buf.Write(p)
	if w.ready != nil && !w.seen {
		if line, _, complete := bytes.Cut(w.buf.Bytes(), []byte("\n")); complete {
			w.seen = true
			if v, ok := strings.CutPrefix(string(line), "model-gateway shim supervisor listening on 127.0.0.1:"); ok {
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

func (w *fenceObsStream) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

type fenceObsRun struct {
	ready  chan int
	done   chan struct{}
	cancel context.CancelFunc
	result error
	stdout *fenceObsStream
	stderr *fenceObsStream
}

func newFenceObsDirs(t *testing.T) (home, state string) {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state = filepath.Join(home, "state")
	if err := os.MkdirAll(filepath.Join(state, "logs"), 0o700); err != nil {
		t.Fatal(err)
	}
	return home, state
}

func newFenceObsEnv(home, state string) []string {
	values := gatewaytest.NewEnv(home, nil, nil, map[string]string{"MODEL_GATEWAY_STATE_DIR": state})
	entries := make([]string, 0, len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		entries = append(entries, key+"="+values[key])
	}
	return entries
}

func startFenceObsShim(
	t *testing.T,
	home, state, executable string,
	wrap func(context.Context) context.Context,
	observe func(serveshim.WorkerStartFencePhase, int),
) *fenceObsRun {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	runCtx := ctx
	if wrap != nil {
		runCtx = wrap(ctx)
	}
	run := &fenceObsRun{
		ready:  make(chan int, 1),
		done:   make(chan struct{}),
		cancel: cancel,
		stdout: &fenceObsStream{ready: make(chan int, 1)},
		stderr: &fenceObsStream{},
	}
	run.stdout.ready = run.ready
	entries := newFenceObsEnv(home, state)
	go func() {
		defer close(run.done)
		run.result = serveshim.Run(runCtx, serveshim.Options{
			Environment:             entries,
			Home:                    func() (string, error) { return home, nil },
			Executable:              executable,
			Version:                 fixtureVersion,
			Stdout:                  run.stdout,
			Stderr:                  run.stderr,
			ObserveWorkerStartFence: observe,
		})
	}()
	t.Cleanup(func() {
		cancel()
		timer := time.NewTimer(fenceObsBound)
		defer timer.Stop()
		select {
		case <-run.done:
		case <-timer.C:
			select {
			case <-run.done:
			default:
				t.Errorf("Run did not return within %v of cancellation; stderr: %s", fenceObsBound, run.stderr.String())
			}
		}
	})
	return run
}

// probeStartFenceHeld opens a fresh file description of worker-start.lock and tries a nonblocking exclusive flock.
// EWOULDBLOCK reports that another open file description holds the start fence.
func probeStartFenceHeld(state string) (bool, error) {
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

func assertStartFenceReleased(t *testing.T, state string) {
	t.Helper()
	fence, err := lifecycle.NewStartFence(state)
	if err != nil {
		t.Fatalf("NewStartFence(%q): %v", state, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), fenceObsBound)
	defer cancel()
	release, err := fence.Acquire(ctx)
	if err != nil {
		t.Fatalf("start fence remained held after observer return: %v", err)
	}
	if err := release(); err != nil {
		t.Fatalf("release start fence: %v", err)
	}
}

func awaitFenceObsSignal(t *testing.T, ch, done <-chan struct{}, what string) bool {
	t.Helper()
	timer := time.NewTimer(fenceObsBound)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-done:
		t.Errorf("supervisor exited before %s", what)
		return false
	case <-timer.C:
		select {
		case <-ch:
			return true
		default:
			t.Errorf("timed out after %v waiting for %s", fenceObsBound, what)
			return false
		}
	}
}

func awaitFenceObsReady(t *testing.T, run *fenceObsRun) int {
	t.Helper()
	timer := time.NewTimer(fenceObsBound)
	defer timer.Stop()
	select {
	case port := <-run.ready:
		return port
	case <-run.done:
		t.Fatalf("supervisor exited before readiness: %v; stderr: %s", run.result, run.stderr.String())
	case <-timer.C:
		select {
		case port := <-run.ready:
			return port
		default:
			t.Fatalf("supervisor did not print readiness within %v; stderr: %s", fenceObsBound, run.stderr.String())
		}
	}
	return 0
}

func awaitFenceObsDone(t *testing.T, run *fenceObsRun) {
	t.Helper()
	timer := time.NewTimer(fenceObsBound)
	defer timer.Stop()
	select {
	case <-run.done:
	case <-timer.C:
		select {
		case <-run.done:
		default:
			t.Fatalf("supervisor did not return within %v; stderr: %s", fenceObsBound, run.stderr.String())
		}
	}
}

func fetchHealthPID(t *testing.T, home string, port int, done <-chan struct{}) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), fenceObsBound)
	defer cancel()
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	target := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) + "/healthz"
	for {
		ownedRefusal(t, home)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := transport.RoundTrip(req)
		if err != nil {
			t.Fatalf("GET /healthz: %v", err)
		}
		var doc struct {
			PID float64 `json:"pid"`
		}
		var decodeErr error
		if resp.StatusCode == http.StatusOK {
			decodeErr = json.UnmarshalRead(resp.Body, &doc)
		} else {
			_, _ = io.Copy(io.Discard, resp.Body)
		}
		_ = resp.Body.Close()
		if decodeErr != nil {
			t.Fatalf("decode /healthz: %v", decodeErr)
		}
		if resp.StatusCode == http.StatusOK {
			if doc.PID <= 0 {
				t.Fatalf("invalid worker PID %v in /healthz", doc.PID)
			}
			return int(doc.PID)
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			ownedRefusal(t, home)
			t.Fatalf("worker /healthz never became ready: last status %d", resp.StatusCode)
		case <-done:
			timer.Stop()
			t.Fatal("supervisor exited before /healthz became ready")
		case <-timer.C:
		}
	}
}

func readFenceObsWorkerRecordPID(t *testing.T, state string) int {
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

func readFenceObsJournal(t *testing.T, state string) []fenceObsJournalRecord {
	t.Helper()
	var records []fenceObsJournalRecord
	for _, raw := range (lifecycle.Files{StateDir: state}).Records() {
		var rec fenceObsJournalRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatalf("decode lifecycle record %q: %v", raw, err)
		}
		records = append(records, rec)
	}
	return records
}

func countWorkerStarted(records []fenceObsJournalRecord) []int {
	var pids []int
	for _, rec := range records {
		if rec.Event == "worker-started" {
			pids = append(pids, rec.Child.PID)
		}
	}
	return pids
}

func TestStartFenceObserverLiveStart(t *testing.T) {
	t.Parallel()
	home, state := newFenceObsDirs(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	launcher := verFirst2TLauncher(t, home, exe)

	beforeEntered := make(chan struct{})
	beforeRelease := make(chan struct{})
	startedEntered := make(chan struct{})
	startedRelease := make(chan struct{})
	var beforeOnce, startedOnce sync.Once
	releaseBefore := sync.OnceFunc(func() { close(beforeRelease) })
	releaseStarted := sync.OnceFunc(func() { close(startedRelease) })

	var mu sync.Mutex
	var observed []fenceObsEvent
	var probeErrs []error

	run := startFenceObsShim(t, home, state, launcher, nil, func(phase serveshim.WorkerStartFencePhase, pid int) {
		held, pErr := probeStartFenceHeld(state)
		mu.Lock()
		observed = append(observed, fenceObsEvent{Phase: phase, PID: pid, FenceHeld: held})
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
	t.Cleanup(func() {
		releaseBefore()
		releaseStarted()
	})

	if !awaitFenceObsSignal(t, beforeEntered, run.done, "WorkerStartFenceBeforeExec") {
		return
	}
	heldDuringBefore, err := probeStartFenceHeld(state)
	if err != nil {
		t.Fatalf("probe fence while BeforeExec held: %v", err)
	}
	if !heldDuringBefore {
		t.Error("start fence was not held (expected EWOULDBLOCK) during WorkerStartFenceBeforeExec")
	}
	if _, err := os.Stat(filepath.Join(state, "shim.pid.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("shim.pid.json stat during BeforeExec = %v; want not-exist", err)
	}
	releaseBefore()

	if !awaitFenceObsSignal(t, startedEntered, run.done, "WorkerStartFenceStarted") {
		return
	}
	heldDuringStarted, err := probeStartFenceHeld(state)
	if err != nil {
		t.Fatalf("probe fence while Started held: %v", err)
	}
	if !heldDuringStarted {
		t.Error("start fence was not held (expected EWOULDBLOCK) during WorkerStartFenceStarted")
	}
	releaseStarted()

	assertStartFenceReleased(t, state)
	port := awaitFenceObsReady(t, run)
	actualPID := fetchHealthPID(t, home, port, run.done)
	if recordPID := readFenceObsWorkerRecordPID(t, state); recordPID != actualPID {
		t.Errorf("shim.pid.json pid = %d; want /healthz pid %d", recordPID, actualPID)
	}

	run.cancel()
	awaitFenceObsDone(t, run)
	if run.result != nil {
		t.Errorf("Run returned %v after cancellation; want nil", run.result)
	}

	mu.Lock()
	got := slices.Clone(observed)
	gotProbeErrs := slices.Clone(probeErrs)
	mu.Unlock()
	if len(gotProbeErrs) != 0 {
		t.Errorf("fence probe errors inside observer: %v", gotProbeErrs)
	}
	want := []fenceObsEvent{
		{Phase: serveshim.WorkerStartFenceBeforeExec, PID: 0, FenceHeld: true},
		{Phase: serveshim.WorkerStartFenceStarted, PID: actualPID, FenceHeld: true},
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("observed start-fence phases (-want +got):\n%s", diff)
	}
	if startedPIDs := countWorkerStarted(readFenceObsJournal(t, state)); !slices.Equal(startedPIDs, []int{actualPID}) {
		t.Errorf("journal worker-started pids = %v; want [%d]", startedPIDs, actualPID)
	}
}

func TestStartFenceObserverMarkerAndNegativePaths(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: regular intentional-stop marker emits only MarkerRefused under fence exclusion": {
			run: func(t *testing.T) {
				home, state := newFenceObsDirs(t)
				exe, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				launcher := verFirst2TLauncher(t, home, exe)
				if err := (lifecycle.Files{StateDir: state}).Stop(); err != nil {
					t.Fatal(err)
				}

				refusedEntered := make(chan struct{})
				refusedRelease := make(chan struct{})
				var refusedOnce sync.Once
				releaseRefused := sync.OnceFunc(func() { close(refusedRelease) })

				decisions := make(chan bool, 4)
				var starts atomic.Int32
				var mu sync.Mutex
				var observed []fenceObsEvent
				var probeErrs []error

				run := startFenceObsShim(t, home, state, launcher, func(ctx context.Context) context.Context {
					return serveshim.WithHooks(ctx, serveshim.Hooks{
						Starting: func() { starts.Add(1) },
						LaunchEnded: func(started bool) {
							select {
							case decisions <- started:
							default:
							}
						},
					})
				}, func(phase serveshim.WorkerStartFencePhase, pid int) {
					held, pErr := probeStartFenceHeld(state)
					mu.Lock()
					observed = append(observed, fenceObsEvent{Phase: phase, PID: pid, FenceHeld: held})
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
				t.Cleanup(releaseRefused)

				if !awaitFenceObsSignal(t, refusedEntered, run.done, "WorkerStartFenceMarkerRefused") {
					return
				}
				heldDuringRefusal, err := probeStartFenceHeld(state)
				if err != nil {
					t.Fatalf("probe fence while MarkerRefused held: %v", err)
				}
				if !heldDuringRefusal {
					t.Error("start fence was not held (expected EWOULDBLOCK) during WorkerStartFenceMarkerRefused")
				}
				releaseRefused()
				assertStartFenceReleased(t, state)

				timer := time.NewTimer(fenceObsBound)
				defer timer.Stop()
				select {
				case started := <-decisions:
					if started {
						t.Error("supervisor started a worker despite intentional-stop marker")
					}
				case <-run.done:
					t.Fatalf("supervisor exited before launch decision: %v", run.result)
				case <-timer.C:
					t.Fatal("timed out waiting for launch decision under stop marker")
				}

				run.cancel()
				awaitFenceObsDone(t, run)
				if run.result != nil {
					t.Errorf("Run returned %v; want nil", run.result)
				}
				if starts.Load() != 0 {
					t.Errorf("Starting hook count = %d; want 0", starts.Load())
				}
				if _, err := os.Stat(filepath.Join(state, "shim.pid.json")); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("shim.pid.json stat = %v; want not-exist", err)
				}
				if pids := countWorkerStarted(readFenceObsJournal(t, state)); len(pids) != 0 {
					t.Errorf("journal worker-started pids = %v; want none", pids)
				}
				mu.Lock()
				got := slices.Clone(observed)
				gotProbeErrs := slices.Clone(probeErrs)
				mu.Unlock()
				if len(gotProbeErrs) != 0 {
					t.Errorf("fence probe errors inside observer: %v", gotProbeErrs)
				}
				want := []fenceObsEvent{{Phase: serveshim.WorkerStartFenceMarkerRefused, PID: 0, FenceHeld: true}}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("observed start-fence phases (-want +got):\n%s", diff)
				}
			},
		},
		"error: stopped without marker does not emit MarkerRefused or Started": {
			run: func(t *testing.T) {
				home, state := newFenceObsDirs(t)
				exe, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				launcher := verFirst2TLauncher(t, home, exe)

				checkEntered := make(chan struct{})
				checkRelease := make(chan struct{})
				inhibited := make(chan struct{})
				decisions := make(chan bool, 4)
				var checkOnce, inhibitOnce sync.Once
				releaseCheck := sync.OnceFunc(func() { close(checkRelease) })

				var mu sync.Mutex
				var observed []fenceObsEvent

				run := startFenceObsShim(t, home, state, launcher, func(ctx context.Context) context.Context {
					return serveshim.WithHooks(ctx, serveshim.Hooks{
						LaunchCheck: func() {
							checkOnce.Do(func() { close(checkEntered) })
							select {
							case <-checkRelease:
							case <-t.Context().Done():
							}
						},
						StopInhibited: func() {
							inhibitOnce.Do(func() { close(inhibited) })
						},
						LaunchEnded: func(started bool) {
							select {
							case decisions <- started:
							default:
							}
						},
					})
				}, func(phase serveshim.WorkerStartFencePhase, pid int) {
					held, _ := probeStartFenceHeld(state)
					mu.Lock()
					observed = append(observed, fenceObsEvent{Phase: phase, PID: pid, FenceHeld: held})
					mu.Unlock()
				})
				t.Cleanup(releaseCheck)

				if !awaitFenceObsSignal(t, checkEntered, run.done, "LaunchCheck under start fence") {
					return
				}
				run.cancel()
				if !awaitFenceObsSignal(t, inhibited, run.done, "StopInhibited") {
					return
				}
				releaseCheck()

				timer := time.NewTimer(fenceObsBound)
				defer timer.Stop()
				select {
				case started := <-decisions:
					if started {
						t.Error("supervisor started a worker despite cancellation")
					}
				case <-run.done:
				case <-timer.C:
					t.Fatal("timed out waiting for LaunchEnded after cancellation")
				}

				awaitFenceObsDone(t, run)
				if run.result != nil {
					t.Errorf("Run returned %v; want nil", run.result)
				}
				if pids := countWorkerStarted(readFenceObsJournal(t, state)); len(pids) != 0 {
					t.Errorf("journal worker-started pids = %v; want none", pids)
				}
				mu.Lock()
				got := slices.Clone(observed)
				mu.Unlock()
				if diff := gocmp.Diff([]fenceObsEvent(nil), got); diff != "" {
					t.Errorf("observed start-fence phases when stopped without marker (-want +got):\n%s", diff)
				}
			},
		},
		"error: directory stop marker does not emit MarkerRefused or Started": {
			run: func(t *testing.T) {
				home, state := newFenceObsDirs(t)
				exe, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				launcher := verFirst2TLauncher(t, home, exe)
				if err := os.Mkdir(filepath.Join(state, "intentionally-stopped.json"), 0o700); err != nil {
					t.Fatal(err)
				}

				var mu sync.Mutex
				var observed []fenceObsEvent
				run := startFenceObsShim(t, home, state, launcher, nil, func(phase serveshim.WorkerStartFencePhase, pid int) {
					held, _ := probeStartFenceHeld(state)
					mu.Lock()
					observed = append(observed, fenceObsEvent{Phase: phase, PID: pid, FenceHeld: held})
					mu.Unlock()
				})
				awaitFenceObsDone(t, run)
				if run.result == nil || !strings.Contains(run.result.Error(), "could not check the stop marker") {
					t.Errorf("Run returned %v; want stop marker inspection error", run.result)
				}
				if pids := countWorkerStarted(readFenceObsJournal(t, state)); len(pids) != 0 {
					t.Errorf("journal worker-started pids = %v; want none", pids)
				}
				mu.Lock()
				got := slices.Clone(observed)
				mu.Unlock()
				if diff := gocmp.Diff([]fenceObsEvent(nil), got); diff != "" {
					t.Errorf("observed start-fence phases for directory marker (-want +got):\n%s", diff)
				}
			},
		},
		"error: symlink stop marker does not emit MarkerRefused or Started": {
			run: func(t *testing.T) {
				home, state := newFenceObsDirs(t)
				exe, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				launcher := verFirst2TLauncher(t, home, exe)
				target := filepath.Join(home, "marker-target")
				if err := os.WriteFile(target, []byte(`{"stoppedAt":"2026-12-01T00:00:00.000Z"}`), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, filepath.Join(state, "intentionally-stopped.json")); err != nil {
					t.Fatal(err)
				}

				var mu sync.Mutex
				var observed []fenceObsEvent
				run := startFenceObsShim(t, home, state, launcher, nil, func(phase serveshim.WorkerStartFencePhase, pid int) {
					held, _ := probeStartFenceHeld(state)
					mu.Lock()
					observed = append(observed, fenceObsEvent{Phase: phase, PID: pid, FenceHeld: held})
					mu.Unlock()
				})
				awaitFenceObsDone(t, run)
				if run.result == nil || !strings.Contains(run.result.Error(), "could not check the stop marker") {
					t.Errorf("Run returned %v; want stop marker inspection error", run.result)
				}
				if pids := countWorkerStarted(readFenceObsJournal(t, state)); len(pids) != 0 {
					t.Errorf("journal worker-started pids = %v; want none", pids)
				}
				mu.Lock()
				got := slices.Clone(observed)
				mu.Unlock()
				if diff := gocmp.Diff([]fenceObsEvent(nil), got); diff != "" {
					t.Errorf("observed start-fence phases for symlink marker (-want +got):\n%s", diff)
				}
			},
		},
		"error: failed exec does not emit MarkerRefused or Started": {
			run: func(t *testing.T) {
				home, state := newFenceObsDirs(t)
				launcher := filepath.Join(t.TempDir(), "failing-worker")
				if err := os.WriteFile(launcher, []byte("#!/bin/sh\n"+verFirstTScriptGuard+"exit 0\n"), 0o700); err != nil {
					t.Fatal(err)
				}

				var mu sync.Mutex
				var observed []fenceObsEvent
				var probeErrs []error
				var removeErr error
				var removeOnce sync.Once

				run := startFenceObsShim(t, home, state, launcher, func(ctx context.Context) context.Context {
					return serveshim.WithHooks(ctx, serveshim.Hooks{
						Starting: func() {
							removeOnce.Do(func() {
								removeErr = os.Remove(launcher)
							})
						},
					})
				}, func(phase serveshim.WorkerStartFencePhase, pid int) {
					held, pErr := probeStartFenceHeld(state)
					mu.Lock()
					observed = append(observed, fenceObsEvent{Phase: phase, PID: pid, FenceHeld: held})
					if pErr != nil {
						probeErrs = append(probeErrs, pErr)
					}
					mu.Unlock()
				})
				awaitFenceObsDone(t, run)
				if removeErr != nil {
					t.Fatalf("remove launcher before exec: %v", removeErr)
				}
				if run.result == nil || !strings.Contains(run.result.Error(), "could not start the shim worker") {
					t.Errorf("Run returned %v; want worker start failure", run.result)
				}
				if pids := countWorkerStarted(readFenceObsJournal(t, state)); len(pids) != 0 {
					t.Errorf("journal worker-started pids = %v; want none", pids)
				}
				mu.Lock()
				got := slices.Clone(observed)
				gotProbeErrs := slices.Clone(probeErrs)
				mu.Unlock()
				if len(gotProbeErrs) != 0 {
					t.Errorf("fence probe errors inside observer: %v", gotProbeErrs)
				}
				want := []fenceObsEvent{{Phase: serveshim.WorkerStartFenceBeforeExec, PID: 0, FenceHeld: true}}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("observed start-fence phases on failed exec (-want +got):\n%s", diff)
				}
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}

func TestStartFenceObserverNilLeavesBehaviorUnchanged(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		seedMarker bool
	}{
		"success: nil observer leaves live start and journal unchanged":     {seedMarker: false},
		"success: nil observer leaves marker refusal and journal unchanged": {seedMarker: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			home, state := newFenceObsDirs(t)
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			launcher := verFirst2TLauncher(t, home, exe)
			if tc.seedMarker {
				if err := (lifecycle.Files{StateDir: state}).Stop(); err != nil {
					t.Fatal(err)
				}
			}

			decisions := make(chan bool, 4)
			var starts atomic.Int32
			run := startFenceObsShim(t, home, state, launcher, func(ctx context.Context) context.Context {
				return serveshim.WithHooks(ctx, serveshim.Hooks{
					Starting: func() { starts.Add(1) },
					LaunchEnded: func(started bool) {
						select {
						case decisions <- started:
						default:
						}
					},
				})
			}, nil)

			var wantPID int
			if tc.seedMarker {
				timer := time.NewTimer(fenceObsBound)
				defer timer.Stop()
				select {
				case started := <-decisions:
					if started {
						t.Error("supervisor started a worker despite intentional-stop marker")
					}
				case <-run.done:
					t.Fatalf("supervisor exited before launch decision: %v", run.result)
				case <-timer.C:
					t.Fatal("timed out waiting for launch decision under stop marker")
				}
			} else {
				port := awaitFenceObsReady(t, run)
				wantPID = fetchHealthPID(t, home, port, run.done)
				if recordPID := readFenceObsWorkerRecordPID(t, state); recordPID != wantPID {
					t.Errorf("shim.pid.json pid = %d; want /healthz pid %d", recordPID, wantPID)
				}
			}

			run.cancel()
			awaitFenceObsDone(t, run)
			if run.result != nil {
				t.Errorf("Run returned %v; want nil", run.result)
			}

			records := readFenceObsJournal(t, state)
			var events []string
			for _, rec := range records {
				events = append(events, rec.Event)
			}
			if tc.seedMarker {
				if starts.Load() != 0 {
					t.Errorf("Starting hook count = %d; want 0", starts.Load())
				}
				if diff := gocmp.Diff([]string{"supervisor-started", "supervisor-exit"}, events); diff != "" {
					t.Errorf("journal events with stop marker and nil observer (-want +got):\n%s", diff)
				}
			} else {
				if starts.Load() != 1 {
					t.Errorf("Starting hook count = %d; want 1", starts.Load())
				}
				if diff := gocmp.Diff([]string{"supervisor-started", "worker-started", "worker-exit", "supervisor-exit"}, events); diff != "" {
					t.Errorf("journal events with live start and nil observer (-want +got):\n%s", diff)
				}
				if pids := countWorkerStarted(records); !slices.Equal(pids, []int{wantPID}) {
					t.Errorf("journal worker-started pids = %v; want [%d]", pids, wantPID)
				}
			}
		})
	}
}
