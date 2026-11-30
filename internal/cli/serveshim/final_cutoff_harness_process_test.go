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
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// Process ownership in the rows that fcTStart builds (TestFinalWaitDeadline, TestFinalWaitRestartKill and
// TestFinalWaitObservationFallback). No code of these rows signals, probes, waits for or reaps a process by its number,
// and no row starts a process itself.
//   - The supervisor: Run in this test process, started by fcTStart with the native fixture's staged image as its
//     configured worker executable and stopped by ending its context. The cleanup that runs first releases every hold
//     of the row, ends Run's context and waits, bounded, for Run's return; whether or not Run returned, it then waits,
//     bounded, for the reap of every worker the supervisor made current (the worker's waited channel, which the
//     supervisor's exit watcher closes once that worker's wait returned) and for the ExitHandled call of every other
//     worker whose exit watcher began. A wait that times out is reported as an unconfirmed reap, never taken for one;
//     the cleanup sends no signal and makes no wait of its own.
//   - The version command: the native fixture's version role on the trial's one version ticket, started, read and
//     reaped by Run's own preparation of its configured launch. fcTStart accepts its connection, admits it bound to the
//     process the kernel names as the peer, and releases and acknowledges its version line, on which the role exits.
//   - A worker: the native fixture's worker role on a worker ticket, started only by the supervisor's spawn with the
//     argument serve-worker, signalled only by the supervisor through the command's handle under its signal gate, and
//     reaped only by the supervisor's exit watcher. Where a row replaces the supervisor's wait with its own function,
//     that function ends by calling the command's own Wait, so the exit watcher stays the only reaper. The row admits
//     a worker the supervisor made current, bound under the supervisor's mutex at the launch's LaunchEnded, with the
//     mode the row names for that launch, after it checked under that mutex that the worker is still current, no stop
//     was claimed and its exit was not seen. A worker admitted to stay after SIGTERM stays only once it handled one:
//     before that, the end of its liveness pipe ends it with status 0. A launch the row does not admit leaves at the
//     end of its liveness pipe,
//     which the supervisor's stop closes, or at the end of its 3 s handshake budget. The image arms its own alarm at its
//     entry and re-times it to 60 s, so a worker ends by itself when every other owner is gone. A held exit watcher
//     keeps an exited worker unreaped until its hold is released, which the cleanup does before it waits for Run.
//   - The macOS identity helper: each identity sample the supervisor takes on macOS runs lsof, which procinfo starts,
//     signals through its process group and alone reaps. The venue guard runs once in the package's TestMain.
//
// Descriptors: a row that needs a worker to see SIGTERM before the end of its liveness takes, before the stop, one
// close-on-exec duplicate of the supervisor's write end of that worker's liveness pipe (holdLiveness), so that the
// supervisor's close of its own end is not the end of the pipe. The row closes it as soon as it read the worker's
// acknowledgement of SIGTERM, and a cleanup registered with it closes it on every other path, before Run is stopped and
// joined. No child inherits it. The row opens no other descriptor of a process.
//
// Files: the row creates its home, stage and state directories with mode 0700, and the control token file in the state
// directory, exclusively, through the state directory it holds. The fixture writes only its stage directory and its
// socket directory under /tmp and removes only what it created. The supervisor writes the state root. Every read of
// the state root goes through the held state directory without following a link, after a type check, at most the
// largest birth encoding plus one byte.

const (
	// fcTExitWait is the supervisor's bound on each wait for a stopping worker's exit, three seconds
	// (lib/commands.js:2544): the deadline is the kill instant plus this bound.
	fcTExitWait = 3 * time.Second
	// fcTSlack is the margin of every elapsed-time ceiling, half an exit wait, as in TestStopFinalWorkerWait: a
	// supervisor that waits once more for a worker by the same bound is at least twice the slack late.
	fcTSlack = fcTExitWait / 2
	// fcTRestartKill is how long a restart's escalation waits after its SIGTERM before it attempts SIGKILL.
	fcTRestartKill = 3 * time.Second
	// fcTWait bounds the wait for one event of the supervisor or the fixture. It decides nothing: a row fails on the
	// event it did not see.
	fcTWait = 15 * time.Second
	// fcTRunBound bounds the cleanup's wait for Run's return once every hold was released and Run's context ended.
	fcTRunBound = 30 * time.Second
	// fcTLead is how long before the deadline a row takes the supervisor's mutex to keep the deadline's own callback
	// from running; it must be reached before the deadline, or the row is inconclusive.
	fcTLead = 250 * time.Millisecond
	// fcTProbeBound bounds one admission probe of the write gate, whose entry takes no lock but the gate's own.
	fcTProbeBound = time.Second
	// fcTVersion is the version the native fixture's image answers.
	fcTVersion = "1.2.4"
	// fcTJournal is the journal's path in the state root, and fcTRecord and fcTMirror the worker's pid record and its
	// decimal mirror.
	fcTJournal = "logs/lifecycle.jsonl"
	fcTRecord  = "shim.pid.json"
	fcTMirror  = "shim.pid"
	// fcTTokenName is the control token file in the state root.
	fcTTokenName = "control-token"
	// fcTPoll is the pause between two looks at a state that has no event of its own.
	fcTPoll = 5 * time.Millisecond
)

// fcTOptions configures one row's supervisor and fixture.
type fcTOptions struct {
	// modes are the behaviors after the first handled TERM of the launches the row admits, in launch order; a launch
	// beyond them is not admitted. tickets is the number of worker tickets, at least len(modes).
	modes   []gatewaytest.NativeWorkerMode
	tickets int
	// drain is CODEX_GATEWAY_DRAIN_TIMEOUT_MS, unset when empty.
	drain string
	// ready runs in SupervisorReady after the harness took the supervisor, before Run starts any task.
	ready func(s *shim)
	// Each hold, when set, holds the first call of its hook until the row releases it or the cleanup begins.
	holdStarting, holdExitAwaiting, holdExitObserved, holdServeEnded, holdExitHandled bool
}

// fcTHold holds the first call of a hook until it is released or the row's cleanup begins; every later call passes.
type fcTHold struct {
	entered chan struct{}
	gate    chan struct{}
	once    sync.Once
	release func()

	mu  sync.Mutex
	pid int
	at  time.Time
}

func fcTNewHold() *fcTHold {
	h := &fcTHold{entered: make(chan struct{}), gate: make(chan struct{})}
	h.release = sync.OnceFunc(func() { close(h.gate) })
	return h
}

// pass holds the first call, recording its pid and the time it entered before it waits; later calls return at once.
func (h *fcTHold) pass(pid int, unhold <-chan struct{}) {
	first := false
	h.once.Do(func() { first = true })
	if !first {
		return
	}
	at := time.Now()
	h.mu.Lock()
	h.pid, h.at = pid, at
	h.mu.Unlock()
	close(h.entered)
	select {
	case <-h.gate:
	case <-unhold:
	}
}

// entry returns the held call's pid and the time it entered; entered must be closed.
func (h *fcTHold) entry() (int, time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.pid, h.at
}

// fcTCall is one hook call that names a worker, with the time taken in the call.
type fcTCall struct {
	pid int
	at  time.Time
}

// fcTEvent is one event of an admitted worker's control stream and when the row read it.
type fcTEvent struct {
	kind gatewaytest.NativeWorkerEventKind
	at   time.Time
}

// fcTWorker is one admitted launch: the supervisor's workerProc, the identity bound before ADMIT and the control
// connection. events and ended, the time the stream ended, are guarded by the run's mu.
type fcTWorker struct {
	w      *workerProc
	id     gatewaytest.NativeWorkerID
	peer   *gatewaytest.NativePeer
	events []fcTEvent
	ended  time.Time
}

// fcTRun is one row's supervisor, its fixture trial and what the row observed.
type fcTRun struct {
	t      *testing.T
	o      fcTOptions
	trial  *gatewaytest.NativeTrial
	path   string
	token  string
	reader *birthRecordTRow

	s      *shim
	ready  chan struct{}
	done   chan struct{}
	result error
	doneAt time.Time
	cancel context.CancelFunc

	starting, exitAwaiting, exitObserved, serveEnded, exitHandled *fcTHold

	unhold      chan struct{}
	unholdOnce  sync.Once
	stopClaimed chan struct{}
	stopOnce    sync.Once
	peerCtx     context.Context
	endPeers    context.CancelFunc
	tasks       sync.WaitGroup
	launches    chan *workerProc

	mu   sync.Mutex
	wake chan struct{}
	// failures are the fixture failures in the order seen; reported is how many were already reported.
	failures    []error
	reported    int
	launched    []*workerProc
	workers     []*fcTWorker
	peers       []*gatewaytest.NativePeer
	awaiting    []int
	escalations []fcTCall
	handled     []fcTCall
	published   []int
	stopAt      time.Time
}

// fcTStart stages the native fixture's image with one version ticket and o.tickets worker tickets, writes the run's
// control token, and runs Run on the staged image in this process under the harness's hooks. It admits the version
// command of Run's own preparation before it returns. Its cleanups release every hold, end Run's context, wait for
// Run's return and the reap of every worker, end the admissions and the readers, close the control connections and the
// trial, in that order.
func fcTStart(t *testing.T, o fcTOptions) *fcTRun {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stage, state := filepath.Join(home, "stage"), filepath.Join(home, "state")
	for _, dir := range []string{stage, state, filepath.Join(state, "logs")} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	trial, err := gatewaytest.PrepareNativeWorker(gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}), stage, 1, max(o.tickets, len(o.modes)))
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeWorker: %v", err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("fixture error: close the native fixture trial: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath: %v", err)
	}
	root, err := os.OpenRoot(state)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	r := &fcTRun{
		t: t, o: o, trial: trial, path: path, token: restartDrainTToken(t), reader: &birthRecordTRow{t: t, root: root},
		ready: make(chan struct{}), done: make(chan struct{}),
		starting: fcTNewHold(), exitAwaiting: fcTNewHold(), exitObserved: fcTNewHold(), serveEnded: fcTNewHold(), exitHandled: fcTNewHold(),
		unhold: make(chan struct{}), stopClaimed: make(chan struct{}), launches: make(chan *workerProc, len(o.modes)), wake: make(chan struct{}),
	}
	r.writeToken(root)

	values := map[string]string{"MODEL_GATEWAY_STATE_DIR": state}
	if o.drain != "" {
		values["CODEX_GATEWAY_DRAIN_TIMEOUT_MS"] = o.drain
	}
	fixture := gatewaytest.NewEnv(home, nil, nil, values)
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	r.peerCtx, r.endPeers = context.WithCancel(context.WithoutCancel(t.Context()))
	t.Cleanup(r.endTasks)
	ctx, cancel := context.WithCancel(t.Context())
	r.cancel = cancel
	// Registered last, so that it runs first.
	t.Cleanup(r.halt)
	r.tasks.Go(r.admit)
	go func() {
		defer close(r.done)
		r.result = Run(WithHooks(ctx, r.hooks()), Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: path,
			Version: fcTVersion, Stdout: io.Discard, Stderr: io.Discard,
		})
		r.doneAt = time.Now()
	}()
	select {
	case <-r.ready:
	case <-r.done:
		t.Fatal("inconclusive: Run returned before it exposed its supervisor through SupervisorReady")
	case <-time.After(fcTWait):
		t.Fatal("inconclusive: the supervisor exposed through SupervisorReady within the row's wait was not established")
	}

	// Run's preparation runs the configured executable's version command, the fixture's version role, whose answer the
	// row releases; the first worker launch comes only after it.
	vctx, vcancel := context.WithTimeout(t.Context(), fcTWait)
	defer vcancel()
	peer, err := trial.AcceptLaunch(vctx, gatewaytest.NativeVersion, 0)
	if err != nil {
		t.Fatalf("fixture error: the version command of Run's preparation did not connect on its ticket: %v", err)
	}
	r.note(func() { r.peers = append(r.peers, peer) })
	// Admit takes no context: its write is bounded by the peer's own finite absolute deadline.
	if err := peer.Admit(peer.PID()); err != nil {
		t.Fatalf("fixture error: admit the version command: %v", err)
	}
	if err := peer.ReadAnnounce(vctx); err != nil {
		t.Fatalf("fixture error: the version command's announcement: %v", err)
	}
	if err := peer.RequestVersion(vctx); err != nil {
		t.Fatalf("fixture error: release the version command's line: %v", err)
	}
	if err := peer.Acknowledge(vctx); err != nil {
		t.Fatalf("fixture error: acknowledge the version command's line: %v", err)
	}
	return r
}

// writeToken creates the control token file exclusively in the state directory, so that the token the supervisor
// loads is the run token the row admits its workers with.
func (r *fcTRun) writeToken(root *os.Root) {
	r.t.Helper()
	f, err := root.OpenFile(fcTTokenName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		r.t.Fatalf("fixture error: create %s: %v", fcTTokenName, err)
	}
	_, err = f.Write([]byte(r.token + "\n"))
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		r.t.Fatalf("fixture error: write %s: %v", fcTTokenName, err)
	}
}

// hooks returns the supervisor's hooks: they take the supervisor, bind and admit each launch the row admits, record
// the calls the rows judge and hold the first call of each hook the row asked to hold.
func (r *fcTRun) hooks() Hooks {
	return Hooks{
		SupervisorReady: func(s *shim) {
			r.s = s
			if r.o.ready != nil {
				r.o.ready(s)
			}
			close(r.ready)
		},
		Starting: func() {
			if r.o.holdStarting {
				r.starting.pass(0, r.unhold)
			}
		},
		LaunchEnded: func(started bool) {
			if !started {
				return
			}
			// The launch's worker is the workerProc the launch just made current, read under the supervisor's mutex; a
			// launch handed to a stop that was claimed first never becomes current and is not bound.
			r.s.mu.Lock()
			w := r.s.current
			r.s.mu.Unlock()
			if w == nil {
				return
			}
			admit := false
			r.note(func() {
				r.launched = append(r.launched, w)
				admit = len(r.launched) <= len(r.o.modes)
			})
			if admit {
				r.launches <- w
			}
		},
		Published: func(pid int) { r.note(func() { r.published = append(r.published, pid) }) },
		ExitAwaiting: func(pid int) {
			r.note(func() { r.awaiting = append(r.awaiting, pid) })
			if r.o.holdExitAwaiting {
				r.exitAwaiting.pass(pid, r.unhold)
			}
		},
		ExitObserved: func(pid int) {
			if r.o.holdExitObserved {
				r.exitObserved.pass(pid, r.unhold)
			}
		},
		Escalating: func(pid int) {
			at := time.Now()
			r.note(func() { r.escalations = append(r.escalations, fcTCall{pid: pid, at: at}) })
		},
		ServeEnded: func(error) {
			if r.o.holdServeEnded {
				r.serveEnded.pass(0, r.unhold)
			}
		},
		ExitHandled: func(pid int) {
			at := time.Now()
			r.note(func() { r.handled = append(r.handled, fcTCall{pid: pid, at: at}) })
			if r.o.holdExitHandled {
				r.exitHandled.pass(pid, r.unhold)
			}
		},
		StopInhibited: func() {
			at := time.Now()
			r.note(func() { r.stopAt = at })
			r.stopOnce.Do(func() { close(r.stopClaimed) })
		},
		// The report deadline decides nothing before the stop: a row whose worker is held before it becomes eligible
		// would otherwise get the report timeout's failure.
		ReportExpiring: func() {
			select {
			case <-r.stopClaimed:
			case <-r.unhold:
			}
		},
	}
}

// note records one observation under mu and wakes every waiter.
func (r *fcTRun) note(change func()) {
	r.mu.Lock()
	change()
	close(r.wake)
	r.wake = make(chan struct{})
	r.mu.Unlock()
}

// await waits until cond, called with mu held, holds or bound passed, and reports whether it held. At the end of the
// bound cond is checked once more, so a result that is ready is used.
func (r *fcTRun) await(bound time.Duration, cond func() bool) bool {
	timer := time.NewTimer(max(bound, 0))
	defer timer.Stop()
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		if cond() {
			return true
		}
		wake := r.wake
		r.mu.Unlock()
		select {
		case <-wake:
			r.mu.Lock()
		case <-timer.C:
			r.mu.Lock()
			return cond()
		}
	}
}

// fixtureFail retains a fixture failure and wakes every waiter; the failures not reported by a row are reported once
// the row's tasks joined.
func (r *fcTRun) fixtureFail(err error) {
	r.note(func() { r.failures = append(r.failures, err) })
}

// admit admits each launch LaunchEnded hands over, as many as the row names modes for, in launch order, with the worker
// ticket of that order, and starts a reader of its events. A failed admission is retained and ends the admissions.
func (r *fcTRun) admit() {
	for i := range len(r.o.modes) {
		var w *workerProc
		select {
		case w = <-r.launches:
		case <-r.peerCtx.Done():
			return
		}
		ctx, cancel := context.WithTimeout(r.peerCtx, fcTWait)
		wk, err := r.admitOne(ctx, i, w)
		cancel()
		if err != nil {
			r.fixtureFail(err)
			return
		}
		r.note(func() { r.workers = append(r.workers, wk) })
		r.tasks.Go(func() { r.read(wk) })
	}
}

// admitOne binds launch i's workerProc: after the accept it compares the peer's kernel pid with the launched worker's,
// rechecks under the supervisor's mutex immediately before ADMIT that the worker is still current, no stop was claimed
// and its exit was not seen, admits it with the row's mode for it and reads its READY event.
func (r *fcTRun) admitOne(ctx context.Context, i int, w *workerProc) (*fcTWorker, error) {
	if got := w.launch.Image().Path; got != r.path {
		return nil, errors.New("fixture error: admission: a worker launch runs another file than the staged image")
	}
	peer, err := r.trial.AcceptLaunch(ctx, gatewaytest.NativeWorker, i)
	if err != nil {
		return nil, restartDrainTAdmissionError("accept and authenticate", err)
	}
	r.note(func() { r.peers = append(r.peers, peer) })
	if peer.PID() != w.pid {
		return nil, errors.New("fixture error: admission: the accepted peer is not the launched worker")
	}
	id := gatewaytest.NativeWorkerID{Generation: w.generation, PID: w.pid, Port: w.res.Port()}
	r.s.mu.Lock()
	current, stopped, exited := r.s.current == w, r.s.stopped, w.exitSeen
	r.s.mu.Unlock()
	if !current || stopped || exited {
		return nil, errors.New("fixture error: admission: before ADMIT the worker launch is no longer current, a stop was claimed or its exit was seen")
	}
	if err := peer.AdmitWorker(ctx, id, r.o.modes[i], r.token); err != nil {
		return nil, restartDrainTAdmissionError("admit", err)
	}
	ev, err := peer.ReadWorkerEvent(ctx)
	if err != nil {
		return nil, restartDrainTAdmissionError("ready", err)
	}
	if want := (gatewaytest.NativeWorkerEvent{Kind: gatewaytest.NativeWorkerReady, Generation: id.Generation, PID: id.PID, Sequence: 1}); ev != want {
		return nil, errors.New("fixture error: admission: ready: the first event is not the worker's READY")
	}
	return &fcTWorker{w: w, id: id, peer: peer}, nil
}

// read reads wk's events until its stream ends and records when it ended; it is the connection's only reader.
func (r *fcTRun) read(wk *fcTWorker) {
	for {
		ev, err := wk.peer.ReadWorkerEvent(r.peerCtx)
		at := time.Now()
		if err != nil {
			r.note(func() { wk.ended = at })
			return
		}
		r.note(func() { wk.events = append(wk.events, fcTEvent{kind: ev.Kind, at: at}) })
	}
}

// halt releases every hold, ends Run's context and waits for Run's return, and then for the reap of every worker the
// supervisor made current and the ExitHandled call of every other worker whose exit watcher began. It is the row's
// first cleanup.
func (r *fcTRun) halt() {
	r.unholdOnce.Do(func() { close(r.unhold) })
	r.cancel()
	if !fcTAwaitClosed(r.done, fcTRunBound) {
		// The reap of each worker is still confirmed below, within its own bound.
		r.t.Errorf("infrastructure: Run did not return within %v after every hold was released and its context ended", fcTRunBound)
	}
	r.mu.Lock()
	launched, awaiting := slices.Clone(r.launched), slices.Clone(r.awaiting)
	r.mu.Unlock()
	for _, w := range launched {
		if !fcTAwaitClosed(w.waited, fcTWait) {
			r.t.Errorf("infrastructure: the supervisor's reap of worker %d did not return within %v after Run's bounded join; its reap is unconfirmed", w.pid, fcTWait)
		}
	}
	for _, pid := range awaiting {
		if slices.ContainsFunc(launched, func(w *workerProc) bool { return w.pid == pid }) {
			continue
		}
		if !r.await(fcTWait, func() bool { return slices.ContainsFunc(r.handled, func(c fcTCall) bool { return c.pid == pid }) }) {
			r.t.Errorf("infrastructure: the exit watcher of worker %d, which never became current, made no ExitHandled call within %v after Run's bounded join; its reap is unconfirmed", pid, fcTWait)
		}
	}
}

// endTasks ends the admissions and the readers, closes every control connection, joins them within a bound and then
// reports every retained fixture failure a row has not reported yet.
func (r *fcTRun) endTasks() {
	r.endPeers()
	r.mu.Lock()
	peers := slices.Clone(r.peers)
	r.mu.Unlock()
	for _, p := range peers {
		_ = p.Close()
	}
	restartDrainTJoin(r.t, &r.tasks, fcTWait, "the row's admissions and readers did not end after their context ended")
	r.mu.Lock()
	failures := slices.Clone(r.failures[r.reported:])
	r.reported = len(r.failures)
	r.mu.Unlock()
	for _, failure := range failures {
		r.t.Error(failure)
	}
}

// fcTAwaitClosed waits up to bound for ch to be closed and reports whether it was; at the end of the bound a channel
// that is closed by then is still taken.
func fcTAwaitClosed(ch <-chan struct{}, bound time.Duration) bool {
	timer := time.NewTimer(max(bound, 0))
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
}

// awaitHold waits for the hold h to be entered and returns the held call's pid and the time it entered; a hold not
// entered within bound fails the row as inconclusive.
func (r *fcTRun) awaitHold(h *fcTHold, bound time.Duration, what string) (int, time.Time) {
	r.t.Helper()
	if !fcTAwaitClosed(h.entered, bound) {
		r.t.Fatalf("inconclusive: %s within %v was not established", what, bound)
	}
	return h.entry()
}

// worker returns the n-th admitted launch, waiting for its admission; a fixture failure or a missing admission fails
// the row.
func (r *fcTRun) worker(n int) *fcTWorker {
	r.t.Helper()
	var wk *fcTWorker
	var failure error
	r.await(fcTWait, func() bool {
		if len(r.workers) >= n {
			wk = r.workers[n-1]
		}
		if wk == nil && r.reported < len(r.failures) {
			failure, r.reported = r.failures[r.reported], r.reported+1
		}
		return wk != nil || failure != nil
	})
	switch {
	case failure != nil:
		r.t.Fatal(failure)
	case wk == nil:
		r.t.Fatalf("inconclusive: worker launch %d admitted and ready within %v was not established", n, fcTWait)
	}
	return wk
}

// awaitPublished waits until the Published hook reported wk's worker: its eligible pid record was written. It does not
// witness eligibility, which follows the hook.
func (r *fcTRun) awaitPublished(wk *fcTWorker) {
	r.t.Helper()
	if !r.await(fcTWait, func() bool { return slices.Contains(r.published, wk.id.PID) }) {
		r.t.Fatalf("inconclusive: the eligible pid record of worker %d within %v was not established", wk.id.PID, fcTWait)
	}
}

// awaitEligible waits until wk's workerProc is the supervisor's eligible worker, read under the supervisor's mutex: its
// generation was published for relay, after its eligible pid record was written.
func (r *fcTRun) awaitEligible(wk *fcTWorker) {
	r.t.Helper()
	deadline := time.Now().Add(fcTWait)
	for {
		r.s.mu.Lock()
		eligible := r.s.eligible == wk.w
		r.s.mu.Unlock()
		if eligible {
			return
		}
		if !time.Now().Before(deadline) {
			r.t.Fatalf("inconclusive: the eligibility of worker %d within %v was not established", wk.id.PID, fcTWait)
		}
		time.Sleep(fcTPoll)
	}
}

// awaitEvent waits until wk's stream carried kind and returns when the row read it.
func (r *fcTRun) awaitEvent(wk *fcTWorker, kind gatewaytest.NativeWorkerEventKind, bound time.Duration, what string) time.Time {
	r.t.Helper()
	var at time.Time
	if !r.await(bound, func() bool {
		for _, e := range wk.events {
			if e.kind == kind {
				at = e.at
				return true
			}
		}
		return false
	}) {
		r.t.Fatalf("inconclusive: %s within %v was not established", what, bound)
	}
	return at
}

// killOrigin waits for the second Escalating call for pid, the one that precedes the SIGKILL attempt of a stop whose
// worker did not exit, and returns its time and the first one's. The hook runs before the signal, so the kill instant,
// and with it the deadline, lie after it.
func (r *fcTRun) killOrigin(pid int, bound time.Duration) (term, kill time.Time) {
	r.t.Helper()
	var times []time.Time
	var others []int
	r.await(bound, func() bool {
		times, others = nil, nil
		for _, c := range r.escalations {
			if c.pid == pid {
				times = append(times, c.at)
			} else {
				others = append(others, c.pid)
			}
		}
		return len(times) >= 2 || len(others) > 0
	})
	switch {
	case len(others) > 0:
		r.t.Fatalf("inconclusive: Escalating calls for pids %v, which are not the worker %d", others, pid)
	case len(times) < 2:
		r.t.Fatalf("inconclusive: the stop made %d escalations against worker %d within %v; the SIGKILL attempt's origin is unknown", len(times), pid, bound)
	}
	return times[0], times[1]
}

// handledOf reports whether the exit watcher of pid made its ExitHandled call, and when.
func (r *fcTRun) handledOf(pid int) (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.handled {
		if c.pid == pid {
			return c.at, true
		}
	}
	return time.Time{}, false
}

// awaitHandled waits for the ExitHandled call of pid and fails the row as inconclusive without it.
func (r *fcTRun) awaitHandled(pid int, what string) time.Time {
	r.t.Helper()
	var at time.Time
	if !r.await(fcTWait, func() bool {
		for _, c := range r.handled {
			if c.pid == pid {
				at = c.at
				return true
			}
		}
		return false
	}) {
		r.t.Fatalf("inconclusive: %s (the ExitHandled call of worker %d) within %v was not established", what, pid, fcTWait)
	}
	return at
}

// deadlineOf returns w's deadline, read under the supervisor's mutex.
func (r *fcTRun) deadlineOf(w *workerProc) time.Time {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	return w.deadline
}

// awaitDeadline waits until w's deadline is stored and returns it; it reports false when none was stored within bound.
func (r *fcTRun) awaitDeadline(w *workerProc, bound time.Duration) (time.Time, bool) {
	until := time.Now().Add(bound)
	for {
		if d := r.deadlineOf(w); !d.IsZero() {
			return d, true
		}
		if !time.Now().Before(until) {
			return time.Time{}, false
		}
		time.Sleep(fcTPoll)
	}
}

// fcTProbe asks s's write gate for one admission, writes nothing, and leaves at once when admitted. The entry runs on a
// goroutine of its own: returned is false when it did not return within fcTProbeBound, and the goroutine then still
// leaves an admission it gets later.
func fcTProbe(s *shim) (admitted, returned bool) {
	admitted, returned, _ = fcTProbeAt(s)
	return admitted, returned
}

// fcTProbeAt is fcTProbe that also returns the instant at which the gate's entry returned its result, read in the
// probing goroutine immediately after the call returned; it is zero when the entry did not return in time.
func fcTProbeAt(s *shim) (admitted, returned bool, answered time.Time) {
	type answer struct {
		ok bool
		at time.Time
	}
	result := make(chan answer, 1)
	go func() {
		leave, ok := s.beginTaskWrite()
		at := time.Now()
		if ok && leave != nil {
			leave()
		}
		result <- answer{ok: ok, at: at}
	}()
	timer := time.NewTimer(fcTProbeBound)
	defer timer.Stop()
	select {
	case a := <-result:
		return a.ok, true, a.at
	case <-timer.C:
		select {
		case a := <-result:
			return a.ok, true, a.at
		default:
			return false, false, time.Time{}
		}
	}
}

// fcTTimedProbe is fcTProbe with the instant at which the probe began, read before the gate's entry is called, and the
// instant at which the entry returned its result, read in the probing goroutine; the decision lies between the two.
// ended is zero when the entry did not return in time.
func fcTTimedProbe(s *shim) (admitted, returned bool, began, ended time.Time) {
	began = time.Now()
	admitted, returned, ended = fcTProbeAt(s)
	return admitted, returned, began, ended
}

// fcTTryLock takes mu by repeated non-blocking attempts until it holds it or the clock reaches until, and returns when
// it took it; it never waits for mu itself. An acquisition at or after until is undone and reported as a failure.
func fcTTryLock(mu *sync.Mutex, until time.Time) (time.Time, bool) {
	for {
		if mu.TryLock() {
			at := time.Now()
			if !at.Before(until) {
				mu.Unlock()
				return time.Time{}, false
			}
			return at, true
		}
		if !time.Now().Before(until) {
			return time.Time{}, false
		}
		time.Sleep(time.Millisecond)
	}
}

// probe is fcTProbe on the row's supervisor; an entry that does not return fails the row.
func (r *fcTRun) probe(when string) bool {
	r.t.Helper()
	admitted, returned := fcTProbe(r.s)
	if !returned {
		r.t.Fatalf("observed: the write gate's entry did not return within %v %s; it waits for something other than the gate's own lock", fcTProbeBound, when)
	}
	return admitted
}

// fcTJournalRecord is a journal record as far as the rows judge it.
type fcTJournalRecord struct {
	Event    string        `json:"event"`
	Child    *fcTChildPart `json:"child,omitzero"`
	ExitCode *int          `json:"exitCode,omitzero"`
	Signal   string        `json:"signal,omitzero"`
}

// fcTChildPart is a record's child.
type fcTChildPart struct {
	PID int `json:"pid"`
}

// fcTState is what the row saw of the supervisor's files: the journal's lines, the worker's pid record and its mirror,
// each absent or with its bytes, and the birth directory.
type fcTState struct {
	Journal      []string
	Record       string
	RecordAbsent bool
	Mirror       string
	MirrorAbsent bool
	Births       fwbTBirths
}

// snapshot reads the journal, the worker's pid record, its mirror and the birth directory through the held state
// directory. The journal must consist of complete lines.
func (r *fcTRun) snapshot() fcTState {
	r.t.Helper()
	var st fcTState
	if data, ok := r.reader.read(fcTJournal); ok && len(data) > 0 {
		body, complete := bytes.CutSuffix(data, []byte("\n"))
		if !complete {
			r.t.Fatalf("the journal ends in a partial line: %q", data)
		}
		st.Journal = strings.Split(string(body), "\n")
	}
	data, ok := r.reader.read(fcTRecord)
	st.Record, st.RecordAbsent = string(data), !ok
	data, ok = r.reader.read(fcTMirror)
	st.Mirror, st.MirrorAbsent = string(data), !ok
	st.Births = fwbTSnapshot(r.reader)
	return st
}

// records parses the journal lines of st.
func (r *fcTRun) records(st fcTState) []fcTJournalRecord {
	r.t.Helper()
	out := make([]fcTJournalRecord, 0, len(st.Journal))
	for _, line := range st.Journal {
		var rec fcTJournalRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			r.t.Fatalf("the journal line %q does not parse: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

// fcTEvents returns the stop sequence of recs: every worker start and exit, written with its child's pid, and the
// supervisor's exit.
func fcTEvents(recs []fcTJournalRecord) []string {
	var out []string
	for _, rec := range recs {
		switch rec.Event {
		case "worker-started", "worker-exit":
			pid := 0
			if rec.Child != nil {
				pid = rec.Child.PID
			}
			out = append(out, rec.Event+" "+strconv.Itoa(pid))
		case "supervisor-exit":
			out = append(out, rec.Event)
		}
	}
	return out
}

// holdLiveness takes a close-on-exec duplicate of the supervisor's write end of wk's liveness pipe and returns its
// release, which closes it once; a cleanup closes it on every path. It must be called before the stop closes that end.
func (r *fcTRun) holdLiveness(wk *fcTWorker) (release func()) {
	r.t.Helper()
	raw, err := wk.w.live.SyscallConn()
	if err != nil {
		r.t.Fatalf("fixture error: the liveness write end of worker %d: %v", wk.id.PID, err)
	}
	dup, dupErr := -1, error(nil)
	if err := raw.Control(func(fd uintptr) { dup, dupErr = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 0) }); err != nil || dupErr != nil {
		r.t.Fatalf("fixture error: duplicate the liveness write end of worker %d: %v", wk.id.PID, errors.Join(err, dupErr))
	}
	f := os.NewFile(uintptr(dup), "liveness-duplicate")
	release = sync.OnceFunc(func() { _ = f.Close() })
	r.t.Cleanup(release)
	return release
}

// endLivenessOnTERM waits for wk's acknowledgement of its first handled SIGTERM, which ends its watch of its liveness,
// then releases the row's duplicate of its liveness write end and returns when the row read the acknowledgement.
func (r *fcTRun) endLivenessOnTERM(wk *fcTWorker, release func(), bound time.Duration) time.Time {
	r.t.Helper()
	defer release()
	return r.awaitEvent(wk, gatewaytest.NativeWorkerTERM, bound, "the worker's acknowledgement of the stop's SIGTERM")
}

// fcTIdentity is a worker's evidence in the state root, taken before the stop: its pid record, the record's mirror and
// the birth record named by the worker's pid and the record's start token, each as its exact bytes.
type fcTIdentity struct {
	pid            int
	record, mirror []byte
	birthName      string
	birth          []byte
}

// identity reads wk's pid record, which must name wk's pid and generation and carry a start token, its mirror, which
// is wk's pid in decimal, as the record store writes it, and the birth record named by that pid and start token, which must exist.
func (r *fcTRun) identity(wk *fcTWorker) fcTIdentity {
	r.t.Helper()
	rec := r.reader.record(fcTRecord)
	if rec.PID != wk.id.PID || rec.Generation != wk.id.Generation || rec.StartToken == "" {
		r.t.Fatalf("inconclusive: the worker record is pid %d, generation %s, start token %q; want worker %d, generation %s and a start token", rec.PID, rec.Generation, rec.StartToken, wk.id.PID, wk.id.Generation)
	}
	id := fcTIdentity{pid: wk.id.PID, birthName: birthRecordTDir + "/" + birthRecordTName(wk.id.PID, rec.StartToken)}
	var ok bool
	if id.record, ok = r.reader.read(fcTRecord); !ok {
		r.t.Fatal("inconclusive: the worker record vanished while it was read")
	}
	if id.mirror, ok = r.reader.read(fcTMirror); !ok || string(id.mirror) != strconv.Itoa(wk.id.PID) {
		r.t.Fatalf("inconclusive: the worker record's mirror is %q (present %v); want worker %d", id.mirror, ok, wk.id.PID)
	}
	if id.birth, ok = r.reader.read(id.birthName); !ok {
		r.t.Fatalf("inconclusive: the committed birth record %s of worker %d was not established", id.birthName, wk.id.PID)
	}
	return id
}

// checkIdentity requires id's pid record, mirror and birth record unchanged, byte for byte, when.
func (r *fcTRun) checkIdentity(id fcTIdentity, when string) {
	r.t.Helper()
	for _, f := range []struct {
		name string
		want []byte
	}{{fcTRecord, id.record}, {fcTMirror, id.mirror}, {id.birthName, id.birth}} {
		got, ok := r.reader.read(f.name)
		if !ok || !bytes.Equal(got, f.want) {
			r.t.Errorf("observed %s: %s of worker %d is %q (present %v); want it unchanged, %q", when, f.name, id.pid, got, ok, f.want)
		}
	}
}

// fcTKilled reports whether w's collected status is the end by SIGKILL; the caller reads it after the reap returned.
func fcTKilled(w *workerProc) bool {
	_, sig := restartDrainTStatus(w)
	return sig == syscall.SIGKILL
}
