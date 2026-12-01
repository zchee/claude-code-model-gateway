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

package serveshim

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
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/relay"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

const (
	// reportTimeout is how long a worker has to report its listener (lib/commands.js:2488). The source applies it only
	// without a configured port; here it applies to a configured port too, which a worker must also report before it
	// receives a request.
	reportTimeout = 5 * time.Second
	// maxReport is the longest accepted report line, newline included.
	maxReport = 256
	// exitWait bounds each wait for a stopping worker before it is signalled (lib/commands.js:2532-2546,2568-2571).
	exitWait = 3 * time.Second
	// birthWait bounds the sampling of a fresh child's kernel birth time for its pid record.
	birthWait = time.Second
)

type shim struct {
	lifetime       context.Context
	env            environment
	state          string
	executable     string
	version        string
	stderr         io.Writer
	pid            int
	startedAt      string
	files          lifecycle.Files
	configuredPort int
	fatal          chan error
	// stable is the path of the stable binary under the gateway home, or "" when the gateway home cannot be resolved; a
	// restart candidate is judged against the file found there for that request.
	stable string
	// selfIdentity is the supervisor's own process as the kernel's probe showed it once at startup, or the zero Identity
	// when no sample succeeded. Its image establishes the supervisor's launch identity only when
	// Image.DirectFromExecutable is set; it is also the parent every worker's birth record names, and without it no
	// birth record is written. Run writes it before the first task starts, and nothing writes it again.
	selfIdentity procinfo.Identity

	// workers holds the listener and drain channel the supervisor reserves for each worker generation, and gives the
	// relay its leases. A generation becomes eligible only after its current worker reported the reserved port for its
	// own generation and its pid record was published; a port number alone, configured or not, never makes a worker
	// eligible, and the relay never reaches a worker by its port. It is created on first use.
	workers     *workerlink.Registry
	workersOnce sync.Once

	// prep is the context of every launch's preparation, the reservation and the wait for the start fence; the stop
	// cancels it, so that a contested fence cannot hold a stopping supervisor. A worker's own lifetime is not bound to
	// it. It is created on first use.
	prep       context.Context
	prepCancel context.CancelFunc
	prepOnce   sync.Once

	// publishMu serializes a worker publication's admission check with its write through the record store and with the
	// birth record that write may add, and those writes with the removal of the worker's record and the retirement of
	// its birth record at its exit and with the stop's join of an admitted publication, so that a slow publication of an
	// earlier worker can never land after its replacement's or after its own removal. It is held across those calls of
	// the record store and the birth store, whose lock waits are bounded, and is never taken while mu is held.
	publishMu sync.Mutex

	mu      sync.Mutex
	stopped bool
	current *workerProc
	// launching is set while a launch runs outside mu, so that no second launch begins meanwhile.
	launching bool
	// eligible is the current worker while its generation is published for relay, or nil.
	eligible *workerProc
	// respawn is the timer that starts the crash-scheduled replacement of a worker whose exit was acted on, armed with
	// the pause crash gave for that exit. A replacement released at once, for a worker a restart claimed or a restart
	// accepted while the worker's exit was cleaned up, has no timer.
	respawn *time.Timer
	// crash counts the consecutive quick crashes of every worker this supervisor started and gives the pause before
	// each replacement; guarded by mu.
	crash workerproc.CrashSchedule
	// configured is the launch of the worker executable the supervisor was given once its one preparation succeeded,
	// and the zero Launch until then: a configured launch that is set means the preparation is done. configuring is
	// closed when the preparation under way ends, and is nil while none runs; configureErr is the failure of that
	// preparation, kept for every later need of it. All three are guarded by mu.
	configured   workerproc.Launch
	configuring  chan struct{}
	configureErr error
	// choice is the launch the next worker start runs, and choiceEpoch counts the accepted restarts that replaced it;
	// a start that captured another epoch than the current one was superseded. Both are guarded by mu.
	choice      workerproc.Launch
	choiceEpoch uint64
	reportTimer *time.Timer
	// reportEpoch identifies the installed report timer; a callback carrying another epoch is stale and does nothing.
	reportEpoch uint64
	// timedOut records that the report timeout was decided. It holds until the supervisor stops: no worker becomes
	// eligible after it and no report timer is armed again, so one run reports at most one timeout.
	timedOut     bool
	stderrWrites sync.Mutex
	// tasks are the supervisor's bounded work, which Run joins in full; neither a worker's exit watcher nor the stop's
	// release at its exit deadline is one of them.
	tasks sync.WaitGroup
	// watchers maps each worker whose exit watcher has not returned to the channel the watcher closes when it returns;
	// guarded by mu, and the entry is deleted in the critical section that closes that channel. Run joins a watcher
	// until it returns, its worker's exit deadline or the stop's exit deadline, whichever comes first, and through its
	// whole cleanup when neither deadline exists.
	watchers map[*workerProc]chan struct{}
	// releases counts the stop's release at its exit deadline while it is armed or running; Run disarms it or joins
	// it on its own, after its tasks.
	releases sync.WaitGroup
	// writes is the gate every write of a task, a timer or an exit watcher passes; Run's own writes do not.
	writes writeGate

	// startCmd starts a prepared worker command; nil means (*exec.Cmd).Start. Only the package's tests set it, to hold
	// a launch at a barrier of their own.
	startCmd func(*exec.Cmd) error
	// observeChild, waitWorker and releaseWorker stand in for observeExit, (*exec.Cmd).Wait and (*os.Process).Release
	// in a worker's reap; nil means those. Only the package's tests set them, to decide a reap without a process.
	observeChild  func(pid int) error
	waitWorker    func(*exec.Cmd) error
	releaseWorker func(*os.Process) error
	// observeWorkerStartFence, when non-nil, is notified synchronously under the worker start fence without mu held.
	observeWorkerStartFence func(WorkerStartFencePhase, int)

	// startupGeneration is the generation Run chooses once, before the bind, for the supervisor's record and proofs.
	startupGeneration string
	// guardian is the supervisor's own record as publishSelf committed it, or nil; only Run's goroutine touches it.
	guardian *procinfo.Record
	// shutdown is the winning shutdown decision, set with stopped in one critical section of mu, or nil.
	shutdown *shutdownDecision
	// losses are the failures printed by a task before any decision existed, moved to the decision by its claim; guarded by mu.
	losses []error
	// stopRequests wakes Run once a control stop has won the shutdown decision; it holds at most one wake.
	stopRequests chan struct{}

	// startSeq counts the tickets given to scheduled starts, and pendingStart is the ticket of the newest pending
	// start, zero for none; pendingImmediate reports that the pending start runs without the crash pause. ending is the
	// worker whose exit was observed and whose cleanup has not finished, and launchAction the drain action claimed for
	// a launch in progress. lastRequested is the barrier of the newest request record. All of them are guarded by mu.
	startSeq         uint64
	pendingStart     uint64
	pendingImmediate bool
	ending           *workerProc
	launchAction     *restartAction
	lastRequested    chan struct{}

	// restartSlot, of capacity one, serializes the acceptance of restart requests; it is not guarded by mu.
	restartSlot chan struct{}

	// token is the control token Run loaded and validated once; a restart's drain request carries it, and the token
	// file is never read again for it. It is empty for a supervisor built without Run and never changes.
	token string

	// proxy owns the proxy processes this supervisor starts and the authority to write proxy state, or is nil.
	proxy *proxyOwner
	// proxyMonitor is the proxy recovery monitor of a nonzero proxy port, or nil.
	proxyMonitor *proxyrecovery.Monitor
	// proxyTickCtx, proxyTickCancel and proxyTickDone are the tick caller's context, its cancellation and its
	// completion; proxyTickClaimed reports that the closer of proxyTickDone was elected; guarded by mu.
	proxyTickCtx     context.Context
	proxyTickCancel  context.CancelFunc
	proxyTickDone    chan struct{}
	proxyTickClaimed bool
}

// restartAction is the one accepted drain of a worker generation; a later restart never renews or cancels it.
type restartAction struct {
	// requested is closed once the append of the request record that claimed this action returned; that append holds
	// the write gate's admission the commit took.
	requested chan struct{}
	// deadline is the drain's single timer, armed at most once by the drain transaction.
	deadline *time.Timer
	// expired is set under the shim's mu by the one expiry that claimed it.
	expired bool
	// outcome is made under the shim's mu by the claim that makes this action the owner of its worker's end, and is
	// nil until then. It is closed once that termination's outcome record was appended or attempted, or found not
	// due; the worker's exit record waits for it.
	outcome chan struct{}
}

type workerProc struct {
	cmd        *exec.Cmd
	pid        int
	generation string
	// launch and epoch are the choice and its epoch that the spawn captured together under the shim's mu: the process
	// runs launch, and both of the worker's pid records name its image and version. Neither changes.
	launch workerproc.Launch
	epoch  uint64
	// res is the generation's reservation: its listener, which the worker accepts on, and its drain channel, whose
	// parent end drainConn is.
	res       *workerlink.Reservation
	drainConn net.Conn
	live      *os.File
	report    *os.File
	// started is when the start of the worker's process returned; it is set before the worker is handed to any other
	// goroutine and never changes.
	started time.Time
	// ending is set once the supervisor observed the worker's exit and is about to end its generation. It is set in the
	// same critical section of the shim's mu as exitSeen, so the two agree for a reader that holds mu; ending is also
	// read without it.
	ending atomic.Bool
	// exitSeen is set once the reap of the worker returned, after its Wait or after the release of a child that is no
	// longer this process's own; guarded by the shim's mu.
	exitSeen bool
	// exitedAt is when the worker's Wait returned, zero when no Wait was made; it is published with exitSeen and the
	// close of waited, in the same critical section of the shim's mu, and guarded by it.
	exitedAt time.Time
	// deadline is the worker's exit deadline: its kill instant, read by kill and stored before the SIGKILL is sent or
	// refused, plus exitWait. It is zero until a kill of the worker was attempted, set at most once and guarded by the
	// shim's mu.
	deadline time.Time
	// intentional records that the supervisor, before the worker's exit was seen, took an action of its own that leads
	// to that exit: it validated the worker's drain notice, or it disconnects the worker after a public drain's bound
	// expired or after the worker's drain notice could not be answered; guarded by the shim's mu.
	intentional bool
	// exited is closed once the exit watcher's cleanup is complete: after its writes were made or refused, the worker's
	// ending slot was cleared and its replacement decided, and before the exitHandled hook.
	exited chan struct{}
	// liveOnce closes live once, for the one action that owns the worker's end.
	liveOnce sync.Once
	// drain is the generation's drain state; guarded by the shim's mu.
	drain drainState
	// publicDrain is set once an authenticated public drain claimed this worker; guarded by the shim's mu.
	publicDrain bool
	// startRecorded is closed once the worker's start record was appended or refused by the write gate.
	startRecorded chan struct{}
	// term is the action that ends this worker's liveness and escalates; guarded by the shim's mu.
	term terminator
	// waited is closed as soon as the worker's reap has returned, before the supervisor acts on the exit.
	waited chan struct{}
	// waitReturned is when the worker's Wait returned, read before anything that follows the Wait; it stays zero when
	// no Wait was made. Only the exit watcher writes and reads it.
	waitReturned time.Time
	// terminated is closed once the action that owns this worker's end has finished it.
	terminated chan struct{}
	// sigMu serializes every signal to the worker with the start of its reap, so that no signal is sent once the reap
	// has begun. kill holds it across its decision under the shim's mu and its send; it is taken before that mu and
	// never while that mu is held.
	sigMu sync.Mutex
	// reaping is set by the exit watcher, the worker's only reaper, before it reaps or releases the process handle;
	// guarded by sigMu.
	reaping bool
	// evidenceOnce captures the worker's identity evidence for its pid record once: the spawn captures it while the
	// started child is still pinned, before its exit watcher exists, and every publication reads the same values.
	evidenceOnce sync.Once
	// image, birth, token and evidenceErr are that evidence, immutable once captured. image is the image of the launch
	// the spawn captured, never a fresh lookup of its path.
	image       procinfo.Image
	birth       time.Time
	token       procinfo.StartToken
	evidenceErr error
	// record is the worker's pid record as a publication last committed it, or nil; guarded by the shim's publishMu.
	record *procinfo.Record
	// identity and identityErr are the kernel's sample of the worker's process, taken by the spawn while the child is
	// still pinned and only when the supervisor holds a sample of its own process; they serve the birth record alone,
	// so a failed sample leaves the worker without one and fails no publication. Immutable once the spawn returned.
	identity    procinfo.Identity
	identityErr error
	// birthTried is set by the one publication that may record the worker's birth record, the provisional one whose
	// pid record was committed, so that the birth is recorded or attempted at most once; guarded by the shim's
	// publishMu.
	birthTried bool
	// recordedBirth is the birth record the birth store reported published for this worker, which the worker's exit
	// retires, or nil. It is not birth, the kernel's birth time of the process. Guarded by the shim's publishMu.
	recordedBirth *workerproc.Birth

	// restart is the drain action an accepted restart claimed for this worker generation, or nil, and lastRequested
	// the barrier of the newest request record that concerns this worker; both are guarded by the shim's mu.
	restart       *restartAction
	lastRequested chan struct{}
	// wasEligible is set once the worker's generation was published for relay, and barred once a restart that found
	// it never published claimed its end, which refuses every later eligible publication of it; both are guarded by
	// the shim's mu and never cleared.
	wasEligible bool
	barred      bool
}

// workerEvidence returns w's identity evidence, the image of the launch it runs and the kernel's birth time and start
// token of its process, capturing it on the first call only. No later call inspects the process number again.
func (s *shim) workerEvidence(w *workerProc) (procinfo.Image, time.Time, procinfo.StartToken, error) {
	w.evidenceOnce.Do(func() {
		w.image = w.launch.Image()
		w.birth, w.token, w.evidenceErr = s.birthEvidence(s.lifetime, w.pid)
	})
	return w.image, w.birth, w.token, w.evidenceErr
}

// errNotOwnChild is the result of observeExit when the kernel shows that the pid is no longer this process's child,
// which disproves the supervisor's ownership of the number.
var errNotOwnChild = errors.New("the process is not this supervisor's child")

// reap is w's final reap, made only by its exit watcher, which is the only reaper of the worker. It observes the exit
// without reaping it, then closes the signal gate under sigMu, and only then calls Wait, which returns at once for the
// exited child: a signal either was sent before the gate closed, to a child whose unreaped exit still pins its pid, or
// is never sent. No lock is held across a wait. The time the Wait returned is kept in w.waitReturned before anything
// else is done. A Wait that fails collected no status and reaped nothing, so the process handle is released after it
// and the Wait's error is returned unchanged; an *exec.ExitError is a completed reap of a child that exited
// unsuccessfully, not a failed Wait.
//
// An observation that fails is no proof of exit. When it shows that the pid is no longer this process's child, the
// gate is closed at once, so the number is never signalled, then the process handle is released instead of the Wait,
// which could block on or collect another process, and only then is the loss reported, once, as its own failure,
// which reap returns: a report that blocks cannot delay the release, and the worker's end is not waited for. When the
// exit cannot be observed while the child is still this process's, the failure is reported and the supervisor's
// ordered stop is requested; the child stays unreaped and its gate open until the action that owns the worker's end
// has finished its escalation, and only then is the gate closed and the child reaped.
func (s *shim) reap(w *workerProc) error {
	observe, wait, release := s.observeChild, s.waitWorker, s.releaseWorker
	if observe == nil {
		observe = observeExit
	}
	if wait == nil {
		wait = (*exec.Cmd).Wait
	}
	if release == nil {
		release = (*os.Process).Release
	}
	// The pid is read before any release, which sets the handle's Pid to -1.
	pid := w.cmd.Process.Pid
	switch err := observe(pid); {
	case err == nil:
		w.closeSignals()
	case errors.Is(err, errNotOwnChild):
		// The gate closes first, before the release and the report, so that a termination under way sends nothing
		// more to a number that is no longer this process's child.
		w.closeSignals()
		loss := fmt.Errorf("model-gateway: the shim worker %d is no longer this supervisor's child, so it is neither signalled nor waited for: %w", pid, err)
		if releaseErr := w.releaseProcess(release); releaseErr != nil {
			loss = fmt.Errorf("%w; its process handle could not be released: %w", loss, releaseErr)
		}
		s.observationFailed(loss)
		return loss
	default:
		s.observationFailed(fmt.Errorf("model-gateway: could not observe the exit of the shim worker %d; the supervisor stops and ends it by escalation: %w", pid, err))
		// The stop captures the worker, or a drain already owns its end: either owner escalates to SIGKILL, with each
		// step bounded, and reports the end here. The child stays unreaped and signalable until then.
		<-w.terminated
		w.closeSignals()
	}
	err := wait(w.cmd)
	w.waitReturned = time.Now()
	if _, reaped := errors.AsType[*exec.ExitError](err); err != nil && !reaped {
		_ = w.releaseProcess(release)
	}
	return err
}

// releaseProcess releases w's process handle in place of a reap and detaches it from w's command. Only the exit watcher
// calls it, with w's signal gate already closed, so no signal reads the handle during or after the release. With
// GODEBUG=execwait set, os/exec panics when it collects a started command whose ProcessState is nil, even after the
// handle's release; rather than call Wait on a child that is not this process's, or record a status no Wait collected,
// the handle is detached, which leaves the command looking unstarted to that check. Nothing reads w.cmd.Process after
// the reap: the worker's records use w.pid, and its exit status is read from w.cmd.ProcessState.
func (w *workerProc) releaseProcess(release func(*os.Process) error) error {
	err := release(w.cmd.Process)
	w.cmd.Process = nil
	return err
}

// closeSignals closes w's signal gate under sigMu: no signal is sent to w after it returns.
func (w *workerProc) closeSignals() {
	w.sigMu.Lock()
	w.reaping = true
	w.sigMu.Unlock()
}

// observationFailed reports a failed observation of a worker's exit once and requests the supervisor's ordered stop:
// before the stop it is handed to Run, which stops for it and returns it; once the stop is decided it is kept as a
// loss and printed at once.
func (s *shim) observationFailed(err error) {
	s.mu.Lock()
	if s.stopped {
		s.keepLossLocked(err)
		s.mu.Unlock()
		s.warnFatal(err)
		return
	}
	warn := s.failLocked(err)
	s.mu.Unlock()
	warn()
}

// signal sends sig to the worker under sigMu unless its reap has begun, and returns the delivery's error;
// os.ErrProcessDone when the reap has begun, which sends nothing. A signal that fails is not retried: the bounded wait
// that follows it decides what comes next.
func (w *workerProc) signal(sig os.Signal) error {
	w.sigMu.Lock()
	defer w.sigMu.Unlock()
	if w.reaping {
		return os.ErrProcessDone
	}
	return w.cmd.Process.Signal(sig)
}

// exitKnown reports whether the worker's exit is known: its Wait returned, its exit watcher's cleanup is complete, or
// its reap has begun.
func (w *workerProc) exitKnown() bool {
	select {
	case <-w.waited:
		return true
	case <-w.exited:
		return true
	default:
	}
	w.sigMu.Lock()
	defer w.sigMu.Unlock()
	return w.reaping
}

// drainState is what the supervisor decided about one generation's drain: whether its notice was validated, whether
// it ended, and whether a public drain's recovery bound expired; once set, none of them is cleared. armed identifies
// the bound in timer: a firing timer acts only while armed still has the value it was given.
type drainState struct {
	noticed, ended, expired bool
	armed                   uint64
	timer                   *time.Timer
}

// registry returns the supervisor's worker registry, creating it on first use.
func (s *shim) registry() *workerlink.Registry {
	s.workersOnce.Do(func() {
		var lc net.ListenConfig
		var dialer net.Dialer
		s.workers = workerlink.NewRegistry(lc.Listen, dialer.DialContext)
	})
	return s.workers
}

// preparation returns the launches' preparation context, creating it on first use.
func (s *shim) preparation() context.Context {
	s.prepOnce.Do(func() { s.prep, s.prepCancel = context.WithCancel(s.lifetime) })
	return s.prep
}

// cancelPreparation ends every launch's preparation.
func (s *shim) cancelPreparation() {
	s.preparation()
	s.prepCancel()
}

// relayWorkers is the lease source the relay asks for the current worker generation.
type relayWorkers struct{ s *shim }

// Acquire passes the relay's request to the registry and reports to the relayLookup hook what the registry selected.
// The registry answers a context that already ended without looking at any generation, and a lookup that finds no
// eligible generation with its bare ErrUnavailable or ErrRetired; every other answer, a lease or the failure of the
// connection to a selected generation, follows a selection. A request that ended first is no lookup and is not
// reported. A lease completed after the supervisor's stop is closed unused: once the stop is recorded, no lease is
// handed out.
func (r relayWorkers) Acquire(ctx context.Context, exclude workerlink.Generation) (workerlink.Lease, error) {
	lease, err := r.s.registry().Acquire(ctx, exclude)
	if hook := hooksOf(r.s.lifetime).relayLookup; hook != nil {
		switch {
		case err != nil && err == ctx.Err(): //nolint:errorlint // The registry returns the context's own error, unwrapped, when it looked at nothing.
		case err == workerlink.ErrUnavailable || err == workerlink.ErrRetired: //nolint:errorlint // The registry returns these sentinels bare exactly when no generation was eligible.
			hook(false)
		default:
			hook(true)
		}
	}
	if err == nil && r.s.isStopped() {
		_ = lease.Close()
		return nil, fmt.Errorf("model-gateway: the supervisor is stopping: %w", workerlink.ErrUnavailable)
	}
	return lease, err
}

// retireForDrain decides, before the relay sends a byte of an authenticated public drain on lease, whether lease's
// generation takes that drain. It is one decision under mu, ordered there against the stop, the current worker's exit
// and other drains. A stopping supervisor, a generation that is not the current worker's, and a current worker whose
// exit was seen refuse the drain and change nothing, so no generation took it. Otherwise the drain claims the worker in
// that same critical section: its generation's admission is withdrawn, so that no lease is given for it after the
// claim, and the bound for the worker's announcement is armed unless the worker has already announced its drain. A
// lease of the claimed generation that was dialled before the retirement and reaches this point after the claim is
// accepted as well, with nothing armed again: the worker receives both drains.
func (s *shim) retireForDrain(lease workerlink.Lease) error {
	if hook := hooksOf(s.lifetime).drainClaim; hook != nil {
		hook(lease.PID())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.current
	switch {
	case s.stopped:
		return errors.New("model-gateway: the supervisor is stopping; the drain reached no worker")
	case w == nil || workerlink.Generation(w.generation) != lease.Generation():
		return errors.New("model-gateway: the drain reached a worker generation that is not the current one")
	case w.ending.Load():
		return errors.New("model-gateway: the drain reached a worker whose exit was seen")
	case w.publicDrain:
		return nil
	}
	w.publicDrain = true
	if s.eligible == w {
		s.eligible = nil
	}
	s.armDrainRecoveryLocked(w)
	// Retire takes only the registry's own lock; it is called inside the claim because a lease is selected from the
	// registry, not from s.eligible, so a retirement after the unlock would let a fresh dial follow the claim.
	w.res.Retire()
	return nil
}

// errStopping is the relay's stop signal once the supervisor's stop has won; it is no context error.
var errStopping = errors.New("model-gateway: the supervisor is stopping; no further delivery attempt starts")

// waitAttempt is the relay's pause between two delivery attempts. It returns nil once d has passed, ctx's error when
// the request ends first, and errStopping once the stop notice ends, which the winning stop does before it disconnects
// or waits for anything; a stop ends a pause already under way. When the timer and an ended request or stop are ready
// together, the request's end and then the stop win over the timer.
func (s *shim) waitAttempt(ctx context.Context, d time.Duration) error {
	stop := s.preparation().Done()
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-stop:
		return errStopping
	case <-timer.C:
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-stop:
			return errStopping
		default:
			return nil
		}
	}
}

// journalLost journals a request a worker took and never answered, as the relay reports it, and returns once the
// append was attempted: the relay answers the request only after it. The worker is named only when its pid is known,
// and the error type is the relay's.
func (s *shim) journalLost(l relay.Lost) {
	fields := map[string]any{"component": "supervisor", "pid": s.pid, "startedAt": s.startedAt, "outcome": "response-lost", "errorType": l.ErrorType}
	if l.WorkerPID > 0 {
		fields["child"] = map[string]any{"component": "worker", "pid": l.WorkerPID}
	}
	s.record("worker-request-lost", fields)
}

// drainRecoveryBound is how long a worker whose generation a public drain retired has to announce its drain before
// the supervisor stops it. The drain is sent on the lease right after the retirement and the worker announces it on
// receipt, so the bound only has to cover a delivery that failed after the retirement; it is larger than the relay's
// whole attempt window (81 attempts 50 ms apart) plus the worker's drain exchange budget of five seconds, so that a
// worker whose announcement waits behind either is not stopped.
const drainRecoveryBound = 10 * time.Second

// armDrainRecoveryLocked bounds how long w may stay retired by a public drain without announcing it: should the drain
// never reach it, admission stays withdrawn, the drain is not sent again, and when the bound passes only that worker is
// stopped, as the immediate stop does; its exit then ends its generation. The caller holds mu.
//
// The generation's drain state is decided under mu and never undone: once its notice was validated or it ended, no
// bound is armed; a bound acts only if it is still the one armed and the notice has not been validated, and it claims
// the expiry in the same critical section, so that the notice and the expiry are ordered there. The process stopped
// is the one captured in w, never a replacement. An expiry that stops the worker marks its exit as one the supervisor
// caused, in the same critical section, unless that exit was already seen.
func (s *shim) armDrainRecoveryLocked(w *workerProc) {
	// No bound for a worker that is no longer the current one, whose exit was observed, whose notice was validated,
	// or once the supervisor stops, which also stops an armed bound: no timer outlives Run.
	if s.stopped || s.current != w || w.ending.Load() || w.drain.noticed || w.drain.ended || w.drain.expired || w.drain.timer != nil {
		return
	}
	w.drain.armed++
	armed := w.drain.armed
	w.drain.timer = time.AfterFunc(drainRecoveryBound, func() {
		s.mu.Lock()
		if s.stopped || w.drain.armed != armed || w.drain.noticed || w.drain.ended {
			s.mu.Unlock()
			return
		}
		w.drain.expired = true
		w.drain.timer = nil
		// The expiry ends the worker only as the one owner of its end; an end another action claimed is left to it.
		if !s.claimTerminationLocked(w, terminatorDrain) {
			s.mu.Unlock()
			return
		}
		// The disconnect below causes the worker's exit, unless that exit was already seen.
		if !w.exitSeen {
			w.intentional = true
		}
		s.tasks.Add(1)
		s.mu.Unlock()
		defer s.tasks.Done()
		// The worker's stop is requested first (its liveness ended, then signals, each with a bounded wait for its exit);
		// the line follows, so that a stderr that blocks cannot keep it running.
		s.terminate(w)
		s.logf("model-gateway: the shim worker did not announce the public drain within %v; requested its stop\n", drainRecoveryBound)
	})
}

// endDrainRecovery records a transition of w's drain state under mu and disarms any armed bound: the validation of the
// worker's notice (noticed) or the end of its generation. It reports false when the expiry was claimed first. A
// validated notice marks the worker's exit as one the supervisor caused, unless that exit was already seen.
func (s *shim) endDrainRecovery(w *workerProc, noticed bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if noticed {
		if w.drain.expired {
			return false
		}
		w.drain.noticed = true
		if !w.exitSeen {
			w.intentional = true
		}
	} else {
		w.drain.ended = true
	}
	w.drain.armed++
	if w.drain.timer != nil {
		w.drain.timer.Stop()
		w.drain.timer = nil
	}
	return true
}

// logf writes a warning of a task, a timer or an exit watcher on stderr through the write gate, and writes nothing once
// the gate is closed.
func (s *shim) logf(format string, args ...any) {
	s.writeStderr(fmt.Appendf(nil, format, args...), true)
}

// runLogf writes a warning of Run itself on stderr, outside the write gate.
func (s *shim) runLogf(format string, args ...any) {
	s.writeStderr(fmt.Appendf(nil, format, args...), false)
}

// writeStderr writes b on stderr with one Write call, serialized by stderrWrites and, when gated, admitted under that
// lock by the write gate so a queued caller waits on stderrWrites before taking admission.
func (s *shim) writeStderr(b []byte, gated bool) {
	s.stderrWrites.Lock()
	defer s.stderrWrites.Unlock()
	if gated {
		leave, ok := s.beginTaskWrite()
		if !ok {
			return
		}
		defer leave()
	}
	_, _ = s.stderr.Write(b)
}

// fail hands a fatal error to Run, which holds one. A failure that arrives while another one is pending is not the
// one Run returns, so it is kept once as a loss and printed here as a warning instead of being lost. It is called from
// a task that Run awaits, without mu held; a caller holding mu uses failLocked.
func (s *shim) fail(err error) {
	select {
	case s.fatal <- err:
	default:
		s.mu.Lock()
		s.keepLossLocked(err)
		s.mu.Unlock()
		s.warnFatal(err)
	}
}

// failLocked hands a fatal error to Run while mu is held and the supervisor is not stopped, so the hand-over is decided
// before Run looks at the inbox for the last time. Nothing is written while mu is held: when another failure is
// pending, err is kept once as a loss and the returned function prints it as a warning, which the caller runs after
// releasing mu. Run's final wait covers that write.
func (s *shim) failLocked(err error) (warn func()) {
	select {
	case s.fatal <- err:
		return func() {}
	default:
	}
	s.keepLossLocked(err)
	s.tasks.Add(1)
	return func() {
		defer s.tasks.Done()
		s.warnFatal(err)
	}
}

// warnFatal prints, for a task or an exit watcher, a fatal error that Run does not return as fatalLine forms it,
// through the write gate. The error Run returns is printed by its caller only.
func (s *shim) warnFatal(err error) {
	s.logf("%s", fatalLine(err))
}

// fatalLine is a fatal error that Run does not return as one line with one "model-gateway: " prefix.
func fatalLine(err error) string {
	const prefix = "model-gateway: "
	line := strings.ReplaceAll(strings.TrimRight(causeText(err, prefix), "\n"), "\n", "; ")
	for strings.HasPrefix(line, prefix) {
		line = line[len(prefix):]
	}
	return prefix + line + "\n"
}

// causeText returns err's message with prefix dropped from the start of each wrapped cause's own message, which an
// error that wraps or joins causes would otherwise repeat. A cause is recognised only where its wrapper puts it: at the
// end of a wrapping message, or as one whole line of a joined one. Any other text, including data such as a path that
// contains prefix, is kept as it is.
func causeText(err error, prefix string) string {
	msg := err.Error()
	own := func(cause error) string {
		text := causeText(cause, prefix)
		for strings.HasPrefix(text, prefix) {
			text = text[len(prefix):]
		}
		return text
	}
	switch e := err.(type) { //nolint:errorlint // Each level of the chain is visited in turn; only err's own causes are matched here.
	case interface{ Unwrap() error }:
		if cause := e.Unwrap(); cause != nil {
			if head, ok := strings.CutSuffix(msg, cause.Error()); ok {
				return head + own(cause)
			}
		}
	case interface{ Unwrap() []error }:
		causes := e.Unwrap()
		lines := make([]string, len(causes))
		for i, cause := range causes {
			if cause == nil {
				return msg
			}
			lines[i] = cause.Error()
		}
		if msg == strings.Join(lines, "\n") {
			for i, cause := range causes {
				lines[i] = own(cause)
			}
			return strings.Join(lines, "\n")
		}
	}
	return msg
}

// publishSelf publishes the supervisor's own pid record, with the one startup generation Run validated, before it
// reports ready, and keeps the record in s.guardian exactly when its authoritative JSON was committed, also when an
// error followed the commitment.
//
// It also takes, once, the kernel's sample of the supervisor's own process into s.selfIdentity, before any task starts,
// on Linux and on macOS, whose probes both sample a process; every worker's birth record names it as the parent. Only
// Linux's probe reads the executable through the kernel's own reference to it, so only there can the sample establish
// the launch identity; macOS's image evidence is correlated and never does. A failed sample leaves the identity
// unestablished and every birth record unwritten.
func (s *shim) publishSelf(ctx context.Context, publicPort int) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		if id, err := procinfo.New(s.env.lookup).Identity(ctx, s.pid); err == nil {
			s.selfIdentity = id
		}
	}
	image, err := imageOf(exe)
	if err != nil {
		return err
	}
	birth, token, err := s.birthEvidence(ctx, s.pid)
	if err != nil {
		return err
	}
	storeCtx, cancel := context.WithTimeout(s.preparation(), birthWait)
	defer cancel()
	rec, published, err := s.writeRecord(storeCtx, "guardian", "supervisor", s.pid, strings.Join(os.Args, " "), s.startupGeneration, publicPort, image, s.version, birth, token)
	if published {
		s.guardian = &rec
	}
	return err
}

// retireGuardian removes the supervisor's own record, if publishSelf committed one, while it still is that record. It
// is Run's own cleanup, so its warning is written outside the write gate.
func (s *shim) retireGuardian() {
	if s.guardian == nil {
		return
	}
	if err := s.removeRecord("guardian", *s.guardian); err != nil {
		s.runLogf(removalWarning, "guardian", strings.ReplaceAll(err.Error(), "\n", "; "))
	}
}

// removeRecord removes the record name only while it still equals rec, the authoritative JSON before its mirror, and
// returns the store's error. Its lock wait is bounded by birthWait on a fresh context that no stop has ended.
func (s *shim) removeRecord(name string, rec procinfo.Record) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(s.lifetime), birthWait)
	defer cancel()
	_, err := (ownership.Store{Root: s.state}).RemoveIfContext(ctx, name, rec)
	return err
}

// removalWarning is the warning line of a failed removal of a pid record, given the record's name and the error.
const removalWarning = "model-gateway: could not remove the %s pid record: %s\n"

// singleLineErrorReplacer replaces carriage returns and line feeds in an error message so each warning stays one line.
var singleLineErrorReplacer = strings.NewReplacer("\r\n", "; ", "\r", "; ", "\n", "; ")

// warnRemoval prints a failed removal of the record name as one warning line through the write gate, and nothing for a
// nil err.
func (s *shim) warnRemoval(name string, err error) {
	if err != nil {
		s.logf(removalWarning, name, singleLineErrorReplacer.Replace(err.Error()))
	}
}

// birthEvidence identifies a process for its pid record: the kernel's birth time of pid bracketed by two equal,
// nonempty samples of its start token, so that the birth belongs to the process the token names. A sample that fails
// or tokens that differ are retried within birthWait.
func (s *shim) birthEvidence(ctx context.Context, pid int) (time.Time, procinfo.StartToken, error) {
	probe := procinfo.New(s.env.lookup)
	birthCtx, cancel := context.WithTimeout(ctx, birthWait)
	defer cancel()
	for {
		birth, token, err := bracketedBirth(birthCtx, probe, pid)
		if err == nil {
			return birth, token, nil
		}
		select {
		case <-birthCtx.Done():
			return time.Time{}, "", err
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// workerIdentity samples the kernel's identity of the worker process pid for its birth record, retrying a failed
// sample until one succeeds, birthWait has passed or the stop notice ended. Its caller holds no lock and has not yet
// started the worker's exit watcher, its only reaper, so pid still names the worker.
func (s *shim) workerIdentity(pid int) (procinfo.Identity, error) {
	probe := procinfo.New(s.env.lookup)
	ctx, cancel := context.WithTimeout(s.preparation(), birthWait)
	defer cancel()
	for {
		id, err := probe.Identity(ctx, pid)
		if err == nil {
			return id, nil
		}
		select {
		case <-ctx.Done():
			return procinfo.Identity{}, err
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// recordBirth records w's birth record for the provisional publication that has just committed w's pid record with
// token, at most once for w, and returns the birth store's error. The caller holds publishMu, which the exit's
// retirement of the birth takes too.
//
// No birth record is written, and nothing is reported, without the supervisor's own sample, without a sample of the
// worker taken while it was pinned, when that sample's start token is not token, or when the evidence makes no birth
// record of a worker this supervisor launched as its child. Otherwise the birth store records it once under the stop
// notice bounded by birthWait; it never claims an existing record of the same name. The birth is kept for the exit's
// retirement, and the birthRecorded hook runs, exactly when the store reports the record's name published, also with
// an error after that.
func (s *shim) recordBirth(w *workerProc, token procinfo.StartToken) error {
	if w.birthTried {
		return nil
	}
	w.birthTried = true
	if s.selfIdentity.PID == 0 || w.identityErr != nil || w.identity.PID != w.pid || w.identity.StartToken != token {
		return nil
	}
	b, err := workerproc.NewBirth(w.identity, s.selfIdentity, s.state, w.generation, w.launch)
	if errors.Is(err, workerproc.ErrBirth) {
		return nil
	}
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(s.preparation(), birthWait)
	defer cancel()
	// The birth store's mutation takes its own admission of the write gate, right before the call and left before the
	// birthRecorded hook; a refused one records nothing and reports nothing.
	leave, ok := s.beginTaskWrite()
	if !ok {
		return nil
	}
	published, err := (workerproc.Births{Root: s.state}).Record(ctx, b)
	leave()
	if published {
		w.recordedBirth = &b
		if hook := hooksOf(s.lifetime).birthRecorded; hook != nil {
			hook(w.pid)
		}
	}
	return err
}

// retireBirth removes the birth record b only while it holds exactly b, and returns the birth store's error. Its lock
// wait is bounded by birthWait on a fresh context that no stop has ended.
func (s *shim) retireBirth(b workerproc.Birth) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(s.lifetime), birthWait)
	defer cancel()
	_, err := (workerproc.Births{Root: s.state}).Retire(ctx, b)
	return err
}

// warnLine prints what followed by err's message as one warning line, and nothing for a nil err.
func (s *shim) warnLine(what string, err error) {
	if err != nil {
		s.logf("model-gateway: %s: %s\n", what, singleLineErrorReplacer.Replace(err.Error()))
	}
}

// errTokenChanged is the result of a birth sample whose start tokens before and after it are empty or differ.
var errTokenChanged = errors.New("the process start token was empty or changed while its birth was sampled")

// bracketedBirth samples pid's start token, its birth time and its start token again, in that order, and accepts the
// birth only when both tokens are equal and not empty.
func bracketedBirth(ctx context.Context, probe procinfo.Probe, pid int) (time.Time, procinfo.StartToken, error) {
	before, err := probe.StartToken(ctx, pid)
	if err != nil {
		return time.Time{}, "", err
	}
	birth, err := probe.Birth(ctx, pid)
	if err != nil {
		return time.Time{}, "", err
	}
	after, err := probe.StartToken(ctx, pid)
	if err != nil {
		return time.Time{}, "", err
	}
	if before == "" || before != after {
		return time.Time{}, "", errTokenChanged
	}
	return birth, before, nil
}

// writeRecord publishes the record name through the record store and returns the record, whether its authoritative
// JSON was committed, and the error. ctx bounds the wait for the store's lock only.
func (s *shim) writeRecord(ctx context.Context, name, role string, pid int, command, generation string, port int, image procinfo.Image, version string, birth time.Time, token procinfo.StartToken) (procinfo.Record, bool, error) {
	rec := procinfo.Record{
		PID: pid, Command: command, StartedAt: procinfo.LegacyStart(birth), Role: role, StateRoot: s.state,
		Generation: generation, Port: uint16(port), Version: version, Image: image, StartToken: token,
	}
	published, err := (ownership.Store{Root: s.state}).PublishContext(ctx, name, rec)
	return rec, published, err
}

// errStartInhibited is the result of a launch that started no process because the supervisor is stopping or the
// state root carries the stop marker; it is no failure.
var errStartInhibited = errors.New("model-gateway: worker start inhibited")

// errStartSuperseded is the result of a launch that started no process because an accepted restart replaced the
// choice it captured before its start was admitted; it is no failure and is not reported.
var errStartSuperseded = errors.New("model-gateway: worker start superseded by a newer launch choice")

// startWorker launches one worker unless the supervisor is stopping, a worker is still running or another launch is
// under way (lib/commands.js:2593-2641). It holds no ticket: it is refused while a scheduled start is pending, so that
// it never takes the start that ticket owns, and it never clears a pending ticket.
func (s *shim) startWorker() {
	s.launch(0, false)
}

// The package's own tests start a worker of a supervisor they built without Run through startWorker; this reference
// keeps it in the build that leaves those tests out.
var _ = (*shim).startWorker

// startWorkerTicket starts a worker only if ticket still owns the pending start.
func (s *shim) startWorkerTicket(ticket uint64) {
	// The zero ticket never admits a start. A ticket that does not own the pending start, or that meets a stop, a
	// current worker, a launch under way or an exited worker whose cleanup has not finished, returns at once without
	// any effect: it neither starts nor clears the newer ticket. This early look registers and decides nothing; the
	// admission is decided, and the admitted launch registered, in one critical section of launch.
	s.mu.Lock()
	admissible := s.startAdmissibleLocked(ticket, true)
	s.mu.Unlock()
	if admissible {
		s.launch(ticket, true)
	}
}

// startAdmissibleLocked reports whether a start may be admitted now: no stop won, no worker is current, no launch is
// under way and no exited worker's cleanup is still running. A ticketed start must also hold the pending ticket, which
// is never zero; a start without a ticket is admissible only while no ticket is pending. The caller holds mu.
func (s *shim) startAdmissibleLocked(ticket uint64, ticketed bool) bool {
	if s.stopped || s.current != nil || s.launching || s.ending != nil {
		return false
	}
	if ticketed {
		return ticket != 0 && ticket == s.pendingStart
	}
	return s.pendingStart == 0
}

// reserveStartLocked gives a newly scheduled start the next ticket and makes it the pending one, which supersedes any
// earlier pending ticket; immediate reports that the start runs without the crash pause. The caller holds mu.
func (s *shim) reserveStartLocked(immediate bool) uint64 {
	s.startSeq++
	s.pendingStart, s.pendingImmediate = s.startSeq, immediate
	return s.startSeq
}

// startTicketLocked starts ticket's launch as one of the tasks Run awaits. With a barrier, the task first waits until
// the barrier is closed or the stop notice ended; a launch after the stop is refused by its admission. The caller holds
// mu and has seen that no stop won.
func (s *shim) startTicketLocked(ticket uint64, barrier <-chan struct{}) {
	stop := s.preparation()
	s.tasks.Go(func() {
		if barrier != nil {
			select {
			case <-barrier:
			case <-stop.Done():
			}
		}
		s.startWorkerTicket(ticket)
	})
}

// launch carries out one start (lib/commands.js:2593-2641), with ticket when ticketed is set. The launch runs outside
// mu, so that a stop, a report deadline or another start request is decided while it runs; a process whose start was
// under way when the stop came is disconnected and awaited.
//
// The configured launch is prepared first, outside mu, and then one critical section of mu decides the admission: a
// stop, a current worker, a launch under way, an exited worker still being cleaned up, or a ticket that no longer owns
// the pending start refuses it. In that same section an admitted start clears the pending ticket, marks the launch
// under way, captures the choice and its epoch that the process will run, registers the launch as one of the tasks
// Run awaits until its work has ended, and arms the report deadline, so that the preparation's version command, which
// has a bound of its own, takes nothing from that deadline. A failed preparation is a start failure before anything
// is spawned, reported only for an admitted start.
//
// A preparation that still has to run, or to be waited for, is reached only by a caller that a task already owns: Run's
// first start and the starts released through startTicketLocked. The crash schedule's timer, whose callback no task
// owns, is armed only after a worker exited, and a worker exists only once the configured launch was prepared, which
// is never undone: its callback finds the preparation done and waits for nothing before the admission.
//
// A launch that an accepted restart superseded before its start was admitted started no process: nothing is reported,
// no drain is left for it, and the newest choice is launched at once under a new ticket unless a stop won. A launch
// that makes its worker current moves the drain action claimed for the launch to that worker and starts that action's
// drain transaction, which waits for the action's request record. Its start record is
// written outside mu, after the newest request record as it was when the worker became current.
func (s *shim) launch(ticket uint64, ticketed bool) {
	// decided is set once the start was decided under mu; a ticketed start refused there, like one refused before,
	// returns without any effect, the hook included, because its caller may be a timer's callback that no task owns.
	// The hook runs before the registered launch is released, so that it never runs after Run's wait returned.
	started, registered, decided := false, false, !ticketed
	hook := hooksOf(s.lifetime).launchEnded
	defer func() {
		if hook != nil && decided {
			hook(started)
		}
		if registered {
			s.tasks.Done()
		}
	}()
	if !ticketed {
		s.mu.Lock()
		admissible := s.startAdmissibleLocked(0, false)
		s.mu.Unlock()
		if !admissible {
			return
		}
	}
	prepared := s.prepareConfigured()
	s.mu.Lock()
	if errors.Is(prepared, errStartInhibited) || !s.startAdmissibleLocked(ticket, ticketed) {
		s.mu.Unlock()
		return
	}
	decided = true
	if ticketed {
		s.pendingStart, s.pendingImmediate = 0, false
	}
	if prepared != nil {
		warn := s.failLocked(fmt.Errorf("model-gateway: could not start the shim worker: %w", prepared))
		s.mu.Unlock()
		warn()
		return
	}
	s.launching = true
	launch, epoch := s.choice, s.choiceEpoch
	s.tasks.Add(1)
	registered = true
	if s.reportTimer == nil && !s.timedOut {
		// An installed timer is kept across failed launches, so the deadline counts from the first of them.
		s.reportEpoch++
		reportEpoch := s.reportEpoch
		s.reportTimer = time.AfterFunc(reportTimeout, func() { s.reportExpired(reportEpoch) })
	}
	s.mu.Unlock()
	// A launch that panics clears its mark and the drain claimed for it on the way out; the spawn has released what it
	// held.
	launched := false
	defer func() {
		if !launched {
			s.mu.Lock()
			s.launching = false
			s.launchAction = nil
			s.mu.Unlock()
		}
	}()

	w, err := s.spawn(launch, epoch)

	s.mu.Lock()
	launched = true
	s.launching = false
	// A drain claimed for this launch goes with the worker it makes current; every other end of the launch has no
	// process to drain.
	action := s.launchAction
	s.launchAction = nil
	switch {
	case errors.Is(err, errStartSuperseded):
		if !s.stopped {
			s.startTicketLocked(s.reserveStartLocked(true), nil)
		}
		s.mu.Unlock()
		return
	case errors.Is(err, errStartInhibited):
		s.mu.Unlock()
		return
	case err != nil && s.stopped:
		// A launch that failed after the stop has nothing left to report to.
		s.mu.Unlock()
		return
	case err != nil:
		warn := s.failLocked(fmt.Errorf("model-gateway: could not start the shim worker: %w", err))
		s.mu.Unlock()
		warn()
		return
	}
	started = true
	// The journal line is written after the lock is released, once the newest request record as captured here was
	// written; the exit watcher waits for it, so that a worker's exit is never journaled before its start.
	requested := s.lastRequested
	recordStart := func() {
		defer close(w.startRecorded)
		if requested != nil {
			<-requested
		}
		s.record("worker-started", map[string]any{"component": "supervisor", "pid": s.pid, "startedAt": s.startedAt, "child": map[string]any{"component": "worker", "pid": w.pid}})
	}
	if s.stopped {
		// The start was admitted before the stop: the process exists, never becomes current or eligible, and is ended
		// by the stop once shutdown-owned disconnects are released.
		s.claimTerminationLocked(w, terminatorShutdown)
		d := s.shutdown
		// A stop that found no current and no ending worker takes this launch, the one admitted before it, as the
		// target of its exit deadline, attached here at the hand-over; a target once set is never replaced.
		if d.target == nil {
			d.target = w
			s.installStopDeadlineLocked(d)
		}
		s.watchLocked(w)
		// Liveness first, then the report pipe, so that the worker sees its parent's end before its report could fail.
		s.tasks.Go(func() { s.endShutdownOwned(w, d, true) })
		s.mu.Unlock()
		recordStart()
		return
	}
	s.current = w
	if action != nil {
		w.restart, w.lastRequested = action, requested
		s.startRestartDrainLocked(w, action)
	}
	s.tasks.Go(func() { s.readReport(w) })
	s.tasks.Go(func() { s.readDrain(w) })
	s.watchLocked(w)
	s.mu.Unlock()
	recordStart()
}

// watchLocked starts w's exit watcher, the only caller of w's process wait, outside the tasks Run joins in full, and
// registers it in s.watchers until it returns, so that Run's final join can bound its wait by an exit deadline. The
// registration is deleted in the same critical section that closes the watcher's return notification. The caller
// holds mu.
func (s *shim) watchLocked(w *workerProc) {
	if s.watchers == nil {
		s.watchers = make(map[*workerProc]chan struct{})
	}
	returned := make(chan struct{})
	s.watchers[w] = returned
	go func() {
		defer func() {
			s.mu.Lock()
			delete(s.watchers, w)
			close(returned)
			s.mu.Unlock()
		}()
		s.awaitExit(w)
	}()
}

// restart commits the requested launch and journals the action accepted for the worker slot.
func (s *shim) restart(ctx context.Context, body []byte) error {
	// Requests are accepted one at a time: each takes the restart slot, waiting for it or for the stop notice, and
	// holds it until its request record was journaled, so that request records follow acceptance order. It then waits
	// for the configured launch's one preparation, or for the stop notice, and only then chooses the launch body asks
	// for, under the stop context and never under the requester's ctx. The stop is checked after the slot is taken,
	// after the preparation and after the choice, before any error of either is returned, and again under mu at the
	// commit: a stop that won before the commit returns supervisor.ErrRestartStopping, commits nothing and journals
	// nothing. A failed preparation is returned as the start failure it is, and a refused candidate as the chooser's
	// refusal; neither commits or journals anything.
	//
	// The commit replaces the choice, advances its epoch, makes a new request barrier the newest one, and claims by
	// the slot it finds: an exited worker still being cleaned up gets an immediate start that its exit watcher
	// releases; a launch under way gets a drain action unless it already has one; a current worker gets a drain action,
	// whose drain transaction starts and waits for this request's record, unless it already has one, and the barrier
	// as the newest request that concerns it; otherwise a pending
	// crash-scheduled start is superseded by an immediate one, whose task waits for the barrier. The commit takes the
	// write gate's admission for its request record under mu, after the stop check and before any change, and a gate
	// that refuses refuses the restart as a stopping supervisor. Outside mu the request record is appended with that
	// admission, the barrier closed, the admission left and the slot released, and nil is returned: a stop after the
	// commit does not undo it.
	stop := s.preparation()
	select {
	case s.restartSlot <- struct{}{}:
	case <-stop.Done():
		return supervisor.ErrRestartStopping
	}
	defer func() { <-s.restartSlot }()
	// A free slot can win the select beside a stop notice that had already ended.
	if stop.Err() != nil {
		return supervisor.ErrRestartStopping
	}
	prepared := s.prepareConfigured()
	if stop.Err() != nil {
		return supervisor.ErrRestartStopping
	}
	if prepared != nil {
		return prepared
	}
	launch, err := s.chooseRestart(stop, body)
	// A stop wins over the chooser's answer, also over a refusal that wraps the cancellation of its version command.
	if stop.Err() != nil {
		return supervisor.ErrRestartStopping
	}
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return supervisor.ErrRestartStopping
	}
	// The admission for the request record's append is taken here, before anything is committed, so that a commit
	// always has its append: a gate that refuses refuses the restart as a stopping supervisor, with nothing committed.
	leave, ok := s.beginTaskWrite()
	if !ok {
		s.mu.Unlock()
		return supervisor.ErrRestartStopping
	}
	defer leave()
	s.choice = launch
	s.choiceEpoch++
	requested := make(chan struct{})
	s.lastRequested = requested
	fields := map[string]any{"component": "supervisor", "pid": s.pid}
	// The outcome is the slot as found here. A restart that overlapped the first preparation finds either that start
	// still pending, and supersedes it ("start"), or that start already admitted, and claims a drain for it ("drain"),
	// whichever took mu first once the preparation ended. A start already past its fence keeps the launch it captured
	// until its worker exits.
	switch {
	case s.ending != nil:
		s.reserveStartLocked(true)
		fields["outcome"] = "start"
	case s.launching:
		if s.launchAction == nil {
			s.launchAction = &restartAction{requested: requested}
		}
		fields["outcome"] = "drain"
	case s.current != nil:
		w := s.current
		if w.restart == nil {
			w.restart = &restartAction{requested: requested}
			s.startRestartDrainLocked(w, w.restart)
		}
		w.lastRequested = requested
		fields["child"] = map[string]any{"component": "worker", "pid": w.pid}
		fields["outcome"] = "drain"
	default:
		if s.respawn != nil {
			s.respawn.Stop()
			s.respawn = nil
		}
		s.startTicketLocked(s.reserveStartLocked(true), requested)
		fields["outcome"] = "start"
	}
	s.mu.Unlock()
	defer close(requested)
	// The append uses the admission the commit took; it takes no second one.
	s.files.Record("restart-worker-requested", fields)
	return nil
}

func (s *shim) isStopped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped
}

// prepareConfigured returns once the launch of the configured worker executable is prepared: nil when it is ready, the
// kept failure when its preparation failed, and errStartInhibited when the stop notice ended a wait for a preparation
// that another caller runs.
//
// The preparation runs at most once in the supervisor's life, and so at most once in any choice epoch: only a caller
// that finds no configured launch, no kept failure and no preparation under way starts it, and it marks it under way in
// the same critical section of mu. A caller that finds a preparation under way waits for its done channel or the stop
// notice, then reads the state again under mu; done is closed only after the result was stored, so such a caller never
// starts another probe. The preparation itself runs outside mu, under the stop notice, which ends its version command.
// A successful preparation installs the configured launch as the current choice only while the choice epoch is zero,
// so that it never replaces a choice an accepted restart committed.
func (s *shim) prepareConfigured() error {
	stop := s.preparation()
	s.mu.Lock()
	for {
		switch {
		case s.configured != (workerproc.Launch{}):
			s.mu.Unlock()
			return nil
		case s.configureErr != nil:
			err := s.configureErr
			s.mu.Unlock()
			return err
		case s.configuring != nil:
			done := s.configuring
			s.mu.Unlock()
			select {
			case <-done:
			case <-stop.Done():
				return errStartInhibited
			}
			s.mu.Lock()
		default:
			done := make(chan struct{})
			s.configuring = done
			s.mu.Unlock()
			return s.runPreparation(stop, done)
		}
	}
}

// runPreparation prepares the configured launch under ctx, stores the result under mu and then closes done, also when
// the preparation panics, so that no waiter is left waiting.
func (s *shim) runPreparation(ctx context.Context, done chan struct{}) (err error) {
	launch := workerproc.Launch{}
	err = errors.New("the preparation of the worker executable did not complete")
	defer func() {
		s.mu.Lock()
		s.configuring = nil
		if err != nil {
			s.configureErr = err
		} else {
			s.configured = launch
			if s.choiceEpoch == 0 {
				s.choice = launch
			}
		}
		s.mu.Unlock()
		close(done)
	}()
	launch, err = s.prepareLaunch(ctx)
	return err
}

// prepareLaunch inspects the configured worker executable and returns its launch with the version it runs at.
//
// When the inspection shows the device and inode of the supervisor's own executable, as the kernel established it at
// startup, the version is the supervisor's own. Otherwise the executable is independent: its version command runs
// under ctx with the supervisor's given environment, the executable is inspected again, both inspections must be
// equal, and its output must be one valid version line. Every failure names the executable and says that it did not
// report its version.
func (s *shim) prepareLaunch(ctx context.Context) (workerproc.Launch, error) {
	failed := func(cause error) (workerproc.Launch, error) {
		return workerproc.Launch{}, fmt.Errorf("the worker executable %s did not report its version: %w", s.executable, cause)
	}
	before, err := inspect(s.executable)
	if err != nil {
		return failed(err)
	}
	if self := s.selfIdentity.Image; self.DirectFromExecutable && self.Device == before.Image.Device && self.Inode == before.Image.Inode {
		if s.version == "" {
			// The same executable cannot be labelled with an empty version: no pid record would accept it.
			return failed(errors.New("it is the supervisor's own executable, and the supervisor has no version"))
		}
		launch, err := workerproc.NewConfiguredLaunch(before, s.version)
		if err != nil {
			return failed(err)
		}
		return launch, nil
	}
	output, err := readVersion(ctx, before.Image.Path, s.env.entries)
	if err != nil {
		return failed(err)
	}
	after, err := inspect(s.executable)
	if err != nil {
		return failed(err)
	}
	if after != before {
		return failed(fmt.Errorf("it changed while its version command ran: %s (device %d, inode %d, mode %v, owner %d) became %s (device %d, inode %d, mode %v, owner %d)",
			before.Image.Path, before.Image.Device, before.Image.Inode, before.Mode, before.UID,
			after.Image.Path, after.Image.Device, after.Image.Inode, after.Mode, after.UID))
	}
	line, ok := bytes.CutSuffix(output, []byte("\n"))
	launch, err := workerproc.NewConfiguredLaunch(after, string(line))
	if err != nil {
		return failed(err)
	}
	// The version grammar has one reader, in workerproc, and the judgement of a candidate applies it to the current
	// choice's version before anything else: a launch judged against its own file as the current choice is refused
	// exactly when its version is not valid. The refusal is not wrapped, so that this start failure never reads as a
	// refused restart candidate.
	if _, _, judged := (workerproc.RestartRule{Configured: launch, Current: launch}).Judge(after); !ok || judged != nil {
		return failed(fmt.Errorf("its output %q is not one valid version line", output))
	}
	return launch, nil
}

// spawn reserves a generation and starts its worker with the report pipe, the liveness pipe, the generation's
// listener and the child's end of its drain channel. The process is started under the state root's start fence,
// after a last check that the supervisor is not stopping and the stop marker is absent. Whatever the start was to
// hand over is closed in the supervisor once the start returned; on any failure the reservation is ended.
//
// launch and epoch are the choice and its epoch that the start's admission captured together under mu: the process
// runs that launch's resolved path, and the start fence checks the file at that path and the epoch before the start.
func (s *shim) spawn(launch workerproc.Launch, epoch uint64) (*workerProc, error) {
	if hook := hooksOf(s.lifetime).launching; hook != nil {
		hook()
	}
	if s.isStopped() {
		return nil, errStartInhibited
	}
	log, err := openLog(filepath.Join(s.state, "logs", "shim.log"))
	if err != nil {
		return nil, err
	}
	defer func() { _ = log.Close() }()
	generation := newGeneration()
	res, err := s.registry().Reserve(s.preparation(), workerlink.Generation(generation), uint16(s.configuredPort))
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = res.End()
		}
	}()
	listener, err := res.File()
	if err != nil {
		return nil, err
	}
	parent, child, err := res.DrainChannel()
	if err != nil {
		_ = listener.Close()
		return nil, err
	}
	transfer := []*os.File{nil, nil, listener, child}
	// Whatever is not handed over is released on every way out, a panic of the Starting hook or of the start
	// included: the transfer files always, the supervisor's ends of the pipes unless the worker was started.
	closeTransfer := sync.OnceFunc(func() {
		for _, f := range transfer {
			if f != nil {
				_ = f.Close()
			}
		}
	})
	defer closeTransfer()
	reportR, reportW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer func() {
		if !ok {
			_ = reportR.Close()
		}
	}()
	transfer[0] = reportW
	liveR, liveW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer func() {
		if !ok {
			_ = liveW.Close()
		}
	}()
	transfer[1] = liveR
	// The worker's lifetime is ended by the ordered stop, never by cancelling the command's context: a context that
	// cannot be cancelled gives os/exec no watcher of its own that could signal the worker.
	cmd := exec.CommandContext(context.WithoutCancel(s.lifetime), launch.Image().Path, "serve-worker")
	cmd.Env = s.env.workerEnvironment(int(res.Port()), generation)
	cmd.Stdout, cmd.Stderr = log, log
	// The child's ends become descriptors 3 to 6: the report writer, the liveness reader, the listener and the drain
	// channel. The supervisor holds the only write end of the liveness pipe.
	cmd.ExtraFiles = transfer
	err = s.startUnderFence(cmd, launch, epoch)
	// The worker's uptime, which its crash schedule reads, counts from the return of its start.
	started := time.Now()
	closeTransfer()
	if err != nil {
		return nil, err
	}
	ok = true
	w := &workerProc{cmd: cmd, pid: cmd.Process.Pid, started: started, generation: generation, launch: launch, epoch: epoch, res: res, drainConn: parent, live: liveW, report: reportR, exited: make(chan struct{}), startRecorded: make(chan struct{}), waited: make(chan struct{}), terminated: make(chan struct{})}
	// The child's identity evidence is captured now, while its pid is still pinned: nothing has reaped it, because its
	// only reaper, the exit watcher, starts only once the spawn returned. A failed capture is kept: the worker's
	// publications then fail with it, so it never becomes eligible, and nothing probes the number again.
	_, _, _, _ = s.workerEvidence(w)
	// The sample for the worker's birth record is taken here for the same reason, and only when the supervisor holds a
	// sample of its own process, without which no birth record is written; it is never taken again.
	if s.selfIdentity.PID != 0 {
		w.identity, w.identityErr = s.workerIdentity(w.pid)
	}
	return w, nil
}

// startUnderFence starts cmd, which runs launch, while it holds the state root's start fence, unless the supervisor is
// stopping or the stop marker is present by then. The stop marker is published under the same fence, so a deliberate
// stop is ordered against every start.
//
// After the stop-marker check the file at launch's path is inspected without resolving any link, outside mu, and then
// one critical section of mu decides, in this order and whatever the inspection showed: a stop that won inhibits the
// start; a choice epoch other than epoch means an accepted restart superseded launch, and the attempt is discarded;
// a file that no longer matches launch is a start failure naming the path; otherwise the start is admitted and runs,
// still under the fence and outside mu. The inspection and the exec are two separate lookups of the path, so a
// replacement between them is not detected: the check narrows that window and does not close it.
func (s *shim) startUnderFence(cmd *exec.Cmd, launch workerproc.Launch, epoch uint64) error {
	fence, err := lifecycle.NewStartFence(s.state)
	if err != nil {
		return err
	}
	release, err := fence.Acquire(s.preparation())
	if err != nil {
		return fmt.Errorf("could not take the worker start fence: %w", err)
	}
	defer func() { _ = release() }()
	if s.isStopped() {
		return errStartInhibited
	}
	switch marked, err := s.files.StopMarkerPresent(); {
	case err != nil:
		return fmt.Errorf("could not check the stop marker: %w", err)
	case marked:
		s.observeStartFence(WorkerStartFenceMarkerRefused, 0)
		return errStartInhibited
	}
	if hook := hooksOf(s.lifetime).launchCheck; hook != nil {
		hook()
	}
	path := launch.Image().Path
	found, inspectErr := lstatExecutable(path)
	matches := inspectErr == nil && launch.Matches(found)
	s.mu.Lock()
	stopped, superseded := s.stopped, epoch != s.choiceEpoch
	s.mu.Unlock()
	switch {
	case stopped:
		return errStartInhibited
	case superseded:
		return errStartSuperseded
	case !matches:
		return fmt.Errorf("%s is no longer the executable this supervisor launches; restart the gateway or adopt the new file with a restart", path)
	}
	start := s.startCmd
	if start == nil {
		start = (*exec.Cmd).Start
	}
	if hook := hooksOf(s.lifetime).starting; hook != nil {
		hook()
	}
	s.observeStartFence(WorkerStartFenceBeforeExec, 0)
	if err := start(cmd); err != nil {
		return err
	}
	if cmd.Process != nil && cmd.Process.Pid > 0 {
		s.observeStartFence(WorkerStartFenceStarted, cmd.Process.Pid)
	}
	return nil
}

func (s *shim) observeStartFence(phase WorkerStartFencePhase, pid int) {
	if s.observeWorkerStartFence != nil {
		s.observeWorkerStartFence(phase, pid)
	}
}

// readReport accepts one listening report from the worker's own generation, publishes the worker's pid record, and
// only then makes the worker's generation eligible for relay. Until then the record carries port 0. The worker must
// report the port reserved for its generation, the configured one or the one the system chose; a current worker that
// reports another one stops the supervisor at once.
func (s *shim) readReport(w *workerProc) {
	defer func() { _ = w.report.Close() }()
	if err := s.publish(w, 0, false); err != nil {
		s.logf("model-gateway: could not publish the worker pid record: %v\n", err)
	}
	_ = w.report.SetReadDeadline(time.Now().Add(reportTimeout))
	data, err := io.ReadAll(io.LimitReader(w.report, maxReport+1))
	if err != nil {
		return
	}
	port, ok := parseReport(data, w.generation)
	if !ok {
		return
	}
	if reserved := int(w.res.Port()); port != reserved {
		if s.isCurrent(w) {
			if s.configuredPort != 0 {
				s.fail(fmt.Errorf("model-gateway: the shim worker reported port %d instead of CODEX_GATEWAY_WORKER_PORT %d", port, s.configuredPort))
			} else {
				s.fail(fmt.Errorf("model-gateway: the shim worker reported port %d instead of its reserved port %d", port, reserved))
			}
		}
		return
	}
	if err := s.publish(w, port, true); err != nil {
		if !s.isCurrent(w) {
			s.logf("model-gateway: could not publish the worker pid record: %v\n", err)
			return
		}
		// A worker the supervisor cannot track is not served, as the supervisor does not serve untracked itself.
		s.fail(fmt.Errorf("model-gateway: the shim worker could not be tracked: %w", err))
	}
}

func (s *shim) isCurrent(w *workerProc) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.stopped && s.current == w
}

// publication is the outcome of one attempt to publish a worker's pid record.
type publication int

const (
	// publicationSkipped means the attempt was not admitted, the write gate refused its write, or the stop ended its
	// wait for the store's lock: nothing was written.
	publicationSkipped publication = iota
	// publicationUncommitted means the authoritative JSON was not replaced.
	publicationUncommitted
	// publicationCommitted means the authoritative JSON was replaced, possibly with an error after the commitment.
	publicationCommitted
)

// publish writes w's pid record with port while w is still the current worker and, when eligible is set, then
// publishes w's generation for relay. It returns the error of publishResult.
func (s *shim) publish(w *workerProc, port int, eligible bool) error {
	_, err := s.publishResult(w, port, eligible)
	return err
}

// publishResult is publish with its outcome. The identity evidence is the one the spawn captured while the child was
// pinned, read outside every lock; the publicationAdmission hook follows it, with no lock held. Then, under publishMu,
// the publication is admitted only while the supervisor is not stopping, w is the current worker and w's exit has not
// been seen; an attempt not admitted writes nothing and is no failure, and an admitted one whose evidence capture
// failed fails without writing.
//
// The provisional publication, once the record store reported its record committed, also with an error after the
// commitment, records w's birth record under publishMu through recordBirth; the eligible one never does. A failure of
// the birth store is printed as one warning line once publishMu is released, and changes neither the outcome nor the
// error returned.
//
// The record store's write and the birth store's mutation each take their own admission of the write gate right before
// the call: a write the gate refuses, once it was closed or the stop's exit deadline passed, is skipped and is no
// failure, and a birth it refuses is not recorded and reports nothing; a write already admitted finishes, and its
// commit is kept as the store reported it.
//
// An admitted publication calls the record store once, with a wait for the store's lock bounded by birthWait. The stop
// ends that wait but does not veto the publication: when the stop has not come yet the wait also ends with the stop,
// and when it already came, after the admission, the wait is bounded like a cleanup's and the publication goes ahead.
// A call that committed nothing because its wait ended, by the stop or by the bound, while the stop has come is
// skipped silently: the stop won, nothing is printed and w.record stays as it was. Any other failure is reported as
// before: an expired bound without a stop is an ordinary failure, and an error of the store itself is never hidden.
// A committed publication becomes w.record, also when an error followed the commitment; an uncommitted one leaves
// w.record unchanged. Only an eligible publication that returned no error makes w's generation eligible, and only
// while the supervisor is not stopping, w is still the current worker, its exit has not been seen, the report
// deadline has not been decided and no restart barred w. A generation that was retired by a drain before this point
// stays out of relay: its late publication is refused and is no failure.
func (s *shim) publishResult(w *workerProc, port int, eligible bool) (publication, error) {
	image, birth, token, evidenceErr := s.workerEvidence(w)
	if hook := hooksOf(s.lifetime).publicationAdmission; hook != nil {
		hook(w.pid)
	}
	// Deferred before the unlock, so that it runs after it: a stderr that blocks cannot hold publishMu.
	var birthErr error
	defer func() { s.warnLine("could not record the shim worker's birth", birthErr) }()
	s.publishMu.Lock()
	defer s.publishMu.Unlock()
	if !s.publicationAdmitted(w, eligible) {
		return publicationSkipped, nil
	}
	if evidenceErr != nil {
		return publicationUncommitted, evidenceErr
	}
	if hook := hooksOf(s.lifetime).recording; hook != nil {
		hook(w.pid, port)
	}
	// The stop notice is read once to choose what bounds the wait for the store's lock: the stop itself while it has
	// not come, and otherwise a context that no stop has ended, as a removal's is built.
	stop := s.preparation()
	parent := stop
	if stop.Err() != nil {
		parent = context.WithoutCancel(s.lifetime)
	}
	storeCtx, cancel := context.WithTimeout(parent, birthWait)
	defer cancel()
	// The record store's write takes its own admission of the write gate, right before the call and left right after
	// it, never across a hook or the birth's own admission. A refused write wrote nothing: the attempt is skipped, which
	// is no failure, and w.record stays as it was.
	leave, ok := s.beginTaskWrite()
	if !ok {
		return publicationSkipped, nil
	}
	rec, published, err := s.writeRecord(storeCtx, "shim", "worker", w.pid, w.launch.Image().Path+" serve-worker", w.generation, port, image, w.launch.Version(), birth, token)
	leave()
	if published {
		w.record = &rec
	}
	// Decided before the deferred cancel ends storeCtx, so that only the call's own ended wait counts.
	waitEnded := storeCtx.Err()
	if published && !eligible {
		birthErr = s.recordBirth(w, token)
	}
	switch {
	case err != nil && !published && waitEnded != nil && errors.Is(err, waitEnded) && stop.Err() != nil:
		// The wait for the store's lock ended, by the stop or by its bound, once the stop had come: the stop won.
		return publicationSkipped, nil
	case err != nil && published:
		return publicationCommitted, err
	case err != nil:
		return publicationUncommitted, err
	case !eligible:
		return publicationCommitted, nil
	}
	if hook := hooksOf(s.lifetime).published; hook != nil {
		hook(w.pid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.current != w || w.ending.Load() || s.timedOut || w.barred {
		return publicationCommitted, nil
	}
	if err := w.res.Publish(w.pid); err != nil {
		if errors.Is(err, workerlink.ErrRetired) || errors.Is(err, workerlink.ErrUnavailable) {
			return publicationCommitted, nil
		}
		return publicationCommitted, err
	}
	s.eligible, w.wasEligible = w, true
	if s.reportTimer != nil {
		s.reportTimer.Stop()
		s.reportTimer = nil
		s.reportEpoch++
	}
	return publicationCommitted, nil
}

// publicationAdmitted reports whether a publication of w may write: the supervisor is not stopping, w is the current
// worker, and w's exit has not been seen; an eligible publication is also refused once a restart barred w.
func (s *shim) publicationAdmitted(w *workerProc, eligible bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.stopped && s.current == w && !w.ending.Load() && (!eligible || !w.barred)
}

// parseReport accepts exactly one newline-terminated line of at most 256 bytes naming this generation and a valid port.
func parseReport(data []byte, generation string) (int, bool) {
	if len(data) > maxReport || bytes.Count(data, []byte("\n")) != 1 || !bytes.HasSuffix(data, []byte("\n")) {
		return 0, false
	}
	var report struct {
		Type       string  `json:"type"`
		Port       float64 `json:"port"`
		Generation string  `json:"generation"`
	}
	if json.Unmarshal(data, &report) != nil || report.Type != "listening" || report.Generation != generation {
		return 0, false
	}
	if report.Port < 1 || report.Port > 65535 || report.Port != float64(int(report.Port)) {
		return 0, false
	}
	return int(report.Port), true
}

// reportExpired stops the supervisor when no worker reported its listener in time. A callback whose timer was stopped
// or replaced after it had already started finds another epoch and does nothing. The failure is decided and handed
// over under mu, which stop also takes: a stop that comes first leaves the callback another epoch, and a stop that
// comes after finds the failure already pending, so Run reports it or prints it as a warning. The decision is final
// until the stop: from then on no worker becomes eligible and no report timer is armed.
func (s *shim) reportExpired(epoch uint64) {
	if hook := hooksOf(s.lifetime).reportExpiring; hook != nil {
		hook()
	}
	s.mu.Lock()
	if epoch != s.reportEpoch || s.reportTimer == nil {
		s.mu.Unlock()
		return
	}
	s.reportTimer = nil
	warn := func() {}
	if !s.stopped && s.eligible == nil {
		s.timedOut = true
		warn = s.failLocked(fmt.Errorf("model-gateway: shim worker did not report its listener port within %dms", reportTimeout.Milliseconds()))
	}
	s.mu.Unlock()
	warn()
}

// awaitExit ends an exited worker's generation, journals its exit, tells its waiters and releases one replacement:
// at once when a restart claimed the worker or was accepted while its exit was cleaned up, and otherwise after the
// pause the crash schedule gives for that exit.
// Until the supervisor acts on the exit it keeps the generation's listener, so no other program can take its port
// meanwhile. Then the worker stops being current and its generation is ended, which withdraws its admission, ends the
// relay's waits on it and releases its listener and drain channel, before the exit is journaled.
//
// The observation of the exit (waited) comes first and is distinct from the end of the watcher's work (exited). The
// section that detaches the worker orders its exit against a stop's capture: a stop that captured the worker first
// makes the exit record wait for the stop's records and keeps the worker's end; otherwise the watcher owns that end
// and closes the worker's liveness itself.
//
// The exit's uptime runs from the return of the worker's start to the return of its wait, whatever holds the watcher
// afterwards, and whether the supervisor caused the exit is read once, when the exit is seen: a claim after that
// changes nothing.
//
// A child that is no longer this process's own was released, not waited for: its exit is journaled with the cached
// pid and no exit code or signal, and it has no exit status and no measured uptime, so the crash schedule is not asked
// and no replacement is armed. The loss was handed to Run as a fatal failure, or kept and printed when a stop or another
// failure came first; the stop decides the rest.
//
// Every write of the cleanup, the exit record, the removal of the pid record, the retirement of the birth record and
// each warning, takes its own admission of the write gate: a watcher that reaches one once the gate refuses, from the
// stop's exit deadline or after Run's final join, still reaps the process and ends its generation, and writes nothing.
// exited is closed once the slot stopped ending and the replacement was decided; the exitHandled hook runs after it,
// last, on every way out of the watcher.
func (s *shim) awaitExit(w *workerProc) {
	if hook := hooksOf(s.lifetime).exitHandled; hook != nil {
		defer hook(w.pid)
	}
	if hook := hooksOf(s.lifetime).exitAwaiting; hook != nil {
		hook(w.pid)
	}
	err := s.reap(w)
	lost := errors.Is(err, errNotOwnChild)
	// The exit evidence is published in one section under mu, right after the reap and before any hook or action on
	// the exit: the time of the Wait, the exit-seen mark, the snapshot of whether the supervisor caused the exit and the
	// close of waited. A drain claim, which decides under mu, refuses this worker from here on; a claim of the exit as
	// the supervisor's own, which also decides under mu, either came before and is read here or changes nothing; and an
	// escalation that decides its exit deadline under mu either finds the exit seen and arms none or armed it before.
	// The disarm, the detach and every cleanup wait below stay outside this section.
	s.mu.Lock()
	w.exitedAt = w.waitReturned
	w.ending.Store(true)
	w.exitSeen = true
	intentional := w.intentional
	// The current worker's slot is ending from here until its exit cleanup has finished: no start is admitted
	// meanwhile, and a restart accepted meanwhile is answered with a start that the end of this cleanup releases.
	if s.current == w {
		s.ending = w
	}
	close(w.waited)
	s.mu.Unlock()
	holdExitObservation(s.lifetime, w.pid)
	s.endDrainRecovery(w, false)
	s.mu.Lock()
	// Every journal barrier the exit record must follow is collected here and waited for after the unlock.
	var before []<-chan struct{}
	if d := s.shutdown; d != nil && d.worker == w {
		before = append(before, d.journaled)
	}
	// The newest request record that concerns w precedes its exit record. Once the slot is ending no acceptance
	// concerns w any more, so the barrier read here is the latest one.
	if w.lastRequested != nil {
		before = append(before, w.lastRequested)
	}
	// The exit ends a restart's drain deadline; an expiry that fires anyway finds the exit seen and does nothing. The
	// outcome record of a restart that claimed w's end was registered with that claim, before the exit was seen, and
	// precedes the exit record too; it is waited for after the counted barriers. A Stop that prevents the deadline's
	// callback settles the callback's registration with Run's tasks; a callback that already runs settles it itself.
	var outcome <-chan struct{}
	if a := w.restart; a != nil {
		if a.deadline != nil && a.deadline.Stop() {
			s.tasks.Done()
		}
		outcome = a.outcome
	}
	ownsLiveness := s.claimTerminationLocked(w, terminatorExit)
	if s.current == w {
		s.current = nil
	}
	if s.eligible == w {
		s.eligible = nil
	}
	s.mu.Unlock()
	if hook := hooksOf(s.lifetime).exitBarriers; hook != nil {
		hook(w.pid, len(before))
	}
	if endErr := w.res.End(); endErr != nil {
		s.logf("model-gateway: could not release the shim worker's listener: %v\n", endErr)
	}
	fields := map[string]any{"component": "supervisor", "pid": s.pid, "startedAt": s.startedAt, "child": map[string]any{"component": "worker", "pid": w.pid}}
	fields["exitCode"], fields["signal"] = exitStatus(w.cmd.ProcessState, err)
	if w.startRecorded != nil {
		<-w.startRecorded
	}
	for _, barrier := range before {
		<-barrier
	}
	if outcome != nil {
		<-outcome
	}
	s.record("worker-exit", fields)
	// The record the worker's publications last committed is removed after its exit is journaled and before any
	// replacement is scheduled, under publishMu, so that a publication admitted before the exit has finished and none
	// can write it again after the removal. The birth record kept for the worker is read and retired in the same
	// section, after that removal whatever its outcome: exactly the birth the provisional publication committed, and
	// none when it committed none. Each takes its own admission of the write gate, entered once publishMu is held and
	// right before its call, so that an admission never waits behind a publication and its hooks, and a removal admitted
	// before the cutoff does not carry a retirement that was not.
	var removeErr, retireErr error
	s.publishMu.Lock()
	if w.record != nil {
		if leave, ok := s.beginTaskWrite(); ok {
			removeErr = s.removeRecord("shim", *w.record)
			leave()
		}
	}
	if w.recordedBirth != nil {
		if leave, ok := s.beginTaskWrite(); ok {
			retireErr = s.retireBirth(*w.recordedBirth)
			leave()
		}
	}
	s.publishMu.Unlock()
	s.warnRemoval("shim", removeErr)
	s.warnLine("could not retire the shim worker's birth record", retireErr)
	if ownsLiveness {
		s.closeLiveness(w)
		close(w.terminated)
	}
	// The cleanup is complete once the slot stopped ending and the replacement was decided; exited is closed then, and
	// before the exitHandled hook.
	defer close(w.exited)
	s.mu.Lock()
	defer s.mu.Unlock()
	// The slot stops ending and exactly one start is released.
	if s.ending == w {
		s.ending = nil
	}
	// Once a stop won, the exit is not counted and nothing is released; nor for a lost child, whose fatal failure may
	// not have been acted on yet.
	if s.stopped || lost {
		return
	}
	pause := s.crash.Exit(w.exitedAt.Sub(w.started), intentional)
	switch {
	case s.pendingStart != 0 && s.pendingImmediate:
		// A restart accepted while the slot was ending: its start runs now, without the crash pause.
		s.startTicketLocked(s.pendingStart, nil)
	case w.restart != nil:
		// A worker that a restart claimed is replaced at once by the newest choice.
		s.startTicketLocked(s.reserveStartLocked(true), nil)
	default:
		// The crash schedule's replacement takes its ticket now, when its timer is armed; the callback carries that
		// ticket, so that stopping a timer whose callback already runs does not have to cancel it: a newer ticket does.
		ticket := s.reserveStartLocked(false)
		s.respawn = time.AfterFunc(pause, func() { s.startWorkerTicket(ticket) })
	}
}

// readDrain reads the worker's drain channel. On the worker's drain notice for its own generation it retires the
// generation, so that no new lease is given for it, and answers once the leases already being dialled have settled.
// A worker whose notice cannot be answered is stopped. Any other well-formed frame is ignored; the reading ends with
// the channel, which ending the generation closes, or at a frame that cannot be read.
func (s *shim) readDrain(w *workerProc) {
	frames := bufio.NewReader(w.drainConn)
	for {
		msg, err := workerlink.DecodeDrain(frames)
		if err != nil {
			// The channel ended or carried a frame that cannot be read while the generation lives: no answer can
			// follow, so its admission is withdrawn; the worker itself is left running until it exits.
			if !w.ending.Load() {
				// Retire takes only the registry's own lock; it is called in the same section that withdraws the
				// supervisor's eligibility, so that a lease of this generation that returns in between finds both.
				s.mu.Lock()
				w.res.Retire()
				if s.eligible == w {
					s.eligible = nil
				}
				s.mu.Unlock()
			}
			return
		}
		if msg != (workerlink.DrainMessage{Type: workerlink.Draining, Generation: workerlink.Generation(w.generation)}) {
			continue
		}
		// Retire takes only the registry's own lock; it is called in the same section that withdraws the supervisor's
		// eligibility, so that a lease of this generation that returns in between finds both.
		s.mu.Lock()
		w.res.Retire()
		if s.eligible == w {
			s.eligible = nil
		}
		s.mu.Unlock()
		if !s.endDrainRecovery(w, true) {
			// A public drain's bound expired first and the worker is being stopped: the notice is not answered.
			return
		}
		if hook := hooksOf(s.lifetime).acknowledging; hook != nil {
			hook()
		}
		if err := w.res.AcknowledgeDrain(s.lifetime); err != nil {
			if w.ending.Load() {
				return
			}
			// Only the one owner of the worker's end acts: a stop or another action that claimed it first ends it, and
			// this answer then neither disconnects it nor reports a stop it did not request.
			s.mu.Lock()
			owned := !s.stopped && s.claimTerminationLocked(w, terminatorDrain)
			// The disconnect below causes the worker's exit, unless that exit was already seen.
			if owned && !w.exitSeen {
				w.intentional = true
			}
			s.mu.Unlock()
			if !owned {
				return
			}
			// The worker's stop is requested first (its liveness ended, then signals, each with a bounded wait for its
			// exit); the line follows, so that a stderr that blocks cannot keep it running.
			s.terminate(w)
			s.logf("model-gateway: could not answer the shim worker's drain notice; requested its stop: %v\n", err)
			return
		}
	}
}

// disconnect stops one worker: it closes the worker's liveness pipe and waits for its exit, signalling it only if it
// does not exit (lib/commands.js:2537-2575). Each wait ends once the exit was observed, which closes waited; it never
// waits for the cleanup that follows. SIGTERM is neither announced nor sent once the exit is known, checked before the
// escalating hook and again, under the worker's signal gate, before the signal, which the gate refuses once the exit
// watcher began to reap. SIGKILL is kill's, the one kill attempt of every owner of a worker's end; its wait ends at the
// exit deadline kill stored, with no budget of its own, and after it nothing here waits for the worker again. Only the
// action that owns the worker's end calls it, through terminate.
func (s *shim) disconnect(w *workerProc) {
	s.closeLiveness(w)
	for _, sig := range []os.Signal{nil, syscall.SIGTERM, syscall.SIGKILL} {
		wait := exitWait
		switch sig {
		case syscall.SIGTERM:
			// The wait may have timed out just as the exit became known; then no escalation follows, and the bounded
			// wait below ends once the exit is observed.
			if !w.exitKnown() {
				if hook := hooksOf(s.lifetime).escalating; hook != nil {
					hook(w.pid)
				}
				_ = w.signal(sig)
			}
		case syscall.SIGKILL:
			deadline := s.kill(w, true)
			if deadline.IsZero() {
				// The exit was published, and waited was closed with it.
				return
			}
			wait = time.Until(deadline)
		}
		timer := time.NewTimer(wait)
		select {
		case <-w.waited:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// kill is the one SIGKILL attempt of every owner of a worker's end: the stop's disconnect, a restart's escalation, a
// public drain's recovery, the end of a worker whose drain was unavailable and the end of one whose drain notice could
// not be answered all reach it. It returns w's exit deadline, or the zero Time when w's exit was already published,
// which leaves no kill and no deadline.
//
// With announce, the escalating hook runs first, unless the exit is known by then; no lock is held while it runs. Then,
// with w's signal gate held and under mu, the exit is checked once more, authoritatively: once it was published nothing
// is sent and nothing is stored. Otherwise the kill instant is read and w's exit deadline, that instant plus exitWait,
// is stored in that same critical section, before the signal is sent. When w is the target of the stop in force, the
// write gate's mutex is taken before the instant is read, the deadline is installed in the gate in that same
// transition, and the stop's release at it is armed. mu and the gate's mutex are released before the signal, which is
// sent under the signal gate still held, without taking it again. A signal that the gate refuses because the reap
// began, or that finds the process already done, counts as the attempt: the deadline stands. The deadline is set at
// most once and is never read again from a later clock.
func (s *shim) kill(w *workerProc, announce bool) time.Time {
	if announce && !w.exitKnown() {
		if hook := hooksOf(s.lifetime).escalating; hook != nil {
			hook(w.pid)
		}
	}
	w.sigMu.Lock()
	defer w.sigMu.Unlock()
	s.mu.Lock()
	if w.exitSeen {
		s.mu.Unlock()
		return time.Time{}
	}
	d := s.shutdown
	timed := d != nil && d.target == w
	if timed {
		s.writes.mu.Lock()
	}
	if w.deadline.IsZero() {
		w.deadline = time.Now().Add(exitWait)
	}
	deadline := w.deadline
	if timed {
		s.writes.cutLocked(deadline)
		s.writes.mu.Unlock()
		s.armReleaseLocked(d)
	}
	s.mu.Unlock()
	if !w.reaping {
		_ = w.cmd.Process.Signal(syscall.SIGKILL)
	}
	return deadline
}

// installStopDeadlineLocked installs, for a stop whose target's kill instant is already stored, the target's exit
// deadline in the write gate and arms the stop's release at it; it does nothing while the stop has no target or the
// target no deadline. The claim and a late launch's hand-over call it in the critical section that makes the target
// known, before that section ends and before the stop notice is signalled. The caller holds mu.
func (s *shim) installStopDeadlineLocked(d *shutdownDecision) {
	w := d.target
	if w == nil || w.deadline.IsZero() {
		return
	}
	s.writes.mu.Lock()
	s.writes.cutLocked(w.deadline)
	s.writes.mu.Unlock()
	s.armReleaseLocked(d)
}

// armReleaseLocked arms the stop's one release at its exit deadline, the deadline of d's target, unless it is armed
// already. The timer is counted in s.releases, not in Run's tasks: wait disarms it or joins its callback after the
// tasks. The caller holds mu, and d's target has its deadline.
func (s *shim) armReleaseLocked(d *shutdownDecision) {
	if d.release != nil {
		return
	}
	w := d.target
	s.releases.Add(1)
	d.release = time.AfterFunc(time.Until(w.deadline), func() {
		defer s.releases.Done()
		s.releaseAtDeadline(w)
	})
}

// releaseAtDeadline is the stop's release at its exit deadline, run by the one timer armed for it. The write gate
// already refuses by its own clock check from that deadline, whether or not this runs; here it is also marked closed,
// under mu and then the gate's mutex. Then, outside every lock and only while w's exit watcher has not returned, w's
// report descriptor is closed and w's reservation ended, which closes the drain channel's parent end, so that w's
// report and drain readers return. It is no disconnect: w's liveness is not touched. Both releases are safe to repeat:
// a second Close of an *os.File returns os.ErrClosed without touching any descriptor, and a repeated End waits for the
// first and returns its result, so the exit watcher's own End of the same reservation neither ends it twice nor uses
// it after this release.
func (s *shim) releaseAtDeadline(w *workerProc) {
	s.mu.Lock()
	s.writes.mu.Lock()
	s.writes.closed = true
	s.writes.mu.Unlock()
	_, watching := s.watchers[w]
	s.mu.Unlock()
	if !watching {
		return
	}
	if w.report != nil {
		_ = w.report.Close()
	}
	if w.res != nil {
		_ = w.res.End()
	}
}

// testHooks are the points at which the package's tests hold or observe the supervisor. Only the package's tests put
// them into Run's context; without them every point does nothing.
type testHooks struct {
	// launching runs at the start of every attempt to launch a worker, before anything is reserved or opened for it.
	launching func()
	// starting runs immediately before the worker's process is started, inside whatever serializes worker starts.
	starting func()
	// published runs once the eligible pid record of a worker has been written and before the worker becomes
	// eligible for relay.
	published func(pid int)
	// exitObserved runs once the system has reported a worker's exit and before the supervisor acts on it.
	exitObserved func(pid int)
	// stopInhibited runs once a stop has recorded that no further worker may start, before the stop disconnects or
	// waits for anything.
	stopInhibited func()
	// relayLookup runs each time the relay actually asks the supervisor for a worker to deliver a request to, with
	// whether one was eligible. It reports lookups that happened; the relay is not required to make any, for instance
	// while a worker that took the request is current.
	relayLookup func(eligible bool)
	// launchEnded runs once each decision whether to start a worker, the first one or a replacement, has been carried
	// out, with whether a worker process was started; it runs without the supervisor's lock held.
	launchEnded func(started bool)
	// acknowledging runs just before the supervisor writes its answer to a worker's drain notice; the answer is written
	// only once it returns.
	acknowledging func()
	// recording runs under publishMu, after the current-worker check, immediately before a worker's pid record is written.
	recording func(pid, port int)
	// exitAwaiting runs in the exit watcher immediately before it waits for the worker's exit and reaps it.
	exitAwaiting func(pid int)
	// exitBarriers runs in the exit watcher once it has collected the barriers its exit record waits for, before it waits.
	exitBarriers func(pid, count int)
	// livenessClosing runs immediately before the supervisor closes a worker's liveness pipe, once per worker.
	livenessClosing func(pid int)
	// waiting runs each time Run begins to wait for a reason to stop, before it waits.
	waiting func()
	// selected runs once Run has taken its reason to stop and before it concludes.
	selected func()
	// stopAnswered runs on the control route's goroutine once the winning control stop's answer was written or failed, before Run is told.
	stopAnswered func()
	// awaitingAnswer runs in Run when it begins to wait for the winning control stop's answer, before stopServe.
	awaitingAnswer func()
	// escalating runs before the supervisor signals a worker that did not exit within its wait; the signal is sent
	// only once it returns.
	escalating func(pid int)
	// reportExpiring runs in the report timer's callback before it decides anything; it decides only once it returns.
	reportExpiring func()
	// serveEnded runs with the result of the public listener's serving loop, before Run can receive that result.
	serveEnded func(err error)
	// joining runs in a caller of finishStop that did not win, immediately before it starts to wait for the winner's
	// completion.
	joining func()
	// drainClaim runs in the pre-step of an authenticated public drain, with the pid of the lease's worker, before the
	// supervisor takes its lock to decide whether that worker takes the drain; it decides only once it returns.
	drainClaim func(pid int)
	// launchCheck runs in each start of a worker under the start fence, after the stop-marker check and before the
	// final inspection of the executable to be launched and the admission of the start; both happen only once it
	// returns.
	launchCheck func()
	// restartChooser runs once, outside every lock, with the supervisor's own restart decision; it does not block,
	// forces no preparation and changes no scheduling. The function it is given makes the decision the restart route
	// makes on this supervisor, commits nothing, and ends with the supervisor's stop.
	restartChooser func(choose func(ctx context.Context, body []byte) (workerproc.Launch, error))

	// supervisorReady exposes the initialized supervisor before serving or launching a worker.
	supervisorReady func(*shim)
	// publicationAdmission runs with the worker's pid in every publication of a worker's pid record, the provisional
	// one and the eligible one, after its evidence was taken and before it takes publishMu and its final admission;
	// no lock is held while it runs, and the publication goes on only once it returns.
	publicationAdmission func(pid int)
	// birthRecorded runs with the worker's pid inside publishMu once the birth store reported that it published that
	// worker's birth record; the publication releases publishMu only once it returns.
	birthRecorded func(pid int)
	// exitHandled runs with the worker's pid when the worker's exit watcher returns.
	exitHandled func(pid int)

	// proxyExitDelivered runs after a successful reap of a proxy child and before its Done closes.
	proxyExitDelivered func(pid int)
	// proxyStarting runs after a proxy Start was counted and before it opens a log or spawns its child.
	proxyStarting func()
	// proxyPublication observes the store result before fixation or the fixed result before the serving-version write.
	proxyPublication func(phase proxyPublicationPhase, pid int, committed bool, err error)
	// proxyStopWindow exposes the actual prerequisite entry, deadline, worker release and late-effect completion.
	proxyStopWindow func(entry, deadline time.Time, released, late <-chan struct{})
}

// hooksKey is the private context key of a testHooks value.
type hooksKey struct{}

func hooksOf(ctx context.Context) testHooks {
	hooks, _ := ctx.Value(hooksKey{}).(testHooks)
	return hooks
}

// holdExitObservation runs the exitObserved hook, if any, with the pid of a worker whose exit the system has just
// reported, before the supervisor acts on that exit.
func holdExitObservation(ctx context.Context, pid int) {
	if hook := hooksOf(ctx).exitObserved; hook != nil {
		hook(pid)
	}
}

// exitStatus mirrors Node's exit event: an exit code, or null and the signal name.
func exitStatus(state *os.ProcessState, err error) (any, any) {
	if state == nil {
		return nil, nil
	}
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return nil, signalName(status.Signal())
	}
	if err != nil && state.ExitCode() < 0 {
		return nil, nil
	}
	return state.ExitCode(), nil
}

// stop claims a signal stop, or a cancellation when signal is empty, and then runs finishStop. Run concludes through
// conclude instead; stop is the same claim and completion for a caller that holds no selection of its own.
func (s *shim) stop(signal string) {
	kind := shutdownCancelled
	if signal != "" {
		kind = shutdownSignal
	}
	s.claimShutdown(selection{kind: kind, cause: signal})
	s.finishStop()
}

// The package's own tests stop a supervisor they built without Run through stop; this reference keeps it in the
// build that leaves those tests out.
var _ = (*shim).stop

// shutdownKind names what decided the supervisor's stop.
type shutdownKind int

const (
	// shutdownCancelled is the end of Run's context, an orderly stop without stop records.
	shutdownCancelled shutdownKind = iota + 1
	// shutdownSignal is SIGTERM, SIGINT or the fixture channel's shutdown message, an orderly stop with stop records.
	shutdownSignal
	// shutdownControl is an accepted stop on the control route, an orderly stop journalled with controlStopCause.
	shutdownControl
	// shutdownFatal is a worker failure Run took from its inbox, which ends the supervisor with exit status 1.
	shutdownFatal
	// shutdownListener is a failure of the public listener itself, which ends the supervisor with exit status 1.
	shutdownListener
)

// selection is the reason Run's wait took, as Run hands it to conclude.
type selection struct {
	// kind is the reason's kind.
	kind shutdownKind
	// err is the failure the reason carries, or nil.
	err error
	// cause is the journal signal of an orderly reason, or empty.
	cause string
	// listenerRead reports that the wait itself consumed the public listener's result.
	listenerRead bool
	// listenerNoticed reports that the wait took the public listener's failure from the notice the serving loop sends
	// before it waits for its request handlers; the serving loop's result is still to be received, and it is that same
	// failure.
	listenerNoticed bool
}

// shutdownDecision is the one winning reason to stop, whose winning fields are set once under the shim's mu.
type shutdownDecision struct {
	// kind is what won the decision.
	kind shutdownKind
	// err is what Run returns, nil for an orderly stop.
	err error
	// cause is the signal field of the stop records, empty when none are written.
	cause string
	// worker is the current worker the decision captured, with its generation, or nil.
	worker *workerProc
	// ownsWorker reports that the claim moved the captured worker's termination from none to shutdown.
	ownsWorker bool
	// target is the worker whose exit deadline is the stop's: the current worker at the claim, else the worker whose
	// exit was seen and whose ending slot is not yet cleared, else the one launch admitted before the claim that
	// succeeds after it, attached at its hand-over; nil while there is none. Once set it never changes. It is distinct
	// from worker, whose stop records and termination it does not touch. Guarded by mu.
	target *workerProc
	// release is the one timer of the stop's release at its target's exit deadline, armed once that deadline is
	// installed in the write gate, and nil until then; guarded by mu.
	release *time.Timer
	// journaled is closed once the stop records were written or found unnecessary.
	journaled chan struct{}
	// released is closed once shutdown-owned disconnects may close a worker's liveness.
	released chan struct{}
	// listenerRead reports that the listener's result was received, nil included; guarded by mu.
	listenerRead bool
	// listenerErr is the listener's own failure once received, whether it won or lost; guarded by mu.
	listenerErr error
	// losses are the failures that lost to this decision, each kept once, in the order they were kept; guarded by mu.
	losses []error
	// acknowledged is closed once the winning control stop's answer was written or definitely failed, and is nil for other kinds.
	acknowledged chan struct{}
	// ackOnce closes acknowledged at most once.
	ackOnce sync.Once
	// finishing reports that a caller of finishStop runs the completion; guarded by mu.
	finishing bool
	// completed is closed once the completion has returned.
	completed chan struct{}
	// proxyFailure is the immutable incomplete proxy stop, set before released is closed, or nil.
	proxyFailure *proxyStopFailure
}

// controlStopCause is the journalled cause of a stop requested on the control route.
const controlStopCause = "control-stop"

// terminator names the one action that may end a worker's liveness and escalate, the first to claim it under mu.
type terminator int

const (
	// terminatorNone means no action has claimed the worker's end yet.
	terminatorNone terminator = iota
	// terminatorDrain is an expired public-drain bound or a failed drain answer, claimed while not stopping.
	terminatorDrain
	// terminatorExit is the exit watcher of a worker whose exit it acted on before any stop captured it.
	terminatorExit
	// terminatorShutdown is the supervisor's stop, for its captured worker and for a late-launched one.
	terminatorShutdown
	// terminatorRestart is a restart's drain action: the expiry of its deadline, or its disconnect of a worker that was
	// never published for relay. A stop that captures a worker it owns joins that end and starts none.
	terminatorRestart
)

// claimShutdown makes the selection the winning decision unless one exists, and returns the decision in force and whether this call made it.
//
// The winner's critical section freezes the cause, the error and the current worker, claims that worker's end unless
// another action owns it, inhibits every later start, eligibility, lease and drain, stops the timers, and ends the stop
// notice. Nothing in it writes a file or the journal.
func (s *shim) claimShutdown(sel selection) (*shutdownDecision, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shutdown != nil {
		return s.shutdown, false
	}
	d := &shutdownDecision{
		kind: sel.kind, err: sel.err, cause: sel.cause, worker: s.current,
		journaled: make(chan struct{}), released: make(chan struct{}), completed: make(chan struct{}),
	}
	if d.worker != nil {
		d.ownsWorker = s.claimTerminationLocked(d.worker, terminatorShutdown)
	}
	// The stop's exit-deadline target is chosen here, once: the current worker, else the worker still ending. A kill
	// of it already attempted installs its deadline in the write gate now, before the stop notice is signalled below.
	switch {
	case s.current != nil:
		d.target = s.current
	case s.ending != nil:
		d.target = s.ending
	}
	s.installStopDeadlineLocked(d)
	if sel.listenerRead {
		d.listenerRead, d.listenerErr = true, sel.err
	}
	if sel.kind == shutdownControl {
		d.acknowledged = make(chan struct{})
	}
	d.losses, s.losses = s.losses, nil
	s.shutdown, s.stopped = d, true
	s.eligible = nil
	// The inhibition withdraws the stopping worker's admission at once, before anything is journaled: from here on
	// no new lease is given for it.
	if w := d.worker; w != nil && w.res != nil {
		w.res.Retire()
	}
	for _, t := range []*time.Timer{s.respawn, s.reportTimer} {
		if t != nil {
			t.Stop()
		}
	}
	s.reportTimer = nil
	s.reportEpoch++
	// Every ticket is inert from here on, since admission refuses after the stop; none is left pending either.
	s.pendingStart, s.pendingImmediate = 0, false
	if w := d.worker; w != nil {
		w.drain.armed++
		if w.drain.timer != nil {
			w.drain.timer.Stop()
			w.drain.timer = nil
		}
		// A restart's drain deadline that has not fired ends with the stop; an escalation the restart already claimed
		// is not touched here, and the stop joins it. A Stop that prevents the callback settles its registration with
		// Run's tasks; a callback that already runs settles it itself.
		if a := w.restart; a != nil && a.deadline != nil && a.deadline.Stop() {
			s.tasks.Done()
		}
	}
	// The proxy's start admissions close in this same transition, under mu and then the owner's lock, so that no proxy
	// start is admitted once the stop has won. The stop elects itself the closer of the tick caller's barrier when
	// startup has not launched the caller yet: no caller is launched after this.
	if p := s.proxy; p != nil {
		p.closeAdmissions()
	}
	if s.proxyTickDone != nil && !s.proxyTickClaimed {
		s.proxyTickClaimed = true
		close(s.proxyTickDone)
	}
	// A launch that is still preparing or waits for the start fence ends now; whoever sees the notice ended finds the
	// decision under mu.
	s.cancelPreparation()
	return d, true
}

// finishStop carries out the winning decision once, without waiting for a launch.
//
// The first caller runs the completion on its own goroutine: the stop records, the join of an admitted pid-record
// publication outside mu, the proxy's stop (stopProxy), whose failure is kept in the decision, the release of
// shutdown-owned disconnects, and then the end of the captured worker, or the wait for the end its owner reports or
// for its observed exit. The proxy's stop precedes the release with or without a current worker, so a worker launched
// after the claim is disconnected after it too. Any later caller waits until that completion returned.
func (s *shim) finishStop() {
	s.mu.Lock()
	d := s.shutdown
	if d == nil {
		s.mu.Unlock()
		return
	}
	if d.finishing {
		s.mu.Unlock()
		if hook := hooksOf(s.lifetime).joining; hook != nil {
			hook()
		}
		<-d.completed
		return
	}
	d.finishing = true
	s.mu.Unlock()
	defer close(d.completed)
	if hook := hooksOf(s.lifetime).stopInhibited; hook != nil {
		hook()
	}
	w := d.worker
	// The stop is journaled after the captured worker's start, whose line its launch writes after releasing the lock.
	if w != nil && w.startRecorded != nil {
		<-w.startRecorded
	}
	if d.cause != "" {
		s.files.Record("supervisor-stop-requested", map[string]any{"component": "supervisor", "pid": s.pid, "startedAt": s.startedAt, "signal": d.cause})
		if w != nil {
			s.files.Record("worker-stop-requested", map[string]any{"component": "supervisor", "pid": s.pid, "child": map[string]any{"component": "worker", "pid": w.pid}, "signal": d.cause})
		}
	}
	close(d.journaled)
	// A publication admitted before the claim holds publishMu until its attempt has finished, whether or not it wrote
	// anything; every later one finds the stop and is not admitted. Taking the lock once joins the admitted attempt.
	s.publishMu.Lock()
	s.publishMu.Unlock() //nolint:staticcheck // The empty critical section is the join of an admitted publication.
	// Set before released is closed; conclude reads it after this completion returned.
	d.proxyFailure = s.stopProxy(d)
	close(d.released)
	if w == nil {
		return
	}
	if d.ownsWorker {
		s.endShutdownOwned(w, d, false)
		return
	}
	s.awaitTermination(w)
}

// claimTerminationLocked moves w's termination from none to by and reports whether it did; the caller holds mu.
func (s *shim) claimTerminationLocked(w *workerProc, by terminator) bool {
	if w.term != terminatorNone {
		return false
	}
	w.term = by
	return true
}

// terminate is the owning action's end of w: its disconnect, then the report of the outcome.
func (s *shim) terminate(w *workerProc) {
	s.disconnect(w)
	close(w.terminated)
}

// endShutdownOwned waits until d releases shutdown-owned disconnects and then terminates w, closing w's report pipe after its liveness pipe when closeReport is set.
func (s *shim) endShutdownOwned(w *workerProc, d *shutdownDecision, closeReport bool) {
	<-d.released
	s.closeLiveness(w)
	if closeReport {
		_ = w.report.Close()
	}
	s.terminate(w)
}

// awaitTermination waits for w's observed exit or for the end its owning action reports, without acting on w. Every
// owner's last wait for the exit ends once the exit was observed or at w's exit deadline, which kill stored, so this
// wait gets no budget of its own. The end of that wait and the owner's report are different moments: an owning restart
// may still close w's liveness after its wait ended, and only then closes terminated.
func (s *shim) awaitTermination(w *workerProc) {
	select {
	case <-w.waited:
	case <-w.terminated:
	}
}

// closeLiveness closes the supervisor's end of w's liveness pipe once, which the worker takes as its parent's departure.
func (s *shim) closeLiveness(w *workerProc) {
	w.liveOnce.Do(func() {
		if hook := hooksOf(s.lifetime).livenessClosing; hook != nil {
			hook(w.pid)
		}
		_ = w.live.Close()
	})
}

// keepLossLocked keeps err once as a failure that did not decide the stop, in the decision or, before one exists, in the shim; the caller holds mu.
func (s *shim) keepLossLocked(err error) {
	if d := s.shutdown; d != nil {
		d.losses = append(d.losses, err)
		return
	}
	s.losses = append(s.losses, err)
}

// noteListener records a receive of the listener's result, nil included, and keeps a non-nil result as a loss when lost is set.
func (s *shim) noteListener(err error, lost bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d := s.shutdown; d != nil {
		d.listenerRead = true
		if err != nil {
			d.listenerErr = err
		}
	}
	if err != nil && lost {
		s.keepLossLocked(err)
	}
}

// requestStop is the control route's stop callback: it claims a control stop and, when the claim wins, wakes Run without waiting.
func (s *shim) requestStop() {
	if _, won := s.claimShutdown(selection{kind: shutdownControl, cause: controlStopCause}); won {
		select {
		case s.stopRequests <- struct{}{}:
		default:
		}
	}
}

// acknowledgeStop releases Run's wait once the winning control stop's answer was written or definitely failed, and does nothing for another winner.
func (s *shim) acknowledgeStop() {
	s.mu.Lock()
	d := s.shutdown
	s.mu.Unlock()
	if d == nil || d.acknowledged == nil {
		return
	}
	d.ackOnce.Do(func() {
		if hook := hooksOf(s.lifetime).stopAnswered; hook != nil {
			hook()
		}
		close(d.acknowledged)
	})
}

// wait returns once every task has finished, every exit watcher has returned or reached the deadline that bounds its
// join, and the stop's release at its exit deadline is disarmed or has run.
//
// The tasks are joined first, in full: each is bounded, the report and drain readers by the close of the report
// descriptor and the end of the reservation, which the exit watcher's cleanup or the stop's release at its exit
// deadline does. Every kill is made by a task or by the stop's completion, which has returned before wait is called,
// so once the tasks ended every deadline is final. A watcher is then joined until the earliest of its return, its
// worker's exit deadline when a kill of it was attempted, and the stop's exit deadline when one is installed in the
// write gate; with neither deadline it is joined through its whole cleanup. A watcher whose join ended at a deadline
// is left to reap its process alone. Only the stop's deadline, by the gate's clock check, or the final closing of the
// gate, which conclude does next, refuses the writes it still makes: the expiry of a worker's own exit deadline ends
// this join and revokes nothing.
//
// The stop's release is not one of the tasks: once the watchers were joined it is disarmed while its deadline is still
// ahead, and otherwise, or when its callback already runs, its callback is joined. No lock is held while anything is
// joined.
func (s *shim) wait() {
	s.mu.Lock()
	w := s.current
	s.mu.Unlock()
	if w != nil {
		_ = w.report.Close()
	}
	s.tasks.Wait()
	s.mu.Lock()
	watching := maps.Clone(s.watchers)
	var release *time.Timer
	if d := s.shutdown; d != nil {
		release = d.release
	}
	s.mu.Unlock()
	stopAt := s.stopDeadline()
	for watched, returned := range watching {
		s.mu.Lock()
		bound := watched.deadline
		s.mu.Unlock()
		if !stopAt.IsZero() && (bound.IsZero() || stopAt.Before(bound)) {
			bound = stopAt
		}
		if bound.IsZero() {
			<-returned
			continue
		}
		timer := time.NewTimer(time.Until(bound))
		select {
		case <-returned:
		case <-timer.C:
		}
		timer.Stop()
	}
	// A Stop that prevents the callback settles its count; a deadline already reached leaves the timer to fire, and
	// its callback is joined.
	if release != nil && time.Now().Before(stopAt) && release.Stop() {
		s.releases.Done()
	}
	s.releases.Wait()
}

func (e environment) startupGeneration() *string {
	if v, ok := e.lookup("MODEL_GATEWAY_STARTUP_GENERATION"); ok {
		return &v
	}
	return nil
}

// fixtureWatch delivers the fixture channel's verdict: true for the shutdown message, false when the channel ended.
type fixtureWatch struct {
	result chan bool
	file   io.Closer
	done   chan struct{}
}

func (f fixtureWatch) close() {
	if f.file != nil {
		_ = f.file.Close()
	}
	if f.done != nil {
		<-f.done
	}
}

// watchFixtureChannel reads the test harness's channel under the test guard; outside it the descriptor is closed
// unread. The channel is never passed to the worker.
func (s *shim) watchFixtureChannel() (fixtureWatch, error) {
	file, err := openFixtureChannel(s.env)
	if err != nil || file == nil {
		return fixtureWatch{}, err
	}
	watch := fixtureWatch{result: make(chan bool, 1), file: file, done: make(chan struct{})}
	guarded := s.env.guarded()
	go func() {
		defer close(watch.done)
		stop, _ := supervisor.FixtureShutdown(file, guarded)
		watch.result <- stop
	}()
	return watch, nil
}

const (
	// proxyStopBudget is how long after the stop's entry into the proxy prerequisite its one deadline lies: ten
	// seconds for the monitor, six for the escalations and two for the exit tasks.
	proxyStopBudget = 18 * time.Second
	// proxyMonitorWait bounds one wait of the stop for the monitor's own stop, within the prerequisite's deadline.
	proxyMonitorWait = 10 * time.Second
)

// stopProxy completes the proxy prerequisite or returns the immutable incomplete-stop decision.
//
// Without a proxy monitor, which is a proxy port of zero, it returns nil at once: no hook runs and nothing is read or
// waited for. Otherwise it takes one live work reference of the stop before any effect root is sealed, fixes its entry
// and its one deadline, proxyStopBudget after the entry, and hands both, d's release and the owner's late-work barrier
// to the ProxyStopWindow hook outside every lock. Every wait below ends at that deadline at the latest.
//
// In order it closes the start admissions again; cancels the tick caller and joins it; stops the monitor on a waiter
// that ends at the earlier of the deadline and proxyMonitorWait from the call and, when that returns an error while
// time is left, initiates the escalation of every tracked lifetime and stops the monitor once more, bounded the same
// way, even when a child's failure is latched already; joins the admitted starts; initiates the escalation of every
// lifetime of the then closed set before it waits for any, and requires each to have stopped with its exit delivered.
// A nil from the monitor proves that its own work, its proxy-started appends included, was joined, and nothing about
// the children. Only then does it close noStart for the starts never reported, join every lifetime's cleanup and the
// admitted writers and results, seal the effect roots and wait until only its own reference is left, which it
// releases: the stop completed, the late-work barrier closes, and it returns nil.
//
// The first stage that fails, the monitor's only after its one retry, enters incompleteProxyStop and never returns to
// a wait; after the monitor's stage a child's failure latched before or during it is the stop's failure even when the
// monitor was joined. A tick caller that was not joined first marks the monitor stopped with a waiter that has already
// ended, which cancels the monitor's work without joining it.
func (s *shim) stopProxy(d *shutdownDecision) *proxyStopFailure {
	s.mu.Lock()
	p, m := s.proxy, s.proxyMonitor
	cancelTicks, ticks := s.proxyTickCancel, s.proxyTickDone
	s.mu.Unlock()
	if m == nil {
		return nil
	}
	// Only this stop seals the roots, and the unique completion runs it once, so the reference is granted.
	stop, ok := p.rootWork()
	entry := time.Now()
	deadline := entry.Add(proxyStopBudget)
	if hook := hooksOf(s.lifetime).proxyStopWindow; hook != nil {
		hook(entry, deadline, d.released, p.late)
	}
	if !ok {
		return s.incompleteProxyStop(&proxyWork{owner: p})
	}
	settled := p.closeAdmissions()
	cancelTicks()
	if !awaitBy(ticks, deadline) {
		ended, end := context.WithCancel(context.WithoutCancel(s.lifetime))
		end()
		_ = m.Stop(ended)
		return s.incompleteProxyStop(stop)
	}
	err := s.stopProxyMonitor(m, deadline)
	if err != nil && time.Now().Before(deadline) {
		for _, r := range p.snapshot() {
			p.beginEscalation(r, stop)
		}
		err = s.stopProxyMonitor(m, deadline)
	}
	p.mu.Lock()
	childFailed := p.failed != nil
	p.mu.Unlock()
	if err != nil || childFailed || !awaitBy(settled, deadline) {
		return s.incompleteProxyStop(stop)
	}
	runs := p.snapshot()
	for _, r := range runs {
		p.beginEscalation(r, stop)
	}
	for _, r := range runs {
		if !awaitBy(r.child.stopped, deadline) {
			return s.incompleteProxyStop(stop)
		}
		r.dispatch.Lock()
		stopped := r.outcome == proxyStopped
		r.dispatch.Unlock()
		if !stopped || !isClosed(r.child.done) {
			return s.incompleteProxyStop(stop)
		}
	}
	p.sealStarts(runs)
	for _, r := range runs {
		if !awaitBy(r.child.cleaned, deadline) {
			return s.incompleteProxyStop(stop)
		}
	}
	if !awaitBy(p.writesIdle(), deadline) || !p.quiesce(stop, deadline) {
		return s.incompleteProxyStop(stop)
	}
	stop.finish()
	return nil
}

// stopProxyMonitor stops m on a waiter that ends at the earlier of deadline and proxyMonitorWait from now.
func (s *shim) stopProxyMonitor(m *proxyrecovery.Monitor, deadline time.Time) error {
	if wait := time.Now().Add(proxyMonitorWait); wait.Before(deadline) {
		deadline = wait
	}
	ctx, cancel := context.WithDeadline(context.WithoutCancel(s.lifetime), deadline)
	defer cancel()
	return m.Stop(ctx)
}

// awaitBy waits until ch is closed or the clock reaches deadline, and reports whether ch is closed.
func awaitBy(ch <-chan struct{}, deadline time.Time) bool {
	if isClosed(ch) {
		return true
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return isClosed(ch)
	}
}

// incompleteProxyStop seals new effects and initiates all required cleanup before releasing the stop's work reference.
//
// In one section of the owner it revokes the proxy's write authority, inhibits starts, seals the effect roots, cancels
// the evidence and adopted work and freezes the failure (revokeWrites); a later call returns that same failure. While
// stopWork, the stop's live reference, still counts, it initiates the escalation of every lifetime still tracked, each
// counted under it, and registers the stop's one diagnostic, then releases stopWork exactly once. The diagnostic is
// the proxy-stop-incomplete record, which Run appends itself, outside the write gate, which may already refuse from
// the exit deadline of the stop's worker, and before the stop's release; its reference is held until that append
// attempt returned. The record carries the supervisor's identity and the outcome and, for a child whose exit could not
// be confirmed, that child's process number, its start token when it is known and the last signal actually attempted,
// when there was one; for a failure without such a child, the monitor's join, only errorType monitor-join. Nothing
// here waits for a lifetime, a start, the monitor or the late work, and no write authority is given back: work still
// counted can only finish what it entered and dispose of its processes.
func (s *shim) incompleteProxyStop(stopWork *proxyWork) *proxyStopFailure {
	p := stopWork.owner
	failure := p.revokeWrites()
	for _, r := range p.snapshot() {
		p.beginEscalation(r, stopWork)
	}
	diagnostic := stopWork.childWork()
	stopWork.finish()
	defer diagnostic.finish()
	fields := map[string]any{"component": "supervisor", "pid": s.pid, "startedAt": s.startedAt, "outcome": "stop-incomplete"}
	if failure.serial == 0 {
		fields["errorType"] = "monitor-join"
	} else {
		child := map[string]any{"component": "proxy", "pid": failure.pid}
		if failure.token != "" {
			child["startToken"] = string(failure.token)
		}
		fields["child"] = child
		if failure.lastSignal != "" {
			fields["signal"] = failure.lastSignal
		}
	}
	s.files.Record("proxy-stop-incomplete", fields)
	return failure
}
