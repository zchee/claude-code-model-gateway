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

// Package proxyrecovery keeps the configured proxy answering for one supervisor. Each Recover call is one tick of
// the source's recovery sequence (lib/process-supervision.js:1083-1199): a probe that answers resets the backoff, a
// proxy this monitor started is given its startup grace, an unexpired retry time defers, a live listener is probed
// once more on a fresh connection, and only then is an attempt recorded. A holder of the port is stopped only when a
// record of this state root establishes authority over it; a proven foreign holder halts recovery for good.
package proxyrecovery

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// State names the outcome of one recovery tick.
type State string

// The outcomes of a recovery tick. The managed outcomes keep the source's spelling. A tick that makes an attempt
// journals its outcome in that spelling. A tick that has not made an attempt journals nothing, and neither does a
// new tick after Stop. A tick whose attempt was already journaled may still return stopped when Stop arrives during
// it. ProxyDown is the unmanaged mode's only failure.
const (
	// Healthy means a probe answered.
	Healthy State = "healthy"
	// Starting means a proxy this monitor started is still inside its startup grace, or was started by this tick and
	// did not answer yet, or this tick's start failed and the attempt is retried at its retry time.
	Starting State = "starting"
	// BackingOff means the retry time of the last attempt has not come yet.
	BackingOff State = "backing-off"
	// BinaryMissing means the proxy executable is not installed.
	BinaryMissing State = "binary-missing"
	// OwnerUnknown means the holder of the bound port could not be established, or nothing grants authority over it.
	OwnerUnknown State = "owner-unknown"
	// PortOwned means the port is bound and its holder could not be resolved.
	PortOwned State = "port-owned"
	// ForeignPortOwner means a proven foreign holder owns the port; recovery is halted for the monitor's lifetime.
	ForeignPortOwner State = "foreign-port-owner"
	// PortStuck means a stopped holder did not release the port, or its stop failed without evidence that it exited.
	PortStuck State = "port-stuck"
	// Recovered means this tick started a proxy and it answered.
	Recovered State = "recovered"
	// Stopped means the monitor has been stopped.
	Stopped State = "stopped"
	// ProxyDown means the unmanaged mode's probe did not answer.
	ProxyDown State = "proxy-down"
)

// Result is the outcome of one recovery tick.
type Result struct {
	// State is the outcome.
	State State
	// PID is the process number of the proxy this monitor started, when the state concerns it.
	PID int
	// RetryAt is when the next attempt may begin, for an outcome that follows an attempt or defers to one; zero for
	// healthy, recovered, foreign-port-owner and stopped. A tick inside the startup grace may leave it zero or report
	// the last attempt's retry time.
	RetryAt time.Time
}

// Child is a proxy process this monitor started.
type Child struct {
	// Record is the process record published for the child in this state root.
	Record procinfo.Record
	// Done is closed when the child has exited.
	Done <-chan struct{}
}

// Options supplies the monitor's collaborators. Every effect on the system goes through one of them.
type Options struct {
	// Managed enables recovery. Without it the monitor only probes, and it never starts, signals, adopts or stops a
	// process.
	Managed bool
	// Port is the configured proxy port.
	Port uint16
	// Now reads the clock for grace and backoff.
	Now func() time.Time
	// Probe reports whether the proxy answers its health request on a fresh connection.
	Probe func(context.Context) bool
	// Listening reports whether a listener holds Port.
	Listening func(context.Context) (bool, error)
	// BinaryExists reports whether the proxy executable is installed.
	BinaryExists func() bool
	// Resolve classifies the holder of Port against this state root's proxy record.
	Resolve func(context.Context) (ownership.Owner, error)
	// Start starts a proxy and publishes its record. Publishing the record is the collaborator's obligation; the monitor
	// does not check it. A Start that returns an error transfers no child to the monitor, whatever Child it returns
	// beside the error. On success it returns the immutable record it published for this instance, with a positive
	// process number, and this instance's own exit channel.
	Start func(context.Context) (Child, error)
	// StopOwned stops the process that record names, on the authority of the stored record. It revalidates the whole
	// record before it signals, and it returns within its own finite bound, also when its context has no deadline.
	StopOwned func(context.Context, procinfo.Record) error
	// Recorded returns this state root's authoritative whole proxy record for the process number, or an error. For an
	// instance that Start started it returns the record Start returned; a reused process number yields a different
	// record. The monitor tells its own instance from another holder by this record alone.
	Recorded func(context.Context, int) (procinfo.Record, error)
	// WaitRelease waits, within its own finite bound, for Port to be released and reports whether it was. The bound is
	// the collaborator's obligation.
	WaitRelease func(context.Context) bool
	// Record journals one lifecycle event with its fields.
	Record func(string, map[string]any)
	// Log writes one diagnostic line when configured. A nil Log writes nothing.
	Log func(string)
}

const (
	// startupGrace is how long a proxy this monitor started is left alone, counted from the moment Start returned:
	// it may hold its port before /healthz answers.
	startupGrace = 30 * time.Second
	// initialBackoff and maximumBackoff bound the retry schedule min(30 s, 1 s * 2^(n-1))
	// (lib/process-supervision.js:1050-1051, 1102-1104).
	initialBackoff = time.Second
	maximumBackoff = 30 * time.Second
)

// stopSignal is the signal name the source journals when it asks a holder of the port to stop
// (lib/process-supervision.js:1151).
var stopSignal = func() string {
	if runtime.GOOS == "windows" {
		return "TASKKILL"
	}
	return "SIGTERM"
}()

// Monitor runs proxy recovery for one supervisor.
type Monitor struct {
	o Options
	// life is the monitor's lifetime: every tick runs on it, and Stop cancels it.
	life   context.Context
	cancel context.CancelFunc

	// mu guards the fields below. It is never held across a collaborator call.
	mu sync.Mutex
	// stopped is set by the first Stop and never cleared. A tick asks for it before each call it makes (admit), so
	// that no call is admitted after Stop.
	stopped bool
	// halted is set when a proven foreign holder owns the port.
	halted bool
	// flight is the tick in flight, or nil.
	flight *flight
	// own is the latest proxy this monitor started, or nil.
	own *ownChild
	// attempt counts the attempts since the last answer; retryAt is when the next one may begin.
	attempt int
	retryAt time.Time
	// stopping is the cleanup of the monitor's own proxy that Stop callers wait for, or nil; cleaned is set once a
	// cleanup discharged that proxy, which may come with a published error.
	stopping *flight
	cleaned  bool
}

// ownChild is a proxy this monitor started, with what has been done to it. Its whole Record, kept from its Start, is
// its identity, and its own Done, not its process number, is where its exit is observed. Its facts are this
// instance's alone and are never reset; a replacement is a new ownChild with fresh facts.
type ownChild struct {
	Child
	// since is when its Start returned.
	since time.Time
	// attempted is set when a StopOwned of its record is admitted, before the call and whatever it returns; stopped is
	// set when one returned nil, after which it is never asked to stop again. exited is set when its Done is observed
	// closed. checked is set when a release check after its stop completed, and released when one confirmed the
	// release.
	attempted, stopped, exited, checked, released bool
}

// facts are the monitor's own instance's facts as observed under mu, with present false when it has none.
type facts struct {
	present, attempted, stopped, exited, checked, released bool
}

// observe records the instance's exit when its Done is closed and returns its facts. The caller holds mu.
func (c *ownChild) observe() facts {
	if c == nil {
		return facts{}
	}
	if !c.exited && closed(c.Done) {
		c.exited = true
	}
	return facts{
		present: true, attempted: c.attempted, stopped: c.stopped, exited: c.exited, checked: c.checked,
		released: c.released,
	}
}

// flight is one piece of shared work: a tick, or the stop of the monitor's own proxy. Its result and done are
// published together under mu.
type flight struct {
	done chan struct{}
	res  Result
	err  error
}

// New validates the options and returns a monitor that has not probed anything yet.
func New(o Options) (*Monitor, error) {
	var missing []string
	need := func(ok bool, what string) {
		if !ok {
			missing = append(missing, what)
		}
	}
	need(o.Port != 0, "a port")
	need(o.Probe != nil, "a probe")
	if o.Managed {
		need(o.Now != nil, "a clock")
		need(o.Listening != nil, "a listener read")
		need(o.BinaryExists != nil, "a binary check")
		need(o.Resolve != nil, "an owner lookup")
		need(o.Start != nil, "a start")
		need(o.StopOwned != nil, "a stop")
		need(o.Recorded != nil, "a record read")
		need(o.WaitRelease != nil, "a release check")
	}
	if len(missing) > 0 {
		return nil, errors.New("proxy recovery needs " + strings.Join(missing, ", "))
	}
	life, cancel := context.WithCancel(context.Background())
	return &Monitor{o: o, life: life, cancel: cancel}, nil
}

// Recover runs one recovery tick, or joins the one in flight, and returns its result. The tick runs on the monitor's
// lifetime, not on a caller's: a caller's context bounds only that caller's wait, and when it ends Recover returns
// its error while the tick goes on for the other callers. Only Stop cancels the tick's work.
func (m *Monitor) Recover(ctx context.Context) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return Result{State: Stopped}, nil
	}
	f := m.flight
	if f == nil {
		if m.halted {
			m.mu.Unlock()
			return Result{State: ForeignPortOwner}, nil
		}
		f = &flight{done: make(chan struct{})}
		m.flight = f
		// The tick is joined by every Recover that waits for it and by Stop.
		go m.run(f)
	}
	m.mu.Unlock()
	select {
	case <-f.done:
		return f.res, nil
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

// run carries out one tick. Its result is published, the flight cleared and done closed in one section, so that
// whoever no longer sees the flight also sees it finished.
func (m *Monitor) run(f *flight) {
	res := m.tick(m.life)
	m.mu.Lock()
	f.res = res
	m.flight = nil
	close(f.done)
	m.mu.Unlock()
}

// Stop halts recovery for good and cancels its probes. Cleanup joins any tick in flight and performs the stop or
// release check still owed for the kept child. A foreign halt is not a stop. A caller whose context ends while it
// waits, to join the recovery in flight or for the stop of the monitor's own proxy, returns at once with that
// context's error, or with the published result of that work when that is ready as well.
//
// Once Stop marks the monitor stopped, a tick admits no further call of a collaborator; a call already admitted runs
// to its end, one that takes a context receiving its cancellation, and an admitted successful Start, one that returns
// no error and a positive process number, transfers the child to cleanup. The cleanup joins the tick even if the
// caller leaves, and callers join the same unfinished flight; a caller gets the published result of that flight, nil
// or the error of the stop, or its own context's error, and when both are ready either may be returned, so Stop
// returns nil only once that work has finished. When the stop of the monitor's
// own proxy fails while its exit is not observed, Stop returns the error and a later Stop tries it again; when its
// exit is already visible, the release check is made in the same cleanup and the error is returned with the cleanup
// finished. Once that stop has succeeded, or the proxy has exited, it is not signalled again, and only a release
// check still owed is made.
func (m *Monitor) Stop(ctx context.Context) error {
	m.mu.Lock()
	m.stopped = true
	m.cancel()
	if m.cleaned {
		m.mu.Unlock()
		return nil
	}
	w := m.stopping
	if w == nil {
		w = &flight{done: make(chan struct{})}
		m.stopping = w
		// The work is joined by every Stop that waits for it; a Stop that returns nil has waited for its end.
		go m.finishStop(w, m.flight)
	}
	m.mu.Unlock()
	select {
	case <-w.done:
		return w.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// finishStop joins the tick in flight, if any, and then carries out the cleanup of the monitor's own instance. Its
// outcome is published, the work cleared and done closed in one section.
func (m *Monitor) finishStop(w, tick *flight) {
	if tick != nil {
		<-tick.done
	}
	discharged, err := m.cleanup(context.WithoutCancel(m.life))
	m.mu.Lock()
	w.err = err
	m.cleaned = discharged
	m.stopping = nil
	close(w.done)
	m.mu.Unlock()
}

// cleanup carries out the sequence decide gives Stop's cleanup for the monitor's own instance
// (lib/process-supervision.js:1076-1081, 1201-1205) on a context that no waiting caller cancels. It reports whether
// the instance is discharged, and the error to publish: a stop that fails while the instance's exit is not observed
// is published and leaves the instance to the next Stop; one that fails when its exit is already visible is
// followed by the release check in this cleanup, and its error is published with the discharge. A release check that
// does not confirm the release is not an error.
func (m *Monitor) cleanup(ctx context.Context) (discharged bool, err error) {
	m.mu.Lock()
	own := m.own
	steps := decide(columnCleanup, own.observe())
	// A stop of the own instance, when the cleanup makes one, is its first step: the section that decides admits it.
	if steps[0] == actStopOwn {
		own.attempted = true
	}
	m.mu.Unlock()
	var saved error
	for _, next := range steps {
		switch next {
		case actStopOwn:
			stopErr := m.o.StopOwned(ctx, own.Record)
			m.mu.Lock()
			own.stopped = stopErr == nil
			exited := own.observe().exited
			m.mu.Unlock()
			if stopErr != nil {
				if !exited {
					return false, stopErr
				}
				saved = stopErr
			}
		case actCheckOwn:
			released := m.o.WaitRelease(ctx)
			m.mu.Lock()
			own.checked, own.released = true, released
			m.mu.Unlock()
		case actEnd:
			return true, saved
		default:
			panic(fmt.Sprintf("proxyrecovery: step %d in Stop's cleanup", next))
		}
	}
	panic("proxyrecovery: Stop's cleanup has no end")
}

// closed reports whether ch is closed. A value received from a channel that is still open is not a close.
func closed(ch <-chan struct{}) bool {
	select {
	case _, ok := <-ch:
		return !ok
	default:
		return false
	}
}

// admit reports whether a tick may make its next call. It is ordered against Stop by mu: a call admitted before Stop
// marked the monitor stopped runs to its end and Stop joins it; no call is admitted after.
func (m *Monitor) admit() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.stopped
}

// column is how the sample that decides a tick classified the port, or Stop's cleanup.
type column int

const (
	// columnFree means no listener holds the port.
	columnFree column = iota
	// columnOwn means the holder's record is the whole record kept from the monitor's own instance.
	columnOwn
	// columnOther means the holder is another process that this state root's record names.
	columnOther
	// columnUnidentified means the holder could not be identified, or nothing grants authority over it.
	columnUnidentified
	// columnCleanup means Stop's cleanup of the monitor's own instance.
	columnCleanup
)

// action is one step of a decided sequence.
type action int

const (
	// actIntent journals proxy-stop-requested for the holder of the port.
	actIntent action = iota
	// actStopHolder stops the other holder by its record.
	actStopHolder
	// actCheckHolder checks the port's release after the other holder's stop.
	actCheckHolder
	// actStopOwn stops the monitor's own instance by its whole record.
	actStopOwn
	// actCheckOwn checks the port's release after the own instance's stop.
	actCheckOwn
	// actStart starts a replacement and probes it.
	actStart
	// actUnknown finishes the attempt as owner-unknown at its retry time.
	actUnknown
	// actStuck finishes the attempt as port-stuck at its retry time.
	actStuck
	// actEnd ends Stop's cleanup and discharges the own instance.
	actEnd
)

// decide is the one place that decides whether the monitor stops, checks or starts: it returns, in order, the steps
// for the classification col given the monitor's own instance's facts f. Each case below is one state of that
// instance. A holder that is another process is first journaled, stopped and its release confirmed; the own
// instance's steps that follow are those of a free port, decided again with its facts at that moment. An
// unidentified holder is never acted on.
func decide(col column, f facts) []action {
	cell := func(free, own, cleanup []action) []action {
		switch col {
		case columnFree:
			return free
		case columnOwn:
			return own
		case columnOther:
			return append([]action{actIntent, actStopHolder, actCheckHolder}, free...)
		case columnCleanup:
			return cleanup
		default:
			return []action{actUnknown}
		}
	}
	switch {
	case !f.present:
		// The monitor has no instance of its own. No holder can match a record it does not keep, so the own column is
		// refused as unidentified.
		return cell([]action{actStart}, []action{actUnknown}, []action{actEnd})
	case f.released && !f.exited:
		// The release after its stop was confirmed, and its exit is not observed. Holding the port again after that
		// confirmation, it is refused for this attempt: the old confirmation is no evidence that the port is free now.
		return cell([]action{actStart}, []action{actStuck}, []action{actEnd})
	case f.released:
		// The release after its stop was confirmed, and its exit is observed: nothing is owed.
		return cell([]action{actStart}, []action{actStart}, []action{actEnd})
	case !f.attempted && !f.exited:
		// It runs and was never asked to stop: it is stopped by its whole record and its release checked; as the
		// holder of the port its stop is journaled first.
		return cell(
			[]action{actStopOwn, actCheckOwn, actStart},
			[]action{actIntent, actStopOwn, actCheckOwn, actStart},
			[]action{actStopOwn, actCheckOwn, actEnd},
		)
	case !f.attempted:
		// It exited on its own before any stop: it needs neither a stop nor a check.
		return cell([]action{actStart}, []action{actStart}, []action{actEnd})
	case f.exited && !f.checked:
		// It exited after a stop attempt, and no release check after that stop has completed: only the check is owed.
		return cell([]action{actCheckOwn, actStart}, []action{actCheckOwn, actStart}, []action{actCheckOwn, actEnd})
	case f.exited:
		// It exited after a stop attempt, and a release check completed without confirming the release: a tick checks
		// again, and Stop owes nothing more.
		return cell([]action{actCheckOwn, actStart}, []action{actCheckOwn, actStart}, []action{actEnd})
	case !f.stopped:
		// Its stop returned an error and its exit is not observed: the stop is made again by its whole record.
		return cell(
			[]action{actStopOwn, actCheckOwn, actStart},
			[]action{actIntent, actStopOwn, actCheckOwn, actStart},
			[]action{actStopOwn, actCheckOwn, actEnd},
		)
	case !f.checked:
		// Its stop succeeded, its exit is not observed, and no release check after that stop has completed: only the
		// check is owed, never a second stop.
		return cell([]action{actCheckOwn, actStart}, []action{actCheckOwn, actStart}, []action{actCheckOwn, actEnd})
	default:
		// Its stop succeeded, its exit is not observed, and a release check completed without confirming the release:
		// a tick checks again, and Stop owes nothing more.
		return cell([]action{actCheckOwn, actStart}, []action{actCheckOwn, actStart}, []action{actEnd})
	}
}

// stoppedResult is the result of a tick that Stop ended.
var stoppedResult = Result{State: Stopped}

func proxyChild(pid int) map[string]any { return map[string]any{"component": "proxy", "pid": pid} }

// journal records one event when the journal is configured and Stop has not been called.
func (m *Monitor) journal(name string, fields map[string]any) bool {
	if !m.admit() {
		return false
	}
	if m.o.Record != nil {
		m.o.Record(name, fields)
	}
	return true
}

// logf formats and writes one diagnostic line when Log is configured and Stop has not been called.
func (m *Monitor) logf(format string, args ...any) {
	if m.o.Log == nil || !m.admit() {
		return
	}
	m.o.Log(fmt.Sprintf("model-gateway: "+format, args...))
}

// reset starts the retry schedule again after an answer and reports whether an attempt had been made since the last one.
func (m *Monitor) reset() bool {
	m.mu.Lock()
	wasDown := m.attempt > 0
	m.attempt = 0
	m.retryAt = time.Time{}
	m.mu.Unlock()
	return wasDown
}

// finish journals the outcome of an attempt and returns it, unless Stop arrived first.
func (m *Monitor) finish(res Result) Result {
	if !m.journal("proxy-recovery-finished", map[string]any{"outcome": string(res.State)}) {
		return stoppedResult
	}
	return res
}

// tick runs one recovery tick on ctx, the monitor's lifetime. Every call it makes is admitted first, the first probe
// too: Recover starts no tick after Stop, but a tick it started just before may begin to run only after.
func (m *Monitor) tick(ctx context.Context) Result {
	if !m.admit() {
		return stoppedResult
	}
	if m.o.Probe(ctx) {
		if m.o.Managed && m.reset() {
			m.logf("proxy recovered and /healthz answers")
		}
		return Result{State: Healthy}
	}
	if !m.o.Managed {
		return m.observe(ctx)
	}
	if !m.admit() {
		return stoppedResult
	}

	now := m.o.Now()
	m.mu.Lock()
	own, retryAt := m.own, m.retryAt
	f := own.observe()
	warming := f.present && !f.exited && !f.attempted && now.Sub(own.since) < startupGrace
	m.mu.Unlock()
	if warming {
		return Result{State: Starting, PID: own.Record.PID}
	}
	if now.Before(retryAt) {
		return Result{State: BackingOff, RetryAt: retryAt}
	}

	// A live listener gets a second probe on a fresh connection before the failure is believed. A sample that cannot
	// be read may be a live listener too.
	if !m.admit() {
		return stoppedResult
	}
	live, err := m.o.Listening(ctx)
	confirm := err != nil || live
	if confirm {
		if !m.admit() {
			return stoppedResult
		}
		if m.o.Probe(ctx) {
			if m.reset() {
				m.logf("proxy recovered and /healthz answers")
			}
			return Result{State: Healthy}
		}
	}

	if !m.admit() {
		return stoppedResult
	}
	m.mu.Lock()
	m.attempt++
	n := m.attempt
	m.mu.Unlock()
	retryAt = m.o.Now().Add(min(maximumBackoff, initialBackoff<<min(n-1, 5)))
	m.mu.Lock()
	m.retryAt = retryAt
	m.mu.Unlock()
	if !m.journal("proxy-recovery-started", map[string]any{"outcome": fmt.Sprintf("attempt-%d", n)}) {
		return stoppedResult
	}
	m.logf("proxy /healthz unavailable; restart attempt %d", n)

	if !m.admit() {
		return stoppedResult
	}
	if !m.o.BinaryExists() {
		return m.finish(Result{State: BinaryMissing, RetryAt: retryAt})
	}
	// The sample taken now decides what the tick does with the port.
	if !m.admit() {
		return stoppedResult
	}
	bound, err := m.o.Listening(ctx)
	if err != nil {
		return m.finish(Result{State: OwnerUnknown, RetryAt: retryAt})
	}
	col, holder, refusal := m.classify(ctx, bound, retryAt)
	if !confirm && (col == columnOwn || col == columnOther) {
		// A listener appeared after the first sample. Confirm the miss, then check that the same record still
		// establishes authority; neither the pre-probe record nor a miss authorizes acting on a changed holder.
		if !m.admit() {
			return stoppedResult
		}
		if m.o.Probe(ctx) {
			_ = m.reset()
			res := m.finish(Result{State: Healthy})
			if res.State == Healthy {
				m.logf("proxy recovered and /healthz answers")
			}
			return res
		}
		freshCol, freshHolder, freshRefusal := m.classify(ctx, true, retryAt)
		if freshRefusal.State != "" {
			refusal = freshRefusal
		} else if freshCol != col || freshHolder != holder {
			refusal = Result{State: OwnerUnknown, RetryAt: retryAt}
		}
	}
	switch refusal.State {
	case "":
		return m.act(ctx, col, holder, retryAt)
	case Stopped:
		return stoppedResult
	}
	return m.finish(refusal)
}

// observe finishes an unmanaged tick whose first probe did not answer: a live listener is probed once more, and
// nothing else is asked.
func (m *Monitor) observe(ctx context.Context) Result {
	if m.o.Listening == nil {
		return Result{State: ProxyDown}
	}
	if !m.admit() {
		return stoppedResult
	}
	live, err := m.o.Listening(ctx)
	if err != nil || live {
		if !m.admit() {
			return stoppedResult
		}
		if m.o.Probe(ctx) {
			return Result{State: Healthy}
		}
	}
	if !m.admit() {
		return stoppedResult
	}
	return Result{State: ProxyDown}
}

// classify classifies the port by the sample that decides the tick (lib/process-supervision.js:1116-1145). A bound
// holder that the lookup names as this state root's, with a positive process number, is looked up by its record; it
// is the monitor's own instance only when that record is the whole record kept from its Start, whatever its Done
// shows, and another holder when the record names that process. It returns the column and the other holder's record,
// or the refusal to finish the tick with, or stopped.
func (m *Monitor) classify(ctx context.Context, bound bool, retryAt time.Time) (column, procinfo.Record, Result) {
	if !bound {
		return columnFree, procinfo.Record{}, Result{}
	}
	if !m.admit() {
		return 0, procinfo.Record{}, stoppedResult
	}
	owner, err := m.o.Resolve(ctx)
	if err != nil {
		return columnUnidentified, procinfo.Record{}, Result{}
	}
	switch owner.Class {
	case ownership.Ours:
	case ownership.Foreign:
		m.mu.Lock()
		m.halted = true
		m.mu.Unlock()
		return 0, procinfo.Record{}, Result{State: ForeignPortOwner}
	case ownership.PortOwned, ownership.Unowned:
		// A completed lookup that names no holder of a port the sample saw bound.
		return 0, procinfo.Record{}, Result{State: PortOwned, RetryAt: retryAt}
	default:
		return columnUnidentified, procinfo.Record{}, Result{}
	}
	if owner.PID <= 0 {
		return columnUnidentified, procinfo.Record{}, Result{}
	}
	if !m.admit() {
		return 0, procinfo.Record{}, stoppedResult
	}
	record, err := m.o.Recorded(ctx, owner.PID)
	if err != nil || record.PID != owner.PID {
		return columnUnidentified, procinfo.Record{}, Result{}
	}
	m.mu.Lock()
	own := m.own != nil && m.own.Record == record
	m.mu.Unlock()
	if own {
		return columnOwn, procinfo.Record{}, Result{}
	}
	return columnOther, record, Result{}
}

// act carries out the sequence decide gives the tick for col, holder being the other holder's record. Before each
// call one section orders it against Stop, observes the own instance's exit, selects the sequence where it is
// decided, and marks an admitted stop of the own instance as attempted; no collaborator runs in that section. The
// sequence is decided when the tick reaches the table, again for the own instance's steps after the journal of its
// stop (without journaling again), and again as for a free port after the other holder's release is confirmed. Each
// call's outcome decides how the sequence goes on: a stop that fails while the instance's exit is not observed, or a
// release that is not confirmed, finishes the attempt as port-stuck and starts nothing; a free port is no evidence
// that a process exited.
func (m *Monitor) act(ctx context.Context, col column, holder procinfo.Record, retryAt time.Time) Result {
	stuck := Result{State: PortStuck, RetryAt: retryAt}
	m.mu.Lock()
	own := m.own
	m.mu.Unlock()
	var steps []action
	decided, dropIntent := false, false
	for {
		m.mu.Lock()
		if m.stopped {
			m.mu.Unlock()
			return stoppedResult
		}
		f := own.observe()
		if !decided {
			steps, decided = decide(col, f), true
			if dropIntent && len(steps) > 0 && steps[0] == actIntent {
				steps = steps[1:]
			}
		}
		next := steps[0]
		steps = steps[1:]
		if next == actStopOwn {
			own.attempted = true
		}
		m.mu.Unlock()

		switch next {
		case actIntent:
			if m.o.Record != nil {
				pid := holder.PID
				if col == columnOwn {
					pid = own.Record.PID
				}
				m.o.Record("proxy-stop-requested", map[string]any{"child": proxyChild(pid), "signal": stopSignal})
			}
			if col == columnOwn {
				// The own instance's exit is observed again when its stop is admitted.
				decided, dropIntent = false, true
			}
		case actStopHolder:
			if m.o.StopOwned(ctx, holder) != nil {
				return m.finish(stuck)
			}
		case actCheckHolder:
			if !m.o.WaitRelease(ctx) {
				return m.finish(stuck)
			}
			// The other holder's check settles nothing of the own instance: its steps are those of a free port.
			col, decided = columnFree, false
		case actStopOwn:
			err := m.o.StopOwned(ctx, own.Record)
			m.mu.Lock()
			own.stopped = err == nil
			exited := own.observe().exited
			m.mu.Unlock()
			if err != nil && !exited {
				return m.finish(stuck)
			}
		case actCheckOwn:
			released := m.o.WaitRelease(ctx)
			m.mu.Lock()
			stopped := m.stopped
			switch {
			case released:
				own.checked, own.released = true, true
			case !stopped:
				own.checked = true
			}
			// A check that did not confirm the release after Stop was called may have been cut short by Stop's
			// cancellation, so it is not counted as made: Stop's cleanup makes it if none has completed.
			m.mu.Unlock()
			if !released {
				if stopped {
					return stoppedResult
				}
				return m.finish(stuck)
			}
		case actStart:
			return m.start(ctx, retryAt)
		case actUnknown:
			return m.finish(Result{State: OwnerUnknown, RetryAt: retryAt})
		case actStuck:
			return m.finish(stuck)
		default:
			panic(fmt.Sprintf("proxyrecovery: step %d in a tick", next))
		}
	}
}

// start starts a proxy onto the free port and probes it (lib/process-supervision.js:1162-1196); act has admitted
// the Start. A proxy that it returns without an error and with a positive process number is the monitor's own, with
// fresh facts, even when Stop arrived meanwhile, so that Stop stops it. A Start that fails or returns no process
// transfers no child, starts no grace and leaves the previous instance as it is; it is reported as starting with the
// attempt's retry time and no process number, and retried at that time.
func (m *Monitor) start(ctx context.Context, retryAt time.Time) Result {
	child, err := m.o.Start(ctx)
	if err != nil || child.Record.PID <= 0 {
		return m.finish(Result{State: Starting, RetryAt: retryAt})
	}
	pid := child.Record.PID
	// The proxy is the monitor's own from here: Stop's cleanup, which joins this tick, stops it. The section that
	// publishes it also asks for Stop, so that after Stop the tick calls nothing more, not even the clock.
	own := &ownChild{Child: child}
	m.mu.Lock()
	m.own = own
	stopped := m.stopped
	m.mu.Unlock()
	if stopped {
		return stoppedResult
	}
	startedAt := m.o.Now()
	m.mu.Lock()
	own.since = startedAt
	m.mu.Unlock()
	if !m.journal("proxy-started", map[string]any{"child": proxyChild(pid)}) {
		return stoppedResult
	}
	if !m.admit() {
		return stoppedResult
	}
	if m.o.Probe(ctx) {
		_ = m.reset()
		res := m.finish(Result{State: Recovered, PID: pid})
		if res.State == Recovered {
			m.logf("proxy recovered and /healthz answers")
		}
		return res
	}
	res := m.finish(Result{State: Starting, PID: pid, RetryAt: retryAt})
	if res.State == Starting {
		m.logf("proxy restart started; /healthz does not answer yet")
	}
	return res
}
