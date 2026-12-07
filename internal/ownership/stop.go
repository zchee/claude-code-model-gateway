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

package ownership

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// terminateGrace is how long a terminated process has to exit before it is killed (lib/process-supervision.js:13,
	// :655).
	terminateGrace = 3 * time.Second
	// exitPoll is the pause between two checks for an exit (lib/process-supervision.js:906).
	exitPoll = 50 * time.Millisecond
	// killSettle is how long a killed process has to disappear before the stop reports it still running.
	killSettle = 2 * time.Second
	// callerDeadlineGrace is how long past the caller's reported deadline a wait for the record lock that ended at
	// that deadline still watches the caller's context before its result is classified. It gives the caller's own
	// timer for the same instant time to report the caller's end; it never extends the wait for the lock.
	callerDeadlineGrace = 25 * time.Millisecond
)

// processHandle is the reference through which the built-in delivery signals one process.
type processHandle interface {
	signal(sig syscall.Signal) error
	close() error
}

// errProcessGone means the process a handle names no longer exists.
var errProcessGone = errors.New("process already gone")

// errReplaced means the stored record changed between the decision and the signal.
var errReplaced = errors.New("the stored record was replaced")

// errExitUnconfirmed means the process was signalled and neither its exit nor its survival could be established.
var errExitUnconfirmed = errors.New("neither the exit nor the survival of the signalled process could be established")

// errForeignEvidence refuses the built-in delivery on evidence that does not come from the native probe: a handle
// would act on a real process number that the supplied evidence may not describe.
var errForeignEvidence = errors.New("the built-in signal delivery acts only on the native probe's evidence; a supplied Processes needs a supplied Signal")

// verdict is what one decision sample shows about the recorded process.
type verdict int

const (
	// owned: the sample shows the recorded process and, where the role needs it, the listener agrees.
	owned verdict = iota
	// gone: the number no longer exists.
	gone
	// ended: the number holds another lifetime, so the recorded process has exited.
	ended
	// refused: the evidence is unreadable or contradicts the record.
	refused
)

// stopper ends the process one stored record names. The stored record, read once at the start, is the authority
// for every decision; it is read again under the store's exclusion immediately before each signal, and a record
// replaced in between cancels the signal.
type stopper struct {
	a      Authority
	ctx    context.Context
	name   string
	stored procinfo.Record
	// budget is the probe budget of NativeProbe, read once when the stop starts. It bounds each wait for the record
	// lock and each observation, never the stop as a whole.
	budget time.Duration
	// lastSignal is the most recent signal call's error, kept for the report of a process that stayed.
	lastSignal error
	// attempted lists the signals whose delivery was attempted, in order. Delivery itself is never established: only
	// the exit is.
	attempted []syscall.Signal
	// exact makes every comparison with the expected record a comparison of the whole record: the stored record read at
	// the start and the one removed at the retirement must equal it in every field, not only in process number,
	// generation and start token. The check before each signal compares the whole stored record either way.
	exact bool
	// admit, when not nil, is the caller's condition, consulted under the store's exclusion after the check before each
	// signal has found the stored record unchanged. Its refusal, or the caller's end at that point, prevents the signal.
	admit func(context.Context) error
}

// matches reports whether stored is the record the stop expects: the whole record in exact mode, its process number,
// generation and start token otherwise.
func (s *stopper) matches(stored, expected procinfo.Record) bool {
	if s.exact {
		return stored == expected
	}
	return sameRecord(stored, expected)
}

// attemptedText says which signals the stop attempted, for an error that reports what it had done.
func (s *stopper) attemptedText() string {
	switch len(s.attempted) {
	case 0:
		return "nothing was signalled"
	case 1:
		return "the terminate was attempted"
	}
	return "the terminate and the kill were attempted"
}

// signalName names a signal of the stop in an error.
func signalName(sig syscall.Signal) string {
	if sig == syscall.SIGKILL {
		return "kill"
	}
	return "terminate"
}

// acquisition returns the context for one wait on the record lock: the caller's, ending at the earlier of the
// caller's reported deadline and the probe budget from now on a timer of its own, so that no wait for the store
// outlasts one probe interval, a later caller deadline does not extend it, and a caller that never reports its passed
// deadline does not leave it waiting. Each wait takes its own; the caller cancels it when that wait returns. limit is
// the probe budget's end for that wait, the cap of every pause awaitCallerEnd makes after it.
func (s *stopper) acquisition() (ctx context.Context, cancel context.CancelFunc, limit time.Time) {
	limit = time.Now().Add(s.budget)
	ctx, cancel = timedChild(s.ctx, limit)
	return ctx, cancel, limit
}

// awaitCallerEnd runs after a wait for the record lock has ended, before its result is classified. The wait ends at
// the caller's reported deadline on a timer of its own, and the caller's context reports the same deadline on another,
// so the wait can end while the caller's Err is still nil; classified at once, a wait that the caller's deadline ended
// would be reported as a busy store. When err is the end of such a wait, the caller's Err is nil, its reported
// deadline is earlier than limit, the wait's cap from the probe budget, and that deadline has been reached, it waits
// for the caller's Done until callerDeadlineGrace past the reported deadline, never past limit, and not at all when
// that instant has passed: a reported deadline that passed long before, or a budget that ended first, adds no delay.
// The lock is not held and not tried again, and nothing is read or written meanwhile; the caller's Err, read once
// afterwards by unavailable, decides between the caller's error and the busy store.
func (s *stopper) awaitCallerEnd(err error, limit time.Time) {
	if !errors.Is(err, errLockWait) || s.ctx.Err() != nil {
		return
	}
	reported, ok := s.ctx.Deadline()
	if !ok || !reported.Before(limit) || time.Now().Before(reported) {
		return
	}
	end := reported.Add(callerDeadlineGrace)
	if limit.Before(end) {
		end = limit
	}
	remaining := time.Until(end)
	if remaining <= 0 {
		return
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-s.ctx.Done():
	case <-timer.C:
	}
}

// observe makes one observation of the recorded process through the stop's evidence, under its own context that ends
// at the earlier of the caller's reported deadline and the probe budget from now, on a timer of its own, and is
// cancelled as soon as the observation returns. Only the observation is bounded, never a pause between two of them.
// An answer that came once that bound had passed, by its context or by the clock, is replaced by late and the bound's
// error, so that a late answer is never taken for an exit, an absence or a fresh sample, while a diagnostic still
// names the timeout.
func observe[T any](s *stopper, late T, look func(context.Context, Processes) (T, error)) (T, error) {
	ctx, cancel := timedChild(s.ctx, time.Now().Add(s.budget))
	defer cancel()
	deadline, _ := ctx.Deadline()
	v, err := look(ctx, s.a.processes())
	if ctxErr := ctx.Err(); ctxErr != nil {
		return late, ctxErr
	}
	if !time.Now().Before(deadline) {
		return late, context.DeadlineExceeded
	}
	return v, err
}

// unavailable turns an error of a store operation of the stop into the stop's result when the operation could not
// take the record lock. A wait whose own bound expired, or a lock that was held when it must not be waited for,
// means another operation kept the lock: the result matches errRecordsBusy. A wait that the caller's context ended
// matches the caller's error; a waiting acquisition that ended at the caller's reported deadline has first given the
// caller time to report that end (awaitCallerEnd). In both cases nothing was read or changed, and the text says so
// after what, which names the step and what the stop had done. Any other error, one that came after the lock was
// taken, is returned as nil here so that the caller reports it as the failure it is. No result matches ErrNotOwned or
// ErrStillRunning.
func (s *stopper) unavailable(err error, what string) error {
	switch {
	case !errors.Is(err, errLockWait) && !errors.Is(err, errRecordsBusy):
		return nil
	case s.ctx.Err() != nil:
		return fmt.Errorf("record %s: %s, but the context ended before the record lock was free, so the record was not touched and is kept as it was: %w", s.name, what, s.ctx.Err())
	}
	return fmt.Errorf("record %s: %s, but %w, so the record was not touched and is kept as it was", s.name, what, errRecordsBusy)
}

func (a Authority) stop(ctx context.Context, name string, expected procinfo.Record, exact bool, admit func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.Records.validate(name); err != nil {
		return err
	}
	if a.Signal == nil && !nativeEvidence(a.Processes) {
		return errForeignEvidence
	}
	if expected.StartToken == "" {
		return fmt.Errorf("%w: the expected record %s has no start token", ErrNotOwned, name)
	}
	s := &stopper{a: a, ctx: ctx, name: name, budget: a.NativeProbe().Timeout(), exact: exact, admit: admit}
	stored, err := s.load()
	if failed := s.unavailable(err, "its record was to be read and nothing was signalled"); failed != nil {
		return failed
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err != nil {
		return fmt.Errorf("%w: record %s: %w", ErrNotOwned, name, err)
	}
	if !s.matches(stored, expected) {
		if exact {
			return fmt.Errorf("%w: record %s differs from the expected record", ErrNotOwned, name)
		}
		return fmt.Errorf("%w: record %s names another process, generation or start token than expected", ErrNotOwned, name)
	}
	s.stored = stored
	if done, err := s.escalate(syscall.SIGTERM); done || err != nil {
		return err
	}
	exited, err := s.awaitExit(time.Now().Add(terminateGrace))
	if err != nil {
		return err
	}
	if !exited {
		// The kill is its own decision, on samples taken when the grace has ended.
		if done, err := s.escalate(syscall.SIGKILL); done || err != nil {
			return err
		}
		if exited, err = s.awaitExit(time.Now().Add(killSettle)); err != nil {
			return err
		}
	}
	if exited {
		return s.retire()
	}
	return s.finalOutcome()
}

// load reads the stored record at the start, waiting for the record lock no longer than one acquisition allows.
func (s *stopper) load() (procinfo.Record, error) {
	acquisition, cancel, limit := s.acquisition()
	defer cancel()
	stored, err := s.a.Records.load(acquisition, s.name)
	s.awaitCallerEnd(err, limit)
	return stored, err
}

// finalOutcome judges a process that the exit polls did not see go, on one last sample: a confirmed exit (the number
// is gone or holds another lifetime) is a stop and retires the record; the same lifetime still running is
// ErrStillRunning; anything less is an error that claims neither, and the record is kept for the next attempt.
func (s *stopper) finalOutcome() error {
	id, err := observe(s, procinfo.Identity{}, func(ctx context.Context, p Processes) (procinfo.Identity, error) {
		return p.Identity(ctx, s.stored.PID)
	})
	if ctxErr := s.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return s.retire()
	case err != nil:
		return fmt.Errorf("process %d of record %s: %w: its final sample is unreadable", s.stored.PID, s.name, errExitUnconfirmed)
	case id.StartToken == "":
		return fmt.Errorf("process %d of record %s: %w: its final sample has no start token", s.stored.PID, s.name, errExitUnconfirmed)
	case id.StartToken != s.stored.StartToken:
		return s.retire()
	}
	if s.lastSignal != nil {
		// The signal call's error is text only, so the result never matches a sentinel the call might have wrapped.
		return fmt.Errorf("%w: process %d is still running after the kill (last signal call: %s)", ErrStillRunning, s.stored.PID, s.lastSignal.Error())
	}
	return fmt.Errorf("%w: process %d is still running after the kill", ErrStillRunning, s.stored.PID)
}

// escalate decides on two fresh samples whether sig may be sent, then sends it. It reports done when the recorded
// process turned out to be gone, in which case the record has been retired.
//
// With the built-in delivery, the process handle is opened before the second sample and the signal goes through it.
// On Linux that is a pidfd, so the signal reaches only the process the second sample described, unless pidfd_open
// answers ENOSYS and the number is used instead (see openProcess); elsewhere it is the number, and the two samples
// only narrow the window in which it could be reused.
func (s *stopper) escalate(sig syscall.Signal) (done bool, err error) {
	if v, why, _, err := s.decide(); err != nil || v != owned {
		return s.conclude(v, why, err)
	}
	var handle processHandle
	if s.a.Signal == nil {
		handle, err = openProcess(s.stored.PID)
		if errors.Is(err, errProcessGone) {
			return true, s.retire()
		}
		if err != nil {
			return false, err
		}
		defer func() { _ = handle.close() }()
	}
	v, why, sample, err := s.decide()
	if err != nil || v != owned {
		return s.conclude(v, why, err)
	}
	// The decision is only as fresh as the samples just taken, so the final check never waits: a record lock held by
	// another operation refuses the signal instead of letting it fire on a decision that has gone stale meanwhile.
	// The check reads only the authoritative file and repairs nothing. The signal call runs under the lock.
	//
	// With a condition, its refusal is kept in admission and the caller's end at that point in callerErr and
	// callerCause, so that they are classified by what happened before any search of the lock's error chain, which a
	// refusal's cause could match. The caller's error and cause are only kept under the lock, never formatted there:
	// formatting runs their own methods, which could wait for an operation that needs the exclusion this stop holds.
	var admission, callerErr, callerCause error
	err = s.a.Records.locked(s.ctx, false, func(dir *atomicfile.Dir) error {
		if !stillStored(dir, s.name, s.stored) {
			return errReplaced
		}
		if s.admit != nil {
			admission, callerErr, callerCause = s.admitted(sig)
			if callerErr != nil {
				return callerErr
			}
			if admission != nil {
				return admission
			}
		} else if err := s.ctx.Err(); err != nil {
			return err
		}
		// Success is judged by the exit, not by the signal call: a call that fails because the process has just gone
		// is a stop, and a call that succeeds while the process stays is not.
		s.attempted = append(s.attempted, sig)
		if s.a.Signal != nil {
			s.lastSignal = s.a.Signal(s.ctx, sample, sig)
		} else {
			s.lastSignal = handle.signal(sig)
		}
		return nil
	})
	// The caller's end was decided under the lock; only its diagnostic is built here, from the values kept then.
	if callerErr != nil {
		return false, fmt.Errorf("record %s: the %s was due and was not sent because the caller ended; %s: %w: %w", s.name, signalName(sig), s.attemptedText(), callerErr, callerCause)
	}
	if admission != nil {
		return false, admission
	}
	if errors.Is(err, errReplaced) {
		return false, fmt.Errorf("%w: record %s was replaced before the %v", ErrNotOwned, s.name, sig)
	}
	if failed := s.unavailable(err, fmt.Sprintf("the %s was due and was not sent; %s", signalName(sig), s.attemptedText())); failed != nil {
		return false, failed
	}
	return false, err
}

// admitted consults the stop's condition before sig, synchronously and with the caller's own context, then checks
// that context, whatever the condition answered. A caller that has ended wins: its error and its cause are returned
// as they are, unformatted, and veto is nil. Otherwise a refusal is returned as veto, an *EffectVetoedError holding
// the condition's error unchanged. All nil admits the signal. Nothing is signalled here, and a prevented signal is not
// recorded as attempted.
func (s *stopper) admitted(sig syscall.Signal) (veto, ctxErr, cause error) {
	refusal := s.admit(s.ctx)
	if ctxErr = s.ctx.Err(); ctxErr != nil {
		return nil, ctxErr, context.Cause(s.ctx)
	}
	if refusal != nil {
		return &EffectVetoedError{Name: s.name, Signal: sig, Cause: refusal}, nil, nil
	}
	return nil, nil, nil
}

// nativeEvidence reports whether p is the native probe, the only evidence the built-in delivery may act on.
func nativeEvidence(p Processes) bool {
	switch p.(type) {
	case nil, procinfo.Probe:
		return true
	}
	return false
}

// conclude turns a decision other than owned into the stop's result.
func (s *stopper) conclude(v verdict, why string, err error) (bool, error) {
	switch {
	case err != nil:
		return false, err
	case v == gone || v == ended:
		return true, s.retire()
	}
	return false, fmt.Errorf("%w: process %d of record %s: %s", ErrNotOwned, s.stored.PID, s.name, why)
}

// decide takes one identity sample of the recorded number and judges it against the stored record; for a supervisor
// or proxy record it also asks the record's port, which must be held by that process alone. It returns the sample
// so that the signal is handed exactly the identity it was decided on.
func (s *stopper) decide() (verdict, string, procinfo.Identity, error) {
	id, err := observe(s, procinfo.Identity{}, func(ctx context.Context, p Processes) (procinfo.Identity, error) {
		return p.Identity(ctx, s.stored.PID)
	})
	if ctxErr := s.ctx.Err(); ctxErr != nil {
		return refused, "", procinfo.Identity{}, ctxErr
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return gone, "", id, nil
	case err != nil:
		return refused, fmt.Sprintf("its sample is unreadable: %v", err), id, nil
	case id.StartToken == "":
		return refused, "the live process has no readable start token", id, nil
	case id.StartToken != s.stored.StartToken:
		return ended, "", id, nil
	}
	if why := contradiction(s.stored, id); why != "" {
		return refused, why, id, nil
	}
	if !listenerDecides(s.stored.Role) {
		return owned, "", id, nil
	}
	l, err := observe(s, procinfo.Listener{State: procinfo.ListenerTimedOut}, func(ctx context.Context, p Processes) (procinfo.Listener, error) {
		return p.ListenerEvidence(ctx, s.stored.Port)
	})
	if ctxErr := s.ctx.Err(); ctxErr != nil {
		return refused, "", procinfo.Identity{}, ctxErr
	}
	// A caller that is still live leaves a deadline error to the observation's own bound or to a tighter one the
	// evidence applied; whichever ended it, the observation timed out and the diagnostic says so.
	if errors.Is(err, context.DeadlineExceeded) || l.State == procinfo.ListenerTimedOut {
		return refused, fmt.Sprintf("the observation of its port :%d timed out before it showed the port held by it alone (%s)", s.stored.Port, procinfo.ListenerTimedOut), id, nil
	}
	if err != nil || l.State != procinfo.ListenerIdentified || l.PID != s.stored.PID {
		return refused, fmt.Sprintf("its port :%d is not held by it alone (%s)", s.stored.Port, l.State), id, nil
	}
	return owned, "", id, nil
}

// awaitExit checks for the exit until deadline, pausing between checks; it reports whether the number is gone. A
// number that is still alive may already hold another process: the next decision tells. Each check is bounded as an
// observation, and a check whose bound expired is not an exit; deadline, the grace or the settle period after the
// kill, is never shortened by the probe budget.
func (s *stopper) awaitExit(deadline time.Time) (bool, error) {
	for {
		alive, err := observe(s, false, func(ctx context.Context, p Processes) (bool, error) { return p.Alive(ctx, s.stored.PID) })
		if ctxErr := s.ctx.Err(); ctxErr != nil {
			return false, ctxErr
		}
		if err == nil && !alive {
			return true, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false, nil
		}
		if err := s.a.wait(s.ctx, min(exitPoll, remaining)); err != nil {
			return false, err
		}
	}
}

// retire removes the stored record of a process that is gone, unless it has been replaced since.
//
// The wait for the record lock is bounded as every wait of the stop is, by an acquisition of its own. Every error says
// that the process is gone and which signals were attempted. A lock still held at the bound, or a caller's context
// that ended first, left the record untouched, and the error says that it is kept (matching errRecordsBusy, or the
// caller's error; a wait that ended at the caller's reported deadline first gives the caller time to report that end,
// as awaitCallerEnd says). An error from the removal itself, a partial one included, is carried as such. No error
// matches ErrNotOwned or ErrStillRunning.
func (s *stopper) retire() error {
	acquisition, cancel, limit := s.acquisition()
	defer cancel()
	_, err := s.a.Records.removeIf(acquisition, s.name, s.stored, s.matches)
	if err == nil {
		return nil
	}
	s.awaitCallerEnd(err, limit)
	what := fmt.Sprintf("process %d is gone and %s", s.stored.PID, s.attemptedText())
	if failed := s.unavailable(err, what); failed != nil {
		return failed
	}
	// The lock was held, so the error came from the removal itself: a record whose mirror could not be removed after
	// its authoritative file was is reported as that partial removal, never as a record left intact.
	return fmt.Errorf("record %s: %s, but removing its record did not complete: %w", s.name, what, err)
}
