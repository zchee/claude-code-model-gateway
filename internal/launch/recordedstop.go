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

package launch

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// errRecordReplaced is the result of a stop that found the stored record naming another process number, generation
// or start token than the original expected record, the same process number with another generation or start token
// included. Nothing was signalled.
var errRecordReplaced = errors.New("the stored record names another publication than the expected one")

// errExitUnconfirmed is the result of a stop that obtained no proof within its observation deadline that the original
// expected lifetime is gone. Nothing was signalled.
var errExitUnconfirmed = errors.New("the exit of the expected process was not confirmed")

// recordedStop is the common recorded-stop helper of the replace-stop of a start and of the command stop. It acts
// only on the original expected record the caller selected (for a supervisor of this state root, the record of the
// classification on which the decision to stop was taken, or the first usable record when the port had no holder);
// a record read later may confirm, reject or retire that record, and never makes another publication the target.
// It sends no signal of its own: Stop is the only kill primitive.
//
// Every observation it makes against a deadline (an identity sample, a pause, a connect probe, a record read and a
// conditional removal) is given one observation context derived from the caller's context with that absolute
// deadline. After every call the caller's context is checked first and the deadline second, before the call's result
// is interpreted and before the next operation starts: an ended caller context returns the caller's error, never a
// release, an exit or a success, and a result that returns after the deadline is not an in-budget result, even a nil
// one. The deadline is judged by the clock as well as by the observation context: no sample, probe, record read or
// removal starts at or after it. A step entered with a caller context that has already ended returns the caller's
// error and makes no call at all.
type recordedStop struct {
	// Port is the supervisor's public port: every failure text names it, and the release wait probes it on loopback.
	Port uint16
	// StableCommand is the executable path the remedy of a port that was not released names.
	StableCommand string
	// Processes samples the identity of the expected process number; production passes the Authority's own probe.
	Processes ownership.Processes
	// Warn receives the retirement notice when a stale guardian record is retired; nil discards it.
	Warn io.Writer
	// Stop asks for the stop of the process the record name names, expected being the record the caller expects
	// there; production passes ownership.Authority.Stop, and nothing else signals.
	Stop func(ctx context.Context, name string, expected procinfo.Record) error
	// Read reads the record name, its lock wait ending with ctx; production passes ownership.Store.ReadContext.
	Read func(ctx context.Context, name string) (procinfo.Record, error)
	// RemoveIf removes the record name only while it names the expected process number, generation and start token,
	// its lock wait ending with ctx; production passes ownership.Store.RemoveIfContext.
	RemoveIf func(ctx context.Context, name string, expected procinfo.Record) (removed bool, err error)
	// Dial connects to address over network until ctx ends; production passes (*net.Dialer).DialContext of a zero
	// Dialer.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
	// Wait pauses for d, or until ctx ends, when it returns ctx's error.
	Wait func(ctx context.Context, d time.Duration) error
	// Requested records the controller's intent to ask Stop about the supervisor record expected. It is called
	// immediately before that request and only then: never for a supervisor whose listener is closed, for which no
	// request is made.
	Requested func(expected procinfo.Record)
}

// replace stops the supervisor a start replaces. exp is the original expected supervisor record, taken from the
// settled reading on which the plan chose to replace, or the zero record when that reading held no usable record, in
// which case nothing is stopped and the result is a success. validation is the owner of the public port that the
// replace-stop resolved again only to check its authority, of class Ours or Unowned; a record from it never becomes
// the target.
//
// Ours: validation's record must name exp's process number, generation and start token, else the result is the
// replaced-record failure with nothing requested. Otherwise Requested(exp) and then Stop(ctx, "guardian", exp); a Stop
// error is the failure that stopFailure gives for it. Unowned: the supervisor record is read once under the
// observation context that ends at deadline, for comparison only. Another usable publication is the replaced-record
// failure at once; the same publication or a confirmed absence enters closedListener for exp with the same
// deadline; any other read error is the unfinished failure with that error.
//
// The result is the failure text without its prefix and final period, or the empty string after a success; the error
// is the caller's context error when the caller's context ended, and nil otherwise.
func (s recordedStop) replace(ctx context.Context, exp procinfo.Record, validation ownership.Owner, deadline time.Time) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// The settled reading held no usable record: nothing was selected, and the validation's record is never adopted
	// in its place.
	if exp == (procinfo.Record{}) {
		return "", nil
	}
	switch validation.Class {
	case ownership.Ours:
		// Neither the port nor the process number preserves the chosen publication: a holder that is another
		// publication, one reusing the number included, is refused before any intent is recorded.
		if !samePublication(validation.Record, exp) {
			return stopFailure(guardianRecord, s.Port, exp.PID, errRecordReplaced), nil
		}
		s.Requested(exp)
		if err := ctx.Err(); err != nil {
			return "", err
		}
		err := s.Stop(ctx, guardianRecord, exp)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if err != nil {
			// Matching the error against the sentinels can itself take time: the caller is checked again before
			// the failure is reported.
			failure := stopFailure(guardianRecord, s.Port, exp.PID, err)
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", ctxErr
			}
			return failure, nil
		}
		return "", nil
	case ownership.Unowned:
		// The comparison read and the wait that follows share one observation context, so the wait gets only what
		// the comparison left of the same budget.
		obs, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		unconfirmed := stopFailure(guardianRecord, s.Port, exp.PID, errExitUnconfirmed)
		// A caller that ended while the observation context was set up gets its own error, not the local expiry.
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if observationOver(obs, deadline) {
			return unconfirmed, nil
		}
		rec, err := s.Read(obs, guardianRecord)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		// Whether the comparison returned in budget is decided on its return, before its error is looked at:
		// unwrapping the error can take time, and that time must not turn an in-budget result into a late one.
		if observationOver(obs, deadline) {
			// A record lock that stayed busy until the deadline is a failure of the store, not a missing observation:
			// the stop is unfinished, with the store's own detail. Any other late comparison, one that completed
			// included, is no result: without an exit proven in time the outcome is the unconfirmed exit, and the
			// late record is not looked at. The caller is checked again after the error was classified.
			outcome := unconfirmed
			if lockExpired(err) {
				outcome = s.unfinished(exp, err)
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", ctxErr
			}
			return outcome, nil
		}
		var failure string
		switch {
		case recordPresent(err):
			if !samePublication(rec, exp) {
				failure = stopFailure(guardianRecord, s.Port, exp.PID, errRecordReplaced)
			}
		case errors.Is(err, fs.ErrNotExist):
		default:
			failure = s.unfinished(exp, err)
		}
		// The classification can take time: the caller is checked again before its outcome is used.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if failure != "" {
			return failure, nil
		}
		return s.awaitExit(ctx, obs, exp, deadline)
	}
	// Any other holder gives this helper no authority at all: nothing is requested, signalled or removed.
	return s.unfinished(exp, fmt.Errorf("the public port's holder is of class %q, neither this state root's supervisor nor absent", validation.Class)), nil
}

// closedListener disposes of the supervisor that exp records when it does not hold the public port: it may be exiting
// on its own, and a live one that does not hold the port has no authority to be signalled. It never calls Stop and
// never calls Requested.
//
// It samples the identity of exp's process number, pausing 50 ms between two samples, each pause clipped to what
// remains before deadline, until a sample proves exp's lifetime gone or deadline passes. Only a confirmed absence
// (an error matching os.ErrNotExist) or a successful sample of exp's process number whose start token and exp's are
// both nonempty and differ is proof; an empty token, a sample of another process number or any other result proves
// neither exit nor survival. Without proof before deadline the result is the unconfirmed-exit failure: no further
// observation, no record read, and the record is kept.
//
// After proof the supervisor record is read once more under the same observation context. A valid record returned
// with an error matching procinfo.ErrMirrorRepair is present, whatever else the error matches. An absent record
// (fs.ErrNotExist) is a success. A record naming exp's process number, generation and start token is removed by
// RemoveIf with exp itself, never with the record read: a nil error is a success whether or not it removed anything,
// and an error is the unfinished failure with it. An absent or replaced record is never passed to RemoveIf. A record naming another publication is the replaced-record failure, and it is neither signalled
// nor removed. Any other read error is the unfinished failure with it. A read or a removal that returns after
// deadline is the unfinished failure with context.DeadlineExceeded, even with a nil error.
//
// The results are those of replace.
func (s recordedStop) closedListener(ctx context.Context, exp procinfo.Record, deadline time.Time) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	obs, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	return s.awaitExit(ctx, obs, exp, deadline)
}

// awaitRelease waits until the public port is released after the supervisor was stopped. It probes the address the
// supervisor listens on, TCP over IPv4 at 127.0.0.1 and the public port, with a connect of at most 100 ms, pausing
// 50 ms between two probes, each probe and each pause clipped to what remains before deadline. Every connection Dial
// returns is closed before the next probe and before awaitRelease returns. Only a connection refusal that returns before deadline establishes the release; a
// successful connect means the port is still listening, and a timeout, a cancellation or any other dial error
// establishes nothing. pid is the process number of the port's owner as the replace-stop's validation resolved it,
// zero when none was observed.
//
// Without a release before deadline the result is `could not stop the shim supervisor on :<port> (PID <pid>); run
// "<StableCommand>" stop, then ensure`, the parenthesis only when pid is not zero. The results are otherwise those of
// replace.
func (s recordedStop) awaitRelease(ctx context.Context, pid int, deadline time.Time) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	obs, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(s.Port)))
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if observationOver(obs, deadline) {
			return s.unreleased(pid), nil
		}
		refused := s.probeRefused(ctx, obs, address, deadline)
		if err := ctx.Err(); err != nil {
			return "", err
		}
		// The probe judged its refusal on the Dial's return against the earlier of its own bound and the deadline,
		// so a refusal it reports is in budget even when classifying it let the clock pass the deadline.
		if refused {
			return "", nil
		}
		// Admission to another pause and probe.
		if observationOver(obs, deadline) {
			return s.unreleased(pid), nil
		}
		pause := min(stopPollInterval, time.Until(deadline))
		if pause <= 0 {
			return s.unreleased(pid), nil
		}
		err := s.Wait(obs, pause)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if observationOver(obs, deadline) {
			return s.unreleased(pid), nil
		}
		// A pause that ended early with the caller live ended with the observation itself: no further probe.
		if err != nil {
			return s.unreleased(pid), nil
		}
	}
}

// orphans is the recorded-orphan pass that follows a replace-stop: for each of the records shim and proxy that can be
// read, Stop with that read as the expected record. A record returned with an error matching
// procinfo.ErrMirrorRepair can be read; an absent record or any other read error skips the name. The supervisor
// record is never visited: one present now is a newly present supervisor, which needs a new classification and
// decision. A failure of one name is ignored while the caller's context is live; when it has ended, the pass returns
// the caller's error.
func (s recordedStop) orphans(ctx context.Context) error {
	for _, name := range [...]string{"shim", "proxy"} {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := s.Read(ctx, name)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		readable := recordPresent(err)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if !readable {
			continue
		}
		// The pass is best effort: a failed stop of one name does not end it while the caller is live, and the
		// caller's end is checked right below.
		_ = s.Stop(ctx, name, rec)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}
	return ctx.Err()
}

// stopFailure is the one text of a failed stop of the record name (guardian, shim or proxy) on the public port port,
// pid being the original expected record's process number. The text names the supervisor as "shim supervisor", the
// shim as "request worker" and the proxy as "proxy":
//   - an error matching ownership.ErrStillRunning: `could not stop the shim supervisor on :<port> (PID <pid>); it is
//     still running after the stop request`, for every name;
//   - an error matching ownership.ErrNotOwned: `could not establish the ownership of the <what> on :<port> (PID
//     <pid>); nothing more was signalled: <the error's text>`;
//   - an error matching errRecordReplaced: `the pid record of the <what> on :<port> changed since PID <pid> was
//     selected; the replacement was not signalled`;
//   - an error matching errExitUnconfirmed: `could not confirm that the <what> on :<port> (PID <pid>) exited; nothing
//     was signalled`;
//   - any other error: `could not finish stopping the <what> on :<port> (PID <pid>): <the error's text>`.
//
// The caller checks its own context before it maps an error: an ended caller context is returned as the caller's
// error and never mapped.
func stopFailure(name string, port uint16, pid int, err error) string {
	what := componentName(name)
	switch {
	case errors.Is(err, ownership.ErrStillRunning):
		// The source passes no component to this text, so every name reads as the shim supervisor.
		return fmt.Sprintf("could not stop the shim supervisor on :%d (PID %d); it is still running after the stop request", port, pid)
	case errors.Is(err, ownership.ErrNotOwned):
		return fmt.Sprintf("could not establish the ownership of the %s on :%d (PID %d); nothing more was signalled: %v", what, port, pid, err)
	case errors.Is(err, errRecordReplaced):
		return fmt.Sprintf("the pid record of the %s on :%d changed since PID %d was selected; the replacement was not signalled", what, port, pid)
	case errors.Is(err, errExitUnconfirmed):
		return fmt.Sprintf("could not confirm that the %s on :%d (PID %d) exited; nothing was signalled", what, port, pid)
	}
	return unfinishedText(what, port, pid, err)
}

// guardianRecord is the name of the supervisor's record in the state root's record store.
const guardianRecord = "guardian"

const (
	// stopPollInterval is the pause between two identity samples of the exit wait and between two connect probes of
	// the release wait, as in the source's stop.
	stopPollInterval = 50 * time.Millisecond
	// releaseProbeTimeout is the longest one connect probe of the release wait may take.
	releaseProbeTimeout = 100 * time.Millisecond
)

// awaitExit samples the identity of exp's process number under obs, the observation context that ends at deadline,
// until a sample proves exp's lifetime gone, and then retires exp's record. ctx is the caller's context: its end is
// checked first after every call, so that an ended caller is never reported as the observation's own deadline.
func (s recordedStop) awaitExit(ctx, obs context.Context, exp procinfo.Record, deadline time.Time) (string, error) {
	unconfirmed := stopFailure(guardianRecord, s.Port, exp.PID, errExitUnconfirmed)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		// No sample starts at or after the deadline, and no record is read once the exit went unproven.
		if observationOver(obs, deadline) {
			return unconfirmed, nil
		}
		id, err := s.Processes.Identity(obs, exp.PID)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		// A sample that returns at or after the deadline is not proof, even a confirmed absence.
		if observationOver(obs, deadline) {
			return unconfirmed, nil
		}
		gone := lifetimeGone(exp, id, err)
		// Unwrapping the sample's error can take time: the caller is checked again before the outcome is used.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if gone {
			return s.retire(ctx, obs, exp, deadline, retirementReason(exp, id, err))
		}
		pause := min(stopPollInterval, time.Until(deadline))
		if pause <= 0 {
			return unconfirmed, nil
		}
		werr := s.Wait(obs, pause)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if observationOver(obs, deadline) {
			return unconfirmed, nil
		}
		// A pause that ended early with the caller live ended with the observation itself: no further sample.
		if werr != nil {
			return unconfirmed, nil
		}
	}
}

// retire disposes of exp's record once exp's lifetime is proven gone, with what remains of obs. The record read
// confirms, rejects or retires exp; it never makes another publication the target. A read or a removal that returns
// at or after the deadline is not an in-budget result, so the stop is unfinished with the deadline's error.
func (s recordedStop) retire(ctx, obs context.Context, exp procinfo.Record, deadline time.Time, reason string) (string, error) {
	late := s.unfinished(exp, context.DeadlineExceeded)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if observationOver(obs, deadline) {
		return late, nil
	}
	rec, err := s.Read(obs, guardianRecord)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	// After the exit was proven, a read that ends at or after the deadline, one ended by the record lock's own
	// deadline included, is unfinished with the deadline's error and nothing else.
	if observationOver(obs, deadline) {
		return late, nil
	}
	// A valid record returned beside a mirror repair failure is present, even when that failure also wraps an absence.
	// done is false only for the record of exp itself, which is removed below.
	done := true
	var outcome string
	switch {
	case recordPresent(err):
		if samePublication(rec, exp) {
			done = false
		} else {
			outcome = stopFailure(guardianRecord, s.Port, exp.PID, errRecordReplaced)
		}
	case errors.Is(err, fs.ErrNotExist):
		// The supervisor removed its own record at its exit: the retirement is complete.
	default:
		outcome = s.unfinished(exp, err)
	}
	// Unwrapping the error can take time: the caller is checked again before a failure, a success or a replacement
	// is reported, and before the removal is dispatched.
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	if done {
		return outcome, nil
	}
	// The removal is admitted only before the deadline.
	if observationOver(obs, deadline) {
		return late, nil
	}
	// The removal compares exp itself under the store's exclusion, so a record published after the read above is
	// another supervisor's and is kept.
	removed, err := s.RemoveIf(obs, guardianRecord, exp)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	// A removal that ends at or after the deadline, one ended by the record lock's own deadline included, is
	// unfinished with the deadline's error and nothing else.
	if observationOver(obs, deadline) {
		return late, nil
	}
	if err != nil {
		failure := s.unfinished(exp, err)
		// Rendering the error's text can take time: the caller is checked again before the failure is reported.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return failure, nil
	}
	if removed && reason != "" && s.Warn != nil {
		_, _ = fmt.Fprintf(s.Warn, "model-gateway: pid record %s retired because %s\n", guardianRecord, reason)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
	}
	return "", nil
}

// probeRefused makes one connect probe of address under obs, bounded by releaseProbeTimeout and by deadline, and
// reports whether it was refused before its own bound. ctx is the caller's context: no probe is dialled once it has
// ended or once the probe's bound has passed, and the caller's end is reported by the step that called it. The
// connection of a port still listening is closed before it returns.
func (s recordedStop) probeRefused(ctx, obs context.Context, address string, deadline time.Time) bool {
	cutoff := time.Now().Add(releaseProbeTimeout)
	if cutoff.After(deadline) {
		cutoff = deadline
	}
	probe, cancel := context.WithDeadline(obs, cutoff)
	defer cancel()
	if ctx.Err() != nil || observationOver(probe, cutoff) {
		return false
	}
	conn, err := s.Dial(probe, "tcp4", address)
	// The caller's own context is read first on the Dial's return: the probe's child context may not yet show the
	// caller's end.
	callerEnded := ctx.Err() != nil
	// Judged before the deferred cancel ends the probe's context: a refusal that returns after the probe's own bound
	// establishes nothing.
	inTime := !callerEnded && probe.Err() == nil && time.Now().Before(cutoff)
	if conn != nil {
		_ = conn.Close()
	}
	// The error is examined only for a live caller and an in-budget return.
	if err == nil || !inTime {
		return false
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}

// unreleased is the failure of a public port still not seen released at the deadline; pid is named only when the
// validation observed an owner.
func (s recordedStop) unreleased(pid int) string {
	owner := ""
	if pid != 0 {
		owner = fmt.Sprintf(" (PID %d)", pid)
	}
	return fmt.Sprintf(`could not stop the shim supervisor on :%d%s; run "%s" stop, then ensure`, s.Port, owner, s.StableCommand)
}

// unfinished is the failure of a stop of exp's record that did not finish: a failure of the record store, an
// expired observation deadline, or a holder this helper has no authority over. It names the error's full text and
// never classifies it as a result of Stop: only Stop's own result can say that a process is still running or that
// its ownership was not established.
func (s recordedStop) unfinished(exp procinfo.Record, err error) string {
	return unfinishedText(componentName(guardianRecord), s.Port, exp.PID, err)
}

// unfinishedText is the text of a stop of the what on :port (PID pid) that did not finish with err.
func unfinishedText(what string, port uint16, pid int, err error) string {
	return fmt.Sprintf("could not finish stopping the %s on :%d (PID %d): %v", what, port, pid, err)
}

// lockExpired reports whether the comparison read failed because its observation deadline ended the wait for the
// record lock. A record returned beside a mirror repair failure was read under the lock, so it never is.
func lockExpired(err error) bool {
	return !recordPresent(err) && errors.Is(err, context.DeadlineExceeded)
}

// observationOver reports whether an observation that ends at deadline has ended, by its context or by the clock:
// no observation starts, and no result is accepted, at or after the deadline.
func observationOver(obs context.Context, deadline time.Time) bool {
	return obs.Err() != nil || !time.Now().Before(deadline)
}

// lifetimeGone reports whether a sample proves exp's lifetime gone: a confirmed absence, or a sample of exp's own
// process number whose start token and exp's are both nonempty and differ. An empty token, another process number
// or an inconclusive sample proves neither exit nor survival.
func lifetimeGone(exp procinfo.Record, id procinfo.Identity, err error) bool {
	if err != nil {
		return errors.Is(err, fs.ErrNotExist)
	}
	return id.PID == exp.PID && id.StartToken != "" && exp.StartToken != "" && id.StartToken != exp.StartToken
}

func retirementReason(exp procinfo.Record, id procinfo.Identity, err error) string {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return fmt.Sprintf("PID %d is gone", exp.PID)
	case err == nil && id.PID == exp.PID && exp.StartToken != "" && id.StartToken != "" && id.StartToken != exp.StartToken:
		cmd := cmp.Or(strings.Join(id.Argv, " "), "not a gateway process")
		return fmt.Sprintf("PID %d no longer belongs to this gateway: %s", exp.PID, cmd)
	default:
		return ""
	}
}

// recordPresent reports whether a record read returned a record: a nil error, or a mirror repair failure, which the
// store returns only beside a valid record.
func recordPresent(err error) bool {
	return err == nil || errors.Is(err, procinfo.ErrMirrorRepair)
}

// samePublication reports whether a and b name the same publication: the same process number, generation and start
// token. The other fields do not name it.
func samePublication(a, b procinfo.Record) bool {
	return a.PID == b.PID && a.Generation == b.Generation && a.StartToken == b.StartToken
}

// componentName is how a failure text names the process of the record name.
func componentName(name string) string {
	switch name {
	case guardianRecord:
		return "shim supervisor"
	case "shim":
		return "request worker"
	}
	return name
}
