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
	"context"
	"errors"
	"net"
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
	panic("not implemented")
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
	panic("not implemented")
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
	panic("not implemented")
}

// orphans is the recorded-orphan pass that follows a replace-stop: for each of the records shim and proxy that can be
// read, Stop with that read as the expected record. A record returned with an error matching
// procinfo.ErrMirrorRepair can be read; an absent record or any other read error skips the name. The supervisor
// record is never visited: one present now is a newly present supervisor, which needs a new classification and
// decision. A failure of one name is ignored while the caller's context is live; when it has ended, the pass returns
// the caller's error.
func (s recordedStop) orphans(ctx context.Context) error {
	panic("not implemented")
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
	panic("not implemented")
}
