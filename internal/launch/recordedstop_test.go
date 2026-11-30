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

package launch_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// rshTPort is the public port that every fixture passes and every expected text names.
	rshTPort = 47123
	// rshTExecutable is the executable path of the fixtures' records and samples, and the stable command of the remedy.
	rshTExecutable = "/opt/model-gateway/bin/claude-code-model-gateway"
	// rshTPause is the poll interval of the exit wait and of the release wait, and the longest pause either may take.
	rshTPause = 50 * time.Millisecond
	// rshTProbe is the longest connect probe the helper may make.
	rshTProbe = 100 * time.Millisecond
	// rshTWatchdog ends a held call whose context never ends. It is hang protection only and proves nothing; the rows
	// run in a synctest bubble, so it costs no real time.
	rshTWatchdog = time.Hour
	// rshTStopDeadline is the observation deadline of the command stop's wait for a supervisor whose listener is
	// closed, and rshTReplaceDeadline the replace-stop's exit and release deadline.
	rshTStopDeadline    = 30 * time.Second
	rshTReplaceDeadline = 3 * time.Second
	// rshTCallerDeadline is a caller's own deadline, earlier than either observation deadline and between two polls.
	rshTCallerDeadline = time.Second + 25*time.Millisecond
	// rshTTurn is how long before the observation deadline a time-dependent answer turns: every poll at the stated
	// interval reaches that window, whatever its phase.
	rshTTurn = 100 * time.Millisecond
)

// rshTPub names one publication of a record: its process number, generation and start token, and a version that
// differs from the default only where a row needs a record that differs in nothing that names the publication. The
// zero rshTPub is no record.
type rshTPub struct {
	pid        int
	generation string
	token      procinfo.StartToken
	version    string
}

// The publications of the fixtures. rshTA is the original expected supervisor record of every row that has one; each
// rshTB differs from it in exactly one of the three fields that name a publication.
var (
	rshTA             = rshTPub{pid: 4101, generation: "generation-a", token: "token-a"}
	rshTAOtherVersion = rshTPub{pid: 4101, generation: "generation-a", token: "token-a", version: "1.0.1"}
	rshTANoToken      = rshTPub{pid: 4101, generation: "generation-a"}
	rshTBSamePID      = rshTPub{pid: 4101, generation: "generation-b", token: "token-a"}
	rshTBSamePIDToken = rshTPub{pid: 4101, generation: "generation-a", token: "token-b"}
	rshTBOtherPID     = rshTPub{pid: 4102, generation: "generation-a", token: "token-a"}
	rshTShim          = rshTPub{pid: 4201, generation: "generation-a", token: "token-shim"}
	rshTProxy         = rshTPub{pid: 4301, generation: "generation-a", token: "token-proxy"}
)

// rshTRole is the role a record of the name carries.
func rshTRole(name string) string {
	switch name {
	case "guardian":
		return "supervisor"
	case "shim":
		return "worker"
	}
	return name
}

// record is the valid record of the publication under root for the record name, or the zero record for no
// publication.
func (p rshTPub) record(root, name string) procinfo.Record {
	if p.pid == 0 {
		return procinfo.Record{}
	}
	version := p.version
	if version == "" {
		version = "1.0.0"
	}
	return procinfo.Record{
		PID:        p.pid,
		Command:    rshTExecutable + " serve-shim",
		StartedAt:  procinfo.LegacyStart(time.Date(2026, time.November, 28, 21, 0, 0, 0, time.UTC)),
		Role:       rshTRole(name),
		StateRoot:  root,
		Generation: p.generation,
		Port:       rshTPort,
		Version:    version,
		Image:      procinfo.Image{Path: rshTExecutable, Device: 1, Inode: 2},
		StartToken: p.token,
	}
}

// rshTSample is one identity sample the fixture hands out. pid zero samples the number asked for; err, when set, is
// returned instead of an identity; hold returns only once the context handed in has ended; cancel ends the caller's
// context before the sample returns.
type rshTSample struct {
	pid          int
	token        procinfo.StartToken
	err          error
	hold, cancel bool
}

// The samples of the fixtures, against the expected record rshTA.
var (
	rshTGone        = rshTSample{err: os.ErrNotExist}
	rshTLive        = rshTSample{token: "token-a"}
	rshTNewLifetime = rshTSample{token: "token-c"}
)

// rshTCall is what one wrapped store call does. fail is returned instead of the store's answer and the store is left
// alone; otherwise the real store answers, extra (when set) is returned beside the record the store returned, and
// publish (when set) is published as the supervisor record after the store answered and before the call returns.
// delay pauses before the call returns; hold returns only once the context handed in has ended; cancel ends the
// caller's context before the call returns.
type rshTCall struct {
	fail, extra  error
	publish      rshTPub
	delay        time.Duration
	hold, cancel bool
}

// rshTAnswer is what one connect probe of the supervisor's own endpoint finds.
type rshTAnswer int

const (
	rshTListening rshTAnswer = iota + 1
	rshTRefused
	rshTTimedOut
	rshTUnreachable
)

// rshTDial is one connect probe the fixture answers. late returns the answer only once the observation deadline has
// passed, afterProbe only once the probe's own deadline has passed; cancel ends the caller's context before the probe
// returns.
type rshTDial struct {
	answer                   rshTAnswer
	late, afterProbe, cancel bool
}

// rshTRequest is one request the helper made: "requested" for a request event (its record carries only the process
// number, as the journal does), "stop" for a stop request and "remove" for a conditional removal (each with the whole
// record it was given).
type rshTRequest struct {
	Kind     string
	Name     string
	Expected procinfo.Record
}

// rshTConn is a connection the release probe receives; it records whether the helper closed it.
type rshTConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *rshTConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// rshTWorld is the fixture of one row: a real record store under the row's temporary directory, the caller's context,
// and fakes for every other input of the helper. The fakes log every request, refuse nothing, and note every rule
// violation they can see as a problem of the row: a call made after the caller's context ended; an observation call
// (sample, probe, supervisor record read or removal) started at or after the observation deadline by the clock; a
// context not derived from the caller's or outlasting the observation deadline; a pause or probe longer than the
// rules allow; two consecutive samples or probes not one poll interval apart; a probe of another endpoint than the
// supervisor's; a connection left open; a sample of another number than the expected one; and a read of the
// supervisor record by the orphan pass. Nothing here starts a process or sends a signal.
type rshTWorld struct {
	t        *testing.T
	root     string
	store    ownership.Store
	caller   context.Context
	end      context.CancelFunc
	deadline time.Time
	expected int

	samples     []rshTSample
	dials       []rshTDial
	turnAt      time.Duration
	turnSample  rshTSample
	turnDial    rshTDial
	compare     rshTCall
	final       rshTCall
	orphanPass  bool
	orphanRead  map[string]rshTCall
	remove      rshTCall
	stopErr     map[string]error
	stopCancel  bool
	eventCancel bool
	pauseCancel bool

	mu         sync.Mutex
	ended      bool
	sampled    int
	dialed     int
	reads      []string
	requests   []rshTRequest
	problems   []string
	conns      []*rshTConn
	peers      []net.Conn
	lastSample time.Time
	lastDial   time.Time
}

// rshTNewWorld returns the fixture of a row whose observation deadline is deadline from now (zero: no deadline
// applies), whose expected record is exp, and whose caller's context has its own deadline callerDeadline from now
// (zero: none).
func rshTNewWorld(t *testing.T, deadline time.Duration, exp rshTPub, callerDeadline time.Duration) *rshTWorld {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	if callerDeadline > 0 {
		ctx, cancel = context.WithTimeout(t.Context(), callerDeadline)
	}
	t.Cleanup(cancel)
	root := t.TempDir()
	w := &rshTWorld{t: t, root: root, store: ownership.Store{Root: root}, caller: ctx, end: cancel, expected: exp.pid}
	if deadline > 0 {
		w.deadline = time.Now().Add(deadline)
	}
	t.Cleanup(func() {
		for _, c := range w.peers {
			_ = c.Close()
		}
	})
	return w
}

// helper is the recorded-stop helper wired to the fixture.
func (w *rshTWorld) helper() launch.RecordedStop {
	return launch.RecordedStop{
		Port:          rshTPort,
		StableCommand: rshTExecutable,
		Processes:     w,
		Stop:          w.stop,
		Read:          w.read,
		RemoveIf:      w.removeIf,
		Dial:          w.dial,
		Wait:          w.wait,
		Requested:     w.requested,
	}
}

// publish stores the publication as the record name before the call.
func (w *rshTWorld) publish(name string, p rshTPub) {
	w.t.Helper()
	if p.pid == 0 {
		return
	}
	if err := w.store.Publish(name, p.record(w.root, name)); err != nil {
		w.t.Fatalf("publishing the fixture record %s: %v", name, err)
	}
}

// endBeforeCall ends the caller's context before the step is entered.
func (w *rshTWorld) endBeforeCall() {
	w.end()
	w.mu.Lock()
	w.ended = true
	w.mu.Unlock()
}

func (w *rshTWorld) problem(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.problems = append(w.problems, fmt.Sprintf(format, args...))
}

// observe checks a call the helper makes. None may follow the caller's end. A bounded call's context must carry a
// deadline no later than the observation deadline; an observation call (starts) must also begin before that deadline
// by the clock.
func (w *rshTWorld) observe(what string, ctx context.Context, bounded, starts bool) {
	w.mu.Lock()
	ended := w.ended
	w.mu.Unlock()
	if ended || w.caller.Err() != nil {
		w.problem("%s was made after the caller's context had ended", what)
	}
	if !bounded || w.deadline.IsZero() {
		return
	}
	if d, ok := ctx.Deadline(); !ok || d.After(w.deadline) {
		w.problem("%s was given a context with deadline %v (set: %t), not one ending by the observation deadline %v", what, d, ok, w.deadline)
	}
	if now := time.Now(); starts && !now.Before(w.deadline) {
		w.problem("%s was started at %v, at or after the observation deadline %v", what, now, w.deadline)
	}
}

// paced checks that a poll began one poll interval after the previous one of its kind returned. The fakes answer at
// once, so the interval between two polls and the pause between them coincide.
func (w *rshTWorld) paced(what string, last time.Time) {
	if last.IsZero() {
		return
	}
	if gap := time.Since(last); gap != rshTPause {
		w.problem("%s began %v after the previous one returned, not one poll interval of %v", what, gap, rshTPause)
	}
}

// turned reports whether a time-dependent answer has turned.
func (w *rshTWorld) turned() bool {
	return w.turnAt > 0 && !time.Now().Before(w.deadline.Add(-w.turnAt))
}

// endCaller ends the caller's context from inside a call; the context handed to that call must end with it.
func (w *rshTWorld) endCaller(what string, ctx context.Context) {
	w.end()
	w.mu.Lock()
	w.ended = true
	w.mu.Unlock()
	if ctx.Err() == nil {
		w.problem("the context handed to %s did not end with the caller's: it is not derived from it", what)
	}
}

// hold returns once the context handed in has ended. The watchdog is hang protection: a context that ended by then is
// still taken as ended.
func (w *rshTWorld) hold(what string, ctx context.Context) {
	timer := time.NewTimer(rshTWatchdog)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
		select {
		case <-ctx.Done():
		default:
			w.problem("%s was held until its context ended, and that context had not ended after %v", what, rshTWatchdog)
		}
	}
}

// Identity hands out the row's samples in order, the last one repeating, or the turned sample once the row's answer
// has turned; a row without samples answers every sample as inconclusive.
func (w *rshTWorld) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	what := "an identity sample"
	w.observe(what, ctx, true, true)
	if pid != w.expected {
		w.problem("a sample of process %d was taken, not of the expected process %d", pid, w.expected)
	}
	w.mu.Lock()
	last := w.lastSample
	s := rshTSample{err: procinfo.ErrUnknown}
	switch {
	case w.turned():
		s = w.turnSample
	case len(w.samples) > 0:
		s = w.samples[min(w.sampled, len(w.samples)-1)]
	}
	w.sampled++
	w.mu.Unlock()
	w.paced(what, last)
	defer func() {
		w.mu.Lock()
		w.lastSample = time.Now()
		w.mu.Unlock()
	}()
	if s.hold {
		w.hold(what, ctx)
	}
	if s.cancel {
		w.endCaller(what, ctx)
	}
	if s.err != nil {
		return procinfo.Identity{}, s.err
	}
	number := s.pid
	if number == 0 {
		number = pid
	}
	return procinfo.Identity{
		PID:        number,
		ParentPID:  1,
		Argv:       []string{rshTExecutable, "serve-shim"},
		Birth:      time.Date(2026, time.November, 28, 21, 0, 0, 0, time.UTC),
		StartToken: s.token,
	}, nil
}

// Table, Alive and ListenerEvidence are not inputs of the rules under test; they establish nothing.
func (w *rshTWorld) Table(context.Context) (map[int]procinfo.Identity, error) {
	return nil, procinfo.ErrUnknown
}

func (w *rshTWorld) Alive(context.Context, int) (bool, error) { return false, procinfo.ErrUnknown }

func (w *rshTWorld) ListenerEvidence(context.Context, uint16) (procinfo.Listener, error) {
	return procinfo.Listener{State: procinfo.ListenerUnknown}, procinfo.ErrUnknown
}

// read wraps Store.ReadContext and logs the name read. A read of the supervisor record before any sample is the
// comparison read, one after a sample is the final read; a read of shim or proxy is the orphan pass's. The orphan
// pass may read no other name: such a read is a problem and is refused before the store is called.
func (w *rshTWorld) read(ctx context.Context, name string) (procinfo.Record, error) {
	what := "a read of the record " + name
	w.mu.Lock()
	w.reads = append(w.reads, name)
	orphan := w.orphanPass
	var call rshTCall
	switch {
	case orphan || name != "guardian":
		call = w.orphanRead[name]
	case w.sampled == 0:
		call = w.compare
	default:
		call = w.final
	}
	w.mu.Unlock()
	if orphan && name != "shim" && name != "proxy" {
		w.problem("the orphan pass read the record %q; it may read only shim and proxy", name)
		return procinfo.Record{}, errors.New("the fixture refuses a read of a record outside the orphan pass")
	}
	guardian := name == "guardian" && !orphan
	w.observe(what, ctx, guardian, guardian)
	var rec procinfo.Record
	var err error
	if call.fail != nil {
		err = call.fail
	} else {
		rec, err = w.store.ReadContext(ctx, name)
		if call.extra != nil {
			if err != nil {
				w.problem("the fixture's own read of %s failed: %v", name, err)
			}
			err = call.extra
		}
		if call.publish.pid != 0 {
			if perr := w.store.Publish("guardian", call.publish.record(w.root, "guardian")); perr != nil {
				w.problem("the fixture could not publish the replacement: %v", perr)
			}
		}
	}
	w.finish(what, ctx, call)
	return rec, err
}

// removeIf wraps Store.RemoveIfContext and logs the record it was given.
func (w *rshTWorld) removeIf(ctx context.Context, name string, expected procinfo.Record) (bool, error) {
	what := "a conditional removal of the record " + name
	w.observe(what, ctx, true, true)
	w.mu.Lock()
	w.requests = append(w.requests, rshTRequest{Kind: "remove", Name: name, Expected: expected})
	call := w.remove
	w.mu.Unlock()
	if call.fail != nil {
		w.finish(what, ctx, call)
		return false, call.fail
	}
	removed, err := w.store.RemoveIfContext(ctx, name, expected)
	w.finish(what, ctx, call)
	return removed, err
}

// finish applies the delay, hold and cancel of a store call. The delay advances the bubble's clock only.
func (w *rshTWorld) finish(what string, ctx context.Context, call rshTCall) {
	if call.delay > 0 {
		time.Sleep(call.delay)
	}
	if call.hold {
		w.hold(what, ctx)
	}
	if call.cancel {
		w.endCaller(what, ctx)
	}
}

// stop stands in for Authority.Stop: it logs the request and answers the row's error. It signals nothing.
func (w *rshTWorld) stop(ctx context.Context, name string, expected procinfo.Record) error {
	w.observe("a stop request for "+name, ctx, false, false)
	w.mu.Lock()
	w.requests = append(w.requests, rshTRequest{Kind: "stop", Name: name, Expected: expected})
	cancel := w.stopCancel && !w.ended
	err := w.stopErr[name]
	w.mu.Unlock()
	if cancel {
		w.endCaller("a stop request for "+name, ctx)
	}
	return err
}

// requested logs the request event with the process number it names, which is all the journal keeps of the record,
// and then ends the caller's context when the row asks for that.
func (w *rshTWorld) requested(expected procinfo.Record) {
	w.observe("a request event", w.caller, false, false)
	w.mu.Lock()
	w.requests = append(w.requests, rshTRequest{Kind: "requested", Name: "guardian", Expected: procinfo.Record{PID: expected.PID}})
	cancel := w.eventCancel && !w.ended
	w.mu.Unlock()
	if cancel {
		w.endCaller("a request event", w.caller)
	}
}

// wait is the pause: it checks the pause's length against the rules and ends the caller's context during the first
// pause when the row asks for that.
func (w *rshTWorld) wait(ctx context.Context, d time.Duration) error {
	w.observe("a pause", ctx, true, false)
	if d > rshTPause {
		w.problem("a pause of %v is longer than %v", d, rshTPause)
	}
	if !w.deadline.IsZero() {
		if left := time.Until(w.deadline); d > left {
			w.problem("a pause of %v outlasts the %v left before the observation deadline", d, left)
		}
	}
	w.mu.Lock()
	cancel := w.pauseCancel && !w.ended
	w.mu.Unlock()
	if cancel {
		w.endCaller("a pause", ctx)
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// rshTSupervisorEndpoint reports whether a probe goes to the endpoint the supervisor listens on: TCP over IPv4 at
// 127.0.0.1 and the public port, in any spelling that names exactly that endpoint.
func rshTSupervisorEndpoint(network, address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || port != "47123" || (network != "tcp" && network != "tcp4") {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.Equal(net.IPv4(127, 0, 0, 1))
}

// dial answers the row's probes of the supervisor's endpoint in order, the last one repeating, or the turned answer
// once the row's answer has turned. Any other endpoint has no listener: it is answered with a refusal, and the probe
// is a problem. Every connection it hands out must be closed before the next probe.
func (w *rshTWorld) dial(ctx context.Context, network, address string) (net.Conn, error) {
	what := "a connect probe"
	w.observe(what, ctx, true, true)
	if d, ok := ctx.Deadline(); !ok || d.After(time.Now().Add(rshTProbe)) {
		w.problem("a connect probe was allowed until %v (set: %t), more than %v", d, ok, rshTProbe)
	}
	w.mu.Lock()
	last := w.lastDial
	open := 0
	for _, c := range w.conns {
		if !c.closed.Load() {
			open++
		}
	}
	d := rshTDial{answer: rshTUnreachable}
	switch {
	case w.turned():
		d = w.turnDial
	case len(w.dials) > 0:
		d = w.dials[min(w.dialed, len(w.dials)-1)]
	}
	w.dialed++
	w.mu.Unlock()
	w.paced(what, last)
	if open > 0 {
		w.problem("%d connections of earlier probes were still open when the next probe started", open)
	}
	defer func() {
		w.mu.Lock()
		w.lastDial = time.Now()
		w.mu.Unlock()
	}()
	if d.late {
		time.Sleep(time.Until(w.deadline) + time.Millisecond)
	}
	if probeEnd, ok := ctx.Deadline(); ok && d.afterProbe {
		time.Sleep(time.Until(probeEnd) + time.Millisecond)
	}
	if d.cancel {
		w.endCaller(what, ctx)
	}
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	if !rshTSupervisorEndpoint(network, address) {
		w.problem("a connect probe went to %s %q, not to the supervisor's endpoint tcp4 127.0.0.1:47123", network, address)
		return nil, refused
	}
	switch d.answer {
	case rshTListening:
		conn, peer := net.Pipe()
		c := &rshTConn{Conn: conn}
		w.mu.Lock()
		w.conns = append(w.conns, c)
		w.peers = append(w.peers, peer)
		w.mu.Unlock()
		return c, nil
	case rshTRefused:
		return nil, refused
	case rshTTimedOut:
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: os.ErrDeadlineExceeded}
	}
	return nil, &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ENETUNREACH)}
}

// report fails the row for every problem the fakes noted.
func (w *rshTWorld) report() {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, p := range w.problems {
		w.t.Errorf("rule violation seen by the fixture: %s", p)
	}
}

// requestLog is the requests the helper made, of the given kinds, in order.
func (w *rshTWorld) requestLog(kinds ...string) []rshTRequest {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []rshTRequest
	for _, r := range w.requests {
		if slices.Contains(kinds, r.Kind) {
			out = append(out, r)
		}
	}
	return out
}

// readLog is the names of the records the helper read, in order.
func (w *rshTWorld) readLog() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.reads)
}

// rshTInvoke runs one step of the helper and recovers a panic as a failure of the calling row alone.
func rshTInvoke(t *testing.T, step func() (string, error)) (ok bool, reason string, err error) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("the recorded-stop helper panicked: %v", p)
			ok = false
		}
	}()
	reason, err = step()
	return true, reason, err
}

// rshTCheckResult compares a step's result: an error matching callerErr when the caller's context ended (a text
// beside it is not judged), otherwise a nil error beside the expected text ("" for a success).
func rshTCheckResult(t *testing.T, reason string, err error, want string, callerErr error) {
	t.Helper()
	if callerErr != nil {
		if !errors.Is(err, callerErr) {
			t.Errorf("error = %v, want the caller's context error (%v)", err, callerErr)
		}
		return
	}
	if err != nil {
		t.Errorf("error = %v, want nil: the caller's context did not end", err)
	}
	if diff := gocmp.Diff(want, reason); diff != "" {
		t.Errorf("failure text (-want +got):\n%s", diff)
	}
}

// checkBudget requires a step that reported an unconfirmed exit or an unreleased port to have waited for the whole
// observation budget.
func (w *rshTWorld) checkBudget(reason string) {
	w.t.Helper()
	if reason != rshTTextUnconfirmed && !strings.Contains(reason, "stop, then ensure") {
		return
	}
	if now := time.Now(); now.Before(w.deadline) {
		w.t.Errorf("the step gave up at %v, %v before the observation deadline", now, w.deadline.Sub(now))
	}
}

// checkGuardian compares the supervisor record left in the store with the publication want (zero: absent). It reads
// only the authoritative record; a valid record reported beside a mirror repair error is present, and only an error
// matching fs.ErrNotExist alone counts as absence.
func (w *rshTWorld) checkGuardian(want rshTPub) {
	w.t.Helper()
	rec, err := w.store.ReadAuthoritativeContext(w.t.Context(), "guardian")
	absent := errors.Is(err, fs.ErrNotExist) && !errors.Is(err, procinfo.ErrMirrorRepair)
	if want.pid == 0 {
		if !absent {
			w.t.Errorf("supervisor record after the call = %+v (error %v), want it absent", rec, err)
		}
		return
	}
	if err != nil && !errors.Is(err, procinfo.ErrMirrorRepair) {
		w.t.Errorf("reading the supervisor record after the call: %v, want %+v", err, want)
		return
	}
	if diff := gocmp.Diff(want.record(w.root, "guardian"), rec); diff != "" {
		w.t.Errorf("supervisor record after the call (-want +got):\n%s", diff)
	}
}

// rshTPlanted holds the errors the stand-ins plant. It is one struct so that no variable of an error type needs a name
// outside this file's prefix.
var rshTPlanted = struct {
	read, remove, mirror, absent, still, unowned, unownedAbsent, busy error
}{
	read:          errors.New("the supervisor record could not be read"),
	remove:        errors.New("the supervisor record could not be removed"),
	mirror:        fmt.Errorf("%w: %w", procinfo.ErrMirrorRepair, fs.ErrNotExist),
	absent:        fmt.Errorf("open guardian.pid.json: %w", fs.ErrNotExist),
	still:         fmt.Errorf("%w: process 4101 is still running after the kill", ownership.ErrStillRunning),
	unowned:       fmt.Errorf("%w: record guardian names another process, generation or start token than expected", ownership.ErrNotOwned),
	unownedAbsent: fmt.Errorf("%w: record guardian: %w", ownership.ErrNotOwned, fs.ErrNotExist),
	busy:          errors.New("record guardian: the ownership records were busy"),
}

// The expected texts of a stop of the original expected supervisor record rshTA on rshTPort.
const (
	rshTTextReplaced    = "the pid record of the shim supervisor on :47123 changed since PID 4101 was selected; the replacement was not signalled"
	rshTTextUnconfirmed = "could not confirm that the shim supervisor on :47123 (PID 4101) exited; nothing was signalled"
	rshTTextLate        = "could not finish stopping the shim supervisor on :47123 (PID 4101): context deadline exceeded"
)

func TestRecordedStopHelper(t *testing.T) {
	t.Run("closed listener", rshTClosedListener)
	t.Run("replace", rshTReplace)
	t.Run("port release", rshTRelease)
	t.Run("orphan pass", rshTOrphans)
	t.Run("failure texts", rshTFailureTexts)
}

// rshTClosedListener decides the wait for a supervisor that does not hold the public port: the proof of exit, the
// final reading, the conditional retirement, the deadline and the caller's end. The deadline is the command stop's.
func rshTClosedListener(t *testing.T) {
	tests := map[string]struct {
		stored         rshTPub
		exp            rshTPub
		samples        []rshTSample
		turn           *rshTSample
		final          rshTCall
		remove         rshTCall
		pauseCancel    bool
		callerDeadline time.Duration
		endedAtEntry   bool
		want           string
		callerErr      error
		// wantRemove requires exactly one conditional removal, of the supervisor record with the expected record;
		// otherwise none may be made. left is the supervisor record the store holds after the call (zero: absent),
		// unless unchecked. noRead and noSample require that the supervisor record was never read and that no sample
		// was taken.
		wantRemove bool
		left       rshTPub
		unchecked  bool
		noRead     bool
		noSample   bool
	}{
		// Catches a wait that never treats a confirmed absence as proof, and a retirement that is skipped.
		"success: a confirmed absence proves the exit, and the unchanged record is retired": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, wantRemove: true,
		},
		// Catches a proof rule that accepts only absence and ignores a new lifetime on the same number.
		"success: another nonempty start token on the expected number proves the exit, and the record is retired": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTNewLifetime}, wantRemove: true,
		},
		// Catches a wait that gives up after the first sample instead of sampling until the deadline.
		"success: the same lifetime is sampled again until a later sample shows it gone": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTLive, rshTLive, rshTGone}, wantRemove: true,
		},
		// Catches a wait whose budget ends before the deadline: the lifetime is gone only shortly before it.
		"success: a lifetime gone shortly before the deadline is still seen gone": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTLive}, turn: &rshTGone, wantRemove: true,
		},
		// Catches a missing record turned into a failure after the exit was proven, or a removal of an absent record.
		"success: a record already absent after the exit completes the retirement": {
			exp: rshTA, samples: []rshTSample{rshTGone},
		},
		// Catches a comparison of the whole record, and a removal given the record read instead of the expected one.
		"success: a record that differs only in a field that does not name the publication is retired with the expected record": {
			stored: rshTAOtherVersion, exp: rshTA, samples: []rshTSample{rshTGone}, wantRemove: true,
		},
		// Catches a read error checked for absence before the mirror repair that accompanies a valid record.
		"success: a valid record returned with a mirror repair error that also matches absence is present and retired": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{extra: rshTPlanted.mirror}, wantRemove: true,
		},
		// Catches an unconditional removal, or one that re-reads and removes whatever is stored by then.
		"success: a record replaced after the final comparison is not removed": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{publish: rshTBSamePID},
			wantRemove: true, left: rshTBSamePID,
		},
		// Catches a wait that ends without proof as a success, or reads the record once more at the deadline.
		"error: the same lifetime until the deadline leaves the exit unconfirmed, the record unread and kept": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTLive},
			want: rshTTextUnconfirmed, left: rshTA, noRead: true,
		},
		// Catches an absent record taken as proof that the process exited.
		"error: an absent record with the same lifetime live until the deadline leaves the exit unconfirmed": {
			exp: rshTA, samples: []rshTSample{rshTLive},
			want: rshTTextUnconfirmed, noRead: true,
		},
		// Catches an empty live start token taken as a different one, and so as an exit.
		"error: an empty live start token proves nothing": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{{token: ""}},
			want: rshTTextUnconfirmed, left: rshTA, noRead: true,
		},
		// Catches a sample of another process number taken as the expected lifetime's exit.
		"error: a sample of another process number proves nothing, whatever its start token": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{{pid: 4999, token: "token-c"}},
			want: rshTTextUnconfirmed, left: rshTA, noRead: true,
		},
		// Catches a proof that compares tokens without requiring the expected one to be nonempty.
		"error: an expected record without a start token is never proven gone by a sample's token": {
			exp: rshTANoToken, samples: []rshTSample{rshTNewLifetime},
			want: rshTTextUnconfirmed, noRead: true,
		},
		// Catches an inconclusive sample taken as absence.
		"error: an inconclusive sample proves nothing": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{{err: procinfo.ErrUnknown}},
			want: rshTTextUnconfirmed, left: rshTA, noRead: true,
		},
		// Catches a proving sample accepted although it returned after the deadline.
		"error: a sample proving the exit that returns after the deadline is not proof": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{{err: os.ErrNotExist, hold: true}},
			want: rshTTextUnconfirmed, left: rshTA, noRead: true,
		},
		// Catches a comparison that ignores the process number.
		"error: a final reading that differs only in the process number is a replacement, which is kept": {
			stored: rshTBOtherPID, exp: rshTA, samples: []rshTSample{rshTGone},
			want: rshTTextReplaced, left: rshTBOtherPID,
		},
		// Catches a comparison that ignores the generation.
		"error: a final reading that differs only in the generation is a replacement": {
			stored: rshTBSamePID, exp: rshTA, samples: []rshTSample{rshTGone},
			want: rshTTextReplaced, left: rshTBSamePID,
		},
		// Catches a comparison that ignores the start token.
		"error: a final reading that differs only in the start token is a replacement": {
			stored: rshTBSamePIDToken, exp: rshTA, samples: []rshTSample{rshTGone},
			want: rshTTextReplaced, left: rshTBSamePIDToken,
		},
		// Catches a replacement returned with a mirror repair error taken for an absent record.
		"error: a replacement returned with a mirror repair error that also matches absence is present": {
			stored: rshTBSamePID, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{extra: rshTPlanted.mirror},
			want: rshTTextReplaced, left: rshTBSamePID,
		},
		// Catches a read error taken as absence, and so as a completed retirement.
		"error: a read error other than absence leaves the stop unfinished": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{fail: rshTPlanted.read},
			want: "could not finish stopping the shim supervisor on :47123 (PID 4101): the supervisor record could not be read",
			left: rshTA,
		},
		// Catches a failed removal reported as a success.
		"error: a failed conditional removal leaves the stop unfinished": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, remove: rshTCall{fail: rshTPlanted.remove},
			want:       "could not finish stopping the shim supervisor on :47123 (PID 4101): the supervisor record could not be removed",
			wantRemove: true, left: rshTA,
		},
		// Catches a nil read accepted although it returned after the deadline, and a removal started after it.
		"error: a read that returns nil after the deadline is not an in-budget result": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{hold: true},
			want: rshTTextLate, left: rshTA,
		},
		// Catches a nil removal accepted although it returned after the deadline. What the entered removal changed is
		// not asserted.
		"error: a removal that returns nil after the deadline is not an in-budget result": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, remove: rshTCall{hold: true},
			want: rshTTextLate, wantRemove: true, unchecked: true,
		},
		// Catches a proving sample interpreted although the caller ended during it.
		"error: the caller's end during a sample that proves the exit is the caller's error, with no record read": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{{err: os.ErrNotExist, cancel: true}},
			callerErr: context.Canceled, left: rshTA, noRead: true,
		},
		// Catches a pause whose error is ignored, so that sampling goes on after the caller ended.
		"error: the caller's end during a pause is the caller's error": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTLive}, pauseCancel: true,
			callerErr: context.Canceled, left: rshTA, noRead: true,
		},
		// Catches a caller's end reported as cancellation whatever ended it, or as an unconfirmed exit.
		"error: the caller's own deadline, earlier than the observation deadline, is the caller's error": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTLive}, callerDeadline: rshTCallerDeadline,
			callerErr: context.DeadlineExceeded, left: rshTA, noRead: true,
		},
		// Catches a step that samples before it checks the caller.
		"error: a caller that ended before the step makes no call": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, endedAtEntry: true,
			callerErr: context.Canceled, left: rshTA, noRead: true, noSample: true,
		},
		// Catches a final reading interpreted, and the record removed, although the caller ended during the read.
		"error: the caller's end during the final read is the caller's error, and nothing is removed": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{cancel: true},
			callerErr: context.Canceled, left: rshTA,
		},
		// Catches an ended caller context taken as absence.
		"error: an absence read after the caller ended is the caller's error, not a completed retirement": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{fail: rshTPlanted.absent, cancel: true},
			callerErr: context.Canceled, left: rshTA,
		},
		// Catches a removal's nil result reported as a success although the caller ended during it.
		"error: the caller's end during the removal is the caller's error": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, remove: rshTCall{cancel: true},
			callerErr: context.Canceled, wantRemove: true, unchecked: true,
		},
		// Catches the deadline checked before the caller's context.
		"error: the caller's end is checked before the deadline": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{{err: os.ErrNotExist, hold: true, cancel: true}},
			callerErr: context.Canceled, left: rshTA, noRead: true,
		},
		// Catches a final read error mapped through the stop's own results: nothing was asked to stop, so an error of the
		// record store that also matches the ownership refusal is a storage failure, not a refusal.
		"error: a final read error that wraps the ownership refusal leaves the stop unfinished with its full text": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{fail: recStopRowsTPlanted.readNotOwned},
			want: "could not finish stopping the shim supervisor on :47123 (PID 4101): " +
				"process ownership not established: the record lock file belongs to another user",
			left: rshTA,
		},
		// Catches a removal error mapped through the stop's own results and so reported as an ownership refusal.
		"error: a removal error that wraps the ownership refusal leaves the stop unfinished with its full text": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, remove: rshTCall{fail: recStopRowsTPlanted.removeNotOwned},
			want: "could not finish stopping the shim supervisor on :47123 (PID 4101): " +
				"process ownership not established: the record directory belongs to another user",
			wantRemove: true, left: rshTA,
		},
		// Catches a removal error mapped through the stop's own results and so reported as a process still running,
		// although the exit was proven and nothing was asked to stop.
		"error: a removal error that wraps the still-running result leaves the stop unfinished with its full text": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, remove: rshTCall{fail: recStopRowsTPlanted.removeStillRunning},
			want: "could not finish stopping the shim supervisor on :47123 (PID 4101): " +
				"process exit not confirmed: the record was still present after its removal",
			wantRemove: true, left: rshTA,
		},
		// Catches a removal started without checking the deadline again after the final reading was interpreted: the
		// reading returns in time, and the deadline passes while its mirror repair error is examined.
		"error: a deadline that passes while the final reading is interpreted starts no removal": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone},
			final: rshTCall{extra: recStopRowsTSlowMirror{pause: rshTStopDeadline + rshTPause}},
			want:  rshTTextLate, left: rshTA,
		},
		// Catches a removal started without checking the caller again after the final reading was interpreted: the
		// reading returns in time, and the caller's own deadline passes while its mirror repair error is examined.
		"error: a caller that ends while the final reading is interpreted gets its error and no removal": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, callerDeadline: rshTCallerDeadline,
			final:     rshTCall{extra: recStopRowsTSlowMirror{pause: rshTCallerDeadline + rshTPause}},
			callerErr: context.DeadlineExceeded, left: rshTA,
		},
		// Catches the comparison's record lock detail carried over to the final read: after the proof, a read whose lock
		// wait failed at the deadline is a result that came too late, reported with the deadline alone.
		"error: a final read whose record lock outlasts the deadline is unfinished with the deadline alone": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, final: rshTCall{fail: recStopRowsTPlanted.lockWait, hold: true},
			want: rshTTextLate, left: rshTA,
		},
		// Catches the comparison's record lock detail carried over to the removal: a removal whose lock wait failed at
		// the deadline is a result that came too late, reported with the deadline alone.
		"error: a removal whose record lock outlasts the deadline is unfinished with the deadline alone": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{rshTGone}, remove: rshTCall{fail: recStopRowsTPlanted.lockWait, hold: true},
			want: rshTTextLate, wantRemove: true, left: rshTA,
		},
		// Catches a proof judged against the deadline again after its error was examined, reported as an unconfirmed
		// exit, and a final read started after the deadline: the sample proving the exit returns in time, and the
		// deadline passes while its absence error is examined, so the exit is proven and the retirement cannot start.
		"error: an exit proven in time whose absence is examined past the deadline is unfinished, with no record read": {
			stored: rshTA, exp: rshTA, samples: []rshTSample{{err: recStopRowsTSlowError{pause: rshTStopDeadline + rshTPause, err: fs.ErrNotExist}}},
			want: rshTTextLate, left: rshTA, noRead: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := rshTNewWorld(t, rshTStopDeadline, tt.exp, tt.callerDeadline)
				w.publish("guardian", tt.stored)
				w.samples, w.final, w.remove, w.pauseCancel = tt.samples, tt.final, tt.remove, tt.pauseCancel
				if tt.turn != nil {
					w.turnAt, w.turnSample = rshTTurn, *tt.turn
				}
				if tt.endedAtEntry {
					w.endBeforeCall()
				}
				exp := tt.exp.record(w.root, "guardian")
				ok, reason, err := rshTInvoke(t, func() (string, error) {
					return launch.RecordedStopClosedListener(w.helper(), w.caller, exp, w.deadline)
				})
				if !ok {
					return
				}
				rshTCheckResult(t, reason, err, tt.want, tt.callerErr)
				if tt.callerErr == nil {
					w.checkBudget(reason)
				}
				if got := w.requestLog("requested", "stop"); len(got) != 0 {
					t.Errorf("requests = %+v, want none: a supervisor whose listener is closed is never asked to stop", got)
				}
				var wantRemove []rshTRequest
				if tt.wantRemove {
					wantRemove = []rshTRequest{{Kind: "remove", Name: "guardian", Expected: exp}}
				}
				if diff := gocmp.Diff(wantRemove, w.requestLog("remove")); diff != "" {
					t.Errorf("conditional removals (-want +got):\n%s", diff)
				}
				if got := w.readLog(); tt.noRead && len(got) != 0 {
					t.Errorf("records read = %q, want none", got)
				}
				if tt.noSample && w.sampled != 0 {
					t.Errorf("%d identity samples were taken, want none", w.sampled)
				}
				if !tt.unchecked {
					w.checkGuardian(tt.left)
				}
				w.report()
			})
		})
	}
}

// rshTReplace decides the replace-stop's choice of target and its stop: the stop of the original expected record
// when the port's holder is that publication, a replacement refused before anything is requested, and the
// comparison read and the wait when the port has no holder. The deadline is the replace-stop's.
func rshTReplace(t *testing.T) {
	tests := map[string]struct {
		stored       rshTPub
		exp          rshTPub
		class        ownership.Class
		validation   rshTPub
		stopErr      error
		stopCancel   bool
		eventCancel  bool
		endedAtEntry bool
		compare      rshTCall
		samples      []rshTSample
		want         string
		callerErr    error
		// requested is true when the row requires the request event for the expected process number and then the
		// stop request for the whole expected record, and nothing else; eventOnly requires the request event alone;
		// otherwise nothing may be requested.
		// wantRemove, left, unchecked, noRead and noSample are as in the closed-listener table.
		requested  bool
		eventOnly  bool
		wantRemove bool
		left       rshTPub
		unchecked  bool
		noRead     bool
		noSample   bool
		// endInSetup ends the caller's context the first time the step derives a context from it or waits for its end.
		endInSetup bool
	}{
		// Catches a stop requested without its request event, or the event written after the request.
		"success: a holder that is the expected publication is stopped through its record, after the request event": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTA, requested: true, unchecked: true,
		},
		// Catches the stop requested for the validation's record instead of the selected publication's.
		"success: the stop names the expected record, not the validation's record of the same publication": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTAOtherVersion, requested: true, unchecked: true,
		},
		// Catches a validation compared without its generation.
		"error: a holder that differs only in the generation is a replacement, and nothing is requested": {
			stored: rshTBSamePID, exp: rshTA, class: ownership.Ours, validation: rshTBSamePID,
			want: rshTTextReplaced, left: rshTBSamePID,
		},
		// Catches a validation compared without its start token.
		"error: a holder that differs only in the start token is a replacement": {
			stored: rshTBSamePIDToken, exp: rshTA, class: ownership.Ours, validation: rshTBSamePIDToken,
			want: rshTTextReplaced, left: rshTBSamePIDToken,
		},
		// Catches a validation compared without its process number, which requests the stop of another process.
		"error: a holder that differs only in the process number is a replacement, and nothing is requested": {
			stored: rshTBOtherPID, exp: rshTA, class: ownership.Ours, validation: rshTBOtherPID,
			want: rshTTextReplaced, left: rshTBOtherPID,
		},
		// Catches a new target selected from the validation when the settled reading held none, or a failure text.
		"success: without an expected record nothing is requested and the holder's record is kept": {
			stored: rshTBOtherPID, class: ownership.Ours, validation: rshTBOtherPID, left: rshTBOtherPID,
		},
		// Catches a record read now adopted as the target when the settled reading held none.
		"success: without an expected record and with no holder nothing is stopped": {
			stored: rshTBOtherPID, class: ownership.Unowned, left: rshTBOtherPID, noSample: true,
		},
		// Catches a still-running result reported with another text, or as a success.
		"error: a stop that leaves the same lifetime running is still running": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTA, stopErr: rshTPlanted.still, requested: true,
			want: "could not stop the shim supervisor on :47123 (PID 4101); it is still running after the stop request", unchecked: true,
		},
		// Catches an ownership refusal reported as still running, or without the refusal's own text.
		"error: a stop refused for unproven ownership names the refusal": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTA, stopErr: rshTPlanted.unowned, requested: true,
			want: "could not establish the ownership of the shim supervisor on :47123 (PID 4101); nothing more was signalled: " +
				"process ownership not established: record guardian names another process, generation or start token than expected",
			unchecked: true,
		},
		// Catches an ownership refusal that also matches absence taken as a completed stop.
		"error: a stop refusal that also matches absence is the ownership refusal with its full detail": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTA, stopErr: rshTPlanted.unownedAbsent, requested: true,
			want: "could not establish the ownership of the shim supervisor on :47123 (PID 4101); nothing more was signalled: " +
				"process ownership not established: record guardian: file does not exist",
			unchecked: true,
		},
		// Catches any other stop error reported as still running or as a refusal.
		"error: any other stop error leaves the stop unfinished": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTA, stopErr: rshTPlanted.busy, requested: true,
			want: "could not finish stopping the shim supervisor on :47123 (PID 4101): record guardian: the ownership records were busy", unchecked: true,
		},
		// Catches a stop's nil result reported as a success although the caller ended during the stop.
		"error: the caller's end during the stop is the caller's error, even when the stop reports success": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTA, stopCancel: true, requested: true,
			callerErr: context.Canceled, unchecked: true,
		},
		// Catches a stop requested although the caller ended while the request event was written.
		"error: the caller's end during the request event is the caller's error, and no stop is requested": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTA, eventCancel: true, eventOnly: true,
			callerErr: context.Canceled, left: rshTA,
		},
		// Catches a step that records its intent or requests a stop before it checks the caller.
		"error: a caller that ended before the step requests nothing for a holder that is the expected publication": {
			stored: rshTA, exp: rshTA, class: ownership.Ours, validation: rshTA, endedAtEntry: true,
			callerErr: context.Canceled, left: rshTA, noRead: true,
		},
		// Catches a step that reports success without an expected record before it checks the caller.
		"error: a caller that ended before the step gets its error without an expected record": {
			stored: rshTBOtherPID, class: ownership.Ours, validation: rshTBOtherPID, endedAtEntry: true,
			callerErr: context.Canceled, left: rshTBOtherPID, noRead: true,
		},
		// Catches a comparison read made before the caller is checked.
		"error: with no holder, a caller that ended before the step reads nothing": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, endedAtEntry: true,
			callerErr: context.Canceled, left: rshTA, noRead: true, noSample: true,
		},
		// Catches a supervisor without a holder asked to stop, or its record left behind after a proven exit.
		"success: with no holder the unchanged record is compared, proven gone and retired, with nothing requested": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, samples: []rshTSample{rshTGone}, wantRemove: true,
		},
		// Catches a confirmed absence at the comparison read taken as a failure.
		"success: with no holder and the record absent at the comparison, a proven exit completes": {
			exp: rshTA, class: ownership.Unowned, samples: []rshTSample{rshTGone},
		},
		// Catches a confirmed absence at the comparison read taken as proof that the process exited.
		"error: with no holder and the record absent, a lifetime live until the deadline leaves the exit unconfirmed": {
			exp: rshTA, class: ownership.Unowned, samples: []rshTSample{rshTLive},
			want: rshTTextUnconfirmed,
		},
		// Catches a publication read at the comparison adopted as the target, or waited for.
		"error: with no holder, a comparison that differs only in the generation is a replacement at once": {
			stored: rshTBSamePID, exp: rshTA, class: ownership.Unowned,
			want: rshTTextReplaced, left: rshTBSamePID, noSample: true,
		},
		// Catches a comparison that ignores the process number.
		"error: with no holder, a comparison that differs only in the process number is a replacement at once": {
			stored: rshTBOtherPID, exp: rshTA, class: ownership.Unowned,
			want: rshTTextReplaced, left: rshTBOtherPID, noSample: true,
		},
		// Catches a comparison that ignores the start token.
		"error: with no holder, a comparison that differs only in the start token is a replacement at once": {
			stored: rshTBSamePIDToken, exp: rshTA, class: ownership.Unowned,
			want: rshTTextReplaced, left: rshTBSamePIDToken, noSample: true,
		},
		// Catches a comparison whose mirror repair error is taken for absence, so that the wait starts.
		"error: with no holder, a replacement returned with a mirror repair error that also matches absence is a replacement at once": {
			stored: rshTBSamePID, exp: rshTA, class: ownership.Unowned, compare: rshTCall{extra: rshTPlanted.mirror},
			want: rshTTextReplaced, left: rshTBSamePID, noSample: true,
		},
		// Catches a comparison read error taken as absence.
		"error: with no holder, a comparison read error other than absence leaves the stop unfinished": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, compare: rshTCall{fail: rshTPlanted.read},
			want: "could not finish stopping the shim supervisor on :47123 (PID 4101): the supervisor record could not be read",
			left: rshTA, noSample: true,
		},
		// Catches a comparison that returns after the deadline followed by a sample.
		"error: with no holder, a comparison read held to the deadline leaves the exit unconfirmed with no sample": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, compare: rshTCall{hold: true},
			want: rshTTextUnconfirmed, left: rshTA, noSample: true,
		},
		// Catches a late comparison interpreted: the replacement it returns after the deadline is not a result.
		"error: with no holder, a replacement returned after the deadline still leaves only the exit unconfirmed": {
			stored: rshTBSamePID, exp: rshTA, class: ownership.Unowned, compare: rshTCall{hold: true},
			want: rshTTextUnconfirmed, left: rshTBSamePID, noSample: true,
		},
		// Catches a comparison read interpreted although the caller ended during it.
		"error: with no holder, the caller's end during the comparison read is the caller's error": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, compare: rshTCall{cancel: true},
			callerErr: context.Canceled, left: rshTA, noSample: true,
		},
		// Catches a pause that is not clipped to what remains: the comparison read takes 30 ms, so the last pause before
		// the deadline is 20 ms.
		"error: with no holder, the last pause before the deadline is clipped to what remains": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, compare: rshTCall{delay: 30 * time.Millisecond}, samples: []rshTSample{rshTLive},
			want: rshTTextUnconfirmed, left: rshTA,
		},
		// Catches a fresh deadline granted to the wait after a comparison read that took a second.
		"error: with no holder, the wait after the comparison keeps the comparison's deadline": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, compare: rshTCall{delay: time.Second}, samples: []rshTSample{rshTLive},
			want: rshTTextUnconfirmed, left: rshTA,
		},
		// Catches a comparison whose record lock outlasted the deadline reported as an unconfirmed exit: the read failed
		// with the lock wait's error at the deadline, which is a storage failure, not a late reading.
		"error: with no holder, a comparison read whose record lock outlasts the deadline leaves the stop unfinished with the lock's error": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, compare: rshTCall{fail: recStopRowsTPlanted.lockWait, hold: true},
			want: "could not finish stopping the shim supervisor on :47123 (PID 4101): " +
				"the wait for the record lock ended before the lock was free: context deadline exceeded",
			left: rshTA, noSample: true,
		},
		// Catches the lock wait's error examined before the caller: the caller ended as the lock wait failed.
		"error: with no holder, the caller's end as the comparison's record lock outlasts the deadline is the caller's error": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, compare: rshTCall{fail: recStopRowsTPlanted.lockWait, hold: true, cancel: true},
			callerErr: context.Canceled, left: rshTA, noSample: true,
		},
		// Catches a comparison read error mapped through the stop's own results: nothing was asked to stop, so an error
		// of the record store that also matches the ownership refusal is a storage failure, not a refusal.
		"error: with no holder, a comparison read error that wraps the ownership refusal leaves the stop unfinished with its full text": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, compare: rshTCall{fail: recStopRowsTPlanted.readNotOwned},
			want: "could not finish stopping the shim supervisor on :47123 (PID 4101): " +
				"process ownership not established: the record lock file belongs to another user",
			left: rshTA, noSample: true,
		},
		// Catches an observation context that has ended taken as the local deadline: the caller was live when the step
		// was entered and ended while the comparison's observation context was derived from it.
		"error: with no holder, a caller that ends while the comparison is set up gets its error, not an expired deadline": {
			stored: rshTA, exp: rshTA, class: ownership.Unowned, endInSetup: true,
			callerErr: context.Canceled, left: rshTA, noRead: true, noSample: true,
		},
		// Catches the deadline judged only after the comparison's error was examined: the read returned in time with
		// another publication, and the deadline passes while its mirror repair error is examined, so the result is a
		// replacement, not an unconfirmed exit.
		"error: with no holder, a replacement returned in time with a slowly examined mirror repair error is a replacement": {
			stored: rshTBSamePID, exp: rshTA, class: ownership.Unowned,
			compare: rshTCall{extra: recStopRowsTSlowMirror{pause: rshTReplaceDeadline + rshTPause}},
			want:    rshTTextReplaced, left: rshTBSamePID, noSample: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := rshTNewWorld(t, rshTReplaceDeadline, tt.exp, 0)
				w.publish("guardian", tt.stored)
				w.samples, w.compare, w.stopCancel, w.eventCancel = tt.samples, tt.compare, tt.stopCancel, tt.eventCancel
				w.stopErr = map[string]error{"guardian": tt.stopErr}
				if tt.endedAtEntry {
					w.endBeforeCall()
				}
				if tt.endInSetup {
					w.caller = &recStopRowsTSetupCaller{Context: w.caller, end: w.endBeforeCall}
				}
				exp := tt.exp.record(w.root, "guardian")
				owner := ownership.Owner{Class: tt.class}
				if tt.class == ownership.Ours {
					owner.PID, owner.Record = tt.validation.pid, tt.validation.record(w.root, "guardian")
				}
				ok, reason, err := rshTInvoke(t, func() (string, error) {
					return launch.RecordedStopReplace(w.helper(), w.caller, exp, owner, w.deadline)
				})
				if !ok {
					return
				}
				rshTCheckResult(t, reason, err, tt.want, tt.callerErr)
				if tt.callerErr == nil {
					w.checkBudget(reason)
				}
				var want []rshTRequest
				switch {
				case tt.requested:
					want = []rshTRequest{
						{Kind: "requested", Name: "guardian", Expected: procinfo.Record{PID: exp.PID}},
						{Kind: "stop", Name: "guardian", Expected: exp},
					}
				case tt.eventOnly:
					want = []rshTRequest{{Kind: "requested", Name: "guardian", Expected: procinfo.Record{PID: exp.PID}}}
				}
				if diff := gocmp.Diff(want, w.requestLog("requested", "stop")); diff != "" {
					t.Errorf("requests (-want +got):\n%s", diff)
				}
				var wantRemove []rshTRequest
				if tt.wantRemove {
					wantRemove = []rshTRequest{{Kind: "remove", Name: "guardian", Expected: exp}}
				}
				if diff := gocmp.Diff(wantRemove, w.requestLog("remove")); diff != "" {
					t.Errorf("conditional removals (-want +got):\n%s", diff)
				}
				if got := w.readLog(); tt.noRead && len(got) != 0 {
					t.Errorf("records read = %q, want none", got)
				}
				if tt.noSample && w.sampled != 0 {
					t.Errorf("%d identity samples were taken, want none", w.sampled)
				}
				if !tt.unchecked {
					w.checkGuardian(tt.left)
				}
				w.report()
			})
		})
	}
}

// rshTRelease decides the wait for the public port's release after the supervisor was stopped.
func rshTRelease(t *testing.T) {
	const (
		withPID    = `could not stop the shim supervisor on :47123 (PID 4101); run "/opt/model-gateway/bin/claude-code-model-gateway" stop, then ensure`
		withoutPID = `could not stop the shim supervisor on :47123; run "/opt/model-gateway/bin/claude-code-model-gateway" stop, then ensure`
	)
	tests := map[string]struct {
		pid            int
		dials          []rshTDial
		turn           bool
		pauseCancel    bool
		callerDeadline time.Duration
		endedAtEntry   bool
		want           string
		callerErr      error
		noProbe        bool
		// enteredAfter is how long after the observation deadline was set the step is entered, the caller still live.
		enteredAfter time.Duration
	}{
		// Catches a refusal not taken as the release.
		"success: an in-budget connection refusal establishes the release": {
			pid: 4101, dials: []rshTDial{{answer: rshTRefused}},
		},
		// Catches a wait that gives up after the first probe finds the port listening.
		"success: a listening port is probed again until it refuses": {
			pid: 4101, dials: []rshTDial{{answer: rshTListening}, {answer: rshTListening}, {answer: rshTRefused}},
		},
		// Catches a wait whose budget ends before the deadline: the port refuses only shortly before it.
		"success: a port listening until shortly before the deadline is still seen released": {
			pid: 4101, dials: []rshTDial{{answer: rshTListening}}, turn: true,
		},
		// Catches a probe timeout that ends the wait with the remedy at once.
		"success: probes that time out are repeated until a refusal": {
			pid: 4101, dials: []rshTDial{{answer: rshTTimedOut}}, turn: true,
		},
		// Catches another dial error that ends the wait with the remedy at once.
		"success: probes that fail with another dial error are repeated until a refusal": {
			pid: 4101, dials: []rshTDial{{answer: rshTUnreachable}}, turn: true,
		},
		// Catches a port still listening reported as released, a probe of another endpoint (which has no listener and
		// so refuses), or a remedy without the owner's number.
		"error: a port still listening at the deadline names the owner's process number in the remedy": {
			pid: 4101, dials: []rshTDial{{answer: rshTListening}}, want: withPID,
		},
		// Catches a remedy that names a process number when the owner had none.
		"error: a port still listening at the deadline without an observed owner names no process number": {
			dials: []rshTDial{{answer: rshTListening}}, want: withoutPID,
		},
		// Catches a probe timeout taken as a port that no longer listens.
		"error: a probe that times out establishes nothing": {
			pid: 4101, dials: []rshTDial{{answer: rshTTimedOut}}, want: withPID,
		},
		// Catches any dial error taken as the release.
		"error: a dial error other than a refusal establishes nothing": {
			pid: 4101, dials: []rshTDial{{answer: rshTUnreachable}}, want: withPID,
		},
		// Catches a refusal accepted although it arrived after its own probe's deadline, while the wait still ran.
		"error: a refusal that arrives after its own probe's deadline establishes nothing": {
			pid: 4101, dials: []rshTDial{{answer: rshTRefused, afterProbe: true}, {answer: rshTListening}}, want: withPID,
		},
		// Catches a refusal accepted although it returned after the deadline.
		"error: a refusal that returns after the deadline establishes nothing": {
			pid: 4101, dials: []rshTDial{{answer: rshTRefused, late: true}}, want: withPID,
		},
		// Catches the caller's end during a probe reported as the release.
		"error: the caller's end during a probe that then reports a refusal is the caller's error, not a release": {
			pid: 4101, dials: []rshTDial{{answer: rshTRefused, cancel: true}}, callerErr: context.Canceled,
		},
		// Catches a pause whose error is ignored, so that probing goes on after the caller ended.
		"error: the caller's end during a pause is the caller's error": {
			pid: 4101, dials: []rshTDial{{answer: rshTListening}}, pauseCancel: true, callerErr: context.Canceled,
		},
		// Catches a caller's end reported as cancellation whatever ended it, or as an unreleased port.
		"error: the caller's own deadline, earlier than the observation deadline, is the caller's error": {
			pid: 4101, dials: []rshTDial{{answer: rshTListening}}, callerDeadline: rshTCallerDeadline, callerErr: context.DeadlineExceeded,
		},
		// Catches a step that probes before it checks the caller.
		"error: a caller that ended before the step probes nothing": {
			pid: 4101, dials: []rshTDial{{answer: rshTRefused}}, endedAtEntry: true, callerErr: context.Canceled, noProbe: true,
		},
		// Catches the deadline checked before the caller's context.
		"error: the caller's end is checked before the deadline": {
			pid: 4101, dials: []rshTDial{{answer: rshTRefused, late: true, cancel: true}}, callerErr: context.Canceled,
		},
		// Catches a probe dialled without first checking the clock against the deadline: the step is entered at the
		// deadline, and the probe it must not make would be refused and so report a release.
		"error: a step entered at the deadline makes no probe": {
			pid: 4101, dials: []rshTDial{{answer: rshTRefused}}, enteredAfter: rshTReplaceDeadline, want: withPID, noProbe: true,
		},
		// Catches the same probe when the deadline passed one poll interval before the step was entered.
		"error: a step entered after the deadline makes no probe": {
			pid: 4101, dials: []rshTDial{{answer: rshTRefused}}, enteredAfter: rshTReplaceDeadline + rshTPause, want: withPID, noProbe: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := rshTNewWorld(t, rshTReplaceDeadline, rshTPub{}, tt.callerDeadline)
				w.dials, w.pauseCancel = tt.dials, tt.pauseCancel
				if tt.turn {
					w.turnAt, w.turnDial = rshTTurn, rshTDial{answer: rshTRefused}
				}
				if tt.endedAtEntry {
					w.endBeforeCall()
				}
				if tt.enteredAfter > 0 {
					time.Sleep(tt.enteredAfter)
				}
				ok, reason, err := rshTInvoke(t, func() (string, error) {
					return launch.RecordedStopAwaitRelease(w.helper(), w.caller, tt.pid, w.deadline)
				})
				if !ok {
					return
				}
				rshTCheckResult(t, reason, err, tt.want, tt.callerErr)
				if tt.callerErr == nil {
					w.checkBudget(reason)
				}
				for i, c := range w.conns {
					if !c.closed.Load() {
						t.Errorf("the connection of listening probe %d was not closed by the time the step returned", i+1)
					}
				}
				if got := w.requestLog("requested", "stop", "remove"); len(got) != 0 {
					t.Errorf("requests = %+v, want none: the release wait signals and removes nothing", got)
				}
				if tt.noProbe && w.dialed != 0 {
					t.Errorf("%d probes were made, want none", w.dialed)
				}
				w.report()
			})
		})
	}
	recStopRowsTReleaseReturns(t)
}

// rshTOrphans decides the recorded-orphan pass after a replace-stop: only the worker and proxy records are read and
// visited, each stopped with the record read, and the caller's end ends the pass.
func rshTOrphans(t *testing.T) {
	tests := map[string]struct {
		stored       map[string]rshTPub
		reads        map[string]rshTCall
		stopErr      map[string]error
		stopCancel   bool
		endedAtEntry bool
		// stops are the stop requests, by name, in any order. When the caller's context ends during the pass, the
		// stops are instead required to be at most maxStops requests, each of shim or proxy with the record read.
		stops     []string
		maxStops  int
		callerErr error
	}{
		// Catches a pass that reads any record but shim and proxy, stops the supervisor record, or stops with a record
		// other than the one read.
		"success: the worker and proxy records are stopped with the records read, and a supervisor record present now is not": {
			stored: map[string]rshTPub{"guardian": rshTBOtherPID, "shim": rshTShim, "proxy": rshTProxy},
			stops:  []string{"proxy", "shim"},
		},
		// Catches an absent record stopped, or ending the pass.
		"success: an absent record skips its name": {
			stored: map[string]rshTPub{"proxy": rshTProxy},
			stops:  []string{"proxy"},
		},
		// Catches a failed stop that ends the pass while the caller is live, or is returned.
		"success: a failed stop of one name is ignored while the caller is live": {
			stored:  map[string]rshTPub{"shim": rshTShim, "proxy": rshTProxy},
			stopErr: map[string]error{"shim": rshTPlanted.unowned, "proxy": rshTPlanted.unowned},
			stops:   []string{"proxy", "shim"},
		},
		// Catches a valid record returned with a mirror repair error taken as unreadable.
		"success: a record returned with a mirror repair error is read and stopped": {
			stored: map[string]rshTPub{"shim": rshTShim, "proxy": rshTProxy},
			reads:  map[string]rshTCall{"shim": {extra: fmt.Errorf("%w: mirror", procinfo.ErrMirrorRepair)}},
			stops:  []string{"proxy", "shim"},
		},
		// Catches a stop requested for a record that could not be read.
		"success: a record that cannot be read is skipped": {
			stored: map[string]rshTPub{"shim": rshTShim, "proxy": rshTProxy},
			reads:  map[string]rshTCall{"shim": {fail: errors.New("the worker record could not be read")}},
			stops:  []string{"proxy"},
		},
		// Catches a pass that goes on to the next name, or returns nil, after the caller ended during a stop.
		"error: the caller's end during a stop ends the pass with the caller's error": {
			stored:     map[string]rshTPub{"shim": rshTShim, "proxy": rshTProxy},
			stopCancel: true, maxStops: 1, callerErr: context.Canceled,
		},
		// Catches a read interpreted, or followed by a stop or another read, after the caller ended during it.
		"error: the caller's end during a read ends the pass with the caller's error": {
			stored:   map[string]rshTPub{"shim": rshTShim, "proxy": rshTProxy},
			reads:    map[string]rshTCall{"shim": {cancel: true}, "proxy": {cancel: true}},
			maxStops: 0, callerErr: context.Canceled,
		},
		// Catches a pass that reads before it checks the caller.
		"error: a caller that ended before the pass reads and stops nothing": {
			stored:       map[string]rshTPub{"shim": rshTShim, "proxy": rshTProxy},
			endedAtEntry: true, maxStops: 0, callerErr: context.Canceled,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := rshTNewWorld(t, 0, rshTPub{}, 0)
				for _, n := range []string{"guardian", "shim", "proxy"} {
					w.publish(n, tt.stored[n])
				}
				w.orphanPass, w.orphanRead, w.stopErr, w.stopCancel = true, tt.reads, tt.stopErr, tt.stopCancel
				if tt.endedAtEntry {
					w.endBeforeCall()
				}
				ok, _, err := rshTInvoke(t, func() (string, error) {
					return "", launch.RecordedStopOrphans(w.helper(), w.caller)
				})
				if !ok {
					return
				}
				rshTCheckResult(t, "", err, "", tt.callerErr)
				got := w.requestLog("requested", "stop", "remove")
				if tt.endedAtEntry {
					if reads := w.readLog(); len(reads) != 0 {
						t.Errorf("records read = %q, want none", reads)
					}
				}
				if tt.callerErr != nil {
					if len(got) > tt.maxStops {
						t.Errorf("requests = %+v, want at most %d", got, tt.maxStops)
					}
					for _, r := range got {
						member := r.Kind == "stop" && (r.Name == "shim" || r.Name == "proxy") && r.Expected == tt.stored[r.Name].record(w.root, r.Name)
						if !member {
							t.Errorf("request %+v is not a stop of shim or proxy with the record read", r)
						}
					}
					w.report()
					return
				}
				slices.SortFunc(got, func(a, b rshTRequest) int { return strings.Compare(a.Name, b.Name) })
				var want []rshTRequest
				for _, n := range tt.stops {
					want = append(want, rshTRequest{Kind: "stop", Name: n, Expected: tt.stored[n].record(w.root, n)})
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("stop requests, ordered by name (-want +got):\n%s", diff)
				}
				w.report()
			})
		})
	}
}

// rshTFailureTexts decides the one text of every failed stop, for each record name.
func rshTFailureTexts(t *testing.T) {
	tests := map[string]struct {
		name string
		pid  int
		err  error
		want string
	}{
		// Catches a still-running text that names the record's own component instead of the supervisor.
		"error: still running, for the supervisor": {
			name: "guardian", pid: 4101, err: rshTPlanted.still,
			want: "could not stop the shim supervisor on :47123 (PID 4101); it is still running after the stop request",
		},
		// Catches a still-running text for the worker that names the request worker.
		"error: still running, for the worker, names the shim supervisor": {
			name: "shim", pid: 4201, err: fmt.Errorf("%w: process 4201 is still running after the kill", ownership.ErrStillRunning),
			want: "could not stop the shim supervisor on :47123 (PID 4201); it is still running after the stop request",
		},
		// Catches a still-running text for the proxy that names the proxy.
		"error: still running, for the proxy, names the shim supervisor": {
			name: "proxy", pid: 4301, err: fmt.Errorf("%w: process 4301 is still running after the kill", ownership.ErrStillRunning),
			want: "could not stop the shim supervisor on :47123 (PID 4301); it is still running after the stop request",
		},
		// Catches an ownership refusal without its detail, or under another component name.
		"error: unproven ownership of the supervisor": {
			name: "guardian", pid: 4101, err: rshTPlanted.unowned,
			want: "could not establish the ownership of the shim supervisor on :47123 (PID 4101); nothing more was signalled: " +
				"process ownership not established: record guardian names another process, generation or start token than expected",
		},
		// Catches the worker named by its record name or as the supervisor.
		"error: unproven ownership of the worker names the request worker": {
			name: "shim", pid: 4201, err: fmt.Errorf("%w: record shim: the live process has no readable start token", ownership.ErrNotOwned),
			want: "could not establish the ownership of the request worker on :47123 (PID 4201); nothing more was signalled: " +
				"process ownership not established: record shim: the live process has no readable start token",
		},
		// Catches the proxy named as the supervisor.
		"error: unproven ownership of the proxy names the proxy": {
			name: "proxy", pid: 4301, err: fmt.Errorf("%w: record proxy was replaced before the terminated", ownership.ErrNotOwned),
			want: "could not establish the ownership of the proxy on :47123 (PID 4301); nothing more was signalled: " +
				"process ownership not established: record proxy was replaced before the terminated",
		},
		// Catches a replacement reported with the unfinished text.
		"error: a replaced supervisor record": {
			name: "guardian", pid: 4101, err: launch.ErrRecordReplaced, want: rshTTextReplaced,
		},
		// Catches the worker named as the supervisor in the replaced-record text.
		"error: a replaced worker record": {
			name: "shim", pid: 4201, err: launch.ErrRecordReplaced,
			want: "the pid record of the request worker on :47123 changed since PID 4201 was selected; the replacement was not signalled",
		},
		// Catches an unconfirmed exit reported as still running.
		"error: an unconfirmed exit of the supervisor": {
			name: "guardian", pid: 4101, err: launch.ErrExitUnconfirmed, want: rshTTextUnconfirmed,
		},
		// Catches the proxy named as the supervisor in the unconfirmed-exit text.
		"error: an unconfirmed exit of the proxy": {
			name: "proxy", pid: 4301, err: launch.ErrExitUnconfirmed,
			want: "could not confirm that the proxy on :47123 (PID 4301) exited; nothing was signalled",
		},
		// Catches any other error reported as still running, or without its own text.
		"error: any other error of the worker's stop is unfinished": {
			name: "shim", pid: 4201, err: errors.New("record shim: process 4201 is gone and the terminate was attempted, but removing its record did not complete: read-only file system"),
			want: "could not finish stopping the request worker on :47123 (PID 4201): " +
				"record shim: process 4201 is gone and the terminate was attempted, but removing its record did not complete: read-only file system",
		},
		// Catches an expired observation deadline reported as an unconfirmed exit or as still running.
		"error: an expired observation deadline is unfinished": {
			name: "guardian", pid: 4101, err: context.DeadlineExceeded, want: rshTTextLate,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ok, got, _ := rshTInvoke(t, func() (string, error) {
				return launch.StopFailure(tt.name, rshTPort, tt.pid, tt.err), nil
			})
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("StopFailure(%q, %d, %d, %v) (-want +got):\n%s", tt.name, rshTPort, tt.pid, tt.err, diff)
			}
		})
	}
}

// recStopRowsTPlanted holds the record store failures the stand-ins plant. lockWait is the error of a record lock wait
// that its context ended at the observation deadline, spelled as the store spells it; the others are storage failures
// that also match a result of a stop, which no storage failure is.
var recStopRowsTPlanted = struct {
	lockWait, readNotOwned, removeNotOwned, removeStillRunning error
}{
	lockWait:           fmt.Errorf("the wait for the record lock ended before the lock was free: %w", context.DeadlineExceeded),
	readNotOwned:       fmt.Errorf("%w: the record lock file belongs to another user", ownership.ErrNotOwned),
	removeNotOwned:     fmt.Errorf("%w: the record directory belongs to another user", ownership.ErrNotOwned),
	removeStillRunning: fmt.Errorf("%w: the record was still present after its removal", ownership.ErrStillRunning),
}

// recStopRowsTSlowMirror is a mirror repair error returned beside a valid record. Examining it takes pause of the
// bubble's clock every time it is unwrapped, so the clock moves after the read returned and before the step can act on
// what it read.
type recStopRowsTSlowMirror struct {
	pause time.Duration
}

func (recStopRowsTSlowMirror) Error() string {
	return "record guardian: the decimal mirror could not be repaired"
}

func (e recStopRowsTSlowMirror) Unwrap() error {
	time.Sleep(e.pause)
	return procinfo.ErrMirrorRepair
}

// recStopRowsTSetupCaller is a caller's context that is live when the step is entered and ends the first time the step
// derives a context from it or waits for its end, before the step can make its first call. Its error is not hooked:
// how often a step asks for it decides nothing.
type recStopRowsTSetupCaller struct {
	context.Context
	end  func()
	once sync.Once
}

func (c *recStopRowsTSetupCaller) Deadline() (time.Time, bool) {
	c.once.Do(c.end)
	return c.Context.Deadline()
}

func (c *recStopRowsTSetupCaller) Done() <-chan struct{} {
	c.once.Do(c.end)
	return c.Context.Done()
}

// recStopRowsTSlowError is an error whose examination takes pause of the bubble's clock every time it is unwrapped to
// err, so the clock moves after the call that returned it and before the step can act on it.
type recStopRowsTSlowError struct {
	pause time.Duration
	err   error
}

func (e recStopRowsTSlowError) Error() string { return e.err.Error() }

func (e recStopRowsTSlowError) Unwrap() error {
	time.Sleep(e.pause)
	return e.err
}

// recStopRowsTCountedError is an error that counts every time it is unwrapped to err: every errors.Is or errors.As
// that examines it unwraps it.
type recStopRowsTCountedError struct {
	count *atomic.Int32
	err   error
}

func (e recStopRowsTCountedError) Error() string { return e.err.Error() }

func (e recStopRowsTCountedError) Unwrap() error {
	e.count.Add(1)
	return e.err
}

// recStopRowsTLagCaller is a caller's context whose end is seen at once through its own Err and Done, and reaches the
// contexts derived from it only one poll interval of the bubble's clock later. The context package hands such a
// context's end to its derived contexts through AfterFunc, which this type implements and delays; an ordinary
// cancellable context would end them in the same call. So when a probe ends it and returns at once, the caller's
// context has ended and the probe's context has not. Every goroutine it starts is counted in workers, which the row
// waits for in a cleanup registered before the step is invoked, so the bubble's root outlives them.
type recStopRowsTLagCaller struct {
	done    chan struct{}
	workers *sync.WaitGroup
	mu      sync.Mutex
	err     error
	next    int
	after   map[int]func()
}

func (*recStopRowsTLagCaller) Deadline() (time.Time, bool) { return time.Time{}, false }

func (c *recStopRowsTLagCaller) Done() <-chan struct{} { return c.done }

func (c *recStopRowsTLagCaller) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (*recStopRowsTLagCaller) Value(any) any { return nil }

// AfterFunc registers f to run once the context has ended and returns the function that unregisters it.
func (c *recStopRowsTLagCaller) AfterFunc(f func()) func() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		c.workers.Go(f)
		return func() bool { return false }
	}
	if c.after == nil {
		c.after = make(map[int]func())
	}
	id := c.next
	c.next++
	c.after[id] = f
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		_, registered := c.after[id]
		delete(c.after, id)
		return registered
	}
}

// end cancels the context at once and runs the registered functions one poll interval later.
func (c *recStopRowsTLagCaller) end() {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	c.err = context.Canceled
	close(c.done)
	pending := c.after
	c.after = nil
	c.mu.Unlock()
	c.workers.Go(func() {
		time.Sleep(rshTPause)
		for _, f := range pending {
			f()
		}
	})
}

// recStopRowsTReleaseReturns decides what the release wait does with what a probe returned: a refusal returned before
// the deadline establishes the release even when examining its error outlasts the deadline, and a caller that had
// ended by the time a probe returned is answered before the probe's error is examined. The probe of these rows answers
// the first probe as the row says and refuses any later one; it starts nothing and sends nothing.
func recStopRowsTReleaseReturns(t *testing.T) {
	tests := map[string]struct {
		slowRefusal bool
		lagCancel   bool
		want        string
		callerErr   error
	}{
		// Catches a refusal judged against the deadline again after its error was examined: it returned in time, and
		// the deadline passes only while its error is examined.
		"success: a refusal returned in time establishes the release, even when examining it outlasts the deadline": {
			slowRefusal: true,
		},
		// Catches the probe's error examined before the caller is checked, and the probe's own context checked in place
		// of the caller's: the caller ended before the probe returned and its end has not reached the probe's context
		// yet. The connection returned beside the error is still closed.
		"error: a caller ended when a probe returns gets its error, with the connection closed and the probe's error unexamined": {
			lagCancel: true, callerErr: context.Canceled,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := rshTNewWorld(t, rshTReplaceDeadline, rshTPub{}, 0)
				var lag *recStopRowsTLagCaller
				if tt.lagCancel {
					var workers sync.WaitGroup
					t.Cleanup(workers.Wait)
					lag = &recStopRowsTLagCaller{done: make(chan struct{}), workers: &workers}
					w.caller = lag
				}
				var dialed, traversals atomic.Int32
				var conns []*rshTConn
				h := w.helper()
				h.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
					w.observe("a connect probe", ctx, true, true)
					refused := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
					if !rshTSupervisorEndpoint(network, address) {
						w.problem("a connect probe went to %s %q, not to the supervisor's endpoint tcp4 127.0.0.1:47123", network, address)
						return nil, refused
					}
					if dialed.Add(1) > 1 {
						return nil, refused
					}
					switch {
					case tt.slowRefusal:
						return nil, recStopRowsTSlowError{pause: rshTReplaceDeadline + rshTPause, err: refused}
					case tt.lagCancel:
						lag.end()
						if ctx.Err() != nil {
							w.problem("the caller's end reached the probe's context before the probe returned, so the row cannot tell the two apart")
						}
						conn, peer := net.Pipe()
						t.Cleanup(func() { _ = peer.Close() })
						c := &rshTConn{Conn: conn}
						conns = append(conns, c)
						return c, recStopRowsTCountedError{count: &traversals, err: refused}
					}
					return nil, refused
				}
				ok, reason, err := rshTInvoke(t, func() (string, error) {
					return launch.RecordedStopAwaitRelease(h, w.caller, 4101, w.deadline)
				})
				if !ok {
					return
				}
				rshTCheckResult(t, reason, err, tt.want, tt.callerErr)
				if got := dialed.Load(); got != 1 {
					t.Errorf("%d probes were made, want exactly 1", got)
				}
				if got := traversals.Load(); got != 0 {
					t.Errorf("the probe's error was examined %d times after the caller had ended, want 0", got)
				}
				for i, c := range conns {
					if !c.closed.Load() {
						t.Errorf("the connection returned by probe %d was not closed by the time the step returned", i+1)
					}
				}
				w.report()
			})
		})
	}
}
