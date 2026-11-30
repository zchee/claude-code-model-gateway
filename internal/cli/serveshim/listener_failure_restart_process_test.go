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

//go:build process && linux

package serveshim_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// Process ownership in TestListenerFailureStopsRestartsInFlight. The rows start no process themselves and never signal,
// probe, wait for or reap a process by its number. The supervisor runs in this process, as the restart route's rows
// run it, and starts, signals and reaps every process: its worker, the counting child behind the configured launcher,
// through its spawn, its ordered stop (which closes the worker's liveness pipe, on which the child says goodbye and
// exits) and its exit watcher; the configured launcher's version command, which the launcher answers itself; and the
// stable binary's version command, which execs the native fixture's version role. readVersion bounds each version
// command by 5 s, ends it on the stop and is its only reaper; the version role arms its own 20 s alarm at entry and has
// no descendant. The stable binary exits 64 at once for every invocation but its version command. The rows only
// accept and answer the version role's authenticated connection. Files: the row creates the home, the state directory,
// the stage directory and the stable binary under its own temporary directory; the supervisor writes its state
// directory; the native fixture writes its private stage directory and its socket directory, as its package documents.

const (
	// lfrTVersionLimit is the version reader's own limit on one version command, counted from its call; the restart
	// is sent before that call.
	lfrTVersionLimit = 5 * time.Second
	// lfrTStopMargin is how much earlier than that limit, counted from the restart's sending, the stop must be claimed
	// for the row to tell that the restart was still held when it was: the version command cannot have ended by its own
	// limit by then.
	lfrTStopMargin = time.Second
	// lfrTClaimRoom is the least time the row needs between the moment its listener failure has been caused, the
	// fixture's own scan, duplication and shutdown included, and the latest moment it accepts the claim; less leaves
	// the row inconclusive, never a late claim.
	lfrTClaimRoom = time.Second
	// lfrTAnswerLimit bounds what the row reads of the second restart's connection; the supervisor sends nothing there.
	lfrTAnswerLimit = 512
)

// lfrTServeEnd is what the ServeEnded hook saw: the serving loop's result, and whether the supervisor had claimed its
// stop by then, read under its mutex through the probe.
type lfrTServeEnd struct {
	err     error
	stopped bool
}

// lfrTWatch records the supervisor's stop inhibitions, the return of its serving loop and its worker starts. Its hooks
// never block, never fail the row and never use a testing.T.
type lfrTWatch struct {
	probe *serveshim.RestartProbe
	// inhibited is closed by the first StopInhibited call, whose time is inhibitedAt.
	inhibited    chan struct{}
	inhibit      func()
	inhibitedAt  atomic.Pointer[time.Time]
	inhibitCalls atomic.Int32
	ended        chan lfrTServeEnd
	starts       atomic.Int32
}

func lfrTNewWatch() *lfrTWatch {
	w := &lfrTWatch{probe: new(serveshim.RestartProbe), inhibited: make(chan struct{}), ended: make(chan lfrTServeEnd, 1)}
	w.inhibit = sync.OnceFunc(func() {
		now := time.Now()
		w.inhibitedAt.Store(&now)
		close(w.inhibited)
	})
	return w
}

func (w *lfrTWatch) hooks() serveshim.Hooks {
	return w.probe.Install(serveshim.Hooks{
		StopInhibited: func() {
			w.inhibitCalls.Add(1)
			w.inhibit()
		},
		// The hook runs on the serving loop's goroutine once Serve has returned and before Run can receive the result;
		// no lock of the supervisor is held there. Serve returns only after every request handler it started has
		// ended, on every path, and a terminal accept failure reaches the supervisor before that join through a
		// notification of its own; so this hook marks the join of the serving loop and all its handlers, and what it
		// reads tells whether the stop was claimed by the time of that read. A stop claimed only after Run received the
		// serving loop's result is not. It does not mark the held restart's own return, which comes before the join's
		// end.
		ServeEnded: func(err error) {
			w.ended <- lfrTServeEnd{err: err, stopped: w.probe.Read().Stopped}
		},
		Starting: func() { w.starts.Add(1) },
	})
}

// lfrTStage stages the native fixture's version role in a private directory of home and returns the trial and the
// verified path of its image; the trial is closed in cleanup, after the supervisor's join. A missing image is an
// infrastructure failure of the tier, never a skip.
func lfrTStage(t *testing.T, home string) (*gatewaytest.NativeTrial, string) {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatal("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	stage := filepath.Join(home, "stage")
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	trial, err := gatewaytest.PrepareNativeFixture(gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}), stage, gatewaytest.NativeVersion, false)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeFixture(%q): %v", rune(gatewaytest.NativeVersion), err)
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
	return trial, path
}

// lfrTWriteStable creates the stable binary of home as a launcher that fails closed: the single argument version execs
// role with that argument, and every other invocation exits 64 at once. It is created, never replaced, as a regular
// file of the test's own user that nobody else may write, and its directory is created as needed.
func lfrTWriteStable(t *testing.T, home, role string) string {
	t.Helper()
	if strings.ContainsAny(role, "'\n") {
		t.Fatalf("test infrastructure: %q cannot be quoted for a launcher", role)
	}
	path := xrsTStable(home)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o700)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(f, "#!/bin/sh\nif [ \"$#\" = 1 ] && [ \"$1\" = version ]; then\nexec '"+role+"' \"$@\"\nfi\nexit 64\n")
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatalf("test infrastructure: write the stable binary %s: %v", path, err)
	}
	return path
}

// lfrTSend writes raw on a fresh connection to public and returns the connection, which is closed in cleanup. The
// connect and the connection's deadline are bounded as hang protection only.
func lfrTSend(t *testing.T, public, raw string) *net.TCPConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), stopTBound)
	defer cancel()
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp4", public)
	if err != nil {
		t.Fatalf("test infrastructure: connect to %s within %v: %v", public, stopTBound, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(3 * stopTBound)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, raw); err != nil {
		t.Fatalf("write the request %s: %v", ctlTRequestLine(raw), err)
	}
	return conn.(*net.TCPConn)
}

// lfrTAdmit accepts the version role's connection, admits it and reads its announcement, within the bound. The
// supervisor started the process; the bound pid is the one its own connection carries, and the row never signals,
// waits for or reaps it. The peer is closed in cleanup, before the supervisor's join, so that a role the row never
// released ends at once.
func lfrTAdmit(t *testing.T, s *ownedShim, trial *gatewaytest.NativeTrial) *gatewaytest.NativePeer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), stopTBound)
	defer cancel()
	peer, err := trial.Accept(ctx, gatewaytest.NativeVersion)
	if err != nil {
		t.Fatalf("inconclusive: the restart's version command was not established as running, its role did not connect: %v; stderr: %s", err, s.stderr)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if err := peer.Admit(peer.PID()); err != nil {
		t.Fatalf("fixture error: Admit: %v", err)
	}
	if err := peer.ReadAnnounce(ctx); err != nil {
		t.Fatalf("inconclusive: the restart's version command was not established as running, its role did not announce itself: %v", err)
	}
	return peer
}

// lfrTSecond sends the authenticated restart with the empty object to s, half-closes the connection and waits until
// the supervisor ends its side of it without a byte. The supervisor watches a request's connection only once the
// request's entity was read to its end, and it ends its side of the connection, sending nothing further, when that
// watch sees the client's half-close. So an end without a byte shows that the server had read this restart's entity to
// its end, and no more: not that the restart was called yet, nor that it waits for the restart slot. Anything else
// leaves the row inconclusive.
func lfrTSecond(t *testing.T, s *ownedShim) {
	t.Helper()
	conn := lfrTSend(t, s.public, xrsTAuthenticated(s.public, s.token, "{}").raw())
	if err := conn.CloseWrite(); err != nil {
		t.Fatalf("test infrastructure: half-close the second restart's connection: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(stopTBound)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(io.LimitReader(conn, lfrTAnswerLimit+1))
	switch {
	case err != nil:
		t.Fatalf("inconclusive: that the second restart's entity was read to its end was not established, its connection did not end within %v: %v", stopTBound, err)
	case len(got) != 0:
		t.Fatalf("inconclusive: that the second restart's entity was read to its end with the restart unanswered was not established, it was answered %q while the first one was held", got)
	}
}

// TestListenerFailureStopsRestartsInFlight checks that a terminal failure of the public listener stops the supervisor
// while restarts it accepted are still at work, rather than once every request handler has returned. The restart route
// runs a restart under the supervisor's stop and never under its requester's context, so only the stop, or the
// version command's own deadline, ends a restart in its version command, and only the stop ends its wait for its
// turn; a supervisor that claims the stop only once the serving loop
// joined every handler can let those restarts commit, journal and start their workers on a dead listener first.
//
// A row holds a restart in its candidate's version command, which the native fixture answers only when the row
// releases it, and, in one row, sends a second restart whose entity the server reads to its end while the first is
// held. The listener then fails as a kernel error would. The stop must be claimed, through the stop-inhibition hook,
// before the row releases the version command and before the version command's own limit could have ended it; the
// serving loop, which returns only once it joined its handlers, must find the stop already claimed when it returns;
// once released, no restart journals a request record and no worker process is started; and Run returns the
// listener's failure, which decided the stop and was not printed as one that lost. No other reason to stop exists in
// a row before Run returns, so the stop claimed is the listener failure's, which Run's result confirms.
//
// Whether a restart that already waits for the restart slot ends by the stop is not decided here: TestRestartSlots
// "error: a stop during the wait for the slot gives the stopping error and no record" decides it.
//
// Only Linux offers the listener failure these rows cause; the rows exist there only.
func TestListenerFailureStopsRestartsInFlight(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		// Catches a supervisor that claims its stop only after Run received the serving loop's result, which comes once
		// the serving loop joined its handlers, and one that ends the restart held in its version command on that
		// failure by any means but its stop.
		"error: a listener failure while a restart runs its candidate's version command stops the supervisor before that restart ends": {func(t *testing.T) {
			lfrTInFlight(t, false)
		}},
		// Catches, in addition, a supervisor that ends only the restart in its version command on that failure and
		// lets a second restart, whose entity the server had read to its end before the failure, commit. Whether that
		// restart already waited for the restart slot when the listener failed is not decided here.
		"error: a listener failure after a second restart's entity was read to its end lets neither restart commit": {func(t *testing.T) {
			lfrTInFlight(t, true)
		}},
		// The control: with no restart in flight the same failure ends Run with that failure. What else such a stop
		// owes (no warning printed, the worker's farewell) is decided by TestListenerFailureOrdering "error: listener
		// failure with nothing else pending stops the supervisor with that failure", which this row does not repeat.
		"error: a listener failure with no restart in flight stops the supervisor with that failure": {lfrTIdle},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}

// lfrTInFlight runs the rows with a restart held in its candidate's version command and, with second set, a second
// restart whose entity the server read to its end while the first was held.
func lfrTInFlight(t *testing.T, second bool) {
	w := lfrTNewWatch()
	var trial *gatewaytest.NativeTrial
	var stable string
	j := new(xrsTJournal)
	s, _ := xrsTStart(t, j, w.hooks(), func(state string) {
		home := xrsTHome(state)
		var role string
		trial, role = lfrTStage(t, home)
		stable = lfrTWriteStable(t, home, role)
	})
	// The restart is sent after this instant, so its version command's own limit cannot end it before
	// sent+lfrTVersionLimit, and a claim at or before deadline came while the row still held it.
	sent := time.Now()
	deadline := sent.Add(lfrTVersionLimit - lfrTStopMargin)
	lfrTSend(t, s.public, xrsTAuthenticated(s.public, s.token, `{"script":`+xrsTString(t, stable)+`}`).raw())
	peer := lfrTAdmit(t, s, trial)
	if second {
		lfrTSecond(t, s)
	}
	starts := w.starts.Load()
	switch {
	case stopTClosed(w.inhibited):
		t.Fatalf("inconclusive: that no stop preceded the listener failure was not established, the supervisor had already claimed one; stderr: %s", s.stderr)
	case time.Now().After(deadline.Add(-lfrTClaimRoom)):
		t.Fatalf("inconclusive: a window to judge the claim was not established, the fixture's setup took %v of the %v the version command's own limit leaves", time.Since(sent), lfrTVersionLimit-lfrTStopMargin)
	}
	ownedFailListener(t, s.public)
	// The failure is caused once the fixture's scan, duplication and shutdown have returned; the row measures the
	// claim from here. The failed accept itself is not observable before the serving loop returns.
	triggered := time.Now()

	// The wait ends at deadline, the latest claim the row can attribute to the stop rather than to the version
	// command's own limit; a claim ready when it ends is still taken and judged by its own time.
	timer := time.NewTimer(time.Until(deadline))
	select {
	case <-w.inhibited:
	case <-timer.C:
	}
	timer.Stop()
	switch at := w.inhibitedAt.Load(); {
	case at != nil && !at.After(deadline):
		// Claimed while the row still held the restart and before its version command could have ended by its limit.
	case at != nil:
		t.Fatalf("inconclusive: that the restart was still held when the stop was claimed was not established, the claim came %v after the failure was caused, past the version command's own limit less %v", at.Sub(triggered), lfrTStopMargin)
	case deadline.Sub(triggered) < lfrTClaimRoom:
		t.Fatalf("inconclusive: a window to judge the claim was not established, the fixture's own cost left %v between the caused failure and the version command's own limit less %v; want at least %v", deadline.Sub(triggered), lfrTStopMargin, lfrTClaimRoom)
	default:
		t.Errorf("observed: the stop-inhibition hook was not observed within %v after the listener failure was caused, before the row released the held version command", deadline.Sub(triggered))
	}

	// The release: the version role prints its line and exits once acknowledged. The exchange can fail, a version
	// command the stop ended among other causes; its failure is logged and decides nothing.
	ctx, cancel := context.WithTimeout(t.Context(), stopTBound)
	err := peer.RequestVersion(ctx)
	if err == nil {
		err = peer.Acknowledge(ctx)
	}
	cancel()
	if err != nil {
		t.Logf("the row's release exchange with the version command failed: %v", err)
	}

	end, ok := stopTAwait(t, (<-chan lfrTServeEnd)(w.ended), stopTBound+lfrTVersionLimit, "the return of the serving loop")
	if !ok {
		t.FailNow()
	}
	if end.err == nil || "model-gateway: the public listener stopped: "+end.err.Error() != ownedListenerFailureText(s.public) {
		t.Fatalf("inconclusive: the listener failure was not established, the serving loop returned %v; want the accept failure, %q", end.err, ownedListenerFailureText(s.public))
	}
	if !end.stopped {
		t.Errorf("observed: the supervisor had not claimed its stop by the ServeEnded hook's read, made once the serving loop joined every handler, the held restart's included")
	}
	if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after the listener failed"); !ok {
		t.FailNow()
	}
	if s.result == nil || s.result.Error() != ownedListenerFailureText(s.public) {
		t.Errorf("observed: Run returned %v; want exactly the listener failure, %q", s.result, ownedListenerFailureText(s.public))
	}
	if strings.Contains(s.stderr.String(), ownedListenerFailureText(s.public)) {
		t.Errorf("observed: the supervisor printed the listener failure as one that lost; stderr: %s", s.stderr)
	}
	if n := j.count(t, "restart-worker-requested"); n != 0 {
		t.Errorf("observed: once Run returned the journal held %d restart request records; want none, the stop came before every commit; journal %q", n, j.order(t))
	}
	if n := w.starts.Load() - starts; n != 0 {
		t.Errorf("observed: the supervisor started %d worker processes after the listener failed; want none", n)
	}
}

// lfrTIdle fails the listener of a supervisor with a serving worker and no restart in flight.
func lfrTIdle(t *testing.T) {
	w := lfrTNewWatch()
	j := new(xrsTJournal)
	s, _ := xrsTStart(t, j, w.hooks())
	ownedFailListener(t, s.public)
	end, ok := stopTAwait(t, (<-chan lfrTServeEnd)(w.ended), stopTBound, "the return of the serving loop")
	if !ok {
		t.FailNow()
	}
	if end.err == nil || "model-gateway: the public listener stopped: "+end.err.Error() != ownedListenerFailureText(s.public) {
		t.Fatalf("inconclusive: the listener failure was not established, the serving loop returned %v; want the accept failure, %q", end.err, ownedListenerFailureText(s.public))
	}
	if _, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after the listener failed"); !ok {
		t.FailNow()
	}
	if s.result == nil || s.result.Error() != ownedListenerFailureText(s.public) {
		t.Errorf("observed: Run returned %v; want exactly the listener failure, %q", s.result, ownedListenerFailureText(s.public))
	}
	if n := w.inhibitCalls.Load(); n != 1 {
		t.Errorf("observed: the stop-inhibition hook ran %d times; want once, for the listener failure's stop", n)
	}
	if n := j.count(t, "restart-worker-requested"); n != 0 {
		t.Errorf("observed: the journal held %d restart request records; want none", n)
	}
}
