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

package gatewaytest

import (
	"bytes"
	"errors"
	"io"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// AdmitMigrationCrash runs the admission StartMigrationCrash runs, the same function, and closes the sandbox handle and
// working directory it opened; it creates no pipe and starts no process. The external crash tests use it to prove that
// their own fixture is admitted without starting a child.
func AdmitMigrationCrash(env Environment, req MigrationCrashRequest) error {
	_, root, dir, err := env.admitMigrationCrash(req)
	if err != nil {
		return err
	}
	return errors.Join(dir.Close(), root.Close())
}

// These tests drive a crash child's state machine with no process behind it: the wait, the lifetime timer's callback,
// the frame reader and both capture readers complete only when a test opens their gate, and the teardown runs with
// short fixed bounds. The harness's descriptors are real pipes whose other ends the test keeps, so a closed
// descriptor is observed on its peer.

// crashLTBounds are short, fixed teardown bounds.
var crashLTBounds = migrationCrashBounds{reap: 100 * time.Millisecond, join: 250 * time.Millisecond, drain: 20 * time.Millisecond, slot: 100 * time.Millisecond}

const (
	// crashLTExitZero and crashLTSIGKILL are the wait statuses of an exit with code 0 and of a SIGKILL termination.
	crashLTExitZero = syscall.WaitStatus(0)
	crashLTSIGKILL  = syscall.WaitStatus(syscall.SIGKILL)
)

// crashLTRig is one child under test and the far ends of its descriptors.
type crashLTRig struct {
	c       *MigrationCrashChild
	signals atomic.Int32
	// signalled is closed by the first signal; onSignal, when set before the first call, runs on every signal while the
	// child's state lock is held, so it must not take that lock itself.
	signalled chan struct{}
	onSignal  func()
	// ackPeer reads the acknowledgement pipe; framePeer, outPeer and errPeer write the frame and capture pipes.
	ackPeer, framePeer, outPeer, errPeer *os.File
	// The gates: the timer's callback returns, the frame reader and each capture reader are done.
	timerGate, readerGate, stdoutGate, stderrGate func()
}

func crashLTNew(t *testing.T, signalErr error) *crashLTRig {
	t.Helper()
	pipe := func() (*os.File, *os.File) {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = r.Close(), w.Close() })
		return r, w
	}
	frameR, frameW := pipe()
	ackR, ackW := pipe()
	outR, outW := pipe()
	errR, errW := pipe()
	stdout := &migrationCrashCapture{r: outR, done: make(chan struct{})}
	stderr := &migrationCrashCapture{r: errR, done: make(chan struct{})}
	rig := &crashLTRig{ackPeer: ackR, framePeer: frameW, outPeer: outW, errPeer: errW, signalled: make(chan struct{})}
	var signalOnce sync.Once
	rig.c = newMigrationCrashChild(4242, func() error {
		rig.signals.Add(1)
		signalOnce.Do(func() { close(rig.signalled) })
		if rig.onSignal != nil {
			rig.onSignal()
		}
		return signalErr
	}, frameR, ackW, stdout, stderr, crashLTBounds)
	rig.c.leaseEnd = time.Now().Add(time.Hour)
	gate := func(ch chan struct{}) func() {
		var once sync.Once
		f := func() { once.Do(func() { close(ch) }) }
		t.Cleanup(f)
		return f
	}
	// A lifetime timer whose callback has begun and returns only when the test opens its gate.
	timerOpen, started := make(chan struct{}), make(chan struct{})
	rig.c.limit = time.AfterFunc(0, func() {
		close(started)
		<-timerOpen
		close(rig.c.limitDone)
	})
	openTimer := gate(timerOpen)
	rig.timerGate = func() {
		openTimer()
		if !waitClosed(rig.c.limitDone, 5*time.Second) {
			t.Error("fixture failure: the lifetime timer's callback did not return after its gate opened")
		}
	}
	if !waitClosed(started, 5*time.Second) {
		t.Fatal("fixture failure: the lifetime timer's callback did not begin")
	}
	rig.readerGate = gate(rig.c.readerDone)
	for _, s := range []struct {
		capture *migrationCrashCapture
		data    string
		open    *func()
	}{{stdout, "out-1", &rig.stdoutGate}, {stderr, "err-1", &rig.stderrGate}} {
		s.capture.buf.WriteString(s.data)
		s.capture.endErr = io.EOF
		*s.open = gate(s.capture.done)
	}
	return rig
}

// openAll opens every gate.
func (rig *crashLTRig) openAll() {
	rig.timerGate()
	rig.readerGate()
	rig.stdoutGate()
	rig.stderrGate()
}

// ends reports which harness descriptors are closed, as seen from their far ends: the acknowledgement writer by end
// of file on its reader, the frame and capture readers by EPIPE on their writers.
func (rig *crashLTRig) ends(t *testing.T) map[string]bool {
	t.Helper()
	closed := map[string]bool{}
	if err := rig.ackPeer.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	_, err := rig.ackPeer.Read(b[:])
	switch {
	case errors.Is(err, io.EOF):
		closed["ack"] = true
	case errors.Is(err, os.ErrDeadlineExceeded):
		closed["ack"] = false
	default:
		t.Fatalf("read the acknowledgement pipe: %v", err)
	}
	for name, w := range map[string]*os.File{"frame": rig.framePeer, "stdout": rig.outPeer, "stderr": rig.errPeer} {
		_, err := w.Write([]byte{'x'})
		switch {
		case errors.Is(err, syscall.EPIPE):
			closed[name] = true
		case err == nil:
			closed[name] = false
		default:
			t.Fatalf("write the %s pipe: %v", name, err)
		}
	}
	return closed
}

// waitAfterSignal makes the first signal deliver a SIGKILL wait from another goroutine, after the signal returned.
func (rig *crashLTRig) waitAfterSignal() {
	var once sync.Once
	rig.onSignal = func() {
		once.Do(func() { go rig.c.recordWait(crashLTSIGKILL, true, nil) })
	}
}

// ackPeerState reports what the acknowledgement pipe shows its reader: a byte, end of file, or nothing yet.
func (rig *crashLTRig) ackPeerState(t *testing.T) string {
	t.Helper()
	if err := rig.ackPeer.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	n, err := rig.ackPeer.Read(b[:])
	switch {
	case n > 0:
		return "byte"
	case errors.Is(err, io.EOF):
		return "closed"
	case errors.Is(err, os.ErrDeadlineExceeded):
		return "open"
	}
	t.Fatalf("read the acknowledgement pipe: %v", err)
	return ""
}

func crashLTAll(v bool) map[string]bool {
	return map[string]bool{"ack": v, "frame": v, "stdout": v, "stderr": v}
}

// crashLTIncomplete requires an incomplete teardown: the teardown error and a result that claims no status.
func crashLTIncomplete(t *testing.T, what string, res MigrationCrashResult, err error) {
	t.Helper()
	if !errors.Is(err, ErrMigrationCrashTeardown) {
		t.Errorf("%s = %v, want %v", what, err, ErrMigrationCrashTeardown)
	}
	if res.StatusKnown || res.Exit() != -1 || res.KilledBySIGKILL() || res.Deliberate {
		t.Errorf("%s result claims a status: known %t exit %d SIGKILL %t deliberate %t", what, res.StatusKnown, res.Exit(), res.KilledBySIGKILL(), res.Deliberate)
	}
}

func crashLTExited(c *MigrationCrashChild) bool {
	select {
	case <-c.Exited():
		return true
	default:
		return false
	}
}

func TestMigrationCrashCleanup(t *testing.T) {
	errWait := errors.New("wait returned without a process state")
	errSignal := errors.New("signal not delivered")
	tests := map[string]struct {
		signalErr error
		run       func(t *testing.T, rig *crashLTRig)
	}{
		"success: confirmed zero exit": {
			run: func(t *testing.T, rig *crashLTRig) {
				rig.timerGate()
				rig.readerGate()
				rig.stderrGate()
				rig.c.recordWait(crashLTExitZero, true, nil)
				if !crashLTExited(rig.c) {
					t.Fatal("a terminal status did not close Exited")
				}
				// The status is confirmed, but the stdout reader is not joined yet: the result is not exit 0.
				res, err := rig.c.Reap(t.Context())
				crashLTIncomplete(t, "Reap with stdout unjoined", res, err)
				rig.stdoutGate()
				res, err = rig.c.Reap(t.Context())
				if err != nil || !res.StatusKnown || res.Exit() != 0 || res.KilledBySIGKILL() {
					t.Fatalf("Reap after every join = known %t exit %d, %v; want a confirmed exit 0", res.StatusKnown, res.Exit(), err)
				}
				if string(res.Stdout) != "out-1" || string(res.Stderr) != "err-1" {
					t.Errorf("streams %q, %q, want the captured out-1, err-1", res.Stdout, res.Stderr)
				}
			},
		},
		"error: unknown wait is not exit": {
			run: func(t *testing.T, rig *crashLTRig) {
				rig.openAll()
				rig.c.recordWait(0, false, errWait)
				res, err := rig.c.Reap(t.Context())
				crashLTIncomplete(t, "Reap after a wait without status", res, err)
				if !errors.Is(err, errWait) {
					t.Errorf("Reap = %v, want the wait's own error %v kept", err, errWait)
				}
				if crashLTExited(rig.c) {
					t.Error("a wait without status closed Exited")
				}
				res, err = rig.c.abort(true)
				crashLTIncomplete(t, "final abort after a wait without status", res, err)
				if crashLTExited(rig.c) {
					t.Error("the final abort closed Exited")
				}
			},
		},
		"error: signal and join errors both survive": {
			signalErr: errSignal,
			run: func(t *testing.T, rig *crashLTRig) {
				// The reap waits long enough for the wait that follows the failed signal, so no fallback signal is sent.
				rig.c.bounds.reap = 5 * time.Second
				rig.timerGate()
				rig.stdoutGate()
				rig.stderrGate()
				rig.c.held = true
				// The wait is delivered after the failed signal, from another goroutine; the frame reader stays unjoined.
				rig.waitAfterSignal()
				res, err := rig.c.Kill()
				crashLTIncomplete(t, "Kill", res, err)
				for _, want := range []error{errSignal, ErrMigrationCrashSignal, ErrMigrationCrashTeardown} {
					if !errors.Is(err, want) {
						t.Errorf("Kill = %v, want it to keep %v", err, want)
					}
				}
			},
		},
		"error: unknown nonfinal keeps ACK open": {
			run: func(t *testing.T, rig *crashLTRig) {
				rig.openAll()
				// The wait never returns.
				res, err := rig.c.Abort()
				crashLTIncomplete(t, "Abort with the wait outstanding", res, err)
				if rig.ends(t)["ack"] {
					t.Error("a non-final teardown with the wait outstanding closed the acknowledgement writer")
				}
				res, err = rig.c.abort(true)
				crashLTIncomplete(t, "final abort with the wait outstanding", res, err)
				if diff := gocmp.Diff(crashLTAll(true), rig.ends(t)); diff != "" {
					t.Errorf("descriptors after the final teardown (-want +got):\n%s", diff)
				}
			},
		},
		"error: first join times out and Close retries each pending join": {
			run: func(t *testing.T, _ *crashLTRig) {
				// One resource at a time: a fresh child whose other three joins complete at once.
				for _, pending := range []string{"timer", "frame", "stdout", "stderr"} {
					rig := crashLTNew(t, nil)
					gates := map[string]func(){"timer": rig.timerGate, "frame": rig.readerGate, "stdout": rig.stdoutGate, "stderr": rig.stderrGate}
					for name, open := range gates {
						if name != pending {
							open()
						}
					}
					rig.c.recordWait(crashLTExitZero, true, nil)
					res, err := rig.c.Abort()
					crashLTIncomplete(t, "first Abort with the "+pending+" join pending", res, err)
					// The exit is confirmed: every harness descriptor is closed, though one join is still pending.
					if diff := gocmp.Diff(crashLTAll(true), rig.ends(t)); diff != "" {
						t.Errorf("descriptors after the first teardown with the %s join pending (-want +got):\n%s", pending, diff)
					}
					if pending == "stderr" {
						// The stdout capture is joined: bytes that reach it later are not kept.
						rig.c.stdout.mu.Lock()
						rig.c.stdout.buf.WriteString("-late")
						rig.c.stdout.mu.Unlock()
					}
					gates[pending]()
					res, err = rig.c.Abort()
					if err != nil || res.Exit() != 0 || string(res.Stdout) != "out-1" || string(res.Stderr) != "err-1" {
						t.Errorf("Abort after the %s join completed = exit %d stdout %q stderr %q, %v; want a confirmed exit 0 with out-1, err-1", pending, res.Exit(), res.Stdout, res.Stderr, err)
						continue
					}
					again, err := rig.c.Abort()
					if err != nil {
						t.Errorf("repeated Abort with the %s join done = %v, want the cached result", pending, err)
					}
					if diff := gocmp.Diff(res, again); diff != "" {
						t.Errorf("repeated Abort result (-first +repeat):\n%s", diff)
					}
				}
			},
		},
		"error: a capture's permanent error survives the retry of another join": {
			run: func(t *testing.T, rig *crashLTRig) {
				errRead := errors.New("stdout read failed")
				rig.c.stdout.endErr = errRead
				rig.timerGate()
				rig.readerGate()
				rig.stdoutGate()
				rig.c.recordWait(crashLTExitZero, true, nil)
				// The stdout capture joins with its read error while the stderr join is still pending.
				res, err := rig.c.Abort()
				crashLTIncomplete(t, "first Abort with the stderr join pending", res, err)
				if !errors.Is(err, errRead) || !errors.Is(err, errMigrationCrashJoinPending) {
					t.Errorf("first Abort = %v, want the stdout read error and the pending stderr join together", err)
				}
				rig.stderrGate()
				_, err = rig.c.Abort()
				if !errors.Is(err, errRead) {
					t.Errorf("Abort after the stderr join completed = %v, want the stdout read error kept", err)
				}
				if errors.Is(err, errMigrationCrashJoinPending) {
					t.Errorf("Abort after the stderr join completed = %v, want the resolved pending join no longer reported", err)
				}
			},
		},
		"error: a descriptor close failure survives the retry of another join": {
			run: func(t *testing.T, rig *crashLTRig) {
				// A frame reader on a descriptor number no process can hold: closing it fails with EBADF.
				rig.c.frameR = os.NewFile(uintptr(math.MaxInt32), "invalid frame reader")
				rig.readerGate()
				rig.stdoutGate()
				rig.stderrGate()
				rig.c.recordWait(crashLTExitZero, true, nil)
				res, err := rig.c.Abort()
				crashLTIncomplete(t, "first Abort with the timer join pending", res, err)
				if !errors.Is(err, syscall.EBADF) || !errors.Is(err, errMigrationCrashJoinPending) {
					t.Errorf("first Abort = %v, want the close failure and the pending timer join together", err)
				}
				rig.timerGate()
				_, err = rig.c.Abort()
				if !errors.Is(err, syscall.EBADF) {
					t.Errorf("Abort after the timer join completed = %v, want the close failure kept", err)
				}
				if errors.Is(err, errMigrationCrashJoinPending) {
					t.Errorf("Abort after the timer join completed = %v, want the resolved pending join no longer reported", err)
				}
			},
		},
		"error: final contention transfers final-close responsibility": {
			run: func(t *testing.T, rig *crashLTRig) {
				// The stdout join stays gated until the contender tried, so the final close the owner performs is still
				// in progress while a contender tries to enter.
				rig.timerGate()
				rig.readerGate()
				rig.stderrGate()
				// The test holds the reap slot as an owner whose wait is still outstanding.
				rig.c.reapSlot <- struct{}{}
				res, err := rig.c.abort(true)
				crashLTIncomplete(t, "final abort while another teardown holds the slot", res, err)
				if diff := gocmp.Diff(crashLTAll(false), rig.ends(t)); diff != "" {
					t.Fatalf("descriptors closed by the final request that did not hold the slot (-want +got):\n%s", diff)
				}
				// The owner relinquishes the slot: it performs the final close it was handed first. Its final close
				// sends the teardown signal once its first bounded wait for the child ended; that signal, installed as a
				// one-shot event after the final request's own signal above, shows that the owner is inside its final
				// close before the contender tries to enter. The gated stdout join keeps that final close going until
				// the test releases it.
				type outcome struct {
					res MigrationCrashResult
					err error
				}
				inFinal := make(chan struct{})
				var once sync.Once
				rig.onSignal = func() { once.Do(func() { close(inFinal) }) }
				owner := make(chan outcome, 1)
				go func() {
					res, err := rig.c.leaveReap(MigrationCrashResult{}, nil, false)
					owner <- outcome{res, err}
				}()
				var got outcome
				returned := false
				select {
				case <-inFinal:
				case got = <-owner:
					returned = true
				case <-time.After(5 * time.Second):
					t.Fatal("fixture failure: the owner neither entered its final close nor returned")
				}
				if _, err := rig.c.Abort(); !errors.Is(err, errMigrationCrashSlotBusy) {
					t.Errorf("contender during the owner's final close = %v, want %v: the slot stays taken until every resource is accounted for", err, errMigrationCrashSlotBusy)
				}
				rig.stdoutGate()
				if !returned {
					select {
					case got = <-owner:
					case <-time.After(10 * time.Second):
						t.Fatal("fixture failure: the owner's final close did not return")
					}
				}
				res, err = got.res, got.err
				crashLTIncomplete(t, "owner's final close with the wait outstanding", res, err)
				if diff := gocmp.Diff(crashLTAll(true), rig.ends(t)); diff != "" {
					t.Errorf("descriptors after the owner gave the slot up (-want +got):\n%s", diff)
				}
				if len(rig.c.reapSlot) != 0 {
					t.Error("the owner did not give the reap slot up")
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tt.run(t, crashLTNew(t, tt.signalErr))
		})
	}
}

func TestMigrationCrashKillClaim(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T, rig *crashLTRig)
	}{
		"error: ACK and CloseAck are refused while a claimed kill is unconfirmed": {
			run: func(t *testing.T, rig *crashLTRig) {
				rig.openAll()
				rig.c.held = true
				killed := make(chan struct{})
				go func() {
					defer close(killed)
					_, _ = rig.c.Kill()
				}()
				if !waitClosed(rig.signalled, 5*time.Second) {
					t.Fatal("fixture failure: Kill sent no signal")
				}
				// The wait is still outstanding: the deliberate exit is not confirmed.
				if err := rig.c.Ack(); !errors.Is(err, ErrMigrationCrashState) {
					t.Errorf("Ack during the claimed kill = %v, want %v", err, ErrMigrationCrashState)
				}
				if err := rig.c.CloseAck(); !errors.Is(err, ErrMigrationCrashState) {
					t.Errorf("CloseAck during the claimed kill = %v, want %v", err, ErrMigrationCrashState)
				}
				if got := rig.ackPeerState(t); got != "open" {
					t.Errorf("acknowledgement pipe during the claimed kill shows %s, want it open with no byte", got)
				}
				rig.c.recordWait(crashLTSIGKILL, true, nil)
				if !waitClosed(killed, 10*time.Second) {
					t.Fatal("fixture failure: Kill did not return")
				}
				res, err := rig.c.Abort()
				if err != nil || !res.KilledBySIGKILL() || !res.Deliberate {
					t.Errorf("result after the kill = SIGKILL %t deliberate %t, %v; want the deliberate SIGKILL", res.KilledBySIGKILL(), res.Deliberate, err)
				}
			},
		},
		"error: a kill after an abort claimed the stop signals nothing": {
			run: func(t *testing.T, rig *crashLTRig) {
				rig.openAll()
				rig.c.held = true
				res, err := rig.c.Abort()
				crashLTIncomplete(t, "Abort with the wait outstanding", res, err)
				before := rig.signals.Load()
				if _, err := rig.c.Kill(); !errors.Is(err, ErrMigrationCrashState) {
					t.Errorf("Kill after the abort = %v, want %v", err, ErrMigrationCrashState)
				}
				if got := rig.signals.Load(); got != before {
					t.Errorf("%d signals after the Kill, want the abort's %d alone", got, before)
				}
				rig.c.recordWait(crashLTSIGKILL, true, nil)
				res, err = rig.c.Abort()
				if err != nil || !res.KilledBySIGKILL() || res.Deliberate {
					t.Errorf("result = SIGKILL %t deliberate %t, %v; want SIGKILL, not deliberate", res.KilledBySIGKILL(), res.Deliberate, err)
				}
			},
		},
		"error: a kill past the armed deadline is a timeout": {
			run: func(t *testing.T, rig *crashLTRig) {
				rig.c.bounds.reap = 5 * time.Second
				rig.openAll()
				// The lease's deadline passed; its callback has not run.
				rig.c.leaseEnd = time.Now().Add(-time.Second)
				rig.c.held = true
				type killed struct {
					res MigrationCrashResult
					err error
				}
				done := make(chan killed, 1)
				go func() {
					res, err := rig.c.Kill()
					done <- killed{res, err}
				}()
				if !waitClosed(rig.signalled, 5*time.Second) {
					t.Fatal("fixture failure: Kill sent no signal")
				}
				// The delayed callback runs after Kill claimed the expiry and before the child's wait returned.
				rig.c.expireLease()
				rig.c.recordWait(crashLTSIGKILL, true, nil)
				var k killed
				select {
				case k = <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("fixture failure: Kill did not return")
				}
				if !errors.Is(k.err, ErrMigrationCrashTimedOut) {
					t.Errorf("Kill past the armed deadline = %v, want %v", k.err, ErrMigrationCrashTimedOut)
				}
				if !k.res.TimedOut || k.res.Deliberate {
					t.Errorf("result timed out %t deliberate %t, want true, false", k.res.TimedOut, k.res.Deliberate)
				}
				if got := rig.signals.Load(); got != 1 {
					t.Errorf("%d expiry signals, want the one the first claim of the expiry sent", got)
				}
			},
		},
		"error: a kill after the wait returned claims nothing": {
			run: func(t *testing.T, rig *crashLTRig) {
				rig.openAll()
				rig.c.held = true
				rig.c.recordWait(crashLTExitZero, true, nil)
				res, err := rig.c.Kill()
				if !errors.Is(err, ErrMigrationCrashEnded) {
					t.Errorf("Kill after the wait returned = %v, want %v", err, ErrMigrationCrashEnded)
				}
				if got := rig.signals.Load(); got != 0 {
					t.Errorf("%d signals, want none", got)
				}
				if res.Deliberate {
					t.Error("the result claims a deliberate kill of a child that had already exited")
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tt.run(t, crashLTNew(t, nil))
		})
	}
}

func TestMigrationCrashLease(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T, rig *crashLTRig)
	}{
		"error: buffered frame after lease expiry is not a hold": {
			run: func(t *testing.T, rig *crashLTRig) {
				frame := MigrationCrashFrame{Mode: "start", Op: "install", Item: 1, Seq: 1, Phase: "prepared"}
				delivered := make(chan bool, 1)
				go func() { delivered <- rig.c.deliver(migrationCrashRead{frame: frame}) }()
				// The frame waits in the reader's hand-over while the lease expires.
				rig.c.expireLease()
				f, err := rig.c.Next(t.Context(), 5*time.Second)
				if !errors.Is(err, ErrMigrationCrashTimedOut) || f != (MigrationCrashFrame{}) {
					t.Errorf("Next after the lease expired = %v, %v; want no frame and %v", f, err, ErrMigrationCrashTimedOut)
				}
				if !waitClosedValue(delivered, 5*time.Second) {
					t.Fatal("fixture failure: the frame was not taken from the reader")
				}
				if _, err := rig.c.Kill(); !errors.Is(err, ErrMigrationCrashState) {
					t.Errorf("Kill after an expired lease = %v, want %v: no frame is held", err, ErrMigrationCrashState)
				}
				if got := rig.signals.Load(); got != 1 {
					t.Errorf("%d signals, want only the lifetime limit's", got)
				}
				if got := rig.c.Frames(); len(got) != 0 {
					t.Errorf("frames %v recorded as held after the lease expired", got)
				}
				rig.openAll()
				rig.c.recordWait(crashLTSIGKILL, true, nil)
				if _, err := rig.c.abort(true); err != nil {
					t.Errorf("final abort: %v", err)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tt.run(t, crashLTNew(t, nil))
		})
	}
}

// TestContainmentFailStop drives the stop that follows an unproven real containment end with a recorded standard error
// and exit, so that no process is left behind and the binary keeps running. The marker is compared with its exact
// text, which the containment leaves' runner searches for.
func TestContainmentFailStop(t *testing.T) {
	const marker = "gatewaytest: NO VERDICT: real containment cleanup unproven; the test binary stops and its run boundary must be destroyed"
	errEnd := errors.New("containment end failed")
	tests := map[string]struct {
		report     ContainmentReport
		err        error
		wantStderr string
		wantExits  []int
	}{
		"success: a proven end lets the binary go on": {
			report: ContainmentReport{Survivors: []int{4242}, Proven: true},
		},
		"error: an unproven end with an error stops the binary after the marker": {
			report:     ContainmentReport{Survivors: []int{4242}},
			err:        errEnd,
			wantStderr: "gatewaytest: containment report {Children:[] Survivors:[4242] Proven:false}, error: containment end failed\n" + marker + "\n",
			wantExits:  []int{86},
		},
		"error: an unproven end without an error stops the binary after the marker": {
			wantStderr: "gatewaytest: containment report {Children:[] Survivors:[] Proven:false}, error: <nil>\n" + marker + "\n",
			wantExits:  []int{86},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			var exits []int
			stopUnlessContainmentProven(tt.report, tt.err, &stderr, func(code int) { exits = append(exits, code) })
			if diff := gocmp.Diff(tt.wantStderr, stderr.String()); diff != "" {
				t.Errorf("standard error (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantExits, exits); diff != "" {
				t.Errorf("exits (-want +got):\n%s", diff)
			}
		})
	}
}

// TestContainmentReservedTrack pins Track's refusal of a reserved child on a containment whose reservation is a
// synthetic entry written by the test: no child is started and no waiter runs. The process number is the largest one
// Track accepts, which Linux never assigns (its pid_max is at most 2^22), so a Track that skips the reservation reaches
// its direct-child check and refuses the number for another reason.
func TestContainmentReservedTrack(t *testing.T) {
	tests := map[string]struct {
		pid int
	}{
		"error: a child reserved for its own waiter is refused before its ownership is checked": {
			pid: math.MaxInt32,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c := &Containment{read: ProcStartToken, trackedSet: map[int]struct{}{}, reserved: map[int]struct{}{tt.pid: {}}}
			if err := c.Track(t.Context(), tt.pid); !errors.Is(err, ErrContainmentReserved) {
				t.Errorf("Track of reserved child %d = %v, want %v", tt.pid, err, ErrContainmentReserved)
			}
		})
	}
}

// waitClosedValue reports whether ch delivered true within bound.
func waitClosedValue(ch <-chan bool, bound time.Duration) bool {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v
	case <-timer.C:
		return false
	}
}
