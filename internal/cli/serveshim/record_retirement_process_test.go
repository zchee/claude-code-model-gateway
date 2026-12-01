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

package serveshim_test

import (
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// recTEligible returns the first worker once it serves, has reported its listener and its eligible record was written.
// rec holds the Recording hook: the worker reports while its provisional publication is held, and its two publications
// are then let through in order, the provisional one with port 0 and the eligible one with the worker's port.
func recTEligible(t *testing.T, s *ownedShim, rec *recTHold, published <-chan int) *ownedChild {
	t.Helper()
	child := s.nextChild(t)
	child.command(t, "serve", "serving")
	recTReported(t, s, rec, child, "report")
	c := recTNextCall(t, s, rec, child.pid, "the worker's eligible record publication reaching the Recording hook")
	if c.port != child.port {
		t.Fatalf("the worker's eligible record publication carries port %d; want its reported port %d", c.port, child.port)
	}
	close(c.release)
	for {
		if recTAwait(t, s, published, "the worker's eligible record being written") == child.pid {
			return child
		}
	}
}

// recTCheckPublished fails the test unless the record name and its decimal mirror both name pid, and the record carries
// port.
func recTCheckPublished(t *testing.T, st *recTState, name string, pid, port int) procinfo.Record {
	t.Helper()
	rec, ok := st.record(t, name+".pid.json")
	if !ok || rec.PID != pid || int(rec.Port) != port {
		t.Fatalf("%s.pid.json before the exit: present %t, pid %d, port %d; want pid %d, port %d", name, ok, rec.PID, rec.Port, pid, port)
	}
	if mirror, ok := st.mirror(t, name+".pid"); !ok || mirror != strconv.Itoa(pid) {
		t.Fatalf("%s.pid before the exit: present %t, %q; want %d", name, ok, mirror, pid)
	}
	return rec
}

// recTPublicPort returns the public port the supervisor announced, which its guardian record carries.
func recTPublicPort(t *testing.T, s *ownedShim) int {
	t.Helper()
	_, port, err := net.SplitHostPort(s.public)
	n, convErr := strconv.Atoi(port)
	if err != nil || convErr != nil {
		t.Fatalf("the supervisor's public address %q has no port: %v, %v", s.public, err, convErr)
	}
	return n
}

// recTAwaitMirror returns once the decimal mirror of the record name holds pid, which the publication writes right
// after the authoritative JSON. Anything else there fails the test.
func recTAwaitMirror(t *testing.T, s *ownedShim, st *recTState, name string, pid int) {
	t.Helper()
	deadline := time.Now().Add(recTWatch)
	for {
		mirror, ok := st.mirror(t, name+".pid")
		if ok {
			if mirror != strconv.Itoa(pid) {
				t.Fatalf("%s.pid holds %q; want %d", name, mirror, pid)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s.pid was not written within %v; stderr: %s", name, recTWatch, s.stderr)
		}
		select {
		case <-s.done:
			t.Fatalf("the supervisor stopped before it wrote %s.pid: %v; stderr: %s", name, s.result, s.stderr)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// recTCheckGone reports every part of the record name that is still there: the authoritative JSON and its ordinary
// decimal mirror.
func recTCheckGone(t *testing.T, st *recTState, name, when string) {
	t.Helper()
	if rec, ok := st.record(t, name+".pid.json"); ok {
		t.Errorf("%s.pid.json still names pid %d port %d %s; want it removed", name, rec.PID, rec.Port, when)
	}
	if mirror, ok := st.mirror(t, name+".pid"); ok {
		t.Errorf("%s.pid still holds %q %s; want the mirror removed with its record", name, mirror, when)
	}
}

// recTCheckKept fails the test unless the record name and its mirror are still exactly the stand-in.
func recTCheckKept(t *testing.T, st *recTState, name string, standIn procinfo.Record, when string) {
	t.Helper()
	got, ok := st.record(t, name+".pid.json")
	if !ok {
		t.Errorf("%s.pid.json, published by another publisher, was removed %s; want it kept", name, when)
	} else if diff := gocmp.Diff(standIn, got); diff != "" {
		t.Errorf("%s.pid.json %s (-stand-in +got):\n%s", name, when, diff)
	}
	if mirror, ok := st.mirror(t, name+".pid"); !ok || mirror != strconv.Itoa(standIn.PID) {
		t.Errorf("%s.pid %s: present %t, %q; want the stand-in's mirror %d kept", name, when, ok, mirror, standIn.PID)
	}
}

// TestGuardianRecordRetiredAtExit decides that a supervisor removes its own guardian record and its mirror when Run
// returns after that record was committed, on the orderly path, on a fatal stop and on a failure before readiness;
// that a publication refused before its commitment leaves nothing to remove; and that the supervisor removes only the
// record it published itself: one that another publisher put there in the meantime is kept, also when it differs only
// in its generation or only in its start token.
//
// The supervisor runs in this process, so the guardian record names the test process.
func TestGuardianRecordRetiredAtExit(t *testing.T) {
	// standInKept publishes the record that change makes of the supervisor's own while it serves, stops it in order,
	// and checks that the stand-in and its mirror are still there.
	standInKept := func(t *testing.T, change func(own procinfo.Record, worker *ownedChild) procinfo.Record) {
		t.Helper()
		st, prepare := recTStateRoot(t)
		s := recTStartWithEnv(t, map[string]string{"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": "2147483647"}, serveshim.Hooks{}, nil, prepare, recTLock(t, st))
		s.awaitReady(t)
		own := recTCheckPublished(t, st, "guardian", os.Getpid(), recTPublicPort(t, s))
		child := s.nextChild(t)
		child.command(t, "serve", "serving")
		standIn := change(own, child)
		st.replace(t, "guardian", standIn, true)
		s.cancel()
		recTAwaitStop(t, s, "its context ended")
		recTCheckKept(t, st, "guardian", standIn, "after the supervisor's exit")
	}
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: an orderly stop removes the guardian record": {func(t *testing.T) {
			// Catches a supervisor that leaves its own record behind when it exits, so that the record names a process
			// that is gone, and one that removes the record but not its mirror.
			st, prepare := recTStateRoot(t)
			rec := recTNewHold()
			published := make(chan int, 8)
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold, Published: recTNotify(published)}, []*recTHold{rec}, prepare)
			s.awaitReady(t)
			recTCheckPublished(t, st, "guardian", os.Getpid(), recTPublicPort(t, s))
			recTEligible(t, s, rec, published)
			s.cancel()
			recTAwaitStop(t, s, "its context ended")
			recTCheckGone(t, st, "guardian", "after an orderly stop")
		}},
		"error: a fatal stop after readiness removes the guardian record": {func(t *testing.T) {
			// Catches a supervisor that removes its record only on the orderly return and keeps it when it stops with
			// exit status 1.
			st, prepare := recTStateRoot(t)
			rec := recTNewHold()
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold}, []*recTHold{rec}, prepare)
			s.awaitReady(t)
			recTCheckPublished(t, st, "guardian", os.Getpid(), recTPublicPort(t, s))
			child := s.nextChild(t)
			child.command(t, "serve", "serving")
			// A current worker that reports a port other than its reserved one stops the supervisor at once.
			recTReported(t, s, rec, child, "report "+recTOtherPort(child.port))
			rec.free()
			recTAwaitStop(t, s, "its worker reported another port")
			if s.result == nil {
				t.Fatal("the supervisor stopped with exit status 0; this row needs the fatal stop of a worker that reported another port")
			}
			recTCheckGone(t, st, "guardian", "after a fatal stop")
		}},
		"error: a failure before readiness after the guardian record was committed removes that record": {func(t *testing.T) {
			// A directory that holds a file of the test's own where the decimal mirror belongs lets the authoritative
			// JSON be committed and then fails the publication; the same directory cannot be removed, so the removal of
			// the committed record ends in exactly one warning line, whatever its wording. Catches a supervisor that
			// keeps its record for removal only when the publication returned no error, and one that refuses the
			// publication on the mirror before it commits the JSON: neither attempts a removal.
			st, prepare := recTStateRoot(t)
			s := recTStart(t, serveshim.Hooks{}, nil, prepare, recTBlock(t, st, "guardian.pid"))
			recTAwaitStop(t, s, "its own record publication failed")
			if s.result == nil || !strings.HasPrefix(s.result.Error(), recTGuardianFatal) {
				t.Fatalf("Run returned %v; want the fatal error starting with %q", s.result, recTGuardianFatal)
			}
			if rec, ok := st.record(t, "guardian.pid.json"); ok {
				t.Errorf("guardian.pid.json still names pid %d after Run returned; want the committed record removed", rec.PID)
			}
			if lines := recTLines(s); len(lines) != 1 {
				t.Errorf("stderr %q; want exactly one line, the warning that the committed record's mirror could not be removed", s.stderr)
			}
		}},
		"error: a guardian publication refused before its commitment leaves nothing to remove": {func(t *testing.T) {
			// A directory where the authoritative JSON belongs refuses the publication before anything is committed.
			// Catches a supervisor that keeps a refused publication for removal: its removal fails on the directory and
			// prints a line, or removes the directory.
			st, prepare := recTStateRoot(t)
			var blocker os.FileInfo
			s := recTStart(t, serveshim.Hooks{}, nil, prepare, recTBlock(t, st, "guardian.pid.json"), func(string) {
				blocker = st.entry(t, "guardian.pid.json")
			})
			recTAwaitStop(t, s, "its own record publication was refused")
			if s.result == nil || !strings.HasPrefix(s.result.Error(), recTGuardianFatal) {
				t.Errorf("Run returned %v; want the fatal error starting with %q", s.result, recTGuardianFatal)
			}
			if out := s.stderr.String(); out != "" {
				t.Errorf("stderr %q; want nothing, as no committed record was there to remove", out)
			}
			if after := st.entry(t, "guardian.pid.json"); after == nil || !after.IsDir() || !os.SameFile(blocker, after) {
				t.Errorf("the directory at guardian.pid.json was removed or replaced; want it left as the test created it")
			}
		}},
		"error: a guardian record of another process published in the meantime is kept": {func(t *testing.T) {
			// The stand-in is the supervisor's own record with only the process number changed, to that of the
			// supervisor's worker, a process other than the supervisor. Catches a supervisor that removes the guardian
			// record by its name, or compares only its generation and start token, and one that removes the mirror of
			// a record it keeps.
			standInKept(t, func(own procinfo.Record, worker *ownedChild) procinfo.Record {
				other := own
				other.PID = worker.pid
				return other
			})
		}},
		"error: a guardian record that differs only in its generation is kept": {func(t *testing.T) {
			// Catches a supervisor that compares only the process number, or the process number and the start token,
			// before it removes the guardian record.
			standInKept(t, func(own procinfo.Record, _ *ownedChild) procinfo.Record {
				other := own
				other.Generation = "another-generation"
				return other
			})
		}},
		"error: a guardian record that differs only in its start token is kept": {func(t *testing.T) {
			// Catches a supervisor that compares only the process number, or the process number and the generation,
			// before it removes the guardian record.
			standInKept(t, func(own procinfo.Record, _ *ownedChild) procinfo.Record {
				other := own
				other.StartToken = "another-start-token"
				return other
			})
		}},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// TestWorkerRecordRemovedAtExit decides that the supervisor removes an exited worker's record and its mirror before
// its replacement publishes one, whether the worker had become eligible or had published only its provisional record,
// and when the stop ends the worker; and that the removal removes only that worker's own record: one that another
// publisher put there after it is kept, also when it differs only in its generation or only in its start token.
func TestWorkerRecordRemovedAtExit(t *testing.T) {
	// standInKept makes the first worker eligible, crashes it, and while the supervisor is held between the exit and
	// acting on it replaces shim.pid.json with the record that change makes of the worker's own. The stand-in takes
	// the place of a replacement's record, which this supervisor cannot publish before the old exit is handled. At the
	// replacement's first publication the stand-in and its mirror must still be there.
	standInKept := func(t *testing.T, change func(own procinfo.Record) procinfo.Record) {
		t.Helper()
		st, prepare := recTStateRoot(t)
		rec, exits := recTNewHold(), recTNewHold()
		published, launches := make(chan int, 8), make(chan int, 8)
		launched := recTNotify(launches)
		s := recTStart(t, serveshim.Hooks{Recording: rec.hold, Published: recTNotify(published), ExitObserved: exits.holdPid, Launching: func() { launched(0) }}, []*recTHold{rec, exits}, prepare, recTLock(t, st))
		s.awaitReady(t)
		recTAwait(t, s, launches, "the first worker's launch")
		first := recTEligible(t, s, rec, published)
		own := recTCheckPublished(t, st, "shim", first.pid, first.port)
		first.tell(t, "crash")
		first.exited(t)
		exit := recTNextCall(t, s, exits, first.pid, "the supervisor observing the crashed worker's exit")
		standIn := change(own)
		st.replace(t, "shim", standIn, true)
		close(exit.release)
		next := recTReplacement(t, s, rec, launches)
		recTCheckKept(t, st, "shim", standIn, "once the exit of worker "+strconv.Itoa(first.pid)+" was handled")
		close(next.release)
	}
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: an exited worker's record is gone before its replacement publishes": {func(t *testing.T) {
			// The replacement's first publication is held immediately before its write. Catches an exit that leaves
			// the worker's record or its mirror behind, or that removes them only after the replacement began to
			// publish.
			st, prepare := recTStateRoot(t)
			rec := recTNewHold()
			published, launches := make(chan int, 8), make(chan int, 8)
			launched := recTNotify(launches)
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold, Published: recTNotify(published), Launching: func() { launched(0) }}, []*recTHold{rec}, prepare)
			s.awaitReady(t)
			recTAwait(t, s, launches, "the first worker's launch")
			first := recTEligible(t, s, rec, published)
			recTCheckPublished(t, st, "shim", first.pid, first.port)
			first.tell(t, "crash")
			first.exited(t)
			next := recTReplacement(t, s, rec, launches)
			recTCheckGone(t, st, "shim", "when the replacement is about to publish")
			close(next.release)
		}},
		"success: a worker that exits before its report has its provisional record removed": {func(t *testing.T) {
			// Only the provisional publication was committed when the worker crashed. Catches a supervisor that keeps a
			// worker's record for removal only from its eligible publication and leaves the provisional record of a
			// worker that never reported behind.
			st, prepare := recTStateRoot(t)
			rec := recTNewHold()
			launches := make(chan int, 8)
			launched := recTNotify(launches)
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold, Launching: func() { launched(0) }}, []*recTHold{rec}, prepare)
			s.awaitReady(t)
			recTAwait(t, s, launches, "the first worker's launch")
			first := s.nextChild(t)
			provisional := recTNextCall(t, s, rec, first.pid, "the worker's provisional record publication reaching the Recording hook")
			if provisional.port != 0 {
				t.Fatalf("the worker's first record publication carries port %d; want the provisional port 0", provisional.port)
			}
			close(provisional.release)
			recTAwaitProvisional(t, s, st, first)
			recTAwaitMirror(t, s, st, "shim", first.pid)
			first.tell(t, "crash")
			first.exited(t)
			next := recTReplacement(t, s, rec, launches)
			recTCheckGone(t, st, "shim", "when the replacement is about to publish")
			close(next.release)
		}},
		"success: an orderly stop removes the worker's record": {func(t *testing.T) {
			// Catches a supervisor that removes a worker's record when the worker exits on its own but not when the
			// stop ends it.
			st, prepare := recTStateRoot(t)
			rec := recTNewHold()
			published := make(chan int, 8)
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold, Published: recTNotify(published)}, []*recTHold{rec}, prepare)
			s.awaitReady(t)
			child := recTEligible(t, s, rec, published)
			recTCheckPublished(t, st, "shim", child.pid, child.port)
			s.cancel()
			recTAwaitStop(t, s, "its context ended")
			recTCheckGone(t, st, "shim", "after an orderly stop")
		}},
		"error: a record of another process published after the exited worker's own is kept at its exit": {func(t *testing.T) {
			// The stand-in is the exited worker's own record with only the process number changed, to that of the test
			// process. Catches an exit that removes shim.pid.json by its name, or compares only its generation and start
			// token, and one that removes the mirror of a record it keeps.
			standInKept(t, func(own procinfo.Record) procinfo.Record {
				other := own
				other.PID = os.Getpid()
				return other
			})
		}},
		"error: a record that differs from the exited worker's only in its generation is kept at its exit": {func(t *testing.T) {
			// Catches an exit that compares only the process number, or the process number and the start token, before
			// it removes the record.
			standInKept(t, func(own procinfo.Record) procinfo.Record {
				other := own
				other.Generation = "replacement-generation"
				return other
			})
		}},
		"error: a record that differs from the exited worker's only in its start token is kept at its exit": {func(t *testing.T) {
			// Catches an exit that compares only the process number, or the process number and the generation, before
			// it removes the record.
			standInKept(t, func(own procinfo.Record) procinfo.Record {
				other := own
				other.StartToken = "another-start-token"
				return other
			})
		}},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}
