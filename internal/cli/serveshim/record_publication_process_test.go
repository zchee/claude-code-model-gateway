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
	"crypto/rand"
	"os"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// recTAwaitProvisional returns the worker's provisional record once it is committed. The worker is held before its
// report, so the record cannot change meanwhile; a record that names another process or a port fails the test.
func recTAwaitProvisional(t *testing.T, s *ownedShim, st *recTState, child *ownedChild) procinfo.Record {
	t.Helper()
	deadline := time.Now().Add(recTWatch)
	for {
		if rec, ok := st.record(t, "shim.pid.json"); ok {
			if rec.PID != child.pid || rec.Port != 0 {
				t.Fatalf("worker record before the worker reported: pid %d port %d; want the provisional record of %d with port 0", rec.PID, rec.Port, child.pid)
			}
			return rec
		}
		if time.Now().After(deadline) {
			t.Fatalf("the provisional record of worker %d was not committed within %v; stderr: %s", child.pid, recTWatch, s.stderr)
		}
		select {
		case <-s.done:
			t.Fatalf("the supervisor stopped before it committed the provisional record of worker %d: %v; stderr: %s", child.pid, s.result, s.stderr)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// recTAwaitWarnings returns once stderr holds n lines starting with the publication warning, or the supervisor
// stopped first, and reports which.
func recTAwaitWarnings(t *testing.T, s *ownedShim, n int) bool {
	t.Helper()
	deadline := time.Now().Add(recTWatch)
	for recTCountPrefix(recTLines(s), recTProvisionalWarning) < n {
		if time.Now().After(deadline) {
			t.Fatalf("stderr %q has fewer than %d lines starting with %q after %v", s.stderr, n, recTProvisionalWarning, recTWatch)
		}
		select {
		case <-s.done:
			return recTCountPrefix(recTLines(s), recTProvisionalWarning) >= n
		case <-time.After(5 * time.Millisecond):
		}
	}
	return true
}

// recTEligibleFailure starts a supervisor whose worker record mirror is blocked, lets its worker serve and report, and
// returns the supervisor once Run has taken the failed eligible publication as its reason to stop: Run is held at the
// Selected hook with the returned call. lookups, when not nil, receives every relay lookup.
func recTEligibleFailure(t *testing.T, lookups chan bool) (*ownedShim, *recTState, *ownedChild, recTCall) {
	t.Helper()
	st, prepare := recTStateRoot(t)
	selected, rec := recTNewHold(), recTNewHold()
	hooks := serveshim.Hooks{Selected: selected.holdBare, Recording: rec.hold}
	if lookups != nil {
		hooks.RelayLookup = func(eligible bool) {
			select {
			case lookups <- eligible:
			default:
			}
		}
	}
	s := recTStart(t, hooks, []*recTHold{selected, rec}, prepare, recTBlock(t, st, "shim.pid"))
	s.awaitReady(t)
	child := s.nextChild(t)
	child.command(t, "serve", "serving")
	recTReported(t, s, rec, child, "report")
	rec.free()
	hold := recTAwait(t, s, selected.calls, "Run taking the failed eligible publication as its reason to stop (the Selected hook)")
	return s, st, child, hold
}

// TestRecordPublicationOutcomes decides what each outcome of a worker record publication leads to. A publication that
// committed its authoritative JSON and then failed on the decimal mirror keeps the landed diagnostics, does not make
// the worker eligible, and leaves a committed record that the worker's exit removes, whether it was the provisional or
// the eligible one; an eligible publication admitted before the worker's exit that fails after it is a warning, not a
// fatal. A publication refused before the commitment leaves nothing to remove, so the exit removes nothing and prints
// nothing.
//
// Every mirror failure here comes from a directory that holds a file of the test's own, which no record operation can
// replace or remove: the removal of a committed record therefore ends in one warning line, whose wording is not
// decided here.
func TestRecordPublicationOutcomes(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: a mirror failure after the provisional commitment is printed as the publication warning": {func(t *testing.T) {
			// Catches a supervisor that takes a publication that failed after its commitment for a success and says
			// nothing.
			st, prepare := recTStateRoot(t)
			s := recTStart(t, serveshim.Hooks{}, nil, prepare, recTBlock(t, st, "shim.pid"))
			s.awaitReady(t)
			child := s.nextChild(t)
			recTAwaitProvisional(t, s, st, child)
			if !recTAwaitWarnings(t, s, 1) {
				t.Errorf("the supervisor stopped (%v) without a line starting with %q; stderr: %q", s.result, recTProvisionalWarning, s.stderr)
			}
		}},
		"error: a mirror failure after the eligible commitment stops the supervisor with the tracking failure": {func(t *testing.T) {
			// Catches a supervisor that takes the current worker's eligible publication that failed after its
			// commitment for a success and goes on serving an untracked worker.
			st, prepare := recTStateRoot(t)
			rec := recTNewHold()
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold}, []*recTHold{rec}, prepare, recTBlock(t, st, "shim.pid"))
			s.awaitReady(t)
			child := s.nextChild(t)
			child.command(t, "serve", "serving")
			recTReported(t, s, rec, child, "report")
			rec.free()
			recTAwaitStop(t, s, "its worker's eligible publication failed")
			if s.result == nil || !strings.HasPrefix(s.result.Error(), recTTrackingFatal) {
				t.Errorf("Run returned %v; want the fatal error starting with %q", s.result, recTTrackingFatal)
			}
		}},
		"error: a mirror failure after the eligible commitment does not make the worker eligible": {func(t *testing.T) {
			// Run is held once it has taken the publication's failure as its reason to stop and before it acts on it,
			// so a generation made eligible by the failed publication would still be reachable. One request is sent in
			// that hold and the relay's first lookup for it must find no eligible worker; once Run is let go it must
			// return the tracking failure, so the hold was taken for that failure and for nothing else. Catches a
			// publication that makes the worker eligible although it returned an error after its commitment.
			lookups := make(chan bool, 256)
			s, _, child, hold := recTEligibleFailure(t, lookups)
			if n := len(lookups); n != 0 {
				t.Fatalf("%d relay lookups happened before any request was sent", n)
			}
			probe := s.startProbe(t, rand.Text())
			if recTAwait(t, s, lookups, "the relay's first lookup for the request sent while Run held its reason to stop") {
				t.Errorf("the relay found worker %d eligible after its eligible publication failed after the commitment; want no eligible worker", child.pid)
			}
			probe.cancel()
			recTAwait(t, s, probe.answer, "the end of the request sent while Run held its reason to stop")
			close(hold.release)
			recTAwaitStop(t, s, "Run was let go with its reason to stop")
			if s.result == nil || !strings.HasPrefix(s.result.Error(), recTTrackingFatal) {
				t.Errorf("Run returned %v; want the fatal error starting with %q", s.result, recTTrackingFatal)
			}
		}},
		"error: an eligible record committed before a mirror failure is removed at the worker's exit": {func(t *testing.T) {
			// While Run is held with the failure, shim.pid.json must carry the worker's reported port: the eligible JSON
			// was committed, and stderr must hold the provisional publication's warning. After the exit the record must
			// be gone, with exactly one more line on stderr, the warning of its removal, whatever its text. Catches a supervisor that keeps a record for removal only when its publication
			// returned no error, and one that refuses the eligible write before its commitment and removes the
			// provisional record in its place.
			s, st, child, hold := recTEligibleFailure(t, nil)
			if rec, ok := st.record(t, "shim.pid.json"); !ok || rec.PID != child.pid || int(rec.Port) != child.port {
				t.Fatalf("shim.pid.json after the failed eligible publication: present %t, pid %d, port %d; want the committed eligible record of %d with port %d", ok, rec.PID, rec.Port, child.pid, child.port)
			}
			held := recTLines(s)
			if len(held) != 1 || !strings.HasPrefix(held[0], recTProvisionalWarning) {
				t.Fatalf("stderr %q while Run holds its reason to stop; want exactly one line, the provisional publication's warning starting with %q", s.stderr, recTProvisionalWarning)
			}
			close(hold.release)
			recTAwaitStop(t, s, "Run was let go with its reason to stop")
			if rec, ok := st.record(t, "shim.pid.json"); ok {
				t.Errorf("shim.pid.json still names pid %d port %d after the worker's exit; want the committed record removed", rec.PID, rec.Port)
			}
			if lines := recTLines(s); len(lines) != len(held)+1 {
				t.Errorf("stderr %q; want exactly one line more than the %d printed before Run was let go: the warning that the removed record's mirror could not be removed", s.stderr, len(held))
			}
		}},
		"error: a provisional record committed before a mirror failure is removed when the worker exits before its report": {func(t *testing.T) {
			// Only the provisional publication was committed, with its mirror failure, when the worker crashed; its
			// warning is printed before the crash. With the replacement's first publication held, the record must be gone
			// and stderr must hold exactly one more line, the warning of the failed mirror removal, whatever its text.
			// Catches a supervisor that keeps a record for removal only when its publication returned no error, or only
			// from the eligible publication, and one that removes a provisional record without saying that its mirror
			// stayed.
			st, prepare := recTStateRoot(t)
			rec := recTNewHold()
			launches := make(chan int, 8)
			launched := recTNotify(launches)
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold, Launching: func() { launched(0) }}, []*recTHold{rec}, prepare, recTBlock(t, st, "shim.pid"))
			s.awaitReady(t)
			recTAwait(t, s, launches, "the first worker's launch")
			first := s.nextChild(t)
			provisional := recTNextCall(t, s, rec, first.pid, "the worker's provisional record publication reaching the Recording hook")
			close(provisional.release)
			recTAwaitProvisional(t, s, st, first)
			if !recTAwaitWarnings(t, s, 1) {
				t.Fatalf("the supervisor stopped (%v) before the provisional publication's warning; stderr: %q", s.result, s.stderr)
			}
			before := recTLines(s)
			first.tell(t, "crash")
			first.exited(t)
			next := recTReplacement(t, s, rec, launches)
			if got, ok := st.record(t, "shim.pid.json"); ok {
				t.Errorf("shim.pid.json names pid %d port %d when the replacement %d is about to publish; want the provisional record of the exited worker %d removed", got.PID, got.Port, next.pid, first.pid)
			}
			if lines := recTLines(s); len(lines) != len(before)+1 {
				t.Errorf("stderr %q when the replacement is about to publish; want exactly one line more than the %d printed before the crash: the warning that the removed record's mirror could not be removed", s.stderr, len(before))
			}
			close(next.release)
		}},
		"error: an eligible publication admitted before the worker's exit that fails after its commitment is a warning": {func(t *testing.T) {
			// The worker reports while its provisional publication is held; its eligible publication is then held after
			// its admission and before its write, the worker crashes, and the supervisor journals the exit, which it does
			// after it stopped treating the worker as current. Under the record lock the test created before Run, the
			// test then puts a valid record of another generation at shim.pid.json, leaving the mirror's blocker in place,
			// and only then lets the publication go. The admitted publication must replace that record, fail on the
			// mirror for a worker that is no longer current, and be printed as the publication warning, not taken for a
			// fatal; the record it committed must be gone when the replacement is about to publish. A controlled
			// cancellation then ends Run, which must return nil and must not have printed the tracking failure. Catches
			// a supervisor that takes the failed publication of a detached worker for the current worker's fatal, also
			// beside the warning, and one that lets an admitted publication end without writing: the other record
			// would still be there.
			st, prepare := recTStateRoot(t)
			rec := recTNewHold()
			launches := make(chan int, 8)
			launched := recTNotify(launches)
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold, Launching: func() { launched(0) }}, []*recTHold{rec}, prepare, recTBlock(t, st, "shim.pid"), recTLock(t, st))
			s.awaitReady(t)
			recTAwait(t, s, launches, "the first worker's launch")
			first := s.nextChild(t)
			first.command(t, "serve", "serving")
			recTReported(t, s, rec, first, "report")
			eligible := recTNextCall(t, s, rec, first.pid, "the worker's eligible record publication reaching the Recording hook")
			if eligible.port != first.port {
				t.Fatalf("the held publication carries port %d; want the eligible one with port %d", eligible.port, first.port)
			}
			own := recTAwaitProvisional(t, s, st, first)
			if !recTAwaitWarnings(t, s, 1) {
				t.Fatalf("the supervisor stopped (%v) before the provisional publication's warning; stderr: %q", s.result, s.stderr)
			}
			first.tell(t, "crash")
			first.exited(t)
			recTAwaitExitJournal(t, s, st, first.pid)
			standIn := own
			standIn.Generation = "stand-in-generation"
			st.replace(t, "shim", standIn, false)
			close(eligible.release)
			// The admitted publication's outcome is either its warning or a stop of the supervisor.
			if !recTAwaitWarnings(t, s, 2) {
				t.Fatalf("the supervisor stopped with %v after the admitted publication of the exited worker failed; want its warning and no stop; stderr: %q", s.result, s.stderr)
			}
			next := recTReplacement(t, s, rec, launches)
			if got, ok := st.record(t, "shim.pid.json"); ok {
				t.Errorf("shim.pid.json names pid %d port %d generation %q when the replacement %d is about to publish; want the record the exited worker's admitted publication wrote over the stand-in removed", got.PID, got.Port, got.Generation, next.pid)
			}
			close(next.release)
			s.cancel()
			recTAwaitStop(t, s, "its context ended")
			if s.result != nil {
				t.Errorf("Run returned %v after a controlled cancellation; want nil", s.result)
			}
			for _, line := range recTLines(s) {
				if strings.HasPrefix(line, recTTrackingFatal) {
					t.Errorf("stderr holds the tracking failure %q; want only the warning for the exited worker's publication", line)
				}
			}
		}},
		"error: a publication refused before its commitment leaves nothing to remove": {func(t *testing.T) {
			// A directory where the authoritative JSON belongs refuses every publication before its commitment. The
			// supervisor prints exactly the provisional warning and returns the tracking failure; the exit prints no
			// second line and leaves the directory in place. Catches a supervisor that keeps a refused publication for
			// removal, whose removal at the exit then fails on the directory and prints a line.
			st, prepare := recTStateRoot(t)
			var blocker os.FileInfo
			rec := recTNewHold()
			s := recTStart(t, serveshim.Hooks{Recording: rec.hold}, []*recTHold{rec}, prepare, recTBlock(t, st, "shim.pid.json"), func(string) {
				blocker = st.entry(t, "shim.pid.json")
			})
			s.awaitReady(t)
			child := s.nextChild(t)
			child.command(t, "serve", "serving")
			recTReported(t, s, rec, child, "report")
			rec.free()
			recTAwaitStop(t, s, "its worker's eligible publication was refused")
			if s.result == nil || !strings.HasPrefix(s.result.Error(), recTTrackingFatal) {
				t.Errorf("Run returned %v; want the fatal error starting with %q", s.result, recTTrackingFatal)
			}
			stderr := s.stderr.String()
			lines := recTLines(s)
			if len(lines) != 1 || !strings.HasPrefix(lines[0], recTProvisionalWarning) || !strings.HasSuffix(stderr, "\n") {
				t.Errorf("stderr %q; want exactly one line, the provisional record's warning starting with %q", stderr, recTProvisionalWarning)
			}
			if after := st.entry(t, "shim.pid.json"); after == nil || !after.IsDir() || !os.SameFile(blocker, after) {
				t.Errorf("the directory at shim.pid.json was removed or replaced; want it left as the test created it")
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// TestRecordsCarryStartToken decides that the guardian record and both publications of the worker's record carry the
// start token of the live process they name, as observed independently of the supervisor. A worker's token is read
// only while its exit watcher is held at the ExitAwaiting hook, before it waits for the worker: the worker cannot be
// reaped and its process number cannot be reused while it is read. Without that hold the row fails; it never reads a
// token without it.
func TestRecordsCarryStartToken(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: the guardian record carries the supervisor's start token": {func(t *testing.T) {
			// The supervisor runs in this process. Catches a guardian record published without a start token or with
			// the token of another process.
			st, prepare := recTStateRoot(t)
			s := recTStart(t, serveshim.Hooks{}, nil, prepare)
			s.awaitReady(t)
			rec, ok := st.record(t, "guardian.pid.json")
			if !ok || rec.PID != os.Getpid() {
				t.Fatalf("guardian record at readiness: present %t, pid %d; want the supervisor %d", ok, rec.PID, os.Getpid())
			}
			if diff := gocmp.Diff(recTToken(t, os.Getpid()), rec.StartToken); diff != "" {
				t.Errorf("guardian record's start token (-live supervisor +record):\n%s", diff)
			}
		}},
		"success: the provisional worker record carries the worker's start token": {func(t *testing.T) {
			// The worker is held before its report and its exit watcher before its wait. Catches a provisional record
			// published without a start token or with the supervisor's.
			st, prepare := recTStateRoot(t)
			awaiting := recTNewHold()
			s := recTStart(t, serveshim.Hooks{ExitAwaiting: awaiting.holdPid}, []*recTHold{awaiting}, prepare)
			s.awaitReady(t)
			child := s.nextChild(t)
			unreaped := recTNextCall(t, s, awaiting, child.pid, "the worker's exit watcher reaching the ExitAwaiting hook, which keeps the worker unreaped")
			rec := recTAwaitProvisional(t, s, st, child)
			if diff := gocmp.Diff(recTToken(t, child.pid), rec.StartToken); diff != "" {
				t.Errorf("provisional worker record's start token (-live worker +record):\n%s", diff)
			}
			close(unreaped.release)
		}},
		"success: the eligible worker record carries the worker's start token": {func(t *testing.T) {
			// The supervisor is held once the eligible record is written and before the worker becomes eligible, and
			// the worker's exit watcher before its wait. Catches an eligible record published without a start token or
			// with the supervisor's.
			st, prepare := recTStateRoot(t)
			published, awaiting, recording := recTNewHold(), recTNewHold(), recTNewHold()
			s := recTStart(t, serveshim.Hooks{Published: published.holdPid, ExitAwaiting: awaiting.holdPid, Recording: recording.hold}, []*recTHold{published, awaiting, recording}, prepare)
			s.awaitReady(t)
			child := s.nextChild(t)
			unreaped := recTNextCall(t, s, awaiting, child.pid, "the worker's exit watcher reaching the ExitAwaiting hook, which keeps the worker unreaped")
			child.command(t, "serve", "serving")
			recTReported(t, s, recording, child, "report")
			recording.free()
			hold := recTNextCall(t, s, published, child.pid, "the worker's eligible record being written")
			rec, ok := st.record(t, "shim.pid.json")
			if !ok || rec.PID != child.pid || int(rec.Port) != child.port {
				t.Fatalf("eligible worker record: present %t, pid %d, port %d; want worker %d on port %d", ok, rec.PID, rec.Port, child.pid, child.port)
			}
			if diff := gocmp.Diff(recTToken(t, child.pid), rec.StartToken); diff != "" {
				t.Errorf("eligible worker record's start token (-live worker +record):\n%s", diff)
			}
			close(hold.release)
			close(unreaped.release)
		}},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}
