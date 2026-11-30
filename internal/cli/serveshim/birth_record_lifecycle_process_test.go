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

//go:build process && (linux || darwin)

package serveshim

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// Process ownership in TestBirthRecordLifecycle. No code of these rows signals, probes, waits for or reaps a process by
// its number.
//   - A worker: the native fixture's worker role, staged by gatewaytest.PrepareNativeWorker with no version ticket and
//     one worker ticket per launch the row expects. Only the supervisor under test starts it, through its own spawn,
//     with exactly the argument serve-worker; only the supervisor signals it, through the command's handle under its
//     signal gate; only the supervisor's exit watcher reaps it. The worker arms its own 60 s alarm before anything
//     else, so it ends by itself when every other owner is gone. Its handshake has to finish within 3 s of its entry:
//     the row binds the workerProc the supervisor made current, read under the supervisor's mutex at the launch's
//     successful LaunchEnded (its pid, its generation, the port of its reservation and the path of its launch, which
//     must be the staged image). After authentication, and immediately before ADMIT, the row takes the supervisor's
//     mutex again and requires that this workerProc is still current, that no stop was claimed and that its exit was
//     not seen; it releases the mutex before any protocol I/O, and the fixture admits the peer only when the kernel
//     names it by that pid. A launch that is not admitted leaves cleanly at the end of its liveness,
//     which the stop closes first, or at the end of its handshake budget, or dies of a TERM that comes before its
//     handler is installed. The row ends a worker only through the authenticated exit command of the fixture, which
//     names the worker's generation and run token, or through the supervisor's stop, whose closed liveness pipe ends
//     an admitted worker with status zero and no further event. A worker writes only to the descriptors it
//     inherits (its report pipe, listener, drain channel and the shim log the supervisor opened) and to its
//     authenticated control connection; it starts no process.
//   - No version command runs: the supervisor is built by the row with its configured launch already prepared, as
//     useConfiguredLaunch prepares it, at the version the native image answers. A version invocation would find no
//     version ticket and be refused by the fixture.
//   - The supervisor: a shim the row builds without Run in this test process. The row starts its first launch as Run
//     does, as one of its tasks, and in cleanup stops it and joins every task within a bound. Its own kernel samples
//     are taken by the product's code: the parent identity by publishSelf, the worker's evidence by its spawn and its
//     publications. On Linux they read /proc and start nothing.
//   - The macOS identity helper: each of those samples on macOS runs lsof. procinfo starts it in a process group of its
//     own with its stdout and its stderr on pipes, signals that group and alone reaps it. It is a child of this test
//     process, not of a worker, and inherits no worker descriptor. Its lifetime is not hard-bounded by the sample's
//     context: when procinfo's ownership check refuses to signal, it waits for the helper's own end.
//   - The test process's venue guard runs once in the package's TestMain, before any row; no row starts this test
//     binary.
// Files: the row creates its home, stage and state directories with mode 0700 and holds the stage and state
// directories through os.Root from before the supervisor exists. The fixture writes only its stage directory (the
// staged image and the tickets file) and its socket directory under /tmp, and removes only what it created. The
// supervisor writes the state root: its guardian and worker pid records and their mirrors, the journal, logs/shim.log,
// the worker-births directory with its lock and records. The row writes only what a row plants before the supervisor
// starts (a directory at a record's name, a file inside it, a birth directory of its own) and one foreign entry, made
// and read through one held birth-directory descriptor, at most its payload plus one byte; every other read goes
// through the held state root, without following a link, after a type check, at most the largest record plus one byte.

const (
	// birthRecordTWait bounds the wait for one supervisor or fixture event.
	birthRecordTWait = 15 * time.Second
	// birthRecordTRowBound bounds every wait of one row, from its start. It is below the worker's own 60 s alarm with
	// a margin, so that no evidence is taken from a worker its alarm could have ended.
	birthRecordTRowBound = 45 * time.Second
	// birthRecordTJoin bounds the stop of the supervisor and the join of its tasks.
	birthRecordTJoin = 30 * time.Second
	// birthRecordTVersion is the version the native fixture's image answers, which the prepared launch carries.
	birthRecordTVersion = "1.2.4"
	// birthRecordTDir is the birth directory's name in the state root.
	birthRecordTDir = "worker-births"
	// birthRecordTLock is the birth store's lock file in that directory.
	birthRecordTLock = "births.lock"
	// birthRecordTWorkerRecord and birthRecordTGuardianRecord are the authoritative pid records of the worker and of
	// the supervisor, and birthRecordTWorkerMirror the worker record's mirror.
	birthRecordTWorkerRecord   = "shim.pid.json"
	birthRecordTGuardianRecord = "guardian.pid.json"
	birthRecordTWorkerMirror   = "shim.pid"
	// birthRecordTLimit is the largest valid birth encoding; a read takes at most one byte more.
	birthRecordTLimit = 65_536
	// birthRecordTClockSlack is how far two separately sampled start texts of one process may be apart: each is the
	// kernel's start time in whole seconds, computed against a clock that may move between two samples.
	birthRecordTClockSlack = time.Second
	// birthRecordTExitStatus is the status the fixture's exit command gives a worker, so that its collected status
	// tells that exit from one the stop caused.
	birthRecordTExitStatus = 3
	// birthRecordTPoll is the pause between two looks at a state that has no event of its own.
	birthRecordTPoll = 5 * time.Millisecond
)

// TestBirthRecordLifecycle decides how the supervisor writes and retires the birth record of each worker it starts.
// Only the worker's committed provisional publication may record its birth, once; the supervisor keeps exactly the
// birth it committed, also when the commitment was followed by an error, and that birth is gone at the worker's exit
// before the replacement starts; a publication refused by an observed exit or a won stop records nothing. The orders
// no row can force are left to reading. Every worker is the native fixture's worker role, started by the supervisor
// under test and admitted by the row from the supervisor's own current worker.
func TestBirthRecordLifecycle(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: the provisional publication records the worker's birth while its pid record carries port zero":      {birthRecordTLiveBirth},
		"success: an exit that is not a stop retires the birth before the replacement starts, and other entries stay": {birthRecordTReplacement},
		"error: a publication held at its admission across the worker's exit writes neither record nor birth":         {birthRecordTExitWon},
		"success: a publication held at its write across the worker's exit records the birth that the exit retires":   {birthRecordTWriterWon},
		"success: a birth held after it was recorded across the worker's exit is retired at that exit":                {birthRecordTHeldBirth},
		"error: a publication admitted only after the stop won writes neither record nor birth":                       {birthRecordTStopWon},
		"error: a birth directory the store refuses is left as it was, with one warning":                              {birthRecordTStoreRefused},
		"error: a mirror failure after the provisional commitment still records and retires the birth":                {birthRecordTMirrorFailed},
		"error: a provisional publication refused before its commitment records no birth":                             {birthRecordTUncommitted},
		"error: a supervisor without a sample of its own process records no birth and says nothing":                   {birthRecordTNoParent},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// birthRecordTLiveBirth catches a supervisor that records no birth, records it at the eligible publication, runs
// BirthRecorded before the record exists, records the birth twice or attempts to record it again, writes other
// content than the worker's and its parent's identities, or does not retire the birth at the stop.
func birthRecordTLiveBirth(t *testing.T) {
	held := birthRecordTNewHold(t)
	r := birthRecordTStart(t, birthRecordTOptions{workers: 1, sample: true, birthRecorded: held.hook, holds: []*birthRecordTHold{held}})
	wk := r.worker(1)
	pid := held.await(r, "the first BirthRecorded call, inside the worker's provisional publication")
	if pid != wk.id.PID {
		t.Fatalf("the first BirthRecorded call names pid %d; want the admitted worker %d", pid, wk.id.PID)
	}
	// publishMu is held here: no eligible publication can have written yet, so the record on disk is the one the
	// provisional publication committed.
	provisional := []birthRecordTEvent{{Hook: birthRecordTOnAdmission}, {Hook: birthRecordTOnRecording}, {Hook: birthRecordTOnBirth}}
	if diff := gocmp.Diff(provisional, r.trace(wk), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("the launch's hook calls while its birth is reported recorded (-want +got):\n%s", diff)
	}
	rec := r.workerRecord(wk, 0)
	guardian := r.guardian()
	name := birthRecordTName(pid, rec.StartToken)
	r.births("while BirthRecorded holds the provisional publication", name)
	live := r.checkBirth(name, wk, rec, guardian)
	held.release()
	// The launch's Published call is the positive end of its eligible publication: only from here on is its
	// authoritative record read, and it must carry the port reserved for the launch.
	r.awaitEvent(wk, birthRecordTEvent{Hook: birthRecordTOnPublished})
	eligible := append(slices.Clone(provisional),
		birthRecordTEvent{Hook: birthRecordTOnAdmission}, birthRecordTEvent{Hook: birthRecordTOnRecording, Port: wk.port()}, birthRecordTEvent{Hook: birthRecordTOnPublished})
	if diff := gocmp.Diff(eligible, r.trace(wk), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("the launch's hook calls once its eligible publication ran (-want +got):\n%s", diff)
	}
	if again := r.workerRecord(wk, wk.port()); again.StartToken != rec.StartToken {
		t.Errorf("the eligible record carries start token %q; want the provisional record's %q", again.StartToken, rec.StartToken)
	}
	r.births("once the eligible publication ran", name)
	if again, ok := r.read(birthRecordTDir + "/" + name); !ok || !bytes.Equal(again, live) {
		t.Errorf("the birth %s after the eligible publication is %q; want the bytes the provisional publication wrote, %q", name, again, live)
	}
	r.stop()
	r.births("after the stop")
	r.absent(birthRecordTWorkerRecord)
	if diff := gocmp.Diff(eligible, r.trace(wk), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("the launch's hook calls after the stop (-want +got):\n%s", diff)
	}
	// A clean row prints nothing: a second attempt to record the birth fails at the existing record and is reported.
	if got := r.stderr.String(); got != "" {
		t.Errorf("stderr after the stop and the join: %q; want nothing", got)
	}
	r.stopEnded(wk)
}

// birthRecordTReplacement catches a supervisor that retires a birth only at the stop, retires it after it scheduled
// the replacement, retires every birth of the directory, or touches an entry that is not its own.
func birthRecordTReplacement(t *testing.T) {
	var snap birthRecordTSnapshot
	r := birthRecordTStart(t, birthRecordTOptions{workers: 2, sample: true, launching: snap.second})
	first := r.worker(1)
	r.awaitEvent(first, birthRecordTEvent{Hook: birthRecordTOnPublished})
	firstRec := r.workerRecord(first, first.port())
	firstName := birthRecordTName(first.id.PID, firstRec.StartToken)
	r.births("once the first worker is eligible", firstName)
	r.checkBirth(firstName, first, firstRec, r.guardian())
	foreign := r.plantForeign()
	r.exit(first)
	second := r.worker(2)
	if diff := gocmp.Diff(birthRecordTSeen{Names: []string{foreign.name}, RecordAbsent: true}, snap.result(t), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("the birth directory and the worker record when the replacement's launch began (-want +got):\n%s", diff)
	}
	r.awaitEvent(second, birthRecordTEvent{Hook: birthRecordTOnPublished})
	secondRec := r.workerRecord(second, second.port())
	secondName := birthRecordTName(second.id.PID, secondRec.StartToken)
	if second.id.PID == first.id.PID && secondRec.StartToken == firstRec.StartToken {
		t.Fatalf("the replacement has the first worker's pid %d and start token; want another process", second.id.PID)
	}
	if second.id.Generation == first.id.Generation {
		t.Fatalf("the replacement has the first worker's generation %s", first.id.Generation)
	}
	want := []string{foreign.name, secondName}
	slices.Sort(want)
	r.births("once the replacement is eligible", want...)
	r.checkBirth(secondName, second, secondRec, r.guardian())
	foreign.intact(r, "once the replacement is eligible")
	r.stop()
	r.births("after the stop", foreign.name)
	foreign.intact(r, "after the stop")
}

// birthRecordTExitWon catches a supervisor that admits a publication of a worker whose exit it has already observed,
// so that the publication writes a record or a birth that the exit then has to remove. Its judgment is complete while
// the exit watcher is held; the release goes through the ordinary stop and cleanup, and nothing after it is judged.
func birthRecordTExitWon(t *testing.T) {
	admission, observed := birthRecordTNewHold(t), birthRecordTNewHold(t)
	r := birthRecordTStart(t, birthRecordTOptions{workers: 1, sample: true, publicationAdmission: admission.hook, exitObserved: observed.hook, holds: []*birthRecordTHold{admission, observed}})
	wk := r.worker(1)
	if pid := admission.await(r, "the first PublicationAdmission call, the worker's provisional publication"); pid != wk.id.PID {
		t.Fatalf("the first PublicationAdmission call names pid %d; want the admitted worker %d", pid, wk.id.PID)
	}
	r.exit(wk)
	// The exit watcher set exitSeen in the same critical section that closed waited, and is now held before it acts on
	// the exit, so the worker is still current: only the observed exit can refuse the publication.
	if pid := observed.await(r, "the ExitObserved call of the worker's exit"); pid != wk.id.PID {
		t.Fatalf("the first ExitObserved call names pid %d; want the exited worker %d", pid, wk.id.PID)
	}
	admission.release()
	// readReport closes the report pipe only when its publications have returned; that close is the end of the
	// released attempt, whether or not an eligible attempt followed it.
	r.reportClosed(wk)
	tr := r.trace(wk)
	if len(tr) == 0 || slices.ContainsFunc(tr, func(e birthRecordTEvent) bool { return e.Hook != birthRecordTOnAdmission }) {
		t.Errorf("the exited launch's hook calls once the publication held across the exit returned: %+v; want admissions only", tr)
	}
	r.births("once the publication held across the exit returned")
	r.absent(birthRecordTWorkerRecord)
	r.stop()
}

// birthRecordTWriterWon catches a supervisor that lets an admitted writer skip the birth because the exit came while
// it was held before its write, or that records the birth before that write. It claims no order between the exit and
// the publication's serialization.
func birthRecordTWriterWon(t *testing.T) {
	write := birthRecordTNewHold(t)
	var snap birthRecordTSnapshot
	r := birthRecordTStart(t, birthRecordTOptions{workers: 2, sample: true, recording: write.hook, launching: snap.second, holds: []*birthRecordTHold{write}})
	wk := r.worker(1)
	if pid := write.await(r, "the first Recording call, the worker's provisional publication"); pid != wk.id.PID {
		t.Fatalf("the first Recording call names pid %d; want the admitted worker %d", pid, wk.id.PID)
	}
	if diff := gocmp.Diff([]birthRecordTEvent{{Hook: birthRecordTOnAdmission}, {Hook: birthRecordTOnRecording}}, r.trace(wk), cmpopts.EquateEmpty()); diff != "" {
		t.Fatalf("the held write is not the provisional one (-want +got):\n%s", diff)
	}
	r.exit(wk)
	// Recording runs before the authoritative write: with the exit collected and the write still held, nothing may
	// have recorded a birth.
	r.births("once the exit was collected, while the provisional write is held")
	write.release()
	r.worker(2)
	if diff := gocmp.Diff(birthRecordTSeen{RecordAbsent: true}, snap.result(t), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("the birth directory and the worker record when the replacement's launch began (-want +got):\n%s", diff)
	}
	if got := birthRecordTCount(snap.first(t), birthRecordTOnBirth); got != 1 {
		t.Errorf("the exited launch's hook calls when the replacement's launch began: %+v; want exactly one BirthRecorded", snap.first(t))
	}
	r.stop()
}

// birthRecordTHeldBirth catches a loss of the birth observed while BirthRecorded is still held after the worker's
// exit was collected, and requires the birth's removal by the replacement's Launching. It does not catch every
// retirement done outside the publication's serialization, and claims no order between the exit and that lock.
func birthRecordTHeldBirth(t *testing.T) {
	held := birthRecordTNewHold(t)
	var snap birthRecordTSnapshot
	r := birthRecordTStart(t, birthRecordTOptions{workers: 2, sample: true, birthRecorded: held.hook, launching: snap.second, holds: []*birthRecordTHold{held}})
	wk := r.worker(1)
	if pid := held.await(r, "the first BirthRecorded call"); pid != wk.id.PID {
		t.Fatalf("the first BirthRecorded call names pid %d; want the admitted worker %d", pid, wk.id.PID)
	}
	rec := r.workerRecord(wk, 0)
	name := birthRecordTName(wk.id.PID, rec.StartToken)
	r.births("while BirthRecorded is held", name)
	before, ok := r.read(birthRecordTDir + "/" + name)
	if !ok {
		t.Fatalf("the birth %s is absent while BirthRecorded is held", name)
	}
	r.exit(wk)
	if after, ok := r.read(birthRecordTDir + "/" + name); !ok || !bytes.Equal(after, before) {
		t.Errorf("the birth %s once the exit was collected, while BirthRecorded is held, is %q (present %v); want its bytes before the exit, %q", name, after, ok, before)
	}
	held.release()
	r.worker(2)
	if diff := gocmp.Diff(birthRecordTSeen{RecordAbsent: true}, snap.result(t), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("the birth directory and the worker record when the replacement's launch began (-want +got):\n%s", diff)
	}
	r.stop()
	if names, _ := r.listBirths(); slices.Contains(names, name) {
		t.Errorf("the exited worker's birth %s is still in the directory after the stop", name)
	}
}

// birthRecordTStopWon catches a supervisor that admits a publication after the stop has won.
func birthRecordTStopWon(t *testing.T) {
	admission, inhibited := birthRecordTNewHold(t), birthRecordTNewHold(t)
	r := birthRecordTStart(t, birthRecordTOptions{
		workers: 1, sample: true, publicationAdmission: admission.hook, stopInhibited: func() { inhibited.hook(0) },
		holds: []*birthRecordTHold{admission, inhibited},
	})
	wk := r.worker(1)
	if pid := admission.await(r, "the first PublicationAdmission call, the worker's provisional publication"); pid != wk.id.PID {
		t.Fatalf("the first PublicationAdmission call names pid %d; want the admitted worker %d", pid, wk.id.PID)
	}
	stopped := r.stopAsync()
	// The stop has recorded that it won and is held before it signals or disconnects anything: the worker is alive and
	// current and its exit unseen, so only the stop can refuse the publication.
	inhibited.await(r, "the StopInhibited call of the stop")
	admission.release()
	r.reportClosed(wk)
	notAdmission := func(e birthRecordTEvent) bool { return e.Hook != birthRecordTOnAdmission }
	if tr := r.trace(wk); len(tr) == 0 || slices.ContainsFunc(tr, notAdmission) {
		t.Errorf("the launch's hook calls once the publication held across the stop returned: %+v; want admissions only", tr)
	}
	inhibited.release()
	if !r.joinStop(stopped) {
		t.FailNow()
	}
	if tr := r.trace(wk); slices.ContainsFunc(tr, notAdmission) {
		t.Errorf("the launch's hook calls after the stop's join: %+v; want admissions only", tr)
	}
	r.absent(birthRecordTDir)
	r.absent(birthRecordTWorkerRecord)
	r.stopEnded(wk)
}

// birthRecordTStoreRefused catches a supervisor that hides the store's refusal, prints it more than once, prints a
// retirement warning for a birth it never kept, or repairs the directory.
func birthRecordTStoreRefused(t *testing.T) {
	var dir birthRecordTPlantedDir
	r := birthRecordTStart(t, birthRecordTOptions{workers: 1, sample: true, prepare: dir.plant})
	wk := r.worker(1)
	r.awaitEvent(wk, birthRecordTEvent{Hook: birthRecordTOnPublished})
	lines := r.lines()
	if len(lines) != 1 {
		t.Errorf("stderr once the worker is eligible: %q; want exactly one warning line", r.stderr.String())
	}
	if got := birthRecordTCount(r.trace(wk), birthRecordTOnBirth); got != 0 {
		t.Errorf("BirthRecorded calls with a refused directory: %d; want none", got)
	}
	dir.intact(r, "once the worker is eligible")
	r.stop()
	if after := r.lines(); !slices.Equal(lines, after) {
		t.Errorf("stderr after the stop: %q; want only the line printed before it, %q", after, lines)
	}
	dir.intact(r, "after the stop")
}

// birthRecordTMirrorFailed catches a supervisor that takes a provisional publication whose commitment was followed by
// an error for an uncommitted one, and so records no birth or does not keep it for its retirement.
func birthRecordTMirrorFailed(t *testing.T) {
	held := birthRecordTNewHold(t)
	r := birthRecordTStart(t, birthRecordTOptions{workers: 1, sample: true, prepare: birthRecordTBlock(birthRecordTWorkerMirror), birthRecorded: held.hook, holds: []*birthRecordTHold{held}})
	wk := r.worker(1)
	if pid := held.await(r, "the first BirthRecorded call"); pid != wk.id.PID {
		t.Fatalf("the first BirthRecorded call names pid %d; want the admitted worker %d", pid, wk.id.PID)
	}
	rec := r.workerRecord(wk, 0)
	name := birthRecordTName(wk.id.PID, rec.StartToken)
	r.births("while BirthRecorded is held", name)
	r.checkBirth(name, wk, rec, r.guardian())
	held.release()
	r.stop()
	r.births("after the stop")
}

// birthRecordTUncommitted catches a supervisor that records a birth for a provisional publication that committed
// nothing. It passes before the birth records exist: it is a control.
func birthRecordTUncommitted(t *testing.T) {
	r := birthRecordTStart(t, birthRecordTOptions{workers: 1, sample: true, prepare: birthRecordTBlock(birthRecordTWorkerRecord)})
	wk := r.worker(1)
	// The eligible attempt runs only after the provisional one returned; its write is the positive end of the latter.
	r.awaitEvent(wk, birthRecordTEvent{Hook: birthRecordTOnRecording, Port: wk.port()})
	r.absent(birthRecordTDir)
	r.stop()
	r.absent(birthRecordTDir)
	if got := birthRecordTCount(r.trace(wk), birthRecordTOnBirth); got != 0 {
		t.Errorf("BirthRecorded calls without a committed publication: %d; want none", got)
	}
}

// birthRecordTNoParent catches a supervisor that warns about evidence that makes no birth, or records a birth without
// its own identity. It passes before the birth records exist: it is a control. It is Run's state when its own sample
// failed, and on macOS until the supervisor samples itself there.
func birthRecordTNoParent(t *testing.T) {
	r := birthRecordTStart(t, birthRecordTOptions{workers: 1})
	wk := r.worker(1)
	r.awaitEvent(wk, birthRecordTEvent{Hook: birthRecordTOnPublished})
	r.absent(birthRecordTDir)
	if got := r.stderr.String(); got != "" {
		t.Errorf("stderr once the worker is eligible: %q; want nothing", got)
	}
	r.stop()
	r.absent(birthRecordTDir)
	if got := birthRecordTCount(r.trace(wk), birthRecordTOnBirth); got != 0 {
		t.Errorf("BirthRecorded calls without the supervisor's own sample: %d; want none", got)
	}
	if got := r.stderr.String(); got != "" {
		t.Errorf("stderr after the stop and the join: %q; want nothing", got)
	}
}

// birthRecordTOptions configures one row's supervisor: the number of worker launches it admits, whether the
// supervisor takes the sample of its own process as Run does, what the row plants in the state root before the
// supervisor exists, and the row's own hooks, each run after the harness has logged the call.
type birthRecordTOptions struct {
	workers              int
	sample               bool
	prepare              func(r *birthRecordTRow)
	launching            func(r *birthRecordTRow, n int)
	publicationAdmission func(pid int)
	recording            func(pid int)
	birthRecorded        func(pid int)
	exitObserved         func(pid int)
	stopInhibited        func()
	// holds are the row's holds; the stop releases them before it joins the supervisor's tasks.
	holds []*birthRecordTHold
}

// The hooks a launch's trace records, in the order they ran for that launch.
const (
	birthRecordTOnAdmission = "PublicationAdmission"
	birthRecordTOnRecording = "Recording"
	birthRecordTOnBirth     = "BirthRecorded"
	birthRecordTOnPublished = "Published"
)

// birthRecordTEvent is one hook call attributed to a launch: the hook, and the port of a Recording call.
type birthRecordTEvent struct {
	Hook string
	Port int
}

// birthRecordTEpoch is one launch and its window of hook calls. The window opens at the launch's Launching and is
// sealed at the next launch's Launching; a sealed launch is never a candidate for a later call, whatever its pid. Its
// worker is bound at its LaunchEnded; a call that arrives in the open window before then is buffered in early and
// validated against that worker. events is the launch's ordered trace; errs are the calls of its window that its
// worker did not make, which fail a row only when the row asserts on this launch.
type birthRecordTEpoch struct {
	n      int
	ended  bool
	w      *workerProc
	early  []birthRecordTCall
	events []birthRecordTEvent
	errs   []error
}

// birthRecordTCall is a hook call buffered in a window whose LaunchEnded has not run yet.
type birthRecordTCall struct {
	pid   int
	event birthRecordTEvent
}

// acceptLocked validates one call of e's window against e's worker: the call joins e's trace when that worker made
// it, and is one of e's errors otherwise. r.mu is held.
func (e *birthRecordTEpoch) acceptLocked(c birthRecordTCall) {
	if e.w == nil || e.w.pid != c.pid {
		e.errs = append(e.errs, fmt.Errorf("fixture error: a %s call for pid %d in the window of launch %d, which did not start that worker", c.event.Hook, c.pid, e.n))
		return
	}
	e.events = append(e.events, c.event)
}

// birthRecordTWorker is one admitted launch: its epoch, the supervisor's workerProc, the identity the row bound
// before ADMIT and the authenticated control connection of the launch.
type birthRecordTWorker struct {
	epoch *birthRecordTEpoch
	w     *workerProc
	id    gatewaytest.NativeWorkerID
	peer  *gatewaytest.NativePeer
}

func (wk *birthRecordTWorker) port() int { return int(wk.id.Port) }

// birthRecordTRow is one row's supervisor, its fixture trial and what the hooks observed.
type birthRecordTRow struct {
	t        *testing.T
	ctx      context.Context
	s        *shim
	trial    *gatewaytest.NativeTrial
	path     string
	image    procinfo.Image
	state    string
	root     *os.Root
	token    string
	stderr   *birthRecordTBuffer
	workers  int
	launches chan *birthRecordTEpoch
	admitted chan *birthRecordTWorker
	failed   chan struct{}
	failure  error
	failOnce sync.Once

	reportGate chan struct{}
	openReport func()
	stopOnce   sync.Once
	stopDone   chan struct{}

	mu         sync.Mutex
	changed    chan struct{}
	epochs     []*birthRecordTEpoch
	peers      []*gatewaytest.NativePeer
	admitDone  chan struct{}
	stopAdmits context.CancelFunc
	holds      []*birthRecordTHold
}

// birthRecordTStart builds the row's supervisor without Run, prepares its configured launch on the staged worker
// image, takes the supervisor's own sample when o.sample is set, and starts its first launch as one of its tasks. Its
// cleanups release every hold, stop the supervisor and join its tasks, end the admissions, close the control
// connections and the trial, in that order.
func birthRecordTStart(t *testing.T, o birthRecordTOptions) *birthRecordTRow {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stage, state := filepath.Join(home, "stage"), filepath.Join(home, "state")
	for _, dir := range []string{stage, state, filepath.Join(state, "logs")} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	trial, err := gatewaytest.PrepareNativeWorker(gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}), stage, 0, o.workers)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeWorker: %v", err)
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
	ctx, cancel := context.WithTimeout(t.Context(), birthRecordTRowBound)
	t.Cleanup(cancel)
	r := &birthRecordTRow{
		t: t, ctx: ctx, trial: trial, path: path, state: state, token: birthRecordTToken(t), stderr: new(birthRecordTBuffer),
		workers: o.workers, launches: make(chan *birthRecordTEpoch, o.workers+2), admitted: make(chan *birthRecordTWorker, o.workers),
		failed: make(chan struct{}), reportGate: make(chan struct{}), stopDone: make(chan struct{}),
		changed: make(chan struct{}, 1), admitDone: make(chan struct{}), holds: o.holds,
	}
	r.openReport = sync.OnceFunc(func() { close(r.reportGate) })
	r.image = birthRecordTImageOf(t, stage, path)
	if r.root, err = os.OpenRoot(state); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.root.Close() })
	if o.prepare != nil {
		o.prepare(r)
	}

	fixture := gatewaytest.NewEnv(home, nil, nil, map[string]string{"MODEL_GATEWAY_STATE_DIR": state})
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	s := &shim{
		state: state, version: birthRecordTVersion, stderr: r.stderr, pid: os.Getpid(), startedAt: isoNow(),
		files: lifecycle.Files{StateDir: state}, fatal: make(chan error, 1), stopRequests: make(chan struct{}, 1),
		env: newEnvironment(entries),
	}
	r.s = s
	s.lifetime = WithHooks(context.WithoutCancel(t.Context()), r.hooks(o))
	if s.startupGeneration, err = startupGenerationOf(s.env); err != nil {
		t.Fatal(err)
	}
	useConfiguredLaunch(t, s, path)

	admitCtx, stopAdmits := context.WithCancel(ctx)
	r.stopAdmits = stopAdmits
	go r.admit(admitCtx)
	t.Cleanup(r.endAdmissions)
	if o.sample {
		sampleCtx, cancelSample := context.WithTimeout(t.Context(), birthRecordTWait)
		err := s.publishSelf(sampleCtx, 0)
		cancelSample()
		t.Cleanup(s.retireGuardian)
		if err != nil {
			t.Fatalf("publishSelf: %v", err)
		}
	}
	// Registered last, so that it runs first: it releases every hold and the report timer's, stops the supervisor and
	// joins its tasks before the admissions end, the control connections close, the guardian record is retired and the
	// trial is closed.
	t.Cleanup(func() { r.halt() })
	s.tasks.Go(s.startWorker)
	return r
}

// hooks returns the hooks of the row's supervisor: each logs its call and then runs the row's own hook.
func (r *birthRecordTRow) hooks(o birthRecordTOptions) Hooks {
	return Hooks{
		// The launches of a row are serialized, the first task's and then one respawn at a time, so a launch that
		// begins finds every earlier one ended.
		Launching: func() {
			var n int
			r.note(func() {
				if k := len(r.epochs); k > 0 && !r.epochs[k-1].ended {
					r.fail(fmt.Errorf("fixture error: launch %d began before launch %d ended", k+1, k))
				}
				r.epochs = append(r.epochs, &birthRecordTEpoch{n: len(r.epochs) + 1})
				n = len(r.epochs)
			})
			if o.launching != nil {
				o.launching(r, n)
			}
		},
		LaunchEnded: func(started bool) {
			// The launch's worker is bound from the supervisor's own state, read under its mutex: the workerProc it
			// just made current, with the pid it started and the reservation it made for it.
			var w *workerProc
			if started {
				r.s.mu.Lock()
				w = r.s.current
				r.s.mu.Unlock()
			}
			var bound *birthRecordTEpoch
			r.note(func() {
				k := len(r.epochs)
				if k == 0 || r.epochs[k-1].ended {
					// A decision that began no launch: the supervisor was stopping before it started one.
					if started {
						r.fail(errors.New("fixture error: a worker was started by a launch that never began"))
					}
					return
				}
				e := r.epochs[k-1]
				e.ended = true
				switch {
				case started && w == nil:
					r.fail(fmt.Errorf("fixture error: launch %d started a worker that was no longer current when it ended", e.n))
				case started:
					e.w, bound = w, e
				}
				// The calls buffered in the window are validated at its own LaunchEnded; a launch that started no
				// worker turns each of them into one of its errors.
				for _, c := range e.early {
					e.acceptLocked(c)
				}
				e.early = nil
			})
			if bound == nil {
				return
			}
			select {
			case r.launches <- bound:
			default:
				r.fail(fmt.Errorf("fixture error: more worker launches than the row admits: launch %d, pid %d", bound.n, bound.w.pid))
			}
		},
		PublicationAdmission: func(pid int) {
			r.observe(pid, birthRecordTEvent{Hook: birthRecordTOnAdmission})
			if o.publicationAdmission != nil {
				o.publicationAdmission(pid)
			}
		},
		Recording: func(pid, port int) {
			r.observe(pid, birthRecordTEvent{Hook: birthRecordTOnRecording, Port: port})
			if o.recording != nil {
				o.recording(pid)
			}
		},
		BirthRecorded: func(pid int) {
			r.observe(pid, birthRecordTEvent{Hook: birthRecordTOnBirth})
			if o.birthRecorded != nil {
				o.birthRecorded(pid)
			}
		},
		Published: func(pid int) { r.observe(pid, birthRecordTEvent{Hook: birthRecordTOnPublished}) },
		ExitObserved: func(pid int) {
			if o.exitObserved != nil {
				o.exitObserved(pid)
			}
		},
		StopInhibited: func() {
			r.openReport()
			if o.stopInhibited != nil {
				o.stopInhibited()
			}
		},
		// The report timer decides nothing before the stop: a row whose worker never becomes eligible would otherwise
		// get the report timeout's failure line.
		ReportExpiring: func() { <-r.reportGate },
	}
}

// note records one observation and wakes a waiter.
func (r *birthRecordTRow) note(change func()) {
	r.mu.Lock()
	change()
	r.mu.Unlock()
	select {
	case r.changed <- struct{}{}:
	default:
	}
}

// observe attributes one hook call to the window that is open when it runs: the latest launch's, sealed at the next
// launch's Launching. Recording, BirthRecorded and Published run under the publication lock, and a supervisor ends a
// worker's publications under that lock before it launches a replacement, so a call is never matched by its pid
// against an earlier window: a replacement that reuses its predecessor's pid is attributed to its own window. An
// admission runs outside every lock, so a late one of an obsolete worker can run during the next launch; admissions
// are therefore traced only while one launch has begun, which is every window in which a row judges them.
func (r *birthRecordTRow) observe(pid int, ev birthRecordTEvent) {
	r.note(func() {
		begun := len(r.epochs)
		switch {
		case begun == 0:
			r.fail(fmt.Errorf("fixture error: a %s call for pid %d before any launch began", ev.Hook, pid))
			return
		case ev.Hook == birthRecordTOnAdmission && begun != 1:
			return
		}
		e, c := r.epochs[begun-1], birthRecordTCall{pid: pid, event: ev}
		if !e.ended {
			e.early = append(e.early, c)
			return
		}
		e.acceptLocked(c)
	})
}

// fail records the first failure of the admissions; the row's waits report it.
func (r *birthRecordTRow) fail(err error) {
	r.failOnce.Do(func() {
		r.failure = err
		close(r.failed)
	})
}

// admit admits each launch the LaunchEnded hook hands over, in launch order, with the ticket of that order: it binds
// the launch's pid, generation and reserved port before ADMIT and reads its READY event.
func (r *birthRecordTRow) admit(ctx context.Context) {
	defer close(r.admitDone)
	for i := range r.workers {
		var e *birthRecordTEpoch
		select {
		case e = <-r.launches:
		case <-ctx.Done():
			return
		}
		w := e.w
		id := gatewaytest.NativeWorkerID{Generation: w.generation, PID: w.pid, Port: w.res.Port()}
		if got := w.launch.Image().Path; got != r.path {
			r.fail(fmt.Errorf("worker launch %d (pid %d) runs %s; want the staged image %s", i+1, w.pid, got, r.path))
			return
		}
		peer, err := r.trial.AcceptLaunch(ctx, gatewaytest.NativeWorker, i)
		if err != nil {
			r.fail(fmt.Errorf("fixture error: accept worker launch %d (pid %d): %w", i+1, w.pid, err))
			return
		}
		r.mu.Lock()
		r.peers = append(r.peers, peer)
		r.mu.Unlock()
		// The launch is admitted only while its workerProc is still the supervisor's current worker, no stop was
		// claimed and its exit was not seen; the mutex is released before any protocol I/O.
		r.s.mu.Lock()
		current, stopped, exited := r.s.current == w, r.s.stopped, w.exitSeen
		r.s.mu.Unlock()
		if !current || stopped || exited {
			r.fail(fmt.Errorf("fixture error: worker launch %d (pid %d) before ADMIT: current %v, stop claimed %v, exit seen %v; want a current worker, no stop and no exit", i+1, w.pid, current, stopped, exited))
			return
		}
		if err := peer.AdmitWorker(ctx, id, gatewaytest.NativeExitAfterTERM, r.token); err != nil {
			r.fail(fmt.Errorf("fixture error: admit worker launch %d (pid %d): %w", i+1, w.pid, err))
			return
		}
		ev, err := peer.ReadWorkerEvent(ctx)
		if err != nil {
			r.fail(fmt.Errorf("fixture error: the READY event of worker launch %d (pid %d): %w", i+1, w.pid, err))
			return
		}
		if want := (gatewaytest.NativeWorkerEvent{Kind: gatewaytest.NativeWorkerReady, Generation: id.Generation, PID: id.PID, Sequence: 1}); ev != want {
			r.fail(fmt.Errorf("fixture error: worker launch %d sent %+v first; want %+v", i+1, ev, want))
			return
		}
		r.admitted <- &birthRecordTWorker{epoch: e, w: w, id: id, peer: peer}
	}
}

// endAdmissions ends the admissions, waits for them and closes every control connection.
func (r *birthRecordTRow) endAdmissions() {
	r.stopAdmits()
	select {
	case <-r.admitDone:
	case <-time.After(birthRecordTWait):
		select {
		case <-r.admitDone:
		default:
			r.t.Error("fixture error: the admissions did not end after their context ended")
		}
	}
	r.mu.Lock()
	peers := slices.Clone(r.peers)
	r.mu.Unlock()
	for _, p := range peers {
		_ = p.Close()
	}
}

// deadline returns how long a wait that starts now may take: birthRecordTWait, or less when the row's bound is nearer.
func (r *birthRecordTRow) deadline() <-chan time.Time {
	d := birthRecordTWait
	if until, ok := r.ctx.Deadline(); ok {
		d = min(d, time.Until(until))
	}
	return time.After(d)
}

// worker returns the n-th admitted launch.
func (r *birthRecordTRow) worker(n int) *birthRecordTWorker {
	r.t.Helper()
	select {
	case wk := <-r.admitted:
		return wk
	case <-r.failed:
		r.t.Fatal(r.failure)
	case <-r.deadline():
		select {
		case wk := <-r.admitted:
			return wk
		default:
		}
		r.t.Fatalf("worker launch %d was not admitted and ready within the row's wait; a missed window decides nothing", n)
	}
	return nil
}

// await waits until cond holds for the hooks' log, or fails the row.
func (r *birthRecordTRow) await(what string, cond func() bool) {
	r.t.Helper()
	timeout := r.deadline()
	for {
		r.mu.Lock()
		ok := cond()
		r.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-r.changed:
		case <-r.failed:
			r.t.Fatal(r.failure)
		case <-timeout:
			r.mu.Lock()
			ok := cond()
			r.mu.Unlock()
			if ok {
				return
			}
			r.t.Fatalf("%s did not happen within the row's wait; a missed window decides nothing", what)
		}
	}
}

// awaitEvent waits until wk's launch has traced ev.
func (r *birthRecordTRow) awaitEvent(wk *birthRecordTWorker, ev birthRecordTEvent) {
	r.t.Helper()
	r.await(fmt.Sprintf("the %s call of launch %d (pid %d, port %d)", ev.Hook, wk.epoch.n, wk.id.PID, ev.Port), func() bool {
		return len(wk.epoch.errs) > 0 || slices.Contains(wk.epoch.events, ev)
	})
	r.trace(wk)
}

// trace returns wk's launch's ordered hook calls. A recorded fixture failure of the row and an error of wk's window
// fail the row: the row asserts on this launch.
func (r *birthRecordTRow) trace(wk *birthRecordTWorker) []birthRecordTEvent {
	r.t.Helper()
	select {
	case <-r.failed:
		r.t.Fatal(r.failure)
	default:
	}
	r.mu.Lock()
	events, errs := slices.Clone(wk.epoch.events), slices.Clone(wk.epoch.errs)
	r.mu.Unlock()
	if len(errs) > 0 {
		r.t.Fatal(errors.Join(errs...))
	}
	return events
}

// birthRecordTCount returns how many calls of hook a trace holds.
func birthRecordTCount(events []birthRecordTEvent, hook string) int {
	n := 0
	for _, e := range events {
		if e.Hook == hook {
			n++
		}
	}
	return n
}

// exit commands wk to exit with birthRecordTExitStatus, reads the worker's acceptance, and waits until the
// supervisor's reap of it returned with that status, which is when the supervisor has set the worker's exitSeen.
func (r *birthRecordTRow) exit(wk *birthRecordTWorker) {
	r.t.Helper()
	if err := wk.peer.ExitWorker(r.ctx, wk.id.Generation, r.token, birthRecordTExitStatus); err != nil {
		r.t.Fatalf("fixture error: ExitWorker for pid %d: %v", wk.id.PID, err)
	}
	ev, err := wk.peer.ReadWorkerEvent(r.ctx)
	if err != nil {
		r.t.Fatalf("fixture error: the answer to the exit command of pid %d: %v", wk.id.PID, err)
	}
	if want := (gatewaytest.NativeWorkerEvent{Kind: gatewaytest.NativeWorkerExiting, Generation: wk.id.Generation, PID: wk.id.PID, Sequence: 2}); ev != want {
		r.t.Fatalf("fixture error: the worker %d answered the exit command with %+v; want %+v", wk.id.PID, ev, want)
	}
	select {
	case <-wk.w.waited:
	case <-r.deadline():
		select {
		case <-wk.w.waited:
		default:
			r.t.Fatalf("the supervisor did not reap the worker %d within the row's wait after it accepted its exit command", wk.id.PID)
		}
	}
	if st := wk.w.cmd.ProcessState; st == nil || st.Pid() != wk.id.PID || st.ExitCode() != birthRecordTExitStatus {
		r.t.Fatalf("the collected status of worker %d is %v; want its own exit with status %d", wk.id.PID, st, birthRecordTExitStatus)
	}
}

// stopEnded checks, after the join, that the stop ended wk: the supervisor collected its exit with status zero, which
// the worker gives when its liveness ends (the stop closes it first) or when it acknowledged a TERM, and never the
// status of the fixture's exit command.
func (r *birthRecordTRow) stopEnded(wk *birthRecordTWorker) {
	r.t.Helper()
	if st := wk.w.cmd.ProcessState; st == nil || st.Pid() != wk.id.PID || st.ExitCode() != 0 {
		r.t.Errorf("the collected status of worker %d is %v; want its exit with status zero after the stop", wk.id.PID, st)
	}
}

// reportClosed waits until the supervisor closed wk's report pipe: an fstat of the closed file fails with
// os.ErrClosed, and the call changes nothing on an open one.
func (r *birthRecordTRow) reportClosed(wk *birthRecordTWorker) {
	r.t.Helper()
	timeout := r.deadline()
	for {
		_, err := wk.w.report.Stat()
		if errors.Is(err, os.ErrClosed) {
			return
		}
		if err != nil {
			r.t.Fatalf("observe the report pipe of worker %d: %v", wk.id.PID, err)
		}
		select {
		case <-time.After(birthRecordTPoll):
		case <-timeout:
			_, err := wk.w.report.Stat()
			if errors.Is(err, os.ErrClosed) {
				return
			}
			if err != nil {
				r.t.Fatalf("observe the report pipe of worker %d at the end of the row's wait: %v", wk.id.PID, err)
			}
			r.t.Fatalf("the report pipe of worker %d stayed open within the row's wait: the released publication did not return", wk.id.PID)
		}
	}
}

// stopAsync starts the stop of the supervisor and the join of its tasks once, and returns the channel closed when both
// ended.
func (r *birthRecordTRow) stopAsync() <-chan struct{} {
	r.stopOnce.Do(func() {
		go func() {
			defer close(r.stopDone)
			r.s.stop("")
			r.s.wait()
		}()
	})
	return r.stopDone
}

// joinStop waits for the stop and the join that stopAsync started, and reports whether they ended in time.
func (r *birthRecordTRow) joinStop(done <-chan struct{}) bool {
	r.t.Helper()
	select {
	case <-done:
		return true
	case <-time.After(birthRecordTJoin):
		select {
		case <-done:
			return true
		default:
		}
		r.t.Errorf("the supervisor's stop and the join of its tasks did not end within %v", birthRecordTJoin)
		return false
	}
}

// halt releases every hold and the report timer, stops the supervisor and joins its tasks, and reports whether they
// ended in time. It is the row's cleanup.
func (r *birthRecordTRow) halt() bool {
	r.t.Helper()
	for _, h := range r.holds {
		h.release()
	}
	r.openReport()
	return r.joinStop(r.stopAsync())
}

// stop is halt for a row that goes on: a stop that did not end fails the row at once.
func (r *birthRecordTRow) stop() {
	r.t.Helper()
	if !r.halt() {
		r.t.FailNow()
	}
}

// lines returns stderr's warning lines, each trimmed of surrounding white space. A line that is empty or white space
// only, and output that does not end with a newline, fail the row as unexpected output.
func (r *birthRecordTRow) lines() []string {
	r.t.Helper()
	out := r.stderr.String()
	if out == "" {
		return nil
	}
	if !strings.HasSuffix(out, "\n") {
		r.t.Errorf("stderr %q does not end with a newline: unexpected output", out)
	}
	var lines []string
	for line := range strings.SplitSeq(strings.TrimSuffix(out, "\n"), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			r.t.Errorf("stderr %q has an empty or white-space-only line: unexpected output", out)
			continue
		}
		lines = append(lines, trimmed)
	}
	return lines
}

// births checks that the birth directory lists exactly want, without its lock file. With no want, a missing directory
// and an empty one both pass.
func (r *birthRecordTRow) births(when string, want ...string) {
	r.t.Helper()
	names, exists := r.listBirths()
	if len(want) > 0 && !exists {
		r.t.Errorf("%s: the birth directory is absent; want %q", when, want)
		return
	}
	if diff := gocmp.Diff(want, names, cmpopts.EquateEmpty()); diff != "" {
		r.t.Errorf("%s: birth directory entries (-want +got):\n%s", when, diff)
	}
}

// listBirths returns the birth directory's entries without its lock file, and whether the directory exists.
func (r *birthRecordTRow) listBirths() ([]string, bool) {
	r.t.Helper()
	names, exists := r.list(birthRecordTDir)
	return slices.DeleteFunc(names, func(n string) bool { return n == birthRecordTLock }), exists
}

// list returns the sorted names in the directory name of the state root and whether it exists; only "no such file"
// is absence.
func (r *birthRecordTRow) list(name string) ([]string, bool) {
	r.t.Helper()
	info, err := r.root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false
	}
	if err != nil {
		r.t.Fatalf("look up %s in the state root: %v", name, err)
	}
	if !info.IsDir() {
		r.t.Fatalf("%s in the state root is %v, not a directory", name, info.Mode())
	}
	d, err := r.root.OpenFile(name, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		r.t.Fatalf("open %s in the state root: %v", name, err)
	}
	defer func() { _ = d.Close() }()
	if opened, err := d.Stat(); err != nil || !os.SameFile(info, opened) {
		r.t.Fatalf("%s was replaced between its lookup and its open (%v)", name, err)
	}
	names, err := d.Readdirnames(-1)
	if err != nil {
		r.t.Fatalf("list %s: %v", name, err)
	}
	slices.Sort(names)
	return names, true
}

// read returns the bytes of the regular file name of the state root and whether it exists, reading at most
// birthRecordTLimit+1 bytes.
func (r *birthRecordTRow) read(name string) ([]byte, bool) {
	r.t.Helper()
	info, err := r.root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false
	}
	if err != nil {
		r.t.Fatalf("look up %s in the state root: %v", name, err)
	}
	if !info.Mode().IsRegular() {
		r.t.Fatalf("%s in the state root is %v, not a regular file", name, info.Mode())
	}
	f, err := r.root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false
	}
	if err != nil {
		r.t.Fatalf("open %s in the state root: %v", name, err)
	}
	defer func() { _ = f.Close() }()
	if opened, err := f.Stat(); err != nil || !os.SameFile(info, opened) {
		r.t.Fatalf("%s was replaced between its lookup and its open (%v)", name, err)
	}
	data, err := io.ReadAll(io.LimitReader(f, birthRecordTLimit+1))
	if err != nil {
		r.t.Fatalf("read %s: %v", name, err)
	}
	if len(data) > birthRecordTLimit {
		r.t.Fatalf("%s is longer than %d bytes", name, birthRecordTLimit)
	}
	return data, true
}

// absent checks that name does not exist in the state root.
func (r *birthRecordTRow) absent(name string) {
	r.t.Helper()
	if _, err := r.root.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
		r.t.Errorf("%s in the state root: %v; want it absent", name, err)
	}
}

// record decodes the pid record name of the state root, which must exist.
func (r *birthRecordTRow) record(name string) procinfo.Record {
	r.t.Helper()
	data, ok := r.read(name)
	if !ok {
		r.t.Fatalf("the pid record %s is absent", name)
	}
	var rec procinfo.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		r.t.Fatalf("decode the pid record %s: %v (%q)", name, err, data)
	}
	return rec
}

// workerRecord returns the worker pid record and checks that it is wk's, with port.
func (r *birthRecordTRow) workerRecord(wk *birthRecordTWorker, port int) procinfo.Record {
	r.t.Helper()
	rec := r.record(birthRecordTWorkerRecord)
	if rec.PID != wk.id.PID || rec.Generation != wk.id.Generation || int(rec.Port) != port || rec.StartToken == "" {
		r.t.Fatalf("the worker record is pid %d, generation %s, port %d, start token %q; want pid %d, generation %s, port %d and a start token",
			rec.PID, rec.Generation, rec.Port, rec.StartToken, wk.id.PID, wk.id.Generation, port)
	}
	return rec
}

// guardian returns the supervisor's own pid record, which publishSelf committed.
func (r *birthRecordTRow) guardian() procinfo.Record {
	r.t.Helper()
	rec := r.record(birthRecordTGuardianRecord)
	if rec.PID != os.Getpid() || rec.StartToken == "" {
		r.t.Fatalf("the guardian record is pid %d with start token %q; want this process %d and a start token", rec.PID, rec.StartToken, os.Getpid())
	}
	return rec
}

// checkBirth checks the birth name against the worker it must describe, the worker's pid record and the supervisor's
// own record, and returns its bytes. The identities come from outside the birth: the admitted launch, the staged image
// as the row found it, this process's own pid and arguments, and the start tokens of the two pid records. Only the
// start texts are compared within birthRecordTClockSlack.
func (r *birthRecordTRow) checkBirth(name string, wk *birthRecordTWorker, rec, guardian procinfo.Record) []byte {
	r.t.Helper()
	data, ok := r.read(birthRecordTDir + "/" + name)
	if !ok {
		r.t.Fatalf("the birth %s is absent", name)
	}
	var got workerproc.Birth
	if err := json.Unmarshal(data, &got, json.RejectUnknownMembers(true)); err != nil {
		r.t.Fatalf("decode the birth %s: %v (%q)", name, err, data)
	}
	want := workerproc.Birth{
		SchemaVersion: 1, PID: wk.id.PID, Argv: []string{r.path, "serve-worker"}, StartedAt: got.StartedAt,
		StartToken: rec.StartToken, StateRoot: r.state, Generation: wk.id.Generation, Version: birthRecordTVersion,
		Image: r.image,
		Parent: workerproc.BirthParent{
			PID: os.Getpid(), Argv: slices.Clone(os.Args), StartedAt: got.Parent.StartedAt, StartToken: guardian.StartToken,
		},
	}
	birthRecordTWithin(r.t, "the worker's start in "+name, got.StartedAt, rec.StartedAt)
	birthRecordTWithin(r.t, "the supervisor's start in "+name, got.Parent.StartedAt, guardian.StartedAt)
	if diff := gocmp.Diff(want, got); diff != "" {
		r.t.Errorf("the birth %s (-want +got):\n%s", name, diff)
	}
	if enc, err := json.Marshal(got); err != nil || !bytes.Equal(enc, data) {
		r.t.Errorf("the birth %s is %q; want exactly its compact encoding %q (%v)", name, data, enc, err)
	}
	return data
}

// birthRecordTWithin checks that two start texts parse and are at most birthRecordTClockSlack apart.
func birthRecordTWithin(t *testing.T, what, got, record string) {
	t.Helper()
	a, errA := time.Parse(time.ANSIC, got)
	b, errB := time.Parse(time.ANSIC, record)
	if errA != nil || errB != nil {
		t.Errorf("%s: start texts %q and %q (pid record) do not both parse (%v, %v)", what, got, record, errA, errB)
		return
	}
	if d := a.Sub(b).Abs(); d > birthRecordTClockSlack {
		t.Errorf("%s: start text %q is %v from the pid record's %q; want at most %v", what, got, d, record, birthRecordTClockSlack)
	}
}

// birthRecordTName is the record name the birth store gives a birth: the pid in decimal, a hyphen, the lowercase
// hexadecimal SHA-256 of the start token and ".json".
func birthRecordTName(pid int, token procinfo.StartToken) string {
	sum := sha256.Sum256([]byte(token))
	return strconv.Itoa(pid) + "-" + hex.EncodeToString(sum[:]) + ".json"
}

// birthRecordTImageOf describes the staged image as the row finds it through its held stage directory, without
// following a link.
func birthRecordTImageOf(t *testing.T, stage, path string) procinfo.Image {
	t.Helper()
	rel, err := filepath.Rel(stage, path)
	if err != nil || !filepath.IsLocal(rel) {
		t.Fatalf("fixture error: the staged image %s is not inside the stage directory %s (%v)", path, stage, err)
	}
	root, err := os.OpenRoot(stage)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	info, err := root.Lstat(rel)
	if err != nil {
		t.Fatalf("fixture error: look up the staged image: %v", err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		t.Fatalf("fixture error: the staged image is %v without a device and inode", info.Mode())
	}
	return procinfo.Image{Path: path, Device: uint64(st.Dev), Inode: st.Ino} //nolint:gosec,unconvert // Stat_t.Dev is signed on some platforms.
}

// birthRecordTToken returns a fresh run token of 64 lowercase hexadecimal digits, which the worker is admitted with
// and which its exit command must name.
func birthRecordTToken(t *testing.T) string {
	t.Helper()
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}

// birthRecordTHold holds the first call of a hook until it is released; every later call passes. Its release is
// registered as a cleanup when it is made, so that a row that ends early leaves nothing parked.
type birthRecordTHold struct {
	entered chan int
	gate    chan struct{}
	once    sync.Once
	release func()
}

func birthRecordTNewHold(t *testing.T) *birthRecordTHold {
	h := &birthRecordTHold{entered: make(chan int, 1), gate: make(chan struct{})}
	h.release = sync.OnceFunc(func() { close(h.gate) })
	t.Cleanup(h.release)
	return h
}

func (h *birthRecordTHold) hook(pid int) {
	first := false
	h.once.Do(func() { first = true })
	if !first {
		return
	}
	h.entered <- pid
	<-h.gate
}

// await waits for the held call and returns its pid.
func (h *birthRecordTHold) await(r *birthRecordTRow, what string) int {
	r.t.Helper()
	select {
	case pid := <-h.entered:
		return pid
	case <-r.failed:
		r.t.Fatal(r.failure)
	case <-r.deadline():
		select {
		case pid := <-h.entered:
			return pid
		default:
		}
		r.t.Fatalf("%s did not happen within the row's wait; a missed window decides nothing", what)
	}
	return 0
}

// birthRecordTSeen is what the row saw when the replacement's launch began: the birth directory's entries without the
// lock file, and whether the worker pid record was absent.
type birthRecordTSeen struct {
	Names        []string
	RecordAbsent bool
}

// birthRecordTSnapshot takes a birthRecordTSeen at the start of the second launch, on the launching goroutine.
type birthRecordTSnapshot struct {
	mu   sync.Mutex
	seen *birthRecordTSeen
	// trace and traceErrs are the first launch's sealed trace and the errors of its window when the second launch
	// began; the replacement's own calls are never part of them.
	trace     []birthRecordTEvent
	traceErrs []error
	err       error
	done      chan struct{}
	once      sync.Once
}

func (s *birthRecordTSnapshot) ready() chan struct{} {
	s.once.Do(func() { s.done = make(chan struct{}) })
	return s.done
}

// second is the Launching hook: it records the state at the second launch. It never fails the test itself, as it runs
// on a goroutine of the supervisor.
func (s *birthRecordTSnapshot) second(r *birthRecordTRow, n int) {
	if n != 2 {
		return
	}
	seen, err := s.take(r)
	r.mu.Lock()
	trace, traceErrs := slices.Clone(r.epochs[0].events), slices.Clone(r.epochs[0].errs)
	r.mu.Unlock()
	s.mu.Lock()
	s.seen, s.trace, s.traceErrs, s.err = seen, trace, traceErrs, err
	s.mu.Unlock()
	close(s.ready())
}

func (s *birthRecordTSnapshot) take(r *birthRecordTRow) (*birthRecordTSeen, error) {
	var seen birthRecordTSeen
	_, err := r.root.Lstat(birthRecordTWorkerRecord)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		seen.RecordAbsent = true
	case err != nil:
		return nil, fmt.Errorf("look up the worker record: %w", err)
	}
	d, err := r.root.OpenFile(birthRecordTDir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return &seen, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open the birth directory: %w", err)
	}
	defer func() { _ = d.Close() }()
	names, err := d.Readdirnames(-1)
	if err != nil {
		return nil, fmt.Errorf("list the birth directory: %w", err)
	}
	seen.Names = slices.DeleteFunc(names, func(n string) bool { return n == birthRecordTLock })
	slices.Sort(seen.Names)
	return &seen, nil
}

// result returns what second recorded; the replacement was admitted, so its launch began.
func (s *birthRecordTSnapshot) result(t *testing.T) birthRecordTSeen {
	t.Helper()
	select {
	case <-s.ready():
	default:
		t.Fatal("the replacement was admitted but its launch never ran the Launching hook")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		t.Fatalf("the state when the replacement's launch began: %v", s.err)
	}
	return *s.seen
}

// first returns the first launch's sealed trace when the second launch began, which result has awaited; an error of
// its window fails the row.
func (s *birthRecordTSnapshot) first(t *testing.T) []birthRecordTEvent {
	t.Helper()
	s.result(t)
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.traceErrs) > 0 {
		t.Fatal(errors.Join(s.traceErrs...))
	}
	return slices.Clone(s.trace)
}

// birthRecordTForeign is an entry the row planted in the birth directory: a regular file of its own under a record
// name no worker of the row can have. The row holds one descriptor of the birth directory, opened without following a
// link and verified, for the creation and for every later read.
type birthRecordTForeign struct {
	dir  *os.File
	name string
	data []byte
	info fs.FileInfo
}

// plantForeign opens and verifies the existing birth directory, and creates the foreign entry in it exclusively,
// without following a link.
func (r *birthRecordTRow) plantForeign() *birthRecordTForeign {
	r.t.Helper()
	dir, err := r.root.OpenFile(birthRecordTDir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		r.t.Fatalf("open the birth directory: %v", err)
	}
	r.t.Cleanup(func() { _ = dir.Close() })
	info, err := dir.Stat()
	if err != nil {
		r.t.Fatalf("stat the opened birth directory: %v", err)
	}
	if st, ok := info.Sys().(*syscall.Stat_t); !ok || !info.IsDir() || st.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0o077 != 0 { //nolint:gosec // An effective user ID is never negative.
		r.t.Fatalf("the opened birth directory is %v, owner %v; want a directory of this user that only this user can use", info.Mode(), info.Sys())
	}
	p := &birthRecordTForeign{dir: dir, name: birthRecordTName(1, "birth-record-foreign-token"), data: []byte("{\"foreign\":true}")}
	fd, err := unix.Openat(int(dir.Fd()), p.name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		r.t.Fatalf("create the foreign entry: %v", err)
	}
	f := os.NewFile(uintptr(fd), p.name)
	_, werr := f.Write(p.data)
	p.info, err = f.Stat()
	if err := errors.Join(werr, err, f.Close()); err != nil {
		r.t.Fatalf("write the foreign entry: %v", err)
	}
	return p
}

// intact checks, through the held birth directory, that the foreign entry is the regular file the row created, with
// its mode and bytes. Its identity and type are checked on the descriptor actually opened, before it is read, and the
// read takes at most one byte more than the row wrote.
func (p *birthRecordTForeign) intact(r *birthRecordTRow, when string) {
	r.t.Helper()
	// The held directory must still be the birth directory that is active now: the state root's current entry, looked
	// up without following a link, is the same file. A replaced directory is never followed.
	held, err := p.dir.Stat()
	if err != nil {
		r.t.Errorf("%s: stat the held birth directory: %v", when, err)
		return
	}
	if current, err := r.root.Lstat(birthRecordTDir); err != nil || !os.SameFile(held, current) {
		r.t.Errorf("%s: the birth directory in the state root is %v (%v); want the directory that holds the foreign entry: it was replaced", when, current, err)
		return
	}
	fd, err := unix.Openat(int(p.dir.Fd()), p.name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		r.t.Errorf("%s: open the foreign entry %s in the held birth directory: %v", when, p.name, err)
		return
	}
	f := os.NewFile(uintptr(fd), p.name)
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(p.info, info) || info.Mode() != p.info.Mode() {
		r.t.Errorf("%s: the foreign entry %s is %v (%v); want the regular file the row created, mode %v", when, p.name, info, err, p.info.Mode())
		return
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(len(p.data))+1))
	if err != nil || !bytes.Equal(data, p.data) {
		r.t.Errorf("%s: the foreign entry holds %q (%v); want %q", when, data, err, p.data)
	}
}

// birthRecordTPlantedDir is a birth directory the row made before the supervisor, with a mode the store refuses.
type birthRecordTPlantedDir struct {
	info fs.FileInfo
}

// plant makes the birth directory and gives it mode 0755 on its own descriptor.
func (d *birthRecordTPlantedDir) plant(r *birthRecordTRow) {
	r.t.Helper()
	if err := r.root.Mkdir(birthRecordTDir, 0o700); err != nil {
		r.t.Fatal(err)
	}
	f, err := r.root.OpenFile(birthRecordTDir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		r.t.Fatal(err)
	}
	err = f.Chmod(0o755)
	if err := errors.Join(err, f.Close()); err != nil {
		r.t.Fatalf("give the birth directory mode 0755: %v", err)
	}
	if d.info, err = r.root.Lstat(birthRecordTDir); err != nil {
		r.t.Fatal(err)
	}
}

// intact checks that the birth directory is the one the row made, still mode 0755 and genuinely empty.
func (d *birthRecordTPlantedDir) intact(r *birthRecordTRow, when string) {
	r.t.Helper()
	info, err := r.root.Lstat(birthRecordTDir)
	if err != nil || !os.SameFile(d.info, info) || info.Mode() != fs.ModeDir|0o755 {
		r.t.Errorf("%s: the birth directory is %v (%v); want the directory the row made, mode 0755", when, info, err)
		return
	}
	if names, _ := r.list(birthRecordTDir); len(names) != 0 {
		r.t.Errorf("%s: the refused birth directory holds %q; want it empty", when, names)
	}
}

// birthRecordTBlock returns a preparation that makes a directory at name in the state root, holding one file of the
// row's own, so that no record operation can replace or remove it.
func birthRecordTBlock(name string) func(r *birthRecordTRow) {
	return func(r *birthRecordTRow) {
		r.t.Helper()
		if err := r.root.Mkdir(name, 0o700); err != nil {
			r.t.Fatal(err)
		}
		f, err := r.root.OpenFile(name+"/occupied", os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
		if err != nil {
			r.t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			r.t.Fatal(err)
		}
	}
}

// birthRecordTBuffer is the supervisor's stderr, read by the row while the supervisor may write.
type birthRecordTBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *birthRecordTBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *birthRecordTBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
