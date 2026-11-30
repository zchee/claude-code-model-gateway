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

package serveshim

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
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

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// Process ownership in TestRestartDrainTransaction and TestRestartDrainTimeout. No code of these rows signals, probes,
// waits for or reaps a process by its number, and no row starts a process itself.
//   - The supervisor: serveshim.Run in this test process, started by restartDrainTStart with a context the row's
//     cleanup cancels. The cleanup first releases every hold of the row, including holds registered after it began,
//     then waits, bounded, for Run's return, which comes only after the supervisor's own stop ended and joined every
//     worker it started; a wait that times out is reported as an infrastructure failure, never as a reap. A launch
//     attempt beyond the row's need is parked in the Launching hook, before anything is reserved or spawned for it,
//     until the supervisor claims its stop. Before that, the exit of the last worker the row needs is held at the
//     ExitObserved hook, after its reap and before the supervisor acts on the exit, until that same claim, so that
//     no successor is registered and no report deadline is armed for one. On the landed stop path every way Run
//     concludes makes that claim before it returns; a supervisor that never claims its stop leaves the held exit and
//     any parked launch, and with them Run, alive until the test binary's own timeout, and no cleanup releases
//     either (see Launching). NeverEligible's hold of every report deadline is the only hold keeping a report
//     deadline from deciding that the cleanup's generic release ends: during an already failing row's cleanup that
//     deadline can win the shutdown before the cleanup's cancellation, which is then the claim that releases the
//     barrier and the exit hold.
//   - The launchers: two shell scripts the row creates, the configured worker executable and, where a row needs it,
//     the stable binary under the gateway home. Only the supervisor runs them. Each fails closed: with the sole
//     argument version it answers the version from the shell itself (echo and exit, builtins, so no descendant), with
//     the sole argument serve-worker it replaces itself by exec with the staged native image, and with anything else it
//     exits 64. The version answer is the route the restart-slot Run rows of this package use; it is not the shared
//     native fixture's version role, and no row admits a version peer.
//   - A version command: a launcher run by the supervisor's version reader with the argument version, which starts it,
//     bounds it by 5 s, cancels it on the stop and alone reaps it.
//   - A worker: the native fixture's worker role, staged by gatewaytest.PrepareNativeWorker with one worker ticket per
//     launch the row expects and no version ticket, reached by exec from a launcher, so the launcher's process is the
//     worker. Only the supervisor starts it, through its own spawn with exactly the argument serve-worker; only the
//     supervisor signals it, through the command's handle under its signal gate; only the supervisor's exit watcher
//     reaps it. The image arms a 20 s alarm at its entry and, once it runs as a worker, re-times it once to 60 s from
//     that entry, so it ends by itself when every other owner is gone. The row binds the workerProc the supervisor
//     made current, read under the supervisor's mutex at the launch's LaunchEnded, takes that mutex again immediately
//     before ADMIT to require that the worker is still current, no stop was claimed and its exit was not seen, and
//     releases it before any protocol I/O. After the accept the row first requires that the kernel names the accepted
//     peer by that pid, and the fixture again admits the peer only when the kernel names it by that pid. The
//     row ends a worker only through the fixture's authenticated exit command, which names the worker's generation and
//     the run token; every other end comes from the supervisor under test or from the worker's own alarm. A worker
//     writes only to the descriptors it inherits and to its control connection; it starts no process.
//   - The macOS identity helper: each identity sample the supervisor takes on macOS runs lsof, which procinfo starts,
//     signals through its process group and alone reaps; it inherits no worker descriptor.
//   - The test process's venue guard runs once in the package's TestMain, before any row; no row starts this test
//     binary.
//
// Files: the row creates its home, its stage directory, its state directory with its logs directory, the launchers'
// directories, each with mode 0700, and the control token file and the launchers inside them, each exclusively and
// through a directory it holds, which it closes on every path. It replaces the control token file, through the state
// directory it holds, by a file it created there exclusively under its own name. Each journal append the supervisor
// hands over is made by the row the way the product makes it: the logs directory is opened by its path for that one
// append and closed after it. The fixture writes only its stage directory and its socket directory, and removes only
// what it created. The supervisor writes the state root.
//
// Coverage limits of the instruments. The hook's installer replaces the supervisor's registry initializer rather than
// calling the product's: it builds the registry itself from a listener function and the dial observer, so any side
// effect of the product's initializer is not exercised here. A connection the observer hands over hides the
// TCP-specific methods of the real one, and records both the entry into its close and the completion of the real
// close. A dial that does not go through the registry is not seen at all, and requests are counted only once Run has
// returned: a connection the supervisor opens elsewhere, or a request it writes after Run returned, is not counted.

const (
	// restartDrainTWait bounds the wait for one event of the supervisor or the fixture. It decides nothing: a row fails
	// on the event it did not see.
	restartDrainTWait = 15 * time.Second
	// restartDrainTRunBound bounds Run's return once its context ended: the stop's waits for a worker that ignores the
	// end of its liveness and a margin.
	restartDrainTRunBound = 30 * time.Second
	// restartDrainTMargin is the scheduling margin added to every upper bound a row asserts on the supervisor's timers.
	restartDrainTMargin = 2 * time.Second
	// restartDrainTKill is how long the restart's escalation waits after its SIGTERM before it sends SIGKILL.
	restartDrainTKill = 3 * time.Second
	// restartDrainTAcquire bounds the restart's acquisition of a lease.
	restartDrainTAcquire = 5 * time.Second
	// restartDrainTAcquireSlack is how much less than the acquisition's bound may remain when the dial begins: the
	// scheduling between the bound's start and the dial.
	restartDrainTAcquireSlack = 500 * time.Millisecond
	// restartDrainTStopCancel is how soon after the row's stop a held acquisition must have ended by cancellation.
	restartDrainTStopCancel = 2 * time.Second
	// restartDrainTRenewGap is how long after the observed arming of a deadline a row accepts the second restart; it
	// is larger than the margin, so a deadline that the second restart renewed would fire after the row's upper bound.
	restartDrainTRenewGap = 3 * time.Second
	// restartDrainTClockSlack is how far a deadline the supervisor computed may lie beyond the instant the row saw it
	// set, for a supervisor whose deadline carries the wall clock only.
	restartDrainTClockSlack = 100 * time.Millisecond
	// restartDrainTBudgetSlack is how much less than the request budget the deadline may lie after the call that set
	// it: the scheduling between the supervisor's clock read and the call. It is well under the second the budget adds
	// to the timeout, so a deadline of the timeout alone fails the row.
	restartDrainTBudgetSlack = 500 * time.Millisecond
	// restartDrainTPoll is the pause between two looks at a state that has no event of its own.
	restartDrainTPoll = 5 * time.Millisecond
	// restartDrainTCaptureLimit bounds what a row keeps of the bytes written on one connection; one more byte marks
	// the capture as cut.
	restartDrainTCaptureLimit = 64 << 10
	// restartDrainTVersion is the version the launchers answer and the supervisor runs as.
	restartDrainTVersion = "1.2.4"
	// restartDrainTJournal is the journal's name in the logs directory of the state root.
	restartDrainTJournal = "lifecycle.jsonl"
	// restartDrainTTokenName is the control token file in the state root, and restartDrainTTokenStage the row's own
	// name for the file that replaces it.
	restartDrainTTokenName  = "control-token"
	restartDrainTTokenStage = "control-token.restart-drain-row"
	// restartDrainTTokenHeader is the control token's request header.
	restartDrainTTokenHeader = "X-Model-Gateway-Control-Token"
	// restartDrainTPublicBody is the entity of every public drain a row sends.
	restartDrainTPublicBody = "{}"
	// restartDrainTRequested and restartDrainTStopRequested are the journal events of an accepted restart and of a
	// restart's stop of its worker.
	restartDrainTRequested     = "restart-worker-requested"
	restartDrainTStopRequested = "restart-worker-stop-requested"
	// restartDrainTTimeoutText is the fixed beginning of the timeout diagnostic, by which the row recognizes a timeout
	// line at a line boundary of the assembled stderr stream, and restartDrainTTimeoutLine the whole line for a
	// 1500.5 ms timeout.
	restartDrainTTimeoutText = "model-gateway: shim drain timed out"
	restartDrainTTimeoutLine = "model-gateway: shim drain timed out after 2s; force-stopping it.\n"
	// restartDrainTExitStatus is the status the fixture's exit command gives a worker.
	restartDrainTExitStatus = 3
)

// The ways a held point ended, each recorded where it happened.
const (
	restartDrainTByRelease  = "release"
	restartDrainTByContext  = "context"
	restartDrainTByClose    = "close"
	restartDrainTByDeadline = "deadline"
	restartDrainTByCleanup  = "cleanup"
)

// TestRestartDrainTransaction decides what the supervisor does for the drain action an accepted restart claimed for
// its current worker: the one drain request it sends, on a lease of that worker's generation, with the entity and the
// token of the run; how it reclassifies around the acquisition of that lease; the one deadline it arms after the
// exchange or its skip, judged by the worker's own receipt of SIGTERM; and that a later restart changes only the launch
// choice. Every row calls the supervisor's restart entry directly on a supervisor Run built, with real fixture workers;
// the restart route stays disabled. No row constructs a competition between two owners of a worker's end.
func TestRestartDrainTransaction(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: the eligible worker receives one drain request with the raw timeout and the run's token":               {restartDrainTOnePost},
		"success: a dial pinned before a public drain retired the worker sends no request and keeps the deadline":        {restartDrainTRetiredDuringDial},
		"error: a worker that never became eligible is disconnected at once and is never published eligible later":       {restartDrainTNeverEligible},
		"error: an acquisition that ends by its bound sends no request and leaves the worker until the deadline":         {restartDrainTFailedAcquisition},
		"success: a second restart while the first is dialing changes only the choice":                                   {restartDrainTSecondDuringDial},
		"success: a second restart while the drain request's answer is held changes only the choice":                     {restartDrainTSecondDuringRead},
		"success: a second restart after the deadline was armed neither renews it nor sends another request":             {restartDrainTSecondAfterArming},
		"error: the stop cancels an acquisition under way and no request follows":                                        {restartDrainTStopDuringDial},
		"error: a drain timeout whose request budget is invalid sends no request and the deadline still ends the worker": {restartDrainTInvalidBudget},
		"success: a worker a public drain already retired gets no dial and no request, only the deadline":                {restartDrainTAlreadyDraining},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// TestRestartDrainTimeout decides the expiry of a restart's deadline: the worker observes SIGTERM and its SIGKILL is
// collected within the escalation's window while a blocked diagnostic is still pending, the diagnostic and its record
// follow; an exit before the expiry gets no diagnostic; and a stop claimed after the SIGTERM leaves the worker's SIGKILL
// inside the restart's original escalation window.
func TestRestartDrainTimeout(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: a worker that ignores the drain observes SIGTERM and is killed while the diagnostic is held": {restartDrainTKilledWhileHeld},
		"error: a worker that exits before the expiry gets no diagnostic and no record":                        {restartDrainTExitFirst},
		"success: a stop claimed after the SIGTERM leaves the SIGKILL inside the restart's escalation window":  {restartDrainTStopJoins},
	}
	for name, tc := range tests {
		t.Run(name, tc.run)
	}
}

// restartDrainTOnePost catches a supervisor that sends no drain request, sends it to another address than the
// worker's generation, rereads the control token file instead of using the token the run loaded, sends the truncated
// timeout or another entity, frames the entity otherwise than with its exact length, keeps the connection open until
// the stop, sends more than one request or any other request, dials twice, or bounds the exchange by anything but one
// absolute deadline of the request budget set before the request is written. The entity is compared as the exact
// bytes the source serializes for this timeout, not as equal JSON. The close of the lease is witnessed by the
// completion of the real close of the connection the request travelled on, before the row asks Run to stop; neither
// the answer's status nor a full read of it is required. Every request is counted once Run has returned.
func restartDrainTOnePost(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "20000.5", workers: 1, mode: gatewaytest.NativeExitAfterTERM})
	wk := r.worker(1)
	r.awaitEligible(wk)
	// The token file changes after the run loaded its token; a supervisor that reads the file again sends the new one.
	r.replaceToken(restartDrainTToken(t))
	r.restart("{}")
	r.awaitEvent(wk, gatewaytest.NativeWorkerRetired, restartDrainTWait, "the worker's retirement after it accepted the drain request")
	recs := r.records(restartDrainTRequested)
	wantRecs := []restartDrainTRecord{{Event: restartDrainTRequested, Component: "supervisor", PID: os.Getpid(), Outcome: "drain", Child: &restartDrainTChild{Component: "worker", PID: wk.id.PID}}}
	if !gocmp.Equal(wantRecs, recs) {
		t.Errorf("observed: %d request records journaled, equal to the one drain record of the worker: false", len(recs))
	}
	d := r.dialN(1, "the restart's acquisition")
	r.connClosed(d, "the connection the drain request travelled on")
	r.stop()

	tally := r.tally()
	if tally.Dials != 1 || tally.Malformed != 0 || len(tally.Requests) != 1 || tally.Requests[0].Dial != 1 {
		t.Fatalf("observed at Run's return: %d dials, %d connections with bytes that are not whole requests, %d parsed requests; want one dial carrying one request", tally.Dials, tally.Malformed, len(tally.Requests))
	}
	authority := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(wk.id.Port)))
	if d.addr != authority {
		t.Error("observed: the restart dialled another address than the worker's generation")
	}
	body := `{"timeout":20000.5}`
	want := restartDrainTRequest{
		Method: "POST", Target: "/drain", Proto: "HTTP/1.1", Host: authority, ContentType: []string{"application/json"},
		Tokens: []string{r.token}, Close: true, ContentLength: int64(len(body)), Body: body,
	}
	if labels := restartDrainTMismatches(want, tally.Requests[0].Request); len(labels) != 0 {
		t.Errorf("observed: the drain request differs from the one the run must send in: %s", strings.Join(labels, ", "))
	}
	// One absolute deadline of the request budget, 21000 ms for this timeout, set before the first byte is written and
	// never moved.
	const budget = 21000 * time.Millisecond
	r.mu.Lock()
	calls, firstWrite := slices.Clone(d.conn.deadlines), d.conn.firstWrite
	r.mu.Unlock()
	var set []restartDrainTDeadline
	for _, c := range calls {
		if !c.Value.IsZero() {
			set = append(set, c)
		}
	}
	switch {
	case len(set) != 1 || set[0].Kind != "both":
		t.Errorf("observed: %d deadline calls on the drain request's connection, %d of them with a time; want exactly one SetDeadline with a time", len(calls), len(set))
	case firstWrite.IsZero() || !set[0].At.Before(firstWrite):
		t.Error("observed: the deadline was not set before the request's first write")
	case set[0].Value.Sub(set[0].At) > budget+restartDrainTClockSlack || set[0].Value.Sub(set[0].At) < budget-restartDrainTBudgetSlack:
		t.Errorf("observed: the deadline lay %v after the call that set it; want the request budget %v", set[0].Value.Sub(set[0].At), budget)
	}
}

// restartDrainTRetiredDuringDial catches a supervisor that sends its drain request on a lease a public drain's
// retirement overtook, that does not reclassify after the acquisition, or that arms no deadline for that case or arms
// it before the acquisition returned. The acquisition is held in the dial after its generation was pinned; the public
// drain claims the worker while the dial is still held; only then is that same dial released, inside its live
// context. A dial whose context carries the public listener's local address is the public drain's, every other dial
// the restart's: at Run's return the held dial must be the only restart dial, and the one request must travel on a
// public dial. Further public dials, a relay's retries, are allowed.
func restartDrainTRetiredDuringDial(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "1500", workers: 1, mode: gatewaytest.NativeExitAfterTERM, holdDial: true})
	wk := r.worker(1)
	r.awaitEligible(wk)
	r.restart("{}")
	a := r.action(wk)
	held := r.dialN(1, "the restart's acquisition, held in its dial")
	answer := r.publicDrain()
	r.mu.Lock()
	sent := r.publicSent
	r.mu.Unlock()
	if !held.entered.Before(sent) {
		t.Fatal("inconclusive: that the held dial began before the public drain was sent was not established")
	}
	if !r.await(restartDrainTWait, func() bool { return len(r.claims) > 0 }) {
		t.Fatal("inconclusive: the public drain's claim was not established")
	}
	// The public-drain flag is read only for this real public drain.
	if !r.poll(restartDrainTWait, func() bool { return wk.w.publicDrain }) {
		t.Fatal("inconclusive: the public drain's claim of the worker was not established")
	}
	if cause := r.holdCause(held); cause != "" {
		t.Fatalf("inconclusive: that the dial was still held when the public drain claimed the worker was not established (it ended by %s)", cause)
	}
	// Read under the supervisor's lock while the dial is still held.
	var early bool
	r.poll(0, func() bool { early = a.deadline != nil; return true })
	if early {
		t.Error("observed: the restart's deadline was armed while its acquisition was still held in its dial")
	}
	returned := r.freeDial(held, "the restart's held dial")
	upper := r.armed(a)
	r.connClosed(held, "the restart's lease once its dial completed after the public drain's claim")
	r.publicAnswered(answer)
	r.awaitEvent(wk, gatewaytest.NativeWorkerRetired, restartDrainTWait, "the worker's retirement by the public drain")
	r.awaitTERM(wk, returned, upper, 1500*time.Millisecond, "the dial's return")
	r.stop()
	tally := r.tally()
	r.mu.Lock()
	written := len(held.conn.written)
	r.mu.Unlock()
	if written != 0 {
		t.Errorf("observed: %d bytes on the restart's lease; want none", written)
	}
	if tally.Restart != 1 || r.publicDial(1) || tally.Malformed != 0 || len(tally.Requests) != 1 || !tally.Requests[0].Public {
		t.Errorf("observed at Run's return: %d restart dials (the held one among them: %v), %d connections with bytes that are not whole requests, %d parsed requests (the first on a public dial: %v); want the held restart dial alone and only the public drain's request, on a dial of the public listener", tally.Restart, !r.publicDial(1), tally.Malformed, len(tally.Requests), len(tally.Requests) > 0 && tally.Requests[0].Public)
	}
}

// restartDrainTNeverEligible catches a supervisor that treats a worker that never became eligible like an eligible
// one (it dials, waits for the deadline, or journals nothing), that leaves its liveness open beyond the margin, or that
// still lets a publication admitted later write the worker's eligible record. The worker's eligible publication is
// held at its admission across the restart, and its exit observation is held, so that only the publication's own
// refusal can keep it out. The report deadline is held too, so that it cannot end the worker first. While the exit
// hold is active the row requires only the liveness closed at once and the later publication refused; the
// drain-unavailable record is required only once the reap was proved, since a correct supervisor may journal it after
// a disconnect that waits for the worker returned, and before the stop, while the worker's exit cleanup is still held.
// That record is the restart's own record about the worker and precedes the worker's exit record: it follows this
// supervisor's journal-order rule for a restart's outcome, which extends the source's order for the drain timeout to
// this outcome, so it never waits for the exit cleanup; a supervisor that journals it only after the exit cleanup
// fails this row by design. That no Acquire call is made at all is decided by reading.
func restartDrainTNeverEligible(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "20000", workers: 1, mode: gatewaytest.NativeExitAfterTERM, holdEligible: true, holdExit: true, holdReport: true})
	wk := r.worker(1)
	r.enteredHold(r.eligibleHold, "the worker's eligible publication, held at its admission")
	called := time.Now()
	r.restart("{}")
	var closedAt time.Time
	if !r.await(restartDrainTWait, func() bool { closedAt = r.liveness[wk.id.PID]; return !closedAt.IsZero() }) {
		t.Fatal("observed: the restart did not close the liveness of a worker that never became eligible")
	}
	if took := closedAt.Sub(called); took > restartDrainTMargin {
		t.Errorf("observed: the liveness closed %v after the restart was called; want it closed at once, within %v", took, restartDrainTMargin)
	}
	r.eligibleHold.free()
	r.reportClosed(wk)
	r.mu.Lock()
	recordings, published := slices.Clone(r.recordings[wk.id.PID]), r.published[wk.id.PID]
	r.mu.Unlock()
	if !slices.Equal([]int{0}, recordings) {
		t.Errorf("observed: %d pid record writes of the worker, only the provisional one: false", len(recordings))
	}
	if published != 0 {
		t.Errorf("observed: the worker's eligible record was written %d times after the restart disconnected it; want none", published)
	}
	var eligible bool
	r.poll(0, func() bool { eligible = r.s.eligible == wk.w; return true })
	if eligible {
		t.Error("observed: the worker the restart disconnected became eligible")
	}
	r.exitHold.free()
	r.awaitReaped(wk, restartDrainTWait)
	if code, sig := restartDrainTStatus(wk.w); code != 0 || sig != 0 {
		t.Errorf("observed: the worker ended with status %d, signal %v; want its own exit with status zero at the end of its liveness", code, sig)
	}
	// A record already present at the reap is valid too; exactly one is required before the row stops Run, while the
	// worker's exit cleanup is still held: the restart's own record about the worker precedes the worker's exit record
	// under this supervisor's journal-order rule for a restart's outcome, which extends the source's order for the
	// drain timeout to this outcome, so a supervisor that journals it only after the exit cleanup fails here by design.
	if !r.await(restartDrainTWait, func() bool { return len(r.recordsLocked(restartDrainTStopRequested)) > 0 }) {
		t.Fatalf("observed: no %s record was journaled by %v after the worker's reap", restartDrainTStopRequested, restartDrainTWait)
	}
	want := []restartDrainTRecord{{Event: restartDrainTStopRequested, Component: "supervisor", PID: os.Getpid(), Signal: "liveness", Outcome: "drain-unavailable", Child: &restartDrainTChild{Component: "worker", PID: wk.id.PID}}}
	if got := r.records(restartDrainTStopRequested); !gocmp.Equal(want, got) {
		t.Errorf("observed: %d stop records journaled, equal to the one drain-unavailable record of the worker: false", len(got))
	}
	r.stop()
	if tally := r.tally(); tally.Dials != 0 || len(tally.Requests) != 0 {
		t.Errorf("observed: the supervisor dialled %d times and sent %d requests for a worker that never became eligible; want none", tally.Dials, len(tally.Requests))
	}
}

// restartDrainTFailedAcquisition catches a supervisor whose acquisition has no bound or a bound other than 5 s, that
// dials again after the acquisition failed, that sends anything, or that closes the worker's liveness or signals it
// before the earliest instant its deadline can expire. The dial is held until its own context ends; the row requires
// that it ended by its deadline, not by a cancellation. That the worker keeps serving the requests it had accepted is
// decided by reading.
func restartDrainTFailedAcquisition(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "1500", workers: 1, mode: gatewaytest.NativeExitAfterTERM, holdDial: true})
	wk := r.worker(1)
	r.awaitEligible(wk)
	r.restart("{}")
	a := r.action(wk)
	held := r.dialN(1, "the restart's acquisition, held in its dial")
	if cause := r.awaitHoldEnd(held); cause != restartDrainTByContext {
		t.Fatalf("inconclusive: the held dial's end by its own context was not established (it ended by %s)", cause)
	}
	r.mu.Lock()
	entered, bound, hasBound, ctxErr, returned := held.entered, held.ctxDeadline, held.hasDeadline, held.ctxErr, held.returned
	r.mu.Unlock()
	if !errors.Is(ctxErr, context.DeadlineExceeded) {
		t.Fatal("observed: the held acquisition's context ended by a cancellation; want its own deadline")
	}
	if left := bound.Sub(entered); !hasBound || left > restartDrainTAcquire || left < restartDrainTAcquire-restartDrainTAcquireSlack {
		t.Errorf("observed: the acquisition's deadline lay %v after its dial began (deadline set: %v); want its 5 s bound", left, hasBound)
	}
	upper := r.armed(a)
	// The deadline is armed after the acquisition returned, so it cannot expire before this instant.
	earliest := returned.Add(1500 * time.Millisecond)
	r.awaitTERM(wk, returned, upper, 1500*time.Millisecond, "the failed dial's return")
	r.mu.Lock()
	closedAt := r.liveness[wk.id.PID]
	r.mu.Unlock()
	if !closedAt.IsZero() && closedAt.Before(earliest) {
		t.Errorf("observed: the worker's liveness closed %v before the earliest expiry of the deadline; want the worker left until the deadline", earliest.Sub(closedAt))
	}
	r.stop()
	if tally := r.tally(); tally.Dials != 1 || tally.Malformed != 0 || len(tally.Requests) != 0 {
		t.Errorf("observed at Run's return: %d dials, %d connections with bytes that are not whole requests, %d parsed requests; want the one failed dial and nothing sent", tally.Dials, tally.Malformed, len(tally.Requests))
	}
}

// restartDrainTSecond accepts a first restart, sets up the point the row holds with hold, accepts a second restart
// that names the stable binary, and then lets hold's continuation release that point. The continuation gets the
// instants just before the second restart was called and just after it returned, and returns the instant before which
// the first restart's deadline cannot have been armed, and an instant at which the row had already seen it armed. It
// checks that the second acceptance left the drain action alone, that the worker's SIGTERM lies inside the original
// deadline's window, that the one dial carried exactly one request, the restart's drain request, by Run's return, that
// both requests were journaled, and that the replacement runs the stable binary.
func restartDrainTSecond(t *testing.T, r *restartDrainTRun, wk *restartDrainTWorker, hold func(a *restartAction) func(called, returned time.Time) (lower, upper time.Time)) {
	t.Helper()
	r.restart("{}")
	a := r.action(wk)
	resume := hold(a)
	called := time.Now()
	r.restart(restartDrainTBody(t, r.stable))
	returned := time.Now()
	var kept bool
	r.poll(0, func() bool { kept = wk.w.restart == a; return true })
	if !kept {
		t.Error("observed: the second restart replaced the drain action the first one claimed")
	}
	lower, upper := resume(called, returned)
	r.awaitTERM(wk, lower, upper, r.o.deadline, "the first restart's exchange")
	next := r.worker(2)
	if next.path != r.stable {
		t.Error("observed: the replacement does not run the stable binary, the newest choice")
	}
	request := restartDrainTRecord{Event: restartDrainTRequested, Component: "supervisor", PID: os.Getpid(), Outcome: "drain", Child: &restartDrainTChild{Component: "worker", PID: wk.id.PID}}
	if got := r.records(restartDrainTRequested); !gocmp.Equal([]restartDrainTRecord{request, request}, got) {
		t.Errorf("observed: %d request records journaled, equal to the two drain records of the worker: false", len(got))
	}
	r.stop()
	tally := r.tally()
	if tally.Dials != 1 || tally.Malformed != 0 || len(tally.Requests) != 1 || tally.Requests[0].Dial != 1 ||
		tally.Requests[0].Request.Method != http.MethodPost || tally.Requests[0].Request.Target != "/drain" {
		t.Errorf("observed at Run's return: %d dials, %d connections with bytes that are not whole requests, %d parsed requests; want one dial carrying one drain request", tally.Dials, tally.Malformed, len(tally.Requests))
	}
}

// restartDrainTSecondDuringDial catches a supervisor whose second restart claims another drain action, starts a second
// acquisition or request, arms the deadline while the first acquisition is still held in its dial, or launches the
// first choice. The first restart's dial is held until the second restart was accepted, and is then released inside
// its live context; a dial that ended otherwise fails the row as inconclusive.
func restartDrainTSecondDuringDial(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "1500", deadline: 1500 * time.Millisecond, workers: 2, mode: gatewaytest.NativeExitAfterTERM, holdDial: true, stable: true})
	wk := r.worker(1)
	r.awaitEligible(wk)
	restartDrainTSecond(t, r, wk, func(a *restartAction) func(time.Time, time.Time) (time.Time, time.Time) {
		held := r.dialN(1, "the first restart's acquisition, held in its dial")
		return func(time.Time, time.Time) (time.Time, time.Time) {
			if cause := r.holdCause(held); cause != "" {
				t.Fatalf("inconclusive: that the dial was still held when the second restart was accepted was not established (it ended by %s)", cause)
			}
			var early bool
			r.poll(0, func() bool { early = a.deadline != nil; return true })
			if early {
				t.Error("observed: the deadline was armed while the acquisition was still held in its dial")
			}
			returned := r.freeDial(held, "the first restart's held dial")
			return returned, r.armed(a)
		}
	})
}

// restartDrainTSecondDuringRead catches the same faults as restartDrainTSecondDuringDial with the second restart
// accepted while the first restart's request was written and the first read of its answer is held, so that no byte of
// the answer was read. Its 6000 ms timeout gives a 7000 ms request budget, so that the held read can outlast the second
// restart's version answer; a read not released strictly before its deadline and before any close fails the row as
// inconclusive.
func restartDrainTSecondDuringRead(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "6000", deadline: 6 * time.Second, workers: 2, mode: gatewaytest.NativeExitAfterTERM, holdRead: true, stable: true})
	wk := r.worker(1)
	r.awaitEligible(wk)
	restartDrainTSecond(t, r, wk, func(a *restartAction) func(time.Time, time.Time) (time.Time, time.Time) {
		d := r.dialN(1, "the first restart's acquisition")
		if !r.await(restartDrainTWait, func() bool { return d.conn != nil && !d.conn.readEntered.IsZero() }) {
			t.Fatal("inconclusive: the held first read of the drain request's answer was not established")
		}
		r.mu.Lock()
		observed := !d.conn.readDeadline.IsZero()
		r.mu.Unlock()
		if !observed {
			t.Fatal("inconclusive: the read deadline was not observed")
		}
		return func(time.Time, time.Time) (time.Time, time.Time) {
			r.mu.Lock()
			cause := d.conn.readCause
			r.mu.Unlock()
			if cause != "" {
				t.Fatalf("inconclusive: that the read was still held when the second restart was accepted was not established (it ended by %s)", cause)
			}
			var early bool
			r.poll(0, func() bool { early = a.deadline != nil; return true })
			if early {
				t.Error("observed: the deadline was armed while the first read of the answer was still held")
			}
			ended := r.freeRead(d.conn)
			return ended, r.armed(a)
		}
	})
}

// restartDrainTSecondAfterArming catches a supervisor whose second restart renews or replaces the armed deadline by
// one that fires later than the original window, cancels it and ends the worker early, or sends another request. The
// second restart is accepted restartDrainTRenewGap after the deadline was seen armed and before its earliest expiry,
// so that a renewal from that acceptance would fire after the row's upper bound.
func restartDrainTSecondAfterArming(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "6000", deadline: 6 * time.Second, workers: 2, mode: gatewaytest.NativeExitAfterTERM, stable: true})
	wk := r.worker(1)
	r.awaitEligible(wk)
	restartDrainTSecond(t, r, wk, func(a *restartAction) func(time.Time, time.Time) (time.Time, time.Time) {
		armedAt := r.armed(a)
		d := r.dialN(1, "the first restart's acquisition")
		r.mu.Lock()
		lower := d.returned
		r.mu.Unlock()
		// The pause places the second acceptance after the observed arming by more than the margin; it decides nothing
		// by itself.
		time.Sleep(time.Until(armedAt.Add(restartDrainTRenewGap)))
		return func(called, returned time.Time) (time.Time, time.Time) {
			if !returned.Before(lower.Add(6 * time.Second)) {
				t.Fatal("inconclusive: the second restart's acceptance before the earliest expiry of the first deadline was not established")
			}
			if !called.After(armedAt.Add(restartDrainTMargin)) {
				t.Fatal("inconclusive: the second restart's acceptance late enough after the arming for a renewal to be told apart was not established")
			}
			return lower, armedAt
		}
	})
}

// restartDrainTStopDuringDial catches a supervisor whose acquisition is not cancelled by the stop. The dial is held
// until its context ends, the worker's exit observation is held so that the end of its generation cannot end the
// dial, and the stop comes while the acquisition's own bound leaves more than the row's window; the dial must then end
// by a cancellation within that window. The stop of a request already being sent and of an armed deadline are decided
// by reading.
func restartDrainTStopDuringDial(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "20000", workers: 1, mode: gatewaytest.NativeExitAfterTERM, holdDial: true, holdExit: true})
	wk := r.worker(1)
	r.awaitEligible(wk)
	r.restart("{}")
	held := r.dialN(1, "the restart's acquisition, held in its dial")
	r.mu.Lock()
	bound, hasBound := held.ctxDeadline, held.hasDeadline
	r.mu.Unlock()
	stopAt := time.Now()
	if !hasBound || bound.Sub(stopAt) < restartDrainTStopCancel+restartDrainTMargin {
		t.Fatal("inconclusive: an acquisition bound that leaves more than the row's window at the stop was not established")
	}
	if cause := r.holdCause(held); cause != "" {
		t.Fatalf("inconclusive: that the dial was still held at the stop was not established (it ended by %s)", cause)
	}
	r.requestStop()
	if cause := r.awaitHoldEnd(held); cause != restartDrainTByContext {
		t.Fatalf("observed: the held dial ended by %s after the stop; want its context", cause)
	}
	r.mu.Lock()
	ended, ctxErr := held.holdEnded, held.ctxErr
	r.mu.Unlock()
	switch {
	case !errors.Is(ctxErr, context.Canceled):
		t.Error("observed: the held acquisition's context ended by its deadline after the stop; want a cancellation")
	case ended.Before(stopAt) || ended.Sub(stopAt) > restartDrainTStopCancel:
		t.Errorf("observed: the held acquisition ended %v after the stop; want it cancelled within %v", ended.Sub(stopAt), restartDrainTStopCancel)
	}
	r.exitHold.free()
	r.awaitRun()
	if tally := r.tally(); tally.Dials != 1 || tally.Malformed != 0 || len(tally.Requests) != 0 {
		t.Errorf("observed at Run's return: %d dials, %d connections with bytes that are not whole requests, %d parsed requests; want the one cancelled dial and nothing sent", tally.Dials, tally.Malformed, len(tally.Requests))
	}
}

// restartDrainTInvalidBudget catches a supervisor that sends a drain request although the request budget of its timeout
// is invalid, or that then lets no deadline end the worker. A timeout of -1001 ms gives no request budget. The row
// accepts both orders of the acquisition and the decision not to send; the timer's own length is decided by the pure
// conversion rows and by reading.
func restartDrainTInvalidBudget(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "-1001", workers: 1, mode: gatewaytest.NativeExitAfterTERM})
	wk := r.worker(1)
	r.awaitEligible(wk)
	r.restart("{}")
	r.awaitEvent(wk, gatewaytest.NativeWorkerTERM, restartDrainTWait, "the worker's receipt of SIGTERM at the deadline")
	r.stop()
	tally := r.tally()
	r.mu.Lock()
	wrote := r.anyWrittenLocked()
	r.mu.Unlock()
	if wrote || len(tally.Requests) != 0 {
		t.Errorf("observed at Run's return: bytes written on a lease %v, %d parsed requests; want none", wrote, len(tally.Requests))
	}
}

// restartDrainTAlreadyDraining catches a supervisor that dials or sends a drain request for a worker a public drain
// already retired, or that lets no deadline, or one outside its window, end it. A dial whose context carries the public
// listener's local address is the public drain's, every other dial the restart's: at Run's return there must be no
// restart dial, and the one request must travel on a public dial; further public dials, a relay's retries, are
// allowed. That no Acquire call is made at all is decided by reading: an Acquire for a retired generation returns
// without dialling.
func restartDrainTAlreadyDraining(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "1500", workers: 1, mode: gatewaytest.NativeExitAfterTERM})
	wk := r.worker(1)
	r.awaitEligible(wk)
	r.publicAnswered(r.publicDrain())
	r.awaitEvent(wk, gatewaytest.NativeWorkerRetired, restartDrainTWait, "the worker's retirement by the public drain")
	called := time.Now()
	r.restart("{}")
	upper := r.armed(r.action(wk))
	r.awaitTERM(wk, called, upper, 1500*time.Millisecond, "the restart's call")
	r.stop()
	tally := r.tally()
	if tally.Restart != 0 || tally.Malformed != 0 || len(tally.Requests) != 1 || !tally.Requests[0].Public {
		t.Errorf("observed at Run's return: %d restart dials, %d connections with bytes that are not whole requests, %d parsed requests (the first on a public dial: %v); want no restart dial and only the public drain's request, on a dial of the public listener", tally.Restart, tally.Malformed, len(tally.Requests), len(tally.Requests) > 0 && tally.Requests[0].Public)
	}
}

// restartDrainTKilledWhileHeld catches a supervisor whose escalation or reap is blocked by a held diagnostic write:
// it writes its diagnostic before it signals and waits for it, it sends no SIGKILL to a worker that ignores SIGTERM or
// sends it more than the exchange's length before the escalation's 3 s, or it writes the line or the record otherwise.
// The hold begins at the first write after which the assembled stderr stream carries the timeout line's fixed
// beginning at a line boundary, however the line is split over writes, and lasts until the worker's reap was
// collected; at Run's return the assembled stream must carry exactly one timeout line, equal to the whole expected
// line, and exactly one drain-timeout record of the worker must have been appended, its append beginning after the
// write that supplied that line's terminating newline returned. That the SIGTERM precedes the start of the diagnostic's writer, and that the 3 s are counted from the
// SIGTERM by the same owner, are decided by reading.
func restartDrainTKilledWhileHeld(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "1500.5", workers: 1, mode: gatewaytest.NativeStayAfterTERM, holdStderr: true})
	wk := r.worker(1)
	r.awaitEligible(wk)
	r.restart("{}")
	a := r.action(wk)
	d := r.dialN(1, "the restart's acquisition")
	if !r.await(restartDrainTWait, func() bool { return d.conn != nil && !d.conn.firstWrite.IsZero() }) {
		t.Fatal("observed: the restart wrote no drain request")
	}
	r.mu.Lock()
	sent := d.conn.firstWrite
	r.mu.Unlock()
	termAt := r.awaitTERM(wk, sent, r.armed(a), 1500*time.Millisecond, "the drain request's first write")
	reapAt := r.awaitReaped(wk, time.Until(termAt.Add(restartDrainTKill+restartDrainTMargin)))
	if code, sig := restartDrainTStatus(wk.w); sig != syscall.SIGKILL {
		t.Errorf("observed: the worker ended with status %d, signal %v; want SIGKILL", code, sig)
	}
	// The SIGKILL comes no earlier than 3 s after the SIGTERM, which comes no earlier than the deadline armed after the
	// exchange; it comes no later than 3 s after the row read the SIGTERM, plus the margin.
	if lower := sent.Add(1500*time.Millisecond + restartDrainTKill); reapAt.Before(lower) {
		t.Errorf("observed: the worker's reap was recorded %v before the earliest instant of the escalation's SIGKILL", lower.Sub(reapAt))
	}
	if upper := termAt.Add(restartDrainTKill + restartDrainTMargin); reapAt.After(upper) {
		t.Errorf("observed: the worker's reap was recorded %v after its SIGTERM was read; want at most %v", reapAt.Sub(termAt), restartDrainTKill+restartDrainTMargin)
	}
	r.mu.Lock()
	entered, returned := r.stderrHeld, r.stderrReturned
	early := len(r.recordsLocked(restartDrainTStopRequested))
	r.mu.Unlock()
	if entered.IsZero() || !entered.Before(reapAt) || !returned.IsZero() {
		// Nothing further is judged: the cleanup still releases the held write.
		t.Fatal("inconclusive: that the worker's reap happened while the diagnostic write was held was not established")
	}
	if early != 0 {
		t.Errorf("observed: %d %s records were journaled before the diagnostic's write returned; want none", early, restartDrainTStopRequested)
	}
	r.stderr.free()
	// The record is required before the row stops Run, while the worker's exit cleanup is still held: the restart's own
	// record about the worker precedes the worker's exit record, as in the source, whose expiry writes the line and then
	// the record before it signals, so a supervisor that journals it only after the exit cleanup fails here by design.
	if !r.await(restartDrainTWait, func() bool { return len(r.recordsLocked(restartDrainTStopRequested)) > 0 }) {
		t.Fatalf("observed: no %s record followed the diagnostic", restartDrainTStopRequested)
	}
	want := []restartDrainTRecord{{Event: restartDrainTStopRequested, Component: "supervisor", PID: os.Getpid(), Signal: "SIGTERM", Outcome: "drain-timeout", Child: &restartDrainTChild{Component: "worker", PID: wk.id.PID}}}
	if got := r.records(restartDrainTStopRequested); !gocmp.Equal(want, got) {
		t.Errorf("observed: %d stop records journaled, equal to the one drain-timeout record of the worker: false", len(got))
	}
	r.stop()
	r.mu.Lock()
	candidates, exact, end := restartDrainTTimeoutLines(r.stderrStream)
	var lineDone uint64
	for _, w := range r.stderrWrites {
		if w.end >= end {
			// The write whose bytes hold the matched line's terminating newline.
			lineDone = w.doneSeq
			break
		}
	}
	var final []restartDrainTAppended
	for _, ap := range r.appended {
		if ap.Record.Event == restartDrainTStopRequested {
			final = append(final, ap)
		}
	}
	r.mu.Unlock()
	if candidates != 1 || !exact {
		t.Fatalf("observed at Run's return: %d timeout lines in the assembled stderr stream, the one equal to the whole expected line: %v; want exactly one, equal", candidates, exact)
	}
	switch {
	case len(final) != 1 || !gocmp.Equal(want[0], final[0].Record):
		t.Errorf("observed at Run's return: %d %s records, the first equal to the drain-timeout record of the worker: %v; want exactly one, equal", len(final), restartDrainTStopRequested, len(final) > 0 && gocmp.Equal(want[0], final[0].Record))
	case lineDone == 0 || final[0].Seq <= lineDone:
		t.Errorf("observed at Run's return: the %s record's append began before the write that completed the timeout line returned", restartDrainTStopRequested)
	}
}

// restartDrainTExitFirst catches a supervisor whose expiry acts on a worker whose exit was already seen: it writes the
// timeout diagnostic or its record within the deadline's window. The worker exits by the fixture's exit command once
// the deadline was armed; the row requires that the supervisor saw the exit before the deadline's earliest expiry, and
// then watches the assembled stderr stream and the journal until the deadline's latest expiry, and reads both again at
// Run's return. An expiry that acts later than that window is decided by reading. So are the disarming of the
// deadline's timer on the exit and the single decision under the supervisor's lock between the exit and the expiry:
// this row proves only that neither line nor record appears.
func restartDrainTExitFirst(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "3000", workers: 1, mode: gatewaytest.NativeExitAfterTERM, manual: true})
	wk := r.worker(1)
	r.awaitEligible(wk)
	r.restart("{}")
	a := r.action(wk)
	d := r.dialN(1, "the restart's acquisition")
	if !r.await(restartDrainTWait, func() bool { return d.conn != nil && !d.conn.firstWrite.IsZero() }) {
		t.Fatal("observed: the restart wrote no drain request")
	}
	armedAt := r.armed(a)
	r.mu.Lock()
	sent := d.conn.firstWrite
	r.mu.Unlock()
	r.exit(wk)
	r.awaitReaped(wk, restartDrainTWait)
	// The supervisor marks the exit seen in the section that also ends this wait, so the instant the row returns from
	// the wait lies after it: it bounds the exit's observation from above.
	seenBy := time.Now()
	if !seenBy.Before(sent.Add(3 * time.Second)) {
		t.Fatal("inconclusive: the supervisor's observation of the exit before the deadline's earliest expiry was not established")
	}
	if code, sig := restartDrainTStatus(wk.w); code != restartDrainTExitStatus || sig != 0 {
		t.Errorf("observed: the worker ended with status %d, signal %v; want its own exit with status %d", code, sig, restartDrainTExitStatus)
	}
	// A correct supervisor never writes either; the finite watch only ever lets a wrong one pass, never fails a correct
	// one.
	r.await(time.Until(armedAt.Add(3*time.Second+restartDrainTMargin)), func() bool {
		return len(r.recordsLocked(restartDrainTStopRequested)) > 0 || r.timeoutLineLocked()
	})
	r.mu.Lock()
	line, recs := r.timeoutLineLocked(), len(r.recordsLocked(restartDrainTStopRequested))
	r.mu.Unlock()
	if line || recs != 0 {
		t.Errorf("observed after an exit before the expiry: a timeout line in the assembled stderr stream %v, %d %s records; want neither", line, recs, restartDrainTStopRequested)
	}
	r.stop()
	// The exit is held after its observation until the stop claim, so what the supervisor does on it afterwards is
	// read again here; a cancellation stop writes neither.
	r.mu.Lock()
	line, recs = r.timeoutLineLocked(), len(r.recordsLocked(restartDrainTStopRequested))
	r.mu.Unlock()
	if line || recs != 0 {
		t.Errorf("observed at Run's return: a timeout line in the assembled stderr stream %v, %d %s records; want neither", line, recs, restartDrainTStopRequested)
	}
}

// restartDrainTStopJoins catches a supervisor whose stop, claimed after the restart's expiry signalled the worker,
// cancels the restart's SIGKILL, ends the worker earlier than the escalation's 3 s, or replaces the escalation by its
// own longer one. Which owner sent the SIGKILL, and that the stop joined the same owner rather than re-arming an equal
// timer, is decided by reading.
func restartDrainTStopJoins(t *testing.T) {
	r := restartDrainTStart(t, restartDrainTOptions{drain: "1500", workers: 1, mode: gatewaytest.NativeStayAfterTERM})
	wk := r.worker(1)
	r.awaitEligible(wk)
	r.restart("{}")
	a := r.action(wk)
	d := r.dialN(1, "the restart's acquisition")
	if !r.await(restartDrainTWait, func() bool { return d.conn != nil && !d.conn.firstWrite.IsZero() }) {
		t.Fatal("observed: the restart wrote no drain request")
	}
	r.mu.Lock()
	sent := d.conn.firstWrite
	r.mu.Unlock()
	termAt := r.awaitTERM(wk, sent, r.armed(a), 1500*time.Millisecond, "the drain request's first write")
	r.requestStop()
	reapAt := r.awaitReaped(wk, time.Until(termAt.Add(restartDrainTKill+restartDrainTMargin)))
	r.mu.Lock()
	stopAt := r.stopInhibited
	r.mu.Unlock()
	earliestKill := sent.Add(1500*time.Millisecond + restartDrainTKill)
	if stopAt.IsZero() || !stopAt.Before(earliestKill) || !stopAt.Before(reapAt) {
		t.Fatal("inconclusive: the stop's claim before the escalation's earliest SIGKILL and the worker's reap was not established")
	}
	if code, sig := restartDrainTStatus(wk.w); sig != syscall.SIGKILL {
		t.Errorf("observed: the worker ended with status %d, signal %v; want SIGKILL", code, sig)
	}
	if reapAt.Before(earliestKill) {
		t.Errorf("observed: the worker's reap was recorded %v before the escalation's earliest SIGKILL", earliestKill.Sub(reapAt))
	}
	if upper := termAt.Add(restartDrainTKill + restartDrainTMargin); reapAt.After(upper) {
		t.Errorf("observed: the worker's reap was recorded %v after its SIGTERM was read; want at most %v", reapAt.Sub(termAt), restartDrainTKill+restartDrainTMargin)
	}
	r.awaitRun()
}

// restartDrainTOptions configures one row's supervisor and fixture.
type restartDrainTOptions struct {
	// drain is the value of CODEX_GATEWAY_DRAIN_TIMEOUT_MS, and deadline the restart deadline the timer rules give it,
	// written as a literal by the rows that need it.
	drain    string
	deadline time.Duration
	// workers is the number of worker launches the row needs: each gets a worker ticket and an admission, and every
	// launch attempt beyond it is parked at the launch barrier until the supervisor claims its stop.
	workers int
	// mode is every admitted worker's behavior after its first handled TERM.
	mode gatewaytest.NativeWorkerMode
	// stable installs the stable launcher under the gateway home.
	stable bool
	// holdDial holds the first dial until the row frees it, the dial's context ends or the row's cleanup begins;
	// holdRead holds the first read on the first dial's connection until the row frees it, the connection closes, its
	// read deadline passes or the row's cleanup begins.
	holdDial, holdRead bool
	// holdStderr holds the write that carries the timeout text until the row frees it.
	holdStderr bool
	// holdEligible holds the first worker's eligible publication at its admission; holdExit holds the first exit
	// watcher before its wait; holdReport holds the report deadline's decision until the stop.
	holdEligible, holdExit, holdReport bool
	// manual leaves the first worker's events to the row.
	manual bool
}

// restartDrainTHold is a point the supervisor waits at until the row frees it.
type restartDrainTHold struct {
	entered     chan struct{}
	enterOnce   sync.Once
	release     chan struct{}
	releaseOnce sync.Once
}

func restartDrainTNewHold() *restartDrainTHold {
	return &restartDrainTHold{entered: make(chan struct{}), release: make(chan struct{})}
}

// free releases the hold, once.
func (h *restartDrainTHold) free() { h.releaseOnce.Do(func() { close(h.release) }) }

// restartDrainTRecord is a journal record as far as the rows judge it.
type restartDrainTRecord struct {
	Event     string              `json:"event"`
	Component string              `json:"component,omitzero"`
	PID       int                 `json:"pid,omitzero"`
	Signal    string              `json:"signal,omitzero"`
	Outcome   string              `json:"outcome,omitzero"`
	Child     *restartDrainTChild `json:"child,omitzero"`
}

// restartDrainTChild is a record's child.
type restartDrainTChild struct {
	Component string `json:"component"`
	PID       int    `json:"pid"`
}

// restartDrainTAppended is one journal append that succeeded, when it returned and its place in the row's sequence,
// taken at the append's entry.
type restartDrainTAppended struct {
	Record restartDrainTRecord
	At     time.Time
	Seq    uint64
}

// restartDrainTWrite is one write to the supervisor's stderr: the offset in the assembled stream at which its bytes
// end, and its place in the row's sequence once it returned, zero before.
type restartDrainTWrite struct {
	end     int
	doneSeq uint64
}

// restartDrainTEvent is one event of a worker's control stream, and when the row read it.
type restartDrainTEvent struct {
	Kind gatewaytest.NativeWorkerEventKind
	At   time.Time
}

// restartDrainTWorker is one admitted launch: the supervisor's workerProc, the identity the row bound before ADMIT,
// the launched path, and its authenticated control connection.
type restartDrainTWorker struct {
	w      *workerProc
	id     gatewaytest.NativeWorkerID
	path   string
	peer   *gatewaytest.NativePeer
	manual bool
	// events are guarded by the run's mu.
	events []restartDrainTEvent
}

// restartDrainTDeadline is one deadline call on a connection: its kind ("both", "read" or "write"), when it was made
// and the time it set.
type restartDrainTDeadline struct {
	Kind  string
	At    time.Time
	Value time.Time
}

// restartDrainTDial is one call of the supervisor's dial function.
type restartDrainTDial struct {
	addr        string
	entered     time.Time
	ctxDeadline time.Time
	hasDeadline bool
	release     chan struct{}
	releaseOnce sync.Once
	// The fields below are guarded by the run's mu: when the row released the hold, how and when the hold ended, the
	// context's error at the instant the hold's branch was selected, when the call returned, its error, and the
	// connection it handed over.
	freedAt   time.Time
	holdCause string
	// local is the local address the dial's context carries under http.LocalAddrContextKey, "" without one.
	local     string
	holdEnded time.Time
	ctxErr    error
	returned  time.Time
	failed    error
	conn      *restartDrainTConn
}

// free releases a held dial, once.
func (d *restartDrainTDial) free() { d.releaseOnce.Do(func() { close(d.release) }) }

// restartDrainTConn is a real connection the supervisor dialled, with what was done on it.
type restartDrainTConn struct {
	net.Conn
	r               *restartDrainTRun
	holdRead        bool
	readOnce        sync.Once
	readRelease     chan struct{}
	readReleaseOnce sync.Once
	closed          chan struct{}
	closeOnce       sync.Once
	// The fields below are guarded by the run's mu. The sequence numbers order the row's release of a held read, the
	// entry into the connection's close and the end of the hold under the same lock.
	written      []byte
	cut          bool
	firstWrite   time.Time
	deadlines    []restartDrainTDeadline
	readEntered  time.Time
	readDeadline time.Time
	freedAt      time.Time
	freedSeq     uint64
	readCause    string
	readEnded    time.Time
	readEndSeq   uint64
	closedAt     time.Time
	closeSeq     uint64
	closeDone    time.Time
}

// freeRead releases a held read, once.
func (c *restartDrainTConn) freeRead() { c.readReleaseOnce.Do(func() { close(c.readRelease) }) }

func (c *restartDrainTConn) Write(p []byte) (int, error) {
	began := time.Now()
	c.r.note(func() {
		if c.firstWrite.IsZero() {
			c.firstWrite = began
		}
	})
	n, err := c.Conn.Write(p)
	c.r.note(func() {
		kept := p[:n]
		if room := restartDrainTCaptureLimit - len(c.written); len(kept) > room {
			kept, c.cut = kept[:room], true
		}
		c.written = append(c.written, kept...)
	})
	return n, err
}

// Read holds the connection's first read when the row asked for it, until the row frees it, the connection closes,
// the read deadline the supervisor had set when the read began passes, or the row's cleanup begins; it records which
// of them ended the hold, and then reads.
func (c *restartDrainTConn) Read(p []byte) (int, error) {
	first := false
	c.readOnce.Do(func() { first = true })
	if first && c.holdRead {
		var deadline time.Time
		c.r.note(func() {
			c.readEntered = time.Now()
			for _, d := range c.deadlines {
				if d.Kind != "write" {
					deadline = d.Value
				}
			}
			c.readDeadline = deadline
		})
		var expire <-chan time.Time
		if !deadline.IsZero() {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			expire = timer.C
		}
		cause := ""
		select {
		case <-c.readRelease:
			cause = restartDrainTByRelease
		case <-c.closed:
			cause = restartDrainTByClose
		case <-expire:
			cause = restartDrainTByDeadline
		case <-c.r.unhold:
			cause = restartDrainTByCleanup
		}
		at := time.Now()
		c.r.note(func() { c.readCause, c.readEnded, c.readEndSeq = cause, at, c.r.nextLocked() })
	}
	return c.Conn.Read(p)
}

func (c *restartDrainTConn) setDeadline(kind string, value time.Time, set func(time.Time) error) error {
	at := time.Now()
	c.r.note(func() { c.deadlines = append(c.deadlines, restartDrainTDeadline{Kind: kind, At: at, Value: value}) })
	return set(value)
}

func (c *restartDrainTConn) SetDeadline(t time.Time) error {
	return c.setDeadline("both", t, c.Conn.SetDeadline)
}

func (c *restartDrainTConn) SetReadDeadline(t time.Time) error {
	return c.setDeadline("read", t, c.Conn.SetReadDeadline)
}

func (c *restartDrainTConn) SetWriteDeadline(t time.Time) error {
	return c.setDeadline("write", t, c.Conn.SetWriteDeadline)
}

// Close records the entry into the first close before it ends a held read, and the completion of the real close of
// the connection once it returned.
func (c *restartDrainTConn) Close() error {
	first := false
	c.closeOnce.Do(func() {
		first = true
		at := time.Now()
		c.r.note(func() { c.closedAt, c.closeSeq = at, c.r.nextLocked() })
		close(c.closed)
	})
	err := c.Conn.Close()
	if first {
		at := time.Now()
		c.r.note(func() { c.closeDone = at })
	}
	return err
}

// restartDrainTStderr is the supervisor's stderr. It assembles the stream of every write as the write begins; with
// hold set, the first write after which the assembled stream carries the timeout line's fixed beginning at a line
// boundary waits until the row frees it or the row's cleanup begins.
type restartDrainTStderr struct {
	r           *restartDrainTRun
	hold        bool
	release     chan struct{}
	releaseOnce sync.Once
}

// free releases the held write, once.
func (e *restartDrainTStderr) free() { e.releaseOnce.Do(func() { close(e.release) }) }

func (e *restartDrainTStderr) Write(p []byte) (int, error) {
	held, index := false, 0
	e.r.note(func() {
		e.r.stderrStream = append(e.r.stderrStream, p...)
		index = len(e.r.stderrWrites)
		e.r.stderrWrites = append(e.r.stderrWrites, restartDrainTWrite{end: len(e.r.stderrStream)})
		if candidates, _, _ := restartDrainTTimeoutLines(e.r.stderrStream); e.hold && e.r.stderrHeld.IsZero() && candidates > 0 {
			e.r.stderrHeld, held = time.Now(), true
		}
	})
	if held {
		select {
		case <-e.release:
		case <-e.r.unhold:
		}
		at := time.Now()
		e.r.note(func() { e.r.stderrReturned = at })
	}
	e.r.note(func() { e.r.stderrWrites[index].doneSeq = e.r.nextLocked() })
	return len(p), nil
}

// restartDrainTTimeoutLines counts the timeout lines of stream, each recognized by the line's fixed beginning at a line
// boundary, an unfinished last line included, and reports whether the last of them is the whole expected line and the
// offset at which that line ends.
func restartDrainTTimeoutLines(stream []byte) (candidates int, exact bool, end int) {
	offset := 0
	for line := range bytes.SplitAfterSeq(stream, []byte("\n")) {
		offset += len(line)
		if bytes.HasPrefix(line, []byte(restartDrainTTimeoutText)) {
			candidates++
			exact, end = string(line) == restartDrainTTimeoutLine, offset
		}
	}
	return candidates, exact, end
}

// restartDrainTStdout is the supervisor's stdout; it takes the public listener's address from the readiness line.
type restartDrainTStdout struct {
	r   *restartDrainTRun
	buf []byte
}

func (o *restartDrainTStdout) Write(p []byte) (int, error) {
	o.r.note(func() {
		o.buf = append(o.buf, p...)
		for {
			line, rest, ok := bytes.Cut(o.buf, []byte("\n"))
			if !ok {
				break
			}
			if addr, found := strings.CutPrefix(string(line), "model-gateway shim supervisor listening on "); found && o.r.public == "" {
				o.r.public = addr
			}
			o.buf = rest
		}
	})
	return len(p), nil
}

// restartDrainTRun is one row's supervisor, its fixture trial and what the row observed.
type restartDrainTRun struct {
	t          *testing.T
	o          restartDrainTOptions
	trial      *gatewaytest.NativeTrial
	image      string
	configured string
	stable     string
	state      *os.Root
	journal    string
	token      string

	s      *shim
	ready  chan struct{}
	done   chan struct{}
	result error
	cancel context.CancelFunc

	peerCtx  context.Context
	endPeers context.CancelFunc
	// admitting holds the admission task, tasks the readers and the public requests.
	admitting sync.WaitGroup
	tasks     sync.WaitGroup
	launches  chan *workerProc
	// stopClaimed is closed once the supervisor claimed its stop, whoever requested it; it releases the launch
	// barrier.
	stopClaimed     chan struct{}
	stopClaimedOnce sync.Once

	// unhold is closed when the row's cleanup begins; every hold, also one registered after that, ends on it.
	unhold       chan struct{}
	unholdOnce   sync.Once
	reportGate   chan struct{}
	openReport   func()
	eligibleHold *restartDrainTHold
	exitHold     *restartDrainTHold
	stderr       *restartDrainTStderr

	mu   sync.Mutex
	wake chan struct{}
	// seq numbers the observations whose order a row judges.
	seq uint64
	// failures are every fixture failure in the order seen, reported is how many a row already reported, attempts
	// counts the launch attempts, parked those the barrier held, started the launches that started a process, and
	// settled the admissions that ended, admitted or failed.
	failures []error
	reported int
	attempts int
	parked   int
	// lastNeeded is the pid of the last worker launch the row needs, once it started; its exit is held at
	// ExitObserved until the supervisor claims its stop.
	lastNeeded int
	// admitWake is closed by the cleanup and wakes an admission that is still waiting for a launch.
	admitWake      chan struct{}
	started        int
	settled        int
	public         string
	publicSent     time.Time
	stopInhibited  time.Time
	dials          []*restartDrainTDial
	appended       []restartDrainTAppended
	stderrStream   []byte
	stderrWrites   []restartDrainTWrite
	stderrHeld     time.Time
	stderrReturned time.Time
	liveness       map[int]time.Time
	recordings     map[int][]int
	published      map[int]int
	admissions     map[int]int
	claims         []int
	workers        []*restartDrainTWorker
	peers          []*gatewaytest.NativePeer
	eligibleHeld   bool
	exitHeld       bool
}

// restartDrainTStart stages the fixture's worker role, writes the run's control token and the launchers, and runs
// serveshim.Run with the configured launcher as the worker executable, the row's drain timeout and hooks that observe
// it. Its cleanups release every hold, stop Run and wait for its return, join the admission within its own bound, end
// the readers and the public requests, close the control connections, report every retained fixture failure and close
// the trial, in that order.
func restartDrainTStart(t *testing.T, o restartDrainTOptions) *restartDrainTRun {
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
	r := &restartDrainTRun{
		t: t, o: o, trial: trial, image: path, token: restartDrainTToken(t), ready: make(chan struct{}), done: make(chan struct{}),
		launches: make(chan *workerProc, o.workers), stopClaimed: make(chan struct{}), unhold: make(chan struct{}), reportGate: make(chan struct{}),
		eligibleHold: restartDrainTNewHold(), exitHold: restartDrainTNewHold(), wake: make(chan struct{}),
		admitWake: make(chan struct{}),
		liveness:  map[int]time.Time{}, recordings: map[int][]int{}, published: map[int]int{}, admissions: map[int]int{},
	}
	r.openReport = sync.OnceFunc(func() { close(r.reportGate) })
	r.stderr = &restartDrainTStderr{r: r, hold: o.holdStderr, release: make(chan struct{})}
	if r.state, err = os.OpenRoot(state); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.state.Close() })
	r.writeFile(r.state, restartDrainTTokenName, []byte(r.token+"\n"), 0o600)
	r.journal = filepath.Join(state, "logs", restartDrainTJournal)
	r.configured = r.launcher(filepath.Join(home, "work"), "worker")
	if o.stable {
		r.stable = r.launcher(filepath.Join(home, ".claude", "model-gateway", "bin"), "model-gateway")
	}

	fixture := gatewaytest.NewEnv(home, nil, nil, map[string]string{"MODEL_GATEWAY_STATE_DIR": state, "CODEX_GATEWAY_DRAIN_TIMEOUT_MS": o.drain})
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	r.peerCtx, r.endPeers = context.WithCancel(context.WithoutCancel(t.Context()))
	t.Cleanup(r.endTasks)
	ctx, cancel := context.WithCancel(t.Context())
	r.cancel = cancel
	// Registered last, so that it runs first.
	t.Cleanup(r.halt)
	r.admitting.Go(r.admit)
	go func() {
		defer close(r.done)
		r.result = Run(WithHooks(ctx, r.hooks()), Options{
			Environment: entries, Home: func() (string, error) { return home, nil }, Executable: r.configured,
			Version: restartDrainTVersion, Stdout: &restartDrainTStdout{r: r}, Stderr: r.stderr,
		})
	}()
	select {
	case <-r.ready:
	case <-r.done:
		t.Fatal("inconclusive: the supervisor exposed through SupervisorReady before Run returned was not established")
	case <-time.After(restartDrainTWait):
		t.Fatal("inconclusive: the supervisor exposed through SupervisorReady within the row's wait was not established")
	}
	return r
}

// launcher creates, in a new directory dir with mode 0700, the launcher name that answers the version from the shell
// itself and replaces itself with the staged image for serve-worker; every other invocation exits 64. The directory
// is held only while the launcher is written and is closed on every path.
func (r *restartDrainTRun) launcher(dir, name string) string {
	r.t.Helper()
	if strings.ContainsAny(r.image, "'\n") {
		r.t.Fatal("fixture error: the staged image's path cannot be quoted for a launcher")
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
		r.t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		r.t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		r.t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	body := "#!/bin/sh\nif [ \"$#\" = 1 ] && [ \"$1\" = version ]; then\necho " + restartDrainTVersion + "; exit 0\nfi\n" +
		"if [ \"$#\" = 1 ] && [ \"$1\" = serve-worker ]; then\nexec '" + r.image + "' \"$@\"\nfi\nexit 64\n"
	r.writeFile(root, name, []byte(body), 0o755)
	return filepath.Join(dir, name)
}

// hooks returns the supervisor's hooks: they install the journal observer and the dial before anything else, bind each
// launch to its workerProc, and record or hold the points the rows judge.
func (r *restartDrainTRun) hooks() Hooks {
	h := Hooks{
		SupervisorReady: func(s *shim) {
			s.files.AppendFile = r.append
			// The installer replaces the registry's initializer rather than calling the product's: it builds the
			// registry here, with the dial observer.
			s.workersOnce.Do(func() {
				var lc net.ListenConfig
				s.workers = workerlink.NewRegistry(lc.Listen, r.dial)
			})
			r.s = s
			close(r.ready)
		},
		// Launching is the launch barrier. The first launch attempts, as many as the row needs, pass; every later
		// attempt is recorded and parked here, before anything is reserved or spawned for it, until the supervisor
		// claimed its stop, any stop, also one the row did not request. An attempt parked here is not evidence that
		// the supervisor would have refused it: the row asserts nothing about it, and a supervisor that makes a
		// needless attempt is not caught by this means. A launch that actually starts beyond the row's need still
		// fails the row.
		//
		// Only the supervisor's stop claim releases the barrier. The row's own waits are bounded and report their
		// failure, but a supervisor that never reaches its stop claim leaves the parked launch, and with it Run,
		// alive until the test binary's own timeout. Generic cleanup never releases the barrier, because a release
		// without a claimed stop could start the very worker the barrier keeps out.
		//
		// The barrier is a backstop: the exit hold at ExitObserved keeps the supervisor from registering a successor
		// of the last needed worker before the claim, and with it from arming that successor's report deadline, which
		// an attempt parked here could never meet.
		Launching: func() {
			parked := false
			r.note(func() {
				r.attempts++
				if r.attempts > r.o.workers {
					r.parked, parked = r.parked+1, true
				}
			})
			if parked {
				<-r.stopClaimed
			}
		},
		LaunchEnded: func(started bool) {
			if !started {
				return
			}
			beyond := false
			r.note(func() { r.started++; beyond = r.started > r.o.workers })
			if beyond {
				r.fixtureFail(errors.New("observed: a worker launch beyond the row's need started"))
				return
			}
			r.s.mu.Lock()
			w := r.s.current
			r.s.mu.Unlock()
			if w == nil {
				// The started worker is no longer current: the admission then waits for nothing and the row's wait
				// for that worker fails.
				return
			}
			r.note(func() {
				if r.started == r.o.workers {
					r.lastNeeded = w.pid
				}
			})
			r.launches <- w
		},
		// ExitObserved holds the exit of the last worker the row needs from its reap, after the supervisor published
		// the exit (exit seen, waited closed), until the supervisor claims its stop: the same release as the launch
		// barrier, and never the cleanup's generic release, which could let a successor start. Every row's evidence of
		// that exit (the reap, the recorded wait, exit seen) precedes this point; the end of the worker's drain
		// recovery, the worker-exit record, the removal of the worker's records, the exit's liveness close, the end of
		// its generation and any replacement follow it and are judged by no row before the stop. A restart's own record
		// about the worker, its drain-timeout or drain-unavailable outcome, is not among them: it precedes that
		// worker's exit record. For the drain timeout that order is the source's, whose expiry writes the line and
		// then the record before it even signals the worker; the source has no never-eligible outcome, and this
		// supervisor's drain-unavailable record follows the same rule by its own choice. It therefore never waits for
		// the exit cleanup, and NeverEligible and KilledWhileHeld wait for it before the stop while this hold is
		// active; a supervisor that journals it only after the exit cleanup fails those rows by design.
		ExitObserved: func(pid int) {
			r.mu.Lock()
			held := pid != 0 && pid == r.lastNeeded
			r.mu.Unlock()
			if held {
				<-r.stopClaimed
			}
		},
		PublicationAdmission: func(pid int) {
			hold := false
			r.note(func() {
				r.admissions[pid]++
				if r.o.holdEligible && !r.eligibleHeld && r.admissions[pid] == 2 {
					r.eligibleHeld, hold = true, true
				}
			})
			if hold {
				r.passHold(r.eligibleHold)
			}
		},
		Recording: func(pid, port int) { r.note(func() { r.recordings[pid] = append(r.recordings[pid], port) }) },
		Published: func(pid int) { r.note(func() { r.published[pid]++ }) },
		ExitAwaiting: func(int) {
			hold := false
			r.note(func() {
				if r.o.holdExit && !r.exitHeld {
					r.exitHeld, hold = true, true
				}
			})
			if hold {
				r.passHold(r.exitHold)
			}
		},
		LivenessClosing: func(pid int) {
			at := time.Now()
			r.note(func() {
				if _, seen := r.liveness[pid]; !seen {
					r.liveness[pid] = at
				}
			})
		},
		DrainClaim: func(pid int) { r.note(func() { r.claims = append(r.claims, pid) }) },
		// StopInhibited runs once the supervisor claimed its stop. It records the claim and releases the launch
		// barrier; it waits for nothing and cancels or closes nothing.
		StopInhibited: func() {
			at := time.Now()
			r.note(func() { r.stopInhibited = at })
			r.openReport()
			r.stopClaimedOnce.Do(func() { close(r.stopClaimed) })
		},
	}
	if r.o.holdReport {
		// The report deadline decides nothing before the stop: the worker whose eligible publication the row holds
		// would otherwise stop the supervisor.
		h.ReportExpiring = func() {
			select {
			case <-r.reportGate:
			case <-r.unhold:
			}
		}
	}
	return h
}

// passHold waits at h until the row frees it or the row's cleanup begins.
func (r *restartDrainTRun) passHold(h *restartDrainTHold) {
	h.enterOnce.Do(func() { close(h.entered) })
	select {
	case <-h.release:
	case <-r.unhold:
	}
}

// note records one observation under mu and wakes every waiter.
func (r *restartDrainTRun) note(change func()) {
	r.mu.Lock()
	change()
	close(r.wake)
	r.wake = make(chan struct{})
	r.mu.Unlock()
}

// await waits until cond, called with mu held, holds, or bound passed; it reports whether cond held. At the end of the
// bound cond is checked once more, so a result that is ready is used.
func (r *restartDrainTRun) await(bound time.Duration, cond func() bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.awaitLocked(bound, cond)
}

// awaitLocked is await for a caller that holds mu; it holds mu again when it returns.
func (r *restartDrainTRun) awaitLocked(bound time.Duration, cond func() bool) bool {
	timer := time.NewTimer(max(bound, 0))
	defer timer.Stop()
	for {
		if cond() {
			return true
		}
		wake := r.wake
		r.mu.Unlock()
		select {
		case <-wake:
			r.mu.Lock()
		case <-timer.C:
			r.mu.Lock()
			return cond()
		}
	}
}

// poll looks at the supervisor's state under its mutex until cond holds or bound passed; it reports whether cond held.
func (r *restartDrainTRun) poll(bound time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(bound)
	for {
		r.s.mu.Lock()
		ok := cond()
		r.s.mu.Unlock()
		if ok || !time.Now().Before(deadline) {
			return ok
		}
		time.Sleep(restartDrainTPoll)
	}
}

// fixtureFail retains a fixture failure and wakes every waiter; every retained failure is reported once the row's
// tasks joined.
func (r *restartDrainTRun) fixtureFail(err error) {
	r.note(func() { r.failures = append(r.failures, err) })
}

// nextLocked returns the next sequence number; mu is held.
func (r *restartDrainTRun) nextLocked() uint64 {
	r.seq++
	return r.seq
}

// writeFile creates name exclusively in root with data and mode.
func (r *restartDrainTRun) writeFile(root *os.Root, name string, data []byte, mode fs.FileMode) {
	r.t.Helper()
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		r.t.Fatalf("fixture error: create %s: %v", name, err)
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Chmod(mode)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		r.t.Fatalf("fixture error: write %s: %v", name, err)
	}
}

// replaceToken replaces the control token file with one that holds token, through the state directory the row holds.
func (r *restartDrainTRun) replaceToken(token string) {
	r.t.Helper()
	r.writeFile(r.state, restartDrainTTokenStage, []byte(token+"\n"), 0o600)
	if err := r.state.Rename(restartDrainTTokenStage, restartDrainTTokenName); err != nil {
		r.t.Fatal("fixture error: replace the control token file")
	}
}

// append makes one journal append the way the product makes it, through the logs directory opened by its path for this
// append, and records it only when it succeeded; a failed append is a fixture failure, never a record. The append's
// place in the row's sequence, the same sequence the stderr writes take theirs from, is taken at its entry, before any
// I/O, and kept only for a successful append.
func (r *restartDrainTRun) append(path string, data []byte, mode fs.FileMode) error {
	var entry uint64
	r.note(func() { entry = r.nextLocked() })
	if path != r.journal {
		r.fixtureFail(errors.New("fixture error: a journal append named another file than the journal"))
		return errors.New("the journal append named another file than the journal")
	}
	dir, err := atomicfile.OpenDir(filepath.Dir(path))
	if err == nil {
		err = dir.AppendFile(filepath.Base(path), data, mode)
		if closeErr := dir.Close(); err == nil {
			err = closeErr
		}
	}
	if err != nil {
		r.fixtureFail(errors.New("fixture error: a journal append failed"))
		return err
	}
	var rec restartDrainTRecord
	if json.Unmarshal(bytes.TrimSuffix(data, []byte("\n")), &rec) != nil {
		rec = restartDrainTRecord{Event: "unreadable"}
	}
	at := time.Now()
	r.note(func() {
		r.appended = append(r.appended, restartDrainTAppended{Record: rec, At: at, Seq: entry})
	})
	return nil
}

// dial is the registry's dial function: it records each call with its context's deadline and local address, holds the
// first one when
// the row asked for it and records how that hold ended, and wraps the real connection it opens.
func (r *restartDrainTRun) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	d := &restartDrainTDial{addr: addr, entered: time.Now(), release: make(chan struct{})}
	d.ctxDeadline, d.hasDeadline = ctx.Deadline()
	// The relay hands the public request's own context to the acquisition, and the registry keeps its values.
	if local, ok := ctx.Value(http.LocalAddrContextKey).(net.Addr); ok {
		d.local = local.String()
	}
	var n int
	r.note(func() {
		r.dials = append(r.dials, d)
		n = len(r.dials)
	})
	finish := func(conn net.Conn, err error) (net.Conn, error) {
		at := time.Now()
		r.note(func() { d.returned, d.failed = at, err })
		return conn, err
	}
	if n == 1 && r.o.holdDial {
		cause := ""
		select {
		case <-d.release:
			cause = restartDrainTByRelease
		case <-ctx.Done():
			cause = restartDrainTByContext
		case <-r.unhold:
			cause = restartDrainTByCleanup
		}
		at, ctxErr := time.Now(), ctx.Err()
		r.note(func() { d.holdCause, d.holdEnded, d.ctxErr = cause, at, ctxErr })
		switch cause {
		case restartDrainTByContext:
			return finish(nil, ctxErr)
		case restartDrainTByCleanup:
			return finish(nil, errors.New("the row's cleanup ended the held dial"))
		}
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return finish(nil, err)
	}
	c := &restartDrainTConn{Conn: conn, r: r, holdRead: n == 1 && r.o.holdRead, readRelease: make(chan struct{}), closed: make(chan struct{})}
	r.note(func() { d.conn = c })
	return finish(c, nil)
}

// holdCause returns how d's hold ended, or "" while it is held.
func (r *restartDrainTRun) holdCause(d *restartDrainTDial) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return d.holdCause
}

// awaitHoldEnd waits until d's hold ended, bounded by the acquisition's bound and the row's wait, and returns how.
func (r *restartDrainTRun) awaitHoldEnd(d *restartDrainTDial) string {
	r.t.Helper()
	var cause string
	if !r.await(restartDrainTAcquire+restartDrainTWait, func() bool { cause = d.holdCause; return cause != "" && !d.returned.IsZero() }) {
		r.t.Fatalf("observed: the held dial did not end within %v", restartDrainTAcquire+restartDrainTWait)
	}
	return cause
}

// freeDial records the row's release of d's held dial, releases it and requires the release premise: the hold ended
// by that release, the dial's context was still live when the release branch was selected, and both the release and
// the selection lie strictly before the context's deadline. Anything else fails the row as inconclusive at this
// point. It returns when the dial call returned.
func (r *restartDrainTRun) freeDial(d *restartDrainTDial, what string) time.Time {
	r.t.Helper()
	r.note(func() { d.freedAt = time.Now() })
	d.free()
	var cause string
	if !r.await(restartDrainTAcquire+restartDrainTWait, func() bool { cause = d.holdCause; return cause != "" && !d.returned.IsZero() }) {
		r.t.Fatalf("inconclusive: the end of %s within %v was not established", what, restartDrainTAcquire+restartDrainTWait)
	}
	r.mu.Lock()
	freedAt, ended, ctxErr, deadline, hasDeadline, returned := d.freedAt, d.holdEnded, d.ctxErr, d.ctxDeadline, d.hasDeadline, d.returned
	r.mu.Unlock()
	if cause != restartDrainTByRelease || ctxErr != nil || (hasDeadline && (!freedAt.Before(deadline) || !ended.Before(deadline))) {
		r.t.Fatalf("inconclusive: the release of %s inside its live context was not established", what)
	}
	return returned
}

// freeRead records the row's release of c's held read, releases it and requires the release premise: a nonzero read
// deadline was observed when the read began, the hold ended by that release within the row's wait, the release and the
// end of the hold lie strictly before that deadline, and no close of the connection was entered before the hold ended, so that a close entered between
// the release and the selection of the release branch is caught too. Anything else fails the row as inconclusive at
// this point. It returns when the hold ended.
func (r *restartDrainTRun) freeRead(c *restartDrainTConn) time.Time {
	r.t.Helper()
	r.note(func() { c.freedAt, c.freedSeq = time.Now(), r.nextLocked() })
	c.freeRead()
	r.mu.Lock()
	ok := r.awaitLocked(restartDrainTWait, func() bool { return c.readCause != "" })
	cause, ended, deadline, freedAt, freedSeq, endSeq, closeSeq := c.readCause, c.readEnded, c.readDeadline, c.freedAt, c.freedSeq, c.readEndSeq, c.closeSeq
	r.mu.Unlock()
	switch {
	case deadline.IsZero():
		r.t.Fatal("inconclusive: the read deadline was not observed")
	case !ok:
		r.t.Fatalf("inconclusive: the end of the held read within %v was not established", restartDrainTWait)
	case cause != restartDrainTByRelease || !freedAt.Before(deadline) || !ended.Before(deadline) || endSeq < freedSeq || (closeSeq != 0 && closeSeq < endSeq):
		r.t.Fatal("inconclusive: the release of the held read before its deadline and before any close was not established")
	}
	return ended
}

// admit admits each launch LaunchEnded hands over, as many as the row needs, in launch order, with the worker ticket
// of that order, and starts a reader of its events unless the row reads them. No accept is started for a launch the
// row does not need. While it waits for a launch, Run's return or the cleanup's wake ends the admissions, and a
// needed launch that had not arrived at the wake is retained as a failure; a launch already handed over when one of
// them is ready too may still be admitted, since select picks among ready cases at random. Each admission runs whole
// under its own bound and is cancelled by nothing else; a failed one is retained and ends the admissions.
func (r *restartDrainTRun) admit() {
	for i := range r.o.workers {
		var w *workerProc
		select {
		case w = <-r.launches:
		case <-r.done:
			return
		case <-r.admitWake:
			// The cleanup's wake reaches only an admission that has no launch; an accepted peer's operation keeps
			// its own bound.
			r.fixtureFail(errors.New("inconclusive: worker launch " + strconv.Itoa(i+1) + " was not established before the row's cleanup"))
			return
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.peerCtx), restartDrainTWait)
		wk, err := r.admitOne(ctx, i, w)
		cancel()
		if err == nil && !wk.manual {
			r.tasks.Go(func() { r.read(wk) })
		}
		// The admission settles in one step with its outcome, so that a worker a row finds in the list has a settled
		// admission task behind it.
		r.note(func() {
			if err != nil {
				r.failures = append(r.failures, err)
			} else {
				r.workers = append(r.workers, wk)
			}
			r.settled++
		})
		if err != nil {
			return
		}
	}
}

// admitOne binds launch i's workerProc: after a successful accept it first compares the peer's kernel pid with the
// launched worker's, then rechecks under the supervisor's lock immediately before ADMIT that the worker is still
// current, no stop was claimed and its exit was not seen, and reads its READY event. A peer that exits without READY
// is not admitted. Every failure is returned, named by its phase and class only.
func (r *restartDrainTRun) admitOne(ctx context.Context, i int, w *workerProc) (*restartDrainTWorker, error) {
	path := w.launch.Image().Path
	if path != r.configured && (r.stable == "" || path != r.stable) {
		return nil, errors.New("fixture error: admission: identity: a worker launch runs neither launcher")
	}
	id := gatewaytest.NativeWorkerID{Generation: w.generation, PID: w.pid, Port: w.res.Port()}
	// AcceptLaunch accepts the connection and authenticates it in one call.
	peer, err := r.trial.AcceptLaunch(ctx, gatewaytest.NativeWorker, i)
	if err != nil {
		return nil, restartDrainTAdmissionError("accept and authenticate", err)
	}
	r.note(func() { r.peers = append(r.peers, peer) })
	if peer.PID() != w.pid {
		return nil, errors.New("fixture error: admission: accept and authenticate: identity: the accepted peer is not the launched worker")
	}
	r.s.mu.Lock()
	current, stopped, exited := r.s.current == w, r.s.stopped, w.exitSeen
	r.s.mu.Unlock()
	if !current || stopped || exited {
		return nil, errors.New("fixture error: admission: admit: identity: before ADMIT the worker launch is no longer current, a stop was claimed or its exit was seen")
	}
	if err := peer.AdmitWorker(ctx, id, r.o.mode, r.token); err != nil {
		return nil, restartDrainTAdmissionError("admit", err)
	}
	ev, err := peer.ReadWorkerEvent(ctx)
	if err != nil {
		return nil, restartDrainTAdmissionError("ready", err)
	}
	if want := (gatewaytest.NativeWorkerEvent{Kind: gatewaytest.NativeWorkerReady, Generation: id.Generation, PID: id.PID, Sequence: 1}); ev != want {
		return nil, errors.New("fixture error: admission: ready: protocol: the first event is not the worker's READY")
	}
	return &restartDrainTWorker{w: w, id: id, path: path, peer: peer, manual: r.o.manual && i == 0}, nil
}

// restartDrainTAdmissionError names an admission failure by its phase and by the class of err only (identity,
// timeout, transport or protocol), never by the native error's own text.
func restartDrainTAdmissionError(phase string, err error) error {
	class := "protocol"
	switch {
	case errors.Is(err, gatewaytest.ErrNativeUnbound):
		class = "identity"
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, os.ErrDeadlineExceeded):
		class = "timeout"
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) || errors.Is(err, net.ErrClosed):
		class = "transport"
	}
	return errors.New("fixture error: admission: " + phase + ": " + class)
}

// read reads wk's events until its stream ends; the reader is the connection's only reader.
func (r *restartDrainTRun) read(wk *restartDrainTWorker) {
	for {
		ev, err := wk.peer.ReadWorkerEvent(r.peerCtx)
		if err != nil {
			return
		}
		at := time.Now()
		r.note(func() { wk.events = append(wk.events, restartDrainTEvent{Kind: ev.Kind, At: at}) })
	}
}

// publicDrain sends an authenticated drain with the row's public entity to the supervisor's public listener from
// another goroutine and returns the channel its status arrives on, zero when no answer came.
func (r *restartDrainTRun) publicDrain() <-chan int {
	r.t.Helper()
	var addr string
	if !r.await(restartDrainTWait, func() bool { addr = r.public; return addr != "" }) {
		r.t.Fatal("inconclusive: the supervisor's readiness line was not established")
	}
	out := make(chan int, 1)
	at := time.Now()
	r.note(func() { r.publicSent = at })
	r.tasks.Go(func() {
		ctx, cancel := context.WithTimeout(r.peerCtx, restartDrainTWait)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/drain", strings.NewReader(restartDrainTPublicBody))
		if err != nil {
			out <- 0
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(restartDrainTTokenHeader, r.token)
		transport := &http.Transport{DisableKeepAlives: true}
		defer transport.CloseIdleConnections()
		resp, err := transport.RoundTrip(req)
		if err != nil {
			out <- 0
			return
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, restartDrainTCaptureLimit))
		_ = resp.Body.Close()
		out <- resp.StatusCode
	})
	return out
}

// publicAnswered waits for a public drain's status: no answer within the wait is a premise the row did not
// establish, an answer other than the worker's 202 is observed behaviour.
func (r *restartDrainTRun) publicAnswered(answer <-chan int) {
	r.t.Helper()
	switch status := r.awaitAnswer(answer); status {
	case http.StatusAccepted:
	case 0:
		r.t.Fatal("inconclusive: the public drain's answer within the wait was not established")
	default:
		r.t.Fatalf("observed: the public drain was answered %d; want the worker's 202", status)
	}
}

// awaitAnswer waits for a public drain's status.
func (r *restartDrainTRun) awaitAnswer(answer <-chan int) int {
	timer := time.NewTimer(restartDrainTWait + restartDrainTWait)
	defer timer.Stop()
	select {
	case status := <-answer:
		return status
	case <-timer.C:
		select {
		case status := <-answer:
			return status
		default:
			return 0
		}
	}
}

// restart calls the supervisor's restart entry under a bounded context of the test and fails the row, with a fixed
// text, when it returns an error or panics.
func (r *restartDrainTRun) restart(body string) {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.t.Context(), restartDrainTWait)
	defer cancel()
	var err error
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		err = r.s.restart(ctx, []byte(body))
	}()
	switch {
	case panicked:
		r.t.Fatal("observed: the restart entry panicked")
	case err != nil:
		r.t.Fatal("observed: the restart entry returned an error; want the restart accepted")
	}
}

// worker returns the n-th admitted launch, waiting for its admission task to settle with READY validated.
func (r *restartDrainTRun) worker(n int) *restartDrainTWorker {
	r.t.Helper()
	var wk *restartDrainTWorker
	var failure error
	r.await(restartDrainTWait, func() bool {
		if len(r.workers) >= n {
			wk = r.workers[n-1]
		}
		if wk == nil && len(r.failures) > 0 {
			failure, r.reported = r.failures[0], max(r.reported, 1)
		}
		return wk != nil || failure != nil
	})
	switch {
	case failure != nil:
		r.t.Fatal(failure)
	case wk == nil:
		r.t.Fatalf("inconclusive: worker launch %d admitted and ready within %v was not established", n, restartDrainTWait)
	}
	return wk
}

// awaitEligible waits until wk's worker is the supervisor's eligible one.
func (r *restartDrainTRun) awaitEligible(wk *restartDrainTWorker) {
	r.t.Helper()
	if !r.poll(restartDrainTWait, func() bool { return r.s.eligible == wk.w }) {
		r.t.Fatalf("inconclusive: the worker's eligibility within %v was not established", restartDrainTWait)
	}
}

// action returns the drain action the supervisor holds for wk's worker; an accepted restart sets it before it returns.
func (r *restartDrainTRun) action(wk *restartDrainTWorker) *restartAction {
	r.t.Helper()
	var a *restartAction
	r.poll(0, func() bool { a = wk.w.restart; return true })
	if a == nil {
		r.t.Fatal("observed: the accepted restart claimed no drain action for the current worker")
	}
	return a
}

// armed waits until a's deadline is armed and returns when the row saw it armed, which is no earlier than the arming.
func (r *restartDrainTRun) armed(a *restartAction) time.Time {
	r.t.Helper()
	if !r.poll(restartDrainTAcquire+restartDrainTWait, func() bool { return a.deadline != nil }) {
		r.t.Fatalf("observed: the restart's deadline was not seen armed within %v", restartDrainTAcquire+restartDrainTWait)
	}
	return time.Now()
}

// awaitTERM waits for the worker's SIGTERM at the restart's deadline and checks it against the deadline's window on
// both sides: the deadline is armed no earlier than lower, the instant of what (a causal predecessor recorded where it
// happened), and no later than upper, an instant at which the row had already seen it armed. A SIGTERM read before
// lower plus deadline came early; one read after upper plus deadline and the margin came late. It returns when the
// row read the SIGTERM.
func (r *restartDrainTRun) awaitTERM(wk *restartDrainTWorker, lower, upper time.Time, deadline time.Duration, what string) time.Time {
	r.t.Helper()
	termAt := r.awaitEvent(wk, gatewaytest.NativeWorkerTERM, deadline+restartDrainTMargin+restartDrainTWait, "the worker's receipt of SIGTERM at the restart's deadline")
	if earliest := lower.Add(deadline); termAt.Before(earliest) {
		r.t.Errorf("observed: the worker's SIGTERM was read %v before the deadline's earliest expiry, %v after %s", earliest.Sub(termAt), deadline, what)
	}
	if latest := upper.Add(deadline + restartDrainTMargin); termAt.After(latest) {
		r.t.Errorf("observed: the worker's SIGTERM was read %v after the deadline was seen armed; want at most %v", termAt.Sub(upper), deadline+restartDrainTMargin)
	}
	return termAt
}

// dialN returns the n-th dial, waiting for it.
func (r *restartDrainTRun) dialN(n int, what string) *restartDrainTDial {
	r.t.Helper()
	var d *restartDrainTDial
	if !r.await(restartDrainTWait, func() bool {
		if len(r.dials) >= n {
			d = r.dials[n-1]
		}
		return d != nil
	}) {
		r.t.Fatalf("observed: %s did not begin within %v", what, restartDrainTWait)
	}
	return d
}

// connClosed waits until d's connection was opened and the real close of that same connection completed, and returns
// when it completed. A row calls it before it asks Run to stop, so a close that completes only after the stop began
// fails the row.
func (r *restartDrainTRun) connClosed(d *restartDrainTDial, what string) time.Time {
	r.t.Helper()
	var at time.Time
	r.await(restartDrainTWait+restartDrainTWait, func() bool {
		if d.conn != nil {
			at = d.conn.closeDone
		}
		return !at.IsZero() || (!d.returned.IsZero() && d.conn == nil)
	})
	if at.IsZero() {
		r.t.Fatalf("observed: the close of %s did not complete before the row asked Run to stop", what)
	}
	return at
}

// awaitEvent waits until wk's stream carried kind and returns when the row read it.
func (r *restartDrainTRun) awaitEvent(wk *restartDrainTWorker, kind gatewaytest.NativeWorkerEventKind, bound time.Duration, what string) time.Time {
	r.t.Helper()
	var at time.Time
	if !r.await(bound, func() bool {
		for _, e := range wk.events {
			if e.Kind == kind {
				at = e.At
				return true
			}
		}
		return false
	}) {
		r.t.Fatalf("observed: %s did not arrive within %v", what, bound)
	}
	return at
}

// awaitReaped waits up to bound, and at least not at all, until the supervisor's reap of wk's worker returned, and
// returns the instant the supervisor recorded when that worker's wait returned. It fails the row when the reap did not
// return or recorded no wait.
func (r *restartDrainTRun) awaitReaped(wk *restartDrainTWorker, bound time.Duration) time.Time {
	r.t.Helper()
	timer := time.NewTimer(max(bound, 0))
	defer timer.Stop()
	select {
	case <-wk.w.waited:
	case <-timer.C:
		select {
		case <-wk.w.waited:
		default:
			r.t.Fatalf("observed: the supervisor did not collect the worker's exit within %v", bound)
		}
	}
	// The exit watcher records the wait's return before it closes waited.
	if wk.w.waitReturned.IsZero() {
		r.t.Fatal("observed: the supervisor recorded no wait for the worker's exit")
	}
	return wk.w.waitReturned
}

// restartDrainTStatus returns the collected exit status of w, which its reap set before it was marked waited: the exit
// code, or the signal that ended it.
func restartDrainTStatus(w *workerProc) (int, syscall.Signal) {
	st := w.cmd.ProcessState
	if st == nil {
		return -1, 0
	}
	if ws, ok := st.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return -1, ws.Signal()
	}
	return st.ExitCode(), 0
}

// exit commands wk to exit with restartDrainTExitStatus and reads its stream, which the row reads itself, up to the
// worker's acceptance. EXITING is the worker's acceptance, not its reap.
func (r *restartDrainTRun) exit(wk *restartDrainTWorker) {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.peerCtx, restartDrainTWait)
	defer cancel()
	if err := wk.peer.ExitWorker(ctx, wk.id.Generation, r.token, restartDrainTExitStatus); err != nil {
		r.t.Fatal("fixture error: the exit command was not sent")
	}
	for {
		ev, err := wk.peer.ReadWorkerEvent(ctx)
		if err != nil {
			r.t.Fatal("fixture error: the exit command got no answer")
		}
		at := time.Now()
		r.note(func() { wk.events = append(wk.events, restartDrainTEvent{Kind: ev.Kind, At: at}) })
		if ev.Kind == gatewaytest.NativeWorkerExiting {
			return
		}
		if ev.Kind != gatewaytest.NativeWorkerRetired {
			r.t.Fatal("fixture error: the worker answered the exit command with another event")
		}
	}
}

// enteredHold waits until the supervisor entered h.
func (r *restartDrainTRun) enteredHold(h *restartDrainTHold, what string) {
	r.t.Helper()
	select {
	case <-h.entered:
	case <-time.After(restartDrainTWait):
		select {
		case <-h.entered:
		default:
			r.t.Fatalf("inconclusive: %s within %v was not established", what, restartDrainTWait)
		}
	}
}

// reportClosed waits until the supervisor closed wk's report pipe, which its report reader does once its publications
// returned: an fstat of the closed file fails with os.ErrClosed. Only NeverEligible forces and verifies that the report
// reader closes before the reap; the other rows impose no ordering between them.
func (r *restartDrainTRun) reportClosed(wk *restartDrainTWorker) {
	r.t.Helper()
	deadline := time.Now().Add(restartDrainTWait)
	for {
		_, err := wk.w.report.Stat()
		switch {
		case errors.Is(err, os.ErrClosed):
			return
		case err != nil:
			r.t.Fatal("infrastructure: the worker's report pipe could not be observed")
		case !time.Now().Before(deadline):
			r.t.Fatalf("observed: the worker's report reader did not return within %v", restartDrainTWait)
		}
		time.Sleep(restartDrainTPoll)
	}
}

// records returns the journaled records of event in append order.
func (r *restartDrainTRun) records(event string) []restartDrainTRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.recordsLocked(event)
}

func (r *restartDrainTRun) recordsLocked(event string) []restartDrainTRecord {
	var out []restartDrainTRecord
	for _, a := range r.appended {
		if a.Record.Event == event {
			out = append(out, a.Record)
		}
	}
	return out
}

// timeoutLineLocked reports whether the assembled stderr stream carries a timeout line; mu is held.
func (r *restartDrainTRun) timeoutLineLocked() bool {
	candidates, _, _ := restartDrainTTimeoutLines(r.stderrStream)
	return candidates > 0
}

// anyWrittenLocked reports whether any byte was written on any connection the supervisor dialled; mu is held.
func (r *restartDrainTRun) anyWrittenLocked() bool {
	for _, d := range r.dials {
		if d.conn != nil && len(d.conn.written) > 0 {
			return true
		}
	}
	return false
}

// restartDrainTTally is what the supervisor dialled and wrote, counted once Run has returned: the dials, split into the
// public drain's (whose context carries the row's public listener's local address) and the restart's (every other),
// every request parsed on every connection whatever its method or target, in dial order, and the connections whose
// bytes are not a sequence of whole requests or were cut.
type restartDrainTTally struct {
	Dials     int
	Public    int
	Restart   int
	Requests  []restartDrainTSent
	Malformed int
}

// restartDrainTSent is one parsed request, the dial, counted from 1, whose connection carried it, and whether that
// dial is the public drain's.
type restartDrainTSent struct {
	Dial    int
	Public  bool
	Request restartDrainTRequest
}

// tally counts what the supervisor dialled and wrote; Run must have returned.
func (r *restartDrainTRun) tally() restartDrainTTally {
	r.t.Helper()
	select {
	case <-r.done:
	default:
		r.t.Fatal("infrastructure: the row counted requests before Run returned")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := restartDrainTTally{Dials: len(r.dials)}
	for i, d := range r.dials {
		public := r.publicDialLocked(d)
		if public {
			out.Public++
		} else {
			out.Restart++
		}
		if d.conn == nil || len(d.conn.written) == 0 {
			continue
		}
		reqs, whole := restartDrainTParseAll(d.conn.written)
		if !whole || d.conn.cut {
			out.Malformed++
		}
		for _, req := range reqs {
			out.Requests = append(out.Requests, restartDrainTSent{Dial: i + 1, Public: public, Request: req})
		}
	}
	return out
}

// publicDial reports whether dial n, counted from 1, is the public drain's.
func (r *restartDrainTRun) publicDial(n int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return n >= 1 && n <= len(r.dials) && r.publicDialLocked(r.dials[n-1])
}

// publicDialLocked reports whether d's context carried the local address of the row's public listener; mu is held.
func (r *restartDrainTRun) publicDialLocked(d *restartDrainTDial) bool {
	return r.public != "" && d.local == r.public
}

// stop is a row's normal stop: it first joins the admission of every launch the row needs, then ends Run's context
// and waits for its return.
func (r *restartDrainTRun) stop() {
	r.t.Helper()
	r.joinAdmissions()
	r.requestStop()
	r.awaitRun()
}

// joinAdmissions requires that the admission of every launch the row needs has settled, its accept, pid check, ADMIT
// and READY included, and that none failed.
func (r *restartDrainTRun) joinAdmissions() {
	r.t.Helper()
	var failure error
	settled := r.await(restartDrainTWait, func() bool {
		if r.reported < len(r.failures) {
			failure, r.reported = r.failures[r.reported], r.reported+1
		}
		return r.settled >= r.o.workers || failure != nil
	})
	switch {
	case failure != nil:
		r.t.Fatal(failure)
	case !settled:
		r.t.Fatalf("inconclusive: the settled admission of every needed worker launch within %v was not established", restartDrainTWait)
	}
}

// requestStop ends Run's context; every row-initiated cancellation of Run goes through it.
func (r *restartDrainTRun) requestStop() {
	r.cancel()
}

// awaitRun waits for Run's return once its context ended or a row stopped it, and checks that it returned nil.
func (r *restartDrainTRun) awaitRun() {
	r.t.Helper()
	timer := time.NewTimer(restartDrainTRunBound)
	defer timer.Stop()
	select {
	case <-r.done:
	case <-timer.C:
		select {
		case <-r.done:
		default:
			r.t.Fatalf("infrastructure: Run did not return within %v after its context ended", restartDrainTRunBound)
		}
	}
	if r.result != nil {
		r.t.Error("observed: Run returned an error; want nil from the end of its context")
	}
}

// halt releases every hold of the row, also one registered after this point, ends Run's context and waits for its
// return. It is the row's first cleanup. The launch barrier and the exit hold of the last needed worker are not among
// these holds: only the supervisor's stop claim releases them, which on the landed stop path Run makes before it
// returns; see Launching for the limit when it never does.
func (r *restartDrainTRun) halt() {
	r.unholdOnce.Do(func() { close(r.unhold) })
	r.requestStop()
	timer := time.NewTimer(restartDrainTRunBound)
	defer timer.Stop()
	select {
	case <-r.done:
	case <-timer.C:
		select {
		case <-r.done:
		default:
			r.t.Errorf("infrastructure failure: Run did not return within %v after its context ended; the reap of its workers is unconfirmed", restartDrainTRunBound)
		}
	}
}

// endTasks wakes an admission still waiting for a launch, joins the admission within its own bound, then ends the readers and the public requests, closes every
// control connection and waits for them, bounded; a wait that times out is an infrastructure failure. Only once they
// joined does it report every retained fixture failure a row has not reported yet; on a row that is already failing
// they are reported as additional failures.
func (r *restartDrainTRun) endTasks() {
	close(r.admitWake)
	restartDrainTJoin(r.t, &r.admitting, restartDrainTWait+restartDrainTMargin, "the row's admission did not end within its own bound")
	r.endPeers()
	r.mu.Lock()
	peers := slices.Clone(r.peers)
	r.mu.Unlock()
	for _, p := range peers {
		_ = p.Close()
	}
	restartDrainTJoin(r.t, &r.tasks, restartDrainTWait, "the row's readers and public requests did not end after their context ended")
	r.mu.Lock()
	failures := slices.Clone(r.failures[r.reported:])
	r.reported = len(r.failures)
	r.mu.Unlock()
	for _, failure := range failures {
		r.t.Error(failure)
	}
}

// restartDrainTJoin waits for wg up to bound and reports an infrastructure failure, with what, when it did not end.
func restartDrainTJoin(t *testing.T, wg *sync.WaitGroup, bound time.Duration, what string) {
	joined := make(chan struct{})
	go func() {
		wg.Wait()
		close(joined)
	}()
	select {
	case <-joined:
	case <-time.After(bound):
		select {
		case <-joined:
		default:
			t.Error("infrastructure failure: " + what)
		}
	}
}

// restartDrainTToken returns a fresh control token: 32 random bytes in lowercase hexadecimal.
func restartDrainTToken(t *testing.T) string {
	t.Helper()
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}

// restartDrainTBody is a restart body that names script as the candidate.
func restartDrainTBody(t *testing.T, script string) string {
	t.Helper()
	data, err := json.Marshal(map[string]string{"script": script})
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// restartDrainTRequest is what the rows judge of one written HTTP request.
type restartDrainTRequest struct {
	Method, Target, Proto, Host string
	ContentType, Tokens         []string
	Close                       bool
	ContentLength               int64
	Body                        string
}

// restartDrainTMismatches names the fields of got that differ from want, by fixed labels only, so that no request byte
// reaches the failure output.
func restartDrainTMismatches(want, got restartDrainTRequest) []string {
	var labels []string
	for _, f := range []struct {
		label string
		equal bool
	}{
		{"method", want.Method == got.Method},
		{"target", want.Target == got.Target},
		{"protocol", want.Proto == got.Proto},
		{"host", want.Host == got.Host},
		{"content type", slices.Equal(want.ContentType, got.ContentType)},
		{"control token", slices.Equal(want.Tokens, got.Tokens)},
		{"connection close", want.Close == got.Close},
		{"content length", want.ContentLength == got.ContentLength},
		{"entity", want.Body == got.Body},
	} {
		if !f.equal {
			labels = append(labels, f.label)
		}
	}
	return labels
}

// restartDrainTParseAll reads data as consecutive HTTP requests with their entities and reports whether every byte
// belongs to one of them.
func restartDrainTParseAll(data []byte) ([]restartDrainTRequest, bool) {
	br := bufio.NewReader(bytes.NewReader(data))
	var out []restartDrainTRequest
	for {
		if _, err := br.Peek(1); errors.Is(err, io.EOF) {
			return out, true
		}
		req, err := http.ReadRequest(br)
		if err != nil {
			return out, false
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return out, false
		}
		out = append(out, restartDrainTRequest{
			Method: req.Method, Target: req.RequestURI, Proto: req.Proto, Host: req.Host, ContentType: req.Header.Values("Content-Type"),
			Tokens: req.Header.Values(restartDrainTTokenHeader), Close: req.Close, ContentLength: req.ContentLength, Body: string(body),
		})
	}
}
