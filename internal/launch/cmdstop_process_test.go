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

package launch_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// The texts of a stop, with the public port and the original record's process number filled in by the row.
const (
	cmdStopTStillRunning = "could not stop the shim supervisor on :%d (PID %d); it is still running after the stop request"
	cmdStopTNotOwned     = "could not establish the ownership of the %s on :%d (PID %d); nothing more was signalled: "
	cmdStopTChanged      = "the pid record of the %s on :%d changed since PID %d was selected; the replacement was not signalled"
	cmdStopTUnconfirmedX = "could not confirm that the %s on :%d (PID %d) exited; nothing was signalled"
	cmdStopTForeign      = "refusing to stop PID %d on :%d; it belongs to a different install root (%s), not %s"
	cmdStopTLegacy       = "refusing to stop PID %d on :%d; it is the Node model-gateway of this install, not this gateway; stop it with its own command; left the listener untouched"
	cmdStopTUnidentified = "could not confirm the owner of :%d (last observed PID %s); the owning process could not be identified as this model-gateway install; left the listener untouched"
	// cmdStopTCanceled is the whole text of the caller's own error after a plain cancellation.
	cmdStopTCanceled = "context canceled"
)

const (
	// cmdStopTObservation is the stop's observation deadline after a proven self-stop and for a supervisor whose
	// listener is closed; cmdStopTMargin is the scheduling margin a row grants above it, far below a second deadline.
	cmdStopTObservation = 30 * time.Second
	cmdStopTMargin      = 8 * time.Second
	// cmdStopTCutoff bounds how long a stop may still take after its caller ended during an observation.
	cmdStopTCutoff = 10 * time.Second
	// cmdStopTHoldUntil is how long after the self-stop exchange returned a row keeps the public port bound before
	// it releases it: most of the observation deadline.
	cmdStopTHoldUntil = 24 * time.Second
	// cmdStopTReleaseSlack is the least time a row must leave between its release of the port and the observation
	// deadline for its guardian read to fall inside that deadline; a release later than that is the fixture's miss.
	cmdStopTReleaseSlack = 2 * time.Second
	// cmdStopTSampleGap is the widest interval a row accepts between the evidence call before a closed-listener
	// wait and the wait's first sample, inside which the start of the wait's deadline must lie.
	cmdStopTSampleGap = 2 * time.Second
	// cmdStopTPoll is the step of a row's wait for an observation the kernel queues.
	cmdStopTPoll = 5 * time.Millisecond
	// cmdStopTUnwitnessed is how long after the classification's listener question a row cancels where the system
	// cannot witness the record lock's entry.
	cmdStopTUnwitnessed = 300 * time.Millisecond
)

var cmdStopTTerm, cmdStopTKill = syscall.SIGTERM.String(), syscall.SIGKILL.String()

// cmdStopTRow is one stop row: it arranges its world, runs the stop and checks what it left.
type cmdStopTRow struct {
	run func(t *testing.T, w *cmdStopTWorld)
}

func cmdStopTRunRows(t *testing.T, rows map[string]cmdStopTRow) {
	t.Helper()
	for name, row := range rows {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			row.run(t, cmdStopTNewWorld(t))
		})
	}
}

// stop runs the world's Gateway.Stop under ctx and checks the result.
func (w *cmdStopTWorld) stop(ctx context.Context, want cmdStopTWant) cmdStopTResult {
	w.t.Helper()
	res := w.run(ctx, cmdStopTWatchdog)
	w.check(res, want)
	return res
}

// cmdStopTCallerError requires exactly the caller's own error after a plain cancellation: a refusal, a report or a
// diagnostic wrapped around it is not the caller's error.
func cmdStopTCallerError(err error) string {
	if errors.Is(err, context.Canceled) && err.Error() == cmdStopTCanceled {
		return ""
	}
	return fmt.Sprintf("%v, want exactly the caller's own %q", err, cmdStopTCanceled)
}

// cmdStopTNilOrCallerError accepts what a proven self-stop whose caller ended may return beside its fixed report:
// nil, or exactly the caller's own error.
func cmdStopTNilOrCallerError(err error) string {
	if err == nil {
		return ""
	}
	return cmdStopTCallerError(err)
}

// cmdStopTMarkerError requires the failed publication of the stop marker that the row arranged: the rename of the
// staged marker onto the marker's name in state, refused because a directory with an entry holds that name.
func cmdStopTMarkerError(state string) func(error) string {
	target := filepath.Join(state, "intentionally-stopped.json")
	return func(err error) string {
		le, ok := errors.AsType[*os.LinkError](err)
		switch {
		case !ok:
			return fmt.Sprintf("%v, want the refused rename onto %s", err, target)
		case le.Op != "rename" || le.New != target:
			return fmt.Sprintf("%v, want the rename onto %s", err, target)
		case !errors.Is(le.Err, syscall.EISDIR) && !errors.Is(le.Err, syscall.ENOTEMPTY) && !errors.Is(le.Err, syscall.EEXIST):
			return fmt.Sprintf("%v, want the rename refused because a directory holds the name", err)
		}
		return ""
	}
}

// cmdStopTFenceError requires the failed open of the start fence that the row arranged: a directory at its name.
func cmdStopTFenceError(state string) func(error) string {
	target := filepath.Join(state, "worker-start.lock")
	return func(err error) string {
		pe, ok := errors.AsType[*fs.PathError](err)
		if !ok || pe.Op != "open" || pe.Path != target || !errors.Is(pe.Err, syscall.EISDIR) {
			return fmt.Sprintf("%v, want the open of %s refused because it is a directory", err, target)
		}
		return ""
	}
}

// atSample runs do inside the nth identity sample of pid, before that sample is answered, and records that the
// planted change was made. The point is not taken on the ordinal alone: the sample must stand on the side of the
// request event of component's process pid that afterRequest names, and, when listenerCalls is not negative, after
// exactly that many questions about the public port's listener, which is how many the classification asks. A sample
// that stands elsewhere is not acted on and the row reports itself inconclusive. Hooks for several samples may be
// installed; each runs once.
func (w *cmdStopTWorld) atSample(name string, pid, nth int, component string, afterRequest bool, listenerCalls int, do func()) {
	planted := w.hook(name)
	h := w.host
	h.mu.Lock()
	defer h.mu.Unlock()
	previous := h.onIdentity
	h.onIdentity = func(p, n int) {
		if previous != nil {
			previous(p, n)
		}
		if p != pid || n != nth {
			return
		}
		events, err := w.events()
		if err != nil {
			w.fire(planted, fmt.Sprintf("the journal could not be read to place sample %d of PID %d: %v", nth, pid, err))
			return
		}
		requested := false
		for _, e := range events {
			if e.Event == "stop-"+component+"-stop-requested" && e.Child != nil && e.Child.PID == pid {
				requested = true
			}
		}
		if requested != afterRequest {
			w.fire(planted, fmt.Sprintf("sample %d of PID %d came with its request event journaled = %v, want %v", nth, pid, requested, afterRequest))
			return
		}
		if got := h.listenerCalls(w.port); listenerCalls >= 0 && got != listenerCalls {
			w.fire(planted, fmt.Sprintf("sample %d of PID %d came after %d listener question(s) about the public port, want %d", nth, pid, got, listenerCalls))
			return
		}
		do()
		w.fire(planted, "")
	}
}

// unidentifiedHolder makes the public port's holder a process no record of this root names.
func (w *cmdStopTWorld) unidentifiedHolder() {
	w.holder(cmdStopTHolderPID, "/usr/sbin/other-daemon", "--serve")
}

// requireExchanges requires that the stop entered the self-stop exchange calls times and that the listener received
// posts stop requests, counted before its dispatcher saw them.
func (w *cmdStopTWorld) requireExchanges(gw *cmdStopTGateway, calls, posts int) {
	w.t.Helper()
	n, _ := w.selfStopCalls()
	_, got, _ := gw.counts()
	if n != calls || got != posts {
		w.t.Errorf("the stop entered the self-stop exchange %d time(s) and the listener received %d stop request(s), want %d and %d", n, got, calls, posts)
	}
}

// openedSince reports, where the system can observe it, whether the stop opened name since the watch was last
// drained. It consumes the watch, so a row calls it at once after Stop returned, before any read of its own.
func cmdStopTOpenedSince(t *testing.T, watch *cmdStopTOpenWatch, name, what string) {
	t.Helper()
	seen, decided, err := watch.opened(name)
	switch {
	case err != nil:
		t.Errorf("open observation: %v", err)
	case !decided:
		t.Logf("not decided here: this system has no open observation, so whether the stop made at least one matching open of %s %s is not decided by this row", name, what)
	case !seen:
		t.Errorf("the watch saw no open of %s, want at least one matching open %s", name, what)
	default:
		t.Logf("the watch saw at least one matching open of %s %s; which operation opened it and whether it completed inside the deadline are not observed", name, what)
	}
}

func TestOwnershipMatrix(t *testing.T) { cmdStopTOwnershipMatrix(t) }

// cmdStopTOwnershipMatrix runs the stop against each class of the public port's holder.
func cmdStopTOwnershipMatrix(t *testing.T) {
	cmdStopTRunRows(t, map[string]cmdStopTRow{
		// Catches a stop that signals the port's holder without a record of this root, that drops the refusal or the
		// foreign root from its output, or that removes the stop marker after a refusal. The holder is a live
		// stand-in, so a signal sent to its number by any route ends it.
		"error: a holder from another install root is refused on output and survives": {run: func(t *testing.T, w *cmdStopTWorld) {
			decoy := cmdStopTStartDecoy(t)
			w.holder(decoy.pid(), "/usr/bin/node", cmdStopTOtherRoot+"/bin/model-gateway.js", "serve-shim")
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenA)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenB)
			text := fmt.Sprintf(cmdStopTForeign, decoy.pid(), w.port, cmdStopTOtherRoot, cmdStopTThisRoot)
			w.stop(t.Context(), cmdStopTWant{text: text, output: "model-gateway: " + text + ".\n", records: map[string]procinfo.Record{"shim": shim, "proxy": proxy}})
			decoy.survived(t)
		}},
		// Catches a stop that treats this install's Node gateway as its own supervisor.
		"error: this install's Node gateway is refused on output": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.holder(cmdStopTHolderPID, "/usr/bin/node", cmdStopTThisRoot+"/bin/model-gateway.js", "serve-shim")
			text := fmt.Sprintf(cmdStopTLegacy, cmdStopTHolderPID, w.port)
			w.stop(t.Context(), cmdStopTWant{text: text, output: "model-gateway: " + text + ".\n"})
		}},
		// Catches a bound port without a resolved holder that is stopped, not refused, or refused without its journal
		// entry, when no control token exists.
		"error: a bound port without an identified holder is refused and journaled": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.host.hold(w.port, procinfo.Listener{State: procinfo.ListenerUnresolved})
			text := fmt.Sprintf(cmdStopTUnidentified, w.port, "unknown")
			w.stop(t.Context(), cmdStopTWant{text: text, output: "model-gateway: " + text + ".\n", journal: []cmdStopTEvent{cmdStopTOwnerUnknown()}})
		}},
		// Catches the source's order (worker first), a stop of the port's holder outside the classified record, and a
		// request event missing, out of order, or not immediately before its own delivery.
		"success: this root's supervisor, worker and proxy are stopped in that order": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.running("guardian", cmdStopTGuardianPID, cmdStopTTokenA)
			w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			w.stop(t.Context(), cmdStopTWant{
				journal: []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID), cmdStopTRequested("shim", cmdStopTShimPID), cmdStopTRequested("proxy", cmdStopTProxyPID)},
				signals: []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}, {cmdStopTShimPID, cmdStopTTerm}, {cmdStopTProxyPID, cmdStopTTerm}},
			})
		}},
		// Catches a guardian record of a gone supervisor on a free port that fails the stop, is signalled, gets a
		// request event, or is left in place, and a worker or proxy skipped after it.
		"success: a gone supervisor's record on a free port is retired and the worker and proxy are stopped": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.gone("guardian", cmdStopTGuardianPID, cmdStopTTokenA)
			w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			w.stop(t.Context(), cmdStopTWant{
				journal: []cmdStopTEvent{cmdStopTRequested("shim", cmdStopTShimPID), cmdStopTRequested("proxy", cmdStopTProxyPID)},
				signals: []cmdStopTSignal{{cmdStopTShimPID, cmdStopTTerm}, {cmdStopTProxyPID, cmdStopTTerm}},
			})
		}},
		// Catches a stop that asks for anything, or journals a request, when none of the three records exists and
		// nothing holds the port: no role is sent a request and no request event is written.
		"success: nothing recorded and nothing on the port asks for no stop at all": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.stop(t.Context(), cmdStopTWant{})
		}},
	})
}

func TestStopSelfWithoutRecord(t *testing.T) {
	cmdStopTRunRows(t, map[string]cmdStopTRow{
		// Catches a stop that attempts the exchange without a token, signals the holder, prints the refusal on one
		// stream only, or does not journal the refusal.
		"error: without a control token the holder is refused on output and journaled": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			gw := &cmdStopTGateway{}
			w.serveGateway(w.otherToken(), cmdStopTHolderPID, gw)
			text := fmt.Sprintf(cmdStopTUnidentified, w.port, strconv.Itoa(cmdStopTHolderPID))
			w.stop(t.Context(), cmdStopTWant{text: text, output: "model-gateway: " + text + ".\n", journal: []cmdStopTEvent{cmdStopTOwnerUnknown()}})
			w.requireExchanges(gw, 0, 0)
			if identities, _, _ := gw.counts(); identities != 0 {
				t.Errorf("the listener got %d identity challenge(s), want none without a token", identities)
			}
		}},
		// Catches a refusal that does not name the process the listener's health reports, the token sent before the
		// proof, a stop request to a listener that did not prove itself, and a signal to the reported process, which
		// is a live stand-in.
		"error: a listener that cannot prove this root's token is refused with the process its health reports, which survives": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			w.token()
			decoy := cmdStopTStartDecoy(t)
			gw := &cmdStopTGateway{}
			var tokenMu sync.Mutex
			var sawToken bool
			gw.before = func(r *http.Request) {
				if r.Header.Get("X-Model-Gateway-Control-Token") != "" {
					tokenMu.Lock()
					sawToken = true
					tokenMu.Unlock()
				}
			}
			w.serveGateway(w.otherToken(), decoy.pid(), gw)
			text := fmt.Sprintf(cmdStopTUnidentified, w.port, strconv.Itoa(decoy.pid()))
			w.stop(t.Context(), cmdStopTWant{text: text, output: "model-gateway: " + text + ".\n", journal: []cmdStopTEvent{cmdStopTOwnerUnknown()}})
			w.requireExchanges(gw, 1, 0)
			if identities, _, health := gw.counts(); identities != 1 || health != 1 {
				t.Errorf("the listener got %d identity challenge(s) and %d health request(s), want 1 and 1", identities, health)
			}
			tokenMu.Lock()
			if sawToken {
				t.Errorf("the control token reached a listener that did not prove itself")
			}
			tokenMu.Unlock()
			decoy.survived(t)
		}},
		// Catches `stopped` or a success after an acknowledged self-stop, a line on Output, a second exchange or stop
		// request while the listener still answers, and a signal on the port's or the health's evidence.
		"error: an acknowledged self-stop is reported as completion unconfirmed": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			gw := &cmdStopTGateway{onStop: w.releaseAfter(cmdStopTRetryWindow)}
			w.serveGateway(w.token(), cmdStopTHolderPID, gw)
			w.stop(t.Context(), cmdStopTWant{text: cmdStopTUnconfirmed})
			w.requireExchanges(gw, 1, 1)
			if _, calls := w.selfStopCalls(); len(calls) == 1 && calls[0].err != nil {
				t.Errorf("inconclusive: the exchange returned %v, want an acknowledged stop", calls[0].err)
			}
		}},
		// Catches a proven but unacknowledged self-stop that is repeated while the listener still answers, reported as
		// a refusal or failure, or reported as stopped.
		"error: a proven self-stop without an acknowledgment is reported as completion unconfirmed": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			release := w.releaseAfter(cmdStopTRetryWindow)
			gw := &cmdStopTGateway{onStop: func() {
				release()
				panic(http.ErrAbortHandler)
			}}
			w.serveGateway(w.token(), cmdStopTHolderPID, gw)
			w.stop(t.Context(), cmdStopTWant{text: cmdStopTUnconfirmed})
			w.requireExchanges(gw, 1, 1)
			if _, calls := w.selfStopCalls(); len(calls) == 1 && !errors.Is(calls[0].err, ownership.ErrStopUnacknowledged) {
				t.Errorf("inconclusive: the exchange returned %v, want an unacknowledged stop", calls[0].err)
			}
		}},
		// Catches a caller that ended before the proof and gets a refusal, a journal entry, the unconfirmed report or
		// a diagnostic around its error instead of its own error.
		"error: a caller that ends before the proof gets its own error": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			gw := &cmdStopTGateway{}
			ended := w.hook("cancel at the identity challenge")
			gw.before = func(r *http.Request) {
				if r.URL.Path == "/internal/identity" {
					cancel()
					w.fire(ended, "")
					cmdStopTAwaitClientGone(r)
				}
			}
			w.serveGateway(w.token(), cmdStopTHolderPID, gw)
			w.stop(ctx, cmdStopTWant{errMatch: cmdStopTCallerError})
			w.requireExchanges(gw, 1, 0)
		}},
		// Catches a caller that ended when an acknowledged exchange returned and gets its own error instead of the
		// fixed report, or whose stop goes on observing.
		"error: a caller that ends when an acknowledged self-stop returns still gets the unconfirmed report and nothing more": {run: func(t *testing.T, w *cmdStopTWorld) {
			cmdStopTCancelAtReturn(t, w, true)
		}},
		// The same for a proven stop that was not acknowledged.
		"error: a caller that ends when an unacknowledged proven self-stop returns still gets the unconfirmed report and nothing more": {run: func(t *testing.T, w *cmdStopTWorld) {
			cmdStopTCancelAtReturn(t, w, false)
		}},
		// Catches an observation after an acknowledged proof that goes on, or changes the report, once the caller
		// ended at one of its dials: the port stays bound, so only the caller's end can end it before its deadline.
		"error: a caller that ends at an observation dial after an acknowledged self-stop gets the unconfirmed report at once": {run: func(t *testing.T, w *cmdStopTWorld) {
			cmdStopTCancelAtDial(t, w, true)
		}},
		// The same for a proven stop that was not acknowledged.
		"error: a caller that ends at an observation dial after an unacknowledged proven self-stop gets the unconfirmed report at once": {run: func(t *testing.T, w *cmdStopTWorld) {
			cmdStopTCancelAtDial(t, w, false)
		}},
	})
}

// cmdStopTExchangeOutcome reports why err is not the exchange outcome the row arranged, or the empty string.
func cmdStopTExchangeOutcome(err error, acknowledged bool) string {
	switch {
	case acknowledged && err != nil:
		return fmt.Sprintf("the exchange returned %v, want an acknowledged stop", err)
	case !acknowledged && !errors.Is(err, ownership.ErrStopUnacknowledged):
		return fmt.Sprintf("the exchange returned %v, want an unacknowledged stop", err)
	}
	return ""
}

// cmdStopTSelfStopGateway serves a self-stop fixture with this root's token whose stop is acknowledged or, when
// acknowledged is false, aborted after its action ran. With releaseAfter above zero the port is released that long
// after the action; otherwise it stays bound. onConn, when not nil, runs for every accepted connection.
func cmdStopTSelfStopGateway(w *cmdStopTWorld, acknowledged bool, releaseAfter time.Duration, onConn func()) *cmdStopTGateway {
	w.unidentifiedHolder()
	release := func() {}
	if releaseAfter > 0 {
		release = w.releaseAfter(releaseAfter)
	}
	gw := &cmdStopTGateway{onStop: func() {
		release()
		if !acknowledged {
			panic(http.ErrAbortHandler)
		}
	}, onConn: onConn}
	w.serveGateway(w.token(), cmdStopTHolderPID, gw)
	return gw
}

// cmdStopTCancelAtReturn ends the caller in the instant the self-stop exchange returned the arranged outcome. The
// listener keeps the port bound through the retry window, so that a repeated exchange or an observation would still
// reach it.
func cmdStopTCancelAtReturn(t *testing.T, w *cmdStopTWorld, acknowledged bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	gw := cmdStopTSelfStopGateway(w, acknowledged, cmdStopTRetryWindow, nil)
	ended := w.hook("cancel when the self-stop exchange returns")
	var mu sync.Mutex
	var cancelAt time.Time
	w.onSelfStop = func(err error) {
		if why := cmdStopTExchangeOutcome(err, acknowledged); why != "" {
			w.fire(ended, why)
			return
		}
		mu.Lock()
		cancelAt = time.Now()
		mu.Unlock()
		cancel()
		w.fire(ended, "")
	}
	res := w.stop(ctx, cmdStopTWant{text: cmdStopTUnconfirmed, errMatch: cmdStopTNilOrCallerError})
	w.requireExchanges(gw, 1, 1)
	mu.Lock()
	defer mu.Unlock()
	if cancelAt.IsZero() {
		return
	}
	t.Logf("not decided by this row: whether the stop began a dial after its caller ended; the listener sees when it accepts a connection, not when a dial began")
	if late := w.host.after(cancelAt, 0); len(late) != 0 {
		t.Errorf("the stop made %d evidence call(s) after its caller ended, want none: %+v", len(late), late)
	}
	if took := res.returned.Sub(cancelAt); took > cmdStopTCutoff {
		t.Errorf("Stop returned %v after its caller ended, want at most %v", took, cmdStopTCutoff)
	}
}

// cmdStopTCancelAtDial ends the caller when the listener accepts the first connection made after the self-stop
// exchange returned the arranged outcome: the observation's dial. The port stays bound.
func cmdStopTCancelAtDial(t *testing.T, w *cmdStopTWorld, acknowledged bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ended := w.hook("cancel at the first observation dial")
	var mu sync.Mutex
	var cancelAt time.Time
	gw := cmdStopTSelfStopGateway(w, acknowledged, 0, func() {
		n, calls := w.selfStopCalls()
		if n != 1 || len(calls) != 1 {
			// The exchange has not returned: this is its own connection.
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if !cancelAt.IsZero() {
			return
		}
		if why := cmdStopTExchangeOutcome(calls[0].err, acknowledged); why != "" {
			w.fire(ended, why)
			return
		}
		cancelAt = time.Now()
		cancel()
		w.fire(ended, "")
	})
	res := w.stop(ctx, cmdStopTWant{text: cmdStopTUnconfirmed, errMatch: cmdStopTNilOrCallerError})
	w.requireExchanges(gw, 1, 1)
	mu.Lock()
	defer mu.Unlock()
	if cancelAt.IsZero() {
		return
	}
	t.Logf("not decided by this row: whether the stop began a dial after its caller ended; the listener sees when it accepts a connection, not when a dial began")
	if late := w.host.after(cancelAt, 0); len(late) != 0 {
		t.Errorf("the stop made %d evidence call(s) after its caller ended, want none: %+v", len(late), late)
	}
	if took := res.returned.Sub(cancelAt); took > cmdStopTCutoff {
		t.Errorf("Stop returned %v after its caller ended, want at most %v", took, cmdStopTCutoff)
	}
}

// cmdStopTAwaitClientGone holds a request until its client closed the connection, or for at most the fixture's
// bound; it sends no answer.
func cmdStopTAwaitClientGone(r *http.Request) {
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-r.Context().Done():
	case <-timer.C:
	}
}

func TestStopAfterAcknowledgedSelfStop(t *testing.T) {
	// replacement publishes, inside the stop action, a guardian record of another live supervisor, removes the
	// store's decimal mirror of it and, unless stale is empty, puts a stale mirror of the fixture's own in its place.
	// The watch is drained afterwards, so that it answers only for opens that follow; the port is then released.
	replacement := func(w *cmdStopTWorld, stale string) (procinfo.Record, *cmdStopTOpenWatch, func() cmdStopTMirror) {
		w.unidentifiedHolder()
		watch := cmdStopTWatchOpens(w.t, w.state)
		r := w.record("guardian", cmdStopTReplacementPID, cmdStopTTokenB)
		planted := w.hook("publish a replacement guardian and alter its mirror inside the stop action")
		var mu sync.Mutex
		var mirror cmdStopTMirror
		gw := &cmdStopTGateway{onStop: func() {
			defer w.release()
			if err := w.publishRecord("guardian", r); err != nil {
				w.fire(planted, fmt.Sprintf("publish the replacement: %v", err))
				return
			}
			p := w.live(r)
			p.port = 0
			w.host.add(p)
			m, err := w.replaceMirror(r.PID, stale)
			if err != nil {
				w.fire(planted, err.Error())
				return
			}
			mu.Lock()
			mirror = m
			mu.Unlock()
			if err := watch.drain(); err != nil {
				w.fire(planted, fmt.Sprintf("drain the open watch: %v", err))
				return
			}
			w.fire(planted, "")
		}}
		w.serveGateway(w.token(), cmdStopTHolderPID, gw)
		return r, watch, func() cmdStopTMirror {
			mu.Lock()
			defer mu.Unlock()
			return mirror
		}
	}
	cmdStopTRunRows(t, map[string]cmdStopTRow{
		// Catches an acknowledged self-stop beside an unrecorded child of this install reported as stopped or as a
		// success, and a signal to that child.
		"error: a supervisor that shut down cleanly beside an unrecorded child is still reported unconfirmed": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			w.host.add(&cmdStopTProc{id: procinfo.Identity{PID: cmdStopTChildPID, ParentPID: 1, Argv: []string{cmdStopTExe, "serve-worker"}, Birth: cmdStopTBirth, StartToken: cmdStopTTokenA}})
			gw := &cmdStopTGateway{onStop: w.release}
			w.serveGateway(w.token(), cmdStopTHolderPID, gw)
			w.stop(t.Context(), cmdStopTWant{text: cmdStopTUnconfirmed})
			w.requireExchanges(gw, 1, 1)
		}},
		// Catches a proxy record left by an incomplete shutdown that the stop adopts, signals or removes after the
		// proof.
		"error: a proxy record left after an acknowledged self-stop is neither signalled nor removed": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenB)
			gw := &cmdStopTGateway{onStop: w.release}
			w.serveGateway(w.token(), cmdStopTHolderPID, gw)
			w.stop(t.Context(), cmdStopTWant{text: cmdStopTUnconfirmed, records: map[string]procinfo.Record{"proxy": proxy}})
			w.requireExchanges(gw, 1, 1)
		}},
		// Catches a post-proof guardian read that repairs the decimal mirror, a replacement guardian that is adopted,
		// signalled or removed, and, where opens can be observed, a stop that never enters its guardian read.
		"error: a replacement guardian published after the proof keeps its absent mirror": {run: func(t *testing.T, w *cmdStopTWorld) {
			r, watch, mirror := replacement(w, "")
			res := w.run(t.Context(), cmdStopTWatchdog)
			w.requireReturned(res)
			cmdStopTOpenedSince(t, watch, "guardian.pid.json", "for its guardian read after the port was released")
			w.check(res, cmdStopTWant{text: cmdStopTUnconfirmed, records: map[string]procinfo.Record{"guardian": r}})
			w.verifyMirror(mirror())
		}},
		// The same with a stale mirror, whose file and bytes must stay as the fixture left them.
		"error: a replacement guardian published after the proof keeps its stale mirror": {run: func(t *testing.T, w *cmdStopTWorld) {
			r, watch, mirror := replacement(w, "1900000099")
			res := w.run(t.Context(), cmdStopTWatchdog)
			w.requireReturned(res)
			cmdStopTOpenedSince(t, watch, "guardian.pid.json", "for its guardian read after the port was released")
			w.check(res, cmdStopTWant{text: cmdStopTUnconfirmed, records: map[string]procinfo.Record{"guardian": r}})
			w.verifyMirror(mirror())
		}},
		// Catches a second observation budget after the proof: the port stays bound for most of the deadline, counted
		// from the return of the exchange, and the guardian read then waits on a held record lock. The stop must end at
		// the original deadline with the fixed line, and, where opens can be observed, must have entered the read.
		"error: a guardian read that waits past the observation deadline ends the stop at that deadline": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			watch := cmdStopTWatchOpens(t, w.state)
			returned := make(chan struct{}, 1)
			w.onSelfStop = func(error) {
				select {
				case returned <- struct{}{}:
				default:
				}
			}
			gw := &cmdStopTGateway{}
			w.serveGateway(w.token(), cmdStopTHolderPID, gw)
			call := w.begin(t.Context())
			watchdog := time.NewTimer(cmdStopTWatchdog)
			defer watchdog.Stop()
			select {
			case <-returned:
			case <-call.finished:
				t.Fatalf("Stop returned (%q, %v) before its self-stop exchange returned", call.result.text, call.result.err)
			case <-watchdog.C:
				t.Fatalf("inconclusive: the self-stop exchange did not return within %v", cmdStopTWatchdog)
			}
			_, calls := w.selfStopCalls()
			if len(calls) != 1 || calls[0].err != nil {
				t.Fatalf("inconclusive: the exchange returned %+v, want one acknowledged stop", calls)
			}
			anchor := calls[0].returned
			hold := time.NewTimer(time.Until(anchor.Add(cmdStopTHoldUntil)))
			defer hold.Stop()
			select {
			case <-call.finished:
				t.Fatalf("Stop returned (%q, %v) %v after the exchange while the port was still bound, want it to observe until the release", call.result.text, call.result.err, call.result.returned.Sub(anchor))
			case <-hold.C:
			}
			release := w.lockRecords()
			if err := watch.drain(); err != nil {
				t.Fatalf("fixture error: drain the open watch: %v", err)
			}
			w.release()
			if late := time.Since(anchor); late > cmdStopTObservation-cmdStopTReleaseSlack {
				t.Fatalf("inconclusive: the fixture released the port %v after the exchange returned, too close to the %v deadline to place the guardian read inside it", late, cmdStopTObservation)
			}
			res := call.wait(cmdStopTLongWatchdog)
			w.requireReturned(res)
			cmdStopTOpenedSince(t, watch, "process-records.lock", "for its guardian read after the port was released")
			release()
			w.check(res, cmdStopTWant{text: cmdStopTUnconfirmed})
			w.requireExchanges(gw, 1, 1)
			if limit := anchor.Add(cmdStopTObservation + cmdStopTMargin); res.returned.After(limit) {
				t.Errorf("Stop returned %v after the exchange returned, want at most %v: one deadline of %v from that return", res.returned.Sub(anchor), cmdStopTObservation+cmdStopTMargin, cmdStopTObservation)
			}
		}},
	})
}

func TestStopRefusalsAndFailures(t *testing.T) {
	ours := func(w *cmdStopTWorld) (guardian, shim, proxy procinfo.Record) {
		return w.running("guardian", cmdStopTGuardianPID, cmdStopTTokenA), w.running("shim", cmdStopTShimPID, cmdStopTTokenB), w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
	}
	cmdStopTRunRows(t, map[string]cmdStopTRow{
		// Catches a stop marker published without the start fence: while another holder keeps the fence until the
		// caller's deadline, nothing may be published and nothing classified. Where opens can be observed, the stop
		// must also have attempted the fence.
		"error: no stop marker is published while another holder keeps the start fence": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian, shim, proxy := ours(w)
			fence, err := lifecycle.NewStartFence(w.state)
			if err != nil {
				t.Fatal(err)
			}
			acquireCtx, acquireCancel := context.WithTimeout(t.Context(), cmdStopTFixtureLockLimit)
			held, err := fence.Acquire(acquireCtx)
			acquireCancel()
			if err != nil {
				t.Fatalf("fixture error: take the start fence within %v: %v", cmdStopTFixtureLockLimit, err)
			}
			// Idempotent and registered at once, so that the fence is given up however the row ends.
			releaseFence := sync.OnceValue(held)
			t.Cleanup(func() {
				if err := releaseFence(); err != nil {
					t.Errorf("release the row's fence: %v", err)
				}
			})
			watch := cmdStopTWatchOpens(t, w.state)
			ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
			defer cancel()
			res := w.run(ctx, cmdStopTWatchdog)
			w.requireReturned(res)
			cmdStopTOpenedSince(t, watch, "worker-start.lock", "to take the start fence")
			if err := releaseFence(); err != nil {
				t.Errorf("release the row's fence: %v", err)
			}
			w.check(res, cmdStopTWant{errIs: context.DeadlineExceeded, markerAbsent: true, noEvidence: true, records: map[string]procinfo.Record{"guardian": guardian, "shim": shim, "proxy": proxy}})
		}},
		// Catches a start fence that cannot be taken and is ignored: the stop must fail with the fence's error before
		// anything is published or classified, and the fixture's directory at the fence's name stays as it was.
		"error: a start fence that cannot be taken fails the stop before anything is published": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian, shim, proxy := ours(w)
			plant := w.plant("worker-start.lock", map[string]string{"kept": "fixture entry"})
			res := w.run(t.Context(), cmdStopTWatchdog)
			w.check(res, cmdStopTWant{errMatch: cmdStopTFenceError(w.state), markerAbsent: true, noEvidence: true, plantedFence: plant, records: map[string]procinfo.Record{"guardian": guardian, "shim": shim, "proxy": proxy}})
		}},
		// Catches a stop marker that could not be published and a stop that goes on regardless or fails with another
		// error, and a fence that stays held after that failure; the fixture's directory at the marker's name stays as
		// it was.
		"error: a stop marker that cannot be published fails the stop and releases the fence": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian, shim, proxy := ours(w)
			plant := w.plant("intentionally-stopped.json", map[string]string{"kept": "fixture entry"})
			res := w.run(t.Context(), cmdStopTWatchdog)
			w.check(res, cmdStopTWant{errMatch: cmdStopTMarkerError(w.state), noEvidence: true, plantedMarker: plant, records: map[string]procinfo.Record{"guardian": guardian, "shim": shim, "proxy": proxy}})
		}},
		// Catches a failed stop of the supervisor followed by stops of the worker or proxy, and a failure text other
		// than the still-running one for a supervisor confirmed running after the kill.
		"error: a supervisor still running after the kill fails the stop before the worker and proxy": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian, shim, proxy := ours(w)
			w.host.mu.Lock()
			w.host.procs[cmdStopTGuardianPID].stubborn = true
			w.host.mu.Unlock()
			w.stop(t.Context(), cmdStopTWant{
				text:    fmt.Sprintf(cmdStopTStillRunning, w.port, cmdStopTGuardianPID),
				journal: []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID)},
				signals: []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}, {cmdStopTGuardianPID, cmdStopTKill}},
				records: map[string]procinfo.Record{"guardian": guardian, "shim": shim, "proxy": proxy},
			})
		}},
		// Catches a worker whose ownership is not established reported as still running, under the supervisor's
		// name, with another detail than the stop primitive's, or followed by a stop of the proxy.
		"error: a worker whose ownership is not established fails the stop with the worker's text": {run: func(t *testing.T, w *cmdStopTWorld) {
			_, shim, proxy := ours(w)
			w.host.mu.Lock()
			w.host.procs[cmdStopTShimPID].id.Argv = []string{cmdStopTExe, "serve-worker", "--other"}
			w.host.mu.Unlock()
			w.stop(t.Context(), cmdStopTWant{
				text:    fmt.Sprintf(cmdStopTNotOwned, "request worker", w.port, cmdStopTShimPID) + fmt.Sprintf("process ownership not established: process %d of record shim: the live process runs another command line", cmdStopTShimPID),
				journal: []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID), cmdStopTRequested("shim", cmdStopTShimPID)},
				signals: []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}},
				records: map[string]procinfo.Record{"shim": shim, "proxy": proxy},
			})
		}},
		// Catches a worker record of a gone process that fails the stop, gets a request event or a stop request, or
		// is left in place.
		"success: a gone worker's record is retired without a request and the proxy is still stopped": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.running("guardian", cmdStopTGuardianPID, cmdStopTTokenA)
			w.gone("shim", cmdStopTShimPID, cmdStopTTokenB)
			w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			w.stop(t.Context(), cmdStopTWant{
				journal: []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID), cmdStopTRequested("proxy", cmdStopTProxyPID)},
				signals: []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}, {cmdStopTProxyPID, cmdStopTTerm}},
			})
		}},
		// Catches a worker record removed after its last owned sample, just before the check that precedes the
		// signal, reported as unowned although a further sample proves the worker gone: no signal, no failure, and the
		// proxy is still stopped. The removal is placed at the worker's third sample, after its request event: the
		// stop's one preliminary sample and the stop primitive's two decision samples.
		"success: a worker record removed after its last sample is proven gone and the proxy is still stopped": {run: func(t *testing.T, w *cmdStopTWorld) {
			_, shim, _ := ours(w)
			w.atSample("remove the worker record at its last decision sample", cmdStopTShimPID, 3, "shim", true, -1, func() {
				if err := w.removeRecord("shim", shim); err != nil {
					t.Errorf("fixture error: remove the worker record: %v", err)
				}
				w.host.exitAfterSample(cmdStopTShimPID)
			})
			w.stop(t.Context(), cmdStopTWant{
				journal: []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID), cmdStopTRequested("shim", cmdStopTShimPID), cmdStopTRequested("proxy", cmdStopTProxyPID)},
				signals: []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}, {cmdStopTProxyPID, cmdStopTTerm}},
			})
		}},
		// Catches a worker record that vanished between its selection and the stop primitive's read, reported as
		// unowned although a second sample proves the worker gone.
		"success: a worker record that vanished after its selection is proven gone and the proxy is still stopped": {run: func(t *testing.T, w *cmdStopTWorld) {
			_, shim, _ := ours(w)
			w.atSample("remove the worker record at its preliminary sample", cmdStopTShimPID, 1, "shim", false, -1, func() {
				if err := w.removeRecord("shim", shim); err != nil {
					t.Errorf("fixture error: remove the worker record: %v", err)
				}
				w.host.exitAfterSample(cmdStopTShimPID)
			})
			w.stop(t.Context(), cmdStopTWant{
				journal: []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID), cmdStopTRequested("shim", cmdStopTShimPID), cmdStopTRequested("proxy", cmdStopTProxyPID)},
				signals: []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}, {cmdStopTProxyPID, cmdStopTTerm}},
			})
		}},
		// Catches a stop retried against a replacement worker that was published after the selected record vanished:
		// the original worker is proven gone, the replacement is neither signalled nor removed.
		"success: a replacement worker published after the selected record vanished is not stopped in its place": {run: func(t *testing.T, w *cmdStopTWorld) {
			_, shim, _ := ours(w)
			replacement := w.record("shim", cmdStopTReplacementPID, cmdStopTTokenA)
			w.atSample("remove the worker record at its preliminary sample", cmdStopTShimPID, 1, "shim", false, -1, func() {
				if err := w.removeRecord("shim", shim); err != nil {
					t.Errorf("fixture error: remove the worker record: %v", err)
				}
				w.host.exitAfterSample(cmdStopTShimPID)
			})
			w.atSample("publish a replacement worker at the sample that follows the refused stop", cmdStopTShimPID, 2, "shim", true, -1, func() {
				if err := w.publishRecord("shim", replacement); err != nil {
					t.Errorf("fixture error: publish the replacement worker: %v", err)
				}
				w.host.add(w.live(replacement))
			})
			w.stop(t.Context(), cmdStopTWant{
				journal: []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID), cmdStopTRequested("shim", cmdStopTShimPID), cmdStopTRequested("proxy", cmdStopTProxyPID)},
				signals: []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}, {cmdStopTProxyPID, cmdStopTTerm}},
				records: map[string]procinfo.Record{"shim": replacement},
			})
		}},
		// Catches a supervisor off the port that removes its own record and exits during the closed-listener wait
		// and is reported as still running, signalled, or given a request event.
		"success: an unowned supervisor that retires its own record during the wait is not reported as running": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian := w.offPort(cmdStopTGuardianPID, cmdStopTTokenA)
			w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			w.atSample("remove the supervisor record at the second sample of the closed-listener wait", cmdStopTGuardianPID, 2, "supervisor", false, 1, func() {
				if err := w.removeRecord("guardian", guardian); err != nil {
					t.Errorf("fixture error: remove the supervisor record: %v", err)
				}
				w.host.exitAfterSample(cmdStopTGuardianPID)
			})
			w.stop(t.Context(), cmdStopTWant{
				journal: []cmdStopTEvent{cmdStopTRequested("shim", cmdStopTShimPID), cmdStopTRequested("proxy", cmdStopTProxyPID)},
				signals: []cmdStopTSignal{{cmdStopTShimPID, cmdStopTTerm}, {cmdStopTProxyPID, cmdStopTTerm}},
			})
		}},
		// Catches a replacement supervisor record that appears during the closed-listener wait and is signalled,
		// removed, or reported with anything but the changed-record text.
		"error: a replacement supervisor record that appears during the closed-listener wait is not signalled": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.offPort(cmdStopTGuardianPID, cmdStopTTokenA)
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			replacement := w.record("guardian", cmdStopTReplacementPID, cmdStopTTokenB)
			w.atSample("publish a replacement supervisor at the second sample of the closed-listener wait", cmdStopTGuardianPID, 2, "supervisor", false, 1, func() {
				if err := w.publishRecord("guardian", replacement); err != nil {
					t.Errorf("fixture error: publish the replacement supervisor: %v", err)
				}
				p := w.live(replacement)
				p.port = 0
				w.host.add(p)
				w.host.exitAfterSample(cmdStopTGuardianPID)
			})
			w.stop(t.Context(), cmdStopTWant{
				text:    fmt.Sprintf(cmdStopTChanged, "shim supervisor", w.port, cmdStopTGuardianPID),
				records: map[string]procinfo.Record{"guardian": replacement, "shim": shim, "proxy": proxy},
			})
		}},
		// Catches a successful sample without a start token taken as proof that a supervisor off the port is gone, a
		// wait whose deadline is not the specified one, and a wait that gives up before its deadline: the result is
		// the unconfirmed exit, with nothing signalled and the record kept. The deadline is the one the wait's own
		// samples carry; how often the wait samples is left to the signed helper rows.
		"error: an unowned supervisor sampled only without a start token is reported unconfirmed and kept": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian := w.offPort(cmdStopTGuardianPID, cmdStopTTokenA)
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			w.host.setTokenless(cmdStopTGuardianPID)
			res := w.run(t.Context(), cmdStopTLongWatchdog)
			w.check(res, cmdStopTWant{
				text:    fmt.Sprintf(cmdStopTUnconfirmedX, "shim supervisor", w.port, cmdStopTGuardianPID),
				records: map[string]procinfo.Record{"guardian": guardian, "shim": shim, "proxy": proxy},
			})
			cmdStopTCheckWaitDeadline(t, w.host.callLog(), cmdStopTGuardianPID, res.returned)
		}},
	})
}

// cmdStopTCheckWaitDeadline checks the closed-listener wait's deadline as its samples of pid carry it. The wait's
// samples are the identity samples of pid; each must carry one nonzero deadline D. The wait
// begins after the evidence call that precedes its first sample, so D less the specified budget must lie between that
// call and the first sample: a deadline outside that interval is not the specified one. A first sample later than
// cmdStopTSampleGap after the preceding call leaves the start too loosely placed to judge, which is the fixture's
// miss. The stop must return at or after D (earlier is a wait that gave up) and within cmdStopTMargin of it.
func cmdStopTCheckWaitDeadline(t *testing.T, calls []cmdStopTCall, pid int, returned time.Time) {
	t.Helper()
	// The wait's samples are selected by role and number: every identity sample of the supervisor's number pid. The
	// classification asks only about the free port and samples no process, so each of them belongs to the wait and
	// must carry a deadline, the same one.
	var samples []int
	for i, c := range calls {
		if c.kind == "identity" && c.pid == pid {
			samples = append(samples, i)
		}
	}
	switch {
	case len(samples) == 0:
		t.Fatalf("the stop took no identity sample of the supervisor, want the closed-listener wait to sample it")
	case samples[0] == 0:
		t.Fatalf("inconclusive: the wait's first sample was the stop's first evidence call, so its start cannot be placed")
	}
	first := samples[0]
	deadline := calls[first].deadline
	for n, i := range samples {
		switch c := calls[i]; {
		case c.deadline.IsZero():
			t.Errorf("sample %d of the supervisor was made without a deadline, want every sample under the wait's one %v deadline", n+1, cmdStopTObservation)
		case !c.deadline.Equal(deadline):
			t.Errorf("sample %d of the supervisor carried the deadline %v, the first %v, want one deadline for the whole wait", n+1, c.deadline, deadline)
		}
	}
	if deadline.IsZero() {
		t.FailNow()
	}
	before, at := calls[first-1].at, calls[first].at
	if gap := at.Sub(before); gap > cmdStopTSampleGap {
		t.Fatalf("inconclusive: the wait's first sample came %v after the evidence call before it, more than %v, so the start of its deadline cannot be placed; this is the fixture's miss, not the stop's", gap, cmdStopTSampleGap)
	}
	start := deadline.Add(-cmdStopTObservation)
	if start.Before(before) || start.After(at) {
		t.Errorf("the wait's deadline is %v after its first sample and %v after the evidence call before it, want the specified %v counted from a point between them", deadline.Sub(at), deadline.Sub(before), cmdStopTObservation)
	}
	switch {
	case returned.Before(deadline):
		t.Errorf("Stop returned %v before the wait's deadline, want the wait to go on until that deadline", deadline.Sub(returned))
	case returned.Sub(deadline) > cmdStopTMargin:
		t.Errorf("Stop returned %v after the wait's deadline, want at most %v", returned.Sub(deadline), cmdStopTMargin)
	}
}

func TestStopTargetsClassifiedLifetime(t *testing.T) { cmdStopTTargetsClassifiedLifetime(t) }

// cmdStopTTargetsClassifiedLifetime decides that the stop acts only on the guardian publication it selected, for
// replacements that appear at the stop's preliminary sample or during the closed-listener wait. A replacement between
// the classification's own record read and the stop's next step, and one after the final comparison, have no
// evidence call a row can place them at.
func cmdStopTTargetsClassifiedLifetime(t *testing.T) {
	cmdStopTRunRows(t, map[string]cmdStopTRow{
		// Catches a read after the preliminary sample substituted for the classified record: a supervisor record
		// replaced by another process at that sample is neither signalled nor removed, and the failure names the
		// original process with the stop primitive's detail.
		"error: a supervisor record replaced by another process at the stop's preliminary sample is not stopped in its place": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.running("guardian", cmdStopTGuardianPID, cmdStopTTokenA)
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			replacement := w.record("guardian", cmdStopTReplacementPID, cmdStopTTokenB)
			w.atSample("publish a replacement supervisor at the preliminary sample", cmdStopTGuardianPID, 2, "supervisor", false, 1, func() {
				if err := w.publishRecord("guardian", replacement); err != nil {
					t.Errorf("fixture error: publish the replacement supervisor: %v", err)
				}
				p := w.live(replacement)
				p.port = 0
				w.host.add(p)
			})
			w.stop(t.Context(), cmdStopTWant{
				text:    fmt.Sprintf(cmdStopTNotOwned, "shim supervisor", w.port, cmdStopTGuardianPID) + "process ownership not established: record guardian names another process, generation or start token than expected",
				journal: []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID)},
				records: map[string]procinfo.Record{"guardian": replacement, "shim": shim, "proxy": proxy},
			})
		}},
		// Catches a supervisor record replaced by a lifetime that reuses the classified number at the preliminary
		// sample: the classified lifetime is proven gone by the other start token, the replacement is neither
		// signalled nor removed, and the worker and proxy are still stopped.
		"success: a supervisor record replaced on the classified number at the stop's preliminary sample is left to its new lifetime": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.running("guardian", cmdStopTGuardianPID, cmdStopTTokenA)
			w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			replacement := w.record("guardian", cmdStopTGuardianPID, cmdStopTTokenC)
			w.atSample("publish a same-number replacement supervisor at the preliminary sample", cmdStopTGuardianPID, 2, "supervisor", false, 1, func() {
				if err := w.publishRecord("guardian", replacement); err != nil {
					t.Errorf("fixture error: publish the replacement supervisor: %v", err)
				}
				w.host.add(w.live(replacement))
			})
			w.stop(t.Context(), cmdStopTWant{
				journal: []cmdStopTEvent{cmdStopTRequested("shim", cmdStopTShimPID), cmdStopTRequested("proxy", cmdStopTProxyPID)},
				signals: []cmdStopTSignal{{cmdStopTShimPID, cmdStopTTerm}, {cmdStopTProxyPID, cmdStopTTerm}},
				records: map[string]procinfo.Record{"guardian": replacement},
			})
		}},
		// Catches, for a supervisor off the port, a replacement on the same number with another start token taken
		// for the selected publication, signalled, or removed; the text names the original selection.
		"error: an unowned supervisor's record replaced on its number is reported changed and not signalled": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.offPort(cmdStopTGuardianPID, cmdStopTTokenA)
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			replacement := w.record("guardian", cmdStopTGuardianPID, cmdStopTTokenC)
			w.atSample("publish a same-number replacement at the second sample of the closed-listener wait", cmdStopTGuardianPID, 2, "supervisor", false, 1, func() {
				if err := w.publishRecord("guardian", replacement); err != nil {
					t.Errorf("fixture error: publish the replacement supervisor: %v", err)
				}
				p := w.live(replacement)
				p.port = 0
				w.host.add(p)
			})
			w.stop(t.Context(), cmdStopTWant{
				text:    fmt.Sprintf(cmdStopTChanged, "shim supervisor", w.port, cmdStopTGuardianPID),
				records: map[string]procinfo.Record{"guardian": replacement, "shim": shim, "proxy": proxy},
			})
		}},
	})
}

func TestLifecycleCancellation(t *testing.T) { cmdStopTLifecycleCancellation(t) }

// cmdStopTLifecycleCancellation decides that a stop whose caller ended reports exactly the caller's error and goes
// no further.
func cmdStopTLifecycleCancellation(t *testing.T) {
	cmdStopTRunRows(t, map[string]cmdStopTRow{
		// Catches a closed-listener wait that, once its caller ended, reports the supervisor gone or unconfirmed,
		// retires its record, or goes on to the worker.
		"error: a caller that ends during the closed-listener wait gets its own error": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian := w.offPort(cmdStopTGuardianPID, cmdStopTTokenA)
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w.atSample("cancel at the second sample of the closed-listener wait", cmdStopTGuardianPID, 2, "supervisor", false, 1, cancel)
			w.stop(ctx, cmdStopTWant{errMatch: cmdStopTCallerError, records: map[string]procinfo.Record{"guardian": guardian, "shim": shim, "proxy": proxy}})
		}},
		// Catches a worker sample taken as absence after the caller ended: the record is not retired and the proxy
		// is not stopped.
		"error: a caller that ends at a worker's sample that shows it gone gets its own error": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.running("guardian", cmdStopTGuardianPID, cmdStopTTokenA)
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w.atSample("cancel at the worker's preliminary sample, which shows it gone", cmdStopTShimPID, 1, "shim", false, -1, func() {
				cancel()
				w.host.exit(cmdStopTShimPID)
			})
			w.stop(ctx, cmdStopTWant{
				errMatch: cmdStopTCallerError,
				journal:  []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID)},
				signals:  []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}},
				records:  map[string]procinfo.Record{"shim": shim, "proxy": proxy},
			})
		}},
		// Catches a stop primitive that returned the caller's error and is followed by the worker's stop.
		"error: a caller that ends during the supervisor's stop gets its own error and nothing more is stopped": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian := w.running("guardian", cmdStopTGuardianPID, cmdStopTTokenA)
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ended := w.hook("cancel at the supervisor's terminate")
			w.host.onSignal = func(pid int, sig os.Signal) {
				if pid == cmdStopTGuardianPID && sig == syscall.SIGTERM {
					cancel()
					w.fire(ended, "")
				}
			}
			w.stop(ctx, cmdStopTWant{
				errMatch: cmdStopTCallerError,
				journal:  []cmdStopTEvent{cmdStopTRequested("supervisor", cmdStopTGuardianPID)},
				signals:  []cmdStopTSignal{{cmdStopTGuardianPID, cmdStopTTerm}},
				records:  map[string]procinfo.Record{"guardian": guardian, "shim": shim, "proxy": proxy},
			})
		}},
		// Catches a record read that waited for a held record lock and, once the caller ended, was taken for an
		// absent record, so that the stop went on to the next name or reported success. Where opens can be observed,
		// the caller ends only once the stop has opened the record lock.
		"error: a caller that ends while the guardian read waits for the record lock gets its own error": {run: func(t *testing.T, w *cmdStopTWorld) {
			guardian := w.offPort(cmdStopTGuardianPID, cmdStopTTokenA)
			shim := w.running("shim", cmdStopTShimPID, cmdStopTTokenB)
			proxy := w.running("proxy", cmdStopTProxyPID, cmdStopTTokenC)
			watch := cmdStopTWatchOpens(t, w.state)
			release := w.lockRecords()
			if err := watch.drain(); err != nil {
				t.Fatalf("fixture error: drain the open watch: %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			call := w.begin(ctx)
			cmdStopTAwaitLockEntry(t, w, watch, call)
			cancelAt := time.Now()
			cancel()
			res := call.wait(cmdStopTWatchdog)
			release()
			w.check(res, cmdStopTWant{errMatch: cmdStopTCallerError, records: map[string]procinfo.Record{"guardian": guardian, "shim": shim, "proxy": proxy}})
			if late := w.host.after(cancelAt, 0); len(late) != 0 {
				t.Errorf("the stop made %d evidence call(s) after its caller ended, want none: %+v", len(late), late)
			}
			if took := res.returned.Sub(cancelAt); took > cmdStopTCutoff {
				t.Errorf("Stop returned %v after its caller ended, want at most %v", took, cmdStopTCutoff)
			}
		}},
		// Catches a self-stop error that matches both the refusal of an unproven listener and the ended caller, and
		// is classified as the refusal: exactly the caller's error is returned, nothing is printed and nothing
		// journaled.
		"error: an unproven listener whose exchange the caller ended gives the caller's error, not a refusal": {run: func(t *testing.T, w *cmdStopTWorld) {
			w.unidentifiedHolder()
			w.token()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			gw := &cmdStopTGateway{}
			ended := w.hook("cancel at the health request of an unproven listener")
			gw.before = func(r *http.Request) {
				if r.URL.Path == "/healthz" {
					cancel()
					w.fire(ended, "")
					cmdStopTAwaitClientGone(r)
				}
			}
			w.serveGateway(w.otherToken(), cmdStopTHolderPID, gw)
			w.stop(ctx, cmdStopTWant{errMatch: cmdStopTCallerError})
			w.requireExchanges(gw, 1, 0)
		}},
	})
}

// cmdStopTAwaitLockEntry returns once the stop has opened the record lock since the watch was drained. Where the
// system cannot observe opens, it returns a fixed pause after the classification's listener question instead and
// logs that the cancellation's placement inside the lock wait is not decided here. A stop that returns first, or an
// observation that never comes, ends the row.
func cmdStopTAwaitLockEntry(t *testing.T, w *cmdStopTWorld, watch *cmdStopTOpenWatch, call *cmdStopTCallHandle) {
	t.Helper()
	deadline := time.Now().Add(cmdStopTWatchdog)
	for time.Now().Before(deadline) {
		select {
		case <-call.finished:
			t.Fatalf("Stop returned (%q, %v) before it entered the record lock", call.result.text, call.result.err)
		default:
		}
		seen, decided, err := watch.opened("process-records.lock")
		switch {
		case err != nil:
			call.cancel()
			t.Fatalf("open observation: %v", err)
		case seen:
			t.Logf("the stop opened the record lock; the caller ends now")
			return
		case !decided:
			if w.host.listenerCalls(w.port) == 0 {
				break
			}
			time.Sleep(cmdStopTUnwitnessed)
			t.Logf("not decided here: this system has no open observation, so the caller ends %v after the classification's listener question and whether that falls inside the record-lock wait is not decided by this row", cmdStopTUnwitnessed)
			return
		}
		time.Sleep(cmdStopTPoll)
	}
	call.cancel()
	t.Fatalf("inconclusive: the stop did not reach the record lock within %v", cmdStopTWatchdog)
}
