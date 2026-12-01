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

package serveshim

import (
	"bufio"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/textproto"
	"os"
	"strconv"
	"syscall"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

const (
	// restartAcquireBound bounds a restart's acquisition of a lease to the worker it drains.
	restartAcquireBound = 5 * time.Second
	// restartKillDelay is how long after the SIGTERM of a restart's expiry the same owner sends SIGKILL to the worker.
	restartKillDelay = 3 * time.Second
	// drainAnswerHeadLimit bounds the bytes read off the lease while the status line and header fields of the answer
	// to a restart's drain request are read, and drainAnswerBodyLimit the bytes of its body read off the lease, those
	// read ahead with the head included.
	drainAnswerHeadLimit = 16 << 10
	drainAnswerBodyLimit = 4096
	// controlTokenHeader carries the control token on the drain request; controlauth keeps its own copy private.
	controlTokenHeader = "X-Model-Gateway-Control-Token"
)

// startRestartDrainLocked starts the drain transaction of a, the action just claimed for w, as one of the tasks Run
// awaits. The caller holds mu and has seen that no stop won, so the task is registered before Run's final wait.
func (s *shim) startRestartDrainLocked(w *workerProc, a *restartAction) {
	s.tasks.Go(func() { s.drainRestart(w, a) })
}

// drainRestart is the drain transaction of the restart action a on the worker w (lib/commands.js:2695-2711). It
// starts once the request record that claimed a was journaled and w's start record was written, and ends at once
// when the stop notice ended first.
//
// Under mu it then classifies, in this order: a stop that won, a worker that is no longer current, whose exit was seen
// or whose action is not a do nothing. A worker that was never published for relay is ended at once, only when this
// action wins its end: its eligible publication is barred, its generation retired and its liveness closed, then the
// disconnect's escalation starts as the stop's does and the drain-unavailable record is journaled independently of
// it. A worker that was published
// and is no longer eligible, retired by a public drain or by its own drain notice, gets no acquisition, only the
// deadline.
//
// An eligible worker gets one acquisition of a lease, with no generation excluded, bounded by restartAcquireBound and
// ended by the stop, whether or not the drain timeout gives a request budget. The same priority is decided again under
// mu once the acquisition returned: a stop, a worker no longer current or whose exit was seen, or a lease of another
// generation closes the lease and does nothing more. Only a lease of w's generation while w is still eligible and the
// budget valid carries the drain request; in that same section the request retires w, withdrawing its admission and
// marking its exit as one the supervisor caused, and sets neither the public-drain claim nor its recovery. Every
// other case, a worker retired while the dial ran, a failed acquisition of a worker that stays eligible and keeps
// serving the work it accepted, or an invalid budget, closes any lease unused and arms the deadline. The deadline is
// armed once, after the exchange ended, failed or was skipped.
func (s *shim) drainRestart(w *workerProc, a *restartAction) {
	stop := s.preparation()
	for _, barrier := range []<-chan struct{}{a.requested, w.startRecorded} {
		if barrier == nil {
			continue
		}
		select {
		case <-barrier:
		case <-stop.Done():
			return
		}
	}
	ms := config.DrainTimeout.Get(s.env.lookup)
	budget, post := drainPostBudget(ms)

	s.mu.Lock()
	switch {
	case s.stopped || s.current != w || w.exitSeen || w.restart != a:
		s.mu.Unlock()
		return
	case !w.wasEligible:
		// Only the action that wins the worker's end acts on it; an end another action owns is left to that action.
		if !s.claimTerminationLocked(w, terminatorRestart) {
			s.mu.Unlock()
			return
		}
		// The disconnect below causes the worker's exit, which has not been seen.
		w.barred, w.intentional = true, true
		outcome := make(chan struct{})
		a.outcome = outcome
		// Retire takes only the registry's own lock; a publication that already passed its admission is refused by the
		// registry from here on as well.
		w.res.Retire()
		s.mu.Unlock()
		s.endUnavailable(w, outcome)
		return
	case s.eligible != w:
		s.armRestartLocked(w, a, ms)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	acquireCtx, cancel := context.WithTimeout(stop, restartAcquireBound)
	lease, err := s.registry().Acquire(acquireCtx, "")
	cancel()
	if err != nil {
		lease = nil
	}

	s.mu.Lock()
	send, arm := false, false
	switch {
	case s.stopped || s.current != w || w.exitSeen || w.restart != a:
		// The stop ends the worker, or the worker's exit brings its replacement.
	case lease != nil && lease.Generation() != workerlink.Generation(w.generation):
		// A lease of another generation is never used for this worker.
	case lease != nil && post && s.eligible == w:
		// The retirement is claimed here, as a public drain's is, so that no lease is given for the generation after
		// it; Retire takes only the registry's own lock.
		s.eligible, w.intentional = nil, true
		w.res.Retire()
		send = true
	default:
		arm = true
	}
	s.mu.Unlock()
	if send {
		s.exchangeDrain(lease, budget, ms, stop)
	} else if lease != nil {
		// A lease that carries no request is closed before the deadline is armed, as the exchange's is.
		_ = lease.Close()
	}
	if send || arm {
		s.mu.Lock()
		s.armRestartLocked(w, a, ms)
		s.mu.Unlock()
	}
}

// armRestartLocked arms a's deadline for the drain timeout ms, converted as the source's timer converts it, unless the
// stop won, w is no longer current, w's exit was seen, a is no longer w's action or the deadline was already armed: it
// is armed at most once and never renewed. The armed deadline is one of the tasks Run awaits until it is settled
// exactly once: by the Stop of the exit or of the stop when that Stop prevents the callback, otherwise by the callback
// when it returns. The caller holds mu.
func (s *shim) armRestartLocked(w *workerProc, a *restartAction, ms float64) {
	if s.stopped || s.current != w || w.exitSeen || w.restart != a || a.deadline != nil {
		return
	}
	s.tasks.Add(1)
	a.deadline = time.AfterFunc(drainTimer(ms), func() {
		defer s.tasks.Done()
		s.expireRestart(w, a, ms)
	})
}

// exchangeDrain sends the drain request on lease, the connection the restart acquired to its worker's generation, and
// reads the answer's status line and header fields and at most drainAnswerBodyLimit bytes of its body, under one
// absolute deadline of budget set before the first byte is written. The answer is not judged and every error ends
// the exchange. The lease is closed when the exchange ends, a failed deadline included, and at once when the stop
// notice ends, and that close is joined before exchangeDrain returns.
func (s *shim) exchangeDrain(lease workerlink.Lease, budget time.Duration, ms float64, stop context.Context) {
	defer func() { _ = lease.Close() }()
	stopClosed := make(chan struct{})
	unbind := context.AfterFunc(stop, func() {
		defer close(stopClosed)
		_ = lease.Close()
	})
	defer func() {
		if !unbind() {
			<-stopClosed
		}
	}()
	request, err := s.drainRequest(lease.Authority(), ms)
	if err != nil {
		return
	}
	if err := lease.SetDeadline(time.Now().Add(budget)); err != nil {
		return
	}
	if _, err := lease.Write(request); err != nil {
		return
	}
	// The head is read through a reader that takes at most drainAnswerHeadLimit bytes off the lease and buffers at most
	// drainAnswerBodyLimit bytes, so that the body bytes it reads ahead with the head stay within the body's budget.
	answer := bufio.NewReaderSize(&io.LimitedReader{R: lease, N: drainAnswerHeadLimit}, drainAnswerBodyLimit)
	head := textproto.NewReader(answer)
	if _, err := head.ReadLine(); err != nil {
		return
	}
	fields, err := head.ReadMIMEHeader()
	if err != nil {
		return
	}
	body := int64(drainAnswerBodyLimit)
	if n, err := strconv.ParseInt(fields.Get("Content-Length"), 10, 64); err == nil && n >= 0 {
		body = min(body, n)
	}
	// The body bytes already read with the head count against the budget; only the rest is read off the lease.
	ahead := min(int64(answer.Buffered()), body)
	if _, err := answer.Discard(int(ahead)); err != nil {
		return
	}
	_, _ = io.CopyN(io.Discard, lease, body-ahead)
}

// drainRequest is the drain request to authority: its entity carries the raw drain timeout ms, spelled as
// JSON.stringify spells it, with the length declared, the run's control token, and the connection closed after the
// answer.
func (s *shim) drainRequest(authority string, ms float64) ([]byte, error) {
	if ms == 0 {
		// JSON.stringify spells negative zero as 0.
		ms = 0
	}
	entity, err := json.Marshal(struct {
		Timeout float64 `json:"timeout"`
	}{ms})
	if err != nil {
		return nil, err
	}
	head := "POST /drain HTTP/1.1\r\nHost: " + authority + "\r\nContent-Type: application/json\r\n"
	if s.token != "" {
		head += controlTokenHeader + ": " + s.token + "\r\n"
	}
	head += "Connection: close\r\nContent-Length: " + strconv.Itoa(len(entity)) + "\r\n\r\n"
	return append([]byte(head), entity...), nil
}

// expireRestart is the expiry of a's deadline. Under mu it does nothing once the stop won, w's exit was seen, a is no
// longer w's action or a's expiry was already claimed; otherwise it claims that expiry and w's end and, as that end's
// owner, marks w's exit as one the supervisor caused. An end another action already owns, a public drain's recovery,
// is left to it: never two owners of one worker's end.
//
// The owner registers the outcome obligation in that same section, before the exit can capture w, and then, outside
// mu: it sends SIGTERM through w's signal gate and arms the SIGKILL that follows it after restartKillDelay, both
// before anything is written, so that a stderr that blocks cannot keep the worker running; then, unless the SIGTERM
// found the process already done, it writes one warning for another delivery error, the one timeout line
// (lib/commands.js:2698) and the one drain-timeout record (lib/commands.js:2699-2705). Each write passes the write
// gate, which refuses it from the stop's exit deadline on: those late diagnostics are best effort. The obligation is
// resolved once the record's append returned or the gate refused it, or at once when nothing is due.
func (s *shim) expireRestart(w *workerProc, a *restartAction, ms float64) {
	s.mu.Lock()
	if s.stopped || w.exitSeen || w.restart != a || a.expired {
		s.mu.Unlock()
		return
	}
	a.expired = true
	if !s.claimTerminationLocked(w, terminatorRestart) {
		s.mu.Unlock()
		return
	}
	// The signals below cause the worker's exit, which has not been seen.
	w.intentional = true
	outcome := make(chan struct{})
	a.outcome = outcome
	s.mu.Unlock()
	defer close(outcome)
	termErr := w.signal(syscall.SIGTERM)
	kill := time.NewTimer(restartKillDelay)
	s.tasks.Go(func() { s.escalateRestart(w, kill) })
	if errors.Is(termErr, os.ErrProcessDone) {
		return
	}
	if termErr != nil {
		s.warnLine(fmt.Sprintf("could not send SIGTERM to the shim worker %d at the drain deadline", w.pid), termErr)
	}
	s.logf("model-gateway: shim drain timed out after %ss; force-stopping it.\n", drainSeconds(ms))
	s.record("restart-worker-stop-requested", map[string]any{
		"component": "supervisor", "pid": s.pid, "child": map[string]any{"component": "worker", "pid": w.pid},
		"signal": "SIGTERM", "outcome": "drain-timeout",
	})
}

// escalateRestart completes the end of w that a restart's expiry owns. When kill fires before w's exit was observed it
// makes the one kill attempt of every owner, which stores w's exit deadline unless the exit was already published, and
// then waits for the exit until that deadline, with no budget of its own. It then closes w's liveness, which the worker
// no longer reads, and reports the end, which a stop that captured w waits for instead of escalating itself. A stop
// never cancels kill. With no stop whose target is w, that deadline bounds only the waits for w's exit: the write gate
// stays open.
func (s *shim) escalateRestart(w *workerProc, kill *time.Timer) {
	defer close(w.terminated)
	defer s.closeLiveness(w)
	select {
	case <-w.waited:
		kill.Stop()
		return
	case <-w.exited:
		kill.Stop()
		return
	case <-kill.C:
	}
	deadline := s.kill(w, false)
	if deadline.IsZero() {
		return
	}
	wait := time.NewTimer(time.Until(deadline))
	defer wait.Stop()
	select {
	case <-w.waited:
	case <-wait.C:
	}
}

// endUnavailable ends w, a worker that was never published for relay and whose end the restart's action claimed:
// its liveness is closed at once, and the disconnect, which escalates as the stop's does and reports the end, starts
// right after it as one of the tasks Run awaits, so that no signal waits for the record. The drain-unavailable record
// is appended next through the write gate, and its append, or the gate's refusal of it, resolves outcome, the action's
// obligation. The record never waits for the worker's exit.
func (s *shim) endUnavailable(w *workerProc, outcome chan struct{}) {
	defer close(outcome)
	s.closeLiveness(w)
	s.tasks.Go(func() { s.terminate(w) })
	s.record("restart-worker-stop-requested", map[string]any{
		"component": "supervisor", "pid": s.pid, "child": map[string]any{"component": "worker", "pid": w.pid},
		"signal": "liveness", "outcome": "drain-unavailable",
	})
}
