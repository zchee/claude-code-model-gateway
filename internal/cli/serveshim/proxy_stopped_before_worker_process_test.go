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
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// Process ownership in TestProxyStoppedBeforeWorker. No test code signals, probes or waits for a process by its number.
//   - The supervisor: this test binary as the package's hooked-supervisor helper (stopTHookedSupervisor), which runs
//     serveshim.Run under hooks the row drives through files in the row's home. The gatewaytest launcher alone starts
//     it, bounds it (stopTHelperBound, killing it through its own handle) and reaps it. A signal stop is the helper's
//     own request handler sending SIGTERM to its own process (stop_fixture_process_test.go), at the row's request; a
//     control stop is an authenticated request on the supervisor's public listener. The row's deferred end releases
//     every hold, asks the helper to abort and waits for the launcher's reap before the witness is drained.
//   - The worker: the package's counting child behind the launcher script stopTLauncher writes, started, signalled
//     and reaped by the supervisor; it ends at its liveness pipe's end of file, which the kernel delivers when the
//     supervisor ends, however it ends, and its control connection is closed in the row's cleanup.
//   - Stand-in proxies: byte copies of this test binary installed as <state>/bin/claude-code-proxy, started, signalled
//     and reaped by the supervisor under test, bounded by their own exit timer (hprTStandInLife) armed as their first
//     statement; see health_proxy_recovery_process_test.go. A stand-in ignores SIGTERM only after the row asked it to,
//     over its authenticated route, and reported that on the witness.
//
// Files: the row creates its home, the witness, the set-up record and the state root with logs/lifecycle.jsonl, the
// installed stand-in and the control token, each exclusively; the helper writes its events, request, result and
// stderr files in the row's home; the supervisor writes the state root.

const (
	// pbwTDeadline is how long after the stop's entry into the proxy prerequisite its deadline lies: ten seconds for
	// the monitor, six for the escalations and two for the exit tasks. A correct stop may take that long before it
	// releases its worker.
	pbwTDeadline = 18 * time.Second
	// pbwTSlack is the scheduling margin past the deadline.
	pbwTSlack = 2 * time.Second
)

// pbwTRecord is a lifecycle record with the fields these rows compare. A field that the record leaves out is nil.
type pbwTRecord struct {
	Event     string  `json:"event"`
	Component string  `json:"component"`
	PID       int     `json:"pid"`
	StartedAt string  `json:"startedAt"`
	Outcome   string  `json:"outcome"`
	ErrorType *string `json:"errorType"`
	Signal    *string `json:"signal"`
	ExitCode  *int    `json:"exitCode"`
	Child     *struct {
		Component  string  `json:"component"`
		PID        int     `json:"pid"`
		StartToken *string `json:"startToken"`
	} `json:"child"`
	// raw is the record's line, with every key it carries.
	raw map[string]any
}

// pbwTJournal reads the row's journal through the descriptor the row created before the supervisor started, after
// checking with the shared row's checks that the name still identifies that file. An unterminated last line is an
// append in progress and is left out.
func pbwTJournal(t *testing.T, r *hprTRestartRow) []pbwTRecord {
	t.Helper()
	n := len(r.records(t, false))
	buf := make([]byte, hprTMaxJournal+1)
	m, err := r.journal.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read the lifecycle journal: %v", err)
	}
	var out []pbwTRecord
	for line := range strings.SplitSeq(string(buf[:min(m, hprTMaxJournal)]), "\n") {
		if len(out) == n {
			break
		}
		var rec pbwTRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("lifecycle journal line %q is not a record: %v", line, err)
		}
		if err := json.Unmarshal([]byte(line), &rec.raw); err != nil {
			t.Fatalf("lifecycle journal line %q is not an object: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

// pbwTProxyIndex returns the index of the first record of event for the proxy pid after index from, or -1.
func pbwTProxyIndex(records []pbwTRecord, from int, event string, pid int) int {
	for i := from + 1; i < len(records); i++ {
		if rec := records[i]; rec.Event == event && rec.Child != nil && rec.Child.Component == "proxy" && rec.Child.PID == pid {
			return i
		}
	}
	return -1
}

// pbwTCommitted is the part of a proxy pid record these rows compare.
type pbwTCommitted struct {
	PID        int    `json:"pid"`
	Role       string `json:"role"`
	StartToken string `json:"startToken"`
}

// pbwTReadRecord reads <state>/proxy.pid.json through the state root the row holds: the entry must be a regular file,
// and at most hprTMaxAnswer bytes are read. A missing entry is reported as not found; any other failure fails the
// observation.
func pbwTReadRecord(r *hprTRestartRow) (raw []byte, rec pbwTCommitted, found bool, err error) {
	info, err := r.stateRoot.Lstat("proxy.pid.json")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, rec, false, nil
	}
	if err != nil {
		return nil, rec, false, err
	}
	if !info.Mode().IsRegular() {
		return nil, rec, false, fmt.Errorf("proxy.pid.json is a %v, not a regular file", info.Mode().Type())
	}
	f, err := r.stateRoot.Open("proxy.pid.json")
	if err != nil {
		return nil, rec, false, err
	}
	defer func() { _ = f.Close() }()
	raw, err = io.ReadAll(io.LimitReader(f, hprTMaxAnswer+1))
	if err != nil {
		return nil, rec, false, err
	}
	if len(raw) > hprTMaxAnswer {
		return nil, rec, false, fmt.Errorf("proxy.pid.json is longer than %d bytes", hprTMaxAnswer)
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, rec, false, fmt.Errorf("proxy.pid.json %q: %w", raw, err)
	}
	return raw, rec, true, nil
}

// pbwTAwaitCommitted waits until the proxy pid record names pid with the proxy role and returns its bytes and fields.
func pbwTAwaitCommitted(t *testing.T, r *hprTRestartRow, pid int) ([]byte, pbwTCommitted) {
	t.Helper()
	var raw []byte
	var rec pbwTCommitted
	var lastErr error
	hprTWaitUntil(t, &r.sup, 8*time.Second, fmt.Sprintf("the pid record of proxy %d was committed", pid), func() bool {
		var found bool
		raw, rec, found, lastErr = pbwTReadRecord(r)
		return lastErr == nil && found && rec.PID == pid && rec.Role == "proxy"
	}, func() string { return fmt.Sprintf("last read: %+v, %v", rec, lastErr) })
	return raw, rec
}

// ignoreTerm asks the stand-in of lifetime id, on a connection whose peer proved again that it is that lifetime, to
// ignore SIGTERM from now on, and waits for its authenticated report that it does, which it writes only once the
// disposition is in force.
func (r *hprTRestartRow) ignoreTerm(t *testing.T, s *hprTSupervisor, id hprTIdentity) {
	t.Helper()
	c, ok := r.identify(t.Context())
	if !ok || c.id.Nonce != id.Nonce {
		if ok {
			_ = c.conn.Close()
		}
		t.Fatalf("inconclusive: the identity of stand-in %d was no longer available", id.PID)
	}
	status, body, err := c.get("/stand-in/ignore-term?nonce=" + id.Nonce + "&mac=" + hprTMAC(r.key, "ignore-term", id.Nonce))
	_ = c.conn.Close()
	if err != nil || status != http.StatusOK || string(body) != "ignoring\n" {
		t.Fatalf("stand-in %d did not accept the request to ignore SIGTERM: status %d, body %q, %v", id.PID, status, body, err)
	}
	hprTWaitUntil(t, s, 4*time.Second, fmt.Sprintf("stand-in %d reported that it ignores SIGTERM", id.PID), func() bool {
		r.poll(t)
		_, ok := r.find("ignore-term", id.Nonce)
		return ok
	})
}

// pbwTStartHelper starts the hooked-supervisor helper in the stand-in row r, with the counting child as its worker,
// the row's proxy port and recovery interval, and the hooks by name with their modes. The control token is created
// in the row's state root first. It returns the test's side of the helper and its end, which the caller defers at
// once, after the row's teardown, so that it runs first: end releases every hold, asks the helper to abort and returns
// once the launcher reaped the helper, which the launcher bounds by stopTHelperBound.
func pbwTStartHelper(t *testing.T, r *hprTRestartRow, hooks map[string]string) (*stopTHelper, func()) {
	t.Helper()
	var raw [32]byte
	_, _ = rand.Read(raw[:])
	token := hex.EncodeToString(raw[:])
	f, err := r.stateRoot.OpenFile("control-token", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(f, token+"\n")
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatalf("write the control token: %v", err)
	}
	ln, name := stopTControlSocket(t)
	h := &stopTHelper{
		home: r.home, state: r.state, token: token, ready: make(chan string, 1), finished: make(chan struct{}),
		children: stopTAcceptChildren(t, ln, stopTCounting),
	}
	settings, err := json.Marshal(stopTHelperSettings{Executable: stopTLauncher(t, r.home, stopTCounting), Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	if err := stopTPublish(r.home, stopTConfigFile, settings); err != nil {
		t.Fatal(err)
	}
	env := gatewaytest.NewEnv(r.home, nil, map[string]string{ownedControlKey: name}, map[string]string{
		"MODEL_GATEWAY_STATE_DIR":                  r.state,
		"CODEX_GATEWAY_PROXY_PORT":                 strconv.Itoa(r.proxyPort),
		"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": hprTRecoveryInterval,
	})
	cmd, err := env.HelperCommand(t, stopTHookedHelper)
	if err != nil {
		t.Fatal(err)
	}
	pr, pw := io.Pipe()
	cmd.Stdout = io.MultiWriter(&h.output, pw)
	cmd.Stderr = &h.output
	drained := make(chan struct{})
	var scanErr error // written before drained is closed
	go func() {
		defer close(drained)
		defer func() { _ = pr.Close() }()
		lines := bufio.NewScanner(pr)
		for lines.Scan() {
			if v, ok := strings.CutPrefix(lines.Text(), "model-gateway shim supervisor listening on "); ok {
				select {
				case h.ready <- v:
				default:
				}
			}
		}
		scanErr = lines.Err()
		_, _ = io.Copy(io.Discard, pr)
	}()
	// The shared row's waits end early once the helper was reaped.
	r.sup.finished = h.finished
	go func() {
		h.runErr = env.RunFixtureWithin(cmd, stopTHelperBound)
		_ = pw.Close()
		close(h.finished)
	}()
	var once sync.Once
	return h, func() {
		once.Do(func() {
			for name := range hooks {
				h.release(t, name)
			}
			if err := stopTPublish(r.home, stopTAbortFile, nil); err != nil {
				t.Errorf("ask the helper to abort: %v", err)
			}
			<-h.finished
			<-drained
			if scanErr != nil {
				t.Errorf("read the helper's stdout: %v", scanErr)
			}
		})
	}
}

// pbwTAwaitClosing waits until the helper's LivenessClosing hook was called for the worker pid, for up to the proxy
// stop's whole deadline and pbwTSlack after the stop was requested at stopAt. A helper that ends first is classified:
// one its launcher ended at its bound is a fixture failure that decides nothing, any other end a failure of the
// supervisor.
func pbwTAwaitClosing(t *testing.T, h *stopTHelper, worker int, stopAt time.Time) bool {
	t.Helper()
	prefix := strconv.Itoa(worker) + " "
	called := func() bool {
		return slices.ContainsFunc(h.calls("LivenessClosing"), func(arg string) bool { return strings.HasPrefix(arg, prefix) })
	}
	deadline := stopAt.Add(pbwTDeadline + pbwTSlack)
	for !called() {
		switch {
		case stopTClosed(h.finished):
			if called() {
				return true
			}
			// runErr is written before finished is closed.
			if errors.Is(h.runErr, context.DeadlineExceeded) {
				t.Errorf("test infrastructure: the helper's launcher ended it at its %v bound before worker %d's liveness closed; the row decides nothing; stderr: %s", stopTHelperBound, worker, h.stderr())
			} else {
				t.Errorf("the supervisor ended (%v) without closing worker %d's liveness; calls %q; stderr: %s", h.runErr, worker, h.calls("LivenessClosing"), h.stderr())
			}
			return false
		case time.Now().After(deadline):
			if called() {
				return true
			}
			t.Errorf("worker %d's liveness did not close within %v of the stop; calls %q; stderr: %s", worker, pbwTDeadline+pbwTSlack, h.calls("LivenessClosing"), h.stderr())
			return false
		}
		time.Sleep(2 * time.Millisecond)
	}
	return true
}

// pbwTAtLiveness checks, while the worker's liveness close is held, that the proxy lifetime id whose start record is
// at index start has exited and was reaped: its proxy-exit record follows its start with the signal that ended it,
// its committed pid record is gone, and no stand-in of the row holds the witness any more. It reads after the row saw
// the held call, not at the call's entry: a proxy stop that runs on while the close is held passes it.
func pbwTAtLiveness(t *testing.T, r *hprTRestartRow, id hprTIdentity, start int, signal string) {
	t.Helper()
	records := pbwTJournal(t, r)
	if at := pbwTProxyIndex(records, start, "proxy-exit", id.PID); at < 0 {
		t.Errorf("the worker's liveness closes before the exit of proxy %d is journaled", id.PID)
	} else if got := records[at].Signal; got == nil || *got != signal {
		t.Errorf("the exit record of proxy %d carries signal %v; want %q (record %v)", id.PID, got, signal, records[at].raw)
	}
	r.absent(t, "proxy.pid.json")
	eof, err := r.fill()
	switch {
	case err != nil:
		t.Errorf("read the witness: %v", err)
	case !eof:
		t.Errorf("a stand-in of this row still holds the witness when the worker's liveness closes")
	}
	r.parse()
}

// TestProxyStoppedBeforeWorker decides that the ordered stop of a supervisor whose proxy recovery runs with a nonzero
// isolated port ends the proxy this supervisor started, journals its exit and removes its committed pid record before
// the worker's liveness pipe closes. It is checked while the worker's actual liveness close is held, never at Run's
// later return, but only once the row saw the held call: for a signal stop, a control stop, a worker launched only
// after the stop won, and a proxy that ignores SIGTERM, which only a SIGKILL ends. Every row ends with Run's orderly
// nil. What the stop had done at the close's own entry is decided by TestProxyStoppedBeforeWorkerRelease.
func TestProxyStoppedBeforeWorker(t *testing.T) {
	const (
		stopSignal = iota
		stopControl
		stopLateLaunch
		stopIgnoringProxy
	)
	tests := map[string]struct {
		stop int
		// ignoreTerm makes the proxy ignore SIGTERM before the stop, so that only a SIGKILL ends it, at least three
		// seconds into its escalation.
		ignoreTerm bool
		// signal is the signal the proxy's exit record must carry.
		signal string
	}{
		// Catches a stop that releases the worker's disconnect before the proxy's stop: the proxy is still running,
		// its exit is not journaled or its record is still there when the liveness closes.
		"success: a signal stop ends the proxy before the worker's liveness closes": {stop: stopSignal, signal: "SIGTERM"},
		// Catches a control stop that takes another path than the ordered proxy stop.
		"success: a control stop ends the proxy before the worker's liveness closes": {stop: stopControl, signal: "SIGTERM"},
		// Catches a late launch's disconnect that does not wait on the same barrier as the stop's own disconnect, and a
		// proxy stop placed after the worker's release: the stop's own disconnect follows the stop on one goroutine, so
		// only a worker that waits for the release on its own sees it open early. The proxy ignores SIGTERM, so a stop
		// that runs after the release is still escalating when that worker's liveness closes, if the worker reaches its
		// close before the escalation's SIGKILL; nothing in the row orders the two.
		"success: a worker launched after the stop won is disconnected only after the proxy ended": {stop: stopLateLaunch, ignoreTerm: true, signal: "SIGKILL"},
		// Catches an escalation that ends after SIGTERM without a SIGKILL, and a stop that opens the barrier on the
		// escalation's request instead of the proxy's confirmed exit.
		"success: a proxy that ignores SIGTERM is killed before the worker's liveness closes": {stop: stopIgnoringProxy, ignoreTerm: true, signal: "SIGKILL"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := hprTNewRestartRow()
			defer r.teardown(t)
			r.setup(t)
			hooks := map[string]string{"LivenessClosing": stopTHoldFirst, "ReportExpiring": stopTHoldEvery, "StopInhibited": stopTReport}
			if tt.stop == stopLateLaunch {
				// The first worker's start and its liveness close after its crash pass; the replacement's start and its
				// liveness close are held.
				hooks["Starting"], hooks["LivenessClosing"] = stopTHoldSecond, stopTHoldSecond
			}
			h, end := pbwTStartHelper(t, r, hooks)
			defer end()
			child := stopTHelperServing(t, h)
			r.sup.pid = h.pid(t)
			proxy := r.awaitStandIn(t, &r.sup)
			start, _ := r.awaitRecord(t, &r.sup, -1, "proxy-started", proxy.PID)
			pbwTAwaitCommitted(t, r, proxy.PID)
			if tt.ignoreTerm {
				r.ignoreTerm(t, &r.sup, proxy)
			}

			worker := child.pid
			wantClosings := []string{strconv.Itoa(child.pid) + " true"}
			type stopAnswer struct {
				Status int
				Body   string
				Err    string
			}
			var reply chan stopAnswer
			// stopAt is when the row asked for the stop; the stop's entry into the proxy prerequisite is later.
			var stopAt time.Time
			switch tt.stop {
			case stopSignal, stopIgnoringProxy:
				stopAt = time.Now()
				if !h.request(t, "signal TERM") {
					t.FailNow()
				}
			case stopControl:
				reply = make(chan stopAnswer, 1)
				stopAt = time.Now()
				var requests sync.WaitGroup
				// Joined after the helper was reaped, which ends the request's connection at the latest.
				t.Cleanup(requests.Wait)
				requests.Go(func() {
					resp, body, err := ctlTExchangeErr(t.Context(), h.public, http.MethodPost, ctlTStopRequest(h.public, h.token))
					if err != nil {
						reply <- stopAnswer{Err: err.Error()}
						return
					}
					reply <- stopAnswer{Status: resp.StatusCode, Body: string(body)}
				})
			case stopLateLaunch:
				child.tell(t, "crash")
				if !stopTPoll(t, stopTBound, "the crashed worker's exit record and liveness close, and its replacement's held start", func() bool {
					return stopTCount(t, r.state, "worker-exit", child.pid) > 0 && len(h.calls("LivenessClosing")) > 0 && len(h.calls("Starting")) >= 2 ||
						stopTClosed(h.finished)
				}) {
					t.FailNow()
				}
				stopAt = time.Now()
				if !h.request(t, "signal TERM") || !h.awaitHook(t, "StopInhibited") {
					t.FailNow()
				}
				h.release(t, "Starting")
				late := stopTNextCounting(t, h.children.counting, h.finished)
				if late == nil {
					t.FailNow()
				}
				worker = late.pid
				wantClosings = []string{strconv.Itoa(child.pid) + " false", strconv.Itoa(late.pid) + " true"}
			}
			if !pbwTAwaitClosing(t, h, worker, stopAt) {
				t.FailNow()
			}
			pbwTAtLiveness(t, r, proxy, start, tt.signal)
			h.release(t, "LivenessClosing")

			result, ok := h.finish(t)
			if !ok {
				return
			}
			if result != "nil" {
				t.Errorf("Run returned %s; want nil after an orderly stop; stderr: %s", result, h.stderr())
			}
			if diff := gocmp.Diff(wantClosings, h.calls("LivenessClosing")); diff != "" {
				t.Errorf("liveness closes, each with whether the journal held the supervisor's stop record then (-want +got):\n%s", diff)
			}
			if reply != nil {
				if got, ok := stopTAwait(t, (<-chan stopAnswer)(reply), stopTBound, "the stop's answer"); ok {
					if diff := gocmp.Diff(stopAnswer{Status: http.StatusAccepted, Body: `{"ok":true,"stopping":true}`}, got); diff != "" {
						t.Errorf("answer to the stop (-want +got):\n%s", diff)
					}
				}
			}
			records := pbwTJournal(t, r)
			exits := 0
			for _, rec := range records {
				if rec.Event == "proxy-exit" && rec.Child != nil && rec.Child.PID == proxy.PID {
					exits++
				}
			}
			if exits != 1 {
				t.Errorf("the journal holds %d exit records of proxy %d; want 1", exits, proxy.PID)
			}
			// No proxy is started once the stop was journaled: its admissions are closed.
			if stopped := slices.IndexFunc(records, func(rec pbwTRecord) bool { return rec.Event == "supervisor-stop-requested" }); stopped < 0 {
				t.Errorf("the journal holds no supervisor stop record")
			} else if i := slices.IndexFunc(records[stopped:], func(rec pbwTRecord) bool { return rec.Event == "proxy-started" }); i >= 0 {
				t.Errorf("a proxy start is journaled after the stop: %v", records[stopped+i].raw)
			}
		})
	}
}
