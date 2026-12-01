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
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// Process ownership in TestProxyStopIncomplete and TestProxyStoppedBeforeWorkerRelease. No test code signals, probes
// or waits for a process by its number.
//   - The supervisor: serveshim.Run in this test process, so that the hooks can hand the row the stop's own
//     channels. The row's deferred end releases every hold, cancels Run's context, waits, bounded, for Run's return,
//     ends the goroutine that watches the worker's release, then, in the incomplete rows, waits, with a finite ceiling
//     and diagnostics, for the late-work barrier the stop exposed, and only then is the witness drained by the row's
//     teardown. A Run that does not return is reported and left; the test binary's own timeout ends it.
//   - The worker: the package's owned fixture worker, this test binary behind the version-first launcher on macOS,
//     started, signalled and reaped by Run; it ends at its liveness pipe's end of file, which the kernel delivers when
//     Run's supervisor closes it or this process ends. The row reaches it only with health requests through Run's
//     public listener.
//   - Stand-in proxies: byte copies of this test binary installed as <state>/bin/claude-code-proxy, started, signalled
//     and reaped by Run's proxy owner in this process; each is bounded by its own exit timer (hprTStandInLife) armed
//     as its first statement. A stand-in ignores SIGTERM only after the row asked it to, over its authenticated route,
//     and reported that on the witness; only the supervisor's SIGKILL or its own timer ends it then. A held
//     ProxyExitDelivered runs after the owner reaped the stand-in, so a held delivery never keeps a process alive.
//
// Files: the row creates its home, the witness, the set-up record and the state root with logs/lifecycle.jsonl and
// the installed stand-in, each exclusively, and, in one row, a directory at the state root's proxy.pid.json; the
// supervisor writes the state root.
//
// No row here stops a supervisor whose stop a fatal failure won: what such a stop returns and writes when its proxy
// stop is incomplete is decided by reading the supervisor's code.

const (
	// psiTDeadline is how long after the stop's entry into the proxy prerequisite its deadline lies: ten seconds for
	// the monitor, six for the escalations and two for the exit tasks.
	psiTDeadline = pbwTDeadline
	// psiTSlack is the scheduling margin past the deadline by which the worker's release must have been observed.
	psiTSlack = pbwTSlack
	// psiTDeliveryHold is how long the complete stop's row holds the proxy's delivered exit after its reap, at most.
	psiTDeliveryHold = 2 * time.Second
	// psiTDeliveryCap and psiTDeliveryLatest bound that hold against the stop's own budget. The escalation begins no
	// earlier than the stop's entry, and an exit not delivered six seconds after it begins fails the stop; the hold
	// ends at the latest psiTDeliveryCap after the entry, and a delivery gate opened psiTDeliveryLatest after the entry
	// or later leaves too little of those six seconds for the row to decide anything.
	psiTDeliveryCap    = 4 * time.Second
	psiTDeliveryLatest = 5 * time.Second
	// psiTEscalationExpiry is how long after its start an escalation whose exit was not delivered fails the stop.
	psiTEscalationExpiry = 6 * time.Second
	// psiTMinHold is the shortest hold that still shows anything: a reap so late that less remains decides nothing.
	psiTMinHold = 500 * time.Millisecond
	// psiTSampleWait bounds the wait for the row's watcher to finish its sample once the release was seen open.
	psiTSampleWait = 5 * time.Second
	// psiTHoldWait bounds the wait for a hook to be called.
	psiTHoldWait = 15 * time.Second
	// psiTWindowWait bounds the wait for the stop's entry into the proxy prerequisite after Run's context ended.
	psiTWindowWait = 10 * time.Second
	// psiTRunBound bounds Run's return once the worker's release was observed, and Run's return in the row's end.
	psiTRunBound = 30 * time.Second
	// psiTLateCeiling bounds the wait for the late-work barrier once every hold was released.
	psiTLateCeiling = 20 * time.Second
)

// The modes of a psiTHold: it records every call, and holds none, only its first, or every one.
const (
	psiTObserve = iota
	psiTHoldFirst
	psiTHoldEvery
)

// psiTCall is one call of a hook.
type psiTCall struct {
	pid       int
	committed bool
	err       error
	at        time.Time
	// held is whether the call waits for the release; returned is whether it has returned, and left when the hold
	// noted that.
	held, returned bool
	left           time.Time
}

// psiTHold records the calls of one hook and holds them, by its mode, until it is released.
type psiTHold struct {
	mode    int
	mu      sync.Mutex
	calls   []psiTCall
	changed chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func psiTNewHold(mode int) *psiTHold {
	return &psiTHold{mode: mode, changed: make(chan struct{}, 1), gate: make(chan struct{})}
}

// notify wakes a waiter of await.
func (h *psiTHold) notify() {
	select {
	case h.changed <- struct{}{}:
	default:
	}
}

// enter records c, holds it until the release when the mode holds it, and records its return.
func (h *psiTHold) enter(c psiTCall) {
	h.mu.Lock()
	i := len(h.calls)
	c.held = h.mode == psiTHoldEvery || h.mode == psiTHoldFirst && i == 0
	h.calls = append(h.calls, c)
	h.mu.Unlock()
	h.notify()
	if c.held {
		<-h.gate
	}
	h.mu.Lock()
	h.calls[i].returned, h.calls[i].left = true, time.Now()
	h.mu.Unlock()
	h.notify()
}

// release lets every held call and every later call go on.
func (h *psiTHold) release() { h.once.Do(func() { close(h.gate) }) }

// recorded returns a copy of the calls so far.
func (h *psiTHold) recorded() []psiTCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.calls)
}

// pending returns the calls that are held and have not returned.
func (h *psiTHold) pending() []psiTCall {
	return slices.DeleteFunc(h.recorded(), func(c psiTCall) bool { return !c.held || c.returned })
}

// await waits until a call matches and returns it; failure is what the row reports when none does within
// psiTHoldWait. The bound is hang protection: a match that is there when it passes is still taken.
func (h *psiTHold) await(t *testing.T, failure string, match func(psiTCall) bool) (psiTCall, bool) {
	t.Helper()
	find := func() (psiTCall, bool) {
		calls := h.recorded()
		if i := slices.IndexFunc(calls, match); i >= 0 {
			return calls[i], true
		}
		return psiTCall{}, false
	}
	deadline := time.NewTimer(psiTHoldWait)
	defer deadline.Stop()
	for {
		if c, ok := find(); ok {
			return c, true
		}
		select {
		case <-h.changed:
		case <-deadline.C:
			if c, ok := find(); ok {
				return c, true
			}
			t.Errorf("%s within %v; calls %+v", failure, psiTHoldWait, h.recorded())
			return psiTCall{}, false
		}
	}
}

// psiTWindow is what the stop exposed at its entry into the proxy prerequisite.
type psiTWindow struct {
	entry, deadline time.Time
	released, late  <-chan struct{}
}

// psiTRelease is what the row's watcher found as soon as it saw the worker's release open: when, the calls of the held
// exit delivery, the journal and the state of the proxy's pid record.
type psiTRelease struct {
	at         time.Time
	reaps      []psiTCall
	journal    []byte
	journalErr error
	record     psiTEntry
}

// psiTClosing is what the LivenessClosing hook found on its entry for one worker: whether the worker's release was
// open, the journal, the state of the proxy's pid record, and the proxies whose delivered exit had returned.
type psiTClosing struct {
	pid        int
	released   bool
	journal    []byte
	journalErr error
	record     psiTEntry
	delivered  []int
}

// psiTEntry is what the state root holds at a name: nothing, a regular file with its bytes, or an entry of another
// kind. info identifies a present entry.
type psiTEntry struct {
	Kind string
	Data string
	info fs.FileInfo
}

// psiTEntryOf reads the entry name of the row's state root without following it and reads at most hprTMaxAnswer bytes
// of a regular file. It runs in hooks too, so it reports a failure in the entry rather than through the test.
func psiTEntryOf(r *hprTRestartRow, name string) psiTEntry {
	info, err := r.stateRoot.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return psiTEntry{Kind: "absent"}
	case err != nil:
		return psiTEntry{Kind: "unreadable: " + err.Error()}
	case info.IsDir():
		return psiTEntry{Kind: "directory", info: info}
	case !info.Mode().IsRegular():
		return psiTEntry{Kind: info.Mode().Type().String(), info: info}
	}
	f, err := r.stateRoot.Open(name)
	if err != nil {
		return psiTEntry{Kind: "unreadable: " + err.Error()}
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, hprTMaxAnswer+1))
	switch {
	case err != nil:
		return psiTEntry{Kind: "unreadable: " + err.Error()}
	case len(raw) > hprTMaxAnswer:
		return psiTEntry{Kind: "oversized"}
	}
	return psiTEntry{Kind: "file", Data: string(raw), info: info}
}

// readable reports whether e was read completely: an entry that could not be read, or a file longer than the row
// reads, is no evidence of what the state root holds.
func (e psiTEntry) readable() bool {
	return e.Kind != "oversized" && !strings.HasPrefix(e.Kind, "unreadable")
}

// same reports whether e and o are the same entry with the same contents.
func (e psiTEntry) same(o psiTEntry) bool {
	return e.Kind == o.Kind && e.Data == o.Data && (e.info == nil) == (o.info == nil) && (e.info == nil || os.SameFile(e.info, o.info))
}

// psiTStateNames are the state root's proxy entries a late write could change: the pid record, its decimal mirror and
// the serving version.
var psiTStateNames = []string{"proxy.pid.json", "proxy.pid", "proxy-serving-version.txt"}

// psiTSnapshot is the journal's bytes and the state root's proxy entries at one moment.
type psiTSnapshot struct {
	journal []byte
	entries map[string]psiTEntry
}

// psiTReadJournal reads the row's whole journal through the descriptor the row holds. It runs in hooks too.
func psiTReadJournal(r *hprTRestartRow) ([]byte, error) {
	buf := make([]byte, hprTMaxJournal+1)
	n, err := r.journal.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if n > hprTMaxJournal {
		return nil, fmt.Errorf("the lifecycle journal is longer than %d bytes", hprTMaxJournal)
	}
	return buf[:n], nil
}

// psiTSnap takes the row's snapshot. A journal or an entry that cannot be read completely fails the row: it could
// not show a later change.
func psiTSnap(t *testing.T, r *hprTRestartRow) psiTSnapshot {
	t.Helper()
	journal, err := psiTReadJournal(r)
	if err != nil {
		t.Fatalf("read the lifecycle journal: %v", err)
	}
	s := psiTSnapshot{journal: journal, entries: map[string]psiTEntry{}}
	for _, name := range psiTStateNames {
		e := psiTEntryOf(r, name)
		if !e.readable() {
			t.Fatalf("the state root's %s cannot be compared: %s", name, e.Kind)
		}
		s.entries[name] = e
	}
	return s
}

// psiTParse returns the complete records of a journal's bytes; an unterminated last line is an append in progress and
// is left out.
func psiTParse(raw []byte) ([]pbwTRecord, error) {
	lines := strings.Split(string(raw), "\n")
	var out []pbwTRecord
	for _, line := range lines[:len(lines)-1] {
		var rec pbwTRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return nil, fmt.Errorf("lifecycle journal line %q is not a record: %w", line, err)
		}
		if err := json.Unmarshal([]byte(line), &rec.raw); err != nil {
			return nil, fmt.Errorf("lifecycle journal line %q is not an object: %w", line, err)
		}
		out = append(out, rec)
	}
	return out, nil
}

// psiTEvents returns the records of event in raw, or the reason raw could not be read.
func psiTEvents(raw []byte, readErr error, event string) ([]pbwTRecord, error) {
	if readErr != nil {
		return nil, readErr
	}
	records, err := psiTParse(raw)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(records, func(rec pbwTRecord) bool { return rec.Event != event }), nil
}

// psiTHolds configures a row's supervisor: the hooks it holds, each nil when the row does not hold it, and whether its
// end waits for the late-work barrier, which only an incomplete stop must close.
type psiTHolds struct {
	// start, publication and exit hold ProxyStarting, the ProxyPublication calls of the returning phase and
	// ProxyExitDelivered.
	start, publication, exit *psiTHold
	late                     bool
}

// psiTRun is the row's supervisor, run in this process.
type psiTRun struct {
	psiTHolds
	r *hprTRestartRow
	// fixed records the ProxyPublication calls of the fixed phase and published the Published calls; neither holds.
	fixed, published *psiTHold
	cancel           context.CancelFunc
	ready            chan int
	port             int
	began            time.Time
	done             chan struct{}
	// result is read only once done is closed.
	result     error
	stderr     hprTCapped
	window     atomic.Pointer[psiTWindow]
	windows    atomic.Int32
	windowSeen chan struct{}
	// release is written once by the watcher, before it closes releaseSeen.
	release     atomic.Pointer[psiTRelease]
	releaseSeen chan struct{}
	quit        chan struct{}
	// watched is closed by the watcher when it returns.
	watched    chan struct{}
	closingsMu sync.Mutex
	closings   []psiTClosing
	stoppedAt  time.Time
	drained    chan struct{}
	scanErr    error
	ended      sync.Once
}

// psiTStart runs serveshim.Run in this process for the stand-in row r, with the owned fixture worker, the row's proxy
// port and recovery interval, and the holds given. The caller defers end at once, after the row's teardown, so that
// it runs first, and then waits for readiness.
func psiTStart(t *testing.T, r *hprTRestartRow, holds psiTHolds) *psiTRun {
	t.Helper()
	run := &psiTRun{
		psiTHolds: holds, r: r, fixed: psiTNewHold(psiTObserve), published: psiTNewHold(psiTObserve),
		ready: make(chan int, 1), done: make(chan struct{}), windowSeen: make(chan struct{}),
		releaseSeen: make(chan struct{}), quit: make(chan struct{}), watched: make(chan struct{}), drained: make(chan struct{}),
	}
	hooks := serveshim.Hooks{
		ProxyStopWindow: func(entry, deadline time.Time, released, late <-chan struct{}) {
			run.windows.Add(1)
			if !run.window.CompareAndSwap(nil, &psiTWindow{entry: entry, deadline: deadline, released: released, late: late}) {
				return
			}
			close(run.windowSeen)
		},
		ProxyPublication: func(phase serveshim.ProxyPublicationPhase, pid int, committed bool, err error) {
			c := psiTCall{pid: pid, committed: committed, err: err, at: time.Now()}
			switch {
			case phase == serveshim.ProxyPublicationFixed:
				run.fixed.enter(c)
			case phase == serveshim.ProxyPublicationReturning && run.publication != nil:
				run.publication.enter(c)
			}
		},
		Published: func(pid int) { run.published.enter(psiTCall{pid: pid, at: time.Now()}) },
		LivenessClosing: func(pid int) {
			// The release and the held calls are read first, before any file: they are what the stop had done when the
			// close began, up to the reads of the files that follow.
			c := psiTClosing{pid: pid}
			if w := run.window.Load(); w != nil {
				c.released = stopTClosed(w.released)
			}
			if run.exit != nil {
				for _, d := range run.exit.recorded() {
					if d.returned {
						c.delivered = append(c.delivered, d.pid)
					}
				}
			}
			c.journal, c.journalErr = psiTReadJournal(r)
			c.record = psiTEntryOf(r, "proxy.pid.json")
			run.closingsMu.Lock()
			run.closings = append(run.closings, c)
			run.closingsMu.Unlock()
		},
	}
	if run.start != nil {
		hooks.ProxyStarting = func() { run.start.enter(psiTCall{at: time.Now()}) }
	}
	if run.exit != nil {
		hooks.ProxyExitDelivered = func(pid int) { run.exit.enter(psiTCall{pid: pid, at: time.Now()}) }
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	launcher := verFirst2TLauncher(t, r.home, exe)
	fixture := gatewaytest.NewEnv(r.home, nil, nil, map[string]string{
		"MODEL_GATEWAY_STATE_DIR":                  r.state,
		"CODEX_GATEWAY_PROXY_PORT":                 strconv.Itoa(r.proxyPort),
		"CODEX_GATEWAY_PROXY_RECOVERY_INTERVAL_MS": hprTRecoveryInterval,
		ownedWorkerKey:                             "1",
	})
	entries := make([]string, 0, len(fixture))
	for k, v := range fixture {
		entries = append(entries, k+"="+v)
	}
	pr, pw := io.Pipe()
	go func() {
		defer close(run.drained)
		defer func() { _ = pr.Close() }()
		lines := bufio.NewScanner(pr)
		for lines.Scan() {
			if v, ok := strings.CutPrefix(lines.Text(), "model-gateway shim supervisor listening on 127.0.0.1:"); ok {
				if n, err := strconv.Atoi(v); err == nil {
					select {
					case run.ready <- n:
					default:
					}
				}
			}
		}
		run.scanErr = lines.Err()
		_, _ = io.Copy(io.Discard, pr)
	}()
	ctx, cancel := context.WithCancel(t.Context())
	run.cancel = cancel
	// The shared row's waits end early once Run returned, and its journal checks expect this process's start record.
	r.sup.finished, r.sup.pid = run.done, os.Getpid()
	// Every stand-in this Run starts starts after this moment, so its own exit timer cannot end it earlier than
	// hprTStandInLife after it.
	run.began = time.Now()
	go run.watch()
	go func() {
		defer close(run.done)
		run.result = serveshim.Run(serveshim.WithHooks(ctx, hooks), serveshim.Options{
			Environment: entries, Home: func() (string, error) { return r.home, nil }, Executable: launcher,
			Version: fixtureVersion, Stdout: pw, Stderr: &run.stderr,
		})
		_ = pw.Close()
	}()
	return run
}

// watch is the release's watcher, started once before Run and always joined by end. It waits for the stop's window
// and then for the window's release, either of them only until quit is closed, so that what it reads is what the stop
// had done when it opened the release, up to the watcher's own scheduling: the time and the held calls first, then the
// files. A release and quit that are ready together are settled by a second look at quit, so that a watcher woken
// with quit already closed reads no file.
func (run *psiTRun) watch() {
	defer close(run.watched)
	select {
	case <-run.windowSeen:
	case <-run.quit:
		return
	}
	select {
	case <-run.window.Load().released:
	case <-run.quit:
		return
	}
	if stopTClosed(run.quit) {
		return
	}
	rel := &psiTRelease{at: time.Now()}
	if run.exit != nil {
		rel.reaps = run.exit.recorded()
	}
	rel.journal, rel.journalErr = psiTReadJournal(run.r)
	rel.record = psiTEntryOf(run.r, "proxy.pid.json")
	run.release.Store(rel)
	close(run.releaseSeen)
}

// awaitReady waits for Run's readiness line and keeps the public port it names.
func (run *psiTRun) awaitReady(t *testing.T) {
	t.Helper()
	port, ok := stopTAwait(t, (<-chan int)(run.ready), stopTBound, "the supervisor's readiness line")
	if !ok {
		t.FailNow()
	}
	run.port = port
}

// awaitWorker waits until a worker's eligible record was published and a health request through Run's public listener
// was answered by that worker, which proves it running and eligible, and returns its pid.
func (run *psiTRun) awaitWorker(t *testing.T) int {
	t.Helper()
	c, ok := run.published.await(t, "test infrastructure: no worker's eligible record was published", func(psiTCall) bool { return true })
	if !ok {
		t.FailNow()
	}
	var last string
	reached := false
	stopTPoll(t, stopTBound, fmt.Sprintf("a health request through the supervisor answered by worker %d", c.pid), func() bool {
		status, body, err := hprTGetPublic(t.Context(), run.port, "/healthz?probe=1")
		var doc struct {
			PID int `json:"pid"`
		}
		reached = err == nil && status == http.StatusOK && json.Unmarshal(body, &doc) == nil && doc.PID == c.pid
		last = fmt.Sprintf("status %d, body %q, %v", status, body, err)
		return reached || stopTClosed(run.done)
	})
	if !reached {
		t.Fatalf("test infrastructure: worker %d did not answer through the supervisor; last answer %s; stderr %s", c.pid, last, run.stderr.String())
	}
	return c.pid
}

// stop ends Run's context: an orderly stop without stop records.
func (run *psiTRun) stop() {
	run.stoppedAt = time.Now()
	run.cancel()
}

// releaseAll releases every hold.
func (run *psiTRun) releaseAll() {
	for _, h := range []*psiTHold{run.start, run.publication, run.exit} {
		if h != nil {
			h.release()
		}
	}
}

// awaitDone waits until Run returned; failure is what the row reports when it does not within psiTRunBound.
func (run *psiTRun) awaitDone(t *testing.T, failure string) bool {
	t.Helper()
	timer := time.NewTimer(psiTRunBound)
	defer timer.Stop()
	select {
	case <-run.done:
		return true
	case <-timer.C:
		if stopTClosed(run.done) {
			return true
		}
	}
	t.Errorf("%s within %v; %s", failure, psiTRunBound, run.diagnostics())
	return false
}

// end releases every hold, ends Run's context, waits for Run's return, ends the release's watcher and, when the row
// asked for it, waits for the late-work barrier the stop exposed, each with a finite bound, and for the reader of
// Run's output. The watcher is joined on every path, whether or not Run returned or the stop's window was seen. A
// watcher that looked at quit before end closed it may still be reading the journal and the pid record while end
// waits; only a watcher or a Run that misses its bound is left, reported, to the test binary's own timeout and the
// package's leak check, and such a watcher can read fixture files after the row's teardown began.
func (run *psiTRun) end(t *testing.T) {
	t.Helper()
	run.ended.Do(func() {
		run.releaseAll()
		run.cancel()
		returned := run.awaitDone(t, "Run did not return after its context ended")
		close(run.quit)
		run.joinWatcher(t)
		if !returned {
			return
		}
		if w := run.window.Load(); w != nil && run.late {
			run.awaitLate(t, w)
		}
		<-run.drained
		if run.scanErr != nil {
			t.Errorf("read the supervisor's stdout: %v", run.scanErr)
		}
	})
}

// joinWatcher waits, bounded by psiTSampleWait, for the release's watcher to return. end closes quit first, so a
// watcher still waiting for the window or the release returns at once.
func (run *psiTRun) joinWatcher(t *testing.T) {
	t.Helper()
	timer := time.NewTimer(psiTSampleWait)
	defer timer.Stop()
	select {
	case <-run.watched:
	case <-timer.C:
		if !stopTClosed(run.watched) {
			t.Errorf("test infrastructure: the row's release watcher did not return within %v", psiTSampleWait)
		}
	}
}

// diagnostics describes what the row knows of the proxy's lifetimes and the stop: the stand-ins' reports, the calls of
// every hook, the journal's events with their children and signals, the proxy entries of the state root, and what it
// cannot observe.
func (run *psiTRun) diagnostics() string {
	var b strings.Builder
	_, _ = run.r.fill()
	run.r.parse()
	fmt.Fprintf(&b, "stand-in reports %+v", run.r.reports)
	for _, h := range []struct {
		name string
		hold *psiTHold
	}{{"ProxyStarting", run.start}, {"ProxyPublication returning", run.publication}, {"ProxyPublication fixed", run.fixed}, {"ProxyExitDelivered", run.exit}, {"Published", run.published}} {
		if h.hold != nil {
			fmt.Fprintf(&b, "; %s calls %+v", h.name, h.hold.recorded())
		}
	}
	raw, err := psiTReadJournal(run.r)
	records, parseErr := psiTParse(raw)
	fmt.Fprintf(&b, "; journal (%v, %v):", err, parseErr)
	for _, rec := range records {
		fmt.Fprintf(&b, " [%s", rec.Event)
		if rec.Child != nil {
			token := "-"
			if rec.Child.StartToken != nil {
				token = *rec.Child.StartToken
			}
			fmt.Fprintf(&b, " child %s %d token %s", rec.Child.Component, rec.Child.PID, token)
		}
		if rec.Signal != nil {
			fmt.Fprintf(&b, " signal %s", *rec.Signal)
		}
		if rec.ErrorType != nil {
			fmt.Fprintf(&b, " errorType %s", *rec.ErrorType)
		}
		b.WriteString("]")
	}
	for _, name := range psiTStateNames {
		e := psiTEntryOf(run.r, name)
		fmt.Fprintf(&b, "; %s %s %q", name, e.Kind, e.Data)
	}
	// The serial of a proxy lifetime and the signals the supervisor attempted are kept inside the package.
	fmt.Fprintf(&b, "; not observable here: the lifetimes' serials and the signals attempted, beyond the journal's signal fields; stderr %s", run.stderr.String())
	return b.String()
}

// awaitLate waits, with a finite ceiling, until the late-work barrier w exposed is closed. On timeout it fails the
// row with the row's diagnostics.
func (run *psiTRun) awaitLate(t *testing.T, w *psiTWindow) bool {
	t.Helper()
	timer := time.NewTimer(psiTLateCeiling)
	defer timer.Stop()
	select {
	case <-w.late:
		return true
	case <-timer.C:
		if stopTClosed(w.late) {
			return true
		}
	}
	t.Errorf("the late work of the incomplete proxy stop did not end within %v of the release of every hold; %s", psiTLateCeiling, run.diagnostics())
	return false
}

// awaitWindow waits for the stop's entry into the proxy prerequisite and checks it: exactly one entry, after the
// row's stop, whose deadline lies psiTDeadline after it.
func (run *psiTRun) awaitWindow(t *testing.T) *psiTWindow {
	t.Helper()
	timer := time.NewTimer(psiTWindowWait)
	defer timer.Stop()
	select {
	case <-run.windowSeen:
	case <-timer.C:
		if !stopTClosed(run.windowSeen) {
			t.Fatalf("the stop did not enter the proxy prerequisite within %v of Run's context ending; %s", psiTWindowWait, run.diagnostics())
		}
	}
	w := run.window.Load()
	if w.entry.Before(run.stoppedAt) {
		t.Errorf("the proxy stop's entry %v lies before the row's stop %v", w.entry, run.stoppedAt)
	}
	if got := w.deadline.Sub(w.entry); got != psiTDeadline {
		t.Errorf("the proxy stop's deadline lies %v after its entry; want %v", got, psiTDeadline)
	}
	return w
}

// awaitReleased waits on the worker's release itself and fails the row when it was not open by the deadline plus
// psiTSlack, then waits on, bounded, so that the rest of the row can still be read. Only then does it wait, with its
// own bound, for the watcher's sample, which it returns; a sample that does not come is the row's own failure. The
// returned time is the earlier of the row's and the watcher's sightings, an upper bound of the release, never a lower
// one.
func (run *psiTRun) awaitReleased(t *testing.T, w *psiTWindow) psiTRelease {
	t.Helper()
	timer := time.NewTimer(time.Until(w.deadline.Add(psiTSlack)))
	defer timer.Stop()
	var seen time.Time
	select {
	case <-w.released:
		seen = time.Now()
	case <-timer.C:
		if stopTClosed(w.released) {
			seen = time.Now()
			break
		}
		t.Errorf("the worker's release was not open %v after the proxy stop's deadline (entry %v, deadline %v); %s", psiTSlack, w.entry, w.deadline, run.diagnostics())
		late := time.NewTimer(psiTRunBound)
		defer late.Stop()
		select {
		case <-w.released:
			seen = time.Now()
		case <-late.C:
			t.FailNow()
		}
	}
	sample := time.NewTimer(psiTSampleWait)
	defer sample.Stop()
	select {
	case <-run.releaseSeen:
	case <-sample.C:
		if !stopTClosed(run.releaseSeen) {
			t.Fatalf("test infrastructure: the row's watcher did not finish its sample within %v of the release it saw", psiTSampleWait)
		}
	}
	rel := *run.release.Load()
	if seen.Before(rel.at) {
		rel.at = seen
	}
	return rel
}

// awaitResult waits for Run's return and returns its error's text, or "nil".
func (run *psiTRun) awaitResult(t *testing.T) string {
	t.Helper()
	if !run.awaitDone(t, "Run did not return after the worker's release") {
		t.FailNow()
	}
	if run.result == nil {
		return "nil"
	}
	return run.result.Error()
}

// closingsOf returns the liveness closes so far.
func (run *psiTRun) closingsOf() []psiTClosing {
	run.closingsMu.Lock()
	defer run.closingsMu.Unlock()
	return slices.Clone(run.closings)
}

// checkWorkerClosed checks that the worker pid's liveness closed exactly once, and that every close found the worker's
// release open, and returns that close.
func (run *psiTRun) checkWorkerClosed(t *testing.T, worker int) (psiTClosing, bool) {
	t.Helper()
	var pids []int
	var mine []psiTClosing
	for _, c := range run.closingsOf() {
		if !c.released {
			t.Errorf("worker %d's liveness closes while the worker's release is still closed", c.pid)
		}
		pids = append(pids, c.pid)
		if c.pid == worker {
			mine = append(mine, c)
		}
	}
	if len(mine) != 1 {
		t.Errorf("worker %d's liveness closed %d times; want once (closes of pids %v)", worker, len(mine), pids)
		return psiTClosing{}, false
	}
	return mine[0], true
}

// checkKilled checks, at the release rel, that the supervisor had reaped proxy id after its SIGKILL and was holding
// that reap's delivery: the held ProxyExitDelivered call of id was there, and still held, when the release was seen
// open. The proxy ignored SIGTERM, so only a SIGKILL or its own exit timer ended it; a reap before the timer could
// have run, with no exit the row asked for on the witness, leaves the SIGKILL. noReap is what the row reports when
// no reap was there.
func (run *psiTRun) checkKilled(t *testing.T, rel psiTRelease, id hprTIdentity, noReap string) (psiTCall, bool) {
	t.Helper()
	i := slices.IndexFunc(rel.reaps, func(c psiTCall) bool { return c.pid == id.PID })
	if i < 0 {
		t.Errorf("%s; reaps %+v; %s", noReap, rel.reaps, run.diagnostics())
		return psiTCall{}, false
	}
	reap := rel.reaps[i]
	if !reap.held || reap.returned {
		t.Errorf("the delivery of proxy %d's exit was not held at the release: %+v", id.PID, reap)
	}
	if life := run.began.Add(hprTStandInLife); !reap.at.Before(life) {
		t.Errorf("test infrastructure: proxy %d was reaped at %v, when its own exit timer could have ended it (it started after %v); the row cannot tell its SIGKILL from that timer", id.PID, reap.at, run.began)
		return reap, false
	}
	run.r.poll(t)
	if rep, ok := run.r.find("exit", id.Nonce); ok {
		t.Errorf("test infrastructure: stand-in %d exited on a request of its own: %+v", id.PID, rep)
		return reap, false
	}
	return reap, true
}

// checkStopped checks what every incomplete row requires once Run returned: the worker's release was open when Run
// returned and at every close of a worker's liveness; the worker the row established closed exactly once, and the
// journal held exactly one proxy-stop-incomplete record both when the release was seen open and when that worker's
// close began; the stop entered the proxy prerequisite once; the journal holds exactly one proxy-stop-incomplete
// record, carrying this supervisor's identity and the outcome, and ends with this supervisor's exit with status 1. It
// returns that record and the snapshot at Run's return.
func (run *psiTRun) checkStopped(t *testing.T, w *psiTWindow, rel psiTRelease, worker int) (pbwTRecord, psiTSnapshot) {
	t.Helper()
	if !stopTClosed(w.released) {
		t.Errorf("Run returned while the worker's release was still closed")
	}
	if got, err := psiTEvents(rel.journal, rel.journalErr, "proxy-stop-incomplete"); err != nil || len(got) != 1 {
		t.Errorf("when the worker's release was seen open the journal held %d proxy-stop-incomplete records (%v); want 1, appended before the release: %q", len(got), err, rel.journal)
	}
	if c, ok := run.checkWorkerClosed(t, worker); ok {
		if got, err := psiTEvents(c.journal, c.journalErr, "proxy-stop-incomplete"); err != nil || len(got) != 1 {
			t.Errorf("when worker %d's liveness close began the journal held %d proxy-stop-incomplete records (%v); want 1: %q", worker, len(got), err, c.journal)
		}
	}
	if n := run.windows.Load(); n != 1 {
		t.Errorf("the stop entered the proxy prerequisite %d times; want once", n)
	}
	snap := psiTSnap(t, run.r)
	records := pbwTJournal(t, run.r)
	var incomplete []pbwTRecord
	for _, rec := range records {
		if rec.Event == "proxy-stop-incomplete" {
			incomplete = append(incomplete, rec)
		}
	}
	if len(incomplete) != 1 {
		t.Fatalf("the journal holds %d proxy-stop-incomplete records; want 1: %q", len(incomplete), snap.journal)
	}
	got := incomplete[0]
	want := struct {
		Component, StartedAt, Outcome string
		PID                           int
	}{"supervisor", records[0].StartedAt, "stop-incomplete", os.Getpid()}
	if diff := gocmp.Diff(want, struct {
		Component, StartedAt, Outcome string
		PID                           int
	}{got.Component, got.StartedAt, got.Outcome, got.PID}); diff != "" || want.StartedAt == "" {
		t.Errorf("the incomplete stop's supervisor fields (-want +got):\n%s\nrecord %v", diff, got.raw)
	}
	last := records[len(records)-1]
	if last.Event != "supervisor-exit" || last.PID != os.Getpid() || last.ExitCode == nil || *last.ExitCode != 1 {
		t.Errorf("the journal does not end with this supervisor's exit with status 1: %v", last.raw)
	}
	return got, snap
}

// afterLate checks that the late-work barrier is still closed while a held call is pending, which the stop counts as
// late work, then releases every hold, waits for the barrier and checks that the journal and the state root's proxy
// entries are still what they were when Run returned.
func (run *psiTRun) afterLate(t *testing.T, w *psiTWindow, at psiTSnapshot) {
	t.Helper()
	pending := 0
	for _, h := range []struct {
		name string
		hold *psiTHold
	}{{"ProxyStarting", run.start}, {"ProxyPublication", run.publication}, {"ProxyExitDelivered", run.exit}} {
		if h.hold == nil {
			continue
		}
		calls := h.hold.pending()
		pending += len(calls)
		if len(calls) != 0 && stopTClosed(w.late) {
			t.Errorf("the late-work barrier closed while the held %s calls %+v were pending", h.name, calls)
		}
	}
	if pending == 0 {
		t.Errorf("test infrastructure: no held call was pending before the release of the holds; the row shows nothing about the late work it holds")
	}
	run.releaseAll()
	if !run.awaitLate(t, w) {
		return
	}
	after := psiTSnap(t, run.r)
	if diff := gocmp.Diff(string(at.journal), string(after.journal)); diff != "" {
		t.Errorf("the journal changed after Run returned (-at return +after the late work):\n%s", diff)
	}
	for _, name := range psiTStateNames {
		if a, b := at.entries[name], after.entries[name]; !a.same(b) {
			t.Errorf("%s changed after Run returned: %s %q at return, %s %q after the late work", name, a.Kind, a.Data, b.Kind, b.Data)
		}
	}
}

// psiTKeys returns m's keys in order.
func psiTKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// psiTChildFailure describes how rec differs from the record of an escalation that failed for the proxy pid after a
// SIGKILL: exactly the supervisor's fields, the outcome, the signal and the child, which is that proxy with exactly its
// component, pid and start token (token, or any nonempty one when token is empty), and the signal SIGKILL. It returns
// "" when rec is that record.
func psiTChildFailure(rec pbwTRecord, pid int, token string) string {
	child, _ := rec.raw["child"].(map[string]any)
	switch {
	case !slices.Equal(psiTKeys(rec.raw), []string{"at", "child", "component", "event", "outcome", "pid", "signal", "startedAt"}):
		return fmt.Sprintf("its fields are %q", psiTKeys(rec.raw))
	case !slices.Equal(psiTKeys(child), []string{"component", "pid", "startToken"}):
		return fmt.Sprintf("its child's fields are %q", psiTKeys(child))
	case rec.Child.Component != "proxy" || rec.Child.PID != pid:
		return fmt.Sprintf("child is not proxy %d", pid)
	case rec.Child.StartToken == nil || *rec.Child.StartToken == "" || token != "" && *rec.Child.StartToken != token:
		return fmt.Sprintf("child's start token is not %q", token)
	case rec.Signal == nil || *rec.Signal != "SIGKILL":
		return "signal is not SIGKILL"
	}
	return ""
}

// psiTJoinFailure describes how rec differs from the record of a monitor join that failed with no signal attempted for
// it: exactly the supervisor's fields, the outcome and errorType monitor-join. It returns "" when rec is that record.
func psiTJoinFailure(rec pbwTRecord) string {
	if keys := psiTKeys(rec.raw); !slices.Equal(keys, []string{"at", "component", "errorType", "event", "outcome", "pid", "startedAt"}) {
		return fmt.Sprintf("its fields are %q", keys)
	}
	if rec.ErrorType == nil || *rec.ErrorType != "monitor-join" {
		return "errorType is not monitor-join"
	}
	return ""
}

// psiTExitCount returns how many proxy-exit records of the proxy pid the journal holds.
func psiTExitCount(records []pbwTRecord, pid int) int {
	n := 0
	for _, rec := range records {
		if rec.Event == "proxy-exit" && rec.Child != nil && rec.Child.PID == pid {
			n++
		}
	}
	return n
}

// psiTCheckProxyGone checks a sample taken when: the journal held exactly one exit record of the proxy pid, with
// SIGTERM, and its pid record was removed.
func psiTCheckProxyGone(t *testing.T, when string, journal []byte, journalErr error, record psiTEntry, pid int) {
	t.Helper()
	exits, err := psiTEvents(journal, journalErr, "proxy-exit")
	exits = slices.DeleteFunc(exits, func(rec pbwTRecord) bool { return rec.Child == nil || rec.Child.PID != pid })
	switch {
	case err != nil || len(exits) != 1:
		t.Errorf("%s the journal held %d exit records of proxy %d (%v); want 1: %q", when, len(exits), pid, err, journal)
	case exits[0].Signal == nil || *exits[0].Signal != "SIGTERM":
		t.Errorf("%s the exit record of proxy %d carried signal %v; want SIGTERM: %v", when, pid, exits[0].Signal, exits[0].raw)
	}
	if record.Kind != "absent" {
		t.Errorf("%s proxy.pid.json was %s %q; want it removed", when, record.Kind, record.Data)
	}
}

// TestProxyStoppedBeforeWorkerRelease decides, in Run's own process and with the stop's own release channel, that an
// ordered stop releases its worker only once the exit of the proxy it stopped was delivered: while the delivery of the
// reaped proxy's exit is held, the release stays closed and no worker's liveness closes; once it is delivered, the
// release opens by the deadline, and when the worker's liveness close begins the journal already holds the proxy's
// exit with its SIGTERM and its pid record is gone; the same holds of the sample taken when the release was seen
// open. Run then returns nil. Every observation is a sighting after the event it follows, never at it: the release and
// the held calls are read when the watcher or the close's hook runs, the files right after, so a record written or
// removed inside that gap passes, and a stop that releases on a fixed delay longer than the hold passes.
func TestProxyStoppedBeforeWorkerRelease(t *testing.T) {
	r := hprTNewRestartRow()
	defer r.teardown(t)
	r.setup(t)
	exit := psiTNewHold(psiTHoldEvery)
	run := psiTStart(t, r, psiTHolds{exit: exit})
	defer run.end(t)
	run.awaitReady(t)
	worker := run.awaitWorker(t)
	proxy := r.awaitStandIn(t, &r.sup)
	r.awaitRecord(t, &r.sup, -1, "proxy-started", proxy.PID)
	pbwTAwaitCommitted(t, r, proxy.PID)
	run.stop()
	w := run.awaitWindow(t)
	reap, ok := exit.await(t, fmt.Sprintf("the supervisor did not reap proxy %d after its SIGTERM", proxy.PID), func(c psiTCall) bool { return c.pid == proxy.PID })
	if !ok {
		return
	}
	// Catches a stop that releases its worker on the proxy's reap, its stop request or anything else short of its
	// delivered exit: the release is watched for the whole hold, and checked once more, directly and without waiting,
	// right before the delivery is let through, since the hold's timer and the release can be ready together. The hold
	// is modest and ends early enough that a correct stop's escalation, which began no earlier than the stop's entry,
	// can still take the delivered exit. What the row saw is only recorded until the fixture's own window is judged: a
	// reap, an observer, a gate or a hook return so late that the escalation could already have given the exit up
	// decides nothing, and nothing the row saw is then reported as the supervisor's fault.
	holdEnd := reap.at.Add(psiTDeliveryHold)
	if latest := w.entry.Add(psiTDeliveryCap); latest.Before(holdEnd) {
		holdEnd = latest
	}
	if holdEnd.Sub(reap.at) < psiTMinHold {
		t.Fatalf("inconclusive: proxy %d was reaped %v after the stop's entry, too late in the escalation's own time to hold its delivered exit; the row decides nothing", proxy.PID, reap.at.Sub(w.entry))
	}
	hold := time.NewTimer(time.Until(holdEnd))
	select {
	case <-w.released:
	case <-hold.C:
	}
	hold.Stop()
	looked := time.Now()
	releasedInHold := stopTClosed(w.released)
	closedInHold := run.closingsOf()
	exit.release()
	// An upper bound of the gate's opening: taken once it was open.
	opened := time.Now()
	left, ok := exit.await(t, fmt.Sprintf("test infrastructure: the held delivery of proxy %d's exit did not return once let through", proxy.PID), func(c psiTCall) bool {
		return c.pid == proxy.PID && c.returned
	})
	if !ok {
		t.FailNow()
	}
	cutoff, expiry := w.entry.Add(psiTDeliveryLatest), w.entry.Add(psiTEscalationExpiry)
	switch {
	case !looked.Before(expiry):
		t.Fatalf("inconclusive: the row looked at the release %v after the stop's entry, with proxy %d's delivery still held past the earliest time its escalation may give the exit up; the row decides nothing (released %t, closes %+v)", looked.Sub(w.entry), proxy.PID, releasedInHold, closedInHold)
	case !opened.Before(cutoff):
		t.Fatalf("inconclusive: the delivery of proxy %d's exit was open only %v after the stop's entry, too late in the escalation's own time; the row decides nothing (released %t, closes %+v)", proxy.PID, opened.Sub(w.entry), releasedInHold, closedInHold)
	case !left.left.Before(cutoff):
		t.Fatalf("inconclusive: the held delivery of proxy %d's exit returned only %v after the stop's entry, too late in the escalation's own time; the row decides nothing (released %t, closes %+v)", proxy.PID, left.left.Sub(w.entry), releasedInHold, closedInHold)
	}
	if releasedInHold {
		t.Errorf("the worker's release opened while the exit of proxy %d was held after its reap", proxy.PID)
	}
	if len(closedInHold) != 0 {
		t.Errorf("worker liveness closed while the exit of proxy %d was held: %+v", proxy.PID, closedInHold)
	}
	rel := run.awaitReleased(t, w)
	psiTCheckProxyGone(t, "when the worker's release was seen open", rel.journal, rel.journalErr, rel.record, proxy.PID)
	if got := run.awaitResult(t); got != "nil" {
		t.Errorf("Run returned %q; want nil after an orderly stop; stderr %s", got, run.stderr.String())
	}
	if c, ok := run.checkWorkerClosed(t, worker); ok {
		if !slices.Contains(c.delivered, proxy.PID) {
			t.Errorf("worker %d's liveness close began before the delivery of proxy %d's exit returned (delivered %v)", worker, proxy.PID, c.delivered)
		}
		psiTCheckProxyGone(t, fmt.Sprintf("when worker %d's liveness close began", worker), c.journal, c.journalErr, c.record, proxy.PID)
	}
	records := pbwTJournal(t, r)
	if n := psiTExitCount(records, proxy.PID); n != 1 {
		t.Errorf("the journal holds %d exit records of proxy %d; want 1", n, proxy.PID)
	}
	if slices.ContainsFunc(records, func(rec pbwTRecord) bool { return rec.Event == "proxy-stop-incomplete" }) {
		t.Errorf("a complete proxy stop journaled an incomplete stop")
	}
}

// TestProxyStopIncomplete decides the ordered stop's incomplete branch with the supervisor's own barriers held, never
// with a shortened timer. Each row first establishes a running, eligible worker. The worker's release opens by the
// proxy stop's deadline plus psiTSlack, whatever Run does after it, with the stop's one proxy-stop-incomplete record
// already journaled, and that worker's liveness closes only after it; Run then returns the failure that is true of the
// proxy: a pid record that is kept, a proxy that has none, or a stop whose outcome is unknown. The record carries the
// signal actually sent, or the monitor's join failure and no signal, and nothing else; the supervisor's exit carries
// status 1. The late-work barrier stays closed while a held call is pending; once every hold is released it closes,
// and the journal, the pid record, its mirror and the serving version are what they were when Run returned.
func TestProxyStopIncomplete(t *testing.T) {
	unknown := "model-gateway: proxy recovery did not finish stopping; whether a proxy is still running is unknown"
	tests := map[string]struct {
		run func(t *testing.T, r *hprTRestartRow)
	}{
		// Catches a stop that waits for the held exit delivery, one that removes or claims to remove a record whose
		// proxy's exit was never confirmed, one that reports the monitor's join failure over the escalation's, one
		// that journals the exit after the hold is released, and one that never disconnects the worker.
		"error: a committed proxy whose exit is not delivered after its SIGKILL keeps its pid record": {func(t *testing.T, r *hprTRestartRow) {
			exit := psiTNewHold(psiTHoldEvery)
			run := psiTStart(t, r, psiTHolds{exit: exit, late: true})
			defer run.end(t)
			run.awaitReady(t)
			worker := run.awaitWorker(t)
			proxy := r.awaitStandIn(t, &r.sup)
			r.awaitRecord(t, &r.sup, -1, "proxy-started", proxy.PID)
			committed, rec := pbwTAwaitCommitted(t, r, proxy.PID)
			r.ignoreTerm(t, &r.sup, proxy)
			run.stop()
			w := run.awaitWindow(t)
			rel := run.awaitReleased(t, w)
			run.checkKilled(t, rel, proxy, fmt.Sprintf("proxy %d had not been reaped when the worker's release opened: a stop that gives it up without its SIGKILL fails here", proxy.PID))
			want := fmt.Sprintf("model-gateway: could not confirm that the proxy (PID %d) exited; its pid record is kept", proxy.PID)
			if got := run.awaitResult(t); got != want {
				t.Errorf("Run returned %q; want %q; stderr %s", got, want, run.stderr.String())
			}
			got, at := run.checkStopped(t, w, rel, worker)
			if diff := psiTChildFailure(got, proxy.PID, rec.StartToken); diff != "" {
				t.Errorf("the incomplete stop's record: %s: %v", diff, got.raw)
			}
			if n := psiTExitCount(pbwTJournal(t, r), proxy.PID); n != 0 {
				t.Errorf("the journal holds %d exit records of proxy %d whose exit was never delivered; want none", n, proxy.PID)
			}
			run.afterLate(t, w, at)
			if raw, _, found, err := pbwTReadRecord(r); err != nil || !found || string(raw) != string(committed) {
				t.Errorf("the pid record after the late work: %q, found %t, %v; want the committed %q", raw, found, err, committed)
			}
		}},
		// Catches a stop that waits for a start that cannot return, one that gives the monitor up and releases the
		// worker before the deadline, and one that journals a signal or a child for a join failure.
		"error: a start held before its spawn leaves the stop's outcome unknown": {func(t *testing.T, r *hprTRestartRow) {
			start := psiTNewHold(psiTHoldFirst)
			run := psiTStart(t, r, psiTHolds{start: start, late: true})
			defer run.end(t)
			run.awaitReady(t)
			if _, ok := start.await(t, "test infrastructure: no proxy start reached its hold", func(psiTCall) bool { return true }); !ok {
				return
			}
			worker := run.awaitWorker(t)
			run.stop()
			w := run.awaitWindow(t)
			// The monitor cannot be joined before the deadline, its one retry included, so no correct stop releases
			// the worker earlier. A release seen at or after the deadline is consistent with that retry; it does not
			// show that the retry was made.
			rel := run.awaitReleased(t, w)
			if rel.at.Before(w.deadline) {
				t.Errorf("the worker's release opened %v before the proxy stop's deadline, while the monitor could not yet have been given up", w.deadline.Sub(rel.at))
			}
			if got := run.awaitResult(t); got != unknown {
				t.Errorf("Run returned %q; want %q; stderr %s", got, unknown, run.stderr.String())
			}
			got, at := run.checkStopped(t, w, rel, worker)
			if diff := psiTJoinFailure(got); diff != "" {
				t.Errorf("the incomplete stop's record: %s: %v", diff, got.raw)
			}
			run.afterLate(t, w, at)
			r.absent(t, "proxy.pid.json")
			r.poll(t)
			if len(r.reports) != 0 {
				t.Errorf("a stand-in ran for a start held before its spawn: %+v", r.reports)
			}
		}},
		// Catches a stop that claims a kept record for a proxy whose publication definitively failed, one that waits
		// for the held exit delivery, and one that journals the exit or writes the record after the hold is released.
		"error: a proxy whose publication definitively failed and whose exit is not delivered has no pid record": {func(t *testing.T, r *hprTRestartRow) {
			if err := r.stateRoot.Mkdir("proxy.pid.json", 0o700); err != nil {
				t.Fatal(err)
			}
			blocker, err := r.stateRoot.Lstat("proxy.pid.json")
			if err != nil {
				t.Fatal(err)
			}
			publication, exit := psiTNewHold(psiTHoldFirst), psiTNewHold(psiTHoldEvery)
			run := psiTStart(t, r, psiTHolds{publication: publication, exit: exit, late: true})
			defer run.end(t)
			run.awaitReady(t)
			pub, ok := publication.await(t, "test infrastructure: no proxy publication returned its result", func(psiTCall) bool { return true })
			if !ok {
				return
			}
			if pub.committed || pub.err == nil {
				t.Fatalf("inconclusive: the publication of proxy %d over a directory returned committed %t, %v; want a failure that did not commit", pub.pid, pub.committed, pub.err)
			}
			proxy := r.awaitStandIn(t, &r.sup)
			if proxy.PID != pub.pid {
				t.Fatalf("inconclusive: the stand-in on the port is %d, not the proxy %d whose publication is held", proxy.PID, pub.pid)
			}
			r.ignoreTerm(t, &r.sup, proxy)
			worker := run.awaitWorker(t)
			publication.release()
			// The stop begins only once the failed result is fixed: then no record can be committed for this proxy.
			if _, ok := run.fixed.await(t, fmt.Sprintf("the failed publication of proxy %d was not fixed", proxy.PID), func(c psiTCall) bool {
				return c.pid == proxy.PID && !c.committed && c.err != nil
			}); !ok {
				return
			}
			run.stop()
			w := run.awaitWindow(t)
			rel := run.awaitReleased(t, w)
			run.checkKilled(t, rel, proxy, fmt.Sprintf("proxy %d had not been reaped when the worker's release opened: a stop that gives it up without its SIGKILL fails here", proxy.PID))
			want := fmt.Sprintf("model-gateway: could not confirm that the proxy (PID %d) exited; it has no pid record", proxy.PID)
			if got := run.awaitResult(t); got != want {
				t.Errorf("Run returned %q; want %q; stderr %s", got, want, run.stderr.String())
			}
			got, at := run.checkStopped(t, w, rel, worker)
			if diff := psiTChildFailure(got, proxy.PID, ""); diff != "" {
				t.Errorf("the incomplete stop's record: %s: %v", diff, got.raw)
			}
			if n := psiTExitCount(pbwTJournal(t, r), proxy.PID); n != 0 {
				t.Errorf("the journal holds %d exit records of proxy %d whose exit was never delivered; want none", n, proxy.PID)
			}
			run.afterLate(t, w, at)
			// A directory at the authoritative path is no record; it must still be the row's own directory.
			if info, err := r.stateRoot.Lstat("proxy.pid.json"); err != nil || !info.IsDir() || !os.SameFile(info, blocker) {
				t.Errorf("the authoritative path after the late work is not the row's directory: %v, %v", info, err)
			}
		}},
		// Catches a stop that claims a kept record or no record for a proxy whose publication result is not yet
		// published, one that removes that committed record, one that gives the proxy up without its SIGKILL, and one
		// whose record is neither failure's exact form.
		"error: a proxy whose publication is unresolved when the stop gives up leaves the outcome unknown": {func(t *testing.T, r *hprTRestartRow) {
			publication, exit := psiTNewHold(psiTHoldFirst), psiTNewHold(psiTHoldEvery)
			run := psiTStart(t, r, psiTHolds{publication: publication, exit: exit, late: true})
			defer run.end(t)
			run.awaitReady(t)
			pub, ok := publication.await(t, "test infrastructure: no proxy publication returned its result", func(psiTCall) bool { return true })
			if !ok {
				return
			}
			if !pub.committed || pub.err != nil {
				t.Fatalf("inconclusive: the publication of proxy %d returned committed %t, %v; want a commitment", pub.pid, pub.committed, pub.err)
			}
			committed, rec, found, err := pbwTReadRecord(r)
			if err != nil || !found || rec.PID != pub.pid {
				t.Fatalf("inconclusive: the committed record of proxy %d is not readable: %+v, found %t, %v", pub.pid, rec, found, err)
			}
			proxy := r.awaitStandIn(t, &r.sup)
			if proxy.PID != pub.pid {
				t.Fatalf("inconclusive: the stand-in on the port is %d, not the proxy %d whose publication is held", proxy.PID, pub.pid)
			}
			r.ignoreTerm(t, &r.sup, proxy)
			worker := run.awaitWorker(t)
			run.stop()
			w := run.awaitWindow(t)
			rel := run.awaitReleased(t, w)
			if rel.at.Before(w.deadline) {
				t.Errorf("the worker's release opened %v before the proxy stop's deadline, while the monitor could not yet have been given up", w.deadline.Sub(rel.at))
			}
			// Without the reap the row has no witness of the escalation and decides nothing; a stop that gives the proxy
			// up without its SIGKILL ends here too.
			_, killed := run.checkKilled(t, rel, proxy, fmt.Sprintf("test infrastructure: no reap of proxy %d was witnessed by the worker's release; the row decides nothing", proxy.PID))
			if got := run.awaitResult(t); got != unknown {
				t.Errorf("Run returned %q; want %q; stderr %s", got, unknown, run.stderr.String())
			}
			got, at := run.checkStopped(t, w, rel, worker)
			// Both failures are true of this stop: the monitor could not be joined, and the proxy's escalation found no
			// delivered exit. Which of them the record carries depends on whether the escalation's failure was recorded
			// before the monitor was given up, which nothing here observes; the row accepts either exact form after the
			// proved reap. Which form wins is left to reading the supervisor's code; the kept-record and no-record rows
			// check the escalation's form where it is the only failure.
			if killed {
				child, join := psiTChildFailure(got, proxy.PID, rec.StartToken), psiTJoinFailure(got)
				if child != "" && join != "" {
					t.Errorf("the incomplete stop's record is neither the escalation's failure (%s) nor the monitor's (%s): %v", child, join, got.raw)
				}
			}
			run.afterLate(t, w, at)
			if raw, _, found, err := pbwTReadRecord(r); err != nil || !found || string(raw) != string(committed) {
				t.Errorf("the pid record after the late work: %q, found %t, %v; want the committed %q", raw, found, err, committed)
			}
			if n := psiTExitCount(pbwTJournal(t, r), proxy.PID); n != 0 {
				t.Errorf("the journal holds %d exit records of proxy %d; want none", n, proxy.PID)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			r := hprTNewRestartRow()
			defer r.teardown(t)
			r.setup(t)
			tc.run(t, r)
		})
	}
}
