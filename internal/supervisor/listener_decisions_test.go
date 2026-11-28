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

package supervisor_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// These tests decide rules of the public listener that the half-close, head budget and read deadline tests leave
// open: what a client's orderly end of input does to a lookup for a worker that is in flight or not yet started, to a
// public drain and to a committed exchange lost on its last attempt; that an end of input or a reset that arrives
// before the handler returns is honoured; that a handler's read deadline never removes a trailer's own time limit;
// that the stop route neither reads its entity nor stops when its read deadline cannot be set; and that a connection
// that cannot half-close its output is closed instead, without cancelling a committed exchange. The rows on real
// loopback sockets reuse the half-close fixtures; the rows that decide an order of events inside the listener run on
// a staged connection in a synctest bubble.

const (
	// lsdGuard bounds every wait on a virtual clock; it only turns a missing event into a failure.
	lsdGuard = 24 * time.Hour
	// lsdAttempts is the relay's number of delivery attempts: a first one and eighty more, as the source schedules
	// them (lib/commands.js:2360-2362,2389).
	lsdAttempts = 81
	// lsdNoEnd is the class of a body read that did not end within lsdGuard.
	lsdNoEnd = "no end within the guard"
	// lsdFirst is the staged request whose handler the staged rows observe, and lsdPayload the data its streamed
	// answer flushes.
	lsdFirst   = "POST /first HTTP/1.1\r\nHost: read-deadline.test\r\nContent-Length: 2\r\n\r\n{}"
	lsdPayload = "partial"
	// lsdDrain is an authenticated public drain with a body, and lsdBodylessDrain one without.
	lsdDrain         = "POST /drain HTTP/1.1\r\nHost: {own}\r\nContent-Type: application/json\r\n" + ctlTokenName + ": " + hcToken + "\r\nContent-Length: 2\r\n\r\n{}"
	lsdBodylessDrain = "POST /drain HTTP/1.1\r\nHost: {own}\r\nContent-Type: application/json\r\n" + ctlTokenName + ": " + hcToken + "\r\nContent-Length: 0\r\n\r\n"
	// lsdLossReported is the log entry of the relay's report of a lost request.
	lsdLossReported = "the relay reported the loss"
)

var (
	errLsdDeadline  = errors.New("the connection refused the read deadline")
	errLsdHalfClose = errors.New("the connection cannot half-close its output")
)

// lsdReset is the error a read returns when the client reset the connection.
func lsdReset() error {
	return &net.OpError{Op: "read", Net: "tcp", Source: hbAddr, Addr: hbAddr, Err: os.NewSyscallError("read", syscall.ECONNRESET)}
}

// lsdAwait waits for signal, taking a signal that is already there first. It fails the test when the production
// handler returned first, or when hcGuard passes; a signal that is ready when either happens is still taken.
func lsdAwait(t *testing.T, signal <-chan struct{}, h *hcObserved, what string) {
	t.Helper()
	select {
	case <-signal:
		return
	default:
	}
	timer := time.NewTimer(hcGuard)
	defer timer.Stop()
	select {
	case <-signal:
		return
	case <-h.returned:
	case <-timer.C:
	}
	select {
	case <-signal:
	default:
		if h.hasReturned() {
			t.Fatalf("the supervisor's handler returned before %s", what)
		}
		t.Fatalf("%s did not happen within %v", what, hcGuard)
	}
}

// lsdAwaitArrival waits for w to have read the whole relayed request and returns its body, as hcAwaitArrival does,
// taking an arrival that is ready first.
func lsdAwaitArrival(t *testing.T, w *hcWorker, h *hcObserved) string {
	t.Helper()
	select {
	case body := <-w.arrived:
		return body
	default:
	}
	timer := time.NewTimer(hcGuard)
	defer timer.Stop()
	select {
	case body := <-w.arrived:
		return body
	case <-h.returned:
	case <-timer.C:
	}
	select {
	case body := <-w.arrived:
		return body
	default:
		if h.hasReturned() {
			t.Fatalf("the supervisor's handler returned before worker %s received the request", w.name)
		}
		t.Fatalf("worker %s received no request within %v", w.name, hcGuard)
	}
	return ""
}

// lsdResult returns how w's first request's handler ended, taking a result that is ready first.
func lsdResult(t *testing.T, w *hcWorker) string {
	t.Helper()
	select {
	case r := <-w.result:
		return r
	default:
	}
	timer := time.NewTimer(hcGuard)
	defer timer.Stop()
	select {
	case r := <-w.result:
		return r
	case <-timer.C:
		select {
		case r := <-w.result:
			return r
		default:
			t.Fatalf("worker %s's handler did not end within %v", w.name, hcGuard)
		}
	}
	return ""
}

// lsdReadWhole reads one complete relayed answer of w, as hcReadWhole does, and takes the worker's result with
// lsdResult; Order is left to the caller.
func lsdReadWhole(t *testing.T, conn net.Conn, w *hcWorker) hcStayed {
	t.Helper()
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read the relayed answer: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read the relayed answer's body: %v", err)
	}
	var whole bytes.Buffer
	for i := range hcChunks {
		whole.Write(hcEvent(i))
	}
	return hcStayed{
		Status: resp.StatusCode, Echo: resp.Header.Get("X-Probe-Echo"), Close: resp.Close,
		BodyIsTheWhole: bytes.Equal(body, whole.Bytes()), Worker: lsdResult(t, w),
	}
}

// lsdLease is a lease of the inner source that also keeps the request line the supervisor wrote on it.
type lsdLease struct {
	*hcLease
	mu   sync.Mutex
	head []byte
}

func (l *lsdLease) Write(p []byte) (int, error) {
	l.mu.Lock()
	if !bytes.Contains(l.head, []byte("\r\n")) {
		l.head = append(l.head, p[:min(len(p), 512)]...)
	}
	l.mu.Unlock()
	return l.hcLease.Write(p)
}

// route is the method and target of the request line written on the lease, empty before a whole line was written.
func (l *lsdLease) route() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	line, _, found := bytes.Cut(l.head, []byte("\r\n"))
	if !found {
		return ""
	}
	fields := strings.Fields(string(line))
	if len(fields) < 2 {
		return string(line)
	}
	return fields[0] + " " + fields[1]
}

// lsdSource is a lease source in front of an hcSource. It refuses the first refuse requests for a lease, as the
// registry does while no generation is eligible, and, when holdAt is positive, holds the lease that request obtained
// before handing it over, whatever happens to the request's context meanwhile: a lookup that completes in any case.
// Every lease it hands over is an lsdLease, and it keeps them in the order it handed them over.
type lsdSource struct {
	inner    *hcSource
	refuse   int32
	holdAt   int32
	hold     *hcHold
	acquires atomic.Int32

	mu     sync.Mutex
	handed []*lsdLease
}

func newLsdSource(inner *hcSource) *lsdSource { return &lsdSource{inner: inner, hold: newHCHold()} }

func (s *lsdSource) Acquire(ctx context.Context, exclude workerlink.Generation) (workerlink.Lease, error) {
	n := s.acquires.Add(1)
	if n <= s.refuse {
		return nil, workerlink.ErrUnavailable
	}
	lease, err := s.inner.Acquire(ctx, exclude)
	if err != nil {
		return lease, err
	}
	if n == s.holdAt {
		hcSignal(s.hold.held)
		<-s.hold.gate
	}
	if l, ok := lease.(*hcLease); ok {
		recorded := &lsdLease{hcLease: l}
		s.mu.Lock()
		s.handed = append(s.handed, recorded)
		s.mu.Unlock()
		return recorded, nil
	}
	return lease, nil
}

// last returns the lease the source handed over last, or nil before the first.
func (s *lsdSource) last() *lsdLease {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.handed) == 0 {
		return nil
	}
	return s.handed[len(s.handed)-1]
}

// teardown lets the hold and every hold of the inner source go and closes every lease.
func (s *lsdSource) teardown() {
	s.hold.release()
	s.inner.teardown()
}

// lsdRelay configures the production lease relay lsdServe serves.
type lsdRelay struct {
	// wrap, when set, wraps the public listener.
	wrap        func(net.Listener) net.Listener
	lost        func(workerlink.Generation)
	beforeDrain func(workerlink.Lease) error
	// beforeRelay, when set, runs in the handler before the relay receives the request.
	beforeRelay func()
}

// lsdServe runs supervisor.Serve on a loopback listener with the production lease relay in front of src, configured
// by cfg, and returns the public address and the handler's return signal. Its cleanup runs teardown, which must let
// every hold of the row go and close every lease, and cancels the listener. When the listener has not returned within
// hcTeardown it reports that, closes the listener and still receives the listener's result before it ends.
func lsdServe(t *testing.T, src workerlink.Source, teardown func(), cfg lsdRelay) (string, *hcObserved) {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	relayHandler, err := supervisor.NewLeaseRelay(ln.Addr().(*net.TCPAddr).Port, src, hcToken, "1.2.3", 37, cfg.lost, cfg.beforeDrain)
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	inner := relayHandler
	if cfg.beforeRelay != nil {
		inner = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cfg.beforeRelay()
			relayHandler.ServeHTTP(w, r)
		})
	}
	h := &hcObserved{inner: inner, returned: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	served := make(chan error, 1)
	public := net.Listener(ln)
	if cfg.wrap != nil {
		public = cfg.wrap(ln)
	}
	go func() { served <- supervisor.Serve(ctx, public, h) }()
	t.Cleanup(func() {
		teardown()
		cancel()
		timer := time.NewTimer(hcTeardown)
		defer timer.Stop()
		var err error
		select {
		case err = <-served:
		case <-timer.C:
			select {
			case err = <-served:
			default:
				t.Errorf("the public listener did not return within %v of its cancellation, with every hold released and every lease closed (its handler returned: %t); closing it and waiting for its return", hcTeardown, h.hasReturned())
				_ = ln.Close()
				teardown()
				err = <-served
			}
		}
		if err != nil {
			t.Errorf("public listener: %v", err)
		}
		_ = ln.Close()
	})
	return ln.Addr().String(), h
}

// lsdArrivalOrReturn waits until w has received a request or the handler has returned and reports whether w
// received one.
func lsdArrivalOrReturn(t *testing.T, w *hcWorker, h *hcObserved) bool {
	t.Helper()
	timer := time.NewTimer(hcGuard)
	defer timer.Stop()
	select {
	case <-w.arrived:
		return true
	case <-h.returned:
	case <-timer.C:
		select {
		case <-w.arrived:
			return true
		case <-h.returned:
		default:
			t.Fatalf("worker %s received no request and the handler did not return within %v", w.name, hcGuard)
		}
	}
	select {
	case <-w.arrived:
		return true
	default:
		return w.requests.Load() > 0
	}
}

// lsdLeases sums the bytes written on the leases src handed to gen and counts every lease still open.
func lsdLeases(src *hcSource, gen workerlink.Generation) (written int64, open int) {
	for _, l := range src.leased(gen) {
		written += l.written.Load()
	}
	for _, l := range src.leased("") {
		if !l.isClosed() {
			open++
		}
	}
	return written, open
}

// TestPublicListenerFenceStopsLookups half-closes a complete request whose exchange is not committed: while a lookup
// for a worker holds the lease it obtained before handing it over, also after a first exchange failed, and before the
// relay has begun any lookup. The lookup's hold ignores the request's context, so the lease is handed over after the
// client has seen the listener's orderly end whatever the listener did to that context. Such a lease must not be used:
// no byte is written on it, the worker never receives the request, the lease is closed by the handler's return, and the
// relay asks for no further lease. When the half-close was answered before the relay began, no lookup starts at all.
func TestPublicListenerFenceStopsLookups(t *testing.T) {
	type fenced struct {
		ClientEnd string
		// ClientBytes counts the bytes the client received from its half-close until the handler had returned.
		ClientBytes int
		// Reached records that the worker a delivery after the half-close would reach received the request.
		Reached bool
		// BytesToTheWorker counts the bytes written on the leases of that worker's generation; LeasesOpen counts the
		// leases still open at the handler's return.
		BytesToTheWorker int64
		LeasesOpen       int
		// Acquires counts the relay's requests for a lease.
		Acquires int32
	}
	const (
		lookupHolds = iota + 1
		replacementHolds
		beforeLookup
	)
	tests := map[string]struct {
		scene   int
		framing string
		want    fenced
	}{
		"error: a lease obtained after the half-close of a body framed by Content-Length is not used": {
			scene: lookupHolds, framing: "a body framed by Content-Length", want: fenced{ClientEnd: hcOrderly, Acquires: 1},
		},
		"error: a lease obtained after the half-close of a chunked body and its trailer is not used": {
			scene: lookupHolds, framing: "a chunked body and its trailer", want: fenced{ClientEnd: hcOrderly, Acquires: 1},
		},
		"error: a lease obtained after the half-close of a request without a body is not used": {
			scene: lookupHolds, framing: "a request without a body", want: fenced{ClientEnd: hcOrderly, Acquires: 1},
		},
		"error: a replacement's lease obtained after the half-close that followed a failed exchange is not used": {
			scene: replacementHolds, framing: "a body framed by Content-Length", want: fenced{ClientEnd: hcOrderly, Acquires: 2},
		},
		"error: a half-close answered before the relay begins its lookup starts no lookup": {
			scene: beforeLookup, framing: "a request without a body", want: fenced{ClientEnd: hcOrderly},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			log := &hcLog{}
			target := startHCWorker(t, "b", log, hcPending)
			targetGen := newHCGen("b", target, true)
			gens := []*hcGen{targetGen}
			if tc.scene == replacementHolds {
				// The first generation takes the request and drops it before any head, ending its generation; the
				// relay's next request for a lease reaches the replacement.
				first := startHCWorker(t, "a", log, hcDrop)
				genA := newHCGen("a", first, true)
				first.onDrop = genA.end
				gens = []*hcGen{genA, targetGen}
			}
			src := newLsdSource(newHCSource(log, gens...))
			gate := newHCHold()
			var cfg lsdRelay
			hold := src.hold
			switch tc.scene {
			case lookupHolds:
				src.holdAt = 1
			case replacementHolds:
				src.holdAt = 2
			case beforeLookup:
				hold = gate
				cfg.beforeRelay = func() {
					hcSignal(gate.held)
					<-gate.gate
				}
			}
			public, h := lsdServe(t, src, func() { gate.release(); src.teardown() }, cfg)
			conn := hcDial(t, public)
			br := bufio.NewReader(conn)
			if _, err := io.WriteString(conn, hcRequest(public, hcRequests[tc.framing].request)); err != nil {
				t.Fatal(err)
			}
			lsdAwait(t, hold.held, h, "the hold before delivery")
			if err := conn.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			after, end := hcReadEnd(conn, br, hcEndBound)
			got := fenced{ClientEnd: end}
			hold.release()
			got.Reached = lsdArrivalOrReturn(t, target, h)
			if got.Reached {
				target.releaseAll()
			}
			lsdAwait(t, h.returned, h, "the handler's return")
			got.BytesToTheWorker, got.LeasesOpen = lsdLeases(src.inner, targetGen.name)
			got.Acquires = src.acquires.Load()
			more, _ := hcReadEnd(conn, br, time.Second)
			got.ClientBytes = len(after) + len(more)
			if diff := gocmp.Diff(tc.want, got); diff != "" {
				t.Errorf("half-close before the exchange is committed (-want +got):\n%s\nbytes after the half-close: %q", diff, append(after, more...))
			}
		})
	}
}

// TestPublicDrainFencedByHalfClose half-closes an authenticated public drain before its exchange is committed: while
// its lookup holds the lease it obtained, and before the relay has begun any lookup. The drain's pre-step withdraws a
// generation's admission, so it retires that worker; a drain that will not be delivered must not run it. The client
// sees the listener's orderly end, the pre-step never runs, and the worker receives nothing. The control, a client that
// stays, with the same hold, has the pre-step run once while no byte has been written on the lease, the worker receive
// POST /drain, and the worker's answer relayed.
func TestPublicDrainFencedByHalfClose(t *testing.T) {
	type drained struct {
		ClientEnd   string
		ClientBytes int
		// Retired counts the pre-step's runs; RetiredBeforeDelivery records that no byte had been written on the
		// lease when it first ran.
		Retired               int32
		RetiredBeforeDelivery bool
		// Route is the method and target of the request line the worker was sent, empty when it was sent none.
		Route   string
		Reached bool
		// BytesToTheWorker counts the bytes written on the worker's leases when no delivery is wanted.
		BytesToTheWorker int64
		Acquires         int32
		Answer           hcStayed
	}
	const (
		lookupHolds = iota + 1
		beforeLookup
		stays
	)
	tests := map[string]struct {
		scene   int
		request string
		want    func(w *hcWorker) drained
	}{
		"error: a drain fenced while its lookup holds a lease retires no worker": {
			scene: lookupHolds, request: lsdDrain,
			want: func(*hcWorker) drained { return drained{ClientEnd: hcOrderly, Acquires: 1} },
		},
		"error: a drain fenced before its lookup begins retires no worker": {
			scene: beforeLookup, request: lsdBodylessDrain,
			want: func(*hcWorker) drained { return drained{ClientEnd: hcOrderly} },
		},
		"success: a drain whose client stays retires the worker before any byte is written to it": {
			scene: stays, request: lsdDrain,
			want: func(w *hcWorker) drained {
				answer := hcWhole(w)
				answer.Order = nil
				return drained{Retired: 1, RetiredBeforeDelivery: true, Route: "POST /drain", Reached: true, Acquires: 1, Answer: answer}
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			log := &hcLog{}
			worker := startHCWorker(t, "a", log, hcPending)
			gen := newHCGen("a", worker, true)
			src := newLsdSource(newHCSource(log, gen))
			gate := newHCHold()
			var retired atomic.Int32
			var retiredBefore atomic.Bool
			// The pre-step inspects the lease the fixture's source handed over last, the one being retired, through
			// the source's own record, whatever type the lease the pre-step receives has.
			cfg := lsdRelay{beforeDrain: func(workerlink.Lease) error {
				if retired.Add(1) == 1 {
					l := src.last()
					retiredBefore.Store(l != nil && l.written.Load() == 0)
				}
				return nil
			}}
			hold := src.hold
			if tc.scene == beforeLookup {
				hold = gate
				cfg.beforeRelay = func() {
					hcSignal(gate.held)
					<-gate.gate
				}
			} else {
				src.holdAt = 1
			}
			public, h := lsdServe(t, src, func() { gate.release(); src.teardown() }, cfg)
			conn := hcDial(t, public)
			br := bufio.NewReader(conn)
			if _, err := io.WriteString(conn, hcRequest(public, tc.request)); err != nil {
				t.Fatal(err)
			}
			lsdAwait(t, hold.held, h, "the hold before delivery")
			var got drained
			var after []byte
			if tc.scene != stays {
				if err := conn.CloseWrite(); err != nil {
					t.Fatal(err)
				}
				after, got.ClientEnd = hcReadEnd(conn, br, hcEndBound)
			}
			hold.release()
			got.Reached = lsdArrivalOrReturn(t, worker, h)
			if got.Reached {
				worker.release[0]()
				if tc.scene == stays {
					got.Answer = lsdReadWhole(t, conn, worker)
				}
			}
			lsdAwait(t, h.returned, h, "the handler's return")
			if tc.scene != stays {
				got.BytesToTheWorker, _ = lsdLeases(src.inner, gen.name)
				more, _ := hcReadEnd(conn, br, time.Second)
				got.ClientBytes = len(after) + len(more)
			}
			got.Retired, got.RetiredBeforeDelivery = retired.Load(), retiredBefore.Load()
			if l := src.last(); l != nil {
				got.Route = l.route()
			}
			got.Acquires = src.acquires.Load()
			if diff := gocmp.Diff(tc.want(worker), got); diff != "" {
				t.Errorf("public drain and the client's half-close (-want +got):\n%s", diff)
			}
		})
	}
}

// TestHalfCloseThenLossOnTheLastAttempt lets the relay's requests for a lease be refused until only its last attempt
// remains; that one reaches a worker, which takes the whole request. The client half-closes while the worker holds
// it, and sees the listener's orderly end at once, while the worker leg is still open and no loss has been reported.
// Then the worker drops the request before any head, ending its generation. The relay has no attempt left: the
// exchange is lost to that generation, and the worker's drop is its cause, so the drop begins before the leg is closed
// and before the loss is reported. Nothing may reach the client, so no 503, and the loss is reported once, with that
// generation, exactly as in the control, where the client stays and receives the 503 that forbids a retry. The
// refusals run through the relay's own pauses, so a row takes about four seconds.
func TestHalfCloseThenLossOnTheLastAttempt(t *testing.T) {
	type lostOnLast struct {
		ClientEnd   string
		ClientBytes int
		// LeaseOpenBeforeTheDrop and NoLossBeforeTheDrop record that, when the worker was let go, its leg was open and
		// no loss had been reported.
		LeaseOpenBeforeTheDrop bool
		NoLossBeforeTheDrop    bool
		// DropBeforeTheLegClosed and DropBeforeTheLoss record that the worker began its drop before the supervisor
		// closed its leg and before the loss was reported.
		DropBeforeTheLegClosed bool
		DropBeforeTheLoss      bool
		// Status and NoRetry are the answer a client that stays receives.
		Status  int
		NoRetry string
		Lost    []workerlink.Generation
		Worker  string
		// Acquires counts the relay's requests for a lease.
		Acquires int32
	}
	gen := workerlink.Generation("half-close-a")
	cause := lostOnLast{
		LeaseOpenBeforeTheDrop: true, NoLossBeforeTheDrop: true, DropBeforeTheLegClosed: true, DropBeforeTheLoss: true,
		Lost: []workerlink.Generation{gen}, Worker: "dropped", Acquires: lsdAttempts,
	}
	tests := map[string]struct {
		halfClose bool
		want      func() lostOnLast
	}{
		"error: after the half-close a loss on the last attempt sends no 503 and is still reported": {
			halfClose: true,
			want: func() lostOnLast {
				w := cause
				w.ClientEnd = hcOrderly
				return w
			},
		},
		"success: a client that stays receives the 503 that forbids a retry and the loss is reported": {
			want: func() lostOnLast {
				w := cause
				w.Status, w.NoRetry = http.StatusServiceUnavailable, "false"
				return w
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			log := &hcLog{}
			worker := startHCWorker(t, "a", log, hcDropLater)
			genA := newHCGen("a", worker, true)
			worker.onDrop = genA.end
			src := newLsdSource(newHCSource(log, genA))
			src.refuse = lsdAttempts - 1
			var mu sync.Mutex
			var lost []workerlink.Generation
			public, h := lsdServe(t, src, src.teardown, lsdRelay{lost: func(g workerlink.Generation) {
				log.add(lsdLossReported)
				mu.Lock()
				defer mu.Unlock()
				lost = append(lost, g)
			}})
			conn := hcDial(t, public)
			br := bufio.NewReader(conn)
			if _, err := io.WriteString(conn, hcRequest(public, hcRequests["a body framed by Content-Length"].request)); err != nil {
				t.Fatal(err)
			}
			if body := lsdAwaitArrival(t, worker, h); body != "{}" {
				t.Fatalf("the worker received the body %q; want %q", body, "{}")
			}
			var got lostOnLast
			var after []byte
			if tc.halfClose {
				if err := conn.CloseWrite(); err != nil {
					t.Fatal(err)
				}
				after, got.ClientEnd = hcReadEnd(conn, br, hcEndBound)
			}
			leases := src.inner.leased(genA.name)
			if len(leases) != 1 {
				t.Fatalf("the generation was handed %d leases; want 1", len(leases))
			}
			got.LeaseOpenBeforeTheDrop = !leases[0].isClosed()
			mu.Lock()
			got.NoLossBeforeTheDrop = len(lost) == 0
			mu.Unlock()
			worker.release[0]()
			got.Worker = lsdResult(t, worker)
			if tc.halfClose {
				lsdAwait(t, h.returned, h, "the handler's return")
				more, _ := hcReadEnd(conn, br, time.Second)
				got.ClientBytes = len(after) + len(more)
			} else {
				resp, err := http.ReadResponse(br, nil)
				if err != nil {
					t.Fatalf("read the answer to the lost request: %v", err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				got.Status, got.NoRetry = resp.StatusCode, resp.Header.Get("X-Should-Retry")
				lsdAwait(t, h.returned, h, "the handler's return")
			}
			lsdAwait(t, leases[0].closed, h, "the close of the worker leg")
			order := log.all()
			if dropAt := slices.Index(order, hcDropStarted); dropAt >= 0 {
				got.DropBeforeTheLegClosed = dropAt < leases[0].closedAt
				lossAt := slices.Index(order, lsdLossReported)
				got.DropBeforeTheLoss = lossAt >= 0 && dropAt < lossAt
			}
			mu.Lock()
			got.Lost = lost
			mu.Unlock()
			got.Acquires = src.acquires.Load()
			if diff := gocmp.Diff(tc.want(), got); diff != "" {
				t.Errorf("loss on the last attempt (-want +got):\n%s\norder %q; bytes after the half-close: %q", diff, order, after)
			}
		})
	}
}

// lsdOutputListener hands the public listener connections that cannot half-close their output: the connection type
// has no CloseWrite method, or, when failing is set, one that fails and leaves the connection as it was.
type lsdOutputListener struct {
	net.Listener
	failing bool
}

func (l lsdOutputListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return conn, err
	}
	if l.failing {
		return lsdFailingHalfClose{Conn: conn}, nil
	}
	return lsdNoHalfClose{Conn: conn}, nil
}

// lsdNoHalfClose embeds the connection as a net.Conn, so the TCP connection's CloseWrite is not among its methods.
type lsdNoHalfClose struct{ net.Conn }

// lsdFailingHalfClose has a CloseWrite that fails without touching the connection.
type lsdFailingHalfClose struct{ net.Conn }

func (lsdFailingHalfClose) CloseWrite() error { return errLsdHalfClose }

// TestHalfCloseWithoutHalfCloseSupport repeats the half-close of a committed exchange on connections that cannot
// half-close their output. Once the client's input has ended the listener must close the connection, so the client
// sees its end, and send nothing further, while the exchange runs on: the worker leg stays open until the worker has
// finished its whole answer, whose bytes the listener discards, and is closed after that.
func TestHalfCloseWithoutHalfCloseSupport(t *testing.T) {
	type closedInstead struct {
		// ClientEnded records that the client's read ended, in order or by a reset, within hcEndBound of its half-close.
		ClientEnded         bool
		BytesAfterHalfClose int
		// LeaseOpenAtClientEnd records that the worker leg was still open when the client saw the end.
		LeaseOpenAtClientEnd bool
		Worker               string
		Order                []string
	}
	want := closedInstead{ClientEnded: true, LeaseOpenAtClientEnd: true, Worker: "complete", Order: []string{hcWorkerFinished, hcLeaseClosed}}
	tests := map[string]struct {
		failing bool
		answer  hcAnswer
	}{
		"success: a connection without a half-close is closed at the client's end while a pending answer runs on":   {answer: hcPending},
		"success: a connection without a half-close is closed at the client's end while a stream runs on":           {answer: hcStreaming},
		"success: a connection whose half-close fails is closed at the client's end while a pending answer runs on": {failing: true, answer: hcPending},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			log := &hcLog{}
			worker := startHCWorker(t, "a", log, tc.answer)
			src := newHCSource(log, newHCGen("a", worker, true))
			public, h := lsdServe(t, src, src.teardown, lsdRelay{wrap: func(ln net.Listener) net.Listener {
				return lsdOutputListener{Listener: ln, failing: tc.failing}
			}})
			conn := hcDial(t, public)
			br := bufio.NewReader(conn)
			if _, err := io.WriteString(conn, hcRequest(public, hcRequests["a body framed by Content-Length"].request)); err != nil {
				t.Fatal(err)
			}
			lsdAwaitArrival(t, worker, h)
			if tc.answer == hcStreaming {
				hcStreamHead(t, br, worker)
				var payload []byte
				hcReadFrames(t, br, &payload, hcFirstEvent)
			}
			if n := br.Buffered(); n != 0 {
				t.Fatalf("%d bytes beyond what the worker had sent arrived before the half-close; want none", n)
			}
			if err := conn.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			after, end := hcReadEnd(conn, br, hcEndBound)
			got := closedInstead{ClientEnded: end == hcOrderly || end == "reset"}
			leases := src.leased("")
			if len(leases) != 1 {
				t.Fatalf("the source handed out %d leases; want 1", len(leases))
			}
			got.LeaseOpenAtClientEnd = !leases[0].isClosed()
			worker.release[0]()
			got.Worker = lsdResult(t, worker)
			lsdAwait(t, leases[0].closed, h, "the close of the worker leg")
			lsdAwait(t, h.returned, h, "the handler's return")
			more, _ := hcReadEnd(conn, br, time.Second)
			got.BytesAfterHalfClose = len(after) + len(more)
			got.Order = log.all()
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("half-close on a connection that cannot half-close (-want +got):\n%s\nclient end %q; bytes after the half-close: %q", diff, end, append(after, more...))
			}
		})
	}
}

// lsdConn is the server's side of one connection whose client stream the test stages, extends and ends. A read
// returns staged bytes and otherwise waits; once the client's input has ended it returns that end. As on a TCP
// connection, a read whose deadline has passed fails with a timeout even when bytes or the end are there, except a read
// that was already waiting when the end arrived: the end woke it, so it returns the end. After CloseWrite a write fails
// and reaches nobody, as a write after a TCP shutdown of the output does. Everything the server writes is kept. Once
// refuseDeadlines has been called, and until allowDeadlines, every read deadline other than the zero time is refused
// and not applied.
type lsdConn struct {
	mu       sync.Mutex
	in       []byte
	off      int
	end      error
	handEnd  int // Waiting reads that the end woke and that return it before any deadline.
	out      bytes.Buffer
	deadline time.Time
	shut     bool
	closed   bool
	changed  chan struct{}
	done     chan struct{}
	// waiting is signalled whenever a read begins to wait for input; waiters counts the reads waiting now.
	waiting chan struct{}
	waiters int
	// refuse makes SetReadDeadline refuse every deadline other than the zero time; refused is signalled at each
	// refusal and refusals counts them.
	refuse    bool
	refused   chan struct{}
	refusals  int
	endAt     int // The number of bytes the server had written when the client's input ended, or -1 before.
	readBytes int // Staged bytes the server has read.
}

func newLsdConn(stream string) *lsdConn {
	return &lsdConn{
		in: []byte(stream), changed: make(chan struct{}), done: make(chan struct{}),
		waiting: make(chan struct{}, 1), refused: make(chan struct{}, 1), endAt: -1,
	}
}

// wake lets every waiting read look again; the caller holds mu.
func (c *lsdConn) wake() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// endWhileWaiting waits until a read of the connection waits for input and then, under the lock that observed the
// waiting read, ends the client's input with err, so that the reads waiting then return it. It gives up when no read
// has waited within lsdGuard, taking a read that waits by then first, and reports whether it ended the input.
func (c *lsdConn) endWhileWaiting(err error) bool {
	end := func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.waiters == 0 {
			return false
		}
		c.end, c.handEnd, c.endAt = err, c.waiters, c.out.Len()
		c.wake()
		return true
	}
	timer := time.NewTimer(lsdGuard)
	defer timer.Stop()
	for {
		if end() {
			return true
		}
		select {
		case <-c.waiting:
		case <-timer.C:
			return end()
		}
	}
}

// feed appends data to the client's stream.
func (c *lsdConn) feed(data string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.in = append(c.in, data...)
	c.wake()
}

// refuseDeadlines makes the connection refuse every read deadline other than the zero time from now on.
func (c *lsdConn) refuseDeadlines() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refuse = true
}

// allowDeadlines ends refuseDeadlines.
func (c *lsdConn) allowDeadlines() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refuse = false
}

func (c *lsdConn) refusalCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.refusals
}

func (c *lsdConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	waited := false
	for {
		switch {
		case c.closed:
			return 0, net.ErrClosed
		case len(p) == 0:
			return 0, nil
		case waited && c.handEnd > 0:
			c.handEnd--
			return 0, c.end
		case !c.deadline.IsZero() && !time.Now().Before(c.deadline):
			return 0, &net.OpError{Op: "read", Net: "tcp", Source: hbAddr, Addr: hbAddr, Err: os.ErrDeadlineExceeded}
		case c.off < len(c.in):
			n := copy(p, c.in[c.off:])
			c.off += n
			c.readBytes += n
			return n, nil
		case c.end != nil:
			return 0, c.end
		}
		d, changed := c.deadline, c.changed
		c.waiters++
		select {
		case c.waiting <- struct{}{}:
		default:
		}
		c.mu.Unlock()
		if d.IsZero() {
			<-changed
		} else {
			timer := time.NewTimer(time.Until(d))
			select {
			case <-changed:
			case <-timer.C:
			}
			timer.Stop()
		}
		c.mu.Lock()
		c.waiters--
		waited = true
	}
}

func (c *lsdConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.closed:
		return 0, net.ErrClosed
	case c.shut:
		return 0, &net.OpError{Op: "write", Net: "tcp", Source: hbAddr, Addr: hbAddr, Err: os.NewSyscallError("write", syscall.EPIPE)}
	}
	return c.out.Write(p)
}

func (c *lsdConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.done)
		c.wake()
	}
	return nil
}

// CloseWrite ends the server's output; the staged client keeps its own side.
func (c *lsdConn) CloseWrite() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.shut = true
	return nil
}

func (c *lsdConn) LocalAddr() net.Addr  { return hbAddr }
func (c *lsdConn) RemoteAddr() net.Addr { return hbAddr }

func (c *lsdConn) SetDeadline(d time.Time) error { return c.SetReadDeadline(d) }

func (c *lsdConn) SetReadDeadline(d time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refuse && !d.IsZero() {
		c.refusals++
		select {
		case c.refused <- struct{}{}:
		default:
		}
		return errLsdDeadline
	}
	c.deadline = d
	c.wake()
	return nil
}

func (*lsdConn) SetWriteDeadline(time.Time) error { return nil }

// awaitClose waits for the connection's close and reports whether it came within lsdGuard.
func (c *lsdConn) awaitClose() bool {
	select {
	case <-c.done:
		return true
	default:
	}
	timer := time.NewTimer(lsdGuard)
	defer timer.Stop()
	select {
	case <-c.done:
		return true
	case <-timer.C:
		select {
		case <-c.done:
			return true
		default:
			return false
		}
	}
}

// lsdListener accepts its one staged connection and then waits for its own close.
type lsdListener struct {
	conn   *lsdConn
	once   sync.Once
	closed chan struct{}
	stop   func()
}

func newLsdListener(conn *lsdConn) *lsdListener {
	l := &lsdListener{conn: conn, closed: make(chan struct{})}
	l.stop = sync.OnceFunc(func() { close(l.closed) })
	return l
}

func (l *lsdListener) Accept() (net.Conn, error) {
	var conn net.Conn
	l.once.Do(func() { conn = l.conn })
	if conn != nil {
		return conn, nil
	}
	<-l.closed
	return nil, net.ErrClosed
}

func (l *lsdListener) Close() error   { l.stop(); return nil }
func (l *lsdListener) Addr() net.Addr { return hbAddr }

// lsdServeStaged serves h on the staged connection conn and returns the stop of that service, which cleanup also
// runs. The stop cancels the listener and receives its result; when the listener has not returned within lsdGuard it
// reports that, closes the connection and the listener, and still receives the result before it ends. The connection
// is closed at the end of every stop.
func lsdServeStaged(t *testing.T, conn *lsdConn, h http.Handler) func() {
	t.Helper()
	ln := newLsdListener(conn)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- supervisor.Serve(ctx, ln, h) }()
	stop := sync.OnceFunc(func() {
		cancel()
		timer := time.NewTimer(lsdGuard)
		defer timer.Stop()
		var err error
		select {
		case err = <-done:
		case <-timer.C:
			select {
			case err = <-done:
			default:
				t.Errorf("the public listener did not return within %v of its cancellation; closing its connection and listener and waiting for its return", lsdGuard)
				_ = conn.Close()
				_ = ln.Close()
				err = <-done
			}
		}
		if err != nil {
			t.Errorf("public listener: %v", err)
		}
		_ = ln.Close()
		_ = conn.Close()
	})
	t.Cleanup(stop)
	return stop
}

// lsdDecode parses raw as one response: whether it holds a complete head, the body data that follows however it is
// chunked, and whether the body is complete, a chunked body's terminating chunk included.
func lsdDecode(raw []byte) (head bool, payload string, complete bool) {
	resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(raw)), nil)
	if err != nil {
		return false, "", false
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return true, string(data), err == nil
}

// TestPublicListenerHonoursAnEndBeforeTheHandlerReturns lets the client's orderly end of input, or a reset, arrive
// after the handler's last write and before its return: the handler is held until the fixture observes a read of the
// listener waiting for input, and the end arrives under the lock that made that observation, so that it reaches that
// waiting read at once. A listener that never reads the connection while the handler runs fails there: it cannot
// honour an end it never looks for. The end is genuine and must be honoured: nothing is written after it. A streamed
// response whose data the handler flushed keeps that data, which reached the client before the end, and gets no
// terminating chunk; a handler that wrote nothing leaves its implicit head unsent, so the listener has written no byte
// at all, before the end or after it. Either way the connection ends. These rows show an end that arrives before the
// handler returns; an end that overlaps the listener's own finishing after the return is not established by them (see
// the report).
func TestPublicListenerHonoursAnEndBeforeTheHandlerReturns(t *testing.T) {
	type ended struct {
		// NothingBeforeTheEnd records that the listener had written no byte when the end arrived.
		NothingBeforeTheEnd bool
		// HeadBeforeTheEnd records a complete response head among the bytes written before the end arrived, and
		// PayloadBeforeTheEnd the body data those bytes carry, however they are chunked.
		HeadBeforeTheEnd    bool
		PayloadBeforeTheEnd string
		// Complete records that everything written completes the response, a chunked body's terminating chunk
		// included.
		Complete    bool
		AfterTheEnd string
		Ended       bool
	}
	streamed := ended{HeadBeforeTheEnd: true, PayloadBeforeTheEnd: lsdPayload, Ended: true}
	implicit := ended{NothingBeforeTheEnd: true, Ended: true}
	tests := map[string]struct {
		end    func() error
		stream bool
		want   ended
	}{
		"error: an orderly end of input before the handler of a streamed response returns gets no terminating chunk": {
			end: func() error { return io.EOF }, stream: true, want: streamed,
		},
		"error: a reset before the handler of a streamed response returns gets no terminating chunk": {
			end: lsdReset, stream: true, want: streamed,
		},
		"error: an orderly end of input before a handler that wrote nothing returns gets no byte": {
			end: func() error { return io.EOF }, want: implicit,
		},
		"error: a reset before a handler that wrote nothing returns gets no byte": {
			end: lsdReset, want: implicit,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := newLsdConn(lsdFirst)
				looked := make(chan bool, 1)
				stop := lsdServeStaged(t, conn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						return
					}
					if tc.stream {
						w.Header().Set("Content-Type", "text/plain")
						_, _ = io.WriteString(w, lsdPayload)
						_ = http.NewResponseController(w).Flush()
					}
					looked <- conn.endWhileWaiting(tc.end())
				}))
				var ok bool
				timer := time.NewTimer(2 * lsdGuard)
				select {
				case ok = <-looked:
				case <-timer.C:
					select {
					case ok = <-looked:
					default:
					}
				}
				timer.Stop()
				if !ok {
					// The connection is closed before the listener is joined, so that a handler or a read still
					// waiting ends.
					_ = conn.Close()
					stop()
					t.Fatalf("the listener never read the connection while the handler ran, within %v of the handler's last write; it cannot honour an end of input it never looks for", lsdGuard)
				}
				got := ended{Ended: conn.awaitClose()}
				stop()
				conn.mu.Lock()
				written, endAt := slices.Clone(conn.out.Bytes()), conn.endAt
				conn.mu.Unlock()
				if endAt < 0 {
					t.Fatalf("the handler never ended the client's input; written: %q", written)
				}
				got.NothingBeforeTheEnd = endAt == 0
				got.HeadBeforeTheEnd, got.PayloadBeforeTheEnd, _ = lsdDecode(written[:endAt])
				_, _, got.Complete = lsdDecode(written)
				got.AfterTheEnd = string(written[endAt:])
				if diff := gocmp.Diff(tc.want, got); diff != "" {
					t.Errorf("end of input before the handler returns (-want +got):\n%s\nwritten: %q", diff, written)
				}
			})
		})
	}
}

// lsdTrailer is how a body read stalled inside its trailer section ended.
type lsdTrailer struct {
	// Blocked records that the handler's own reader had started and, once every other goroutine of the bubble was
	// durably blocked, the connection had a read waiting for input after the whole staged stream, which ends inside
	// the trailer section, had been read, while the reader had not ended.
	Blocked bool
	// Changed records that the handler's change of its read deadline succeeded while that read still waited; SetErr
	// is the error of a change, or of the deadline set before the read, that was refused.
	Changed bool
	SetErr  string
	// Read is the class of the read's end, and Elapsed the time from the handler's start to it.
	Read    string
	Elapsed time.Duration
}

// lsdTrailerRead serves a chunked body that stalls inside its trailer section on a staged connection in a synctest
// bubble and lets the handler read the body in a goroutine of its own. When before is positive, the handler sets a
// read deadline that far ahead before the read. Once the read is established as blocked inside the trailer, change,
// when not nil, gives the read deadline the handler sets then, from the handler's start. Every wait for the read is
// bounded by guard. It returns how the read ended.
func lsdTrailerRead(t *testing.T, before time.Duration, change func(start time.Time) time.Time, guard time.Duration) lsdTrailer {
	t.Helper()
	var got lsdTrailer
	synctest.Test(t, func(t *testing.T) {
		stream := rdStalls["a chunked body inside its trailer section"].sent
		conn := newLsdConn(stream)
		observed := make(chan lsdTrailer, 1)
		stop := lsdServeStaged(t, conn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rc := http.NewResponseController(w)
			if before > 0 {
				if err := rc.SetReadDeadline(start.Add(before)); err != nil {
					observed <- lsdTrailer{SetErr: "before the read: " + err.Error()}
					return
				}
			}
			type ending struct {
				err error
				at  time.Time
			}
			entered := make(chan struct{})
			read := make(chan ending, 1)
			go func() {
				close(entered)
				_, err := io.ReadAll(r.Body)
				read <- ending{err: err, at: time.Now()}
			}()
			<-entered
			// The reader has started; once every other goroutine of the bubble is durably blocked, its read either
			// ended or waits.
			synctest.Wait()
			var obs lsdTrailer
			var e ending
			readEnded := false
			select {
			case e = <-read:
				readEnded = true
			default:
				conn.mu.Lock()
				obs.Blocked = conn.waiters > 0 && conn.readBytes == len(stream)
				conn.mu.Unlock()
			}
			if obs.Blocked && change != nil {
				if err := rc.SetReadDeadline(change(start)); err != nil {
					obs.SetErr = err.Error()
				} else {
					select {
					case e = <-read:
						readEnded = true
					default:
						obs.Changed = true
					}
				}
			}
			if !readEnded {
				timer := time.NewTimer(guard)
				select {
				case e = <-read:
					readEnded = true
				case <-timer.C:
					select {
					case e = <-read:
						readEnded = true
					default:
					}
				}
				timer.Stop()
			}
			if !readEnded {
				// The read is let go and joined, so that the handler leaves no goroutine behind.
				_ = conn.Close()
				<-read
				obs.Read = lsdNoEnd
				observed <- obs
				return
			}
			obs.Read, obs.Elapsed = rdClass(e.err), e.at.Sub(start)
			observed <- obs
		}))
		timer := time.NewTimer(2 * guard)
		select {
		case got = <-observed:
		case <-timer.C:
			select {
			case got = <-observed:
			default:
				t.Errorf("the handler made no observation within %v", 2*guard)
				got.Read = lsdNoEnd
			}
		}
		timer.Stop()
		stop()
	})
	return got
}

// TestHandlerDeadlineKeepsTheTrailerLimit stalls a chunked body inside its trailer section and lets the handler clear
// its read deadline, or move it beyond the trailer's limit, once its reader has been established as blocked there. A
// trailer section has a time limit of its own, which no change of the handler's deadline may remove: the change
// succeeds while the read waits, and the read still ends in a timeout at the trailer's own limit. That limit is
// measured in each row by a control on a virtual clock of its own, where the handler sets no deadline: the control's
// read must be established as blocked inside the trailer and end in a timeout. The handler's earlier deadline, set
// before the read, is half that limit, and its later one twice it, so that a read that ended at either would show.
func TestHandlerDeadlineKeepsTheTrailerLimit(t *testing.T) {
	tests := map[string]struct {
		// before sets the earlier deadline before the read; clear clears the deadline once the read is blocked,
		// otherwise the later deadline is set then.
		before, clear bool
	}{
		"error: a handler that clears its earlier deadline while the trailer is read keeps the trailer's own limit": {
			before: true, clear: true,
		},
		"error: a handler that clears the zero deadline while the trailer is read keeps the trailer's own limit": {
			clear: true,
		},
		"error: a handler that moves its earlier deadline past the trailer's limit while the trailer is read keeps that limit": {
			before: true,
		},
		"error: a handler that sets a deadline past the trailer's limit while the trailer is read keeps that limit": {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			control := lsdTrailerRead(t, 0, nil, lsdGuard)
			limit := control.Elapsed
			if !control.Blocked || control.SetErr != "" || control.Read != rdTimeout || limit <= 0 {
				t.Fatalf("a trailer stalled under no deadline of the handler ended as %+v; want a read established as blocked inside the trailer that ends in a timeout at the trailer's own limit", control)
			}
			var before time.Duration
			if tc.before {
				before = limit / 2
			}
			change := func(start time.Time) time.Time { return start.Add(2 * limit) }
			if tc.clear {
				change = func(time.Time) time.Time { return time.Time{} }
			}
			got := lsdTrailerRead(t, before, change, max(4*limit, lsdGuard))
			want := lsdTrailer{Blocked: true, Changed: true, Read: rdTimeout, Elapsed: limit}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("stalled trailer after the handler changed its deadline; the trailer's own limit is %v (-want +got):\n%s", limit, diff)
			}
		})
	}
}

// lsdRefusingWriter is a direct response writer whose read deadline cannot be set, as the public listener's writer is
// when the connection refuses the deadline.
type lsdRefusingWriter struct{ *httptest.ResponseRecorder }

func (lsdRefusingWriter) SetReadDeadline(time.Time) error { return errLsdDeadline }

// TestControlStopDeadlineFailure calls the stop route directly with an authenticated stop and a complete entity. When
// its read deadline cannot be set, the route must neither read the entity nor call Stop. A direct writer that does not
// support read deadlines at all is served: the entity is read and the stop acknowledged.
func TestControlStopDeadlineFailure(t *testing.T) {
	type stopped struct {
		BodyRead bool
		Stops    int64
	}
	tests := map[string]struct {
		refuse bool
		want   stopped
	}{
		"error: a stop whose read deadline cannot be set reads no entity and does not stop": {refuse: true},
		"success: a stop through a direct writer without read deadlines is served":          {want: stopped{BodyRead: true, Stops: 1}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f, h := ctlDirectGateway(t, nil)
			body := &ctlProbeBody{data: []byte("{}")}
			req := ctlDirectStop(t, body, 2)
			rec := httptest.NewRecorder()
			var w http.ResponseWriter = rec
			if tc.refuse {
				w = lsdRefusingWriter{ResponseRecorder: rec}
			}
			ctlNoPanic(t, "ServeHTTP", func() struct{} {
				h.ServeHTTP(w, req)
				return struct{}{}
			})
			got := stopped{BodyRead: body.use().Calls > 0, Stops: f.stops.Load()}
			if diff := gocmp.Diff(tc.want, got); diff != "" {
				t.Errorf("stop route and its read deadline (-want +got):\n%s\nanswer %d %q", diff, rec.Code, rec.Body.String())
			}
			if !tc.refuse {
				resp := rec.Result()
				_ = resp.Body.Close()
				ctlCheckStopped(t, ctlAnswer{StatusCode: resp.StatusCode, Header: resp.Header}, rec.Body.Bytes())
			}
		})
	}
}

// lsdCountingBody counts the entity bytes it hands to the handler.
type lsdCountingBody struct {
	io.ReadCloser
	n *atomic.Int64
}

func (b lsdCountingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n.Add(int64(n))
	return n, err
}

// lsdIsClosed reports whether ch is closed.
func lsdIsClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// TestControlStopDeadlineRefusedByTheConnection sends an authenticated stop through the public listener on a staged
// connection in a synctest bubble, with the entity's bytes withheld. While the route runs, the connection refuses
// every read deadline other than the zero time, so the stop route's deadline cannot be applied, whether the listener
// applies it when the route sets it or when the entity is read. The entity's bytes are sent only after a refusal has
// been seen while the route still ran; a row in which none is seen records the failure and sends nothing. The route
// must hand no entity byte to the handler and must not call Stop. A request that never reaches the route is reported
// as not dispatched, after the connection is closed and the listener joined.
func TestControlStopDeadlineRefusedByTheConnection(t *testing.T) {
	type refusedStop struct {
		// Failure names what kept the row from its decision, empty when a refusal was seen while the route ran and
		// the route returned after it.
		Failure     string
		EntityBytes int64
		Stops       int64
	}
	tests := map[string]struct {
		entity string
	}{
		"error: a stop whose deadline the public connection refuses reads no entity byte and does not stop": {entity: "{}"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &ctlFixture{port: hbAddr.Port}
				dispatcher, err := ctlNewGateway(t, ctlOptions(f, hbAddr.Port))
				if err != nil {
					t.Fatalf("NewGateway: %v", err)
				}
				head, found := strings.CutSuffix(ctlStopRequest(hbAddr.Port, tc.entity), tc.entity)
				if !found {
					t.Fatalf("the stop request does not end with its entity %q", tc.entity)
				}
				conn := newLsdConn(head)
				var delivered atomic.Int64
				dispatched, returned := make(chan struct{}), make(chan struct{})
				stop := lsdServeStaged(t, conn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(dispatched)
					defer close(returned)
					// Deadlines are refused only while the route runs, so that no refusal after its return is taken
					// for the route's.
					defer conn.allowDeadlines()
					conn.refuseDeadlines()
					r.Body = lsdCountingBody{ReadCloser: r.Body, n: &delivered}
					dispatcher.ServeHTTP(w, r)
				}))
				var got refusedStop
				timer := time.NewTimer(lsdGuard)
				select {
				case <-conn.refused:
				case <-returned:
				case <-timer.C:
				}
				timer.Stop()
				switch {
				case !lsdIsClosed(dispatched):
					got.Failure = "not dispatched"
				case conn.refusalCount() == 0:
					got.Failure = "no read deadline was refused while the route ran"
				default:
					// The refusal came while the route ran: deadlines are allowed again at its return.
					conn.feed(tc.entity)
					finished := time.NewTimer(lsdGuard)
					select {
					case <-returned:
					case <-finished.C:
						if !lsdIsClosed(returned) {
							got.Failure = "the route did not return after the refusal"
						}
					}
					finished.Stop()
				}
				// The connection is closed before the listener is joined, so that a request that never reached the
				// route, or a route still reading, ends.
				if got.Failure != "" {
					_ = conn.Close()
				}
				stop()
				got.EntityBytes, got.Stops = delivered.Load(), f.stops.Load()
				if diff := gocmp.Diff(refusedStop{}, got); diff != "" {
					conn.mu.Lock()
					written := conn.out.String()
					conn.mu.Unlock()
					t.Errorf("stop whose deadline the connection refuses (-want +got):\n%s\nwritten: %q", diff, written)
				}
			})
		})
	}
}

// lsdDrainPanic is the value the drain's pre-step panics with.
const lsdDrainPanic = "the drain's pre-step could not withdraw the generation's admission"

// lsdSuccess reports whether raw, the bytes the client received, holds a success status: a parsed answer with a 2xx
// status, or a status line of one among the bytes no answer could be parsed from.
func lsdSuccess(raw []byte) bool {
	answers, rest := rdParse(raw)
	for _, a := range answers {
		if a.Status >= 200 && a.Status <= 299 {
			return true
		}
	}
	return bytes.HasPrefix(rest, []byte("HTTP/1.1 2")) || bytes.HasPrefix(rest, []byte("HTTP/1.0 2"))
}

// lsdObservedConn is a staged connection that signals every write, close and half-close of the server, so that the
// client's view of the exchange can be followed while the listener still runs.
type lsdObservedConn struct {
	*lsdConn
	changed chan struct{}
}

func newLsdObservedConn(stream string) *lsdObservedConn {
	return &lsdObservedConn{lsdConn: newLsdConn(stream), changed: make(chan struct{}, 1)}
}

func (c *lsdObservedConn) signal() {
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

func (c *lsdObservedConn) Write(p []byte) (int, error) {
	defer c.signal()
	return c.lsdConn.Write(p)
}

func (c *lsdObservedConn) Close() error {
	defer c.signal()
	return c.lsdConn.Close()
}

func (c *lsdObservedConn) CloseWrite() error {
	defer c.signal()
	return c.lsdConn.CloseWrite()
}

// view returns the bytes the client has received and whether the server has ended its side of the connection.
func (c *lsdObservedConn) view() ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.out.Bytes()), c.closed || c.shut
}

// lsdObservedListener accepts its one observed connection and then waits for its own close.
type lsdObservedListener struct {
	*lsdListener
	conn *lsdObservedConn
}

func (l lsdObservedListener) Accept() (net.Conn, error) {
	if _, err := l.lsdListener.Accept(); err != nil {
		return nil, err
	}
	return l.conn, nil
}

// lsdServeObserved serves h on the observed connection conn and returns the stop of that service, which cleanup also
// runs. The stop cancels the listener and receives its result; when the listener has not returned within lsdGuard it
// reports that, closes the connection and the listener, and still receives the result before it ends. The connection
// is closed at the end of every stop.
func lsdServeObserved(t *testing.T, conn *lsdObservedConn, h http.Handler) func() {
	t.Helper()
	ln := lsdObservedListener{lsdListener: newLsdListener(conn.lsdConn), conn: conn}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- supervisor.Serve(ctx, ln, h) }()
	stop := sync.OnceFunc(func() {
		cancel()
		timer := time.NewTimer(lsdGuard)
		defer timer.Stop()
		var err error
		select {
		case err = <-done:
		case <-timer.C:
			select {
			case err = <-done:
			default:
				t.Errorf("the public listener did not return within %v of its cancellation; closing its connection and listener and waiting for its return", lsdGuard)
				_ = conn.Close()
				_ = ln.Close()
				err = <-done
			}
		}
		if err != nil {
			t.Errorf("public listener: %v", err)
		}
		_ = ln.Close()
		_ = conn.Close()
	})
	t.Cleanup(stop)
	return stop
}

// lsdErrorAnswer reports whether raw, the bytes the client has received while the server's output has not ended,
// holds a complete answer with an error status. Only an answer that delimits itself, by Content-Length or by chunked
// framing, can be complete then: its body is read to its framed end. An answer delimited by the connection's close is
// never complete while the output has not ended, since the end of raw is only where the bytes received so far run
// out; it, and anything after it, counts only once the connection reports its output ended, which the caller decides.
func lsdErrorAnswer(raw []byte) bool {
	br := bufio.NewReader(bytes.NewReader(raw))
	for {
		if _, err := br.Peek(1); err != nil {
			return false
		}
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			return false
		}
		closeDelimited := resp.ContentLength < 0 && len(resp.TransferEncoding) == 0
		if closeDelimited {
			_ = resp.Body.Close()
			return false
		}
		_, err = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return false
		}
		if resp.StatusCode >= 400 {
			return true
		}
	}
}

// TestControlStopRefusedDeadlineGetsNoSuccess repeats the staged public stop whose read deadline the connection refuses
// while the route runs, and decides how the exchange ends for the client: it is aborted, so the client observes an
// error status read to its framed end, or the listener ending the connection, never a success. An error answer
// delimited by the connection's close is complete only when the listener has ended its output. As in
// TestControlStopDeadlineRefusedByTheConnection, the entity's bytes are sent only after a refusal has been seen while
// the route ran, a row in which none is seen records the failure and sends nothing, and a request that never reaches
// the route is reported as not dispatched after the connection is closed and the listener joined. After the route has
// returned the listener keeps running until the client has observed one of those ends; a success status among the
// bytes received fails the row, and so does a watchdog that expires with neither, after a last look at what is there:
// the listener left the client waiting. Only then is the listener stopped, the connection closed and the listener
// joined, and every byte the client received is judged once more.
func TestControlStopRefusedDeadlineGetsNoSuccess(t *testing.T) {
	type answered struct {
		// Failure names what kept the row from its decision, empty when a refusal was seen while the route ran and
		// the route returned after it.
		Failure string
		// Success records a success status among the bytes the client received.
		Success bool
		// LeftWaiting records that the client observed neither an error answer read to its end nor the end of the
		// connection within lsdGuard of the route's return.
		LeftWaiting bool
	}
	tests := map[string]struct {
		entity string
	}{
		"error: a stop whose deadline the public connection refuses gives the client no success status": {entity: "{}"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &ctlFixture{port: hbAddr.Port}
				dispatcher, err := ctlNewGateway(t, ctlOptions(f, hbAddr.Port))
				if err != nil {
					t.Fatalf("NewGateway: %v", err)
				}
				head, found := strings.CutSuffix(ctlStopRequest(hbAddr.Port, tc.entity), tc.entity)
				if !found {
					t.Fatalf("the stop request does not end with its entity %q", tc.entity)
				}
				conn := newLsdObservedConn(head)
				dispatched, returned := make(chan struct{}), make(chan struct{})
				stop := lsdServeObserved(t, conn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(dispatched)
					defer close(returned)
					// Deadlines are refused only while the route runs, so that no refusal after its return is taken
					// for the route's.
					defer conn.allowDeadlines()
					conn.refuseDeadlines()
					dispatcher.ServeHTTP(w, r)
				}))
				var got answered
				timer := time.NewTimer(lsdGuard)
				select {
				case <-conn.refused:
				case <-returned:
				case <-timer.C:
				}
				timer.Stop()
				switch {
				case !lsdIsClosed(dispatched):
					got.Failure = "not dispatched"
				case conn.refusalCount() == 0:
					got.Failure = "no read deadline was refused while the route ran"
				default:
					// The refusal came while the route ran: deadlines are allowed again at its return.
					conn.feed(tc.entity)
					finished := time.NewTimer(lsdGuard)
					select {
					case <-returned:
					case <-finished.C:
						if !lsdIsClosed(returned) {
							got.Failure = "the route did not return after the refusal"
						}
					}
					finished.Stop()
				}
				if got.Failure == "" {
					// The listener keeps running until the client has observed how the exchange ends.
					observed := false
					look := func() {
						written, ended := conn.view()
						got.Success = got.Success || lsdSuccess(written)
						observed = got.Success || ended || lsdErrorAnswer(written)
					}
					watchdog := time.NewTimer(lsdGuard)
					for look(); !observed; look() {
						select {
						case <-conn.changed:
							continue
						case <-watchdog.C:
						}
						// A last look at what is there before the watchdog's verdict.
						if look(); !observed {
							got.LeftWaiting = true
						}
						break
					}
					watchdog.Stop()
				}
				// The connection is closed before the listener is joined, so that a request that never reached the
				// route, a route still reading, or a client left waiting ends.
				if got.Failure != "" || got.LeftWaiting {
					_ = conn.Close()
				}
				stop()
				written, _ := conn.view()
				got.Success = got.Success || lsdSuccess(written)
				if diff := gocmp.Diff(answered{}, got); diff != "" {
					t.Errorf("end of a stop whose deadline the connection refuses (-want +got):\n%s\nwritten: %q; Stop invoked %d times", diff, written, f.stops.Load())
				}
			})
		})
	}
}

// lsdAwaitClosed waits for ch to be closed and reports whether it was within hcGuard, taking a close that is there
// by then first.
func lsdAwaitClosed(ch <-chan struct{}) bool {
	if lsdIsClosed(ch) {
		return true
	}
	timer := time.NewTimer(hcGuard)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return lsdIsClosed(ch)
	}
}

// TestPublicDrainPreStepPanic sends an authenticated public drain whose pre-step panics after the fixture's source has
// handed over the lease reserved for the drain. The panic ends the request as a panicking handler does in this
// listener, and must not leave that lease open: once the listener has recovered, which the client sees as the end of
// its connection, the lease is closed. No byte is written on it and the worker receives nothing.
func TestPublicDrainPreStepPanic(t *testing.T) {
	type panicked struct {
		// ClientEnded records that the client's read ended, in order or by a reset, within hcEndBound.
		ClientEnded bool
		// LeaseClosed records that the lease the source handed over for the drain was closed within hcGuard of the
		// client's end.
		LeaseClosed      bool
		BytesToTheWorker int64
		WorkerRequests   int32
		PreSteps         int32
		Acquires         int32
	}
	tests := map[string]struct {
		request string
	}{
		"error: a drain whose pre-step panics leaves no reserved lease open": {request: lsdDrain},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			log := &hcLog{}
			worker := startHCWorker(t, "a", log, hcPending)
			gen := newHCGen("a", worker, true)
			src := newLsdSource(newHCSource(log, gen))
			var preSteps atomic.Int32
			public, h := lsdServe(t, src, src.teardown, lsdRelay{beforeDrain: func(workerlink.Lease) error {
				preSteps.Add(1)
				panic(lsdDrainPanic)
			}})
			conn := hcDial(t, public)
			br := bufio.NewReader(conn)
			if _, err := io.WriteString(conn, hcRequest(public, tc.request)); err != nil {
				t.Fatal(err)
			}
			received, end := hcReadEnd(conn, br, hcEndBound)
			got := panicked{ClientEnded: end == hcOrderly || end == "reset"}
			lsdAwait(t, h.returned, h, "the handler's return")
			lease := src.last()
			if lease == nil {
				t.Fatalf("the source handed over no lease; the client ended %q after %q", end, received)
			}
			got.LeaseClosed = lsdAwaitClosed(lease.closed)
			got.BytesToTheWorker = lease.written.Load()
			got.WorkerRequests = worker.requests.Load()
			got.PreSteps, got.Acquires = preSteps.Load(), src.acquires.Load()
			want := panicked{ClientEnded: true, LeaseClosed: true, PreSteps: 1, Acquires: 1}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("public drain whose pre-step panics (-want +got):\n%s\nthe client received %q and its read ended %q", diff, received, end)
			}
		})
	}
}
