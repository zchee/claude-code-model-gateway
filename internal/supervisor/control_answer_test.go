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
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
)

// ctlTBound is the watchdog of a wait for an event a correct dispatcher produces at once.
const ctlTBound = 10 * time.Second

// ctlTWriteBound restates the server's closing write bound, the five seconds an answer it closes with may take.
const ctlTWriteBound = 5 * time.Second

// ctlTOp is the kind of one call the wrapped connections or the acknowledgment recorded.
type ctlTOp int

const (
	// ctlTArm is a write deadline set to a time that is not zero.
	ctlTArm ctlTOp = iota + 1
	// ctlTClear is the write deadline set to the zero time.
	ctlTClear
	// ctlTRefusedArm is a write deadline that is not zero, which the connection refused.
	ctlTRefusedArm
	// ctlTRefusedClear is the zero write deadline, which the connection refused.
	ctlTRefusedClear
	// ctlTWrite is a write of n bytes asked for.
	ctlTWrite
	// ctlTAccepted is a write of which the connection accepted n bytes.
	ctlTAccepted
	// ctlTAck is a call of StopAcknowledged.
	ctlTAck
)

// ctlTEvent is one recorded call, in the order of every call of the fixture.
type ctlTEvent struct {
	// conn is the index of the connection in the order the server accepted them, or -1 for the acknowledgment.
	conn int
	op   ctlTOp
	n    int
	// at is when the call was entered.
	at time.Time
	// deadline is the write deadline asked for, and for a write the deadline in force when it was asked for.
	deadline time.Time
	// accepted is, for the acknowledgment, every byte each connection had accepted when it was called.
	accepted map[int][]byte
}

// ctlTListener is a loopback listener whose connections record their write deadlines, their writes and the bytes each
// write got accepted, in one ordered log, which the fixture's acknowledgment also writes to. When hold is set, each
// connection holds its first write until the test frees it or the connection is closed; the write deadlines it is
// given are recorded and not applied, so that no clock decides when the held write ends. When expire is set as well,
// the deadlines are applied, and a held write also ends when the deadline in force passes, with
// os.ErrDeadlineExceeded as the system would end it. When failArm is set, each connection refuses the first write
// deadline that is not the zero time; when failClear is set, it refuses the first zero deadline set after a deadline
// that is not.
type ctlTListener struct {
	net.Listener
	hold      bool
	expire    bool
	failArm   bool
	failClear bool
	conns     chan *ctlTConn
	mu        sync.Mutex
	all       []*ctlTConn
	log       []ctlTEvent
}

func (l *ctlTListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	c := &ctlTConn{Conn: conn, l: l, entered: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
	l.mu.Lock()
	c.index = len(l.all)
	l.all = append(l.all, c)
	l.mu.Unlock()
	select {
	case l.conns <- c:
	default:
	}
	return c, nil
}

func (l *ctlTListener) record(e ctlTEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log = append(l.log, e)
}

// recordAck records a call of StopAcknowledged with the bytes every connection had accepted by then.
func (l *ctlTListener) recordAck(at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	accepted := make(map[int][]byte, len(l.all))
	for _, c := range l.all {
		c.mu.Lock()
		accepted[c.index] = slices.Clone(c.accepted)
		c.mu.Unlock()
	}
	l.log = append(l.log, ctlTEvent{conn: -1, op: ctlTAck, at: at, accepted: accepted})
}

// recorded returns every call recorded so far, in order.
func (l *ctlTListener) recorded() []ctlTEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.log)
}

// freeAll lets every held write go, so that no handler outlives the test.
func (l *ctlTListener) freeAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.all {
		c.free()
	}
}

// ctlTConn is one accepted connection of a ctlTListener.
type ctlTConn struct {
	net.Conn
	l     *ctlTListener
	index int
	mu    sync.Mutex
	// armed is the write deadline in force, and accepted every byte the connection accepted.
	armed        time.Time
	accepted     []byte
	armRefused   bool
	clearRefused bool
	held         atomic.Bool
	entered      chan struct{}
	release      chan struct{}
	freed        sync.Once
	closed       chan struct{}
	closeOnce    sync.Once
}

func (c *ctlTConn) SetWriteDeadline(deadline time.Time) error {
	at := time.Now()
	c.mu.Lock()
	switch {
	case c.l.failArm && !deadline.IsZero() && !c.armRefused:
		c.armRefused = true
		c.mu.Unlock()
		c.l.record(ctlTEvent{conn: c.index, op: ctlTRefusedArm, at: at, deadline: deadline})
		return errors.New("the test refused the write deadline")
	case c.l.failClear && deadline.IsZero() && !c.armed.IsZero() && !c.clearRefused:
		c.clearRefused = true
		c.mu.Unlock()
		c.l.record(ctlTEvent{conn: c.index, op: ctlTRefusedClear, at: at})
		return errors.New("the test refused to clear the write deadline")
	}
	c.armed = deadline
	c.mu.Unlock()
	op := ctlTArm
	if deadline.IsZero() {
		op = ctlTClear
	}
	c.l.record(ctlTEvent{conn: c.index, op: op, at: at, deadline: deadline})
	if c.l.hold && !c.l.expire {
		return nil
	}
	return c.Conn.SetWriteDeadline(deadline)
}

func (c *ctlTConn) Write(p []byte) (int, error) {
	at := time.Now()
	c.mu.Lock()
	armed := c.armed
	c.mu.Unlock()
	c.l.record(ctlTEvent{conn: c.index, op: ctlTWrite, n: len(p), at: at, deadline: armed})
	if c.l.hold && c.held.CompareAndSwap(false, true) {
		close(c.entered)
		var expired <-chan time.Time
		if c.l.expire && !armed.IsZero() {
			timer := time.NewTimer(time.Until(armed))
			defer timer.Stop()
			expired = timer.C
		}
		select {
		case <-c.release:
		case <-c.closed:
			return 0, net.ErrClosed
		case <-expired:
			return 0, os.ErrDeadlineExceeded
		}
	}
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.mu.Lock()
		c.accepted = append(c.accepted, p[:n]...)
		c.mu.Unlock()
		c.l.record(ctlTEvent{conn: c.index, op: ctlTAccepted, n: n, at: time.Now(), deadline: armed})
	}
	return n, err
}

func (c *ctlTConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// CloseWrite half-closes the connection as the server's linger expects of a TCP connection.
func (c *ctlTConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

func (c *ctlTConn) free() { c.freed.Do(func() { close(c.release) }) }

// ctlTFixture is a dispatcher served on a ctlTListener, with the landed fixture's counters, a count of its
// acknowledgments, each one's time sent on acked, and the time the last call of Stop returned normally.
type ctlTFixture struct {
	*ctlFixture
	ln    *ctlTListener
	acks  atomic.Int64
	acked chan time.Time

	returnMu     sync.Mutex
	stopReturned time.Time
}

// returned is when the last call of Stop returned normally, or the zero time.
func (f *ctlTFixture) returned() time.Time {
	f.returnMu.Lock()
	defer f.returnMu.Unlock()
	return f.stopReturned
}

// ctlTServe serves the dispatcher with StopAcknowledged set on ln until cleanup. Every held write is let go before the
// server is stopped.
func ctlTServe(t *testing.T, ln *ctlTListener, stopHook func()) *ctlTFixture {
	t.Helper()
	var cfg net.ListenConfig
	inner, err := cfg.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Listener, ln.conns = inner, make(chan *ctlTConn, 8)
	f := &ctlTFixture{ctlFixture: &ctlFixture{port: inner.Addr().(*net.TCPAddr).Port, stopHook: stopHook}, ln: ln, acked: make(chan time.Time, 8)}
	o := ctlOptions(f.ctlFixture, f.port)
	stop := o.Stop
	o.Stop = func() {
		stop()
		now := time.Now()
		f.returnMu.Lock()
		f.stopReturned = now
		f.returnMu.Unlock()
	}
	o.StopAcknowledged = func() {
		f.acks.Add(1)
		now := time.Now()
		ln.recordAck(now)
		select {
		case f.acked <- now:
		default:
		}
	}
	handler, err := ctlNewGateway(t, o)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	served := make(chan error, 1)
	go func() { served <- supervisor.Serve(ctx, ln, handler) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("public listener: %v", err)
		}
	})
	t.Cleanup(ln.freeAll)
	return f
}

// ctlTAwait waits for a value from ch and reports whether one came. The bound is hang protection only: when it passes,
// a value that is ready by then is still taken, so that a pause of the test itself never fails a row.
func ctlTAwait[T any](ch <-chan T, bound time.Duration) (T, bool) {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v, true
	case <-timer.C:
	}
	select {
	case v := <-ch:
		return v, true
	default:
		var zero T
		return zero, false
	}
}

// nextConn returns the next connection the server accepted.
func (f *ctlTFixture) nextConn(t *testing.T) *ctlTConn {
	t.Helper()
	c, ok := ctlTAwait((<-chan *ctlTConn)(f.ln.conns), ctlTBound)
	if !ok {
		t.Fatalf("test infrastructure: the server accepted no connection within %v", ctlTBound)
	}
	return c
}

// awaitEntered waits until the connection's held write was entered.
func (c *ctlTConn) awaitEntered(t *testing.T) {
	t.Helper()
	if _, ok := ctlTAwait((<-chan struct{})(c.entered), ctlTBound); !ok {
		t.Fatalf("the answer's first write was not reached within %v", ctlTBound)
	}
}

// awaitAck waits for the next acknowledgment within bound and returns its time.
func (f *ctlTFixture) awaitAck(t *testing.T, bound time.Duration, what string) (time.Time, bool) {
	t.Helper()
	at, ok := ctlTAwait((<-chan time.Time)(f.acked), bound)
	if !ok {
		t.Errorf("StopAcknowledged did not run within %v %s", bound, what)
	}
	return at, ok
}

// ctlTBeforeAck returns the calls of connection conn recorded before the first acknowledgment, and whether an
// acknowledgment was recorded at all.
func ctlTBeforeAck(events []ctlTEvent, conn int) ([]ctlTEvent, bool) {
	var out []ctlTEvent
	for _, e := range events {
		if e.op == ctlTAck {
			return out, true
		}
		if e.conn == conn {
			out = append(out, e)
		}
	}
	return out, false
}

// ctlTOfConn returns every call of connection conn.
func ctlTOfConn(events []ctlTEvent, conn int) []ctlTEvent {
	var out []ctlTEvent
	for _, e := range events {
		if e.conn == conn {
			out = append(out, e)
		}
	}
	return out
}

// ctlTCheckBounded fails the test unless the winning answer on connection conn was bounded by one absolute deadline:
// before the acknowledgment, exactly one write deadline was armed and nothing came before it, at least one write
// followed and every write was asked for under that deadline, and the deadline was then cleared, the last call before
// the acknowledgment. The deadline lies between five seconds after Stop returned and five seconds after the call that
// armed it was entered, on the same clock.
func ctlTCheckBounded(t *testing.T, events []ctlTEvent, conn int, stopReturned time.Time) {
	t.Helper()
	calls, acked := ctlTBeforeAck(events, conn)
	if !acked {
		t.Errorf("calls %v; want the acknowledgment after the bounded answer", ctlTDescribe(events))
		return
	}
	shaped := len(calls) >= 3 && calls[0].op == ctlTArm && calls[len(calls)-1].op == ctlTClear
	if shaped {
		for _, e := range calls[1 : len(calls)-1] {
			shaped = shaped && (e.op == ctlTWrite || e.op == ctlTAccepted) && e.deadline.Equal(calls[0].deadline)
		}
	}
	if !shaped {
		t.Errorf("calls of the answer's connection before the acknowledgment %v; want one armed write deadline, then only writes under it, then the cleared deadline", ctlTDescribe(calls))
		return
	}
	ctlTCheckAcceptedAnswer(t, events, conn)
	deadline := calls[0].deadline
	if stopReturned.IsZero() || deadline.Before(stopReturned.Add(ctlTWriteBound)) || deadline.After(calls[0].at.Add(ctlTWriteBound)) {
		t.Errorf("the armed write deadline is %v after Stop returned and %v after the call that armed it was entered; want it at least %v after the first and at most %v after the second",
			deadline.Sub(stopReturned), deadline.Sub(calls[0].at), ctlTWriteBound, ctlTWriteBound)
	}
}

// ctlTCheckAcceptedAnswer fails the test unless the bytes connection conn had accepted when StopAcknowledged was called
// are, parsed on their own, the complete 202 of an accepted stop with its body.
func ctlTCheckAcceptedAnswer(t *testing.T, events []ctlTEvent, conn int) {
	t.Helper()
	for _, e := range events {
		if e.op != ctlTAck {
			continue
		}
		accepted := e.accepted[conn]
		br := bufio.NewReader(bytes.NewReader(accepted))
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
		if err != nil {
			t.Errorf("the bytes the connection had accepted when StopAcknowledged was called, %q, are no complete answer: %v", accepted, err)
			return
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusAccepted || string(body) != `{"ok":true,"stopping":true}` {
			t.Errorf("the connection had accepted %q when StopAcknowledged was called (%v); want the complete 202 with its body", accepted, err)
		}
		return
	}
	t.Error("StopAcknowledged was never called")
}

// ctlTDescribe writes the recorded calls for a failure message.
func ctlTDescribe(events []ctlTEvent) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		name := "connection " + strconv.Itoa(e.conn) + ": "
		switch e.op {
		case ctlTWrite:
			out = append(out, name+"write "+strconv.Itoa(e.n)+" bytes")
		case ctlTAccepted:
			out = append(out, name+"accepted "+strconv.Itoa(e.n)+" bytes")
		case ctlTClear:
			out = append(out, name+"clear the write deadline")
		case ctlTArm:
			out = append(out, name+"write deadline "+e.deadline.Sub(e.at).Round(10*time.Millisecond).String()+" ahead")
		case ctlTRefusedArm:
			out = append(out, name+"write deadline refused")
		case ctlTRefusedClear:
			out = append(out, name+"clear refused")
		case ctlTAck:
			out = append(out, "StopAcknowledged")
		}
	}
	return out
}

// ctlTCount returns how many of events have op.
func ctlTCount(events []ctlTEvent, op ctlTOp) int {
	n := 0
	for _, e := range events {
		if e.op == op {
			n++
		}
	}
	return n
}

// ctlTReadToEnd reads what the server sends on c until it closes the connection, which it must do within the
// watchdog.
func ctlTReadToEnd(t *testing.T, c *ctlConn) []byte {
	t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(ctlTBound)); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(c.br)
	if err != nil {
		t.Errorf("read until the server closed the connection: %v; received %q", err, c.received.String())
	}
	return data
}

// TestControlStopAnswerPrecedesItsAcknowledgment checks the bounded answer of the request whose call of Stop returned
// normally, on the server's own connection. StopAcknowledged runs only once the answer's bytes were taken by the
// connection or abandoned at their bound; one absolute write deadline five seconds after Stop returned is armed before
// the first byte, holds for every byte and is cleared after the last, so the connection stays reusable; a deadline
// that cannot be armed writes nothing and closes the connection, and one that cannot be cleared ends the connection
// after the answer; a client that resets its connection while Stop runs still releases the acknowledgment; only the
// request that called Stop is acknowledged and bounded, and a Stop that panicked is never acknowledged.
func TestControlStopAnswerPrecedesItsAcknowledgment(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: the acknowledgment follows the answer's bytes": {func(t *testing.T) {
			// The held write ends only when the test frees it: no clock decides this row.
			f := ctlTServe(t, &ctlTListener{hold: true}, nil)
			c := ctlDial(t, f.port)
			if _, err := io.WriteString(c.conn, ctlStopRequest(f.port, "{}")); err != nil {
				t.Fatal(err)
			}
			conn := f.nextConn(t)
			conn.awaitEntered(t)
			if n := f.acks.Load(); n != 0 {
				t.Errorf("StopAcknowledged ran %d times while the answer's first write was held; want none", n)
			}
			conn.free()
			resp, body := c.readFor(t, "POST")
			ctlCheckStopped(t, resp, body)
			f.awaitAck(t, ctlTBound, "after the answer was written")
			if n := f.acks.Load(); n != 1 {
				t.Errorf("StopAcknowledged ran %d times; want once", n)
			}
			ctlTCheckBounded(t, f.ln.recorded(), conn.index, f.returned())
		}},
		"success: an answer the connection never takes is abandoned at its bound and acknowledged": {func(t *testing.T) {
			// The one row in which the armed deadline is applied and ends the held write.
			f := ctlTServe(t, &ctlTListener{hold: true, expire: true}, nil)
			c := ctlDial(t, f.port)
			if _, err := io.WriteString(c.conn, ctlStopRequest(f.port, "{}")); err != nil {
				t.Fatal(err)
			}
			conn := f.nextConn(t)
			conn.awaitEntered(t)
			ackAt, ok := f.awaitAck(t, ctlTWriteBound+ctlTBound, "for an answer whose write never completes")
			if !ok {
				return
			}
			calls, _ := ctlTBeforeAck(f.ln.recorded(), conn.index)
			if len(calls) < 2 || calls[0].op != ctlTArm || calls[1].op != ctlTWrite {
				t.Errorf("calls of the answer's connection before the acknowledgment %v; want the armed deadline and then the held write", ctlTDescribe(calls))
			} else if ackAt.Before(calls[0].deadline) {
				t.Errorf("StopAcknowledged ran %v before the armed write deadline; want it after that deadline passed", calls[0].deadline.Sub(ackAt))
			}
			if data := ctlTReadToEnd(t, c); len(data) != 0 {
				t.Errorf("the client received %q from an abandoned answer; want the connection closed without a response", data)
			}
			// The server closed the connection, so the handler has completed: exactly one acknowledgment, and the
			// connection had accepted nothing when it came.
			if n := f.acks.Load(); n != 1 {
				t.Errorf("StopAcknowledged ran %d times once the handler completed; want once", n)
			}
			for _, e := range f.ln.recorded() {
				if e.op == ctlTAck && len(e.accepted[conn.index]) != 0 {
					t.Errorf("the connection had accepted %q when StopAcknowledged was called; want nothing", e.accepted[conn.index])
				}
			}
		}},
		"success: a deadline that cannot be armed writes nothing and still acknowledges": {func(t *testing.T) {
			f := ctlTServe(t, &ctlTListener{failArm: true}, nil)
			c := ctlDial(t, f.port)
			if _, err := io.WriteString(c.conn, ctlStopRequest(f.port, "{}")); err != nil {
				t.Fatal(err)
			}
			conn := f.nextConn(t)
			f.awaitAck(t, ctlTBound, "after the write deadline could not be armed")
			if data := ctlTReadToEnd(t, c); len(data) != 0 {
				t.Errorf("the client received %q although the write deadline could not be armed; want the connection closed without a response", data)
			}
			calls := ctlTOfConn(f.ln.recorded(), conn.index)
			if ctlTCount(calls, ctlTRefusedArm) != 1 || ctlTCount(calls, ctlTWrite) != 0 {
				t.Errorf("calls of the answer's connection %v; want the one refused write deadline and no write", ctlTDescribe(calls))
			}
			if n := f.acks.Load(); n != 1 {
				t.Errorf("StopAcknowledged ran %d times; want once", n)
			}
		}},
		"success: a deadline that cannot be cleared still acknowledges and ends the connection": {func(t *testing.T) {
			f := ctlTServe(t, &ctlTListener{failClear: true}, nil)
			c := ctlDial(t, f.port)
			if _, err := io.WriteString(c.conn, ctlStopRequest(f.port, "{}")); err != nil {
				t.Fatal(err)
			}
			conn := f.nextConn(t)
			// The answer was written and flushed before the clear was refused.
			resp, body := c.readFor(t, "POST")
			ctlCheckStopped(t, resp, body)
			f.awaitAck(t, ctlTBound, "after the write deadline could not be cleared")
			if data := ctlTReadToEnd(t, c); len(data) != 0 {
				t.Errorf("the client received %q after the answer whose deadline could not be cleared; want the connection ended", data)
			}
			calls, acked := ctlTBeforeAck(f.ln.recorded(), conn.index)
			ctlTCheckAcceptedAnswer(t, f.ln.recorded(), conn.index)
			if !acked || len(calls) < 3 || calls[0].op != ctlTArm || calls[len(calls)-2].op != ctlTAccepted || calls[len(calls)-1].op != ctlTRefusedClear {
				t.Errorf("calls of the answer's connection before the acknowledgment %v; want the armed deadline, the answer's writes and the refused clear", ctlTDescribe(calls))
			}
			if n := f.acks.Load(); n != 1 {
				t.Errorf("StopAcknowledged ran %d times; want once", n)
			}
		}},
		"success: a client reset after Stop was entered still releases the acknowledgment": {func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			let := sync.OnceFunc(func() { close(release) })
			f := ctlTServe(t, &ctlTListener{}, func() {
				once.Do(func() { close(entered) })
				<-release
			})
			// Registered after the server's cleanup, so that it runs first: the held Stop is let go before the server
			// joins its handler.
			t.Cleanup(let)
			c := ctlDial(t, f.port)
			if _, err := io.WriteString(c.conn, ctlStopRequest(f.port, "{}")); err != nil {
				t.Fatal(err)
			}
			if _, ok := ctlTAwait((<-chan struct{})(entered), ctlTBound); !ok {
				t.Fatalf("Stop was not entered within %v", ctlTBound)
			}
			tcp, ok := c.conn.(*net.TCPConn)
			if !ok {
				t.Fatalf("the client connection is a %T, not a TCP connection", c.conn)
			}
			if err := tcp.SetLinger(0); err != nil {
				t.Fatal(err)
			}
			if err := tcp.Close(); err != nil {
				t.Fatal(err)
			}
			let()
			f.awaitAck(t, ctlTWriteBound+ctlTBound, "after the client reset its connection")
			if n := f.acks.Load(); n != 1 {
				t.Errorf("StopAcknowledged ran %d times; want once", n)
			}
		}},
		"success: the cleared deadline leaves the connection reusable": {func(t *testing.T) {
			f := ctlTServe(t, &ctlTListener{}, nil)
			c := ctlDial(t, f.port)
			resp, body := c.exchange(t, ctlStopRequest(f.port, "{}"))
			ctlCheckStopped(t, resp, body)
			conn := f.nextConn(t)
			f.awaitAck(t, ctlTBound, "after the answer was written")
			events := f.ln.recorded()
			ctlTCheckBounded(t, events, conn.index, f.returned())
			// The next request is sent only once the deadline armed for the answer has passed, so that a deadline left
			// in place would fail its answer.
			armed := time.Now().Add(ctlTWriteBound)
			for _, e := range ctlTOfConn(events, conn.index) {
				if e.op == ctlTArm {
					armed = e.deadline
					break
				}
			}
			time.Sleep(time.Until(armed) + 250*time.Millisecond)
			nonce := ctlNonce(t)
			resp, body = c.exchange(t, ctlIdentityRequest(f.port, nonce))
			ctlCheckProof(t, resp, body, nonce)
		}},
		"success: only the request that called Stop is acknowledged": {func(t *testing.T) {
			f := ctlTServe(t, &ctlTListener{}, nil)
			first := ctlDial(t, f.port)
			resp, body := first.exchange(t, ctlStopRequest(f.port, "{}"))
			ctlCheckStopped(t, resp, body)
			f.awaitAck(t, ctlTBound, "after the first stop's answer")
			second := ctlDial(t, f.port)
			resp, body = second.exchange(t, ctlStopRequest(f.port, "{}"))
			ctlCheckStopped(t, resp, body)
			// The server answers one request of a connection after another: the identity answer on the same connection
			// shows that the second stop's handler has returned.
			nonce := ctlNonce(t)
			resp, body = second.exchange(t, ctlIdentityRequest(f.port, nonce))
			ctlCheckProof(t, resp, body, nonce)
			if s, a := f.stops.Load(), f.acks.Load(); s != 1 || a != 1 {
				t.Errorf("after two accepted stops Stop ran %d times and StopAcknowledged %d times; want once each", s, a)
			}
			var conns []int
			for _, e := range f.ln.recorded() {
				if e.conn >= 0 && !slices.Contains(conns, e.conn) {
					conns = append(conns, e.conn)
				}
			}
			if len(conns) != 2 {
				t.Fatalf("calls %v; want calls of exactly two connections", ctlTDescribe(f.ln.recorded()))
			}
			repeat := ctlTOfConn(f.ln.recorded(), conns[1])
			if n := len(repeat) - ctlTCount(repeat, ctlTWrite) - ctlTCount(repeat, ctlTAccepted); n != 0 {
				t.Errorf("calls of the repeated stop's connection %v; want writes only, without the winning answer's write deadline", ctlTDescribe(repeat))
			}
		}},
		"error: a Stop that panicked is never acknowledged": {func(t *testing.T) {
			f := ctlTServe(t, &ctlTListener{}, func() { panic(ctlEffectPanic) })
			first := ctlDial(t, f.port)
			if _, err := io.WriteString(first.conn, ctlStopRequest(f.port, "{}")); err != nil {
				t.Fatal(err)
			}
			if data := ctlTReadToEnd(t, first); len(data) != 0 {
				t.Errorf("the request whose Stop panicked received %q; want the connection closed without a response", data)
			}
			second := ctlDial(t, f.port)
			resp, body := second.exchange(t, ctlStopRequest(f.port, "{}"))
			if resp.StatusCode != http.StatusInternalServerError || len(body) != 0 {
				t.Errorf("a stop after the failed one got status %d with body %q; want an empty 500", resp.StatusCode, body)
			}
			if n := f.acks.Load(); n != 0 {
				t.Errorf("StopAcknowledged ran %d times; want never after a Stop that panicked", n)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}
