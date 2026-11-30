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

package supervisor_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// The public listener's tests in this file and its siblings serve the production composition: the control dispatcher
// of NewGateway in front of the lease relay of NewLeaseRelay. Every accepted connection is wrapped so that the test sees
// what the listener itself did to the socket, in the order in which it took effect: each read it began, with the read
// deadline then in force, each read deadline it applied, each write, its half-close and its close. A transparent
// observer around the handler adds three events of the handler to the same sequence: its first read of the request
// body, each read deadline it requested, and its return.

var (
	// srv2TToken is the control token of every gateway these tests serve.
	srv2TToken = strings.Repeat("5d", 32)
	// srv2TNonce is a canonical identity challenge.
	srv2TNonce = strings.Repeat("a1", controlauth.IdentityNonceBytes)
	// srv2TSeq orders the events of every observed connection of a test binary.
	srv2TSeq atomic.Int64
)

const (
	srv2TGeneration = "srv2-startup-generation"
	srv2TProof      = "srv2-proof"
	// srv2TRetryable is the relay's answer to a request that no worker generation kept.
	srv2TRetryable = `{"type":"error","error":{"type":"api_error","message":"model-gateway could not deliver this request to the shim worker; retry it shortly"}}`
	// srv2TWorkerPID is the process identifier every test lease reports.
	srv2TWorkerPID = 4242
	// srv2TGuard aborts a wait or a join that does not end; it never decides a verdict.
	srv2TGuard = 30 * time.Second
	// srv2TMaxLegBody bounds the body a test worker accepts on one relayed request.
	srv2TMaxLegBody = 1 << 20
)

// srv2TRow runs one table row and turns a panic of the code under test into a failure of that row alone.
func srv2TRow(t *testing.T, row func(t *testing.T)) {
	t.Helper()
	defer func() {
		if v := recover(); v != nil {
			t.Errorf("the row panicked: %v", v)
		}
	}()
	row(t)
}

// srv2TJoin waits for done and reports whether it closed within guard. When the guard expires, done is checked once
// more, so that a pause between the timer's creation and the wait cannot fail a join that is complete.
func srv2TJoin(done <-chan struct{}, guard time.Duration) bool {
	timer := time.NewTimer(guard)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		select {
		case <-done:
			return true
		default:
			return false
		}
	}
}

// srv2TReceive waits for a value on ch within guard and reports whether one arrived; when the guard expires, ch is
// checked once more.
func srv2TReceive[T any](ch <-chan T, guard time.Duration) (T, bool) {
	timer := time.NewTimer(guard)
	defer timer.Stop()
	select {
	case v := <-ch:
		return v, true
	case <-timer.C:
		select {
		case v := <-ch:
			return v, true
		default:
			var zero T
			return zero, false
		}
	}
}

// srv2TEventKind names one observation on an accepted connection.
type srv2TEventKind int

const (
	// srv2TReadBegan is a read the listener began.
	srv2TReadBegan srv2TEventKind = iota + 1
	// srv2TReadEnded is the return of a read; it names the read it ends and the bytes it returned.
	srv2TReadEnded
	// srv2TDeadline is a read deadline the listener applied (SetReadDeadline or SetDeadline returned without error).
	srv2TDeadline
	// srv2TWrote is a write that put bytes on the connection; it names their place in everything written.
	srv2TWrote
	// srv2TCloseWrite is the listener's half-close.
	srv2TCloseWrite
	// srv2TCloseEntered is the start of the listener's first close.
	srv2TCloseEntered
	// srv2TClosed is the completion of the listener's first close.
	srv2TClosed
	// srv2TBodyRead is the handler's first read of the request body.
	srv2TBodyRead
	// srv2TBodyEnded is the handler's first read of the request body that returned the framed end, a bare io.EOF.
	srv2TBodyEnded
	// srv2THandlerReturned is the handler's return, by returning or by a panic.
	srv2THandlerReturned
)

func (k srv2TEventKind) String() string {
	switch k {
	case srv2TReadBegan:
		return "read"
	case srv2TReadEnded:
		return "read returned"
	case srv2TDeadline:
		return "deadline"
	case srv2TWrote:
		return "write"
	case srv2TCloseWrite:
		return "half-close"
	case srv2TCloseEntered:
		return "close entered"
	case srv2TClosed:
		return "closed"
	case srv2TBodyRead:
		return "handler's first body read"
	case srv2TBodyEnded:
		return "body's framed end"
	case srv2THandlerReturned:
		return "handler returned"
	default:
		return "event " + strconv.Itoa(int(k))
	}
}

// srv2TEvent is one observation on an accepted connection.
type srv2TEvent struct {
	kind srv2TEventKind
	seq  int64
	at   time.Time
	// read is the number of bytes the listener had read from the connection when the event was recorded.
	read int
	// deadline is the read deadline a srv2TDeadline event applied.
	deadline time.Time
	// inForce is the read deadline in force when a srv2TReadBegan event began.
	inForce time.Time
	// begin is the sequence number of the srv2TReadBegan event a srv2TReadEnded event ends.
	begin int64
	// offset and n place a write's bytes in everything written to the connection; n is also a read's byte count.
	offset, n int
	// panicked marks a srv2THandlerReturned event of a handler that ended by a panic.
	panicked bool
}

func (e srv2TEvent) String() string {
	switch e.kind {
	case srv2TDeadline:
		return fmt.Sprintf("#%d deadline %v", e.seq, e.deadline)
	case srv2TReadBegan:
		return fmt.Sprintf("#%d read with %v in force", e.seq, e.inForce)
	case srv2TReadEnded:
		return fmt.Sprintf("#%d read #%d returned %d bytes", e.seq, e.begin, e.n)
	case srv2TWrote:
		return fmt.Sprintf("#%d write of bytes %d to %d", e.seq, e.offset, e.offset+e.n)
	case srv2THandlerReturned:
		return fmt.Sprintf("#%d handler returned (panicked %v)", e.seq, e.panicked)
	default:
		return fmt.Sprintf("#%d %v", e.seq, e.kind)
	}
}

// srv2TConn is an accepted connection as the listener sees it, with every read, read deadline, write, half-close and
// close recorded in the order in which it took effect: a deadline is recorded once the underlying call has applied it,
// under the same lock that records a read's start, so that the deadline in force at a read is the applied one. A
// connection over net.Pipe reports the errors a TCP socket reports: a use after its own close is net.ErrClosed and a
// write after the peer's close is EPIPE.
type srv2TConn struct {
	net.Conn
	pipe          bool
	local, remote net.Addr

	localClosed atomic.Bool
	closeOnce   sync.Once

	mu        sync.Mutex
	events    []srv2TEvent
	inForce   time.Time
	readBytes int
	// requested holds every read deadline the handler requested, in order.
	requested []time.Time
	// out holds every byte written to the connection, in order.
	out    []byte
	closed bool
	// changed is closed and replaced whenever the record grows.
	changed chan struct{}
}

func srv2TNewConn(conn net.Conn, pipe bool, local, remote net.Addr) *srv2TConn {
	return &srv2TConn{Conn: conn, pipe: pipe, local: local, remote: remote, changed: make(chan struct{})}
}

// notifyLocked wakes every waiter on the record; the caller holds c.mu.
func (c *srv2TConn) notifyLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// recordLocked appends an event; the caller holds c.mu.
func (c *srv2TConn) recordLocked(e srv2TEvent) {
	e.seq = srv2TSeq.Add(1)
	e.at = time.Now()
	e.read = c.readBytes
	c.events = append(c.events, e)
	c.notifyLocked()
}

// mark records an event of the handler.
func (c *srv2TConn) mark(kind srv2TEventKind, panicked bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordLocked(srv2TEvent{kind: kind, panicked: panicked})
}

// request records a read deadline the handler requested.
func (c *srv2TConn) request(d time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requested = append(c.requested, d)
}

func (c *srv2TConn) translate(op string, err error) error {
	if !c.pipe || !errors.Is(err, io.ErrClosedPipe) {
		return err
	}
	if c.localClosed.Load() {
		return &net.OpError{Op: op, Net: "tcp", Err: net.ErrClosed}
	}
	return &net.OpError{Op: op, Net: "tcp", Err: os.NewSyscallError(op, syscall.EPIPE)}
}

func (c *srv2TConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	c.recordLocked(srv2TEvent{kind: srv2TReadBegan, inForce: c.inForce})
	begin := c.events[len(c.events)-1].seq
	c.mu.Unlock()
	n, err := c.Conn.Read(p)
	c.mu.Lock()
	c.readBytes += n
	c.recordLocked(srv2TEvent{kind: srv2TReadEnded, begin: begin, n: n})
	c.mu.Unlock()
	return n, c.translate("read", err)
}

func (c *srv2TConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.mu.Lock()
		c.recordLocked(srv2TEvent{kind: srv2TWrote, offset: len(c.out), n: n})
		c.out = append(c.out, p[:n]...)
		c.mu.Unlock()
	}
	return n, c.translate("write", err)
}

func (c *srv2TConn) SetReadDeadline(d time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Conn.SetReadDeadline(d); err != nil {
		return err
	}
	c.inForce = d
	c.recordLocked(srv2TEvent{kind: srv2TDeadline, deadline: d})
	return nil
}

func (c *srv2TConn) SetDeadline(d time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Conn.SetDeadline(d); err != nil {
		return err
	}
	c.inForce = d
	c.recordLocked(srv2TEvent{kind: srv2TDeadline, deadline: d})
	return nil
}

// CloseWrite keeps the half-close the listener uses before it closes a connection; net.Pipe has none.
func (c *srv2TConn) CloseWrite() error {
	c.mu.Lock()
	c.recordLocked(srv2TEvent{kind: srv2TCloseWrite})
	c.mu.Unlock()
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// Close records the start of the first close, closes the connection and records the completion.
func (c *srv2TConn) Close() error {
	first := false
	var err error
	c.closeOnce.Do(func() {
		first = true
		c.localClosed.Store(true)
		c.mu.Lock()
		c.recordLocked(srv2TEvent{kind: srv2TCloseEntered})
		c.mu.Unlock()
		err = c.Conn.Close()
		c.mu.Lock()
		c.closed = true
		c.recordLocked(srv2TEvent{kind: srv2TClosed})
		c.mu.Unlock()
	})
	if !first {
		return c.Conn.Close()
	}
	return err
}

func (c *srv2TConn) LocalAddr() net.Addr {
	if c.local != nil {
		return c.local
	}
	return c.Conn.LocalAddr()
}

func (c *srv2TConn) RemoteAddr() net.Addr {
	if c.remote != nil {
		return c.remote
	}
	return c.Conn.RemoteAddr()
}

// record returns a copy of the events so far.
func (c *srv2TConn) record() []srv2TEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events)
}

// outstanding returns the sequence numbers of the reads that have begun and not yet returned.
func (c *srv2TConn) outstanding() []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	open := []int64{}
	for _, e := range c.events {
		switch e.kind {
		case srv2TReadBegan:
			open = append(open, e.seq)
		case srv2TReadEnded:
			open = slices.DeleteFunc(open, func(seq int64) bool { return seq == e.begin })
		}
	}
	return open
}

// written returns a copy of every byte written to the connection.
func (c *srv2TConn) written() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.out)
}

// requests returns a copy of the read deadlines the handler requested.
func (c *srv2TConn) requests() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.requested)
}

// closeTime reports when the listener's first close of the connection completed.
func (c *srv2TConn) closeTime() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.events {
		if e.kind == srv2TClosed {
			return e.at, true
		}
	}
	return time.Time{}, false
}

// await waits until cond, evaluated with the record locked, holds, and fails the test when guard passes first. The
// guard aborts a hang; it never stands in for the condition.
func (c *srv2TConn) await(t *testing.T, what string, guard time.Duration, cond func(c *srv2TConn) bool) {
	t.Helper()
	timer := time.NewTimer(guard)
	defer timer.Stop()
	for {
		c.mu.Lock()
		ok, changed := cond(c), c.changed
		c.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			c.mu.Lock()
			ok := cond(c)
			c.mu.Unlock()
			if ok {
				return
			}
			t.Fatalf("%s did not happen within %v", what, guard)
		}
	}
}

// awaitClosed waits until the listener's close of the connection has completed.
func (c *srv2TConn) awaitClosed(t *testing.T, guard time.Duration) {
	t.Helper()
	c.await(t, "the listener's close of the connection", guard, func(c *srv2TConn) bool { return c.closed })
}

// awaitRead waits until the listener has read at least n bytes from the connection.
func (c *srv2TConn) awaitRead(t *testing.T, n int, guard time.Duration) {
	t.Helper()
	c.await(t, fmt.Sprintf("the listener's read of %d bytes", n), guard, func(c *srv2TConn) bool { return c.readBytes >= n })
}

// srv2TListener hands the listener wrapped connections, passes each one to the test in the order accepted, and finds
// the connection of a request by its remote address.
type srv2TListener struct {
	net.Listener
	pipe     bool
	accepted chan *srv2TConn
	n        atomic.Int32

	mu       sync.Mutex
	byRemote map[string]*srv2TConn
	// atBodyEnd, when set, runs in the handler's read that returned the body's framed end, before that read returns.
	atBodyEnd func(c *srv2TConn)
}

func srv2TNewListener(ln net.Listener, pipe bool) *srv2TListener {
	return &srv2TListener{Listener: ln, pipe: pipe, accepted: make(chan *srv2TConn, 64), byRemote: make(map[string]*srv2TConn)}
}

func (l *srv2TListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	var local, remote net.Addr
	if l.pipe {
		local = l.Addr()
		remote = &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 40000 + int(l.n.Add(1))}
	}
	c := srv2TNewConn(conn, l.pipe, local, remote)
	l.mu.Lock()
	l.byRemote[c.RemoteAddr().String()] = c
	l.mu.Unlock()
	select {
	case l.accepted <- c:
	default:
		panic("srv2TListener: more accepted connections than the test reads")
	}
	return c, nil
}

// lookup returns the accepted connection whose remote address is remote.
func (l *srv2TListener) lookup(remote string) *srv2TConn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.byRemote[remote]
}

// next returns the next connection the listener accepted.
func (l *srv2TListener) next(t *testing.T, guard time.Duration) *srv2TConn {
	t.Helper()
	c, ok := srv2TReceive(l.accepted, guard)
	if !ok {
		t.Fatalf("the listener accepted no connection within %v", guard)
	}
	return c
}

// srv2TObserved passes every request to the handler and adds the handler's events to the record of the request's
// connection: its first read of the body, each read deadline it requests and its return, whether it returns or panics.
// It changes nothing the handler sees: the body and the response pass through, a requested read deadline is passed to
// the listener's response through its controller with the listener's own answer, and a panic goes on to the listener.
type srv2TObserved struct {
	ln *srv2TListener
	h  http.Handler
}

func (o srv2TObserved) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c := o.ln.lookup(r.RemoteAddr)
	if c == nil {
		panic(fmt.Sprintf("srv2TObserved: no accepted connection from %s", r.RemoteAddr))
	}
	if r.Body != nil {
		r = r.WithContext(r.Context())
		o.ln.mu.Lock()
		atEnd := o.ln.atBodyEnd
		o.ln.mu.Unlock()
		r.Body = &srv2TBody{ReadCloser: r.Body, c: c, atEnd: atEnd}
	}
	returned := false
	defer func() { c.mark(srv2THandlerReturned, !returned) }()
	o.h.ServeHTTP(&srv2TWriter{ResponseWriter: w, c: c}, r)
	returned = true
}

// srv2TBody records the handler's first read of the request body and the first read that returned its framed end;
// atEnd, when set, runs in that read before it returns.
type srv2TBody struct {
	io.ReadCloser
	c          *srv2TConn
	atEnd      func(c *srv2TConn)
	once, ends sync.Once
}

func (b *srv2TBody) Read(p []byte) (int, error) {
	b.once.Do(func() { b.c.mark(srv2TBodyRead, false) })
	n, err := b.ReadCloser.Read(p)
	// Only the bare io.EOF is the body's framed end.
	if err == io.EOF {
		b.ends.Do(func() {
			b.c.mark(srv2TBodyEnded, false)
			if b.atEnd != nil {
				b.atEnd(b.c)
			}
		})
	}
	return n, err
}

// srv2TWriter records every read deadline the handler requests and passes it on.
type srv2TWriter struct {
	http.ResponseWriter
	c *srv2TConn
}

func (w *srv2TWriter) SetReadDeadline(d time.Time) error {
	w.c.request(d)
	return http.NewResponseController(w.ResponseWriter).SetReadDeadline(d)
}

func (w *srv2TWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// srv2TMemListener is an in-memory listener for virtual time: every connection is one end of net.Pipe.
type srv2TMemListener struct {
	addr      *net.TCPAddr
	conns     chan net.Conn
	done      chan struct{}
	closeOnce sync.Once
}

func srv2TNewMemListener(port int) *srv2TMemListener {
	return &srv2TMemListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port}, conns: make(chan net.Conn), done: make(chan struct{})}
}

func (l *srv2TMemListener) Accept() (net.Conn, error) {
	select {
	case <-l.done:
		return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: l.addr, Err: net.ErrClosed}
	default:
	}
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: l.addr, Err: net.ErrClosed}
	}
}

func (l *srv2TMemListener) Close() error {
	l.closeOnce.Do(func() { close(l.done) })
	return nil
}

func (l *srv2TMemListener) Addr() net.Addr { return l.addr }

// dial connects a client and returns its end; the listener's end is handed to Accept.
func (l *srv2TMemListener) dial(t *testing.T) net.Conn {
	t.Helper()
	server, client := net.Pipe()
	select {
	case l.conns <- server:
		return client
	case <-l.done:
		_ = server.Close()
		_ = client.Close()
		t.Fatal("the in-memory listener is closed")
		return nil
	}
}

// srv2TLease is a connection to a test worker presented as a lease of one generation.
type srv2TLease struct {
	net.Conn
	authority string
	exited    <-chan struct{}
}

func (l *srv2TLease) Generation() workerlink.Generation { return "srv2-generation-1" }
func (l *srv2TLease) PID() int                          { return srv2TWorkerPID }
func (l *srv2TLease) Authority() string                 { return l.authority }
func (l *srv2TLease) Exited() <-chan struct{}           { return l.exited }

// srv2TSource gives the relay leases on the connections dial opens and counts its requests for a lease.
type srv2TSource struct {
	// authority is the Host value every lease carries.
	authority string
	// dial opens a connection to the test worker; nil answers every request with workerlink.ErrUnavailable.
	dial     func(ctx context.Context) (net.Conn, error)
	exited   chan struct{}
	acquires atomic.Int32
}

func srv2TNewSource(authority string, dial func(ctx context.Context) (net.Conn, error)) *srv2TSource {
	return &srv2TSource{authority: authority, dial: dial, exited: make(chan struct{})}
}

func (s *srv2TSource) Acquire(ctx context.Context, _ workerlink.Generation) (workerlink.Lease, error) {
	s.acquires.Add(1)
	if s.dial == nil {
		return nil, workerlink.ErrUnavailable
	}
	conn, err := s.dial(ctx)
	if err != nil {
		return nil, err
	}
	return &srv2TLease{Conn: conn, authority: s.authority, exited: s.exited}, nil
}

// srv2THooks counts the gateway's calls of its identity signer and of its stop action; a gate, when set, runs inside
// the call before it returns.
type srv2THooks struct {
	signs, stops       atomic.Int32
	signGate, stopGate func()
	// restart, when set, is the gateway's Restart callback; nil leaves /restart ordinary traffic for the relay.
	restart func(context.Context, []byte) error
}

// srv2TGateway is the production composition for the bound port: NewGateway in front of NewLeaseRelay.
func srv2TGateway(t *testing.T, port int, source workerlink.Source, hooks *srv2THooks) http.Handler {
	t.Helper()
	relay, err := supervisor.NewLeaseRelay(port, source, srv2TToken, "9.8.7", 4321, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := supervisor.NewGateway(supervisor.Options{
		PublicPort:        port,
		Token:             srv2TToken,
		Relay:             relay,
		StartupGeneration: srv2TGeneration,
		Restart:           hooks.restart,
		Stop: func() {
			hooks.stops.Add(1)
			if hooks.stopGate != nil {
				hooks.stopGate()
			}
		},
		SignIdentity: func(_, _, _ string) (string, error) {
			hooks.signs.Add(1)
			if hooks.signGate != nil {
				hooks.signGate()
			}
			return srv2TProof, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return gateway
}

// srv2TServing is one run of supervisor.Serve.
type srv2TServing struct {
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
	err      error
	// returnedAt is when Serve returned.
	returnedAt time.Time
}

// srv2TServe runs Serve on ln, with the handler observed, until the test stops it; cleanup stops it and reports an
// error Serve returned or a Serve that did not return within the guard.
func srv2TServe(t *testing.T, ln *srv2TListener, h http.Handler) *srv2TServing {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	s := &srv2TServing{cancel: cancel, done: make(chan error, 1)}
	go func() { s.done <- supervisor.Serve(ctx, ln, srv2TObserved{ln: ln, h: h}) }()
	t.Cleanup(func() {
		if err := s.stop(); err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return s
}

// stop cancels Serve and waits, within the guard, for its return.
func (s *srv2TServing) stop() error {
	s.stopOnce.Do(func() {
		s.cancel()
		err, ok := srv2TReceive(s.done, srv2TGuard)
		if ok {
			s.err = err
		} else {
			s.err = fmt.Errorf("did not return within %v of its cancellation", srv2TGuard)
		}
		s.returnedAt = time.Now()
	})
	return s.err
}

// srv2TAnswer is one response as the client read it from the wire.
type srv2TAnswer struct {
	Status int
	// Close reports that the response head carried a Connection field with the close option, as it was sent; a
	// response delimited by the end of the connection without that field does not count.
	Close bool
	// Fields holds the response's values of the fields the caller asked for, when present.
	Fields map[string]string
	Body   string
	// Complete reports that the body was read to its framed end.
	Complete bool
}

// srv2THeadSaysClose reports whether the response head at the start of data carries Connection: close as sent.
func srv2THeadSaysClose(data []byte) bool {
	head, _, _ := bytes.Cut(data, []byte("\r\n\r\n"))
	lines := strings.Split(string(head), "\r\n")
	for _, line := range lines[1:] {
		name, value, ok := strings.Cut(line, ":")
		if !ok || !strings.EqualFold(strings.TrimSpace(name), "Connection") {
			continue
		}
		for option := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(option), "close") {
				return true
			}
		}
	}
	return false
}

// srv2TParse reads every response in data, interim ones included, in order. It returns them with the number of bytes
// that follow the last complete response: the bytes of a head that does not parse are counted from its first byte,
// whatever the parser consumed before it failed; after a response whose body is cut off nothing is counted.
func srv2TParse(data []byte, method string, fields ...string) ([]srv2TAnswer, int) {
	var answers []srv2TAnswer
	for off := 0; off < len(data); {
		rest := data[off:]
		r := bytes.NewReader(rest)
		br := bufio.NewReader(r)
		resp, err := http.ReadResponse(br, &http.Request{Method: method})
		if err != nil {
			return answers, len(rest)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		a := srv2TAnswer{Status: resp.StatusCode, Close: srv2THeadSaysClose(rest), Body: string(body), Complete: err == nil}
		for _, f := range fields {
			if values, ok := resp.Header[http.CanonicalHeaderKey(f)]; ok {
				if a.Fields == nil {
					a.Fields = make(map[string]string)
				}
				a.Fields[f] = strings.Join(values, ", ")
			}
		}
		answers = append(answers, a)
		if !a.Complete {
			return answers, 0
		}
		off += len(rest) - br.Buffered() - r.Len()
	}
	return answers, 0
}

// srv2TStatuses returns the status of every answer, interim ones included.
func srv2TStatuses(answers []srv2TAnswer) []int {
	statuses := make([]int, 0, len(answers))
	for _, a := range answers {
		statuses = append(statuses, a.Status)
	}
	return statuses
}

// srv2TExpand fills a request template: {own} is the listener's authority, {token} the control token and {nonce} an
// identity challenge.
func srv2TExpand(template, own string) string {
	return strings.NewReplacer("{own}", own, "{token}", srv2TToken, "{nonce}", srv2TNonce).Replace(template)
}

// srv2TLeg is one request exactly as the relay wrote it to a worker: the request line, every field line with its name
// lowercased, and the body its Content-Length frames.
type srv2TLeg struct {
	RequestLine string
	Fields      map[string][]string
	Body        string
}

// srv2TReadLeg reads one relayed request from the worker's end of a leg and reports whether a request began. A leg
// that ends before its first byte began none and is no error; an end anywhere inside a request is an error. A
// Content-Length that is not a decimal number within srv2TMaxLegBody is an error, refused before anything is allocated
// for it.
func srv2TReadLeg(br *bufio.Reader) (srv2TLeg, bool, error) {
	if _, err := br.Peek(1); errors.Is(err, io.EOF) {
		return srv2TLeg{}, false, nil
	}
	leg, err := srv2TReadRequest(br)
	return leg, true, err
}

// srv2TReadRequest reads the request srv2TReadLeg found begun.
func srv2TReadRequest(br *bufio.Reader) (srv2TLeg, error) {
	tp := textproto.NewReader(br)
	line, err := tp.ReadLine()
	if err != nil {
		return srv2TLeg{}, fmt.Errorf("reading the request line: %w", err)
	}
	leg := srv2TLeg{RequestLine: line, Fields: make(map[string][]string)}
	length := 0
	for {
		field, err := tp.ReadLine()
		if err != nil {
			return srv2TLeg{}, fmt.Errorf("reading the head of %q: %w", line, err)
		}
		if field == "" {
			break
		}
		name, value, _ := strings.Cut(field, ":")
		name, value = strings.ToLower(name), strings.TrimSpace(value)
		leg.Fields[name] = append(leg.Fields[name], value)
		if name == "content-length" {
			n, err := strconv.Atoi(value)
			if value == "" || len(value) > 7 || strings.Trim(value, "0123456789") != "" || err != nil || n > srv2TMaxLegBody {
				return srv2TLeg{}, fmt.Errorf("the relayed request %q declares Content-Length %q, not a length within %d", line, value, srv2TMaxLegBody)
			}
			length = n
		}
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(br, body); err != nil {
		return srv2TLeg{}, fmt.Errorf("reading the body of %q: %w", line, err)
	}
	leg.Body = string(body)
	return leg, nil
}

// srv2TPeer is the client's end of an in-memory connection. A goroutine reads everything the listener sends, up to an
// optional limit after which it stops reading until resumed, and records when and how the stream ended.
type srv2TPeer struct {
	conn   net.Conn
	resume chan struct{}
	done   chan struct{}

	mu      sync.Mutex
	data    []byte
	limit   int
	ended   bool
	endedAt time.Time
	endErr  error
	changed chan struct{}
}

// srv2TNewPeer starts reading conn; a positive limit stops the reads once that many bytes have arrived.
func srv2TNewPeer(conn net.Conn, limit int) *srv2TPeer {
	p := &srv2TPeer{conn: conn, resume: make(chan struct{}), done: make(chan struct{}), limit: limit, changed: make(chan struct{})}
	go p.run()
	return p
}

func (p *srv2TPeer) run() {
	defer close(p.done)
	buf := make([]byte, 4096)
	for {
		p.mu.Lock()
		paused := p.limit > 0 && len(p.data) >= p.limit
		p.mu.Unlock()
		if paused {
			<-p.resume
			p.mu.Lock()
			p.limit = 0
			p.mu.Unlock()
		}
		want := buf
		p.mu.Lock()
		if p.limit > 0 {
			want = buf[:min(len(buf), p.limit-len(p.data))]
		}
		p.mu.Unlock()
		n, err := p.conn.Read(want)
		p.mu.Lock()
		p.data = append(p.data, want[:n]...)
		if err != nil {
			p.ended, p.endedAt, p.endErr = true, time.Now(), err
		}
		close(p.changed)
		p.changed = make(chan struct{})
		p.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// resumeReading lifts the read limit.
func (p *srv2TPeer) resumeReading() {
	select {
	case <-p.resume:
	default:
		close(p.resume)
	}
}

// received returns the bytes read so far and whether, and with which error, the stream ended.
func (p *srv2TPeer) received() ([]byte, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.data), p.ended, p.endErr
}

// await waits until cond holds for the bytes read and the end of the stream, failing the test when guard passes.
func (p *srv2TPeer) await(t *testing.T, what string, guard time.Duration, cond func(data []byte, ended bool) bool) {
	t.Helper()
	timer := time.NewTimer(guard)
	defer timer.Stop()
	for {
		p.mu.Lock()
		ok, changed := cond(p.data, p.ended), p.changed
		p.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			p.mu.Lock()
			ok := cond(p.data, p.ended)
			p.mu.Unlock()
			if ok {
				return
			}
			t.Fatalf("%s did not happen within %v", what, guard)
		}
	}
}

// close closes the client's end and waits for the reader.
func (p *srv2TPeer) close() {
	_ = p.conn.Close()
	p.resumeReading()
	<-p.done
}
