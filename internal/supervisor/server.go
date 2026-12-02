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

package supervisor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/textproto"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// The public listener is served by this connection loop rather than by net/http's server. net/http replaces
// Request.Host with the authority of an absolute-form request target and deletes the Host header before any handler
// runs, while the source judges the Host header as the client sent it (lib/commands.js:2801-2813,
// lib/control-auth.js:41-43). Each request head is parsed exactly once, by net/textproto (the parser net/http uses for
// the same purpose), and Request.Host is the Host field of that parse. A connection serves its requests strictly one
// after another: the next head is read only after the previous response is complete and the previous body has been read
// to its framed end, trailers included; otherwise the connection is closed. A response whose head is sent before the
// request body was read to its end says Connection: close. Nothing is answered without the handler except a refusal of
// a complete request head that cannot be parsed or framed. A head cut off by the end of the stream gets no refusal, and
// a request whose client departed, or whose body ended early or failed, gets no answer the handler did not write: in
// both cases the connection is closed without response bytes.
//
// Once a request body has been read to its end, the connection is watched. A connection that fails, a reset among
// others, is the client's departure: the request context ends. The first expiry of a handler's read deadline that the
// connection refused to remove at the body's end is not; the watch goes on without that deadline, or under one of its
// own when the connection refuses the removal again, and stops observing only when the connection refuses that too:
// a client that left after that is noticed only when the answer's write fails. Such a connection answers with
// Connection: close and carries no further request. An orderly end of input is the client's half-close, as the
// measured source answers it (docs/port/baseline-node.md, "Half-close after a complete request"): the listener ends
// its own side of the connection at once and sends nothing further, while the handler runs on; only a final write
// already admitted on a connection whose watch could not be interrupted (see serveOne) is still completed before the
// connection closes. What the half-close does to the request depends on its delivery, which the relay's lease source
// reports through the request context (see delivery): no exchange is committed after the half-close, and one
// committed before it runs to its end.

const (
	// headTimeout and idleTimeout are the source's server settings; a request has no overall time limit
	// (lib/commands.js:2867-2871).
	headTimeout = 120 * time.Second
	idleTimeout = 75 * time.Second
	// maxHeadBytes bounds the raw bytes of one request head or trailer section, its closing empty line included, as
	// net/http bounds them by its default header limit plus its read slack.
	maxHeadBytes = http.DefaultMaxHeaderBytes + 4096
	// maxHeaderFields bounds the field lines of one request head or trailer section. Node's server keeps at most
	// 2000 header fields; a head with more is refused here rather than cut short.
	maxHeaderFields = 2000
	// maxDiscard bounds the request bytes read away while a closing connection lingers.
	maxDiscard = 256 << 10
	// lingerTimeout bounds the wait for the client to close its end of a connection that is being closed, so that
	// unread request bytes do not turn the close into a reset that destroys the response.
	lingerTimeout = 500 * time.Millisecond
	// closingWriteTimeout bounds a refusal, an interim 100 Continue and the final flush before a linger, so that a
	// client that never reads cannot hold the connection open.
	closingWriteTimeout = 5 * time.Second
)

var (
	errHeadTooLarge     = errors.New("model-gateway: request head too large")
	errMalformedTrailer = errors.New("model-gateway: malformed request trailer")
	errBoundActive      = errors.New("model-gateway: a bounded flush is already in progress")
)

type server struct {
	handler http.Handler
	base    context.Context
	wg      sync.WaitGroup

	mu       sync.Mutex
	conns    map[*conn]struct{}
	stopping bool
}

// Serve dispatches requests received on the bound public listener until cancellation or listener failure.
// The handler receives each request with Host set to the Host header exactly as the client sent it.
// Serve returns only once every request handler it started has returned, on every path. On a listener failure with
// no cancellation observed when the accept loop has ended, it closes every connection, cancels the context of each
// request whose cancellation is installed at that moment (a connection that becomes active just after installs its
// own afterwards, and the close does not cancel that request's context) and then waits for the handlers. When
// cancellation is already observed by then, it takes the graceful path even if the accept loop also returned a real
// failure: it closes idle connections at once and lets in-flight requests finish within the shutdown grace; once the
// grace has passed it closes the remaining connections, cancels the request contexts installed at that moment and
// still waits for their handlers. It then returns nil unless the listener had failed on its own: such a failure is
// returned even when cancellation raced it.
func Serve(ctx context.Context, listener net.Listener, handler http.Handler) error {
	return ServeNotify(ctx, listener, handler, nil)
}

// ServeNotify is Serve that also reports a listener failure before it waits for the request handlers. When its result
// will be a listener failure, failed, unless nil, is called once with that very error on the goroutine that called
// ServeNotify, with no lock held, before any connection is closed for the failure and before the wait for the
// handlers, on both paths alike: with no cancellation observed, and with cancellation already observed, where the
// graceful shutdown path is taken although the accept loop returned a real failure; ServeNotify then returns that same
// error. A temporary accept error, an accept loop that cancellation ended and a listener closed because of the
// cancellation call nothing. failed must not block: the wait for the handlers begins only once it returned.
func ServeNotify(ctx context.Context, listener net.Listener, handler http.Handler, failed func(err error)) error {
	s := &server{handler: handler, base: context.WithoutCancel(ctx), conns: make(map[*conn]struct{})}
	accepted := make(chan error, 1)
	go func() { accepted <- s.accept(ctx, listener) }()
	var err error
	select {
	case err = <-accepted:
	case <-ctx.Done():
		_ = listener.Close()
		err = <-accepted
	}
	cancelled := ctx.Err() != nil
	if cancelled && errors.Is(err, net.ErrClosed) {
		// The listener was closed because of the cancellation, here or by the caller; that is not a failure.
		err = nil
	}
	if err != nil && failed != nil {
		failed(err)
	}
	if !cancelled {
		s.closeAll()
		s.wg.Wait()
		return err
	}
	s.shutdown()
	return err
}

func (s *server) accept(ctx context.Context, listener net.Listener) error {
	var delay time.Duration
	for {
		rwc, err := listener.Accept()
		if err != nil {
			if !temporary(err) {
				return err
			}
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				// The pause ended by cancellation, not by a listener failure.
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}
		delay = 0
		c := newConn(s, rwc)
		s.mu.Lock()
		if s.stopping {
			s.mu.Unlock()
			_ = rwc.Close()
			continue
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go c.serve()
	}
}

func temporary(err error) bool {
	var t interface{ Temporary() bool }
	return errors.As(err, &t) && t.Temporary()
}

// shutdown closes idle connections at once, lets active requests finish within the grace, then closes the rest.
func (s *server) shutdown() {
	s.mu.Lock()
	s.stopping = true
	for c := range s.conns {
		if !c.active {
			_ = c.rwc.Close()
		}
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	timer := time.NewTimer(shutdownGrace)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
	}
	s.closeAll()
	<-done
}

// closeAll closes every connection and ends the context of every request in progress.
func (s *server) closeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopping = true
	for c := range s.conns {
		_ = c.rwc.Close()
		if c.cancel != nil {
			c.cancel()
		}
	}
}

func (s *server) isStopping() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopping
}

// budgetReader limits the bytes read from the connection while a head or trailer section is parsed. A parse starts
// with a budget from which the bytes the connection's reader already holds are taken: if the section ends among them
// no further read is needed, and otherwise every one of them belongs to the section. A read never asks for more than
// the rest of the budget, so a section fits exactly when its raw size is within maxHeadBytes, however the network
// splits it. It also records whether the stream ended, and whether the budget ran out, during the parse, because bufio
// returns a cut-off last line without the error that cut it, and the parser may then judge that line instead.
type budgetReader struct {
	r         io.Reader
	remain    int64 // Negative when no parse is in progress.
	ended     bool  // The stream ended while a section was parsed.
	exhausted bool  // The budget ran out while a section was parsed.
}

func (b *budgetReader) Read(p []byte) (int, error) {
	if b.remain < 0 {
		return b.r.Read(p)
	}
	if b.remain == 0 {
		b.exhausted = true
		return 0, errHeadTooLarge
	}
	if int64(len(p)) > b.remain {
		p = p[:b.remain]
	}
	n, err := b.r.Read(p)
	b.remain -= int64(n)
	if errors.Is(err, io.EOF) {
		b.ended = true
	}
	return n, err
}

type conn struct {
	srv    *server
	rwc    net.Conn
	budget *budgetReader
	br     *bufio.Reader
	wmu    sync.Mutex // Serializes writes of an interim 100 Continue with the response.
	out    *clientWriter
	bw     *bufio.Writer
	// answered records, under wmu, that the response head is out; a 100 Continue after it would be out of order.
	answered bool
	// bounded and bound record, under wmu, the write deadline of the bounded flush in progress (response.FlushBy).
	bounded bool
	bound   time.Time

	// Guarded by srv.mu.
	active bool
	cancel context.CancelFunc

	watch    chan struct{}
	departed atomic.Bool
	// watchMu orders the departure watch with stopWatch. stopWatch publishes under it that a stop is requested
	// (stopRequested) and, only when the connection accepted it, that its interrupt is installed (interruptSet); the
	// watch classifies a deadline error of its read under it (excuseTimeout), so it sees what stopWatch published, and
	// makes its own read deadline changes under it, so they never undo the interrupt; and the watch publishes
	// watchDone under it before it returns, so stopWatch interrupts only a watch that has not finished. It is held only
	// across those deadline calls, never across a read, a write, a close or the join, and never with admitMu.
	watchMu       sync.Mutex
	watchDone     bool // Guarded by watchMu.
	stopRequested bool // Guarded by watchMu.
	interruptSet  bool // Guarded by watchMu.
	// admitMu orders the admission of a response's final write after an interrupt the connection refused (admitted)
	// with the departure watch's publication of a departure or a half-close: whichever comes first under it decides.
	// It is held only across those decisions and the recording of the departure or half-close, never across a write, a
	// close or the join, and never with watchMu.
	admitMu  sync.Mutex
	admitted bool // Guarded by admitMu; never reset, as the connection is closed after an admitted final write.
	// uncleared records that the connection refused to remove the handler's read deadline at the framed end of a
	// request body. It is never reset and decides only reuse: every response head sent after it says Connection: close
	// and the connection carries no further request, and when stopWatch cannot interrupt such a connection's watch it
	// lets serveOne complete a response that would be sent, under the closing write bound, before it closes the
	// connection.
	uncleared atomic.Bool
	// staleDeadline is set with uncleared and consumed by the first read deadline expiry the departure watch sees,
	// which is then not the client's departure; only that one expiry is excused.
	staleDeadline atomic.Bool
	// halfClosed records the client's half-close; the listener has then ended its own side of the connection, unless a
	// final write was admitted before it (admitted).
	halfClosed atomic.Bool
}

func newConn(s *server, rwc net.Conn) *conn {
	c := &conn{srv: s, rwc: rwc, budget: &budgetReader{r: rwc, remain: -1}, out: &clientWriter{conn: rwc}}
	c.br = bufio.NewReader(c.budget)
	c.bw = bufio.NewWriterSize(c.out, 32<<10)
	return c
}

// clientWriter is the write side of the client connection. Once ended is set, after the client's half-close unless a
// final write was admitted before it (conn.admitted), it takes every byte and drops it, so that nothing further
// reaches the client while the handler runs to its end and a relayed answer is still read from the worker to its end;
// a write that fails because it raced the listener's own end of the connection is dropped the same way.
type clientWriter struct {
	conn  net.Conn
	ended atomic.Bool
}

func (w *clientWriter) Write(p []byte) (int, error) {
	if w.ended.Load() {
		return len(p), nil
	}
	n, err := w.conn.Write(p)
	if err != nil && w.ended.Load() {
		return len(p), nil
	}
	return n, err
}

func (c *conn) serve() {
	defer c.srv.wg.Done()
	defer func() {
		c.srv.mu.Lock()
		delete(c.srv.conns, c)
		c.srv.mu.Unlock()
		_ = c.rwc.Close()
	}()
	for first := true; ; first = false {
		if !c.awaitHead(first) {
			return
		}
		keep, linger := c.serveOne()
		if keep {
			continue
		}
		if linger {
			c.linger()
		}
		return
	}
}

// awaitHead waits for the first byte of the next request and marks the connection active, unless the server stops.
func (c *conn) awaitHead(first bool) bool {
	wait := idleTimeout
	if first {
		wait = headTimeout
	}
	c.srv.mu.Lock()
	c.active = false
	stopping := c.srv.stopping
	c.srv.mu.Unlock()
	if stopping {
		return false
	}
	_ = c.rwc.SetReadDeadline(time.Now().Add(wait))
	if _, err := c.br.Peek(1); err != nil {
		return false
	}
	c.srv.mu.Lock()
	defer c.srv.mu.Unlock()
	if c.srv.stopping {
		return false
	}
	c.active = true
	return true
}

// serveOne reads, dispatches and completes one request. It reports whether the connection can carry another one and,
// when it cannot, whether it lingers. For dispatched requests, only a closing response that was completed after the
// handler returned normally, on a connection still usable, without a half-close, a departure or a write failure,
// lingers, and not even that one when the handler reported an oversized upload it read to its framed end
// (OversizeDrainEnded): that connection is closed at once. A connection that refused to remove the handler's read
// deadline at the body's end carries no further request: the response head says Connection: close, and a response
// that is sent is completed and lingers like every other closing response, except when the departure watch's wait
// cannot be interrupted: the response is then completed under the closing write bound if it is admitted before the
// watch publishes a departure or a half-close, and the connection is closed without a linger. A parser refusal of a complete head lingers once it was written successfully, without any handler
// running.
func (c *conn) serveOne() (keep, linger bool) {
	_ = c.rwc.SetReadDeadline(time.Now().Add(headTimeout))
	c.budget.remain, c.budget.ended, c.budget.exhausted = max(maxHeadBytes-int64(c.br.Buffered()), 0), false, false
	parsed, status := c.readRequest()
	ended := c.budget.ended
	c.budget.remain = -1
	if c.budget.exhausted {
		// The head has more bytes than the budget, whatever the parser made of the line the budget cut off.
		parsed, status = nil, http.StatusRequestHeaderFieldsTooLarge
	}
	if parsed == nil {
		// A head the stream cut off is not refused, whatever its partial last line looks like: the client never
		// finished it, so the connection closes without response bytes. A complete head that cannot be parsed or
		// framed gets its refusal, and the connection lingers after it when the refusal was written.
		return false, status != 0 && !ended && c.writeRefusal(status)
	}
	_ = c.rwc.SetReadDeadline(time.Time{})

	d := newDelivery()
	ctx, cancel := context.WithCancel(context.WithValue(context.WithValue(c.srv.base, http.LocalAddrContextKey, c.rwc.LocalAddr()), deliveryKey{}, d))
	d.cancel = cancel
	defer cancel()
	c.srv.mu.Lock()
	c.cancel = cancel
	c.srv.mu.Unlock()
	defer func() {
		c.srv.mu.Lock()
		c.cancel = nil
		c.srv.mu.Unlock()
	}()

	body := parsed.body
	req := parsed.req.WithContext(ctx)
	body.done.Store(parsed.req.ContentLength == 0)
	body.atEnd = func() { c.watchDeparture(d) }
	if body.done.Load() {
		c.watchDeparture(d)
	}
	c.answered = false
	w := &response{c: c, req: req, body: body, header: make(http.Header), length: -1}
	aborted := c.dispatch(w, req)
	// unsent reports a response that is not sent. A handler that set no status for a client that departed, or for a
	// body that ended early or failed, wrote nothing for it; a success is never made up in its place. After a
	// half-close or a departure published before the response's rest was sent or admitted, that rest is not sent
	// either: the client's end is honoured.
	unsent := func() bool {
		abandoned := w.status == 0 && (ctx.Err() != nil || c.departed.Load() || body.failed())
		return aborted || abandoned || c.halfClosed.Load() || c.departed.Load()
	}
	// The watch has ended after this, so what it observed is final. On a connection that is not reused and whose
	// watch cannot be interrupted, the response is completed here, before the close that ends the watch's wait: the
	// closing write bound is installed first (a bound that cannot be installed fails the response, so nothing is
	// written), and then, under admitMu, the response is admitted only when it would be sent; a departure or a
	// half-close the watch publishes before that admission keeps it unsent, and one published after it no longer
	// stops it. An admitted response is finished once, under the bound; one that is not gets its bound released and
	// nothing written.
	usable := c.stopWatch(func() {
		if !w.bindWrites(time.Now().Add(closingWriteTimeout)) {
			return
		}
		c.admitMu.Lock()
		// The handler has returned, and bindWrites found no failure, so failed is read here by its only writer left.
		c.admitted = !unsent() && w.failed == nil
		admitted := c.admitted
		c.admitMu.Unlock()
		if admitted {
			w.finish()
		} else {
			w.releaseWrites()
		}
	})
	// The context is read before it is cancelled below.
	skip := unsent()
	cancel()
	// Nothing reads the body after this, so the connection's reader is free for the next head.
	_ = body.Close()
	if skip || !usable {
		return false, false
	}
	w.finish()
	switch {
	case w.failed != nil:
		return false, false
	case w.close || c.srv.isStopping():
		// An oversized upload that the relay read to its framed end is closed at once, as the source ends the 413
		// when the upload ends; bytes the client sent after that end are not read away. Every other closing
		// response lingers after its head.
		return false, w.closing && (!w.drainEnded || !body.done.Load())
	}
	// A head sent before the body ended says Connection: close, so a response that kept the connection followed a
	// body read to its end.
	return body.done.Load(), false
}

func (c *conn) dispatch(w *response, req *http.Request) (aborted bool) {
	defer func() {
		v := recover()
		if v == nil {
			return
		}
		aborted = true
		if err, ok := v.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
			log.Printf("model-gateway: supervisor request handler panicked (%T); closing the connection", v)
		}
	}()
	c.srv.handler.ServeHTTP(w, req)
	return false
}

// watchDeparture watches the client connection for the request d belongs to. It starts only once the request body has
// been read to its end, so it never reads bytes that belong to the body. A read that fails is the client's departure
// and ends the request context. An orderly end of input is the client's half-close: the listener drops every later
// response byte and records the half-close in d, which fences the delivery, and only then ends its own side of the
// connection, so the client cannot see that end before the fence holds. A connection that cannot half-close its output
// is closed instead. Both are published under admitMu: after a final write was admitted (serveOne) they are still
// recorded, with the same effect on d and on the request context, but the admitted response is neither dropped nor
// cut by the listener's end of the connection; its writes end by their own bound or error.
//
// A timeout is a failure like any other, also when it reports an end of input as well, except the three that
// excuseTimeout excuses: the interrupt stopWatch installed; once, the first expiry after the connection refused to
// remove the handler's read deadline at the body's end (conn.staleDeadline); and the expiry of a read deadline the
// watch installed itself, once that deadline has been reached. After either of the last two the watch waits again
// unless a stop is requested: it removes the deadline the first time, and installs one of its own, headTimeout ahead,
// when the removal is refused and at every expiry of its own. A stop that is requested but whose interrupt the
// connection refused excuses no timeout. When the connection refuses the deadline of its own as well, the watch stops
// observing without a departure: the request context stays live, the answer is still written, with Connection: close,
// a client that left in the meantime is noticed only when that write fails, and the connection is not reused. An end
// of input or a failure is acted on also while the watch is being stopped. The watch publishes under watchMu that it
// has finished before it returns.
func (c *conn) watchDeparture(d *delivery) {
	if c.watch != nil {
		return
	}
	c.watchMu.Lock()
	c.watchDone, c.stopRequested, c.interruptSet = false, false, false
	c.watchMu.Unlock()
	watch := make(chan struct{})
	c.watch = watch
	go func() {
		defer close(watch)
		defer func() {
			c.watchMu.Lock()
			c.watchDone = true
			c.watchMu.Unlock()
		}()
		// own is the read deadline the watch installed itself, or the zero time.
		var own time.Time
		for {
			// A pipelined next request stays buffered; only an error ends the wait.
			_, err := c.br.Peek(1)
			if err == nil {
				return
			}
			timedOut := errors.Is(err, os.ErrDeadlineExceeded)
			if timedOut {
				var resume, excused bool
				if own, resume, excused = c.excuseTimeout(own); resume {
					continue
				}
				if excused {
					return
				}
			}
			c.admitMu.Lock()
			admitted := c.admitted
			// A deadline error that was not excused is a failure, also when it reports an end of input as well.
			if timedOut || !errors.Is(err, io.EOF) {
				c.departed.Store(true)
				d.cancel()
				c.admitMu.Unlock()
				return
			}
			c.halfClosed.Store(true)
			if !admitted {
				c.out.ended.Store(true)
			}
			d.halfClose()
			c.admitMu.Unlock()
			if admitted {
				// The admitted response is still being written; the connection is closed after it.
				return
			}
			cw, ok := c.rwc.(interface{ CloseWrite() error })
			if !ok || cw.CloseWrite() != nil {
				// Input has ended and output is dropped, so nothing is lost by closing; a committed exchange runs on.
				_ = c.rwc.Close()
			}
			return
		}
	}()
}

// excuseTimeout classifies, under watchMu, a deadline error of the departure watch's read, so that it sees what
// stopWatch has published about its interrupt. own is the read deadline the watch installed itself, or the zero time.
// It returns the watch's own deadline from then on, whether the watch waits again (resume), and whether it ends without
// a departure (excused); a timeout that is neither is a failure. In order: the installed interrupt is excused; the
// first expiry after a refused removal at the body's end consumes conn.staleDeadline, and the watch removes the
// deadline; a deadline of the watch's own that has been reached is excused, and the watch installs a new one, as it
// does when that removal is refused. A requested stop ends the watch instead of letting it wait again, and the watch
// stops observing when the connection refuses every deadline it tries.
func (c *conn) excuseTimeout(own time.Time) (next time.Time, resume, excused bool) {
	c.watchMu.Lock()
	defer c.watchMu.Unlock()
	switch {
	case c.interruptSet:
		return own, false, true
	case c.staleDeadline.CompareAndSwap(true, false):
		if c.stopRequested {
			return own, false, true
		}
		if c.rwc.SetReadDeadline(time.Time{}) == nil {
			return time.Time{}, true, false
		}
	case !own.IsZero() && !time.Now().Before(own):
		if c.stopRequested {
			return own, false, true
		}
	default:
		return own, false, false
	}
	own = time.Now().Add(headTimeout)
	if c.rwc.SetReadDeadline(own) != nil {
		return time.Time{}, false, true
	}
	return own, true, false
}

// stopWatch ends the departure watch, joins it, and reports whether the connection can still carry a response and
// another request. Under watchMu it decides from what the watch published: a watch that has finished gets no interrupt,
// and nothing is closed for it; otherwise it publishes that a stop is requested and, when the connection accepts the
// interrupt, that the interrupt is installed. A connection whose wait cannot be interrupted is closed, which ends the
// wait, and is never used again; when it is not reused anyway (conn.uncleared), complete runs first, without either
// lock, so that serveOne can complete a response that would be sent before that close.
func (c *conn) stopWatch(complete func()) bool {
	if c.watch == nil {
		return true
	}
	c.watchMu.Lock()
	finished := c.watchDone
	interrupted := false
	if !finished {
		c.stopRequested = true
		interrupted = c.rwc.SetReadDeadline(time.Unix(1, 0)) == nil
		c.interruptSet = interrupted
	}
	c.watchMu.Unlock()
	usable := finished || interrupted
	if !usable {
		if c.uncleared.Load() {
			complete()
		}
		_ = c.rwc.Close()
	}
	<-c.watch
	c.watch = nil
	if interrupted {
		_ = c.rwc.SetReadDeadline(time.Time{})
	}
	return usable
}

// deliveryKey is the context key under which a request's delivery reaches the relay's lease source and its wait.
type deliveryKey struct{}

// delivery is what the client's half-close does to one request's delivery. An exchange is committed while a lease the
// relay's source handed over (deliverySource) is open. The half-close fences the delivery: no acquisition starts and no
// lease is handed over after it, and the relay's wait between attempts (waitAttempt) ends with the stop signal, so no
// further attempt follows and a request a worker took is answered as lost, with its report, into output the listener
// drops. A half-close while no exchange is committed also ends the request context, so an acquisition in progress
// ends. A committed exchange runs to its end.
type delivery struct {
	cancel context.CancelFunc
	// fence is closed by the half-close.
	fence chan struct{}

	mu         sync.Mutex
	open       int // The leases handed over and not yet closed.
	halfClosed bool
}

func newDelivery() *delivery { return &delivery{fence: make(chan struct{})} }

// fenced reports whether the client has half-closed.
func (d *delivery) fenced() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.halfClosed
}

// handOver records a lease handed over to the relay; after the half-close it records nothing and reports false.
func (d *delivery) handOver() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.halfClosed {
		return false
	}
	d.open++
	return true
}

// leaseClosed records the close of a lease handed over.
func (d *delivery) leaseClosed() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.open--
}

// halfClose records the client's half-close; only the first call does anything. The flag, the cancellation of a
// request with nothing committed and the close of the fence's channel happen in one critical section, in that order,
// so the flag and the channel are never seen apart, and whoever sees the fence also sees the context ended when
// nothing was committed and takes the client's departure for it, never a stop that reports a loss. Neither the
// cancellation nor the close does I/O, blocks or calls anything that takes d.mu.
func (d *delivery) halfClose() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.halfClosed {
		return
	}
	d.halfClosed = true
	if d.open == 0 {
		d.cancel()
	}
	close(d.fence)
}

// deliveryOf returns the delivery of a request that Serve dispatched, or nil.
func deliveryOf(ctx context.Context) *delivery {
	d, _ := ctx.Value(deliveryKey{}).(*delivery)
	return d
}

// deliverySource hands the relay its leases and records each hand-over in the delivery of the request it serves, so
// that a half-close finds out whether an exchange is committed. After the half-close it asks the underlying source for
// nothing, and a lease the underlying source hands over after it is closed unused. A request that Serve did not
// dispatch has no delivery, and its leases pass unchanged.
type deliverySource struct {
	workers workerlink.Source
}

func (s deliverySource) Acquire(ctx context.Context, exclude workerlink.Generation) (workerlink.Lease, error) {
	d := deliveryOf(ctx)
	if d != nil && d.fenced() {
		return nil, fencedError(ctx)
	}
	lease, err := s.workers.Acquire(ctx, exclude)
	if err != nil || lease == nil || d == nil {
		return lease, err
	}
	if !d.handOver() {
		_ = lease.Close()
		return nil, fencedError(ctx)
	}
	return &handedLease{Lease: lease, d: d}, nil
}

// fencedError is the refusal of an acquisition after the half-close: the context's error when it has ended, and
// otherwise the refusal of a source with no eligible generation.
func fencedError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return workerlink.ErrUnavailable
}

// handedLease is a lease handed over to the relay; its first close ends the committed exchange.
type handedLease struct {
	workerlink.Lease
	d    *delivery
	once sync.Once
}

func (l *handedLease) Close() error {
	err := l.Lease.Close()
	l.once.Do(l.d.leaseClosed)
	return err
}

// linger flushes and half-closes the connection, then reads what the client still sends, for at most lingerTimeout and
// maxDiscard bytes, so that the client receives the response before the connection ends. When the connection refuses
// the read deadline that bounds that read, it reads nothing: the response is out and the output has ended, and an
// unbounded read could wait on a silent client for ever.
func (c *conn) linger() {
	c.wmu.Lock()
	_ = c.rwc.SetWriteDeadline(time.Now().Add(closingWriteTimeout))
	_ = c.bw.Flush()
	c.wmu.Unlock()
	if cw, ok := c.rwc.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	if c.rwc.SetReadDeadline(time.Now().Add(lingerTimeout)) != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(c.rwc, maxDiscard))
}

// writeRefusal answers a request that cannot be parsed or framed and reports whether the answer was sent.
func (c *conn) writeRefusal(status int) bool {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_ = c.rwc.SetWriteDeadline(time.Now().Add(closingWriteTimeout))
	if _, err := fmt.Fprintf(c.bw, "HTTP/1.1 %d %s\r\nConnection: close\r\nContent-Length: 0\r\n\r\n", status, http.StatusText(status)); err != nil {
		return false
	}
	return c.bw.Flush() == nil
}

func (c *conn) writeContinue() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.answered {
		return nil
	}
	// The response that follows is written without a deadline of this write's own, so the one in force before it, a
	// bounded flush's or none, is restored; a bounded flush's earlier deadline also bounds this write.
	limit := time.Now().Add(closingWriteTimeout)
	if c.bounded && c.bound.Before(limit) {
		limit = c.bound
	}
	_ = c.rwc.SetWriteDeadline(limit)
	defer func() {
		restore := time.Time{}
		if c.bounded {
			restore = c.bound
		}
		_ = c.rwc.SetWriteDeadline(restore)
	}()
	if _, err := c.bw.WriteString("HTTP/1.1 100 Continue\r\n\r\n"); err != nil {
		return err
	}
	return c.bw.Flush()
}

type parsedRequest struct {
	req  *http.Request
	body *requestBody
}

// readRequest parses one request head. A nil result means the connection must close, after a refusal with the
// returned status when it is not zero.
func (c *conn) readRequest() (*parsedRequest, int) {
	tp := textproto.NewReader(c.br)
	var line string
	for line == "" {
		l, err := tp.ReadLine()
		if err != nil {
			return nil, readFailure(err)
		}
		line = l
	}
	method, rest, ok1 := strings.Cut(line, " ")
	target, proto, ok2 := strings.Cut(rest, " ")
	if !ok1 || !ok2 || !isToken(method) || target == "" {
		return nil, http.StatusBadRequest
	}
	major, minor, ok := http.ParseHTTPVersion(proto)
	if !ok {
		return nil, http.StatusBadRequest
	}
	if major != 1 || minor > 1 {
		return nil, http.StatusHTTPVersionNotSupported
	}
	if method == http.MethodConnect {
		// The source has no CONNECT listener, so the connection is closed without an answer.
		return nil, 0
	}
	u, err := url.ParseRequestURI(target)
	if err != nil {
		return nil, http.StatusBadRequest
	}
	mime, err := tp.ReadMIMEHeader()
	if err != nil {
		return nil, readFailure(err)
	}
	header := http.Header(mime)
	if status := fieldsStatus(header); status != 0 {
		return nil, status
	}
	hosts := header["Host"]
	if len(hosts) > 1 || len(hosts) == 0 && minor == 1 {
		return nil, http.StatusBadRequest
	}
	host := ""
	if len(hosts) == 1 {
		host = hosts[0]
	}
	delete(header, "Host")

	body := &requestBody{c: c}
	if expect, ok := header["Expect"]; ok {
		if minor != 1 || len(expect) != 1 || !strings.EqualFold(expect[0], "100-continue") {
			return nil, http.StatusExpectationFailed
		}
		body.expect = true
	}
	length, status := framing(header, minor)
	if status != 0 {
		return nil, status
	}
	body.chunked = length < 0
	body.remain = max(length, 0)
	req := &http.Request{
		Method: method, URL: u, Proto: proto, ProtoMajor: major, ProtoMinor: minor, Header: header, Host: host,
		RequestURI: target, RemoteAddr: c.rwc.RemoteAddr().String(), ContentLength: length, Body: body,
		Close: minor == 0 || headerHasToken(header["Connection"], "close"),
	}
	if body.chunked {
		req.TransferEncoding = []string{"chunked"}
		body.reader = httputil.NewChunkedReader(c.br)
	}
	return &parsedRequest{req: req, body: body}, 0
}

// framing returns the body length, -1 for a chunked body, or a refusal status. Ambiguous framing is refused rather
// than guessed, so the next head can never start inside this request's body.
func framing(header http.Header, minor int) (int64, int) {
	encodings, lengths := header["Transfer-Encoding"], header["Content-Length"]
	if len(encodings) > 0 {
		if minor == 0 || len(lengths) > 0 {
			return 0, http.StatusBadRequest
		}
		if len(encodings) != 1 || !strings.EqualFold(strings.TrimSpace(encodings[0]), "chunked") {
			return 0, http.StatusNotImplemented
		}
		delete(header, "Transfer-Encoding")
		return -1, 0
	}
	if len(lengths) == 0 {
		return 0, 0
	}
	n, ok := singleLength(lengths)
	if !ok {
		return 0, http.StatusBadRequest
	}
	return n, 0
}

// readFailure maps a head read error: an oversized head is refused, a malformed one gets 400 unless the stream ended
// inside it (serveOne drops that refusal), and a connection that failed or closed is closed without an answer.
func readFailure(err error) int {
	var protocol textproto.ProtocolError
	switch {
	case errors.Is(err, errHeadTooLarge):
		return http.StatusRequestHeaderFieldsTooLarge
	case errors.As(err, &protocol):
		return http.StatusBadRequest
	default:
		return 0
	}
}

// fieldsStatus refuses a header or trailer section with too many field lines (431), or else one with a field name that
// is not a token or a field value with a control character (400). The count is checked first, over the whole section,
// so the answer does not depend on map order. net/textproto accepts a name with a space before the colon and keeps it
// as sent, so without the name check such a field would pass every comparison by its real name.
func fieldsStatus(header http.Header) int {
	lines := 0
	for _, values := range header {
		lines += len(values)
	}
	if lines > maxHeaderFields {
		return http.StatusRequestHeaderFieldsTooLarge
	}
	for name, values := range header {
		if !isToken(name) {
			return http.StatusBadRequest
		}
		for _, v := range values {
			if !validFieldValue(v) {
				return http.StatusBadRequest
			}
		}
	}
	return 0
}

func isToken(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if b <= ' ' || b >= 0x7f || strings.IndexByte(`"(),/:;<=>?@[\]{}`, b) >= 0 {
			return false
		}
	}
	return true
}

// validFieldValue rejects control characters other than horizontal tab, as net/http's server does.
func validFieldValue(v string) bool {
	for i := range len(v) {
		if b := v[i]; b < ' ' && b != '\t' || b == 0x7f {
			return false
		}
	}
	return true
}

func headerHasToken(values []string, token string) bool {
	for _, v := range values {
		for part := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

// requestBody reads one request body to its framed end. A chunked body's trailer section is read and discarded, so
// that the connection is positioned at the next head.
type requestBody struct {
	c       *conn
	reader  io.Reader // The chunked decoder; nil for a body with a length.
	chunked bool
	remain  int64
	expect  bool // The client waits for 100 Continue before sending the body.
	atEnd   func()

	// done is set once the body was read to its framed end. It is read without mu while the response head is sent.
	done atomic.Bool

	// deadlineMu orders the handler's read deadline with the end of the body and with the trailer's own limit, without
	// being held across a read: a deadline set once the body has ended is not applied, and the end removes one set
	// before it, so that the handler's deadline does not bound the departure watch or the next request's head. When the
	// connection refuses that removal, the connection carries no next request (conn.uncleared) and the watch does not
	// take the first expiry it sees for a departure (conn.staleDeadline). deadline is
	// the handler's current one and trailerLimit the trailer section's limit while it is read; the connection is given
	// the earlier of the two that is set, recomputed at every change of either.
	deadlineMu   sync.Mutex
	deadline     time.Time
	trailerLimit time.Time

	mu     sync.Mutex
	err    error
	closed bool
}

func (b *requestBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, http.ErrBodyReadAfterClose
	}
	return b.read(p)
}

func (b *requestBody) read(p []byte) (int, error) {
	switch {
	case b.done.Load():
		return 0, io.EOF
	case b.err != nil:
		return 0, b.err
	}
	if b.expect {
		b.expect = false
		if err := b.c.writeContinue(); err != nil {
			b.err = err
			return 0, err
		}
	}
	var n int
	var err error
	if b.chunked {
		n, err = b.reader.Read(p)
		if errors.Is(err, io.EOF) {
			if n > 0 {
				// The payload bytes reach the handler before anything waits for the trailer section, so that a
				// handler that judges them, the relay's size bound among others, does so first. The decoder's end
				// is sticky: the next read finds it again and reads the trailer then.
				err = nil
			} else {
				err = b.readTrailer()
			}
		}
	} else {
		if int64(len(p)) > b.remain {
			p = p[:b.remain]
		}
		n, err = b.c.br.Read(p)
		b.remain -= int64(n)
		switch {
		case b.remain == 0:
			err = io.EOF
		case errors.Is(err, io.EOF):
			err = io.ErrUnexpectedEOF
		}
	}
	if errors.Is(err, io.EOF) {
		b.end()
		if b.atEnd != nil {
			b.atEnd()
		}
		return n, io.EOF
	}
	if err != nil {
		b.err = err
	}
	return n, err
}

// readTrailer reads the trailer section under the same byte budget and time limit as a request head, or under the
// handler's read deadline when that comes first. A section is complete only at its empty line, so it is read to that
// line before any field line is judged: a section the stream cut off, even after a complete malformed line or inside a
// line, is an early end of the body rather than a malformed trailer. Only a complete section with a malformed field
// line is refused.
//
// The budget charges every byte of the section, including the bytes the connection's reader already holds when the
// section starts. If the section's end is among them no further read is needed; otherwise all of them belong to the
// section. Either way the section fits exactly when its raw size is within maxHeadBytes, however the bytes arrived.
func (b *requestBody) readTrailer() error {
	b.c.budget.remain, b.c.budget.ended = max(maxHeadBytes-int64(b.c.br.Buffered()), 0), false
	// The handler's read deadline still bounds the body's last part when it comes before the section's own limit.
	b.deadlineMu.Lock()
	b.trailerLimit = time.Now().Add(headTimeout)
	_ = b.c.rwc.SetReadDeadline(b.effectiveDeadline())
	b.deadlineMu.Unlock()
	defer func() {
		b.c.budget.remain = -1
		b.deadlineMu.Lock()
		b.trailerLimit = time.Time{}
		_ = b.c.rwc.SetReadDeadline(b.effectiveDeadline())
		b.deadlineMu.Unlock()
	}()
	lines := textproto.NewReader(b.c.br)
	var section []byte
	for {
		// A line the stream cut off is returned without an error, and the next read reports the end.
		line, err := lines.ReadLineBytes()
		if err != nil {
			if errors.Is(err, io.EOF) || b.c.budget.ended {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		section = append(append(section, line...), '\r', '\n')
		if len(line) == 0 {
			break
		}
	}
	trailer, err := textproto.NewReader(bufio.NewReader(bytes.NewReader(section))).ReadMIMEHeader()
	if err != nil || fieldsStatus(http.Header(trailer)) != 0 {
		return errMalformedTrailer
	}
	return io.EOF
}

// end removes the handler's read deadline from the connection and records that the body has been read to its framed
// end. When the connection refuses the removal it marks the connection (conn.uncleared and conn.staleDeadline) before
// it records the end, so that a response head sent once the end is recorded says Connection: close, and before the
// departure watch starts.
func (b *requestBody) end() {
	b.deadlineMu.Lock()
	defer b.deadlineMu.Unlock()
	if !b.deadline.IsZero() {
		b.deadline = time.Time{}
		if b.c.rwc.SetReadDeadline(time.Time{}) != nil {
			b.c.uncleared.Store(true)
			b.c.staleDeadline.Store(true)
		}
	}
	b.done.Store(true)
}

// setDeadline applies the handler's read deadline to the connection while the body has not ended; while the trailer
// section is read, its own limit still applies when it is the earlier. Once the body has ended it touches nothing,
// also when the end could not remove the earlier deadline, so a later call neither makes the connection reusable again
// nor moves the deadline under which the departure watch waits.
func (b *requestBody) setDeadline(d time.Time) error {
	b.deadlineMu.Lock()
	defer b.deadlineMu.Unlock()
	if b.done.Load() {
		return nil
	}
	b.deadline = d
	return b.c.rwc.SetReadDeadline(b.effectiveDeadline())
}

// effectiveDeadline is the earlier of the handler's deadline and the trailer's limit that is set, or the zero time;
// the caller holds deadlineMu.
func (b *requestBody) effectiveDeadline() time.Time {
	switch {
	case b.trailerLimit.IsZero():
		return b.deadline
	case b.deadline.IsZero() || b.trailerLimit.Before(b.deadline):
		return b.trailerLimit
	}
	return b.deadline
}

// failed reports whether a body read ended in an error, including an early end.
func (b *requestBody) failed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.err != nil
}

func (b *requestBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

// response writes one HTTP/1.1 response. The head is sent with the first body bytes, a flush or the handler's return,
// so a response without a body carries Content-Length: 0. A body of unknown length is chunked for an HTTP/1.1 client
// and delimited by the connection's end otherwise.
type response struct {
	c      *conn
	req    *http.Request
	body   *requestBody
	header http.Header

	status   int
	head     http.Header // The header as it was when the status was set.
	sent     bool
	chunked  bool
	noBody   bool
	length   int64 // -1 when unknown.
	written  int64
	close    bool
	closing  bool // The head carried Connection: close.
	failed   error
	finished bool
	// drainEnded records that the handler reported an oversized upload read to its framed end (OversizeDrainEnded).
	// Like status, it is set by the handler's goroutine and read after the handler returned.
	drainEnded bool
}

func (w *response) Header() http.Header { return w.header }

// WriteHeader sets the status. An interim 1xx status cannot be relayed on this connection and aborts it.
func (w *response) WriteHeader(code int) {
	if w.status != 0 {
		return
	}
	if code < 200 || code > 999 {
		panic(http.ErrAbortHandler)
	}
	w.status = code
	w.head = w.header.Clone()
}

// sendHead writes the status line and header once; the caller holds c.wmu.
func (w *response) sendHead() {
	if w.sent {
		return
	}
	w.sent = true
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	h := w.head
	w.noBody = w.req.Method == http.MethodHead || w.status == http.StatusNoContent || w.status == http.StatusNotModified
	if w.status == http.StatusNoContent {
		// A 204 response carries no Content-Length (RFC 9110, section 8.6).
		h.Del("Content-Length")
	} else if n, ok := singleLength(h["Content-Length"]); ok {
		w.length = n
		h["Content-Length"] = []string{strconv.FormatInt(n, 10)}
	} else {
		h.Del("Content-Length")
	}
	h.Del("Transfer-Encoding")
	switch {
	case w.noBody, w.length >= 0:
	case w.finished:
		w.length = 0
		h.Set("Content-Length", "0")
	case w.req.ProtoAtLeast(1, 1):
		w.chunked = true
		h.Set("Transfer-Encoding", "chunked")
	default:
		w.close = true
	}
	// A connection that refused to remove the handler's read deadline at the body's end is marked before the end is
	// recorded, so a head that sees the end also sees the mark.
	if w.close || w.req.Close || !w.body.done.Load() || w.c.uncleared.Load() || headerHasToken(h["Connection"], "close") || w.c.srv.isStopping() {
		// The rest of an unread body is not read away: the connection ends after this response.
		w.close, w.closing = true, true
		h.Set("Connection", "close")
	}
	if _, ok := h["Date"]; !ok {
		h.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	}
	w.c.answered = true
	text := http.StatusText(w.status)
	if text == "" {
		text = "status code " + strconv.Itoa(w.status)
	}
	if _, err := fmt.Fprintf(w.c.bw, "HTTP/1.1 %03d %s\r\n", w.status, text); err != nil {
		w.fail(err)
		return
	}
	if err := h.Write(w.c.bw); err != nil {
		w.fail(err)
		return
	}
	if _, err := w.c.bw.WriteString("\r\n"); err != nil {
		w.fail(err)
	}
}

// singleLength returns the one Content-Length the values agree on, or false when there is none or they disagree.
func singleLength(values []string) (int64, bool) {
	if len(values) == 0 {
		return 0, false
	}
	first := strings.TrimSpace(values[0])
	for _, v := range values[1:] {
		if strings.TrimSpace(v) != first {
			return 0, false
		}
	}
	if first == "" || strings.Trim(first, "0123456789") != "" {
		return 0, false
	}
	n, err := strconv.ParseInt(first, 10, 64)
	return n, err == nil
}

func (w *response) fail(err error) {
	if w.failed == nil {
		w.failed = err
	}
	w.close = true
}

func (w *response) Write(p []byte) (int, error) {
	w.c.wmu.Lock()
	defer w.c.wmu.Unlock()
	if len(p) == 0 {
		return 0, w.failed
	}
	w.sendHead()
	switch {
	case w.failed != nil:
		return 0, w.failed
	case w.noBody:
		return 0, http.ErrBodyNotAllowed
	case w.length >= 0 && w.written+int64(len(p)) > w.length:
		w.close = true
		return 0, http.ErrContentLength
	}
	if w.chunked {
		var chunkHead [20]byte
		h := strconv.AppendInt(chunkHead[:0], int64(len(p)), 16)
		h = append(h, '\r', '\n')
		if _, err := w.c.bw.Write(h); err != nil {
			w.fail(err)
			return 0, err
		}
	}
	n, err := w.c.bw.Write(p)
	w.written += int64(n)
	if err == nil && w.chunked {
		_, err = w.c.bw.WriteString("\r\n")
	}
	if err != nil {
		w.fail(err)
	}
	return n, err
}

// SetReadDeadline bounds the reads of the request body that are still to come, as http.ResponseController's
// SetReadDeadline does; the zero time removes the bound. A body read that reaches the deadline fails with a timeout,
// and a later read fails with the same error. Once the body has been read to its end the call has no effect.
func (w *response) SetReadDeadline(d time.Time) error { return w.body.setDeadline(d) }

// FlushBy runs op, the handler's own writing of the response head and its flush through the outermost writer that
// wraps this response, with every socket write of the connection bounded by deadline while op runs: the deadline is
// installed on the socket before op and removed after it, both under c.wmu, which is not held while op runs. Only the
// response writes to the socket during a request, and an interim 100 Continue keeps the earlier deadline and restores
// it, so no write that op causes escapes the bound and the bound outlives no write of op. A bounded flush already in
// progress, a nested one included, is refused before op runs, as is a response that has failed. It returns op's error,
// or else the response's first recorded failure: a write the deadline ends, and a deadline that could not be installed
// or removed, fail the response, so that its connection is not reused.
func (w *response) FlushBy(deadline time.Time, op func() error) (err error) {
	c := w.c
	c.wmu.Lock()
	switch {
	case w.failed != nil:
		c.wmu.Unlock()
		return w.failed
	case c.bounded:
		c.wmu.Unlock()
		return errBoundActive
	}
	if err := c.rwc.SetWriteDeadline(deadline); err != nil {
		w.fail(err)
		c.wmu.Unlock()
		return err
	}
	c.bounded, c.bound = true, deadline
	c.wmu.Unlock()
	defer func() {
		c.wmu.Lock()
		defer c.wmu.Unlock()
		c.bounded, c.bound = false, time.Time{}
		if cerr := c.rwc.SetWriteDeadline(time.Time{}); cerr != nil {
			w.fail(cerr)
		}
		if err == nil {
			err = w.failed
		}
	}()
	return op()
}

// OversizeDrainEnded records that the handler refused an oversized upload and then read it to its framed end within
// its grace: the connection, which the refusal closes, is closed without a linger once the response is complete.
func (w *response) OversizeDrainEnded() { w.drainEnded = true }

// FlushError sends the response head and the buffered body bytes to the client, and returns the write failure the
// response has recorded, this flush's or an earlier one's, so that http.ResponseController's Flush reports it.
func (w *response) FlushError() error {
	w.c.wmu.Lock()
	defer w.c.wmu.Unlock()
	return w.flushLocked()
}

// Flush is FlushError for callers that assert http.Flusher.
func (w *response) Flush() { _ = w.FlushError() }

// flushLocked sends the head and the buffered bytes and returns the recorded write failure, the first one; the caller
// holds c.wmu.
func (w *response) flushLocked() error {
	w.sendHead()
	if w.failed == nil {
		if err := w.c.bw.Flush(); err != nil {
			w.fail(err)
		}
	}
	return w.failed
}

// bindWrites arms one absolute write deadline on the response's connection and reports whether it holds, failing the response when it cannot be armed.
func (w *response) bindWrites(deadline time.Time) bool {
	w.c.wmu.Lock()
	defer w.c.wmu.Unlock()
	if w.failed != nil {
		return false
	}
	if err := w.c.rwc.SetWriteDeadline(deadline); err != nil {
		w.fail(err)
		return false
	}
	return true
}

// releaseWrites clears the connection's write deadline after a bounded answer, failing the response when it cannot be cleared.
func (w *response) releaseWrites() {
	w.c.wmu.Lock()
	defer w.c.wmu.Unlock()
	if w.failed != nil {
		// The connection ends after a failed answer; its deadline no longer matters.
		return
	}
	if err := w.c.rwc.SetWriteDeadline(time.Time{}); err != nil {
		w.fail(err)
	}
}

// finish completes a response whose handler returned normally. A response that already failed writes nothing more:
// its connection is closed.
func (w *response) finish() {
	w.c.wmu.Lock()
	defer w.c.wmu.Unlock()
	w.finished = true
	if w.failed != nil {
		return
	}
	w.sendHead()
	if w.failed != nil {
		return
	}
	if !w.noBody && w.length >= 0 && w.written < w.length {
		// The client must see the connection end rather than wait for bytes that never come.
		w.close = true
	}
	if w.chunked {
		if _, err := w.c.bw.WriteString("0\r\n\r\n"); err != nil {
			w.fail(err)
			return
		}
	}
	if err := w.c.bw.Flush(); err != nil {
		w.fail(err)
	}
}
