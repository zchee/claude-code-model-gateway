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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// The tests in this file decide what the public listener does on a real loopback socket: which bytes a client
// receives, in which order, and whether the connection then ends with an end of file. No verdict here depends on how
// much wall time is left on a timer.

// srv2TLeaseAuthority is the Host value of every test lease, distinct from any address, so that the worker leg shows
// it was written from the lease.
const srv2TLeaseAuthority = "worker.srv2.test:7"

// srv2TUnreadable is the relay's fixed answer to an upload it could not read.
const srv2TUnreadable = `{"type":"error","error":{"type":"invalid_request_error","message":"model-gateway could not read the request body"}}`

// srv2TWorker is a loopback worker. Each relayed request is read from the connection's bytes and recorded, then
// handled by the test's function, which owns the connection until it returns. A relayed request the worker cannot read
// fails the test at cleanup.
type srv2TWorker struct {
	addr     string
	handle   func(conn net.Conn, br *bufio.Reader, leg srv2TLeg)
	accepted chan struct{}
	handlers sync.WaitGroup

	mu    sync.Mutex
	legs  []srv2TLeg
	errs  []error
	conns []net.Conn
}

// srv2TEcho answers a leg with its request line as the body and Connection: close, as the relay asks.
func srv2TEcho(conn net.Conn, _ *bufio.Reader, leg srv2TLeg) {
	_, _ = fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n%s", len(leg.RequestLine), leg.RequestLine)
}

func srv2TStartWorker(t *testing.T, env gatewaytest.Environment, handle func(conn net.Conn, br *bufio.Reader, leg srv2TLeg)) *srv2TWorker {
	t.Helper()
	var cfg net.ListenConfig
	ln, err := env.Listen(t.Context(), "tcp4", "127.0.0.1:0", cfg.Listen)
	if err != nil {
		t.Fatal(err)
	}
	w := &srv2TWorker{addr: ln.Addr().String(), handle: handle, accepted: make(chan struct{})}
	go func() {
		defer close(w.accepted)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			w.mu.Lock()
			w.conns = append(w.conns, conn)
			w.mu.Unlock()
			w.handlers.Go(func() {
				defer func() { _ = conn.Close() }()
				br := bufio.NewReader(conn)
				leg, began, err := srv2TReadLeg(br)
				if err != nil {
					w.mu.Lock()
					w.errs = append(w.errs, err)
					w.mu.Unlock()
				}
				if !began || err != nil {
					return
				}
				w.mu.Lock()
				w.legs = append(w.legs, leg)
				w.mu.Unlock()
				w.handle(conn, br, leg)
			})
		}
	}()
	t.Cleanup(func() {
		// The accept loop ends before the registered connections are closed, so that none is registered after the sweep.
		_ = ln.Close()
		if !srv2TJoin(w.accepted, srv2TGuard) {
			t.Errorf("the test worker's accept loop did not end within %v", srv2TGuard)
			return
		}
		w.mu.Lock()
		for _, c := range w.conns {
			_ = c.Close()
		}
		w.mu.Unlock()
		handled := make(chan struct{})
		go func() {
			w.handlers.Wait()
			close(handled)
		}()
		if !srv2TJoin(handled, srv2TGuard) {
			t.Errorf("the test worker's handlers did not end within %v of their connections' close", srv2TGuard)
			return
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, err := range w.errs {
			t.Errorf("the test worker could not read a relayed request: %v", err)
		}
	})
	return w
}

// recorded returns the legs the worker read, in order.
func (w *srv2TWorker) recorded() []srv2TLeg {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.legs)
}

// srv2TWire is the production gateway served on a loopback listener in front of a test worker.
type srv2TWire struct {
	own     string
	ln      *srv2TListener
	serving *srv2TServing
	source  *srv2TSource
	hooks   *srv2THooks
	worker  *srv2TWorker
}

// srv2TStartWire serves the gateway; handle answers the worker legs, and nil leaves no worker reachable.
func srv2TStartWire(t *testing.T, hooks *srv2THooks, handle func(conn net.Conn, br *bufio.Reader, leg srv2TLeg)) *srv2TWire {
	t.Helper()
	env := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
	wire := &srv2TWire{hooks: hooks}
	var dial func(context.Context) (net.Conn, error)
	if handle != nil {
		wire.worker = srv2TStartWorker(t, env, handle)
		dial = func(ctx context.Context) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp4", wire.worker.addr)
		}
	}
	wire.source = srv2TNewSource(srv2TLeaseAuthority, dial)
	var cfg net.ListenConfig
	ln, err := env.Listen(t.Context(), "tcp4", "127.0.0.1:0", cfg.Listen)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	wire.own = ln.Addr().String()
	wire.ln = srv2TNewListener(ln, false)
	wire.serving = srv2TServe(t, wire.ln, srv2TGateway(t, ln.Addr().(*net.TCPAddr).Port, wire.source, hooks))
	return wire
}

// dial opens one client connection and returns it with the listener's end of it.
func (w *srv2TWire) dial(t *testing.T) (*net.TCPConn, *srv2TConn) {
	t.Helper()
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "tcp4", w.own)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(srv2TGuard)); err != nil {
		t.Fatal(err)
	}
	return conn.(*net.TCPConn), w.ln.next(t, srv2TGuard)
}

// srv2TEnd names how a client's read of a connection ended.
type srv2TEnd string

const (
	srv2TEOF   srv2TEnd = "end of file"
	srv2TReset srv2TEnd = "reset"
)

// srv2TReadToEnd reads the connection until it ends and returns the bytes with the way it ended; the guard's expiry
// fails the test.
func srv2TReadToEnd(t *testing.T, r io.Reader) ([]byte, srv2TEnd) {
	t.Helper()
	var buf bytes.Buffer
	_, err := buf.ReadFrom(r)
	var ne net.Error
	switch {
	case err == nil:
		return buf.Bytes(), srv2TEOF
	case errors.Is(err, syscall.ECONNRESET):
		return buf.Bytes(), srv2TReset
	case errors.As(err, &ne) && ne.Timeout():
		t.Fatalf("the connection neither ended nor answered within %v (%d bytes: %q)", srv2TGuard, buf.Len(), buf.Bytes())
	default:
		t.Fatalf("reading the connection: %v (%d bytes)", err, buf.Len())
	}
	return nil, ""
}

// srv2TWriteAll writes s to the connection.
func srv2TWriteAll(t *testing.T, conn net.Conn, s string) {
	t.Helper()
	if _, err := io.WriteString(conn, s); err != nil {
		t.Fatalf("writing the request bytes: %v", err)
	}
}

// srv2THeadBudget is the listener's bound on the bytes of one request head: net/http's default header limit plus its
// read slack.
const srv2THeadBudget = http.DefaultMaxHeaderBytes + 4096

// srv2TOversizeHead returns a request head that announces Expect: 100-continue and is larger than the listener's head
// budget while it has far fewer than the 2,000 field lines the listener allows, so that only the byte bound refuses it.
func srv2TOversizeHead() string {
	var b strings.Builder
	b.WriteString("POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nContent-Length: 2\r\n")
	filler := strings.Repeat("f", 1000)
	for i := 0; b.Len() < srv2THeadBudget+4096; i++ {
		fmt.Fprintf(&b, "X-Fill-%05d: %s\r\n", i, filler)
	}
	b.WriteString("\r\n")
	return b.String()
}

// srv2TChunkedOversize writes a chunked body of 64 MiB plus 11 bytes, one more than the relay buffers, and its end.
func srv2TChunkedOversize(w io.Writer) error {
	chunk := bytes.Repeat([]byte("u"), 1<<20)
	for range 64 {
		if _, err := fmt.Fprintf(w, "%x\r\n%s\r\n", len(chunk), chunk); err != nil {
			return err
		}
	}
	_, err := io.WriteString(w, "b\r\nuuuuuuuuuuu\r\n0\r\n\r\n")
	return err
}

// srv2TContinueOrder describes where a 100 Continue fell on the accepted socket relative to the handler's first read
// of the request body. The status line is found in everything written to the connection, however the writes split
// it, at the first byte written, and is placed by the write that carried that byte.
func srv2TContinueOrder(events []srv2TEvent, written []byte) string {
	// The only 100 Continue these rows permit is the first response, so its status line starts at the first byte written.
	pos := -1
	if bytes.HasPrefix(written, []byte("HTTP/1.1 100 ")) {
		pos = 0
	}
	read := slices.IndexFunc(events, func(e srv2TEvent) bool { return e.kind == srv2TBodyRead })
	cont := slices.IndexFunc(events, func(e srv2TEvent) bool {
		return e.kind == srv2TWrote && e.offset <= pos && pos < e.offset+e.n
	})
	switch {
	case pos < 0:
		return "no 100 Continue"
	case read >= 0 && read < cont:
		return "100 Continue after the handler's first body read"
	default:
		return "100 Continue before any body read of the handler"
	}
}

// TestExpectContinueBeforeRefusal checks when a client that sent Expect: 100-continue is invited to send its body. A
// request refused from its head alone gets its refusal without a 100: a foreign Host, a /drain or a /restart without
// the control token, a parser refusal (an expectation on HTTP/1.0, malformed framing, a head over the byte budget), and
// a control stop whose declared length exceeds its bound. A request whose head declares zero length is complete and
// gets no 100. An admitted positive or chunked body, a chunked body with no payload, an admitted control stop, an
// authenticated restart on a gateway with a Restart callback, and an ordinary upload whose size is found to exceed the
// relay's bound only while it is read, all get the 100 on the handler's first read of the body, before any body byte
// is sent: the accepted socket shows the handler's first read
// before the write of the 100. The last is then refused with 413. The client reads every response head itself,
// interim ones included, and sends the body only after it has seen the 100.
func TestExpectContinueBeforeRefusal(t *testing.T) {
	oversizeHead := srv2TOversizeHead()
	if fields := strings.Count(oversizeHead, "\r\n") - 2; len(oversizeHead) <= srv2THeadBudget || fields >= 2000 {
		t.Fatalf("the oversized head has %d bytes and %d field lines; it must exceed %d bytes with fewer than 2000 field lines", len(oversizeHead), fields, srv2THeadBudget)
	}
	tests := map[string]struct {
		head string
		// body is sent only after a 100 Continue; oversize sends the chunked oversize body instead.
		body     string
		oversize bool
		// wantStatuses are the response heads in order, interim ones included.
		wantStatuses []int
		wantStops    int32
		wantAcquires int32
		// restart gives the gateway a Restart callback that records each entity it is handed and accepts it;
		// wantRestarts are those entities in order.
		restart      bool
		wantRestarts []string
	}{
		"error: a foreign Host is refused without 100": {
			head:         "POST /v1/messages HTTP/1.1\r\nHost: example.test\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{403},
		},
		"error: a drain without the control token is refused without 100": {
			head:         "POST /drain HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{403},
		},
		"error: a restart without the control token is refused without 100": {
			head:         "POST /restart HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{403},
		},
		"error: an expectation on an HTTP/1.0 request is refused by the parser without 100": {
			head:         "POST /v1/messages HTTP/1.0\r\nHost: {own}\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{417},
		},
		"error: malformed framing is refused by the parser without 100": {
			head:         "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nContent-Length: two\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{400},
		},
		"error: a head over the byte budget is refused without 100": {
			head:         oversizeHead,
			body:         "{}",
			wantStatuses: []int{431},
		},
		"error: a control stop declaring more than its bound is refused without 100": {
			head:         "POST /internal/stop HTTP/1.1\r\nHost: {own}\r\nContent-Type: application/json\r\nX-Model-Gateway-Control-Token: {token}\r\nExpect: 100-continue\r\nContent-Length: 4097\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{413},
		},
		"success: a declared zero-length upload is relayed without 100": {
			head:         "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nContent-Length: 0\r\n\r\n",
			wantStatuses: []int{200},
			wantAcquires: 1,
		},
		"success: an admitted upload with a length gets 100 on the first body read": {
			head:         "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{100, 200},
			wantAcquires: 1,
		},
		"success: an admitted chunked upload gets 100 on the first body read": {
			head:         "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nTransfer-Encoding: chunked\r\n\r\n",
			body:         "2\r\n{}\r\n0\r\n\r\n",
			wantStatuses: []int{100, 200},
			wantAcquires: 1,
		},
		"success: an admitted chunked upload without payload gets 100 on the first body read": {
			head:         "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nTransfer-Encoding: chunked\r\n\r\n",
			body:         "0\r\n\r\n",
			wantStatuses: []int{100, 200},
			wantAcquires: 1,
		},
		"success: an admitted control stop gets 100 on the first read of its entity": {
			head:         "POST /internal/stop HTTP/1.1\r\nHost: {own}\r\nContent-Type: application/json\r\nX-Model-Gateway-Control-Token: {token}\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{100, 202},
			wantStops:    1,
		},
		"success: an authenticated restart gets 100 on the first read of its entity and is handed it once": {
			head:         "POST /restart HTTP/1.1\r\nHost: {own}\r\nContent-Type: application/json\r\nX-Model-Gateway-Control-Token: {token}\r\nExpect: 100-continue\r\nContent-Length: 49\r\n\r\n",
			body:         `{"script":"/opt/model-gateway/bin/model-gateway"}`,
			wantStatuses: []int{100, 202},
			restart:      true,
			wantRestarts: []string{`{"script":"/opt/model-gateway/bin/model-gateway"}`},
		},
		"error: an ordinary upload found oversize while it is read gets 100 and then 413": {
			head:         "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nTransfer-Encoding: chunked\r\n\r\n",
			oversize:     true,
			wantStatuses: []int{100, 413},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srv2TRow(t, func(t *testing.T) {
				hooks := &srv2THooks{}
				var restartsMu sync.Mutex
				var restarts []string
				if tt.restart {
					hooks.restart = func(_ context.Context, body []byte) error {
						restartsMu.Lock()
						defer restartsMu.Unlock()
						restarts = append(restarts, string(body))
						return nil
					}
				}
				wire := srv2TStartWire(t, hooks, srv2TEcho)
				client, subject := wire.dial(t)
				head := srv2TExpand(tt.head, wire.own)
				// A head larger than the socket buffers is written while the answer is read.
				wrote := make(chan error, 1)
				go func() { _, err := io.WriteString(client, head); wrote <- err }()
				br := bufio.NewReader(client)
				var statuses []int
				var bodyWritten chan error
				for {
					resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
					if err != nil {
						t.Fatalf("reading a response head after %v: %v", statuses, err)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					statuses = append(statuses, resp.StatusCode)
					if resp.StatusCode != http.StatusContinue {
						break
					}
					if bodyWritten != nil {
						t.Fatalf("a second 100 Continue after %v", statuses)
					}
					bodyWritten = make(chan error, 1)
					go func() {
						if tt.oversize {
							bodyWritten <- srv2TChunkedOversize(client)
							return
						}
						_, err := io.WriteString(client, tt.body)
						bodyWritten <- err
					}()
				}
				_ = client.Close()
				<-wrote
				if bodyWritten != nil {
					<-bodyWritten
				}
				if err := wire.serving.stop(); err != nil {
					t.Errorf("Serve: %v", err)
				}
				wantOrder := "no 100 Continue"
				if slices.Contains(tt.wantStatuses, http.StatusContinue) {
					wantOrder = "100 Continue after the handler's first body read"
				}
				restartsMu.Lock()
				handed := slices.Clone(restarts)
				restartsMu.Unlock()
				got := []any{statuses, srv2TContinueOrder(subject.record(), subject.written()), hooks.stops.Load(), wire.source.acquires.Load(), handed}
				want := []any{tt.wantStatuses, wantOrder, tt.wantStops, tt.wantAcquires, tt.wantRestarts}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("response heads in order, the 100 Continue on the accepted socket, stop calls, lease requests, restart entities (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestBodyFramingRefusal checks a request body the listener cannot frame. Invalid chunk framing, chunk data without
// its line end and a malformed trailer field are read errors that the relay answers with its JSON 400, which says
// Connection: close and X-Should-Retry: false; the connection then ends with an end of file. A head or a body that the
// client's end of file cuts off gets no answer at all: the connection ends without a single response byte. No worker
// is asked for a lease in any case.
func TestBodyFramingRefusal(t *testing.T) {
	tests := map[string]struct {
		request string
		// halfClose ends the client's write side after the request bytes.
		halfClose bool
		// wantAnswers are the answers the client receives before the end of file.
		wantAnswers []srv2TAnswer
	}{
		"error: an invalid chunk size line gets the relay's JSON 400": {
			request: "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n{}\r\n0\r\n\r\n",
			wantAnswers: []srv2TAnswer{{
				Status: 400, Close: true, Complete: true, Body: srv2TUnreadable,
				Fields: map[string]string{"X-Should-Retry": "false", "Content-Type": "application/json"},
			}},
		},
		"error: chunk data without its line end gets the relay's JSON 400": {
			request: "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}zz\r\n0\r\n\r\n",
			wantAnswers: []srv2TAnswer{{
				Status: 400, Close: true, Complete: true, Body: srv2TUnreadable,
				Fields: map[string]string{"X-Should-Retry": "false", "Content-Type": "application/json"},
			}},
		},
		"error: a malformed trailer field gets the relay's JSON 400": {
			request: "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\nBad Trailer\r\n\r\n",
			wantAnswers: []srv2TAnswer{{
				Status: 400, Close: true, Complete: true, Body: srv2TUnreadable,
				Fields: map[string]string{"X-Should-Retry": "false", "Content-Type": "application/json"},
			}},
		},
		"error: a body with a length cut off by the client's end gets no answer": {
			request:   "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: 5\r\n\r\n{}",
			halfClose: true,
		},
		"error: a chunked body cut off by the client's end gets no answer": {
			request:   "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nab",
			halfClose: true,
		},
		"error: a head cut off by the client's end gets no answer": {
			request:   "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Le",
			halfClose: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srv2TRow(t, func(t *testing.T) {
				wire := srv2TStartWire(t, &srv2THooks{}, srv2TEcho)
				client, _ := wire.dial(t)
				srv2TWriteAll(t, client, srv2TExpand(tt.request, wire.own))
				if tt.halfClose {
					if err := client.CloseWrite(); err != nil {
						t.Fatal(err)
					}
				}
				data, end := srv2TReadToEnd(t, client)
				answers, rest := srv2TParse(data, http.MethodPost, "X-Should-Retry", "Content-Type")
				got := []any{answers, rest, end, wire.source.acquires.Load()}
				want := []any{tt.wantAnswers, 0, srv2TEOF, int32(0)}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("answers, bytes after them, end of the connection, lease requests (-want +got):\n%s", diff)
				}
				if len(tt.wantAnswers) == 0 && len(data) != 0 {
					t.Errorf("the client received %d bytes: %q", len(data), data)
				}
			})
		})
	}
}

// TestPipelinedBytesAfterDeliveryKeepWorkerLegOpen checks the control that keeps a departure from being inferred from
// the client's bytes: once a request was delivered, a pipelined next request that arrives before the answer's head, or
// while the answer streams, is buffered and only looked at. As soon as the listener has read one byte of it, the worker,
// which holds its answer until then, completes the answer; the listener has cancelled nothing, so the worker leg is
// still open and the client receives the whole answer. The relayed answer says Connection: close, the connection then
// ends with an end of file, and the pipelined request is never relayed. A client reset before the head or during the
// stream, which does close the leg, and a half-close after the handover, which does not, are decided by
// TestProvenDepartureStopsDelivery, TestHalfCloseAfterCompleteRequest and TestHalfCloseAtTheDeliveryBoundary. The
// verdict for a correct listener does not depend on scheduling. A listener that wrongly takes the pipelined byte for a
// departure is caught only when it acts on that byte before the released worker completes its answer: the byte count
// the row waits for is published before the listener's read returns, so the order is not fixed and that detection is
// not guaranteed.
func TestPipelinedBytesAfterDeliveryKeepWorkerLegOpen(t *testing.T) {
	const (
		request   = "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: 2\r\n\r\n{}"
		pipelined = "GET /next HTTP/1.1\r\nHost: {own}\r\n\r\n"
	)
	tests := map[string]struct {
		// streaming makes the worker send its head and a first chunk of six bytes before it holds the rest.
		streaming bool
		wantBody  string
	}{
		"success: pipelined bytes before the answer's head leave the worker leg open": {
			wantBody: "held answer",
		},
		"success: pipelined bytes while the answer streams leave the worker leg open": {
			streaming: true,
			wantBody:  "first;second",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srv2TRow(t, func(t *testing.T) {
				arrived := make(chan struct{}, 1)
				release := make(chan struct{})
				var legEndedFirst atomic.Bool
				var releaseOnce sync.Once
				releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
				// The worker's hold is released on every way out of the row, before any cleanup joins the worker.
				defer releaseHold()
				wire := srv2TStartWire(t, &srv2THooks{}, func(conn net.Conn, br *bufio.Reader, _ srv2TLeg) {
					legEnded := make(chan struct{})
					go func() {
						defer close(legEnded)
						_, _ = br.Peek(1)
					}()
					defer func() {
						_ = conn.Close()
						<-legEnded
					}()
					if tt.streaming {
						if _, err := io.WriteString(conn, "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n6\r\nfirst;\r\n"); err != nil {
							return
						}
					}
					arrived <- struct{}{}
					<-release
					select {
					case <-legEnded:
						legEndedFirst.Store(true)
						return
					default:
					}
					if tt.streaming {
						_, _ = io.WriteString(conn, "6\r\nsecond\r\n0\r\n\r\n")
						return
					}
					_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/plain\r\nContent-Length: 11\r\n\r\nheld answer")
				})
				client, subject := wire.dial(t)
				// Every byte the client receives is kept, so that the whole exchange is judged from the wire at the end.
				var raw bytes.Buffer
				br := bufio.NewReader(io.TeeReader(client, &raw))
				first := srv2TExpand(request, wire.own)
				srv2TWriteAll(t, client, first)
				if _, ok := srv2TReceive(arrived, srv2TGuard); !ok {
					t.Fatal("the request never reached the worker")
				}
				var resp *http.Response
				if tt.streaming {
					var err error
					if resp, err = http.ReadResponse(br, &http.Request{Method: http.MethodPost}); err != nil {
						t.Fatalf("reading the streamed answer's head: %v", err)
					}
					decoded := make([]byte, len("first;"))
					if _, err := io.ReadFull(resp.Body, decoded); err != nil {
						t.Fatalf("reading the streamed answer's first six body bytes: %v", err)
					}
					if string(decoded) != "first;" {
						t.Fatalf("the streamed answer began with %q, want %q", decoded, "first;")
					}
				}
				srv2TWriteAll(t, client, srv2TExpand(pipelined, wire.own))
				// One byte of the pipelined request is all the listener needs to have read.
				subject.awaitRead(t, len(first)+1, srv2TGuard)
				releaseHold()
				if resp != nil {
					if _, err := io.Copy(io.Discard, resp.Body); err != nil {
						t.Errorf("reading the streamed answer to its framed end: %v", err)
					}
					_ = resp.Body.Close()
				}
				_, end := srv2TReadToEnd(t, br)
				answers, after := srv2TParse(raw.Bytes(), http.MethodPost)
				want := []any{[]srv2TAnswer{{Status: 200, Close: true, Body: tt.wantBody, Complete: true}}, 0, srv2TEOF, false, int32(1), 1}
				got := []any{answers, after, end, legEndedFirst.Load(), wire.source.acquires.Load(), len(wire.worker.recorded())}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("answers, bytes after them, end, worker leg closed before the answer, lease requests, legs (-want +got):\n%s", diff)
				}
			})
		})
	}
}
