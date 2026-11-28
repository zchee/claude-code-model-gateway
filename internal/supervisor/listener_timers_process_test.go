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
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// The tests in this file decide rules whose verdict is a duration, or that a test could only win against the
// listener's own timer: the head bound, the keep-alive bound and the shutdown grace. They run the public listener in
// virtual time, on in-memory connections, so that each bound is observed exactly where the listener's own timer ends
// it, however loaded the machine is.

// srv2TIdentity is a complete identity request; {own} is the listener's authority.
const srv2TIdentity = "GET /internal/identity HTTP/1.1\r\nHost: {own}\r\nX-Model-Gateway-Identity-Nonce: {nonce}\r\n\r\n"

// srv2TWrite writes s on an in-memory connection; it returns once the listener has read every byte.
func srv2TWrite(t *testing.T, conn net.Conn, s string) {
	t.Helper()
	if _, err := io.WriteString(conn, s); err != nil {
		t.Fatalf("writing %q: %v", s, err)
	}
}

// srv2TAwaitAnswers waits until the peer has read n complete answers.
func srv2TAwaitAnswers(t *testing.T, peer *srv2TPeer, n int) {
	t.Helper()
	peer.await(t, fmt.Sprintf("%d complete answers", n), time.Hour, func(data []byte, _ bool) bool {
		answers, _ := srv2TParse(data, "GET")
		return len(answers) >= n && answers[n-1].Complete
	})
}

// TestConnectionTimers checks the public listener's two connection timers while it serves. A first request head that
// is not complete within 120 s of its first byte is dropped without an answer and the connection closed; a head
// completed just inside that bound is answered. A kept connection that stays idle closes 75 s after its last answer;
// one reused just inside that bound is answered. A head that starts on a kept connection is bounded from its own first
// byte by the head bound, not by the keep-alive bound. Each bound is observed as the instant the listener closes the
// accepted connection, measured from the row's origin: the first byte of a fresh connection's head, or the end of a
// kept connection's last answer.
func TestConnectionTimers(t *testing.T) {
	const port = 41101
	tests := map[string]struct {
		// kept completes one identity exchange first; the origin is then the end of its answer.
		kept bool
		// partialAt is when, after the origin, the client sends partial; an empty partial sends nothing.
		partialAt time.Duration
		partial   string
		// restAt, when not zero, is when after the origin the client sends rest, which completes the head.
		restAt time.Duration
		rest   string
		// wantStatuses are the answers the client receives; wantClosedAt is when, after the origin, the listener
		// closes the connection.
		wantStatuses []int
		wantClosedAt time.Duration
	}{
		"error: an incomplete first head is dropped at the head bound without an answer": {
			partial:      "GET /internal/identity HTTP/1.1\r\nHost: {own}\r\n",
			wantClosedAt: 120 * time.Second,
		},
		"success: a first head completed just inside the head bound is answered": {
			partial:      "GET /internal/identity HTTP/1.1\r\nHost: {own}\r\n",
			restAt:       120*time.Second - time.Nanosecond,
			rest:         "X-Model-Gateway-Identity-Nonce: {nonce}\r\n\r\n",
			wantStatuses: []int{200},
			// The answered connection is then kept, and idle, for the keep-alive bound.
			wantClosedAt: 195*time.Second - time.Nanosecond,
		},
		"error: an idle kept connection closes at the keep-alive bound": {
			kept:         true,
			wantStatuses: []int{200},
			wantClosedAt: 75 * time.Second,
		},
		"success: a kept connection reused just inside the keep-alive bound is answered": {
			kept:         true,
			partialAt:    75*time.Second - time.Nanosecond,
			partial:      srv2TIdentity,
			wantStatuses: []int{200, 200},
			wantClosedAt: 150*time.Second - time.Nanosecond,
		},
		"error: a head started on a kept connection is bounded from its first byte by the head bound": {
			kept:         true,
			partialAt:    10 * time.Second,
			partial:      "GET /internal/identity HTTP/1.1\r\n",
			wantStatuses: []int{200},
			wantClosedAt: 130 * time.Second,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv2TRow(t, func(t *testing.T) {
					mem := srv2TNewMemListener(port)
					ln := srv2TNewListener(mem, true)
					own := mem.Addr().String()
					hooks := &srv2THooks{}
					serving := srv2TServe(t, ln, srv2TGateway(t, port, srv2TNewSource("worker.srv2.test:1", nil), hooks))
					client := mem.dial(t)
					peer := srv2TNewPeer(client, 0)
					defer peer.close()
					server := ln.next(t, time.Second)

					origin := time.Now()
					if tt.kept {
						srv2TWrite(t, client, srv2TExpand(srv2TIdentity, own))
						srv2TAwaitAnswers(t, peer, 1)
						synctest.Wait()
						origin = time.Now()
					}
					if tt.partial != "" {
						time.Sleep(tt.partialAt)
						srv2TWrite(t, client, srv2TExpand(tt.partial, own))
						if tt.restAt != 0 {
							time.Sleep(tt.restAt - tt.partialAt)
							srv2TWrite(t, client, srv2TExpand(tt.rest, own))
						}
					}
					server.awaitClosed(t, time.Hour)
					closedAt, _ := server.closeTime()
					peer.await(t, "the end of the client's stream", time.Hour, func(_ []byte, ended bool) bool { return ended })
					data, _, _ := peer.received()
					answers, rest := srv2TParse(data, "GET")
					got := []any{srv2TStatuses(answers), rest, closedAt.Sub(origin)}
					want := []any{srv2TNonNil(tt.wantStatuses), 0, tt.wantClosedAt}
					if diff := gocmp.Diff(want, got); diff != "" {
						t.Errorf("answers, unparsed bytes after them, close of the accepted connection after the origin (-want +got):\n%s", diff)
					}
					if err := serving.stop(); err != nil {
						t.Errorf("Serve returned %v", err)
					}
				})
			})
		})
	}
}

// srv2TNonNil returns s, or an empty slice for nil, so that a comparison of statuses does not depend on nilness.
func srv2TNonNil(s []int) []int {
	if s == nil {
		return []int{}
	}
	return s
}

// srv2TStreamWorker answers one relayed request with the head of a body of size bytes and then sends the body until
// the relay closes the leg.
func srv2TStreamWorker(conn net.Conn, size int) {
	defer func() { _ = conn.Close() }()
	if _, began, err := srv2TReadLeg(bufio.NewReader(conn)); !began || err != nil {
		return
	}
	if _, err := fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n", size); err != nil {
		return
	}
	chunk := []byte(strings.Repeat("s", 4096))
	for sent := 0; sent < size; sent += len(chunk) {
		if _, err := conn.Write(chunk[:min(len(chunk), size-sent)]); err != nil {
			return
		}
	}
}

// TestStopDuringUpload checks what the public listener does with each kind of connection when it stops. A connection
// that never sent a byte and a kept connection idle after its answer close at the stop itself. From the first byte of
// a head a connection is active and is held, independently of the others, until the shutdown grace of 5 s ends; then
// it is closed: a partial head and a partial body get no answer, and a committed response whose client stopped reading
// keeps the part the client already read and never completes. An upload that is completed after the stop began, while
// no worker can be reached, is answered with the relay's retryable 503 (no X-Should-Retry, Connection: close) within
// the grace. Every row carries a never-used and an idle control connection, and every time is measured from the stop.
func TestStopDuringUpload(t *testing.T) {
	const port = 41102
	const grace = 5 * time.Second
	tests := map[string]struct {
		// before is what the subject connection sends before the stop; empty means no subject connection.
		before string
		// after is what the subject sends once the controls have closed.
		after string
		// stream makes the worker answer with a committed 1 MiB body; otherwise no worker can be reached.
		stream bool
		// readLimit stops the subject's client reading after that many bytes, until the listener has stopped.
		readLimit int
		// wantStatuses and wantComplete describe the subject's answers and whether the last one is complete.
		wantStatuses []int
		wantComplete bool
		wantFields   map[string]string
		// wantClosedAt is when the subject is closed; wantClosedBefore, when set instead, bounds it from above.
		wantClosedAt     time.Duration
		wantClosedBefore time.Duration
		// wantServeReturn is when Serve returns.
		wantServeReturn time.Duration
	}{
		"success: a never-used and an idle connection close at the stop": {
			wantServeReturn: 0,
		},
		"error: a partial first head is held to the grace without an answer": {
			before:          "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Len",
			wantClosedAt:    grace,
			wantServeReturn: grace,
		},
		"error: a partial body is held to the grace without an answer": {
			before:          "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: 10\r\n\r\n{\"a\"",
			wantClosedAt:    grace,
			wantServeReturn: grace,
		},
		"error: a stalled committed response keeps its partial answer until the grace": {
			before:          "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: 2\r\n\r\n{}",
			stream:          true,
			readLimit:       8192,
			wantStatuses:    []int{200},
			wantComplete:    false,
			wantClosedAt:    grace,
			wantServeReturn: grace,
		},
		"success: an upload completed during the stop gets the retryable 503 within the grace": {
			before:           "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: 2\r\n\r\n",
			after:            "{}",
			wantStatuses:     []int{503},
			wantComplete:     true,
			wantFields:       map[string]string{"Content-Type": "application/json"},
			wantClosedBefore: grace,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv2TRow(t, func(t *testing.T) {
					mem := srv2TNewMemListener(port)
					ln := srv2TNewListener(mem, true)
					own := mem.Addr().String()
					var dial func(context.Context) (net.Conn, error)
					if tt.stream {
						dial = func(context.Context) (net.Conn, error) {
							relaySide, workerSide := net.Pipe()
							go srv2TStreamWorker(workerSide, 1<<20)
							return relaySide, nil
						}
					}
					source := srv2TNewSource("worker.srv2.test:1", dial)
					serving := srv2TServe(t, ln, srv2TGateway(t, port, source, &srv2THooks{}))

					unusedClient := mem.dial(t)
					unusedPeer := srv2TNewPeer(unusedClient, 0)
					defer unusedPeer.close()
					unused := ln.next(t, time.Second)

					idleClient := mem.dial(t)
					idlePeer := srv2TNewPeer(idleClient, 0)
					defer idlePeer.close()
					idle := ln.next(t, time.Second)
					srv2TWrite(t, idleClient, srv2TExpand(srv2TIdentity, own))
					srv2TAwaitAnswers(t, idlePeer, 1)

					var subject *srv2TConn
					var subjectPeer *srv2TPeer
					if tt.before != "" {
						subjectClient := mem.dial(t)
						subjectPeer = srv2TNewPeer(subjectClient, tt.readLimit)
						defer subjectPeer.close()
						subject = ln.next(t, time.Second)
						srv2TWrite(t, subjectClient, srv2TExpand(tt.before, own))
						if tt.readLimit > 0 {
							subjectPeer.await(t, "the committed response's first bytes", time.Hour, func(data []byte, _ bool) bool { return len(data) >= tt.readLimit })
						}
					}
					synctest.Wait()

					stopAt := time.Now()
					serving.cancel()
					synctest.Wait()
					for label, c := range map[string]*srv2TConn{"never-used": unused, "idle": idle} {
						closedAt, closed := c.closeTime()
						if diff := gocmp.Diff([]any{true, time.Duration(0)}, []any{closed, closedAt.Sub(stopAt)}); diff != "" {
							t.Errorf("%s control connection: closed, close after the stop (-want +got):\n%s", label, diff)
						}
					}
					if subject != nil && tt.after != "" {
						if _, closed := subject.closeTime(); closed {
							t.Fatal("the active subject connection was closed at the stop")
						}
						srv2TWrite(t, subjectPeer.conn, srv2TExpand(tt.after, own))
					}
					if err := serving.stop(); err != nil {
						t.Errorf("Serve returned %v", err)
					}
					if tt.wantClosedBefore == 0 {
						if diff := gocmp.Diff(tt.wantServeReturn, serving.returnedAt.Sub(stopAt)); diff != "" {
							t.Errorf("Serve's return after the stop (-want +got):\n%s", diff)
						}
					}
					if subject == nil {
						return
					}
					subjectPeer.resumeReading()
					subjectPeer.await(t, "the end of the subject's stream", time.Hour, func(_ []byte, ended bool) bool { return ended })
					data, _, _ := subjectPeer.received()
					answers, _ := srv2TParse(data, "POST", "Content-Type", "X-Should-Retry")
					closedAt, closed := subject.closeTime()
					if !closed {
						t.Fatal("the subject connection was never closed")
					}
					closedAfter := closedAt.Sub(stopAt)
					switch {
					case tt.wantClosedBefore != 0:
						if closedAfter >= tt.wantClosedBefore {
							t.Errorf("subject closed %v after the stop, want before %v", closedAfter, tt.wantClosedBefore)
						}
					default:
						if diff := gocmp.Diff(tt.wantClosedAt, closedAfter); diff != "" {
							t.Errorf("subject's close after the stop (-want +got):\n%s", diff)
						}
					}
					if diff := gocmp.Diff(srv2TNonNil(tt.wantStatuses), srv2TStatuses(answers)); diff != "" {
						t.Fatalf("subject's answers (-want +got):\n%s", diff)
					}
					if len(answers) == 0 {
						if len(data) != 0 {
							t.Errorf("the subject received %d bytes that are no answer: %q", len(data), data)
						}
						return
					}
					last := answers[len(answers)-1]
					if diff := gocmp.Diff(tt.wantComplete, last.Complete); diff != "" {
						t.Errorf("last answer complete (-want +got):\n%s", diff)
					}
					switch {
					case tt.stream:
						if got := len(last.Body); got == 0 || got >= 1<<20 {
							t.Errorf("the stalled answer carried %d body bytes, want a part of the 1 MiB body", got)
						}
					default:
						if diff := gocmp.Diff([]any{true, tt.wantFields, srv2TRetryable}, []any{last.Close, last.Fields, last.Body}); diff != "" {
							t.Errorf("answer: Connection: close, fields, body (-want +got):\n%s", diff)
						}
					}
				})
			})
		})
	}
}

// TestStopClosesKeptConnections checks a kept connection whose exchange is in progress when the listener stops. It runs
// on the in-memory listener in virtual time, so that the listener's 5 s shutdown grace cannot end the held exchange
// before the test releases it. Every row first completes one identity exchange on the connection, which keeps it; the
// next exchange is the subject. The test holds the supervisor's own answer to it, the identity proof or the stop
// acknowledgment, inside its callback until the stop has closed a never-used connection, which happens only once the
// listener is stopping; the answer's head is therefore written after the stop. It must say Connection: close, and the
// connection must then end with no further answer: a pipelined request already received is not dispatched, neither to
// the gateway nor to the relay. On a live listener the same supervisor-generated answer keeps the connection, and the
// pipelined request is answered on it; a relayed answer, which always closes, is not that control.
func TestStopClosesKeptConnections(t *testing.T) {
	const port = 41103
	tests := map[string]struct {
		// request is the held exchange; pipelined follows it in the same write.
		request, pipelined string
		// gateStop holds the stop acknowledgment instead of the proof.
		gateStop bool
		// live leaves the listener running.
		live bool
		// wantStatuses and wantCloses describe the answers after the first, kept exchange; wantCloses lists, per
		// answer, whether its head said Connection: close. The counts include the first exchange's proof.
		wantStatuses []int
		wantCloses   []bool
		wantSigns    int32
		wantStops    int32
		wantAcquires int32
	}{
		"error: a proof answered after the stop says close and ends the kept connection": {
			request:      srv2TIdentity,
			wantStatuses: []int{200},
			wantCloses:   []bool{true},
			wantSigns:    2,
		},
		"error: a pipelined proof request is not dispatched after a stopped exchange": {
			request:      srv2TIdentity,
			pipelined:    srv2TIdentity,
			wantStatuses: []int{200},
			wantCloses:   []bool{true},
			wantSigns:    2,
		},
		"error: a pipelined ordinary request is not relayed after a stopped exchange": {
			request:      srv2TIdentity,
			pipelined:    "GET /v1/models HTTP/1.1\r\nHost: {own}\r\n\r\n",
			wantStatuses: []int{200},
			wantCloses:   []bool{true},
			wantSigns:    2,
		},
		"error: a stop acknowledged after the listener stopped says close, with a pipelined request": {
			request:      "POST /internal/stop HTTP/1.1\r\nHost: {own}\r\nContent-Type: application/json\r\nX-Model-Gateway-Control-Token: {token}\r\nContent-Length: 2\r\n\r\n{}",
			pipelined:    srv2TIdentity,
			gateStop:     true,
			wantStatuses: []int{202},
			wantCloses:   []bool{true},
			wantSigns:    1,
			wantStops:    1,
		},
		"success: on a live listener the proof keeps the connection for the pipelined request": {
			request:      srv2TIdentity,
			pipelined:    srv2TIdentity,
			live:         true,
			wantStatuses: []int{200, 200},
			wantCloses:   []bool{false, false},
			wantSigns:    3,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv2TRow(t, func(t *testing.T) {
					entered := make(chan struct{}, 1)
					release := make(chan struct{})
					var releaseOnce sync.Once
					releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
					// The gate holds only a call of the subject exchange: it is armed once the first exchange is answered.
					var armed, held atomic.Bool
					gate := func() {
						if armed.Load() && held.CompareAndSwap(false, true) {
							entered <- struct{}{}
							<-release
						}
					}
					hooks := &srv2THooks{}
					if tt.gateStop {
						hooks.stopGate = gate
					} else {
						hooks.signGate = gate
					}
					mem := srv2TNewMemListener(port)
					ln := srv2TNewListener(mem, true)
					own := mem.Addr().String()
					source := srv2TNewSource("worker.srv2.test:1", nil)
					serving := srv2TServe(t, ln, srv2TGateway(t, port, source, hooks))

					unusedPeer := srv2TNewPeer(mem.dial(t), 0)
					defer unusedPeer.close()
					unused := ln.next(t, time.Second)
					client := mem.dial(t)
					peer := srv2TNewPeer(client, 0)
					defer peer.close()
					subject := ln.next(t, time.Second)

					srv2TWrite(t, client, srv2TExpand(srv2TIdentity, own))
					srv2TAwaitAnswers(t, peer, 1)
					// The hold is released on every way out of the row, before the peers close and before Serve is joined.
					defer releaseHold()
					armed.Store(true)
					wrote := make(chan error, 1)
					go func() {
						_, err := io.WriteString(client, srv2TExpand(tt.request+tt.pipelined, own))
						wrote <- err
					}()
					// The writer is joined on every way out of the row, after the hold is released and the client's end is closed.
					defer func() {
						releaseHold()
						peer.close()
						<-wrote
					}()
					if _, ok := srv2TReceive(entered, srv2TGuard); !ok {
						t.Fatal("the supervisor's answer was never produced")
					}
					if !tt.live {
						serving.cancel()
						synctest.Wait()
						// The stop closes a never-used connection only once the listener is stopping.
						if _, closed := unused.closeTime(); !closed {
							t.Fatal("the stop did not close the never-used connection")
						}
					}
					releaseHold()

					if tt.live {
						srv2TAwaitAnswers(t, peer, 1+len(tt.wantStatuses))
						synctest.Wait()
						if _, closed := subject.closeTime(); closed {
							t.Error("the live listener closed the kept connection")
						}
					} else {
						peer.await(t, "the end of the kept connection", time.Hour, func(_ []byte, ended bool) bool { return ended })
						if err := serving.stop(); err != nil {
							t.Errorf("Serve: %v", err)
						}
					}
					data, _, _ := peer.received()
					method, _, _ := strings.Cut(tt.request, " ")
					answers, rest := srv2TParse(data, method)
					if len(answers) == 0 {
						t.Fatalf("the kept connection received no answer: %q", data)
					}
					if diff := gocmp.Diff(srv2TAnswer{Status: 200, Close: false, Body: answers[0].Body, Complete: true}, answers[0]); diff != "" {
						t.Errorf("the first, kept exchange's answer (-want +got):\n%s", diff)
					}
					subjectAnswers := answers[1:]
					closes := make([]bool, 0, len(subjectAnswers))
					completes := make([]bool, 0, len(subjectAnswers))
					for _, a := range subjectAnswers {
						closes = append(closes, a.Close)
						completes = append(completes, a.Complete)
					}
					wantCompletes := make([]bool, len(tt.wantStatuses))
					for i := range wantCompletes {
						wantCompletes[i] = true
					}
					got := []any{srv2TStatuses(subjectAnswers), closes, completes, rest, hooks.signs.Load(), hooks.stops.Load(), source.acquires.Load()}
					want := []any{tt.wantStatuses, tt.wantCloses, wantCompletes, 0, tt.wantSigns, tt.wantStops, tt.wantAcquires}
					if diff := gocmp.Diff(want, got); diff != "" {
						t.Errorf("statuses, Connection: close and complete per answer, bytes after them, signer calls, stop calls, lease requests (-want +got):\n%s", diff)
					}
				})
			})
		})
	}
}
