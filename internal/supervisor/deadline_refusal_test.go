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
	"bytes"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// These tests decide what the public listener does when the connection refuses a read deadline the listener itself
// sets. When the connection refuses the clear that removes a handler's read deadline at the framed end of the request
// body, the connection is not reusable: the answer's head carries Connection: close and no later request on that
// connection is dispatched, and the expiry of the deadline that stayed in force is not the client's departure. When
// the connection refuses the read deadline that bounds the linger after a closing answer or a parser refusal, the
// listener still delivers the complete answer, half-closes after it and stops waiting for the client; with the
// deadline accepted the linger keeps draining what the client sends until its bound. Every row runs on a staged
// connection whose client stream is present before the server reads it, in a synctest bubble, so every wait is on a
// virtual clock and no scheduling of the host decides a row. A row whose planted refusal was never observed is a
// fixture error that decides nothing; it fails with a message that says so.

const (
	// sgTArm is how far ahead a handler arms its read deadline when the row does not let it expire.
	sgTArm = time.Hour
	// sgTShort is the read deadline of a handler that keeps working past it after the body's end.
	sgTShort = time.Second
	// sgTGuard bounds every wait for an event of the server on the virtual clock; it only turns a missing event into a
	// failure and is never evidence.
	sgTGuard = time.Hour
	// sgTLingerBound is the listener's bound on its linger read (lingerTimeout in server.go), and sgTLingerMargin the
	// margin the close may take beyond it.
	sgTLingerBound  = 500 * time.Millisecond
	sgTLingerMargin = 100 * time.Millisecond
	// sgTShortDeadline is the longest a read deadline set ahead of now may reach for the fixture to take it for the
	// linger's: far above the half-second linger and far below the listener's 75 s idle and 120 s head waits, the only
	// other future read deadlines the listener sets on these rows.
	sgTShortDeadline = 10 * time.Second
	// sgTWithLength and sgTChunked are complete requests whose bodies the handler reads to their framed end.
	sgTWithLength = "POST /first HTTP/1.1\r\nHost: read-deadline.test\r\nContent-Length: 2\r\n\r\n{}"
	sgTChunked    = "POST /first HTTP/1.1\r\nHost: read-deadline.test\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\nX-Trailer: v\r\n\r\n"
	// sgTBodyless is a request without a body whose answer the handler makes closing; sgTClosingRequest asks for the
	// connection's end itself.
	sgTBodyless       = "GET /first HTTP/1.1\r\nHost: read-deadline.test\r\n\r\n"
	sgTClosingRequest = "GET /first HTTP/1.1\r\nHost: read-deadline.test\r\nConnection: close\r\n\r\n"
	// sgTMalformedHead is a complete head with two Host fields, which the parser refuses with 400.
	sgTMalformedHead = "GET /first HTTP/1.1\r\nHost: read-deadline.test\r\nHost: other.test\r\n\r\n"
	// sgTFirstBatch is what the client sends when it sees the server's half-close, and sgTSecondBatch what it sends
	// once the first batch was read.
	sgTFirstBatch  = "first late batch"
	sgTSecondBatch = "second late batch"
)

// sgTRefusedError is the error of a read deadline the connection refuses.
type sgTRefusedError struct{}

func (sgTRefusedError) Error() string { return "the connection refused the read deadline" }

// sgTRefusal names the read deadline a staged connection refuses.
type sgTRefusal int

const (
	// sgTRefuseNothing applies every read deadline.
	sgTRefuseNothing sgTRefusal = iota
	// sgTRefuseEndClear refuses the first clear (the zero time) set while the handler reads its request body through
	// sgTScopedBody, which is the clear the body's framed end performs; every other deadline, later clears included,
	// is applied.
	sgTRefuseEndClear
	// sgTRefuseLinger refuses every read deadline in the future by at most sgTShortDeadline, which on these rows is
	// only the deadline that bounds the linger, whatever the server has written by then; the head and idle deadlines,
	// past-time interrupts and clears are applied.
	sgTRefuseLinger
)

// sgTConn is a staged connection that refuses the read deadline its refusal names and records, under the staged
// connection's own mutex, the refusals, the server's half-close and close, their order, what the server had written at
// the half-close, and when the half-close came. A refused deadline is not applied: the deadline in force stays the one
// before it.
type sgTConn struct {
	*hbStagedConn
	refusal sgTRefusal
	// late is fed to the client's stream at the server's half-close, as a client that still sends when it sees it.
	late string
	// refused, halfClosed and closed are closed at the first refusal, half-close and close.
	refused    chan struct{}
	halfClosed chan struct{}
	closed     chan struct{}
	// readSignal is signalled after every read that returned bytes.
	readSignal chan struct{}

	// Guarded by hbStagedConn.mu.
	inBodyRead     bool
	clearRefusals  int
	lingerRefusals int
	seq            int
	halfCloseSeq   int
	halfCloseAt    time.Time
	closeSeq       int
	outAtHalfClose []byte
}

func sgTNewConn(stream string, refusal sgTRefusal, late string) *sgTConn {
	return &sgTConn{
		hbStagedConn: newHBStagedConn(stream, 0, 0), refusal: refusal, late: late,
		refused: make(chan struct{}), halfClosed: make(chan struct{}), closed: make(chan struct{}), readSignal: make(chan struct{}, 1),
	}
}

// wake lets every waiting read look again; the caller holds mu.
func (c *sgTConn) wake() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// noteRefusal closes refused at the first refusal, after the caller counted it; the caller holds mu.
func (c *sgTConn) noteRefusal() {
	if c.clearRefusals+c.lingerRefusals == 1 {
		close(c.refused)
	}
}

func (c *sgTConn) setInBodyRead(v bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inBodyRead = v
}

func (c *sgTConn) SetDeadline(d time.Time) error { return c.SetReadDeadline(d) }

func (c *sgTConn) SetReadDeadline(d time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.refusal == sgTRefuseEndClear && c.inBodyRead && d.IsZero() && c.clearRefusals == 0:
		c.clearRefusals++
		c.noteRefusal()
		return sgTRefusedError{}
	case c.refusal == sgTRefuseLinger && d.After(time.Now()) && !d.After(time.Now().Add(sgTShortDeadline)):
		c.lingerRefusals++
		c.noteRefusal()
		return sgTRefusedError{}
	}
	c.deadline = d
	c.wake()
	return nil
}

func (c *sgTConn) Read(p []byte) (int, error) {
	n, err := c.hbStagedConn.Read(p)
	if n > 0 {
		select {
		case c.readSignal <- struct{}{}:
		default:
		}
	}
	return n, err
}

// CloseWrite records the server's half-close; the staged client keeps its own side open and reading.
func (c *sgTConn) CloseWrite() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.halfCloseSeq != 0 {
		return nil
	}
	c.seq++
	c.halfCloseSeq, c.halfCloseAt = c.seq, time.Now()
	c.outAtHalfClose = bytes.Clone(c.out.Bytes())
	close(c.halfClosed)
	if c.late != "" {
		c.in = append(c.in, c.late...)
		c.wake()
	}
	return nil
}

// Close closes the staged connection as hbStagedConn does and records the first close.
func (c *sgTConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.hbStagedConn.closed {
		return nil
	}
	c.hbStagedConn.closed = true
	c.seq++
	c.closeSeq = c.seq
	close(c.done)
	close(c.closed)
	c.wake()
	return nil
}

// sgTRecord is what the connection recorded.
type sgTRecord struct {
	clearRefusals  int
	lingerRefusals int
	halfCloseSeq   int
	halfCloseAt    time.Time
	closeSeq       int
	outAtHalfClose []byte
	// unread counts the client's bytes the server has not read.
	unread int
}

func (c *sgTConn) record() sgTRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return sgTRecord{
		clearRefusals: c.clearRefusals, lingerRefusals: c.lingerRefusals, halfCloseSeq: c.halfCloseSeq,
		halfCloseAt: c.halfCloseAt, closeSeq: c.closeSeq, outAtHalfClose: bytes.Clone(c.outAtHalfClose),
		unread: len(c.in) - c.off,
	}
}

// awaitConsumed waits until the server has read every byte the client sent, until the instant until or the
// connection's close, and reports whether it had.
func (c *sgTConn) awaitConsumed(until time.Time) bool {
	consumed := func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.off == len(c.in)
	}
	for !consumed() {
		timer := time.NewTimer(time.Until(until))
		select {
		case <-c.readSignal:
			timer.Stop()
			continue
		case <-c.closed:
		case <-timer.C:
		}
		timer.Stop()
		return consumed()
	}
	return true
}

// sgTScopedBody is the handler's view of its request body: every read through it is the framed read the end-of-body
// clear belongs to.
type sgTScopedBody struct {
	r io.Reader
	c *sgTConn
}

func (b sgTScopedBody) Read(p []byte) (int, error) {
	b.c.setInBodyRead(true)
	defer b.c.setInBodyRead(false)
	return b.r.Read(p)
}

// sgTListener accepts its one staged connection as the sgTConn that wraps it.
type sgTListener struct {
	*hbStagedListener
	conn *sgTConn
}

func (l sgTListener) Accept() (net.Conn, error) {
	if _, err := l.hbStagedListener.Accept(); err != nil {
		return nil, err
	}
	return l.conn, nil
}

func sgTListen(conn *sgTConn) sgTListener {
	return sgTListener{hbStagedListener: newHBStagedListener(conn.hbStagedConn), conn: conn}
}

// sgTWithin waits for ch to be closed and reports whether it was within bound, taking a close that is there by then
// first.
func sgTWithin(ch <-chan struct{}, bound time.Duration) bool {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// sgTFirstOf waits until the server has half-closed or closed the connection, within sgTGuard.
func sgTFirstOf(conn *sgTConn) {
	timer := time.NewTimer(sgTGuard)
	defer timer.Stop()
	select {
	case <-conn.halfClosed:
	case <-conn.closed:
	case <-timer.C:
	}
}

// sgTHeadSaysClose reports whether the first response head in raw, as written on the wire, has a Connection field
// with the token close, compared without regard to case.
func sgTHeadSaysClose(raw []byte) bool {
	head, _, ok := bytes.Cut(raw, []byte("\r\n\r\n"))
	if !ok {
		return false
	}
	lines := strings.Split(string(head), "\r\n")
	for _, line := range lines[1:] {
		name, value, ok := strings.Cut(line, ":")
		if !ok || !strings.EqualFold(strings.TrimSpace(name), "Connection") {
			continue
		}
		for token := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "close") {
				return true
			}
		}
	}
	return false
}

// sgTAnswer is one complete answer in what the server wrote, without the parser's view of the connection's end.
type sgTAnswer struct {
	Status int
	Body   string
}

func sgTAnswers(raw []byte) []sgTAnswer {
	parsed, _ := rdParse(raw)
	var answers []sgTAnswer
	for _, a := range parsed {
		answers = append(answers, sgTAnswer{Status: a.Status, Body: a.Body})
	}
	return answers
}

// TestRefusedClearAtTheEndOfTheBodyClosesTheConnection arms a read deadline in the handler, reads the whole staged
// body to its framed end through sgTScopedBody and answers. On the rows that refuse it, the connection refuses the
// first clear set during that framed read, which is the clear the end of the body performs, and applies every other
// deadline. A refused clear makes the connection non-reusable: the first answer's head on the wire must carry
// Connection: close, and a later request the client sends anyway is never dispatched. On the row whose handler keeps
// working past its short deadline, the deadline that stayed in force expires while the client stays open and silent:
// that is not the client's departure, so the request context stays live and the closing answer is sent. On the rows
// that accept every clear the connection carries the later request. The later request is offered after the first
// answer, or after the server ended the connection, whatever the answer said; the count of dispatched later requests
// is read only after the listener has returned.
func TestRefusedClearAtTheEndOfTheBodyClosesTheConnection(t *testing.T) {
	type cleared struct {
		Observed rdObservation
		// HeadSaysClose records a Connection: close token in the first response head on the wire.
		HeadSaysClose bool
		Answers       []sgTAnswer
		Served        int32
	}
	complete := rdObservation{Read: "complete", Body: "{}"}
	closing := cleared{Observed: complete, HeadSaysClose: true, Answers: []sgTAnswer{{Status: http.StatusOK, Body: "first"}}}
	reused := cleared{
		Observed: complete,
		Answers:  []sgTAnswer{{Status: http.StatusOK, Body: "first"}, {Status: http.StatusOK, Body: "second"}},
		Served:   1,
	}
	tests := map[string]struct {
		request string
		refuse  bool
		// clearAgain makes the handler clear its deadline itself after the body's end; its result is logged, not
		// judged.
		clearAgain bool
		// workPast arms sgTShort and makes the handler keep working past it after the body's end.
		workPast bool
		want     cleared
	}{
		// Catches a listener that discards the error of the clear at the end of a body with a declared length, so that
		// the answer keeps the connection and the later request is served; and one that ends the answer by closing
		// the connection without a Connection: close field in its head.
		"error: a refused clear at the end of a body with a declared length closes the connection after the answer": {
			request: sgTWithLength, refuse: true, want: closing,
		},
		// Catches a listener that notices the refused clear only on the declared-length path and not where a chunked
		// body ends, after its trailer section.
		"error: a refused clear at the end of a chunked body and its trailer closes the connection after the answer": {
			request: sgTChunked, refuse: true, want: closing,
		},
		// Catches a listener whose handler-side clear after the body's end clears again and, when that succeeds,
		// forgets the earlier refusal.
		"error: a refused clear stays final when the handler clears its deadline again after the body's end": {
			request: sgTWithLength, refuse: true, clearAgain: true, want: closing,
		},
		// Catches a listener that takes the expiry of the deadline the refused clear left in force for the client's
		// departure, ends the request context and drops the answer.
		"error: a refused clear whose stale deadline expires while the handler works is not a departure": {
			request: sgTWithLength, refuse: true, workPast: true, want: closing,
		},
		// Catches a listener that closes every connection whose handler armed a read deadline, refused or not.
		"success: an accepted clear at the end of a body with a declared length keeps the connection": {
			request: sgTWithLength, want: reused,
		},
		// Catches the same over-broad close on the chunked path.
		"success: an accepted clear at the end of a chunked body and its trailer keeps the connection": {
			request: sgTChunked, want: reused,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				refusal := sgTRefuseNothing
				if tc.refuse {
					refusal = sgTRefuseEndClear
				}
				conn := sgTNewConn(tc.request, refusal, "")
				t.Cleanup(func() { _ = conn.Close() })
				observed := make(chan rdObservation, 1)
				s := rdServeOn(t, sgTListen(conn), func(w http.ResponseWriter, r *http.Request) {
					rc := http.NewResponseController(w)
					arm := sgTArm
					if tc.workPast {
						arm = sgTShort
					}
					var obs rdObservation
					if err := rc.SetReadDeadline(time.Now().Add(arm)); err != nil {
						obs.SetErr = err.Error()
					}
					body, err := io.ReadAll(sgTScopedBody{r: r.Body, c: conn})
					obs.Read, obs.Body = rdClass(err), string(body)
					if tc.clearAgain {
						t.Logf("the handler's own clear after the body's end returned %v", rc.SetReadDeadline(time.Time{}))
					}
					if tc.workPast {
						time.Sleep(2 * arm)
					}
					obs.ContextEnded = r.Context().Err() != nil
					observed <- obs
					w.Header().Set("Content-Length", "5")
					_, _ = io.WriteString(w, "first")
				})
				var got cleared
				got.Observed = rdAwait(t, observed, "the handler's observation")
				// The end-of-body clear happens inside the handler's read, before its observation is sent.
				if tc.refuse && conn.record().clearRefusals == 0 {
					t.Errorf("fixture error: no clear was set during the handler's framed read after it armed its deadline; the row decides nothing")
					return
				}
				rdAwaitAnswers(t, conn.hbStagedConn, 1)
				conn.feed(rdSecond)
				rdAwaitAnswers(t, conn.hbStagedConn, 2)
				s.stop()
				raw, _ := conn.written()
				got.HeadSaysClose = sgTHeadSaysClose(raw)
				got.Answers = sgTAnswers(raw)
				got.Served = s.later.Load()
				if diff := gocmp.Diff(tc.want, got); diff != "" {
					t.Errorf("clear at the end of the body (-want +got):\n%s\nwritten: %q", diff, raw)
				}
			})
		})
	}
}

// TestLingerStopsWaitingWhenItsReadDeadlineIsRefused ends an exchange with an answer after which the listener
// lingers: a handler's closing answer, or the parser's refusal of a complete malformed head, for which no handler
// runs. The connection refuses every short read deadline in the future, which is the one that bounds the linger,
// whenever the server sets it, and the client neither sends more nor closes. Once the refusal has
// been observed, the bubble is let settle without advancing its clock: the server must have closed the connection by
// then, after half-closing it with the complete answer written, so no timer of its own and no client input is waited
// for.
func TestLingerStopsWaitingWhenItsReadDeadlineIsRefused(t *testing.T) {
	type stopped struct {
		Dispatched int32
		HalfClosed bool
		// HeadSaysClose and AnswersAtHalfClose are judged on what the server had written when it half-closed.
		HeadSaysClose      bool
		AnswersAtHalfClose []sgTAnswer
		// Closed records that the server had closed the connection once the bubble settled after the refusal.
		Closed bool
	}
	tests := map[string]struct {
		request string
		want    stopped
	}{
		// Catches a listener that ignores the refused linger deadline and reads the silent, open connection with no
		// time bound, and one that bounds that read by a separate timer of its own instead of ending it.
		"error: a closing answer whose linger deadline is refused stops waiting for the silent client": {
			request: sgTBodyless,
			want: stopped{
				Dispatched: 1, HalfClosed: true, HeadSaysClose: true,
				AnswersAtHalfClose: []sgTAnswer{{Status: http.StatusOK, Body: "first"}}, Closed: true,
			},
		},
		// Catches a listener that guards the linger of a handler's answer but not that of a parser refusal.
		"error: a parser refusal whose linger deadline is refused stops waiting for the silent client": {
			request: sgTMalformedHead,
			want: stopped{
				HalfClosed: true, HeadSaysClose: true,
				AnswersAtHalfClose: []sgTAnswer{{Status: http.StatusBadRequest}}, Closed: true,
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := sgTNewConn(tc.request, sgTRefuseLinger, "")
				t.Cleanup(func() { _ = conn.Close() })
				var dispatched atomic.Int32
				s := rdServeOn(t, sgTListen(conn), func(w http.ResponseWriter, _ *http.Request) {
					dispatched.Add(1)
					w.Header().Set("Connection", "close")
					w.Header().Set("Content-Length", "5")
					_, _ = io.WriteString(w, "first")
				})
				if !sgTWithin(conn.refused, sgTGuard) {
					raw, _ := conn.written()
					t.Errorf("fixture error: no short read deadline in the future was set within %v; the row decides nothing; written: %q", sgTGuard, raw)
					_ = conn.Close()
					s.stop()
					return
				}
				// Every goroutine of the bubble is blocked or gone after this, and the clock has not moved.
				synctest.Wait()
				rec := conn.record()
				var got stopped
				got.Closed = rec.closeSeq != 0
				got.HalfClosed = rec.halfCloseSeq != 0 && (rec.closeSeq == 0 || rec.halfCloseSeq < rec.closeSeq)
				got.HeadSaysClose = sgTHeadSaysClose(rec.outAtHalfClose)
				got.AnswersAtHalfClose = sgTAnswers(rec.outAtHalfClose)
				// The connection is closed before the listener is joined, so that a linger that waits for the client
				// ends.
				_ = conn.Close()
				s.stop()
				got.Dispatched = dispatched.Load() + s.later.Load()
				if diff := gocmp.Diff(tc.want, got); diff != "" {
					raw, _ := conn.written()
					t.Errorf("linger with a refused read deadline (-want +got):\n%s\nwritten: %q; deadlines refused: %d", diff, raw, rec.lingerRefusals)
				}
			})
		})
	}
}

// TestLingerDrainsWithAnAcceptedReadDeadline is the control of the refused linger: the connection applies every read
// deadline. The row wakes at the server's half-close or its close, whichever comes first, and a close without a
// half-close before it fails by its own assertion. The client sends a first batch when it sees the half-close and the
// second at the instant the server has read the first, so no single read can take both. The server must read both and
// close the connection by sgTLingerBound plus sgTLingerMargin after its half-close on the virtual clock. No exact
// close time and no lower bound are judged.
func TestLingerDrainsWithAnAcceptedReadDeadline(t *testing.T) {
	type drained struct {
		FirstBatchRead bool
		// Unread counts the client's bytes the server had not read by the end of the row.
		Unread int
		// ClosedByCeiling records the server's close by sgTLingerBound plus sgTLingerMargin after its half-close.
		ClosedByCeiling bool
	}
	tests := map[string]struct {
		want drained
	}{
		// Catches a linger that skips its read, one that reads once and closes, and one that drops the half-close.
		"success: a closing answer whose linger deadline is accepted reads both late batches and closes by its bound": {
			want: drained{FirstBatchRead: true, ClosedByCeiling: true},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := sgTNewConn(sgTBodyless, sgTRefuseNothing, sgTFirstBatch)
				t.Cleanup(func() { _ = conn.Close() })
				s := rdServeOn(t, sgTListen(conn), func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Connection", "close")
					w.Header().Set("Content-Length", "5")
					_, _ = io.WriteString(w, "first")
				})
				sgTFirstOf(conn)
				rec := conn.record()
				if rec.halfCloseSeq == 0 || rec.closeSeq != 0 && rec.closeSeq < rec.halfCloseSeq {
					_ = conn.Close()
					s.stop()
					raw, _ := conn.written()
					t.Errorf("the server closed the connection without half-closing it first (half-close %d, close %d in the recorded order); written: %q", rec.halfCloseSeq, rec.closeSeq, raw)
					return
				}
				var got drained
				start := rec.halfCloseAt
				got.FirstBatchRead = conn.awaitConsumed(start.Add(sgTLingerBound))
				if got.FirstBatchRead {
					conn.feed(sgTSecondBatch)
				}
				got.ClosedByCeiling = sgTWithin(conn.closed, time.Until(start.Add(sgTLingerBound+sgTLingerMargin)))
				got.Unread = conn.record().unread
				_ = conn.Close()
				s.stop()
				if diff := gocmp.Diff(tc.want, got); diff != "" {
					raw, _ := conn.written()
					t.Errorf("linger with an accepted read deadline (-want +got):\n%s\nwritten: %q", diff, raw)
				}
			})
		})
	}
}

// TestLingerHalfClosesAfterTheCompleteAnswer answers a staged request that asks for the connection's end with a
// chunked answer. The connection refuses, on one row, every short read deadline in the future, which is the one that
// bounds the linger. The refusal must not cost the client its
// answer or the half-close: when the server first half-closes or closes the connection, it has half-closed, the
// complete answer, its last chunk included and its head carrying Connection: close, was written before the
// half-close, and no close came before it. The row is judged at that moment, so it does not depend on whether the
// linger later ends; on the refusing row the bubble is then let settle and a refusal must have been observed.
func TestLingerHalfClosesAfterTheCompleteAnswer(t *testing.T) {
	type halfClosed struct {
		HalfClosed         bool
		HeadSaysClose      bool
		AnswersAtHalfClose []sgTAnswer
		// ClosedFirst records a close of the connection that came before any half-close.
		ClosedFirst bool
	}
	want := halfClosed{HalfClosed: true, HeadSaysClose: true, AnswersAtHalfClose: []sgTAnswer{{Status: http.StatusOK, Body: "first"}}}
	tests := map[string]struct {
		refuse bool
	}{
		// Catches a listener that tries the linger deadline first and, on its refusal, closes the connection without
		// half-closing it after the answer.
		"error: a refused linger deadline keeps the half-close after the complete chunked answer": {refuse: true},
		// Catches a listener that drops the half-close before its close altogether.
		"success: an accepted linger deadline half-closes after the complete chunked answer": {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				refusal := sgTRefuseNothing
				if tc.refuse {
					refusal = sgTRefuseLinger
				}
				conn := sgTNewConn(sgTClosingRequest, refusal, "")
				t.Cleanup(func() { _ = conn.Close() })
				s := rdServeOn(t, sgTListen(conn), func(w http.ResponseWriter, _ *http.Request) {
					_, _ = io.WriteString(w, "first")
				})
				sgTFirstOf(conn)
				rec := conn.record()
				var got halfClosed
				got.HalfClosed = rec.halfCloseSeq != 0
				got.HeadSaysClose = sgTHeadSaysClose(rec.outAtHalfClose)
				got.AnswersAtHalfClose = sgTAnswers(rec.outAtHalfClose)
				got.ClosedFirst = rec.closeSeq != 0 && (rec.halfCloseSeq == 0 || rec.closeSeq < rec.halfCloseSeq)
				fixtureErr := false
				if tc.refuse {
					synctest.Wait()
					fixtureErr = conn.record().lingerRefusals == 0
				}
				// The connection is closed before the listener is joined, so that a linger that waits for the client
				// ends.
				_ = conn.Close()
				s.stop()
				raw, _ := conn.written()
				if fixtureErr {
					t.Errorf("fixture error: no short read deadline in the future was set; the row decides nothing; written: %q", raw)
					return
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("half-close after a closing answer (-want +got):\n%s\nwritten: %q", diff, raw)
				}
			})
		})
	}
}
