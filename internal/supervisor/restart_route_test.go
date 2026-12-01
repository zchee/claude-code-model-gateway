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
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

const (
	// rstTBodyLimit is the largest restart entity the dispatcher accepts, inclusive.
	rstTBodyLimit = 4096
	// rstTReadLimit is the most entity bytes the dispatcher may take from a restart body: the bound plus the one byte
	// that shows the entity is over it.
	rstTReadLimit = rstTBodyLimit + 1
	// rstTBodyWait is the one absolute bound a control entity read is given when the writer supports read deadlines.
	rstTBodyWait = 5 * time.Second
	// rstTDeadlineMargin is the slack allowed above rstTBodyWait when the armed deadline is compared with the moment
	// the setter observed it, for a deadline whose clock reading was stripped or rounded. It is a ceiling only.
	rstTDeadlineMargin = time.Second
	// rstTAccepted is the source's acknowledgment of an accepted restart, byte for byte.
	rstTAccepted = `{"ok":true,"restarting":true}`
	// rstTCandidateRefused is the source's answer to a refused candidate, byte for byte.
	rstTCandidateRefused = `{"ok":false,"reason":"restart requires this CLI or a non-older sibling in the same plugin cache"}`
	// rstTCandidate is an ordinary restart entity; the dispatcher hands it to the callback without judging it.
	rstTCandidate = `{"script":"/opt/model-gateway/2.4.1/bin/model-gateway"}`
	// rstTOtherCandidate is a second restart entity, told apart from rstTCandidate.
	rstTOtherCandidate = `{"script":"/opt/model-gateway/2.5.0/bin/model-gateway"}`
	// rstTRelayed is the body the fixture's relay answers with, so that a relayed request is visible in the answer.
	rstTRelayed = "relayed"
)

// rstTEvent is one thing the dispatcher did to the request body or the response writer, in the order it happened.
type rstTEvent struct {
	kind     string // "read", "deadline" or "head"
	at       time.Time
	deadline time.Time
}

// rstTLog records events from the body and the writer of one request.
type rstTLog struct {
	mu     sync.Mutex
	events []rstTEvent
}

func (l *rstTLog) add(e rstTEvent) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *rstTLog) all() []rstTEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// rstTLoggedBody logs every Read of a probe body as a "read" event. When atEnd is set it is called as the read that
// reports the bare end of the entity returns.
type rstTLoggedBody struct {
	*ctlProbeBody
	log   *rstTLog
	atEnd func()
}

func (b rstTLoggedBody) Read(p []byte) (int, error) {
	b.log.add(rstTEvent{kind: "read", at: time.Now()})
	n, err := b.ctlProbeBody.Read(p)
	if err == io.EOF && b.atEnd != nil { //nolint:errorlint // Only the bare end of the entity is meant.
		b.atEnd()
	}
	return n, err
}

// rstTWriter is a response writer that records whether the dispatcher wrote anything, the header as it stood when
// the head was written, and the body. An answer of nothing is therefore told apart from a default 200. It has no
// SetReadDeadline method, so a read through it is unbounded, as through any direct test writer.
type rstTWriter struct {
	header http.Header
	log    *rstTLog
	// status is zero until the head is written.
	status int
	sent   http.Header
	body   bytes.Buffer
}

func rstTNewWriter(log *rstTLog) *rstTWriter {
	return &rstTWriter{header: make(http.Header), log: log}
}

func (w *rstTWriter) Header() http.Header { return w.header }

func (w *rstTWriter) WriteHeader(code int) {
	if w.status != 0 {
		return
	}
	w.status = code
	w.sent = w.header.Clone()
	w.log.add(rstTEvent{kind: "head", at: time.Now()})
}

func (w *rstTWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.body.Write(p)
}

// rstTDeadlineWriter is an rstTWriter that supports read deadlines, as the production response writer does. Every
// call is logged as a "deadline" event with the time it asked for (zero clears the deadline). A call that sets a
// deadline returns armErr; a call that clears it returns clearErr.
type rstTDeadlineWriter struct {
	*rstTWriter
	armErr, clearErr error
}

func (w rstTDeadlineWriter) SetReadDeadline(deadline time.Time) error {
	w.log.add(rstTEvent{kind: "deadline", at: time.Now(), deadline: deadline})
	if deadline.IsZero() {
		return w.clearErr
	}
	return w.armErr
}

// rstTUnwrapWriter has no SetReadDeadline of its own: it reaches a deadline writer only through Unwrap, as a
// middleware's writer does.
type rstTUnwrapWriter struct {
	inner rstTDeadlineWriter
}

func (u rstTUnwrapWriter) Header() http.Header         { return u.inner.Header() }
func (u rstTUnwrapWriter) WriteHeader(code int)        { u.inner.WriteHeader(code) }
func (u rstTUnwrapWriter) Write(p []byte) (int, error) { return u.inner.Write(p) }
func (u rstTUnwrapWriter) Unwrap() http.ResponseWriter { return u.inner }

// rstTRestart is a fake Restart callback: it records a copy of every entity it is given and returns result.
type rstTRestart struct {
	result error

	mu     sync.Mutex
	bodies []string
}

func (r *rstTRestart) call(_ context.Context, body []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bodies = append(r.bodies, string(body))
	return r.result
}

func (r *rstTRestart) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.bodies)
}

// rstTAuthHeader is the header of an authenticated lifecycle request: this root's token and the exact JSON content
// type.
func rstTAuthHeader() http.Header {
	return http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlToken}}
}

// rstTCase is one request to the dispatcher. Empty fields take the authenticated defaults: POST /restart from the
// bound numeric Host, with rstTAuthHeader.
type rstTCase struct {
	method string
	target string
	header http.Header
	host   string
	body   *ctlProbeBody
	// length is the declared entity length; a negative length is an entity of unknown length (chunked on the wire).
	length int64
	// departed ends the request's context before the dispatcher sees it, as when the client went away.
	departed bool
	// cancelAtEnd ends the request's context as the read that reports the bare end of the entity returns.
	cancelAtEnd bool
	// noRequestURI removes the received request target; the parsed URL still names the target.
	noRequestURI bool
}

// rstTAnswer is what an answer is decided by, with every side effect the dispatcher may have had. ContentType and
// Connection are compared only where the expectation names them.
type rstTAnswer struct {
	// Status is zero when the dispatcher wrote nothing.
	Status      int
	ContentType []string
	Connection  []string
	Body        string
	// Restarts holds the entity of every Restart call, in order.
	Restarts []string
	Relays   int64
	Stops    int64
}

// rstTServe builds the request of c and hands it to h with w; a panic fails the row.
func rstTServe(t *testing.T, h http.Handler, w http.ResponseWriter, log *rstTLog, c rstTCase) {
	t.Helper()
	method := c.method
	if method == "" {
		method = http.MethodPost
	}
	target := c.target
	if target == "" {
		target = "/restart"
	}
	header := c.header
	if header == nil {
		header = rstTAuthHeader()
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	body := rstTLoggedBody{ctlProbeBody: c.body, log: log}
	if c.cancelAtEnd {
		body.atEnd = cancel
	}
	req := ctlDirectRequest(t, method, target, header, body, c.length).WithContext(ctx)
	if c.host != "" {
		req.Host = c.host
	}
	if c.noRequestURI {
		req.RequestURI = ""
	}
	if c.departed {
		cancel()
	}
	ctlNoPanic(t, "ServeHTTP", func() struct{} {
		h.ServeHTTP(w, req)
		return struct{}{}
	})
}

// rstTGateway builds a dispatcher for ctlDirectPort whose Restart returns result and records its calls; the relay
// and Stop count into the returned fixture.
func rstTGateway(t *testing.T, result error) (*ctlFixture, *rstTRestart, http.Handler) {
	t.Helper()
	f := &ctlFixture{}
	r := &rstTRestart{result: result}
	o := ctlOptions(f, ctlDirectPort)
	o.Relay = http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		f.relays.Add(1)
		_, _ = io.Copy(io.Discard, req.Body)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, rstTRelayed)
	})
	o.Restart = r.call
	h, err := ctlNewGateway(t, o)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	return f, r, h
}

// rstTObserve collects the answer w recorded and the side effects counted by f and r.
func rstTObserve(f *ctlFixture, r *rstTRestart, w *rstTWriter) rstTAnswer {
	got := rstTAnswer{Status: w.status, Body: w.body.String(), Restarts: r.seen(), Relays: f.relays.Load(), Stops: f.stops.Load()}
	if w.sent != nil {
		got.ContentType = w.sent.Values("Content-Type")
		got.Connection = w.sent.Values("Connection")
	}
	return got
}

// rstTCheckAnswer compares got with want. A Content-Type or Connection the expectation does not name is not
// compared: an empty answer is decided by its status and its zero body bytes, not by the absence of those fields.
func rstTCheckAnswer(t *testing.T, want, got rstTAnswer) {
	t.Helper()
	if want.ContentType == nil {
		got.ContentType = nil
	}
	if want.Connection == nil {
		got.Connection = nil
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("answer (-want +got):\n%s", diff)
	}
}

// rstTCheckWithinReadLimit fails if the dispatcher took more bytes from the body than the bound lets it.
func rstTCheckWithinReadLimit(t *testing.T, body *ctlProbeBody) {
	t.Helper()
	if u := body.use(); u.Handed > rstTReadLimit {
		t.Errorf("the dispatcher took %d entity bytes in %d reads asking for %d; want at most %d", u.Handed, u.Calls, u.Asked, rstTReadLimit)
	}
}

// rstTCheckUnread fails if the dispatcher asked the body for anything.
func rstTCheckUnread(t *testing.T, body *ctlProbeBody) {
	t.Helper()
	if u := body.use(); u.Calls != 0 {
		t.Errorf("the body was read %d times (%d bytes asked for, %d handed out) before the answer; want no read", u.Calls, u.Asked, u.Handed)
	}
}

// rstTJSON is the content type of the two answers that carry a body.
var rstTJSON = []string{"application/json"}

// rstTClose is the Connection field of an answer after which the connection is not reused.
var rstTClose = []string{"close"}

// rstTWire is an error as a network connection reports it, wrapping err.
func rstTWire(err error) error {
	return &net.OpError{Op: "read", Net: "tcp", Err: err}
}

// TestRestartRoute checks the dispatcher's restart route with a fake Restart callback: exact status, body and
// specified content type; head authentication before entity size and reading, then the callback's result; one call
// for a complete admitted entity and none for a refusal before dispatch; and the entity's read deadline. A refused
// head or an announced oversized entity is answered before the body is read, so no interim 100 Continue is sent.
// The no-callback case checks the fallback response when the dispatcher wraps a lease handler without a Restart
// callback. The public serve-shim listener installs a Restart callback and does not use this fallback.
func TestRestartRoute(t *testing.T) {
	t.Run("answers", rstTTestAnswers)
	t.Run("repeated restarts", rstTTestRepeated)
	t.Run("interim response", rstTTestInterim)
	t.Run("read deadline", rstTTestDeadline)
	t.Run("without a restart callback", rstTTestNoCallback)
}

func rstTTestAnswers(t *testing.T) {
	const far = 1 << 20
	padded := func(n int) string { return string(ctlPadded(n)) }
	candidate := func() *ctlProbeBody { return &ctlProbeBody{data: []byte(rstTCandidate)} }
	partial := func(end error) *ctlProbeBody { return &ctlProbeBody{data: []byte(rstTCandidate[:10]), end: end} }
	declared := int64(len(rstTCandidate))
	tests := map[string]struct {
		c      rstTCase
		result error
		want   rstTAnswer
		// unread requires that no body byte was asked for: the answer was decided from the head alone.
		unread bool
		// effectsOnly compares the callback's calls, the relay and Stop, and not the answer.
		effectsOnly bool
	}{
		// The callback's own decisions.

		// Catches an accepted restart answered with another status, without the JSON content type, with a body other
		// than the source's bytes, or without calling the callback.
		"success: an accepted restart is a 202 with the source's acknowledgment": {
			c:    rstTCase{body: candidate(), length: declared},
			want: rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{rstTCandidate}},
		},
		// Catches a refused candidate answered as a server failure or without the source's reason.
		"error: a refused candidate is a 400 with the source's reason": {
			c:      rstTCase{body: candidate(), length: declared},
			result: workerproc.ErrCandidate,
			want:   rstTAnswer{Status: http.StatusBadRequest, ContentType: rstTJSON, Body: rstTCandidateRefused, Restarts: []string{rstTCandidate}},
		},
		// Catches a candidate refusal recognized by comparing the error value instead of matching it with errors.Is.
		"error: a refused candidate whose error wraps the sentinel is a 400 with the source's reason": {
			c:      rstTCase{body: candidate(), length: declared},
			result: fmt.Errorf("%w: the candidate is not an absolute path", workerproc.ErrCandidate),
			want:   rstTAnswer{Status: http.StatusBadRequest, ContentType: rstTJSON, Body: rstTCandidateRefused, Restarts: []string{rstTCandidate}},
		},
		// Catches a restart that lost to the stop answered as a failure, a refusal, an acknowledgment or with a body.
		"error: a restart the stop won is an empty 503": {
			c:      rstTCase{body: candidate(), length: declared},
			result: supervisor.ErrRestartStopping,
			want:   rstTAnswer{Status: http.StatusServiceUnavailable, Restarts: []string{rstTCandidate}},
		},
		// Catches the stop's error recognized by comparing the error value instead of matching it with errors.Is.
		"error: a restart the stop won, its error wrapped, is an empty 503": {
			c:      rstTCase{body: candidate(), length: declared},
			result: fmt.Errorf("restarting the worker: %w", supervisor.ErrRestartStopping),
			want:   rstTAnswer{Status: http.StatusServiceUnavailable, Restarts: []string{rstTCandidate}},
		},
		// Catches any other callback error answered as a candidate refusal, as unavailable, or with a body.
		"error: any other callback error is an empty 500": {
			c:      rstTCase{body: candidate(), length: declared},
			result: errors.New("the worker owner could not record the restart"),
			want:   rstTAnswer{Status: http.StatusInternalServerError, Restarts: []string{rstTCandidate}},
		},

		// The entity reaches the callback as received.

		// Catches a dispatcher that judges the entity itself (a JSON parse, a candidate check) instead of leaving it
		// to the callback.
		"success: an entity that is not JSON reaches the callback unjudged": {
			c:    rstTCase{body: &ctlProbeBody{data: []byte("not a JSON value")}, length: int64(len("not a JSON value"))},
			want: rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{"not a JSON value"}},
		},
		// Catches a dispatcher that refuses an empty entity itself instead of leaving it to the callback.
		"success: an empty entity reaches the callback as empty": {
			c:    rstTCase{body: &ctlProbeBody{}, length: 0},
			want: rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{""}},
		},
		// Catches a dispatcher that takes only the first Read of an entity of unknown length.
		"success: an entity of unknown length handed out a byte at a time reaches the callback whole": {
			c:    rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate), perRead: 1}, length: -1},
			want: rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{rstTCandidate}},
		},
		// Catches a dispatcher that drops the bytes of the read that also reports the end of the entity.
		"success: the last bytes of an entity that arrive with its bare end reach the callback": {
			c:    rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate), perRead: 7, endWithLast: true}, length: -1},
			want: rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{rstTCandidate}},
		},
		// Catches a restart refused because its client went away as the complete entity ended: the entity was
		// received, so the callback decides. Neither the answer nor the callback's context is decided here.
		"success: a client that goes away as its complete entity ends still reaches the callback": {
			c:           rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate), endWithLast: true}, length: -1, cancelAtEnd: true},
			want:        rstTAnswer{Restarts: []string{rstTCandidate}},
			effectsOnly: true,
		},

		// The size of the entity.

		// Catches a bound below 4096 bytes for an entity of unknown length.
		"success: an entity of unknown length of exactly 4096 bytes is accepted": {
			c:    rstTCase{body: &ctlProbeBody{data: ctlPadded(rstTBodyLimit)}, length: -1},
			want: rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{padded(rstTBodyLimit)}},
		},
		// Catches a declared length of exactly 4096 refused as oversized.
		"success: a declared length of exactly 4096 is read and accepted": {
			c:    rstTCase{body: &ctlProbeBody{data: ctlPadded(rstTBodyLimit)}, length: rstTBodyLimit},
			want: rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{padded(rstTBodyLimit)}},
		},
		// Catches an entity of unknown length that is let through, or cut and handed to the callback, at its 4097th
		// byte.
		"error: the 4097th byte of an entity of unknown length is an empty 413": {
			c:    rstTCase{body: &ctlProbeBody{data: ctlPadded(rstTReadLimit)}, length: -1},
			want: rstTAnswer{Status: http.StatusRequestEntityTooLarge},
		},
		// Catches a read error judged before the bytes that arrived with it: the 4097th byte decides.
		"error: the 4097th byte arriving with a read error is an empty 413": {
			c:    rstTCase{body: &ctlProbeBody{data: ctlPadded(rstTReadLimit), end: errCtlBodyFailure, endWithLast: true}, length: -1},
			want: rstTAnswer{Status: http.StatusRequestEntityTooLarge},
		},
		// Catches a dispatcher that reads an oversized entity to its end before refusing it.
		"error: an entity of unknown length far over the bound is an empty 413": {
			c:    rstTCase{body: &ctlProbeBody{data: ctlPadded(far), perRead: 1000}, length: -1},
			want: rstTAnswer{Status: http.StatusRequestEntityTooLarge},
		},
		// Catches an announced oversized entity that is read before it is refused.
		"error: a declared length of 4097 is an empty 413 before any body byte is read": {
			c:      rstTCase{body: &ctlProbeBody{data: ctlPadded(rstTReadLimit)}, length: rstTReadLimit},
			want:   rstTAnswer{Status: http.StatusRequestEntityTooLarge},
			unread: true,
		},

		// The read of the entity.

		// Catches a failed read answered by calling the callback with the bytes before it, or answered with nothing.
		"error: a read error that is not a departure is an empty 400": {
			c:    rstTCase{body: partial(errCtlBodyFailure), length: -1},
			want: rstTAnswer{Status: http.StatusBadRequest},
		},
		// Catches a read that a deadline ended treated as a departure or as the end of the entity.
		"error: a read the deadline ended is an empty 400": {
			c:    rstTCase{body: partial(os.ErrDeadlineExceeded), length: -1},
			want: rstTAnswer{Status: http.StatusBadRequest},
		},
		// Catches an end of entity accepted because it wraps the bare end: only the bare end is graceful.
		"error: an end of entity that wraps the bare end is an empty 400": {
			c:    rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate), end: fmt.Errorf("reading the restart entity: %w", io.EOF), endWithLast: true}, length: -1},
			want: rstTAnswer{Status: http.StatusBadRequest},
		},
		// Catches an end of entity accepted because it is joined with the bare end.
		"error: an end of entity joined with a read error is an empty 400": {
			c:    rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate), end: errors.Join(io.EOF, errCtlBodyFailure), endWithLast: true}, length: -1},
			want: rstTAnswer{Status: http.StatusBadRequest},
		},
		// Catches an answer written to a client whose entity was cut off by its departure.
		"error: a client whose entity ended early gets nothing": {
			c:    rstTCase{body: partial(io.ErrUnexpectedEOF), length: declared},
			want: rstTAnswer{},
		},
		// Catches an answer written for a request whose client already went away when its read failed.
		"error: a client that went away gets nothing": {
			c:    rstTCase{body: partial(errCtlBodyFailure), length: -1, departed: true},
			want: rstTAnswer{},
		},
		// Catches a cancelled read answered as a failed entity while the request itself is still live.
		"error: a read cancelled under a live request gets nothing": {
			c:    rstTCase{body: partial(context.Canceled), length: -1},
			want: rstTAnswer{},
		},
		// Catches a connection reset answered as a failed entity.
		"error: a read the client reset gets nothing": {
			c:    rstTCase{body: partial(rstTWire(os.NewSyscallError("read", syscall.ECONNRESET))), length: -1},
			want: rstTAnswer{},
		},
		// Catches a closed connection answered as a failed entity.
		"error: a read on a closed connection gets nothing": {
			c:    rstTCase{body: partial(rstTWire(net.ErrClosed)), length: -1},
			want: rstTAnswer{},
		},

		// The head's authentication, decided before any body byte is read.

		// Catches a restart route that admits any method.
		"error: a GET is an empty 403": {
			c:      rstTCase{method: http.MethodGet, body: &ctlProbeBody{}, length: 0},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches a restart route that refuses only GET instead of admitting only POST.
		"error: a PUT is an empty 403": {
			c:      rstTCase{method: http.MethodPut, body: candidate(), length: declared},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches a restart route that stops at the public Host admission, which also lets localhost through.
		"error: the Host localhost is an empty 403": {
			c:      rstTCase{host: "localhost:" + strconv.Itoa(ctlDirectPort), body: candidate(), length: declared},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches a Host check that ignores the port.
		"error: a Host with another port is an empty 403": {
			c:      rstTCase{host: "127.0.0.1:" + strconv.Itoa(ctlDirectPort+1), body: candidate(), length: declared},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches a restart route that admits a request carrying an Origin.
		"error: an Origin is an empty 403": {
			c: rstTCase{
				header: http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlToken}, "Origin": {"http://127.0.0.1:" + strconv.Itoa(ctlDirectPort)}},
				body:   candidate(), length: declared,
			},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches an Origin field with an empty value treated as no Origin.
		"error: an Origin field with an empty value is an empty 403": {
			c: rstTCase{
				header: http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlToken}, "Origin": {""}},
				body:   candidate(), length: declared,
			},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches a restart route that admits a request without the control token.
		"error: a request without the control token is an empty 403": {
			c:      rstTCase{header: http.Header{"Content-Type": {"application/json"}}, body: candidate(), length: declared},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches a token check that reads only the first of repeated control token values.
		"error: a repeated control token is an empty 403": {
			c:      rstTCase{header: http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlToken, ctlToken}}, body: candidate(), length: declared},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches a token check that accepts any well-formed token.
		"error: another root's token is an empty 403": {
			c:      rstTCase{header: http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlOtherToken}}, body: candidate(), length: declared},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches a content type check that normalizes the media type or skips the check.
		"error: a content type other than exactly application/json is an empty 403": {
			c:      rstTCase{header: http.Header{"Content-Type": {"application/json; charset=utf-8"}, ctlTokenName: {ctlToken}}, body: candidate(), length: declared},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},

		// The order of the decisions. Each of these rows holds two conditions on purpose: the rule it decides is
		// which one answers.

		// Catches the declared length judged before the head's authentication.
		"error: an unauthenticated request that announces an oversized entity is an empty 403": {
			c:      rstTCase{header: http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlOtherToken}}, body: &ctlProbeBody{data: ctlPadded(rstTReadLimit)}, length: rstTReadLimit},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches the entity read before the head's authentication.
		"error: an unauthenticated request whose entity fails to read is an empty 403": {
			c:      rstTCase{header: http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlOtherToken}}, body: partial(errCtlBodyFailure), length: -1},
			want:   rstTAnswer{Status: http.StatusForbidden},
			unread: true,
		},
		// Catches the callback called before the size of the entity is decided.
		"error: an oversized entity is an empty 413 although the callback would refuse the candidate": {
			c:      rstTCase{body: &ctlProbeBody{data: ctlPadded(rstTReadLimit)}, length: -1},
			result: workerproc.ErrCandidate,
			want:   rstTAnswer{Status: http.StatusRequestEntityTooLarge},
		},
		// Catches the callback called with what was read before a failed read.
		"error: a failed read is an empty 400 although the callback would report the stop": {
			c:      rstTCase{body: partial(errCtlBodyFailure), length: -1},
			result: supervisor.ErrRestartStopping,
			want:   rstTAnswer{Status: http.StatusBadRequest},
		},

		// The route is the raw path before '?', for every method, and it is never relayed.

		// Catches a route matched on the whole request target, query included.
		"success: a restart with a query is the restart route": {
			c:    rstTCase{target: "/restart?now=1", body: candidate(), length: declared},
			want: rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{rstTCandidate}},
		},
		// Catches a route matched on the decoded path instead of the raw target.
		"success: an encoded spelling of the path is relayed as ordinary traffic": {
			c:    rstTCase{target: "/%72estart", body: candidate(), length: declared},
			want: rstTAnswer{Status: http.StatusOK, ContentType: []string{"text/plain"}, Body: rstTRelayed, Relays: 1},
		},
		// Catches a route matched by prefix.
		"success: a longer path is relayed as ordinary traffic": {
			c:    rstTCase{target: "/restart/now", body: candidate(), length: declared},
			want: rstTAnswer{Status: http.StatusOK, ContentType: []string{"text/plain"}, Body: rstTRelayed, Relays: 1},
		},
		// Catches a route that falls back to the parsed URL when no target was received.
		"success: a request without a received target is relayed as ordinary traffic": {
			c:    rstTCase{noRequestURI: true, body: candidate(), length: declared},
			want: rstTAnswer{Status: http.StatusOK, ContentType: []string{"text/plain"}, Body: rstTRelayed, Relays: 1},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f, r, h := rstTGateway(t, tt.result)
			w := rstTNewWriter(nil)
			rstTServe(t, h, w, nil, tt.c)
			got := rstTObserve(f, r, w)
			if tt.effectsOnly {
				got = rstTAnswer{Restarts: got.Restarts, Relays: got.Relays, Stops: got.Stops}
			}
			rstTCheckAnswer(t, tt.want, got)
			rstTCheckWithinReadLimit(t, tt.c.body)
			if tt.unread {
				rstTCheckUnread(t, tt.c.body)
			}
		})
	}
}

// rstTTestRepeated decides that every admitted restart reaches the callback, not only the first one a dispatcher
// sees.
func rstTTestRepeated(t *testing.T) {
	tests := map[string]struct {
		entities []string
	}{
		// Catches a dispatcher that calls Restart once for its whole life, as it calls Stop.
		"success: two restarts through one dispatcher each reach the callback and are each acknowledged": {
			entities: []string{rstTCandidate, rstTOtherCandidate},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f, r, h := rstTGateway(t, nil)
			for i, entity := range tt.entities {
				w := rstTNewWriter(nil)
				rstTServe(t, h, w, nil, rstTCase{body: &ctlProbeBody{data: []byte(entity)}, length: int64(len(entity))})
				got := rstTObserve(f, r, w)
				got.Restarts = nil
				rstTCheckAnswer(t, rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted}, got)
				if t.Failed() {
					t.Fatalf("the answer to restart %d was wrong", i+1)
				}
			}
			if diff := gocmp.Diff(tt.entities, r.seen()); diff != "" {
				t.Errorf("entities handed to Restart, in order (-want +got):\n%s", diff)
			}
		})
	}
}

// rstTTestInterim decides when the dispatcher first reads the body of a request that expects 100-continue. A
// recorder cannot show wire order, so the point is decided by the reads themselves: the server sends the interim
// response on the first read of the body, so a refusal must be written with no read at all, and an admitted request
// must read its entity before its final head and hand it to the callback. The interim bytes on the wire belong to
// the listener's own tests.
func rstTTestInterim(t *testing.T) {
	expecting := func(h http.Header) http.Header {
		h.Set("Expect", "100-continue")
		return h
	}
	tests := map[string]struct {
		c            rstTCase
		wantStatus   int
		wantRestarts []string
		wantRead     bool
	}{
		// Catches a dispatcher that reads (and so lets the server send 100 Continue) before refusing the head.
		"error: an unauthenticated restart that expects 100-continue is refused without a read": {
			c: rstTCase{
				header: expecting(http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlOtherToken}}),
				body:   &ctlProbeBody{data: []byte(rstTCandidate)}, length: int64(len(rstTCandidate)),
			},
			wantStatus: http.StatusForbidden,
		},
		// Catches a dispatcher that reads before refusing an announced oversized entity.
		"error: an announced oversized entity that expects 100-continue is refused without a read": {
			c:          rstTCase{header: expecting(rstTAuthHeader()), body: &ctlProbeBody{data: ctlPadded(rstTReadLimit)}, length: rstTReadLimit},
			wantStatus: http.StatusRequestEntityTooLarge,
		},
		// Catches a dispatcher that answers an admitted request that expects 100-continue before reading its entity,
		// or without handing the entity to the callback.
		"success: an admitted restart that expects 100-continue reads its entity before its answer": {
			c:            rstTCase{header: expecting(rstTAuthHeader()), body: &ctlProbeBody{data: []byte(rstTCandidate)}, length: int64(len(rstTCandidate))},
			wantStatus:   http.StatusAccepted,
			wantRestarts: []string{rstTCandidate},
			wantRead:     true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, r, h := rstTGateway(t, nil)
			log := &rstTLog{}
			w := rstTNewWriter(log)
			rstTServe(t, h, w, log, tt.c)
			if diff := gocmp.Diff(tt.wantStatus, w.status); diff != "" {
				t.Errorf("status (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantRestarts, r.seen()); diff != "" {
				t.Errorf("entities handed to Restart (-want +got):\n%s", diff)
			}
			events := log.all()
			if !tt.wantRead {
				rstTCheckUnread(t, tt.c.body)
				return
			}
			read := slices.IndexFunc(events, func(e rstTEvent) bool { return e.kind == "read" })
			head := slices.IndexFunc(events, func(e rstTEvent) bool { return e.kind == "head" })
			if read < 0 || head < 0 || read > head {
				t.Errorf("want the first body read before the final head; events %v", rstTKinds(events))
			}
		})
	}
}

// rstTTestDeadline decides the entity read with a writer that supports read deadlines. Every entity read, whatever
// its length is declared as and however it ends, runs under exactly one absolute deadline set before the first read,
// no later than the control body wait from the moment it was set, and cleared after the last read and before any
// head; a request answered from its head alone arms none. A setter that is present and fails to arm refuses the
// entity unread; a setter that fails to clear makes the connection non-reusable without changing the answer. A
// setter reached only through Unwrap counts.
func rstTTestDeadline(t *testing.T) {
	pieces := func() *ctlProbeBody { return &ctlProbeBody{data: []byte(rstTCandidate), perRead: 1} }
	declared := int64(len(rstTCandidate))
	accepted := rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Body: rstTAccepted, Restarts: []string{rstTCandidate}}
	tests := map[string]struct {
		c                rstTCase
		armErr, clearErr error
		unwrap           bool
		want             rstTAnswer
		// deadline is "one" (exactly one armed deadline around every read), "none" (no deadline armed and no read),
		// or "" (the arm failed: no read).
		deadline string
	}{
		// Catches an entity of unknown length read with no deadline, with two, with a renewed one, with one longer
		// than the control body wait, or with one that is not cleared before the answer.
		"success: an admitted entity of unknown length is read under one deadline": {
			c: rstTCase{body: pieces(), length: -1}, want: accepted, deadline: "one",
		},
		// Catches a deadline armed only for entities of unknown length.
		"success: an admitted entity of declared length is read under one deadline": {
			c: rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate), perRead: 1}, length: declared}, want: accepted, deadline: "one",
		},
		// Catches a deadline cleared only on a successful read, when the entity is over the bound.
		"error: an oversized entity is refused after its deadline is cleared": {
			c:    rstTCase{body: &ctlProbeBody{data: ctlPadded(rstTReadLimit), perRead: 1000}, length: -1},
			want: rstTAnswer{Status: http.StatusRequestEntityTooLarge}, deadline: "one",
		},
		// Catches a deadline cleared only on a successful read, when the read fails.
		"error: a failed read is refused after its deadline is cleared": {
			c:    rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate[:10]), perRead: 1, end: errCtlBodyFailure}, length: -1},
			want: rstTAnswer{Status: http.StatusBadRequest}, deadline: "one",
		},
		// Catches a deadline cleared only on a successful read, when the client departs.
		"error: a departure clears its deadline and gets nothing": {
			c:    rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate[:10]), perRead: 1, end: io.ErrUnexpectedEOF}, length: declared},
			want: rstTAnswer{}, deadline: "one",
		},
		// Catches a dispatcher that looks for the setter on the outer writer only.
		"success: a setter reached only through Unwrap arms the deadline": {
			c: rstTCase{body: pieces(), length: -1}, unwrap: true, want: accepted, deadline: "one",
		},
		// Catches a deadline armed before the head's authentication.
		"error: an unauthenticated restart arms no deadline": {
			c: rstTCase{
				header: http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlOtherToken}},
				body:   pieces(), length: -1,
			},
			want: rstTAnswer{Status: http.StatusForbidden}, deadline: "none",
		},
		// Catches a deadline armed before the declared length is judged.
		"error: an announced oversized entity arms no deadline": {
			c:    rstTCase{body: &ctlProbeBody{data: ctlPadded(rstTReadLimit)}, length: rstTReadLimit},
			want: rstTAnswer{Status: http.StatusRequestEntityTooLarge}, deadline: "none",
		},
		// Catches a setter's http.ErrNotSupported taken as a writer without a setter, which would read unbounded.
		"error: a setter that does not support deadlines refuses the entity unread and closes the connection": {
			c: rstTCase{body: pieces(), length: -1}, armErr: http.ErrNotSupported,
			want: rstTAnswer{Status: http.StatusBadRequest, Connection: rstTClose},
		},
		// Catches a failed arm ignored, or answered without closing the connection.
		"error: a setter that fails to arm refuses the entity unread and closes the connection": {
			c: rstTCase{body: pieces(), length: -1}, armErr: errors.New("the connection cannot take a read deadline"),
			want: rstTAnswer{Status: http.StatusBadRequest, Connection: rstTClose},
		},
		// Catches a failed clear ignored, or one that changes the callback's answer.
		"success: a setter that fails to clear closes the connection and keeps the callback's answer": {
			c: rstTCase{body: pieces(), length: -1}, clearErr: errors.New("the connection cannot drop its read deadline"),
			want:     rstTAnswer{Status: http.StatusAccepted, ContentType: rstTJSON, Connection: rstTClose, Body: rstTAccepted, Restarts: []string{rstTCandidate}},
			deadline: "one",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f, r, h := rstTGateway(t, nil)
			log := &rstTLog{}
			w := rstTNewWriter(log)
			setter := rstTDeadlineWriter{rstTWriter: w, armErr: tt.armErr, clearErr: tt.clearErr}
			var rw http.ResponseWriter = setter
			if tt.unwrap {
				rw = rstTUnwrapWriter{inner: setter}
			}
			rstTServe(t, h, rw, log, tt.c)
			rstTCheckAnswer(t, tt.want, rstTObserve(f, r, w))
			events := log.all()
			switch tt.deadline {
			case "one":
				rstTCheckOneDeadline(t, events)
			case "none":
				rstTCheckNoDeadline(t, events)
				rstTCheckUnread(t, tt.c.body)
			default:
				rstTCheckUnread(t, tt.c.body)
			}
		})
	}
}

// rstTCheckOneDeadline fails unless exactly one deadline was armed, as the last deadline call before the first read
// and at most the control body wait (plus the margin) after the setter observed it; no deadline call came between the
// first and the last read; and the last deadline call before the head (or, with no head, the last one) cleared it
// after the last read.
func rstTCheckOneDeadline(t *testing.T, events []rstTEvent) {
	t.Helper()
	kinds := rstTKinds(events)
	first := slices.IndexFunc(events, func(e rstTEvent) bool { return e.kind == "read" })
	last := rstTLastIndex(events, "read")
	if first < 0 {
		t.Fatalf("the entity was never read; events %v", kinds)
	}
	var arms []int
	for i, e := range events {
		if e.kind == "deadline" && !e.deadline.IsZero() {
			arms = append(arms, i)
		}
	}
	if len(arms) != 1 {
		t.Fatalf("%d deadlines were armed; want exactly one; events %v", len(arms), kinds)
	}
	arm := events[arms[0]]
	switch {
	case arms[0] > first:
		t.Errorf("the deadline was armed after the first read; events %v", kinds)
	case rstTLastIndex(events[:first], "deadline") != arms[0]:
		t.Errorf("the last deadline call before the first read is not the arm; events %v", kinds)
	case arm.deadline.After(arm.at.Add(rstTBodyWait + rstTDeadlineMargin)):
		t.Errorf("the deadline is %v after it was set; want at most %v (%v plus a margin of %v)", arm.deadline.Sub(arm.at), rstTBodyWait+rstTDeadlineMargin, rstTBodyWait, rstTDeadlineMargin)
	}
	if slices.ContainsFunc(events[first:last+1], func(e rstTEvent) bool { return e.kind == "deadline" }) {
		t.Errorf("a deadline call came between the first and the last read; events %v", kinds)
	}
	end := len(events)
	if head := slices.IndexFunc(events, func(e rstTEvent) bool { return e.kind == "head" }); head >= 0 {
		end = head
	}
	cleared := rstTLastIndex(events[:end], "deadline")
	if cleared < last || !events[cleared].deadline.IsZero() {
		t.Errorf("the deadline was not cleared after the last read and before any head; events %v", kinds)
	}
}

// rstTCheckNoDeadline fails if a deadline was armed. A call that only clears the deadline arms nothing and is allowed.
func rstTCheckNoDeadline(t *testing.T, events []rstTEvent) {
	t.Helper()
	if slices.ContainsFunc(events, func(e rstTEvent) bool { return e.kind == "deadline" && !e.deadline.IsZero() }) {
		t.Errorf("a deadline was armed for a request answered from its head; events %v", rstTKinds(events))
	}
}

// rstTLastIndex returns the index of the last event of kind, or -1.
func rstTLastIndex(events []rstTEvent, kind string) int {
	for i, e := range slices.Backward(events) {
		if e.kind == kind {
			return i
		}
	}
	return -1
}

// rstTKinds lists the kinds of events, with a cleared deadline shown apart from a set one.
func rstTKinds(events []rstTEvent) []string {
	kinds := make([]string, 0, len(events))
	for _, e := range events {
		if e.kind == "deadline" && e.deadline.IsZero() {
			kinds = append(kinds, "clear")
			continue
		}
		kinds = append(kinds, e.kind)
	}
	return kinds
}

// rstTSource is a worker source that no request of these rows may reach. An Acquire is counted and ends the request,
// so that a relay that tried to reach a worker stops at once instead of pausing between attempts.
type rstTSource struct {
	acquired atomic.Int64
	cancel   context.CancelFunc
}

func (s *rstTSource) Acquire(context.Context, workerlink.Generation) (workerlink.Lease, error) {
	s.acquired.Add(1)
	s.cancel()
	return nil, errors.New("no worker is reachable from this test")
}

// rstTTestNoCallback checks the restart fallback when the dispatcher wraps a lease handler without a Restart
// callback. It answers an authenticated restart with an empty 501 and a refused restart with an empty 403, both
// from the head without reading the body or reaching a worker. The test does not require either layer to own the
// 501. The public serve-shim listener installs a Restart callback and does not use this fallback.
func rstTTestNoCallback(t *testing.T) {
	tests := map[string]struct {
		c    rstTCase
		want rstTAnswer
	}{
		// Catches a dispatcher that, without a callback, answers an authenticated restart in some other way, reads
		// its entity or delivers it to a worker.
		"error: an authenticated restart is an empty 501": {
			c:    rstTCase{body: &ctlProbeBody{data: []byte(rstTCandidate)}, length: int64(len(rstTCandidate))},
			want: rstTAnswer{Status: http.StatusNotImplemented},
		},
		// Catches a dispatcher that, without a callback, lets an unauthenticated restart through to the 501 or to a
		// worker, or reads its entity.
		"error: an unauthenticated restart is an empty 403": {
			c: rstTCase{
				header: http.Header{"Content-Type": {"application/json"}, ctlTokenName: {ctlOtherToken}},
				body:   &ctlProbeBody{data: []byte(rstTCandidate)}, length: int64(len(rstTCandidate)),
			},
			want: rstTAnswer{Status: http.StatusForbidden},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(cancel)
			source := &rstTSource{cancel: cancel}
			leases := ctlNoPanic(t, "NewLeaseRelay", func() ctlGateway {
				h, err := supervisor.NewLeaseRelay(ctlDirectPort, source, ctlToken, "1.2.3", 37, nil, nil)
				return ctlGateway{h, err}
			})
			if leases.err != nil {
				t.Fatalf("NewLeaseRelay: %v", leases.err)
			}
			f := &ctlFixture{}
			o := ctlOptions(f, ctlDirectPort)
			o.Relay = leases.handler
			o.Restart = nil
			h, err := ctlNewGateway(t, o)
			if err != nil {
				t.Fatalf("NewGateway: %v", err)
			}
			w := rstTNewWriter(nil)
			rstTServe(t, rstTWithContext{h, ctx}, w, nil, tt.c)
			got := rstTAnswer{Status: w.status, Body: w.body.String(), Stops: f.stops.Load()}
			rstTCheckAnswer(t, tt.want, got)
			rstTCheckUnread(t, tt.c.body)
			if n := source.acquired.Load(); n != 0 {
				t.Errorf("a worker lease was asked for %d times; want none", n)
			}
		})
	}
}

// rstTWithContext hands every request to h under ctx, so that the row's worker source can end it.
type rstTWithContext struct {
	h   http.Handler
	ctx context.Context
}

func (c rstTWithContext) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.h.ServeHTTP(w, r.WithContext(c.ctx))
}
