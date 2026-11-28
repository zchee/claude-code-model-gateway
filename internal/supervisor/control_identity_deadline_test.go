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
	json "encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
)

// These rows decide how the identity route bounds the read of a chunked entity: the decisions that need no read come
// before any read deadline is armed; then exactly one deadline of at most cidTWait from the request's start is armed
// through the first setter the response writer offers, itself or through the writers it wraps, before the first
// entity read, and cleared when the read ended, whatever its outcome, before the signer is called and before the
// answer's head. A writer whose setter refuses the deadline gets an empty 400 that closes the connection and no read;
// a writer without the setter reads unbounded; a failed clear closes the connection whatever the answer. Every row
// runs in a synctest bubble, so the deadline is observed as a value and a stall ends on the bubble's clock, never by
// waiting.

const (
	// cidTWait is the longest a control entity's read may be bounded for, measured from the request's start.
	cidTWait = 5 * time.Second
	// cidTArmMargin is how much later than the request's start plus cidTWait an armed deadline may lie. The bubble's
	// clock moves only while every goroutine in it is blocked, and nothing between the start and the arming blocks, so
	// no time passes there and the margin is zero.
	cidTArmMargin = 0 * time.Second
	// cidTSlowEnd is how long an entity read without a deadline takes to reach its end: longer than any bound.
	cidTSlowEnd = cidTWait + time.Second
	// cidTNonce and cidTOtherNonce are canonical challenges; every row offers cidTNonce unless the row's point is the
	// challenge itself.
	cidTNonce      = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cidTOtherNonce = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"

	// The events the writers, the entity and the signer log, in the order they happen. Consecutive repeats are logged
	// once; the number of deadlines set is counted separately.
	cidTEventSet      = "set a read deadline"
	cidTEventOuterSet = "set a read deadline on the outer writer"
	cidTEventRead     = "read the entity"
	cidTEventClear    = "clear the read deadline"
	cidTEventSign     = "sign the proof"
	cidTEventHead     = "write the answer's head"

	// What ended a stalled entity.
	cidTEndedByDeadline   = "the dispatcher's read deadline"
	cidTEndedByNoDeadline = "no read deadline"

	// The classes of an answer's body.
	cidTEmptyBody = "empty"
	cidTProofBody = "the proof for the challenge"
)

// cidTError is an error the fixtures return. Its values are constants, and errors.Is matches each only to itself.
type cidTError string

func (e cidTError) Error() string { return string(e) }

const (
	// cidTErrRefused is the error a connection that cannot take a read deadline returns from the setter.
	cidTErrRefused cidTError = "the connection refuses a read deadline"
	// cidTErrClear is the error a connection returns when it cannot remove its read deadline.
	cidTErrClear cidTError = "the connection could not remove its read deadline"
	// cidTErrBroken is a read failure that is not the client's departure.
	cidTErrBroken cidTError = "the entity's framing is broken"
)

// cidTWriter is a response writer that accepts read deadlines, as the public listener's writer does, or refuses them
// as a row asks, and logs every deadline change, every entity read, the signer's call and the writing of the
// answer's head in the order they happen. It holds its recorder as a field, not embedded, so that no method of the
// recorder can write the head without passing through WriteHeader.
type cidTWriter struct {
	rec      *httptest.ResponseRecorder
	armErr   error
	clearErr error

	mu        sync.Mutex
	deadline  time.Time
	changed   chan struct{}
	deadlines []time.Time
	// outerDeadlines holds every nonzero deadline offered to a refusing outer setter that wraps this writer.
	outerDeadlines []time.Time
	events         []string
	head           bool
	status         int
	headClose      bool
}

func cidTNewWriter(armErr, clearErr error) *cidTWriter {
	return &cidTWriter{rec: httptest.NewRecorder(), armErr: armErr, clearErr: clearErr, changed: make(chan struct{})}
}

// logLocked appends event unless it repeats the last one; the caller holds mu.
func (w *cidTWriter) logLocked(event string) {
	if n := len(w.events); n > 0 && w.events[n-1] == event {
		return
	}
	w.events = append(w.events, event)
}

func (w *cidTWriter) log(event string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.logLocked(event)
}

func (w *cidTWriter) Header() http.Header { return w.rec.Header() }

// WriteHeader logs the head and keeps whether the header, as it is when the head is written, closes the connection.
func (w *cidTWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.head {
		return
	}
	w.head, w.status = true, code
	w.headClose = cidTHasCloseToken(w.rec.Header())
	w.logLocked(cidTEventHead)
	w.rec.WriteHeader(code)
}

func (w *cidTWriter) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.rec.Write(p)
}

// SetReadDeadline logs the change and applies it unless the row refuses it: a nonzero deadline is refused with armErr,
// the zero time with clearErr. A refused change leaves the deadline in force as it was.
func (w *cidTWriter) SetReadDeadline(d time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if d.IsZero() {
		w.logLocked(cidTEventClear)
		if w.clearErr != nil {
			return w.clearErr
		}
	} else {
		w.deadlines = append(w.deadlines, d)
		w.logLocked(cidTEventSet)
		if w.armErr != nil {
			return w.armErr
		}
	}
	w.deadline = d
	close(w.changed)
	w.changed = make(chan struct{})
	return nil
}

func (w *cidTWriter) current() (time.Time, <-chan struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.deadline, w.changed
}

// cidTHasCloseToken reports whether any Connection field of h lists the close option, as a comma-separated token
// compared without regard to case.
func cidTHasCloseToken(h http.Header) bool {
	for _, value := range h.Values("Connection") {
		for token := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "close") {
				return true
			}
		}
	}
	return false
}

// cidTHidden passes the answer through to the writer it holds without offering a read deadline setter or any way to
// reach one: a writer without the capability, as a direct test writer is.
type cidTHidden struct{ inner http.ResponseWriter }

func (h cidTHidden) Header() http.Header         { return h.inner.Header() }
func (h cidTHidden) WriteHeader(code int)        { h.inner.WriteHeader(code) }
func (h cidTHidden) Write(p []byte) (int, error) { return h.inner.Write(p) }

// cidTWrapped hides the setter as cidTHidden does but hands out the writer it wraps through Unwrap, as a middleware's
// writer does for http.ResponseController.
type cidTWrapped struct{ cidTHidden }

func (w cidTWrapped) Unwrap() http.ResponseWriter { return w.inner }

// cidTRefusingOuter wraps a writer that accepts read deadlines and has a setter of its own that refuses every one
// with err. http.ResponseController uses the outer setter and never looks inside, so the refusal is final. Every
// nonzero deadline offered to it is recorded with the wrapped writer.
type cidTRefusingOuter struct {
	cidTWrapped
	log *cidTWriter
	err error
}

func (o cidTRefusingOuter) SetReadDeadline(d time.Time) error {
	o.log.mu.Lock()
	defer o.log.mu.Unlock()
	if d.IsZero() {
		o.log.logLocked(cidTEventClear)
	} else {
		o.log.outerDeadlines = append(o.log.outerDeadlines, d)
		o.log.logLocked(cidTEventOuterSet)
	}
	return o.err
}

// cidTBody is an identity entity. It hands out data, with the end in the same read as the last byte when
// endWithLast is set, and then ends, fails with fail, ends after slowEnd on the bubble's clock, or stalls until the
// writer's read deadline passes and then fails as a connection read does at its deadline. It logs every read with
// the writer, and records the deadline in force at its first read, what ended a stall and when.
type cidTBody struct {
	w           *cidTWriter
	data        []byte
	complete    bool
	endWithLast bool
	fail        error
	slowEnd     time.Duration

	off        int
	read       bool
	atFirst    time.Time
	stallEnded string
	endedAt    time.Time
}

func (b *cidTBody) Read(p []byte) (int, error) {
	b.w.log(cidTEventRead)
	if !b.read {
		b.read = true
		b.atFirst, _ = b.w.current()
	}
	if b.off < len(b.data) {
		n := copy(p, b.data[b.off:])
		b.off += n
		if b.off == len(b.data) && b.endWithLast {
			return n, io.EOF
		}
		return n, nil
	}
	switch {
	case b.fail != nil:
		return 0, b.fail
	case b.complete:
		if b.slowEnd > 0 {
			time.Sleep(b.slowEnd)
			b.slowEnd = 0
		}
		return 0, io.EOF
	}
	for {
		d, changed := b.w.current()
		if !d.IsZero() && !time.Now().Before(d) {
			b.stallEnded, b.endedAt = cidTEndedByDeadline, time.Now()
			return 0, &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
		}
		wait := rdStallFallback
		if !d.IsZero() {
			wait = time.Until(d)
		}
		timer := time.NewTimer(wait)
		select {
		case <-changed:
			timer.Stop()
		case <-timer.C:
			if d.IsZero() {
				b.stallEnded, b.endedAt = cidTEndedByNoDeadline, time.Now()
				return 0, errRdStalled
			}
		}
	}
}

func (*cidTBody) Close() error { return nil }

// cidTAnswerOf classifies an answer's body: empty, the verifying proof for cidTNonce with exactly its two members, or
// anything else, quoted.
func cidTAnswerOf(body []byte) string {
	if len(body) == 0 {
		return cidTEmptyBody
	}
	var answer ctlIdentityAnswer
	if err := json.Unmarshal(body, &answer, json.RejectUnknownMembers(true)); err == nil && answer.Generation == ctlGeneration &&
		controlauth.VerifySupervisorIdentity(ctlToken, cidTNonce, ctlGeneration, answer.Proof) {
		return cidTProofBody
	}
	return fmt.Sprintf("other: %q", body)
}

// cidTWithin reports whether d lies after start and no later than start plus cidTWait and cidTArmMargin.
func cidTWithin(d, start time.Time) bool {
	return d.After(start) && !d.After(start.Add(cidTWait+cidTArmMargin))
}

// TestControlIdentityBoundsItsBodyRead decides how the identity route bounds the read of its entity: which requests
// are decided before a read deadline is armed, the one bound and its place before the first read, the clear before
// the signer and the head on every outcome, the answer to a stalled, failed or departed entity, to a refused deadline
// and to a failed clear, and that a writer without a deadline setter is read without one.
func TestControlIdentityBoundsItsBodyRead(t *testing.T) {
	type outcome struct {
		// Events is the log of deadline changes, entity reads, the signer's call and the head, consecutive repeats
		// once.
		Events []string
		// Arms is the number of nonzero read deadlines set on the writer that accepts them, refused ones included, and
		// OuterArms the number offered to a refusing outer setter that wraps it.
		Arms      int
		OuterArms int
		// DeadlineBeyondWait records a deadline set, on either writer, that does not lie after the request's start and
		// within cidTWait of it.
		DeadlineBeyondWait bool
		// DeadlineAtFirstRead records that a deadline within the bound was in force at the entity's first read.
		DeadlineAtFirstRead bool
		// StallEnded is what ended a stalled entity, and StallEndedWithinWait that it ended within the bound.
		StallEnded           string
		StallEndedWithinWait bool
		// Status is the status of the answer's head, zero when no head was written; Close records that the head
		// lists the close option in Connection.
		Status int
		Close  bool
		Answer string
		Signed int
	}
	// The writers a row can hand the dispatcher.
	const (
		deadlineWriter = "a writer with a read deadline setter"
		wrappedTwice   = "two wrapping writers over one with a read deadline setter"
		plainWriter    = "a writer without a read deadline setter"
		refusingOuter  = "a refusing setter wrapping an accepting writer"
	)
	nonce := http.Header{ctlNonceName: {cidTNonce}}
	tests := map[string]struct {
		method string
		host   string
		header http.Header
		data   string
		// complete reports whether the entity ends after data; otherwise it stalls unless fail is set.
		complete    bool
		endWithLast bool
		fail        error
		slowEnd     time.Duration
		// length is the declared length; -1 is a chunked entity.
		length   int64
		writer   string
		armErr   error
		clearErr error
		// outerErr is what a refusing outer setter returns.
		outerErr error
		// ignoreClears drops the clears from the log: the bound does not say whether a refused deadline is followed
		// by a clear, only that the entity is not read.
		ignoreClears bool
		// closeUndecided drops Connection from the comparison: no rule of the bound decides it for this answer, and
		// for an entity that was not read to its end the public listener closes the connection itself.
		closeUndecided bool
		want           outcome
	}{
		// Catches a dispatcher that reads the identity entity without a deadline (the stall then runs until the
		// fallback), one that arms the request head's much longer wait, one that arms only after the first read,
		// one that arms twice, one that takes the timeout for a departure and answers nothing, and one that never
		// clears.
		"error: a chunked entity that stalls ends at the dispatcher's read deadline with an empty 400": {
			header: nonce, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventRead, cidTEventClear, cidTEventHead},
				Arms:   1, DeadlineAtFirstRead: true,
				StallEnded: cidTEndedByDeadline, StallEndedWithinWait: true,
				Status: http.StatusBadRequest, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that looks for the setter on the writer itself only, or one level of Unwrap only,
		// and not through every writer it wraps, as http.ResponseController does.
		"error: a stall behind two wrapping writers still ends at the read deadline set through Unwrap": {
			header: nonce, length: -1, writer: wrappedTwice, closeUndecided: true,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventRead, cidTEventClear, cidTEventHead},
				Arms:   1, DeadlineAtFirstRead: true,
				StallEnded: cidTEndedByDeadline, StallEndedWithinWait: true,
				Status: http.StatusBadRequest, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that does not arm before the read of a well-formed entity, that arms twice, that
		// never clears, that keeps the deadline through the signer, that clears only after the head is written,
		// or that closes the connection after every bounded read.
		"success: an empty chunked entity is read under the deadline, which is cleared before the signer and the head": {
			header: nonce, complete: true, length: -1, writer: deadlineWriter,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventRead, cidTEventClear, cidTEventSign, cidTEventHead},
				Arms:   1, DeadlineAtFirstRead: true,
				Status: http.StatusOK, Answer: cidTProofBody, Signed: 1,
			},
		},
		// Catches a dispatcher that clears only on success, or after the refusal's head.
		"error: a nonempty chunked entity is read under the deadline, which is cleared before the 400's head": {
			header: nonce, data: "x", complete: true, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventRead, cidTEventClear, cidTEventHead},
				Arms:   1, DeadlineAtFirstRead: true,
				Status: http.StatusBadRequest, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that treats a writer without the setter as one that refused the deadline, and one
		// that bounds such a writer's read by a timer of its own: the entity ends later than any bound.
		"success: a writer without a read deadline setter reads a slow entity unbounded and gets the proof": {
			header: nonce, complete: true, slowEnd: cidTSlowEnd, length: -1, writer: plainWriter,
			want: outcome{
				Events: []string{cidTEventRead, cidTEventSign, cidTEventHead},
				Status: http.StatusOK, Answer: cidTProofBody, Signed: 1,
			},
		},
		// Catches a dispatcher that takes http.ErrNotSupported from the setter for the absence of the setter and reads
		// unbounded, that ignores the error and reads, that returns without an answer, or that answers without closing
		// the connection.
		"error: a setter that returns http.ErrNotSupported gets an empty 400 that closes the connection, without a read": {
			header: nonce, complete: true, length: -1, writer: deadlineWriter, armErr: http.ErrNotSupported, ignoreClears: true,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventHead},
				Arms:   1,
				Status: http.StatusBadRequest, Close: true, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that ignores the setter's error and reads, that returns without an answer, or that
		// answers without closing the connection.
		"error: a setter that returns another error gets an empty 400 that closes the connection, without a read": {
			header: nonce, complete: true, length: -1, writer: deadlineWriter, armErr: cidTErrRefused, ignoreClears: true,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventHead},
				Arms:   1,
				Status: http.StatusBadRequest, Close: true, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that unwraps to the innermost setter before it tries the writer's own, and so arms
		// and reads through the inner writer after the outer setter refused, and one that offers the refusing outer
		// setter the deadline again before it answers.
		"error: an outer setter's refusal is final although the writer it wraps accepts deadlines": {
			header: nonce, complete: true, length: -1, writer: refusingOuter, outerErr: cidTErrRefused, ignoreClears: true,
			want: outcome{
				Events:    []string{cidTEventOuterSet, cidTEventHead},
				OuterArms: 1,
				Status:    http.StatusBadRequest, Close: true, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that takes http.ErrNotSupported from an outer setter as leave to unwrap and arm the
		// writer it wraps, and then reads the entity it must refuse.
		"error: an outer setter's http.ErrNotSupported is final although the writer it wraps accepts deadlines": {
			header: nonce, complete: true, length: -1, writer: refusingOuter, outerErr: http.ErrNotSupported, ignoreClears: true,
			want: outcome{
				Events:    []string{cidTEventOuterSet, cidTEventHead},
				OuterArms: 1,
				Status:    http.StatusBadRequest, Close: true, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that ignores a failed clear and leaves the connection reusable with a read deadline
		// still in force.
		"error: a failed clear closes the connection after the proof": {
			header: nonce, complete: true, length: -1, writer: deadlineWriter, clearErr: cidTErrClear,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventRead, cidTEventClear, cidTEventSign, cidTEventHead},
				Arms:   1, DeadlineAtFirstRead: true,
				Status: http.StatusOK, Close: true, Answer: cidTProofBody, Signed: 1,
			},
		},
		// Catches a dispatcher that closes the connection after a failed clear only when it answers with the proof.
		"error: a failed clear closes the connection after the 400 for a nonempty entity": {
			header: nonce, data: "x", complete: true, endWithLast: true, length: -1, writer: deadlineWriter, clearErr: cidTErrClear,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventRead, cidTEventClear, cidTEventHead},
				Arms:   1, DeadlineAtFirstRead: true,
				Status: http.StatusBadRequest, Close: true, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that answers a departed client, and one that clears only after an end, a byte or a
		// timeout.
		"error: a client that departs inside the entity gets no answer, and the deadline is cleared": {
			header: nonce, fail: io.ErrUnexpectedEOF, length: -1, writer: deadlineWriter,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventRead, cidTEventClear},
				Arms:   1, DeadlineAtFirstRead: true,
				Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that clears only after an end, a byte or a timeout, and one that takes every read
		// failure for a departure.
		"error: an entity whose read fails gets an empty 400, and the deadline is cleared before its head": {
			header: nonce, fail: cidTErrBroken, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{
				Events: []string{cidTEventSet, cidTEventRead, cidTEventClear, cidTEventHead},
				Arms:   1, DeadlineAtFirstRead: true,
				Status: http.StatusBadRequest, Answer: cidTEmptyBody,
			},
		},
		// Catches a dispatcher that arms before it judges a declared length.
		"error: a declared positive length is refused without a deadline and without a read": {
			header: nonce, data: "{}", complete: true, length: 2, writer: deadlineWriter, closeUndecided: true,
			want: outcome{Events: []string{cidTEventHead}, Status: http.StatusBadRequest, Answer: cidTEmptyBody},
		},
		// Catches a dispatcher that arms before it judges a declared length.
		"success: a declared zero length is answered without a deadline and without a read": {
			header: nonce, complete: true, length: 0, writer: deadlineWriter,
			want: outcome{Events: []string{cidTEventSign, cidTEventHead}, Status: http.StatusOK, Answer: cidTProofBody, Signed: 1},
		},
		// The rows below catch a dispatcher that arms before the decisions that need no read.
		"error: a wrong method is refused without a deadline and without a read": {
			method: http.MethodPost, header: nonce, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{Events: []string{cidTEventHead}, Status: http.StatusForbidden, Answer: cidTEmptyBody},
		},
		"error: the name localhost as Host is refused without a deadline and without a read": {
			host: "localhost:18764", header: nonce, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{Events: []string{cidTEventHead}, Status: http.StatusForbidden, Answer: cidTEmptyBody},
		},
		"error: an Origin is refused without a deadline and without a read": {
			header: http.Header{ctlNonceName: {cidTNonce}, "Origin": {"http://127.0.0.1:18764"}}, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{Events: []string{cidTEventHead}, Status: http.StatusForbidden, Answer: cidTEmptyBody},
		},
		"error: an offered control token is refused without a deadline and without a read": {
			header: http.Header{ctlNonceName: {cidTNonce}, ctlTokenName: {ctlToken}}, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{Events: []string{cidTEventHead}, Status: http.StatusForbidden, Answer: cidTEmptyBody},
		},
		"error: an absent challenge is refused without a deadline and without a read": {
			header: http.Header{}, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{Events: []string{cidTEventHead}, Status: http.StatusBadRequest, Answer: cidTEmptyBody},
		},
		"error: a malformed challenge is refused without a deadline and without a read": {
			header: http.Header{ctlNonceName: {strings.ToUpper(cidTNonce)}}, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{Events: []string{cidTEventHead}, Status: http.StatusBadRequest, Answer: cidTEmptyBody},
		},
		// The entity is complete and empty, so a dispatcher that judges the repetition only after the read reaches
		// its own 400 after arming and reading.
		"error: a repeated challenge is refused without a deadline and without a read": {
			header: http.Header{ctlNonceName: {cidTNonce, cidTOtherNonce}}, complete: true, length: -1, writer: deadlineWriter, closeUndecided: true,
			want: outcome{Events: []string{cidTEventHead}, Status: http.StatusBadRequest, Answer: cidTEmptyBody},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := cidTNewWriter(tc.armErr, tc.clearErr)
				f := &ctlFixture{}
				o := ctlOptions(f, ctlDirectPort)
				sign := o.SignIdentity
				o.SignIdentity = func(token, nonce, generation string) (string, error) {
					w.log(cidTEventSign)
					return sign(token, nonce, generation)
				}
				h, err := ctlNewGateway(t, o)
				if err != nil {
					t.Fatalf("NewGateway: %v", err)
				}
				var served http.ResponseWriter
				switch tc.writer {
				case deadlineWriter:
					served = w
				case wrappedTwice:
					served = cidTWrapped{cidTHidden{cidTWrapped{cidTHidden{w}}}}
				case plainWriter:
					served = cidTHidden{w}
				case refusingOuter:
					served = cidTRefusingOuter{cidTWrapped: cidTWrapped{cidTHidden{w}}, log: w, err: tc.outerErr}
				default:
					t.Fatalf("unknown writer %q", tc.writer)
				}
				body := &cidTBody{w: w, data: []byte(tc.data), complete: tc.complete, endWithLast: tc.endWithLast, fail: tc.fail, slowEnd: tc.slowEnd}
				method := tc.method
				if method == "" {
					method = http.MethodGet
				}
				req := ctlDirectRequest(t, method, "/internal/identity", tc.header.Clone(), body, tc.length)
				if tc.host != "" {
					req.Host = tc.host
				}
				start := time.Now()
				ctlNoPanic(t, "ServeHTTP", func() struct{} {
					h.ServeHTTP(served, req)
					return struct{}{}
				})

				w.mu.Lock()
				events := slices.Clone(w.events)
				deadlines := slices.Clone(w.deadlines)
				outerDeadlines := slices.Clone(w.outerDeadlines)
				status, closes := w.status, w.headClose
				w.mu.Unlock()
				if tc.ignoreClears {
					events = slices.Compact(slices.DeleteFunc(events, func(e string) bool { return e == cidTEventClear }))
				}
				got := outcome{
					Events:    events,
					Arms:      len(deadlines),
					OuterArms: len(outerDeadlines),
					DeadlineBeyondWait: slices.ContainsFunc(slices.Concat(deadlines, outerDeadlines), func(d time.Time) bool {
						return !cidTWithin(d, start)
					}),
					DeadlineAtFirstRead:  cidTWithin(body.atFirst, start),
					StallEnded:           body.stallEnded,
					StallEndedWithinWait: !body.endedAt.IsZero() && !body.endedAt.After(start.Add(cidTWait+cidTArmMargin)),
					Status:               status,
					Close:                closes,
					Answer:               cidTAnswerOf(w.rec.Body.Bytes()),
					Signed:               len(f.signatures()),
				}
				if tc.closeUndecided {
					got.Close = false
				}
				if diff := gocmp.Diff(tc.want, got); diff != "" {
					t.Errorf("identity entity read (-want +got):\n%s", diff)
				}
				if n := f.relays.Load() + f.stops.Load(); n != 0 {
					t.Errorf("the identity request reached the relay or the stop action %d times", n)
				}
			})
		})
	}
}
