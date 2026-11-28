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
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor/relay"
)

// TestRelayWorkerLegFramingAndClientClose checks the buffered worker leg on the wire and the client connection around
// it, through the production lease relay. The relay writes the request line byte for byte, the lease's authority as
// Host and its own Content-Length for the decoded body; it drops the client's framing, trailer declaration, Expect and
// keep-alive fields, and asks the worker to close with Connection: close. A relayed answer says Connection: close to
// the client whatever the client asked for, and the connection then ends with an end of file: a request pipelined
// behind it is never delivered. An answer the supervisor generates itself follows its own policy: a refusal of a
// bodyless request keeps the connection, and the request pipelined behind it is relayed. Every answer is read to its
// framed end.
func TestRelayWorkerLegFramingAndClientClose(t *testing.T) {
	const again = "GET /again HTTP/1.1\r\nHost: {own}\r\n\r\n"
	tests := map[string]struct {
		// head and body are the first request; the pipelined request follows it in the same write.
		head, body string
		// wantStatuses are the client's answers in order, interim ones included; wantCloses says, per answer, whether
		// its head said Connection: close; wantBodies are their bodies.
		wantStatuses []int
		wantCloses   []bool
		wantBodies   []string
		wantLegs     []srv2TLeg
	}{
		"success: chunked body with a trailer declaration and keep-alive fields": {
			head:         "POST /v1/messages?beta=1 HTTP/1.1\r\nHost: {own}\r\nConnection: keep-alive\r\nKeep-Alive: timeout=5\r\nTrailer: X-Sum\r\nTransfer-Encoding: chunked\r\nX-Custom: kept\r\n\r\n",
			body:         "2\r\n{}\r\n3\r\nabc\r\n0\r\nX-Sum: 1\r\n\r\n",
			wantStatuses: []int{200},
			wantCloses:   []bool{true},
			wantBodies:   []string{"POST /v1/messages?beta=1 HTTP/1.1"},
			wantLegs: []srv2TLeg{{
				RequestLine: "POST /v1/messages?beta=1 HTTP/1.1",
				Fields:      map[string][]string{"host": {srv2TLeaseAuthority}, "x-custom": {"kept"}, "content-length": {"5"}, "connection": {"close"}},
				Body:        "{}abc",
			}},
		},
		"success: expect-continue body with a length": {
			head:         "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nExpect: 100-continue\r\nContent-Length: 2\r\nX-Custom: kept\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{100, 200},
			wantCloses:   []bool{false, true},
			wantBodies:   []string{"", "POST /v1/messages HTTP/1.1"},
			wantLegs: []srv2TLeg{{
				RequestLine: "POST /v1/messages HTTP/1.1",
				Fields:      map[string][]string{"host": {srv2TLeaseAuthority}, "x-custom": {"kept"}, "content-length": {"2"}, "connection": {"close"}},
				Body:        "{}",
			}},
		},
		"success: PUT with a keep-alive field": {
			head:         "PUT /v1/messages HTTP/1.1\r\nHost: {own}\r\nKeep-Alive: timeout=5, max=9\r\nContent-Length: 3\r\nX-Custom: kept\r\n\r\n",
			body:         "abc",
			wantStatuses: []int{200},
			wantCloses:   []bool{true},
			wantBodies:   []string{"PUT /v1/messages HTTP/1.1"},
			wantLegs: []srv2TLeg{{
				RequestLine: "PUT /v1/messages HTTP/1.1",
				Fields:      map[string][]string{"host": {srv2TLeaseAuthority}, "x-custom": {"kept"}, "content-length": {"3"}, "connection": {"close"}},
				Body:        "abc",
			}},
		},
		"success: bodyless GET asking for keep-alive": {
			head:         "GET /v1/models HTTP/1.1\r\nHost: {own}\r\nConnection: keep-alive\r\nX-Custom: kept\r\n\r\n",
			wantStatuses: []int{200},
			wantCloses:   []bool{true},
			wantBodies:   []string{"GET /v1/models HTTP/1.1"},
			wantLegs: []srv2TLeg{{
				RequestLine: "GET /v1/models HTTP/1.1",
				Fields:      map[string][]string{"host": {srv2TLeaseAuthority}, "x-custom": {"kept"}, "connection": {"close"}},
				Body:        "",
			}},
		},
		"success: HTTP/1.0 request asking for keep-alive": {
			head:         "POST /v1/messages HTTP/1.0\r\nHost: {own}\r\nConnection: keep-alive\r\nKeep-Alive: timeout=5\r\nContent-Length: 2\r\nX-Custom: kept\r\n\r\n",
			body:         "{}",
			wantStatuses: []int{200},
			wantCloses:   []bool{true},
			wantBodies:   []string{"POST /v1/messages HTTP/1.1"},
			wantLegs: []srv2TLeg{{
				RequestLine: "POST /v1/messages HTTP/1.1",
				Fields:      map[string][]string{"host": {srv2TLeaseAuthority}, "x-custom": {"kept"}, "content-length": {"2"}, "connection": {"close"}},
				Body:        "{}",
			}},
		},
		"success: a supervisor refusal keeps the connection and the pipelined request is relayed": {
			head:         "GET /v1/models HTTP/1.1\r\nHost: example.test\r\n\r\n",
			wantStatuses: []int{403, 200},
			wantCloses:   []bool{false, true},
			wantBodies:   []string{"", "GET /again HTTP/1.1"},
			wantLegs: []srv2TLeg{{
				RequestLine: "GET /again HTTP/1.1",
				Fields:      map[string][]string{"host": {srv2TLeaseAuthority}, "connection": {"close"}},
				Body:        "",
			}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srv2TRow(t, func(t *testing.T) {
				wire := srv2TStartWire(t, &srv2THooks{}, srv2TEcho)
				client, _ := wire.dial(t)
				srv2TWriteAll(t, client, srv2TExpand(tt.head+tt.body+again, wire.own))
				data, end := srv2TReadToEnd(t, client)
				method, _, _ := strings.Cut(tt.head, " ")
				answers, rest := srv2TParse(data, method)
				closes := make([]bool, 0, len(answers))
				bodies := make([]string, 0, len(answers))
				completes := make([]bool, 0, len(answers))
				for _, a := range answers {
					closes = append(closes, a.Close)
					bodies = append(bodies, a.Body)
					completes = append(completes, a.Complete)
				}
				wantCompletes := make([]bool, len(tt.wantStatuses))
				for i := range wantCompletes {
					wantCompletes[i] = true
				}
				got := []any{srv2TStatuses(answers), closes, bodies, completes, rest, end}
				want := []any{tt.wantStatuses, tt.wantCloses, tt.wantBodies, wantCompletes, 0, srv2TEOF}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("statuses, Connection: close, bodies, complete framing, bytes after the answers, end of the connection (-want +got):\n%s", diff)
				}
				if err := wire.serving.stop(); err != nil {
					t.Errorf("Serve: %v", err)
				}
				if diff := gocmp.Diff(tt.wantLegs, wire.worker.recorded()); diff != "" {
					t.Errorf("worker legs on the wire (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(int32(len(tt.wantLegs)), wire.source.acquires.Load()); diff != "" {
					t.Errorf("lease requests (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// srv2TUpload writes an upload body: size bytes, framed by a length or, when chunked is set, in chunks of at most 1 MiB
// followed by the chunked body's end. The last piece and everything after it go out in one write, so that the bytes
// that follow the one past the relay's bound are queued together with it.
func srv2TUpload(w io.Writer, size int, chunked bool) error {
	chunk := bytes.Repeat([]byte("o"), 1<<20)
	for sent := 0; sent < size; {
		piece := chunk[:min(len(chunk), size-sent)]
		sent += len(piece)
		var out []byte
		if chunked {
			out = fmt.Appendf(out, "%x\r\n", len(piece))
		}
		out = append(out, piece...)
		if chunked {
			out = append(out, "\r\n"...)
			if sent == size {
				out = append(out, "0\r\n\r\n"...)
			}
		}
		if _, err := w.Write(out); err != nil {
			return err
		}
	}
	return nil
}

// srv2TUploadLength is the number of bytes srv2TUpload writes for size and chunked.
func srv2TUploadLength(size int, chunked bool) int {
	if !chunked {
		return size
	}
	n := len("0\r\n\r\n")
	for sent := 0; sent < size; {
		piece := min(1<<20, size-sent)
		n += len(strconv.FormatInt(int64(piece), 16)) + 2 + piece + 2
		sent += piece
	}
	return n
}

// srv2TTeardown is what the listener did with an accepted connection after the handler returned, judged from
// deadline values and the order of events alone, never from a clock. bound separates the two kinds of read deadline
// the listener may apply after the return: a nonzero deadline before bound only ends a read at once; any other nonzero
// deadline is a linger deadline. A half-close is not judged: alone it is no linger.
type srv2TTeardown struct {
	// Returned and Closed report the handler's return and the completion of the listener's close after it.
	Returned, Closed bool
	// DrainCompleted reports that the handler read the request body to its framed end, a bare io.EOF, and returned
	// without a panic.
	DrainCompleted bool
	// LingerDeadline reports a nonzero read deadline applied after the return that is not before bound.
	LingerDeadline bool
	// ExtraReads counts the reads that are no departure watch. Without a body read to its framed end, every read begun
	// after the return counts. After such an end, every read still open at that end or begun later counts, less one
	// departure watch: when the reads outstanding while the handler was held at that end are known (the virtual clock),
	// only one of those, by its own sequence number, that returned no byte; otherwise (the real socket) the first such
	// read that returned no byte and that an unblocking deadline ended, which the trace cannot tell from a fresh read
	// begun after the return.
	ExtraReads int
	// ClosedLast reports that nothing happened on the connection after its close completed.
	ClosedLast bool
}

// srv2TUnblocking reports whether d is a deadline that ends a read at once: nonzero and before bound.
func srv2TUnblocking(d, bound time.Time) bool {
	return !d.IsZero() && d.Before(bound)
}

// srv2TTeardownOf inspects every event from the handler's return to the completion of the close, and returns the
// indices of those two events (-1 when absent). held lists the reads outstanding while the handler was held at the
// body's framed end, nil when the handler was not held.
func srv2TTeardownOf(events []srv2TEvent, bound time.Time, held []int64) (srv2TTeardown, int, int) {
	var td srv2TTeardown
	returned := slices.IndexFunc(events, func(e srv2TEvent) bool { return e.kind == srv2THandlerReturned })
	if returned < 0 {
		return td, -1, -1
	}
	td.Returned = true
	closed := -1
	for i := returned + 1; i < len(events); i++ {
		if events[i].kind == srv2TClosed {
			closed = i
			break
		}
	}
	if closed < 0 {
		return td, returned, -1
	}
	td.Closed, td.ClosedLast = true, closed == len(events)-1
	ended := slices.IndexFunc(events, func(e srv2TEvent) bool { return e.kind == srv2TBodyEnded })
	td.DrainCompleted = ended >= 0 && ended < returned && !events[returned].panicked
	for _, e := range events[returned+1 : closed] {
		if e.kind == srv2TDeadline && !e.deadline.IsZero() && !e.deadline.Before(bound) {
			td.LingerDeadline = true
		}
	}
	if ended < 0 {
		for _, e := range events[returned+1 : closed] {
			if e.kind == srv2TReadBegan {
				td.ExtraReads++
			}
		}
		return td, returned, closed
	}
	watch := false
	for i, e := range events[:closed] {
		if e.kind != srv2TReadBegan {
			continue
		}
		end := slices.IndexFunc(events[i+1:], func(x srv2TEvent) bool { return x.kind == srv2TReadEnded && x.begin == e.seq })
		if end >= 0 {
			end += i + 1
		}
		if end >= 0 && end < ended {
			continue
		}
		// The read is open at the body's end or begins after it.
		var cut bool
		if held != nil {
			cut = end >= 0 && events[end].n == 0 && slices.Contains(held, e.seq)
		} else {
			cut = end >= 0 && events[end].n == 0 && (srv2TUnblocking(e.inForce, bound) ||
				slices.ContainsFunc(events[i+1:end], func(x srv2TEvent) bool { return x.kind == srv2TDeadline && srv2TUnblocking(x.deadline, bound) }))
		}
		if cut && !watch {
			watch = true
			continue
		}
		td.ExtraReads++
	}
	return td, returned, closed
}

// srv2TGraceApplied returns the first nonzero read deadline the handler requested and whether the listener applied
// exactly that deadline to the connection before the handler returned (returned is the index of the return, -1 for
// none).
func srv2TGraceApplied(events []srv2TEvent, requested []time.Time, returned int) (time.Time, bool) {
	i := slices.IndexFunc(requested, func(d time.Time) bool { return !d.IsZero() })
	if i < 0 {
		return time.Time{}, false
	}
	grace := requested[i]
	before := events
	if returned >= 0 {
		before = events[:returned]
	}
	return grace, slices.ContainsFunc(before, func(e srv2TEvent) bool { return e.kind == srv2TDeadline && e.deadline.Equal(grace) })
}

// srv2TReadAfterAnswer reports whether the listener began a read after both the handler's return and the write that
// completed the head of the answer whose status line starts with status, found in everything written however the
// writes split it, under a nonzero read deadline that the listener applied after the return. The return and the
// refusal are not ordered against each other.
func srv2TReadAfterAnswer(events []srv2TEvent, written []byte, returned int, status string) bool {
	pos := bytes.Index(written, []byte(status))
	if returned < 0 || pos < 0 {
		return false
	}
	end := bytes.Index(written[pos:], []byte("\r\n\r\n"))
	if end < 0 {
		return false
	}
	last := pos + end + 3
	answered := slices.IndexFunc(events, func(e srv2TEvent) bool { return e.kind == srv2TWrote && e.offset <= last && last < e.offset+e.n })
	if answered < 0 {
		return false
	}
	for i := max(answered, returned) + 1; i < len(events); i++ {
		e := events[i]
		if e.kind != srv2TReadBegan || e.inForce.IsZero() {
			continue
		}
		if slices.ContainsFunc(events[returned+1:i], func(x srv2TEvent) bool { return x.kind == srv2TDeadline && x.deadline.Equal(e.inForce) }) {
			return true
		}
	}
	return false
}

// srv2TOversizeWire is what TestOversizeRefusalEndsWithoutALinger judges of one row.
type srv2TOversizeWire struct {
	Answers    []srv2TAnswer
	BytesAfter int
	// End is how the client's read ended.
	End       srv2TEnd
	WriterErr string
	// GraceApplied reports that the listener applied exactly the read deadline the relay requested, before the
	// handler returned.
	GraceApplied bool
	Teardown     srv2TTeardown
	// ControlRead reports a read after the handler's return and its 403, under a deadline applied after the return.
	ControlRead bool
}

// TestOversizeRefusalEndsWithoutALinger checks, on a real accepted socket, the teardown of a connection whose upload
// the relay refuses as larger than its bound. The 413 is flushed and the relay reads on under its own read deadline,
// the oversize grace; the listener applies exactly the deadline the relay requested, before the handler returns.
// Whether the upload ends within that grace or is still running when it ends, the listener then starts no linger of
// its own: after the handler's return it applies no nonzero read deadline that is not before the grace, and it begins
// no read other than the departure watch it started at the body's end, which reads nothing and which the listener
// stops with a deadline before the grace; after a stalled upload there is no watch and no read at all. Nothing happens
// on the socket after the close. Every verdict is taken from deadline values and the order of the socket's events,
// never from a clock; how long the grace lasts is decided on a virtual clock by
// TestOversizeRefusalEndsWithoutALingerOnAVirtualClock. Whether a queued tail reaches the drain before the grace ends
// is up to the network here, so the end of file, the answer alone and the writer's success are claimed only when the
// drain is observed to complete: the body read to its framed end and the handler's return without a panic. The socket's
// trace cannot tell the departure watch, whose read may begin after the return, from one fresh zero-byte read begun
// after the return and cut by a past deadline; this test does not decide that case, the virtual clock does. A closing
// answer of another kind, a refusal whose declared body was never read, still lingers after its answer; it is the
// control that shows the observation sees a linger.
func TestOversizeRefusalEndsWithoutALinger(t *testing.T) {
	tests := map[string]struct {
		head string
		// size is the length of the body the client sends; chunked frames it in chunks.
		size    int
		chunked bool
		// completes marks an upload whose drain can complete within the grace; control marks the other refusal.
		completes, control bool
		want               srv2TOversizeWire
	}{
		"error: a declared oversize upload whose tail is queued is closed without a linger": {
			head:      fmt.Sprintf("POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: %d\r\n\r\n", relay.BodyLimit+11),
			size:      relay.BodyLimit + 11,
			completes: true,
			want: srv2TOversizeWire{
				Answers:      []srv2TAnswer{{Status: 413, Close: true, Fields: map[string]string{"Content-Length": "0", "X-Should-Retry": "false"}, Complete: true}},
				End:          srv2TEOF,
				GraceApplied: true,
				Teardown:     srv2TTeardown{Returned: true, Closed: true, DrainCompleted: true, ClosedLast: true},
			},
		},
		"error: a chunked oversize upload whose tail is queued is closed without a linger": {
			head:      "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nTransfer-Encoding: chunked\r\n\r\n",
			size:      relay.BodyLimit + 11,
			chunked:   true,
			completes: true,
			want: srv2TOversizeWire{
				Answers:      []srv2TAnswer{{Status: 413, Close: true, Fields: map[string]string{"Content-Length": "0", "X-Should-Retry": "false"}, Complete: true}},
				End:          srv2TEOF,
				GraceApplied: true,
				Teardown:     srv2TTeardown{Returned: true, Closed: true, DrainCompleted: true, ClosedLast: true},
			},
		},
		"error: a stalled oversize upload is closed without a linger": {
			head: fmt.Sprintf("POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: %d\r\n\r\n", relay.BodyLimit+(1<<20)),
			size: relay.BodyLimit + 11,
			want: srv2TOversizeWire{
				Answers:      []srv2TAnswer{{Status: 413, Close: true, Fields: map[string]string{"Content-Length": "0", "X-Should-Retry": "false"}, Complete: true}},
				End:          srv2TEOF,
				GraceApplied: true,
				Teardown:     srv2TTeardown{Returned: true, Closed: true, ClosedLast: true},
			},
		},
		"success: a closing refusal of another kind lingers after its answer": {
			head:    "POST /v1/messages HTTP/1.1\r\nHost: example.test\r\nContent-Length: 5\r\n\r\n",
			control: true,
			want: srv2TOversizeWire{
				Answers:     []srv2TAnswer{{Status: 403, Close: true, Complete: true}},
				End:         srv2TEOF,
				Teardown:    srv2TTeardown{Returned: true, Closed: true, LingerDeadline: true, ClosedLast: true},
				ControlRead: true,
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srv2TRow(t, func(t *testing.T) {
				wire := srv2TStartWire(t, &srv2THooks{}, srv2TEcho)
				client, subject := wire.dial(t)
				wrote := make(chan error, 1)
				go func() {
					if _, err := io.WriteString(client, srv2TExpand(tt.head, wire.own)); err != nil {
						wrote <- err
						return
					}
					wrote <- srv2TUpload(client, tt.size, tt.chunked)
				}()
				data, end := srv2TReadToEnd(t, client)
				werr := <-wrote
				subject.awaitClosed(t, srv2TGuard)
				events := subject.record()
				grace, _ := srv2TGraceApplied(events, subject.requests(), -1)
				td, returned, _ := srv2TTeardownOf(events, grace, nil)
				_, applied := srv2TGraceApplied(events, subject.requests(), returned)
				// The control decides the linger, not how its refusal is framed, so its fields are not read.
				fields := []string{"Content-Length", "X-Should-Retry"}
				if tt.control {
					fields = nil
				}
				answers, rest := srv2TParse(data, http.MethodPost, fields...)
				got := srv2TOversizeWire{
					Answers: answers, BytesAfter: rest, End: end, GraceApplied: applied, Teardown: td,
					ControlRead: srv2TReadAfterAnswer(events, subject.written(), returned, "HTTP/1.1 403 "),
				}
				if werr != nil {
					got.WriterErr = werr.Error()
				}
				want := tt.want
				switch {
				case tt.control:
					// The number of reads a linger makes is the listener's own; the control decides that one follows.
					got.Teardown.ExtraReads = 0
				case tt.completes && !td.DrainCompleted:
					// The queued tail did not reach the drain within the grace on this run, so the connection may end in a
					// reset with the tail unread; only the deadline and the teardown are judged.
					t.Logf("the drain did not complete within the grace on this run (end %v, writer %v); its end of file is not judged", end, werr)
					want.Answers, want.BytesAfter, want.End, want.WriterErr = got.Answers, got.BytesAfter, got.End, got.WriterErr
					want.Teardown.DrainCompleted = false
				case !tt.completes:
					// After a stalled upload the client's end is judged only by the answer it read.
					want.End, want.WriterErr = got.End, got.WriterErr
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("oversize teardown on the accepted socket (-want +got):\n%s\nrelay requested %v; events %v", diff, subject.requests(), srv2TTail(events, 32))
				}
			})
		})
	}
}

// srv2TTail returns the last n events, for a failure message.
func srv2TTail(events []srv2TEvent, n int) []srv2TEvent {
	return events[max(len(events)-n, 0):]
}

// srv2TOversizeClock is what TestOversizeRefusalEndsWithoutALingerOnAVirtualClock judges of one row.
type srv2TOversizeClock struct {
	Answers    []srv2TAnswer
	BytesAfter int
	// Ended reports that the client's read ended with an end of file.
	Ended     bool
	WriterErr string
	// GraceApplied reports that the listener applied exactly the read deadline the relay requested before the handler
	// returned; ReadByReturn that it had read every byte the client sent by then.
	GraceApplied bool
	ReadByReturn bool
	// Returned places the handler's return against the grace; Closed places the completed close against the return.
	Returned    string
	Closed      string
	Teardown    srv2TTeardown
	ControlRead bool
}

// TestOversizeRefusalEndsWithoutALingerOnAVirtualClock decides the durations of the same uploads on the in-memory
// listener in a synctest bubble, where the clock is virtual, the client's write is the whole staged stream and the
// instant of each event is exact. When the handler reads the framed end of a queued upload it is held there until the
// bubble has settled; the read then outstanding, if there is one, is the departure watch, and it alone may stay open
// across the return: any other read, and every read begun after the hold is released, counts, whatever its deadline.
// An upload whose tail is queued is read to its framed end within the grace: the
// handler returns, without a panic, before the relay's deadline, having read every byte the client sent, and the
// listener completes its close at the instant of that return; a linger would wait for a further timer and close later.
// A stalled upload's drain ends at exactly the relay's deadline and the listener closes the connection at that same
// instant, without a read after the return. The control lingers: its close comes later than the handler's return.
func TestOversizeRefusalEndsWithoutALingerOnAVirtualClock(t *testing.T) {
	const port = 41104
	tests := map[string]struct {
		head    string
		size    int
		chunked bool
		control bool
		// holds marks an upload whose handler reaches the body's framed end and is held there.
		holds bool
		want  srv2TOversizeClock
	}{
		"error: a declared oversize upload whose tail is queued is closed at the handler's return": {
			head:  fmt.Sprintf("POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: %d\r\n\r\n", relay.BodyLimit+11),
			size:  relay.BodyLimit + 11,
			holds: true,
			want: srv2TOversizeClock{
				Answers: []srv2TAnswer{{Status: 413, Close: true, Fields: map[string]string{"Content-Length": "0", "X-Should-Retry": "false"}, Complete: true}},
				Ended:   true, GraceApplied: true, ReadByReturn: true,
				Returned: "before the grace", Closed: "at the handler's return",
				Teardown: srv2TTeardown{Returned: true, Closed: true, DrainCompleted: true, ClosedLast: true},
			},
		},
		"error: a chunked oversize upload whose tail is queued is closed at the handler's return": {
			head:    "POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nTransfer-Encoding: chunked\r\n\r\n",
			size:    relay.BodyLimit + 11,
			chunked: true,
			holds:   true,
			want: srv2TOversizeClock{
				Answers: []srv2TAnswer{{Status: 413, Close: true, Fields: map[string]string{"Content-Length": "0", "X-Should-Retry": "false"}, Complete: true}},
				Ended:   true, GraceApplied: true, ReadByReturn: true,
				Returned: "before the grace", Closed: "at the handler's return",
				Teardown: srv2TTeardown{Returned: true, Closed: true, DrainCompleted: true, ClosedLast: true},
			},
		},
		"error: a stalled oversize upload is closed at the end of the grace": {
			head: fmt.Sprintf("POST /v1/messages HTTP/1.1\r\nHost: {own}\r\nContent-Length: %d\r\n\r\n", relay.BodyLimit+(1<<20)),
			size: relay.BodyLimit + 11,
			want: srv2TOversizeClock{
				Answers: []srv2TAnswer{{Status: 413, Close: true, Fields: map[string]string{"Content-Length": "0", "X-Should-Retry": "false"}, Complete: true}},
				Ended:   true, GraceApplied: true, ReadByReturn: true,
				Returned: "at the grace", Closed: "at the handler's return",
				Teardown: srv2TTeardown{Returned: true, Closed: true, ClosedLast: true},
			},
		},
		"success: a closing refusal of another kind closes later than the handler's return": {
			head:    "POST /v1/messages HTTP/1.1\r\nHost: example.test\r\nContent-Length: 5\r\n\r\n",
			control: true,
			want: srv2TOversizeClock{
				Answers: []srv2TAnswer{{Status: 403, Close: true, Complete: true}},
				Ended:   true, ReadByReturn: true,
				Returned: "no grace requested", Closed: "after the handler's return",
				Teardown:    srv2TTeardown{Returned: true, Closed: true, LingerDeadline: true, ClosedLast: true},
				ControlRead: true,
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv2TRow(t, func(t *testing.T) {
					mem := srv2TNewMemListener(port)
					ln := srv2TNewListener(mem, true)
					own := mem.Addr().String()
					entered := make(chan struct{}, 1)
					release := make(chan struct{})
					var releaseOnce sync.Once
					releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
					// The hold is released on every way out of the row, before the peer closes and before Serve is joined.
					defer releaseHold()
					ln.atBodyEnd = func(*srv2TConn) {
						entered <- struct{}{}
						<-release
					}
					source := srv2TNewSource("worker.srv2.test:1", nil)
					srv2TServe(t, ln, srv2TGateway(t, port, source, &srv2THooks{}))
					client := mem.dial(t)
					peer := srv2TNewPeer(client, 0)
					defer peer.close()
					subject := ln.next(t, time.Second)
					head := srv2TExpand(tt.head, own)
					wrote := make(chan error, 1)
					go func() {
						if _, err := io.WriteString(client, head); err != nil {
							wrote <- err
							return
						}
						wrote <- srv2TUpload(client, tt.size, tt.chunked)
					}()
					var held []int64
					if tt.holds {
						if _, ok := srv2TReceive(entered, time.Hour); !ok {
							t.Fatal("the handler never read the body's framed end")
						}
						synctest.Wait()
						held = subject.outstanding()
						releaseHold()
					}
					subject.awaitClosed(t, time.Hour)
					peer.await(t, "the end of the client's stream", time.Hour, func(_ []byte, ended bool) bool { return ended })
					werr := <-wrote
					data, _, endErr := peer.received()
					events := subject.record()
					grace, _ := srv2TGraceApplied(events, subject.requests(), -1)
					td, returned, closed := srv2TTeardownOf(events, grace, held)
					_, applied := srv2TGraceApplied(events, subject.requests(), returned)
					// The control decides the linger, not how its refusal is framed, so its fields are not read.
					fields := []string{"Content-Length", "X-Should-Retry"}
					if tt.control {
						fields = nil
					}
					answers, rest := srv2TParse(data, http.MethodPost, fields...)
					got := srv2TOversizeClock{
						Answers: answers, BytesAfter: rest, Ended: errors.Is(endErr, io.EOF), GraceApplied: applied, Teardown: td,
						ControlRead: srv2TReadAfterAnswer(events, subject.written(), returned, "HTTP/1.1 403 "),
					}
					if tt.control {
						// The number of reads a linger makes is the listener's own; the control decides that one follows.
						got.Teardown.ExtraReads = 0
					}
					if werr != nil {
						got.WriterErr = werr.Error()
					}
					if returned >= 0 {
						r := events[returned]
						got.ReadByReturn = r.read == len(head)+srv2TUploadLength(tt.size, tt.chunked)
						switch {
						case grace.IsZero():
							got.Returned = "no grace requested"
						case r.at.Before(grace):
							got.Returned = "before the grace"
						case r.at.Equal(grace):
							got.Returned = "at the grace"
						default:
							got.Returned = "after the grace"
						}
						if closed >= 0 {
							got.Closed = "at the handler's return"
							if events[closed].at.After(r.at) {
								got.Closed = "after the handler's return"
							}
						}
					}
					if diff := gocmp.Diff(tt.want, got); diff != "" {
						t.Errorf("oversize teardown on a virtual clock (-want +got):\n%s\nrelay requested %v; events %v", diff, subject.requests(), srv2TTail(events, 32))
					}
				})
			})
		})
	}
}
