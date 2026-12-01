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

package catalog_test

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

const (
	// catBndHeadBound is the most the command accepts before the body of one shim answer: interim status
	// lines, the final status line and every header line together.
	catBndHeadBound = 1 << 20
	// catBndBodyBound is the most the command accepts as the decoded body of one shim answer.
	catBndBodyBound = 16 << 20
	// catBndRequestBound is the command's bound on each of its shim requests, which starts before the
	// request is dialled. The rows use it only to place an observation window before any request's deadline
	// can end it; whether the command keeps that bound is decided by reading the command.
	catBndRequestBound = 3 * time.Second
	// catBndTolerance is the test's own patience with one exchange, counted from the end of the request the
	// fixture read: if the client has neither closed nor finished reading by then, the fixture gives up on
	// it. It is a tolerance of this test (the request bound plus 2 s for scheduling), not a measurement of
	// that bound.
	catBndTolerance = catBndRequestBound + 2*time.Second
	// catBndQueueWithin is how soon after the request was read the fixture must have queued the byte that
	// takes a stalled body past its bound, for the row to have room to tell a close from a deadline.
	catBndQueueWithin = 1500 * time.Millisecond
	// catBndCloseWithin is how soon after that byte was queued the client must close the stalled answer.
	catBndCloseWithin = time.Second
	// catBndAllowance is what the fixture's writes may queue past the head bound before the client's close
	// reaches the fixture: the client's socket receive buffer (4 MiB by default on macOS, at most 6 MiB
	// under the Linux default autotuning on loopback), the fixture's own send buffer of one chunk and the
	// client's read buffer, with room to spare. A client that reads on past the bound may let the fixture
	// queue more than this, which then fails the row; the fixture stops writing a head that never ends there.
	catBndAllowance = 16 << 20
	// catBndChunk is one write of padding, and the send buffer the fixture asks for.
	catBndChunk = 64 << 10
	// catBndJoin bounds each wait for the fixture's own goroutines after a run.
	catBndJoin = 10 * time.Second
)

// catBndSpaces is the padding every answer writes from; it is never modified.
var catBndSpaces = bytes.Repeat([]byte(" "), catBndChunk)

// catBndAnswer is one answer of the raw listing listener, written byte for byte. A head filler makes a head
// that never ends. The body is payload followed by pad JSON spaces, sent in chunks or under the
// Content-Length the head carries. A chunked body ends with its last chunk unless withhold is set: then the
// fixture writes nothing after the body's last data chunk and its line end, and keeps the connection open.
// refused names the part that is over its bound in an answer the client must refuse: "head" or "body".
type catBndAnswer struct {
	head, headFiller []byte
	payload          []byte
	pad              int64
	chunked          bool
	withhold         bool
	refused          string
}

// catBndExchange is what the fixture observed of one answer. Byte counts are what the fixture's writes
// queued on the connection; the client has read at most that much.
type catBndExchange struct {
	request   string
	refused   string
	withhold  bool
	offered   int64     // head bytes the fixture tried to write
	head      int64     // head bytes queued: interim heads, the final status line and header lines, blank lines
	payload   int64     // decoded body bytes queued, without chunk framing
	capped    bool      // the fixture stopped a head that never ends because the client kept reading
	end       error     // what ended the exchange: io.EOF for the client's end of file, or a connection error
	parsed    time.Time // the fixture finished reading the request
	threshold time.Time // the write that queued the first body byte past the bound returned
	ended     time.Time // the exchange ended
}

// catBndListing is a loopback listener the row owns that answers with raw bytes, so a row can send heads
// and bodies that no HTTP server library would produce. Each answer closes its connection. Successive
// requests for a path take successive answers, repeating the last; another path gets 404.
type catBndListing struct {
	answers map[string][]catBndAnswer

	ln       net.Listener
	wg       sync.WaitGroup
	stopOnce sync.Once
	drained  chan struct{}

	mu        sync.Mutex
	closing   bool
	conns     map[net.Conn]struct{}
	counts    map[string]int
	requests  []string
	exchanges []catBndExchange
}

// start listens on a loopback port until join, which the row's cleanup also calls.
func (s *catBndListing) start(t *testing.T) int {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for the listing: %v", err)
	}
	s.ln, s.drained = ln, make(chan struct{})
	s.conns, s.counts = map[net.Conn]struct{}{}, map[string]int{}
	s.wg.Add(1)
	go s.accept()
	t.Cleanup(func() { s.join(t) })
	return ln.Addr().(*net.TCPAddr).Port
}

func (s *catBndListing) accept() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			_ = conn.Close()
			continue
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serve(conn)
	}
}

// join stops accepting and waits until every connection has ended its own exchange, each of which is
// bounded by catBndTolerance. A connection still open after that is closed, which also wakes a writer
// blocked on a full socket, and the wait is repeated. Every observation is complete when join returns.
func (s *catBndListing) join(t *testing.T) {
	t.Helper()
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		s.mu.Unlock()
		_ = s.ln.Close()
		go func() {
			s.wg.Wait()
			close(s.drained)
		}()
	})
	timer := time.NewTimer(catBndTolerance + catBndJoin)
	defer timer.Stop()
	select {
	case <-s.drained:
		return
	case <-timer.C:
		select {
		case <-s.drained:
			return
		default:
		}
	}
	s.mu.Lock()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()
	timer.Reset(catBndJoin)
	select {
	case <-s.drained:
		t.Errorf("listing connections were still open %v after the run and were closed by the fixture", catBndTolerance+catBndJoin)
	case <-timer.C:
		t.Errorf("listing goroutines did not end within %v after their connections were closed", catBndJoin)
	}
}

func (s *catBndListing) serve(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetWriteBuffer(catBndChunk)
	}
	_ = conn.SetDeadline(time.Now().Add(catBndTolerance))
	req, err := http.ReadRequest(bufio.NewReader(conn))
	if err != nil {
		return
	}
	start := time.Now()
	_ = conn.SetDeadline(start.Add(catBndTolerance))
	request := req.Method + " " + req.URL.Path
	s.mu.Lock()
	s.requests = append(s.requests, request)
	answer := catBndPlain(http.StatusNotFound, `{}`)
	if answers := s.answers[req.URL.Path]; len(answers) != 0 {
		answer = answers[min(s.counts[req.URL.Path], len(answers)-1)]
	}
	s.counts[req.URL.Path]++
	s.mu.Unlock()

	ex := catBndExchange{request: request, refused: answer.refused, withhold: answer.withhold, parsed: start}
	answer.serve(conn, &ex)
	ex.ended = time.Now()
	s.mu.Lock()
	s.exchanges = append(s.exchanges, ex)
	s.mu.Unlock()
}

// serve writes the answer and then waits for the client to close, both under the connection's deadline.
// A head that never ends stops once the fixture has queued more than the head bound and the allowance;
// the fixture then keeps the connection open and only waits, as it does after a withheld body.
func (a catBndAnswer) serve(conn net.Conn, ex *catBndExchange) {
	write := func(p []byte, count *int64) error {
		n, err := conn.Write(p)
		if count != nil {
			*count += int64(n)
		}
		return err
	}
	writeHead := func(p []byte) error {
		ex.offered += int64(len(p))
		return write(p, &ex.head)
	}
	err := writeHead(a.head)
	for err == nil && a.headFiller != nil && !ex.capped {
		if ex.head > catBndHeadBound+catBndAllowance {
			ex.capped = true
			break
		}
		err = writeHead(a.headFiller)
	}
	// send writes one chunk, or plain body bytes, and records when the write that queued the first body
	// byte past the bound returned. After that byte the line end of a withheld body is written as a
	// courtesy only: a client that refused may already have closed, so its result is ignored.
	send := func(p []byte) error {
		if a.chunked {
			if err := write(fmt.Appendf(nil, "%x\r\n", len(p)), nil); err != nil {
				return err
			}
		}
		err := write(p, &ex.payload)
		if ex.payload > catBndBodyBound && ex.threshold.IsZero() {
			ex.threshold = time.Now()
		}
		if err != nil || !a.chunked {
			return err
		}
		if a.withhold && !ex.threshold.IsZero() {
			_ = write([]byte("\r\n"), nil)
			return nil
		}
		return write([]byte("\r\n"), nil)
	}
	if err == nil && !ex.capped {
		err = send(a.payload)
	}
	for left := a.pad; err == nil && !ex.capped && left > 0; {
		n := min(int64(len(catBndSpaces)), left)
		left -= n
		err = send(catBndSpaces[:n])
	}
	if err == nil && !ex.capped && a.chunked && !a.withhold {
		err = write([]byte("0\r\n\r\n"), nil)
	}
	if tcp, ok := conn.(*net.TCPConn); ok && err == nil && !ex.capped && !a.withhold {
		_ = tcp.CloseWrite()
	}
	if err == nil {
		if _, err = io.Copy(io.Discard, conn); err == nil {
			err = io.EOF
		}
	}
	ex.end = err
}

// catBndByPeer reports whether a connection error is the client's close: its end of file, a reset or a
// broken pipe. The fixture's own deadline and close, and any other error, are not.
func catBndByPeer(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}

func (s *catBndListing) observed() (requests []string, exchanges []catBndExchange) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests), slices.Clone(s.exchanges)
}

// catBndCheckRefused checks one exchange of an answer the client had to refuse. before is an instant taken
// before the command was called, earlier than the start of every request of the run.
//
// A head was delivered when the fixture offered more than the head bound and queued at least the bound: a
// correct reader may stop after exactly 1 MiB of an unfinished head, so no further byte is required. It
// must then end with the client's own close, with no more than the allowance queued past the bound.
//
// A body was delivered when the fixture queued more decoded bytes than the body bound: a correct reader
// cannot refuse before it has read one byte past it. A finite body must then end with the client's own
// close. A withheld body is the early cutoff: the fixture queued the byte past the bound, wrote nothing
// more and kept the connection open, so a client that refused closes at once while a client that reads on
// waits for more data until its own request deadline. The byte must have been queued within
// catBndQueueWithin of the request, and the window of catBndCloseWithin after it must end before before plus
// the request bound, so no request's deadline can fall inside it; otherwise the row is inconclusive. The
// client's close must fall inside that window.
//
// An exchange that was not delivered proves nothing, and the row is inconclusive.
func catBndCheckRefused(t *testing.T, ex catBndExchange, before time.Time) {
	t.Helper()
	elapsed := ex.ended.Sub(ex.parsed)
	if ex.end != nil && !catBndByPeer(ex.end) && !errors.Is(ex.end, os.ErrDeadlineExceeded) && !errors.Is(ex.end, net.ErrClosed) {
		t.Errorf("%s: unexpected connection error after %v with %d head and %d body bytes queued: %v", ex.request, elapsed, ex.head, ex.payload, ex.end)
		return
	}
	if ex.refused == "head" {
		switch {
		case ex.offered <= catBndHeadBound || ex.head < catBndHeadBound:
			t.Errorf("inconclusive: %s: the exchange ended after %v (%v) with %d of %d offered head bytes queued; it needs more than %d offered and at least %d queued", ex.request, elapsed, ex.end, ex.head, ex.offered, catBndHeadBound, catBndHeadBound)
		case ex.capped || ex.head > catBndHeadBound+catBndAllowance:
			t.Errorf("%s: the fixture's writes queued %d head bytes, more than the %d-byte bound and the %d-byte allowance, so the client read on past the bound (writing stopped at the cap: %t; end %v after %v)", ex.request, ex.head, catBndHeadBound, catBndAllowance, ex.capped, ex.end, elapsed)
		case !catBndByPeer(ex.end):
			t.Errorf("%s: the client neither closed nor read on within the fixture's %v tolerance after %d head bytes were queued (%v)", ex.request, catBndTolerance, ex.head, ex.end)
		}
		return
	}
	if ex.payload <= catBndBodyBound {
		t.Errorf("inconclusive: %s: the exchange ended after %v (%v) with %d decoded body bytes queued, before the answer passed the %d-byte bound", ex.request, elapsed, ex.end, ex.payload, catBndBodyBound)
		return
	}
	if !ex.withhold {
		if !catBndByPeer(ex.end) {
			t.Errorf("%s: the client neither closed nor read on within the fixture's %v tolerance after %d body bytes were queued (%v)", ex.request, catBndTolerance, ex.payload, ex.end)
		}
		return
	}
	windowEnd := ex.threshold.Add(catBndCloseWithin)
	switch {
	case ex.threshold.Sub(ex.parsed) > catBndQueueWithin:
		t.Errorf("inconclusive: %s: the byte past the bound was queued %v after the request, later than %v", ex.request, ex.threshold.Sub(ex.parsed), catBndQueueWithin)
	case !windowEnd.Before(before.Add(catBndRequestBound)):
		t.Errorf("inconclusive: %s: the close window ends %v after the command was called, not before the %v request bound", ex.request, windowEnd.Sub(before), catBndRequestBound)
	case !catBndByPeer(ex.end):
		t.Errorf("%s: the exchange did not end with the client's close after it had the refused bytes: it ended %v after the byte past the bound was queued, by %v, which is not the peer's end of file, reset or broken pipe", ex.request, ex.ended.Sub(ex.threshold), ex.end)
	case ex.ended.Sub(ex.threshold) > catBndCloseWithin:
		t.Errorf("%s: the client kept the connection after it had the refused bytes: it closed %v after the byte past the bound was queued, later than %v (%v)", ex.request, ex.ended.Sub(ex.threshold), catBndCloseWithin, ex.end)
	}
}

// catBndPad is header lines of exactly n bytes, none longer than 4 KiB. n is at least 15, the shortest line.
func catBndPad(t *testing.T, n int) string {
	t.Helper()
	if n < 15 {
		t.Fatalf("inconclusive: %d bytes cannot hold a padding header line", n)
	}
	var b strings.Builder
	b.Grow(n)
	for i := 0; n > 0; i++ {
		size := min(n, 4096)
		if rest := n - size; rest > 0 && rest < 15 {
			size = n - 15
		}
		fmt.Fprintf(&b, "X-Pad-%04d: %s\r\n", i%10000, strings.Repeat("a", size-14))
		n -= size
	}
	return b.String()
}

// catBndHead is a final 200 head with the given framing header line and Connection: close. When total is
// positive, padding header lines make the whole head, blank line included, exactly total bytes.
func catBndHead(t *testing.T, framing string, total int) []byte {
	t.Helper()
	head := "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n" + framing + "\r\nConnection: close\r\n"
	if total > 0 {
		head += catBndPad(t, total-len(head)-2)
	}
	return []byte(head + "\r\n")
}

// catBndLength is the framing header line of a body of n bytes.
func catBndLength(n int64) string {
	return "Content-Length: " + strconv.FormatInt(n, 10)
}

// catBndChunked is the framing header line of a chunked body.
const catBndChunked = "Transfer-Encoding: chunked"

// catBndPlain is an ordinary small answer.
func catBndPlain(status int, body string) catBndAnswer {
	head := fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", status, http.StatusText(status), len(body))
	return catBndAnswer{head: []byte(head), payload: []byte(body)}
}

// catBndEndlessHead is a 200 status line followed by header lines that never end.
func catBndEndlessHead(t *testing.T) catBndAnswer {
	t.Helper()
	return catBndAnswer{
		head:       []byte("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"),
		headFiller: []byte(catBndPad(t, catBndChunk)),
		refused:    "head",
	}
}

// catBndLongHead is a complete 200 answer with a valid body whose head, blank line included, is one byte
// over the bound.
func catBndLongHead(t *testing.T, body string) catBndAnswer {
	t.Helper()
	return catBndAnswer{head: catBndHead(t, catBndLength(int64(len(body))), catBndHeadBound+1), payload: []byte(body), refused: "head"}
}

// catBndInterim is a complete 200 answer with a small head and a valid body, preceded by three interim 103
// answers of 400 KiB each: every head is under the bound, together they are over it.
func catBndInterim(t *testing.T, body string) catBndAnswer {
	t.Helper()
	const each = 400 << 10
	var head []byte
	for range 3 {
		interim := "HTTP/1.1 103 Early Hints\r\n"
		head = append(head, interim+catBndPad(t, each-len(interim)-2)+"\r\n"...)
	}
	head = append(head, catBndHead(t, catBndLength(int64(len(body))), 0)...)
	return catBndAnswer{head: head, payload: []byte(body), refused: "head"}
}

// catBndStalledBody is a validly framed chunked 200 answer whose decoded body, a complete JSON value padded
// with JSON spaces, reaches exactly one byte past the bound at the end of a complete chunk; then the
// fixture withholds the rest, the last chunk included, and keeps the connection open.
func catBndStalledBody(t *testing.T, body string) catBndAnswer {
	t.Helper()
	return catBndAnswer{head: catBndHead(t, catBndChunked, 0), payload: []byte(body), pad: catBndBodyBound + 1 - int64(len(body)), chunked: true, withhold: true, refused: "body"}
}

// catBndOverBody is a finite, valid chunked 200 answer, last chunk included, whose decoded body is a JSON
// value padded with JSON spaces to exactly one byte over the bound.
func catBndOverBody(t *testing.T, body string) catBndAnswer {
	t.Helper()
	return catBndAnswer{head: catBndHead(t, catBndChunked, 0), payload: []byte(body), pad: catBndBodyBound + 1 - int64(len(body)), chunked: true, refused: "body"}
}

// catBndFull is a 200 answer at both bounds: a head of exactly 1 MiB and a decoded body of exactly 16 MiB,
// a valid JSON value padded with JSON spaces. A chunked body carries its framing on top of the 16 MiB and
// ends with its last chunk; otherwise the head declares the length.
func catBndFull(t *testing.T, body string, chunked bool) catBndAnswer {
	t.Helper()
	framing := catBndLength(catBndBodyBound)
	if chunked {
		framing = catBndChunked
	}
	return catBndAnswer{head: catBndHead(t, framing, catBndHeadBound), payload: []byte(body), pad: catBndBodyBound - int64(len(body)), chunked: chunked}
}

// TestCatalogShimAnswerBounds checks the bounds of one shim answer in the requests the command makes with
// its own exchange: the health read before a refresh, the model list and its retry. Everything before the
// body is at most 1 MiB and the decoded body at most 16 MiB; a larger answer is refused like an unreadable
// one, and the command closes it instead of reading on.
func TestCatalogShimAnswerBounds(t *testing.T) {
	const (
		healthy    = `{"status":"ok"}`
		later      = `{"catalog":"proxy"}`
		refusedPre = "model-gateway: catalog refresh did not write ("
		keptFrom   = "); kept the stored catalog from " + catCLITStale + "\n"
	)
	listing := catCLITListing("claude-grok-build")
	plainHealth := func() []catBndAnswer {
		return []catBndAnswer{catBndPlain(http.StatusOK, healthy), catBndPlain(http.StatusOK, later)}
	}
	refreshed := []string{"GET /healthz", "GET /v1/models", "GET /healthz"}

	tests := map[string]struct {
		answers      func(t *testing.T) (health, models []catBndAnswer)
		refused      string   // "health" or "models"; "" for an answer that is accepted and published
		wantRequests []string // the listing's first requests, in order
		exact        bool     // the listing receives no other request
	}{
		// Catches a health read without a head bound: the client reads header lines on past 1 MiB.
		"error: a health answer whose head never ends is refused and cut off": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return []catBndAnswer{catBndEndlessHead(t)}, nil
			},
			refused: "health", wantRequests: []string{"GET /healthz"}, exact: true,
		},
		// Catches a head bound looser than 1 MiB, such as the HTTP client's default of 10 MiB, or one byte
		// too loose.
		"error: a health answer with a head of 1 MiB and one byte is refused": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return []catBndAnswer{catBndLongHead(t, healthy)}, nil
			},
			refused: "health", wantRequests: []string{"GET /healthz"}, exact: true,
		},
		// Catches a head bound that starts again with each interim answer.
		"error: interim health answers that together exceed 1 MiB are refused": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return []catBndAnswer{catBndInterim(t, healthy)}, nil
			},
			refused: "health", wantRequests: []string{"GET /healthz"}, exact: true,
		},
		// Catches a health read that looks only at the status, reads the body without a bound or on past it,
		// or decodes the first JSON value and stops: the body stalls one byte past the bound.
		"error: a chunked health answer that stalls one byte past 16 MiB is refused and closed at once": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return []catBndAnswer{catBndStalledBody(t, healthy)}, nil
			},
			refused: "health", wantRequests: []string{"GET /healthz"}, exact: true,
		},
		// Catches a health body bound looser than 16 MiB, or a bound on the undecoded bytes.
		"error: a chunked health answer whose body is 16 MiB and one byte is refused": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return []catBndAnswer{catBndOverBody(t, healthy)}, nil
			},
			refused: "health", wantRequests: []string{"GET /healthz"}, exact: true,
		},
		// Catches bounds tighter than 1 MiB of head or 16 MiB of decoded body on the health read, and a body
		// bound counted on the bytes on the wire: the chunk framing comes on top of the 16 MiB.
		"success: a chunked health answer with a 1 MiB head and a 16 MiB decoded body is accepted": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return []catBndAnswer{catBndFull(t, healthy, true), catBndPlain(http.StatusOK, later)}, []catBndAnswer{catBndPlain(http.StatusOK, listing)}
			},
			wantRequests: refreshed, exact: true,
		},
		// Catches a model list read without a head bound.
		"error: a model list whose head never ends is refused and cut off": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return plainHealth(), []catBndAnswer{catBndEndlessHead(t)}
			},
			refused: "models", wantRequests: []string{"GET /healthz", "GET /v1/models"},
		},
		// Catches a model list head bound looser than 1 MiB.
		"error: a model list with a head of 1 MiB and one byte is refused": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return plainHealth(), []catBndAnswer{catBndLongHead(t, listing)}
			},
			refused: "models", wantRequests: []string{"GET /healthz", "GET /v1/models"},
		},
		// Catches a model list read without a body bound or on past it, or one that decodes the first JSON
		// value and stops: the body stalls one byte past the bound.
		"error: a chunked model list that stalls one byte past 16 MiB is refused and closed at once": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return plainHealth(), []catBndAnswer{catBndStalledBody(t, listing)}
			},
			refused: "models", wantRequests: []string{"GET /healthz", "GET /v1/models"},
		},
		// Catches a model list body bound looser than 16 MiB, or a bound on the undecoded bytes.
		"error: a chunked model list whose body is 16 MiB and one byte is refused": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return plainHealth(), []catBndAnswer{catBndOverBody(t, listing)}
			},
			refused: "models", wantRequests: []string{"GET /healthz", "GET /v1/models"},
		},
		// Catches bounds tighter than 1 MiB of head or 16 MiB of body on the model list.
		"success: a model list with a 1 MiB head and a 16 MiB body is accepted": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return plainHealth(), []catBndAnswer{catBndFull(t, listing, false)}
			},
			wantRequests: refreshed, exact: true,
		},
		// Catches a retry of an empty list that reads its answer without the bounds of the first request, or
		// on past them.
		"error: a retried chunked model list that stalls one byte past 16 MiB is refused and closed at once": {
			answers: func(t *testing.T) ([]catBndAnswer, []catBndAnswer) {
				return plainHealth(), []catBndAnswer{catBndPlain(http.StatusOK, `{"object":"list","data":[]}`), catBndStalledBody(t, listing)}
			},
			refused: "models", wantRequests: []string{"GET /healthz", "GET /v1/models", "GET /v1/models"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := catCLITNewHome(t)
			health, models := tc.answers(t)
			shim := &catBndListing{answers: map[string][]catBndAnswer{"/healthz": health, "/v1/models": models}}
			port := shim.start(t)
			h.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(port)
			h.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(new(catCLITShim).start(t))
			rel := filepath.Join("state", "catalog.json")
			stored := catCLITDoc("4", catCLITStale, `{"grok":{"ready":false,"state":"auth-missing","message":"stored"}}`, "null", "["+catCLITAlphaRow+"]")
			h.mustWrite(t, rel, stored, 0o600)

			// Every request of the run starts after this instant, and so does every request's deadline.
			before := time.Now()
			got := catCLITRun(t, h, true, true)
			shim.join(t)
			requests, exchanges := shim.observed()

			if len(requests) < len(tc.wantRequests) || !slices.Equal(tc.wantRequests, requests[:len(tc.wantRequests)]) || tc.exact && len(requests) != len(tc.wantRequests) {
				t.Errorf("listing requests = %q, want %q first (only those: %t)", requests, tc.wantRequests, tc.exact)
			}
			data, _, exists := h.read(t, rel)
			if !exists {
				t.Fatal("the catalog file is gone")
			}

			if tc.refused == "" {
				if got.status != 0 || got.stderr != "" {
					t.Errorf("status = %d, stderr %q; want 0 and nothing", got.status, got.stderr)
				}
				if diff := gocmp.Diff([]string{catCLITBuildRow}, catCLITElements(t, catCLITField(t, catCLITMembers(t, data), "models"))); diff != "" {
					t.Errorf("published models (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(catCLITCompact(t, data)+"\n", got.stdout); diff != "" {
					t.Errorf("stdout is not the published document (-want +got):\n%s", diff)
				}
				return
			}

			refusals := 0
			for _, ex := range exchanges {
				if ex.refused != "" {
					refusals++
					catBndCheckRefused(t, ex, before)
				}
			}
			if refusals == 0 {
				t.Errorf("inconclusive: the over-long answer was never requested (requests %q)", requests)
			}
			if got.status != 1 {
				t.Errorf("status = %d, want 1; stderr %q", got.status, got.stderr)
			}
			if tc.refused == "health" {
				catCLITCheckStderr(t, "", catCLITExpand(refusedPre+"shim is not answering /healthz on 127.0.0.1:{port} (", port, "", ""), ")"+keptFrom, got.stderr)
			} else {
				catCLITCheckStderr(t, "", refusedPre, keptFrom, got.stderr)
			}
			if diff := gocmp.Diff(stored+"\n", got.stdout); diff != "" {
				t.Errorf("stdout (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(stored, string(data)); diff != "" {
				t.Errorf("stored catalog changed (-want +got):\n%s", diff)
			}
		})
	}
}
