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

package shimstate_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

const (
	// shimTWatchdog aborts a wait that a wrong implementation would make endless; it proves nothing by itself and is
	// far longer than any bound of the unit. Inside a synctest bubble it is fake time.
	shimTWatchdog = 60 * time.Second
	// shimTStall is how long a stalling bubble server holds its answer before it completes it with a valid document.
	shimTStall = 20 * time.Second
	// shimTFetchBound is the most one health exchange may take.
	shimTFetchBound = 2 * time.Second
	// shimTBodyLimit is the largest body that can still be a document.
	shimTBodyLimit = 1 << 20
	// shimTHealthyBody is a current public health document.
	shimTHealthyBody = `{"ok":true,"supervisorVersion":"0.50.0","proxyRecovery":true}`
	// shimTPipePort is the health port the controlled-time rows ask for. No socket is opened for it, and a client
	// that dialled it itself would be refused.
	shimTPipePort uint16 = 1
)

// shimTReceive waits for a value on ch for at most d. When d has passed it still takes a value that is ready by
// then, so that the timing of the wait never fails a call that has finished.
func shimTReceive[T any](ch <-chan T, d time.Duration) (T, bool) {
	timer := time.NewTimer(d)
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

// shimTClosed reports, without waiting, whether ch is closed.
func shimTClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// shimTConnKey keys the identity of the connection a request arrived on.
type shimTConnKey struct{}

// shimTRequest is what a test server saw of one handled request.
type shimTRequest struct {
	Conn      int64
	Method    string
	Target    string
	UserAgent []string
}

// shimTServer is a loopback HTTP server that records every handled request with the identity of its connection. Its
// handler receives the server itself, which exists before the server accepts, and released, which stop closes.
type shimTServer struct {
	srv      *httptest.Server
	conns    atomic.Int64
	released chan struct{}
	once     sync.Once
	mu       sync.Mutex
	requests []shimTRequest
}

func shimTServe(t *testing.T, handler func(s *shimTServer, w http.ResponseWriter, r *http.Request)) *shimTServer {
	t.Helper()
	s := &shimTServer{released: make(chan struct{})}
	s.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, _ := r.Context().Value(shimTConnKey{}).(int64)
		s.mu.Lock()
		s.requests = append(s.requests, shimTRequest{Conn: id, Method: r.Method, Target: r.RequestURI, UserAgent: r.Header.Values("User-Agent")})
		s.mu.Unlock()
		handler(s, w, r)
	}))
	s.srv.Config.ConnContext = func(ctx context.Context, _ net.Conn) context.Context {
		return context.WithValue(ctx, shimTConnKey{}, s.conns.Add(1))
	}
	s.srv.Start()
	t.Cleanup(s.stop)
	return s
}

func (s *shimTServer) port() uint16 { return uint16(s.srv.Listener.Addr().(*net.TCPAddr).Port) }

func (s *shimTServer) seen() []shimTRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// stop unblocks every handler waiting on released, stops accepting, closes every connection and waits until the
// server has shut down, every handler included. It may be called more than once.
func (s *shimTServer) stop() {
	s.once.Do(func() { close(s.released) })
	s.srv.CloseClientConnections()
	s.srv.Close()
}

// shimTRaw is a loopback server that answers every connection with fixed response bytes, so that a case can send a
// header exactly as it is written on the wire, an empty one included, or a body shorter than its Content-Length. It
// records the method and target of every request it read.
type shimTRaw struct {
	ln       net.Listener
	accept   sync.WaitGroup
	handlers sync.WaitGroup
	mu       sync.Mutex
	targets  []string
	open     map[net.Conn]bool
	once     sync.Once
}

func shimTServeRaw(t *testing.T, response string) *shimTRaw {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &shimTRaw{ln: ln, open: map[net.Conn]bool{}}
	s.accept.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.open[conn] = true
			s.mu.Unlock()
			s.handlers.Go(func() {
				defer func() {
					s.mu.Lock()
					delete(s.open, conn)
					s.mu.Unlock()
					_ = conn.Close()
				}()
				_ = conn.SetDeadline(time.Now().Add(shimTWatchdog))
				reader := bufio.NewReader(conn)
				first := true
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					if first {
						fields := strings.Fields(line)
						if len(fields) >= 2 {
							s.mu.Lock()
							s.targets = append(s.targets, fields[0]+" "+fields[1])
							s.mu.Unlock()
						}
						first = false
					}
					if line == "\r\n" {
						break
					}
				}
				_, _ = conn.Write([]byte(response))
			})
		}
	})
	t.Cleanup(s.stop)
	return s
}

func (s *shimTRaw) port() uint16 { return uint16(s.ln.Addr().(*net.TCPAddr).Port) }

func (s *shimTRaw) requestTargets() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.targets)
}

// stop stops accepting and joins the accept loop, so that no connection is accepted after the sweep; then closes every
// open connection and joins their handlers. It may be called more than once.
func (s *shimTRaw) stop() {
	s.once.Do(func() {
		_ = s.ln.Close()
		s.accept.Wait()
		s.mu.Lock()
		for conn := range s.open {
			_ = conn.Close()
		}
		s.mu.Unlock()
		s.handlers.Wait()
	})
}

// shimTResponse is an HTTP/1.1 response with a body and a closed connection; headers are written as given.
// contentLength is the length the header announces, which may differ from the body's.
func shimTResponse(status string, headers []string, body string, contentLength int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "HTTP/1.1 %s\r\n", status)
	for _, h := range headers {
		fmt.Fprintf(&b, "%s\r\n", h)
	}
	fmt.Fprintf(&b, "Content-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", contentLength, body)
	return b.String()
}

// shimTFetched is one FetchHealth call's result and its panic, if it panicked.
type shimTFetched struct {
	health   *shimstate.Health
	panicked any
}

// shimTFetchAsync calls FetchHealth in a goroutine and delivers its result, a panic included, on the returned channel.
func shimTFetchAsync(ctx context.Context, port uint16) <-chan shimTFetched {
	done := make(chan shimTFetched, 1)
	go func() {
		var r shimTFetched
		defer func() {
			r.panicked = recover()
			done <- r
		}()
		r.health = shimstate.FetchHealth(ctx, port)
	}()
	return done
}

// shimTFetch calls FetchHealth on a loopback server and waits for it. A call still running at the watchdog fails the
// row; its context is then cancelled and the fixture stopped, and the call is waited for once more. A call that does
// not return even then is reported and left running: an in-process wait cannot join it.
func shimTFetch(t *testing.T, ctx context.Context, port uint16, stop func()) (*shimstate.Health, bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := shimTFetchAsync(ctx, port)
	r, ok := shimTReceive(done, shimTWatchdog)
	if !ok {
		t.Errorf("FetchHealth was still running after %v", shimTWatchdog)
		cancel()
		stop()
		if r, ok = shimTReceive(done, shimTWatchdog); !ok {
			t.Errorf("FetchHealth was still running after its context was cancelled and its server stopped; it is left running")
			return nil, false
		}
	}
	if r.panicked != nil {
		t.Errorf("FetchHealth panicked: %v", r.panicked)
		return nil, false
	}
	return r.health, true
}

// shimTPadded returns a document of exactly n bytes whose ok is true, padded inside a string member.
func shimTPadded(n int) string {
	const head, tail = `{"ok":true,"pad":"`, `"}`
	return head + strings.Repeat("x", n-len(head)-len(tail)) + tail
}

// shimTSpaced returns a document of exactly n bytes whose ok is true, padded with trailing whitespace, so that every
// prefix of it from the closing brace on is valid JSON too.
func shimTSpaced(n int) string {
	const doc = `{"ok":true}`
	return doc + strings.Repeat(" ", n-len(doc))
}

// shimTDial is one dial through the seam.
type shimTDial struct {
	Network string
	Address string
}

// shimTClientConn is the client endpoint the seam hands out. It records the client's own Close of it, which is the
// only evidence that the client closed the exchange: an end of input on the server's side can also come from the
// server's own end being closed, and a connection that never carried a request has no server-side reader at all.
type shimTClientConn struct {
	net.Conn
	once   sync.Once
	closed chan struct{}
}

func (c *shimTClientConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// shimTPipe serves FetchHealth inside a synctest bubble: the seam hands FetchHealth the client end of an in-memory
// pipe for every dial, after dialDelay of fake time unless the dial's context ends first, and a goroutine of the
// same bubble reads the request from the server end and passes the connection to serve, with a channel that is
// closed once the server reads the end of the client's input, so that a held answer can end with the exchange. Every
// dial, every client endpoint handed out, every request and the number of dials still in progress are recorded. A
// row calls finish before its bubble's root returns: time stops when the root exits, so a goroutine still asleep then
// would never wake.
type shimTPipe struct {
	wg       sync.WaitGroup
	mu       sync.Mutex
	finished bool
	dialling int
	dials    []shimTDial
	requests []string
	// conns holds both raw ends of every pipe, which teardown closes without recording a Close by the client.
	conns   []net.Conn
	clients []*shimTClientConn
	// whole, when set, is handed every connection's server end before anything reads it, as its one reader.
	whole func(conn net.Conn)
}

func shimTServePipe(t *testing.T, dialDelay time.Duration, serve func(conn net.Conn, closed <-chan struct{})) *shimTPipe {
	t.Helper()
	p := &shimTPipe{}
	shimstate.ShimTSetDialHealth(t, func(ctx context.Context, network, address string) (net.Conn, error) {
		p.mu.Lock()
		p.dials = append(p.dials, shimTDial{Network: network, Address: address})
		if p.finished {
			p.mu.Unlock()
			return nil, net.ErrClosed
		}
		// The dial counts as a serving goroutine, so that finish also waits for a dial still in progress; a dial
		// that starts after finish began is refused above and never counted.
		p.wg.Add(1)
		p.dialling++
		p.mu.Unlock()
		defer func() {
			p.mu.Lock()
			p.dialling--
			p.mu.Unlock()
			p.wg.Done()
		}()
		if dialDelay > 0 {
			timer := time.NewTimer(dialDelay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		p.mu.Lock()
		if p.finished {
			p.mu.Unlock()
			return nil, net.ErrClosed
		}
		client, server := net.Pipe()
		handed := &shimTClientConn{Conn: client, closed: make(chan struct{})}
		p.conns = append(p.conns, client, server)
		p.clients = append(p.clients, handed)
		whole := p.whole
		p.mu.Unlock()
		p.wg.Go(func() {
			defer func() { _ = server.Close() }()
			if whole != nil {
				whole(server)
				return
			}
			req, err := http.ReadRequest(bufio.NewReader(server))
			if err != nil {
				return
			}
			p.mu.Lock()
			p.requests = append(p.requests, req.Method+" "+req.RequestURI+" "+strings.Join(req.Header.Values("User-Agent"), "|"))
			p.mu.Unlock()
			ended := make(chan struct{})
			p.wg.Go(func() {
				_, _ = io.Copy(io.Discard, server)
				close(ended)
			})
			serve(server, ended)
		})
		return handed, nil
	})
	t.Cleanup(p.closeAll)
	return p
}

// shimTServePipeWhole is shimTServePipe with every connection's server end handed to serve before anything reads
// it, so that serve is the endpoint's one reader: it reads every request itself and records each with p.record.
func shimTServePipeWhole(t *testing.T, serve func(p *shimTPipe, conn net.Conn)) *shimTPipe {
	t.Helper()
	p := shimTServePipe(t, 0, nil)
	p.mu.Lock()
	p.whole = func(conn net.Conn) { serve(p, conn) }
	p.mu.Unlock()
	return p
}

// record adds a request a whole-endpoint server read to the requests check decides.
func (p *shimTPipe) record(req *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests = append(p.requests, req.Method+" "+req.RequestURI+" "+strings.Join(req.Header.Values("User-Agent"), "|"))
}

// shimTOwnedPort opens a loopback listener that the row owns until it ends and returns its port, so that a client
// which ignores the port it is given dials the wrong address. The seam never dials it; a real dial that reaches it,
// from a client that bypasses the seam, is accepted and closed at once, so that no such client hangs on it. It is
// called outside the row's bubble, so that its accept loop is no goroutine of the bubble.
func shimTOwnedPort(t *testing.T) uint16 {
	t.Helper()
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	return uint16(ln.Addr().(*net.TCPAddr).Port)
}

// finish refuses every later dial, closes every pipe and waits until every dial in progress and every serving
// goroutine has returned; the wait lets fake time advance, so a serving goroutine asleep between two writes wakes,
// fails its next write and returns, and a dial still delayed ends and is refused. net/http dials on a goroutine of
// its own that the request does not wait for, so a dial can start after the call returned; finish then lets the
// bubble settle, which runs any such dial into the refused seam, and takes the pipe's lock, which the seam takes on
// entry, so that the dial's read of the seam happens before the cleanup that restores it.
func (p *shimTPipe) finish() {
	p.mu.Lock()
	p.finished = true
	p.mu.Unlock()
	p.closeAll()
	p.wg.Wait()
	synctest.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
}

// closeAll closes both raw ends of every pipe, which ends every serving goroutine that reads or writes it. It records
// no Close by the client.
func (p *shimTPipe) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
}

// settled reports, at the instant it is called and before anything is torn down, what the exchange still holds: the
// dials still in progress and the client endpoints handed out that the client has not closed, whether or not a
// request was written on them and whether or not the server has finished with them.
func (p *shimTPipe) settled() (dialling, open int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.clients {
		if !shimTClosed(c.closed) {
			open++
		}
	}
	return p.dialling, open
}

// check decides every phase the exchange reached, never that a phase was reached: at most maxDials dials, each of
// 127.0.0.1:port over TCP ("tcp" or "tcp4", both of which dial the IPv4 address directly); no more requests than
// dials, each a GET of /healthz with the product's User-Agent.
func (p *shimTPipe) check(t *testing.T, maxDials int, port uint16) {
	t.Helper()
	p.mu.Lock()
	dials, requests := slices.Clone(p.dials), slices.Clone(p.requests)
	p.mu.Unlock()
	if len(dials) > maxDials {
		t.Errorf("FetchHealth dialled through the seam %d times (%+v); want at most %d", len(dials), dials, maxDials)
	}
	want := fmt.Sprintf("127.0.0.1:%d", port)
	for _, d := range dials {
		if d.Address != want || (d.Network != "tcp" && d.Network != "tcp4") {
			t.Errorf("FetchHealth dialled %s %s; want %s over tcp or tcp4", d.Network, d.Address, want)
		}
	}
	if len(requests) > len(dials) {
		t.Errorf("the server read %d requests over %d dials", len(requests), len(dials))
	}
	for _, r := range requests {
		if r != "GET /healthz model-gateway" {
			t.Errorf("the server read the request %q; want GET /healthz with the User-Agent model-gateway", r)
		}
	}
}

// shimTAnswer is one answer of a server that gives every request a document of its own.
type shimTAnswer struct {
	Conn    int64
	Version string
	Body    string
}

// shimTTie decides one document a read returned: it must be an answer given during that read, on a connection that
// carried no document an earlier read returned. during is what the server answered while the read ran; tied maps
// every connection that carried a returned document to its read, and is updated.
func shimTTie(t *testing.T, call int, got shimTParsed, during []shimTAnswer, tied map[int64]int) {
	t.Helper()
	var answer *shimTAnswer
	for _, a := range during {
		if a.Body == got.Document {
			answer = &a
			break
		}
	}
	if answer == nil {
		t.Errorf("FetchHealth call %d returned %q, which no GET made during that call was answered with; answers during the call: %+v", call, got.Document, during)
		return
	}
	if earlier, ok := tied[answer.Conn]; ok {
		t.Errorf("FetchHealth call %d returned the answer of connection %d, which also carried the answer call %d returned", call, answer.Conn, earlier)
	}
	tied[answer.Conn] = call
	want := shimTParsed{OK: true, HasServingVersion: true, ServingVersion: answer.Version, ProxyRecovery: true, Document: answer.Body}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("FetchHealth call %d (-want +got):\n%s", call, diff)
	}
}

// shimTFixture is the loopback server one health read is made against.
type shimTFixture struct {
	// port is the port FetchHealth is called on.
	port uint16
	// requests returns the requests the target handled, as "METHOD target User-Agent" lines, or as "METHOD target"
	// lines for a raw server.
	requests func() []string
	// answers returns, when the target varies its answer, the body each handled request was answered with and the
	// identity of its connection, in the order the requests arrived.
	answers func() []shimTAnswer
	// stray returns the requests that reached a server FetchHealth must never ask.
	stray func() int
	// stop closes the connections and waits for the server to shut down.
	stop func()
}

// TestFetchHealth decides one health read. On loopback sockets, what only a real socket shows: a GET of /healthz with
// the product's User-Agent and a connection of its own, its body read whatever the status, never a redirect followed,
// a 3xx with a nonempty Location giving no document and one with an absent or empty Location parsed, a body over
// 1 MiB or cut short refused, and anything that is not one JSON document giving nil. A real socket never requires
// a document, because a legal phase timeout shorter than its round trip ends the read with none; a document it
// returns is decided. On fake time, through the dial seam: every document an immediate answer carries is returned,
// each read on a GET and a connection of its own; the call has returned once 2 s from its entry have passed, with one
// budget for dial, headers and body together; a caller's cancellation, during a held GET or a partial body, ends the
// call and closes the exchange at once; and a context that has already ended dials nothing.
func TestFetchHealth(t *testing.T) {
	healthyDoc := func() *shimTParsed {
		return &shimTParsed{OK: true, HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true, Document: shimTHealthyBody}
	}

	t.Run("loopback", func(t *testing.T) {
		served := func(t *testing.T, handler func(s *shimTServer, w http.ResponseWriter, r *http.Request)) *shimTFixture {
			s := shimTServe(t, handler)
			return &shimTFixture{
				port: s.port(),
				requests: func() []string {
					var out []string
					for _, r := range s.seen() {
						out = append(out, r.Method+" "+r.Target+" "+strings.Join(r.UserAgent, "|"))
					}
					return out
				},
				stray: func() int { return 0 },
				stop:  s.stop,
			}
		}
		answer := func(status int, body string) func(*testing.T) *shimTFixture {
			return func(t *testing.T) *shimTFixture {
				return served(t, func(_ *shimTServer, w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(status)
					_, _ = w.Write([]byte(body))
				})
			}
		}
		// fresh answers every request with a document of its own, whose supervisor version counts the requests.
		fresh := func(t *testing.T) *shimTFixture {
			var mu sync.Mutex
			var answers []shimTAnswer
			f := served(t, func(_ *shimTServer, w http.ResponseWriter, r *http.Request) {
				id, _ := r.Context().Value(shimTConnKey{}).(int64)
				mu.Lock()
				version := fmt.Sprintf("0.%d.0", 50+len(answers))
				body := fmt.Sprintf(`{"ok":true,"supervisorVersion":%q,"proxyRecovery":true}`, version)
				answers = append(answers, shimTAnswer{Conn: id, Version: version, Body: body})
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			})
			f.answers = func() []shimTAnswer {
				mu.Lock()
				defer mu.Unlock()
				return slices.Clone(answers)
			}
			return f
		}
		decoyServer := func(t *testing.T) *shimTServer {
			return shimTServe(t, func(_ *shimTServer, w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(shimTHealthyBody)) })
		}
		raw := func(response func(decoy uint16) string) func(*testing.T) *shimTFixture {
			return func(t *testing.T) *shimTFixture {
				decoy := decoyServer(t)
				s := shimTServeRaw(t, response(decoy.port()))
				return &shimTFixture{
					port:     s.port(),
					requests: s.requestTargets,
					stray:    func() int { return len(decoy.seen()) },
					stop:     func() { s.stop(); decoy.stop() },
				}
			}
		}
		redirectTo := func(status int, location func(port uint16) string) func(*testing.T) *shimTFixture {
			return func(t *testing.T) *shimTFixture {
				decoy := decoyServer(t)
				var elsewhere atomic.Int64
				f := served(t, func(_ *shimTServer, w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/healthz" {
						elsewhere.Add(1)
						_, _ = w.Write([]byte(shimTHealthyBody))
						return
					}
					w.Header().Set("Location", location(decoy.port()))
					w.WriteHeader(status)
					_, _ = w.Write([]byte(shimTHealthyBody))
				})
				stop := f.stop
				f.stop = func() { stop(); decoy.stop() }
				f.stray = func() int { return len(decoy.seen()) + int(elsewhere.Load()) }
				return f
			}
		}
		refused := func(t *testing.T) *shimTFixture {
			ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			var wg sync.WaitGroup
			wg.Go(func() {
				for {
					conn, err := ln.Accept()
					if err != nil {
						return
					}
					_ = conn.Close()
				}
			})
			var once sync.Once
			stop := func() { once.Do(func() { _ = ln.Close(); wg.Wait() }) }
			t.Cleanup(stop)
			return &shimTFixture{port: uint16(ln.Addr().(*net.TCPAddr).Port), requests: func() []string { return nil }, stray: func() int { return 0 }, stop: stop}
		}

		tests := map[string]struct {
			setup func(*testing.T) *shimTFixture
			want  *shimTParsed
			// requests lists the requests the target may handle, in order, when the case decides them.
			requests []string
			// want is the document a call that returns one must return; nil when no call may return one. calls is
			// the number of FetchHealth calls the case makes, one when zero; fresh ties every document returned to
			// an answer given during that call, on a connection no other returned document came on, in place of want.
			calls int
			fresh bool
		}{
			"success: a healthy answer is asked for with one GET of /healthz carrying the product's User-Agent and returned as it is": {
				setup:    answer(http.StatusOK, shimTHealthyBody),
				want:     healthyDoc(),
				requests: []string{"GET /healthz model-gateway"},
			},
			"success: the body of a 503 answer is parsed": {
				setup: answer(http.StatusServiceUnavailable, `{"ok":false,"version":"0.50.0"}`),
				want:  &shimTParsed{HasServingVersion: true, ServingVersion: "0.50.0", Document: `{"ok":false,"version":"0.50.0"}`},
			},
			"success: the body of a 500 answer is parsed, also when it says ok": {
				setup: answer(http.StatusInternalServerError, `{"ok":true}`),
				want:  &shimTParsed{OK: true, Document: `{"ok":true}`},
			},
			"success: the body of a 404 answer is parsed": {
				setup: answer(http.StatusNotFound, `{"ok":false}`),
				want:  &shimTParsed{Document: `{"ok":false}`},
			},
			"success: a document a read returns is the answer to a GET of its own on a connection of its own": {
				setup:    fresh,
				calls:    2,
				fresh:    true,
				requests: []string{"GET /healthz model-gateway", "GET /healthz model-gateway"},
			},
			"success: a 302 without a Location is parsed like any other answer": {
				setup:    raw(func(uint16) string { return shimTResponse("302 Found", nil, shimTHealthyBody, len(shimTHealthyBody)) }),
				want:     healthyDoc(),
				requests: []string{"GET /healthz"},
			},
			"success: a 302 with an empty Location is parsed like any other answer": {
				setup: raw(func(uint16) string {
					return shimTResponse("302 Found", []string{"Location: "}, shimTHealthyBody, len(shimTHealthyBody))
				}),
				want:     healthyDoc(),
				requests: []string{"GET /healthz"},
			},
			"success: a 300 without a Location is parsed like any other answer": {
				setup: raw(func(uint16) string {
					return shimTResponse("300 Multiple Choices", nil, shimTHealthyBody, len(shimTHealthyBody))
				}),
				want: healthyDoc(),
			},
			"error: a 302 with a Location on the wire is no document and is not followed": {
				setup: raw(func(decoy uint16) string {
					return shimTResponse("302 Found", []string{fmt.Sprintf("Location: http://127.0.0.1:%d/healthz", decoy)}, shimTHealthyBody, len(shimTHealthyBody))
				}),
				requests: []string{"GET /healthz"},
			},
			"error: a 300 with a Location and a valid body is no document": {
				setup: raw(func(decoy uint16) string {
					return shimTResponse("300 Multiple Choices", []string{fmt.Sprintf("Location: http://127.0.0.1:%d/healthz", decoy)}, shimTHealthyBody, len(shimTHealthyBody))
				}),
				requests: []string{"GET /healthz"},
			},
			"error: a 301 to another loopback server is no document and is not followed": {
				setup:    redirectTo(http.StatusMovedPermanently, func(port uint16) string { return fmt.Sprintf("http://127.0.0.1:%d/healthz", port) }),
				requests: []string{"GET /healthz model-gateway"},
			},
			"error: a 307 to another path of the same server is no document and is not followed": {
				setup:    redirectTo(http.StatusTemporaryRedirect, func(uint16) string { return "/moved" }),
				requests: []string{"GET /healthz model-gateway"},
			},
			"error: a body one byte over 1 MiB is no document": {
				setup: answer(http.StatusOK, shimTPadded(shimTBodyLimit+1)),
			},
			"error: a body far over 1 MiB is no document": {
				setup: answer(http.StatusOK, shimTPadded(8*shimTBodyLimit)),
			},
			"error: a valid document padded with whitespace beyond 1 MiB is no document": {
				setup: answer(http.StatusOK, shimTSpaced(shimTBodyLimit+1)),
			},
			"error: a valid document whose body is shorter than its Content-Length is no document": {
				setup: raw(func(uint16) string { return shimTResponse("200 OK", nil, shimTHealthyBody, len(shimTHealthyBody)+16) }),
			},
			"error: a body that is not JSON is no document": {
				setup: answer(http.StatusOK, "ok\n"),
			},
			"error: an empty body is no document": {
				setup: answer(http.StatusOK, ""),
			},
			"error: a connection closed without an answer is no document": {
				setup: refused,
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				f := tt.setup(t)
				calls := max(tt.calls, 1)
				tiedConns := map[int64]int{}
				for i := range calls {
					var before int
					if tt.fresh {
						before = len(f.answers())
					}
					h, ok := shimTFetch(t, t.Context(), f.port, f.stop)
					if !ok {
						break
					}
					var got *shimTParsed
					if h != nil {
						p := shimTParsedOf(*h)
						got = &p
					}
					// On a real socket a legal phase timeout shorter than the round trip ends the read with no document,
					// so no document is required here: one that is returned is decided, and the controlled-time rows
					// require it.
					if got == nil {
						continue
					}
					if tt.fresh {
						shimTTie(t, i+1, *got, f.answers()[before:], tiedConns)
						continue
					}
					if diff := gocmp.Diff(tt.want, got); diff != "" {
						t.Errorf("FetchHealth call %d (-want +got):\n%s", i+1, diff)
					}
				}
				f.stop()
				if tt.requests != nil {
					// Every request the server handled must be the expected one; that one was sent is decided by the
					// result where the result needs it.
					got := f.requests()
					if len(got) > len(tt.requests) {
						t.Errorf("the server handled %d requests %q; want at most %d", len(got), got, len(tt.requests))
					}
					for i, g := range got {
						if i < len(tt.requests) && g != tt.requests[i] {
							t.Errorf("request %d the server handled is %q; want %q", i+1, g, tt.requests[i])
						}
					}
				}
				if n := f.stray(); n != 0 {
					t.Errorf("a redirect was followed: %d requests reached its target", n)
				}
			})
		}
	})

	t.Run("controlled time", func(t *testing.T) {
		// events is what a bubble server reports to its row: got is closed once the request was read, and body once
		// the client read a body write that came after the headers, which it reads only when it reads the body.
		type events struct {
			got, body chan struct{}
		}
		headers := "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n"
		// hold keeps the exchange open until the client closes it.
		hold := func(closed <-chan struct{}) { <-closed }
		// heldBody sends the headers after delay, then a separate start of the body, and holds the rest.
		heldBody := func(delay time.Duration) func(conn net.Conn, closed <-chan struct{}, ev *events) {
			return func(conn net.Conn, closed <-chan struct{}, ev *events) {
				close(ev.got)
				if delay > 0 {
					select {
					case <-time.After(delay):
					case <-closed:
						return
					}
				}
				if _, err := io.WriteString(conn, headers); err != nil {
					return
				}
				if _, err := io.WriteString(conn, `{"ok":true,"pad":"x`); err != nil {
					return
				}
				close(ev.body)
				hold(closed)
			}
		}
		silent := func(_ net.Conn, closed <-chan struct{}, ev *events) {
			close(ev.got)
			hold(closed)
		}
		// answer writes the whole response at once, the instant the request was read.
		answer := func(response string) func(conn net.Conn, closed <-chan struct{}, ev *events) {
			return func(conn net.Conn, _ <-chan struct{}, ev *events) {
				close(ev.got)
				_, _ = io.WriteString(conn, response)
			}
		}
		complete := func(body string) func(conn net.Conn, closed <-chan struct{}, ev *events) {
			return answer(shimTResponse("200 OK", nil, body, len(body)))
		}
		const callerDeadline = 500 * time.Millisecond
		tests := map[string]struct {
			// serve answers the one request on the server end of the pipe; closed is closed when the server reads
			// the end of the client's input, which lets a held answer end with the exchange and decides nothing.
			serve func(conn net.Conn, closed <-chan struct{}, ev *events)
			// dialDelay is how long a dial through the seam takes unless its context ends first.
			dialDelay time.Duration
			// ended runs the read with a context that has already ended; deadline gives the caller's context a
			// deadline of its own, earlier than the unit's 2 s.
			ended    bool
			deadline time.Duration
			// cancelOn, when set, selects the event on which the row cancels the caller's context, once every goroutine
			// of the bubble has settled at that instant.
			cancelOn func(ev *events) <-chan struct{}
			// want is the document the call must return; nil for no document.
			want *shimTParsed
		}{
			"success: a healthy document served through the seam is returned": {
				serve: complete(shimTHealthyBody),
				want:  healthyDoc(),
			},
			// The answers a real socket may lose to a legal phase timeout are required here: an immediate answer
			// lets no timer run, so every legal phase timeout returns the document.
			"success: the body of a 503 answer served through the seam is returned as its document": {
				serve: answer(shimTResponse("503 Service Unavailable", nil, `{"ok":false,"version":"0.50.0"}`, len(`{"ok":false,"version":"0.50.0"}`))),
				want:  &shimTParsed{HasServingVersion: true, ServingVersion: "0.50.0", Document: `{"ok":false,"version":"0.50.0"}`},
			},
			"success: the body of a 500 answer served through the seam is returned, also when it says ok": {
				serve: answer(shimTResponse("500 Internal Server Error", nil, `{"ok":true}`, len(`{"ok":true}`))),
				want:  &shimTParsed{OK: true, Document: `{"ok":true}`},
			},
			"success: the body of a 404 answer served through the seam is returned": {
				serve: answer(shimTResponse("404 Not Found", nil, `{"ok":false}`, len(`{"ok":false}`))),
				want:  &shimTParsed{Document: `{"ok":false}`},
			},
			"success: a 302 without a Location served through the seam is returned like any other answer": {
				serve: answer(shimTResponse("302 Found", nil, shimTHealthyBody, len(shimTHealthyBody))),
				want:  healthyDoc(),
			},
			"success: a 302 with an empty Location served through the seam is returned like any other answer": {
				serve: answer(shimTResponse("302 Found", []string{"Location: "}, shimTHealthyBody, len(shimTHealthyBody))),
				want:  healthyDoc(),
			},
			"success: a 300 without a Location served through the seam is returned like any other answer": {
				serve: answer(shimTResponse("300 Multiple Choices", nil, shimTHealthyBody, len(shimTHealthyBody))),
				want:  healthyDoc(),
			},
			// The whole body is written with the headers, so on fake time it is all there at the instant the headers are;
			// no timer has to run for the client to read it. A client that waits on a timer before reading bytes that
			// are already there and then gives up at its own body deadline is not one the contract has to admit, and
			// accepting no document here would let a client that refuses a body of exactly the limit pass.
			"success: a body of exactly 1 MiB served through the seam is a document": {
				serve: complete(shimTPadded(shimTBodyLimit)),
				want:  &shimTParsed{OK: true, Document: shimTPadded(shimTBodyLimit)},
			},
			"error: a server that never answers ends the call and closes the exchange by 2 s from its entry": {
				serve: silent,
			},
			"error: a trickled body ends the call and closes the exchange by 2 s from its entry": {
				serve: func(conn net.Conn, closed <-chan struct{}, ev *events) {
					close(ev.got)
					// The start of the body goes with the headers and one more byte right after them, so that a
					// client that reads the body sees it trickle from the first instant.
					if _, err := io.WriteString(conn, headers+`{"ok":true,"pad":"x`); err != nil {
						return
					}
					if _, err := io.WriteString(conn, "x"); err != nil {
						return
					}
					for range int(shimTStall / (500 * time.Millisecond)) {
						select {
						case <-time.After(500 * time.Millisecond):
						case <-closed:
							return
						}
						if _, err := io.WriteString(conn, "x"); err != nil {
							return
						}
					}
					_, _ = io.WriteString(conn, `"}`)
				},
			},
			"error: headers after 1 s and a held body share one budget that ends the call and closes the exchange by 2 s from its entry": {
				serve: heldBody(time.Second),
			},
			"error: a dial that takes 1 s is inside the budget that ends the call by 2 s from its entry": {
				dialDelay: time.Second,
				serve:     heldBody(500 * time.Millisecond),
			},
			"error: a dial held past 2 s ends the call and the dial by 2 s from its entry": {
				dialDelay: 3 * time.Second,
				serve:     heldBody(0),
			},
			"error: a caller's deadline earlier than 2 s ends the call and closes the exchange by that deadline": {
				serve:    silent,
				deadline: callerDeadline,
			},
			"error: a caller's cancellation while the server holds the GET ends the call and closes the exchange at once": {
				serve:    silent,
				cancelOn: func(ev *events) <-chan struct{} { return ev.got },
			},
			"error: a caller's cancellation after the client read part of the body ends the call and closes the exchange at once": {
				serve:    heldBody(0),
				cancelOn: func(ev *events) <-chan struct{} { return ev.body },
			},
			"error: a context that has already ended reads nothing and dials nothing": {
				serve: complete(shimTHealthyBody),
				ended: true,
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				// A row that requires a document asks for a port the test owns, so that a client that ignores its
				// port fails the address check.
				port := shimTPipePort
				if tt.want != nil {
					port = shimTOwnedPort(t)
				}
				synctest.Test(t, func(t *testing.T) {
					ev := &events{got: make(chan struct{}), body: make(chan struct{})}
					p := shimTServePipe(t, tt.dialDelay, func(conn net.Conn, closed <-chan struct{}) { tt.serve(conn, closed, ev) })
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					ceiling := shimTFetchBound
					if tt.deadline > 0 {
						var cancelDeadline context.CancelFunc
						ctx, cancelDeadline = context.WithTimeout(ctx, tt.deadline)
						defer cancelDeadline()
						ceiling = tt.deadline
					}
					if tt.ended {
						cancel()
					}
					start := time.Now()
					done := shimTFetchAsync(ctx, port)
					var r shimTFetched
					returned := false
					receive := func() bool {
						if !returned {
							select {
							case r = <-done:
								returned = true
							default:
							}
						}
						return returned
					}
					// settledAtReturn is taken at the instant the call returned, before anything is torn down: every
					// dial must have ended and the client must have closed every connection the seam handed it.
					settledAtReturn := func(when string) {
						synctest.Wait()
						dialling, open := p.settled()
						if dialling > 0 {
							t.Errorf("FetchHealth returned %s with %d dials still in progress", when, dialling)
						}
						if open > 0 {
							t.Errorf("FetchHealth returned %s but had not closed %d of the connections the seam handed it", when, open)
						}
					}
					// awaitCeiling waits for the call's result or its ceiling, whichever comes first.
					awaitCeiling := func() {
						timer := time.NewTimer(ceiling - time.Since(start))
						defer timer.Stop()
						select {
						case r = <-done:
							returned = true
						case <-timer.C:
							// A result due at the ceiling itself is delivered once the bubble settles at that instant.
							synctest.Wait()
							receive()
						}
						if !returned {
							t.Errorf("FetchHealth had not returned when %v from its entry had passed", ceiling)
							return
						}
						settledAtReturn(fmt.Sprintf("after %v", time.Since(start)))
					}
					switch {
					case tt.ended:
						synctest.Wait()
						if !receive() {
							t.Errorf("FetchHealth had not returned for a context that had already ended")
						} else {
							settledAtReturn("for a context that had already ended")
						}
					case tt.cancelOn == nil:
						awaitCeiling()
					default:
						// The event the row cancels on and the result race against the contract's ceiling, never
						// against a watchdog: whichever comes first, the bubble settles at that instant, so that a
						// result due at the same instant is taken there, and every result is held to the ceiling
						// measured from the call's entry, however late the event came.
						event := tt.cancelOn(ev)
						timer := time.NewTimer(ceiling - time.Since(start))
						defer timer.Stop()
						select {
						case <-event:
						case r = <-done:
							returned = true
						case <-timer.C:
						}
						synctest.Wait()
						receive()
						switch elapsed := time.Since(start); {
						case returned:
							// Returning before the row cancels is legal: only the ceiling and the closure decide.
							if elapsed > ceiling {
								t.Errorf("FetchHealth returned after %v; it must have returned by %v from its entry", elapsed, ceiling)
							}
							settledAtReturn(fmt.Sprintf("after %v, before the caller cancelled", elapsed))
						case elapsed >= ceiling || !shimTClosed(event):
							t.Errorf("FetchHealth had not returned when %v from its entry had passed", ceiling)
						default:
							cancelled := time.Now()
							cancel()
							synctest.Wait()
							if !receive() {
								t.Errorf("FetchHealth had not returned after the caller cancelled, with no time passed since the cancellation")
								break
							}
							settledAtReturn("after the cancellation, with no time passed since it")
							if d := time.Since(cancelled); d != 0 {
								t.Errorf("%v of fake time passed after the cancellation; it must end the call at once", d)
							}
						}
					}
					if !returned {
						cancel()
						if r, returned = shimTReceive(done, shimTWatchdog); !returned {
							p.closeAll()
							if r, returned = shimTReceive(done, shimTWatchdog); !returned {
								t.Fatalf("FetchHealth did not return after its context was cancelled and its pipes closed")
							}
						}
					}
					p.finish()
					if r.panicked != nil {
						t.Errorf("FetchHealth panicked: %v", r.panicked)
						return
					}
					var got *shimTParsed
					if r.health != nil {
						g := shimTParsedOf(*r.health)
						got = &g
					}
					if diff := gocmp.Diff(tt.want, got); diff != "" {
						t.Errorf("FetchHealth (-want +got):\n%s", diff)
					}
					maxDials := 1
					if tt.ended {
						maxDials = 0
					}
					p.check(t, maxDials, port)
				})
			})
		}

		// Two reads against a server that answers every request at once with a document of its own, and that keeps
		// a connection open for a further request, so that a client may reuse it or not: each read must return the
		// answer to a GET made during that read, on a connection no earlier document came on.
		t.Run("success: every read makes a GET of its own on a connection of its own and returns that GET's answer", func(t *testing.T) {
			port := shimTOwnedPort(t)
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				var answers []shimTAnswer
				var conns int64
				p := shimTServePipeWhole(t, func(p *shimTPipe, conn net.Conn) {
					mu.Lock()
					conns++
					id := conns
					mu.Unlock()
					reader := bufio.NewReader(conn)
					for {
						req, err := http.ReadRequest(reader)
						if err != nil {
							return
						}
						_ = req.Body.Close()
						p.record(req)
						mu.Lock()
						version := fmt.Sprintf("0.%d.0", 50+len(answers))
						body := fmt.Sprintf(`{"ok":true,"supervisorVersion":%q,"proxyRecovery":true}`, version)
						answers = append(answers, shimTAnswer{Conn: id, Version: version, Body: body})
						mu.Unlock()
						if _, err := fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body); err != nil {
							return
						}
					}
				})
				seen := func() []shimTAnswer {
					mu.Lock()
					defer mu.Unlock()
					return slices.Clone(answers)
				}
				tied := map[int64]int{}
				for i := range 2 {
					before := len(seen())
					ctx, cancel := context.WithCancel(t.Context())
					done := shimTFetchAsync(ctx, port)
					// The ceiling is inclusive: a result due at the ceiling itself is delivered once the bubble
					// settles at that instant.
					var r shimTFetched
					returned := false
					timer := time.NewTimer(shimTFetchBound)
					select {
					case r = <-done:
						returned = true
					case <-timer.C:
						synctest.Wait()
						select {
						case r = <-done:
							returned = true
						default:
						}
					}
					timer.Stop()
					if returned {
						// At the return, before any cancellation or teardown, the client must have closed every
						// connection the seam handed it.
						synctest.Wait()
						if dialling, open := p.settled(); dialling > 0 || open > 0 {
							t.Errorf("FetchHealth call %d returned with %d dials in progress and %d of the connections the seam handed it not closed", i+1, dialling, open)
						}
					} else {
						t.Errorf("FetchHealth call %d had not returned when %v from its entry had passed", i+1, shimTFetchBound)
						cancel()
						p.closeAll()
						if r, returned = shimTReceive(done, shimTWatchdog); !returned {
							t.Fatalf("FetchHealth did not return after its context was cancelled and its pipes closed")
						}
					}
					cancel()
					if r.panicked != nil {
						t.Errorf("FetchHealth call %d panicked: %v", i+1, r.panicked)
						break
					}
					if r.health == nil {
						t.Errorf("FetchHealth call %d returned no document for an answer given at once; the server answered %+v during it", i+1, seen()[before:])
						continue
					}
					shimTTie(t, i+1, shimTParsedOf(*r.health), seen()[before:], tied)
				}
				p.finish()
				p.check(t, 2, port)
			})
		})
	})
}
