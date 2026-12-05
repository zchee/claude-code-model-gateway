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

package localprov_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/localprov"
)

const (
	// abandonReturnMargin bounds how long after its deadline, or after the caller's context ended, a probe may still
	// return. It bounds elapsed time only; no ordering is inferred from it.
	abandonReturnMargin = time.Second
	// abandonPeerMargin bounds how long after a probe returned the server may still see one of its connections open.
	// It is an eventual integration check; the client-side order is measured by the event clock.
	abandonPeerMargin = 500 * time.Millisecond
	// abandonDialLinger is how long the stand-in dial keeps running after its context ended, so a probe that cancels
	// a dial without waiting for it returns while the dial still runs.
	abandonDialLinger = 200 * time.Millisecond
	// abandonCloseLinger is how long Close on a dialled connection takes after the real connection closed, so a
	// probe that leaves the close to a goroutine it does not wait for returns before the close completes.
	abandonCloseLinger = 100 * time.Millisecond
	// abandonWaitLimit bounds every wait of a fixture for a goroutine, a connection or a dial call.
	abandonWaitLimit = 10 * time.Second
	// abandonTrickleEvery is the gap between two bytes of a body that never ends.
	abandonTrickleEvery = 50 * time.Millisecond
	// abandonWindow is the llama-server window, and the LM Studio model window, an answering server reports.
	abandonWindow = 40960
)

// eventClock orders observations made on different goroutines: each observation takes the next number, so one
// that happened before another, through a channel, a lock or a join, has the smaller number.
type eventClock struct {
	last atomic.Int64
}

func (c *eventClock) tick() int64 { return c.last.Add(1) }

// dialMode is how a stand-in dial behaves.
type dialMode int

const (
	// dialHangs never connects: it returns abandonDialLinger after its context ends, or when the fixture releases it.
	dialHangs dialMode = iota
	// dialPasses dials the address over loopback with a plain net.Dialer and tracks the connection's Close.
	dialPasses
	// dialRefuses fails at once; it stands in for a dial the probe must not consult.
	dialRefuses
)

// trackedConn is a dialled connection whose Close records, on the event clock, when it completed.
type trackedConn struct {
	net.Conn
	clock    *eventClock
	closedAt atomic.Int64
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	linger := time.NewTimer(abandonCloseLinger)
	<-linger.C
	c.closedAt.CompareAndSwap(0, c.clock.tick())
	return err
}

// dialCall is one call of the stand-in dial. conn and localAddr are written before returned is closed.
type dialCall struct {
	address      string
	returned     chan struct{}
	returnedAt   atomic.Int64
	contextEnded atomic.Bool
	conn         *trackedConn
	// localAddr is the client end of the connection a successful dial returned.
	localAddr string
}

// standInDial is the dial override of one probe; it records every call.
type standInDial struct {
	mode  dialMode
	clock *eventClock
	// onEnter, when set, runs at the start of every call, on the dialling goroutine.
	onEnter func()

	release     chan struct{}
	releaseOnce sync.Once

	mu    sync.Mutex
	calls []*dialCall
}

// newStandInDial returns a dial override; its cleanup releases and joins every call, bounded.
func newStandInDial(t *testing.T, mode dialMode, clock *eventClock, onEnter func()) *standInDial {
	t.Helper()
	d := &standInDial{mode: mode, clock: clock, onEnter: onEnter, release: make(chan struct{})}
	t.Cleanup(func() {
		d.releaseAll()
		d.join(t)
	})
	return d
}

func (d *standInDial) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	call := &dialCall{address: address, returned: make(chan struct{})}
	d.mu.Lock()
	d.calls = append(d.calls, call)
	d.mu.Unlock()
	defer func() {
		call.returnedAt.Store(d.clock.tick())
		close(call.returned)
	}()
	if d.onEnter != nil {
		d.onEnter()
	}
	switch d.mode {
	case dialPasses:
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		call.conn = &trackedConn{Conn: conn, clock: d.clock}
		call.localAddr = conn.LocalAddr().String()
		return call.conn, nil
	case dialRefuses:
		return nil, errors.New("the probe's dial override was consulted")
	}
	select {
	case <-ctx.Done():
		call.contextEnded.Store(true)
		linger := time.NewTimer(abandonDialLinger)
		defer linger.Stop()
		select {
		case <-linger.C:
		case <-d.release:
		}
		return nil, ctx.Err()
	case <-d.release:
		return nil, errors.New("dial released by the test fixture")
	}
}

func (d *standInDial) releaseAll() {
	d.releaseOnce.Do(func() { close(d.release) })
}

func (d *standInDial) snapshot() []*dialCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.calls)
}

// join waits, bounded, for every call to return; a call that starts while it waits is waited for too.
func (d *standInDial) join(t *testing.T) {
	t.Helper()
	timer := time.NewTimer(abandonWaitLimit)
	defer timer.Stop()
	for joined := 0; ; {
		calls := d.snapshot()
		if joined == len(calls) {
			return
		}
		select {
		case <-calls[joined].returned:
			joined++
		case <-timer.C:
			select {
			case <-calls[joined].returned:
				joined++
				continue
			default:
			}
			t.Errorf("fixture failure: a call of the stand-in dial for %s had not returned %v after it was released", calls[joined].address, abandonWaitLimit)
			return
		}
	}
}

// requireReturnedBefore reports every call whose return was not observed before the probe's return, and when
// wantContextEnded is set every call whose context had not ended.
func (d *standInDial) requireReturnedBefore(t *testing.T, run *probeRun, wantContextEnded bool) {
	t.Helper()
	calls := d.snapshot()
	if len(calls) == 0 {
		t.Fatal("inconclusive: the probe's default transport never called the probe's dial override")
	}
	for i, call := range calls {
		if at := call.returnedAt.Load(); at == 0 || at > run.returnedAt {
			t.Errorf("dial %d of %d (%s) had not returned when the probe returned", i+1, len(calls), call.address)
			continue
		}
		if wantContextEnded && !call.contextEnded.Load() {
			t.Errorf("dial %d of %d (%s) returned without its context having ended", i+1, len(calls), call.address)
		}
	}
}

// requireClosedBefore reports every connection the override dialled whose Close had not completed when the probe
// returned.
func (d *standInDial) requireClosedBefore(t *testing.T, run *probeRun) {
	t.Helper()
	var conns []*trackedConn
	for _, call := range d.snapshot() {
		select {
		case <-call.returned:
			if call.conn != nil {
				conns = append(conns, call.conn)
			}
		default:
		}
	}
	if len(conns) == 0 {
		t.Fatal("inconclusive: the probe dialled no connection through its dial override")
	}
	for i, conn := range conns {
		if at := conn.closedAt.Load(); at == 0 || at > run.returnedAt {
			t.Errorf("Close on connection %d of %d had not completed when the probe returned", i+1, len(conns))
		}
	}
}

// requireAccepted reports every connection the server accepted whose client end is not the local end of a
// connection the override returned. A dial that failed, was cancelled, or returned a connection the server never
// accepted credits nothing and is not an error.
func (d *standInDial) requireAccepted(t *testing.T, conns []*peerConn) {
	t.Helper()
	dialled := make(map[string]bool)
	for _, call := range d.snapshot() {
		select {
		case <-call.returned:
			if call.conn != nil {
				dialled[call.localAddr] = true
			}
		default:
		}
	}
	for i, c := range conns {
		if !dialled[c.remoteAddr] {
			t.Errorf("connection %d of %d, from %s, was not dialled through the probe's dial override", i+1, len(conns), c.remoteAddr)
		}
	}
}

// probeRun is one probe a test runs on a goroutine it owns. returnedAt is the event clock's number taken on that
// goroutine right after the probe returned; returnedTime is the time of the same observation.
type probeRun struct {
	done         chan struct{}
	state        any
	returnedAt   int64
	returnedTime time.Time
}

// startProbe runs probe on a goroutine the test owns. Its cleanup, registered after the fixture's own, runs first:
// it calls each of stop, which ends the fixture's input and output, and only then joins the goroutine, bounded.
func startProbe(t *testing.T, clock *eventClock, probe func() any, stop ...func()) *probeRun {
	t.Helper()
	run := &probeRun{done: make(chan struct{})}
	go func() {
		defer close(run.done)
		state := probe()
		run.returnedAt = clock.tick()
		run.returnedTime = time.Now()
		run.state = state
	}()
	t.Cleanup(func() {
		for _, f := range stop {
			f()
		}
		timer := time.NewTimer(abandonWaitLimit)
		defer timer.Stop()
		select {
		case <-run.done:
		case <-timer.C:
			select {
			case <-run.done:
			default:
				t.Errorf("fixture failure: the probe goroutine had not returned %v after the fixture ended its input and output", abandonWaitLimit)
			}
		}
	})
	return run
}

// wait reports whether the probe returned within limit.
func (r *probeRun) wait(t *testing.T, limit time.Duration) bool {
	t.Helper()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-r.done:
		return true
	case <-timer.C:
		select {
		case <-r.done:
			return true
		default:
		}
		t.Errorf("the probe had not returned %v after it started", limit)
		return false
	}
}

// localProbe is one of the two probes, run against a loopback port.
type localProbe struct {
	run func(ctx context.Context, port uint16, configDir string, opts localprov.ProbeOptions) any
	// path is the path of the first URL the probe requests.
	path string
	// failed is the state of a probe that ended with failure.
	failed func(port uint16, failure string) any
	// answered is the state of a probe answered with the body answer returns.
	answered func(port uint16) any
	answer   func(t *testing.T) []byte
}

func loopbackBase(port uint16) string { return "http://127.0.0.1:" + strconv.Itoa(int(port)) }

func (p localProbe) url(port uint16) string { return loopbackBase(port) + p.path }

var (
	llamaLocalProbe = localProbe{
		run: func(ctx context.Context, port uint16, _ string, opts localprov.ProbeOptions) any {
			return localprov.ProbeLlama(ctx, mapLookup(map[string]string{"CCP_LLAMA_PORT": strconv.Itoa(int(port))}), opts)
		},
		path: "/props",
		failed: func(port uint16, failure string) any {
			return localprov.LlamaState{Port: port, Configured: true, Error: failure}
		},
		answered: func(port uint16) any {
			return localprov.LlamaState{Port: port, Configured: true, Reachable: true, ContextWindow: abandonWindow}
		},
		answer: func(t *testing.T) []byte { return llamaPropsBody(t, abandonWindow, 0) },
	}
	studioLocalProbe = localProbe{
		run: func(ctx context.Context, port uint16, configDir string, opts localprov.ProbeOptions) any {
			return localprov.ProbeStudio(ctx, mapLookup(map[string]string{"CCP_LMSTUDIO_BASE_URL": loopbackBase(port)}), configDir, opts)
		},
		path: "/api/v1/models",
		failed: func(port uint16, failure string) any {
			return localprov.StudioState{Enabled: true, BaseURL: loopbackBase(port), Error: failure}
		},
		answered: func(port uint16) any {
			return localprov.StudioState{
				Enabled:   true,
				BaseURL:   loopbackBase(port),
				Reachable: true,
				Models:    []localprov.Model{{Key: "qwen3-coder-30b", Loaded: true, ContextWindow: abandonWindow}},
			}
		},
		answer: func(t *testing.T) []byte { return studioModelsBody(t, abandonWindow) },
	}
)

// TestProbeAbandonsConnectThatNeverCompletes probes through the default transport while the probe's dial never
// connects: it returns only after its context ended, and then only after abandonDialLinger. The probe still reports
// its timeout or its cancellation, and the dial's context has ended and the dial has returned before the probe
// returns, whichever of the probe's deadline and the caller's context ends first.
func TestProbeAbandonsConnectThatNeverCompletes(t *testing.T) {
	tests := map[string]struct {
		probe localProbe
		// client is the client the probe is given; every shape here selects the default transport.
		client *http.Client
		// timeout is the probe's configured deadline; zero is the default.
		timeout time.Duration
		// callerEnds cancels the caller's context as the dial starts.
		callerEnds bool
	}{
		"error: llama-server probe without a client abandons the connect at the probe deadline": {
			probe: llamaLocalProbe,
		},
		"error: llama-server probe with a client without a transport abandons the connect at the probe deadline": {
			probe:  llamaLocalProbe,
			client: &http.Client{},
		},
		"error: llama-server probe with a client naming the process default transport abandons the connect at the probe deadline": {
			probe:  llamaLocalProbe,
			client: &http.Client{Transport: http.DefaultTransport},
		},
		"error: LM Studio probe without a client abandons the connect at the probe deadline": {
			probe: studioLocalProbe,
		},
		"error: llama-server probe abandons the connect at a configured deadline": {
			probe:   llamaLocalProbe,
			timeout: 600 * time.Millisecond,
		},
		"error: llama-server probe abandons the connect when the caller's context ends first": {
			probe:      llamaLocalProbe,
			timeout:    time.Minute,
			callerEnds: true,
		},
		"error: LM Studio probe abandons the connect when the caller's context ends first": {
			probe:      studioLocalProbe,
			timeout:    time.Minute,
			callerEnds: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// A probe that bypassed its dial override would be refused by this closed port, never reach another host.
			port := closedLoopbackPort(t)
			configDir := t.TempDir()
			ctx, cancel := context.WithCancel(t.Context())
			var canceledAt atomic.Pointer[time.Time]
			var onEnter func()
			if tt.callerEnds {
				onEnter = func() {
					now := time.Now()
					canceledAt.CompareAndSwap(nil, &now)
					cancel()
				}
			}
			var clock eventClock
			dial := newStandInDial(t, dialHangs, &clock, onEnter)
			bound := tt.timeout
			if bound <= 0 {
				bound = localprov.DefaultProbeTimeout
			}
			opts := localprov.WithProbeDial(localprov.ProbeOptions{Client: tt.client, Timeout: tt.timeout}, dial)
			waitLimit := bound + abandonWaitLimit
			if tt.callerEnds {
				waitLimit = abandonWaitLimit
			}

			start := time.Now()
			run := startProbe(t, &clock, func() any { return tt.probe.run(ctx, port, configDir, opts) }, cancel, dial.releaseAll)
			if !run.wait(t, waitLimit) {
				return
			}
			dial.requireReturnedBefore(t, run, true)

			wantFailure := "timeout: " + tt.probe.url(port)
			ceiling := start.Add(bound + abandonReturnMargin)
			if tt.callerEnds {
				wantFailure = "canceled"
				at := canceledAt.Load()
				if at == nil {
					t.Fatal("inconclusive: the caller's context was not canceled by the dial")
				}
				ceiling = at.Add(abandonReturnMargin)
			}
			if diff := gocmp.Diff(tt.probe.failed(port, wantFailure), run.state); diff != "" {
				t.Errorf("probe state mismatch (-want +got):\n%s", diff)
			}
			if run.returnedTime.After(ceiling) {
				t.Errorf("the probe returned %v after it started, later than its end plus %v", run.returnedTime.Sub(start), abandonReturnMargin)
			}
			for i, call := range dial.snapshot() {
				if want := "127.0.0.1:" + strconv.Itoa(int(port)); call.address != want {
					t.Errorf("test precondition: dial %d was for %q, want %q", i+1, call.address, want)
				}
			}
		})
	}
}

// peerConn is one connection a peerServer accepted. endedAt, endedByFixture and protocolErr are written before
// ended is closed.
type peerConn struct {
	conn net.Conn
	// remoteAddr is the client end of the connection, recorded when it was accepted.
	remoteAddr     string
	paths          chan string
	ended          chan struct{}
	endedAt        time.Time
	endedByFixture bool
	protocolErr    error
	closing        atomic.Bool
	// sent is set once the response phase the server's script intends before it stalls or finishes was written.
	sent atomic.Bool
}

func (c *peerConn) write(b []byte) error {
	_, err := c.conn.Write(b)
	return err
}

// peerServer is a loopback HTTP/1.1 server on raw connections. It never closes a connection before the client does:
// per connection one goroutine reads requests, one after another on the same connection, until the connection ends,
// which is how it sees the client's close, and another answers each request with respond. A finished answer always
// carries Content-Length, so its end does not depend on the connection's. Every request is logged in arrival order.
type peerServer struct {
	ln      net.Listener
	port    uint16
	respond func(s *peerServer, c *peerConn, path string)
	hops    atomic.Int32

	wg       sync.WaitGroup
	changed  chan struct{}
	stopOnce sync.Once

	mu       sync.Mutex
	conns    []*peerConn
	requests []string
	stopping bool
}

// startPeerServer listens on an ephemeral loopback port. Its stop closes the listener and every connection and
// joins every goroutine, bounded; it runs as a cleanup too, and runs once.
func startPeerServer(t *testing.T, respond func(s *peerServer, c *peerConn, path string)) *peerServer {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	s := &peerServer{ln: ln, port: uint16(ln.Addr().(*net.TCPAddr).Port), respond: respond, changed: make(chan struct{}, 1)}
	s.wg.Add(1)
	go s.accept()
	t.Cleanup(func() { s.stop(t) })
	return s
}

func (s *peerServer) signal() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *peerServer) accept() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		c := &peerConn{conn: conn, remoteAddr: conn.RemoteAddr().String(), paths: make(chan string, 4), ended: make(chan struct{})}
		s.mu.Lock()
		if s.stopping {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns = append(s.conns, c)
		s.wg.Add(2)
		s.mu.Unlock()
		s.signal()
		go s.read(c)
		go s.serve(c)
	}
}

// connectionEnded reports whether err is the end of the connection, not a request the fixture could not parse.
func connectionEnded(err error) bool {
	_, isNetErr := errors.AsType[*net.OpError](err)
	return isNetErr || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed)
}

func (s *peerServer) read(c *peerConn) {
	defer s.wg.Done()
	br := bufio.NewReader(c.conn)
	for {
		if _, err := br.Peek(1); err != nil {
			break
		}
		req, err := http.ReadRequest(br)
		if err != nil {
			if !connectionEnded(err) {
				c.protocolErr = err
			}
			break
		}
		s.mu.Lock()
		s.requests = append(s.requests, req.URL.Path)
		s.mu.Unlock()
		select {
		case c.paths <- req.URL.Path:
		default:
			c.protocolErr = errors.New("more requests in flight on one connection than the fixture holds")
		}
		if c.protocolErr != nil {
			break
		}
	}
	c.endedAt = time.Now()
	c.endedByFixture = c.closing.Load()
	close(c.ended)
	s.signal()
}

func (s *peerServer) serve(c *peerConn) {
	defer s.wg.Done()
	for {
		select {
		case path := <-c.paths:
			s.respond(s, c, path)
		case <-c.ended:
			return
		}
	}
}

func (s *peerServer) stop(t *testing.T) {
	t.Helper()
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopping = true
		conns := slices.Clone(s.conns)
		s.mu.Unlock()
		_ = s.ln.Close()
		for _, c := range conns {
			c.closing.Store(true)
			_ = c.conn.Close()
		}
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		timer := time.NewTimer(abandonWaitLimit)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			select {
			case <-done:
			default:
				t.Errorf("fixture failure: the loopback server's goroutines had not ended %v after it was stopped", abandonWaitLimit)
			}
		}
	})
}

// requireClientClosed waits, bounded, until the server has accepted a connection and has seen every one end, and
// returns them. It reports a request the fixture could not parse, an end the fixture caused, and, as an eventual
// integration check, an end later than abandonPeerMargin after the probe returned.
func (s *peerServer) requireClientClosed(t *testing.T, run *probeRun) []*peerConn {
	t.Helper()
	open := func() ([]*peerConn, int) {
		s.mu.Lock()
		conns := slices.Clone(s.conns)
		s.mu.Unlock()
		n := 0
		for _, c := range conns {
			select {
			case <-c.ended:
			default:
				n++
			}
		}
		return conns, n
	}
	timer := time.NewTimer(abandonWaitLimit)
	defer timer.Stop()
	conns, n := open()
	for expired := false; len(conns) == 0 || n > 0; conns, n = open() {
		if expired {
			if len(conns) == 0 {
				t.Fatal("inconclusive: the server accepted no connection")
			}
			t.Fatalf("%d of %d connection(s) were still open %v after the probe returned", n, len(conns), abandonWaitLimit)
		}
		select {
		case <-s.changed:
		case <-timer.C:
			// One more look before failing: a connection that ended as the timer fired counts.
			expired = true
		}
	}
	for i, c := range conns {
		switch {
		case c.protocolErr != nil:
			t.Errorf("fixture failure: connection %d of %d carried a request the fixture could not parse: %v", i+1, len(conns), c.protocolErr)
		case c.endedByFixture:
			t.Errorf("connection %d of %d was closed by the fixture, not by the client", i+1, len(conns))
		case c.endedAt.Sub(run.returnedTime) > abandonPeerMargin:
			t.Errorf("connection %d of %d stayed open %v after the probe returned, want at most %v", i+1, len(conns), c.endedAt.Sub(run.returnedTime), abandonPeerMargin)
		}
	}
	return conns
}

// requestLog returns the paths of every request the server parsed, in arrival order.
func (s *peerServer) requestLog() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// anySent reports whether the server wrote its intended response phase on any of conns.
func anySent(conns []*peerConn) bool {
	return slices.ContainsFunc(conns, func(c *peerConn) bool { return c.sent.Load() })
}

// silentPeer reads the request and never answers.
func silentPeer(*peerServer, *peerConn, string) {}

// tricklingPeer answers with a head and a body that never ends: no length, then one space every
// abandonTrickleEvery until the connection ends.
func tricklingPeer(_ *peerServer, c *peerConn, _ string) {
	if c.write([]byte("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"models\":[")) != nil {
		return
	}
	c.sent.Store(true)
	ticker := time.NewTicker(abandonTrickleEvery)
	defer ticker.Stop()
	for {
		select {
		case <-c.ended:
			return
		case <-ticker.C:
			if c.write([]byte(" ")) != nil {
				return
			}
		}
	}
}

// writeAnswer writes on c a status 200 answer whose body is body, framed by its Content-Length, and returns the error
// of the write that failed, or nil when both the head and the body were written.
func writeAnswer(c *peerConn, body []byte) error {
	head := "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n"
	if err := c.write([]byte(head)); err != nil {
		return err
	}
	return c.write(body)
}

// answeringPeer answers every request with status 200 and body.
func answeringPeer(body []byte) func(*peerServer, *peerConn, string) {
	return func(_ *peerServer, c *peerConn, _ string) {
		if writeAnswer(c, body) == nil {
			c.sent.Store(true)
		}
	}
}

// overlongPeer declares a body of twice the probe's bound, sends first, which is past the bound, and then keeps
// sending until the connection ends, so the probe meets the bound with an unread remainder and never the body's end.
func overlongPeer(first []byte) func(*peerServer, *peerConn, string) {
	return func(_ *peerServer, c *peerConn, _ string) {
		head := "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: " + strconv.Itoa(2*probeBodyLimit) + "\r\n\r\n"
		if c.write([]byte(head)) != nil || c.write(first) != nil {
			return
		}
		c.sent.Store(true)
		rest := []byte(strings.Repeat(" ", 32<<10))
		for {
			select {
			case <-c.ended:
				return
			default:
			}
			if c.write(rest) != nil {
				return
			}
		}
	}
}

// redirectingPeer answers every request, after delay, with a 302 to the location next names.
func redirectingPeer(delay time.Duration, next func(s *peerServer) string) func(*peerServer, *peerConn, string) {
	return func(s *peerServer, c *peerConn, _ string) {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-c.ended:
			return
		}
		_ = c.write([]byte("HTTP/1.1 302 Found\r\nLocation: " + next(s) + "\r\nContent-Length: 0\r\n\r\n"))
	}
}

// nextHop names a new path on the same server for every redirect: /hop-1, /hop-2 and so on.
func nextHop(s *peerServer) string { return "/hop-" + strconv.Itoa(int(s.hops.Add(1))) }

// hopChain is the first path followed by n hops of nextHop.
func hopChain(first string, n int) []string {
	chain := []string{first}
	for i := 1; i <= n; i++ {
		chain = append(chain, "/hop-"+strconv.Itoa(i))
	}
	return chain
}

// TestProbeClosesConnectionOfStalledServer probes through the default transport a server that parses the request and
// never answers, and one that sends a head and then a body that never ends. The probe reports its timeout at its
// deadline, Close on its connection has completed before it returns, and the server sees the client's close.
func TestProbeClosesConnectionOfStalledServer(t *testing.T) {
	tests := map[string]struct {
		probe   localProbe
		respond func(*peerServer, *peerConn, string)
		// wantSent is whether the server must have written the head and the first body bytes.
		wantSent bool
	}{
		"error: llama-server that never answers times out and its connection is closed": {
			probe:   llamaLocalProbe,
			respond: silentPeer,
		},
		"error: LM Studio that never answers times out and its connection is closed": {
			probe:   studioLocalProbe,
			respond: silentPeer,
		},
		"error: llama-server whose body never ends times out and its connection is closed": {
			probe:    llamaLocalProbe,
			respond:  tricklingPeer,
			wantSent: true,
		},
		"error: LM Studio whose body never ends times out and its connection is closed": {
			probe:    studioLocalProbe,
			respond:  tricklingPeer,
			wantSent: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srv := startPeerServer(t, tt.respond)
			configDir := t.TempDir()
			var clock eventClock
			dial := newStandInDial(t, dialPasses, &clock, nil)
			opts := localprov.WithProbeDial(localprov.ProbeOptions{}, dial)
			start := time.Now()
			run := startProbe(t, &clock, func() any { return tt.probe.run(t.Context(), srv.port, configDir, opts) }, dial.releaseAll, func() { srv.stop(t) })
			if !run.wait(t, localprov.DefaultProbeTimeout+abandonWaitLimit) {
				return
			}
			dial.requireClosedBefore(t, run)
			if diff := gocmp.Diff(tt.probe.failed(srv.port, "timeout: "+tt.probe.url(srv.port)), run.state); diff != "" {
				t.Errorf("probe state mismatch (-want +got):\n%s", diff)
			}
			if elapsed := run.returnedTime.Sub(start); elapsed > localprov.DefaultProbeTimeout+abandonReturnMargin {
				t.Errorf("the probe returned %v after it started, want at most %v", elapsed, localprov.DefaultProbeTimeout+abandonReturnMargin)
			}
			conns := srv.requireClientClosed(t, run)
			// Stopping joins the responders, so what they recorded is complete.
			srv.stop(t)
			if diff := gocmp.Diff([]string{tt.probe.path}, srv.requestLog()); diff != "" {
				t.Errorf("inconclusive: requests parsed by the server mismatch (-want +got):\n%s", diff)
			}
			if tt.wantSent && !anySent(conns) {
				t.Error("inconclusive: the server never sent the head and the first body bytes")
			}
		})
	}
}

// TestProbeRedirectChainLeavesNoConnection probes through the default transport a server whose every answer is a
// redirect, and checks the requests that arrived in their order. A chain whose hops each answer well inside the
// deadline but together outlast it ends at one deadline over the whole chain, reporting the first URL; a chain over
// the hop limit stops after ten requests including the first; a redirect to a target with credentials is refused
// without requesting it. Every connection the server accepted was dialled through the probe's override, and the server
// sees each closed by the client.
func TestProbeRedirectChainLeavesNoConnection(t *testing.T) {
	const (
		chainTimeout = 800 * time.Millisecond
		// chainHop is under half of chainTimeout, and ten hops take far longer than chainTimeout plus the margin.
		chainHop = 300 * time.Millisecond
	)
	tests := map[string]struct {
		probe       localProbe
		timeout     time.Duration
		respond     func(*peerServer, *peerConn, string)
		wantFailure func(p localProbe, port uint16) string
		// wantPrefix, when set, means the requests are a proper prefix of the chain with at least two requests;
		// otherwise they are exactly the chain.
		wantPrefix bool
		chain      func(p localProbe) []string
		// ceiling, when set, is the latest the probe may return after it started.
		ceiling time.Duration
	}{
		"error: llama-server chain longer than the deadline ends at one deadline over all hops": {
			probe:       llamaLocalProbe,
			timeout:     chainTimeout,
			respond:     redirectingPeer(chainHop, nextHop),
			wantFailure: func(p localProbe, port uint16) string { return "timeout: " + p.url(port) },
			wantPrefix:  true,
			chain:       func(p localProbe) []string { return hopChain(p.path, 9) },
			ceiling:     chainTimeout + abandonReturnMargin,
		},
		"error: LM Studio chain longer than the deadline ends at one deadline over all hops": {
			probe:       studioLocalProbe,
			timeout:     chainTimeout,
			respond:     redirectingPeer(chainHop, nextHop),
			wantFailure: func(p localProbe, port uint16) string { return "timeout: " + p.url(port) },
			wantPrefix:  true,
			chain:       func(p localProbe) []string { return hopChain(p.path, 9) },
			ceiling:     chainTimeout + abandonReturnMargin,
		},
		"error: llama-server chain over the hop limit stops after ten requests and leaves no connection": {
			probe:       llamaLocalProbe,
			timeout:     time.Minute,
			respond:     redirectingPeer(0, nextHop),
			wantFailure: func(localProbe, uint16) string { return "request failed" },
			chain:       func(p localProbe) []string { return hopChain(p.path, 9) },
		},
		"error: llama-server redirect to a target with credentials is refused unrequested and leaves no connection": {
			probe:   llamaLocalProbe,
			timeout: time.Minute,
			respond: redirectingPeer(0, func(s *peerServer) string {
				return "http://probe-user:probe-pass@127.0.0.1:" + strconv.Itoa(int(s.port)) + "/refused-target"
			}),
			wantFailure: func(localProbe, uint16) string { return "request failed" },
			chain:       func(p localProbe) []string { return []string{p.path} },
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srv := startPeerServer(t, tt.respond)
			configDir := t.TempDir()
			var clock eventClock
			dial := newStandInDial(t, dialPasses, &clock, nil)
			opts := localprov.WithProbeDial(localprov.ProbeOptions{Timeout: tt.timeout}, dial)
			start := time.Now()
			run := startProbe(t, &clock, func() any { return tt.probe.run(t.Context(), srv.port, configDir, opts) }, dial.releaseAll, func() { srv.stop(t) })
			if !run.wait(t, tt.timeout+abandonWaitLimit) {
				return
			}
			if diff := gocmp.Diff(tt.probe.failed(srv.port, tt.wantFailure(tt.probe, srv.port)), run.state); diff != "" {
				t.Errorf("probe state mismatch (-want +got):\n%s", diff)
			}
			if elapsed := run.returnedTime.Sub(start); tt.ceiling > 0 && elapsed > tt.ceiling {
				t.Errorf("the probe returned %v after it started, want at most %v", elapsed, tt.ceiling)
			}
			conns := srv.requireClientClosed(t, run)
			// Every connection has ended, so every request it carried is in the log.
			requests, chain := srv.requestLog(), tt.chain(tt.probe)
			switch {
			case !tt.wantPrefix:
				if diff := gocmp.Diff(chain, requests); diff != "" {
					t.Errorf("requests that arrived mismatch (-want +got):\n%s", diff)
				}
			case len(requests) < 2:
				t.Errorf("inconclusive: %d request(s) arrived before the deadline, want at least 2: %q", len(requests), requests)
			case len(requests) >= len(chain) || !slices.Equal(chain[:len(requests)], requests):
				t.Errorf("requests that arrived = %q, want a proper prefix of %q", requests, chain)
			}
			dial.requireAccepted(t, conns)
		})
	}
}

// TestProbeOrdinaryOutcomesLeaveNothingRunning probes through the default transport a server that answers, a port
// nobody listens on and a server whose body runs past the probe's bound with an unread remainder. Each reports its
// ordinary state: measured, ECONNREFUSED or response too large. Close on the answered and the oversized probe's
// connection has completed before the probe returns, and the refused probe's dial has returned before it does.
func TestProbeOrdinaryOutcomesLeaveNothingRunning(t *testing.T) {
	tests := map[string]struct {
		probe localProbe
		// refused probes a closed port; otherwise a server answers with respond.
		refused bool
		respond func(t *testing.T, p localProbe) func(*peerServer, *peerConn, string)
		timeout time.Duration
		want    func(p localProbe, port uint16) any
	}{
		"success: answered llama-server probe has closed its connection when it returns": {
			probe: llamaLocalProbe,
			respond: func(t *testing.T, p localProbe) func(*peerServer, *peerConn, string) {
				return answeringPeer(p.answer(t))
			},
			want: func(p localProbe, port uint16) any { return p.answered(port) },
		},
		"success: answered LM Studio probe has closed its connection when it returns": {
			probe: studioLocalProbe,
			respond: func(t *testing.T, p localProbe) func(*peerServer, *peerConn, string) {
				return answeringPeer(p.answer(t))
			},
			want: func(p localProbe, port uint16) any { return p.answered(port) },
		},
		"error: refused llama-server probe has no dial running when it returns": {
			probe:   llamaLocalProbe,
			refused: true,
			want:    func(p localProbe, port uint16) any { return p.failed(port, "ECONNREFUSED") },
		},
		"error: refused LM Studio probe has no dial running when it returns": {
			probe:   studioLocalProbe,
			refused: true,
			want:    func(p localProbe, port uint16) any { return p.failed(port, "ECONNREFUSED") },
		},
		"error: llama-server body past the bound has its connection closed when the probe returns": {
			probe: llamaLocalProbe,
			respond: func(t *testing.T, _ localProbe) func(*peerServer, *peerConn, string) {
				return overlongPeer(llamaPropsBody(t, abandonWindow, probeBodyLimit+1))
			},
			// The transfer takes longer than the default deadline under the race detector.
			timeout: largeTransferTimeout,
			want:    func(p localProbe, port uint16) any { return p.failed(port, "response too large") },
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			configDir := t.TempDir()
			var clock eventClock
			dial := newStandInDial(t, dialPasses, &clock, nil)
			stop := []func(){dial.releaseAll}
			var srv *peerServer
			var port uint16
			if tt.refused {
				port = closedLoopbackPort(t)
			} else {
				srv = startPeerServer(t, tt.respond(t, tt.probe))
				port = srv.port
				stop = append(stop, func() { srv.stop(t) })
			}
			bound := tt.timeout
			if bound <= 0 {
				bound = localprov.DefaultProbeTimeout
			}
			opts := localprov.WithProbeDial(localprov.ProbeOptions{Timeout: tt.timeout}, dial)
			run := startProbe(t, &clock, func() any { return tt.probe.run(t.Context(), port, configDir, opts) }, stop...)
			if !run.wait(t, bound+abandonWaitLimit) {
				return
			}
			if tt.refused {
				dial.requireReturnedBefore(t, run, false)
			} else {
				dial.requireClosedBefore(t, run)
			}
			if diff := gocmp.Diff(tt.want(tt.probe, port), run.state); diff != "" {
				t.Errorf("probe state mismatch (-want +got):\n%s", diff)
			}
			if srv == nil {
				return
			}
			conns := srv.requireClientClosed(t, run)
			// Stopping joins the responders, so what they recorded is complete.
			srv.stop(t)
			if !anySent(conns) {
				t.Error("inconclusive: the server never finished writing its intended answer or the bytes past the bound")
			}
		})
	}
}

// ownTransport answers every request in memory with body and records the URL of each.
type ownTransport struct {
	body []byte

	mu   sync.Mutex
	seen []string
}

func (o *ownTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	o.mu.Lock()
	o.seen = append(o.seen, req.URL.String())
	o.mu.Unlock()
	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        http.Header{"Content-Type": {"application/json"}},
		ContentLength: int64(len(o.body)),
		Body:          io.NopCloser(strings.NewReader(string(o.body))),
		Request:       req,
	}, nil
}

func (o *ownTransport) requests() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.seen)
}

// TestProbeWithOwnTransportNeverUsesDefaultDial gives each probe a client with a transport of its own and a dial
// override that refuses and records every call. The probe's request reaches the client's transport, its answer is
// measured, and the override is never called.
func TestProbeWithOwnTransportNeverUsesDefaultDial(t *testing.T) {
	tests := map[string]struct {
		probe localProbe
	}{
		"success: llama-server probe uses the client's own transport": {probe: llamaLocalProbe},
		"success: LM Studio probe uses the client's own transport":    {probe: studioLocalProbe},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var clock eventClock
			dial := newStandInDial(t, dialRefuses, &clock, nil)
			own := &ownTransport{body: tt.probe.answer(t)}
			configDir := t.TempDir()
			// The client's transport answers in memory, so the port is never dialled or bound.
			const port uint16 = 9
			opts := localprov.WithProbeDial(localprov.ProbeOptions{Client: &http.Client{Transport: own}}, dial)
			run := startProbe(t, &clock, func() any { return tt.probe.run(t.Context(), port, configDir, opts) }, dial.releaseAll)
			if !run.wait(t, localprov.DefaultProbeTimeout+abandonWaitLimit) {
				return
			}
			if diff := gocmp.Diff(tt.probe.answered(port), run.state); diff != "" {
				t.Errorf("probe state mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff([]string{tt.probe.url(port)}, own.requests()); diff != "" {
				t.Errorf("requests seen by the client's transport mismatch (-want +got):\n%s", diff)
			}
			if calls := dial.snapshot(); len(calls) != 0 {
				t.Errorf("the probe's dial override was called %d time(s), want never", len(calls))
			}
		})
	}
}
