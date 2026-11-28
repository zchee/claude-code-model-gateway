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

//go:build unix

package proxyrecovery_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"
)

const (
	// recov2TProbeBudget is the probe's own two seconds.
	recov2TProbeBudget = 2 * time.Second
	// recov2TDepartureSlack is how long after the probe returned at its own deadline the test looks at the witnessed
	// socket; the client must have left it by then. It is observation slack for the client's close and the loopback,
	// well below the ten seconds a transport's default handshake timeout would keep the socket open.
	recov2TDepartureSlack = 3 * time.Second
	// recov2TCancelBound bounds, after the caller's context ended, both the probe's return and the moment at which
	// the test finds the witnessed socket left.
	recov2TCancelBound = time.Second
	// recov2TCancelSetup is the latest the cancel may come after the call began. Later, the probe's own deadline is
	// too near for the socket check to tell a client that honours the cancel from one that waits out a timer of its
	// own, and the attempt is inconclusive.
	recov2TCancelSetup = 500 * time.Millisecond
	// recov2TAttempts bounds the attempts of a case whose schedule was inconclusive; an inconclusive case never passes.
	recov2TAttempts = 3
)

// recov2TClientHello reports whether b starts like a TLS record that carries a ClientHello: a handshake record of a
// TLS version whose first handshake message is a ClientHello.
func recov2TClientHello(b []byte) bool {
	return len(b) >= 6 && b[0] == 0x16 && b[1] == 0x03 && b[5] == 0x01
}

// recov2TModelsRequest reports whether b starts with the probe's models request line.
func recov2TModelsRequest(b []byte) bool {
	return bytes.HasPrefix(b, []byte("GET /v1/models HTTP/1.1\r\n"))
}

// recov2TStillOpen reports whether the client still holds c open at this instant. It reads the socket without
// blocking and drains what the client sent that nobody read yet: the end of input or a reset means the client has
// left, and "nothing to read" means it still holds the socket. The answer is the socket's state when the test asks,
// not the moment a reader goroutine happened to run, and no read deadline can expire before the read is made.
func recov2TStillOpen(c net.Conn) bool {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return true
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return false
	}
	open := false
	buf := make([]byte, 4096)
	err = raw.Read(func(fd uintptr) bool {
		for {
			n, err := syscall.Read(int(fd), buf)
			switch {
			case n > 0, errors.Is(err, syscall.EINTR):
				continue
			case errors.Is(err, syscall.EAGAIN):
				open = true
			}
			// A read of zero bytes without an error is the end of input; any other error, a reset included, means the
			// client has left as well.
			return true
		}
	})
	return err == nil && open
}

// recov2TSocket is one connection the silent peer accepted.
type recov2TSocket struct {
	c net.Conn
	// finished is closed when the peer's reader no longer reads the socket; left is set before.
	finished chan struct{}
	left     bool
}

// recov2TSilentPeer is a loopback listener that accepts every connection and never writes a byte: neither a TLS
// handshake nor an HTTP answer ever completes on it. Its reader looks at the first bytes of each connection: the first
// connection whose bytes satisfy witness is the witnessed one, and the reader then leaves it to the test, open; a
// connection that the client leaves before the reader has decided is marked as left.
type recov2TSilentPeer struct {
	l         net.Listener
	port      uint16
	witness   func([]byte) bool
	done      chan struct{}
	witnessed chan struct{}
	accepting sync.WaitGroup
	handlers  sync.WaitGroup
	seenOnce  sync.Once
	stopOnce  sync.Once
	mu        sync.Mutex
	sockets   []*recov2TSocket
	chosen    *recov2TSocket
}

func recov2TStartSilentPeer(t *testing.T, witness func([]byte) bool) *recov2TSilentPeer {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	p := &recov2TSilentPeer{
		l: l, port: uint16(l.Addr().(*net.TCPAddr).Port), witness: witness,
		done: make(chan struct{}), witnessed: make(chan struct{}),
	}
	p.accepting.Go(p.serve)
	t.Cleanup(p.shutdown)
	return p
}

func (p *recov2TSilentPeer) serve() {
	for {
		c, err := p.l.Accept()
		if err != nil {
			return
		}
		s := &recov2TSocket{c: c, finished: make(chan struct{})}
		p.mu.Lock()
		p.sockets = append(p.sockets, s)
		p.mu.Unlock()
		p.handlers.Go(func() { p.read(s) })
	}
}

// read decides what the socket is from its first bytes and then leaves it alone: witnessed, undecided after 32 bytes,
// or left by the client first. A socket the peer closes itself at shutdown is not left by the client.
func (p *recov2TSilentPeer) read(s *recov2TSocket) {
	defer close(s.finished)
	buf := make([]byte, 4096)
	var first []byte
	for {
		n, err := s.c.Read(buf)
		first = append(first, buf[:n]...)
		if p.witness(first) {
			p.seenOnce.Do(func() {
				p.mu.Lock()
				p.chosen = s
				p.mu.Unlock()
				close(p.witnessed)
			})
			return
		}
		if len(first) >= 32 {
			return
		}
		if err != nil {
			select {
			case <-p.done:
			default:
				s.left = true
			}
			return
		}
	}
}

// shutdown closes the listener, joins the accept loop, closes every accepted socket and joins every reader.
func (p *recov2TSilentPeer) shutdown() {
	p.stopOnce.Do(func() {
		close(p.done)
		_ = p.l.Close()
		p.accepting.Wait()
		p.mu.Lock()
		sockets := p.sockets
		p.mu.Unlock()
		for _, s := range sockets {
			_ = s.c.Close()
		}
		p.handlers.Wait()
	})
}

// seen waits, bounded by probeAbort, for the witnessed socket and returns it. The bound only ends a hang: when it
// fires, a witness that is ready by then is still taken.
func (p *recov2TSilentPeer) seen() *recov2TSocket {
	select {
	case <-p.witnessed:
	case <-time.After(probeAbort):
		select {
		case <-p.witnessed:
		default:
			return nil
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.chosen
}

// held reports whether the client still holds s, and whether the answer was decided. A socket the reader has left
// alone is asked directly; one whose reader saw the client leave is not held. A reader that has not finished within
// probeAbort leaves the question undecided: an unscheduled reader is no evidence of an open connection. The bound
// only ends a hang: when it fires, a reader that finished by then is still used.
func (s *recov2TSocket) held() (held, decided bool) {
	select {
	case <-s.finished:
	case <-time.After(probeAbort):
		select {
		case <-s.finished:
		default:
			return false, false
		}
	}
	if s.left {
		return false, true
	}
	return recov2TStillOpen(s.c), true
}

// account returns how many sockets the peer accepted, how many of them the client still holds, and how many could not
// be decided.
func (p *recov2TSilentPeer) account() (accepted, held, undecided int) {
	p.mu.Lock()
	sockets := append([]*recov2TSocket(nil), p.sockets...)
	p.mu.Unlock()
	for _, s := range sockets {
		switch h, ok := s.held(); {
		case !ok:
			undecided++
		case h:
			held++
		}
	}
	return len(sockets), held, undecided
}

// recov2TCase is one row of TestModelsProbeBoundsWhatItStarts.
type recov2TCase struct {
	// redirect is the location the probed listener names, for the port of the silent peer; empty probes the silent
	// peer itself.
	redirect string
	// tls witnesses a ClientHello instead of the models request.
	tls bool
	// cancel ends the caller's context once the peer has witnessed the socket.
	cancel bool
}

// recov2TObservation is what one attempt of a case saw.
type recov2TObservation struct {
	// inconclusive names why the schedule of the attempt cannot decide the case; empty when it can.
	inconclusive string
	answered     bool
	took         time.Duration
	// began is read before the call; cancelled just before the cancel; returned by the probe's goroutine.
	began, cancelled, returned time.Time
	lines                      []string
	witnessed                  bool
	checkAt                    time.Time
	openAtCheck                bool
	accepted, held             int
	leak                       error
}

// recov2TObserve runs one attempt of tc with fixtures of its own, and shuts them down before it returns.
func recov2TObserve(t *testing.T, tc recov2TCase) (o recov2TObservation) {
	t.Helper()
	ignore := []goleak.Option{
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery_test.(*recov2TSilentPeer).serve"),
		goleak.IgnoreAnyFunction("github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery_test.(*recov2TSilentPeer).read"),
		goleak.IgnoreAnyFunction("github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery_test.(*fakeProxy).serve"),
		goleak.IgnoreAnyFunction("github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery_test.(*fakeProxy).handle"),
	}
	witness := recov2TModelsRequest
	if tc.tls {
		witness = recov2TClientHello
	}
	peer := recov2TStartSilentPeer(t, witness)
	port, shut := peer.port, peer.shutdown
	var probed *fakeProxy
	if tc.redirect != "" {
		location := fmt.Sprintf(tc.redirect, peer.port)
		probed = startProxy(t, func(path string, _ uint16) answer {
			if path == "/v1/models" {
				return answer{status: http.StatusFound, location: location}
			}
			return answer{status: http.StatusNotFound}
		})
		port, shut = probed.port, func() { probed.shutdown(); peer.shutdown() }
	}
	ctx, cancel := context.WithCancel(t.Context())
	// Every watchdog path ends the caller's context before it closes the fixtures and joins the probe.
	abort := func() {
		cancel()
		shut()
	}
	defer abort()
	o.began = time.Now()
	c := goProbe(newProbe(t, port), ctx)
	if tc.cancel {
		if peer.seen() == nil {
			abort()
			joinProbe(t, c)
			t.Fatalf("the listener that never completes witnessed nothing within %v", probeAbort)
		}
		o.cancelled = time.Now()
		if late := o.cancelled.Sub(o.began); late > recov2TCancelSetup {
			o.inconclusive = fmt.Sprintf("the cancel came %v after the call began, later than %v", late, recov2TCancelSetup)
		}
		cancel()
	}
	o.answered, o.took = c.wait(t, abort)
	o.returned = c.returned
	if probed != nil {
		o.lines = probed.lines()
	}
	chosen := peer.seen()
	o.witnessed = chosen != nil
	if !o.witnessed || o.inconclusive != "" {
		return o
	}
	// A wrong client would still hold the socket until distinguishable: a timer of its own of the probe's two seconds
	// after a cancel, or a transport's ten-second handshake timeout after its own deadline. A check that finds the
	// socket left only after that instant decides nothing.
	distinguishable := o.began.Add(10 * time.Second)
	o.checkAt = o.returned.Add(recov2TDepartureSlack)
	if tc.cancel {
		distinguishable = o.began.Add(recov2TProbeBudget)
		o.checkAt = o.cancelled.Add(recov2TCancelBound)
	}
	time.Sleep(time.Until(o.checkAt))
	o.openAtCheck = recov2TStillOpen(chosen.c)
	// The check's time is when its read completed: a socket found left by a read that completed at or after
	// distinguishable could have been left by a wrong client too.
	if checked := time.Now(); !o.openAtCheck && !checked.Before(distinguishable) {
		o.inconclusive = fmt.Sprintf("the socket check completed %v after the call began, too late to tell", checked.Sub(o.began))
		return o
	}
	var undecided int
	o.accepted, o.held, undecided = peer.account()
	if undecided > 0 {
		o.inconclusive = fmt.Sprintf("%d of the %d accepted sockets had a reader that did not finish within %v", undecided, o.accepted, probeAbort)
		return o
	}
	// Every listener is still open, so nothing the test closes can end a goroutine the probe left behind.
	o.leak = goleak.Find(ignore...)
	return o
}

// TestModelsProbeBoundsWhatItStarts decides that the probe's two seconds bound everything the call starts, also what
// it starts on another listener after a redirect: a TLS handshake that never completes and a request that is never
// answered. The peer that never completes witnesses the probe's ClientHello or its models request on a socket.
// The client's timing and the socket's departure are decided apart. Left alone, the probe is false at its bound,
// and recov2TDepartureSlack after it returned the test finds the witnessed socket left. When the caller's context
// ends at the ClientHello, with most of the probe's deadline left, the probe returns false after the cancel and
// within recov2TCancelBound, and at the end of that bound the test finds the witnessed socket left, before a client
// that ignored the cancel for a timer of its own would leave it. An attempt whose schedule cannot decide this is
// retried, at most recov2TAttempts times, and never passes. Every listener stays open until the case has its answer,
// so nothing the test closes can end the probe's work; then no socket the peer accepted is still held and no
// goroutine the probe started is left. The goroutines of the fake listeners are not the probe's and are ignored.
func TestModelsProbeBoundsWhatItStarts(t *testing.T) {
	tests := map[string]recov2TCase{
		"error: a redirect to https on a listener that never completes the handshake is false at the bound": {
			redirect: "https://127.0.0.1:%d/v1/models", tls: true,
		},
		"error: a redirect to https whose handshake never completes is false at once when the caller cancels": {
			redirect: "https://127.0.0.1:%d/v1/models", tls: true, cancel: true,
		},
		"error: a redirect to a listener that accepts and never answers is false at the bound": {
			redirect: "http://127.0.0.1:%d/v1/models",
		},
		"error: a listener that accepts and never answers is false at the bound": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			what := "models request"
			if tt.tls {
				what = "TLS ClientHello"
			}
			var o recov2TObservation
			for attempt := 1; ; attempt++ {
				o = recov2TObserve(t, tt)
				if o.inconclusive == "" {
					break
				}
				t.Logf("attempt %d decides nothing: %s", attempt, o.inconclusive)
				if attempt == recov2TAttempts {
					t.Fatalf("no attempt of %d could decide the case; the last: %s", attempt, o.inconclusive)
				}
			}
			if o.answered {
				t.Errorf("probe = true, want false (took %v)", o.took)
			}
			if tt.cancel {
				if after := o.returned.Sub(o.cancelled); after < 0 {
					t.Errorf("the probe returned %v before its caller's context ended", -after)
				} else if after > recov2TCancelBound {
					t.Errorf("the probe returned %v after its caller's context ended, want at most %v", after, recov2TCancelBound)
				}
			} else if o.took < deadlineEarliest || o.took > deadlineLatest {
				t.Errorf("the probe took %v, want between %v and %v", o.took, deadlineEarliest, deadlineLatest)
			}
			if o.lines != nil && (len(o.lines) != 1 || o.lines[0] != "GET /v1/models HTTP/1.1") {
				t.Errorf("requests seen by the probed listener = %q, want the one models request", o.lines)
			}
			if !o.witnessed {
				t.Fatalf("the listener that never completes saw no %s within %v: the probe never reached it", what, probeAbort)
			}
			if o.openAtCheck {
				t.Errorf("the client still held the socket that carried its %s %v after the call began", what, o.checkAt.Sub(o.began))
			}
			if o.held != 0 {
				t.Errorf("the client still holds %d of the %d sockets the listener that never completes accepted", o.held, o.accepted)
			}
			if o.leak != nil {
				t.Errorf("the probe left goroutines behind: %v", o.leak)
			}
		})
	}
}
