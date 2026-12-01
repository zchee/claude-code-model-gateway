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

//go:build process

package models_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
)

const (
	// modelsRowsTFixtureLifetime is the longest an endless fixture keeps writing before it closes its connection.
	// Every bound a row asserts on Run is far below it, so a Run that waits for the fixture to finish is caught.
	modelsRowsTFixtureLifetime = 20 * time.Second
	// modelsRowsTUpgradeInterval is how often the switched connection writes one more byte.
	modelsRowsTUpgradeInterval = 100 * time.Millisecond
	// modelsRowsTUpgradedListing is the complete listing the fixture writes right after its 101 head.
	modelsRowsTUpgradedListing = `{"object":"list","data":[{"id":"upgraded-model"}]}`
	// modelsRowsTDripInterval is the pause before each byte of a dripping body. It is far below the three-second
	// inactivity limit, so that limit never fires while a body drips.
	modelsRowsTDripInterval = 300 * time.Millisecond
	// modelsRowsTDripBody is the complete document the dripping control sends one byte at a time. Its 17 bytes, each
	// after one pause, keep the body arriving for at least 5.1 seconds, longer than three seconds.
	modelsRowsTDripBody = `{"drip":"steady"}`
	// modelsRowsTDripCeiling is the latest the dripping control may return: the drip's own minimum duration plus the
	// ceiling of an ordinary row.
	modelsRowsTDripCeiling = time.Duration(len(modelsRowsTDripBody))*modelsRowsTDripInterval + modelsTCeiling
	// modelsRowsTEndlessPrefix starts the body of the endless drip; spaces follow it, one per pause.
	modelsRowsTEndlessPrefix = `{"object":"list","data":[`
	// modelsRowsTEndlessLength is the Content-Length the endless drip declares; at one byte per pause the fixture's
	// lifetime ends long before the body reaches it.
	modelsRowsTEndlessLength = 1 << 20
	// modelsRowsTCancelLimit bounds Run's return after its context is cancelled. A cancelled call ends at once and is
	// reported as a shim that is not running; the bound is only scheduling margin for that prompt return, and it is far
	// below the fixture lifetime a Run that ignores the cancellation would wait for.
	modelsRowsTCancelLimit = 4 * time.Second
	// modelsRowsTEndLimit bounds how long after Run returns the listener may wait to observe the end of the connection.
	modelsRowsTEndLimit = 4 * time.Second
	// modelsRowsTDialLimit bounds the connection of the row's own probe.
	modelsRowsTDialLimit = 5 * time.Second
	// modelsRowsTProbeTarget is the path of the row's own probe request; the command never asks it.
	modelsRowsTProbeTarget = "/models-rows-probe"
	// modelsRowsTEnd is what a listener's read reports when the client has closed the connection.
	modelsRowsTEnd = "the end of the connection"
)

// modelsRowsTScenario is the exchange one row stages.
type modelsRowsTScenario int

const (
	// modelsRowsTRedirect answers once with a redirect status, the row's body and the row's kind of Location.
	modelsRowsTRedirect modelsRowsTScenario = iota
	// modelsRowsTUpgrade answers 101 Switching Protocols, then writes a listing and keeps writing whitespace.
	modelsRowsTUpgrade
	// modelsRowsTCancelledBefore calls Run with a context that is already cancelled.
	modelsRowsTCancelledBefore
	// modelsRowsTCancelledWhileDripping cancels Run's context while the body is still arriving.
	modelsRowsTCancelledWhileDripping
	// modelsRowsTDripToTheEnd lets a slowly arriving body finish on its own.
	modelsRowsTDripToTheEnd
	// modelsRowsTLinger writes the row's raw response, never closes the connection first, and reports whether the
	// client closed it.
	modelsRowsTLinger
)

// modelsRowsTLocation is the Location header a redirect row's answer carries.
type modelsRowsTLocation int

const (
	// modelsRowsTNoLocation sends no Location header.
	modelsRowsTNoLocation modelsRowsTLocation = iota
	// modelsRowsTUnclosedBracket sends "http://[::1", which Go's URL parser refuses.
	modelsRowsTUnclosedBracket
	// modelsRowsTBadEscape names the row's second listener with an invalid percent escape in the path, which Go's
	// URL parser refuses.
	modelsRowsTBadEscape
)

// modelsRowsTHandler answers one request on conn after the request has been read through reader. It returns when
// release is closed at the latest; the server closes conn after it returns.
type modelsRowsTHandler func(conn net.Conn, reader *bufio.Reader, release <-chan struct{})

// modelsRowsTServer is a loopback listener owned by one row. Unlike the whole-document fixture it can keep a
// connection open after answering, and it counts every connection it accepts.
type modelsRowsTServer struct {
	listener net.Listener
	handle   modelsRowsTHandler
	release  chan struct{}
	stopOnce sync.Once
	group    sync.WaitGroup

	mu       sync.Mutex
	stopped  bool
	conns    []net.Conn
	requests []modelsTRequest
}

// modelsRowsTStart listens on an ephemeral loopback port, registers the server's cleanup before it starts any
// goroutine, and serves every connection with handle.
func modelsRowsTStart(t *testing.T, handle modelsRowsTHandler) *modelsRowsTServer {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	s := &modelsRowsTServer{listener: listener, handle: handle, release: make(chan struct{})}
	t.Cleanup(s.stop)
	s.group.Go(s.accept)
	return s
}

// port returns the listener's port as the decimal spelling a port variable holds.
func (s *modelsRowsTServer) port() string {
	_, port, _ := net.SplitHostPort(s.listener.Addr().String())
	return port
}

func (s *modelsRowsTServer) accept() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.stopped {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns = append(s.conns, conn)
		s.mu.Unlock()
		s.group.Go(func() { s.serve(conn) })
	}
}

func (s *modelsRowsTServer) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(modelsTConnectionLimit)); err != nil {
		return
	}
	reader := bufio.NewReader(conn)
	req, err := http.ReadRequest(reader)
	if err != nil {
		return
	}
	_, authorization := req.Header["Authorization"]
	_, apiKey := req.Header["X-Api-Key"]
	s.mu.Lock()
	s.requests = append(s.requests, modelsTRequest{Method: req.Method, Target: req.RequestURI, Authorization: authorization, APIKey: apiKey})
	s.mu.Unlock()
	s.handle(conn, reader, s.release)
}

// stop closes the listener and every connection it accepted, releases every handler and joins every goroutine of
// the fixture. It is safe to call more than once.
func (s *modelsRowsTServer) stop() {
	s.stopOnce.Do(func() {
		close(s.release)
		_ = s.listener.Close()
		s.mu.Lock()
		s.stopped = true
		for _, conn := range s.conns {
			_ = conn.Close()
		}
		s.mu.Unlock()
		s.group.Wait()
	})
}

// seen returns a copy of the requests the listener read.
func (s *modelsRowsTServer) seen() []modelsTRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// connections returns how many connections the listener accepted.
func (s *modelsRowsTServer) connections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// modelsRowsTSend delivers a fixture's single report without blocking; only the first connection's report is kept,
// and the row asserts separately that there was only one connection.
func modelsRowsTSend[T any](reports chan<- T, report T) {
	select {
	case reports <- report:
	default:
	}
}

// modelsRowsTUpgradeHandler answers 101 Switching Protocols to a plain request, writes a complete listing in the
// same write and then one space at every pause until it is released or its lifetime ends. A space after a JSON value
// is allowed whitespace, so a client that reads the switched connection to its end reads a valid listing. written
// receives the result of the first write.
func modelsRowsTUpgradeHandler(written chan<- error) modelsRowsTHandler {
	return func(conn net.Conn, _ *bufio.Reader, release <-chan struct{}) {
		_, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: models-rows\r\nConnection: Upgrade\r\n\r\n"+modelsRowsTUpgradedListing)
		modelsRowsTSend(written, err)
		if err != nil {
			return
		}
		lifetime := time.NewTimer(modelsRowsTFixtureLifetime)
		defer lifetime.Stop()
		tick := time.NewTicker(modelsRowsTUpgradeInterval)
		defer tick.Stop()
		for {
			select {
			case <-release:
				return
			case <-lifetime.C:
				return
			case <-tick.C:
				if _, err := io.WriteString(conn, " "); err != nil {
					return
				}
			}
		}
	}
}

// modelsRowsTEndlessDripHandler answers 200 with a Content-Length its lifetime never reaches and then writes one body
// byte after every pause until it is released or its lifetime ends. firstByte receives the result once the head and
// the first body byte are written, or the first error.
func modelsRowsTEndlessDripHandler(firstByte chan<- error) modelsRowsTHandler {
	return func(conn net.Conn, _ *bufio.Reader, release <-chan struct{}) {
		if _, err := fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", modelsRowsTEndlessLength); err != nil {
			modelsRowsTSend(firstByte, err)
			return
		}
		lifetime := time.NewTimer(modelsRowsTFixtureLifetime)
		defer lifetime.Stop()
		pause := time.NewTicker(modelsRowsTDripInterval)
		defer pause.Stop()
		for sent := 0; ; sent++ {
			select {
			case <-release:
				return
			case <-lifetime.C:
				return
			case <-pause.C:
			}
			next := byte(' ')
			if sent < len(modelsRowsTEndlessPrefix) {
				next = modelsRowsTEndlessPrefix[sent]
			}
			_, err := conn.Write([]byte{next})
			if sent == 0 || err != nil {
				modelsRowsTSend(firstByte, err)
			}
			if err != nil {
				return
			}
		}
	}
}

// modelsRowsTDripHandler answers 200 with the dripping control's document, writing each body byte after one pause,
// and closes the connection after the last byte.
func modelsRowsTDripHandler() modelsRowsTHandler {
	return func(conn net.Conn, _ *bufio.Reader, release <-chan struct{}) {
		if _, err := fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", len(modelsRowsTDripBody)); err != nil {
			return
		}
		pause := time.NewTimer(modelsRowsTDripInterval)
		defer pause.Stop()
		for i := range len(modelsRowsTDripBody) {
			select {
			case <-release:
				return
			case <-pause.C:
			}
			if _, err := conn.Write([]byte{modelsRowsTDripBody[i]}); err != nil {
				return
			}
			pause.Reset(modelsRowsTDripInterval)
		}
	}
}

// modelsRowsTEndReport is what a lingering listener saw after it answered.
type modelsRowsTEndReport struct {
	// write is the error of writing the row's response.
	write error
	// read is what the listener's next read saw: modelsRowsTEnd, or a description of what it saw instead.
	read string
}

// modelsRowsTLingerHandler writes response, never closes the connection first, and then reads once from the client's
// side of the connection. The read ends at the connection's own deadline at the latest, or when the fixture stops.
func modelsRowsTLingerHandler(response string, ended chan<- modelsRowsTEndReport) modelsRowsTHandler {
	return func(conn net.Conn, reader *bufio.Reader, _ <-chan struct{}) {
		var report modelsRowsTEndReport
		if _, report.write = io.WriteString(conn, response); report.write == nil {
			var one [1]byte
			n, err := reader.Read(one[:])
			report.read = modelsRowsTClassify(n, err)
		}
		modelsRowsTSend(ended, report)
	}
}

// modelsRowsTClassify names what one read on the listener's side of a connection saw. End of file and a reset are
// both the listener observing the peer's end of the connection; a timeout, more bytes or any other error are not.
func modelsRowsTClassify(n int, err error) string {
	var netErr net.Error
	switch {
	case n > 0:
		return fmt.Sprintf("%d more byte(s) from the client", n)
	case errors.Is(err, io.EOF), errors.Is(err, syscall.ECONNRESET):
		return modelsRowsTEnd
	case errors.As(err, &netErr) && netErr.Timeout():
		return "no end of the connection before the fixture's deadline"
	case err != nil:
		return "a read error that is not the end of the connection: " + err.Error()
	default:
		return "a read that returned neither bytes nor an error"
	}
}

// modelsRowsTProbe sends the row's own request to port and reads the whole answer, so that the listener has
// demonstrably accepted and served a connection.
func modelsRowsTProbe(t *testing.T, port string) {
	t.Helper()
	dialer := net.Dialer{Timeout: modelsRowsTDialLimit}
	conn, err := dialer.DialContext(t.Context(), "tcp", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		t.Fatalf("fixture failure: the row's own probe could not connect: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(modelsTConnectionLimit)); err != nil {
		t.Fatalf("fixture failure: bound the probe connection: %v", err)
	}
	if _, err := io.WriteString(conn, "GET "+modelsRowsTProbeTarget+" HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"); err != nil {
		t.Fatalf("fixture failure: write the probe request: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("fixture failure: read the probe's answer: %v", err)
	}
	_ = resp.Body.Close()
}

// modelsRowsTAwait waits for Run's return until ceiling. If Run has not returned by then and no result is ready, it
// cancels Run's context, stops every fixture and joins Run within modelsTJoinLimit; released reports that it had to.
// The watchdog is hang protection: a released row fails, and its outcome is not evidence about the command.
func modelsRowsTAwait(t *testing.T, done <-chan modelsTReturn, ceiling time.Duration, cancel context.CancelFunc, stops ...func()) (ret modelsTReturn, released bool) {
	t.Helper()
	watchdog := time.NewTimer(ceiling)
	defer watchdog.Stop()
	select {
	case ret = <-done:
		return ret, false
	case <-watchdog.C:
	}
	select {
	case ret = <-done:
		return ret, false
	default:
	}
	cancel()
	for _, stop := range stops {
		stop()
	}
	join := time.NewTimer(modelsTJoinLimit)
	defer join.Stop()
	select {
	case ret = <-done:
	case <-join.C:
		select {
		case ret = <-done:
		default:
			t.Fatalf("Run had not returned %v after its context was cancelled and every fixture connection was closed", modelsTJoinLimit)
		}
	}
	return ret, true
}

// modelsRowsTStreams collects what Run writes to each of its three streams.
type modelsRowsTStreams struct {
	log, output, errOut strings.Builder
}

func (s *modelsRowsTStreams) streams() argscan.Streams {
	return argscan.Streams{Log: &s.log, Output: &s.output, Error: &s.errOut}
}

// outcome must only be called after Run has returned.
func (s *modelsRowsTStreams) outcome(status int) modelsTOutcome {
	return modelsTOutcome{Status: status, Log: s.log.String(), Output: s.output.String(), Error: s.errOut.String()}
}

// modelsRowsTCompare fails the row on any difference between the outcome and the requests it wants and what it got.
func modelsRowsTCompare(t *testing.T, want, got modelsTOutcome, gotRequests []modelsTRequest) {
	t.Helper()
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("Run outcome mismatch (-want +got):\n%s", diff)
	}
	wantRequests := []modelsTRequest{{Method: http.MethodGet, Target: "/v1/models"}}
	if diff := gocmp.Diff(wantRequests, gotRequests); diff != "" {
		t.Errorf("requests to the listing port mismatch (-want +got):\n%s", diff)
	}
}

// TestModelsRowsOneExchange decides what the models command does with one exchange that the whole-document rows do
// not reach: a redirect whose Location cannot be followed, an unsolicited protocol switch, the caller's context, a
// slow but active body, and the connection left behind when the command returns.
func TestModelsRowsOneExchange(t *testing.T) {
	tests := map[string]struct {
		scenario modelsRowsTScenario
		status   int
		location modelsRowsTLocation
		body     string
		response string
		want     modelsTOutcome
	}{
		// Catches a client that parses the Location before it decides not to follow it: Go's redirect-following
		// client does so and fails the whole request when the Location is not a URL.
		"success: a 301 answer whose Location has an unclosed bracket is printed": {
			scenario: modelsRowsTRedirect, status: http.StatusMovedPermanently, location: modelsRowsTUnclosedBracket,
			body: `{"status":301}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 301\n}\n"},
		},
		// Catches the same parse failure, and a client that repairs the Location and asks the listener it names.
		"success: a 301 answer whose Location has an invalid escape is printed and the listener it names is not asked": {
			scenario: modelsRowsTRedirect, status: http.StatusMovedPermanently, location: modelsRowsTBadEscape,
			body: `{"status":301}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 301\n}\n"},
		},
		// Catches treating a redirect status without a Location as a failure.
		"success: a 301 answer without a Location is printed": {
			scenario: modelsRowsTRedirect, status: http.StatusMovedPermanently, location: modelsRowsTNoLocation,
			body: `{"status":301}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 301\n}\n"},
		},
		// Catches a client that parses the Location before it decides not to follow it.
		"success: a 302 answer whose Location has an unclosed bracket is printed": {
			scenario: modelsRowsTRedirect, status: http.StatusFound, location: modelsRowsTUnclosedBracket,
			body: `{"status":302}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 302\n}\n"},
		},
		// Catches the same parse failure, and a client that repairs the Location and asks the listener it names.
		"success: a 302 answer whose Location has an invalid escape is printed and the listener it names is not asked": {
			scenario: modelsRowsTRedirect, status: http.StatusFound, location: modelsRowsTBadEscape,
			body: `{"status":302}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 302\n}\n"},
		},
		// Catches treating a redirect status without a Location as a failure.
		"success: a 302 answer without a Location is printed": {
			scenario: modelsRowsTRedirect, status: http.StatusFound, location: modelsRowsTNoLocation,
			body: `{"status":302}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 302\n}\n"},
		},
		// Catches a client that parses the Location before it decides not to follow it.
		"success: a 307 answer whose Location has an unclosed bracket is printed": {
			scenario: modelsRowsTRedirect, status: http.StatusTemporaryRedirect, location: modelsRowsTUnclosedBracket,
			body: `{"status":307}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 307\n}\n"},
		},
		// Catches the same parse failure, and a client that repairs the Location and asks the listener it names.
		"success: a 307 answer whose Location has an invalid escape is printed and the listener it names is not asked": {
			scenario: modelsRowsTRedirect, status: http.StatusTemporaryRedirect, location: modelsRowsTBadEscape,
			body: `{"status":307}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 307\n}\n"},
		},
		// Catches treating a redirect status without a Location as a failure.
		"success: a 307 answer without a Location is printed": {
			scenario: modelsRowsTRedirect, status: http.StatusTemporaryRedirect, location: modelsRowsTNoLocation,
			body: `{"status":307}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 307\n}\n"},
		},
		// Catches a client that parses the Location before it decides not to follow it.
		"success: a 308 answer whose Location has an unclosed bracket is printed": {
			scenario: modelsRowsTRedirect, status: http.StatusPermanentRedirect, location: modelsRowsTUnclosedBracket,
			body: `{"status":308}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 308\n}\n"},
		},
		// Catches the same parse failure, and a client that repairs the Location and asks the listener it names.
		"success: a 308 answer whose Location has an invalid escape is printed and the listener it names is not asked": {
			scenario: modelsRowsTRedirect, status: http.StatusPermanentRedirect, location: modelsRowsTBadEscape,
			body: `{"status":308}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 308\n}\n"},
		},
		// Catches treating a redirect status without a Location as a failure.
		"success: a 308 answer without a Location is printed": {
			scenario: modelsRowsTRedirect, status: http.StatusPermanentRedirect, location: modelsRowsTNoLocation,
			body: `{"status":308}`,
			want: modelsTOutcome{Log: "{\n  \"status\": 308\n}\n"},
		},
		// The source never settles when the shim answers a plain request with 101 Switching Protocols. This command
		// reports it as a shim that is not running, a rule of its own and not a behaviour taken from the source. Catches
		// reading the switched connection as the body: the fixture writes a valid listing after its 101 head and keeps
		// writing whitespace, so such a command waits for the fixture's lifetime and then prints that listing.
		"error: an unsolicited 101 answer means the shim is not running and no switched byte is printed": {
			scenario: modelsRowsTUpgrade,
			want:     modelsTOutcome{Status: 1, Error: modelsTNotRunning},
		},
		// Catches a command that sends its request whatever the state of the caller's context: the listener would
		// answer a valid listing.
		"error: a context cancelled before the call means the shim is not running and nothing is asked": {
			scenario: modelsRowsTCancelledBefore,
			want:     modelsTOutcome{Status: 1, Error: modelsTNotRunning},
		},
		// Catches a command that stops honouring the caller's context once its request is sent: the body keeps
		// arriving faster than the three-second inactivity limit, so only the cancellation can end the command.
		"error: cancelling the context while the body drips means the shim is not running": {
			scenario: modelsRowsTCancelledWhileDripping,
			want:     modelsTOutcome{Status: 1, Error: modelsTNotRunning},
		},
		// Catches a three-second limit on the whole exchange: the limit is on socket inactivity, and this body sends
		// one byte every 300 milliseconds for more than five seconds.
		"success: a body that keeps arriving for longer than three seconds is printed whole": {
			scenario: modelsRowsTDripToTheEnd,
			want:     modelsTOutcome{Log: "{\n  \"drip\": \"steady\"\n}\n"},
		},
		// Catches a command that leaves its connection open, for example in a keep-alive pool, after it printed the
		// listing: the fixture answers without Connection: close and never closes first.
		"success: after a printed listing the command's connection is closed": {
			scenario: modelsRowsTLinger,
			response: "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 7\r\n\r\n{\"a\":1}",
			want:     modelsTOutcome{Log: "{\n  \"a\": 1\n}\n"},
		},
		// Catches a command that closes its connection only on the path that prints a listing.
		"error: after a body that is not JSON the command's connection is closed": {
			scenario: modelsRowsTLinger,
			response: "HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 8\r\n\r\nnot json",
			want:     modelsTOutcome{Status: 1, Error: modelsTInvalidJSON},
		},
		// Catches a command that stops waiting on a timer but leaves the stalled read, and its connection, behind.
		"error: after a stalled body the command's connection is closed": {
			scenario: modelsRowsTLinger,
			response: "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n{\"object\":\"list\",\"data\":[",
			want:     modelsTOutcome{Status: 1, Error: modelsTNotRunning},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			switch tt.scenario {
			case modelsRowsTRedirect:
				modelsRowsTRedirectRow(t, tt.status, tt.location, tt.body, tt.want)
			case modelsRowsTUpgrade:
				modelsRowsTUpgradeRow(t, tt.want)
			case modelsRowsTCancelledBefore:
				modelsRowsTCancelledBeforeRow(t, tt.want)
			case modelsRowsTCancelledWhileDripping:
				modelsRowsTCancelledWhileDrippingRow(t, tt.want)
			case modelsRowsTDripToTheEnd:
				modelsRowsTDripToTheEndRow(t, tt.want)
			case modelsRowsTLinger:
				modelsRowsTLingerRow(t, tt.response, tt.want)
			default:
				t.Fatalf("unknown scenario %d", tt.scenario)
			}
		})
	}
}

// modelsRowsTRedirectRow answers one redirect on the listing port and points the public port, and the invalid-escape
// Location, at a second listener the row owns. A redirect is printed and never followed, whatever its Location, so
// the second listener must receive no request.
func modelsRowsTRedirectRow(t *testing.T, status int, location modelsRowsTLocation, body string, want modelsTOutcome) {
	listing := modelsTStart(t, modelsTAnswer{status: status, body: body})
	other := modelsTStart(t, modelsTAnswer{status: http.StatusOK, body: `{"listing":"other"}`})
	var spelling string
	switch location {
	case modelsRowsTNoLocation:
	case modelsRowsTUnclosedBracket:
		spelling = "http://[::1"
	case modelsRowsTBadEscape:
		spelling = "http://" + net.JoinHostPort("127.0.0.1", other.port()) + "/v1/models%zz"
	default:
		t.Fatalf("unknown Location kind %d", location)
	}
	listing.mu.Lock()
	listing.location = spelling
	listing.mu.Unlock()

	var out modelsRowsTStreams
	call := modelsTCall(t, map[string]string{"CODEX_GATEWAY_WORKER_PORT": listing.port(), "CODEX_GATEWAY_PORT": other.port()}, out.streams())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ret, released := modelsRowsTAwait(t, modelsTInvoke(ctx, call), modelsTCeiling, cancel, listing.stop, other.stop)
	if ret.panicked != nil {
		t.Fatalf("Run panicked: %v", ret.panicked)
	}
	if released {
		t.Errorf("Run had not returned %v after it started; the request limit is %v and the margin %v", modelsTCeiling, modelsTRequestTimeout, modelsTTimeoutMargin)
	}
	modelsRowsTCompare(t, want, out.outcome(ret.status), listing.seen())
	if diff := gocmp.Diff([]modelsTRequest(nil), other.seen()); diff != "" {
		t.Errorf("requests to the second listener mismatch (-want +got):\n%s", diff)
	}
}

// modelsRowsTUpgradeRow answers 101 Switching Protocols on a connection that stays open and keeps writing for the
// fixture's whole lifetime; Run must return well within the ordinary ceiling, far below that lifetime.
func modelsRowsTUpgradeRow(t *testing.T, want modelsTOutcome) {
	written := make(chan error, 1)
	listing := modelsRowsTStart(t, modelsRowsTUpgradeHandler(written))
	var out modelsRowsTStreams
	call := modelsTCall(t, map[string]string{"CODEX_GATEWAY_PORT": listing.port()}, out.streams())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ret, released := modelsRowsTAwait(t, modelsTInvoke(ctx, call), modelsTCeiling, cancel, listing.stop)
	if ret.panicked != nil {
		t.Fatalf("Run panicked: %v", ret.panicked)
	}
	if released {
		t.Errorf("Run had not returned %v after it started, while the switched connection was still being written; the fixture's lifetime is %v", modelsTCeiling, modelsRowsTFixtureLifetime)
	}
	// The row decides an unsolicited 101 only if the fixture really wrote it.
	witness := time.NewTimer(modelsTJoinLimit)
	defer witness.Stop()
	select {
	case err := <-written:
		if err != nil {
			t.Fatalf("fixture failure: the fixture could not write its 101 head and listing: %v", err)
		}
	case <-witness.C:
		t.Fatalf("the fixture reported no write of its 101 head within %v: Run did not ask, or the fixture failed", modelsTJoinLimit)
	}
	modelsRowsTCompare(t, want, out.outcome(ret.status), listing.seen())
	if got := listing.connections(); got != 1 {
		t.Errorf("the listener accepted %d connections; want 1", got)
	}
}

// modelsRowsTCancelledBeforeRow calls Run with a context that is cancelled before the call, while the listing port
// would answer a valid listing. After Run has returned, the row's own probe is served by the listener: it must be
// the only connection and the only request the listener ever accepted. This proves that no connection of Run reached
// the listener before Run returned; a connection Run's leftovers might open after the probe is not decided here.
func modelsRowsTCancelledBeforeRow(t *testing.T, want modelsTOutcome) {
	listing := modelsTStart(t, modelsTAnswer{status: http.StatusOK, body: `{"listing":"answered"}`})
	var out modelsRowsTStreams
	call := modelsTCall(t, map[string]string{"CODEX_GATEWAY_PORT": listing.port()}, out.streams())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ret, released := modelsRowsTAwait(t, modelsTInvoke(ctx, call), modelsTCeiling, cancel, listing.stop)
	if ret.panicked != nil {
		t.Fatalf("Run panicked: %v", ret.panicked)
	}
	if released {
		t.Errorf("Run had not returned %v after it was called with a cancelled context", modelsTCeiling)
	}
	if diff := gocmp.Diff(want, out.outcome(ret.status)); diff != "" {
		t.Errorf("Run outcome mismatch (-want +got):\n%s", diff)
	}
	if released {
		return
	}
	modelsRowsTProbe(t, listing.port())
	wantRequests := []modelsTRequest{{Method: http.MethodGet, Target: modelsRowsTProbeTarget}}
	if diff := gocmp.Diff(wantRequests, listing.seen()); diff != "" {
		t.Errorf("requests to the listing port mismatch; only the row's own probe may appear (-want +got):\n%s", diff)
	}
	listing.mu.Lock()
	accepted := len(listing.conns)
	listing.mu.Unlock()
	if accepted != 1 {
		t.Errorf("the listener accepted %d connections up to and including the row's own probe; want only the probe", accepted)
	}
}

// modelsRowsTCancelledWhileDrippingRow cancels Run's context once the fixture has written the head and the first body
// byte of a body that keeps arriving, one byte per pause, for longer than any bound of the row.
func modelsRowsTCancelledWhileDrippingRow(t *testing.T, want modelsTOutcome) {
	firstByte := make(chan error, 1)
	listing := modelsRowsTStart(t, modelsRowsTEndlessDripHandler(firstByte))
	var out modelsRowsTStreams
	call := modelsTCall(t, map[string]string{"CODEX_GATEWAY_PORT": listing.port()}, out.streams())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := modelsTInvoke(ctx, call)

	wait := time.NewTimer(modelsTCeiling)
	defer wait.Stop()
	var headErr error
	witnessed := false
	select {
	case headErr = <-firstByte:
		witnessed = true
	case ret := <-done:
		if ret.panicked != nil {
			t.Fatalf("Run panicked: %v", ret.panicked)
		}
		t.Fatalf("Run returned with status %d before the body began to arrive; outcome %+v", ret.status, out.outcome(ret.status))
	case <-wait.C:
		select {
		case headErr = <-firstByte:
			witnessed = true
		default:
		}
	}
	if !witnessed || headErr != nil {
		ret, _ := modelsRowsTAwait(t, done, 0, cancel, listing.stop)
		if ret.panicked != nil {
			t.Fatalf("Run panicked: %v", ret.panicked)
		}
		if !witnessed {
			t.Fatalf("the fixture reported no first body byte within %v: Run did not ask, or the fixture failed", modelsTCeiling)
		}
		t.Fatalf("fixture failure: the fixture could not write its head and first body byte: %v", headErr)
	}

	cancel()
	ret, released := modelsRowsTAwait(t, done, modelsRowsTCancelLimit, cancel, listing.stop)
	if ret.panicked != nil {
		t.Fatalf("Run panicked: %v", ret.panicked)
	}
	if released {
		t.Errorf("Run had not returned %v after its context was cancelled while the body was still arriving", modelsRowsTCancelLimit)
	}
	modelsRowsTCompare(t, want, out.outcome(ret.status), listing.seen())
}

// modelsRowsTDripToTheEndRow lets the dripping control's body arrive in full. The printed document is itself the
// witness that every byte arrived, each after one pause, so the exchange lasted longer than three seconds.
func modelsRowsTDripToTheEndRow(t *testing.T, want modelsTOutcome) {
	listing := modelsRowsTStart(t, modelsRowsTDripHandler())
	var out modelsRowsTStreams
	call := modelsTCall(t, map[string]string{"CODEX_GATEWAY_PORT": listing.port()}, out.streams())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ret, released := modelsRowsTAwait(t, modelsTInvoke(ctx, call), modelsRowsTDripCeiling, cancel, listing.stop)
	if ret.panicked != nil {
		t.Fatalf("Run panicked: %v", ret.panicked)
	}
	if released {
		t.Errorf("Run had not returned %v after it started; the body needs at least %v", modelsRowsTDripCeiling, time.Duration(len(modelsRowsTDripBody))*modelsRowsTDripInterval)
	}
	t.Logf("Run returned after %v", ret.elapsed)
	modelsRowsTCompare(t, want, out.outcome(ret.status), listing.seen())
}

// modelsRowsTLingerRow writes the row's response on a connection the fixture never closes first and then waits, after
// Run has returned, for the listener to observe the peer's end of that connection. What this proves: within the bound
// after Run returned, the listener observed the peer's end of the connection (end of file or a reset). What it cannot
// prove: that every local resource of the command is gone, or that the close happened before Run returned; a close
// made by a goroutine Run left behind, within the bound, also passes.
func modelsRowsTLingerRow(t *testing.T, response string, want modelsTOutcome) {
	ended := make(chan modelsRowsTEndReport, 1)
	listing := modelsRowsTStart(t, modelsRowsTLingerHandler(response, ended))
	var out modelsRowsTStreams
	call := modelsTCall(t, map[string]string{"CODEX_GATEWAY_PORT": listing.port()}, out.streams())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ret, released := modelsRowsTAwait(t, modelsTInvoke(ctx, call), modelsTCeiling, cancel, listing.stop)
	if ret.panicked != nil {
		t.Fatalf("Run panicked: %v", ret.panicked)
	}
	modelsRowsTCompare(t, want, out.outcome(ret.status), listing.seen())
	if released {
		// The watchdog closed the fixture's connections itself, so the listener's observation is not evidence.
		t.Fatalf("Run had not returned %v after it started; the request limit is %v and the margin %v", modelsTCeiling, modelsTRequestTimeout, modelsTTimeoutMargin)
	}

	bound := time.NewTimer(modelsRowsTEndLimit)
	defer bound.Stop()
	var report modelsRowsTEndReport
	observed := false
	select {
	case report = <-ended:
		observed = true
	case <-bound.C:
		select {
		case report = <-ended:
			observed = true
		default:
		}
	}
	if !observed {
		t.Fatalf("the listener observed no end of the connection within %v after Run returned", modelsRowsTEndLimit)
	}
	if report.write != nil {
		t.Fatalf("fixture failure: the fixture could not write its response: %v", report.write)
	}
	if report.read != modelsRowsTEnd {
		t.Errorf("after Run returned, the listener's read saw %s; want %s", report.read, modelsRowsTEnd)
	}
	if got := listing.connections(); got != 1 {
		t.Errorf("the listener accepted %d connections; want 1", got)
	}
}
