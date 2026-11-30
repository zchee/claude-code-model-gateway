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

package readiness_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/readiness"
)

const (
	// sprTModelsDeadline is the shadow probe's bound on the whole /v1/models exchange: the final
	// answer and the end of its body arrive within two seconds, or the proxy is down.
	sprTModelsDeadline = 2 * time.Second
	// sprTCeilingMargin is how far past sprTModelsDeadline a probe may return before a row fails it
	// for not keeping the bound; it allows for a loaded test machine.
	sprTCeilingMargin = time.Second
	// sprTCancelAttempts is how many trials the caller-cancellation row runs before it reports a
	// fixture error: a trial whose probe returned before the endpoint received the request could not
	// place the cancellation while the answer was held, and decides nothing.
	sprTCancelAttempts = 3
	// sprTWatchdogMargin is how far past sprTModelsDeadline a row waits for the probe before it stops
	// waiting and fails the row as hung. It is hang protection, not evidence about the bound.
	sprTWatchdogMargin = 10 * time.Second
	// sprTBodyBound is the largest /v1/models body the shadow probe accepts as an answer: 1 MiB.
	sprTBodyBound = 1 << 20
)

// sprTListing is a small model listing, the answer of a healthy proxy.
const sprTListing = `{"data":[]}`

// sprTOutcome is what one probe call returned, with the two side effects every row forbids: a call
// of the auth status callback and a connection accepted by the listener of another authority.
type sprTOutcome struct {
	State        string
	Auth         string
	AuthCalls    int64
	DecoyAccepts int64
}

// sprTRequest is what the proxy endpoint saw of one request.
type sprTRequest struct {
	Method             string
	Target             string
	UserAgent          string
	Cookies            []string
	Authorization      []string
	ProxyAuthorization []string
}

// sprTEndpoint is what a row's proxy endpoint handler may use.
type sprTEndpoint struct {
	// decoyURL is the /v1/models URL of a second listener: another authority, which answers a
	// listing to any request and counts every connection it accepts.
	decoyURL string
	// release is closed once the probe has returned, or when the row stops waiting for it; a handler
	// that holds its exchange open waits for it or for the end of the request.
	release <-chan struct{}
	// planted records that the handler has put its defect on the wire: the rows that need a planted
	// defect fail when it was never recorded.
	planted func()
	// received records that the handler has the probe's request; the caller-cancellation row ends
	// the caller's context only after it.
	received func()
	// callerCancelled is the row's acknowledgement that it has cancelled the caller's context: the
	// row closes it only after the cancellation.
	callerCancelled <-chan struct{}
	// fail reports a fixture that could not plant its defect, so the row cannot pass on a fixture
	// error.
	fail func(format string, args ...any)
}

// sprTRecorder records every request the proxy endpoint receives.
type sprTRecorder struct {
	mu   sync.Mutex
	seen []sprTRequest
}

func (rec *sprTRecorder) record(r *http.Request) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.seen = append(rec.seen, sprTRequest{
		Method:             r.Method,
		Target:             r.RequestURI,
		UserAgent:          r.UserAgent(),
		Cookies:            r.Header.Values("Cookie"),
		Authorization:      r.Header.Values("Authorization"),
		ProxyAuthorization: r.Header.Values("Proxy-Authorization"),
	})
}

func (rec *sprTRecorder) requests() []sprTRequest {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return slices.Clone(rec.seen)
}

// sprTCountingListener counts every connection it accepts.
type sprTCountingListener struct {
	net.Listener
	accepted *atomic.Int64
}

func (l sprTCountingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return conn, err
}

// sprTListen opens a loopback listener on a port the system chooses.
func sprTListen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	return ln
}

// sprTServe serves handler on ln and returns the function that stops it. Stopping closes the
// listener, waits until every connection the server tracks has ended and its accept loop has returned,
// and then waits for every handler, including one whose connection was hijacked. It runs at the latest
// when the row ends. The server is a plain http.Server, so stopping it touches no client transport of
// the process.
func sprTServe(t *testing.T, ln net.Listener, handler http.Handler) (stop func()) {
	t.Helper()
	var handlers sync.WaitGroup
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handlers.Add(1)
			defer handlers.Done()
			handler.ServeHTTP(w, r)
		}),
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(ln)
	}()
	stop = sync.OnceFunc(func() {
		// Every handler ends once the row releases its exchange or the request ends, so the wait
		// needs no deadline; the row's own context may already be cancelled in cleanup.
		if err := srv.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("stop the loopback server: %v", err)
		}
		<-served
		handlers.Wait()
	})
	t.Cleanup(stop)
	return stop
}

// sprTAnswer writes a complete answer with status and body.
func sprTAnswer(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// sprTRedirect writes a redirect with status to location, with an empty body.
func sprTRedirect(w http.ResponseWriter, status int, location string) {
	w.Header().Set("Location", location)
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(status)
}

// sprTRedirectToDecoy is a proxy endpoint that redirects with status to the other authority.
func sprTRedirectToDecoy(status int) func(w http.ResponseWriter, r *http.Request, e sprTEndpoint) {
	return func(w http.ResponseWriter, _ *http.Request, e sprTEndpoint) {
		sprTRedirect(w, status, e.decoyURL)
	}
}

// sprTAnswerListing is a proxy endpoint that answers a listing to every request.
func sprTAnswerListing(w http.ResponseWriter, _ *http.Request, _ sprTEndpoint) {
	sprTAnswer(w, http.StatusOK, sprTListing)
}

// sprTPaddedListing is a model listing padded to exactly size bytes.
func sprTPaddedListing(size int) string {
	const head, tail = `{"data":[],"pad":"`, `"}`
	return head + strings.Repeat("a", size-len(head)-len(tail)) + tail
}

// sprTHold waits until the row releases the exchange or the request ends.
func sprTHold(r *http.Request, e sprTEndpoint) {
	select {
	case <-e.release:
	case <-r.Context().Done():
	}
}

// sprTWriteChunked answers 200 with body sent chunked: the headers are flushed before any of the
// body, so the client learns no length, and every piece of the body is flushed as it is written, the
// last piece being only the final byte. It reports whether every byte, the last one included, was
// written and flushed; a failure before that is reported as a fixture error, as it shows nothing
// about the probe.
func sprTWriteChunked(w http.ResponseWriter, e sprTEndpoint, body string) bool {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	if err := rc.Flush(); err != nil {
		e.fail("flush the chunked answer's headers: %v", err)
		return false
	}
	head, last := body[:len(body)-1], body[len(body)-1:]
	written := 0
	for piece := range slices.Chunk([]byte(head), 64<<10) {
		if _, err := w.Write(piece); err != nil {
			e.fail("write the chunked body after %d bytes: %v", written, err)
			return false
		}
		if err := rc.Flush(); err != nil {
			e.fail("flush the chunked body after %d bytes: %v", written, err)
			return false
		}
		written += len(piece)
	}
	if _, err := io.WriteString(w, last); err != nil {
		e.fail("write the final byte %d of the chunked body: %v", len(body), err)
		return false
	}
	if err := rc.Flush(); err != nil {
		e.fail("flush the final byte %d of the chunked body: %v", len(body), err)
		return false
	}
	return true
}

// sprTProbeResult is what sprTProbe observed of one call.
type sprTProbeResult struct {
	state, auth string
	// elapsed runs from just before the call to just after it returned.
	elapsed time.Duration
	// ok is false when the call panicked or did not return in time.
	ok bool
}

// sprTProbe calls ShadowProxyReadiness on its own goroutine and joins it before returning. A panic,
// which the compile-only declaration gives, fails only this row. A probe that has not returned
// sprTWatchdogMargin after its bound fails the row; the row then cancels the probe's context and
// releases every held exchange before it waits for the probe to end.
func sprTProbe(t *testing.T, ctx context.Context, cancel context.CancelFunc, release func(), probe readiness.ProxyAuthProbe) sprTProbeResult {
	t.Helper()
	type result struct {
		sprTProbeResult
		panicked any
	}
	done := make(chan result, 1)
	go func() {
		var res result
		defer func() {
			if !res.ok {
				res.panicked = recover()
			}
			done <- res
		}()
		start := time.Now()
		res.state, res.auth = readiness.ShadowProxyReadiness(ctx, probe)
		res.elapsed = time.Since(start)
		res.ok = true
	}()
	watchdog := time.NewTimer(sprTModelsDeadline + sprTWatchdogMargin)
	defer watchdog.Stop()
	var res result
	select {
	case res = <-done:
	case <-watchdog.C:
		select {
		case res = <-done:
		default:
			t.Errorf("ShadowProxyReadiness did not return within %v; cancelling its context and releasing the held exchanges", sprTModelsDeadline+sprTWatchdogMargin)
			cancel()
			release()
			<-done
			return sprTProbeResult{}
		}
	}
	if !res.ok {
		t.Errorf("ShadowProxyReadiness panicked: %v", res.panicked)
		return sprTProbeResult{}
	}
	return res.sprTProbeResult
}

// TestShadowProxyReadiness runs the shadow mode proxy probe against real loopback listeners that the
// test owns. The probe is handed a proxy binary path that does not exist and an auth status callback
// that must not run: the shadow probe tests neither binaries nor credentials, and reports auth
// "unknown" in every state. Only a complete 200 answer of at most 1 MiB from /v1/models at the
// configured authority, within two seconds and before the caller's context ends, is "ready"; every
// other outcome is "proxy-down". The probe never follows a redirect, never goes through the caller's
// transport or its proxy, and sends no credentials; a second listener standing in for another
// authority must accept no connection at all.
func TestShadowProxyReadiness(t *testing.T) {
	// want is every request the proxy endpoint may receive: the probe asks only for /v1/models,
	// with no cookie and no credentials.
	want := sprTRequest{Method: http.MethodGet, Target: "/v1/models", UserAgent: "model-gateway"}
	tests := map[string]struct {
		// serve answers the probe at the proxy endpoint. Unused when reserved is set.
		serve func(w http.ResponseWriter, r *http.Request, e sprTEndpoint)
		// reserved points the probe at a loopback address held by a bound socket that does not
		// listen, so a connection to it is refused while no one else can take the port.
		reserved bool
		// target builds the URL handed to the probe from the endpoint's host:port; nil gives
		// http://<host:port>/v1/models.
		target func(authority string) string
		// callerEnded cancels the caller's context before the call.
		callerEnded bool
		// cancelOnReceipt cancels the caller's context once the endpoint has received the request,
		// while the endpoint holds its answer; the endpoint offers its answer only after that.
		cancelOnReceipt bool
		// cookieJar hands the probe a client whose cookie jar holds a cookie for the endpoint.
		cookieJar bool
		// callerTransport hands the probe a client whose own transport sends every request through
		// the other authority as its HTTP proxy.
		callerTransport bool
		// wantRequest requires that the endpoint received at least one request.
		wantRequest bool
		// wantPlanted requires that the endpoint recorded its defect as planted.
		wantPlanted bool
		// wantStates lists every state a correct probe may return for the row.
		wantStates []string
	}{
		// Catches a probe that delegates to the ordinary binary and auth check, which reports the
		// proxy missing or down when the binary path does not exist.
		"success: an answering endpoint is ready with an absent binary": {
			serve:       sprTAnswerListing,
			wantRequest: true,
			wantStates:  []string{"ready"},
		},
		// Catches a probe that decodes the body or checks its content type: shadow readiness tests
		// only the status and the complete body.
		"success: a complete 200 answer that is not a model listing is ready": {
			serve: func(w http.ResponseWriter, _ *http.Request, _ sprTEndpoint) {
				w.Header().Set("Content-Type", "text/plain")
				w.Header().Set("Content-Length", "11")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "not a model")
			},
			wantRequest: true,
			wantStates:  []string{"ready"},
		},
		// Catches a probe that takes an empty body for no answer.
		"success: a complete empty 200 answer is ready": {
			serve: func(w http.ResponseWriter, _ *http.Request, _ sprTEndpoint) {
				sprTAnswer(w, http.StatusOK, "")
			},
			wantRequest: true,
			wantStates:  []string{"ready"},
		},
		// Catches a body bound below 1 MiB, such as one that refuses a body of exactly the bound.
		"success: a body of exactly 1 MiB is ready": {
			serve: func(w http.ResponseWriter, _ *http.Request, _ sprTEndpoint) {
				sprTAnswer(w, http.StatusOK, sprTPaddedListing(sprTBodyBound))
			},
			wantRequest: true,
			wantStates:  []string{"ready"},
		},
		// Catches a probe without the body bound, or with a bound above 1 MiB.
		"error: a body of declared length one byte over 1 MiB is proxy-down": {
			serve: func(w http.ResponseWriter, _ *http.Request, _ sprTEndpoint) {
				sprTAnswer(w, http.StatusOK, sprTPaddedListing(sprTBodyBound+1))
			},
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that refuses every answer without a Content-Length.
		"success: a complete chunked 200 answer within 1 MiB is ready": {
			serve: func(w http.ResponseWriter, _ *http.Request, e sprTEndpoint) {
				if sprTWriteChunked(w, e, sprTListing) {
					e.planted()
				}
			},
			wantRequest: true,
			wantPlanted: true,
			wantStates:  []string{"ready"},
		},
		// Catches a probe that applies the bound only to a declared Content-Length and reads a body of
		// unknown length to its end. The overflow counts as planted only once the byte beyond 1 MiB
		// has been written and flushed.
		"error: a body of unknown length one byte over 1 MiB is proxy-down": {
			serve: func(w http.ResponseWriter, _ *http.Request, e sprTEndpoint) {
				if sprTWriteChunked(w, e, sprTPaddedListing(sprTBodyBound+1)) {
					e.planted()
				}
			},
			wantRequest: true,
			wantPlanted: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that decides on the status line alone and never reads the body to its end.
		"error: a body cut short of its declared length is proxy-down": {
			serve: func(w http.ResponseWriter, _ *http.Request, e sprTEndpoint) {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					e.fail("hijack the endpoint connection: %v", err)
					return
				}
				defer func() { _ = conn.Close() }()
				if _, err := io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n"+sprTListing); err != nil {
					e.fail("write the cut-short answer: %v", err)
					return
				}
				e.planted()
			},
			wantRequest: true,
			wantPlanted: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that takes any answer, or any status below 500, as a ready proxy.
		"error: a 503 answer is proxy-down": {
			serve: func(w http.ResponseWriter, _ *http.Request, _ sprTEndpoint) {
				sprTAnswer(w, http.StatusServiceUnavailable, sprTListing)
			},
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that takes any 2xx answer as a ready proxy: only 200 is.
		"error: a complete 201 answer is proxy-down": {
			serve: func(w http.ResponseWriter, _ *http.Request, _ sprTEndpoint) {
				sprTAnswer(w, http.StatusCreated, sprTListing)
			},
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that reports anything but proxy-down, or an auth other than unknown, when
		// the proxy's address refuses the connection.
		"error: a refused connection is proxy-down": {
			reserved:   true,
			wantStates: []string{"proxy-down"},
		},
		// Catches a probe that reports anything but proxy-down when the endpoint accepts the request
		// and then drops the connection without an answer.
		"error: a connection lost before any answer is proxy-down": {
			serve: func(w http.ResponseWriter, _ *http.Request, e sprTEndpoint) {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					e.fail("hijack the endpoint connection: %v", err)
					return
				}
				if err := conn.Close(); err != nil {
					e.fail("drop the endpoint connection: %v", err)
					return
				}
				e.planted()
			},
			wantRequest: true,
			wantPlanted: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that ignores the caller's context and asks the proxy on a context of its
		// own.
		"error: a caller context that already ended is proxy-down": {
			serve:       sprTAnswerListing,
			callerEnded: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that checks the caller's context only on entry, or honours only its
		// deadline, and keeps waiting on a context of its own after the caller cancelled: the complete
		// listing that the endpoint offers after the cancellation would make it ready.
		"error: a caller cancellation during a held exchange is proxy-down": {
			serve: func(w http.ResponseWriter, _ *http.Request, e sprTEndpoint) {
				e.received()
				// The answer is held until the row acknowledges that it has cancelled the caller's
				// context, or until the row ends. The request's own context is not watched: a probe
				// that honours the cancellation closes its connection before the acknowledgement may
				// arrive, and that must not cost the plant.
				select {
				case <-e.callerCancelled:
				case <-e.release:
				}
				select {
				case <-e.callerCancelled:
					e.planted()
					// The probe has normally gone by now, so this write is expected to fail.
					sprTAnswer(w, http.StatusOK, sprTListing)
				default:
					// The row ended without the acknowledgement: the trial is inconclusive.
				}
			},
			cancelOnReceipt: true,
			wantRequest:     true,
			wantPlanted:     true,
			wantStates:      []string{"proxy-down"},
		},
		// Catches a probe with no bound, or a bound longer than two seconds, on waiting for the
		// answer.
		"error: an endpoint that never answers is proxy-down within the bound": {
			serve: func(_ http.ResponseWriter, r *http.Request, e sprTEndpoint) {
				e.planted()
				sprTHold(r, e)
			},
			wantRequest: true,
			wantPlanted: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe whose bound ends at the answer's headers, or that takes the headers of a 200
		// answer as a ready proxy, while the body never ends.
		"error: a body that never ends is proxy-down within the bound": {
			serve: func(w http.ResponseWriter, r *http.Request, e sprTEndpoint) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(sprTListing)))
				w.WriteHeader(http.StatusOK)
				if n, err := io.WriteString(w, sprTListing[:5]); err != nil || n != 5 {
					e.fail("write the first 5 bytes of the held body: wrote %d, %v", n, err)
					return
				}
				if err := http.NewResponseController(w).Flush(); err != nil {
					e.fail("flush the first bytes of the held body: %v", err)
					return
				}
				e.planted()
				sprTHold(r, e)
			},
			wantRequest: true,
			wantPlanted: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that follows a 301, as one that follows only some redirect codes does.
		"error: a 301 to another authority is proxy-down and never reaches it": {
			serve:       sprTRedirectToDecoy(http.StatusMovedPermanently),
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that follows redirects, as the ordinary check does: the other authority
		// would answer a listing.
		"error: a 302 to another authority is proxy-down and never reaches it": {
			serve:       sprTRedirectToDecoy(http.StatusFound),
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that follows a 303, which turns any method into GET.
		"error: a 303 to another authority is proxy-down and never reaches it": {
			serve:       sprTRedirectToDecoy(http.StatusSeeOther),
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that follows a 307, which keeps the method.
		"error: a 307 to another authority is proxy-down and never reaches it": {
			serve:       sprTRedirectToDecoy(http.StatusTemporaryRedirect),
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that follows a 308, which keeps the method.
		"error: a 308 to another authority is proxy-down and never reaches it": {
			serve:       sprTRedirectToDecoy(http.StatusPermanentRedirect),
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that refuses only redirects that leave the proxy's authority: in shadow mode
		// a redirect within the same authority is not followed either. The redirect target would
		// answer a listing.
		"error: a 302 within the same authority is proxy-down and never followed": {
			serve: func(w http.ResponseWriter, r *http.Request, _ sprTEndpoint) {
				if r.URL.Path == "/v1/models" {
					sprTRedirect(w, http.StatusFound, "/moved")
					return
				}
				sprTAnswer(w, http.StatusOK, sprTListing)
			},
			wantRequest: true,
			wantStates:  []string{"proxy-down"},
		},
		// Catches a probe that sends its request through the caller's client and so carries the
		// cookies of the client's jar.
		"success: the cookie jar of the probe's client sends no cookie": {
			serve:       sprTAnswerListing,
			cookieJar:   true,
			wantRequest: true,
			wantStates:  []string{"ready"},
		},
		// Catches a probe that sends its request through the transport of the caller's client: that
		// transport routes it through the other authority as a proxy, which would answer a listing.
		"success: the caller's transport and its proxy are not used": {
			serve:           sprTAnswerListing,
			callerTransport: true,
			wantRequest:     true,
			wantStates:      []string{"ready"},
		},
		// Catches a probe that asks for whatever path the configured URL names. Refusing such a URL
		// and asking for /v1/models at its authority are both allowed; asking for the other path is
		// not, though the endpoint would answer it with a listing.
		"success: a configured URL with another path never requests that path": {
			serve: sprTAnswerListing,
			target: func(authority string) string {
				return "http://" + authority + "/sprt-other-path"
			},
			wantStates: []string{"ready", "proxy-down"},
		},
		// Catches a probe that sends the user information of the configured URL as credentials, as
		// Go's client does for a URL with user information. Refusing such a URL and asking without
		// credentials are both allowed.
		"success: a configured URL with user information sends no credentials": {
			serve: sprTAnswerListing,
			target: func(authority string) string {
				return "http://sprt-user:sprt-not-a-secret@" + authority + "/v1/models"
			},
			wantStates: []string{"ready", "proxy-down"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// trial runs the row once and reports whether it decided nothing: only the
			// caller-cancellation row can, when its probe returned before the row had cancelled the
			// caller's context and acknowledged that to the endpoint.
			trial := func() (inconclusive bool) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				var decoyAccepts atomic.Int64
				decoyLn := sprTListen(t)
				decoyAuthority := decoyLn.Addr().String()
				stopDecoy := sprTServe(t, sprTCountingListener{Listener: decoyLn, accepted: &decoyAccepts}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					sprTAnswer(w, http.StatusOK, sprTListing)
				}))

				release := make(chan struct{})
				releaseExchanges := sync.OnceFunc(func() { close(release) })
				receivedRequest := make(chan struct{})
				callerCancelled := make(chan struct{})
				var planted atomic.Bool
				rec := &sprTRecorder{}
				stopEndpoint := func() {}
				var authority string
				if tt.reserved {
					reservedAuthority, ok := sprTReservedAddress(t)
					if !ok {
						t.Logf("a bound loopback socket that does not listen is reserved by this test only on Linux: the refused connection is not decided on this system")
						return false
					}
					authority = reservedAuthority
				} else {
					endpointLn := sprTListen(t)
					authority = endpointLn.Addr().String()
					e := sprTEndpoint{
						decoyURL:        "http://" + decoyAuthority + "/v1/models",
						release:         release,
						planted:         func() { planted.Store(true) },
						received:        sync.OnceFunc(func() { close(receivedRequest) }),
						callerCancelled: callerCancelled,
						fail:            t.Errorf,
					}
					stopEndpoint = sprTServe(t, endpointLn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						rec.record(r)
						tt.serve(w, r, e)
					}))
				}
				// Registered after the servers, so it runs before they stop.
				t.Cleanup(releaseExchanges)
				modelsURL := "http://" + authority + "/v1/models"
				if tt.target != nil {
					modelsURL = tt.target(authority)
				}

				var client *http.Client
				switch {
				case tt.cookieJar:
					jar, err := cookiejar.New(nil)
					if err != nil {
						t.Fatalf("cookie jar: %v", err)
					}
					endpoint, err := url.Parse(modelsURL)
					if err != nil {
						t.Fatalf("parse the endpoint URL: %v", err)
					}
					jar.SetCookies(endpoint, []*http.Cookie{{Name: "session", Value: "jar-cookie"}})
					if len(jar.Cookies(endpoint)) != 1 {
						t.Fatalf("test precondition: the jar holds %d cookies for %s, want 1", len(jar.Cookies(endpoint)), endpoint)
					}
					client = &http.Client{Jar: jar}
				case tt.callerTransport:
					transport := &http.Transport{
						Proxy:             http.ProxyURL(&url.URL{Scheme: "http", Host: decoyAuthority}),
						DisableKeepAlives: true,
					}
					t.Cleanup(transport.CloseIdleConnections)
					client = &http.Client{Transport: transport}
				}

				var authCalls atomic.Int64
				probe := readiness.ProxyAuthProbe{
					// The binary path names a file that was never created.
					ProxyBinary:    filepath.Join(t.TempDir(), "claude-code-proxy"),
					ProxyModelsURL: modelsURL,
					Client:         client,
					RunAuthStatus: func(context.Context, string, []string) (stdout, stderr []byte, err error) {
						authCalls.Add(1)
						return []byte("Signed in with a ChatGPT account.\n"), nil, nil
					},
				}
				if tt.callerEnded {
					cancel()
				}
				// The canceller waits until the endpoint holds the request, cancels the caller's context
				// and only then acknowledges the cancellation to the endpoint, which may then offer its
				// answer. The handshake is complete once the acknowledgement is given.
				probeReturned := make(chan struct{})
				cancellerDone := make(chan struct{})
				var handshake atomic.Bool
				if tt.cancelOnReceipt {
					go func() {
						defer close(cancellerDone)
						select {
						case <-receivedRequest:
							cancel()
							close(callerCancelled)
							handshake.Store(true)
						case <-probeReturned:
						}
					}()
				} else {
					close(cancellerDone)
				}
				res := sprTProbe(t, ctx, cancel, releaseExchanges, probe)
				close(probeReturned)
				<-cancellerDone
				releaseExchanges()
				stopEndpoint()
				stopDecoy()
				// A trial without the completed handshake decides nothing about the cancellation, but
				// every failure that does not depend on it, a panic, an auth call, a connection to the
				// other authority, an auth other than unknown or a malformed request, still fails the row.
				inconclusive = tt.cancelOnReceipt && !handshake.Load()

				got := sprTOutcome{State: res.state, Auth: res.auth, AuthCalls: authCalls.Load(), DecoyAccepts: decoyAccepts.Load()}
				wantOutcome := sprTOutcome{State: strings.Join(tt.wantStates, " or "), Auth: "unknown"}
				if inconclusive || slices.Contains(tt.wantStates, got.State) {
					wantOutcome.State = got.State
				}
				if !res.ok {
					// The call panicked or hung; only its side effects remain to compare.
					got.State, got.Auth = wantOutcome.State, wantOutcome.Auth
				}
				if diff := gocmp.Diff(wantOutcome, got); diff != "" {
					t.Errorf("ShadowProxyReadiness outcome mismatch (-want +got):\n%s", diff)
				}
				if res.ok && res.elapsed > sprTModelsDeadline+sprTCeilingMargin {
					t.Errorf("ShadowProxyReadiness returned after %v, want at most the %v bound plus a %v margin", res.elapsed, sprTModelsDeadline, sprTCeilingMargin)
				}
				requests := rec.requests()
				for i, req := range requests {
					if diff := gocmp.Diff(want, req); diff != "" {
						t.Errorf("request %d at the proxy endpoint mismatch (-want +got):\n%s", i, diff)
					}
				}
				if inconclusive {
					return true
				}
				if len(requests) == 0 && (tt.wantRequest || (res.ok && res.state == "ready")) {
					t.Errorf("the proxy endpoint received no request, want the probe's GET /v1/models")
				}
				if tt.wantPlanted && !planted.Load() {
					t.Errorf("the proxy endpoint never planted its defect, so the row decides nothing")
				}
				return false
			}
			for attempt := range sprTCancelAttempts {
				if !trial() {
					return
				}
				t.Logf("trial %d inconclusive: the probe returned before the row could cancel the caller's context and acknowledge it to the endpoint holding the request", attempt+1)
			}
			t.Errorf("fixture error: in %d trials the cancellation handshake never completed before the probe returned, so the caller-cancellation row decided nothing", sprTCancelAttempts)
		})
	}
}
