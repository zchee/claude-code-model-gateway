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

//go:build linux || darwin

package release

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// relTPipeListener hands the server ends of in-memory connections to an http.Server. Blocking on these
// connections is blocking on channels of the bubble, so a fake clock can advance while a request stalls.
type relTPipeListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

type relTPipeAddr struct{}

func (relTPipeAddr) Network() string { return "pipe" }
func (relTPipeAddr) String() string  { return "pipe" }

func (l *relTPipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *relTPipeListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (*relTPipeListener) Addr() net.Addr { return relTPipeAddr{} }

// dial returns the client end of a new in-memory connection for one of the fixed logical authorities. The
// connection carries plain HTTP: the transport takes what this TLS dialer returns as already secured.
func (l *relTPipeListener) dial(ctx context.Context, _, addr string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	if !relTHosts[host] {
		return nil, fmt.Errorf("fixture transport refuses host %q", host)
	}
	client, server := net.Pipe()
	select {
	case l.conns <- server:
		return client, nil
	case <-l.done:
	case <-ctx.Done():
	}
	_ = client.Close()
	_ = server.Close()
	return nil, net.ErrClosed
}

// relTClockWorld serves the routes of a relTWorld inside the current bubble and returns a Client that reaches
// it only through in-memory connections.
func relTClockWorld(t *testing.T, environ []string, log *relTLog) (*relTWorld, Client) {
	t.Helper()
	w := &relTWorld{routes: make(map[string]http.HandlerFunc), release: make(chan struct{})}
	l := &relTPipeListener{conns: make(chan net.Conn), done: make(chan struct{})}
	srv := &http.Server{Handler: w.handler("https")}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(l)
	}()
	transport := &http.Transport{
		DialTLSContext: l.dial,
		// A plain request must not fall back to the default dialer: refuse it before any lookup or socket.
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("fixture transport refuses plain connections")
		},
		Proxy: nil,
	}
	t.Cleanup(func() {
		close(w.release)
		transport.CloseIdleConnections()
		_ = srv.Close()
		<-served
	})
	return w, Client{HTTP: &http.Client{Transport: transport}, Environ: environ, Log: log}
}

// relTSpan is the fake-clock time from the arrival of the first request of a GET to the cancellation of its last
// hop, as the server saw them.
type relTSpan struct {
	mu sync.Mutex
	// boundary is the last fixture event before the GET could be dispatched: the start of the call, or the end
	// of the response that precedes this GET. The GET's budget starts somewhere between boundary and start.
	boundary   time.Time
	start, end time.Time
	cancelled  bool
}

// mark records the end of a preceding fixture response as the boundary.
func (s *relTSpan) mark() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.boundary = time.Now()
}

// markIfUnset records the start of the call as the boundary when no preceding response set one.
func (s *relTSpan) markIfUnset(at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.boundary.IsZero() {
		s.boundary = at
	}
}

// markAfter wraps the route of url so that its response's end becomes the boundary of s.
func (w *relTWorld) markAfter(url string, s *relTSpan) {
	w.mu.Lock()
	inner := w.routes[url]
	w.mu.Unlock()
	w.route(url, func(rw http.ResponseWriter, r *http.Request) {
		inner(rw, r)
		s.mark()
	})
}

func (s *relTSpan) begin() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.start.IsZero() {
		s.start = time.Now()
	}
}

// stall blocks until the client cancels the request (recorded) or the test ends (not recorded).
func (s *relTSpan) stall(w *relTWorld, r *http.Request) {
	w.wait(r, time.Hour)
	if r.Context().Err() == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.end, s.cancelled = time.Now(), true
}

func (s *relTSpan) times() (boundary, start, end time.Time, cancelled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.boundary, s.start, s.end, s.cancelled
}

// relTClockRows tells the three request budgets apart on the bubble's fake clock. Each row measures, as the server
// saw it, the time from the arrival of the GET's first request to the cancellation of its last hop: fifteen seconds
// for the metadata and the checksum, a hundred and twenty for the archive, a budget that a redirect does not
// restart, and the parent's own deadline reported as the parent's error.
func relTClockRows(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		// route replaces one of the ordinary routes with a slow one and returns the span it measures, or nil.
		route func(w *relTWorld, archive []byte) *relTSpan
		// parent is the parent context's deadline; it ends an implementation that has no budget of its own.
		parent     time.Duration
		wantErr    string
		wantParent bool
		wantLog    string
		wantSpan   time.Duration
	}{
		// Catches an implementation that bounds only the wait for headers or only inactivity, or whose metadata
		// budget differs from fifteen seconds: the body keeps arriving, a byte a second.
		"error: a metadata body trickling a byte a second is cancelled at fifteen seconds": {
			route: func(w *relTWorld, _ []byte) *relTSpan {
				span := &relTSpan{}
				w.route(relTMetadataURL, func(rw http.ResponseWriter, r *http.Request) {
					span.begin()
					rw.Header().Set("Content-Length", "4096")
					rw.WriteHeader(http.StatusOK)
					_, _ = rw.Write([]byte("{"))
					rw.(http.Flusher).Flush()
					for w.wait(r, time.Second) {
						_, _ = rw.Write([]byte(" "))
						rw.(http.Flusher).Flush()
					}
					span.stall(w, r)
				})
				return span
			},
			parent: 200 * time.Second, wantErr: "release request timed out", wantLog: relTLogFetch, wantSpan: 15 * time.Second,
		},
		// Catches an implementation that starts a new budget at each redirect hop.
		"error: a redirect after ten seconds does not restart the metadata budget": {
			route: func(w *relTWorld, _ []byte) *relTSpan {
				span := &relTSpan{}
				w.route(relTMetadataURL, func(rw http.ResponseWriter, r *http.Request) {
					span.begin()
					if w.wait(r, 10*time.Second) {
						relTRedirect(http.StatusFound, "https://api.github.com/meta-later")(rw, r)
					}
				})
				w.route("https://api.github.com/meta-later", func(_ http.ResponseWriter, r *http.Request) { span.stall(w, r) })
				return span
			},
			parent: 200 * time.Second, wantErr: "release request timed out", wantLog: relTLogFetch, wantSpan: 15 * time.Second,
		},
		// Catches an implementation whose checksum budget differs from fifteen seconds.
		"error: a stalled checksum response is cancelled at fifteen seconds": {
			route: func(w *relTWorld, _ []byte) *relTSpan {
				span := &relTSpan{}
				w.markAfter(relTMetadataURL, span)
				w.route(relTChecksumURL, func(_ http.ResponseWriter, r *http.Request) {
					span.begin()
					span.stall(w, r)
				})
				return span
			},
			parent: 200 * time.Second, wantErr: "release request timed out", wantLog: relTLogFetch, wantSpan: 15 * time.Second,
		},
		// Catches an implementation whose archive budget is shorter than a hundred and twenty seconds.
		"success: an archive body pausing 119 seconds still completes": {
			route: func(w *relTWorld, archive []byte) *relTSpan {
				w.route(relTArchiveURL, func(rw http.ResponseWriter, r *http.Request) {
					rw.Header().Set("Content-Length", strconv.Itoa(len(archive)))
					rw.WriteHeader(http.StatusOK)
					_, _ = rw.Write(archive[:len(archive)/2])
					rw.(http.Flusher).Flush()
					if w.wait(r, 119*time.Second) {
						_, _ = rw.Write(archive[len(archive)/2:])
					}
				})
				return nil
			},
			parent: 200 * time.Second, wantLog: relTLogSuccess,
		},
		// Catches an implementation without an archive budget, or with one other than a hundred and twenty seconds:
		// the parent's later deadline would end it with another error.
		"error: an archive body stalled for good is cancelled at 120 seconds": {
			route: func(w *relTWorld, archive []byte) *relTSpan {
				span := &relTSpan{}
				w.markAfter(relTChecksumURL, span)
				w.route(relTArchiveURL, func(rw http.ResponseWriter, r *http.Request) {
					span.begin()
					rw.Header().Set("Content-Length", strconv.Itoa(len(archive)))
					rw.WriteHeader(http.StatusOK)
					_, _ = rw.Write(archive[:len(archive)/2])
					rw.(http.Flusher).Flush()
					span.stall(w, r)
				})
				return span
			},
			parent: 200 * time.Second, wantErr: "release request timed out", wantLog: relTLogFetch + relTLogDownload, wantSpan: 120 * time.Second,
		},
		// Catches an implementation that reports the parent's deadline as its own request timeout, or wraps it.
		"error: a parent deadline before the request budget is the parent's error": {
			route: func(w *relTWorld, _ []byte) *relTSpan {
				span := &relTSpan{}
				w.route(relTMetadataURL, func(_ http.ResponseWriter, r *http.Request) {
					span.begin()
					span.stall(w, r)
				})
				return span
			},
			parent: 5 * time.Second, wantParent: true, wantLog: relTLogFetch,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				log := &relTLog{}
				w, client := relTClockWorld(t, relTEnviron(t), log)
				archive := relTArchive(t)
				w.serveRelease(t, archive)
				span := tt.route(w, archive)
				stage := relTStage(t)
				want := relTBystanders(t, stage)
				ctx, cancel := context.WithTimeout(t.Context(), tt.parent)
				defer cancel()
				if span != nil {
					span.markIfUnset(time.Now())
				}
				path, err := relTRun(t, relTCall{ctx: ctx, client: client, stage: stage, watchdog: 10 * time.Minute})
				if tt.wantParent {
					if parentErr := ctx.Err(); parentErr == nil || err != parentErr { //nolint:errorlint // Identity with the parent's error is the point.
						t.Errorf("error = %#v, want the parent's own %#v", err, parentErr)
					}
					if path != "" {
						t.Errorf("returned path = %q, want empty", path)
					}
				} else {
					relTCheckResult(t, stage, path, err, tt.wantErr)
				}
				if span != nil {
					synctest.Wait()
					boundary, start, end, cancelled := span.times()
					switch {
					case !cancelled:
						t.Errorf("the request was never cancelled")
					case tt.wantParent:
						// The parent's cancellation is compared with the context's own deadline.
						if deadline, ok := ctx.Deadline(); !ok || !end.Equal(deadline) {
							t.Errorf("the request was cancelled at %v on the fake clock, want the parent's deadline %v", end, deadline)
						}
					default:
						// The budget began no earlier than the preceding fixture boundary and no later than the GET's
						// first arrival; a budget off by any amount puts its start outside that bracket.
						if began := end.Add(-tt.wantSpan); began.Before(boundary) || began.After(start) {
							t.Errorf("a %v budget ending at %v began at %v, outside [%v, %v] on the fake clock", tt.wantSpan, end, began, boundary, start)
						}
					}
				}
				w.checkGets(t)
				relTCheckLog(t, log.String(), tt.wantLog, relTUnreached(tt.wantLog)...)
				if tt.wantErr == "" && !tt.wantParent {
					want = relTWith(want, map[string]relTNode{relTProxyName: relTStaged})
				}
				relTCheckStage(t, stage, want)
			})
		})
	}
}
