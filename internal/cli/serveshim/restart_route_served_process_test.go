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

package serveshim_test

import (
	"bufio"
	json "encoding/json/v2"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
)

// The two answers of the restart route that carry a body, as the source writes them (lib/commands.js:2848-2854).
const (
	xrsTAcceptedBody = `{"ok":true,"restarting":true}`
	xrsTRefusedBody  = `{"ok":false,"reason":"restart requires this CLI or a non-older sibling in the same plugin cache"}`
)

// The versions the worker scripts of these tests report. The configured launcher of the guarded launch reports the
// fixture's version, fixtureVersion (1.2.3): xrsTNewer is newer than it and xrsTOlder older.
const (
	xrsTNewer = "1.3.0"
	xrsTOlder = "1.2.2"
)

// xrsTMaxBody is the largest restart entity the route accepts, inclusive.
const xrsTMaxBody = 4096

// xrsTStart runs a supervisor in this process through the guarded launch of the stop tests, with the counting child as
// its configured worker, and returns it once its first worker serves, has reported and is journaled as started. It
// opens j, the supervisor's journal, before the supervisor starts; then each prepare function runs on the state
// directory. Should the row fail, the first worker's control connection is closed before the supervisor is joined, so
// that worker exits even when the supervisor no longer acts on it.
func xrsTStart(t *testing.T, j *xrsTJournal, hooks serveshim.Hooks, prepare ...func(state string)) (*ownedShim, *ownedChild) {
	t.Helper()
	prepare = append([]func(state string){func(state string) { j.open(t, state) }}, prepare...)
	s := stopTStartOwned(t, nil, hooks, prepare...)
	child := stopTServing(t, s)
	t.Cleanup(func() {
		if t.Failed() {
			_ = child.conn.Close()
		}
	})
	if !j.awaitStarted(t, child.pid, s.done) {
		t.FailNow()
	}
	return s, child
}

// xrsTJoin ends the context Run was started with and waits for Run to return, so that every write it made is complete.
func xrsTJoin(t *testing.T, s *ownedShim) bool {
	t.Helper()
	s.cancel()
	_, ok := stopTAwait(t, (<-chan struct{})(s.done), 2*stopTBound, "the return of Run after its context ended")
	return ok
}

// xrsTHome is the home of the supervisor whose state directory is state: the guarded launch makes the state directory
// directly in the home.
func xrsTHome(state string) string { return filepath.Dir(state) }

// xrsTLauncher is the configured worker executable the guarded launch writes in home and gives the supervisor.
func xrsTLauncher(home string) string { return filepath.Join(home, "worker-launcher") }

// xrsTStable is the stable binary of the supervisor whose home is home: the one install path a restart may adopt
// besides the executables the supervisor already launches.
func xrsTStable(home string) string {
	return filepath.Join(home, ".claude", "model-gateway", "bin", "model-gateway")
}

// xrsTShortDir creates a private directory with a short name directly under the process's temporary directory for the
// aliases a row names, so that a body naming two of them does not depend on the length of the supervisor's home. A
// temporary directory too long for the body to stay within the route's size bound fails the row through its
// encoded-length check. It is removed when the row ends.
func xrsTShortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(os.TempDir(), "xr-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	return dir
}

// xrsTWriteWorker creates at path an executable that answers the single argument version with the line version, as a
// worker executable's version command does, and that otherwise runs this test binary as the counting child. With
// control set, that child greets the test on the control socket control instead of the one the supervisor's
// environment names, so the socket a worker greets on tells which file it was started from. The file is created, never
// replaced, as a regular file of the test's own user that nobody else may write, and its directory is created as
// needed; rows call it before the supervisor starts.
func xrsTWriteWorker(t *testing.T, path, version, control string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsRune(exe, '\'') || strings.ContainsRune(control, '\'') {
		t.Fatalf("test infrastructure: %q or %q cannot be quoted for a worker script", exe, control)
	}
	script := "#!/bin/sh\n[ \"$1\" = version ] && { echo " + version + "; exit 0; }\n"
	if control != "" {
		script += "export " + ownedControlKey + "='" + control + "'\n"
	}
	script += "exec '" + exe + "' -test.run='^TestEndpointEligibility$'\n"
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o700)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(script); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// xrsTString returns s as a JSON string.
func xrsTString(t *testing.T, s string) string {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// xrsTFixture is what a row builds its request from: the supervisor's public address, its port and another port, its
// control token, its home and, for a row that makes aliases, its private short directory. A row's prepare function
// sees home only, and sets short when it makes one.
type xrsTFixture struct {
	public, port, otherPort, token, home, short string
}

// xrsTRequest is one restart request as a client writes it on the public listener.
type xrsTRequest struct {
	method string
	host   string
	// origin is sent as an Origin field when withOrigin is set.
	origin     string
	withOrigin bool
	// token is the control token field's value; withoutToken leaves the field out.
	token        string
	withoutToken bool
	contentType  string
	body         string
	// chunked sends the body without a declared length: as one chunk, or, with split set, as a chunk of the first split
	// bytes and a chunk of the rest.
	chunked bool
	split   int
	// withhold leaves out the end of the entity: with a declared length every body byte, chunked the end of the chunk
	// and the last chunk. The client then waits for the answer with the entity still open.
	withhold bool
}

// xrsTAuthenticated is the restart request with body that a client of the state root whose token is token sends to the
// listener public. Each refused row differs from it in one field.
func xrsTAuthenticated(public, token, body string) xrsTRequest {
	return xrsTRequest{method: http.MethodPost, host: public, token: token, contentType: "application/json", body: body}
}

// raw returns the bytes of the request, which asks the server to close the connection after its answer.
func (r xrsTRequest) raw() string {
	var b strings.Builder
	b.WriteString(r.method + " /restart HTTP/1.1\r\nHost: " + r.host + "\r\n")
	if r.withOrigin {
		b.WriteString("Origin: " + r.origin + "\r\n")
	}
	if !r.withoutToken {
		b.WriteString("X-Model-Gateway-Control-Token: " + r.token + "\r\n")
	}
	b.WriteString("Content-Type: " + r.contentType + "\r\n")
	if r.chunked {
		b.WriteString("Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
		chunks := []string{r.body}
		if r.split > 0 {
			chunks = []string{r.body[:r.split], r.body[r.split:]}
		}
		for i, chunk := range chunks {
			if i > 0 {
				b.WriteString("\r\n")
			}
			b.WriteString(strconv.FormatInt(int64(len(chunk)), 16) + "\r\n" + chunk)
		}
		if !r.withhold {
			b.WriteString("\r\n0\r\n\r\n")
		}
		return b.String()
	}
	b.WriteString("Content-Length: " + strconv.Itoa(len(r.body)) + "\r\nConnection: close\r\n\r\n")
	if !r.withhold {
		b.WriteString(r.body)
	}
	return b.String()
}

// xrsTExchange writes raw on a fresh connection to public and reads one answer to a request of method, with at most
// limit bytes of its body: a longer body is returned with limit+1 bytes. The client never closes its sending side, so
// an answer to a request whose entity is withheld arrives while the entity is still open. The connection's deadline is
// hang protection only.
func xrsTExchange(t *testing.T, public, method, raw string, limit int) (int, http.Header, []byte) {
	t.Helper()
	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), "tcp4", public)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(stopTBound)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, raw); err != nil {
		t.Fatalf("write the request %s: %v", ctlTRequestLine(raw), err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: method})
	if err != nil {
		t.Fatalf("read the answer's head to %s: %v", ctlTRequestLine(raw), err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(limit)+1))
	// The connection is closed first, so that closing the body never reads what the server sends beyond the bound.
	_ = conn.Close()
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read the answer's body to %s: %v", ctlTRequestLine(raw), err)
	}
	return resp.StatusCode, resp.Header, body
}

// xrsTRestart sends the authenticated restart with body to s and requires that it is accepted.
func xrsTRestart(t *testing.T, s *ownedShim, body string) {
	t.Helper()
	r := xrsTAuthenticated(s.public, s.token, body)
	status, _, answer := xrsTExchange(t, s.public, r.method, r.raw(), len(xrsTAcceptedBody))
	if status != http.StatusAccepted {
		t.Fatalf("restart with the body %s: status %d, body %q; want 202", body, status, answer)
	}
}

// xrsTCounts returns the counting child's request counts: before its report, after it, after its drain notice was
// answered, and its drain requests.
func xrsTCounts(t *testing.T, child *ownedChild) []string {
	t.Helper()
	counts := strings.Fields(strings.TrimPrefix(child.command(t, "requests", "requests "), "requests "))
	if len(counts) != 4 {
		t.Fatalf("test infrastructure: the child's counts %q are not four numbers", counts)
	}
	return counts
}

// xrsTAnswer is what the client reads of the route's answer. ContentType is compared only for an answer with a body:
// the route's empty answers fix no content type.
type xrsTAnswer struct {
	Status      int
	ContentType []string
	Body        string
}

// TestRestartRouteServed checks the restart route of a running supervisor on its production listener, through raw
// requests. A request whose head is not the authenticated restart of this state root (the numeric loopback Host with
// the bound port, no Origin, the state root's token, exactly application/json, POST) is an empty 403. A declared
// length above 4096 bytes is an empty 413 before the entity arrives, and the 4097th byte of a body without a declared
// length is an empty 413 before the entity ends; 4096 bytes either way are accepted. A body that names no worker
// executable the supervisor may launch is a 400 with the source's JSON reason. An empty object, and a candidate the
// supervisor accepts, are a 202 with the source's JSON acknowledgment. A restart after a stop won is an empty 503. When
// the answer arrives, and again once Run has returned, no refusal has journaled a restart request and an accepted
// restart has journaled exactly one; the route never relays the request to the worker as ordinary traffic.
func TestRestartRouteServed(t *testing.T) {
	refused := xrsTAnswer{Status: http.StatusForbidden}
	tooLarge := xrsTAnswer{Status: http.StatusRequestEntityTooLarge}
	invalid := xrsTAnswer{Status: http.StatusBadRequest, ContentType: []string{"application/json"}, Body: xrsTRefusedBody}
	accepted := xrsTAnswer{Status: http.StatusAccepted, ContentType: []string{"application/json"}, Body: xrsTAcceptedBody}
	stopping := xrsTAnswer{Status: http.StatusServiceUnavailable}
	// authenticated is the admitted request with body; edit changes the one field a row is about.
	authenticated := func(body string, edit func(f xrsTFixture, r *xrsTRequest)) func(t *testing.T, f xrsTFixture) xrsTRequest {
		return func(_ *testing.T, f xrsTFixture) xrsTRequest {
			r := xrsTAuthenticated(f.public, f.token, body)
			if edit != nil {
				edit(f, &r)
			}
			return r
		}
	}
	// members is the admitted request whose body is the object of the given members, each a name and the candidate
	// path the fixture gives it, in order.
	members := func(names []string, paths ...func(f xrsTFixture) string) func(t *testing.T, f xrsTFixture) xrsTRequest {
		return func(t *testing.T, f xrsTFixture) xrsTRequest {
			parts := make([]string, len(names))
			for i, name := range names {
				parts[i] = `"` + name + `":` + xrsTString(t, paths[i](f))
			}
			return xrsTAuthenticated(f.public, f.token, "{"+strings.Join(parts, ",")+"}")
		}
	}
	// emptyObject is {} padded with white space to size bytes, a body every rule but the size bound accepts.
	emptyObject := func(size int) string { return "{" + strings.Repeat(" ", size-2) + "}" }
	launcher := func(f xrsTFixture) string { return xrsTLauncher(f.home) }
	stable := func(f xrsTFixture) string { return xrsTStable(f.home) }
	foreign := func(f xrsTFixture) string { return filepath.Join(f.home, "foreign-worker") }
	aliasA := func(f xrsTFixture) string { return filepath.Join(f.short, "a") }
	aliasB := func(f xrsTFixture) string { return filepath.Join(f.short, "b") }
	// aliases makes a private short directory and in it a and b, symbolic links to the recorded image, so that each
	// alone names it.
	aliases := func(t *testing.T, f *xrsTFixture) {
		f.short = xrsTShortDir(t)
		for _, alias := range []string{aliasA(*f), aliasB(*f)} {
			if err := os.Symlink(xrsTLauncher(f.home), alias); err != nil {
				t.Fatal(err)
			}
		}
	}

	tests := map[string]struct {
		// prepare writes the files the row's request names, before the supervisor starts.
		prepare func(t *testing.T, f *xrsTFixture)
		// stopFirst makes a stop win before the request is sent, and holds that stop before it disconnects anything,
		// while the listener still serves.
		stopFirst bool
		request   func(t *testing.T, f xrsTFixture) xrsTRequest
		want      xrsTAnswer
		// requested is how many restart request records the journal holds when the answer arrives and after Run
		// returned.
		requested int
	}{
		// Catches a route that judges the token and not the Host it was sent to.
		"error: a foreign Host is refused": {
			request: authenticated("{}", func(f xrsTFixture, r *xrsTRequest) { r.host = "example.com:" + f.port }),
			want:    refused,
		},
		// Catches a route that checks the Host's address and not its port.
		"error: the numeric loopback Host with another port is refused": {
			request: authenticated("{}", func(f xrsTFixture, r *xrsTRequest) { r.host = "127.0.0.1:" + f.otherPort }),
			want:    refused,
		},
		// Catches a route that admits the Host names of ordinary traffic, where localhost is one.
		"error: the name localhost in the Host is refused": {
			request: authenticated("{}", func(f xrsTFixture, r *xrsTRequest) { r.host = "localhost:" + f.port }),
			want:    refused,
		},
		// Catches a route that refuses only an Origin of another site.
		"error: an Origin naming the listener itself is refused": {
			request: authenticated("{}", func(f xrsTFixture, r *xrsTRequest) { r.origin, r.withOrigin = "http://"+f.public, true }),
			want:    refused,
		},
		// Catches a route that ignores the Origin field.
		"error: an Origin of another site is refused": {
			request: authenticated("{}", func(_ xrsTFixture, r *xrsTRequest) { r.origin, r.withOrigin = "http://example.com", true }),
			want:    refused,
		},
		// Catches a route that judges the Origin's value instead of its presence.
		"error: an empty Origin is refused": {
			request: authenticated("{}", func(_ xrsTFixture, r *xrsTRequest) { r.origin, r.withOrigin = "", true }),
			want:    refused,
		},
		// Catches a route without a token check.
		"error: a request without the control token is refused": {
			request: authenticated("{}", func(_ xrsTFixture, r *xrsTRequest) { r.withoutToken = true }),
			want:    refused,
		},
		// Catches a route that checks the token's form and not its value.
		"error: another state root's token is refused": {
			request: authenticated("{}", func(f xrsTFixture, r *xrsTRequest) {
				r.token = strings.Repeat("0", 64)
				if r.token == f.token {
					r.token = strings.Repeat("1", 64)
				}
			}),
			want: refused,
		},
		// Catches a route that parses the media type instead of requiring exactly application/json.
		"error: a content type with parameters is refused": {
			request: authenticated("{}", func(_ xrsTFixture, r *xrsTRequest) { r.contentType = "application/json; charset=utf-8" }),
			want:    refused,
		},
		// Catches a route that answers the restart whatever the method.
		"error: a method other than POST is refused": {
			request: authenticated("{}", func(_ xrsTFixture, r *xrsTRequest) { r.method = http.MethodPut }),
			want:    refused,
		},
		// Catches a route without a declared size bound, and one that waits for the entity before judging its size:
		// the head declares 4097 bytes and none of them is sent.
		"error: a declared length above 4096 bytes is refused before the entity arrives": {
			request: authenticated(emptyObject(xrsTMaxBody+1), func(_ xrsTFixture, r *xrsTRequest) { r.withhold = true }),
			want:    tooLarge,
		},
		// Catches a route that bounds only the declared length, and one that reads the whole entity before judging its
		// size: 4097 bytes of one chunk are sent, the end of the entity never is.
		"error: the 4097th byte of a body without a declared length is refused before the entity ends": {
			request: authenticated(emptyObject(xrsTMaxBody+1), func(_ xrsTFixture, r *xrsTRequest) { r.chunked, r.withhold = true, true }),
			want:    tooLarge,
		},
		// Catches a route that judges a body without a declared length only by whether its read failed: the entity of
		// 4097 bytes, sent as chunks of 4096 and 1, ends normally, and its bytes are an empty object it would accept.
		"error: a complete body of 4097 bytes without a declared length is refused": {
			request: authenticated(emptyObject(xrsTMaxBody+1), func(_ xrsTFixture, r *xrsTRequest) { r.chunked, r.split = true, xrsTMaxBody }),
			want:    tooLarge,
		},
		// Catches a declared bound one byte too small.
		"success: a declared body of exactly 4096 bytes is accepted": {
			request:   authenticated(emptyObject(xrsTMaxBody), nil),
			want:      accepted,
			requested: 1,
		},
		// Catches a bound on the bytes read one byte too small.
		"success: a body of exactly 4096 bytes without a declared length is accepted": {
			request:   authenticated(emptyObject(xrsTMaxBody), func(_ xrsTFixture, r *xrsTRequest) { r.chunked = true }),
			want:      accepted,
			requested: 1,
		},
		// Catches a route that adopts the stable binary without comparing its version with the current choice's.
		"error: a stable binary older than the current choice is refused": {
			prepare: func(t *testing.T, f *xrsTFixture) { xrsTWriteWorker(t, stable(*f), xrsTOlder, "") },
			request: members([]string{"script"}, stable),
			want:    invalid,
		},
		// Catches a route that adopts any executable of the right owner and mode that reports a newer version.
		"error: an executable that is neither a launched image nor the stable binary is refused": {
			prepare: func(t *testing.T, f *xrsTFixture) { xrsTWriteWorker(t, foreign(*f), xrsTNewer, "") },
			request: members([]string{"script"}, foreign),
			want:    invalid,
		},
		// Catches a route that resolves a relative candidate, here against the state directory, where it names the
		// recorded image.
		"error: a relative candidate is refused": {
			request: authenticated(`{"script":"../worker-launcher"}`, nil),
			want:    invalid,
		},
		// Catches a route that takes a null member for an absent one, which keeps the current choice.
		"error: a null candidate is refused": {
			request: authenticated(`{"script":null}`, nil),
			want:    invalid,
		},
		// Catches a route that reads only one of the two members: each of the two short aliases alone names the
		// recorded image.
		"error: script and binary members naming different paths are refused": {
			prepare: aliases,
			request: members([]string{"script", "binary"}, aliasA, aliasB),
			want:    invalid,
		},
		// Catches a route whose parser keeps one of two members with the same name: either one alone is accepted.
		"error: a duplicate script member is refused": {
			prepare: aliases,
			request: members([]string{"script", "script"}, aliasA, aliasA),
			want:    invalid,
		},
		// Catches a supervisor that does not serve the route, or that refuses a restart which keeps the current choice.
		"success: an empty object is accepted": {
			request:   authenticated("{}", nil),
			want:      accepted,
			requested: 1,
		},
		// Catches a route that refuses every explicit candidate.
		"success: the recorded image named as the candidate is accepted": {
			request:   members([]string{"script"}, launcher),
			want:      accepted,
			requested: 1,
		},
		// Catches a restart accepted after the supervisor's stop won.
		"error: a restart after a stop won is refused": {
			stopFirst: true,
			request:   authenticated("{}", nil),
			want:      stopping,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var f xrsTFixture
			var prepare []func(state string)
			if tc.prepare != nil {
				prepare = append(prepare, func(state string) {
					f.home = xrsTHome(state)
					tc.prepare(t, &f)
				})
			}
			// The stop is held only once the row armed it, so that a row that fails before never holds the stop its
			// cleanup makes.
			var armed atomic.Bool
			inhibited, release := make(chan struct{}), make(chan struct{})
			letGo := sync.OnceFunc(func() { close(release) })
			var hooks serveshim.Hooks
			if tc.stopFirst {
				signal := sync.OnceFunc(func() { close(inhibited) })
				hooks.StopInhibited = func() {
					if armed.Load() {
						signal()
						<-release
					}
				}
			}
			j := new(xrsTJournal)
			s, child := xrsTStart(t, j, hooks, prepare...)
			// Registered after the supervisor's own cleanup, so that it runs first: the held stop is let go before that
			// cleanup waits for Run to return.
			t.Cleanup(letGo)
			port := ctlTPort(t, s.public)
			other := port + 1
			if other > 65535 {
				other = port - 1
			}
			f.public, f.port, f.otherPort, f.token, f.home = s.public, strconv.Itoa(port), strconv.Itoa(other), s.token, xrsTHome(s.state)
			baseline := xrsTCounts(t, child)
			if tc.stopFirst {
				armed.Store(true)
				s.cancel()
				if _, ok := stopTAwait(t, (<-chan struct{})(inhibited), stopTBound, "the stop's inhibition"); !ok {
					return
				}
			}
			r := tc.request(t, f)
			if tc.want.Status != http.StatusRequestEntityTooLarge && len(r.body) > xrsTMaxBody {
				t.Fatalf("test infrastructure: the row's body has %d bytes, more than the bound it does not test", len(r.body))
			}
			status, header, body := xrsTExchange(t, s.public, r.method, r.raw(), len(tc.want.Body))
			got := xrsTAnswer{Status: status, Body: string(body)}
			if tc.want.Body != "" {
				got.ContentType = header.Values("Content-Type")
			}
			if diff := gocmp.Diff(tc.want, got); diff != "" {
				t.Errorf("answer to the restart request (-want +got):\n%s", diff)
			}
			if n := j.count(t, "restart-worker-requested"); n != tc.requested {
				t.Errorf("when the answer arrived the journal held %d restart request records; want %d", n, tc.requested)
			}
			// The worker received no request beyond the one before the restart; a drain is counted apart, and only an
			// accepted restart may send one.
			counts := xrsTCounts(t, child)
			if diff := gocmp.Diff(baseline[:3], counts[:3]); diff != "" {
				t.Errorf("ordinary requests the worker received (-before +after):\n%s", diff)
			}
			if tc.requested == 0 && counts[3] != baseline[3] {
				t.Errorf("the worker received %s drain requests after a refused restart; want %s", counts[3], baseline[3])
			}
			letGo()
			if t.Failed() {
				// A failed row lets its worker go before the join, so that it exits even when the supervisor no longer
				// acts on it.
				_ = child.conn.Close()
			}
			if !xrsTJoin(t, s) {
				return
			}
			if n := j.count(t, "restart-worker-requested"); n != tc.requested {
				t.Errorf("after Run returned the journal holds %d restart request records; want %d", n, tc.requested)
			}
		})
	}
}
