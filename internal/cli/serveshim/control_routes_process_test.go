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
	"context"
	"crypto/rand"
	"encoding/hex"
	json "encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/controlauth"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// ctlTAnswer is what the client sees of one answer on the public port.
type ctlTAnswer struct {
	Status    int
	EmptyBody bool
	ChildPID  string
	// Trailing is the number of bytes the server sent after the answer before it closed the connection.
	Trailing int
}

// ctlTReply is the head of one answer, whose body has been read and closed.
type ctlTReply struct {
	StatusCode int
	Header     http.Header
}

// ctlTExchange writes raw on a fresh connection to public and reads one answer to a request of method.
func ctlTExchange(t *testing.T, public, method, raw string) (ctlTReply, []byte) {
	t.Helper()
	resp, body, err := ctlTExchangeErr(t.Context(), public, method, raw)
	if err != nil {
		t.Fatal(err)
	}
	return resp, body
}

// ctlTExchangeErr is ctlTExchange for use outside the test goroutine: it returns its failure instead.
func ctlTExchangeErr(ctx context.Context, public, method, raw string) (ctlTReply, []byte, error) {
	resp, body, _, err := ctlTRoundTrip(ctx, public, method, raw, false)
	return resp, body, err
}

// ctlTRequestLine names the request raw in a diagnostic by its method and target alone; the request's fields may carry
// the control token.
func ctlTRequestLine(raw string) string {
	line, _, _ := strings.Cut(raw, "\r\n")
	method, rest, _ := strings.Cut(line, " ")
	target, _, _ := strings.Cut(rest, " ")
	return method + " " + target
}

// ctlTRoundTrip writes raw on a fresh connection to public and reads one answer to a request of method. With toEnd set
// it then reads until the server closes the connection and returns what came after the answer.
func ctlTRoundTrip(ctx context.Context, public, method, raw string, toEnd bool) (ctlTReply, []byte, []byte, error) {
	name := ctlTRequestLine(raw)
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp4", public)
	if err != nil {
		return ctlTReply{}, nil, nil, fmt.Errorf("dial for %s: %w", name, err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(stopTBound)); err != nil {
		return ctlTReply{}, nil, nil, err
	}
	if _, err := io.WriteString(conn, raw); err != nil {
		return ctlTReply{}, nil, nil, fmt.Errorf("write the request %s: %w", name, err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: method})
	if err != nil {
		return ctlTReply{}, nil, nil, fmt.Errorf("read the answer's head to %s: %w", name, err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return ctlTReply{}, nil, nil, fmt.Errorf("read the answer's body to %s: %w", name, err)
	}
	reply := ctlTReply{StatusCode: resp.StatusCode, Header: resp.Header}
	if !toEnd {
		return reply, body, nil, nil
	}
	rest, err := io.ReadAll(br)
	if err != nil {
		return ctlTReply{}, nil, nil, fmt.Errorf("read to the end of the connection after the answer to %s: %w", name, err)
	}
	return reply, body, rest, nil
}

// ctlTUntilClosed writes raw on a fresh connection to public and returns every byte the server sends before it closes
// the connection, which it must do within the watchdog.
func ctlTUntilClosed(t *testing.T, public, raw string) string {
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
	data, err := io.ReadAll(conn)
	if err != nil {
		t.Errorf("read until the server closed the connection after %s: %v; received %q", ctlTRequestLine(raw), err, data)
	}
	return string(data)
}

// ctlTPort returns the port of public.
func ctlTPort(t *testing.T, public string) int {
	t.Helper()
	_, text, err := net.SplitHostPort(public)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(text)
	if err != nil {
		t.Fatal(err)
	}
	return port
}

// ctlTStop sends the authenticated stop a client of this state root sends, and returns the answer's status and body.
func ctlTStop(t *testing.T, public, token string) (int, string) {
	t.Helper()
	resp, body := ctlTExchange(t, public, http.MethodPost, ctlTStopRequest(public, token))
	return resp.StatusCode, string(body)
}

// ctlTStopRequest is the authenticated stop of this state root's token, sent to public.
func ctlTStopRequest(public, token string) string {
	return "POST /internal/stop HTTP/1.1\r\nHost: " + public + "\r\nX-Model-Gateway-Control-Token: " + token +
		"\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
}

// ctlTNonce returns a fresh identity challenge.
func ctlTNonce(t *testing.T) string {
	t.Helper()
	var b [controlauth.IdentityNonceBytes]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}

// ctlTIdentity asks the supervisor on public for its identity proof over nonce.
func ctlTIdentity(t *testing.T, public, nonce string) (ctlTReply, []byte) {
	t.Helper()
	raw := "GET /internal/identity HTTP/1.1\r\nHost: " + public + "\r\n" + controlauth.IdentityNonceHeader + ": " + nonce + "\r\nConnection: close\r\n\r\n"
	return ctlTExchange(t, public, http.MethodGet, raw)
}

// TestControlRoutesServedBySupervisor checks the two control routes on the production listener of a running
// supervisor: the identity answer is the supervisor's own proof over its startup generation, which an independent
// verification against the generation of its pid record accepts; no method sends a canonical control target to the
// eligible worker, while every other spelling of them is ordinary traffic that reaches it; the intact self-stop client
// stops the supervisor in order with the cause "control-stop", while a stop that lacks only the token is refused and
// changes nothing; and what the server's parser refuses is refused before any route is chosen.
func TestControlRoutesServedBySupervisor(t *testing.T) {
	identity := func(env map[string]string) func(t *testing.T) {
		return func(t *testing.T) {
			s := stopTStartOwned(t, env, serveshim.Hooks{})
			if !stopTReady(t, s) {
				return
			}
			record, err := procinfo.ReadRecord(s.state, "guardian")
			if err != nil {
				t.Fatalf("read the supervisor's pid record: %v", err)
			}
			nonce := ctlTNonce(t)
			resp, body := ctlTIdentity(t, s.public, nonce)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("identity status %d with body %q; want 200", resp.StatusCode, body)
			}
			if diff := gocmp.Diff([]string{"application/json"}, resp.Header.Values("Content-Type")); diff != "" {
				t.Errorf("Content-Type (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff([]string{"no-store"}, resp.Header.Values("Cache-Control")); diff != "" {
				t.Errorf("Cache-Control (-want +got):\n%s", diff)
			}
			var members map[string]any
			if err := json.Unmarshal(body, &members); err != nil {
				t.Fatalf("identity body %q is not one JSON object: %v", body, err)
			}
			generation, _ := members["generation"].(string)
			proof, _ := members["proof"].(string)
			if len(members) != 2 || generation == "" || proof == "" {
				t.Fatalf("identity body %q; want exactly the members generation and proof", body)
			}
			if diff := gocmp.Diff(record.Generation, generation); diff != "" {
				t.Errorf("generation of the identity answer against the pid record's (-want +got):\n%s", diff)
			}
			if !controlauth.VerifySupervisorIdentity(s.token, nonce, record.Generation, proof) {
				t.Errorf("the proof %q does not verify for the state root's token, the nonce and the pid record's generation", proof)
			}
		}
	}
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: the identity answer is verified against the guardian record of a supplied generation": {identity(map[string]string{"MODEL_GATEWAY_STARTUP_GENERATION": "supplied-generation"})},
		"success: the identity answer is verified against the guardian record of a minted generation":   {identity(nil)},
		"error: canonical control targets never reach an eligible worker for any method": {func(t *testing.T) {
			s := stopTStartOwned(t, nil, serveshim.Hooks{})
			child := stopTServing(t, s)
			if diff := gocmp.Diff("requests 0 1 0 0", child.command(t, "requests", "requests ")); diff != "" {
				t.Fatalf("requests the worker received before the control targets (-want +got):\n%s", diff)
			}
			port := strconv.Itoa(ctlTPort(t, s.public))
			want := make(map[string]ctlTAnswer)
			got := make(map[string]ctlTAnswer)
			for _, host := range []string{"127.0.0.1:" + port, "localhost:" + port} {
				for _, method := range []string{"GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "FOO"} {
					for _, target := range []string{"/internal/identity", "/internal/identity?x=1", "/internal/stop", "/internal/stop?x=1"} {
						key := method + " " + target + " Host " + host
						status := http.StatusForbidden
						if method == "GET" && strings.HasPrefix(target, "/internal/identity") && strings.HasPrefix(host, "127.0.0.1:") {
							// The one request that passes the route's admission and lacks only its challenge.
							status = http.StatusBadRequest
						}
						want[key] = ctlTAnswer{Status: status, EmptyBody: true}
						// Read through the end of the connection: a HEAD answer's framing says nothing of stray bytes after it.
						resp, body, rest, err := ctlTRoundTrip(t.Context(), s.public, method, method+" "+target+" HTTP/1.1\r\nHost: "+host+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", true)
						if err != nil {
							t.Fatal(err)
						}
						got[key] = ctlTAnswer{Status: resp.StatusCode, EmptyBody: len(body) == 0, ChildPID: resp.Header.Get("X-Child-Pid"), Trailing: len(rest)}
					}
				}
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("answers to the canonical control targets without a token (-want +got):\n%s", diff)
			}
			// The stop a client of this state root sends, with only its token left out: refused for that alone.
			raw := strings.Replace(ctlTStopRequest(s.public, s.token), "X-Model-Gateway-Control-Token: "+s.token+"\r\n", "", 1)
			if strings.Contains(raw, s.token) {
				t.Fatal("test infrastructure: the token was not taken out of the stop request")
			}
			// Only the answer is read: the refusal reads no byte of the entity, so how the connection then ends is not
			// part of this rule.
			resp, body, err := ctlTExchangeErr(t.Context(), s.public, http.MethodPost, raw)
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(ctlTAnswer{Status: http.StatusForbidden, EmptyBody: true}, ctlTAnswer{Status: resp.StatusCode, EmptyBody: len(body) == 0, ChildPID: resp.Header.Get("X-Child-Pid")}); diff != "" {
				t.Errorf("answer to the stop without its token (-want +got):\n%s", diff)
			}
			// The supervisor still serves and answers for itself.
			nonce := ctlTNonce(t)
			if resp, body := ctlTIdentity(t, s.public, nonce); resp.StatusCode != http.StatusOK {
				t.Errorf("identity request after the refused stop: status %d, body %q; want 200", resp.StatusCode, body)
			}
			if diff := gocmp.Diff("requests 0 1 0 0", child.command(t, "requests", "requests ")); diff != "" {
				t.Errorf("requests the worker received after the control targets (-want +got):\n%s", diff)
			}
		}},
		"success: other spellings of the control targets reach the worker": {func(t *testing.T) {
			s := stopTStartOwned(t, nil, serveshim.Hooks{})
			child := stopTServing(t, s)
			want := make(map[string]ctlTAnswer)
			got := make(map[string]ctlTAnswer)
			targets := []string{"/internal/identity/", "/%69nternal/identity", "//internal/stop", "/internal/stop/", "/internal/%73top", "http://" + s.public + "/internal/stop"}
			for _, method := range []string{"GET", "POST"} {
				for _, target := range targets {
					key := method + " " + target
					want[key] = ctlTAnswer{Status: http.StatusOK, EmptyBody: true, ChildPID: strconv.Itoa(child.pid)}
					resp, body := ctlTExchange(t, s.public, method, method+" "+target+" HTTP/1.1\r\nHost: "+s.public+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
					got[key] = ctlTAnswer{Status: resp.StatusCode, EmptyBody: len(body) == 0, ChildPID: resp.Header.Get("X-Child-Pid")}
				}
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("answers to other spellings of the control targets (-want +got):\n%s", diff)
			}
			// One request before, then each of the twelve.
			if diff := gocmp.Diff("requests 0 13 0 0", child.command(t, "requests", "requests ")); diff != "" {
				t.Errorf("requests the worker received (-want +got):\n%s", diff)
			}
		}},
		"success: the intact self-stop client stops a fresh supervisor": {func(t *testing.T) {
			// A control stop that wins: the supervisor runs in a hooked helper process, so that one which waits for an
			// acknowledgment that never comes is ended by the helper's launcher.
			h := stopTStartHelper(t, stopTHelperOptions{child: stopTCounting, hooks: map[string]string{"ReportExpiring": stopTHoldEvery}})
			if !h.awaitReady(t) {
				return
			}
			child := stopTNextCounting(t, h.children.counting, h.finished)
			if child == nil || !stopTAwaitStarted(t, h.state, child.pid, h.finished) {
				return
			}
			child.command(t, "serve", "serving")
			child.command(t, "report", "reported")
			probe := &ownedShim{public: h.public, token: h.token}
			if diff := gocmp.Diff(ownedProbeResult{Status: http.StatusOK, ChildPID: child.pid}, probe.probe(t, rand.Text())); diff != "" {
				t.Fatalf("request to the reporting child (-want +got):\n%s", diff)
			}
			h.release(t, "ReportExpiring")
			if _, err := ownership.StopSelf(t.Context(), uint16(ctlTPort(t, h.public)), h.token); err != nil {
				t.Fatalf("the self-stop client: %v", err)
			}
			stopTFarewellAfter(t, child, "parent gone 0 1 0 0")
			result, ok := h.finish(t)
			if !ok {
				return
			}
			if result != "nil" {
				t.Errorf("Run returned %s; want nil after the self-stop; stderr: %s", result, h.stderr())
			}
			ownedCheckLifecycle(t, h.state, h.pid(t), child.pid, "control-stop")
			if n := stopTCount(t, h.state, "worker-started", 0); n != 1 {
				t.Errorf("the journal holds %d worker start records; want exactly one", n)
			}
		}},
		"error: the parser answers before the dispatcher": {func(t *testing.T) {
			s := stopTStartOwned(t, nil, serveshim.Hooks{})
			child := stopTServing(t, s)
			const refused = "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
			if diff := gocmp.Diff(refused, ctlTUntilClosed(t, s.public, "POST /internal/stop HTTP/1.1\r\nContent-Length: 0\r\n\r\n")); diff != "" {
				t.Errorf("an HTTP/1.1 stop without Host (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(refused, ctlTUntilClosed(t, s.public, "POST /internal/stop HTTP/1.1\r\nHost: "+s.public+"\r\nHost: "+s.public+"\r\nContent-Length: 0\r\n\r\n")); diff != "" {
				t.Errorf("a stop with two Host fields (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("", ctlTUntilClosed(t, s.public, "CONNECT /internal/stop HTTP/1.1\r\nHost: "+s.public+"\r\n\r\n")); diff != "" {
				t.Errorf("a CONNECT request for the stop (-want +got):\n%s", diff)
			}
			resp, body := ctlTExchange(t, s.public, http.MethodPost, "POST /internal/stop HTTP/1.0\r\nContent-Length: 0\r\n\r\n")
			if diff := gocmp.Diff(ctlTAnswer{Status: http.StatusForbidden, EmptyBody: true}, ctlTAnswer{Status: resp.StatusCode, EmptyBody: len(body) == 0, ChildPID: resp.Header.Get("X-Child-Pid")}); diff != "" {
				t.Errorf("an HTTP/1.0 stop without Host (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff("requests 0 1 0 0", child.command(t, "requests", "requests ")); diff != "" {
				t.Errorf("requests the worker received (-want +got):\n%s", diff)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.run(t)
		})
	}
}
