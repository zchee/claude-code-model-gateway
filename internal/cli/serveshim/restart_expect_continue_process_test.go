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
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
)

// xrcTHead is the head of a restart request with Expect: 100-continue and a declared two-byte entity, sent to public
// with token, or without the control token field when token is empty.
func xrcTHead(public, token string) string {
	head := "POST /restart HTTP/1.1\r\nHost: " + public + "\r\n"
	if token != "" {
		head += "X-Model-Gateway-Control-Token: " + token + "\r\n"
	}
	return head + "Content-Type: application/json\r\nExpect: 100-continue\r\nContent-Length: 2\r\nConnection: close\r\n\r\n"
}

// xrcTAnswer is what the client read: every response head in order, interim ones included, whether it had written the
// entity, and the final answer's content type and body. ContentType is compared only for an answer with a body.
type xrcTAnswer struct {
	Statuses    []int
	BodySent    bool
	ContentType []string
	Body        string
}

// xrcTExchange writes head alone on a fresh connection to public and reads response heads. Only after it read a 100
// Continue does it write the entity "{}"; a second 100 fails the row. It returns once it read a final answer, with at
// most limit bytes of that answer's body. The connection's deadline is hang protection only: a server that waits for
// the entity without inviting it leaves the row failed by that deadline.
func xrcTExchange(t *testing.T, public, head string, limit int) xrcTAnswer {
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
	if _, err := io.WriteString(conn, head); err != nil {
		t.Fatalf("write the restart's head: %v", err)
	}
	var got xrcTAnswer
	br := bufio.NewReader(conn)
	for {
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
		if err != nil {
			t.Fatalf("read a response head after %v: %v", got.Statuses, err)
		}
		got.Statuses = append(got.Statuses, resp.StatusCode)
		if resp.StatusCode != http.StatusContinue {
			body, err := io.ReadAll(io.LimitReader(resp.Body, int64(limit)+1))
			_ = conn.Close()
			_ = resp.Body.Close()
			if err != nil {
				t.Fatalf("read the final answer's body after %v: %v", got.Statuses, err)
			}
			got.Body = string(body)
			if got.Body != "" {
				got.ContentType = resp.Header.Values("Content-Type")
			}
			return got
		}
		_ = resp.Body.Close()
		if got.BodySent {
			t.Fatalf("a second 100 Continue after %v", got.Statuses)
		}
		if _, err := io.WriteString(conn, "{}"); err != nil {
			t.Fatalf("write the restart's entity after the 100 Continue: %v", err)
		}
		got.BodySent = true
	}
}

// TestRestartAcceptedOnShimListener checks, on the public listener of a running supervisor whose restart route is
// served, when a restart request that sent Expect: 100-continue is invited to send its entity. The authenticated
// restart is invited by exactly one 100 Continue, which the client reads before it writes any byte of the entity, and
// then receives the 202 with the source's acknowledgment; its request record is journaled and its drain reaches the
// worker. A restart without the control token is refused with an empty 403 and no 100. That the 100 is written on the
// handler's first read of the entity, and not on an admitted head alone, is decided on a listener without a
// supervisor by internal/supervisor's TestExpectContinueBeforeRefusal.
func TestRestartAcceptedOnShimListener(t *testing.T) {
	tests := map[string]struct {
		withToken bool
		want      xrcTAnswer
		// requested is how many restart request records the journal holds once the answer arrived, and drains the
		// drain requests the worker received after it.
		requested int
		drains    string
	}{
		// Catches a restart route that answers before it reads the entity, that reads it without inviting it, or that
		// invites it only after the client has written it.
		"success: an authenticated restart is invited once before its entity and accepted": {
			withToken: true,
			want:      xrcTAnswer{Statuses: []int{http.StatusContinue, http.StatusAccepted}, BodySent: true, ContentType: []string{"application/json"}, Body: xrsTAcceptedBody},
			requested: 1,
			drains:    "1",
		},
		// Catches a restart route that invites the entity of a request it refuses from its head.
		"error: a restart without the control token is refused without 100": {
			want:   xrcTAnswer{Statuses: []int{http.StatusForbidden}},
			drains: "0",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			j := new(xrsTJournal)
			s, child := xrsTStart(t, j, serveshim.Hooks{})
			token := ""
			if tc.withToken {
				token = s.token
			}
			got := xrcTExchange(t, s.public, xrcTHead(s.public, token), len(xrsTAcceptedBody))
			if diff := gocmp.Diff(tc.want, got); diff != "" {
				t.Errorf("response heads in order, the entity written after a 100 Continue, and the final answer (-want +got):\n%s", diff)
			}
			if n := j.count(t, "restart-worker-requested"); n != tc.requested {
				t.Errorf("when the answer arrived the journal held %d restart request records; want %d", n, tc.requested)
			}
			if tc.drains != "0" {
				if !stopTPoll(t, stopTBound, "the accepted restart's drain reaching the worker", func() bool { return xrsTCounts(t, child)[3] != "0" }) {
					t.FailNow()
				}
			}
			if counts := xrsTCounts(t, child); counts[3] != tc.drains {
				t.Errorf("the worker received %s drain requests; want %s", counts[3], tc.drains)
			}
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
