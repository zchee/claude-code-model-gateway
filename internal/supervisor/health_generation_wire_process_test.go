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

package supervisor_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor"
)

// The supervisor identity of the health rows on the public wire: version 1.2.3 and pid 29, with the startup ID empty,
// start-A, or one that JSON must escape.
const (
	healthGenVersion = "1.2.3"
	healthGenPID     = 29
	healthGenID      = "start-A"
	// healthGenEscapedID is a, a double quote, a backslash and U+96EA: six bytes of UTF-8 that JSON writes as eight.
	healthGenEscapedID = "a\"\\雪"
	// healthGenConflicting carries a worker-authored member of the reserved name in the first position; 51 bytes.
	healthGenConflicting = `{"supervisorGeneration":"wrong","workerField":"ok"}`
	// healthGenWithout and healthGenWith are the public answers for a worker document whose own members are
	// workerField alone, without and with the startup ID start-A.
	healthGenWithout = `{"workerField":"ok","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true}`
	healthGenWith    = `{"workerField":"ok","supervisorVersion":"1.2.3","supervisorPid":29,"proxyRecovery":true,"supervisorGeneration":"start-A"}`
)

// healthGenToken is the control token of every public handler these rows serve.
var healthGenToken = strings.Repeat("3c", 32)

// errHealthGenRetry is the stop the rows' Wait returns: a row expects one delivery attempt, so a pause before a second
// one is counted and ends the relay's attempts at once instead of waiting.
var errHealthGenRetry = errors.New("an unexpected second delivery attempt")

// healthGenPublic is the production handler of NewPublic, served on a loopback listener in front of one scripted
// worker.
type healthGenPublic struct {
	authority string
	worker    *scriptedWorker
	source    *srv2TSource
	waits     atomic.Int32
}

// healthGenServe starts a scripted worker that answers every request with response, and serves the handler of
// NewPublic, given the startup ID id, on a loopback listener in front of it. The worker, the listener, Serve and their
// goroutines end in the row's cleanup.
func healthGenServe(t *testing.T, id, response string) *healthGenPublic {
	t.Helper()
	p := &healthGenPublic{worker: startScriptedWorker(t, response)}
	workerAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(p.worker.port))
	p.source = srv2TNewSource(workerAddr, func(ctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp4", workerAddr)
	})
	env := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
	var cfg net.ListenConfig
	ln, err := env.Listen(t.Context(), "tcp4", "127.0.0.1:0", cfg.Listen)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	h, err := supervisor.NewPublic(supervisor.PublicOptions{
		PublicPort:        ln.Addr().(*net.TCPAddr).Port,
		Workers:           p.source,
		Token:             healthGenToken,
		Version:           healthGenVersion,
		SupervisorPID:     healthGenPID,
		StartupGeneration: id,
		Wait: func(context.Context, time.Duration) error {
			p.waits.Add(1)
			return errHealthGenRetry
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv2TServe(t, srv2TNewListener(ln, false), h)
	p.authority = ln.Addr().String()
	return p
}

// checkOneAttempt fails unless the request reached the worker in exactly one attempt: one lease, one connection the
// worker accepted, and no pause before another attempt.
func (p *healthGenPublic) checkOneAttempt(t *testing.T) {
	t.Helper()
	got := []int{int(p.source.acquires.Load()), p.worker.accepted(), int(p.waits.Load())}
	if diff := gocmp.Diff([]int{1, 1, 0}, got); diff != "" {
		t.Errorf("leases, worker connections, pauses before a retry (-want +got):\n%s", diff)
	}
}

// healthGenWorkerAnswer is a worker's 200 answer carrying document with its declared length.
func healthGenWorkerAnswer(document string) string {
	return "HTTP/1.1 200 OK\r\nX-Worker-Response: yes\r\nContent-Type: application/json\r\nContent-Length: " +
		strconv.Itoa(len(document)) + "\r\nConnection: close\r\n\r\n" + document
}

// TestHealthGenerationOnTheWire checks, as the public listener writes it, the health document of a GET whose worker
// answer has a body, built through NewPublic. Given no startup ID, the supervisor writes no supervisorGeneration and
// removes one the worker sent; given one, it writes that ID as the last member, once, as a JSON string. Content-Length
// is the single length of the written document, without Transfer-Encoding, and the worker's status and fields stay.
func TestHealthGenerationOnTheWire(t *testing.T) {
	if len(healthGenConflicting) != 51 || len(healthGenEscapedID) != 6 {
		t.Fatalf("fixture error: the conflicting document is %d bytes and the escaped startup ID %d; want 51 and 6", len(healthGenConflicting), len(healthGenEscapedID))
	}
	tests := map[string]struct {
		id       string
		document string
		want     rawAnswer
	}{
		// Catches an empty supervisorGeneration written without an ID, and a stale length.
		"success: without a startup ID the document keeps its landed bytes and length": {
			id: "", document: `{"workerField":"ok"}`,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"88"}, Rest: healthGenWithout},
		},
		// Catches NewPublic leaving the startup ID out of the relay it builds, and the length of the worker's shorter
		// document.
		"success: the startup ID given to NewPublic is the last member on the wire": {
			id: healthGenID, document: `{"workerField":"ok"}`,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"121"}, Rest: healthGenWith},
		},
		// Catches the worker's member kept when the supervisor has no ID.
		"success: without a startup ID the worker's member is removed on the wire": {
			id: "", document: healthGenConflicting,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"88"}, Rest: healthGenWithout},
		},
		// Catches the worker's value trusted, the ID written in the worker's first position, or written twice.
		"success: the startup ID replaces the worker's member once and last on the wire": {
			id: healthGenID, document: healthGenConflicting,
			want: rawAnswer{Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"121"}, Rest: healthGenWith},
		},
		// Catches a constant start-A written for any nonempty ID, raw ID bytes, and a length that counts the ID's
		// UTF-8 bytes rather than the written document.
		"success: an escaped startup ID is written as a JSON string with the written length": {
			id: healthGenEscapedID, document: `{"supervisorPid":0,"workerField":"ok"}`,
			want: rawAnswer{
				Status: http.StatusOK, WorkerResponse: "yes", ContentType: "application/json", ContentLength: []string{"122"},
				Rest: `{"supervisorPid":29,"workerField":"ok","supervisorVersion":"1.2.3","proxyRecovery":true,"supervisorGeneration":"a\"\\雪"}`,
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			srv2TRow(t, func(t *testing.T) {
				p := healthGenServe(t, tc.id, healthGenWorkerAnswer(tc.document))
				if diff := gocmp.Diff(tc.want, exchangeOnce(t, p.authority, http.MethodGet, "/healthz")); diff != "" {
					t.Errorf("answer on the wire for worker document %s with startup ID %q (-want +got):\n%s", tc.document, tc.id, diff)
				}
				p.checkOneAttempt(t)
			})
		})
	}
}
