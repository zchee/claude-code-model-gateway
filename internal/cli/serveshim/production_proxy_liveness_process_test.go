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
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveworker"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const (
	realRecoveryWorkerKey  = "SERVESHIM_REAL_RECOVERY_WORKER"
	recoveryWorkerProxyKey = "SERVESHIM_RECOVERY_WORKER_PROXY_PORT"
	recoveryWorkerTraffic  = "X-Fixture-Worker-Forward"
	recoveryIntro          = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_held\",\"type\":\"message\",\"model\":\"gpt-6.1-sol\",\"usage\":{\"input_tokens\":10}}}\n\n"
	recoveryEnd            = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	recoveryOutage         = "proxy /healthz unavailable; restart attempt 1"
	recoveryPending        = "proxy restart started; /healthz does not answer yet"
	recoveryHealthy        = "proxy recovered and /healthz answers"

	recoveryStreamReadyBound   = 20 * time.Second
	recoveryStreamRequestBound = 12 * time.Second
)

func runRealRecoveryWorker() error {
	port, err := strconv.Atoi(os.Getenv(recoveryWorkerProxyKey))
	if err != nil || !hprTValidPort(port) || strconv.Itoa(port) == os.Getenv("CODEX_GATEWAY_PROXY_PORT") {
		return fmt.Errorf("invalid recovery fixture worker forwarding port %d", port)
	}
	lookup := func(key string) (string, bool) {
		if key == "CODEX_GATEWAY_PROXY_PORT" {
			return strconv.Itoa(port), true
		}
		return os.LookupEnv(key)
	}
	return serveworker.Run(context.Background(), serveworker.Options{
		Lookup: lookup, Home: os.UserHomeDir, Cwd: os.Getwd, Version: fixtureVersion, Stdout: os.Stdout, Stderr: os.Stderr,
	})
}

// mountRecoveryFixture forwards only fixture routes to the row's isolated listener. The connection identity is
// captured before forwarding, where distinct source addresses refer to distinct supervisor-to-proxy TCP connections.
func mountRecoveryFixture(mux *http.ServeMux, base, pid, nonce string) bool {
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil || !hprTValidPort(port) {
		return false
	}
	p := &httputil.ReverseProxy{
		Transport: &http.Transport{DisableKeepAlives: true}, FlushInterval: -1,
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(u)
			r.Out.Header.Set("X-Fixture-Proxy-Connection", r.In.RemoteAddr)
			r.Out.Header.Set("X-Fixture-Proxy-Lifetime", nonce)
			r.Out.Header.Set("X-Fixture-Proxy-PID", pid)
		},
	}
	mux.Handle("GET /healthz", p)
	mux.Handle("GET /v1/models", p)
	mux.Handle("POST /v1/messages", p)
	return true
}

type recoveryRequest struct {
	target, peer, nonce, pid string
	agent                    string
	status                   int
	completed, worker        bool
}

type recoveryWire struct {
	mu                                       sync.Mutex
	requests                                 []recoveryRequest
	listingHeld, healthHeld, firstHealthHeld bool
	replacementOf                            string
	release                                  chan struct{}
	finish                                   func()
	streamEntered                            chan struct{}
	streamOnce                               sync.Once
	identityRow                              *hprTRestartRow
}

func (f *recoveryWire) serve(w http.ResponseWriter, r *http.Request) {
	want := recoveryRequest{
		target: r.Method + " " + r.URL.RequestURI(), peer: r.Header.Get("X-Fixture-Proxy-Connection"),
		nonce: r.Header.Get("X-Fixture-Proxy-Lifetime"), pid: r.Header.Get("X-Fixture-Proxy-PID"),
		agent: r.UserAgent(), worker: r.Header.Get(recoveryWorkerTraffic) == "1",
	}
	f.mu.Lock()
	listingHeld := f.listingHeld
	want.status = http.StatusOK
	if r.URL.Path == "/healthz" && (f.healthHeld || (f.firstHealthHeld && want.nonce != f.replacementOf)) {
		want.status = http.StatusServiceUnavailable
	}
	index := len(f.requests)
	f.requests = append(f.requests, want)
	f.mu.Unlock()
	finishResponse := func(err error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		entry := &f.requests[index]
		entry.completed = r.Context().Err() == nil && err == nil
	}
	flush := http.NewResponseController(w).Flush
	switch r.URL.Path {
	case "/healthz":
		if err := r.Context().Err(); err != nil {
			finishResponse(err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(want.status)
		_, err := io.WriteString(w, `{"ok":true}`)
		if err == nil {
			err = flush()
		}
		finishResponse(err)
	case "/v1/models":
		if listingHeld {
			select {
			case <-f.release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":[{"id":"gpt-6.1-sol","display_name":"gpt-6.1-sol (codex)"}]}`)
		finishResponse(flush())
	case "/v1/messages":
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, recoveryIntro)
		w.(http.Flusher).Flush()
		f.streamOnce.Do(func() { close(f.streamEntered) })
		select {
		case <-f.release:
			_, _ = io.WriteString(w, recoveryEnd)
		case <-r.Context().Done():
		}
	default:
		http.NotFound(w, r)
	}
}

func (f *recoveryWire) snapshot() []recoveryRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.requests)
}

func recoveryHealthRequests(raw []recoveryRequest, nonce string) []recoveryRequest {
	var health []recoveryRequest
	for _, r := range raw {
		if r.target == "GET /healthz" && r.nonce == nonce && r.completed {
			health = append(health, r)
		}
	}
	return health
}

func expectRecoveryHealth(t *testing.T, s *hprTSupervisor, f *recoveryWire, offset int, id hprTIdentity, statuses ...int) {
	t.Helper()
	var health []recoveryRequest
	hprTWaitUntil(t, s, 6*time.Second, fmt.Sprintf("complete GET /healthz exchanges %v for proxy %d", statuses, id.PID), func() bool {
		health = recoveryHealthRequests(f.snapshot()[offset:], id.Nonce)
		return len(health) >= len(statuses)
	})
	var got []int
	connections := make(map[string]bool)
	for _, req := range health[:len(statuses)] {
		got = append(got, req.status)
		if req.peer == "" || connections[req.peer] || req.pid != strconv.Itoa(id.PID) || req.worker || req.agent != "model-gateway" {
			t.Errorf("health check did not arrive as a fresh recovery connection to the expected lifetime: %+v (previous peers: %v)", req, connections)
		}
		connections[req.peer] = true
	}
	if diff := gocmp.Diff(statuses, got); diff != "" {
		t.Errorf("health response status sequence (-want +got):\n%s", diff)
	}
}

func startRecoveryWire(t *testing.T, proxyPort int, realWorker bool, prepare func(*recoveryWire)) (*hprTRestartRow, *hprTSupervisor, *recoveryWire, hprTIdentity) {
	t.Helper()
	ports := []int{proxyPort, gatewaytest.ReservePort(t, os.TempDir()), gatewaytest.ReservePort(t, os.TempDir())}
	for i, p := range ports {
		if !hprTValidPort(p) || slices.Contains(ports[:i], p) {
			t.Fatalf("unsafe fixture ports: %v", ports)
		}
	}
	f := &recoveryWire{release: make(chan struct{}), streamEntered: make(chan struct{})}
	f.finish = sync.OnceFunc(func() { close(f.release) })
	prepare(f)
	upstreamEnv := gatewaytest.NewEnv(t.TempDir(), nil, nil, nil)
	base := upstreamEnv.StartUpstream(t, http.HandlerFunc(f.serve))
	t.Cleanup(f.finish)
	r := hprTNewRestartRow()
	r.streamStandIn = realWorker
	returned := false
	defer func() {
		if !returned {
			r.teardown(t)
		}
	}()
	r.setupAt(t, proxyPort, base)
	f.identityRow = r
	extra := map[string]string{"CODEX_GATEWAY_PORT": strconv.Itoa(ports[1]), "CODEX_GATEWAY_WORKER_PORT": strconv.Itoa(ports[2])}
	if r.streamStandIn {
		// Recovery, readiness, and catalog refresh all use the same User-Agent. Route only the worker via a
		// separate local listener that marks its traffic, while still forwarding the original stream to the stand-in.
		target := &url.URL{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", proxyPort)}
		forwarder := &httputil.ReverseProxy{
			Transport: &http.Transport{DisableKeepAlives: true}, FlushInterval: -1,
			Rewrite: func(r *httputil.ProxyRequest) {
				r.SetURL(target)
				r.Out.Header.Set(recoveryWorkerTraffic, "1")
			},
		}
		workerBase, err := url.Parse(upstreamEnv.StartUpstream(t, forwarder))
		if err != nil {
			t.Fatal(err)
		}
		extra[realRecoveryWorkerKey] = "1"
		extra[recoveryWorkerProxyKey] = workerBase.Port()
	}
	s := r.start(t, extra)
	if s.port != ports[1] {
		t.Fatalf("supervisor bound :%d, wanted reserved port :%d", s.port, ports[1])
	}
	identity := r.awaitStandIn(t, s)
	if identity.Parent != s.pid {
		t.Fatalf("stand-in %d parent = %d, want supervisor %d", identity.PID, identity.Parent, s.pid)
	}
	returned = true
	return r, s, f, identity
}

func checkRecoveryUnchanged(t *testing.T, r *hprTRestartRow, f *recoveryWire, original hprTIdentity, record []byte, since int) {
	t.Helper()
	conn, ok := f.identityRow.identify(t.Context())
	if !ok {
		t.Fatal("original fixture no longer answers an independent identity request")
	}
	_ = conn.conn.Close()
	// The MAC covers a fresh challenge, not just the lifetime; compare the lifetime fields.
	original.MAC, conn.id.MAC = "", ""
	if diff := gocmp.Diff(original, conn.id); diff != "" {
		t.Errorf("proxy identity changed (-want +got):\n%s", diff)
	}
	if record != nil {
		got, err := r.stateRoot.ReadFile("proxy.pid.json")
		if err != nil || !slices.Equal(record, got) {
			t.Errorf("proxy record replaced or unreadable: before %s after %s (%v)", record, got, err)
		}
	}
	for _, event := range r.childRecords(t, false)[since:] {
		if event.Child.Component == "proxy" && (event.Event == "proxy-started" || event.Event == "proxy-stop-requested" || event.Event == "proxy-exit") {
			t.Errorf("unexpected lifecycle action for healthy or settling proxy: %+v", event)
		}
	}
}

func TestProxyRecoveryLifecycle(t *testing.T) {
	tests := map[string]struct{ warm bool }{
		"success: owned proxy death is recovered once":   {},
		"success: starting child keeps its grace period": {warm: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			port := gatewaytest.ReservePort(t, os.TempDir())
			r, s, f, first := startRecoveryWire(t, port, false, func(f *recoveryWire) { f.healthHeld = tt.warm })
			defer r.teardown(t)
			defer f.finish()
			if tt.warm {
				expectRecoveryHealth(t, s, f, 0, first, 503, 503)
				record, err := r.stateRoot.ReadFile("proxy.pid.json")
				if err != nil {
					t.Fatal(err)
				}
				firstStart, _ := r.awaitRecord(t, s, -1, "proxy-started", first.PID)
				f.mu.Lock()
				releaseOffset := len(f.requests)
				f.healthHeld, f.listingHeld = false, true
				f.mu.Unlock()
				expectRecoveryHealth(t, s, f, releaseOffset, first, 200)
				checkRecoveryUnchanged(t, r, f, first, record, firstStart+1)
				return
			}
			firstStart, baseLog, since := awaitInitialOwnedRecovery(t, r, s, first)
			f.mu.Lock()
			f.listingHeld = true
			f.mu.Unlock()
			next, nextStart, _ := r.replace(t, s, first, firstStart, -1, 0, []string{first.Nonce})
			expectRecoveryHealth(t, s, f, 0, next, 200)
			awaitRecoveryMessage(t, s, baseLog, recoveryOutage)
			awaitRecoveryMessage(t, s, baseLog, recoveryHealthy)
			logs := s.stderr.String()[baseLog:]
			if recoveryLogCount(logs, recoveryOutage) != 1 || recoveryLogCount(logs, recoveryHealthy) != 1 || strings.Index(logs, recoveryOutage) >= strings.Index(logs, recoveryHealthy) {
				t.Errorf("want one ordered restart and recovery, got %q", logs)
			}
			assertSingleReplacement(t, r, since, next)
			checkRecoveryUnchanged(t, r, f, next, nil, nextStart+1)
		})
	}
}

func awaitInitialOwnedRecovery(t *testing.T, r *hprTRestartRow, s *hprTSupervisor, id hprTIdentity) (start, logOffset, since int) {
	t.Helper()
	start, _ = r.awaitRecord(t, s, -1, "proxy-started", id.PID)
	hprTWaitUntil(t, s, 6*time.Second, "the initial owned proxy was reported recovered", func() bool {
		logs := s.stderr.String()
		if recoveryLogCount(logs, recoveryHealthy)+recoveryLogCount(logs, "proxy recovered and /v1/models is ready") == 0 {
			return false
		}
		logOffset = len(logs)
		return true
	})
	since = len(r.childRecords(t, false))
	return start, logOffset, since
}

func recoveryLogCount(logs, message string) int {
	var count int
	for {
		line, rest, ok := strings.Cut(logs, "\n")
		if !ok {
			return count
		}
		if strings.HasSuffix(line, " model-gateway: "+message) {
			count++
		}
		logs = rest
	}
}

func awaitRecoveryMessage(t *testing.T, s *hprTSupervisor, offset int, message string) {
	t.Helper()
	hprTWaitUntil(t, s, 6*time.Second, message, func() bool { return recoveryLogCount(s.stderr.String()[offset:], message) > 0 })
}

func assertSingleReplacement(t *testing.T, r *hprTRestartRow, since int, next hprTIdentity) {
	t.Helper()
	var starts []int
	for _, event := range r.childRecords(t, false)[since:] {
		if event.Event == "proxy-started" && event.Child.Component == "proxy" {
			starts = append(starts, event.Child.PID)
		}
	}
	if diff := gocmp.Diff([]int{next.PID}, starts); diff != "" {
		t.Errorf("proxy starts since initial healthy barrier (-want +got):\n%s", diff)
	}
}

func TestProductionProxyLiveness(t *testing.T) {
	const (
		stream = iota
		replacement
	)
	tests := map[string]struct{ scenario int }{
		"success: active message survives healthy checks during catalog stall": {scenario: stream},
		"success: owned replacement recovers when only health returns":         {scenario: replacement},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r, s, f, first := startRecoveryWire(t, gatewaytest.ReservePort(t, os.TempDir()), tt.scenario == stream, func(*recoveryWire) {})
			defer r.teardown(t)
			defer f.finish()
			if tt.scenario == stream {
				observeRecoveryStream(t, r, s, f, first)
				return
			}
			if tt.scenario == replacement {
				firstStart, baseLog, since := awaitInitialOwnedRecovery(t, r, s, first)
				f.mu.Lock()
				offset := len(f.requests)
				f.replacementOf, f.firstHealthHeld, f.listingHeld = first.Nonce, true, true
				f.mu.Unlock()
				next, nextStart, _ := r.replace(t, s, first, firstStart, -1, 0, []string{first.Nonce})
				expectRecoveryHealth(t, s, f, offset, next, 503)
				hprTWaitUntil(t, s, 6*time.Second, "replacement journals a post-start starting outcome", func() bool {
					return slices.ContainsFunc(r.childRecords(t, false)[nextStart+1:], func(event hprTChildRecord) bool {
						return event.Event == "proxy-recovery-finished" && event.Outcome == "starting"
					})
				})
				awaitRecoveryMessage(t, s, baseLog, recoveryPending)
				record, err := r.stateRoot.ReadFile("proxy.pid.json")
				if err != nil {
					t.Fatal(err)
				}
				f.mu.Lock()
				logs := s.stderr.String()
				premature := recoveryLogCount(logs[baseLog:], recoveryHealthy)
				offset, f.firstHealthHeld = len(f.requests), false
				f.mu.Unlock()
				if premature != 0 {
					t.Fatalf("reported replacement recovered while its health was still held: %s", logs[baseLog:])
				}
				expectRecoveryHealth(t, s, f, offset, next, 200)
				awaitRecoveryMessage(t, s, len(logs), recoveryHealthy)
				if got := recoveryLogCount(s.stderr.String()[baseLog:], recoveryHealthy); got != 1 {
					t.Errorf("replacement recovery lines = %d, want 1", got)
				}
				assertSingleReplacement(t, r, since, next)
				checkRecoveryUnchanged(t, r, f, next, record, nextStart+1)
			}
		})
	}
}

func observeRecoveryStream(t *testing.T, r *hprTRestartRow, s *hprTSupervisor, f *recoveryWire, id hprTIdentity) {
	t.Helper()
	// A startup check made before the stand-in listened may be cached for 15 seconds. Give the worker a
	// full cache lifetime, the bounded listing probe, and enough time to publish its replacement answer.
	hprTWaitUntil(t, s, recoveryStreamReadyBound, "real worker published the proxy catalog and ready Codex checks", func() bool {
		status, raw, err := hprTGetPublic(t.Context(), s.port, "/healthz")
		return err == nil && status == http.StatusOK && strings.Contains(string(raw), `"catalog":"proxy"`) && strings.Contains(string(raw), `"state":"ready"`)
	})
	record, err := r.stateRoot.ReadFile("proxy.pid.json")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), recoveryStreamRequestBound)
	defer cancel()
	body := `{"model":"claude-gpt-6.1-sol[1m]","max_tokens":16,"stream":true,"messages":[{"role":"user","content":"hello"}]}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/v1/messages", s.port), strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	response, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		responseBody, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		t.Fatalf("real worker message: HTTP %d: %s", response.StatusCode, responseBody)
	}
	select {
	case <-f.streamEntered:
	case <-ctx.Done():
		t.Fatal("proxy never acknowledged the message")
	}
	since := len(r.childRecords(t, false))
	f.mu.Lock()
	offset := len(f.requests)
	f.listingHeld = true
	f.mu.Unlock()
	const separateListing = "/v1/models?fixture-readiness=1"
	listingCtx, cancelListing := context.WithCancel(ctx)
	listing, err := http.NewRequestWithContext(listingCtx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d%s", r.proxyPort, separateListing), nil)
	if err != nil {
		cancelListing()
		t.Fatal(err)
	}
	listingDone := make(chan struct{})
	go func() {
		defer close(listingDone)
		if response, err := transport.RoundTrip(listing); err == nil {
			_ = response.Body.Close()
		}
	}()
	defer func() {
		cancelListing()
		<-listingDone
	}()
	hprTWaitUntil(t, s, 2*time.Second, "independent listing enters the held proxy handler", func() bool {
		return slices.ContainsFunc(f.snapshot()[offset:], func(r recoveryRequest) bool { return r.target == "GET "+separateListing })
	})
	expectRecoveryHealth(t, s, f, offset, id, 200, 200, 200, 200)
	// The fourth exchange fences the first three: the monitor completes each tick before starting another one.
	// The tagged control listing has a query, and the worker's listings all carry the forwarder's marker.
	for _, req := range f.snapshot()[offset:] {
		if req.target == "GET /v1/models" && !req.worker {
			t.Errorf("unexpected direct proxy listing during recovery: %+v", req)
		}
	}
	select {
	case <-listingDone:
		t.Error("the separate model listing completed before the health observations ended")
	default:
	}
	checkRecoveryUnchanged(t, r, f, id, record, since)
	f.finish()
	stream, err := io.ReadAll(io.LimitReader(response.Body, 8192))
	if err != nil || strings.Count(string(stream), `"id":"msg_held"`) != 1 || strings.Count(string(stream), "event: message_stop") != 1 {
		t.Errorf("original message stream did not finish exactly once: %q, %v", stream, err)
	}
	if got := slices.DeleteFunc(f.snapshot(), func(req recoveryRequest) bool { return req.target != "POST /v1/messages" }); len(got) != 1 || got[0].nonce != id.Nonce {
		t.Errorf("message was retried or moved to another proxy lifetime: %+v", got)
	}
}
