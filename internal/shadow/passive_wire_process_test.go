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

package shadow_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	clishadow "github.com/zchee/claude-code-model-gateway/internal/cli/shadow"
	"github.com/zchee/claude-code-model-gateway/internal/grok"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	policyshadow "github.com/zchee/claude-code-model-gateway/internal/shadow"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/relay"
	"github.com/zchee/claude-code-model-gateway/internal/telemetry"
	"github.com/zchee/claude-code-model-gateway/internal/upstreamstate"
	"github.com/zchee/claude-code-model-gateway/internal/usage"
	"github.com/zchee/claude-code-model-gateway/internal/worker"
	"github.com/zchee/claude-code-model-gateway/internal/worker/compactguard"
	"github.com/zchee/claude-code-model-gateway/internal/worker/compose"
	"github.com/zchee/claude-code-model-gateway/internal/worker/modelcache"
	"github.com/zchee/claude-code-model-gateway/internal/worker/proxyreq"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
	"github.com/zchee/claude-code-model-gateway/internal/worker/sentry"
	"github.com/zchee/claude-code-model-gateway/internal/worker/upstream"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// shadowTRecover runs call and converts an unimplemented or unexpected panic into a failure of the current row only.
func shadowTRecover(t *testing.T, call func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("the call panicked: %v", r)
		}
	}()
	call()
}

type shadowTClock struct {
	mu  sync.Mutex
	now time.Time
}

func newShadowTClock(start time.Time) *shadowTClock {
	return &shadowTClock{now: start}
}

func (c *shadowTClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *shadowTClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func shadowTComposeOptions(t *testing.T, service context.Context, client *upstream.Client, now func() time.Time) compose.Options {
	t.Helper()
	dir := t.TempDir()
	lookup := func(key string) (string, bool) {
		switch key {
		case "CODEX_GATEWAY_USAGE_ENDPOINT", "CODEX_GATEWAY_TELEMETRY_ENDPOINT":
			return "0", true
		default:
			return "", false
		}
	}
	pr, err := proxyreq.New(proxyreq.Options{
		StartupDir:   dir,
		DispatchPath: filepath.Join(dir, "dispatch.json"),
		Lookup:       lookup,
		Now:          now,
	})
	if err != nil {
		t.Fatalf("proxyreq.New: %v", err)
	}
	gb, err := grok.NewBranch(grok.BranchOptions{Client: client, Now: now})
	if err != nil {
		t.Fatalf("grok.NewBranch: %v", err)
	}
	return compose.Options{
		ServiceContext:   service,
		Version:          "shadow-test-version",
		ControlToken:     "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		Lookup:           lookup,
		AnthropicBaseURL: "http://127.0.0.1:9",
		ProxyBaseURL:     "http://127.0.0.1:9",
		Routes:           &route.Store{},
		ModelCache:       &modelcache.Cache{},
		Sentry:           &sentry.State{},
		Upstream:         client,
		UpstreamState:    &upstreamstate.Store{Dir: filepath.Join(dir, "state"), Now: now},
		ProxyReq:         pr,
		CompactGuard:     &compactguard.Runner{ServiceContext: service},
		Grok:             gb,
		Usage:            usage.NewEmitter(lookup, usage.NewBuilder(usage.Options{Now: now})),
		Telemetry:        telemetry.NewRecorder(telemetry.Options{Lookup: lookup, Now: now}),
		Now:              now,
	}
}

type shadowTHTTPWorkerSource struct {
	addr       string
	generation workerlink.Generation
	pid        int
	exited     chan struct{}
}

func (s *shadowTHTTPWorkerSource) Acquire(ctx context.Context, exclude workerlink.Generation) (workerlink.Lease, error) {
	if exclude == s.generation {
		return nil, workerlink.ErrUnavailable
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", s.addr)
	if err != nil {
		return nil, err
	}
	return &shadowTWorkerLease{Conn: conn, source: s}, nil
}

type shadowTWorkerLease struct {
	net.Conn
	source *shadowTHTTPWorkerSource
}

func (l *shadowTWorkerLease) Generation() workerlink.Generation { return l.source.generation }
func (l *shadowTWorkerLease) PID() int                          { return l.source.pid }
func (l *shadowTWorkerLease) Authority() string                 { return l.source.addr }
func (l *shadowTWorkerLease) Exited() <-chan struct{}           { return l.source.exited }

func shadowTAwaitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", what)
	}
}

func shadowTAwaitSample(t *testing.T, sampler *readiness.ShadowSampler, want string) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for sampler.Latest() != want {
		select {
		case <-deadline.C:
			t.Fatalf("timed out waiting for sampler state %q (last=%q)", want, sampler.Latest())
		default:
			runtime.Gosched()
		}
	}
}

type shadowCmdTEntry struct {
	mode   fs.FileMode
	size   int64
	data   string
	target string
}

func shadowCmdTSnapshot(t *testing.T, root string) map[string]shadowCmdTEntry {
	t.Helper()
	tree := make(map[string]shadowCmdTEntry)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		e := shadowCmdTEntry{mode: info.Mode()}
		switch {
		case info.Mode().IsRegular():
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			e.size, e.data = info.Size(), string(data)
		case info.Mode()&fs.ModeSymlink != 0:
			if e.target, err = os.Readlink(path); err != nil {
				return err
			}
		}
		tree[path] = e
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	return tree
}

func shadowCmdTRoots(t *testing.T) (base, shadowRoot, normalRoot string) {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := filepath.Join(resolved, "s")
	n := filepath.Join(resolved, "n")
	for _, dir := range []string{s, n} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return resolved, s, n
}

func TestPassiveWireAndCommands(t *testing.T) {
	t.Run("Sampler", func(t *testing.T) {
		tests := map[string]struct {
			run func(t *testing.T)
		}{
			"success: initial blocked probe reports checking and starts one background probe": {
				run: func(t *testing.T) {
					clk := newShadowTClock(time.Unix(1_700_000_000, 0).UTC())
					entered := make(chan struct{})
					release := make(chan struct{})
					t.Cleanup(func() { close(release) })

					var calls atomic.Int32
					sampler := readiness.NewShadowSampler(t.Context(), func(context.Context) string {
						if calls.Add(1) == 1 {
							close(entered)
						}
						<-release
						return "ready"
					}, clk.Now)

					if diff := gocmp.Diff("checking", sampler.Latest()); diff != "" {
						t.Errorf("first Latest mismatch (-want +got):\n%s", diff)
					}
					shadowTAwaitClosed(t, entered, "first probe entry")
					if diff := gocmp.Diff("checking", sampler.Latest()); diff != "" {
						t.Errorf("concurrent Latest mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(int32(1), calls.Load()); diff != "" {
						t.Errorf("probe call count while blocked mismatch (-want +got):\n%s", diff)
					}
				},
			},
			"success: completed ready sample stays ready below 15s and fails closed proxy-down at 15s while one refresh is blocked": {
				run: func(t *testing.T) {
					clk := newShadowTClock(time.Unix(1_700_000_000, 0).UTC())
					refreshEntered := make(chan struct{})
					refreshRelease := make(chan struct{})
					var releaseOnce sync.Once
					t.Cleanup(func() { releaseOnce.Do(func() { close(refreshRelease) }) })

					var calls atomic.Int32
					sampler := readiness.NewShadowSampler(t.Context(), func(context.Context) string {
						n := calls.Add(1)
						if n == 1 {
							return "ready"
						}
						if n == 2 {
							close(refreshEntered)
							<-refreshRelease
							return "ready"
						}
						return "ready"
					}, clk.Now)

					_ = sampler.Latest()
					shadowTAwaitSample(t, sampler, "ready")

					// At 15s minus 1ns, the sample is still fresh and triggers no refresh.
					clk.Advance(readiness.FreshnessTTL - time.Nanosecond)
					if diff := gocmp.Diff("ready", sampler.Latest()); diff != "" {
						t.Errorf("below-15s Latest mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(int32(1), calls.Load()); diff != "" {
						t.Errorf("probe call count below 15s mismatch (-want +got):\n%s", diff)
					}

					// At exact 15s, Latest starts one shared refresh and fails closed as proxy-down while it runs.
					clk.Advance(time.Nanosecond)
					if diff := gocmp.Diff("proxy-down", sampler.Latest()); diff != "" {
						t.Errorf("at-15s blocked Latest mismatch (-want +got):\n%s", diff)
					}
					shadowTAwaitClosed(t, refreshEntered, "refresh probe entry")
					if diff := gocmp.Diff("proxy-down", sampler.Latest()); diff != "" {
						t.Errorf("concurrent blocked refresh Latest mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(int32(2), calls.Load()); diff != "" {
						t.Errorf("concurrent refresh probe count mismatch (-want +got):\n%s", diff)
					}

					// Advance clock during refresh so completion stamps t1; TTL must measure from t1, not start.
					clk.Advance(4 * time.Second)
					releaseOnce.Do(func() { close(refreshRelease) })
					shadowTAwaitSample(t, sampler, "ready")
					clk.Advance(readiness.FreshnessTTL - time.Second)
					if diff := gocmp.Diff("ready", sampler.Latest()); diff != "" {
						t.Errorf("completion-relative TTL Latest mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(int32(2), calls.Load()); diff != "" {
						t.Errorf("probe call count before next TTL mismatch (-want +got):\n%s", diff)
					}
				},
			},
			"error: failed or unrecognized probe stores proxy-down with completion time": {
				run: func(t *testing.T) {
					clk := newShadowTClock(time.Unix(1_700_000_000, 0).UTC())
					var calls atomic.Int32
					sampler := readiness.NewShadowSampler(t.Context(), func(context.Context) string {
						switch calls.Add(1) {
						case 1:
							return "bogus-state"
						case 2:
							return "ready"
						default:
							return "ready"
						}
					}, clk.Now)

					_ = sampler.Latest()
					shadowTAwaitSample(t, sampler, "proxy-down")
					clk.Advance(10 * time.Second)
					if diff := gocmp.Diff("proxy-down", sampler.Latest()); diff != "" {
						t.Errorf("cached proxy-down Latest mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(int32(1), calls.Load()); diff != "" {
						t.Errorf("unexpected re-probe within 15s: got %d, want 1", calls.Load())
					}
					clk.Advance(5 * time.Second)
					_ = sampler.Latest()
					shadowTAwaitSample(t, sampler, "ready")
					if diff := gocmp.Diff(int32(2), calls.Load()); diff != "" {
						t.Errorf("expected re-probe at 15s: got %d, want 2", calls.Load())
					}
				},
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				shadowTRecover(t, func() { tt.run(t) })
			})
		}
	})

	t.Run("PassiveWorkerWire", func(t *testing.T) {
		tests := map[string]struct {
			run func(t *testing.T)
		}{
			"success: checking, ready, and 15s-expired proxy-down wire oracle and 503 admission": {
				run: func(t *testing.T) {
					var proxyHits, anthHits atomic.Int32
					proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						proxyHits.Add(1)
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, `{"id":"msg_proxy","type":"message","model":"gpt-6.1-sol","stop_reason":"end_turn","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}}`)
					}))
					defer proxySrv.Close()

					anthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						anthHits.Add(1)
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, `{"id":"msg_anth","type":"message","model":"claude-sonnet-4-5","stop_reason":"end_turn","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}}`)
					}))
					defer anthSrv.Close()

					clk := newShadowTClock(time.Unix(1_700_000_000, 0).UTC())
					check1Entered := make(chan struct{})
					check1Release := make(chan struct{})
					check2Entered := make(chan struct{})
					check2Release := make(chan struct{})
					var o1, o2 sync.Once
					t.Cleanup(func() {
						o1.Do(func() { close(check1Release) })
						o2.Do(func() { close(check2Release) })
					})

					var probeSeq atomic.Int32
					sampler := readiness.NewShadowSampler(t.Context(), func(context.Context) string {
						switch probeSeq.Add(1) {
						case 1:
							close(check1Entered)
							<-check1Release
							return "ready"
						case 2:
							close(check2Entered)
							<-check2Release
							return "proxy-down"
						default:
							return "proxy-down"
						}
					}, clk.Now)

					client := upstream.NewClient(upstream.Options{})
					defer func() { _ = client.Close() }()

					opts := shadowTComposeOptions(t, t.Context(), client, clk.Now)
					opts.AnthropicBaseURL = anthSrv.URL
					opts.ProxyBaseURL = proxySrv.URL
					opts.Routes.Publish(route.NewSnapshot(policy.Resolver{}, "proxy", jsontext.Value(`[{"type":"model","id":"claude-gpt-6.1-sol[1m]"}]`), nil))

					wOpts, err := compose.NewShadow(opts, sampler.Latest)
					if err != nil {
						t.Fatalf("compose.NewShadow: %v", err)
					}
					h, err := worker.NewHandler(wOpts)
					if err != nil {
						t.Fatalf("worker.NewHandler: %v", err)
					}
					gw := httptest.NewServer(h)
					defer gw.Close()

					doReq := func(method, path, body string) (int, string) {
						t.Helper()
						req, err := http.NewRequestWithContext(t.Context(), method, gw.URL+path, strings.NewReader(body))
						if err != nil {
							t.Fatal(err)
						}
						if body != "" {
							req.Header.Set("Content-Type", "application/json")
						}
						resp, err := gw.Client().Do(req)
						if err != nil {
							t.Fatal(err)
						}
						defer func() { _ = resp.Body.Close() }()
						data, err := io.ReadAll(resp.Body)
						if err != nil {
							t.Fatal(err)
						}
						return resp.StatusCode, string(data)
					}

					// 1. Checking state: /healthz does not block, emits exact checking tuple, proxy returns 503, Anthropic returns 200.
					code, healthBody := doReq(http.MethodGet, "/healthz", "")
					shadowTAwaitClosed(t, check1Entered, "first health probe entry")
					if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
						t.Errorf("checking /healthz status mismatch (-want +got):\n%s", diff)
					}
					wantCheckingHealth := `{"ok":true,"version":"shadow-test-version","models":1,"catalog":"proxy","served":{"models":0,"codex":0,"grok":0,"anthropic":0},"draining":false,"activeRequests":0,"compaction":{"streamGuard":true,"retries":2,"maxBufferedBytes":16777216},"usage":{"enabled":false,"endpoint":null,"maxResponseBytes":4194304,"settingsLevelBaseUrl":false},"codexReadiness":{"ready":false,"state":"checking","message":"Checking the proxy /v1/models endpoint.","checks":{"proxyModels":null,"codexAuth":"unknown"}}}`
					if diff := gocmp.Diff(wantCheckingHealth, healthBody); diff != "" {
						t.Errorf("checking /healthz body mismatch (-want +got):\n%s", diff)
					}
					code, msgBody := doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
					if diff := gocmp.Diff(http.StatusServiceUnavailable, code); diff != "" {
						t.Errorf("checking proxy status mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(`{"error":{"type":"api_error","message":"Checking the proxy /v1/models endpoint."}}`, msgBody); diff != "" {
						t.Errorf("checking 503 body mismatch (-want +got):\n%s", diff)
					}
					code, _ = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-sonnet-4-5"}`)
					if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
						t.Errorf("direct anthropic status while checking mismatch (-want +got):\n%s", diff)
					}

					// 2. Release first probe -> ready; proxy request succeeds.
					o1.Do(func() { close(check1Release) })
					deadline := time.NewTimer(5 * time.Second)
					defer deadline.Stop()
					for {
						code, healthBody = doReq(http.MethodGet, "/healthz", "")
						if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
							t.Fatalf("polling /healthz status mismatch (-want +got):\n%s", diff)
						}
						if strings.Contains(healthBody, `"state":"ready"`) {
							break
						}
						select {
						case <-deadline.C:
							t.Fatalf("timed out waiting for ready /healthz, last=%s", healthBody)
						default:
							runtime.Gosched()
						}
					}
					wantReadyHealth := `{"ok":true,"version":"shadow-test-version","models":1,"catalog":"proxy","served":{"models":0,"codex":0,"grok":0,"anthropic":0},"draining":false,"activeRequests":0,"compaction":{"streamGuard":true,"retries":2,"maxBufferedBytes":16777216},"usage":{"enabled":false,"endpoint":null,"maxResponseBytes":4194304,"settingsLevelBaseUrl":false},"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}}`
					if diff := gocmp.Diff(wantReadyHealth, healthBody); diff != "" {
						t.Errorf("ready /healthz body mismatch (-want +got):\n%s", diff)
					}
					code, _ = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
					if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
						t.Errorf("ready proxy status mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(int32(1), proxyHits.Load()); diff != "" {
						t.Errorf("proxy hits mismatch (-want +got):\n%s", diff)
					}

					// 3. Advance clock by 15s while refresh is blocked: /healthz fails closed proxy-down immediately, proxy returns 503, Anthropic still works.
					clk.Advance(readiness.FreshnessTTL)
					code, healthBody = doReq(http.MethodGet, "/healthz", "")
					shadowTAwaitClosed(t, check2Entered, "expired refresh probe entry")
					if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
						t.Errorf("expired /healthz status mismatch (-want +got):\n%s", diff)
					}
					wantDownHealth := `{"ok":true,"version":"shadow-test-version","models":1,"catalog":"proxy","served":{"models":0,"codex":1,"grok":0,"anthropic":1},"draining":false,"activeRequests":0,"compaction":{"streamGuard":true,"retries":2,"maxBufferedBytes":16777216},"usage":{"enabled":false,"endpoint":null,"maxResponseBytes":4194304,"settingsLevelBaseUrl":false},"codexReadiness":{"ready":false,"state":"proxy-down","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy.","checks":{"proxyModels":false,"codexAuth":"unknown"}}}`
					if diff := gocmp.Diff(wantDownHealth, healthBody); diff != "" {
						t.Errorf("expired /healthz body mismatch (-want +got):\n%s", diff)
					}
					code, msgBody = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
					if diff := gocmp.Diff(http.StatusServiceUnavailable, code); diff != "" {
						t.Errorf("expired proxy status mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(`{"error":{"type":"api_error","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy."}}`, msgBody); diff != "" {
						t.Errorf("expired 503 body mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(int32(1), proxyHits.Load()); diff != "" {
						t.Errorf("proxy hits after 503 mismatch (-want +got):\n%s", diff)
					}
					code, _ = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-sonnet-4-5"}`)
					if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
						t.Errorf("direct anthropic status while proxy-down mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(int32(2), anthHits.Load()); diff != "" {
						t.Errorf("anthropic hits mismatch (-want +got):\n%s", diff)
					}
				},
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				shadowTRecover(t, func() { tt.run(t) })
			})
		}
	})

	t.Run("RelayProxyRecovery", func(t *testing.T) {
		tests := map[string]struct {
			shadow         bool
			startupGen     string
			workerHealth   string
			wantHealthBody string
		}{
			"success: shadow relay sets proxyRecovery false and preserves worker fields and conditional supervisorGeneration": {
				shadow:         true,
				startupGen:     "shadow-gen-1",
				workerHealth:   `{"ok":true,"workerField":"kept","supervisorGeneration":"forged","codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}}`,
				wantHealthBody: `{"ok":true,"workerField":"kept","codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}},"supervisorVersion":"1.2.3","supervisorPid":4242,"proxyRecovery":false,"supervisorGeneration":"shadow-gen-1"}`,
			},
			"success: shadow relay omits supervisorGeneration when empty and keeps proxyRecovery false": {
				shadow:         true,
				startupGen:     "",
				workerHealth:   `{"ok":true,"supervisorGeneration":"forged","codexReadiness":{"ready":false,"state":"checking","message":"Checking the proxy /v1/models endpoint.","checks":{"proxyModels":null,"codexAuth":"unknown"}}}`,
				wantHealthBody: `{"ok":true,"codexReadiness":{"ready":false,"state":"checking","message":"Checking the proxy /v1/models endpoint.","checks":{"proxyModels":null,"codexAuth":"unknown"}},"supervisorVersion":"1.2.3","supervisorPid":4242,"proxyRecovery":false}`,
			},
			"success: ordinary relay preserves proxyRecovery true": {
				shadow:         false,
				startupGen:     "ord-gen-1",
				workerHealth:   `{"ok":true,"workerField":"kept"}`,
				wantHealthBody: `{"ok":true,"workerField":"kept","supervisorVersion":"1.2.3","supervisorPid":4242,"proxyRecovery":true,"supervisorGeneration":"ord-gen-1"}`,
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				shadowTRecover(t, func() {
					workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path != "/healthz" {
							w.WriteHeader(http.StatusNotFound)
							return
						}
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, tt.workerHealth)
					}))
					defer workerSrv.Close()

					exited := make(chan struct{})
					src := &shadowTHTTPWorkerSource{
						addr:       strings.TrimPrefix(workerSrv.URL, "http://"),
						generation: "gen-1",
						pid:        777,
						exited:     exited,
					}
					h, err := relay.New(relay.Options{
						Workers:           src,
						Wait:              func(context.Context, time.Duration) error { return errors.New("stop") },
						Version:           "1.2.3",
						SupervisorPID:     4242,
						StartupGeneration: tt.startupGen,
						Shadow:            tt.shadow,
					})
					if err != nil {
						t.Fatalf("relay.New: %v", err)
					}
					pubSrv := httptest.NewServer(h)
					defer pubSrv.Close()

					req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, pubSrv.URL+"/healthz", http.NoBody)
					if err != nil {
						t.Fatal(err)
					}
					resp, err := pubSrv.Client().Do(req)
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = resp.Body.Close() }()
					body, err := io.ReadAll(resp.Body)
					if err != nil {
						t.Fatal(err)
					}
					if diff := gocmp.Diff(http.StatusOK, resp.StatusCode); diff != "" {
						t.Errorf("status code mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(tt.wantHealthBody, string(body)); diff != "" {
						t.Errorf("relayed /healthz body mismatch (-want +got):\n%s", diff)
					}
				})
			})
		}
	})

	t.Run("CommandGateAndSubcommands", func(t *testing.T) {
		tests := map[string]struct {
			argv         []string
			wantAllowed  bool
			shadowArgs   []string
			wantCode     int
			wantStderr   string
			checkContain string
		}{
			"success: allowed shadow vectors": {
				argv:        []string{"shadow", "preflight"},
				wantAllowed: true,
			},
			"error: disallowed empty argv": {
				argv:        nil,
				wantAllowed: false,
			},
			"error: disallowed status with extra arg": {
				argv:        []string{"status", "--bad"},
				wantAllowed: false,
			},
			"error: clishadow malformed empty args writes usage and exits two": {
				shadowArgs: nil,
				wantCode:   2,
				wantStderr: "usage: model-gateway shadow (preflight | report)\n",
			},
			"error: clishadow unknown subcommand writes usage and exits two": {
				shadowArgs: []string{"other"},
				wantCode:   2,
				wantStderr: "usage: model-gateway shadow (preflight | report)\n",
			},
			"success: clishadow preflight prints sorted inventory": {
				shadowArgs:   []string{"preflight"},
				wantCode:     0,
				checkContain: "dial 127.0.0.1:18765\n",
			},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				shadowTRecover(t, func() {
					if tt.argv != nil || !tt.wantAllowed && tt.shadowArgs == nil && tt.wantCode == 0 {
						if diff := gocmp.Diff(tt.wantAllowed, policyshadow.Allowed(tt.argv)); diff != "" {
							t.Errorf("Allowed(%q) mismatch (-want +got):\n%s", tt.argv, diff)
						}
						return
					}
					_, shadowRoot, normalRoot := shadowCmdTRoots(t)
					res := policyshadow.Resources{
						StateRoot:   shadowRoot,
						DefaultRoot: normalRoot,
						ProxyDial:   "127.0.0.1:18765",
						Writes:      []string{filepath.Join(shadowRoot, "logs")},
						Binds:       []string{"127.0.0.1:21001", "127.0.0.1:21002"},
						Upstreams:   []string{"api.anthropic.com:443"},
					}
					var stdout, stderr bytes.Buffer
					code := clishadow.Run(tt.shadowArgs, res, &stdout, &stderr)
					if diff := gocmp.Diff(tt.wantCode, code); diff != "" {
						t.Errorf("clishadow.Run code mismatch (-want +got):\n%s", diff)
					}
					if diff := gocmp.Diff(tt.wantStderr, stderr.String()); diff != "" {
						t.Errorf("clishadow.Run stderr mismatch (-want +got):\n%s", diff)
					}
					if tt.checkContain != "" && !strings.Contains(stdout.String(), tt.checkContain) {
						t.Errorf("clishadow.Run stdout missing %q:\n%s", tt.checkContain, stdout.String())
					}
				})
			})
		}

		// Verify Enabled accepts only exact literal "1".
		for spelling, want := range map[string]bool{
			"1":    true,
			"":     false,
			"0":    false,
			"true": false,
			" 1":   false,
		} {
			t.Run("success: Enabled("+strconv.Quote(spelling)+")", func(t *testing.T) {
				got := policyshadow.Enabled(func(k string) (string, bool) {
					if k == "MODEL_GATEWAY_SHADOW" {
						return spelling, true
					}
					return "", false
				})
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("Enabled(%q) mismatch (-want +got):\n%s", spelling, diff)
				}
			})
		}
	})
}
