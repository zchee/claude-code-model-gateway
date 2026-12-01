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
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/relay"
	"github.com/zchee/claude-code-model-gateway/internal/worker"
	"github.com/zchee/claude-code-model-gateway/internal/worker/compose"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
	"github.com/zchee/claude-code-model-gateway/internal/worker/upstream"
)

func shadowTWriteDecoyScript(t *testing.T, path, markerPath string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\necho invoked >> " + markerPath + "\nexit 1\n"
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
}

func shadowTChildPIDs(t *testing.T, lookup func(string) (string, bool)) []int {
	t.Helper()
	table, err := procinfo.New(lookup).Table(t.Context())
	if err != nil {
		t.Fatalf("procinfo.Table: %v", err)
	}
	self := os.Getpid()
	var children []int
	for pid, id := range table {
		if id.ParentPID == self {
			children = append(children, pid)
		}
	}
	slices.Sort(children)
	return children
}

func TestProxyDisappears(t *testing.T) {
	tests := map[string]struct {
		viaRelay bool
	}{
		"success: worker passive graph reports proxy-down with zero launches or outside writes after proxy exits": {
			viaRelay: false,
		},
		"success: shadow relay reports proxyRecovery false and zero launches or outside writes after proxy exits": {
			viaRelay: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			shadowTRecover(t, func() {
				baseDir, shadowRoot, normalRoot := shadowCmdTRoots(t)
				homeDir := filepath.Join(baseDir, "home")
				if err := os.Mkdir(homeDir, 0o700); err != nil {
					t.Fatal(err)
				}

				// Seed a separate normal namespace with decoy credentials, settings, PID records, and decoy binaries.
				if err := os.WriteFile(filepath.Join(normalRoot, "shim.pid"), []byte("99999\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(normalRoot, "auth.json"), []byte(`{"token":"normal-secret"}`), 0o600); err != nil {
					t.Fatal(err)
				}
				triggerFile := filepath.Join(baseDir, "decoy-invoked.marker")
				shadowTWriteDecoyScript(t, filepath.Join(normalRoot, "bin", "claude-code-proxy"), triggerFile)
				shadowTWriteDecoyScript(t, filepath.Join(shadowRoot, "bin", "claude-code-proxy"), triggerFile)
				shadowTWriteDecoyScript(t, filepath.Join(baseDir, "pathbin", "codex"), triggerFile)

				env := gatewaytest.NewEnv(homeDir, nil, map[string]string{
					"MODEL_GATEWAY_SHADOW":    "1",
					"MODEL_GATEWAY_STATE_DIR": shadowRoot,
					"PATH":                    filepath.Join(baseDir, "pathbin"),
				}, nil)
				lookup := func(key string) (string, bool) {
					v, ok := env[key]
					return v, ok
				}

				// Start a real controllable fixture proxy listener on loopback.
				var proxyModelHits, proxyMessageHits atomic.Int32
				var cfg net.ListenConfig
				proxyLn, err := env.Listen(t.Context(), "tcp4", "127.0.0.1:0", cfg.Listen)
				if err != nil {
					t.Fatalf("listen fixture proxy: %v", err)
				}
				proxyMux := http.NewServeMux()
				proxyMux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, _ *http.Request) {
					proxyModelHits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"data":[{"id":"gpt-6.1-sol"}]}`)
				})
				proxyMux.HandleFunc("POST /v1/messages", func(w http.ResponseWriter, _ *http.Request) {
					proxyMessageHits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"id":"msg_proxy","type":"message","model":"gpt-6.1-sol","stop_reason":"end_turn","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}}`)
				})
				proxySrv := &http.Server{
					Handler:     proxyMux,
					BaseContext: func(net.Listener) context.Context { return t.Context() },
				}
				proxyDone := make(chan error, 1)
				go func() { proxyDone <- proxySrv.Serve(proxyLn) }()
				var proxyClosed sync.Once
				closeProxy := func() {
					proxyClosed.Do(func() {
						_ = proxySrv.Close()
						_ = proxyLn.Close()
						<-proxyDone
					})
				}
				t.Cleanup(closeProxy)
				proxyURL := "http://" + proxyLn.Addr().String()

				var anthHits atomic.Int32
				anthURL := env.StartUpstream(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					anthHits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"id":"msg_anth","type":"message","model":"claude-sonnet-4-5","stop_reason":"end_turn","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}}`)
				}))

				var authCalls atomic.Int32
				probe := readiness.ProxyAuthProbe{
					ProxyBinary:    filepath.Join(normalRoot, "bin", "claude-code-proxy"),
					ProxyModelsURL: proxyURL + "/v1/models",
					RunAuthStatus: func(context.Context, string, []string) ([]byte, []byte, error) {
						authCalls.Add(1)
						return nil, nil, errors.New("shadow mode must never check auth")
					},
				}

				clk := newShadowTClock(time.Unix(1_700_000_000, 0).UTC())
				refreshDone := make(chan struct{})
				var postRemovalRefresh sync.Once
				var afterRemoval atomic.Bool
				sampler := readiness.NewShadowSampler(t.Context(), func(ctx context.Context) string {
					st, auth := readiness.ShadowProxyReadiness(ctx, probe)
					if diff := gocmp.Diff("unknown", auth); diff != "" {
						t.Errorf("ShadowProxyReadiness auth mismatch (-want +got):\n%s", diff)
					}
					if afterRemoval.Load() {
						postRemovalRefresh.Do(func() { close(refreshDone) })
					}
					return st
				}, clk.Now)

				client := upstream.NewClient(upstream.Options{})
				defer func() { _ = client.Close() }()

				opts := shadowTComposeOptions(t, t.Context(), client, clk.Now)
				opts.AnthropicBaseURL = anthURL
				opts.ProxyBaseURL = proxyURL
				opts.Routes.Publish(route.NewSnapshot(policy.Resolver{}, "proxy", jsontext.Value(`[{"type":"model","id":"claude-gpt-6.1-sol[1m]"}]`), nil))

				wOpts, err := compose.NewShadow(opts, sampler.Latest)
				if err != nil {
					t.Fatalf("compose.NewShadow: %v", err)
				}
				h, err := worker.NewHandler(wOpts)
				if err != nil {
					t.Fatalf("worker.NewHandler: %v", err)
				}
				workerSrv := httptest.NewServer(h)
				defer workerSrv.Close()

				endpoint := workerSrv.URL
				if tt.viaRelay {
					exited := make(chan struct{})
					src := &shadowTHTTPWorkerSource{
						addr:       strings.TrimPrefix(workerSrv.URL, "http://"),
						generation: "shadow-gen",
						pid:        os.Getpid(),
						exited:     exited,
					}
					relayed, err := relay.New(relay.Options{
						Workers:           src,
						Wait:              func(context.Context, time.Duration) error { return errors.New("stop") },
						Version:           "shadow-test-version",
						SupervisorPID:     os.Getpid(),
						StartupGeneration: "shadow-startup-gen",
						Shadow:            true,
					})
					if err != nil {
						t.Fatalf("relay.New: %v", err)
					}
					pubSrv := httptest.NewServer(relayed)
					defer pubSrv.Close()
					endpoint = pubSrv.URL
				}

				doReq := func(method, path, body string) (int, string) {
					t.Helper()
					req, err := http.NewRequestWithContext(t.Context(), method, endpoint+path, strings.NewReader(body))
					if err != nil {
						t.Fatal(err)
					}
					if body != "" {
						req.Header.Set("Content-Type", "application/json")
					}
					resp, err := workerSrv.Client().Do(req)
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

				// Wait for initial sample to reach ready, then confirm proxy request succeeds.
				deadline := time.NewTimer(5 * time.Second)
				defer deadline.Stop()
				for {
					_, hb := doReq(http.MethodGet, "/healthz", "")
					if strings.Contains(hb, `"state":"ready"`) {
						break
					}
					select {
					case <-deadline.C:
						t.Fatalf("timed out waiting for initial ready /healthz, last=%s", hb)
					default:
						runtime.Gosched()
					}
				}
				code, _ := doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
				if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
					t.Fatalf("initial proxy status mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(int32(1), proxyMessageHits.Load()); diff != "" {
					t.Fatalf("initial proxy hits mismatch (-want +got):\n%s", diff)
				}

				beforeNormal := shadowCmdTSnapshot(t, normalRoot)
				beforeChildren := shadowTChildPIDs(t, lookup)

				// Remove ONLY the fixture proxy listener and advance the monotonic clock past 15s.
				closeProxy()
				afterRemoval.Store(true)
				clk.Advance(readiness.FreshnessTTL)

				code, immediateHealth := doReq(http.MethodGet, "/healthz", "")
				if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
					t.Errorf("post-removal /healthz status mismatch (-want +got):\n%s", diff)
				}
				if !strings.Contains(immediateHealth, `"state":"proxy-down"`) {
					t.Errorf("expected immediate fail-closed proxy-down on expired /healthz, got %s", immediateHealth)
				}
				shadowTAwaitClosed(t, refreshDone, "post-removal refresh probe completion")
				_, downHealth := doReq(http.MethodGet, "/healthz", "")
				if !strings.Contains(downHealth, `"state":"proxy-down"`) || !strings.Contains(downHealth, `"codexAuth":"unknown"`) {
					t.Errorf("expected proxy-down with codexAuth unknown, got %s", downHealth)
				}
				if tt.viaRelay && !strings.Contains(downHealth, `"proxyRecovery":false`) {
					t.Errorf("expected proxyRecovery:false on shadow relay, got %s", downHealth)
				}

				// Post-removal observation: proxy model returns 503, Anthropic stays 200, and zero side effects occur.
				code, msgBody := doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
				if diff := gocmp.Diff(http.StatusServiceUnavailable, code); diff != "" {
					t.Errorf("post-removal proxy status mismatch (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(`{"error":{"type":"api_error","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy."}}`, msgBody); diff != "" {
					t.Errorf("post-removal 503 body mismatch (-want +got):\n%s", diff)
				}
				code, _ = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-sonnet-4-5"}`)
				if diff := gocmp.Diff(http.StatusOK, code); diff != "" {
					t.Errorf("post-removal direct anthropic status mismatch (-want +got):\n%s", diff)
				}

				if diff := gocmp.Diff(int32(0), authCalls.Load()); diff != "" {
					t.Errorf("RunAuthStatus calls mismatch (-want +got):\n%s", diff)
				}
				if _, err := os.Stat(triggerFile); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("decoy proxy/codex binary was spawned (stat err = %v)", err)
				}
				if diff := gocmp.Diff(beforeChildren, shadowTChildPIDs(t, lookup)); diff != "" {
					t.Errorf("child process table changed after proxy removal (-before +after):\n%s", diff)
				}
				if diff := gocmp.Diff(beforeNormal, shadowCmdTSnapshot(t, normalRoot)); diff != "" {
					t.Errorf("normal namespace changed after proxy removal (-before +after):\n%s", diff)
				}
				if proxyModelHits.Load() < 1 {
					t.Errorf("expected at least 1 /v1/models hit on initial proxy check, got %d", proxyModelHits.Load())
				}
				if diff := gocmp.Diff(int32(1), anthHits.Load()); diff != "" {
					t.Errorf("anthropic hits mismatch (-want +got):\n%s", diff)
				}
			})
		})
	}
}
