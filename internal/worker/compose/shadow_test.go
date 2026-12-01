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

package compose_test

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/worker"
	"github.com/zchee/claude-code-model-gateway/internal/worker/compose"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
	"github.com/zchee/claude-code-model-gateway/internal/worker/upstream"
)

func TestNewShadowValidation(t *testing.T) {
	tests := map[string]struct {
		mutate  func(t *testing.T, opts *compose.Options)
		latest  func() string
		wantErr bool
	}{
		"success: builds passive worker options without ordinary ReadinessCheck": {
			latest: func() string { return "checking" },
		},
		"error: rejects nil latest callback without fallback": {
			latest:  nil,
			wantErr: true,
		},
		"error: rejects non-nil ordinary ReadinessCheck without fallback": {
			mutate: func(t *testing.T, opts *compose.Options) {
				opts.ReadinessCheck = readiness.NewSharedCheck(t.Context(), func(context.Context) readiness.ProxyAuthResult {
					return readiness.ProxyAuthResult{}
				}, fixedClock)
			},
			latest:  func() string { return "ready" },
			wantErr: true,
		},
		"error: rejects nil ServiceContext": {
			mutate:  func(_ *testing.T, opts *compose.Options) { opts.ServiceContext = nil },
			latest:  func() string { return "ready" },
			wantErr: true,
		},
		"error: rejects nil Routes": {
			mutate:  func(_ *testing.T, opts *compose.Options) { opts.Routes = nil },
			latest:  func() string { return "ready" },
			wantErr: true,
		},
		"error: rejects invalid ProxyBaseURL": {
			mutate:  func(_ *testing.T, opts *compose.Options) { opts.ProxyBaseURL = "not-a-url" },
			latest:  func() string { return "ready" },
			wantErr: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			client := upstream.NewClient(upstream.Options{})
			defer func() { _ = client.Close() }()

			opts := minimalOptions(t, t.Context(), client)
			if tt.mutate != nil {
				tt.mutate(t, &opts)
			}
			got, err := compose.NewShadow(opts, tt.latest)
			if tt.wantErr {
				if err == nil {
					t.Fatal("compose.NewShadow error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("compose.NewShadow error: %v", err)
			}
			if _, err := worker.NewHandler(got); err != nil {
				t.Fatalf("worker.NewHandler(NewShadow): %v", err)
			}
		})
	}

	t.Run("success: cancelling service context leaves upstream open to owner", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			service, cancel := context.WithCancel(t.Context())
			client := upstream.NewClient(upstream.Options{})
			defer func() { _ = client.Close() }()

			if _, err := compose.NewShadow(minimalOptions(t, service, client), func() string { return "ready" }); err != nil {
				t.Fatalf("compose.NewShadow: %v", err)
			}
			cancel()
			synctest.Wait()

			ended, stop := context.WithCancel(t.Context())
			stop()
			resp, err := client.Do(ended, upstream.Request{
				Target:        upstream.TargetAnthropic,
				BaseURL:       "http://127.0.0.1:9",
				Method:        http.MethodPost,
				RequestURI:    "/v1/messages",
				ClientHeaders: http.Header{},
				Body:          []byte(`{}`),
			})
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("upstream client error = %v, want context.Canceled", err)
			}
		})
	})
}

func TestNewShadowPassiveGraph(t *testing.T) {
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

	client := upstream.NewClient(upstream.Options{})
	defer func() { _ = client.Close() }()

	opts := minimalOptions(t, t.Context(), client)
	opts.AnthropicBaseURL = anthSrv.URL
	opts.ProxyBaseURL = proxySrv.URL
	opts.Routes.Publish(route.NewSnapshot(policy.Resolver{}, "proxy", jsontext.Value(`[{"type":"model","id":"claude-gpt-6.1-sol[1m]"}]`), nil))

	var state atomic.Value
	state.Store("checking")

	wOpts, err := compose.NewShadow(opts, func() string { return state.Load().(string) })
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

	// While checking, /healthz reports checking and proxy admission returns 503 with zero backend dials.
	code, healthBody := doReq(http.MethodGet, "/healthz", "")
	mustDiff(t, "checking health status", http.StatusOK, code)
	if !strings.Contains(healthBody, `"codexReadiness":{"ready":false,"state":"checking","message":"Checking the proxy /v1/models endpoint.","checks":{"proxyModels":null,"codexAuth":"unknown"}}`) {
		t.Errorf("checking /healthz mismatch: %s", healthBody)
	}
	code, msgBody := doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
	mustDiff(t, "checking proxy status", http.StatusServiceUnavailable, code)
	if diff := gocmp.Diff(`{"error":{"type":"api_error","message":"Checking the proxy /v1/models endpoint."}}`, msgBody); diff != "" {
		t.Errorf("checking 503 body mismatch (-want +got):\n%s", diff)
	}
	mustDiff(t, "proxy hits while checking", int32(0), proxyHits.Load())
	mustDiff(t, "anthropic hits while checking", int32(0), anthHits.Load())

	// Transition to ready: /healthz reports ready and proxy request reaches proxy backend.
	state.Store("ready")
	code, healthBody = doReq(http.MethodGet, "/healthz", "")
	mustDiff(t, "ready health status", http.StatusOK, code)
	if !strings.Contains(healthBody, `"codexReadiness":{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}`) {
		t.Errorf("ready /healthz mismatch: %s", healthBody)
	}
	code, _ = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
	mustDiff(t, "ready proxy status", http.StatusOK, code)
	mustDiff(t, "proxy hits when ready", int32(1), proxyHits.Load())

	// Transition to proxy-down: proxy requests return 503 with no fallback, while Anthropic stays unaffected.
	state.Store("proxy-down")
	code, healthBody = doReq(http.MethodGet, "/healthz", "")
	mustDiff(t, "down health status", http.StatusOK, code)
	if !strings.Contains(healthBody, `"codexReadiness":{"ready":false,"state":"proxy-down","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy.","checks":{"proxyModels":false,"codexAuth":"unknown"}}`) {
		t.Errorf("down /healthz mismatch: %s", healthBody)
	}
	code, msgBody = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
	mustDiff(t, "down proxy status", http.StatusServiceUnavailable, code)
	if diff := gocmp.Diff(`{"error":{"type":"api_error","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy."}}`, msgBody); diff != "" {
		t.Errorf("down 503 body mismatch (-want +got):\n%s", diff)
	}
	mustDiff(t, "proxy hits unchanged when down", int32(1), proxyHits.Load())
	mustDiff(t, "anthropic hits unchanged on refused proxy", int32(0), anthHits.Load())

	// Direct Anthropic route still succeeds while proxy-down.
	code, _ = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-sonnet-4-5"}`)
	mustDiff(t, "direct anthropic status while proxy-down", http.StatusOK, code)
	mustDiff(t, "anthropic hits after direct call", int32(1), anthHits.Load())

	// Unknown callback value fails closed as proxy-down.
	state.Store("bogus")
	code, msgBody = doReq(http.MethodPost, "/v1/messages", `{"model":"claude-gpt-6.1-sol[1m]"}`)
	mustDiff(t, "unknown state proxy status", http.StatusServiceUnavailable, code)
	if diff := gocmp.Diff(`{"error":{"type":"api_error","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy."}}`, msgBody); diff != "" {
		t.Errorf("unknown state 503 body mismatch (-want +got):\n%s", diff)
	}
	mustDiff(t, "proxy hits unchanged on unknown state", int32(1), proxyHits.Load())
}
