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

package worker_test

import (
	"encoding/json/jsontext"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf16"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/worker"
	"github.com/zchee/claude-code-model-gateway/internal/worker/outcome"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

const (
	shadowCheckingMsg = "Checking the proxy /v1/models endpoint."
	shadowReadyMsg    = "Proxy /v1/models is answering; authentication was not checked."
	shadowDownMsg     = "Proxy /v1/models is unavailable; shadow mode does not start a proxy."
)

func wireMemberNames(v jsonx.WireValue) []string {
	names := make([]string, 0, len(v.Members))
	for _, m := range v.Members {
		names = append(names, string(utf16.Decode(m.Name)))
	}
	return names
}

func wireMemberValue(v jsonx.WireValue, name string) (jsonx.WireValue, bool) {
	for _, m := range v.Members {
		if string(utf16.Decode(m.Name)) == name {
			return m.Value, true
		}
	}
	return jsonx.WireValue{}, false
}

func shadowHealthHandler(t *testing.T, latest func() string) http.Handler {
	t.Helper()
	opts := worker.WithShadowReadiness(worker.Options{
		Version:      "fixture-build",
		ControlToken: fixtureToken,
		Lookup: func(k string) (string, bool) {
			if k == "CODEX_GATEWAY_USAGE_ENDPOINT" {
				return "0", true
			}
			return "", false
		},
	}, latest)
	h, err := worker.NewHandler(opts)
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	return h
}

func TestWithShadowReadinessHealthWire(t *testing.T) {
	expectedOuterOrder := []string{
		"ok", "version", "models", "catalog", "served",
		"draining", "activeRequests", "compaction", "usage", "codexReadiness",
	}
	expectedCodexOrder := []string{"ready", "state", "message", "checks"}
	expectedChecksOrder := []string{"proxyModels", "codexAuth"}

	tests := map[string]struct {
		state      string
		wantObject string
	}{
		"success: checking state matches wire oracle": {
			state:      "checking",
			wantObject: `{"ready":false,"state":"checking","message":"Checking the proxy /v1/models endpoint.","checks":{"proxyModels":null,"codexAuth":"unknown"}}`,
		},
		"success: ready state matches wire oracle": {
			state:      "ready",
			wantObject: `{"ready":true,"state":"ready","message":"Proxy /v1/models is answering; authentication was not checked.","checks":{"proxyModels":true,"codexAuth":"unknown"}}`,
		},
		"success: proxy-down state matches wire oracle": {
			state:      "proxy-down",
			wantObject: `{"ready":false,"state":"proxy-down","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy.","checks":{"proxyModels":false,"codexAuth":"unknown"}}`,
		},
		"error: unknown state fails closed as proxy-down": {
			state:      "auth-missing",
			wantObject: `{"ready":false,"state":"proxy-down","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy.","checks":{"proxyModels":false,"codexAuth":"unknown"}}`,
		},
		"error: empty state fails closed as proxy-down": {
			state:      "",
			wantObject: `{"ready":false,"state":"proxy-down","message":"Proxy /v1/models is unavailable; shadow mode does not start a proxy.","checks":{"proxyModels":false,"codexAuth":"unknown"}}`,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(shadowHealthHandler(t, func() string { return tt.state }))
			defer srv.Close()

			status, hdr, body := request(t, srv.Client(), http.MethodGet, srv.URL+"/healthz", "", nil)
			equal(t, http.StatusOK, status)
			equal(t, "application/json", hdr.Get("Content-Type"))
			if strings.HasSuffix(body, "\n") {
				t.Errorf("/healthz body has trailing newline: %q", body)
			}

			doc, err := jsonx.DecodeWire([]byte(body))
			if err != nil {
				t.Fatalf("DecodeWire: %v (body=%q)", err, body)
			}
			if diff := gocmp.Diff(expectedOuterOrder, wireMemberNames(doc)); diff != "" {
				t.Errorf("outer member order mismatch (-want +got):\n%s", diff)
			}

			codexVal, ok := wireMemberValue(doc, "codexReadiness")
			if !ok {
				t.Fatal("missing codexReadiness member")
			}
			if diff := gocmp.Diff(expectedCodexOrder, wireMemberNames(codexVal)); diff != "" {
				t.Errorf("codexReadiness member order mismatch (-want +got):\n%s", diff)
			}
			checksVal, ok := wireMemberValue(codexVal, "checks")
			if !ok {
				t.Fatal("missing codexReadiness.checks member")
			}
			if diff := gocmp.Diff(expectedChecksOrder, wireMemberNames(checksVal)); diff != "" {
				t.Errorf("codexReadiness.checks member order mismatch (-want +got):\n%s", diff)
			}

			encodedCodex, err := jsonx.EncodeWire(codexVal)
			if err != nil {
				t.Fatalf("EncodeWire: %v", err)
			}
			if diff := gocmp.Diff(tt.wantObject, string(encodedCodex)); diff != "" {
				t.Errorf("codexReadiness wire mismatch (-want +got):\n%s", diff)
			}
			if !strings.Contains(body, `"codexReadiness":`+tt.wantObject) {
				t.Errorf("/healthz body is not compact or mismatched:\nwant fragment: %s\ngot body: %s", `"codexReadiness":`+tt.wantObject, body)
			}
		})
	}

	t.Run("success: dynamic transitions update /healthz from single callback", func(t *testing.T) {
		var current atomic.Value
		current.Store("checking")
		srv := httptest.NewServer(shadowHealthHandler(t, func() string { return current.Load().(string) }))
		defer srv.Close()

		for _, tc := range []struct {
			state, wantFragment string
		}{
			{"checking", `"codexReadiness":{"ready":false,"state":"checking","message":"` + shadowCheckingMsg + `","checks":{"proxyModels":null,"codexAuth":"unknown"}}`},
			{"ready", `"codexReadiness":{"ready":true,"state":"ready","message":"` + shadowReadyMsg + `","checks":{"proxyModels":true,"codexAuth":"unknown"}}`},
			{"proxy-down", `"codexReadiness":{"ready":false,"state":"proxy-down","message":"` + shadowDownMsg + `","checks":{"proxyModels":false,"codexAuth":"unknown"}}`},
		} {
			current.Store(tc.state)
			status, _, body := request(t, srv.Client(), http.MethodGet, srv.URL+"/healthz", "", nil)
			equal(t, http.StatusOK, status)
			if !strings.Contains(body, tc.wantFragment) {
				t.Errorf("state %q: /healthz body missing %s\ngot: %s", tc.state, tc.wantFragment, body)
			}
		}
	})
}

func TestWithShadowReadinessProxyAdmission(t *testing.T) {
	const grokRows = `[{"type":"model","id":"claude-grok-shadow-1","display_name":"Grok"}]`

	tests := map[string]struct {
		state        string
		method       string
		path         string
		body         string
		wantStatus   int
		wantBody     string
		wantProxy    int32
		wantAnth     int32
		wantGrok     int32
		checkCompact bool
	}{
		"success: ready admits proxy request": {
			state:      "ready",
			method:     http.MethodPost,
			path:       "/v1/messages",
			body:       `{"model":"claude-gpt-6.1-sol"}`,
			wantStatus: http.StatusNoContent,
			wantProxy:  1,
		},
		"error: checking refuses proxy request with exact 503 and no fallback": {
			state:        "checking",
			method:       http.MethodPost,
			path:         "/v1/messages",
			body:         `{"model":"claude-gpt-6.1-sol"}`,
			wantStatus:   http.StatusServiceUnavailable,
			wantBody:     `{"error":{"type":"api_error","message":"` + shadowCheckingMsg + `"}}`,
			checkCompact: true,
		},
		"error: proxy-down refuses proxy request with exact 503 and no fallback": {
			state:        "proxy-down",
			method:       http.MethodPost,
			path:         "/v1/messages",
			body:         `{"model":"claude-gpt-6.1-sol"}`,
			wantStatus:   http.StatusServiceUnavailable,
			wantBody:     `{"error":{"type":"api_error","message":"` + shadowDownMsg + `"}}`,
			checkCompact: true,
		},
		"error: unknown state fails closed as proxy-down on proxy admission": {
			state:        "unexpected-state",
			method:       http.MethodPost,
			path:         "/v1/messages",
			body:         `{"model":"claude-gpt-6.1-sol"}`,
			wantStatus:   http.StatusServiceUnavailable,
			wantBody:     `{"error":{"type":"api_error","message":"` + shadowDownMsg + `"}}`,
			checkCompact: true,
		},
		"success: anthropic route is unaffected while proxy-down": {
			state:      "proxy-down",
			method:     http.MethodPost,
			path:       "/v1/messages",
			body:       `{"model":"claude-sonnet-4-5"}`,
			wantStatus: http.StatusNoContent,
			wantAnth:   1,
		},
		"success: grok route is unaffected while checking": {
			state:      "checking",
			method:     http.MethodPost,
			path:       "/v1/messages",
			body:       `{"model":"claude-grok-shadow-1"}`,
			wantStatus: http.StatusNoContent,
			wantGrok:   1,
		},
		"success: local models endpoint is unaffected while proxy-down": {
			state:      "proxy-down",
			method:     http.MethodGet,
			path:       "/v1/models",
			wantStatus: http.StatusOK,
		},
		"success: head request is unaffected while proxy-down": {
			state:      "proxy-down",
			method:     http.MethodHead,
			path:       "/v1/messages",
			wantStatus: http.StatusOK,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var store route.Store
			store.Publish(route.NewSnapshot(policy.Resolver{}, "proxy", jsontext.Value(grokRows), []string{"grok-shadow.1"}))

			var proxyCalls, anthCalls, grokCalls atomic.Int32
			forwardCounter := func(counter *atomic.Int32, backend string) worker.Forward {
				return func(w http.ResponseWriter, _ *http.Request, _ route.Snapshot, d route.Decision, _ []byte, admit admission) (outcome.Result, error) {
					counter.Add(1)
					selected := outcome.Route{Backend: backend, EffectiveModel: d.Model}
					admit(selected, nil)
					w.WriteHeader(http.StatusNoContent)
					return outcome.Result{Route: selected, Status: http.StatusNoContent, Contacted: true}, nil
				}
			}

			baseOpts := worker.Options{
				Routes:    &store,
				Proxy:     forwardCounter(&proxyCalls, "codex"),
				Anthropic: forwardCounter(&anthCalls, "anthropic"),
				Grok:      forwardCounter(&grokCalls, "grok"),
			}
			// Keep baseOpts unmodified after WithShadowReadiness.
			shadowOpts := worker.WithShadowReadiness(baseOpts, func() string { return tt.state })
			if baseOpts.CodexReadiness != nil {
				t.Error("WithShadowReadiness mutated caller Options")
			}

			srv := httptest.NewServer(handler(t, shadowOpts))
			defer srv.Close()

			status, hdr, body := request(t, srv.Client(), tt.method, srv.URL+tt.path, tt.body, nil)
			equal(t, tt.wantStatus, status)
			if tt.checkCompact {
				equal(t, "application/json", hdr.Get("Content-Type"))
				equal(t, tt.wantBody, body)
			}
			equal(t, tt.wantProxy, proxyCalls.Load())
			equal(t, tt.wantAnth, anthCalls.Load())
			equal(t, tt.wantGrok, grokCalls.Load())
		})
	}
}
