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

package readiness_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/readiness"
)

func TestSlowListingDiagnostic(t *testing.T) {
	tests := map[string]struct{ catalog, health string }{
		"error: codex still needs its listing": {catalog: "/v1/models", health: "/healthz"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			binary := filepath.Join(home, "claude-code-proxy")
			if err := os.WriteFile(binary, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			requests := make(chan string, 8)
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case requests <- r.Method + " " + r.URL.RequestURI():
				case <-r.Context().Done():
					return
				}
				switch r.URL.Path {
				case tt.health:
					_, _ = io.WriteString(w, `{"ok":true}`)
				case tt.catalog:
					select {
					case <-release:
						_, _ = io.WriteString(w, `{"data":[]}`)
					case <-r.Context().Done():
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			defer close(release)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+tt.health, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := server.Client().Do(request)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil || resp.StatusCode != http.StatusOK || string(body) != `{"ok":true}` {
				t.Fatalf("fixture liveness: HTTP %d, %q, %v", resp.StatusCode, body, err)
			}
			started := time.Now()
			checks := readiness.ProbeProxyAndAuth(ctx, readiness.ProxyAuthProbe{
				ProxyBinary: binary, ProxyModelsURL: server.URL + tt.catalog,
				RunAuthStatus: func(context.Context, string, []string) ([]byte, []byte, error) {
					return []byte(`{"account":"fixture"}`), nil, nil
				},
			})
			if took := time.Since(started); took < 1800*time.Millisecond || took >= 5*time.Second {
				t.Errorf("listing refused after %v, want the two-second budget", took)
			}
			var wire []string
			for len(requests) > 0 {
				wire = append(wire, <-requests)
			}
			if diff := gocmp.Diff([]string{"GET /healthz", "GET /v1/models"}, wire); diff != "" {
				t.Errorf("wire requests (-want +got):\n%s", diff)
			}
			logs := filepath.Join(home, "logs")
			now := time.Now()
			checks.CheckedAt = now
			got := readiness.HealthzCodexReadiness(&checks, readiness.HealthInfo{OK: true, Version: "1.2.3"}, now,
				readiness.CodexReadinessOptions{InstalledVersion: "1.2.3", LogsDir: logs})
			if got.Ready || got.State != "proxy-down" || !checks.ProxyBinary || checks.ProxyModels || !checks.CodexAuth {
				t.Errorf("listing timeout with otherwise ready proxy and shim: %+v (checks %+v)", got, checks)
			}
			want := "Codex dispatch refused: claude-code-proxy did not list its models on /v1/models within 2 s. " +
				"The running shim supervisor restarts the proxy with bounded backoff only when its /healthz stops answering, so a listing slowed by a live model catalog (LM Studio, Ollama Cloud) clears without a restart once the catalog answers; check " +
				filepath.Join(logs, "guardian.log") + " if /healthz is down too. No Anthropic fallback was used."
			if diff := gocmp.Diff(want, got.Message); diff != "" {
				t.Errorf("dispatch refusal (-want +got):\n%s", diff)
			}
		})
	}
}
