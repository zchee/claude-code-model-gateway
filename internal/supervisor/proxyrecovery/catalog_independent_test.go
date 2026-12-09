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

package proxyrecovery_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/proxyrecovery"
)

func TestCatalogIndependentRecovery(t *testing.T) {
	tests := map[string]struct{ rounds int }{
		"success: stalled listing does not restart proxy": {rounds: 3},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			const listingBudget = 2 * time.Second
			const intro, ending = "data: start\n\n", "data: [DONE]\n\n"
			var mu sync.Mutex
			type exchange struct{ method, target, connection string }
			var wire []exchange
			release := make(chan struct{})
			finish := sync.OnceFunc(func() { close(release) })
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				wire = append(wire, exchange{r.Method, r.URL.RequestURI(), r.RemoteAddr})
				mu.Unlock()
				switch r.URL.Path {
				case "/healthz":
					_, _ = io.WriteString(w, `{"ok":true}`)
				case "/v1/models":
					select {
					case <-r.Context().Done():
					case <-release:
						_, _ = io.WriteString(w, `{"data":[]}`)
					}
				case "/v1/messages":
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, intro)
					w.(http.Flusher).Flush()
					select {
					case <-r.Context().Done():
					case <-release:
						_, _ = io.WriteString(w, ending)
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			defer finish()
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			do := func(ctx context.Context, method, path string) (*http.Response, error) {
				req, err := http.NewRequestWithContext(ctx, method, server.URL+path, nil)
				if err != nil {
					return nil, err
				}
				return server.Client().Do(req)
			}
			listingCtx, cancelListing := context.WithTimeout(ctx, listingBudget)
			listing, err := do(listingCtx, http.MethodGet, "/v1/models?readiness=1")
			cancelListing()
			if listing != nil {
				_ = listing.Body.Close()
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("separate listing request did not miss its budget: %v", err)
			}
			stream, err := do(ctx, http.MethodPost, "/v1/messages")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = stream.Body.Close() }()
			if stream.StatusCode != http.StatusOK {
				t.Fatalf("request held in flight returned HTTP %d, want HTTP %d", stream.StatusCode, http.StatusOK)
			}
			prefix := make([]byte, len(intro))
			if _, err := io.ReadFull(stream.Body, prefix); err != nil || string(prefix) != intro {
				t.Fatalf("start of request held in flight = %q, %v", prefix, err)
			}

			var starts, stops int
			var logs []string
			port := uint16(server.Listener.Addr().(*net.TCPAddr).Port)
			monitor, err := proxyrecovery.New(proxyrecovery.Options{
				Managed: true, Port: port, Now: time.Now, Probe: proxyrecovery.ModelsProbe(port),
				Listening:    func(context.Context) (bool, error) { return true, nil },
				BinaryExists: func() bool { return true },
				Resolve: func(context.Context) (ownership.Owner, error) {
					return ownership.Owner{Class: ownership.Ours, PID: 1}, nil
				},
				Recorded:    func(context.Context, int) (procinfo.Record, error) { return procinfo.Record{PID: 1}, nil },
				StopOwned:   func(context.Context, procinfo.Record) error { stops++; return errors.New("fixture does not signal") },
				WaitRelease: func(context.Context) bool { return true },
				Start: func(context.Context) (proxyrecovery.Child, error) {
					starts++
					return proxyrecovery.Child{}, errors.New("fixture does not start a replacement")
				},
				Log: func(line string) { logs = append(logs, line) },
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				stopCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
				defer cancel()
				if err := monitor.Stop(stopCtx); err != nil {
					t.Error(err)
				}
			}()
			for i := range tt.rounds {
				result, err := monitor.Recover(ctx)
				if err != nil {
					t.Fatalf("recovery %d did not finish: %v", i+1, err)
				}
				if result.State != proxyrecovery.Healthy {
					t.Errorf("recovery %d = %s, want healthy while listing stalls", i+1, result.State)
				}
			}
			if starts != 0 || stops != 0 || len(logs) != 0 {
				t.Errorf("healthy proxy: starts=%d stops=%d guardian lines=%q; want none", starts, stops, logs)
			}
			mu.Lock()
			var targets []string
			connections := make(map[string]bool)
			for _, req := range wire {
				targets = append(targets, req.method+" "+req.target)
				if req.target == "/healthz" {
					connections[req.connection] = true
				}
			}
			mu.Unlock()
			want := []string{"GET /v1/models?readiness=1", "POST /v1/messages"}
			for range tt.rounds {
				want = append(want, "GET /healthz")
			}
			if diff := gocmp.Diff(want, targets); diff != "" || len(connections) != tt.rounds {
				t.Errorf("wire requests (-want +got):\n%s\nhealth connections: %v", diff, connections)
			}
			finish()
			suffix, err := io.ReadAll(stream.Body)
			if err != nil || string(suffix) != ending {
				t.Errorf("original request returned HTTP %d, final bytes %q (%v); want HTTP 200 and %q", stream.StatusCode, suffix, err, ending)
			}
		})
	}
}
