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

package catalog_test

import (
	"net/http"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestCatalogEmptyAndRetry checks the shim reads of a refresh: which port they use, when the model list is
// asked for again, and that a refresh without a gateway ID leaves the stored catalog as it was.
func TestCatalogEmptyAndRetry(t *testing.T) {
	const (
		empty      = `{"object":"list","data":[]}`
		later      = `{"catalog":"proxy"}`
		keptFrom   = "); kept the stored catalog from " + catCLITStale + "\n"
		refusedPre = "model-gateway: catalog refresh did not write ("
	)
	ok := func(body string) catCLITReply { return catCLITReply{status: http.StatusOK, body: body} }
	refreshed := []string{"GET /healthz", "GET /v1/models", "GET /healthz"}
	retried := []string{"GET /healthz", "GET /v1/models", "GET /v1/models", "GET /healthz"}
	tests := map[string]struct {
		fresh            bool // the stored catalog is fresh instead of stale
		refresh          bool
		worker           bool // the listing answers on the worker port and the public port is a trap
		shim             func() *catCLITShim
		wantStatus       int
		wantStderr       string // {port} is the listing port
		wantStderrPrefix string
		wantStderrSuffix string
		wantRequests     []string // method and path in order; nil: not checked, empty: none
		wantProxy        []string // as wantRequests
		wantPublished    bool     // a new catalog with the one grok row replaced the stored one
	}{
		// Catches a fresh read that dials: nothing is asked of the shim or the proxy.
		"success: a fresh stored catalog is printed without a request": {
			fresh: true,
			shim:  func() *catCLITShim { return new(catCLITShim) }, wantRequests: []string{}, wantProxy: []string{},
		},
		// Catches asking for models or proxy routes after the first health read failed.
		"error: an unhealthy shim is asked for nothing else": {
			refresh: true,
			shim: func() *catCLITShim {
				return &catCLITShim{firstHealth: catCLITReply{status: http.StatusServiceUnavailable}}
			},
			wantStatus: 1, wantStderr: refusedPre + "shim /healthz on 127.0.0.1:{port} returned 503" + keptFrom,
			wantRequests: []string{"GET /healthz"}, wantProxy: []string{},
		},
		// Catches a refusal without its reason: the transport error is named after the port, and the reason
		// between the parentheses is not empty.
		"error: a health read without an answer names the port": {
			refresh:          true,
			shim:             func() *catCLITShim { return &catCLITShim{firstHealth: catCLITReply{hangUp: true}} },
			wantStatus:       1,
			wantStderrPrefix: refusedPre + "shim is not answering /healthz on 127.0.0.1:{port} (", wantStderrSuffix: ")" + keptFrom,
			wantRequests: []string{"GET /healthz"},
		},
		// Catches reading the shim on the public port when a worker port is configured.
		"error: the health read uses the configured worker port": {
			refresh: true, worker: true,
			shim: func() *catCLITShim {
				return &catCLITShim{firstHealth: catCLITReply{status: http.StatusServiceUnavailable}}
			},
			wantStatus: 1, wantStderr: refusedPre + "shim /healthz on 127.0.0.1:{port} returned 503" + keptFrom,
			wantRequests: []string{"GET /healthz"},
		},
		// Catches retrying an HTTP error: a non-200 list fails at once.
		"error: a model list that is not 200 is not retried": {
			refresh: true,
			shim: func() *catCLITShim {
				return &catCLITShim{firstHealth: ok(`{}`), models: []catCLITReply{{status: http.StatusBadGateway, body: empty}}}
			},
			wantStatus: 1, wantStderr: refusedPre + "shim /v1/models returned 502" + keptFrom,
			wantRequests: []string{"GET /healthz", "GET /v1/models"},
		},
		// Catches giving up on the first empty list.
		"success: an empty model list is asked for once more": {
			refresh: true,
			shim: func() *catCLITShim {
				return &catCLITShim{firstHealth: ok(`{}`), models: []catCLITReply{ok(empty), ok(catCLITListing("claude-grok-build"))}, laterHealth: ok(later)}
			},
			wantRequests: retried, wantPublished: true,
		},
		// Catches deciding emptiness before the rows without a string ID are dropped.
		"success: a list of rows without a string ID counts as empty": {
			refresh: true,
			shim: func() *catCLITShim {
				return &catCLITShim{firstHealth: ok(`{}`), models: []catCLITReply{ok(`{"data":[{"id":7},{"name":"x"}]}`), ok(catCLITListing("claude-grok-build"))}, laterHealth: ok(later)}
			},
			wantRequests: retried, wantPublished: true,
		},
		// Catches asking a third time, and publishing an empty list with a new timestamp.
		"error: a list that stays empty is refused after one retry": {
			refresh: true,
			shim: func() *catCLITShim {
				return &catCLITShim{firstHealth: ok(`{}`), models: []catCLITReply{ok(empty)}, laterHealth: ok(later)}
			},
			wantStatus: 1, wantStderr: refusedPre + "shim advertised 0 model(s), none of them a gateway id" + keptFrom,
			wantRequests: retried,
		},
		// Catches publishing a list with no gateway ID, which would freshen the stored timestamp.
		"error: a list without a gateway ID keeps the stored catalog": {
			refresh: true,
			shim: func() *catCLITShim {
				return &catCLITShim{firstHealth: ok(`{}`), models: []catCLITReply{ok(catCLITListing("claude-opus-5-5", "gpt-5"))}, laterHealth: ok(later)}
			},
			wantStatus: 1, wantStderr: refusedPre + "shim advertised 2 model(s), none of them a gateway id" + keptFrom,
			wantRequests: refreshed,
		},
		// Catches counting rows that have no string ID in the refusal.
		"error: rows without a string ID are not counted": {
			refresh: true,
			shim: func() *catCLITShim {
				return &catCLITShim{firstHealth: ok(`{}`), models: []catCLITReply{ok(`{"data":[{"id":7},{"id":"claude-opus-5-5"},{"name":"x"},null]}`)}, laterHealth: ok(later)}
			},
			wantStatus: 1, wantStderr: refusedPre + "shim advertised 1 model(s), none of them a gateway id" + keptFrom,
			wantRequests: refreshed,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := catCLITNewHome(t)
			shim := tc.shim()
			var port int
			var proxy, public *catCLITShim
			if tc.worker {
				port, proxy, public = catCLITServeWorker(t, h, shim)
			} else {
				port, proxy = catCLITServe(t, h, shim)
			}
			updatedAt := catCLITStale
			if tc.fresh {
				updatedAt = catCLITNow()
			}
			rel := filepath.Join("state", "catalog.json")
			stored := catCLITDoc("4", updatedAt, `{"grok":{"ready":false,"state":"auth-missing","message":"stored"}}`, "null", "["+catCLITAlphaRow+"]")
			h.mustWrite(t, rel, stored, 0o600)

			got := catCLITRun(t, h, true, tc.refresh)

			if got.status != tc.wantStatus {
				t.Errorf("status = %d, want %d; stderr %q", got.status, tc.wantStatus, got.stderr)
			}
			catCLITCheckStderr(t, catCLITExpand(tc.wantStderr, port, "", ""), catCLITExpand(tc.wantStderrPrefix, port, "", ""), tc.wantStderrSuffix, got.stderr)
			catCLITCheckRequests(t, "listing", tc.wantRequests, shim)
			catCLITCheckRequests(t, "proxy", tc.wantProxy, proxy)
			if public != nil {
				if seen := public.seen(); len(seen) != 0 {
					t.Errorf("the public port was asked %v while a worker port is configured", seen)
				}
			}
			data, _, exists := h.read(t, rel)
			if !exists {
				t.Fatal("the catalog file is gone")
			}
			if !tc.wantPublished {
				if diff := gocmp.Diff(stored, string(data)); diff != "" {
					t.Errorf("stored catalog changed (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(stored+"\n", got.stdout); diff != "" {
					t.Errorf("stdout (-want +got):\n%s", diff)
				}
				return
			}
			if diff := gocmp.Diff([]string{catCLITBuildRow}, catCLITElements(t, catCLITField(t, catCLITMembers(t, data), "models"))); diff != "" {
				t.Errorf("published models (-want +got):\n%s", diff)
			}
		})
	}
}
