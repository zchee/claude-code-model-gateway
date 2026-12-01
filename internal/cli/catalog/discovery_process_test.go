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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestDiscoveryCallerPolicy checks the order in which a catalog refresh decides whether to write Claude
// Code's discovery cache (shadow mode, then the shim's stand-in catalog, then the effective wiring) and what
// it logs for each outcome.
func TestDiscoveryCallerPolicy(t *testing.T) {
	const (
		shadowKey  = "MODEL_GATEWAY_SHADOW"
		keptFall   = "discovery cache: kept; the shim is serving its fallback catalog (proxy unreachable)\n"
		keptJSON   = "discovery cache: kept; the shim is serving its models.json catalog (proxy unreachable)\n"
		wrote      = "discovery cache: wrote 1 models\n"
		seededRows = `{"baseUrl":"http://seed.invalid","fetchedAt":1,"models":[{"id":"claude-seeded","display_name":"Seeded"}]}` + "\n"
		liveRows   = `[{"id":"claude-grok-build","display_name":"Grok build live"}]`
	)
	ok := func(body string) catCLITReply { return catCLITReply{status: http.StatusOK, body: body} }
	fallback := ok(`{"catalog":"fallback"}`)
	proxied := ok(`{"catalog":"proxy"}`)
	// The command must not take the switch from the process: every row starts without it there. Each row's
	// Environ carries the opposite of what its Lookup says, so reading the wrong source changes the outcome.
	t.Setenv(shadowKey, "")
	if err := os.Unsetenv(shadowKey); err != nil {
		t.Fatalf("unset %s: %v", shadowKey, err)
	}

	tests := map[string]struct {
		later         catCLITReply
		url           string // "default", "foreign", "legacy", "oversized" or "" for no wiring
		shadow        string
		shadowSet     bool
		processShadow bool
		seed          bool // an existing nonempty discovery cache, in a directory without private staging
		worker        bool
		wantListing   []string // the listing port's requests; nil: not checked
		twice         bool     // run the refresh twice; the expectations are the second run's
		wantStatus    int
		wantStderr    string
		wantContains  string // with wantStatus 1: the refusal names the lookup error
		wantCache     string // "absent", "seeded" or "written"
	}{
		// Catches skipping the notice when the wiring is foreign: the stand-in is decided before the URL. The
		// existing cache keeps its bytes and mode.
		"success: a stand-in catalog with a foreign URL logs the kept notice": {
			later: fallback, url: "foreign", seed: true, wantStderr: keptFall, wantCache: "seeded",
		},
		// Catches reading the effective URL before the stand-in: its lookup error never surfaces.
		"success: a stand-in catalog with a failing wiring lookup logs the kept notice": {
			later: fallback, url: "oversized", seed: true, wantStderr: keptFall, wantCache: "seeded",
		},
		// Catches recognizing only one of the two stand-in sources, or deleting the cache it keeps.
		"success: a models.json stand-in on a wired home logs the kept notice": {
			later: ok(`{"catalog":"models.json"}`), url: "default", seed: true, wantStderr: keptJSON, wantCache: "seeded",
		},
		// Catches evaluating the stand-in before shadow mode: no notice, the cache bytes and mode unchanged.
		"success: shadow mode skips before the stand-in source is evaluated": {
			later: fallback, url: "default", shadow: "1", shadowSet: true, seed: true, wantCache: "seeded",
		},
		// Catches reading the effective URL before shadow mode: its lookup error never surfaces.
		"success: shadow mode skips before the effective URL is read": {
			later: proxied, url: "oversized", shadow: "1", shadowSet: true, wantCache: "absent",
		},
		// Catches treating any nonempty value as shadow mode.
		"success: a shadow value of true is ordinary mode": {
			later: fallback, url: "default", shadow: "true", shadowSet: true, wantStderr: keptFall, wantCache: "absent",
		},
		// Catches trimming the value before it is compared.
		"success: a shadow value of 1 with a leading space is ordinary mode": {
			later: fallback, url: "default", shadow: " 1", shadowSet: true, wantStderr: keptFall, wantCache: "absent",
		},
		// Catches comparing a prefix of the value.
		"success: a shadow value of 10 is ordinary mode": {
			later: fallback, url: "default", shadow: "10", shadowSet: true, wantStderr: keptFall, wantCache: "absent",
		},
		// Catches reading the process environment or Environ: only the command context's Lookup says shadow
		// mode is on, and a wired home with a live catalog would otherwise be written.
		"success: the shadow switch is read through the command context": {
			later: proxied, url: "default", shadow: "1", shadowSet: true, wantCache: "absent",
		},
		// Catches reading the process environment or Environ: they say shadow mode is on, Lookup does not.
		"success: a shadow switch only in the process environment is ordinary mode": {
			later: fallback, url: "default", processShadow: true, wantStderr: keptFall, wantCache: "absent",
		},
		// Catches swallowing the lookup error as "not wired": the refresh fails and nothing is published.
		"error: an effective URL lookup error fails the refresh": {
			later: proxied, url: "oversized", wantStatus: 1, wantContains: "file exceeds snapshot size limit", wantCache: "absent",
		},
		// Catches logging, or writing, for a foreign URL: the skip is silent.
		"success: a foreign URL skips without a log line": {
			later: proxied, url: "foreign", wantCache: "absent",
		},
		// Catches accepting the retired compatibility URL as wired.
		"success: the legacy compatibility URL is not wired": {
			later: proxied, url: "legacy", wantCache: "absent",
		},
		// Catches requiring a catalog source: an older shim without one is eligible.
		"success: a health answer without a catalog source is eligible": {
			later: ok(`{"status":"ok"}`), url: "default", wantStderr: wrote, wantCache: "written",
		},
		// Catches failing the refresh on a second health answer that does not parse: the source is unknown.
		"success: an unparseable second health answer is an unknown source": {
			later: ok(`not json`), url: "default", wantStderr: wrote, wantCache: "written",
		},
		// Catches failing the refresh when the second health read gets no answer: the source is unknown.
		"success: an unanswered second health read is an unknown source": {
			later: catCLITReply{hangUp: true}, url: "default", wantStderr: wrote, wantCache: "written",
		},
		// Catches discarding the second health body because of its status.
		"success: a 503 second health answer with a stand-in source still keeps the cache": {
			later: catCLITReply{status: http.StatusServiceUnavailable, body: `{"catalog":"fallback"}`}, url: "default", wantStderr: keptFall, wantCache: "absent",
		},
		// Catches writing the worker port into the cache or reading the shim on the public port: both health
		// reads and the listing go to the worker port.
		"success: a worker port override lists on the worker port and wires the public URL": {
			later: proxied, url: "default", worker: true, wantStderr: wrote, wantCache: "written",
			wantListing: []string{"GET /healthz", "GET /v1/models", "GET /healthz"},
		},
		// Catches forcing the discovery write on --refresh, or rewriting identical bytes: an unchanged refresh
		// keeps the same file, its bytes and its fetchedAt.
		"success: a second refresh with the same rows leaves the cache unchanged": {
			later: proxied, url: "default", twice: true, wantStderr: "discovery cache: unchanged\n", wantCache: "written",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := catCLITNewHome(t)
			listing := catCLITHealthy(catCLITBuildListing, tc.later)
			var public *catCLITShim
			if tc.worker {
				_, _, public = catCLITServeWorker(t, h, listing)
			} else {
				catCLITServe(t, h, listing)
			}
			defaultURL := "http://127.0.0.1:" + h.env["CODEX_GATEWAY_PORT"]
			switch tc.url {
			case "default":
				h.wire(t, defaultURL)
			case "foreign":
				h.wire(t, "https://gateway.invalid")
			case "legacy":
				h.wire(t, "http://api.anthropic.com")
			case "oversized":
				h.oversize(t)
			}
			if tc.shadowSet {
				h.env[shadowKey] = tc.shadow
			}
			if tc.shadowSet && tc.shadow == "1" {
				h.environ[shadowKey] = "0"
			} else {
				h.environ[shadowKey] = "1"
			}
			if tc.processShadow {
				t.Setenv(shadowKey, "1")
			}
			cache := filepath.Join("claude", "cache", "gateway-models.json")
			if tc.seed {
				h.mustWrite(t, cache, seededRows, 0o640)
			}

			var first []byte
			var firstInfo os.FileInfo
			if tc.twice {
				if got := catCLITRun(t, h, true, true); got.status != 0 || got.stderr != wrote {
					t.Fatalf("first refresh: status %d, stderr %q; want 0 and %q", got.status, got.stderr, wrote)
				}
				var exists bool
				if first, firstInfo, exists = h.read(t, cache); !exists {
					t.Fatal("the first refresh wrote no discovery cache")
				}
			}
			got := catCLITRun(t, h, true, true)

			if got.status != tc.wantStatus {
				t.Errorf("status = %d, want %d; stderr %q", got.status, tc.wantStatus, got.stderr)
			}
			_, _, published := h.read(t, filepath.Join("state", "catalog.json"))
			if tc.wantStatus == 0 {
				if diff := gocmp.Diff(tc.wantStderr, got.stderr); diff != "" {
					t.Errorf("stderr (-want +got):\n%s", diff)
				}
				if !published {
					t.Error("the catalog was not published")
				}
			} else {
				if !strings.HasPrefix(got.stderr, "model-gateway: no catalog available yet (") || !strings.HasSuffix(got.stderr, ")\n") || !strings.Contains(got.stderr, tc.wantContains) {
					t.Errorf("stderr = %q, want the no-catalog refusal naming %q", got.stderr, tc.wantContains)
				}
				if got.stdout != "" || published {
					t.Errorf("stdout = %q, published = %t; want nothing printed or published", got.stdout, published)
				}
			}
			if public != nil {
				catCLITCheckRequests(t, "public port", []string{}, public)
			}
			catCLITCheckRequests(t, "listing", tc.wantListing, listing)

			data, info, exists := h.read(t, cache)
			switch tc.wantCache {
			case "absent":
				if exists {
					t.Errorf("a discovery cache was written: %q", data)
				}
			case "seeded":
				if !exists {
					t.Fatal("the seeded discovery cache is gone")
				}
				if string(data) != seededRows || info.Mode().Perm() != 0o640 {
					t.Errorf("seeded cache changed: mode %v, bytes %q", info.Mode().Perm(), data)
				}
			case "written":
				if !exists {
					t.Fatal("no discovery cache was written")
				}
				doc := catCLITMembers(t, data)
				if diff := gocmp.Diff([]string{"baseUrl", "fetchedAt", "models"}, catCLITNames(doc)); diff != "" {
					t.Errorf("discovery members (-want +got):\n%s", diff)
				}
				if got := catCLITField(t, doc, "baseUrl"); got != strconv.Quote(defaultURL) {
					t.Errorf("baseUrl = %s, want %q", got, defaultURL)
				}
				if _, err := strconv.ParseInt(catCLITField(t, doc, "fetchedAt"), 10, 64); err != nil {
					t.Errorf("fetchedAt is not a Unix millisecond count: %v", err)
				}
				if diff := gocmp.Diff(liveRows, catCLITField(t, doc, "models")); diff != "" {
					t.Errorf("discovery models (-want +got):\n%s", diff)
				}
				if tc.twice {
					if diff := gocmp.Diff(string(first), string(data)); diff != "" {
						t.Errorf("an unchanged refresh rewrote the cache (-first +second):\n%s", diff)
					}
					if !os.SameFile(firstInfo, info) {
						t.Error("an unchanged refresh replaced the cache file with identical bytes")
					}
				}
			}
		})
	}

	// Rows that call the exported Refresh without Run. Refresh makes no health read before the models, so a
	// first health answer of 503 is never seen; its health read comes after the models.
	direct := map[string]struct {
		listing      string
		wantErr      string // the exact refusal; "" for a published document
		wantRequests []string
	}{
		// Catches an exported Refresh that is not implemented, or one that repeats Run's health check before
		// the models: it publishes and returns the published document.
		"success: Refresh publishes and returns the document without a health read before the models": {
			listing:      catCLITBuildListing,
			wantRequests: []string{"GET /v1/models", "GET /healthz"},
		},
		// Catches a Refresh that returns a refusal before its health read, or publishes without a gateway ID.
		"error: Refresh returns the routing refusal after its health read": {
			listing:      catCLITListing("claude-opus-5-5"),
			wantErr:      "shim advertised 1 model(s), none of them a gateway id",
			wantRequests: []string{"GET /v1/models", "GET /healthz"},
		},
	}
	for name, tc := range direct {
		t.Run(name, func(t *testing.T) {
			h := catCLITNewHome(t)
			listing := catCLITHealthy(tc.listing, proxied)
			listing.firstHealth = catCLITReply{status: http.StatusServiceUnavailable, body: `{"status":"starting"}`}
			catCLITServe(t, h, listing)
			h.environ[shadowKey] = "1"

			value, stdout, stderr, err := catCLITRefresh(t, h)

			catCLITCheckRequests(t, "listing", tc.wantRequests, listing)
			if stdout != "" || stderr != "" {
				t.Errorf("Refresh wrote stdout %q, stderr %q on an unwired home; want nothing", stdout, stderr)
			}
			data, _, published := h.read(t, filepath.Join("state", "catalog.json"))
			if tc.wantErr != "" {
				if err == nil || err.Error() != tc.wantErr {
					t.Errorf("Refresh error = %v, want %q", err, tc.wantErr)
				}
				if published {
					t.Error("Refresh published a catalog; want none")
				}
				return
			}
			if err != nil {
				t.Fatalf("Refresh error = %v, want nil", err)
			}
			if !published {
				t.Fatal("Refresh published no catalog")
			}
			if diff := gocmp.Diff(catCLITCompact(t, data), catCLITCompact(t, value)); diff != "" {
				t.Errorf("the returned document is not the published one (-published +returned):\n%s", diff)
			}
			if diff := gocmp.Diff([]string{catCLITBuildRow}, catCLITElements(t, catCLITField(t, catCLITMembers(t, data), "models"))); diff != "" {
				t.Errorf("published models (-want +got):\n%s", diff)
			}
		})
	}
}
