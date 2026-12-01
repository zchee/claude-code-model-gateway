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
	"encoding/json/jsontext"
	"io/fs"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestCatalogStoredAndRefresh checks which stored or refreshed document the command prints, on which stream,
// and with which exit status, and when a stored catalog is old enough to refresh.
func TestCatalogStoredAndRefresh(t *testing.T) {
	const (
		// A stored document with a member the source never writes, at the top level and in a row.
		freshCompact = `{"schemaVersion":4,"source":"model-gateway","updatedAt":"{now}","writtenBy":"0.9.0","providers":{"grok":{"ready":false,"state":"auth-missing","message":"stored"}},"codexReadiness":null,"models":[{"slug":"grok-build","id":"claude-grok-build","label":"Grok build","provider":"grok","note":"kept"}],"futureField":{"a":[1,true]}}`
		freshPretty  = `{
  "schemaVersion": 4,
  "source": "model-gateway",
  "updatedAt": "{now}",
  "writtenBy": "0.9.0",
  "providers": {
    "grok": {
      "ready": false,
      "state": "auth-missing",
      "message": "stored"
    }
  },
  "codexReadiness": null,
  "models": [
    {
      "slug": "grok-build",
      "id": "claude-grok-build",
      "label": "Grok build",
      "provider": "grok",
      "note": "kept"
    }
  ],
  "futureField": {
    "a": [
      1,
      true
    ]
  }
}
`
		staleCompact     = `{"schemaVersion":4,"source":"model-gateway","updatedAt":"` + catCLITStale + `","writtenBy":"0.9.0","providers":{},"codexReadiness":null,"models":[]}`
		noTimestamp      = `{"schemaVersion":4,"source":"model-gateway","models":[]}`
		invalidTimestamp = `{"schemaVersion":4,"source":"model-gateway","updatedAt":"not a date","models":[]}`
		unhealthy        = "shim /healthz on 127.0.0.1:{port} returned 503"
		noGatewayID      = "shim advertised 1 model(s), none of them a gateway id"
	)
	refused := func() *catCLITShim {
		return &catCLITShim{firstHealth: catCLITReply{status: http.StatusServiceUnavailable, body: `{"status":"starting"}`}}
	}
	idle := func() *catCLITShim { return new(catCLITShim) }
	healthy := func(listing string) func() *catCLITShim {
		return func() *catCLITShim {
			return catCLITHealthy(listing, catCLITReply{status: http.StatusOK, body: `{"catalog":"proxy"}`})
		}
	}
	tests := map[string]struct {
		stored        string
		jsonOut       bool
		refresh       bool
		listing       func() *catCLITShim
		wired         bool
		wantStatus    int
		wantStdout    string
		wantStderr    string
		wantCatalog   string // "unchanged", "absent" or "published"
		wantNoRequest bool
		wantDiscovery bool // a discovery cache with one row for the default URL exists afterwards
	}{
		// Catches printing the stored bytes as read, or pretty, under --json: one compact document and LF.
		"success: a fresh stored catalog is printed compact under --json": {
			stored: freshPretty, jsonOut: true, listing: idle,
			wantStdout: freshCompact + "\n", wantCatalog: "unchanged", wantNoRequest: true,
		},
		// Catches compact output without --json: the document goes through the log, two-space pretty with LF.
		"success: a fresh stored catalog is printed pretty without --json": {
			stored: freshCompact, listing: idle,
			wantStdout: freshPretty, wantCatalog: "unchanged", wantNoRequest: true,
		},
		// Catches an explicit refresh that fails quietly: status 1, the reason on stderr, the stored document
		// still on stdout.
		"error: a refused explicit refresh prints the stored catalog and fails": {
			stored: freshCompact, jsonOut: true, refresh: true, listing: refused,
			wantStatus: 1, wantStdout: freshCompact + "\n",
			wantStderr:  "model-gateway: catalog refresh did not write (" + unhealthy + "); kept the stored catalog from {now}\n",
			wantCatalog: "unchanged",
		},
		// Catches failing an implicit refresh: a stale catalog whose refresh is refused still exits 0.
		"success: a refused implicit refresh of a stale catalog exits 0": {
			stored: staleCompact, jsonOut: true, listing: refused,
			wantStdout:  staleCompact + "\n",
			wantStderr:  "model-gateway: catalog refresh did not write (" + unhealthy + "); kept the stored catalog from " + catCLITStale + "\n",
			wantCatalog: "unchanged",
		},
		// Catches writing anything to stdout under --json when there is no document.
		"error: without a stored catalog a refused refresh leaves stdout empty": {
			jsonOut: true, listing: refused,
			wantStatus:  1,
			wantStderr:  "model-gateway: no catalog available yet (" + unhealthy + ")\n",
			wantCatalog: "absent",
		},
		// Catches dropping log lines written before the failure: without --json they stay on stdout. The
		// discovery cache the line reports must exist.
		"error: without a stored catalog earlier log lines stay on stdout": {
			listing: healthy(catCLITListing("claude-opus-5-5")), wired: true,
			wantStatus: 1, wantStdout: "discovery cache: wrote 1 models\n",
			wantStderr:  "model-gateway: no catalog available yet (" + noGatewayID + ")\n",
			wantCatalog: "absent", wantDiscovery: true,
		},
		// Catches keeping log lines on stdout under --json: stdout stays empty and the log moves to stderr.
		// The discovery cache the line reports must exist.
		"error: without a stored catalog --json moves earlier log lines to stderr": {
			jsonOut: true,
			listing: healthy(catCLITListing("claude-opus-5-5")), wired: true,
			wantStatus:  1,
			wantStderr:  "discovery cache: wrote 1 models\nmodel-gateway: no catalog available yet (" + noGatewayID + ")\n",
			wantCatalog: "absent", wantDiscovery: true,
		},
		// Catches treating an unparseable file as a stored document.
		"error: a stored catalog that does not parse counts as none": {
			stored: "{not json", jsonOut: true, listing: refused,
			wantStatus:  1,
			wantStderr:  "model-gateway: no catalog available yet (" + unhealthy + ")\n",
			wantCatalog: "unchanged",
		},
		// Catches inventing a time for the refusal notice when the stored document has none.
		"error: a stored catalog without updatedAt is kept from an unknown time": {
			stored: noTimestamp, jsonOut: true, refresh: true, listing: refused,
			wantStatus: 1, wantStdout: noTimestamp + "\n",
			wantStderr:  "model-gateway: catalog refresh did not write (" + unhealthy + "); kept the stored catalog from an unknown time\n",
			wantCatalog: "unchanged",
		},
		// Catches treating an unparseable nonempty date as old: its age is not a number, so it stays until an
		// explicit refresh.
		"success: an invalid nonempty updatedAt is not stale": {
			stored: invalidTimestamp, jsonOut: true, listing: idle,
			wantStdout: invalidTimestamp + "\n", wantCatalog: "unchanged", wantNoRequest: true,
		},
		// Catches a document that is not published privately, is not laid out exactly as the source writes it,
		// carries an impossible timestamp, or is printed differently from what was written.
		"success: the first refresh publishes a private catalog and prints it": {
			jsonOut: true, listing: healthy(catCLITListing("claude-grok-build")),
			wantCatalog: "published",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := catCLITNewHome(t)
			listing := tc.listing()
			port, proxy := catCLITServe(t, h, listing)
			if tc.wired {
				h.wire(t, "http://127.0.0.1:"+h.env["CODEX_GATEWAY_PORT"])
			}
			now := catCLITNow()
			rel := filepath.Join("state", "catalog.json")
			stored := catCLITExpand(tc.stored, port, now, "")
			if tc.stored != "" {
				h.mustWrite(t, rel, stored, 0o600)
			}

			before := time.Now()
			var got catCLITOutcome
			if tc.wantCatalog == "published" {
				// The published row checks the modes of the catalog and the state directory the command creates.
				catCLITUnmasked(func() { got = catCLITRun(t, h, tc.jsonOut, tc.refresh) })
			} else {
				got = catCLITRun(t, h, tc.jsonOut, tc.refresh)
			}
			after := time.Now()

			if got.status != tc.wantStatus {
				t.Errorf("status = %d, want %d", got.status, tc.wantStatus)
			}
			if diff := gocmp.Diff(catCLITExpand(tc.wantStderr, port, now, ""), got.stderr); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			if tc.wantNoRequest {
				catCLITCheckRequests(t, "listing", []string{}, listing)
				catCLITCheckRequests(t, "proxy", []string{}, proxy)
			}
			if tc.wantDiscovery {
				catCLITCheckDiscovery(t, h, "http://127.0.0.1:"+h.env["CODEX_GATEWAY_PORT"], `[{"id":"claude-opus-5-5"}]`)
			}
			data, info, exists := h.read(t, rel)
			switch tc.wantCatalog {
			case "absent":
				if exists {
					t.Errorf("a catalog was written: %q", data)
				}
			case "unchanged":
				if diff := gocmp.Diff(stored, string(data)); !exists || diff != "" {
					t.Errorf("stored catalog changed (exists %t) (-want +got):\n%s", exists, diff)
				}
			case "published":
				if !exists {
					t.Fatal("no catalog was published")
				}
				catCLITCheckPublished(t, h, data, info.Mode().Perm(), before, after)
				if diff := gocmp.Diff(catCLITCompact(t, data)+"\n", got.stdout); diff != "" {
					t.Errorf("stdout is not the published document (-want +got):\n%s", diff)
				}
				return
			}
			if diff := gocmp.Diff(catCLITExpand(tc.wantStdout, port, now, ""), got.stdout); diff != "" {
				t.Errorf("stdout (-want +got):\n%s", diff)
			}
		})
	}
}

// catCLITPublishedLayout is the published document for a one-row grok listing on an unwired home, written out
// by hand: two-space indentation, LF, the source's member order and the builder's row. {updatedAt},
// {writtenBy} and {providers} are filled from the document itself after each is checked on its own.
const catCLITPublishedLayout = `{
  "schemaVersion": 4,
  "source": "model-gateway",
  "updatedAt": "{updatedAt}",
  "writtenBy": {writtenBy},
  "providers": {providers},
  "codexReadiness": null,
  "models": [
    {
      "slug": "grok-build",
      "id": "claude-grok-build",
      "label": "Grok build",
      "provider": "grok"
    }
  ]
}
`

// catCLITTimestamp is the source's UTC ISO form with milliseconds.
var catCLITTimestamp = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z$`)

// catCLITCheckPublished checks a newly published document for a one-row grok listing on an unwired home: a
// private file in a newly created private state directory, a real timestamp taken during the run, and bytes
// equal to the hand-written layout.
func catCLITCheckPublished(t *testing.T, h *catCLITHome, data []byte, perm fs.FileMode, before, after time.Time) {
	t.Helper()
	if perm != 0o600 {
		t.Errorf("catalog mode = %v, want 0600", perm)
	}
	dir, err := h.root.Lstat("state")
	if err != nil || !dir.IsDir() {
		t.Fatalf("state directory: %v, %v", dir, err)
	}
	if got := dir.Mode().Perm(); got != 0o700 {
		t.Errorf("new state directory mode = %v, want 0700", got)
	}
	doc := catCLITMembers(t, data)
	updatedAt, err := strconv.Unquote(catCLITField(t, doc, "updatedAt"))
	if err != nil || !catCLITTimestamp.MatchString(updatedAt) {
		t.Fatalf("updatedAt = %s, want a UTC ISO timestamp with milliseconds", catCLITField(t, doc, "updatedAt"))
	}
	at, err := time.Parse("2006-01-02T15:04:05.000Z", updatedAt)
	if err != nil {
		t.Fatalf("updatedAt %q is not a real time: %v", updatedAt, err)
	}
	if at.Before(before.Truncate(time.Millisecond)) || at.After(after) {
		t.Errorf("updatedAt %s is outside the run [%s, %s]", updatedAt, before.UTC().Format(time.RFC3339Nano), after.UTC().Format(time.RFC3339Nano))
	}
	writtenBy := catCLITField(t, doc, "writtenBy")
	if !strings.HasPrefix(writtenBy, `"`) || writtenBy == `""` {
		t.Errorf("writtenBy = %s, want a nonempty string", writtenBy)
	}
	providers := jsontext.Value(catCLITField(t, doc, "providers"))
	if diff := gocmp.Diff([]string{"grok"}, catCLITNames(catCLITMembers(t, providers))); diff != "" {
		t.Errorf("provider names (-want +got):\n%s", diff)
	}
	if err := providers.Indent(jsontext.WithIndentPrefix("  "), jsontext.WithIndent("  ")); err != nil {
		t.Fatalf("indent providers: %v", err)
	}
	want := strings.NewReplacer("{updatedAt}", updatedAt, "{writtenBy}", writtenBy, "{providers}", string(providers)).Replace(catCLITPublishedLayout)
	if diff := gocmp.Diff(want, string(data)); diff != "" {
		t.Errorf("published bytes (-want +got):\n%s", diff)
	}
}

// catCLITCheckDiscovery checks that the discovery cache exists with the source's member order, the given
// base URL and exactly the given models, compacted.
func catCLITCheckDiscovery(t *testing.T, h *catCLITHome, baseURL, models string) {
	t.Helper()
	data, _, exists := h.read(t, filepath.Join("claude", "cache", "gateway-models.json"))
	if !exists {
		t.Fatal("no discovery cache was written")
	}
	doc := catCLITMembers(t, data)
	if diff := gocmp.Diff([]string{"baseUrl", "fetchedAt", "models"}, catCLITNames(doc)); diff != "" {
		t.Errorf("discovery members (-want +got):\n%s", diff)
	}
	if got := catCLITField(t, doc, "baseUrl"); got != strconv.Quote(baseURL) {
		t.Errorf("baseUrl = %s, want %q", got, baseURL)
	}
	if diff := gocmp.Diff(models, catCLITField(t, doc, "models")); diff != "" {
		t.Errorf("discovery models (-want +got):\n%s", diff)
	}
}
