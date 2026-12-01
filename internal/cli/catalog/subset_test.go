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

package catalog_test

import (
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestCatalogSubsetAndFutureSchema refreshes over a stored catalog and checks what the published document
// keeps from it, and that a document of a newer schema is refused and left byte for byte.
func TestCatalogSubsetAndFutureSchema(t *testing.T) {
	const (
		staleGrok  = `{"ready":false,"state":"auth-missing","message":"stored grok"}`
		storedGrok = `{"grok":` + staleGrok + `}`
		// A stored row the typed model cannot hold: an object member and a window the builder never writes.
		alphaUnknown = `{"slug":"grok-alpha","id":"claude-grok-alpha","label":"Grok alpha","provider":"grok","pinned":{"by":"user","at":[1,2]},"contextWindow":1}`
		alphaFirst   = `{"slug":"grok-alpha","id":"claude-grok-alpha","label":"Grok alpha","provider":"grok","copy":1}`
		alphaSecond  = `{"slug":"grok-alpha","id":"claude-grok-alpha","label":"Grok alpha","provider":"grok","copy":2}`
		storedCodex  = `{"ready":true,"state":"ready","message":"stored codex"}`
		codexExtra   = `{"ready":false,"state":"auth-missing","message":"stored codex","checkedBy":"stored writer"}`
		kimi         = `{"ready":true,"state":"ready","message":"stored kimi"}`
		refusedFrom  = "); kept the stored catalog from " + catCLITStale + "\n"
	)
	topLevel := []string{"schemaVersion", "source", "updatedAt", "writtenBy", "providers", "codexReadiness", "models"}

	tests := map[string]struct {
		stored  string
		listing string

		// Refusal: the status, the exact streams ({catalog} is the stored file's path) and unchanged bytes.
		refused    bool
		wantStdout string

		// Publication: the document's rows, provider names, copied provider records and codexReadiness.
		wantModels    []string
		wantProviders []string
		wantRecords   map[string]string
		// Provider records the published document must not carry: a stale stored record in place of the
		// fresh one.
		wantNotRecords map[string]string
		wantCodex      string

		// The exact log, which --json sends to stderr.
		wantStderr string
	}{
		// Catches a lossy decode into the typed model: the preserved row keeps its unknown members.
		"success: a strict subset write appends the missing row with its unknown members": {
			stored:        catCLITDoc("4", catCLITStale, storedGrok, "null", "["+catCLITBuildRow+","+alphaUnknown+"]"),
			listing:       catCLITListing("claude-grok-build"),
			wantModels:    []string{catCLITBuildRow, alphaUnknown},
			wantProviders: []string{"grok"},
			wantCodex:     "null",
			wantStderr:    "catalog: preserved claude-grok-alpha from a subset write\n",
		},
		// Catches deduplicating the preserved rows: both stored rows of one missing ID come back in order.
		"success: missing rows keep their multiplicity and order": {
			stored:        catCLITDoc("4", catCLITStale, storedGrok, "null", "["+catCLITBuildRow+","+alphaFirst+","+alphaSecond+"]"),
			listing:       catCLITListing("claude-grok-build"),
			wantModels:    []string{catCLITBuildRow, alphaFirst, alphaSecond},
			wantProviders: []string{"grok"},
			wantCodex:     "null",
			wantStderr:    "catalog: preserved claude-grok-alpha, claude-grok-alpha from a subset write\n",
		},
		// Catches a subset test that is not strict: equal ID sets replace and log nothing.
		"success: an equal set of IDs replaces the stored rows": {
			stored:        catCLITDoc("4", catCLITStale, storedGrok, "null", "["+alphaUnknown+","+catCLITBuildRow+"]"),
			listing:       catCLITListing("claude-grok-build", "claude-grok-alpha"),
			wantModels:    []string{catCLITBuildRow, catCLITAlphaRow},
			wantProviders: []string{"grok"},
			wantCodex:     "null",
		},
		// Catches a subset test by size alone: fewer IDs, one of them new, is not a subset and replaces.
		"success: a smaller set with one new ID replaces instead of merging": {
			stored:        catCLITDoc("4", catCLITStale, storedGrok, "null", "["+catCLITBuildRow+","+alphaUnknown+"]"),
			listing:       catCLITListing("claude-grok-gamma"),
			wantModels:    []string{catCLITGammaRow},
			wantProviders: []string{"grok"},
			wantCodex:     "null",
		},
		// Catches a union on additions: one new ID makes the write authoritative, so the stored row goes.
		"success: one new ID replaces instead of merging": {
			stored:        catCLITDoc("4", catCLITStale, storedGrok, "null", "["+catCLITBuildRow+","+alphaUnknown+"]"),
			listing:       catCLITListing("claude-grok-build", "claude-grok-gamma"),
			wantModels:    []string{catCLITBuildRow, catCLITGammaRow},
			wantProviders: []string{"grok"},
			wantCodex:     "null",
		},
		// Catches copying every stored provider: a provider no preserved row references stays behind, and the
		// referenced grok provider, which the fresh document already has, keeps its fresh record.
		"success: an unreferenced stored provider is not copied": {
			stored:         catCLITDoc("4", catCLITStale, `{"grok":`+staleGrok+`,"kimi":`+kimi+`}`, "null", "["+catCLITBuildRow+","+alphaUnknown+"]"),
			listing:        catCLITListing("claude-grok-build"),
			wantModels:     []string{catCLITBuildRow, alphaUnknown},
			wantProviders:  []string{"grok"},
			wantNotRecords: map[string]string{"grok": staleGrok},
			wantCodex:      "null",
			wantStderr:     "catalog: preserved claude-grok-alpha from a subset write\n",
		},
		// Catches copying a stored provider record that is not truthy.
		"success: a null stored provider record is not copied": {
			stored:        catCLITDoc("4", catCLITStale, `{"grok":{"ready":false,"state":"auth-missing","message":"stored grok"},"codex":null}`, "null", "["+catCLITBuildRow+","+catCLITSolRow+"]"),
			listing:       catCLITListing("claude-grok-build"),
			wantModels:    []string{catCLITBuildRow, catCLITSolRow},
			wantProviders: []string{"grok"},
			wantCodex:     "null",
			wantStderr:    "catalog: preserved claude-codex-gpt-5.6-sol from a subset write\n",
		},
		// Catches leaving codexReadiness as the fresh build computed it before the merge.
		"success: codexReadiness is recomputed from the copied codex provider": {
			stored:        catCLITDoc("4", catCLITStale, `{"grok":{"ready":false,"state":"auth-missing","message":"stored grok"},"codex":`+storedCodex+`}`, storedCodex, "["+catCLITBuildRow+","+catCLITSolRow+"]"),
			listing:       catCLITListing("claude-grok-build"),
			wantModels:    []string{catCLITBuildRow, catCLITSolRow},
			wantProviders: []string{"grok", "codex"},
			wantRecords:   map[string]string{"codex": storedCodex},
			wantCodex:     storedCodex,
			wantStderr:    "catalog: preserved claude-codex-gpt-5.6-sol from a subset write\n",
		},
		// Catches re-encoding a copied provider through the typed readiness record.
		"success: a copied provider record keeps its unknown members": {
			stored:        catCLITDoc("4", catCLITStale, `{"grok":{"ready":false,"state":"auth-missing","message":"stored grok"},"codex":`+codexExtra+`}`, "null", "["+catCLITBuildRow+","+catCLITSolRow+"]"),
			listing:       catCLITListing("claude-grok-build"),
			wantModels:    []string{catCLITBuildRow, catCLITSolRow},
			wantProviders: []string{"grok", "codex"},
			wantRecords:   map[string]string{"codex": codexExtra},
			wantCodex:     codexExtra,
			wantStderr:    "catalog: preserved claude-codex-gpt-5.6-sol from a subset write\n",
		},
		// Catches merging into a stored document of another integer schema: only schema 4 merges.
		"success: a stored schema 3 document is replaced, not merged": {
			stored:        catCLITDoc("3", catCLITStale, storedGrok, "null", "["+catCLITBuildRow+","+alphaUnknown+"]"),
			listing:       catCLITListing("claude-grok-build"),
			wantModels:    []string{catCLITBuildRow},
			wantProviders: []string{"grok"},
			wantCodex:     "null",
		},
		// Catches treating a version that is not an integer as a schema: a string 5 neither refuses nor merges.
		"success: a string schemaVersion is no schema and is replaced": {
			stored:        `{"schemaVersion":"5","source":"model-gateway","updatedAt":"` + catCLITStale + `","models":[` + catCLITBuildRow + `,` + alphaUnknown + `]}`,
			listing:       catCLITListing("claude-grok-build"),
			wantModels:    []string{catCLITBuildRow},
			wantProviders: []string{"grok"},
			wantCodex:     "null",
		},
		// Catches overwriting a newer schema: the refusal is reported, the stored document printed and kept.
		"error: a stored schemaVersion 5 document is refused and kept": {
			stored:     catCLITDoc("5", catCLITStale, storedGrok, "null", "["+catCLITBuildRow+"]"),
			listing:    catCLITListing("claude-grok-build"),
			refused:    true,
			wantStdout: catCLITDoc("5", catCLITStale, storedGrok, "null", "["+catCLITBuildRow+"]") + "\n",
			wantStderr: "model-gateway: catalog refresh did not write (refusing to overwrite catalog schema 5 at {catalog}; this gateway supports schema 4, upgrade required" + refusedFrom,
		},
		// Catches reading only schemaVersion: the source falls back to the schema member.
		"error: a stored schema 6 document without schemaVersion is refused and kept": {
			stored:     `{"schema":6,"source":"model-gateway","updatedAt":"` + catCLITStale + `","models":[]}`,
			listing:    catCLITListing("claude-grok-build"),
			refused:    true,
			wantStdout: `{"schema":6,"source":"model-gateway","updatedAt":"` + catCLITStale + `","models":[]}` + "\n",
			wantStderr: "model-gateway: catalog refresh did not write (refusing to overwrite catalog schema 6 at {catalog}; this gateway supports schema 4, upgrade required" + refusedFrom,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := catCLITNewHome(t)
			listing := catCLITHealthy(tc.listing, catCLITReply{status: http.StatusOK, body: `{"catalog":"proxy"}`})
			catCLITServe(t, h, listing)
			rel := filepath.Join("state", "catalog.json")
			h.mustWrite(t, rel, tc.stored, 0o600)

			got := catCLITRun(t, h, true, true)

			wantStderr := strings.ReplaceAll(tc.wantStderr, "{catalog}", h.path(rel))
			if diff := gocmp.Diff(wantStderr, got.stderr); diff != "" {
				t.Errorf("stderr (-want +got):\n%s", diff)
			}
			data, _, ok := h.read(t, rel)
			if !ok {
				t.Fatal("the catalog file is gone")
			}
			if tc.refused {
				if got.status != 1 {
					t.Errorf("status = %d, want 1", got.status)
				}
				if diff := gocmp.Diff(tc.wantStdout, got.stdout); diff != "" {
					t.Errorf("stdout (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tc.stored, string(data)); diff != "" {
					t.Errorf("stored document changed (-want +got):\n%s", diff)
				}
				return
			}
			if got.status != 0 {
				t.Errorf("status = %d, want 0; stderr %q", got.status, got.stderr)
			}
			doc := catCLITMembers(t, data)
			if diff := gocmp.Diff(topLevel, catCLITNames(doc)); diff != "" {
				t.Errorf("top-level members (-want +got):\n%s", diff)
			}
			if got := catCLITField(t, doc, "schemaVersion"); got != "4" {
				t.Errorf("schemaVersion = %s, want 4", got)
			}
			if diff := gocmp.Diff(tc.wantModels, catCLITElements(t, catCLITField(t, doc, "models"))); diff != "" {
				t.Errorf("models (-want +got):\n%s", diff)
			}
			providers := catCLITMembers(t, []byte(catCLITField(t, doc, "providers")))
			if diff := gocmp.Diff(tc.wantProviders, catCLITNames(providers)); diff != "" {
				t.Errorf("provider names (-want +got):\n%s", diff)
			}
			for provider, want := range tc.wantRecords {
				if diff := gocmp.Diff(want, catCLITField(t, providers, provider)); diff != "" {
					t.Errorf("provider %s (-want +got):\n%s", provider, diff)
				}
			}
			for provider, stale := range tc.wantNotRecords {
				if got := catCLITField(t, providers, provider); got == stale {
					t.Errorf("provider %s = %s, the stored record in place of the fresh one", provider, got)
				}
			}
			if diff := gocmp.Diff(tc.wantCodex, catCLITField(t, doc, "codexReadiness")); diff != "" {
				t.Errorf("codexReadiness (-want +got):\n%s", diff)
			}
		})
	}
}
