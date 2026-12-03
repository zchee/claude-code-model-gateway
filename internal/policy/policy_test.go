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

package policy_test

import (
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
)

func TestGeminiFastTier(t *testing.T) {
	tests := map[string]struct{ base string }{
		"success: Argon's -fast names take its window and the same measurement as the base name":    {"gemini-4-argon"},
		"success: Carbon's -fast names take its window and the same measurement as the base name":   {"gemini-4-carbon"},
		"success: Hydrogen's -fast names take its window and the same measurement as the base name": {"gemini-4-hydrogen"},
		"success: Neon's -fast names take its window and the same measurement as the base name":     {"gemini-4-neon"},
	}
	var listed []proxymodels.Route
	for _, tt := range tests {
		listed = append(listed,
			proxymodels.Route{ID: tt.base + "-fast", Provider: "vertex"},
			proxymodels.Route{ID: "vertex/" + tt.base + "-fast", Provider: "vertex"},
		)
	}
	resolvers := map[string]policy.Resolver{
		"zero":   {},
		"listed": listedResolver(listed...),
	}
	for resolverName, r := range resolvers {
		t.Run(resolverName, func(t *testing.T) {
			for name, tt := range tests {
				t.Run(name, func(t *testing.T) {
					base := tt.base
					bareFast := base + "-fast"
					vertexBase := "vertex/" + base
					vertexFast := vertexBase + "-fast"

					if r.WindowModelID("claude-"+bareFast+"[1m]") != base {
						t.Errorf("WindowModelID(%q) = %q, want %q", bareFast, r.WindowModelID("claude-"+bareFast+"[1m]"), base)
					}
					if r.WindowModelID("claude-"+vertexFast+"[1m]") != vertexBase {
						t.Errorf("WindowModelID(%q) = %q, want %q", vertexFast, r.WindowModelID("claude-"+vertexFast+"[1m]"), vertexBase)
					}
					if r.WindowModelID("claude-"+bareFast+"[1m]") == r.WindowModelID("claude-"+vertexFast+"[1m]") {
						t.Errorf("bare and vertex spellings for %q collapsed to the same WindowModelID %q", base, r.WindowModelID("claude-"+bareFast+"[1m]"))
					}

					for _, pair := range []struct{ baseID, fastID string }{
						{base, bareFast},
						{vertexBase, vertexFast},
					} {
						basePolicy := modelFor(t, r, "claude-"+pair.baseID+"[1m]")
						alias := "claude-" + pair.fastID + "[1m]"
						want := policy.Model{
							Backend:          "vertex",
							Transport:        "proxy",
							BackendID:        pair.fastID,
							BackendWindow:    1048576,
							AdvertisedWindow: 1000000,
							Measurement:      basePolicy.Measurement,
							PickerAlias:      alias,
							Sentry:           "synthetic-413",
						}
						for _, spelling := range []string{alias, "claude-" + pair.fastID, pair.fastID} {
							equal(t, want, modelFor(t, r, spelling))
						}
						gotBackend := r.ResolveBackend(pair.fastID)
						if gotBackend == nil {
							t.Fatalf("ResolveBackend(%q) returned nil", pair.fastID)
						}
						equal(t, want, *gotBackend)
						equal(t, alias, r.ClientID(pair.fastID))
						equal(t, int64(1000000), r.AdvertisedWindow(pair.fastID))
						equal(t, pair.baseID, r.WindowModelID(alias))
						equal(t, pair.baseID, r.WindowModelID("claude-"+pair.baseID+"[1m]"))
					}
				})
			}
		})
	}
}

func TestNonGemini4FastAndUltrafastDefaults(t *testing.T) {
	t.Run("non-Gemini-4 fast suffixes are not folded", func(t *testing.T) {
		r := listedResolver(
			proxymodels.Route{ID: "grok-4.7-fast", Provider: "grok"},
			proxymodels.Route{ID: "grok-composer-2.5-fast", Provider: "grok"},
			proxymodels.Route{ID: "gemini-3.8-flash-fast", Provider: "vertex"},
			proxymodels.Route{ID: "google-ai/gemini-4-carbon-fast", Provider: "google-ai"},
			proxymodels.Route{ID: "google-ai/gemini-4-hydrogen-fast", Provider: "google-ai"},
			proxymodels.Route{ID: "vertex/gemini-3.8-flash-fast", Provider: "vertex"},
		)
		unmeasured := func(id, provider string) policy.Model {
			return policy.Model{
				Backend:             provider,
				Transport:           "proxy",
				BackendID:           id,
				AdvertisedWindow:    200000,
				Measurement:         "unmeasured default for claude-code-proxy " + provider + " rows absent from this table",
				PickerAlias:         "claude-" + id + "[1m]",
				PickerAliasTemplate: aliasTemplate,
				Sentry:              "none",
			}
		}
		tests := map[string]struct {
			id     string
			want   policy.Model
			window int64
			client string
		}{
			"success: grok-4.7-fast keeps its own measured row": {
				id: "grok-4.7-fast",
				want: policy.Model{
					Backend:          "grok",
					Transport:        "proxy",
					BackendID:        "grok-4.7-fast",
					BackendWindow:    500000,
					AdvertisedWindow: 500000,
					Measurement:      fastGrokNote,
					PickerAlias:      "claude-grok-4.7-fast[1m]",
					Sentry:           "synthetic-413",
				},
				window: 500000, client: "claude-grok-4.7-fast[1m]",
			},
			"success: grok-composer-2.5-fast is a Grok model of its own": {
				id: "grok-composer-2.5-fast", want: unmeasured("grok-composer-2.5-fast", "grok"), window: 200000, client: "claude-grok-composer-2.5-fast",
			},
			"success: gemini-3.8-flash-fast is not a tier of gemini-3.8-flash": {
				id: "gemini-3.8-flash-fast", want: unmeasured("gemini-3.8-flash-fast", "vertex"), window: 200000, client: "claude-gemini-3.8-flash-fast",
			},
			"success: vertex/gemini-3.8-flash-fast is not a tier of its base spelling": {
				id: "vertex/gemini-3.8-flash-fast", want: unmeasured("vertex/gemini-3.8-flash-fast", "vertex"), window: 200000, client: "claude-vertex/gemini-3.8-flash-fast",
			},
			"success: google-ai/gemini-4-carbon-fast is no Priority PayGo name": {
				id: "google-ai/gemini-4-carbon-fast", want: unmeasured("google-ai/gemini-4-carbon-fast", "google-ai"), window: 200000, client: "claude-google-ai/gemini-4-carbon-fast",
			},
			"success: google-ai/gemini-4-hydrogen-fast is no Priority PayGo name": {
				id: "google-ai/gemini-4-hydrogen-fast", want: unmeasured("google-ai/gemini-4-hydrogen-fast", "google-ai"), window: 200000, client: "claude-google-ai/gemini-4-hydrogen-fast",
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				alias := "claude-" + tt.id
				equal(t, tt.id, r.WindowModelID(alias+"[1m]"))
				equal(t, tt.want, modelFor(t, r, alias))
				equal(t, tt.window, r.AdvertisedWindow(tt.id))
				equal(t, tt.client, r.ClientID(tt.id))
			})
		}
	})

	t.Run("gpt-6.2 ultrafast models resolve to Codex default", func(t *testing.T) {
		r := policy.Resolver{}
		tests := map[string]struct{ id, base string }{
			"success: gpt-6.2-astra-ultrafast": {"gpt-6.2-astra-ultrafast", "gpt-6.2-astra"},
			"success: gpt-6.2-sol-ultrafast":   {"gpt-6.2-sol-ultrafast", "gpt-6.2-sol"},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				alias := "claude-" + tt.id + "[1m]"
				equal(t, tt.base, r.WindowModelID(alias))
				want := policy.Model{
					Backend:             "codex",
					Transport:           "proxy",
					BackendID:           tt.id,
					BackendWindow:       920000,
					AdvertisedWindow:    920000,
					Measurement:         defaultNote,
					PickerAlias:         alias,
					PickerAliasTemplate: aliasTemplate,
					Sentry:              "synthetic-413",
				}
				equal(t, want, modelFor(t, r, alias))
				equal(t, want, modelFor(t, r, tt.id))
				equal(t, alias, r.ClientID(tt.id))
				equal(t, int64(272000), r.AdvertisedWindow(tt.id))
			})
		}
	})
}

func TestGoogleAIRows(t *testing.T) {
	const (
		catalogNote = "Google's model list as claude-code-proxy dev fff079f 2026-11-29 docs/providers/google-ai.md quotes it (context 1048576); not a live probe"
		neonNote    = `Google's Antigravity documentation ("up to 512K" for Gemini 4 Neon, read as 512000) as claude-code-proxy dev fff079f 2026-11-29 docs/providers/google-ai.md quotes it, below the 1048576 of Google's model list (context 512000); not a live probe`
	)
	tests := map[string]struct {
		id         string
		window     int64
		advertised int64
		note       string
	}{
		"success: Hydrogen has the window of Google's model list":                {"google-ai/gemini-4-hydrogen", 1048576, 1000000, catalogNote},
		"success: Carbon has the window of Google's model list":                  {"google-ai/gemini-4-carbon", 1048576, 1000000, catalogNote},
		"success: the Carbon orchestrator has the window of Google's model list": {"google-ai/gemini-pro-orchestrator-carbon", 1048576, 1000000, catalogNote},
		"success: Neon has the smaller Antigravity window":                       {"google-ai/gemini-4-neon", 512000, 512000, neonNote},
		"success: the Neon orchestrator has the smaller Antigravity window":      {"google-ai/gemini-pro-orchestrator-neon", 512000, 512000, neonNote},
	}
	routes := make([]proxymodels.Route, 0, len(tests))
	for _, tt := range tests {
		routes = append(routes, proxymodels.Route{ID: tt.id, Provider: "google-ai"})
	}
	for resolverName, r := range map[string]policy.Resolver{
		"zero":   {},
		"listed": listedResolver(routes...),
	} {
		t.Run(resolverName, func(t *testing.T) {
			for name, tt := range tests {
				t.Run(name, func(t *testing.T) {
					alias := "claude-" + tt.id + "[1m]"
					want := policy.Model{
						Backend:          "google-ai",
						Transport:        "proxy",
						BackendID:        tt.id,
						BackendWindow:    tt.window,
						AdvertisedWindow: tt.advertised,
						Measurement:      tt.note,
						PickerAlias:      alias,
						Sentry:           "synthetic-413",
					}
					for _, spelling := range []string{alias, "claude-" + tt.id, tt.id} {
						got := modelFor(t, r, spelling)
						equal(t, want, got)
						s, err := policy.EffectiveSentry(&got, 0, 0, 0)
						if err != nil {
							t.Fatal(err)
						}
						equal(t, &policy.Sentry{BackendWindow: tt.window, CompactTrigger: float64(tt.window - 40000), Source: "derived"}, s)
					}
					equal(t, alias, r.ClientID(tt.id))
					equal(t, tt.advertised, r.AdvertisedWindow(tt.id))
					equal(t, tt.id, r.WindowModelID(alias))
				})
			}
		})
	}
}
