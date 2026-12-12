// Copyright 2026 The claude-model-gateway Authors.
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
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/policy"
	"github.com/zchee/claude-model-gateway/internal/proxymodels"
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

	t.Run("suffixed gpt-6.2 and gpt-6.3 models resolve to Codex default", func(t *testing.T) {
		r := policy.Resolver{}
		tests := map[string]struct{ id, base string }{
			"success: gpt-6.2-astra-ultrafast":       {"gpt-6.2-astra-ultrafast", "gpt-6.2-astra"},
			"success: gpt-6.2-sol-ultrafast":         {"gpt-6.2-sol-ultrafast", "gpt-6.2-sol"},
			"success: gpt-6.3-astra":                 {"gpt-6.3-astra", "gpt-6.3-astra"},
			"success: gpt-6.3-astra-fast":            {"gpt-6.3-astra-fast", "gpt-6.3-astra"},
			"success: gpt-6.3-astra-persistent":      {"gpt-6.3-astra-persistent", "gpt-6.3-astra"},
			"success: gpt-6.3-astra-fast-persistent": {"gpt-6.3-astra-fast-persistent", "gpt-6.3-astra"},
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

	t.Run("a persistent suffix is cut once, before the tier, and only from Codex names", func(t *testing.T) {
		r := listedResolver(proxymodels.Route{ID: "kimi-k3-persistent", Provider: "kimi"})
		tests := map[string]struct{ id, key string }{
			"success: a tier written after -persistent is no proxy name and keeps it": {"gpt-6.3-astra-persistent-fast", "gpt-6.3-astra-persistent"},
			"success: a repeated -persistent loses only the last one":                 {"gpt-6.3-astra-persistent-persistent", "gpt-6.3-astra-persistent"},
			"success: another provider's -persistent name is a model of its own":      {"kimi-k3-persistent", "kimi-k3-persistent"},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				equal(t, tt.key, r.WindowModelID("claude-"+tt.id+"[1m]"))
			})
		}
	})
}

func TestProviderWindows(t *testing.T) {
	tests := map[string]struct{ check func(*testing.T) }{
		"success: plan has exactly five measured rows": {func(t *testing.T) {
			assertRegisteredWindows(t, "antigravity")
			var groups []string
			for _, row := range policy.Rows() {
				switch row.Backend {
				case "vertex", "antigravity", "gemini", "anthropic":
					groups = append(groups, row.Backend)
				}
			}
			equal(t, []string{"vertex", "antigravity", "gemini", "anthropic"}, slices.Compact(groups))
		}},
		"success: api has exactly three measured rows": {func(t *testing.T) {
			assertRegisteredWindows(t, "gemini")
		}},
		"success: listed unknowns remain unmeasured": {func(t *testing.T) {
			for _, id := range []string{"antigravity/gemini-pro-orchestrator", "antigravity/gemini-9-xenon", "gemini/gemini-4-argon", "gemini/gemini-9-xenon"} {
				provider, _, _ := strings.Cut(id, "/")
				r := listedResolver(proxymodels.Route{ID: id, Provider: provider})
				got := modelFor(t, r, "claude-"+id)
				want := [4]string{provider, "proxy", id, "none"}
				if diff := gocmp.Diff(want, [4]string{got.Backend, got.Transport, got.BackendID, got.Sentry}); diff != "" {
					t.Errorf("listed %q (-want +got):\n%s", id, diff)
				}
				if got.BackendWindow != 0 || r.AdvertisedWindow(id) != 200000 || r.ClientID(id) != "claude-"+id {
					t.Errorf("listed %q: backend window %d, advertised %d, picker %q; want unmeasured 200000 without [1m]", id, got.BackendWindow, r.AdvertisedWindow(id), r.ClientID(id))
				}
				if got := (policy.Resolver{}).ResolveBackend(id); got != nil {
					t.Errorf("unlisted %q unexpectedly resolves: %+v", id, got)
				}
			}
		}},
		"success: same model has separate billing identities": {func(t *testing.T) {
			listed := listedResolver(
				proxymodels.Route{ID: "gemini-4-neon", Provider: "vertex"},
				proxymodels.Route{ID: "vertex/gemini-4-neon", Provider: "vertex"},
				proxymodels.Route{ID: "gemini/gemini-4-neon", Provider: "gemini"},
			)
			for _, want := range []struct {
				id, provider string
				window       int64
			}{{"gemini-4-neon", "vertex", 1048576}, {"vertex/gemini-4-neon", "vertex", 1048576}, {"gemini/gemini-4-neon", "gemini", 1048576}, {"antigravity/gemini-4-neon", "antigravity", 512000}} {
				for variant, r := range map[string]policy.Resolver{"empty": {}, "listed": listed} {
					got := modelFor(t, r, "claude-"+want.id+"[1m]")
					if got.Backend != want.provider || got.Transport != "proxy" || got.BackendID != want.id || got.BackendWindow != want.window {
						t.Errorf("%s listing, %q: got %+v, want %s proxy at %d", variant, want.id, got, want.provider, want.window)
					}
				}
			}
		}},
		"success: retired api names have no policy row": {func(t *testing.T) {
			r := listedResolver(proxymodels.Route{ID: "gemini/gemini-4-carbon", Provider: "gemini"}, proxymodels.Route{ID: "antigravity/gemini-4-carbon", Provider: "antigravity"})
			for _, model := range []string{"gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-neon", "gemini-pro-orchestrator-carbon", "gemini-pro-orchestrator-neon"} {
				id := "google-ai/" + model
				if got := r.ResolveBackend(id); got != nil {
					t.Errorf("retired %q still has policy %+v", id, got)
				}
				for _, suffix := range []string{"", "[1m]"} {
					got := modelFor(t, r, "claude-"+id+suffix)
					if got.Backend != "anthropic" || got.Transport != "anthropic" {
						t.Errorf("retired picker %q: got %+v, want Anthropic", id+suffix, got)
					}
				}
			}
		}},
	}
	for name, tt := range tests {
		t.Run(name, tt.check)
	}
}

func assertRegisteredWindows(t *testing.T, provider string) {
	t.Helper()
	want := rowsForBackend(expectedRows(), provider)
	if diff := gocmp.Diff(want, rowsForBackend(policy.Rows(), provider)); diff != "" {
		t.Errorf("%s registrations (-want +got):\n%s", provider, diff)
	}
	routes := make([]proxymodels.Route, 0, len(want))
	for _, row := range want {
		routes = append(routes, proxymodels.Route{ID: row.BackendID, Provider: provider})
	}
	caps := policy.Windows{
		"codex": {Value: config.ContextWindow{Tokens: 100000}},
		"grok":  {Value: config.ContextWindow{Tokens: 100000}},
	}
	for _, routes := range [][]proxymodels.Route{nil, routes} {
		r := policy.NewResolver(policy.ResolverInputs{Windows: caps, Routes: proxymodels.NewTable(routes)})
		for _, row := range want {
			for _, id := range []string{row.PickerAlias, "claude-" + row.BackendID, row.BackendID} {
				got := r.Resolve(id)
				if diff := gocmp.Diff(&row, got); diff != "" {
					t.Errorf("Resolve(%q), listed=%t (-want +got):\n%s", id, len(routes) != 0, diff)
				}
				s, err := policy.EffectiveSentry(got, 0, caps.Cap(provider), 0)
				if expected := (&policy.Sentry{BackendWindow: row.BackendWindow, CompactTrigger: float64(row.BackendWindow - 40000), Source: "derived"}); err != nil || !gocmp.Equal(expected, s) {
					t.Errorf("sentry for %q = %+v, %v; want %+v", id, s, err, expected)
				}
			}
			if id := row.BackendID; r.ClientID(id) != row.PickerAlias || r.AdvertisedWindow(id) != row.AdvertisedWindow || r.WindowModelID(row.PickerAlias) != id {
				t.Errorf("%q: picker %q, advertised %d, window key %q; want %q, %d, %q", id, r.ClientID(id), r.AdvertisedWindow(id), r.WindowModelID(row.PickerAlias), row.PickerAlias, row.AdvertisedWindow, id)
			}
		}
	}
}

func rowsForBackend(rows []policy.Model, provider string) []policy.Model {
	return slices.DeleteFunc(rows, func(row policy.Model) bool { return row.Backend != provider })
}

func TestUnversionedCodex(t *testing.T) {
	tests := map[string]struct{ ids []string }{
		"success: unversioned tiers share the default window": {[]string{"gpt-daybreak-blue-latest", "gpt-daybreak-blue-latest-fast"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := policy.Resolver{}
			for _, id := range tt.ids {
				alias := "claude-" + id + "[1m]"
				want := policy.Model{Backend: "codex", Transport: "proxy", BackendID: id, BackendWindow: 920000, AdvertisedWindow: 920000, Measurement: defaultNote, PickerAlias: alias, PickerAliasTemplate: aliasTemplate, Sentry: "synthetic-413"}
				if diff := gocmp.Diff(want, modelFor(t, r, alias)); diff != "" {
					t.Errorf("%q (-want +got):\n%s", id, diff)
				}
				if r.ClientID(id) != alias || r.WindowModelID(alias) != "gpt-daybreak-blue-latest" {
					t.Errorf("%q: picker %q, window key %q", id, r.ClientID(id), r.WindowModelID(alias))
				}
			}
		})
	}
}

func TestVertexFlashCyber(t *testing.T) {
	const cyber = "gemini-3.8-flash-cyber"
	tests := map[string]struct{ check func(*testing.T) }{
		"success: both spellings carry the documented window": {func(t *testing.T) {
			want := rowsForBackend(expectedRows(), "vertex")
			got := rowsForBackend(policy.Rows(), "vertex")
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("ordered Vertex registrations (-want +got):\n%s", diff)
			}
			var bare []string
			for _, row := range got {
				if !strings.Contains(row.BackendID, "/") {
					bare = append(bare, row.BackendID)
				}
			}
			if len(got) != 51 || len(bare) != 12 {
				t.Errorf("Vertex registrations: %d total and %d bare %q; want 51 and 12", len(got), len(bare), bare)
			}
			r := policy.Resolver{}
			for _, id := range []string{cyber, "vertex/" + cyber} {
				row := modelFor(t, r, "claude-"+id+"[1m]")
				if row.Backend != "vertex" || row.Transport != "proxy" || row.BackendID != id || row.BackendWindow != 1048576 || r.AdvertisedWindow(id) != 1000000 || r.ClientID(id) != "claude-"+id+"[1m]" || !strings.Contains(row.Measurement, "Google Cloud model page for gemini-3.8-flash-cyber 2026-12-09") || !strings.HasSuffix(row.Measurement, "; not a live probe") || strings.Contains(row.Measurement, "models.dev") {
					t.Errorf("%q: wrong resolved policy %+v, advertised %d, picker %q", id, row, r.AdvertisedWindow(id), r.ClientID(id))
				}
			}
		}},
		"success: priority is a tier only for registered models": {func(t *testing.T) {
			r := policy.Resolver{}
			for _, model := range []string{"gemini-4-argon", "gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-neon", cyber} {
				for _, base := range []string{model, "vertex/" + model} {
					fast := base + "-fast"
					alias := "claude-" + fast + "[1m]"
					if slices.ContainsFunc(policy.Rows(), func(row policy.Model) bool { return row.BackendID == fast }) {
						t.Errorf("%q has its own registered row", fast)
					}
					basePolicy := modelFor(t, r, "claude-"+base+"[1m]")
					got := modelFor(t, r, alias)
					expected := policy.Model{Backend: "vertex", Transport: "proxy", BackendID: fast, BackendWindow: 1048576, AdvertisedWindow: 1000000, Measurement: basePolicy.Measurement, PickerAlias: alias, Sentry: "synthetic-413"}
					if diff := gocmp.Diff(expected, got); diff != "" {
						t.Errorf("%q (-want +got):\n%s", fast, diff)
					}
					if r.WindowModelID(alias) != base || r.WindowModelID("claude-"+base+"[1m]") != base || r.ClientID(fast) != alias || r.AdvertisedWindow(fast) != 1000000 {
						t.Errorf("%q: window key %q, picker %q, advertised %d", fast, r.WindowModelID(alias), r.ClientID(fast), r.AdvertisedWindow(fast))
					}
					for _, p := range []policy.Model{basePolicy, got} {
						if s, err := policy.EffectiveSentry(&p, 0, 0, 0); err != nil || s == nil || s.CompactTrigger != 1008576 {
							t.Errorf("%q: sentry %+v, %v; want trigger 1008576", p.BackendID, s, err)
						}
					}
				}
			}
			for _, id := range []string{"gemini-3.5-flash-fast", "vertex/gemini-3.5-flash-fast", "gemini-4-argon-ultrafast", "vertex/google/gemini-4-argon", "vertex/google/gemini-4-argon-fast"} {
				alias := "claude-" + id
				if got := modelFor(t, r, alias); got.Transport != "anthropic" || r.WindowModelID(alias) != id {
					t.Errorf("unlisted %q: transport %q, window key %q; want Anthropic and unchanged key", id, got.Transport, r.WindowModelID(alias))
				}
			}
		}},
	}
	for name, tt := range tests {
		t.Run(name, tt.check)
	}
}
