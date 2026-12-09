package route_test

import (
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

func TestNativeAndCodexIdentities(t *testing.T) {
	const listing = `[{"id":"gpt-daybreak-blue-latest","display_name":"gpt-daybreak-blue-latest (codex)"},{"id":"gpt-daybreak-blue-latest-fast","display_name":"gpt-daybreak-blue-latest-fast (codex)"}]`
	tests := map[string]struct {
		codex bool
		ids   []string
	}{
		"success: mythos is never a proxy pin":                   {ids: []string{"claude-mythos-5-2", "claude-mythos-5-1[1m]"}},
		"success: unversioned gpt is routable without a listing": {codex: true, ids: []string{"gpt-daybreak-blue-latest", "gpt-daybreak-blue-latest-fast"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			parsed := proxymodels.ParseListing([]byte(listing))
			want := []proxymodels.Route{{ID: "gpt-daybreak-blue-latest", Provider: "codex"}, {ID: "gpt-daybreak-blue-latest-fast", Provider: "codex"}}
			if diff := gocmp.Diff(want, parsed); diff != "" {
				t.Errorf("parsed listing (-want +got):\n%s", diff)
			}
			for _, routes := range [][]proxymodels.Route{nil, parsed} {
				r := policy.NewResolver(policy.ResolverInputs{Routes: proxymodels.NewTable(routes)})
				s := route.NewSnapshot(r, "proxy", nil, nil)
				for _, id := range tt.ids {
					picker := id
					if tt.codex {
						picker = "claude-" + id + "[1m]"
					}
					got, ok := s.ProxyID(picker)
					if ok != tt.codex || s.IsGatewayID(picker) != tt.codex {
						t.Errorf("%q with %d listed: route %+v, present=%t, gateway=%t; want proxy=%t", picker, len(routes), got, ok, s.IsGatewayID(picker), tt.codex)
					}
					if tt.codex {
						if got.ID != id || got.Provider != "codex" || r.ClientID(id) != picker {
							t.Errorf("%q with %d listed: route %+v, picker %q; want full Codex tier and %q", id, len(routes), got, r.ClientID(id), picker)
						}
					} else if p := r.Resolve(picker); p == nil || p.Transport != "anthropic" || p.Backend != "anthropic" {
						t.Errorf("%q with %d listed: policy %+v, want native Anthropic", picker, len(routes), p)
					}
				}
			}
		})
	}
}
