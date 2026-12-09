package catalog_test

import (
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/catalog"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
)

func TestProviderCatalogIdentities(t *testing.T) {
	tests := map[string]struct{ want []catalog.Model }{
		"success: new provider slugs preserve board identity": {[]catalog.Model{
			{Slug: "kimi-k3", ID: "claude-kimi-k3", Label: "kimi-k3 (Kimi)", Provider: "kimi"},
			{Slug: "opencode-glm-5-3", ID: "claude-glm-5.3", Label: "glm-5.3 (OpenCode)", Provider: "opencode"},
			{Slug: "cursor-agent", ID: "claude-cursor-agent", Label: "cursor-agent (Cursor)", Provider: "cursor"},
			{Slug: "muse-spark-1-3", ID: "claude-muse-spark-1.3[1m]", Label: "muse-spark-1.3 (Muse)", Provider: "muse"},
			{Slug: "vertex-gemini-4-argon", ID: "claude-gemini-4-argon[1m]", Label: "gemini-4-argon (Vertex AI)", Provider: "vertex"},
			{Slug: "gemini-gemini-4-carbon", ID: "claude-gemini/gemini-4-carbon[1m]", Label: "gemini/gemini-4-carbon (Gemini API)", Provider: "gemini"},
			{Slug: "antigravity-gemini-4-carbon", ID: "claude-antigravity/gemini-4-carbon[1m]", Label: "antigravity/gemini-4-carbon (Google AI Ultra plan)", Provider: "antigravity"},
			{Slug: "antigravity-gemini-pro-or-d6f7c9", ID: "claude-antigravity/gemini-pro-orchestrator-neon[1m]", Label: "antigravity/gemini-pro-orchestrator-neon (Google AI Ultra plan)", Provider: "antigravity"},
			{Slug: "ollama-gemma4-31b", ID: "claude-ollama/gemma4:31b", Label: "ollama/gemma4:31b (Ollama Cloud)", Provider: "ollama"},
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ids := make([]string, 0, len(tt.want))
			routes := make([]proxymodels.Route, 0, len(tt.want))
			for _, m := range tt.want {
				ids = append(ids, m.ID)
				routes = append(routes, proxymodels.Route{ID: strings.TrimSuffix(strings.TrimPrefix(m.ID, "claude-"), "[1m]"), Provider: m.Provider})
			}
			inputs := catalog.Inputs{SharedChecks: &catalog.Checks{}}
			prepared, err := catalog.Prepare(ids, inputs, policy.ResolverInputs{Routes: proxymodels.NewTable(routes)}, nil)
			if err != nil {
				t.Fatalf("Prepare(%q): %v", ids, err)
			}
			doc := prepared.Build(t.Context())
			for i := range doc.Models {
				doc.Models[i].ContextWindow = 0
				doc.Models[i].ContextWindowNote = ""
			}
			if diff := gocmp.Diff(tt.want, doc.Models); diff != "" {
				t.Errorf("model identities (-want +got):\n%s", diff)
			}
			for _, m := range tt.want {
				if p, ok := doc.Providers[m.Provider]; !ok || p.Ready || p.State != "binary-missing" {
					t.Errorf("%s readiness = %+v (present=%t); want not ready, binary-missing", m.Provider, p, ok)
				}
			}
		})
	}
}
