package readiness_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/readiness"
)

func TestProviderGuidance(t *testing.T) {
	dir := t.TempDir()
	opts := readiness.ProviderMessageOptions{ConfigDir: dir, ProxyBinary: filepath.Join(dir, "claude-code-proxy"), CommandPath: filepath.Join(dir, "bin", "model-gateway")}
	healthy := readiness.SharedChecks{ProxyBinary: true, ProxyModels: true, ShimRunning: true, ServingVersionMatches: true}
	type guidance struct {
		provider, label                    string
		ready, missing, invalid, forbidden []string
		doctorReady                        string
	}
	tests := map[string]struct{ provider guidance }{
		"success: plan has specific checks and remedies": {guidance{
			provider: "antigravity", label: "Google AI Ultra plan", doctorReady: "authenticated",
			ready:     []string{"a stored sign-in for the OAuth client in use"},
			missing:   []string{`"` + opts.ProxyBinary + `" antigravity auth login`},
			invalid:   []string{`"` + opts.ProxyBinary + `" antigravity auth status`, "antigravity auth login", "CCP_ANTIGRAVITY_CLIENT_ID", "CCP_ANTIGRAVITY_CLIENT_SECRET", "CCP_ANTIGRAVITY_BASE_URL", "CCP_ANTIGRAVITY_USER_AGENT", "antigravity section", "config.json"},
			forbidden: []string{"google-ai", "googleAi", "GOOGLE_AI", "Vertex", "gcloud"},
		}},
		"success: gemini asks for a key rather than login": {guidance{
			provider: "gemini", label: "Gemini API", doctorReady: "API key present",
			ready:     []string{"API key presence and Gemini API settings"},
			missing:   []string{"set CCP_GEMINI_API_KEY or GEMINI_API_KEY", "gemini.apiKey", "GOOGLE_API_KEY is not read", "neither are CCP_GOOGLE_AI_API_KEY and googleAi.apiKey", `"` + opts.CommandPath + `" stop`, `"` + opts.CommandPath + `" start`},
			invalid:   []string{`"` + opts.ProxyBinary + `" gemini auth status`, "CCP_GEMINI_*", "gemini section"},
			forbidden: []string{`" gemini auth login`, `" google-ai auth`, "set GOOGLE_API_KEY", "set CCP_GOOGLE_AI_API_KEY", "set googleAi.apiKey", `node "`},
		}},
		"success: ollama asks for a key rather than login": {guidance{
			provider: "ollama", label: "Ollama Cloud", doctorReady: "API key present",
			ready:     []string{"API key presence and Ollama Cloud settings"},
			missing:   []string{"https://ollama.com/settings/keys", "CCP_OLLAMA_API_KEY", "OLLAMA_API_KEY", "ollama.apiKey", `"` + opts.CommandPath + `" stop`, `"` + opts.CommandPath + `" start`},
			invalid:   []string{`"` + opts.ProxyBinary + `" ollama auth status`, "CCP_OLLAMA_BASE_URL", "CCP_OLLAMA_ENABLED"},
			forbidden: []string{`" ollama auth login`, "has no Ollama Cloud sign-in", `node "`},
		}},
		"error: failed status yields unknown": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			g := tt.provider
			if g.provider == "" {
				assertFailedProviderStatus(t, healthy, opts)
				return
			}
			for _, state := range []struct {
				auth, doctor string
				required     []string
			}{
				{"ready", g.doctorReady, g.ready},
				{"auth-missing", "MISSING (", g.missing},
				{"config-invalid", "NOT CONFIGURED (", g.invalid},
				{"auth-unknown", "status unavailable", nil},
			} {
				got := readiness.ProxyProviderReadiness(g.provider, healthy, func(string) string { return state.auth }, opts)
				if got.State != state.auth || got.Ready != (state.auth == "ready") {
					t.Errorf("%s: readiness %+v; want %s", g.provider, got, state.auth)
				}
				for _, fragment := range append([]string{g.label}, state.required...) {
					if !strings.Contains(got.Message, fragment) {
						t.Errorf("%s %s: message %q lacks %q", g.provider, state.auth, got.Message, fragment)
					}
				}
				doctor := readiness.DescribeProviderAuth(g.provider, state.auth, opts)
				want := state.doctor
				if strings.HasSuffix(want, "(") {
					want += got.Message + ")"
				}
				if diff := gocmp.Diff(want, doctor); diff != "" {
					t.Errorf("%s %s: doctor (-want +got):\n%s", g.provider, state.auth, diff)
				}
				for _, fragment := range g.forbidden {
					if strings.Contains(got.Message, fragment) || strings.Contains(doctor, fragment) {
						t.Errorf("%s %s: forbidden remedy %q in readiness %q or doctor %q", g.provider, state.auth, fragment, got.Message, doctor)
					}
				}
			}
		})
	}
}

func assertFailedProviderStatus(t *testing.T, healthy readiness.SharedChecks, msg readiness.ProviderMessageOptions) {
	t.Helper()
	var calls [][]string
	for _, failure := range []error{context.DeadlineExceeded, errors.New("status executable failed")} {
		for _, v := range []struct {
			provider, want string
			env            map[string]string
			spawn          bool
		}{
			{"antigravity", "auth-unknown", nil, true},
			{"gemini", "auth-unknown", nil, true},
			{"ollama", "auth-unknown", nil, true},
			{"vertex", "config-invalid", nil, false},
			{"opencode", "ready", map[string]string{"OPENCODE_API_KEY": "fixture"}, false},
			{"opencode", "auth-missing", nil, false},
		} {
			opts := readiness.ProviderAuthOptions{ConfigDir: msg.ConfigDir, ProxyBinary: msg.ProxyBinary, Lookup: lookupMap(v.env), RunStatus: func(_ context.Context, binary string, args []string) (int, error) {
				if binary != msg.ProxyBinary {
					t.Errorf("binary=%q want %q", binary, msg.ProxyBinary)
				}
				calls = append(calls, args)
				return 0, failure
			}}
			calls = nil
			if got := readiness.ProviderAuthState(t.Context(), v.provider, opts); got != v.want {
				t.Errorf("%s with %v: %q, want %q", v.provider, failure, got, v.want)
			}
			var expected [][]string
			if v.spawn {
				expected = [][]string{{v.provider, "auth", "status"}}
			}
			if diff := gocmp.Diff(expected, calls); diff != "" {
				t.Errorf("%s with %v: calls (-want +got):\n%s", v.provider, failure, diff)
			}
			healthy.ProxyModels = false
			calls = nil
			got := readiness.ProxyProviderReadiness(v.provider, healthy, func(provider string) string { return readiness.ProviderAuthState(t.Context(), provider, opts) }, msg)
			if got.Ready || got.State != "proxy-down" || len(calls) != 0 {
				t.Errorf("%s with failed shared check: readiness %+v calls %q, want proxy-down and no status subprocess", v.provider, got, calls)
			}
		}
	}
	vertex := readiness.DescribeProviderAuth("vertex", "config-invalid", msg)
	if !strings.Contains(vertex, "most often an unset Google Cloud project") || !strings.Contains(vertex, "CCP_VERTEX_PROJECT") {
		t.Errorf("Vertex project remedy changed: %q", vertex)
	}
}
