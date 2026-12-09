package compose_test

import (
	json "encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestProxyPickerIdentities(t *testing.T) {
	ollama := [][2]string{{"ollama/gemma4:31b", "ollama"}, {"ollama/glm-5.3-flash", "ollama"}}
	var listing [][2]string
	listing = append(listing, [2]string{"gemini-4-argon", "vertex"}, [2]string{"vertex/gemini-4-argon", "vertex"})
	for _, model := range []string{"gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-neon"} {
		listing = append(listing, [2]string{"gemini/" + model, "gemini"})
	}
	for _, model := range []string{"gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-neon", "gemini-pro-orchestrator-carbon", "gemini-pro-orchestrator-neon"} {
		listing = append(listing, [2]string{"antigravity/" + model, "antigravity"})
	}
	listing = append(listing, ollama...)
	tests := map[string]struct{ check func(*testing.T) }{
		"success: billed providers are distinct in discovery": {func(t *testing.T) {
			h, _ := newGeminiHarness(t, listing)
			want := []geminiPickerRow{
				geminiPicker("claude-gemini-4-argon[1m]", "gemini-4-argon (Vertex AI)", 1000000),
				geminiPicker("claude-gemini/gemini-4-carbon[1m]", "gemini/gemini-4-carbon (Gemini API)", 1000000),
				geminiPicker("claude-gemini/gemini-4-hydrogen[1m]", "gemini/gemini-4-hydrogen (Gemini API)", 1000000),
				geminiPicker("claude-gemini/gemini-4-neon[1m]", "gemini/gemini-4-neon (Gemini API)", 1000000),
				geminiPicker("claude-antigravity/gemini-4-carbon[1m]", "antigravity/gemini-4-carbon (Google AI Ultra plan)", 1000000),
				geminiPicker("claude-antigravity/gemini-4-hydrogen[1m]", "antigravity/gemini-4-hydrogen (Google AI Ultra plan)", 1000000),
				geminiPicker("claude-antigravity/gemini-4-neon[1m]", "antigravity/gemini-4-neon (Google AI Ultra plan)", 512000),
				geminiPicker("claude-antigravity/gemini-pro-orchestrator-carbon[1m]", "antigravity/gemini-pro-orchestrator-carbon (Google AI Ultra plan)", 1000000),
				geminiPicker("claude-antigravity/gemini-pro-orchestrator-neon[1m]", "antigravity/gemini-pro-orchestrator-neon (Google AI Ultra plan)", 512000),
				geminiPicker("claude-ollama/gemma4:31b", "ollama/gemma4:31b (Ollama Cloud)", 200000),
				geminiPicker("claude-ollama/glm-5.3-flash", "ollama/glm-5.3-flash (Ollama Cloud)", 200000),
			}
			rows := geminiAdvertised(t, h)
			wantDefault := []geminiPickerRow{geminiPicker("claude-grok-4.7[1m]", "Grok 4.7", 500000), geminiPicker("claude-grok-4.6[1m]", "Grok 4.6", 500000), geminiPicker("claude-grok-4.5[1m]", "Grok 4.5", 500000)}
			if len(rows) < len(wantDefault) {
				t.Fatalf("missing default Grok rows: %+v", rows)
			}
			mustDiff(t, "default Grok prefix", wantDefault, rows[:len(wantDefault)])
			seen := make(map[string]bool)
			var got []geminiPickerRow
			for _, row := range rows {
				if seen[row.ID] || strings.HasPrefix(row.ID, "claude-google-ai/") {
					t.Errorf("unexpected duplicate or retired row: %+v", row)
				}
				seen[row.ID] = true
				if slices.ContainsFunc(listing, func(listed [2]string) bool { return strings.TrimSuffix(row.ID, "[1m]") == "claude-"+listed[0] }) {
					got = append(got, row)
				}
			}
			mustDiff(t, "supplied provider subsequence", want, got)
		}},
		"success: ollama picker uses tagged unmeasured ids": {func(t *testing.T) {
			h, _ := newGeminiHarness(t, ollama)
			var got []geminiPickerRow
			for _, row := range geminiAdvertised(t, h) {
				if strings.HasPrefix(row.ID, "claude-ollama/") {
					got = append(got, row)
				}
			}
			want := []geminiPickerRow{geminiPicker("claude-ollama/gemma4:31b", "ollama/gemma4:31b (Ollama Cloud)", 200000), geminiPicker("claude-ollama/glm-5.3-flash", "ollama/glm-5.3-flash (Ollama Cloud)", 200000)}
			mustDiff(t, "Ollama Cloud picker", want, got)
		}},
		"success: ollama preserves model tag on the wire": {func(t *testing.T) {
			h, p := newGeminiHarness(t, ollama)
			const backend = "ollama/gemma4:31b"
			const picker = "claude-" + backend
			p.queue(geminiAnswer{status: http.StatusOK, contentType: "application/json", body: `{"type":"message","model":"` + backend + `","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}`})
			body := `{"model":"` + picker + `","max_tokens":16,"messages":[{"role":"user","content":"hello"}],"tools":[{"name":"EnterPlanMode","input_schema":{"type":"object"}},{"name":"Read","input_schema":{"type":"object"}}]}`
			status, _, raw := h.do(http.MethodPost, "/v1/messages", body, http.Header{"Authorization": {geminiCredentialMarker}, "X-Api-Key": {geminiKeyMarker}})
			mustDiff(t, "HTTP status", http.StatusOK, status)
			mustDiff(t, "client model", picker, decodeJSONObject(t, raw)["model"])
			mustDiff(t, "native requests", int64(0), h.anthropicHits.Load())
			received := p.received()
			mustDiff(t, "proxy requests", 1, len(received))
			f := received[0]
			mustDiff(t, "forwarded model", backend, f.model)
			mustDiff(t, "forwarded Authorization", "", f.header.Get("Authorization"))
			mustDiff(t, "forwarded API key", "", f.header.Get("X-Api-Key"))
			var got struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"tools"`
			}
			if err := json.Unmarshal(f.body, &got); err != nil {
				t.Fatal(err)
			}
			var tools []string
			for _, tool := range got.Tools {
				tools = append(tools, tool.Name)
			}
			mustDiff(t, "forwarded tools", []string{"Read"}, tools)
		}},
		"success: retired picker reaches only native transport": {func(t *testing.T) {
			p := &geminiProxy{next: geminiUsage(1000)}
			var mu sync.Mutex
			var received []string
			h := newHarness(t, harnessConfig{
				proxyModelsJSON: geminiListing(t, listing), proxyHandler: p.serve, disableTrace: true, disableUsage: true,
				anthropicHandler: func(w http.ResponseWriter, r *http.Request) {
					model := providerModel(t, r)
					mu.Lock()
					received = append(received, model)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"type":"message","model":"`+model+`","content":[]}`)
				},
			})
			for _, row := range geminiAdvertised(t, h) {
				if strings.HasPrefix(row.ID, "claude-google-ai/") {
					t.Errorf("retired row listed: %+v", row)
				}
			}
			const picker = "claude-google-ai/gemini-4-carbon[1m]"
			status, _, _ := h.do(http.MethodPost, "/v1/messages", geminiMessage(picker, false), nil)
			mustDiff(t, "HTTP status", http.StatusOK, status)
			mustDiff(t, "proxy requests", 0, len(p.received()))
			mu.Lock()
			defer mu.Unlock()
			mustDiff(t, "native requests", []string{picker}, received)
		}},
	}
	for name, tt := range tests {
		t.Run(name, tt.check)
	}
}

func TestBilledProviderSentry(t *testing.T) {
	tests := map[string]struct{ check func(*testing.T) }{
		"error: plan and api refuse at their own thresholds": {func(t *testing.T) {
			for _, tt := range []struct {
				id, provider, label string
				trigger             int64
			}{
				{"antigravity/gemini-4-carbon", "antigravity", "Google AI Ultra plan", 1008576},
				{"antigravity/gemini-4-neon", "antigravity", "Google AI Ultra plan", 472000},
				{"gemini/gemini-4-neon", "gemini", "Gemini API", 1008576},
			} {
				h, p := newGeminiHarness(t, [][2]string{{tt.id, tt.provider}})
				picker := "claude-" + tt.id + "[1m]"
				const session = "billed-provider-window"
				runGeminiTurns(t, h, p, []geminiTurn{geminiForwarded(session, picker, tt.id, tt.trigger+1), geminiRefused(session, picker, tt.label, tt.trigger+1, tt.trigger)})
			}
		}},
		"error: plan overflow is not a generic provider refusal": {func(t *testing.T) {
			for _, tt := range []struct {
				id, provider string
				answer       geminiAnswer
				overflow     bool
			}{
				{"antigravity/gemini-4-carbon", "antigravity", geminiRefusal(), true},
				{"gemini-4-argon", "vertex", geminiRefusal(), true},
				{"antigravity/gemini-4-carbon", "antigravity", geminiError(http.StatusBadRequest, "stop_sequences is not supported by the Google AI Ultra plan"), false},
			} {
				h, p := newGeminiHarness(t, [][2]string{{tt.id, tt.provider}})
				p.queue(tt.answer)
				status, header, raw := h.do(http.MethodPost, "/v1/messages", geminiMessage("claude-"+tt.id+"[1m]", false), nil)
				forwarded := p.received()
				mustDiff(t, tt.id+": proxy requests", 1, len(forwarded))
				mustDiff(t, tt.id+": wire model", tt.id, forwarded[0].model)
				mustDiff(t, tt.id+": native requests", int64(0), h.anthropicHits.Load())
				if tt.overflow {
					mustDiff(t, tt.id+": HTTP status", http.StatusRequestEntityTooLarge, status)
					mustDiff(t, tt.id+": upstream status", "400", header.Get(geminiUpstreamStatusHeader))
					want := geminiOverflow("Input exceeds the model context window; compact and retry. (1000001 tokens > 1000000 tokens)", "first_turn", "upstream", len(forwarded[0].body), 0, "", 1000000)
					mustDiff(t, tt.id+": normalized refusal", want, decodeJSONObject(t, raw))
				} else {
					mustDiff(t, tt.id+": HTTP status", http.StatusBadRequest, status)
					mustDiff(t, tt.id+": original body", tt.answer.body, string(raw))
					mustDiff(t, tt.id+": content length", strconv.Itoa(len(tt.answer.body)), header.Get("Content-Length"))
					mustDiff(t, tt.id+": no normalization header", "", header.Get(geminiUpstreamStatusHeader))
				}
			}
		}},
	}
	for name, tt := range tests {
		t.Run(name, tt.check)
	}
}

func TestNativeAndCodexDispatch(t *testing.T) {
	tests := map[string]struct{ proxy, native []string }{
		"success: mythos stays on the native path": {[]string{"claude-gpt-5.6-terra", "claude-codex-gpt-5.6-terra"}, []string{"claude-opus-5[1m]", "claude-mythos-5-2", "claude-sonnet-4-5", "claude-haiku-4-5"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			p := &geminiProxy{next: geminiAnswer{status: http.StatusOK, contentType: "application/json", body: `{"type":"message","model":"gpt-5.6-terra","content":[]}`}}
			var mu sync.Mutex
			var received []string
			h := newHarness(t, harnessConfig{
				proxyModelsJSON: geminiListing(t, [][2]string{{"gpt-5.6-terra", "codex"}}), proxyHandler: p.serve, disableTrace: true, disableUsage: true,
				anthropicHandler: func(w http.ResponseWriter, r *http.Request) {
					id := providerModel(t, r)
					mu.Lock()
					received = append(received, id)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(w, `{"type":"message","model":%q,"content":[]}`, id)
				},
			})
			for _, id := range slices.Concat(tt.proxy, tt.native) {
				status, _, _ := h.do(http.MethodPost, "/v1/messages", `{"model":"`+id+`","max_tokens":1,"messages":[]}`, nil)
				mustDiff(t, id+": HTTP status", http.StatusOK, status)
			}
			var got []string
			for _, req := range p.received() {
				got = append(got, req.model)
			}
			mustDiff(t, "Codex wire IDs", []string{"gpt-5.6-terra", "gpt-5.6-terra"}, got)
			mu.Lock()
			defer mu.Unlock()
			mustDiff(t, "native wire IDs", tt.native, received)
		})
	}
}
