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

package compose_test

import (
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/catalog"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
)

const (
	// geminiSessionHeader names the session of a turn. The overflow guard keeps a session's usage per model.
	geminiSessionHeader = "X-Claude-Code-Session-Id"
	// geminiUpstreamStatusHeader names the upstream status behind a 413 the gateway rewrote.
	geminiUpstreamStatusHeader = "X-Model-Gateway-Upstream-Status"
	// geminiTrigger is a 1048576-token Gemini window less the guard's 40000 tokens of headroom.
	geminiTrigger = 1048576 - 40000
	// geminiVertexLabel and geminiGoogleAILabel are the provider labels a refusal names.
	geminiVertexLabel   = "Vertex AI"
	geminiGoogleAILabel = "Google AI Ultra plan"
	// geminiCredentialMarker and geminiKeyMarker stand in for a claude.ai credential the client sends;
	// they are fixture markers, not credentials.
	geminiCredentialMarker = "Bearer gemini-fixture-claude-credential"
	geminiKeyMarker        = "gemini-fixture-claude-key"
)

// geminiDevRows is what claude-code-proxy's dev branch lists for Vertex AI and Google AI: each Gemini 4
// model under its bare id and again as vertex/<id>, each spelling with its -fast Priority PayGo name,
// and the google-ai provider's fixed list under its antigravity/ prefix.
func geminiDevRows() [][2]string {
	models := []string{"gemini-4-argon", "gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-neon"}
	var rows [][2]string
	for _, model := range models {
		rows = append(rows, [2]string{model, "vertex"}, [2]string{model + "-fast", "vertex"})
	}
	for _, model := range models {
		rows = append(rows, [2]string{"vertex/" + model, "vertex"}, [2]string{"vertex/" + model + "-fast", "vertex"})
	}
	for _, model := range []string{"gemini-4-hydrogen", "gemini-4-neon", "gemini-4-carbon", "gemini-pro-orchestrator-carbon", "gemini-pro-orchestrator-neon"} {
		rows = append(rows, [2]string{"antigravity/" + model, "antigravity"})
	}
	return rows
}

// geminiListing renders the proxy's /v1/models document. claude-code-proxy names a row's provider in
// its display name, "<id> (<provider>)", which is how the gateway learns where the id routes.
func geminiListing(t *testing.T, rows [][2]string) string {
	t.Helper()
	type row struct {
		ID          string `json:"id"`
		DisplayName string `json:"display_name"`
	}
	var doc struct {
		Data []row `json:"data"`
	}
	for _, r := range rows {
		doc.Data = append(doc.Data, row{ID: r[0], DisplayName: r[0] + " (" + r[1] + ")"})
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal the proxy listing: %v", err)
	}
	return string(raw)
}

// geminiAnswer is the fake proxy's reply to one forwarded turn.
type geminiAnswer struct {
	status      int
	contentType string
	body        string
}

// geminiUsage answers with an event stream whose message_delta reports the turn's input tokens:
// the usage the overflow guard keeps for the next turn of the session.
func geminiUsage(inputTokens int64) geminiAnswer {
	return geminiAnswer{
		status:      http.StatusOK,
		contentType: "text/event-stream",
		body: fmt.Sprintf("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{},\"usage\":{\"input_tokens\":%d,\"output_tokens\":1}}\n\n", inputTokens) +
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
	}
}

// geminiError answers with an invalid_request_error carrying message, the shape in which
// claude-code-proxy passes a provider's refusal on.
func geminiError(status int, message string) geminiAnswer {
	return geminiAnswer{
		status:      status,
		contentType: "application/json",
		body:        `{"type":"error","error":{"type":"invalid_request_error","message":"` + message + `"}}`,
	}
}

// geminiRefusal is Gemini's own refusal of an over-long prompt as the proxy's vertex and google-ai
// providers pass it on: a 400 whose text names Gemini's counts, which the gateway does not read.
func geminiRefusal() geminiAnswer {
	return geminiError(http.StatusBadRequest, "400 The input token count (1100000) exceeds the maximum number of tokens allowed (1048576).")
}

// geminiForward is one turn as the fake proxy received it.
type geminiForward struct {
	model  string
	body   []byte
	header http.Header
}

// geminiProxy records every forwarded turn and answers it with the reply queued for it. Turns are
// sent one at a time, so the queued reply belongs to the turn in flight.
type geminiProxy struct {
	mu       sync.Mutex
	next     geminiAnswer
	forwards []geminiForward
}

func (p *geminiProxy) serve(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	var doc struct {
		Model string `json:"model"`
	}
	if err != nil || json.Unmarshal(body, &doc) != nil {
		doc.Model = "<unreadable forwarded request>"
	}
	p.mu.Lock()
	answer := p.next
	p.forwards = append(p.forwards, geminiForward{model: doc.Model, body: body, header: r.Header.Clone()})
	p.mu.Unlock()
	w.Header().Set("Content-Type", answer.contentType)
	w.WriteHeader(answer.status)
	_, _ = io.WriteString(w, answer.body)
}

func (p *geminiProxy) queue(answer geminiAnswer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.next = answer
}

func (p *geminiProxy) received() []geminiForward {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.forwards)
}

// newGeminiHarness starts the composed worker against a fake proxy that lists rows.
func newGeminiHarness(t *testing.T, rows [][2]string) (*harness, *geminiProxy) {
	t.Helper()
	p := &geminiProxy{next: geminiUsage(1000)}
	h := newHarness(t, harnessConfig{
		proxyModelsJSON: geminiListing(t, rows),
		proxyHandler:    p.serve,
		disableTrace:    true,
		disableUsage:    true,
	})
	return h, p
}

// geminiMessageTurn is one message of a client request.
type geminiMessageTurn struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// geminiMessage is a client turn as Claude Code sends it. A continuation carries an earlier assistant
// turn, which the gateway's overflow diagnostics report as the request's phase.
func geminiMessage(model string, continuation bool) string {
	messages := []geminiMessageTurn{{Role: "user", Content: "hello"}}
	if continuation {
		messages = append(messages, geminiMessageTurn{Role: "assistant", Content: "hi"}, geminiMessageTurn{Role: "user", Content: "go on"})
	}
	// A struct of strings and an int always encodes.
	raw, _ := json.Marshal(struct {
		Model     string              `json:"model"`
		MaxTokens int                 `json:"max_tokens"`
		Messages  []geminiMessageTurn `json:"messages"`
	}{Model: model, MaxTokens: 16, Messages: messages})
	return string(raw)
}

// geminiRecovery is the advice the gateway appends to an overflow refusal for each request phase.
var geminiRecovery = map[string]string{
	"first_turn":   "nothing to compact, the request has no prior turn: shrink the first prompt (a dispatched subagent's briefing) or route to a larger-window model",
	"continuation": "compact the conversation and retry",
}

// geminiOverflow is the error document the gateway answers an overflow with: lead, then its
// diagnostics. A zero tokens is a refusal with no count, reported as null tokens from a null source.
func geminiOverflow(lead, phase, refusedBy string, requestBytes int, tokens int64, from string, limit int64) map[string]any {
	measured := "tokens UNVERIFIED"
	var tokensValue, fromValue any
	if tokens != 0 {
		measured = fmt.Sprintf("%d tokens from %s", tokens, from)
		tokensValue, fromValue = float64(tokens), from
	}
	return map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    "request_too_large",
			"message": fmt.Sprintf("%s [model-gateway: phase %s, refused by %s; request %d bytes, %s, limit %d tokens; recovery: %s]", lead, phase, refusedBy, requestBytes, measured, limit, geminiRecovery[phase]),
			"overflow": map[string]any{
				"phase":         phase,
				"refused_by":    refusedBy,
				"request_bytes": float64(requestBytes),
				"tokens":        tokensValue,
				"tokens_from":   fromValue,
				"limit_tokens":  float64(limit),
			},
		},
	}
}

// geminiCrossing is the guard's own refusal of a turn whose session already passed the trigger.
type geminiCrossing struct {
	label          string
	usage, trigger int64
}

// geminiTurn is one client request of a session and what the worker must do with it. Exactly one
// of forward, native and crossing is set.
type geminiTurn struct {
	session string
	model   string       // the picker id the client sends
	answer  geminiAnswer // the proxy's reply if the turn reaches it
	forward string       // the id the proxy must receive
	native  bool         // the turn must go to api.anthropic.com instead
	// crossing is the guard's refusal of a turn that must reach no upstream.
	crossing *geminiCrossing
	status   int    // the client's status
	upstream string // when set, the X-Model-Gateway-Upstream-Status the client must get
}

// geminiForwarded is a turn the proxy receives as id and answers with usage input tokens.
func geminiForwarded(session, model, id string, usage int64) geminiTurn {
	return geminiTurn{session: session, model: model, answer: geminiUsage(usage), forward: id, status: http.StatusOK}
}

// geminiRefused is a turn the guard refuses because the session's previous usage passed trigger.
func geminiRefused(session, model, label string, usage, trigger int64) geminiTurn {
	return geminiTurn{session: session, model: model, crossing: &geminiCrossing{label: label, usage: usage, trigger: trigger}, status: http.StatusRequestEntityTooLarge}
}

// geminiNative is a turn that is no proxy route and goes to api.anthropic.com untouched.
func geminiNative(session, model string) geminiTurn {
	return geminiTurn{session: session, model: model, native: true, status: http.StatusOK}
}

// runGeminiTurns sends the turns in order and checks where each went and what the client got.
func runGeminiTurns(t *testing.T, h *harness, p *geminiProxy, turns []geminiTurn) {
	t.Helper()
	for i, turn := range turns {
		what := fmt.Sprintf("turn %d, %s on session %q", i+1, turn.model, turn.session)
		before, nativeBefore := len(p.received()), h.anthropicHits.Load()
		answer := turn.answer
		if answer.status == 0 {
			// A turn that must not reach the proxy still gets a well-formed reply if it does, so the
			// check below reports where it went rather than a broken connection.
			answer = geminiUsage(1000)
		}
		p.queue(answer)
		body := geminiMessage(turn.model, false)
		status, header, raw := h.do(http.MethodPost, "/v1/messages", body, http.Header{geminiSessionHeader: {turn.session}})
		var ids []string
		for _, f := range p.received()[before:] {
			ids = append(ids, f.model)
		}
		mustDiff(t, what+": client status", turn.status, status)
		if turn.upstream != "" {
			mustDiff(t, what+": "+geminiUpstreamStatusHeader, turn.upstream, header.Get(geminiUpstreamStatusHeader))
		}
		switch {
		case turn.forward != "":
			mustDiff(t, what+": ids the proxy received", []string{turn.forward}, ids)
			mustDiff(t, what+": turns sent to api.anthropic.com", nativeBefore, h.anthropicHits.Load())
		case turn.native:
			mustDiff(t, what+": ids the proxy received", []string(nil), ids)
			mustDiff(t, what+": turns sent to api.anthropic.com", nativeBefore+1, h.anthropicHits.Load())
		case turn.crossing != nil:
			c := turn.crossing
			lead := fmt.Sprintf("Prompt is too long for the %s context window; compact and retry. (%d tokens > %d tokens)", c.label, c.usage, c.trigger)
			mustDiff(t, what+": ids the proxy received", []string(nil), ids)
			mustDiff(t, what+": turns sent to api.anthropic.com", nativeBefore, h.anthropicHits.Load())
			mustDiff(t, what+": the guard's refusal", geminiOverflow(lead, "first_turn", "gateway_sentry", len(body), c.usage, "previous_turn_usage", c.trigger), decodeJSONObject(t, raw))
			mustDiff(t, what+": "+geminiUpstreamStatusHeader+" of a refusal no upstream made", "", header.Get(geminiUpstreamStatusHeader))
		default:
			t.Fatalf("%s: the turn names no expected destination", what)
		}
	}
}

// geminiPickerRow is one row of the worker's GET /v1/models, which Claude Code's picker shows.
type geminiPickerRow struct {
	ID          string `json:"id"`
	DisplayName string `json:"display_name"`
	Type        string `json:"type"`
	Window      int64  `json:"max_input_tokens"`
}

// geminiAdvertised reads the picker rows the worker advertises.
func geminiAdvertised(t *testing.T, h *harness) []geminiPickerRow {
	t.Helper()
	status, _, raw := h.do(http.MethodGet, "/v1/models", "", nil)
	mustDiff(t, "GET /v1/models status", http.StatusOK, status)
	var doc struct {
		Data []geminiPickerRow `json:"data"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("decode GET /v1/models: %v", err)
	}
	return doc.Data
}

// geminiPickerSet counts the picker rows that name a Gemini or Google model. Upstream decides which
// rows the picker holds, not their order, so the rows are a set; the count shows a duplicate row.
func geminiPickerSet(rows []geminiPickerRow) map[geminiPickerRow]int {
	set := map[geminiPickerRow]int{}
	for _, row := range rows {
		if strings.Contains(row.ID, "gemini") || strings.Contains(row.ID, "google") {
			set[row]++
		}
	}
	return set
}

// geminiWantSet is the set of the given rows, each held once.
func geminiWantSet(groups ...[]geminiPickerRow) map[geminiPickerRow]int {
	set := map[geminiPickerRow]int{}
	for _, rows := range groups {
		for _, row := range rows {
			set[row]++
		}
	}
	return set
}

// geminiPicker is a picker row of the model the gateway advertises as id.
func geminiPicker(id, displayName string, window int64) geminiPickerRow {
	return geminiPickerRow{ID: id, DisplayName: displayName, Type: "model", Window: window}
}

// geminiDevPicker is the picker for geminiDevRows: one row per Gemini 4 model and per -fast name,
// under the bare spelling, and the five Google AI rows.
func geminiDevPicker() []geminiPickerRow {
	var rows []geminiPickerRow
	for _, model := range []string{"gemini-4-argon", "gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-neon"} {
		rows = append(rows,
			geminiPicker("claude-"+model+"[1m]", model+" (Vertex AI)", 1000000),
			geminiPicker("claude-"+model+"-fast[1m]", model+"-fast (Vertex AI)", 1000000),
		)
	}
	return append(rows, geminiGoogleAIPicker()...)
}

// geminiGoogleAIPicker is the picker row of each model the google-ai provider lists.
func geminiGoogleAIPicker() []geminiPickerRow {
	return []geminiPickerRow{
		geminiPicker("claude-antigravity/gemini-4-hydrogen[1m]", "antigravity/gemini-4-hydrogen (Google AI Ultra plan)", 1000000),
		geminiPicker("claude-antigravity/gemini-4-neon[1m]", "antigravity/gemini-4-neon (Google AI Ultra plan)", 512000),
		geminiPicker("claude-antigravity/gemini-4-carbon[1m]", "antigravity/gemini-4-carbon (Google AI Ultra plan)", 1000000),
		geminiPicker("claude-antigravity/gemini-pro-orchestrator-carbon[1m]", "antigravity/gemini-pro-orchestrator-carbon (Google AI Ultra plan)", 1000000),
		geminiPicker("claude-antigravity/gemini-pro-orchestrator-neon[1m]", "antigravity/gemini-pro-orchestrator-neon (Google AI Ultra plan)", 512000),
	}
}

// TestGeminiOverflowRefusalAtTheWorker decides how the worker answers Gemini's own refusal of an
// over-long prompt, which the proxy's vertex and google-ai providers pass on as a 400 with Google's
// text: with the 413 that makes Claude Code compact, naming the upstream's 400. The gateway does not
// read Gemini's counts. The limit it reports is the row's configured window, and the count is the
// session's previous turn usage, or none on a fresh session. Any other 400 passes through unchanged.
// Each refused turn reaches the proxy once: the gateway answers the 400, it does not retry it.
func TestGeminiOverflowRefusalAtTheWorker(t *testing.T) {
	const session = "gemini-overflow"
	tests := map[string]struct {
		earlier        string // picker id of an earlier turn of the session; empty on a fresh session
		earlierForward string
		earlierUsage   int64
		model          string
		forward        string
		answer         geminiAnswer
		limit          int64 // limit the 413 reports; zero when the 400 must pass through
	}{
		"success: Google AI Carbon on a fresh session reports its configured window and no count": {
			model: "claude-antigravity/gemini-4-carbon[1m]", forward: "antigravity/gemini-4-carbon", answer: geminiRefusal(), limit: 1000000,
		},
		"success: Google AI Neon reports its own 512000 window, not the 1048576 Gemini's text names": {
			model: "claude-antigravity/gemini-4-neon[1m]", forward: "antigravity/gemini-4-neon", answer: geminiRefusal(), limit: 512000,
		},
		"success: Vertex AI Argon on a fresh session reports its configured window and no count": {
			model: "claude-gemini-4-argon[1m]", forward: "gemini-4-argon", answer: geminiRefusal(), limit: 1000000,
		},
		"success: Google AI Carbon after an earlier turn reports that turn's usage, not Gemini's count": {
			earlier: "claude-antigravity/gemini-4-carbon[1m]", earlierForward: "antigravity/gemini-4-carbon", earlierUsage: 300000,
			model: "claude-antigravity/gemini-4-carbon[1m]", forward: "antigravity/gemini-4-carbon", answer: geminiRefusal(), limit: 1000000,
		},
		"success: Vertex AI Argon after an earlier turn reports that turn's usage, not Gemini's count": {
			earlier: "claude-gemini-4-argon[1m]", earlierForward: "gemini-4-argon", earlierUsage: 300000,
			model: "claude-gemini-4-argon[1m]", forward: "gemini-4-argon", answer: geminiRefusal(), limit: 1000000,
		},
		"success: a Vertex AI -fast name reports the usage its base name recorded": {
			earlier: "claude-gemini-4-carbon[1m]", earlierForward: "gemini-4-carbon", earlierUsage: 300000,
			model: "claude-gemini-4-carbon-fast[1m]", forward: "gemini-4-carbon-fast", answer: geminiRefusal(), limit: 1000000,
		},
		"error: a 400 about something else passes through byte for byte": {
			model: "claude-antigravity/gemini-4-carbon[1m]", forward: "antigravity/gemini-4-carbon",
			answer: geminiError(http.StatusBadRequest, "stop_sequences is not supported by the Google AI Ultra plan"),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, p := newGeminiHarness(t, geminiDevRows())
			continuation := tt.earlier != ""
			if continuation {
				runGeminiTurns(t, h, p, []geminiTurn{geminiForwarded(session, tt.earlier, tt.earlierForward, tt.earlierUsage)})
			}

			before := len(p.received())
			p.queue(tt.answer)
			status, header, raw := h.do(http.MethodPost, "/v1/messages", geminiMessage(tt.model, continuation), http.Header{geminiSessionHeader: {session}})

			received := p.received()
			mustDiff(t, "requests the refused turn sent to the proxy", 1, len(received)-before)
			last := received[len(received)-1]
			mustDiff(t, "id the proxy received", tt.forward, last.model)
			mustDiff(t, "turns sent to api.anthropic.com", int64(0), h.anthropicHits.Load())
			if tt.limit == 0 {
				mustDiff(t, "client status", http.StatusBadRequest, status)
				mustDiff(t, "body the client got", tt.answer.body, string(raw))
				mustDiff(t, "Content-Length", strconv.Itoa(len(tt.answer.body)), header.Get("Content-Length"))
				mustDiff(t, geminiUpstreamStatusHeader+" of a passed-through error", "", header.Get(geminiUpstreamStatusHeader))
				return
			}
			mustDiff(t, "client status", http.StatusRequestEntityTooLarge, status)
			mustDiff(t, geminiUpstreamStatusHeader, "400", header.Get(geminiUpstreamStatusHeader))
			mustDiff(t, "Content-Type", "application/json", header.Get("Content-Type"))
			phase, stand := "first_turn", tt.earlierUsage
			if continuation {
				phase = "continuation"
			}
			if stand == 0 {
				stand = tt.limit + 1
			}
			lead := fmt.Sprintf("Input exceeds the model context window; compact and retry. (%d tokens > %d tokens)", stand, tt.limit)
			// request_bytes counts the request as forwarded, which is what the upstream refused.
			want := geminiOverflow(lead, phase, "upstream", len(last.body), tt.earlierUsage, "previous_turn_usage", tt.limit)
			mustDiff(t, "the rewritten refusal", want, decodeJSONObject(t, raw))
		})
	}
}

// TestGeminiFastNamesForwardWithoutClaudeCredentials decides what reaches the proxy for both new
// spellings of a Priority PayGo name: the id with its suffix, no claude.ai credential and no
// plan-mode tool; and that the reply names the picker id the client chose.
func TestGeminiFastNamesForwardWithoutClaudeCredentials(t *testing.T) {
	tests := map[string]struct{ model, forward string }{
		"success: the bare -fast spelling": {
			model: "claude-gemini-4-carbon-fast[1m]", forward: "gemini-4-carbon-fast",
		},
		"success: the vertex/ -fast spelling": {
			model: "claude-vertex/gemini-4-carbon-fast[1m]", forward: "vertex/gemini-4-carbon-fast",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, p := newGeminiHarness(t, geminiDevRows())
			p.queue(geminiAnswer{
				status:      http.StatusOK,
				contentType: "application/json",
				body:        `{"type":"message","model":"` + tt.forward + `","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}`,
			})
			body := `{"model":"` + tt.model + `","max_tokens":16,"messages":[{"role":"user","content":"hello"}],` +
				`"tools":[{"name":"EnterPlanMode","input_schema":{"type":"object"}},{"name":"Read","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}]}`
			status, _, raw := h.do(http.MethodPost, "/v1/messages", body, http.Header{"Authorization": {geminiCredentialMarker}, "X-Api-Key": {geminiKeyMarker}})

			mustDiff(t, "client status", http.StatusOK, status)
			var reply struct {
				Model string `json:"model"`
			}
			if err := json.Unmarshal(raw, &reply); err != nil {
				t.Fatalf("decode the reply: %v", err)
			}
			mustDiff(t, "model the reply names", tt.model, reply.Model)
			received := p.received()
			mustDiff(t, "requests the turn sent to the proxy", 1, len(received))
			forwarded := received[0]
			mustDiff(t, "id the proxy received", tt.forward, forwarded.model)
			var doc struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"tools"`
			}
			if err := json.Unmarshal(forwarded.body, &doc); err != nil {
				t.Fatalf("decode the forwarded request: %v", err)
			}
			var tools []string
			for _, tool := range doc.Tools {
				tools = append(tools, tool.Name)
			}
			mustDiff(t, "tools the proxy received", []string{"Read"}, tools)
			mustDiff(t, "Authorization the proxy received", []string(nil), forwarded.header.Values("Authorization"))
			mustDiff(t, "X-Api-Key the proxy received", []string(nil), forwarded.header.Values("X-Api-Key"))
			mustDiff(t, "turns sent to api.anthropic.com", int64(0), h.anthropicHits.Load())
		})
	}
}

// TestGeminiFastNamesHaveNoRowOfTheirOwn is a unit check of the window table: a Gemini 4 Priority
// PayGo name shares its model's window row rather than carrying an equal row of its own.
func TestGeminiFastNamesHaveNoRowOfTheirOwn(t *testing.T) {
	tests := map[string]struct{ id string }{
		"success: gemini-4-argon-fast":           {"gemini-4-argon-fast"},
		"success: gemini-4-carbon-fast":          {"gemini-4-carbon-fast"},
		"success: gemini-4-hydrogen-fast":        {"gemini-4-hydrogen-fast"},
		"success: gemini-4-neon-fast":            {"gemini-4-neon-fast"},
		"success: vertex/gemini-4-argon-fast":    {"vertex/gemini-4-argon-fast"},
		"success: vertex/gemini-4-carbon-fast":   {"vertex/gemini-4-carbon-fast"},
		"success: vertex/gemini-4-hydrogen-fast": {"vertex/gemini-4-hydrogen-fast"},
		"success: vertex/gemini-4-neon-fast":     {"vertex/gemini-4-neon-fast"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var own []string
			for _, row := range policy.Rows() {
				if row.BackendID == tt.id {
					own = append(own, row.Measurement)
				}
			}
			mustDiff(t, "window rows keyed by "+tt.id, []string(nil), own)
		})
	}
}

// TestGeminiFastNameSharesItsModelsGuard decides that a Gemini 4 model and its -fast Priority PayGo
// name are one model to the overflow guard within one spelling, so a session can switch between
// them, while each turn reaches the proxy under the name the client chose: the suffix is what asks
// Vertex AI for the priority tier. The bare and vertex/ spellings keep separate guards.
func TestGeminiFastNameSharesItsModelsGuard(t *testing.T) {
	const s = "gemini-fast-session"
	tests := map[string]struct{ turns []geminiTurn }{
		"success: Carbon's -fast name and its base name share one guard": {[]geminiTurn{
			geminiForwarded(s, "claude-gemini-4-carbon-fast[1m]", "gemini-4-carbon-fast", geminiTrigger+1),
			geminiRefused(s, "claude-gemini-4-carbon[1m]", geminiVertexLabel, geminiTrigger+1, geminiTrigger),
			// The refusal latched the shared state, so the next turn on either name goes through.
			geminiForwarded(s, "claude-gemini-4-carbon-fast[1m]", "gemini-4-carbon-fast", 1000),
		}},
		"success: Carbon's base name and its -fast name share one guard": {[]geminiTurn{
			geminiForwarded(s, "claude-gemini-4-carbon[1m]", "gemini-4-carbon", geminiTrigger+1),
			geminiRefused(s, "claude-gemini-4-carbon-fast[1m]", geminiVertexLabel, geminiTrigger+1, geminiTrigger),
		}},
		"success: Argon's -fast name and its base name share one guard": {[]geminiTurn{
			geminiForwarded(s, "claude-gemini-4-argon-fast[1m]", "gemini-4-argon-fast", geminiTrigger+1),
			geminiRefused(s, "claude-gemini-4-argon[1m]", geminiVertexLabel, geminiTrigger+1, geminiTrigger),
		}},
		"success: Hydrogen's -fast name and its base name share one guard": {[]geminiTurn{
			geminiForwarded(s, "claude-gemini-4-hydrogen-fast[1m]", "gemini-4-hydrogen-fast", geminiTrigger+1),
			geminiRefused(s, "claude-gemini-4-hydrogen[1m]", geminiVertexLabel, geminiTrigger+1, geminiTrigger),
		}},
		"success: Neon's -fast name and its base name share one guard": {[]geminiTurn{
			geminiForwarded(s, "claude-gemini-4-neon-fast[1m]", "gemini-4-neon-fast", geminiTrigger+1),
			geminiRefused(s, "claude-gemini-4-neon[1m]", geminiVertexLabel, geminiTrigger+1, geminiTrigger),
		}},
		"success: at the trigger every turn reaches the proxy under the name the client chose": {[]geminiTurn{
			geminiForwarded(s, "claude-gemini-4-carbon-fast[1m]", "gemini-4-carbon-fast", geminiTrigger),
			geminiForwarded(s, "claude-gemini-4-carbon[1m]", "gemini-4-carbon", 1000),
			geminiForwarded(s, "claude-gemini-4-carbon-fast[1m]", "gemini-4-carbon-fast", 1000),
		}},
		"success: the vertex/ spellings of a model and its -fast name share one guard": {[]geminiTurn{
			geminiForwarded(s, "claude-vertex/gemini-4-carbon-fast[1m]", "vertex/gemini-4-carbon-fast", geminiTrigger+1),
			geminiRefused(s, "claude-vertex/gemini-4-carbon[1m]", geminiVertexLabel, geminiTrigger+1, geminiTrigger),
		}},
		"success: the vertex/ -fast name and the bare base name keep separate guards": {[]geminiTurn{
			geminiForwarded(s, "claude-vertex/gemini-4-carbon-fast[1m]", "vertex/gemini-4-carbon-fast", geminiTrigger+1),
			geminiForwarded(s, "claude-gemini-4-carbon[1m]", "gemini-4-carbon", 1000),
		}},
		"success: the bare -fast name and the vertex/ base name keep separate guards": {[]geminiTurn{
			geminiForwarded(s, "claude-gemini-4-carbon-fast[1m]", "gemini-4-carbon-fast", geminiTrigger+1),
			geminiForwarded(s, "claude-vertex/gemini-4-carbon[1m]", "vertex/gemini-4-carbon", 1000),
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, p := newGeminiHarness(t, geminiDevRows())
			runGeminiTurns(t, h, p, tt.turns)
		})
	}
}

// TestGeminiWindowsAtTheWorker decides each row's three windows as the worker shows them: the
// picker advertises the configured window, capped at the [1m] alias's 1000000, and the guard
// refuses a turn only once the previous turn's usage passed the backend window less 40000.
func TestGeminiWindowsAtTheWorker(t *testing.T) {
	const s = "gemini-window-session"
	tests := map[string]struct {
		model, forward, label string
		advertised, trigger   int64
	}{
		"success: Google AI Carbon advertises 1000000 and refuses only past 1008576": {
			model: "claude-antigravity/gemini-4-carbon[1m]", forward: "antigravity/gemini-4-carbon", label: geminiGoogleAILabel, advertised: 1000000, trigger: 1008576,
		},
		"success: Google AI Neon advertises 512000 and refuses only past 472000": {
			model: "claude-antigravity/gemini-4-neon[1m]", forward: "antigravity/gemini-4-neon", label: geminiGoogleAILabel, advertised: 512000, trigger: 472000,
		},
		"success: Vertex AI Carbon advertises 1000000 and refuses only past 1008576": {
			model: "claude-gemini-4-carbon[1m]", forward: "gemini-4-carbon", label: geminiVertexLabel, advertised: 1000000, trigger: 1008576,
		},
		"success: Vertex AI Neon keeps Vertex AI's window, not Google AI's 512000": {
			model: "claude-gemini-4-neon[1m]", forward: "gemini-4-neon", label: geminiVertexLabel, advertised: 1000000, trigger: 1008576,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, p := newGeminiHarness(t, geminiDevRows())
			var windows []int64
			for _, row := range geminiAdvertised(t, h) {
				if row.ID == tt.model {
					windows = append(windows, row.Window)
				}
			}
			mustDiff(t, "advertised windows of "+tt.model, []int64{tt.advertised}, windows)
			runGeminiTurns(t, h, p, []geminiTurn{
				// Usage at the trigger is not past it.
				geminiForwarded(s, tt.model, tt.forward, tt.trigger),
				geminiForwarded(s, tt.model, tt.forward, tt.trigger+1),
				geminiRefused(s, tt.model, tt.label, tt.trigger+1, tt.trigger),
			})
		})
	}
}

// TestGeminiNamesThatAreNotTiers decides the names that look like a Priority PayGo or Google AI
// name and are not one: -fast on any other Gemini id, -ultrafast on a Gemini 4 id, the
// vertex/google/ spelling, the orchestrator id without its model suffix, the provider's obsolete
// google-ai-plan spelling, and aliases invented from listed ids. Absent from the listing, none is a
// proxy route and the turn goes to api.anthropic.com. Listed, each is an unmeasured row of its own
// with no [1m] alias that shares no guard with the model it resembles. Every case compares the
// whole set of Gemini and Google picker rows, each held once.
func TestGeminiNamesThatAreNotTiers(t *testing.T) {
	const s = "gemini-not-a-tier"
	listed := func(provider string, ids ...string) [][2]string {
		rows := geminiDevRows()
		for _, id := range ids {
			rows = append(rows, [2]string{id, provider})
		}
		return rows
	}
	flash := geminiPicker("claude-gemini-3.5-flash[1m]", "gemini-3.5-flash (Vertex AI)", 1000000)
	tests := map[string]struct {
		rows  [][2]string
		extra []geminiPickerRow // picker rows beyond geminiDevPicker
		turns []geminiTurn
	}{
		"error: gemini-3.5-flash-fast is not routed when absent from the listing": {
			rows:  listed("vertex", "gemini-3.5-flash"),
			extra: []geminiPickerRow{flash},
			turns: []geminiTurn{geminiNative(s, "claude-gemini-3.5-flash-fast")},
		},
		"error: listed, gemini-3.5-flash-fast is an unmeasured model of its own with no guard": {
			rows: listed("vertex", "gemini-3.5-flash", "gemini-3.5-flash-fast"),
			extra: []geminiPickerRow{
				flash,
				geminiPicker("claude-gemini-3.5-flash-fast", "gemini-3.5-flash-fast (Vertex AI)", 200000),
			},
			turns: []geminiTurn{
				geminiForwarded(s, "claude-gemini-3.5-flash-fast", "gemini-3.5-flash-fast", geminiTrigger+1),
				geminiForwarded(s, "claude-gemini-3.5-flash-fast", "gemini-3.5-flash-fast", 1000),
				geminiForwarded(s, "claude-gemini-3.5-flash[1m]", "gemini-3.5-flash", 1000),
			},
		},
		"error: listed, gemini-3.5-flash-fast neither reads nor resets gemini-3.5-flash's guard": {
			rows: listed("vertex", "gemini-3.5-flash", "gemini-3.5-flash-fast"),
			extra: []geminiPickerRow{
				flash,
				geminiPicker("claude-gemini-3.5-flash-fast", "gemini-3.5-flash-fast (Vertex AI)", 200000),
			},
			turns: []geminiTurn{
				geminiForwarded(s, "claude-gemini-3.5-flash[1m]", "gemini-3.5-flash", geminiTrigger+1),
				geminiForwarded(s, "claude-gemini-3.5-flash-fast", "gemini-3.5-flash-fast", 1000),
				geminiRefused(s, "claude-gemini-3.5-flash[1m]", geminiVertexLabel, geminiTrigger+1, geminiTrigger),
			},
		},
		"error: gemini-4-argon-ultrafast is not routed when absent from the listing": {
			rows:  geminiDevRows(),
			turns: []geminiTurn{geminiNative(s, "claude-gemini-4-argon-ultrafast[1m]")},
		},
		"error: listed, gemini-4-argon-ultrafast is an unmeasured model of its own, not a tier of Argon": {
			rows:  listed("vertex", "gemini-4-argon-ultrafast"),
			extra: []geminiPickerRow{geminiPicker("claude-gemini-4-argon-ultrafast", "gemini-4-argon-ultrafast (Vertex AI)", 200000)},
			turns: []geminiTurn{
				geminiForwarded(s, "claude-gemini-4-argon-ultrafast", "gemini-4-argon-ultrafast", geminiTrigger+1),
				geminiForwarded(s, "claude-gemini-4-argon[1m]", "gemini-4-argon", 1000),
			},
		},
		"error: vertex/google/gemini-4-argon is not routed when absent from the listing": {
			rows:  geminiDevRows(),
			turns: []geminiTurn{geminiNative(s, "claude-vertex/google/gemini-4-argon[1m]")},
		},
		"error: vertex/google/gemini-4-argon-fast is not routed when absent from the listing": {
			rows:  geminiDevRows(),
			turns: []geminiTurn{geminiNative(s, "claude-vertex/google/gemini-4-argon-fast[1m]")},
		},
		"error: an alias invented from a vertex/google/ id is not routed": {
			rows:  geminiDevRows(),
			turns: []geminiTurn{geminiNative(s, "claude-google/gemini-4-argon[1m]")},
		},
		"error: the orchestrator id without its model suffix is not routed when absent from the listing": {
			rows:  geminiDevRows(),
			turns: []geminiTurn{geminiNative(s, "claude-antigravity/gemini-pro-orchestrator")},
		},
		"error: listed, the orchestrator id without its model suffix is an unmeasured row with no guard": {
			rows: listed("antigravity", "antigravity/gemini-pro-orchestrator", "antigravity/gemini-9-xenon"),
			extra: []geminiPickerRow{
				geminiPicker("claude-antigravity/gemini-pro-orchestrator", "antigravity/gemini-pro-orchestrator (Google AI Ultra plan)", 200000),
				geminiPicker("claude-antigravity/gemini-9-xenon", "antigravity/gemini-9-xenon (Google AI Ultra plan)", 200000),
			},
			turns: []geminiTurn{
				geminiForwarded(s, "claude-antigravity/gemini-pro-orchestrator", "antigravity/gemini-pro-orchestrator", geminiTrigger+1),
				geminiForwarded(s, "claude-antigravity/gemini-pro-orchestrator", "antigravity/gemini-pro-orchestrator", 1000),
				geminiForwarded(s, "claude-antigravity/gemini-pro-orchestrator-carbon[1m]", "antigravity/gemini-pro-orchestrator-carbon", 1000),
			},
		},
		"error: aliases invented from a listed unmeasured id are not routed": {
			rows: append(listed("vertex", "gemini-3.5-flash-fast"), [2]string{"antigravity/gemini-9-xenon", "antigravity"}),
			extra: []geminiPickerRow{
				geminiPicker("claude-gemini-3.5-flash-fast", "gemini-3.5-flash-fast (Vertex AI)", 200000),
				geminiPicker("claude-antigravity/gemini-9-xenon", "antigravity/gemini-9-xenon (Google AI Ultra plan)", 200000),
			},
			turns: []geminiTurn{
				geminiNative(s, "claude-vertex/gemini-3.5-flash-fast"),
				geminiNative(s, "claude-gemini-9-xenon"),
			},
		},
		"error: the obsolete google-ai-plan/ spelling is not routed when absent from the listing": {
			rows:  geminiDevRows(),
			turns: []geminiTurn{geminiNative(s, "claude-google-ai-plan/gemini-4-carbon[1m]")},
		},
		"error: listed, the obsolete google-ai-plan/ spelling has no window row, no [1m] alias, no plan label and no guard": {
			rows:  listed("google-ai-plan", "google-ai-plan/gemini-4-carbon"),
			extra: []geminiPickerRow{geminiPicker("claude-google-ai-plan/gemini-4-carbon", "google-ai-plan/gemini-4-carbon (Google-ai-plan)", 200000)},
			turns: []geminiTurn{
				geminiForwarded(s, "claude-google-ai-plan/gemini-4-carbon", "google-ai-plan/gemini-4-carbon", geminiTrigger+1),
				geminiForwarded(s, "claude-google-ai-plan/gemini-4-carbon", "google-ai-plan/gemini-4-carbon", 1000),
				geminiForwarded(s, "claude-antigravity/gemini-4-carbon[1m]", "antigravity/gemini-4-carbon", 1000),
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, p := newGeminiHarness(t, tt.rows)
			mustDiff(t, "Gemini and Google picker rows", geminiWantSet(geminiDevPicker(), tt.extra), geminiPickerSet(geminiAdvertised(t, h)))
			runGeminiTurns(t, h, p, tt.turns)
		})
	}
}

// TestGeminiLearnedCapStaysWithItsModel decides where a cap learned from Gemini's refusal applies.
// The refusal carries no count the gateway reads, so the session's previous usage becomes the
// model's ceiling and its trigger drops 40000 below it. The ceiling belongs to the model the refusal
// was for, a -fast name included, and to no other model or spelling.
func TestGeminiLearnedCapStaysWithItsModel(t *testing.T) {
	const (
		refusedSession = "gemini-refused"
		probeSession   = "gemini-probe"
		ceiling        = 300000
		learned        = ceiling - 40000
	)
	learn := []geminiTurn{
		geminiForwarded(refusedSession, "claude-gemini-4-carbon-fast[1m]", "gemini-4-carbon-fast", ceiling),
		{
			session: refusedSession, model: "claude-gemini-4-carbon-fast[1m]", answer: geminiRefusal(),
			forward: "gemini-4-carbon-fast", status: http.StatusRequestEntityTooLarge, upstream: "400",
		},
	}
	tests := map[string]struct{ probe []geminiTurn }{
		"success: the base name of the refused -fast name refuses past the learned trigger": {[]geminiTurn{
			geminiForwarded(probeSession, "claude-gemini-4-carbon[1m]", "gemini-4-carbon", learned+10000),
			geminiRefused(probeSession, "claude-gemini-4-carbon[1m]", geminiVertexLabel, learned+10000, learned),
		}},
		"success: another Gemini 4 model keeps its own trigger": {[]geminiTurn{
			geminiForwarded(probeSession, "claude-gemini-4-argon[1m]", "gemini-4-argon", learned+10000),
			geminiForwarded(probeSession, "claude-gemini-4-argon[1m]", "gemini-4-argon", 1000),
		}},
		"success: the vertex/ spelling of the same model keeps its own trigger": {[]geminiTurn{
			geminiForwarded(probeSession, "claude-vertex/gemini-4-carbon[1m]", "vertex/gemini-4-carbon", learned+10000),
			geminiForwarded(probeSession, "claude-vertex/gemini-4-carbon[1m]", "vertex/gemini-4-carbon", 1000),
		}},
		"success: Google AI's Carbon keeps its own trigger": {[]geminiTurn{
			geminiForwarded(probeSession, "claude-antigravity/gemini-4-carbon[1m]", "antigravity/gemini-4-carbon", learned+10000),
			geminiForwarded(probeSession, "claude-antigravity/gemini-4-carbon[1m]", "antigravity/gemini-4-carbon", 1000),
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, p := newGeminiHarness(t, geminiDevRows())
			runGeminiTurns(t, h, p, slices.Concat(learn, tt.probe))
		})
	}
}

// geminiCatalogRows is the listing that names both spellings of a Gemini model, a -fast name, and
// the google-ai provider's whole fixed list, as the proxy's dev branch serves it.
func geminiCatalogRows() [][2]string {
	return [][2]string{
		{"gemini-4-argon", "vertex"},
		{"gemini-4-carbon-fast", "vertex"},
		{"vertex/gemini-4-argon", "vertex"},
		{"vertex/gemini-4-carbon-fast", "vertex"},
		{"antigravity/gemini-4-hydrogen", "antigravity"},
		{"antigravity/gemini-4-neon", "antigravity"},
		{"antigravity/gemini-4-carbon", "antigravity"},
		{"antigravity/gemini-pro-orchestrator-carbon", "antigravity"},
		{"antigravity/gemini-pro-orchestrator-neon", "antigravity"},
	}
}

// TestGoogleAIPickerRows decides the picker rows of the Vertex AI and Google AI listing: one row per
// Gemini model, under its bare id, each with its configured window and its provider's label.
func TestGoogleAIPickerRows(t *testing.T) {
	tests := map[string]struct {
		rows [][2]string
		want []geminiPickerRow
	}{
		"success: the Google AI rows carry their own windows under the plan's label": {
			rows: geminiCatalogRows()[4:],
			want: geminiGoogleAIPicker(),
		},
		"success: a Gemini model listed under both spellings is shown once, under its bare id": {
			rows: geminiCatalogRows()[:4],
			want: []geminiPickerRow{
				geminiPicker("claude-gemini-4-argon[1m]", "gemini-4-argon (Vertex AI)", 1000000),
				geminiPicker("claude-gemini-4-carbon-fast[1m]", "gemini-4-carbon-fast (Vertex AI)", 1000000),
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, _ := newGeminiHarness(t, tt.rows)
			mustDiff(t, "Gemini and Google picker rows", geminiWantSet(tt.want), geminiPickerSet(geminiAdvertised(t, h)))
		})
	}
}

// TestVertexSpellingRoutesWithoutAPickerRow decides that the vertex/ spelling of a Gemini model the
// picker shows under its bare id still routes when typed, under the id the proxy listed.
func TestVertexSpellingRoutesWithoutAPickerRow(t *testing.T) {
	const s = "gemini-hidden-spelling"
	tests := map[string]struct {
		model, forward string
	}{
		"success: vertex/gemini-4-argon reaches the proxy as listed": {
			model: "claude-vertex/gemini-4-argon[1m]", forward: "vertex/gemini-4-argon",
		},
		"success: vertex/gemini-4-carbon-fast reaches the proxy as listed, suffix included": {
			model: "claude-vertex/gemini-4-carbon-fast[1m]", forward: "vertex/gemini-4-carbon-fast",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, p := newGeminiHarness(t, geminiCatalogRows())
			for _, row := range geminiAdvertised(t, h) {
				if row.ID == tt.model {
					t.Errorf("the picker shows %s; the bare spelling is the model's one row", tt.model)
				}
			}
			runGeminiTurns(t, h, p, []geminiTurn{geminiForwarded(s, tt.model, tt.forward, 1000)})
		})
	}
}

// geminiCatalogModel is the part of a catalog row this file decides.
type geminiCatalogModel struct {
	Slug, ID, Label, Provider string
	ContextWindow             int
}

// geminiStatusCall is one `<binary> <provider> auth status` the catalog's readiness check ran.
type geminiStatusCall struct {
	Binary string
	Args   []string
}

// geminiCatalogInputs returns the worker's picker ids for the catalog listing and the route table
// the same listing yields, which is what a catalog refresh reads.
func geminiCatalogInputs(t *testing.T) ([]string, proxymodels.Table) {
	t.Helper()
	rows := geminiCatalogRows()
	h, _ := newGeminiHarness(t, rows)
	var ids []string
	for _, row := range geminiAdvertised(t, h) {
		ids = append(ids, row.ID)
	}
	var listing struct {
		Data jsontext.Value `json:"data"`
	}
	if err := json.Unmarshal([]byte(geminiListing(t, rows)), &listing); err != nil {
		t.Fatalf("decode the proxy listing: %v", err)
	}
	return ids, proxymodels.NewTable(proxymodels.ParseListing(listing.Data))
}

// TestGoogleAICatalogModels decides each Gemini row of the Sidequest catalog built from the worker's
// picker rows: its slug, label, provider and window, each row held once. The Neon orchestrator's
// slug is the one a board route pins after the provider's rename.
func TestGoogleAICatalogModels(t *testing.T) {
	ids, routes := geminiCatalogInputs(t)
	noEnv := config.LookupEnv(func(string) (string, bool) { return "", false })
	prepared, err := catalog.Prepare(ids, catalog.Inputs{UpdatedAt: fixedClock(), Version: "0.57.0"}, policy.ResolverInputs{Routes: routes}, noEnv)
	if err != nil {
		t.Fatalf("catalog.Prepare: %v", err)
	}
	var models []geminiCatalogModel
	for _, m := range prepared.Build(t.Context()).Models {
		if m.Provider == "vertex" || m.Provider == "antigravity" {
			models = append(models, geminiCatalogModel{Slug: m.Slug, ID: m.ID, Label: m.Label, Provider: m.Provider, ContextWindow: m.ContextWindow})
		}
	}
	want := []geminiCatalogModel{
		{Slug: "vertex-gemini-4-argon", ID: "claude-gemini-4-argon[1m]", Label: "gemini-4-argon (Vertex AI)", Provider: "vertex", ContextWindow: 1000000},
		{Slug: "vertex-gemini-4-carbon-fast", ID: "claude-gemini-4-carbon-fast[1m]", Label: "gemini-4-carbon-fast (Vertex AI)", Provider: "vertex", ContextWindow: 1000000},
		{Slug: "antigravity-gemini-4-hydrogen", ID: "claude-antigravity/gemini-4-hydrogen[1m]", Label: "antigravity/gemini-4-hydrogen (Google AI Ultra plan)", Provider: "antigravity", ContextWindow: 1000000},
		{Slug: "antigravity-gemini-4-neon", ID: "claude-antigravity/gemini-4-neon[1m]", Label: "antigravity/gemini-4-neon (Google AI Ultra plan)", Provider: "antigravity", ContextWindow: 512000},
		{Slug: "antigravity-gemini-4-carbon", ID: "claude-antigravity/gemini-4-carbon[1m]", Label: "antigravity/gemini-4-carbon (Google AI Ultra plan)", Provider: "antigravity", ContextWindow: 1000000},
		// Past 32 characters a slug keeps its first 25 and ends in a hash of the whole.
		{Slug: "antigravity-gemini-pro-or-a50607", ID: "claude-antigravity/gemini-pro-orchestrator-carbon[1m]", Label: "antigravity/gemini-pro-orchestrator-carbon (Google AI Ultra plan)", Provider: "antigravity", ContextWindow: 1000000},
		{Slug: "antigravity-gemini-pro-or-d6f7c9", ID: "claude-antigravity/gemini-pro-orchestrator-neon[1m]", Label: "antigravity/gemini-pro-orchestrator-neon (Google AI Ultra plan)", Provider: "antigravity", ContextWindow: 512000},
	}
	tests := map[string]struct{ check func(t *testing.T) }{
		"success: each listed Gemini row has its own slug, label, provider and window": {func(t *testing.T) {
			for _, w := range want {
				var got []geminiCatalogModel
				for _, m := range models {
					if m.ID == w.ID {
						got = append(got, m)
					}
				}
				if diff := gocmp.Diff([]geminiCatalogModel{w}, got); diff != "" {
					t.Errorf("catalog rows for %s (-want +got):\n%s", w.ID, diff)
				}
			}
		}},
		"success: no other Vertex AI or Google AI row, and none twice": {func(t *testing.T) {
			count := map[string]int{}
			for _, m := range models {
				count[m.ID]++
			}
			wantCount := map[string]int{}
			for _, w := range want {
				wantCount[w.ID]++
			}
			mustDiff(t, "catalog row ids with their counts", wantCount, count)
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { tt.check(t) })
	}
}

// TestGoogleAICatalogReadiness decides the Google AI provider's readiness in the Sidequest catalog,
// which follows the exit of `claude-code-proxy antigravity auth status` once the shared proxy checks
// passed. It reads no catalog row, so a row mismatch cannot hide a readiness result.
func TestGoogleAICatalogReadiness(t *testing.T) {
	ids, routes := geminiCatalogInputs(t)
	dir := t.TempDir()
	proxyBinary := filepath.Join(dir, "bin", "claude-code-proxy")
	commandPath := filepath.Join(dir, "bin", "model-gateway")
	noEnv := config.LookupEnv(func(string) (string, bool) { return "", false })
	healthy := catalog.Checks{ProxyBinary: true, ProxyModels: true, ShimRunning: true, ServingVersionMatches: true}
	statusCall := []geminiStatusCall{{Binary: proxyBinary, Args: []string{"antigravity", "auth", "status"}}}

	tests := map[string]struct {
		checks    catalog.Checks
		exit      int
		statusErr error
		want      catalog.Readiness
		calls     []geminiStatusCall
		// stateOnly compares readiness without its message, whose wording is the gateway's own.
		stateOnly bool
	}{
		"success: a stored sign-in for the OAuth client in use makes the rows ready": {
			checks: healthy, exit: 0, calls: statusCall,
			want: catalog.Readiness{Ready: true, State: "ready", Message: "Google AI Ultra plan readiness confirms local binary, /v1/models, a stored sign-in for the OAuth client in use, shim, and serving-version checks. It does not prove a streaming request will succeed."},
		},
		"error: no stored sign-in names the proxy's login": {
			checks: healthy, exit: 1, calls: statusCall,
			want: catalog.Readiness{State: "auth-missing", Message: "claude-code-proxy has no Google AI Ultra plan sign-in. Run `\"" + proxyBinary + "\" antigravity auth login`."},
		},
		"error: a sign-in for another OAuth client, an older sign-in or a bad setting is config-invalid": {
			checks: healthy, exit: 2, calls: statusCall,
			want: catalog.Readiness{State: "config-invalid", Message: "claude-code-proxy reports a stored Google AI Ultra plan sign-in it cannot use (issued to another OAuth client than the one in use, or from an older proxy version) or an invalid Google AI Ultra plan setting. Run `\"" + proxyBinary + "\" antigravity auth status` to see which: sign in again with `\"" + proxyBinary + "\" antigravity auth login`, or correct CCP_ANTIGRAVITY_CLIENT_ID, CCP_ANTIGRAVITY_CLIENT_SECRET, CCP_ANTIGRAVITY_BASE_URL or CCP_ANTIGRAVITY_USER_AGENT where the gateway starts, or the antigravity section of " + filepath.Join(dir, "config.json") + "."},
		},
		"error: a status that did not answer is auth-unknown": {
			checks: healthy, statusErr: context.DeadlineExceeded, calls: statusCall,
			want: catalog.Readiness{State: "auth-unknown", Message: "claude-code-proxy could not report Google AI Ultra plan sign-in status."},
		},
		"error: a missing proxy binary wins over the sign-in, which is not checked": {
			checks: catalog.Checks{ProxyBinary: false, ProxyModels: true, ShimRunning: true, ServingVersionMatches: true},
			want:   catalog.Readiness{State: "binary-missing"}, stateOnly: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var (
				mu    sync.Mutex
				calls []geminiStatusCall
			)
			source := catalog.NewLiveReadinessSource(catalog.LiveReadinessOptions{
				Lookup:      noEnv,
				ConfigDir:   dir,
				ProxyBinary: proxyBinary,
				CommandPath: commandPath,
				RunStatus: func(_ context.Context, binary string, args []string) (int, error) {
					mu.Lock()
					defer mu.Unlock()
					calls = append(calls, geminiStatusCall{Binary: binary, Args: slices.Clone(args)})
					return tt.exit, tt.statusErr
				},
			})
			prepared, err := catalog.Prepare(ids, catalog.Inputs{
				Codex:        &catalog.Readiness{Ready: true, State: "ready", Message: "ready"},
				SharedChecks: new(tt.checks),
				Fallback:     source,
				UpdatedAt:    fixedClock(),
				Version:      "0.57.0",
			}, policy.ResolverInputs{Routes: routes}, noEnv)
			if err != nil {
				t.Fatalf("catalog.Prepare: %v", err)
			}
			got, ok := prepared.Build(t.Context()).Providers["antigravity"]
			if !ok {
				t.Fatal("the catalog has no google-ai readiness")
			}
			if tt.stateOnly {
				got.Message = ""
			}
			mustDiff(t, "google-ai readiness", tt.want, got)
			mu.Lock()
			defer mu.Unlock()
			mustDiff(t, "status commands run", tt.calls, calls)
		})
	}
}
