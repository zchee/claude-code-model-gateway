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

package proxyreq_test

import (
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

func TestCountTokensContinuation(t *testing.T) {
	const model = `"model":"claude-gpt-5.6-sol[1m]"`
	const adapted = `"model":"gpt-5.6-sol"`
	const continuation = `"thread":{"type":"continue","previous_message_id":"message_123"}`
	const additions = `[{"role":"system","content":[{"type":"tool_addition","tool":{"type":"tool_definition","definition":{"name":"New","defer_loading":true}}},{"type":"tool_addition","tool":{"type":"tool_reference","name":"Client"}},{"type":"tool_addition","tool":{"type":"tool_reference","name":"advisor"}}]},{"role":"user","content":[{"type":"tool_result","content":[{"type":"tool_reference","tool_name":"Nested"}]}]}]`
	const tools = `[{"name":"EnterPlanMode"},{"name":"ExitPlanMode"},{"name":"Client","defer_loading":true,"input_schema":{}},{"name":"advisor","defer_loading":true},{"name":"Nested","defer_loading":true},{"name":"Unused","defer_loading":true}]`
	const resolved = `"messages":[{"role":"user","content":[{"type":"tool_result","content":[{"type":"text","text":"Tool reference: Nested"}]}]}],"tools":[{"name":"Client","input_schema":{}},{"name":"Nested"},{"name":"New"}]`

	tests := map[string]struct {
		path, raw, wantBody string
	}{
		"success: count tokens preserves a continuation while resolving tools": {
			path:     "/v1/messages/count_tokens?beta=true",
			raw:      `{` + model + `,` + continuation + `,"messages":` + additions + `,"tools":` + tools + `}`,
			wantBody: `{` + adapted + `,` + continuation + `,` + resolved + `}`,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			out, w := prepare(t, newHandler(t, t.TempDir(), nil), route.Snapshot{}, tt.path, tt.raw, nil)
			if out.LocalStatus != 0 || w.Code != 0 {
				t.Fatalf("count tokens refused the request locally: status=%d, HTTP=%d, reason=%q, response=%s", out.LocalStatus, w.Code, out.Reason, w.Body)
			}
			if diff := gocmp.Diff(tt.wantBody, string(out.Body)); diff != "" {
				t.Errorf("prepared count-tokens body (-want +got):\n%s", diff)
			}
		})
	}
}
