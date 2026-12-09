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

	"github.com/zchee/claude-code-model-gateway/internal/worker/outcome"
	"github.com/zchee/claude-code-model-gateway/internal/worker/proxyreq"
)

func TestDirectProxyEffort(t *testing.T) {
	tests := map[string]struct {
		body, wantBody string
		wantRoute      outcome.Route
		wantAudit      *outcome.Audit
	}{
		"success: unmarked conversation forwards and audits xhigh": {
			body:     `{"model":"claude-gpt-5.6-sol","max_tokens":1024,"messages":[{"role":"user","content":"Explain why the sky is blue."}],"output_config":{"effort":"xhigh"}}`,
			wantBody: `{"model":"gpt-5.6-sol","max_tokens":1024,"messages":[{"role":"user","content":"Explain why the sky is blue."}],"output_config":{"effort":"xhigh"}}`,
			wantRoute: outcome.Route{
				SelectedModel: "claude-gpt-5.6-sol", EffectiveModel: "gpt-5.6-sol", Backend: "codex", Effort: "xhigh", Via: "direct",
			},
			wantAudit: &outcome.Audit{Backend: "codex", Model: new("gpt-5.6-sol"), Effort: "xhigh"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h, err := proxyreq.New(proxyreq.Options{})
			if err != nil {
				t.Fatal(err)
			}
			res, err := newPendingTurn(t, "/v1/messages", tt.body, nil).prepare(h)
			if err != nil || res.LocalStatus != 0 {
				t.Fatalf("Prepare() error = %v, local status = %d, reason = %q; want a forwardable request", err, res.LocalStatus, res.Reason)
			}
			if diff := gocmp.Diff(tt.wantBody, string(res.Body)); diff != "" {
				t.Errorf("prepared body (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantRoute, res.Route); diff != "" {
				t.Errorf("prepared route (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.wantAudit, res.Audit); diff != "" {
				t.Errorf("route audit (-want +got):\n%s", diff)
			}
		})
	}
}
