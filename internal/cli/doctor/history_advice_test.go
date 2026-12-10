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

package doctor

import (
	"fmt"
	"strconv"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/localprov"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/policy"
	"github.com/zchee/claude-model-gateway/internal/proxymodels"
	"github.com/zchee/claude-model-gateway/internal/readiness"
)

func TestNodeProviderAdviceKeepsProviderDetails(t *testing.T) {
	const (
		advice   = "Migration is unavailable; keep using the Node plugin."
		stable   = "/fixture/bin/model-gateway"
		proxy    = "/fixture/bin/claude-code-proxy"
		proxyCfg = "/fixture/config"
	)
	lookup := func(key string) (string, bool) {
		if key == "CCP_CONFIG_DIR" {
			return proxyCfg, true
		}
		return "", false
	}
	tests := map[string]struct {
		provider string
		state    string
		llama    *localprov.LlamaState
		want     string
	}{
		"success: Kimi sign-in keeps the proxy login command": {
			provider: "kimi", state: "auth-missing",
			want: "proxy kimi auth: MISSING (claude-code-proxy has no Kimi sign-in. Run `\"/fixture/bin/claude-code-proxy\" kimi auth login`.)",
		},
		"success: Gemini restart sentence keeps API key and auth-status details": {
			provider: "gemini", state: "auth-missing",
			want: "proxy gemini auth: MISSING (The Gemini API needs an API key: set CCP_GEMINI_API_KEY or GEMINI_API_KEY where the gateway starts, or gemini.apiKey in /fixture/config/config.json. GOOGLE_API_KEY is not read, and neither are CCP_GOOGLE_AI_API_KEY and googleAi.apiKey. " + advice + " `\"/fixture/bin/claude-code-proxy\" gemini auth status` shows which source is used.)",
		},
		"success: local restart clause keeps llama-server port guidance": {
			provider: "local", state: "config-invalid",
			want: "proxy local server: NOT CONFIGURED (claude-code-proxy lists local/gguf, but CCP_LLAMA_PORT is not set where the gateway runs, so the gateway cannot reach the llama-server behind it. Set CCP_LLAMA_PORT to llama-server's --port where the gateway starts (the proxy inherits the gateway's environment). " + advice + ")",
		},
		"success: local server start remains available": {
			provider: "local", state: "backend-down",
			llama: &localprov.LlamaState{Port: 15433, Configured: true},
			want:  "proxy local server: NOT RUNNING (llama-server is not answering on 127.0.0.1:15433. Start it with `llama-server -m <model>.gguf --jinja --host 127.0.0.1 --port 15433`.)",
		},
		"success: setup-only remediation keeps the missing binary finding": {
			state: "binary-missing", want: "claude-code-proxy is missing. " + advice,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var log []string
			if tt.provider == "" {
				description := readiness.SharedFailureMessage(tt.state, readiness.ProviderMessageOptions{CommandPath: stable})
				log = []string{withoutGoCommands(description, stable)}
			} else {
				rowLookup := func(key string) (string, bool) {
					if key == "CCP_LLAMA_PORT" && tt.llama != nil {
						return strconv.Itoa(int(tt.llama.Port)), true
					}
					return lookup(key)
				}
				resolver := paths.New(rowLookup, nil, nil)
				reportProxyProviders(func(format string, args ...any) {
					log = append(log, fmt.Sprintf(format, args...))
				}, rowLookup, resolver, proxy, stable, []proxymodels.Route{{Provider: tt.provider}},
					map[string]string{tt.provider: tt.state}, tt.llama, nil, nil, policy.Resolver{}, true)
			}
			if diff := gocmp.Diff([]string{tt.want}, log); diff != "" {
				t.Errorf("provider advice mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHistoryReportsTornPrefixWithoutRecoveryCommands(t *testing.T) {
	const advice = "; remedy: Migration is unavailable; keep using the Node plugin. Leave the files unchanged and inspect the migration history."
	tests := map[string]struct {
		view    legacyView
		wantLog string
		wantErr string
	}{
		"success: torn forward prefix retains its pending install": {
			view:    legacyView{history: migrate.History{State: migrate.HistoryUnfinished, Torn: true, Phase: "forward", PendingOp: "install"}},
			wantLog: "migration journal: torn tail after a forward prefix, pending install" + advice,
		},
		"error: split Node listener conflicts with a torn rollback": {
			view:    legacyView{node: true, split: true, history: migrate.History{State: migrate.HistoryUnfinished, Torn: true, Phase: "rollback", PendingOp: "restore"}},
			wantLog: "migration journal: torn tail after a rollback prefix, pending restore" + advice,
			wantErr: "model-gateway: ERROR: legacy-node is incompatible with the unfinished migration (reverse)" + advice,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var log, errs []string
			failed := reportHistory(func(format string, args ...any) {
				log = append(log, fmt.Sprintf(format, args...))
			}, func(format string, args ...any) {
				errs = append(errs, fmt.Sprintf(format, args...))
			}, ownership.Owner{}, tt.view, "15433")
			var wantErrs []string
			if tt.wantErr != "" {
				wantErrs = []string{tt.wantErr}
			}
			if failed != (tt.wantErr != "") {
				t.Errorf("reportHistory failed = %v, want %v", failed, tt.wantErr != "")
			}
			if diff := gocmp.Diff([]string{tt.wantLog}, log); diff != "" {
				t.Errorf("report stream mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(wantErrs, errs); diff != "" {
				t.Errorf("error stream mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
