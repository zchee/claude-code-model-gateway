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

//go:build darwin || linux

package serveworker_test

import (
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/serveworker"
	"github.com/zchee/claude-model-gateway/internal/shadow"
)

func TestShadowResourcesUsesWorkerOptionsState(t *testing.T) {
	tests := map[string]struct{ differentRoot bool }{
		"success: options match the inventory root":   {},
		"success: options differ from inventory root": {differentRoot: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			base, state, normal, home := swTBase(t)
			root := state
			if tc.differentRoot {
				root = filepath.Join(base, "other-state")
			}
			opts := serveworker.Options{
				Lookup: swTLookup(map[string]string{
					"MODEL_GATEWAY_STATE_DIR":   state,
					"CODEX_GATEWAY_WORKER_PORT": "21002",
					"CODEX_GATEWAY_REQUEST_LOG": "1",
				}),
				Home: func() (string, error) { return home, nil },
			}
			socket := filepath.Join(state, "gateway.sock")
			got := shadow.Resources{StateRoot: root, DefaultRoot: normal, ProxyDial: "127.0.0.1:18765"}
			want := got
			want.Binds = []string{"127.0.0.1:21002"}
			want.Dials = []string{"unix:" + socket}
			want.Upstreams = []string{"api.anthropic.com:443", "cli-chat-proxy.grok.com:443"}
			want.Writes = []string{
				filepath.Join(state, "logs"),
				filepath.Join(state, "anthropic-models.json"),
				socket,
				filepath.Join(state, "dispatch-routes.json"),
				filepath.Join(state, "request-body"),
				filepath.Join(state, "logs", "request-routes.jsonl"),
			}
			// Inspect the synchronous contribution before policy validation can discard it.
			// Both direct and derived paths must describe the options' state; no sleep is needed.
			if err := serveworker.ShadowResources(opts, &got); err != nil {
				t.Fatalf("ShadowResources: %v", err)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("declared inventory (-want +got):\n%s", diff)
			}
		})
	}
}
