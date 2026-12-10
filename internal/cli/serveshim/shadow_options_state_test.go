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

package serveshim

import (
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/shadow"
)

func TestShadowResourcesUsesShimOptionsState(t *testing.T) {
	tests := map[string]struct{ differentRoot bool }{
		"success: options match the inventory root":   {},
		"success: options differ from inventory root": {differentRoot: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			base, state, normal, home := shimTBase(t)
			root := state
			if tc.differentRoot {
				root = filepath.Join(base, "other-state")
			}
			opts := Options{
				Environment: []string{"MODEL_GATEWAY_STATE_DIR=" + state, "CODEX_GATEWAY_PORT=21001"},
				Home:        func() (string, error) { return home, nil },
			}
			got := shadow.Resources{StateRoot: root, DefaultRoot: normal, ProxyDial: "127.0.0.1:18765"}
			want := got
			want.Binds = []string{"127.0.0.1:21001"}
			want.Writes = []string{
				filepath.Join(state, "control-token"),
				filepath.Join(state, "soak.key"),
				filepath.Join(state, "soak.order"),
				filepath.Join(state, "logs"),
				filepath.Join(state, "logs", "shim.log"),
				filepath.Join(state, "logs", "lifecycle.jsonl"),
				filepath.Join(state, "logs", "soak.jsonl"),
				filepath.Join(state, "guardian.pid"),
				filepath.Join(state, "guardian.pid.json"),
				filepath.Join(state, "shim.pid"),
				filepath.Join(state, "shim.pid.json"),
				filepath.Join(state, "process-records.lock"),
				filepath.Join(state, "worker-start.lock"),
				filepath.Join(state, "shim-supervisor-failure.txt"),
				filepath.Join(state, "intentionally-stopped.json"),
				filepath.Join(state, "worker-births"),
				filepath.Join(state, "worker-births", "births.lock"),
			}
			// Seed the inventory before invoking the contributor directly. Its declaration must
			// retain the options' state for later policy validation; it returns synchronously, so no sleep is needed.
			if err := ShadowResources(opts, &got); err != nil {
				t.Fatalf("ShadowResources: %v", err)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("declared inventory (-want +got):\n%s", diff)
			}
		})
	}
}
