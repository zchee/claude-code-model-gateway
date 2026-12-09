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

package status

import (
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

func TestRecoveryDescription(t *testing.T) {
	tests := map[string]struct {
		health []string
		want   []string
	}{
		"success: managed and unmanaged status remain distinct": {
			health: []string{`{"ok":true,"models":12,"proxyRecovery":true}`, `{"ok":true,"models":12,"proxyRecovery":false}`},
			want: []string{
				"proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff",
				"proxy recovery: unavailable until the shim supervisor is refreshed",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var got []string
			for _, body := range tt.health {
				h, ok := shimstate.ParseHealth([]byte(body))
				if !ok {
					t.Fatalf("invalid fixture shim health: %s", body)
				}
				lines, err := advertisedModels(&h)
				if err != nil || len(lines) != 2 || lines[0] != "models advertised to Claude Code: 12" {
					t.Fatalf("advertisedModels(%s) = %q, %v; want model and recovery lines", body, lines, err)
				}
				got = append(got, lines[1])
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("managed and unmanaged recovery status (-want +got):\n%s", diff)
			}
		})
	}
}
