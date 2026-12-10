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

package hook

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/migrate"
)

type hookTestCtxKey struct{}

func TestHookRun(t *testing.T) {
	const wantCtxValue = "session-start-context"

	tests := map[string]struct {
		args        []string
		publishPath string
		publishErr  error
		wantStatus  int
		wantStderr  string
		wantCalls   int
	}{
		"success: session-start publishes and exits zero with empty stderr": {
			args:       []string{"session-start"},
			wantStatus: 0,
			wantStderr: "",
			wantCalls:  1,
		},
		"error: session-start refuses direct ErrLegacy and exits one": {
			args:       []string{"session-start"},
			publishErr: migrate.ErrLegacy,
			wantStatus: 1,
			wantStderr: "model-gateway: legacy installation detected; keep using the Node plugin.\n",
			wantCalls:  1,
		},
		"error: session-start refuses wrapped ErrLegacy and exits one": {
			args:       []string{"session-start"},
			publishErr: fmt.Errorf("check: %w", migrate.ErrLegacy),
			wantStatus: 1,
			wantStderr: "model-gateway: legacy installation detected; keep using the Node plugin.\n",
			wantCalls:  1,
		},
		"error: session-start reports failing path without leaking lock error": {
			args:        []string{"session-start"},
			publishPath: "/home/u/.claude/model-gateway/model-gateway.js",
			publishErr:  errors.New("locked"),
			wantStatus:  1,
			wantStderr:  "model-gateway: cannot publish /home/u/.claude/model-gateway/model-gateway.js.\n",
			wantCalls:   1,
		},
		"error: session-start reports failing path without leaking arbitrary error": {
			args:        []string{"session-start"},
			publishPath: "/home/u/.claude/model-gateway/update.js",
			publishErr:  errors.New("permission denied: secret-token"),
			wantStatus:  1,
			wantStderr:  "model-gateway: cannot publish /home/u/.claude/model-gateway/update.js.\n",
			wantCalls:   1,
		},
		"error: nil args prints usage and exits two without publishing": {
			args:       nil,
			wantStatus: 2,
			wantStderr: "usage: model-gateway hook session-start\n",
			wantCalls:  0,
		},
		"error: empty args prints usage and exits two without publishing": {
			args:       []string{},
			wantStatus: 2,
			wantStderr: "usage: model-gateway hook session-start\n",
			wantCalls:  0,
		},
		"error: --help arg prints usage and exits two without publishing": {
			args:       []string{"--help"},
			wantStatus: 2,
			wantStderr: "usage: model-gateway hook session-start\n",
			wantCalls:  0,
		},
		"error: -h arg prints usage and exits two without publishing": {
			args:       []string{"-h"},
			wantStatus: 2,
			wantStderr: "usage: model-gateway hook session-start\n",
			wantCalls:  0,
		},
		"error: unknown subcommand prints usage and exits two without publishing": {
			args:       []string{"other"},
			wantStatus: 2,
			wantStderr: "usage: model-gateway hook session-start\n",
			wantCalls:  0,
		},
		"error: extra flag after session-start prints usage and exits two without publishing": {
			args:       []string{"session-start", "--extra"},
			wantStatus: 2,
			wantStderr: "usage: model-gateway hook session-start\n",
			wantCalls:  0,
		},
		"error: extra argument after session-start prints usage and exits two without publishing": {
			args:       []string{"session-start", "extra"},
			wantStatus: 2,
			wantStderr: "usage: model-gateway hook session-start\n",
			wantCalls:  0,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := context.WithValue(t.Context(), hookTestCtxKey{}, wantCtxValue)
			var stderr bytes.Buffer
			var calls int
			var gotCtx context.Context

			status := Run(ctx, tt.args, func(callCtx context.Context) (string, error) {
				calls++
				gotCtx = callCtx
				return tt.publishPath, tt.publishErr
			}, &stderr)

			if status != tt.wantStatus {
				t.Errorf("exit status = %d, want %d", status, tt.wantStatus)
			}
			if diff := gocmp.Diff(tt.wantStderr, stderr.String()); diff != "" {
				t.Errorf("stderr mismatch (-want +got):\n%s", diff)
			}
			if calls != tt.wantCalls {
				t.Errorf("publish call count = %d, want %d", calls, tt.wantCalls)
			}
			if tt.wantCalls > 0 {
				if gotCtx == nil {
					t.Error("publish received nil context")
				} else if gotVal, _ := gotCtx.Value(hookTestCtxKey{}).(string); gotVal != wantCtxValue {
					t.Errorf("publish context value = %q, want %q", gotVal, wantCtxValue)
				}
			}
		})
	}
}
