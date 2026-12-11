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

//go:build process && (darwin || linux)

package readinessgate_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/readinessgate"
	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

func TestReadinessDoesNotAcceptHealthyNode(t *testing.T) {
	type effects struct{ Health, Repair, Recover int }
	tests := map[string]struct {
		legacy bool
		event  string
		code   int
		want   effects
	}{
		"error: prompt refuses before health":    {legacy: true, event: "UserPromptSubmit", code: 2},
		"error: startup refuses before health":   {legacy: true, event: "SessionStart", code: 1},
		"success: healthy Go uses the fast path": {event: "UserPromptSubmit", want: effects{Health: 1}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewGateFixture(t)
			port := gatewaytest.ReservePort(t, os.TempDir())
			portText := strconv.Itoa(port)
			f.env["CODEX_GATEWAY_PORT"] = portText
			f.stdinText = fmt.Sprintf(`{"hook_event_name":%q,"cwd":%q}`, tc.event, f.project)
			setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+portText+`"}}`+"\n", 0o600)
			if tc.legacy {
				setupCliTWriteFile(t, filepath.Join(f.home, ".claude", "model-gateway", "guardian.pid.json"), "{malformed\n", 0o600)
			}
			var got effects
			ctx := readinessgate.WithLifecycle(t.Context(), readinessgate.Lifecycle{
				ReadHealth: func(_ context.Context, gotPort int) (*shimstate.Health, error) {
					got.Health++
					if gotPort != port {
						t.Errorf("health port = %d; want reserved port %d", gotPort, port)
					}
					return &shimstate.Health{OK: true, HasServingVersion: true, ServingVersion: setupCliTVersion, ProxyRecovery: true}, nil
				},
				Repair: func(context.Context, wiring.Store, func(string)) error {
					got.Repair++
					return nil
				},
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					got.Recover++
					return launch.Outcome{OK: true}, nil
				},
			})
			code := readinessgate.Run(ctx, f.call())
			if code != tc.code || strings.Contains(f.stderr.String(), "legacy installation detected; keep using the Node plugin") != tc.legacy {
				t.Errorf("readiness = (%d, %q); want exit %d, legacy=%t", code, &f.stderr, tc.code, tc.legacy)
			}
			if tc.legacy {
				want := "model-gateway: legacy installation detected; keep using the Node plugin.\n" +
					fmt.Sprintf("model-gateway: cause: %q is a Node gateway runtime file.\n", filepath.Join(f.home, ".claude", "model-gateway", "guardian.pid.json"))
				if diff := gocmp.Diff(want, f.stderr.String()); diff != "" {
					t.Errorf("legacy diagnostic (-want +got):\n%s", diff)
				}
			}
			if diff := gocmp.Diff(tc.want, got); diff != "" {
				t.Errorf("readiness effects (-want +got):\n%s", diff)
			}
		})
	}
}
