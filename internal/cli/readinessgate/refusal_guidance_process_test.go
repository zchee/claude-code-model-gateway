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

func TestReadinessRefusalGuidance(t *testing.T) {
	type effects struct{ Health, Repair, Recover int }
	// Each stage names where Node residue appears: before the run, while health is read (so the check before the
	// repair sees it first) or while wiring is repaired (so the check before recovery sees it first).
	const (
		before   = "before"
		atHealth = "health"
		atRepair = "repair"
	)
	tests := map[string]struct {
		event  string
		code   int
		legacy string
		want   effects
	}{
		"error: startup with Node residue prints only the refusal":                 {event: "SessionStart", code: 1, legacy: before},
		"error: prompt with Node residue prints only the refusal":                  {event: "UserPromptSubmit", code: 2, legacy: before},
		"error: residue found before repair prints only the refusal":               {event: "UserPromptSubmit", code: 2, legacy: atHealth, want: effects{Health: 1}},
		"error: residue found before recovery prints only the refusal at startup":  {event: "SessionStart", code: 1, legacy: atRepair, want: effects{Health: 1, Repair: 1}},
		"error: residue found before recovery prints only the refusal at a prompt": {event: "UserPromptSubmit", code: 2, legacy: atRepair, want: effects{Health: 1, Repair: 1}},
		"error: failed Go recovery still prints next actions":                      {event: "UserPromptSubmit", code: 2, want: effects{Health: 1, Repair: 1, Recover: 1}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewGateFixture(t)
			port := strconv.Itoa(gatewaytest.ReservePort(t, os.TempDir()))
			f.env["CODEX_GATEWAY_PORT"] = port
			f.stdinText = fmt.Sprintf(`{"hook_event_name":%q,"cwd":%q}`, tc.event, f.project)
			setupCliTWriteFile(t, f.localSettings, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:`+port+`"}}`+"\n", 0o600)
			// The legacy directory exists, empty, from the start in every case: an empty directory holds no runtime
			// record, so only the record planted below changes what the readiness checks observe.
			legacy := filepath.Join(f.home, ".claude", "model-gateway")
			if err := os.MkdirAll(legacy, 0o700); err != nil {
				t.Fatal(err)
			}
			plant := func(stage string) {
				if tc.legacy == stage {
					setupCliTWriteFile(t, filepath.Join(legacy, "guardian.pid.json"), "{malformed\n", 0o600)
				}
			}
			plant(before)
			const reason = "fixture Go recovery failed"
			var got effects
			ctx := readinessgate.WithLifecycle(t.Context(), readinessgate.Lifecycle{
				ReadHealth: func(context.Context, int) (*shimstate.Health, error) {
					got.Health++
					plant(atHealth)
					return nil, nil
				},
				Repair: func(context.Context, wiring.Store, func(string)) error {
					got.Repair++
					plant(atRepair)
					return nil
				},
				Recover: func(context.Context, cmdctx.Call) (launch.Outcome, error) {
					got.Recover++
					return launch.Outcome{Reason: reason}, nil
				},
			})
			if code := readinessgate.Run(ctx, f.call()); code != tc.code {
				t.Errorf("readiness exit = %d; want %d", code, tc.code)
			}
			if diff := gocmp.Diff(tc.want, got); diff != "" {
				t.Errorf("readiness effects (-want +got):\n%s", diff)
			}
			stderr := f.stderr.String()
			if tc.legacy != "" {
				const want = "model-gateway: legacy installation detected; keep using the Node plugin.\n"
				if diff := gocmp.Diff(want, stderr); diff != "" {
					t.Errorf("legacy diagnostic (-want +got):\n%s", diff)
				}
				return
			}
			for _, text := range []string{reason, `" start`, `" recover`, `" doctor`, `" env --remove`} {
				if !strings.Contains(stderr, text) {
					t.Errorf("missing %q in Go diagnostic %q", text, stderr)
				}
			}
		})
	}
}
