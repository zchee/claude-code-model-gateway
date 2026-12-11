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
	"errors"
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
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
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
		bare   bool
		joined bool
		want   effects
	}{
		"error: startup with Node residue prints only the refusal":                 {event: "SessionStart", code: 1, legacy: before},
		"error: prompt with Node residue prints only the refusal":                  {event: "UserPromptSubmit", code: 2, legacy: before},
		"error: residue found before repair prints only the refusal":               {event: "UserPromptSubmit", code: 2, legacy: atHealth, want: effects{Health: 1}},
		"error: residue found before recovery prints only the refusal at startup":  {event: "SessionStart", code: 1, legacy: atRepair, want: effects{Health: 1, Repair: 1}},
		"error: residue found before recovery prints only the refusal at a prompt": {event: "UserPromptSubmit", code: 2, legacy: atRepair, want: effects{Health: 1, Repair: 1}},
		"error: bare refusal from recovery has no cause or guidance":               {event: "UserPromptSubmit", code: 2, bare: true, want: effects{Health: 1, Repair: 1, Recover: 1}},
		"error: joined evaluated refusal from recovery keeps ordinary guidance":    {event: "UserPromptSubmit", code: 2, joined: true, want: effects{Health: 1, Repair: 1, Recover: 1}},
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
			const releaseFailure = "fixture could not release the home lock"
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
				Recover: func(ctx context.Context, call cmdctx.Call) (launch.Outcome, error) {
					got.Recover++
					if tc.bare {
						return launch.Outcome{}, fmt.Errorf("%w.", migrate.ErrLegacy)
					}
					if tc.joined {
						setupCliTWriteFile(t, filepath.Join(legacy, "guardian.pid.json"), "{malformed\n", 0o600)
						refusal := selfinstall.CheckLegacy(ctx, call.Paths)
						if !errors.Is(refusal, migrate.ErrLegacy) {
							t.Fatalf("fixture: recovery did not observe a legacy refusal: %v", refusal)
						}
						return launch.Outcome{}, errors.Join(errors.New(releaseFailure), refusal)
					}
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
			if tc.legacy != "" || tc.bare {
				want := "model-gateway: legacy installation detected; keep using the Node plugin.\n"
				if tc.legacy != "" {
					want += fmt.Sprintf("model-gateway: cause: %q is a Node gateway runtime file.\n", filepath.Join(legacy, "guardian.pid.json"))
				}
				if diff := gocmp.Diff(want, stderr); diff != "" {
					t.Errorf("legacy diagnostic (-want +got):\n%s", diff)
				}
				return
			}
			if tc.joined {
				cmd := filepath.Join(f.gatewayHome, "bin", "model-gateway")
				want := fmt.Sprintf("Model Gateway isn't ready: %s; model-gateway: legacy installation detected; keep using the Node plugin. Run %q start (resumes an intentional stop), %q recover, or %q doctor. To remove project wiring, run %q env --remove. Then resubmit your prompt. Hooks disabled by the host and failures inside an active turn aren't covered by the prompt gate.\n", releaseFailure, cmd, cmd, cmd, cmd)
				if diff := gocmp.Diff(want, stderr); diff != "" {
					t.Errorf("joined refusal guidance (-want +got):\n%s", diff)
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
