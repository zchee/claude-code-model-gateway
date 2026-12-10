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

package launch_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

// TestInjectedSpawnRechecksLegacyAfterPreparation plants legacy evidence in the spawn preparation of an injected
// Spawn: after the recovery journal, the startup-failure clear, generation selection and, when resuming, the start
// fence. Only an admission check between that preparation and the Spawn callback can refuse it.
func TestInjectedSpawnRechecksLegacyAfterPreparation(t *testing.T) {
	tests := map[string]struct {
		resume bool
		legacy bool
	}{
		"error: ordinary start sees residue from spawn preparation":   {legacy: true},
		"error: resumed start sees residue from spawn preparation":    {resume: true, legacy: true},
		"success: ordinary start spawns once after clean preparation": {},
		"success: resumed start spawns once after clean preparation":  {resume: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			w := startRecTNewWorld(t, true)
			// The fake host reports no holder of the public port, so the endpoint checks see a vacant port;
			// keep the real socket closed to match until the fake Spawn binds it again and reports health.
			w.closeListener()
			home := filepath.Join(w.rootDir, "home")
			legacy := filepath.Join(home, ".claude", "model-gateway")
			if err := os.MkdirAll(legacy, 0o700); err != nil {
				t.Fatal(err)
			}
			residue := filepath.Join(legacy, "guardian.pid.json")
			resolver := paths.New(func(key string) (string, bool) { return w.state, key == "MODEL_GATEWAY_STATE_DIR" }, func() (string, error) { return home, nil }, nil)
			files := lifecycle.Files{StateDir: w.state}
			if tc.resume {
				if err := files.Stop(); err != nil {
					t.Fatal(err)
				}
			}
			generated := false
			w.newGenFunc = func() string {
				generated = true
				return "prepared-guardian-generation"
			}
			w.spawnFunc = func(string, []string, string) (int, error) {
				w.setHealthy(w.version, true)
				return startRecTSpawnedPID, nil
			}
			const legacyRecord = "{not a complete record\n"
			prepared := 0
			var order []string
			ctx := launch.WithSpawnPreparation(t.Context(), func() error {
				prepared++
				if !generated {
					order = append(order, "preparation before generation")
				}
				if len(w.spawns()) != 0 {
					order = append(order, "preparation after spawn")
				}
				if tc.legacy {
					return os.WriteFile(residue, []byte(legacyRecord), 0o600)
				}
				return nil
			})
			g := w.gateway()
			g.CheckLegacy = func(ctx context.Context) error { return selfinstall.CheckLegacy(ctx, resolver) }
			out, err := g.Start(ctx, launch.StartRequest{Operation: "start", ResumeIntent: tc.resume})
			if diff := gocmp.Diff([]string(nil), order); diff != "" {
				t.Errorf("spawn preparation order (-want +got):\n%s", diff)
			}
			wantSpawns := 1
			if tc.legacy {
				wantSpawns = 0
			}
			if diff := gocmp.Diff([]int{1, wantSpawns}, []int{prepared, len(w.spawns())}); diff != "" {
				t.Errorf("preparation and Spawn calls (-want +got):\n%s", diff)
			}
			if tc.legacy {
				if out.OK || !errors.Is(err, migrate.ErrLegacy) {
					t.Errorf("start after preparation residue = %+v, %v; want typed legacy refusal", out, err)
				}
				if got, err := os.ReadFile(residue); err != nil || string(got) != legacyRecord {
					t.Errorf("legacy record = %q, %v; want untouched fixture", got, err)
				}
			} else if err != nil || !out.OK {
				t.Errorf("start after clean preparation = %+v, %v; want ready", out, err)
			}
			if marked, err := files.StopMarkerPresent(); err != nil || marked != (tc.resume && tc.legacy) {
				t.Errorf("stop marker after start = %t, %v; want present only on refused resume", marked, err)
			}
		})
	}
}
