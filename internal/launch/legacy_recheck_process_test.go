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
	"syscall"
	"testing"
	"time"

	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

func TestStartRechecksLegacyBeforeReplacement(t *testing.T) {
	tests := map[string]struct {
		atLock          bool
		afterRetirement bool
		plantLegacy     bool
	}{
		"error: evidence arrives during lifecycle lock wait": {atLock: true, plantLegacy: true},
		"error: evidence arrives during startup settling":    {plantLegacy: true},
		"error: evidence arrives after retirement":           {afterRetirement: true, plantLegacy: true},
		"success: clean current Go settles and is retained":  {},
		"success: clean stale Go is replaced":                {afterRetirement: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			w := startRecTNewWorld(t, true)
			w.makeOurs(startRecTGuardianPID, startRecTTokenA, startRecTGenA, w.version, true)
			home := filepath.Join(w.rootDir, "home")
			legacy := filepath.Join(home, ".claude", "model-gateway")
			if err := os.MkdirAll(legacy, 0o700); err != nil {
				t.Fatal(err)
			}
			residue := filepath.Join(legacy, "guardian.pid.json")
			resolver := paths.New(func(key string) (string, bool) { return w.state, key == "MODEL_GATEWAY_STATE_DIR" }, func() (string, error) { return home, nil }, nil)
			g := w.gateway()
			g.CheckLegacy = func(ctx context.Context) error { return selfinstall.CheckLegacy(ctx, resolver) }
			const legacyRecord = "{not a complete record\n"
			plant := func() error { return os.WriteFile(residue, []byte(legacyRecord), 0o600) }
			var plantedErr error
			waited := false
			settle := func() error {
				if waited {
					return errors.New("fixture did not make progress after the first wait")
				}
				waited = true
				if tc.plantLegacy {
					if err := plant(); err != nil {
						return err
					}
					w.setHealthy("0.9.0", true)
				} else {
					w.setHealthy(w.version, true)
				}
				return nil
			}
			switch {
			case tc.atLock:
				if _, err := os.Lstat(filepath.Join(w.state, "logs")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("logs before start = %v; want absent", err)
				}
				release, err := g.Lock.Acquire(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(release)
				// Publish evidence only after contention is observed, then let start enter its lock.
				g.Lock.Wait = func(context.Context, time.Duration) error {
					err := settle()
					release()
					return err
				}
			case tc.afterRetirement:
				w.setHealthy("0.9.0", true)
				w.host.onSignal = func(pid int, sig os.Signal) {
					if pid == startRecTGuardianPID && sig == syscall.SIGTERM {
						w.closeListener()
					}
				}
				w.spawnFunc = func(string, []string, string) (int, error) {
					w.setHealthy(w.version, true)
					return startRecTSpawnedPID, nil
				}
				// Generation selection is synchronous and follows retirement, but precedes
				// spawn. Prove retirement in both twins before introducing new evidence.
				w.newGenFunc = func() string {
					waited = true
					if len(w.host.delivered()) != 1 {
						t.Error("generation requested before releasing the stale owner")
					}
					if tc.plantLegacy {
						plantedErr = plant()
					}
					return "new-guardian-generation"
				}
			default:
				w.setUnhealthy()
				// Return healthy/stale only after start has sampled the starting generation and
				// entered its settling wait; no scheduler or wall-clock race decides this row.
				w.onWait = func(context.Context, time.Duration) error { return settle() }
			}
			out, err := g.Start(t.Context(), launch.StartRequest{Operation: "start"})
			if !waited || plantedErr != nil {
				t.Fatalf("start did not complete the fixture rendezvous: reached=%t, write error=%v", waited, plantedErr)
			}
			if tc.atLock {
				if _, err := os.Lstat(filepath.Join(w.state, "logs")); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("logs after locked refusal = %v; want absent", err)
				}
			}
			if tc.plantLegacy {
				if out.OK || !errors.Is(err, migrate.ErrLegacy) {
					t.Errorf("start after late legacy evidence = %+v, %v; want typed refusal", out, err)
				}
				if got, err := os.ReadFile(residue); err != nil || string(got) != legacyRecord {
					t.Errorf("legacy record = %q, %v; want untouched fixture", got, err)
				}
			} else if err != nil || !out.OK {
				t.Errorf("start with retained Go owner = %+v, %v; want ready", out, err)
			}
			if tc.afterRetirement {
				wantSpawns := 1
				if tc.plantLegacy {
					wantSpawns = 0
				}
				if len(w.spawns()) != wantSpawns {
					t.Errorf("spawns after old owner retired = %d; want %d", len(w.spawns()), wantSpawns)
				}
				return
			}
			if len(w.host.delivered()) != 0 || len(w.spawns()) != 0 || len(w.events()) != 0 {
				t.Errorf("start produced eviction or spawn effects: signals=%v, launches=%v, events=%v", w.host.delivered(), w.spawns(), w.events())
			}
		})
	}
}
