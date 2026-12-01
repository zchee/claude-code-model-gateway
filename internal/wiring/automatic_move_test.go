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

//go:build unix

package wiring

import (
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// Settings documents the move rows plant. The fixture's CODEX_GATEWAY_PORT is 49123, so http://127.0.0.1:49123 is
// the default gateway URL and https://foreign.example is foreign.
const (
	amTForeign       = "https://foreign.example"
	amTSharedDefault = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}` + "\n"
	amTForeignDoc    = `{"env":{"ANTHROPIC_BASE_URL":"https://foreign.example"}}` + "\n"
	// amTLostDefault is the local file left after its copied default URL was taken away again.
	amTLostDefault = `{"env":{"CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}` + "\n"
)

// amTRole names one of the three settings files by its held directory and entry name.
type amTRole struct {
	name  string
	dir   wgTDir
	entry string
}

// amTRoles returns the local, shared and user settings files of a fixture, in that order.
func amTRoles(f *wgTFixture) [3]amTRole {
	return [3]amTRole{
		{name: "local", dir: f.projectClaude, entry: wgTLocal},
		{name: "shared", dir: f.projectClaude, entry: wgTShared},
		{name: "user", dir: f.homeClaude, entry: wgTUser},
	}
}

// amTState is what a role holds: absent, a symbolic link and its target, or a regular file with its identity and
// bytes.
type amTState struct {
	Absent   bool
	Link     string
	Regular  bool
	Dev, Ino uint64
	Data     string
	Over     bool
}

// state records a role without following a link; a regular file is read through the held directory, bounded.
func (r amTRole) state(t *testing.T) amTState {
	t.Helper()
	e := r.dir.observe(t, r.entry, wgTReadBound)
	return amTState{Absent: e.Absent, Link: e.Link, Regular: e.Regular, Dev: e.Dev, Ino: e.Ino, Data: e.Data, Over: e.Over}
}

// amTPoint is one report the observer received.
type amTPoint struct {
	File  string
	Point settingsWritePoint
}

// amTWatch counts the reports of one point of one file and runs the row's intervention at the first of them only.
type amTWatch struct {
	file      string
	point     settingsWritePoint
	intervene func(t *testing.T)
	hits      int
	seen      []amTPoint
}

// observer returns the function the store is given. It never fails the write it is told about; the intervention
// changes only fixture state the unit reads anew.
func (w *amTWatch) observer(t *testing.T) func(string, settingsWritePoint) {
	return func(file string, point settingsWritePoint) {
		w.seen = append(w.seen, amTPoint{File: file, Point: point})
		if filepath.Clean(file) != w.file || point != w.point {
			return
		}
		w.hits++
		if w.hits == 1 {
			w.intervene(t)
		}
	}
}

// TestSetupWiringMoveAuthorizesEachPublication decides that setup's move of a winning shared default into the
// project's local file authorizes the copy and the shared cleanup each on its own: the real writer and its real
// final check run (both replacement overrides stay nil), the fixture changes a dependency at one reported point of
// one write, and the three settings files must then hold exactly what the intervention left, by bytes and
// identity.
func TestSetupWiringMoveAuthorizesEachPublication(t *testing.T) {
	tests := map[string]struct {
		// plant writes the row's starting files.
		plant func(t *testing.T, f *wgTFixture)
		// role is the settings file whose write the row watches, or "" for a row without an intervention.
		role string
		// point is the reported moment of that write at which intervene runs.
		point settingsWritePoint
		// intervene changes the fixture; it runs exactly once, at the first report of point for role.
		intervene func(t *testing.T, f *wgTFixture)
		// check runs after the call with the states recorded before it and right after the intervention.
		check func(t *testing.T, f *wgTFixture, before, intervened [3]amTState)
	}{
		// Catches an implementation that authorizes the move once and does not decide again before the copy:
		// a foreign local winner that appears before the copy's snapshot would receive the owned discovery key,
		// and the shared default would be cleaned.
		"foreign local winner before copy leaves settings untouched": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, amTSharedDefault, 0o600)
			},
			role:  "local",
			point: beforeSettingsSnapshot,
			intervene: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTLocal, amTForeignDoc, 0o600)
			},
			check: func(t *testing.T, f *wgTFixture, _, intervened [3]amTState) {
				amTSame(t, f, intervened, "local", "shared", "user")
			},
		},
		// Catches an implementation that authorizes the shared cleanup because some file still supplies the
		// default: once the local copy lost its default, deleting the shared entries would expose the user file's
		// foreign URL.
		"lost local default before shared commit retains shared winner": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, amTSharedDefault, 0o600)
				f.homeClaude.create(t, wgTUser, amTForeignDoc, 0o600)
			},
			role:  "shared",
			point: afterSettingsEdit,
			intervene: func(t *testing.T, f *wgTFixture) {
				if err := unix.Unlinkat(f.projectClaude.fd, wgTLocal, 0); err != nil {
					t.Fatalf("remove the copied local file: %v", err)
				}
				f.projectClaude.create(t, wgTLocal, amTLostDefault, 0o600)
			},
			check: func(t *testing.T, f *wgTFixture, before, intervened [3]amTState) {
				amTSame(t, f, intervened, "local")
				amTSame(t, f, before, "shared", "user")
				r, err := f.store.EffectiveBaseURL()
				if err != nil {
					t.Fatalf("EffectiveBaseURL() error = %v", err)
				}
				want := &Definition{Source: "project-shared", File: f.projectClaude.file(wgTShared), Value: "http://127.0.0.1:49123"}
				if diff := gocmp.Diff(want, r.Winner); diff != "" {
					t.Errorf("effective base URL after the call (-want +got):\n%s", diff)
				}
			},
		},
		// Catches a copy writer without the missing-destination guard: the user settings name is a dangling link
		// to the missing local file, so creating the local file would publish through the user settings name.
		"missing local destination named by user settings is not created": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, amTSharedDefault, 0o600)
				f.homeClaude.symlink(t, f.projectClaude.file(wgTLocal), wgTUser)
			},
			check: func(t *testing.T, f *wgTFixture, before, _ [3]amTState) {
				amTSame(t, f, before, "local", "shared", "user")
			},
		},
		// Catches a copy writer that checks the user alias in its edit only: after the edit, the user settings name
		// comes to designate the missing local destination, which only the final check can still see.
		"user destination changes after copy edit vetoes creation": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, amTSharedDefault, 0o600)
			},
			role:  "local",
			point: afterSettingsEdit,
			intervene: func(t *testing.T, f *wgTFixture) {
				f.homeClaude.symlink(t, f.projectClaude.file(wgTLocal), wgTUser)
			},
			check: func(t *testing.T, f *wgTFixture, before, intervened [3]amTState) {
				amTSame(t, f, before, "local", "shared")
				amTSame(t, f, intervened, "user")
			},
		},
		// Catches a move that checks the foreground definition in its edit only: after the copy's edit only the
		// process lookup turns foreign, so the target itself gives the writer no conflict to detect.
		"foreign foreground after copy edit vetoes the move": {
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTShared, amTSharedDefault, 0o600)
			},
			role:  "local",
			point: afterSettingsEdit,
			intervene: func(t *testing.T, f *wgTFixture) {
				f.env["ANTHROPIC_BASE_URL"] = amTForeign
			},
			check: func(t *testing.T, f *wgTFixture, before, _ [3]amTState) {
				amTSame(t, f, before, "local", "shared", "user")
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			tt.plant(t, f)
			roles := amTRoles(f)
			var before, intervened [3]amTState
			for i, r := range roles {
				before[i] = r.state(t)
			}
			var watch *amTWatch
			if tt.role != "" {
				var target amTRole
				for _, r := range roles {
					if r.name == tt.role {
						target = r
					}
				}
				watch = &amTWatch{file: target.dir.file(target.entry), point: tt.point}
				watch.intervene = func(t *testing.T) {
					tt.intervene(t, f)
					for i, r := range roles {
						intervened[i] = r.state(t)
					}
				}
				f.store.observeSettingsWrite = watch.observer(t)
			}
			if f.store.Replace != nil || f.store.replaceSettingsInfo != nil {
				t.Fatal("a replacement override is set; the rows need the real writer and its final check")
			}
			var got EditResult
			err := wgTCall(t, func() (err error) {
				got, err = f.store.SetupWiring()
				return err
			})
			t.Logf("SetupWiring() = %+v, %v", got, err)
			if watch != nil {
				t.Logf("points reported: %+v", watch.seen)
				if watch.hits != 1 {
					t.Fatalf("point %d of %s was reported %d times; the row needs exactly one report to intervene at", tt.point, watch.file, watch.hits)
				}
			}
			tt.check(t, f, before, intervened)
		})
	}
}

// amTSame fails the row unless each named role still is what want recorded for it: still absent, the same link
// target, or the same regular file (device and inode) with the same bytes.
func amTSame(t *testing.T, f *wgTFixture, want [3]amTState, names ...string) {
	t.Helper()
	for i, r := range amTRoles(f) {
		for _, name := range names {
			if r.name != name {
				continue
			}
			if diff := gocmp.Diff(want[i], r.state(t)); diff != "" {
				t.Errorf("%s settings %s changed (-want +got):\n%s", r.name, r.dir.file(r.entry), diff)
			}
		}
	}
}
