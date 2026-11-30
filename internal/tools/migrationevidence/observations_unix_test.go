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

package main

import (
	"slices"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// evidenceMoreTSettingsRows is the number of hook rows every settings step reports: the startup, resume and clear
// sources of SessionStart and the UserPromptSubmit event.
const evidenceMoreTSettingsRows = 4

// evidenceMoreTRepeatHook inserts copies of the one hook row of the given event and trigger (empty for null) right
// after it, at a settings step of one cycle. It fails the fixture unless the step reports exactly the four settings
// rows before the edit, so zero copies leaves the specimen as it is.
func evidenceMoreTRepeatHook(t *testing.T, r *rehEvTRows, name, branch, step, event, trigger string, copies int) {
	t.Helper()
	seq := r.caseRow(t, name, branch, step).Seq
	n := 0
	for _, h := range r.hooks {
		if h.Case == name && h.Branch == branch && h.Seq == seq {
			n++
		}
	}
	if n != evidenceMoreTSettingsRows {
		t.Fatalf("%s/%s %s reports %d hook rows, want %d", name, branch, step, n, evidenceMoreTSettingsRows)
	}
	i := r.hookIndex(t, name, branch, step, event, trigger)
	r.hooks = slices.Insert(r.hooks, i+1, slices.Repeat([]rehEvTHookRow{r.hooks[i]}, copies)...)
}

// evidenceMoreTForcedClone sets what the forced-clone step of hosts/start observed, listener and generation together.
// It fails the fixture unless forced-clone and the live edit step after it both report the Go listener with the
// generation of the start, so only the clone's observation changes and the live rows keep the running generation.
func evidenceMoreTForcedClone(t *testing.T, r *rehEvTRows, s rehEvTState) {
	t.Helper()
	for _, step := range []string{"forced-clone", "edit"} {
		c := r.caseRow(t, "hosts", "start", step)
		if c.Listener != "go" || c.Generation == nil || *c.Generation != rehEvTGenHostsStart {
			t.Fatalf("hosts/start %s does not report the Go listener with the start's generation", step)
		}
	}
	c := r.caseRow(t, "hosts", "start", "forced-clone")
	c.Listener, c.Generation = s.listener, nil
	if s.generation != "" {
		c.Generation = new(s.generation)
	}
}

// evidenceMoreTPresent returns the one file row of a role at a step, failing the fixture unless both of its images
// are present regular files with the given label.
func evidenceMoreTPresent(t *testing.T, r *rehEvTRows, name, branch, step, role, result string) *rehEvTFileRow {
	t.Helper()
	f := r.fileRow(t, name, branch, step, role)
	if f.Result != result || f.Before.Kind != "regular" || f.After.Kind != "regular" {
		t.Fatalf("the %s row at %s/%s %s is not a %s pair of regular images: %+v", role, name, branch, step, result, f)
	}
	return f
}

func TestEvidencePublicObservations(t *testing.T) {
	tests := map[string]struct {
		// rows plants the row's one change in the numbered specimen.
		rows func(t *testing.T, r *rehEvTRows)
		ok   bool
	}{
		// Fixed number of hook rows.

		// The control of the next row: the same edit with no copy, so the legacy settings step keeps exactly its four
		// rows, as in the specimen.
		"success: legacy settings step reports exactly its four hook rows": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTRepeatHook(t, r, "hosts", "start", "legacy-settings", "UserPromptSubmit", "", 0)
			},
			ok: true,
		},
		// Catches a check that accepts every hook row whose tuple is allowed but does not count them: the
		// UserPromptSubmit row of the step appears twice, each copy a legal row on its own.
		"error: legacy settings step reports a fifth hook row repeating UserPromptSubmit": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTRepeatHook(t, r, "hosts", "start", "legacy-settings", "UserPromptSubmit", "", 1)
			},
		},

		// The forced clone observes a disposable clone, not the live home.

		// Catches a check that requires the forced clone to report the live Go listener: the clone observes no
		// listener, and the live edit step after it still reports the running generation.
		"success: forced clone observes no listener while the live start keeps its generation": {
			rows: func(t *testing.T, r *rehEvTRows) { evidenceMoreTForcedClone(t, r, rehEvTInitial) },
			ok:   true,
		},
		// Catches a check that ignores the forced clone's observation: it reports a Go listener whose generation no
		// successful start made, while the live rows around it keep the running one.
		"error: forced clone reports a Go generation other than the running one": {
			rows: func(t *testing.T, r *rehEvTRows) { evidenceMoreTForcedClone(t, r, rehEvTRunning(rehEvTGenUnused)) },
		},

		// Endpoint evidence of the eligible URL-only control.

		// The control of the next row: the eligible control reports only the user settings image, present and
		// unchanged.
		"success: url-only-eligible reports one present user settings image": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTKeepFiles(t, r, "url", "keep-stopped", "url-only-eligible", "user")
				evidenceMoreTPresent(t, r, "url", "keep-stopped", "url-only-eligible", "user", "unchanged")
			},
			ok: true,
		},
		// Catches a check that counts an endpoint row without looking at its images: the one user row is absent
		// before and after, so no endpoint byte was there to stay unchanged.
		"error: url-only-eligible reports one user settings row absent before and after": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTKeepFiles(t, r, "url", "keep-stopped", "url-only-eligible", "user")
				f := evidenceMoreTPresent(t, r, "url", "keep-stopped", "url-only-eligible", "user", "unchanged")
				f.Before, f.After = rehEvTAbsent(), rehEvTAbsent()
			},
		},

		// The rollback's preserved settings edit.

		// The control of the next row: the preserved local settings row of the specimen, present before and after.
		"success: rollback preserves the foreign edit in a present settings file": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTPresent(t, r, "hosts", "start", "rollback", "local", "preserved")
			},
			ok: true,
		},
		// Catches a check that accepts the preserved label without images that could hold the edit: the preserved
		// local settings row is absent before and after.
		"error: rollback's preserved settings row is absent before and after": {
			rows: func(t *testing.T, r *rehEvTRows) {
				f := evidenceMoreTPresent(t, r, "hosts", "start", "rollback", "local", "preserved")
				f.Before, f.After = rehEvTAbsent(), rehEvTAbsent()
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			base := rehEvTSpecimen(t)
			r := rehEvTBasePlan(t).assemble()
			tt.rows(t, r)
			files := r.render(t)
			if !tt.ok && gocmp.Equal(base, files) {
				t.Fatal("the row left the specimen unchanged")
			}
			fx := rehEvTNewFixture(t, files)
			status, ok := rehEvTCheck(t, fx, rehEvTRevision)
			if !ok {
				return
			}
			if tt.ok && status != 0 {
				t.Errorf("checkPublic = %d, want 0", status)
			}
			if !tt.ok && status == 0 {
				t.Error("checkPublic = 0, want nonzero")
			}
		})
	}
}
