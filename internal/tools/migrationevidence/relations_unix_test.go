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
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// evidenceMoreTGoCustom is a Go version in the toolchain name syntax with a custom suffix, the form the standard
// go/version package documents as "go1.23.4-custom". evidenceMoreTGoControl differs from it only by a control
// character at the end of the suffix, which the schema's string type never allows.
const (
	evidenceMoreTGoCustom  = "go1.27.1-custom"
	evidenceMoreTGoControl = "go1.27.1-custom\x01"
)

func TestRunnerGoVersionSuffix(t *testing.T) {
	tests := map[string]struct {
		goVersion string
		want      int
	}{
		// Catches a writer that accepts only the plain release form, while the refusing row below differs from this
		// one only in its last character.
		"success: Go version with a custom suffix": {
			goVersion: evidenceMoreTGoCustom,
			want:      0,
		},
		// Catches a writer that validates only the version before the suffix and then writes a string the public
		// check refuses.
		"error: Go version suffix with a control character": {
			goVersion: evidenceMoreTGoControl,
			want:      1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := rehEvTNewFixture(t, nil)
			if tt.want == 0 {
				fx.watch(fx.evidence, map[string]int{"runner.json": rehEvTOutputLimit})
			}
			m := &rehEvTMeasure{edit: func(m *measurements) { m.GoVersion = tt.goVersion }}
			held := fx.hold(t)
			before := rehEvTObserveAll(t, held)
			status, stderr, ok := rehEvTRun(t, []string{"runner", fx.evidence, rehEvTRevision}, m)
			after := rehEvTObserveAll(t, held)
			if !ok {
				return
			}
			if status != tt.want {
				t.Errorf("status = %d, want %d (stderr %q)", status, tt.want, stderr)
			}
			if tt.want != 0 {
				rehEvTUnchanged(t, before, after)
				if strings.Contains(stderr, fx.root) {
					t.Errorf("stderr echoes the fixture path: %q", stderr)
				}
				return
			}
			if stderr != "" {
				t.Errorf("stderr = %q, want a silent success", stderr)
			}
			written := rehEvTConsumeCreated(t, before, after, fx.evidence, "runner.json")
			if written == nil {
				t.Fatal("runner.json was not created")
			}
			if written.Type != "regular" || written.Perm != 0o600 || written.Nlink != 1 || written.UID != uint32(os.Geteuid()) {
				t.Errorf("runner.json is %s, mode %#o, %d links, uid %d; want regular, 0600, 1 link, uid %d", written.Type, written.Perm, written.Nlink, written.UID, os.Geteuid())
			}
			want := rehEvTWantRunner
			want.Go = tt.goVersion
			rehEvTRunnerRecord(t, written.Data, want)
		})
	}
}

// evidenceMoreTRegenerate replaces the generation from in every case row of one cycle from the named step on. It
// fails the fixture unless the cycle's forward and the named step both carry from, so the edit always starts inside
// the start that forward made.
func evidenceMoreTRegenerate(t *testing.T, r *rehEvTRows, name, branch, step, from, to string) {
	t.Helper()
	for _, s := range []string{"forward", step} {
		if g := r.caseRow(t, name, branch, s).Generation; g == nil || *g != from {
			t.Fatalf("%s/%s %s does not carry generation %s", name, branch, s, from)
		}
	}
	first := r.caseRow(t, name, branch, step).Seq
	n := 0
	for i := range r.cases {
		c := &r.cases[i]
		if c.Case == name && c.Branch == branch && c.Seq >= first && c.Generation != nil && *c.Generation == from {
			c.Generation = new(to)
			n++
		}
	}
	if n == 0 {
		t.Fatalf("no case row of %s/%s from %s on carries generation %s", name, branch, step, from)
	}
}

// evidenceMoreTListener sets the listener of one case row, failing the fixture unless the row reported was.
func evidenceMoreTListener(t *testing.T, r *rehEvTRows, name, branch, step, was, to string) {
	t.Helper()
	c := r.caseRow(t, name, branch, step)
	if c.Listener != was || c.Generation != nil {
		t.Fatalf("%s/%s %s reports listener %s, want %s without a generation", name, branch, step, c.Listener, was)
	}
	c.Listener = to
}

// evidenceMoreTGate sets what the healthy go-gate of one cycle observed, listener and generation together, failing the
// fixture unless the gate reported the Go listener with the generation its cycle's forward made.
func evidenceMoreTGate(t *testing.T, r *rehEvTRows, name, branch string, s rehEvTState) {
	t.Helper()
	forward := r.caseRow(t, name, branch, "forward").Generation
	c := r.caseRow(t, name, branch, "go-gate")
	if forward == nil || c.Listener != "go" || c.Generation == nil || *c.Generation != *forward {
		t.Fatalf("%s/%s go-gate does not report the Go listener with the forward's generation", name, branch)
	}
	c.Listener, c.Generation = s.listener, nil
	if s.generation != "" {
		c.Generation = new(s.generation)
	}
}

// evidenceMoreTPreservedRole moves the preserved row of one step from role was to role to, keeping its images, label
// and flag. It fails the fixture unless the row is preserved and no row of role to joins the step.
func evidenceMoreTPreservedRole(t *testing.T, r *rehEvTRows, name, branch, step, was, to string) {
	t.Helper()
	f := r.fileRow(t, name, branch, step, was)
	if f.Result != "preserved" {
		t.Fatalf("the %s row at %s/%s %s is %s, want preserved", was, name, branch, step, f.Result)
	}
	for _, g := range r.files {
		if g.Case == name && g.Branch == branch && g.Seq == f.Seq && g.Role == to {
			t.Fatalf("a %s row already joins %s/%s %s", to, name, branch, step)
		}
	}
	f.Role = to
}

// evidenceMoreTKeepFiles removes every file row joined to one step except those of the roles in keep, failing the
// fixture unless each kept role has exactly one row there and at least one row is removed.
func evidenceMoreTKeepFiles(t *testing.T, r *rehEvTRows, name, branch, step string, keep ...string) {
	t.Helper()
	seq := r.caseRow(t, name, branch, step).Seq
	for _, role := range keep {
		r.fileRow(t, name, branch, step, role)
	}
	n := len(r.files)
	r.files = slices.DeleteFunc(r.files, func(f rehEvTFileRow) bool {
		return f.Case == name && f.Branch == branch && f.Seq == seq && !slices.Contains(keep, f.Role)
	})
	if len(r.files) == n {
		t.Fatalf("no file row removed at %s/%s %s", name, branch, step)
	}
}

// evidenceMoreTAddFinding inserts d right after the hosts finding of one step of the case with both findings, the
// place where the order hosts, process, files allows a process or a file finding. It fails the fixture unless the
// step reports the hosts finding first and an effective local finding second.
func evidenceMoreTAddFinding(t *testing.T, r *rehEvTRows, branch, step string, d rehEvTDiagnosis) {
	t.Helper()
	c := r.caseRow(t, "both", branch, step)
	if len(c.Diagnoses) < 2 || c.Diagnoses[0].Kind != "hosts" || c.Diagnoses[1].Scope != "local" || c.Diagnoses[1].Effective == nil || !*c.Diagnoses[1].Effective {
		t.Fatalf("both/%s %s does not report the hosts finding and then the effective local finding: %+v", branch, step, c.Diagnoses)
	}
	c.Diagnoses = slices.Insert(slices.Clone(c.Diagnoses), 1, d)
}

// evidenceMoreTSettingsUnchanged returns the one file row of a settings role at a step, failing the fixture unless it
// is labelled unchanged with equal images.
func evidenceMoreTSettingsUnchanged(t *testing.T, r *rehEvTRows, name, branch, step, role string) *rehEvTFileRow {
	t.Helper()
	f := r.fileRow(t, name, branch, step, role)
	if f.Result != "unchanged" || !gocmp.Equal(f.Before, f.After) || !f.OwnedOnly {
		t.Fatalf("the %s row at %s/%s %s is not an equal unchanged image limited to owned hooks: %+v", role, name, branch, step, f)
	}
	return f
}

// evidenceMoreTPendingManifest returns the manifest row of the foreign-generation control, failing the fixture unless
// it is an unchanged regular image of mode 0600 with the captured manifest digest before and after.
func evidenceMoreTPendingManifest(t *testing.T, r *rehEvTRows) *rehEvTFileRow {
	t.Helper()
	f := r.fileRow(t, "neither", "start", "foreign-generation", "manifest")
	want := rehEvTRegular(rehEvTManifest)
	if f.Result != "unchanged" || !gocmp.Equal(f.Before, want) || !gocmp.Equal(f.After, want) {
		t.Fatalf("the foreign-generation manifest row is not the captured manifest unchanged: %+v", f)
	}
	return f
}

// evVerTIndependentJournals gives the foreign-generation control a pending journal of its own: the second pair of
// manifest and events digests, each regular and equal before and after. It fails the fixture unless both controls
// report the captured pair unchanged first, so afterwards the two controls share no digest.
func evVerTIndependentJournals(t *testing.T, r *rehEvTRows) {
	t.Helper()
	captured := map[string]string{"manifest": rehEvTManifest, "events": rehEvTEvents}
	other := map[string]string{"manifest": rehEvTOtherManifest, "events": rehEvTOtherEvents}
	for _, step := range []string{"wrong-end-state", "foreign-generation"} {
		for role, digest := range captured {
			f := r.fileRow(t, "neither", "start", step, role)
			if want := rehEvTRegular(digest); f.Result != "unchanged" || !gocmp.Equal(f.Before, want) || !gocmp.Equal(f.After, want) {
				t.Fatalf("the %s row at neither/start %s is not the captured %s unchanged: %+v", role, step, digest, f)
			}
		}
	}
	for role, digest := range other {
		f := r.fileRow(t, "neither", "start", "foreign-generation", role)
		f.Before, f.After = rehEvTRegular(digest), rehEvTRegular(digest)
	}
}

func TestEvidencePublicRelations(t *testing.T) {
	tests := map[string]struct {
		// rows plants the row's one change in the numbered specimen.
		rows func(t *testing.T, r *rehEvTRows)
		ok   bool
	}{
		// Go version syntax.

		// Catches a check that accepts only the plain release form of a Go version.
		"success: Go version with a custom suffix": {
			rows: func(t *testing.T, r *rehEvTRows) { r.runner.Go = evidenceMoreTGoCustom },
			ok:   true,
		},
		// Catches a check that validates only the version before the suffix and skips the string rule for the Go
		// field. The JSON encoder writes the control character as an escape.
		"error: Go version suffix with a control character": {
			rows: func(t *testing.T, r *rehEvTRows) { r.runner.Go = evidenceMoreTGoControl },
		},

		// Generations bound to successful starts.

		// Catches a check that requires a generation's literal value, or that refuses the unused generation for any
		// reason other than where it appears: the whole first start of hosts/start carries it, from its forward on.
		"success: one start's generation replaced from its forward on": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTRegenerate(t, r, "hosts", "start", "forward", rehEvTGenHostsStart, rehEvTGenUnused)
			},
			ok: true,
		},
		// Catches a check that takes a run of equal generations as one start: the generation changes at the Go hook
		// and stays changed until the rollback, so each run of values is fresh but the second has no start of its
		// own.
		"error: the generation changes at go-hook within one start": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTRegenerate(t, r, "hosts", "start", "go-hook", rehEvTGenHostsStart, rehEvTGenUnused)
			},
		},
		// Catches the same check at the healthy gate: the generation changes at go-gate and stays changed until the
		// rollback.
		"error: the generation changes at go-gate within one start": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTRegenerate(t, r, "hosts", "start", "go-gate", rehEvTGenHostsStart, rehEvTGenUnused)
			},
		},
		// The control of the next row: it runs the same edit with the value the specimen already holds, so it
		// equals the specimen by construction and shows the edit reaches the initial Node start.
		"success: initial node-start reports the Node listener": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTListener(t, r, "hosts", "start", "node-start", "node", "node")
			},
			ok: true,
		},
		// Catches a check that requires the Node listener at the restart but not at the initial start.
		"error: initial node-start reports no listener": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTListener(t, r, "hosts", "start", "node-start", "node", "none")
			},
		},
		// The control of the next row, equal to the specimen by construction.
		"success: initial node-stop reports no listener": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTListener(t, r, "hosts", "start", "node-stop", "none", "none")
			},
			ok: true,
		},
		// Catches a check that requires an empty listener after the second stop but not after the initial stop.
		"error: initial node-stop reports the Node listener": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTListener(t, r, "hosts", "start", "node-stop", "none", "node")
			},
		},

		// The control of the next row: it runs the same edit with the Go listener and the start's generation that the
		// specimen already holds, so it equals the specimen by construction and shows the edit reaches the gate.
		"success: healthy go-gate reports the Go listener with the active generation": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTGate(t, r, "hosts", "start", rehEvTRunning(rehEvTGenHostsStart))
			},
			ok: true,
		},
		// Catches a check that accepts the healthy gate without a Go observation: the gate reports no listener and,
		// consistently with that, no generation.
		"error: healthy go-gate reports no listener": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTGate(t, r, "hosts", "start", rehEvTInitial)
			},
		},

		// Rollback and the eligible URL-only control.

		// Catches a check that requires the foreign edit in one particular settings file: it is preserved in the
		// shared settings instead of the local ones.
		"success: rollback reports the foreign edit preserved in shared settings": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTPreservedRole(t, r, "hosts", "start", "rollback", "local", "shared")
			},
			ok: true,
		},
		// Catches a check that accepts any preserved row as the foreign settings edit: the one preserved row of the
		// rollback is the stable executable, not a settings file.
		"error: rollback reports preserved only on an unrelated role": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTPreservedRole(t, r, "hosts", "start", "rollback", "local", "stable")
			},
		},
		// Catches a check that requires the whole inventory of a refusing control at the eligible URL-only control:
		// it reports only the user settings image, unchanged.
		"success: url-only-eligible reports only the user settings image": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTKeepFiles(t, r, "url", "keep-stopped", "url-only-eligible", "user")
			},
			ok: true,
		},
		// Catches a check that accepts the eligible URL-only control with no endpoint image to compare.
		"error: url-only-eligible reports no file image": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTKeepFiles(t, r, "url", "keep-stopped", "url-only-eligible")
			},
		},
		// Catches a check that takes any file row as endpoint evidence: the control's one image is the hosts file,
		// which holds no URL definition, in place of the user settings image.
		"error: url-only-eligible reports only the hosts image": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTKeepFiles(t, r, "url", "keep-stopped", "url-only-eligible", "hosts")
			},
		},

		// The case with both findings.

		// Catches a check that fixes the exact private inventory of the case: doctor and the migration refusal of the
		// same unchanged home both also report a shadowed user definition, at the place where the next row puts the
		// process definition.
		"success: both case doctor and refusal also report a shadowed user definition": {
			rows: func(t *testing.T, r *rehEvTRows) {
				for _, step := range []string{"doctor", "migrate-refusal"} {
					evidenceMoreTAddFinding(t, r, "start", step, rehEvTURLFinding("user", false, "node-env-user"))
				}
			},
			ok: true,
		},
		// Catches a check that accepts an effective process definition beside the effective file definition the case
		// was seeded with: a process definition would take precedence, so the file one could not be effective. Doctor
		// and the refusal agree, so only the precedence decides the row.
		"error: both case doctor and refusal also report an effective process definition": {
			rows: func(t *testing.T, r *rehEvTRows) {
				for _, step := range []string{"doctor", "migrate-refusal"} {
					evidenceMoreTAddFinding(t, r, "start", step, rehEvTURLFinding("process", true, "unset-process"))
				}
			},
		},

		// Rules that a too strict check fails.

		// Catches a check that requires owned-only on every settings observation, not only on settings edits: the
		// user settings image at doctor is equal before and after and labelled unchanged.
		"success: an equal unchanged user settings image not limited to owned hooks": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evidenceMoreTSettingsUnchanged(t, r, "hosts", "start", "doctor", "user").OwnedOnly = false
			},
			ok: true,
		},
		// Catches a check that compares whole images across the pending controls instead of their before hashes:
		// the second control reports the same manifest bytes under mode 0644, before and after.
		"success: pending controls report the same manifest hash under different modes": {
			rows: func(t *testing.T, r *rehEvTRows) {
				f := evidenceMoreTPendingManifest(t, r)
				f.Before.Mode, f.After.Mode = 0o644, 0o644
			},
			ok: true,
		},
		// Catches a check that, once it compares only hashes across the controls, stops comparing the whole image
		// within one control: the manifest's mode changes during the second control, and the row says so truthfully
		// with the replaced label, so a check of the unchanged label alone cannot decide it.
		"error: a pending control changes the manifest mode": {
			rows: func(t *testing.T, r *rehEvTRows) {
				f := evidenceMoreTPendingManifest(t, r)
				f.After.Mode = 0o644
				f.Result = "replaced"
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

// evVerTCheckPublic writes files into a fresh fixture and runs checkPublic on it synchronously under the private rows'
// fail-stop watchdog, so no call outlives the row. It fails the row when any watched directory changed and reports
// false when the call panicked.
func evVerTCheckPublic(t *testing.T, files map[string][]byte) (int, bool) {
	t.Helper()
	fx := rehEvTNewFixture(t, files)
	held := fx.hold(t)
	before := rehEvTObserveAll(t, held)
	var status int
	disarm := rehEvPrivTArm()
	returned := rehEvPrivTRecover(t, "checkPublic", func() { status = checkPublic(fx.target, rehEvTRevision) })
	disarm()
	rehEvTUnchanged(t, before, rehEvTObserveAll(t, held))
	return status, returned
}

// TestEvidenceVerifierPublicRows holds the end-to-end public rows of the pending controls and of the listener-only
// control, each a one-change edit of the numbered specimen.
func TestEvidenceVerifierPublicRows(t *testing.T) {
	tests := map[string]struct {
		rows func(t *testing.T, r *rehEvTRows)
		ok   bool
	}{
		// Pending controls with independent journals. Each control starts from its own captured pending start, so the
		// two report different digests; each must still report both journal roles regular and unchanged.

		// Catches a check that still requires both pending controls to start from the same journal bytes: every
		// journal image is regular and equal before and after, and the controls share no digest.
		"success: pending controls start from independent journals with distinct digests": {
			rows: evVerTIndependentJournals,
			ok:   true,
		},
		// Catches a check that takes the roles a control reports as the roles it must report: the independent second
		// control reports its manifest but no events row.
		"error: an independent pending control reports no events row": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evVerTIndependentJournals(t, r)
				i := r.fileIndex(t, "neither", "start", "foreign-generation", "events")
				r.files = slices.Delete(r.files, i, i+1)
			},
		},
		// Catches a check that compares a control's images with each other but not their kind: the independent
		// second control reports its manifest absent before and after, labelled unchanged.
		"error: an independent pending control reports its manifest absent": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evVerTIndependentJournals(t, r)
				f := r.fileRow(t, "neither", "start", "foreign-generation", "manifest")
				f.Before, f.After = rehEvTAbsent(), rehEvTAbsent()
			},
		},
		// Catches a check that requires only the image before each control to be regular: the independent second
		// control's events after-image alone changes to other regular bytes, labelled replaced.
		"error: an independent pending control changes only its events after-image": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evVerTIndependentJournals(t, r)
				f := r.fileRow(t, "neither", "start", "foreign-generation", "events")
				f.After = rehEvTRegular(rehEvTEvents)
				f.Result = "replaced"
			},
		},
		// Catches a check that compares only the digests of one control's images: the independent second control's
		// manifest keeps its bytes but changes mode, labelled replaced.
		"error: an independent pending control changes its manifest mode": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evVerTIndependentJournals(t, r)
				f := r.fileRow(t, "neither", "start", "foreign-generation", "manifest")
				f.After.Mode = 0o644
				f.Result = "replaced"
			},
		},
		// Catches a check that compares only the digests of one control's images: the independent second control's
		// events become a symbolic link with the same digest, labelled replaced.
		"error: an independent pending control changes its events kind": {
			rows: func(t *testing.T, r *rehEvTRows) {
				evVerTIndependentJournals(t, r)
				f := r.fileRow(t, "neither", "start", "foreign-generation", "events")
				f.After = rehEvTImage{Kind: "symlink", Mode: 0o600, SHA256: new(rehEvTOtherEvents), Link: new("journal/events.jsonl")}
				f.Result = "replaced"
			},
		},

		// The end-to-end positive of the occupied-port control: it reports the occupied listener with exit status 1,
		// empty stdout, the occupied refusal and no finding, whatever label the specimen gives the control.
		"success: node-listener-only reports the occupied listener": {
			rows: func(t *testing.T, r *rehEvTRows) {
				c := r.caseRow(t, "neither", "start", "node-listener-only")
				if c.Generation != nil || c.Exit == nil || *c.Exit != 1 || c.Stdout != rehEvTEmpty || c.Stderr != rehEvTOccupied || len(c.Diagnoses) != 0 {
					t.Fatalf("fixture fault: the listener-only control is not the occupied refusal: %+v", c)
				}
				c.Listener = "occupied"
			},
			ok: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := rehEvTBasePlan(t).assemble()
			tt.rows(t, r)
			status, ok := evVerTCheckPublic(t, r.render(t))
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

// evVerTUnchangedFiles returns one regular file row per role, equal before and after and labelled unchanged, each
// with its own literal digest.
func evVerTUnchangedFiles(roles ...string) []*fileRow {
	rows := make([]*fileRow, 0, len(roles))
	for i, role := range roles {
		img := image{Kind: "regular", Mode: 0o600, SHA256: fmt.Sprintf("%064x", i+1)}
		rows = append(rows, &fileRow{Role: role, Before: img, After: img, Result: "unchanged"})
	}
	return rows
}

// evVerTCell is one independently written case cell of neither/start: a row, its file rows and the step the public
// check joins them into.
func evVerTCell(name, listener string) (cycleKey, *step) {
	exit := uint64(0)
	r := &caseRow{Case: "neither", Branch: "start", Step: name, Seq: 1, Role: "fixture", Exit: &exit, Stdout: emptyDigestLiteral, Stderr: emptyDigestLiteral, Listener: listener}
	s := &step{row: r}
	if name == "node-listener-only" {
		r.Role = "go"
		exit = 1
		r.Stderr = occupiedDigestLiteral
		s.files = evVerTUnchangedFiles("hosts", "user", "local", "shared", "registered-local", "registered-shared", "process-env")
	}
	return cycleKey{name: "neither", branch: "start"}, s
}

// The digests the cells carry, written out rather than taken from the unit: the empty stream and the occupied-port
// refusal "model-gateway: migration refused: gateway port is occupied.\n".
const (
	emptyDigestLiteral    = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	occupiedDigestLiteral = "c04e315a5a4b7601328d3146a64e84793c48428f1fe50932cbce28045f6d7ea2"
)

// TestEvidenceListenerCells checks the listener label of single case cells through the two public checks a case row
// passes on its own, checkCaseRow and checkStep, so each row decides on exactly one label.
func TestEvidenceListenerCells(t *testing.T) {
	tests := map[string]struct {
		step, listener string
		ok             bool
	}{
		// Catches a check that refuses the occupied label at the listener-only control.
		"success: a listener-only cell reports the occupied listener": {step: "node-listener-only", listener: "occupied", ok: true},
		// Catches a check that accepts the old Node label at the listener-only control, or aliases occupied to Node
		// there.
		"error: a listener-only cell reports the Node listener": {step: "node-listener-only", listener: "node"},
		// The control of the next row: the same node-start cell with the Node listener it requires.
		"success: a node-start cell reports the Node listener": {step: "node-start", listener: "node", ok: true},
		// Catches a check that aliases the occupied label to Node everywhere: a genuine Node start reports occupied.
		"error: a node-start cell reports the occupied listener": {step: "node-start", listener: "occupied"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			k, s := evVerTCell(tt.step, tt.listener)
			var err error
			if !rehEvPrivTRecover(t, "checkCaseRow and checkStep", func() {
				if err = checkCaseRow(s.row); err == nil {
					err = checkStep(k, s)
				}
			}) {
				return
			}
			if tt.ok && err != nil {
				t.Errorf("the %s cell with listener %q is refused: %v; want it accepted", tt.step, tt.listener, err)
			}
			if !tt.ok && err == nil {
				t.Errorf("the %s cell with listener %q is accepted; want a refusal", tt.step, tt.listener)
			}
		})
	}
}
