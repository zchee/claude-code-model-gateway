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

//go:build process && (linux || darwin)

package migrate_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

// seamTCommitted commits the layout with the engine and returns the number of journal lines it wrote.
func seamTCommitted(t *testing.T, f *seamTFixture) uint64 {
	t.Helper()
	if out := seamTForward(t, f, nil, f.effects()); out.Code != 0 {
		t.Fatalf("forward run before the rollback: %+v", out)
	}
	events, err := seamTEvents(f)
	if err != nil {
		t.Fatalf("events before the rollback: %v", err)
	}
	return uint64(len(events))
}

func TestHistoricalRollbackObserver(t *testing.T) {
	tests := map[string]struct {
		layout seamTLayout
	}{
		"success: reports each checkpoint for registered projects": {layout: seamTLayout{shape: seamTRegistered, endState: "keep-stopped", marker: true}},
		"success: reports each checkpoint for the current project": {layout: seamTLayout{shape: seamTProject, endState: "keep-stopped"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), tt.layout)
			col := &seamTCollector{}
			sc := seamTScenario{layout: tt.layout, rollback: true}
			linesBefore := seamTCommitted(t, f)
			got := seamTRollback(t, f, col, f.effects().WithEffectObserver(col.observe))
			seamTCheckOutcome(t, "historical rollback", sc, f, got)
			col.checkStrays(t)
			frames, _, _ := col.snapshot()
			if diff := gocmp.Diff(seamTWantFrames(sc, f.items, linesBefore), frames); diff != "" {
				t.Errorf("rollback frames (-want +got):\n%s", diff)
			}
			if phase := seamTJournalPhase(t, f); phase != "rolled-back" {
				t.Errorf("journal ends %q, want rolled-back", phase)
			}
			seamTCheckRestored(t, f)
		})
	}
}

// seamTCheckRestored requires every destination of the fixture to be back at its pre-image.
func seamTCheckRestored(t *testing.T, f *seamTFixture) {
	t.Helper()
	for _, it := range f.items {
		im, err := seamTImageOf(it.Path)
		if err != nil {
			t.Fatalf("image of %s: %v", it.Path, err)
		}
		if msg := it.Before.mismatch(im); msg != "" {
			t.Errorf("%s after the rollback: %s", it.Path, msg)
		}
	}
}

// TestEffectObserverCancellation checks that a rollback parked at a checkpoint stops at its next cancellation point
// without performing another effect when the context is cancelled and the observer is then released.
func TestEffectObserverCancellation(t *testing.T) {
	tests := map[string]struct {
		layout seamTLayout
		op     string
		phase  migrate.EffectPhase
	}{
		"error: cancellation ends a rollback parked after its reversal": {
			layout: seamTLayout{shape: seamTRegistered, endState: "keep-stopped", marker: true},
			op:     "reverse",
			phase:  migrate.PhaseResultDurable,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), tt.layout)
			linesBefore := seamTCommitted(t, f)
			h := &seamTHold{op: tt.op, phase: tt.phase, reached: make(chan struct{}), release: make(chan struct{})}
			col := &seamTCollector{hold: h}
			fx := f.effects().WithEffectObserver(col.observe)
			observe := fx.Observe
			var observations []error
			fx.Observe = func(ctx context.Context, generation, journal string) (string, procinfo.Record, error) {
				// The real port observer honors cancellation. Keep that boundary when replacing it with a fixture.
				err := ctx.Err()
				observations = append(observations, err)
				if err != nil {
					return "", procinfo.Record{}, err
				}
				return observe(ctx, generation, journal)
			}
			r := seamTStart(t, col, func(ctx context.Context, out, errOut io.Writer) int {
				return migrate.Rollback(ctx, f.opts, fx, out, errOut)
			})
			expired, stopTimer := r.deadline()
			defer stopTimer()
			select {
			case <-h.reached:
			case o := <-r.done:
				seamTFailOnPanic(t, "the rollback before its checkpoint", o)
				t.Fatalf("the rollback ended (%+v) without reaching %s %s", o, tt.op, tt.phase)
			case <-expired:
				r.stop(t)
				t.Fatalf("%s %s not reached before the run's deadline", tt.op, tt.phase)
			}
			r.cancel()
			h.unblock()
			got := r.wait(t, "the cancelled rollback")
			if len(observations) != 1 || !errors.Is(observations[0], context.Canceled) {
				t.Errorf("rollback observation contexts = %v; want exactly one context.Canceled", observations)
			}
			if got.Code != 1 || got.Stdout != "" {
				t.Errorf("cancelled rollback %+v, want exit status 1 (a refusal) with no stdout", got)
			}
			col.checkStrays(t)
			frames, _, _ := col.snapshot()
			want := &seamTPlan{mode: "rollback", seq: linesBefore + 1}
			want.effect(tt.op, 0)
			if diff := gocmp.Diff(want.frames, frames); diff != "" {
				t.Errorf("frames of the cancelled rollback, want none after the checkpoint (-want +got):\n%s", diff)
			}
			if phase := seamTJournalPhase(t, f); phase != "rollback" {
				t.Errorf("journal is %q after the cancelled rollback, want the reversal recorded and nothing restored (rollback)", phase)
			}
			for _, it := range f.items {
				im, err := seamTImageOf(it.Path)
				if err != nil {
					t.Fatalf("image of %s: %v", it.Path, err)
				}
				if msg := it.After.mismatch(im); msg != "" {
					t.Errorf("%s after the cancelled rollback, want its post-image: %s", it.Path, msg)
				}
			}
		})
	}
}

func TestEffectObserverHasNoProductTrigger(t *testing.T) {
	seamTNoTriggerCommandLine(t)
	t.Run("historical rollback with and without the observer", func(t *testing.T) {
		tests := map[string]struct {
			layout seamTLayout
		}{
			"success: same output for registered projects": {layout: seamTLayout{shape: seamTRegistered, endState: "keep-stopped", marker: true}},
			"success: same output for the current project": {layout: seamTLayout{shape: seamTProject, endState: "keep-stopped", marker: true}},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				dir := filepath.Join(seamTTempDir(t), "case")
				sc := seamTScenario{layout: tt.layout, rollback: true}
				runOnce := func(observe bool) (seamTOutcome, []migrate.EffectFrame, uint64, *seamTFixture) {
					t.Helper()
					if err := os.RemoveAll(dir); err != nil {
						t.Fatalf("RemoveAll(%s): %v", dir, err)
					}
					f := seamTNewFixture(t, dir, tt.layout)
					col := &seamTCollector{}
					fx := f.effects()
					if observe {
						fx = fx.WithEffectObserver(col.observe)
					}
					linesBefore := seamTCommitted(t, f)
					got := seamTRollback(t, f, col, fx)
					seamTCheckOutcome(t, "historical rollback", sc, f, got)
					col.checkStrays(t)
					if phase := seamTJournalPhase(t, f); phase != "rolled-back" {
						t.Errorf("historical rollback (observer set %t): journal ends %q, want rolled-back", observe, phase)
					}
					seamTCheckRestored(t, f)
					frames, _, _ := col.snapshot()
					return got, frames, linesBefore, f
				}
				without, _, _, _ := runOnce(false)
				with, frames, linesBefore, f := runOnce(true)
				if diff := gocmp.Diff(without, with); diff != "" {
					t.Errorf("observed historical rollback differs from unobserved run (-nil +set):\n%s", diff)
				}
				if diff := gocmp.Diff(seamTWantFrames(sc, f.items, linesBefore), frames); diff != "" {
					t.Errorf("rollback frames (-want +got):\n%s", diff)
				}
			})
		}
	})
}
