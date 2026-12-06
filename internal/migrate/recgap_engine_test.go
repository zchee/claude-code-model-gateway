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

package migrate_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// rgpRefusalPrefix starts the one refusal line of a typed refusal.
const rgpRefusalPrefix = "model-gateway: migration refused: "

// rgpThird is a third image a row writes over a target: neither the item's before nor its after image.
var rgpThird = []byte(`{"edited":"by hand"}` + "\n")

// rgpRun is rsmRun with observe receiving every checkpoint of the rerun. The engine calls observe synchronously on
// the goroutine that called Forward, which is the row's own, and writes nothing further until it returns, so a row
// may change the world inside observe and fail at once if that change fails.
func rgpRun(t *testing.T, h *rsmHome, script []rsmObs, observe migrate.EffectObserver) (int, string, string) {
	t.Helper()
	h.rt.rerun(script)
	h.refusal = migrate.Refusal{}
	ctx, cancel := context.WithTimeout(migrate.WithRefusal(h.ctx, &h.refusal), rsmRealCap)
	defer cancel()
	var out, errOut bytes.Buffer
	code := migrate.Forward(ctx, h.f.opts, h.f.effects().WithEffectObserver(observe), &out, &errOut)
	h.rt.watch = false
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Errorf("real-time cap: the rerun was still running after %s; its context was cancelled", rsmRealCap)
	}
	if h.rt.capped != "" {
		t.Error(h.rt.capped)
	}
	return code, out.String(), errOut.String()
}

// rgpAt is an observer that runs act once, at the first checkpoint of op and item at phase.
func rgpAt(op string, item uint64, phase migrate.EffectPhase, act func()) migrate.EffectObserver {
	done := false
	return func(fr migrate.EffectFrame) {
		if done || fr.Op != op || fr.Item != item || fr.Phase != phase {
			return
		}
		done = true
		act()
	}
}

// rgpLastEvent is the last complete event of the latest journal after the rerun, and the number of item results
// (done events that name a manifest item) in it. A journal that cannot be read or decoded fails the row.
func rgpLastEvent(t *testing.T, h *rsmHome) (rsmEvent, int) {
	t.Helper()
	events, _, raw := h.rsmFinalEvents(t)
	if len(events) == 0 {
		t.Fatalf("the latest journal has no complete event:\n%s", raw)
	}
	results := 0
	for _, e := range events {
		if e.Action == "done" && e.Item != 0 {
			results++
		}
	}
	return events[len(events)-1], results
}

// rgpCheckTypedRefusal checks a refusal after the boundary whose reason the contract leaves open: status 1, empty
// stdout, exactly one refusal line rendered from a typed refusal value, no effect called after the boundary, and the
// complete inventory under the fixture root exactly as it was at the boundary.
func rgpCheckTypedRefusal(t *testing.T, h *rsmHome, code int, stdout, stderr string) {
	t.Helper()
	if h.boundary == nil {
		t.Fatalf("the rerun never reached the boundary the row changes the world at: status %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if code != 1 {
		t.Errorf("status = %d, want 1", code)
	}
	if stdout != "" {
		t.Errorf("stdout = %q, want empty", stdout)
	}
	if !strings.HasPrefix(stderr, rgpRefusalPrefix) || !strings.HasSuffix(stderr, ".\n") || strings.Count(stderr, "\n") != 1 {
		t.Errorf("stderr = %q, want exactly one refusal line", stderr)
	}
	if h.refusal.Reason == "" {
		t.Errorf("refusal value = %+v, want the typed refusal the line was rendered from", h.refusal)
	}
	f := h.f
	if got := [4]int{len(f.startCalls), len(f.stopCalls), len(f.installCalls), len(f.restoreCalls)}; got != h.boundaryCalls {
		t.Errorf("effect calls (Start, Stop, Install, RestoreHooks) = %v, %v at the boundary: want none after it", got, h.boundaryCalls)
	}
	if diff := gocmp.Diff(h.boundary, rsmTree(t, f.root)); diff != "" {
		t.Errorf("inventory changed after the boundary on a refusal (-boundary +after):\n%s", diff)
	}
}

// rgpLastBeforeReversal is the fake-clock time of the last observation made before a reversal intent was durable.
func rgpLastBeforeReversal(rt *rsmRuntime) time.Duration {
	var last time.Duration
	for _, s := range rt.seen {
		if !s.reversed {
			last = s.at
		}
	}
	return last
}

// rgpSamples renders at most radius observations on each side of index center, so that a failure names the
// observations around a transition and not the whole run.
func rgpSamples(seen []rsmSeen, center, radius int) string {
	var b strings.Builder
	for i := max(center-radius, 0); i < min(center+radius+1, len(seen)); i++ {
		fmt.Fprintf(&b, " [%d] %s at %s;", i, seen[i].obs.state, seen[i].at)
	}
	return fmt.Sprintf("%d observations, around index %d:%s", len(seen), center, b.String())
}

// rgpJournalStarts is the generation of every start intent in the latest journal of h's home.
func rgpJournalStarts(t *testing.T, h *rsmHome) []string {
	t.Helper()
	events, _, _ := h.rsmFinalEvents(t)
	return rsmStartGenerations(events, "intent")
}

// TestRecoveryLaunchAttemptAllowance pins the allowance of one real launch attempt: a just-spawned supervisor may
// still be publishing its record through several early empty reads, and within the allowance, counted from the
// attempt itself and not from the run's entry, it becomes ready and commits without compensation, a stop or another
// launch. Only an attempt still empty once its allowance has passed is a proved loss, and an empty port never
// authorizes a stop.
func TestRecoveryLaunchAttemptAllowance(t *testing.T) {
	// publishAfter is when, after its launch, the attempt's record and readiness appear; it lies below the 12 s
	// floor of every launch allowance. earlyEmpty is how many empty reads the attempt must have been given before it
	// published, so that the rows exercise early empty reads and not one lucky first read.
	const (
		publishAfter = 8 * time.Second
		earlyEmpty   = 3
	)

	tests := map[string]struct {
		installDelay time.Duration
		serves       bool
	}{
		"success: start/a fresh launch that publishes its record after early empty reads commits without another launch": {
			serves: true,
		},
		"success: start/an install slower than the whole allowance still leaves the launch its own allowance": {
			installDelay: rsmMaxHandoffBudget + 18*time.Second,
			serves:       true,
		},
		"error: start/a fresh launch that stays empty past its allowance is proved lost and compensated once": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := rsmBuild(t, rsmPoint{mode: "start", kind: rsmFresh})
			rt := h.rt
			rt.startServes = false
			rt.scriptAt = func(at time.Duration) rsmObs {
				if len(rt.startAt) == 0 || rt.launched == "" {
					return rsmObs{state: "absent"}
				}
				if tt.serves && at-rt.startAt[0] >= publishAfter {
					return rsmObs{state: "serving", rec: rt.live(rt.launched)}
				}
				return rsmObs{state: "absent"}
			}
			if tt.installDelay > 0 {
				h.f.onInstall = func(ctx context.Context, src, dst, journalDir string) error {
					if err := rt.clock.wait(ctx, tt.installDelay); err != nil {
						return err
					}
					return engTDefaultInstall(src, dst, journalDir)
				}
			}

			code, stdout, stderr := h.rsmRun(t, nil)
			t.Logf("status %d, stdout %q, stderr %q, launches at %v, %d observations", code, stdout, stderr, rt.startAt, len(rt.seen))

			if len(h.f.stopCalls) != 0 {
				t.Errorf("Stop calls = %v, want none: an empty port never authorizes a stop", h.f.stopCalls)
			}
			if len(rt.startAt) > 0 {
				early := 0
				for _, s := range rt.seen[rt.startAfter[0]:] {
					if !s.reversed && s.obs.state == "absent" && s.at-rt.startAt[0] < publishAfter {
						early++
					}
				}
				if early < earlyEmpty {
					t.Errorf("empty reads in the %s after the launch = %d, want at least %d: the attempt was not left to publish", publishAfter, early, earlyEmpty)
				}
			}
			if tt.serves {
				h.rsmCheckCommitted(t, code, stdout, stderr, 1, 1)
				return
			}
			gens := rgpJournalStarts(t, h)
			if len(gens) != 1 {
				t.Fatalf("start intents %v, want exactly one generation journaled for the attempt", gens)
			}
			h.rsmCheckCompensated(t, code, stdout, stderr, 1, rsmLostStream(gens[0]))
			if len(h.f.startCalls) == 1 && h.f.startCalls[0] != gens[0] {
				t.Errorf("Start(%q), want the journaled generation %q", h.f.startCalls[0], gens[0])
			}
			if len(rt.startAt) == 1 {
				if waited := rgpLastBeforeReversal(rt) - rt.startAt[0]; waited < rsmMinHandoffBudget {
					t.Errorf("the attempt was given up %s after its launch, want at least its %s allowance before the loss", waited, rsmMinHandoffBudget)
				}
			}
		})
	}
}

// TestRecoveryFailedLaunchRefusesAdverseHolder pins a fresh launch that loses the bind: the adverse evidence observed
// right after it is refused with its own reason, the holder is neither stopped nor replaced, nothing is launched
// again, and no compensation is selected, so the admitted work and the open start intent stay as they were.
func TestRecoveryFailedLaunchRefusesAdverseHolder(t *testing.T) {
	errBind := errors.New("listen tcp: bind: address already in use")

	tests := map[string]struct {
		holder   func(rt *rsmRuntime) rsmObs
		reason   migrate.RefusalReason
		observed string
		body     func(gen string) string
	}{
		"error: start/a fresh launch that loses the bind to a foreign holder is refused without a stop or a second launch": {
			holder: func(*rsmRuntime) rsmObs { return rsmObs{state: "foreign"} },
			reason: migrate.RefusalForeignHolder,
			body: func(string) string {
				return "the gateway port is held by a foreign process; stop it outside migration"
			},
		},
		"error: start/a fresh launch that loses the bind to another generation is refused naming both and leaves that holder running": {
			holder:   func(rt *rsmRuntime) rsmObs { return rsmObs{state: "serving", rec: rt.live(rsmOtherGeneration)} },
			reason:   migrate.RefusalOtherRecord,
			observed: rsmOtherGeneration,
			body: func(gen string) string {
				return "the supervisor record names another generation: expected generation " + gen + "; observed generation " + rsmOtherGeneration + "; the listener was left untouched"
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := rsmBuild(t, rsmPoint{mode: "start", kind: rsmFresh})
			rt := h.rt
			rt.startErr = errBind
			rt.onStart = func() {
				rt.world, rt.worldNext = []rsmObs{tt.holder(rt)}, 0
				h.rsmMarkBoundary(t)
			}

			code, stdout, stderr := h.rsmRun(t, nil)
			t.Logf("status %d, stdout %q, stderr %q, refusal %+v", code, stdout, stderr, h.refusal)

			gens := rgpJournalStarts(t, h)
			if len(gens) != 1 {
				t.Fatalf("start intents %v, want exactly one generation journaled for the attempt", gens)
			}
			h.rsmCheckLateRefusal(t, code, stdout, stderr, rsmRefusal{
				value:  migrate.Refusal{Reason: tt.reason, ExpectedGeneration: gens[0], ObservedGeneration: tt.observed},
				stderr: rsmRefused(tt.body(gens[0])),
			})
			if diff := gocmp.Diff([]string{gens[0]}, h.f.startCalls); diff != "" {
				t.Errorf("Start calls mismatch, want the one journaled attempt (-want +got):\n%s", diff)
			}
		})
	}
}

// TestRecoveryPendingThenEmptyIsLoss pins a rerun over an open start whose supervisor first answers as an
// authenticated pending start and then is gone: the first empty answer is rechecked at once, at the same instant, and
// the confirmed empty port selects the recorded start's loss. It is never a launch handoff, so nothing is launched or
// stopped and the wait budget of a handoff is not waited out.
func TestRecoveryPendingThenEmptyIsLoss(t *testing.T) {
	tests := map[string]struct {
		point rsmPoint
	}{
		"error: resumed start I/an authenticated pending start that then goes empty is a proved loss, not a launch": {
			point: rsmPoint{mode: "start", kind: rsmStartI},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := rsmBuild(t, tt.point)
			script := []rsmObs{{state: "pending", rec: h.rt.live(h.gen)}, {state: "absent"}}

			code, stdout, stderr := h.rsmRun(t, script)
			seen := h.rt.seen
			p := slices.IndexFunc(seen, func(s rsmSeen) bool { return s.obs.state == "pending" })
			t.Logf("status %d, stdout %q, stderr %q, %s", code, stdout, stderr, rgpSamples(seen, max(p, 0)+1, 3))

			h.rsmCheckCompensated(t, code, stdout, stderr, 0, rsmLostStream(h.gen))
			h.rsmCheckLossProved(t)
			if len(h.f.stopCalls) != 0 {
				t.Errorf("Stop calls = %v, want none: an empty port never authorizes a stop", h.f.stopCalls)
			}
			first := -1
			if p >= 0 {
				if e := slices.IndexFunc(seen[p+1:], func(s rsmSeen) bool { return s.obs.state == "absent" }); e >= 0 {
					first = p + 1 + e
				}
			}
			switch {
			case first < 0 || first+1 >= len(seen):
				t.Errorf("%s: want an authenticated pending answer, a first empty answer after it, and a recheck", rgpSamples(seen, max(p, 0)+1, 3))
			case seen[first+1].obs.state != "absent" || seen[first+1].at != seen[first].at:
				t.Errorf("the observation after the first empty answer (at %s) is %q at %s: want an empty recheck at the same instant", seen[first].at, seen[first+1].obs.state, seen[first+1].at)
			}
			if last := rgpLastBeforeReversal(h.rt); last >= rsmMinHandoffBudget {
				t.Errorf("the loss was selected %s after the rerun's entry, want the empty answer rechecked at once, not waited out as a %s handoff", last, rsmMinHandoffBudget)
			}
		})
	}
}

// TestRecoveryMarkerProofNeedsModeAndTopology pins the stop marker proof before a missing commit record of a
// keep-stopped migration: the intended bytes alone are not the intended image, so a changed mode or a second hard
// link is another image. A rerun over an open commit finds a change made before it at admission; a fresh run, and a
// rerun replaying the open commit, must find a change made at any blocking checkpoint of the commit, since a proof
// made before that checkpoint is stale once it returns. The marker is calibrated as the intended regular 0600 image
// with one link right before each change at a checkpoint.
func TestRecoveryMarkerProofNeedsModeAndTopology(t *testing.T) {
	chmodMarker := func(t *testing.T, h *rsmHome) {
		if err := os.Chmod(h.f.markerPath, 0o644); err != nil {
			t.Fatalf("fixture: chmod the marker: %v", err)
		}
	}

	tests := map[string]struct {
		point rsmPoint
		// change alters the marker: before the rerun, or with phase set at that checkpoint of the commit.
		change func(t *testing.T, h *rsmHome)
		phase  migrate.EffectPhase
		// intent is whether the commit intent must be durable and open after the refusal.
		intent bool
	}{
		"error: resumed keep-stopped commit I/the intended marker bytes under another mode are another image": {
			point:  rsmPoint{mode: "keep-stopped", kind: rsmCommitI},
			change: chmodMarker,
			intent: true,
		},
		"error: resumed keep-stopped commit I/the intended marker bytes and mode with a second hard link are another image": {
			point: rsmPoint{mode: "keep-stopped", kind: rsmCommitI},
			change: func(t *testing.T, h *rsmHome) {
				if err := os.Link(h.f.markerPath, filepath.Join(h.f.root, "marker-alias")); err != nil {
					t.Fatalf("fixture: link the marker: %v", err)
				}
			},
			intent: true,
		},
		"error: resumed keep-stopped commit I/a marker whose mode changes at the replayed commit's effect checkpoint is refused before the commit result": {
			point:  rsmPoint{mode: "keep-stopped", kind: rsmCommitI},
			change: chmodMarker,
			phase:  migrate.PhaseEffectDone,
			intent: true,
		},
		"error: fresh keep-stopped/a marker whose mode changes at the commit's prepared checkpoint is refused before the commit intent": {
			point:  rsmPoint{mode: "keep-stopped", kind: rsmFresh},
			change: chmodMarker,
			phase:  migrate.PhasePrepared,
		},
		"error: fresh keep-stopped/a marker whose mode changes once the commit intent is durable is another image": {
			point:  rsmPoint{mode: "keep-stopped", kind: rsmFresh},
			change: chmodMarker,
			phase:  migrate.PhaseIntentDurable,
			intent: true,
		},
		"error: fresh keep-stopped/a marker whose mode changes at the commit's effect checkpoint is refused before the commit result": {
			point:  rsmPoint{mode: "keep-stopped", kind: rsmFresh},
			change: chmodMarker,
			phase:  migrate.PhaseEffectDone,
			intent: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := rsmBuild(t, tt.point)
			want := rsmRefusal{
				value: migrate.Refusal{
					Reason:        migrate.RefusalMarkerOtherImage,
					ExpectedImage: migrate.RefusalImageIntended,
					ObservedImage: migrate.RefusalImageOther,
					Path:          h.f.markerPath,
				},
				stderr: rsmRefused("stop marker " + h.f.markerPath + ": expected the intended image; observed another image"),
			}
			var code int
			var stdout, stderr string
			if tt.phase == "" {
				tt.change(t, h)
				h.before = rsmTree(t, h.f.root)
				code, stdout, stderr = h.rsmRun(t, h.rsmScript(t, migrate.ObservationEmpty))
				t.Logf("status %d, stdout %q, stderr %q, refusal %+v", code, stdout, stderr, h.refusal)
				h.rsmCheckRefusal(t, code, stdout, stderr, want)
			} else {
				code, stdout, stderr = rgpRun(t, h, nil, rgpAt("commit", 0, tt.phase, func() {
					jDir, _, _, _ := engTLatestJournal(t, h.f.opts.StateDir)
					intended := rsmIntendedMarker(t, jDir, h.items[rsmMarker])
					if got := rsmImageAt(t, h.f.markerPath); !rsmSameImage(got, intended) || rsmStatFile(t, h.f.markerPath).Nlink != 1 {
						t.Fatalf("fixture: the marker at the commit's %s checkpoint is %+v with %d links, want the intended %+v with one", tt.phase, got, rsmStatFile(t, h.f.markerPath).Nlink, intended)
					}
					tt.change(t, h)
					h.rsmMarkBoundary(t)
				}))
				t.Logf("status %d, stdout %q, stderr %q, refusal %+v", code, stdout, stderr, h.refusal)
				h.rsmCheckLateRefusal(t, code, stdout, stderr, want)
			}
			events, _, raw := h.rsmFinalEvents(t)
			last := events[len(events)-1]
			if open := last.Action == "intent" && last.Op == "commit"; open != tt.intent || rsmCount(events, "done", "commit") != 0 {
				t.Errorf("the journal ends with %+v and has %d commit results, want the commit intent open = %t and no result:\n%s", last, rsmCount(events, "done", "commit"), tt.intent, raw)
			}
		})
	}
}

// TestRecoveryTornRepairRevalidatesJournal pins the repair of a torn journal tail: the journal found when the rerun
// was admitted is revalidated at the repair, so a journal replaced by another file, a torn suffix replaced by other
// bytes, or a torn suffix completed into a valid event is refused, and the journal is left exactly as it was found at
// that boundary: nothing truncated, appended or undone. An adverse marker over an open commit is refused before the
// first repair, with the torn suffix and the journal's identity kept.
func TestRecoveryTornRepairRevalidatesJournal(t *testing.T) {
	tests := map[string]struct {
		// change runs at the rerun's first observation, before any repair may be made; path is the journal and line
		// the canonical next intent, with suffix (line without its line feed) torn at the journal's end.
		change func(t *testing.T, h *rsmHome, path string, line []byte)
		// commit instead leaves an open commit with a torn suffix and the marker at another mode before the rerun.
		commit bool
	}{
		"error: keep-stopped/commit I/a torn open commit whose marker is another image before the first repair is refused and kept": {
			commit: true,
		},
		"error: keep-stopped/item 3 D/a torn suffix completed into the next item's valid intent before the repair is refused and kept": {
			change: func(t *testing.T, _ *rsmHome, path string, _ []byte) {
				f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
				if err != nil {
					t.Fatalf("fixture: open %s: %v", path, err)
				}
				_, werr := f.Write([]byte{'\n'})
				if err := errors.Join(werr, f.Close()); err != nil {
					t.Fatalf("fixture: append the line feed to %s: %v", path, err)
				}
			},
		},
		"error: keep-stopped/item 3 D/a torn suffix replaced by other bytes before the repair is refused and kept": {
			change: func(t *testing.T, h *rsmHome, path string, line []byte) {
				other := bytes.Replace(bytes.TrimSuffix(line, []byte{'\n'}), []byte(`"action":"intent"`), []byte(`"action":"commit"`), 1)
				f, err := os.OpenFile(path, os.O_WRONLY, 0)
				if err != nil {
					t.Fatalf("fixture: open %s: %v", path, err)
				}
				_, werr := f.WriteAt(other, int64(len(h.events)))
				if err := errors.Join(werr, f.Close()); err != nil {
					t.Fatalf("fixture: replace the torn suffix of %s: %v", path, err)
				}
			},
		},
		"error: keep-stopped/item 3 D/a journal replaced by another file with the same bytes before the repair is refused and kept": {
			change: func(t *testing.T, h *rsmHome, path string, line []byte) {
				replacement := filepath.Join(h.f.root, "events-replacement")
				engTWriteFile(t, replacement, append(bytes.Clone(h.events), bytes.TrimSuffix(line, []byte{'\n'})...), 0o600)
				if err := os.Rename(replacement, path); err != nil {
					t.Fatalf("fixture: replace %s: %v", path, err)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.commit {
				rgpTornOpenCommit(t)
				return
			}
			h := rsmBuild(t, rsmPoint{mode: "keep-stopped", kind: rsmAtItem, index: 2, phase: 'D'})
			path := filepath.Join(h.jDir, "events.jsonl")
			manifest := rsmReadInput(t, filepath.Join(h.jDir, "manifest.json"))
			// The canonical intent of the fourth item (the breadcrumb, published from absent) after three result
			// pairs, written from the manifest's declared images and not by the engine.
			if n := len(rsmParseEvents(t, h.events)); n != 6 {
				t.Fatalf("fixture: the journal at item 3 D holds %d events, want 6", n)
			}
			crumb := h.items[3]
			if crumb.Role != "breadcrumb" || crumb.Before.Kind != "absent" || crumb.After.SHA256 == nil {
				t.Fatalf("fixture: the fourth item is %+v, want the breadcrumb published from absent", crumb)
			}
			line := fmt.Appendf(nil, `{"seq":7,"action":"intent","op":"publish","item":4,"pre":null,"post":"%s","generation":null}`+"\n", *crumb.After.SHA256)
			if st, err := migrate.InspectJournal(manifest, append(bytes.Clone(h.events), line...)); err != nil || st.Torn || st.PendingOp != "publish" || st.PendingItem != 4 {
				t.Fatalf("fixture: the journal with the completed line replays as %+v, %v; want an open publish intent of item 4", st, err)
			}
			engTWriteFile(t, path, append(bytes.Clone(h.events), bytes.TrimSuffix(line, []byte{'\n'})...), 0o600)
			if st, err := migrate.InspectJournal(manifest, rsmReadInput(t, path)); err != nil || !st.Torn || st.ValidBytes != len(h.events) {
				t.Fatalf("fixture: the journal with its torn suffix replays as %+v, %v; want torn after %d valid bytes", st, err, len(h.events))
			}
			h.before = rsmTree(t, h.f.root)

			inner := h.f.onObserve
			changed := false
			h.f.onObserve = func(ctx context.Context, generation, journalDir string) (string, procinfo.Record, error) {
				if !changed {
					changed = true
					tt.change(t, h, path, line)
					h.rsmMarkBoundary(t)
				}
				return inner(ctx, generation, journalDir)
			}

			code, stdout, stderr := h.rsmRun(t, h.rsmScript(t, migrate.ObservationEmpty))
			t.Logf("status %d, stdout %q, stderr %q, refusal %+v", code, stdout, stderr, h.refusal)
			// The refusal's reason is not prescribed for a journal that changed before its repair; it is one typed
			// refusal, rendered once, with the journal kept as the boundary found it.
			rgpCheckTypedRefusal(t, h, code, stdout, stderr)
		})
	}
}

// rgpTornOpenCommit is the torn open commit row: a keep-stopped rerun over an open commit intent with a torn suffix
// whose marker is another image is refused by the marker proof before the first repair, with the complete inventory,
// the journal's bytes and identity included, unchanged: no repair and no append.
func rgpTornOpenCommit(t *testing.T) {
	t.Helper()
	h := rsmBuild(t, rsmPoint{mode: "keep-stopped", kind: rsmCommitI})
	path := filepath.Join(h.jDir, "events.jsonl")
	torn := fmt.Appendf(nil, `{"seq":%d,"action":"done","op":"commit"`, len(rsmParseEvents(t, h.events))+1)
	engTWriteFile(t, path, append(bytes.Clone(h.events), torn...), 0o600)
	manifest := rsmReadInput(t, filepath.Join(h.jDir, "manifest.json"))
	if st, err := migrate.InspectJournal(manifest, rsmReadInput(t, path)); err != nil || !st.Torn || st.ValidBytes != len(h.events) || st.PendingOp != "commit" {
		t.Fatalf("fixture: the journal with its torn suffix replays as %+v, %v; want an open commit torn after %d valid bytes", st, err, len(h.events))
	}
	if err := os.Chmod(h.f.markerPath, 0o644); err != nil {
		t.Fatalf("fixture: chmod the marker: %v", err)
	}
	h.before = rsmTree(t, h.f.root)

	code, stdout, stderr := h.rsmRun(t, h.rsmScript(t, migrate.ObservationEmpty))
	t.Logf("status %d, stdout %q, stderr %q, refusal %+v", code, stdout, stderr, h.refusal)
	h.rsmCheckRefusal(t, code, stdout, stderr, rsmRefusal{
		value: migrate.Refusal{
			Reason:        migrate.RefusalMarkerOtherImage,
			ExpectedImage: migrate.RefusalImageIntended,
			ObservedImage: migrate.RefusalImageOther,
			Path:          h.f.markerPath,
		},
		stderr: rsmRefused("stop marker " + h.f.markerPath + ": expected the intended image; observed another image"),
	})
}

// TestRecoveryVacancyBeforeEachForwardEffect pins the proof at the effect boundary of each forward item while no
// generation is journaled: once the item's intent is durable, fresh vacancy and the item's before image, its topology
// included, must still hold before its effect, and its output must still be its after image before its result, on a
// fresh run and on a rerun that replays the open item. A holder, a third image or a second hard link that appears at
// that checkpoint is refused, the intervening image is kept, the item's intent stays open with no result, and every
// item admitted before it keeps its effect and its result.
func TestRecoveryVacancyBeforeEachForwardEffect(t *testing.T) {
	tests := map[string]struct {
		mode string
		// index is the manifest index of the item at whose checkpoint phase the world changes; op is its operation.
		index int
		op    string
		phase migrate.EffectPhase
		// resumed reruns over the item's open intent instead of a fresh run.
		resumed bool
		// holder, when set, holds the port from the checkpoint on; link gives the item's target a second hard link
		// with its bytes and mode unchanged; otherwise the item's target becomes rgpThird.
		holder   func(rt *rsmRuntime) rsmObs
		link     bool
		reason   migrate.RefusalReason
		observed string
		body     string
	}{
		"error: keep-stopped/a live supervisor that appears once the fifth item's intent is durable is refused before its effect": {
			mode:     "keep-stopped",
			index:    4,
			op:       "settings",
			phase:    migrate.PhaseIntentDurable,
			holder:   func(rt *rsmRuntime) rsmObs { return rsmObs{state: "serving", rec: rt.live(rsmOtherGeneration)} },
			reason:   migrate.RefusalPreStartLive,
			observed: rsmOtherGeneration,
			body:     "expected an empty gateway port and no live migration supervisor; observed live supervisor generation " + rsmOtherGeneration,
		},
		"error: start/a foreign holder that appears once the fourth item's intent is durable is refused before its effect": {
			mode:   "start",
			index:  3,
			op:     "publish",
			phase:  migrate.PhaseIntentDurable,
			holder: func(*rsmRuntime) rsmObs { return rsmObs{state: "foreign"} },
			reason: migrate.RefusalForeignHolder,
			body:   "the gateway port is held by a foreign process; stop it outside migration",
		},
		"error: keep-stopped/a fifth item whose target becomes a third image once its intent is durable is refused and the image kept": {
			mode:  "keep-stopped",
			index: 4,
			op:    "settings",
			phase: migrate.PhaseIntentDurable,
		},
		"error: keep-stopped/a fifth item whose target gains a second hard link once its intent is durable is refused and the image kept": {
			mode:  "keep-stopped",
			index: 4,
			op:    "settings",
			phase: migrate.PhaseIntentDurable,
			link:  true,
		},
		"error: keep-stopped/item 5 I/a fifth item whose output becomes a third image at its replayed effect checkpoint is refused and the image kept": {
			mode:    "keep-stopped",
			index:   4,
			op:      "settings",
			phase:   migrate.PhaseEffectDone,
			resumed: true,
		},
		"error: keep-stopped/a fifth item whose output becomes a third image before its result is refused and the image kept": {
			mode:  "keep-stopped",
			index: 4,
			op:    "settings",
			phase: migrate.PhaseEffectDone,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			point := rsmPoint{mode: tt.mode, kind: rsmFresh}
			if tt.resumed {
				point = rsmPoint{mode: tt.mode, kind: rsmAtItem, index: tt.index, phase: 'I'}
			}
			h := rsmBuild(t, point)
			it := h.items[tt.index]
			code, stdout, stderr := rgpRun(t, h, nil, rgpAt(tt.op, it.ID, tt.phase, func() {
				switch {
				case tt.holder != nil:
					h.rt.world, h.rt.worldNext = []rsmObs{tt.holder(h.rt)}, 0
				case tt.link:
					if got := rsmImageAt(t, it.Target); !rsmSameImage(got, it.Before) || rsmStatFile(t, it.Target).Nlink != 1 {
						t.Fatalf("fixture: item %d (%s) at its %s checkpoint is %+v with %d links, want its before image %+v with one", it.ID, it.Role, tt.phase, got, rsmStatFile(t, it.Target).Nlink, it.Before)
					}
					if err := os.Link(it.Target, filepath.Join(h.f.root, "settings-alias")); err != nil {
						t.Fatalf("fixture: link item %d's target: %v", it.ID, err)
					}
				default:
					engTWriteFile(t, it.Target, rgpThird, 0o600)
				}
				h.rsmMarkBoundary(t)
			}))
			t.Logf("status %d, stdout %q, stderr %q, refusal %+v", code, stdout, stderr, h.refusal)

			if tt.holder != nil {
				h.rsmCheckLateRefusal(t, code, stdout, stderr, rsmRefusal{
					value:  migrate.Refusal{Reason: tt.reason, ObservedGeneration: tt.observed},
					stderr: rsmRefused(tt.body),
				})
			} else {
				rgpCheckTypedRefusal(t, h, code, stdout, stderr)
			}
			last, results := rgpLastEvent(t, h)
			if last.Action != "intent" || last.Op != tt.op || last.Item != it.ID || results != tt.index {
				t.Errorf("the journal ends with %+v after %d item results, want the open %s intent of item %d after %d", last, results, tt.op, it.ID, tt.index)
			}
			for i, other := range h.items[:tt.index] {
				if got := rsmImageAt(t, other.Target); !rsmSameImage(got, other.After) {
					t.Errorf("item %d (%s) = %+v, want the after image %+v admitted before the change (index %d)", other.ID, other.Role, got, other.After, i)
				}
			}
			want := it.Before
			if tt.holder == nil && !tt.link {
				want = rsmRegular(rgpThird, 0o600)
			}
			if got := rsmImageAt(t, it.Target); !rsmSameImage(got, want) {
				t.Errorf("item %d (%s) = %+v, want %+v kept", it.ID, it.Role, got, want)
			}
		})
	}
}

// TestRecoveryReversalDecision pins the direction boundary of an automatic reversal over a recorded start proved
// lost: an authenticated pending start whose port then reads empty twice. The evidence that selects the loss must
// still hold after the reversal's prepared checkpoint, so a foreign holder found there is refused with nothing but its
// refusal and no direction written. Once the direction is durable the selected cause is kept: an authenticated owner of
// another generation that appears then is refused after the loss cause, with no stop, restore or outcome.
func TestRecoveryReversalDecision(t *testing.T) {
	tests := map[string]struct {
		// phase is the reversal's checkpoint at which holder starts answering every observation.
		phase  migrate.EffectPhase
		holder func(rt *rsmRuntime) rsmObs
		want   func(h *rsmHome) rsmRefusal
	}{
		"error: a foreign holder at the prepared reversal checkpoint prevents selecting loss": {
			phase:  migrate.PhasePrepared,
			holder: func(*rsmRuntime) rsmObs { return rsmObs{state: "foreign"} },
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalForeignHolder, ExpectedGeneration: h.gen},
					stderr: rsmRefused("the gateway port is held by a foreign process; stop it outside migration"),
				}
			},
		},
		"error: a replacement after the loss direction is durable preserves the selected cause": {
			phase:  migrate.PhaseIntentDurable,
			holder: func(rt *rsmRuntime) rsmObs { return rsmObs{state: "serving", rec: rt.live(rsmOtherGeneration)} },
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value: migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: h.gen, ObservedGeneration: rsmOtherGeneration},
					stderr: "model-gateway: the recorded start " + h.gen + " is no longer serving.\n" +
						rsmRefused("the supervisor record names another generation: expected generation "+h.gen+"; observed generation "+rsmOtherGeneration+"; the listener was left untouched"),
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := rsmBuild(t, rsmPoint{mode: "start", kind: rsmStartI})
			eventsPath := filepath.Join(h.jDir, "events.jsonl")
			var atBoundary []byte
			var journalAt os.FileInfo
			script := []rsmObs{{state: "pending", rec: h.rt.live(h.gen)}, {state: "absent"}}
			code, stdout, stderr := rgpRun(t, h, script, rgpAt("reverse-auto", 0, tt.phase, func() {
				if got := rgpJournalStarts(t, h); len(got) != 1 || got[0] != h.gen {
					t.Fatalf("fixture: start intents at the reversal's %s checkpoint = %v, want the journaled %q", tt.phase, got, h.gen)
				}
				h.rt.world, h.rt.worldNext = []rsmObs{tt.holder(h.rt)}, 0
				atBoundary = rsmReadInput(t, eventsPath)
				var err error
				if journalAt, err = os.Stat(eventsPath); err != nil {
					t.Fatalf("fixture: Stat(%s): %v", eventsPath, err)
				}
				h.rsmMarkBoundary(t)
			}))
			seen := h.rt.seen
			t.Logf("status %d, stdout %q, stderr %q, refusal %+v, %s", code, stdout, stderr, h.refusal, rgpSamples(seen, len(seen)-1, 3))
			if h.boundary == nil {
				t.Fatalf("the rerun never reached the reversal's %s checkpoint: status %d, stdout %q, stderr %q", tt.phase, code, stdout, stderr)
			}
			want := tt.want(h)
			if len(h.f.startCalls) != 0 || len(h.f.stopCalls) != 0 {
				t.Errorf("Start calls %v and Stop calls %v, want none: a lost start is never launched again, and no owner was authenticated for a stop", h.f.startCalls, h.f.stopCalls)
			}
			events, st, raw := h.rsmFinalEvents(t)
			if tt.phase == migrate.PhasePrepared {
				// Nothing was selected: only the refusal, and the journal and the home exactly as the checkpoint found
				// them, with the start intent open.
				h.rsmCheckLateRefusal(t, code, stdout, stderr, want)
				if last := events[len(events)-1]; last.Action != "intent" || last.Op != "start" || rsmCount(events, "intent", "reverse-auto") != 0 {
					t.Errorf("the journal ends with %+v, want the start intent open and no reversal:\n%s", last, raw)
				}
				return
			}
			// The direction is durable: the loss cause comes first, then the refusal, and nothing of the reversal is
			// carried out. Only the direction's own result may follow what the checkpoint found.
			rsmCheckStreams(t, code, stdout, stderr, want.stderr)
			rsmCheckValue(t, h.refusal, want.value, want.cause)
			f := h.f
			if got := [4]int{len(f.startCalls), len(f.stopCalls), len(f.installCalls), len(f.restoreCalls)}; got != h.boundaryCalls {
				t.Errorf("effect calls (Start, Stop, Install, RestoreHooks) = %v, %v at the boundary: want none after it", got, h.boundaryCalls)
			}
			if n := rsmCount(events, "intent", "reverse-auto"); n != 1 {
				t.Errorf("reverse-auto intents = %d, want exactly 1:\n%s", n, raw)
			}
			// The durable direction's journal is kept: the same file, appended to in place, without a torn tail, and grown
			// by nothing or by exactly one complete line that is the direction's own result.
			if st.Torn {
				t.Errorf("the journal ends with a torn tail after the durable direction:\n%q", raw)
			}
			if now, err := os.Stat(eventsPath); err != nil || !os.SameFile(journalAt, now) {
				t.Errorf("the journal %s was replaced after the durable direction (err=%v)", eventsPath, err)
			}
			grown, ok := bytes.CutPrefix(raw, atBoundary)
			if !ok {
				t.Fatalf("the journal no longer starts with what the checkpoint found:\nfound:\n%s\nafter:\n%s", atBoundary, raw)
			}
			if len(grown) > 0 {
				if bytes.Count(grown, []byte{'\n'}) != 1 || grown[len(grown)-1] != '\n' {
					t.Errorf("appended %q after the durable direction, want nothing or one complete line:\n%s", grown, raw)
				} else if e := rsmParseEvents(t, grown); len(e) != 1 || e[0].Action != "done" || e[0].Op != "reverse-auto" {
					t.Errorf("appended %q after the durable direction, want at most the direction's own result:\n%s", grown, raw)
				}
			}
			rel, err := filepath.Rel(f.root, eventsPath)
			if err != nil {
				t.Fatal(err)
			}
			after := rsmTree(t, f.root)
			delete(after, rel)
			delete(h.boundary, rel)
			if diff := gocmp.Diff(h.boundary, after); diff != "" {
				t.Errorf("inventory other than the journal changed after the durable direction (-boundary +after):\n%s", diff)
			}
		})
	}
}

// rgpRollback is rgpRun for an explicit rollback: Rollback with the home's own options under script, observe
// receiving every checkpoint, within a deadline of its own, and the refusal sink h.refusal zeroed first.
func rgpRollback(t *testing.T, h *rsmHome, script []rsmObs, observe migrate.EffectObserver) (int, string, string) {
	t.Helper()
	h.rt.rerun(script)
	h.refusal = migrate.Refusal{}
	ctx, cancel := context.WithTimeout(migrate.WithRefusal(h.ctx, &h.refusal), rsmRealCap)
	defer cancel()
	var out, errOut bytes.Buffer
	code := migrate.Rollback(ctx, h.f.opts, h.f.effects().WithEffectObserver(observe), &out, &errOut)
	h.rt.watch = false
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Errorf("real-time cap: the rollback was still running after %s; its context was cancelled", rsmRealCap)
	}
	if h.rt.capped != "" {
		t.Error(h.rt.capped)
	}
	return code, out.String(), errOut.String()
}

// TestRecoverySkippedStartReversal pins an explicit reversal that has begun without any stop: over an open start
// whose port reads empty, the start is skipped and nothing is stopped, and over a keep-stopped open commit with no
// generation the commit is skipped. Each record that follows needs fresh evidence after its last blocking checkpoint:
// the rollback terminal intent and its result need an empty port proved after their prepared and effect checkpoints,
// and the commit's skip needs the evidence proved after the commit's effect checkpoint. Adverse or unresolved
// evidence found there is refused with only its typed refusal; the affected record is not appended, nothing is
// stopped, and every earlier result, restore and image is kept. Once a restore of the skipped reversal is open, an
// owner of the skipped generation is no reason to stop anything: the rerun is refused at that restore's boundary.
func TestRecoverySkippedStartReversal(t *testing.T) {
	tests := map[string]struct {
		point rsmPoint
		// op and phase are the checkpoint at which holder starts answering every observation.
		op     string
		phase  migrate.EffectPhase
		holder rsmObs
		want   func(h *rsmHome) rsmRefusal
	}{
		"error: a holder at the prepared rollback terminal checkpoint prevents its intent": {
			point:  rsmPoint{mode: "start", kind: rsmStartI},
			op:     "rolled-back",
			phase:  migrate.PhasePrepared,
			holder: rsmObs{state: "foreign"},
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalForeignHolder, ExpectedGeneration: h.gen},
					stderr: rsmRefused("the gateway port is held by a foreign process; stop it outside migration"),
				}
			},
		},
		"error: unresolved ownership at the rollback terminal effect checkpoint leaves its intent open": {
			point:  rsmPoint{mode: "start", kind: rsmStartI},
			op:     "rolled-back",
			phase:  migrate.PhaseEffectDone,
			holder: rsmObs{state: "unknown"},
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalProbeFailed, ExpectedGeneration: h.gen},
					cause:  rsmCause{text: "holder identity could not be established"},
					stderr: rsmRefused("could not observe the gateway: holder identity could not be established; retry after resolving that cause"),
				}
			},
		},
		"error: adverse evidence after reversal admission prevents skipping an open commit": {
			point:  rsmPoint{mode: "keep-stopped", kind: rsmCommitI},
			op:     "commit",
			phase:  migrate.PhaseEffectDone,
			holder: rsmObs{state: "foreign"},
			want: func(*rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalForeignHolder},
					stderr: rsmRefused("the gateway port is held by a foreign process; stop it outside migration"),
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := rsmBuild(t, tt.point)
			code, stdout, stderr := rgpRollback(t, h, []rsmObs{{state: "absent"}}, rgpAt(tt.op, 0, tt.phase, func() {
				events, _, raw := h.rsmFinalEvents(t)
				// The reversal has begun without any stop: its direction is durable, and an open start was skipped
				// with its generation while the port read empty.
				if rsmCount(events, "intent", "reverse") != 1 || rsmCount(events, "done", "reverse") != 1 || rsmCount(events, "intent", "stop") != 0 {
					t.Fatalf("fixture: the journal at the %s %s checkpoint is not a durable explicit reversal with no stop:\n%s", tt.op, tt.phase, raw)
				}
				if h.gen != "" && slices.IndexFunc(events, func(e rsmEvent) bool { return e.Op == "skip" && e.Generation != nil && *e.Generation == h.gen }) < 0 {
					t.Fatalf("fixture: the journal at the %s %s checkpoint has not skipped the start of %q:\n%s", tt.op, tt.phase, h.gen, raw)
				}
				// At the terminal checkpoints every restore is done: each item is back at its before image.
				for _, it := range h.items {
					if got := rsmImageAt(t, it.Target); tt.op == "rolled-back" && !rsmSameImage(got, it.Before) {
						t.Fatalf("fixture: item %d (%s) at the %s %s checkpoint is %+v, want its restored before image %+v", it.ID, it.Role, tt.op, tt.phase, got, it.Before)
					}
				}
				h.rt.world, h.rt.worldNext = []rsmObs{tt.holder}, 0
				h.rsmMarkBoundary(t)
			}))
			t.Logf("status %d, stdout %q, stderr %q, refusal %+v", code, stdout, stderr, h.refusal)
			h.rsmCheckLateRefusal(t, code, stdout, stderr, tt.want(h))
			if len(h.f.startCalls) != 0 || len(h.f.stopCalls) != 0 {
				t.Errorf("Start calls %v and Stop calls %v, want none: a skipped start carries no stop authority and a rollback never launches", h.f.startCalls, h.f.stopCalls)
			}
			events, _, raw := h.rsmFinalEvents(t)
			last := events[len(events)-1]
			intents, results := rsmCount(events, "intent", "rolled-back"), rsmCount(events, "done", "rolled-back")
			switch {
			case tt.op == "commit":
				if last.Action != "done" || last.Op != "reverse" || rsmCount(events, "intent", "commit") != 1 || rsmCount(events, "done", "skip") != 0 || rsmCount(events, "intent", "restore") != 0 || intents+results != 0 {
					t.Errorf("the journal ends with %+v, want the open commit beneath the durable reverse pair, with no skip, restore or terminal record:\n%s", last, raw)
				}
			case tt.phase == migrate.PhasePrepared:
				if intents+results != 0 {
					t.Errorf("rollback terminal intents %d and results %d, want none:\n%s", intents, results, raw)
				}
			default:
				if last.Action != "intent" || last.Op != "rolled-back" || intents != 1 || results != 0 {
					t.Errorf("the journal ends with %+v with %d terminal intents and %d results, want the one terminal intent left open:\n%s", last, intents, results, raw)
				}
			}
		})
	}
	t.Run("error: the same generation before an open restore does not authorize an optional stop", rgpSkippedStartOpenRestore)
}

// rgpPlan is a restore plan in the engine's field order, so that a plan decoded and encoded again is the same bytes
// and a row can change exactly one field of a durable plan.
type rgpPlan struct {
	Result string    `json:"result"`
	Input  *rbrImage `json:"input"`
	Output *rbrImage `json:"output"`
	Target string    `json:"target"`
	Link   *string   `json:"link"`
}

func rgpEncodePlan(t *testing.T, plan rgpPlan) []byte {
	t.Helper()
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("fixture: encode restore plan %+v: %v", plan, err)
	}
	return append(raw, '\n')
}

// rgpOpenLauncherRestore cuts the complete explicit rollback of a keep-stopped home right after the durable restore
// intent of the launcher: every later item restored, the launcher at the image which names ("after" for the
// restore's input, "before" for its output), and that restore's plan and payload as the rollback wrote them. The
// prefix is calibrated before it is returned: the intent records the launcher's after image as its input and its
// before image as its output, the plan is exact with the same images, the launcher's target and no link, and it
// encodes back to its own bytes, and the payload carries the output. It returns the launcher, the plan and the paths
// of the plan and the payload.
func rgpOpenLauncherRestore(t *testing.T, h *rbrHome, which string) (it rbrItem, plan rgpPlan, planPath, binPath string) {
	t.Helper()
	id := h.id(t, h.f.launcherPath)
	it = h.items[id-1]
	i := rbrFind(t, h.full, "intent", "restore", id)
	h.prune(t, uint64(i+1))
	h.stage(t, h.full[:i+1], "", map[uint64]string{id: which})
	intent := rbrParse(t, h.full[i])
	if it.Role != "launcher" || it.After.SHA256 == nil || it.Before.SHA256 == nil || intent.Pre == nil || intent.Post == nil || *intent.Pre != *it.After.SHA256 || *intent.Post != *it.Before.SHA256 {
		t.Fatalf("fixture: the launcher's restore intent %q does not restore item %+v from its after to its before image", h.full[i], it)
	}
	planPath = filepath.Join(h.jDir, "restore", fmt.Sprintf("%d.json", i+1))
	binPath = filepath.Join(h.jDir, "restore", fmt.Sprintf("%d.bin", i+1))
	raw := rsmReadInput(t, planPath)
	if err := json.Unmarshal(bytes.TrimSuffix(raw, []byte{'\n'}), &plan); err != nil {
		t.Fatalf("fixture: decode the launcher's restore plan %q: %v", raw, err)
	}
	if plan.Result != "exact" || plan.Input == nil || !plan.Input.same(it.After) || plan.Output == nil || !plan.Output.same(it.Before) || plan.Target != it.Target || plan.Link != nil {
		t.Fatalf("fixture: the launcher's restore plan %q is not the exact restore of item %+v", raw, it)
	}
	if again := rgpEncodePlan(t, plan); !bytes.Equal(again, raw) {
		t.Fatalf("fixture: the launcher's restore plan does not encode back to its own bytes:\nfile:   %q\nencode: %q", raw, again)
	}
	if got := rbrDigest(rsmReadInput(t, binPath)); got != *it.Before.SHA256 {
		t.Fatalf("fixture: the launcher's restore payload has digest %s, want its before image's %s", got, *it.Before.SHA256)
	}
	want := it.After
	if which == "before" {
		want = it.Before
	}
	if got := rsmImageAt(t, it.Target); !rsmSameImage(got, rsmImage(want)) {
		t.Fatalf("fixture: the launcher is %+v, want the staged %s image %+v", got, which, want)
	}
	return it, plan, planPath, binPath
}

// TestRecoveryRestoreIntentIntegrity pins the replay of an open restore intent: its durable plan is evidence only
// while it agrees with the item and with the intent. A plan that names another target or link binding, declares a
// result the item cannot have, an input the intent did not record, or an output under another mode, and a payload
// that no longer carries the output, is refused before anything is written, even when the target already holds the
// output: status 1, one refusal line, the journal byte for byte as staged, the complete inventory unchanged and no
// effect called. A valid plan found with a third image in place never overwrites it: the plan is superseded, the
// item is planned again from the durable evidence and the conflict recorded, with the third image kept.
func TestRecoveryRestoreIntentIntegrity(t *testing.T) {
	tests := map[string]struct {
		// at is the launcher's image when the rerun starts: "after" (its restore's input) or "before" (its output).
		at string
		// tamper changes one thing of the calibrated restore: a field of plan, which is then written back, or the
		// payload.
		tamper func(t *testing.T, h *rbrHome, it rbrItem, plan *rgpPlan, binPath string)
		// third replaces the launcher by a third regular image after staging, with the plan left valid.
		third bool
	}{
		"error: a declared preserved result for an open launcher restore is refused without a result": {
			at:     "after",
			tamper: func(_ *testing.T, _ *rbrHome, _ rbrItem, plan *rgpPlan, _ string) { plan.Result = "preserved" },
		},
		"error: a corrupt payload cannot complete an open restore already at its output": {
			at: "before",
			tamper: func(t *testing.T, _ *rbrHome, _ rbrItem, _ *rgpPlan, binPath string) {
				payload := rsmReadInput(t, binPath)
				if len(payload) == 0 {
					t.Fatalf("fixture: the launcher's restore payload %s is empty", binPath)
				}
				corrupt := slices.Clone(payload)
				corrupt[0] ^= 0xff
				rbrWriteRegular(t, binPath, corrupt, 0o600)
			},
		},
		"error: a restore plan that names a different target is refused before mutation": {
			at:     "after",
			tamper: func(_ *testing.T, h *rbrHome, _ rbrItem, plan *rgpPlan, _ string) { plan.Target = h.f.userSettings },
		},
		"error: a restore plan that declares a different link topology is refused before mutation": {
			at: "after",
			tamper: func(t *testing.T, h *rbrHome, it rbrItem, plan *rgpPlan, _ string) {
				link, err := filepath.Rel(filepath.Dir(it.Target), h.f.userSettings)
				if err != nil {
					t.Fatalf("fixture: %v", err)
				}
				plan.Link = &link
			},
		},
		"error: an open restore whose input kind contradicts its intent is refused before mutation": {
			at: "after",
			tamper: func(_ *testing.T, _ *rbrHome, _ rbrItem, plan *rgpPlan, _ string) {
				plan.Input = &rbrImage{Kind: "absent"}
			},
		},
		"error: an open restore whose output mode contradicts its image is refused before mutation": {
			at: "after",
			tamper: func(_ *testing.T, _ *rbrHome, it rbrItem, plan *rgpPlan, _ string) {
				output := *plan.Output
				output.Mode = 0o644
				if it.Before.Mode == 0o644 {
					output.Mode = 0o640
				}
				plan.Output = &output
			},
		},
		"error: an open restore whose declared input digest contradicts its intent is refused before mutation": {
			at: "after",
			tamper: func(_ *testing.T, _ *rbrHome, _ rbrItem, plan *rgpPlan, _ string) {
				input := *plan.Input
				other := rbrDigest([]byte("an input the restore intent never recorded\n"))
				input.SHA256 = &other
				plan.Input = &input
			},
		},
		"error: a valid open restore plan cannot overwrite a regular third image found on replay": {
			at:    "after",
			third: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := rbrNewHome(t, rbrKeepStoppedFull)
			it, plan, planPath, binPath := rgpOpenLauncherRestore(t, h, tt.at)
			if tt.tamper != nil {
				calibrated := plan
				tt.tamper(t, h, it, &plan, binPath)
				if plan != calibrated {
					rbrWriteRegular(t, planPath, rgpEncodePlan(t, plan), 0o600)
					var reread rgpPlan
					if err := json.Unmarshal(bytes.TrimSuffix(rsmReadInput(t, planPath), []byte{'\n'}), &reread); err != nil || !gocmp.Equal(reread, plan) {
						t.Fatalf("fixture: the written plan does not decode to the changed plan %+v: %+v, %v", plan, reread, err)
					}
				}
			}
			if tt.third {
				rbrWriteRegular(t, it.Target, rgpThird, 0o600)
			}
			world := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			res, prefix, plans, before, ok := rbrRunWith(t, h, world, false)
			if !ok {
				return
			}
			t.Logf("status %d, stdout %q, stderr %q", res.code, res.stdout, res.stderr)
			rbrAssertObserved(t, h, world, "")
			if !tt.third {
				// Refused before anything is written: one refusal line, the journal as staged, the complete
				// inventory unchanged (the launcher, the other target, the plan and the payload included).
				if res.code != 1 {
					t.Errorf("status = %d, want 1", res.code)
				}
				if res.stdout != "" {
					t.Errorf("stdout = %q, want empty", res.stdout)
				}
				if !strings.HasPrefix(res.stderr, rgpRefusalPrefix) || !strings.HasSuffix(res.stderr, ".\n") || strings.Count(res.stderr, "\n") != 1 {
					t.Errorf("stderr = %q, want exactly one refusal line", res.stderr)
				}
				if events := h.events(t); !bytes.Equal(events, prefix) {
					t.Errorf("the journal changed on a refusal:\nstaged:\n%s\nafter:\n%s", prefix, events)
				}
				if diff := gocmp.Diff(before, rbrInventory(t, h.f.root)); diff != "" {
					t.Errorf("the refusal changed the home (-staged +after):\n%s", diff)
				}
				rbrAssertNoEffects(t, h)
				return
			}
			// The valid plan is superseded, the launcher planned again from the third image it holds, and the conflict
			// recorded; the remaining restore and the terminal pair follow, and the third image is kept.
			id := it.ID
			rbrAssertRolledBack(t, h, res, prefix, plans, rbrWant{
				alts: rbrOneOf(rbrJoin(
					[]rbrStep{rbrDone("superseded", id), rbrIntent("restore", id), rbrDone("conflict", id)},
					rbrRestores(h.down(t, id)[1:]...), rbrFinish,
				)),
				conflicts: []string{it.Target},
				final:     map[string]rbrFileState{it.Target: {Exists: true, Data: string(rgpThird), Mode: 0o600}},
			})
			if strings.Contains(res.stderr, rgpRefusalPrefix) {
				t.Errorf("stderr = %q: a valid plan over a third image is a recorded conflict, not a refusal", res.stderr)
			}
			// The conflict is durable no-write evidence: the new intent repeats one digest as its pre and post image, its
			// conflict result repeats that intent's pair, and the launcher is the same entry it was, never written.
			grown := rbrSplit(h.events(t)[len(prefix):])
			if len(grown) < 3 {
				t.Fatalf("appended events %q do not plan the launcher again", grown)
			}
			intent, result := rbrParse(t, grown[1]), rbrParse(t, grown[2])
			if intent.Action != "intent" || intent.Op != "restore" || intent.Item != id || result.Action != "done" || result.Op != "conflict" || result.Item != id {
				t.Fatalf("appended events %q do not record a conflict result for the launcher's new restore intent", grown[:3])
			}
			same := func(a, b *string) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
			if !same(intent.Pre, intent.Post) || !same(result.Pre, intent.Pre) || !same(result.Post, intent.Post) {
				t.Errorf("the conflict result %s does not repeat the equal digest pair of its own intent %s", grown[2], grown[1])
			}
			rel, err := filepath.Rel(h.f.root, it.Target)
			if err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(before[rel], rbrInventory(t, h.f.root)[rel]); diff != "" {
				t.Errorf("the launcher's third image was replaced or written (-staged +after):\n%s", diff)
			}
		})
	}
}

// rgpSkippedStartOpenRestore runs the rerun of an explicit reversal that skipped its open start with the start's
// generation, stopped nothing and is interrupted with one restore intent open. The journal is the automatic reversal
// rbrHome.buildAutomatic stages, with only its direction pair made explicit, cut right after one restore intent at
// its place in reverse order. The rerun admits on an empty port and proves the port empty again at the open
// restore's boundary; an owner of the skipped generation found there carries no stop authority, since restoration
// has begun: the rerun is refused with only its refusal line, nothing is appended or signalled, and the restore
// stays open with every earlier restore and image kept.
func rgpSkippedStartOpenRestore(t *testing.T) {
	h := rbrNewHome(t, rbrHomeOptions{endState: "start", full: true, automatic: true})
	lines := slices.Clone(h.auto)
	for n, l := range lines {
		if e := rbrParse(t, l); e.Op == "reverse-auto" {
			e.Op = "reverse"
			lines[n] = rbrLine(t, e)
		}
	}
	id := h.id(t, h.f.userSettings)
	i := rbrFind(t, lines, "intent", "restore", id)
	h.prune(t, uint64(i+1))
	h.stage(t, lines[:i+1], "", map[uint64]string{id: "after"})
	// The staged reversal is explicit, skipped the start of h.gen, has no stop record, and restored exactly the items
	// after the user settings, in reverse order, before the user settings' restore intent, whose plan and payload are
	// kept.
	staged := lines[:i+1]
	var restored []uint64
	for _, l := range staged {
		e := rbrParse(t, l)
		switch {
		case e.Op == "reverse-auto" || e.Op == "stop":
			t.Fatalf("fixture: the staged reversal has a %s record:\n%s", e.Op, strings.Join(staged, "\n"))
		case e.Action == "done" && e.Op == "restore":
			restored = append(restored, e.Item)
		}
	}
	if rbrFind(t, staged, "intent", "reverse", 0) < 0 || rbrFind(t, staged, "done", "reverse", 0) < 0 {
		t.Fatalf("fixture: the staged reversal has no explicit direction pair")
	}
	if e := rbrParse(t, staged[rbrFind(t, staged, "done", "skip", 0)]); e.Generation == nil || *e.Generation != h.gen {
		t.Fatalf("fixture: the start was not skipped with its generation %q: %+v", h.gen, e)
	}
	if order := h.down(t, h.items[len(h.items)-1].ID); !slices.Equal(restored, order[:slices.Index(order, id)]) {
		t.Fatalf("fixture: restored items %v before the open restore of %d, want %v", restored, id, order[:slices.Index(order, id)])
	}
	for _, name := range []string{fmt.Sprintf("%d.json", i+1), fmt.Sprintf("%d.bin", i+1)} {
		if _, err := os.Stat(filepath.Join(h.jDir, "restore", name)); err != nil {
			t.Fatalf("fixture: the open restore's %s: %v", name, err)
		}
	}
	for _, it := range h.items {
		want := rsmImage(it.Before)
		if it.ID <= id {
			want = rsmImage(it.After)
		}
		if got := rsmImageAt(t, it.Target); !rsmSameImage(got, want) {
			t.Fatalf("fixture: item %d (%s) is %+v, want %+v", it.ID, it.Role, got, want)
		}
	}
	// The admission reads an empty port; every later observation is answered by the authenticated owner of the
	// skipped generation.
	world := rbrLateWorld(rbrMatch, h)
	// The row's own runner: the call rbrRunWith makes, with the refusal value captured.
	world.install(h)
	prefix, before := h.events(t), rbrInventory(t, h.f.root)
	var refusal migrate.Refusal
	res, ok := rbrInvoke(t, migrate.WithRefusal(t.Context(), &refusal), rbrDeadline, func(ctx context.Context, out, errOut io.Writer) int {
		return migrate.Rollback(ctx, h.f.opts, h.f.effects(), out, errOut)
	})
	if !ok {
		return
	}
	t.Logf("status %d, stdout %q, stderr %q, answers %q", res.code, res.stdout, res.stderr, world.answers)
	rbrAssertObserved(t, h, world, h.gen)
	owner := rbrAnswerLog("serving", h.rec)
	if len(world.answers) < 2 || world.answers[0] != rbrAnswerLog("absent", procinfo.Record{}) {
		t.Errorf("answers %q, want the admission answered empty and a later observation at the open restore's boundary", world.answers)
	}
	for n := range world.answers {
		if n > 0 && world.answers[n] != owner {
			t.Errorf("observation %d was answered %q, want the owner %q", n+1, world.answers[n], owner)
		}
		if world.events[n] != string(prefix) {
			t.Errorf("observation %d saw the journal changed after the admission:\n%s", n+1, world.events[n])
		}
	}
	if res.code != 1 {
		t.Errorf("status = %d, want 1", res.code)
	}
	if res.stdout != "" {
		t.Errorf("stdout = %q, want empty", res.stdout)
	}
	if !strings.HasPrefix(res.stderr, rgpRefusalPrefix) || !strings.HasSuffix(res.stderr, ".\n") || strings.Count(res.stderr, "\n") != 1 {
		t.Errorf("stderr = %q, want exactly one refusal line", res.stderr)
	}
	// One typed refusal that keeps the journal's generation. The start was skipped and nothing was stopped, so the
	// refusal claims no stop: neither the after-stop reason nor its wording.
	if refusal.Reason == "" || refusal.Reason == migrate.RefusalAfterStopLive || refusal.ExpectedGeneration != h.gen {
		t.Errorf("refusal value = %+v, want a typed reason other than %q with expected generation %s", refusal, migrate.RefusalAfterStopLive, h.gen)
	}
	if strings.Contains(strings.ToLower(res.stderr), "after stop") {
		t.Errorf("stderr %q reports a stop the journal does not record", res.stderr)
	}
	// No stop authority: nothing signalled, launched or restored, no stop record, and the restore still open.
	rbrAssertNoEffects(t, h)
	if events := h.events(t); !bytes.Equal(events, prefix) {
		t.Errorf("the journal changed on a refusal:\nstaged:\n%s\nafter:\n%s", prefix, events)
	}
	if diff := gocmp.Diff(before, rbrInventory(t, h.f.root)); diff != "" {
		t.Errorf("the refusal changed the home (-staged +after):\n%s", diff)
	}
}

// rgpNewLinkHome prepares a keep-stopped home whose project-local settings and the registered project's shared and
// local settings are one file, migrates it, and harvests a complete explicit rollback. The manifest is checked
// against the fixture before any item is used: nine items in this order, the settings sorted by path, and the three
// hard-linked settings files in one link group that shares one file before the migration and after it. leader, next
// and last are the group's members in the order the complete rollback restored them.
//
// The home's slots are the literal inventory of a two-member link group; rbrHome.targets covers the registered
// project's local settings, which no frozen shape names, as one of the fixture's other settings files.
func rgpNewLinkHome(t *testing.T) (h *rbrHome, leader, next, last rbrItem) {
	t.Helper()
	f := engTNewFixture(t, "keep-stopped")
	h = &rbrHome{f: f, slots: rbrShapes[rbrHomeOptions{endState: "keep-stopped", linkGroup: true}.shape()]}
	if err := os.MkdirAll(filepath.Dir(f.regShared), 0o700); err != nil {
		t.Fatalf("fixture: MkdirAll: %v", err)
	}
	members := []string{f.regShared, f.regLocal, f.projLocal}
	for _, p := range members[:2] {
		if err := os.Link(f.projLocal, p); err != nil {
			t.Fatalf("fixture: Link(%s, %s): %v", f.projLocal, p, err)
		}
	}
	f.snapshotSettings = []string{f.userSettings, f.projShared, f.projLocal, f.regShared, f.regLocal}
	h.pre = make(map[string]rbrFileState)
	inodes := make(map[[2]uint64][]string)
	for _, p := range h.targets() {
		state, st := rbrStateOf(t, p)
		h.pre[p] = state
		if state.Exists {
			id := [2]uint64{uint64(st.Dev), st.Ino}
			inodes[id] = append(inodes[id], p)
		}
	}
	for _, group := range inodes {
		if len(group) > 1 {
			h.links = append(h.links, group)
		}
	}
	if len(h.links) != 1 || len(h.links[0]) != 3 {
		t.Fatalf("fixture: hard-linked targets before the migration = %v, want the three settings files %v", h.links, members)
	}
	effects := f.effects()
	rbrCall(t, 0, "forward run", func(ctx context.Context, out, errOut io.Writer) int {
		return migrate.Forward(ctx, f.opts, effects, out, errOut)
	})
	var events []byte
	h.jDir, h.manifest, events, _ = engTLatestJournal(t, f.opts.StateDir)
	var m struct {
		Items []rbrItem `json:"items"`
	}
	if err := json.Unmarshal(h.manifest, &m); err != nil {
		t.Fatalf("fixture: decode manifest: %v", err)
	}
	h.items = m.Items
	want := []struct {
		role, target string
		member       bool
	}{
		{"stable", f.opts.StableBinary, false},
		{"launcher", f.launcherPath, false},
		{"updater", f.updaterPath, false},
		{"breadcrumb", f.breadPath, false},
		{"settings", f.userSettings, false},
		{"settings", f.regShared, true},
		{"settings", f.regLocal, true},
		{"settings", f.projLocal, true},
		{"marker", f.markerPath, false},
	}
	if len(h.items) != len(want) {
		t.Fatalf("fixture: manifest has %d items, want %d:\n%s", len(h.items), len(want), h.manifest)
	}
	group := h.items[5].LinkGroup
	for i, w := range want {
		it := h.items[i]
		if it.ID != uint64(i+1) || it.Role != w.role || it.Target != w.target || it.Before.same(it.After) || (it.LinkGroup != 0) != w.member || (w.member && (it.LinkGroup != group || !it.Before.same(h.items[5].Before) || !it.After.same(h.items[5].After))) {
			t.Fatalf("fixture: manifest item %d = %+v, want %s at %s with differing images, in the one link group: %t", i+1, it, w.role, w.target, w.member)
		}
	}
	rgpRequireOneFile(t, "after the forward run", members...)
	h.first = rbrSplit(events)
	rbrCall(t, 0, "complete rollback", func(ctx context.Context, out, errOut io.Writer) int {
		return migrate.Rollback(ctx, f.opts, effects, out, errOut)
	})
	_, _, full, _ := engTLatestJournal(t, f.opts.StateDir)
	h.full = rbrSplit(full)
	var order []rbrItem
	for _, l := range h.full {
		if e := rbrParse(t, l); e.Action == "intent" && e.Op == "restore" && h.items[e.Item-1].LinkGroup == group {
			order = append(order, h.items[e.Item-1])
		}
	}
	if len(order) != 3 {
		t.Fatalf("fixture: the complete rollback restored %d link-group members, want 3:\n%s", len(order), full)
	}
	rgpRequireOneFile(t, "after the complete rollback", members...)
	return h, order[0], order[1], order[2]
}

// rgpInode is the device and inode of the regular file at path.
func rgpInode(t *testing.T, path string) [2]uint64 {
	t.Helper()
	state, st := rbrStateOf(t, path)
	if !state.Exists {
		t.Fatalf("%s does not exist", path)
	}
	return [2]uint64{uint64(st.Dev), st.Ino}
}

// rgpRequireOneFile fails the row unless every path is the same regular file.
func rgpRequireOneFile(t *testing.T, when string, paths ...string) {
	t.Helper()
	for _, p := range paths[1:] {
		if rgpInode(t, p) != rgpInode(t, paths[0]) {
			t.Fatalf("fixture: %s, %s and %s are not one file", when, paths[0], p)
		}
	}
}

// rgpEditInPlace rewrites the existing file at path with data, keeping its inode and mode, as an editor that writes in
// place does.
func rgpEditInPlace(t *testing.T, path string, data []byte) {
	t.Helper()
	ino := rgpInode(t, path)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("fixture: WriteFile(%s): %v", path, err)
	}
	if rgpInode(t, path) != ino {
		t.Fatalf("fixture: editing %s in place replaced its file", path)
	}
}

// rgpRelink makes later share the file of first again, as one hard link.
func rgpRelink(t *testing.T, first, later string) {
	t.Helper()
	if err := os.Remove(later); err != nil {
		t.Fatalf("fixture: Remove(%s): %v", later, err)
	}
	if err := os.Link(first, later); err != nil {
		t.Fatalf("fixture: Link(%s, %s): %v", first, later, err)
	}
}

// rgpRollbackObserved is rbrRunWith for an explicit rollback whose checkpoints observe receives.
func rgpRollbackObserved(t *testing.T, h *rbrHome, w *rbrWorld, observe migrate.EffectObserver) (res rbrResult, prefix []byte, plans map[string]string, ok bool) {
	t.Helper()
	w.install(h)
	prefix, plans = h.events(t), h.plans(t)
	res, ok = rbrInvoke(t, t.Context(), rbrDeadline, func(ctx context.Context, out, errOut io.Writer) int {
		return migrate.Rollback(ctx, h.f.opts, h.f.effects().WithEffectObserver(observe), out, errOut)
	})
	return res, prefix, plans, ok
}

// rgpLinkConflicts is a complete rollback from item from down to the first item in which next and last are recorded
// as no-write conflicts and every other item is restored exactly, followed by the terminal pair.
func rgpLinkConflicts(t *testing.T, h *rbrHome, from uint64, next, last rbrItem) []rbrStep {
	t.Helper()
	var steps []rbrStep
	for _, id := range h.down(t, from) {
		if id == next.ID || id == last.ID {
			steps = append(steps, rbrIntent("restore", id), rbrDone("conflict", id))
			continue
		}
		steps = append(steps, rbrRestores(id)...)
	}
	return rbrJoin(steps, rbrFinish)
}

// rgpCheckLinkKept checks the topology a broken link group must keep: next and last still one file, neither linked to
// the leader.
func rgpCheckLinkKept(t *testing.T, leader, next, last rbrItem) {
	t.Helper()
	if rgpInode(t, next.Target) != rgpInode(t, last.Target) {
		t.Errorf("%s and %s no longer share one file", next.Target, last.Target)
	}
	for _, it := range []rbrItem{next, last} {
		if rgpInode(t, it.Target) == rgpInode(t, leader.Target) {
			t.Errorf("%s was linked to the leader %s", it.Target, leader.Target)
		}
	}
}

// rgpPick is the inventory entry in inv of each of paths, keyed by path: every stable metadata field and the
// content, never the access time. A path inv lacks has the zero entry.
func rgpPick(t *testing.T, h *rbrHome, inv map[string]rbrEntry, paths ...string) map[string]rbrEntry {
	t.Helper()
	out := make(map[string]rbrEntry, len(paths))
	for _, p := range paths {
		rel, err := filepath.Rel(h.f.root, p)
		if err != nil {
			t.Fatal(err)
		}
		out[p] = inv[rel]
	}
	return out
}

// rgpOpenNextRestore stages the complete rollback cut right after the durable restore intent of next: the leader
// restored, next and last at their after image as one file again, and next's valid exact restore plan and payload
// as the rollback wrote them. Then it edits the leader in place. Every part is calibrated before the edit.
func rgpOpenNextRestore(t *testing.T, h *rbrHome, leader, next, last rbrItem) {
	t.Helper()
	i := rbrFind(t, h.full, "intent", "restore", next.ID)
	if rbrFind(t, h.full, "done", "restore", leader.ID) > i {
		t.Fatalf("fixture: the leader %d is not restored before the restore intent of %d", leader.ID, next.ID)
	}
	h.prune(t, uint64(i+1))
	h.stage(t, h.full[:i+1], "", nil)
	rgpRelink(t, next.Target, last.Target)
	planPath := filepath.Join(h.jDir, "restore", fmt.Sprintf("%d.json", i+1))
	raw := rsmReadInput(t, planPath)
	var plan rgpPlan
	if err := json.Unmarshal(bytes.TrimSuffix(raw, []byte{'\n'}), &plan); err != nil {
		t.Fatalf("fixture: decode the restore plan of %d %q: %v", next.ID, raw, err)
	}
	if plan.Result != "exact" || plan.Input == nil || !plan.Input.same(next.After) || plan.Output == nil || !plan.Output.same(next.Before) || plan.Target != next.Target || plan.Link != nil {
		t.Fatalf("fixture: the restore plan of %d %q is not the exact restore of %+v", next.ID, raw, next)
	}
	if got := rbrDigest(rsmReadInput(t, filepath.Join(h.jDir, "restore", fmt.Sprintf("%d.bin", i+1)))); got != *next.Before.SHA256 {
		t.Fatalf("fixture: the restore payload of %d has digest %s, want %s", next.ID, got, *next.Before.SHA256)
	}
	if got, _ := rbrStateOf(t, leader.Target); got != h.pre[leader.Target] {
		t.Fatalf("fixture: the leader %s is %+v, want its restored image %+v", leader.Target, got, h.pre[leader.Target])
	}
	for _, it := range []rbrItem{next, last} {
		if got, _ := rbrStateOf(t, it.Target); got != rbrAfterOf(h.pre[it.Target]) {
			t.Fatalf("fixture: %s is %+v, want its after image %+v", it.Target, got, rbrAfterOf(h.pre[it.Target]))
		}
	}
	rgpRequireOneFile(t, "at the open restore", next.Target, last.Target)
	rgpEditInPlace(t, leader.Target, rgpThird)
}

// TestRecoveryRestoreLinkLeader pins the leader of a restored hard-link group of three settings files. A later member
// is linked to the restored leader only while the leader still holds the group's restored image: a leader edited by
// hand, whether during the pass that restored it or between invocations while the next member's restore is open,
// breaks the group. Neither later member is linked to it; both stay at their after image as one file, and each is
// recorded as a no-write conflict. That conflict is durable: once the leader looks usable again, the rest of the same
// pass and a rerun still keep the last member, without a second result for any member.
func TestRecoveryRestoreLinkLeader(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: editing a restored link leader blocks later members in the same pass": {run: func(t *testing.T) {
			h, leader, next, last := rgpNewLinkHome(t)
			h.prune(t, 0)
			h.stage(t, h.first, "", nil)
			rgpRelink(t, leader.Target, next.Target)
			rgpRelink(t, leader.Target, last.Target)
			rgpRequireOneFile(t, "before the rollback", leader.Target, next.Target, last.Target)
			for _, it := range h.items {
				if got := rsmImageAt(t, it.Target); !rsmSameImage(got, rsmImage(it.After)) {
					t.Fatalf("fixture: item %d (%s) before the rollback is %+v, want its after image", it.ID, it.Role, got)
				}
			}
			edited := rbrFileState{Exists: true, Data: string(rgpThird), Mode: h.pre[leader.Target].Mode}
			reached, nextDurable := false, false
			// members holds next and last as they were before either conflict; repaired holds the leader right after the
			// operator's repair, the fixture's last edit.
			var members, repaired map[string]rbrEntry
			atLeader := rgpAt("restore", leader.ID, migrate.PhaseResultDurable, func() {
				reached = true
				// The leader's restore result is durable; the untouched members are still at their after image, as one
				// file of their own.
				if got, _ := rbrStateOf(t, leader.Target); got != h.pre[leader.Target] {
					t.Fatalf("fixture: the restored leader %s is %+v, want %+v", leader.Target, got, h.pre[leader.Target])
				}
				for _, it := range []rbrItem{next, last} {
					if got, _ := rbrStateOf(t, it.Target); got != rbrAfterOf(h.pre[it.Target]) {
						t.Fatalf("fixture: %s at the leader's restore result is %+v, want its after image", it.Target, got)
					}
				}
				rgpRequireOneFile(t, "at the leader's restore result", next.Target, last.Target)
				members = rgpPick(t, h, rbrInventory(t, h.f.root), next.Target, last.Target)
				rgpEditInPlace(t, leader.Target, rgpThird)
			})
			// Once next's result is durable it must be a no-write conflict that kept the edited leader and both members
			// as they were. Then the operator puts the leader's original valid bytes back in place while the same call
			// goes on: the group's durable conflict, not the leader's look, keeps last.
			atNext := rgpAt("restore", next.ID, migrate.PhaseResultDurable, func() {
				if !reached {
					return
				}
				nextDurable = true
				all := rsmParseEvents(t, h.events(t))
				if e := all[len(all)-1]; e.Action != "done" || e.Op != "conflict" || e.Item != next.ID {
					t.Errorf("at next's durable result the journal ends with %+v, want the no-write conflict of %d", e, next.ID)
					return
				}
				if got, _ := rbrStateOf(t, leader.Target); got != edited {
					t.Errorf("at next's durable conflict the leader %s is %+v, want the edited %+v", leader.Target, got, edited)
					return
				}
				if diff := gocmp.Diff(members, rgpPick(t, h, rbrInventory(t, h.f.root), next.Target, last.Target)); diff != "" {
					t.Errorf("next's conflict wrote %s or %s (-before +at the conflict):\n%s", next.Target, last.Target, diff)
					return
				}
				rgpEditInPlace(t, leader.Target, []byte(h.pre[leader.Target].Data))
				if got, _ := rbrStateOf(t, leader.Target); got != h.pre[leader.Target] {
					t.Fatalf("fixture: the repaired leader %s is %+v, want its restored image %+v", leader.Target, got, h.pre[leader.Target])
				}
				repaired = rgpPick(t, h, rbrInventory(t, h.f.root), leader.Target)
			})
			world := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			res, prefix, plans, ok := rgpRollbackObserved(t, h, world, func(fr migrate.EffectFrame) {
				atLeader(fr)
				atNext(fr)
			})
			if !ok {
				return
			}
			t.Logf("status %d, stdout %q, stderr %q", res.code, res.stdout, res.stderr)
			if !reached {
				t.Fatalf("the rollback never made the leader's restore result durable: status %d, stderr %q", res.code, res.stderr)
			}
			if !nextDurable {
				t.Errorf("the rollback never made a result of %d durable: status %d, stderr %q", next.ID, res.code, res.stderr)
			}
			rbrAssertObserved(t, h, world, "")
			// The one call recorded last as a no-write conflict once, although the leader was valid again by then.
			rbrAssertRolledBack(t, h, res, prefix, plans, rbrWant{
				alts:            rbrOneOf(rbrJoin(rbrReverse, rgpLinkConflicts(t, h, h.items[len(h.items)-1].ID, next, last))),
				conflicts:       []string{next.Target, last.Target},
				anyRestoreCalls: true,
				final: map[string]rbrFileState{
					leader.Target: h.pre[leader.Target],
					next.Target:   rbrAfterOf(h.pre[next.Target]),
					last.Target:   rbrAfterOf(h.pre[last.Target]),
				},
			})
			rgpCheckLinkKept(t, leader, next, last)
			// Kept means the same entries: neither member was rewritten, replaced or relinked after the leader's restore,
			// and the repaired leader was not touched again.
			after := rbrInventory(t, h.f.root)
			if diff := gocmp.Diff(members, rgpPick(t, h, after, next.Target, last.Target)); members != nil && diff != "" {
				t.Errorf("the rollback wrote %s or %s after the leader's restore (-before either conflict +after):\n%s", next.Target, last.Target, diff)
			}
			if diff := gocmp.Diff(repaired, rgpPick(t, h, after, leader.Target)); repaired != nil && diff != "" {
				t.Errorf("the rollback wrote the repaired leader %s (-repaired +after):\n%s", leader.Target, diff)
			}
		}},
		"error: replaying an open link restore cannot reuse an edited leader": {run: func(t *testing.T) {
			h, leader, next, last := rgpNewLinkHome(t)
			rgpOpenNextRestore(t, h, leader, next, last)
			world := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			res, prefix, plans, staged, ok := rbrRunWith(t, h, world, false)
			if !ok {
				return
			}
			t.Logf("status %d, stdout %q, stderr %q", res.code, res.stdout, res.stderr)
			rbrAssertObserved(t, h, world, "")
			edited := rbrFileState{Exists: true, Data: string(rgpThird), Mode: h.pre[leader.Target].Mode}
			rbrAssertRolledBack(t, h, res, prefix, plans, rbrWant{
				alts:            rbrOneOf(rbrJoin([]rbrStep{rbrDone("superseded", next.ID)}, rgpLinkConflicts(t, h, next.ID, next, last))),
				conflicts:       []string{next.Target, last.Target},
				anyRestoreCalls: true,
				final: map[string]rbrFileState{
					leader.Target: edited,
					next.Target:   rbrAfterOf(h.pre[next.Target]),
					last.Target:   rbrAfterOf(h.pre[last.Target]),
				},
			})
			rgpCheckLinkKept(t, leader, next, last)
			// Kept means the same entries as staged: the edited leader, next and last were not rewritten, replaced or
			// relinked.
			kept := []string{leader.Target, next.Target, last.Target}
			if diff := gocmp.Diff(rgpPick(t, h, staged, kept...), rgpPick(t, h, rbrInventory(t, h.f.root), kept...)); diff != "" {
				t.Errorf("the replay wrote the leader, next or last (-staged +after):\n%s", diff)
			}
		}},
		"error: a durable link-group conflict survives a replan and a rerun": {run: func(t *testing.T) {
			h, leader, next, last := rgpNewLinkHome(t)
			rgpOpenNextRestore(t, h, leader, next, last)
			// The first rollback supersedes next's plan and plans it again against the edited leader; once that durable
			// result is a conflict, a holder appears, so the restore of last is refused before it has a result.
			needle := []byte(fmt.Sprintf(`"action":"done","op":"conflict","item":%d,`, next.ID))
			world := &rbrWorld{state: "absent", gate: func(events []byte) (rbrAnswer, bool) {
				return rbrAnswer{state: "foreign"}, bytes.Contains(events, needle)
			}}
			res, prefix, _, staged, ok := rbrRunWith(t, h, world, false)
			if !ok {
				return
			}
			t.Logf("first rollback: status %d, stdout %q, stderr %q", res.code, res.stdout, res.stderr)
			rbrAssertObserved(t, h, world, "")
			if res.code != 1 || res.stdout != "" {
				t.Errorf("first rollback = (%d, %q, %q), want exit 1 and empty stdout", res.code, res.stdout, res.stderr)
			}
			rbrAssertFacts(t, res.stderr, "foreign")
			if f := h.f; len(f.startCalls)+len(f.stopCalls)+len(f.installCalls)+len(f.hookCalls) != 0 {
				t.Errorf("effects called by the first rollback: Start %v, Stop %+v, Install %v, HookImage %v", f.startCalls, f.stopCalls, f.installCalls, f.hookCalls)
			}
			events := h.events(t)
			if !bytes.HasPrefix(events, prefix) {
				t.Fatalf("the first rollback rewrote the journal:\n%s", events)
			}
			if st, err := migrate.InspectJournal(h.manifest, events); err != nil || st.Torn {
				t.Errorf("the journal after the first rollback = (%+v, %v), want a valid prefix without a torn tail", st, err)
			}
			// The refusal leaves next's durable conflict and last without a result and without a terminal record. A
			// refusal at the effect boundary may already have made last's restore intent durable: then that one open
			// intent binds a no-write conflict, as any lawful plan for an untouched member of a broken group does.
			conflictNext := []rbrStep{rbrDone("superseded", next.ID), rbrIntent("restore", next.ID), rbrDone("conflict", next.ID)}
			openLast := rbrJoin(conflictNext, []rbrStep{rbrIntent("restore", last.ID)})
			got := rbrSteps(t, events[len(prefix):])
			if !gocmp.Equal(conflictNext, got) && !gocmp.Equal(openLast, got) {
				t.Fatalf("the first rollback did not supersede the plan of %d, record a durable no-write conflict for it and stop before a result of the last member (-want +got):\n%s", next.ID, gocmp.Diff(conflictNext, got))
			}
			lastOpen := len(got) == len(openLast)
			// The conflict is durable no-write evidence: the new intent repeats one digest as its pre and post image, and its
			// conflict result repeats that intent's pair.
			grown := rbrSplit(events[len(prefix):])
			intent, result := rbrParse(t, grown[1]), rbrParse(t, grown[2])
			same := func(a, b *string) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
			if !same(intent.Pre, intent.Post) || !same(result.Pre, intent.Pre) || !same(result.Post, intent.Post) {
				t.Errorf("the conflict result %s does not repeat the equal digest pair of its own intent %s", grown[2], grown[1])
			}
			var open rbrEvent
			if lastOpen {
				// The open intent repeats one digest as its pre and post image.
				if open = rbrParse(t, grown[3]); !same(open.Pre, open.Post) {
					t.Errorf("the open restore intent of %d %s does not bind a no-write conflict: its pre and post digests differ", last.ID, grown[3])
				}
				// Equal digests are not authority; the durable plan the intent references is. It must exist and its
				// header, common to every plan and receipt representation, must declare a no-write conflict bound to
				// last's target and declared link. Nothing else of its layout is read.
				type declaredItem struct {
					ID   uint64  `json:"id"`
					Link *string `json:"link"`
				}
				var declared struct {
					Items []declaredItem `json:"items"`
				}
				if err := json.Unmarshal(h.manifest, &declared); err != nil {
					t.Fatalf("fixture: decode the manifest's links: %v", err)
				}
				i := slices.IndexFunc(declared.Items, func(it declaredItem) bool { return it.ID == last.ID })
				if i < 0 {
					t.Fatalf("fixture: the manifest does not declare item %d:\n%s", last.ID, h.manifest)
				}
				planPath := filepath.Join(h.jDir, "restore", fmt.Sprintf("%d.json", open.Seq))
				var head struct {
					Result string  `json:"result"`
					Target string  `json:"target"`
					Link   *string `json:"link"`
				}
				raw, err := os.ReadFile(planPath)
				switch {
				case err != nil:
					t.Errorf("the open restore intent of %d %s has no durable plan %s: %v", last.ID, grown[3], planPath, err)
				case json.Unmarshal(bytes.TrimSuffix(raw, []byte{'\n'}), &head) != nil:
					t.Errorf("the durable plan %s of the open restore intent of %d does not decode: %q", planPath, last.ID, raw)
				default:
					if head.Result != "conflict" {
						t.Errorf("the durable plan %s of the open restore intent of %d declares result %q, want a no-write conflict: %q", planPath, last.ID, head.Result, raw)
					}
					if head.Target != last.Target {
						t.Errorf("the durable plan %s of the open restore intent of %d names target %q, want %q: %q", planPath, last.ID, head.Target, last.Target, raw)
					}
					if want := declared.Items[i].Link; !same(head.Link, want) {
						text := func(p *string) string {
							if p == nil {
								return "null"
							}
							return fmt.Sprintf("%q", *p)
						}
						t.Errorf("the durable plan %s of the open restore intent of %d declares link %s, want the manifest's %s: %q", planPath, last.ID, text(head.Link), text(want), raw)
					}
				}
			}
			// Calibrated before the rerun: the prefix above, and the leader, next and last untouched (the same entries as
			// staged), next and last at their after image, one file, neither linked to the edited leader.
			kept := []string{leader.Target, next.Target, last.Target}
			if diff := gocmp.Diff(rgpPick(t, h, staged, kept...), rgpPick(t, h, rbrInventory(t, h.f.root), kept...)); diff != "" {
				t.Errorf("the first rollback wrote the leader, next or last (-staged +after):\n%s", diff)
			}
			for _, it := range []rbrItem{next, last} {
				if got, _ := rbrStateOf(t, it.Target); got != rbrAfterOf(h.pre[it.Target]) {
					t.Errorf("%s after the first rollback is %+v, want its after image", it.Target, got)
				}
			}
			rgpCheckLinkKept(t, leader, next, last)
			if t.Failed() {
				return
			}
			// The leader looks usable again, and the port is empty.
			h.setImage(t, leader, "before")
			rerun := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			res, prefix, plans, repaired, ok := rbrRunWith(t, h, rerun, false)
			if !ok {
				return
			}
			t.Logf("rerun: status %d, stdout %q, stderr %q", res.code, res.stdout, res.stderr)
			rbrAssertObserved(t, h, rerun, "")
			// Without an open intent the rerun appends last's one conflict pair; with one, it closes that intent once with
			// its conflict result and appends no second intent.
			lastSteps := []rbrStep{rbrIntent("restore", last.ID), rbrDone("conflict", last.ID)}
			if lastOpen {
				lastSteps = []rbrStep{rbrDone("conflict", last.ID)}
			}
			rbrAssertRolledBack(t, h, res, prefix, plans, rbrWant{
				alts:            rbrOneOf(rbrJoin(lastSteps, rbrRestores(h.down(t, last.ID)[1:]...), rbrFinish)),
				conflicts:       []string{next.Target, last.Target},
				anyRestoreCalls: true,
				final: map[string]rbrFileState{
					next.Target: rbrAfterOf(h.pre[next.Target]),
					last.Target: rbrAfterOf(h.pre[last.Target]),
				},
			})
			if rerunGrown := rbrSplit(h.events(t)[len(prefix):]); lastOpen && len(rerunGrown) > 0 {
				if closed := rbrParse(t, rerunGrown[0]); !same(closed.Pre, open.Pre) || !same(closed.Post, open.Post) {
					t.Errorf("the result %s closing the open intent of %d does not repeat its digest pair", rerunGrown[0], last.ID)
				}
			}
			rgpCheckLinkKept(t, leader, next, last)
			// From the operator's repair to after the rerun the leader, next and last keep the same entries.
			if diff := gocmp.Diff(rgpPick(t, h, repaired, kept...), rgpPick(t, h, rbrInventory(t, h.f.root), kept...)); diff != "" {
				t.Errorf("the rerun wrote the leader, next or last (-after the repair +after the rerun):\n%s", diff)
			}
			all := rsmParseEvents(t, h.events(t))
			for _, it := range []rbrItem{next, last} {
				var results []string
				for _, e := range all {
					if e.Action == "done" && e.Item == it.ID && e.Op != "settings" {
						results = append(results, e.Op)
					}
				}
				want := []string{"conflict"}
				if it.ID == next.ID {
					want = []string{"superseded", "conflict"}
				}
				if diff := gocmp.Diff(want, results); diff != "" {
					t.Errorf("rollback results of %d mismatch (-want +got):\n%s", it.ID, diff)
				}
			}
		}},
	}
	for name, tt := range tests {
		t.Run(name, tt.run)
	}
}
