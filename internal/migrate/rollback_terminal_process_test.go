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

//go:build process && unix

package migrate_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// rbrChildHelper names the helper that runs one rollback call in a child.
	rbrChildHelper = "rollback-resume"
	// rbrChildDeadline bounds a child. Resuming an open rolled-back intent ends at once on a correct engine;
	// today's engine never leaves its loop over open intents there, so its child is killed with its process group
	// and reaped at this deadline.
	rbrChildDeadline = 10 * time.Second
)

// TestGatewayFixtureHelper dispatches the helpers this package's child processes run. It is the package's only
// dispatch entry: a suite that needs another helper adds its name and function to this map.
func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{rbrChildHelper: rbrChildMain})
}

// rbrWireAnswer is one observer answer as data; an error crosses as its message.
type rbrWireAnswer struct {
	State  string
	Record procinfo.Record
	Err    string
}

func rbrToWire(a rbrAnswer) rbrWireAnswer {
	w := rbrWireAnswer{State: a.state, Record: a.rec}
	if a.err != nil {
		w.Err = a.err.Error()
	}
	return w
}

func rbrFromWire(w rbrWireAnswer) rbrAnswer {
	a := rbrAnswer{state: w.State, rec: w.Record}
	if w.Err != "" {
		a.err = errors.New(w.Err)
	}
	return a
}

// rbrChildSpec is what the parent hands the child: the home, the call, the scripted answers and the steady
// observer answer.
type rbrChildSpec struct {
	Options         migrate.Options
	JournalDir      string
	Forward         bool
	Script          []rbrWireAnswer
	Steady          rbrWireAnswer
	StopTurnsAbsent bool
	Result          string
}

// rbrChildResult is what the child reports after the call returned, including the answer given to and the
// journal seen by each observation.
type rbrChildResult struct {
	Code     int
	Stdout   string
	Stderr   string
	Observed []rbrObservation
	Answers  []string
	Events   []string
	ReadErr  string
	Stops    []procinfo.Record
	Starts   []string
	Hooks    []string
	Restores []string
	Installs []string
}

// rbrChildMain runs the rollback call the spec names against the parent's home and writes what happened.
func rbrChildMain(t testing.TB, args []string) {
	if len(args) != 1 {
		t.Fatalf("want the spec path, got %q", args)
	}
	raw, err := os.ReadFile(args[0])
	if err != nil {
		t.Fatal(err)
	}
	var spec rbrChildSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	h := &rbrHome{f: &engTFixture{opts: spec.Options}, jDir: spec.JournalDir}
	steady := rbrFromWire(spec.Steady)
	w := &rbrWorld{state: steady.state, rec: steady.rec, err: steady.err, stopTurnsAbsent: spec.StopTurnsAbsent}
	for _, a := range spec.Script {
		w.script = append(w.script, rbrFromWire(a))
	}
	w.install(h)
	f := h.f
	var out, errOut bytes.Buffer
	var code int
	if spec.Forward {
		code = migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
	} else {
		code = migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
	}
	res := rbrChildResult{
		Code: code, Stdout: out.String(), Stderr: errOut.String(), Observed: w.observed, Answers: w.answers, Events: w.events,
		Stops: f.stopCalls, Starts: f.startCalls, Hooks: f.hookCalls, Restores: f.restoreCalls, Installs: f.installCalls,
	}
	if w.readErr != nil {
		res.ReadErr = w.readErr.Error()
	}
	data, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	tmp := spec.Result + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, spec.Result); err != nil {
		t.Fatal(err)
	}
}

// rbrInChild runs the call in a gatewaytest child. The child is bounded by rbrChildDeadline and killed with its
// process group and reaped when it does not finish, so nothing it started outlives the row. Scripted answers and
// the steady answer cross into the child as data; a gate or a cancellation does not.
func rbrInChild(t *testing.T, h *rbrHome, w *rbrWorld, forward bool) (rbrResult, bool) {
	t.Helper()
	if w.gate != nil || w.cancelAt > 0 {
		t.Fatalf("a child world carries scripted and steady answers only")
	}
	dir := t.TempDir()
	spec := rbrChildSpec{
		Options: h.f.opts, JournalDir: h.jDir, Forward: forward,
		Steady:          rbrToWire(rbrAnswer{state: w.state, rec: w.rec, err: w.err}),
		StopTurnsAbsent: w.stopTurnsAbsent,
		Result:          filepath.Join(dir, "result.json"),
	}
	for _, a := range w.script {
		spec.Script = append(spec.Script, rbrToWire(a))
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	specPath := filepath.Join(dir, "spec.json")
	if err := os.WriteFile(specPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	env := gatewaytest.NewEnv(engTTempDir(t), nil, nil, nil)
	cmd, err := env.HelperCommand(t, rbrChildHelper, specPath)
	if err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	// RunFixtureWithin returns only once the child exited, or was killed with its process group and reaped.
	runErr := env.RunFixtureWithin(cmd, rbrChildDeadline)
	data, readErr := os.ReadFile(spec.Result)
	switch {
	case readErr == nil:
	case errors.Is(runErr, context.DeadlineExceeded):
		t.Errorf("the engine call made no progress within %v; its child was killed with its process group and reaped:\n%s", rbrChildDeadline, log.String())
		return rbrResult{}, false
	case cmd.ProcessState == nil:
		t.Errorf("the child was rejected or never started: %v", runErr)
		return rbrResult{}, false
	default:
		t.Errorf("the child exited before reporting a result, without reaching the deadline (%v; result: %v):\n%s", runErr, readErr, log.String())
		return rbrResult{}, false
	}
	if runErr != nil {
		t.Errorf("the child failed after its call returned: %v\n%s", runErr, log.String())
	}
	var res rbrChildResult
	if err := json.Unmarshal(data, &res); err != nil {
		t.Fatal(err)
	}
	f := h.f
	f.stopCalls, f.startCalls, f.hookCalls, f.restoreCalls, f.installCalls = res.Stops, res.Starts, res.Hooks, res.Restores, res.Installs
	w.calls, w.observed, w.answers, w.events = len(res.Observed), res.Observed, res.Answers, res.Events
	if res.ReadErr != "" {
		w.readErr = errors.New(res.ReadErr)
	}
	out := rbrResult{code: res.Code, stdout: res.Stdout, stderr: res.Stderr}
	rbrAssertNoSecret(t, out)
	return out, true
}

// rbrOpenTerminalPoint is the interruption point after the rolled-back intent of a start migration's complete
// reversal and before its result (design rows 42 and 43, whose intent and effect share these bytes).
func rbrOpenTerminalPoint() rbrPoint {
	return rbrPoint{
		opts: rbrStartFull, uuid: true, cols: rbrStoppedCols,
		build: func(t *testing.T, h *rbrHome) {
			h.prune(t, uint64(len(h.full)-1))
			h.stage(t, h.full[:len(h.full)-1], "", nil)
		},
		empty: func(*testing.T, *rbrHome) [][]rbrStep {
			return rbrOneOf([]rbrStep{rbrDone("rolled-back", 0)})
		},
	}
}

// TestRollbackReplaysTerminalIntent resumes journals whose last event is the rolled-back intent: every observation
// column of that decision-table row, and reruns that close the intent once and then replay the recorded receipt.
// The rows that admit on an empty port and then see an occupied port show that closing the open intent checks the
// port again. Every engine call runs in a reaped child (rbrInChild); run these rows alone with
// -tags process -run '^TestRollbackReplaysTerminalIntent$'.
func TestRollbackReplaysTerminalIntent(t *testing.T) {
	tests := map[string]struct {
		// col selects a decision-table cell of the open rolled-back intent; late admits on an empty port and
		// answers the check before the open intent is closed with its input; otherwise opts and automatic select a
		// close-and-replay row.
		col       rbrColumn
		late      rbrColumn
		opts      rbrHomeOptions
		automatic bool
	}{
		"success: empty observed at rolled-back intent open":                                                              {col: rbrEmpty},
		"error: match observed at rolled-back intent open":                                                                {col: rbrMatch},
		"error: other observed at rolled-back intent open":                                                                {col: rbrOther},
		"error: a pending owner of another generation observed at rolled-back intent open":                                {col: rbrOtherPending},
		"error: foreign observed at rolled-back intent open":                                                              {col: rbrForeign},
		"error: pending observed at rolled-back intent open":                                                              {col: rbrPending},
		"error: error observed at rolled-back intent open":                                                                {col: rbrError},
		"error: an unidentified holder without an error observed at rolled-back intent open":                              {col: rbrUnknown},
		"error: another generation observed after the admission stops the close of an open terminal intent":               {late: rbrOther},
		"error: the journal's stopped generation observed after the admission stops the close of an open terminal intent": {late: rbrMatch},
		"success: explicit rollback of a start migration closes its open terminal intent once":                            {opts: rbrStartFull},
		"success: explicit rollback of a keep-stopped migration closes its open terminal intent":                          {opts: rbrHomeOptions{endState: "keep-stopped", full: true}},
		"error: automatic reversal closes its open terminal intent on the forward flag and reports failure": {
			opts:      rbrHomeOptions{endState: "start", full: true, automatic: true},
			automatic: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if tt.col != "" {
				rbrRunCell(t, rbrOpenTerminalPoint(), tt.col, rbrInChild)
				return
			}
			if tt.late != "" {
				p := rbrOpenTerminalPoint()
				h := rbrNewHome(t, p.opts)
				p.build(t, h)
				world := rbrLateWorld(tt.late, h)
				prefix, before := h.events(t), rbrInventory(t, h.f.root)
				res, ok := rbrInChild(t, h, world, false)
				if !ok {
					return
				}
				rbrAssertObserved(t, h, world, h.gen)
				rbrAssertLateRefusal(t, h, world, res, prefix, before, tt.late)
				return
			}
			h := rbrNewHome(t, tt.opts)
			lines := h.full
			if tt.automatic {
				lines = h.auto
			}
			if last := rbrParse(t, lines[len(lines)-1]); last.Action != "done" || last.Op != "rolled-back" {
				t.Fatalf("source journal does not end with the rolled-back result")
			}
			h.prune(t, uint64(len(lines)-1))
			h.stage(t, lines[:len(lines)-1], "", nil)
			world := &rbrWorld{state: "absent", stopTurnsAbsent: true}
			world.install(h)
			prefix, plans := h.events(t), h.plans(t)
			res, ok := rbrInChild(t, h, world, tt.automatic)
			if !ok {
				return
			}
			gen := ""
			if tt.opts.endState == "start" {
				gen = h.gen
			}
			rbrAssertObserved(t, h, world, gen)
			rbrAssertRolledBack(t, h, res, prefix, plans, rbrWant{alts: rbrOneOf([]rbrStep{rbrDone("rolled-back", 0)}), automatic: tt.automatic})
			var intents, results int
			for _, s := range rbrSteps(t, h.events(t)) {
				if s.Op == "rolled-back" && s.Action == "intent" {
					intents++
				}
				if s.Op == "rolled-back" && s.Action == "done" {
					results++
				}
			}
			if intents != 1 || results != 1 {
				t.Errorf("journal holds %d rolled-back intents and %d results, want exactly one of each", intents, results)
			}
			for i := range 2 {
				before := rbrInventory(t, h.f.root)
				rerun := &rbrWorld{state: "absent", stopTurnsAbsent: true}
				rerun.install(h)
				res, ok := rbrInChild(t, h, rerun, false)
				if !ok {
					return
				}
				if res.code != 0 {
					t.Errorf("rerun %d exit code = %d, want the recorded 0 (stderr=%q)", i+1, res.code, res.stderr)
				}
				rbrAssertInstructions(t, h, res.stdout, false)
				if rerun.calls != 0 {
					t.Errorf("rerun %d observed the runtime %d times, want none", i+1, rerun.calls)
				}
				rbrAssertNoEffects(t, h)
				if diff := gocmp.Diff(before, rbrInventory(t, h.f.root)); diff != "" {
					t.Errorf("rerun %d changed the home (-before +after):\n%s", i+1, diff)
				}
			}
		})
	}
}
