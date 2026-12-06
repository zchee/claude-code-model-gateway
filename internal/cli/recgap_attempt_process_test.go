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

//go:build process && (darwin || linux)

package cli

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	engmigrate "github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// rgcEvent is one events.jsonl line as these rows read it back.
type rgcEvent struct {
	Seq        uint64  `json:"seq"`
	Action     string  `json:"action"`
	Op         string  `json:"op"`
	Item       uint64  `json:"item"`
	Generation *string `json:"generation"`
}

// rgcJournal reads back the home's single journal after a run: its replayed state, its complete events and its raw
// bytes. A home without exactly one journal, or a journal that cannot be read, replayed or decoded, fails the row.
func rgcJournal(t *testing.T, state string) (engmigrate.JournalState, []rgcEvent, []byte) {
	t.Helper()
	root := filepath.Join(state, "migration")
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 {
		t.Fatalf("journals under %s = %v, %v; want exactly one", root, entries, err)
	}
	dir := filepath.Join(root, entries[0].Name())
	manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("read the journal's manifest: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		t.Fatalf("read the journal's events: %v", err)
	}
	st, err := engmigrate.InspectJournal(manifest, raw)
	if err != nil || st.Torn {
		t.Fatalf("the journal replays as %+v, %v; want a complete journal:\n%s", st, err, raw)
	}
	var events []rgcEvent
	for line := range bytes.Lines(raw) {
		var e rgcEvent
		if err := json.Unmarshal(bytes.TrimSuffix(line, []byte{'\n'}), &e); err != nil {
			t.Fatalf("decode the journal line %q: %v", line, err)
		}
		events = append(events, e)
	}
	return st, events, raw
}

// rgcGenerations lists the generation of every event of op with action, in journal order.
func rgcGenerations(events []rgcEvent, action, op string) []string {
	var out []string
	for _, e := range events {
		if e.Action == action && e.Op == op {
			g := ""
			if e.Generation != nil {
				g = *e.Generation
			}
			out = append(out, g)
		}
	}
	return out
}

// rgcEntry is one path of an inventory: its kind and mode bits, link count, size, content, link target, identity and
// times.
type rgcEntry struct {
	Mode  fs.FileMode
	Nlink uint64
	Size  int64
	Data  string
	Link  string
	Dev   uint64
	Ino   uint64
	Mtime int64
	Ctime int64
}

// rgcTree inventories every path under root, so that a write which leaves the same bytes still shows as a changed
// time or inode.
func rgcTree(t *testing.T, root string) map[string]rgcEntry {
	t.Helper()
	tree := make(map[string]rgcEntry)
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		var st unix.Stat_t
		if err := unix.Lstat(path, &st); err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		e := rgcEntry{Mode: info.Mode(), Nlink: uint64(st.Nlink), Size: info.Size(), Dev: uint64(st.Dev), Ino: uint64(st.Ino), Mtime: st.Mtim.Nano(), Ctime: st.Ctim.Nano()}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			if e.Link, err = os.Readlink(path); err != nil {
				return err
			}
		case info.Mode().IsRegular():
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			e.Data = string(data)
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		tree[rel] = e
		return nil
	})
	if err != nil {
		t.Fatalf("inventory %s: %v", root, err)
	}
	return tree
}

// TestMigrationLaunchAttemptUsesConfiguredAllowance runs the engine through the migrate command's own options and
// effects, with a 5000 ms drain configured and only the effects that act on the host replaced, and pins the
// allowance of one real launch attempt: launch.StartupLimit for a non-quiet start, 17 s, counted on the injected
// clock from the attempt itself. Early empty reads neither end nor restart it, and neither does an early
// authenticated pending answer. An attempt still empty once it has passed is a proved loss only after a second,
// fresh empty read before the reversal's intent is durable; adverse evidence at that recheck, or at the reversal's
// prepared checkpoint of a readiness expiry, is refused with no direction written, and unresolved evidence at the
// deadline is neither loss nor expiry. A launch made when a replay handoff expires gets its own allowance, not what
// is left of the handoff's. Nothing is launched a second time, and only the expiry of an authenticated pending
// attempt stops it: once, the owner authenticated again after the stop intent is durable, and empty before the stop
// result. Every outcome is read back from the journal: the one durable start intent names the launched generation,
// and its result, the commit or the reversal is on disk.
func TestMigrationLaunchAttemptUsesConfiguredAllowance(t *testing.T) {
	const (
		allowance  = 17 * time.Second
		pollSlack  = 2 * time.Second
		earlyEmpty = 3
		// observeCap stops a run that keeps observing on the fake clock; reaching it fails the row naming the cap.
		observeCap = 100000
	)
	tests := map[string]struct {
		// replay reruns over an open start intent, so the one launch follows the handoff's expiry.
		replay bool
		// publishAfter is when, after the launch, the attempt serves; zero never.
		publishAfter time.Duration
		// recheck, when set, is what the port answers from the read right after the attempt's first empty read at or
		// past its allowance.
		recheck string
		// pendingFrom, when set, is when, after the launch, the attempt answers as an authenticated pending start of
		// its generation; it never serves.
		pendingFrom time.Duration
		// atDeadline, when set, is what the port answers from the first read at or past the attempt's allowance.
		atDeadline string
		// atPrepared, when set, is what the port answers from the reversal's prepared checkpoint on.
		atPrepared string
		// stop is whether the run may stop the attempt; a stop leaves the port empty. Once the stop intent is durable
		// the pending owner of the attempt's generation answers as another process of that generation, so that only an
		// owner authenticated after the stop intent can be the one stopped.
		stop bool
	}{
		"error: 5000 ms drain/a fresh launch that stays empty is proved lost once its own 17 s allowance has passed": {},
		"error: 5000 ms drain/a fresh launch whose recheck at its allowance finds a foreign holder is refused without a reversal": {
			recheck: "foreign",
		},
		"success: 5000 ms drain/a fresh launch that publishes late within its 17 s allowance commits without a second launch": {
			publishAfter: 15 * time.Second,
		},
		"success: 5000 ms drain/an expired replay handoff launches once, and that launch publishes late within its own allowance": {
			replay:       true,
			publishAfter: 14 * time.Second,
		},
		"error: 5000 ms drain/an early authenticated pending answer does not restart the launch allowance": {
			pendingFrom: 8 * time.Second,
			stop:        true,
		},
		"error: 5000 ms drain/adverse evidence at readiness expiry prevents automatic reversal": {
			pendingFrom: 8 * time.Second,
			atPrepared:  "foreign",
		},
		"error: 5000 ms drain/unresolved evidence at the attempt deadline is not loss or expiry": {
			pendingFrom: 8 * time.Second,
			atDeadline:  "unknown",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), mobTLimit)
			defer cancel()
			base, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			home := filepath.Join(base, "home")
			work := filepath.Join(base, "work")
			state := filepath.Join(home, ".claude", "model-gateway")
			source := filepath.Join(base, "src-model-gateway")
			nodeCLI := filepath.Join(base, "legacy", "bin", "model-gateway.js")
			for _, dir := range []string{work, filepath.Join(state, "bin"), filepath.Dir(nodeCLI)} {
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			for path, data := range map[string]string{source: "new-go-binary\n", nodeCLI: "// legacy\n"} {
				if err := os.WriteFile(path, []byte(data), 0o700); err != nil {
					t.Fatal(err)
				}
			}

			rt := &mobTRuntime{}
			// publish is when, after the launch, the attempt serves; serving makes every launch serve at once, for
			// the setup run.
			var publish time.Duration
			serving := true
			// reversedAt and reversedIdx are the fake-clock time and the number of observations made when the
			// reversal's intent was reported durable; firstLate is the index of the first empty read at or past the
			// attempt's allowance, and recheckIdx that of the adverse answer after it. prepared is whether the
			// reversal's prepared checkpoint was reported, stopIntentIdx and stopDoneIdx the number of observations
			// made when the stop's intent was durable and its effect done, and stopIdx the number made before Stop.
			reversedAt, reversedIdx, firstLate, recheckIdx := time.Duration(-1), -1, -1, -1
			// preparedAt and preparedIdx are the fake-clock time and the number of observations made when the reversal's
			// prepared checkpoint was reported.
			preparedAt, preparedIdx := time.Duration(-1), -1
			prepared, stopIntentIdx, stopDoneIdx, stopIdx, stopAt := false, -1, -1, -1, time.Duration(-1)
			var boundary map[string]rgcEntry
			// seenRec is the record each observation answered, in the order of rt.seen.
			var seenRec, stopped []procinfo.Record
			// restarted is the pending owner of generation gen that answers once the stop intent is durable: the same
			// generation under another process.
			restarted := func(gen string) procinfo.Record {
				r := rt.record(gen)
				r.PID, r.StartToken = 5151, procinfo.StartToken("tok-"+gen+"-5151")
				return r
			}
			stops := 0
			capped := ""
			lookupEnv := map[string]string{"HOME": home, "CODEX_GATEWAY_DRAIN_TIMEOUT_MS": "5000"}
			p := Process{
				Lookup:     func(k string) (string, bool) { v, ok := lookupEnv[k]; return v, ok },
				Environ:    func() []string { return nil },
				Home:       func() (string, error) { return home, nil },
				Cwd:        func() (string, error) { return work, nil },
				Executable: func() (string, error) { return source, nil },
				ObserveMigration: func(fr engmigrate.EffectFrame) {
					rt.mu.Lock()
					defer rt.mu.Unlock()
					switch {
					case fr.Op == "reverse-auto" && fr.Phase == engmigrate.PhasePrepared && !prepared:
						prepared = true
						preparedAt, preparedIdx = rt.off-rt.entry, len(rt.seen)
						if tt.atPrepared != "" {
							boundary = rgcTree(t, base)
						}
					case fr.Op == "reverse-auto" && fr.Phase == engmigrate.PhaseIntentDurable && reversedAt < 0:
						reversedAt, reversedIdx = rt.off-rt.entry, len(rt.seen)
					case fr.Op == "stop" && fr.Phase == engmigrate.PhaseIntentDurable && stopIntentIdx < 0:
						stopIntentIdx = len(rt.seen)
					case fr.Op == "stop" && fr.Phase == engmigrate.PhaseEffectDone && stopDoneIdx < 0:
						stopDoneIdx = len(rt.seen)
					}
				},
			}
			opts := buildMigrateOptions(p)
			opts.EndState = "start"
			if opts.Home != home || opts.StateDir != state || opts.ProjectDir != work || opts.SourceBinary != source {
				t.Fatalf("fixture: the command's options are %+v, want home %s, state %s, project %s, source %s", opts, home, state, work, source)
			}

			fx := buildMigrateEffects(p, opts)
			fx.Check = func(context.Context, engmigrate.Options, string) (engmigrate.Snapshot, error) {
				return engmigrate.Snapshot{NodeCLI: nodeCLI}, nil
			}
			fx.HookImage = func(_ string, data []byte) ([]byte, error) { return data, nil }
			fx.RestoreHooks = func(_ string, cur, _, _ []byte) ([]byte, bool, error) { return cur, true, nil }
			fx.Install = func(_ context.Context, src, dst, _ string) error {
				data, err := os.ReadFile(src)
				if err != nil {
					return err
				}
				tmp := dst + ".install-tmp"
				if err := os.WriteFile(tmp, data, 0o755); err != nil {
					return err
				}
				if err := os.Chmod(tmp, 0o755); err != nil {
					return err
				}
				return os.Rename(tmp, dst)
			}
			fx.Start = func(_ context.Context, gen, _ string) error {
				rt.mu.Lock()
				defer rt.mu.Unlock()
				rt.starts = append(rt.starts, gen)
				rt.startAt = append(rt.startAt, rt.off-rt.entry)
				rt.startIdx = append(rt.startIdx, len(rt.seen))
				if serving {
					rt.started = gen
				}
				return nil
			}
			fx.Observe = func(context.Context, string, string) (string, procinfo.Record, error) {
				rt.mu.Lock()
				defer rt.mu.Unlock()
				at := rt.off - rt.entry
				if len(rt.seen) >= observeCap {
					if capped == "" {
						capped = fmt.Sprintf("observation cap: the run was still observing after %d observations and %s on the fake clock; its context was cancelled", len(rt.seen), at)
					}
					cancel()
					return "unknown", procinfo.Record{}, errors.New("observation cap reached")
				}
				late := len(rt.starts) > 0 && at-rt.startAt[0] >= allowance
				answer, rec := "absent", procinfo.Record{}
				switch {
				case len(stopped) > 0:
				case prepared && tt.atPrepared != "":
					answer = tt.atPrepared
				case rt.started != "":
					answer, rec = "serving", rt.record(rt.started)
				case len(rt.starts) > 0 && publish > 0 && at-rt.startAt[0] >= publish:
					answer, rec = "serving", rt.record(rt.starts[0])
				case tt.recheck != "" && late && firstLate >= 0:
					answer = tt.recheck
					if boundary == nil {
						boundary, recheckIdx = rgcTree(t, base), len(rt.seen)
					}
				case tt.atDeadline != "" && late:
					answer = tt.atDeadline
					if boundary == nil {
						boundary = rgcTree(t, base)
					}
				case len(rt.starts) > 0 && tt.pendingFrom > 0 && at-rt.startAt[0] >= tt.pendingFrom:
					answer, rec = "pending", rt.record(rt.starts[0])
					if stopIntentIdx >= 0 {
						rec = restarted(rt.starts[0])
					}
				}
				if answer == "absent" && late && firstLate < 0 {
					firstLate = len(rt.seen)
				}
				rt.seenAt, rt.seen, seenRec = append(rt.seenAt, at), append(rt.seen, answer), append(seenRec, rec)
				return answer, rec, nil
			}
			fx.Stop = func(_ context.Context, rec procinfo.Record) error {
				rt.mu.Lock()
				defer rt.mu.Unlock()
				stops++
				if !tt.stop {
					return errors.New("no stop is expected")
				}
				if stopIdx < 0 {
					stopIdx, stopAt = len(rt.seen), rt.off-rt.entry
				}
				stopped = append(stopped, rec)
				return nil
			}
			clocked := engmigrate.WithClock(ctx, engmigrate.Clock{Now: rt.now, Wait: rt.wait})

			var out, errOut bytes.Buffer
			journaled := ""
			if tt.replay {
				if code := engmigrate.Forward(clocked, opts, fx, &out, &errOut); code != 0 {
					t.Fatalf("setup: the first Forward = %d, stderr %q", code, errOut.String())
				}
				entries, err := os.ReadDir(filepath.Join(state, "migration"))
				if err != nil || len(entries) != 1 {
					t.Fatalf("setup: journals = %v, %v", entries, err)
				}
				eventsPath := filepath.Join(state, "migration", entries[0].Name(), "events.jsonl")
				events, err := os.ReadFile(eventsPath)
				if err != nil {
					t.Fatal(err)
				}
				lines := bytes.SplitAfter(events, []byte{'\n'})
				cut := slices.IndexFunc(lines, func(l []byte) bool { return bytes.Contains(l, []byte(`"action":"intent","op":"start"`)) })
				if cut < 0 {
					t.Fatalf("setup: no start intent in:\n%s", events)
				}
				_, after, _ := bytes.Cut(lines[cut], []byte(`"generation":"`))
				g, _, _ := bytes.Cut(after, []byte(`"`))
				journaled = string(g)
				if err := os.WriteFile(eventsPath, bytes.Join(lines[:cut+1], nil), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			rt.mu.Lock()
			rt.entry, rt.started, rt.starts, rt.startAt, rt.startIdx, rt.seenAt, rt.seen = rt.off, "", nil, nil, nil, nil, nil
			seenRec = nil
			serving, publish = false, tt.publishAfter
			rt.mu.Unlock()
			out.Reset()
			errOut.Reset()
			var refusal engmigrate.Refusal
			code := engmigrate.Forward(engmigrate.WithRefusal(clocked, &refusal), opts, fx, &out, &errOut)
			t.Logf("status %d, stdout %q, stderr %q, launches %v at %v, reversal at %v after %d observations, %d observations", code, out.String(), errOut.String(), rt.starts, rt.startAt, reversedAt, reversedIdx, len(rt.seen))
			if capped != "" {
				t.Error(capped)
			}
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Errorf("real-time cap: the row was still running after %s", mobTLimit)
			}

			// The journal, not the output, says what is durable: its one start intent names the attempt.
			st, events, raw := rgcJournal(t, state)
			intents := rgcGenerations(events, "intent", "start")
			if len(intents) != 1 || intents[0] == "" || (tt.replay && intents[0] != journaled) {
				t.Fatalf("start intents in the journal = %q, want exactly one generation (%q when the setup journaled it):\n%s", intents, journaled, raw)
			}
			gen := intents[0]
			if diff := gocmp.Diff([]string{gen}, rt.starts); diff != "" {
				t.Fatalf("launches mismatch, want exactly the one journaled attempt (-want +got):\n%s", diff)
			}
			if !tt.stop && stops != 0 {
				t.Errorf("Stop calls = %d, want none: an empty port never authorizes a stop", stops)
			}
			if tt.replay {
				if at := rt.startAt[0]; at < allowance || at > allowance+pollSlack {
					t.Errorf("launched %s after the rerun's entry, want the handoff's own %s allowance, within [%s, %s]", at, allowance, allowance, allowance+pollSlack)
				}
			}
			early := 0
			for i, s := range rt.seen[rt.startIdx[0]:] {
				if at := rt.seenAt[rt.startIdx[0]+i] - rt.startAt[0]; s == "absent" && at < 12*time.Second && (reversedAt < 0 || rt.seenAt[rt.startIdx[0]+i] < reversedAt) {
					early++
				}
			}
			if early < earlyEmpty {
				t.Errorf("empty reads in the 12 s after the launch = %d, want at least %d: the attempt was not left to publish", early, earlyEmpty)
			}
			reversals := len(rgcGenerations(events, "intent", "reverse-auto"))
			commits := len(rgcGenerations(events, "done", "commit"))
			started := rgcGenerations(events, "done", "start")

			switch {
			case tt.publishAfter > 0:
				if code != 0 || out.String() != "migration committed: start\n" || errOut.Len() != 0 {
					t.Errorf("rerun = (%d, %q, %q), want a clean commit", code, out.String(), errOut.String())
				}
				if refusal != (engmigrate.Refusal{}) {
					t.Errorf("refusal value = %+v on a commit, want none", refusal)
				}
				if diff := gocmp.Diff([]string{gen}, started); diff != "" {
					t.Errorf("start results mismatch, want one for the journaled attempt (-want +got):\n%s", diff)
				}
				if intents := len(rgcGenerations(events, "intent", "commit")); st.Phase != "committed" || intents != 1 || commits != 1 || reversals != 0 {
					t.Errorf("journal phase %q with %d commit intents, %d commit results and %d reversals, want committed by exactly one commit pair and no reversal:\n%s", st.Phase, intents, commits, reversals, raw)
				}

			case tt.recheck != "":
				if boundary == nil {
					t.Fatalf("the run never read the port again after its first empty read at the allowance: status %d, stderr %q", code, errOut.String())
				}
				want := "model-gateway: migration refused: the gateway port is held by a foreign process; stop it outside migration.\n"
				if code != 1 || out.Len() != 0 {
					t.Errorf("rerun = (%d, %q), want status 1 and empty stdout", code, out.String())
				}
				if diff := gocmp.Diff(want, errOut.String()); diff != "" {
					t.Errorf("stderr mismatch, want only the refusal (-want +got):\n%s", diff)
				}
				if wantRefusal := (engmigrate.Refusal{Reason: engmigrate.RefusalForeignHolder, ExpectedGeneration: gen}); refusal != wantRefusal {
					t.Errorf("refusal value = %+v, want %+v", refusal, wantRefusal)
				}
				// The recheck is a distinct read after the first late empty one, both within the bounded decision window
				// after the attempt's allowance; it need not be at the same instant.
				firstAt, recheckAt := rt.seenAt[firstLate]-rt.startAt[0], rt.seenAt[recheckIdx]-rt.startAt[0]
				if recheckIdx <= firstLate || firstAt > allowance+pollSlack || recheckAt > allowance+pollSlack {
					t.Errorf("the first empty read at the allowance (index %d) was %s after the launch and the adverse answer (index %d) %s, want a later read with both within [%s, %s]", firstLate, firstAt, recheckIdx, recheckAt, allowance, allowance+pollSlack)
				}
				if reversedAt >= 0 || reversals != 0 || len(started) != 0 || commits != 0 || st.Phase != "forward" || st.PendingOp != "start" {
					t.Errorf("reversal intent durable at %s; journal phase %q pending %q with %d reversals, start results %q and %d commit results; want the start intent left open with no reversal, result or commit:\n%s", reversedAt, st.Phase, st.PendingOp, reversals, started, commits, raw)
				}
				if diff := gocmp.Diff(boundary, rgcTree(t, base)); diff != "" {
					t.Errorf("inventory changed after the adverse recheck (-boundary +after):\n%s", diff)
				}

			case tt.atPrepared != "" || tt.atDeadline != "":
				if boundary == nil {
					t.Fatalf("the run never reached the boundary the row changes the world at: status %d, stderr %q", code, errOut.String())
				}
				if tt.atPrepared != "" {
					// The readiness expiry was selected from the one launch's own allowance under authenticated pending
					// evidence: a matching pending answer after the launch, the last observation before the prepared
					// checkpoint a matching pending answer at or past the allowance, and the checkpoint itself within
					// [allowance, allowance+pollSlack] of that launch.
					owner := rt.record(gen)
					pendings := 0
					for i := rt.startIdx[0]; i < preparedIdx; i++ {
						if rt.seen[i] == "pending" && seenRec[i] == owner {
							pendings++
						}
					}
					if pendings == 0 {
						t.Errorf("no authenticated pending answer of %s between the launch (observation %d) and the prepared checkpoint (observation %d): %q", gen, rt.startIdx[0], preparedIdx, rt.seen)
					}
					if i := preparedIdx - 1; preparedIdx <= rt.startIdx[0] || rt.seen[i] != "pending" || seenRec[i] != owner || rt.seenAt[i]-rt.startAt[0] < allowance {
						t.Errorf("the last observation before the prepared checkpoint (index %d) is not an authenticated pending answer of %s at or past the %s allowance: %q at %v", i, gen, allowance, rt.seen, rt.seenAt)
					}
					if at := preparedAt - rt.startAt[0]; at < allowance || at > allowance+pollSlack {
						t.Errorf("the reversal was prepared %s after the launch, want the launch's own %s allowance, within [%s, %s]", at, allowance, allowance, allowance+pollSlack)
					}
				}
				want := engmigrate.Refusal{Reason: engmigrate.RefusalForeignHolder, ExpectedGeneration: gen}
				wantStderr := "model-gateway: migration refused: the gateway port is held by a foreign process; stop it outside migration.\n"
				wantCause := ""
				if tt.atDeadline != "" {
					want.Reason, wantCause = engmigrate.RefusalProbeFailed, "holder identity could not be established"
					wantStderr = "model-gateway: migration refused: could not observe the gateway: " + wantCause + "; retry after resolving that cause.\n"
				}
				if code != 1 || out.Len() != 0 {
					t.Errorf("rerun = (%d, %q), want status 1 and empty stdout", code, out.String())
				}
				if diff := gocmp.Diff(wantStderr, errOut.String()); diff != "" {
					t.Errorf("stderr mismatch, want only the refusal with no cause line (-want +got):\n%s", diff)
				}
				got, gotCause := refusal, ""
				if got.Cause != nil {
					gotCause = got.Cause.Error()
				}
				got.Cause = nil
				if got != want || gotCause != wantCause {
					t.Errorf("refusal value = %+v with cause %q, want %+v with cause %q", got, gotCause, want, wantCause)
				}
				if reversedAt >= 0 || reversals != 0 || len(started) != 0 || commits != 0 || st.Phase != "forward" || st.PendingOp != "start" {
					t.Errorf("reversal intent durable at %s; journal phase %q pending %q with %d reversals, start results %q and %d commit results; want the start intent left open with no direction, result or commit:\n%s", reversedAt, st.Phase, st.PendingOp, reversals, started, commits, raw)
				}
				if diff := gocmp.Diff(boundary, rgcTree(t, base)); diff != "" {
					t.Errorf("inventory changed after the boundary (-boundary +after):\n%s", diff)
				}

			case tt.stop:
				wantStderr := "model-gateway: the recorded start " + gen + " could not become ready within the launch allowance.\n" + "model-gateway: migration failed; changes rolled back.\n"
				if code != 1 || out.Len() != 0 {
					t.Errorf("rerun = (%d, %q), want status 1 and empty stdout", code, out.String())
				}
				if diff := gocmp.Diff(wantStderr, errOut.String()); diff != "" {
					t.Errorf("stderr mismatch, want the readiness expiry and not a loss (-want +got):\n%s", diff)
				}
				if refusal != (engmigrate.Refusal{}) {
					t.Errorf("refusal value = %+v on a completed compensation, want none", refusal)
				}
				if st.Phase != "rolled-back" || reversals != 1 || commits != 0 || len(started) != 0 {
					t.Errorf("journal phase %q with %d reversals, %d commit results and start results %q, want rolled back by exactly one reversal with no start result and no commit:\n%s", st.Phase, reversals, commits, started, raw)
				}
				if diff := gocmp.Diff([]string{gen}, rgcGenerations(events, "intent", "stop")); diff != "" {
					t.Errorf("stop intents mismatch, want one for the journaled attempt (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff([]string{gen}, rgcGenerations(events, "done", "stop")); diff != "" {
					t.Errorf("stop results mismatch, want one for the journaled attempt (-want +got):\n%s", diff)
				}
				// The expiry is the original allowance from the launch: the early pending answer did not restart it.
				if waited := reversedAt - rt.startAt[0]; reversedAt < 0 || waited < allowance || waited > allowance+pollSlack {
					t.Errorf("the reversal intent was durable %s after the launch (at %s), want the attempt's original %s allowance, within [%s, %s]", waited, reversedAt, allowance, allowance, allowance+pollSlack)
				}
				// One stop, of the exact owner the observation right before it authenticated, at the same instant and
				// after the stop intent was durable, and an empty port read after it before the stop's result. The owner
				// sampled before the stop intent is another process by then and is never signalled.
				if diff := gocmp.Diff([]procinfo.Record{restarted(gen)}, stopped); diff != "" {
					t.Fatalf("stopped records mismatch, want once the owner authenticated after the stop intent (-want +got):\n%s", diff)
				}
				if stopIdx < 1 || stopIntentIdx < 0 || stopIdx-1 < stopIntentIdx || rt.seen[stopIdx-1] != "pending" || seenRec[stopIdx-1] != stopped[0] || rt.seenAt[stopIdx-1] != stopAt {
					t.Errorf("the stop (after %d observations, at %s) was not preceded, at the same instant, by a pending read of the stopped record made after the stop intent was durable (after %d observations)", stopIdx, stopAt, stopIntentIdx)
				}
				if stopDoneIdx < 0 || stopIdx < 0 || !slices.Contains(rt.seen[min(stopIdx, len(rt.seen)):min(max(stopDoneIdx, stopIdx), len(rt.seen))], "absent") {
					t.Errorf("no empty read between the stop (after %d observations) and its effect checkpoint (after %d): the stop result was not proved", stopIdx, stopDoneIdx)
				}

			default:
				wantStderr := "model-gateway: the recorded start " + gen + " is no longer serving.\n" + "model-gateway: migration failed; changes rolled back.\n"
				if code != 1 || out.Len() != 0 {
					t.Errorf("rerun = (%d, %q), want status 1 and empty stdout", code, out.String())
				}
				if diff := gocmp.Diff(wantStderr, errOut.String()); diff != "" {
					t.Errorf("stderr mismatch (-want +got):\n%s", diff)
				}
				if refusal != (engmigrate.Refusal{}) {
					t.Errorf("refusal value = %+v on a completed compensation, want none", refusal)
				}
				if st.Phase != "rolled-back" || reversals != 1 || commits != 0 || len(started) != 0 {
					t.Errorf("journal phase %q with %d reversals, %d commit results and start results %q, want rolled back by exactly one reversal with no start result and no commit:\n%s", st.Phase, reversals, commits, started, raw)
				}
				if waited := reversedAt - rt.startAt[0]; reversedAt < 0 || waited < allowance || waited > allowance+pollSlack {
					t.Errorf("the reversal intent was durable %s after the launch (at %s), want the attempt's own %s allowance, within [%s, %s]", waited, reversedAt, allowance, allowance, allowance+pollSlack)
				}
				// The loss needs two distinct empty reads after the launch, at or past the allowance and before the
				// reversal's intent is durable: the first and its fresh recheck, which may follow the prepared checkpoint.
				late := 0
				for i := rt.startIdx[0]; i < max(reversedIdx, 0); i++ {
					if rt.seen[i] == "absent" && rt.seenAt[i]-rt.startAt[0] >= allowance {
						late++
					}
				}
				if late < 2 {
					t.Errorf("empty reads at or past the %s allowance before the reversal intent was durable = %d, want at least 2: the first and its fresh recheck", allowance, late)
				}
			}
		})
	}
}
