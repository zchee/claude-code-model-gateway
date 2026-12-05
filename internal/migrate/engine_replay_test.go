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
	json "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

func TestRollbackConflicts(t *testing.T) {
	t.Run("success: unrelated user settings edits preserved and reported across replay", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
		}

		cur, err := os.ReadFile(f.userSettings)
		if err != nil {
			t.Fatalf("ReadFile(userSettings): %v", err)
		}
		edited := bytes.ReplaceAll(cur, []byte("solarized"), []byte("nord"))
		if err := os.WriteFile(f.userSettings, edited, 0o644); err != nil {
			t.Fatalf("WriteFile(userSettings): %v", err)
		}

		out.Reset()
		errOut.Reset()
		code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 0 {
			t.Fatalf("Rollback failed: code=%d stderr=%q", code, errOut.String())
		}
		wantOut := engTWantRollbackStdout("migration rolled back; no gateway was started.", f.opts.ProjectDir, f.oldCLI)
		if diff := gocmp.Diff(wantOut, out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		wantPreserved := "migration preserved edits: " + f.userSettings
		if !strings.Contains(errOut.String(), wantPreserved) {
			t.Errorf("stderr = %q, want %q", errOut.String(), wantPreserved)
		}
		got, err := os.ReadFile(f.userSettings)
		if err != nil {
			t.Fatalf("ReadFile(restored userSettings): %v", err)
		}
		if !bytes.Contains(got, []byte("nord")) || !bytes.Contains(got, []byte("node legacy-hook")) {
			t.Errorf("restored userSettings = %q, want preserved nord + restored hook", got)
		}

		// Terminal replay reproduces preserved-edits notice.
		out.Reset()
		errOut.Reset()
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 || !strings.Contains(errOut.String(), wantPreserved) {
			t.Errorf("terminal replay = (%d, %q), want preserved notice", code, errOut.String())
		}
	})

	t.Run("error: independently edited hook, retargeted symlink, and changed binary conflict", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		dotTarget := filepath.Join(f.root, "dotfiles", "user.json")
		otherTarget := filepath.Join(f.root, "dotfiles", "other.json")
		engTWriteFile(t, dotTarget, []byte(`{"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"node legacy-hook"}]}]}}`+"\n"), 0o644)
		engTWriteFile(t, otherTarget, []byte(`{"other":true}`+"\n"), 0o644)
		if err := os.Remove(f.userSettings); err != nil {
			t.Fatalf("Remove(userSettings): %v", err)
		}
		if err := os.Symlink(dotTarget, f.userSettings); err != nil {
			t.Fatalf("Symlink(userSettings): %v", err)
		}

		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
		}

		// Edit projLocal owned hook independently, retarget userSettings symlink, and change launcher bytes.
		customLocal := []byte(`{"keep":42,"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"custom-user-cmd"}]}]}}` + "\n")
		engTWriteFile(t, f.projLocal, customLocal, 0o640)
		if err := os.Remove(f.userSettings); err != nil {
			t.Fatalf("Remove(userSettings): %v", err)
		}
		if err := os.Symlink(otherTarget, f.userSettings); err != nil {
			t.Fatalf("Symlink(otherTarget): %v", err)
		}
		foreignLauncher := []byte("// independently replaced launcher\n")
		engTWriteFile(t, f.launcherPath, foreignLauncher, 0o600)

		out.Reset()
		errOut.Reset()
		code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 {
			t.Errorf("Rollback with conflicts = %d, want 1", code)
		}
		wantOut := engTWantRollbackStdout("migration rolled back with conflicts; no gateway was started.", f.opts.ProjectDir, f.oldCLI)
		if diff := gocmp.Diff(wantOut, out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		for _, path := range []string{f.projLocal, f.userSettings, f.launcherPath} {
			wantConflict := "migration conflict: " + path
			if !strings.Contains(errOut.String(), wantConflict) {
				t.Errorf("stderr = %q, want %q", errOut.String(), wantConflict)
			}
		}

		// All conflicted targets must remain untouched.
		if got, err := os.ReadFile(f.projLocal); err != nil || string(got) != string(customLocal) {
			t.Errorf("conflicted projLocal was modified: %q err=%v", got, err)
		}
		if link, err := os.Readlink(f.userSettings); err != nil || link != otherTarget {
			t.Errorf("retargeted symlink was altered: %q err=%v", link, err)
		}
		if got, err := os.ReadFile(otherTarget); err != nil || string(got) != `{"other":true}`+"\n" {
			t.Errorf("retargeted symlink target was modified: %q err=%v", got, err)
		}
		if got, err := os.ReadFile(f.launcherPath); err != nil || string(got) != string(foreignLauncher) {
			t.Errorf("conflicted launcher was modified: %q err=%v", got, err)
		}

		_, _, events, state := engTLatestJournal(t, f.opts.StateDir)
		if state.Phase != "rolled-back" || !bytes.Contains(events, []byte(`"op":"conflict"`)) {
			t.Errorf("journal state=%+v events=%q, want rolled-back with conflict entries", state, events)
		}

		// Terminal replay preserves conflict exit status and messages.
		out.Reset()
		errOut.Reset()
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 1 || out.String() != wantOut {
			t.Errorf("terminal conflict replay = (%d, %q)", code, out.String())
		}
	})

	t.Run("success: hard-link linkGroup topology is preserved on clean rollback", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		if err := os.MkdirAll(filepath.Dir(f.regShared), 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.Link(f.projLocal, f.regShared); err != nil {
			t.Fatalf("Link(%s, %s): %v", f.projLocal, f.regShared, err)
		}
		f.snapshotSettings = []string{f.userSettings, f.projLocal, f.regShared}

		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
		}

		out.Reset()
		errOut.Reset()
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Rollback failed: code=%d stderr=%q", code, errOut.String())
		}
		var st1, st2 unix.Stat_t
		if err := unix.Lstat(f.projLocal, &st1); err != nil {
			t.Fatalf("Lstat(projLocal): %v", err)
		}
		if err := unix.Lstat(f.regShared, &st2); err != nil {
			t.Fatalf("Lstat(regShared): %v", err)
		}
		if st1.Ino != st2.Ino || st1.Dev != st2.Dev {
			t.Errorf("hard-link group broken on rollback: (%d,%d) vs (%d,%d)", st1.Dev, st1.Ino, st2.Dev, st2.Ino)
		}
	})

	t.Run("error: broken hard-link linkGroup topology reports conflict without mutating", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		if err := os.MkdirAll(filepath.Dir(f.regShared), 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.Link(f.projLocal, f.regShared); err != nil {
			t.Fatalf("Link: %v", err)
		}
		f.snapshotSettings = []string{f.userSettings, f.projLocal, f.regShared}

		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
		}

		// Break hard-link topology by replacing regShared with an independent inode.
		afterBytes, err := os.ReadFile(f.regShared)
		if err != nil {
			t.Fatalf("ReadFile(regShared): %v", err)
		}
		if err := os.Remove(f.regShared); err != nil {
			t.Fatalf("Remove(regShared): %v", err)
		}
		engTWriteFile(t, f.regShared, afterBytes, 0o640)

		out.Reset()
		errOut.Reset()
		code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 || !strings.Contains(errOut.String(), "migration conflict: ") {
			t.Errorf("broken linkGroup rollback = (%d, %q), want conflict", code, errOut.String())
		}
	})

	t.Run("error: unknown Observe state leaves the committed journal untouched", func(t *testing.T) {
		f := engTNewFixture(t, "start")
		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward(--start) failed: code=%d stderr=%q", code, errOut.String())
		}

		f.observeState = "unknown"
		f.observeRecord = procinfo.Record{}
		f.observeErr = errors.New("process probe inconclusive")

		out.Reset()
		errOut.Reset()
		code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 {
			t.Errorf("Rollback with unknown Observe = %d, want 1", code)
		}
		if diff := gocmp.Diff("", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		if len(f.stopCalls) != 0 {
			t.Errorf("Stop called when Observe was unknown: %v", f.stopCalls)
		}
		_, _, _, state := engTLatestJournal(t, f.opts.StateDir)
		if state.Phase != "committed" {
			t.Errorf("journal phase = %q, want the committed journal unchanged by the refusal", state.Phase)
		}
	})
}

func TestRestoreIntentReplay(t *testing.T) {
	t.Run("error: operator reverse locks out Forward and automatic reverse finishes compensation", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
		}
		jDir, manifest, events, _ := engTLatestJournal(t, f.opts.StateDir)
		lines := strings.Split(strings.TrimSuffix(string(events), "\n"), "\n")
		// Drop commit done so commit intent is interrupted, then test operator reverse.
		baseEvents := strings.Join(lines[:len(lines)-1], "\n") + "\n"
		revSeq := len(lines)
		opRevIntent := fmt.Sprintf(`{"seq":%d,"action":"intent","op":"reverse","item":0,"pre":null,"post":null,"generation":null}`+"\n", revSeq)
		engTWriteFile(t, filepath.Join(jDir, "events.jsonl"), []byte(baseEvents+opRevIntent), 0o600)

		out.Reset()
		errOut.Reset()
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 1 || out.Len() != 0 || !strings.Contains(errOut.String(), "rollback in progress") {
			t.Errorf("Forward during operator reverse = (%d, %q, %q)", code, out.String(), errOut.String())
		}

		// Now switch the active reversal to reverse-auto and verify same-mode Forward compensates and exits 1.
		autoRevIntent := fmt.Sprintf(`{"seq":%d,"action":"intent","op":"reverse-auto","item":0,"pre":null,"post":null,"generation":null}`+"\n", revSeq)
		engTWriteFile(t, filepath.Join(jDir, "events.jsonl"), []byte(baseEvents+autoRevIntent), 0o600)
		if _, err := migrate.InspectJournal(manifest, []byte(baseEvents+autoRevIntent)); err != nil {
			t.Fatalf("InspectJournal(autoRevIntent): %v", err)
		}

		wrongFlag := f.opts
		wrongFlag.EndState = "start"
		out.Reset()
		errOut.Reset()
		if code := migrate.Forward(t.Context(), wrongFlag, f.effects(), &out, &errOut); code != 1 || out.Len() != 0 || !strings.Contains(errOut.String(), "rollback in progress") {
			t.Errorf("different-mode Forward during reverse-auto = (%d, %q, %q)", code, out.String(), errOut.String())
		}

		out.Reset()
		errOut.Reset()
		code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 {
			t.Errorf("same-mode Forward during reverse-auto = %d, want 1", code)
		}
		if diff := gocmp.Diff("", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		wantErrSuffix := "model-gateway: migration failed; changes rolled back.\n"
		if !strings.HasSuffix(errOut.String(), wantErrSuffix) {
			t.Errorf("stderr = %q, want suffix %q", errOut.String(), wantErrSuffix)
		}
		_, _, _, state := engTLatestJournal(t, f.opts.StateDir)
		if state.Phase != "rolled-back" {
			t.Errorf("phase after automatic compensation = %q, want rolled-back", state.Phase)
		}
	})

	t.Run("success: Rollback interrupting open commit intent skips commit and restores all items", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
		}
		jDir, manifest, events, _ := engTLatestJournal(t, f.opts.StateDir)
		lines := strings.Split(strings.TrimSuffix(string(events), "\n"), "\n")
		interrupted := strings.Join(lines[:len(lines)-1], "\n") + "\n"
		engTWriteFile(t, filepath.Join(jDir, "events.jsonl"), []byte(interrupted), 0o600)
		if st, err := migrate.InspectJournal(manifest, []byte(interrupted)); err != nil || st.PendingOp != "commit" {
			t.Fatalf("InspectJournal(open commit) = (%+v, %v)", st, err)
		}

		out.Reset()
		errOut.Reset()
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Rollback(open commit) failed: code=%d stderr=%q", code, errOut.String())
		}
		_, _, newEvents, state := engTLatestJournal(t, f.opts.StateDir)
		if state.Phase != "rolled-back" {
			t.Errorf("phase = %q, want rolled-back", state.Phase)
		}
		if !bytes.Contains(newEvents, []byte(`"action":"done","op":"skip","item":0`)) || bytes.Contains(newEvents, []byte(`"action":"done","op":"commit"`)) {
			t.Errorf("events should record skip for interrupted commit and never commit done:\n%s", newEvents)
		}
	})

	t.Run("success: open file effect resolved against post, pre, and ambiguous images", func(t *testing.T) {
		cases := map[string]struct {
			mode       string
			wantCode   int
			wantPhase  string
			wantSkip   bool
			wantPendOp string
		}{
			"success: post image already written completes effect and restores": {
				mode:      "post",
				wantCode:  0,
				wantPhase: "rolled-back",
			},
			"success: pre image still present skips effect": {
				mode:      "pre",
				wantCode:  0,
				wantPhase: "rolled-back",
				wantSkip:  true,
			},
			"error: ambiguous image refuses and keeps intent pending": {
				mode:       "ambiguous",
				wantCode:   1,
				wantPhase:  "forward",
				wantPendOp: "publish",
			},
		}
		for name, tt := range cases {
			t.Run(name, func(t *testing.T) {
				f := engTNewFixture(t, "keep-stopped")
				var out, errOut bytes.Buffer
				if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
					t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
				}
				jDir, manifest, events, _ := engTLatestJournal(t, f.opts.StateDir)
				lines := strings.Split(strings.TrimSuffix(string(events), "\n"), "\n")
				// Keep through updater intent (seq 1..5: install intent/done, launcher intent/done, updater intent).
				prefix := strings.Join(lines[:5], "\n") + "\n"
				engTWriteFile(t, filepath.Join(jDir, "events.jsonl"), []byte(prefix), 0o600)
				if st, err := migrate.InspectJournal(manifest, []byte(prefix)); err != nil || st.PendingOp != "publish" {
					t.Fatalf("InspectJournal(open publish) = (%+v, %v)", st, err)
				}
				switch tt.mode {
				case "pre":
					if err := os.Remove(f.updaterPath); err != nil {
						t.Fatalf("Remove(updater): %v", err)
					}
				case "ambiguous":
					engTWriteFile(t, f.updaterPath, []byte("ambiguous-third-content\n"), 0o600)
				}

				out.Reset()
				errOut.Reset()
				code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
				if code != tt.wantCode {
					t.Errorf("Rollback = %d, want %d (stderr=%q)", code, tt.wantCode, errOut.String())
				}
				_, _, newEvents, st := engTLatestJournal(t, f.opts.StateDir)
				if st.Phase != tt.wantPhase || st.PendingOp != tt.wantPendOp {
					t.Errorf("state = %+v, want phase=%q pending=%q", st, tt.wantPhase, tt.wantPendOp)
				}
				if tt.wantSkip && !bytes.Contains(newEvents, []byte(`"action":"done","op":"skip","item":3`)) {
					t.Errorf("expected skip done for item 3 in:\n%s", newEvents)
				}
			})
		}
	})

	t.Run("success: interrupted start intent resolves serving, free absent, dead owner, and live pending owner", func(t *testing.T) {
		cases := map[string]struct {
			obsState     string
			withRec      bool
			wantStop     int
			wantSkip     bool
			wantStopPair bool
		}{
			"success: serving proof records start done and stops": {
				obsState:     "serving",
				withRec:      true,
				wantStop:     1,
				wantStopPair: true,
			},
			"success: free claim with no owner skips start without stop pair": {
				obsState:     "absent",
				withRec:      false,
				wantStop:     0,
				wantSkip:     true,
				wantStopPair: false,
			},
			"success: dead saved owner skips start and records stop without calling Stop": {
				obsState:     "absent",
				withRec:      true,
				wantStop:     0,
				wantSkip:     true,
				wantStopPair: true,
			},
			"success: live non-ready owner skips start and calls expected Stop": {
				obsState:     "pending",
				withRec:      true,
				wantStop:     1,
				wantSkip:     true,
				wantStopPair: true,
			},
		}
		for name, tt := range cases {
			t.Run(name, func(t *testing.T) {
				f := engTNewFixture(t, "start")
				var out, errOut bytes.Buffer
				if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
					t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
				}
				savedRec := f.observeRecord
				jDir, manifest, events, _ := engTLatestJournal(t, f.opts.StateDir)
				lines := strings.Split(strings.TrimSuffix(string(events), "\n"), "\n")
				// Truncate right after the open start intent.
				startIdx := slices.IndexFunc(lines, func(l string) bool {
					return strings.Contains(l, `"action":"intent","op":"start"`)
				})
				if startIdx < 0 {
					t.Fatalf("no start intent in:\n%s", events)
				}
				prefix := strings.Join(lines[:startIdx+1], "\n") + "\n"
				engTWriteFile(t, filepath.Join(jDir, "events.jsonl"), []byte(prefix), 0o600)
				if st, err := migrate.InspectJournal(manifest, []byte(prefix)); err != nil || st.PendingOp != "start" {
					t.Fatalf("InspectJournal(open start) = (%+v, %v)", st, err)
				}

				f.stopCalls = nil
				f.observeState = tt.obsState
				if tt.withRec {
					f.observeRecord = savedRec
				} else {
					f.observeRecord = procinfo.Record{}
				}

				out.Reset()
				errOut.Reset()
				if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
					t.Fatalf("Rollback = %d, want 0 (stderr=%q)", code, errOut.String())
				}
				if len(f.stopCalls) != tt.wantStop {
					t.Errorf("Stop calls = %d, want %d", len(f.stopCalls), tt.wantStop)
				}
				_, _, newEvents, st := engTLatestJournal(t, f.opts.StateDir)
				if st.Phase != "rolled-back" {
					t.Errorf("phase = %q, want rolled-back", st.Phase)
				}
				hasSkip := bytes.Contains(newEvents, []byte(`"action":"done","op":"skip","item":0`))
				if hasSkip != tt.wantSkip {
					t.Errorf("start skip present=%t, want %t:\n%s", hasSkip, tt.wantSkip, newEvents)
				}
				hasStopPair := bytes.Contains(newEvents, []byte(`"action":"done","op":"stop"`))
				if hasStopPair != tt.wantStopPair {
					t.Errorf("stop done present=%t, want %t:\n%s", hasStopPair, tt.wantStopPair, newEvents)
				}
			})
		}
	})

	t.Run("error: non-regular FIFO, directory, and dangling symlink emit null-image conflict receipt", func(t *testing.T) {
		kinds := map[string]struct {
			plant        func(t *testing.T, path string)
			wantEntryTyp string
			wantLinkText *string
		}{
			"error: FIFO replaced target": {
				plant: func(t *testing.T, path string) {
					if err := unix.Mkfifo(path, 0o600); err != nil {
						t.Fatalf("Mkfifo: %v", err)
					}
				},
				wantEntryTyp: "fifo",
			},
			"error: directory replaced target": {
				plant: func(t *testing.T, path string) {
					if err := os.Mkdir(path, 0o700); err != nil {
						t.Fatalf("Mkdir: %v", err)
					}
				},
				wantEntryTyp: "directory",
			},
			"error: dangling symlink replaced target": {
				plant: func(t *testing.T, path string) {
					if err := os.Symlink("../missing-target", path); err != nil {
						t.Fatalf("Symlink: %v", err)
					}
				},
				wantEntryTyp: "symlink",
				wantLinkText: new("../missing-target"),
			},
		}
		for name, tt := range kinds {
			t.Run(name, func(t *testing.T) {
				f := engTNewFixture(t, "keep-stopped")
				var out, errOut bytes.Buffer
				if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
					t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
				}
				if err := os.Remove(f.launcherPath); err != nil {
					t.Fatalf("Remove(launcher): %v", err)
				}
				tt.plant(t, f.launcherPath)
				var plantedSt unix.Stat_t
				if err := unix.Lstat(f.launcherPath, &plantedSt); err != nil {
					t.Fatalf("Lstat(planted): %v", err)
				}

				out.Reset()
				errOut.Reset()
				code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
				if code != 1 {
					t.Errorf("Rollback = %d, want 1", code)
				}
				if !strings.Contains(errOut.String(), "migration conflict: "+f.launcherPath) {
					t.Errorf("stderr = %q, want conflict for %s", errOut.String(), f.launcherPath)
				}
				var afterSt unix.Stat_t
				if err := unix.Lstat(f.launcherPath, &afterSt); err != nil {
					t.Fatalf("Lstat(after): %v", err)
				}
				if afterSt.Ino != plantedSt.Ino {
					t.Errorf("planted non-regular inode changed from %d to %d", plantedSt.Ino, afterSt.Ino)
				}

				jDir, _, newEvents, st := engTLatestJournal(t, f.opts.StateDir)
				if st.Phase != "rolled-back" {
					t.Errorf("phase = %q, want rolled-back", st.Phase)
				}
				if !bytes.Contains(newEvents, []byte(`"op":"conflict","item":2,"pre":null,"post":null`)) {
					t.Errorf("expected null-image conflict event for item 2 in:\n%s", newEvents)
				}

				restoreEntries, err := os.ReadDir(filepath.Join(jDir, "restore"))
				if err != nil {
					t.Fatalf("ReadDir(restore): %v", err)
				}
				type receipt struct {
					Result    string  `json:"result"`
					Input     any     `json:"input"`
					Output    any     `json:"output"`
					Target    string  `json:"target"`
					Link      *string `json:"link"`
					EntryType string  `json:"entryType"`
					LinkText  *string `json:"linkText"`
				}
				foundReceipt := false
				for _, e := range restoreEntries {
					if !strings.HasSuffix(e.Name(), ".json") {
						continue
					}
					raw, err := os.ReadFile(filepath.Join(jDir, "restore", e.Name()))
					if err != nil {
						t.Fatalf("ReadFile(%s): %v", e.Name(), err)
					}
					var r receipt
					if err := json.Unmarshal(bytes.TrimSuffix(raw, []byte{'\n'}), &r); err == nil && r.Target == f.launcherPath {
						foundReceipt = true
						if r.Result != "conflict" || r.Input != nil || r.Output != nil || r.EntryType != tt.wantEntryTyp {
							t.Errorf("receipt = %s, want conflict/null/null/%s", raw, tt.wantEntryTyp)
						}
						if diff := gocmp.Diff(tt.wantLinkText, r.LinkText); diff != "" {
							t.Errorf("linkText mismatch (-want +got):\n%s", diff)
						}
						binPath := filepath.Join(jDir, "restore", strings.TrimSuffix(e.Name(), ".json")+".bin")
						if _, err := os.Lstat(binPath); err == nil {
							t.Errorf("unexpected .bin file for null-image conflict: %s", binPath)
						}
					}
				}
				if !foundReceipt {
					t.Errorf("no null-image conflict receipt found under %s/restore", jDir)
				}
			})
		}
	})

	t.Run("error: journal name collision across 16 candidates refuses without installed effects", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("initial Forward failed: code=%d stderr=%q", code, errOut.String())
		}
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("initial Rollback failed: code=%d stderr=%q", code, errOut.String())
		}

		// Rename the rolled-back journal far into the future so max(clock, latest+1ns) is deterministic.
		migDir := filepath.Join(f.opts.StateDir, "migration")
		dirs := engTJournalDirs(t, f.opts.StateDir)
		futureBase := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
		const layout = "20060102T150405.000000000Z"
		if err := os.Rename(filepath.Join(migDir, dirs[0]), filepath.Join(migDir, futureBase.Format(layout))); err != nil {
			t.Fatalf("Rename journal to future base: %v", err)
		}

		planted := false
		f.installCalls = nil
		f.onHookImage = func(_ string, data []byte) ([]byte, error) {
			if !planted {
				planted = true
				for i := 1; i <= 16; i++ {
					cand := futureBase.Add(time.Duration(i) * time.Nanosecond).Format(layout)
					engTWriteFile(t, filepath.Join(migDir, cand, "occupant"), []byte("busy\n"), 0o600)
				}
			}
			return engTReplaceHook(data, []byte("node legacy-hook"), []byte("go-readiness-gate")), nil
		}

		out.Reset()
		errOut.Reset()
		code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 {
			t.Errorf("Forward on 16-candidate collision = %d, want 1", code)
		}
		if diff := gocmp.Diff("", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		wantErr := "model-gateway: migration refused: journal name collision.\n"
		if diff := gocmp.Diff(wantErr, errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
		if len(f.installCalls) != 0 {
			t.Errorf("Install called despite journal name collision: %v", f.installCalls)
		}
	})

	t.Run("success: interrupted restore intent on linkGroup member preserves hard-link inode", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		if err := os.MkdirAll(filepath.Dir(f.regShared), 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.Link(f.projLocal, f.regShared); err != nil {
			t.Fatalf("Link(%s, %s): %v", f.projLocal, f.regShared, err)
		}
		f.snapshotSettings = []string{f.userSettings, f.projLocal, f.regShared}

		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
		}
		jDir, rawManifest, _, _ := engTLatestJournal(t, f.opts.StateDir)
		var manifestDoc struct {
			Items []struct {
				ID     uint64 `json:"id"`
				Target string `json:"target"`
			} `json:"items"`
		}
		if err := json.Unmarshal(rawManifest, &manifestDoc); err != nil {
			t.Fatalf("Unmarshal(manifest): %v", err)
		}
		// The rollback restores projLocal before regShared, so an interruption at projLocal's restore leaves
		// regShared with its post-migration bytes and mode: keep them to stage that state below.
		postInfo, err := os.Lstat(f.regShared)
		if err != nil {
			t.Fatalf("Lstat(regShared after Forward): %v", err)
		}
		postBytes, err := os.ReadFile(f.regShared)
		if err != nil {
			t.Fatalf("ReadFile(regShared after Forward): %v", err)
		}
		// After the link pair the rollback restores the user settings, the breadcrumb, the updater, the launcher and
		// the stable binary, in that order. None of them is opened at the cut, so each still holds the image the
		// migration left: keep its bytes and mode to stage that state below.
		type postImage struct {
			path string
			data []byte
			perm os.FileMode
		}
		var unopened []postImage
		for _, p := range []string{f.userSettings, f.breadPath, f.updaterPath, f.launcherPath, f.opts.StableBinary} {
			info, err := os.Lstat(p)
			if err != nil {
				t.Fatalf("Lstat(%s after Forward): %v", p, err)
			}
			if !info.Mode().IsRegular() {
				t.Fatalf("%s after Forward has type %v, want a regular file", p, info.Mode().Type())
			}
			data, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("ReadFile(%s after Forward): %v", p, err)
			}
			unopened = append(unopened, postImage{path: p, data: data, perm: info.Mode().Perm()})
		}
		// Run complete rollback once to obtain valid restore plans and events, then truncate right after projLocal's
		// restore intent: after the marker, the rollback restores projLocal first of the two group members.
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Rollback failed: code=%d stderr=%q", code, errOut.String())
		}
		_, _, fullEvents, _ := engTLatestJournal(t, f.opts.StateDir)
		lines := strings.Split(strings.TrimSuffix(string(fullEvents), "\n"), "\n")
		var cutIdx int
		var projID uint64
		for _, it := range manifestDoc.Items {
			if it.Target == f.projLocal {
				projID = it.ID
			}
		}
		wantNeedle := fmt.Sprintf(`"action":"intent","op":"restore","item":%d,`, projID)
		for i, line := range lines {
			if strings.Contains(line, wantNeedle) {
				cutIdx = i
				break
			}
		}
		if cutIdx == 0 {
			t.Fatalf("missing restore intent %s in:\n%s", wantNeedle, fullEvents)
		}
		// Break the link on projLocal back to an independent inode with the same bytes/mode before resuming.
		regInfo, err := os.Lstat(f.regShared)
		if err != nil {
			t.Fatalf("Lstat(regShared): %v", err)
		}
		regBytes, err := os.ReadFile(f.regShared)
		if err != nil {
			t.Fatalf("ReadFile(regShared): %v", err)
		}
		if err := os.Remove(f.projLocal); err != nil {
			t.Fatalf("Remove(projLocal): %v", err)
		}
		engTWriteFile(t, f.projLocal, regBytes, regInfo.Mode().Perm())
		// regShared, which the interrupted rollback has not opened yet, still holds its post-migration image on an
		// inode of its own. projLocal was replaced above, so this write does not reach it through a link.
		engTWriteFile(t, f.regShared, postBytes, postInfo.Mode().Perm())
		// The full rollback restored the unopened targets; put each back to the migration's image on a new inode.
		// The breadcrumb and the updater, which the migration created, are absent after the full rollback.
		for _, img := range unopened {
			if err := os.Remove(img.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("Remove(%s): %v", img.path, err)
			}
			engTWriteFile(t, img.path, img.data, img.perm)
		}

		interrupted := engTTruncateRestoreAtIntent(t, jDir, lines, cutIdx)
		_ = interrupted

		out.Reset()
		errOut.Reset()
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("resumed Rollback failed: code=%d stderr=%q", code, errOut.String())
		}
		var st1, st2 unix.Stat_t
		if err := unix.Lstat(f.projLocal, &st1); err != nil {
			t.Fatalf("Lstat(projLocal): %v", err)
		}
		if err := unix.Lstat(f.regShared, &st2); err != nil {
			t.Fatalf("Lstat(regShared): %v", err)
		}
		if st1.Ino != st2.Ino || st1.Dev != st2.Dev {
			t.Errorf("resumed open restore broke hard-link group: (%d,%d) vs (%d,%d)", st1.Dev, st1.Ino, st2.Dev, st2.Ino)
		}
	})

	t.Run("error: interrupted restore intent supersedes to conflict when entry becomes unexpected symlink", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
		}
		jDir, manifest, _, _ := engTLatestJournal(t, f.opts.StateDir)
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Rollback failed: code=%d stderr=%q", code, errOut.String())
		}
		_, _, fullEvents, _ := engTLatestJournal(t, f.opts.StateDir)
		lines := strings.Split(strings.TrimSuffix(string(fullEvents), "\n"), "\n")
		var cutIdx int
		for i, line := range lines {
			if strings.Contains(line, `"action":"intent","op":"restore","item":2,`) {
				cutIdx = i
				break
			}
		}
		if cutIdx == 0 {
			t.Fatalf("missing item 2 restore intent in:\n%s", fullEvents)
		}
		if err := os.Remove(f.launcherPath); err != nil {
			t.Fatalf("Remove(launcher): %v", err)
		}
		if err := os.Symlink("../outside-target", f.launcherPath); err != nil {
			t.Fatalf("Symlink(launcher): %v", err)
		}
		interrupted := engTTruncateRestoreAtIntent(t, jDir, lines, cutIdx)
		if _, err := migrate.InspectJournal(manifest, interrupted); err != nil {
			t.Fatalf("InspectJournal(truncated): %v", err)
		}

		out.Reset()
		errOut.Reset()
		code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 || !strings.Contains(errOut.String(), "migration conflict: "+f.launcherPath) {
			t.Errorf("resumed Rollback = (%d, %q), want conflict for %s", code, errOut.String(), f.launcherPath)
		}
		var st unix.Stat_t
		if err := unix.Lstat(f.launcherPath, &st); err != nil {
			t.Fatalf("Lstat(launcher): %v", err)
		}
		if uint32(st.Mode)&unix.S_IFMT != unix.S_IFLNK {
			t.Errorf("launcher entry mode = %#o, want symlink preserved untouched", st.Mode)
		}
	})
}

func engTTruncateRestoreAtIntent(t *testing.T, jDir string, lines []string, cutIdx int) []byte {
	t.Helper()
	var ev struct {
		Seq uint64 `json:"seq"`
	}
	if err := json.Unmarshal([]byte(lines[cutIdx]), &ev); err != nil {
		t.Fatalf("Unmarshal(cut line %q): %v", lines[cutIdx], err)
	}
	restoreDir := filepath.Join(jDir, "restore")
	entries, err := os.ReadDir(restoreDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", restoreDir, err)
	}
	for _, entry := range entries {
		base, _, _ := strings.Cut(entry.Name(), ".")
		if seq, err := strconv.ParseUint(base, 10, 64); err == nil && seq > ev.Seq {
			if err := os.Remove(filepath.Join(restoreDir, entry.Name())); err != nil {
				t.Fatalf("Remove(%s): %v", entry.Name(), err)
			}
		}
	}
	interrupted := []byte(strings.Join(lines[:cutIdx+1], "\n") + "\n")
	engTWriteFile(t, filepath.Join(jDir, "events.jsonl"), interrupted, 0o600)
	return interrupted
}

func TestForwardOpenStartUnresolvedIdentityLeavesJournalUnchanged(t *testing.T) {
	cases := map[string]struct {
		obsState string
		obsGen   string
		obsErr   error
	}{
		"error: foreign listener leaves open start journal byte-identical": {
			obsState: "foreign",
		},
		"error: unknown listener leaves open start journal byte-identical": {
			obsState: "unknown",
		},
		"error: observe error leaves open start journal byte-identical": {
			obsState: "unknown",
			obsErr:   errors.New("process probe inconclusive"),
		},
		"error: serving different generation leaves open start journal byte-identical": {
			obsState: "serving",
			obsGen:   "different-generation",
		},
	}

	for name, tt := range cases {
		t.Run(name, func(t *testing.T) {
			f := engTNewFixture(t, "start")
			var out, errOut bytes.Buffer
			if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
				t.Fatalf("Forward failed: code=%d stderr=%q", code, errOut.String())
			}
			jDir, manifest, events, _ := engTLatestJournal(t, f.opts.StateDir)
			lines := strings.Split(strings.TrimSuffix(string(events), "\n"), "\n")
			startIdx := slices.IndexFunc(lines, func(l string) bool {
				return strings.Contains(l, `"action":"intent","op":"start"`)
			})
			if startIdx < 0 {
				t.Fatalf("no start intent in:\n%s", events)
			}
			prefix := []byte(strings.Join(lines[:startIdx+1], "\n") + "\n")
			eventsPath := filepath.Join(jDir, "events.jsonl")
			engTWriteFile(t, eventsPath, prefix, 0o600)
			if st, err := migrate.InspectJournal(manifest, prefix); err != nil || st.Phase != "forward" || st.PendingOp != "start" {
				t.Fatalf("InspectJournal(open start) = (%+v, %v)", st, err)
			}

			f.startCalls = nil
			f.stopCalls = nil
			f.observeState = tt.obsState
			f.observeErr = tt.obsErr
			if tt.obsGen != "" {
				f.observeRecord.Generation = tt.obsGen
			} else {
				f.observeRecord = procinfo.Record{}
			}

			out.Reset()
			errOut.Reset()
			code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
			if code != 1 {
				t.Errorf("Forward = %d, want 1", code)
			}
			if diff := gocmp.Diff("", out.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			wantErr := "model-gateway: migration refused: launch identity unresolved.\n"
			if diff := gocmp.Diff(wantErr, errOut.String()); diff != "" {
				t.Errorf("stderr mismatch (-want +got):\n%s", diff)
			}
			if len(f.startCalls) != 0 {
				t.Errorf("Start called on unresolved identity: %v", f.startCalls)
			}
			if len(f.stopCalls) != 0 {
				t.Errorf("Stop called on unresolved identity: %v", f.stopCalls)
			}

			_, afterManifest, afterEvents, st := engTLatestJournal(t, f.opts.StateDir)
			if !bytes.Equal(afterManifest, manifest) {
				t.Errorf("manifest.json mutated:\nbefore: %s\nafter:  %s", manifest, afterManifest)
			}
			if !bytes.Equal(afterEvents, prefix) {
				t.Errorf("events.jsonl mutated:\nbefore:\n%s\nafter:\n%s", prefix, afterEvents)
			}
			if st.Phase != "forward" || st.PendingOp != "start" {
				t.Errorf("journal state = %+v, want forward with pending start", st)
			}
		})
	}
}
