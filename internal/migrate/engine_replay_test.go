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
	"cmp"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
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
	errInconclusive := errors.New("process probe inconclusive")
	cases := map[string]struct {
		obsState string
		obsGen   string
		obsErr   error
		// want is the refusal of the rerun, given the generation the open start intent records.
		want func(gen string) rsmRefusal
	}{
		"error: foreign listener leaves open start journal byte-identical": {
			obsState: "foreign",
			want: func(gen string) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalForeignHolder, ExpectedGeneration: gen},
					stderr: rsmRefused("the gateway port is held by a foreign process; stop it outside migration"),
				}
			},
		},
		"error: unknown listener leaves open start journal byte-identical": {
			obsState: "unknown",
			want: func(gen string) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalProbeFailed, ExpectedGeneration: gen},
					cause:  rsmCause{text: "holder identity could not be established"},
					stderr: rsmRefused("could not observe the gateway: holder identity could not be established; retry after resolving that cause"),
				}
			},
		},
		"error: observe error leaves open start journal byte-identical": {
			obsState: "unknown",
			obsErr:   errInconclusive,
			want: func(gen string) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalProbeFailed, ExpectedGeneration: gen},
					cause:  rsmCause{is: errInconclusive},
					stderr: rsmRefused("could not observe the gateway: process probe inconclusive; retry after resolving that cause"),
				}
			},
		},
		"error: serving different generation leaves open start journal byte-identical": {
			obsState: "serving",
			obsGen:   "different-generation",
			want: func(gen string) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: gen, ObservedGeneration: "different-generation"},
					stderr: rsmRefused("the supervisor record names another generation: expected generation " + gen + "; observed generation different-generation; the listener was left untouched"),
				}
			},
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

			var intent struct {
				Generation string `json:"generation"`
			}
			if err := json.Unmarshal([]byte(lines[startIdx]), &intent); err != nil || intent.Generation == "" {
				t.Fatalf("read the journaled generation from %q: %v", lines[startIdx], err)
			}
			want := tt.want(intent.Generation)

			out.Reset()
			errOut.Reset()
			var got migrate.Refusal
			code := migrate.Forward(migrate.WithRefusal(t.Context(), &got), f.opts, f.effects(), &out, &errOut)
			rsmCheckStreams(t, code, out.String(), errOut.String(), want.stderr)
			rsmCheckValue(t, got, want.value, want.cause)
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

// rsmAction is the terminal action the forward rows of the resume decision table select for one cell.
type rsmAction string

const (
	rsmContinue rsmAction = "continues to commit"
	rsmLaunch   rsmAction = "launches once with the journaled generation"
	rsmAdopt    rsmAction = "adopts the journaled generation"
	rsmCommit   rsmAction = "commits on current proof"
	rsmLost     rsmAction = "rolls back the lost start"
	rsmRefuse   rsmAction = "refuses without mutation"
	rsmReceipt  rsmAction = "reports the receipt without probing"
)

// rsmCell is one cell of the decision table: the action and the reason family after the colon.
type rsmCell struct {
	act    rsmAction
	family string
}

// rsmColumns are the observation columns of the decision table, in its order.
var rsmColumns = []migrate.ObservationCategory{
	migrate.ObservationEmpty,
	migrate.ObservationMatch,
	migrate.ObservationOther,
	migrate.ObservationForeign,
	migrate.ObservationPending,
	migrate.ObservationError,
}

// The forward rows of the decision table, transcribed cell for cell in column order (Empty, Match, Other, Foreign,
// Pending, Error). In the Empty cell of an open start intent or effect the rerun re-observes the port for the launch
// allowance and then launches once with the journaled generation.
var (
	rsmRowFresh     = [6]rsmCell{{rsmContinue, "prepare"}, {rsmRefuse, "pre-start"}, {rsmRefuse, "other"}, {rsmRefuse, "foreign"}, {rsmRefuse, "pre-start"}, {rsmRefuse, "probe"}}
	rsmRowNext      = [6]rsmCell{{rsmContinue, "next"}, {rsmRefuse, "pre-start"}, {rsmRefuse, "other"}, {rsmRefuse, "foreign"}, {rsmRefuse, "pre-start"}, {rsmRefuse, "probe"}}
	rsmRowFile      = [6]rsmCell{{rsmContinue, "file"}, {rsmRefuse, "pre-start"}, {rsmRefuse, "other"}, {rsmRefuse, "foreign"}, {rsmRefuse, "pre-start"}, {rsmRefuse, "probe"}}
	rsmRowStartOpen = [6]rsmCell{{rsmLaunch, "launch"}, {rsmAdopt, "adopt"}, {rsmRefuse, "other"}, {rsmRefuse, "foreign"}, {rsmAdopt, "wait"}, {rsmRefuse, "probe"}}
	rsmRowStarted   = [6]rsmCell{{rsmLost, "lost"}, {rsmCommit, "commit"}, {rsmRefuse, "other"}, {rsmRefuse, "foreign"}, {rsmCommit, "wait-commit"}, {rsmRefuse, "probe"}}
	rsmRowStopped   = [6]rsmCell{{rsmContinue, "empty-commit"}, {rsmRefuse, "pre-start"}, {rsmRefuse, "other"}, {rsmRefuse, "foreign"}, {rsmRefuse, "pre-start"}, {rsmRefuse, "probe"}}
	rsmRowReceipt   = [6]rsmCell{{rsmReceipt, "receipt"}, {rsmReceipt, "receipt"}, {rsmReceipt, "receipt"}, {rsmReceipt, "receipt"}, {rsmReceipt, "receipt"}, {rsmReceipt, "receipt"}}
)

// rsmOracle is the decision-table row of point p.
func rsmOracle(p rsmPoint) [6]rsmCell {
	switch p.kind {
	case rsmFresh:
		return rsmRowFresh
	case rsmNoEvents:
		return rsmRowNext
	case rsmAtItem:
		if p.phase == 'D' {
			return rsmRowNext
		}
		return rsmRowFile
	case rsmStartI, rsmStartE:
		return rsmRowStartOpen
	case rsmStartD:
		return rsmRowStarted
	case rsmCommitI, rsmCommitE:
		if p.mode == "start" {
			return rsmRowStarted
		}
		return rsmRowStopped
	case rsmCommitD:
		return rsmRowReceipt
	}
	panic("unknown point kind " + string(p.kind))
}

// rsmColumnRefusal is the refusal of a cell that refuses, resolved from the observation column the cell scripts
// (rsmScript) and the generation the home's journal records, h.gen, never from the classifier. Every refusal carries
// h.gen as its expected generation, printed or not, and empty when the journal records none:
//   - foreign: the foreign holder;
//   - error: the scripted cause errRsmCause, kept as the cause and printed as the safe cause;
//   - other: with a journaled generation, the supervisor record of rsmOtherGeneration; without one, that record is an
//     authenticated live supervisor at the gate that needs an empty port and no live migration supervisor;
//   - match (scripted only without a journaled generation): an authenticated live record that names no generation;
//   - pending (likewise): the zero record of an unauthenticated start, which identifies nothing on the port.
//
// The resumed and the fresh runs print the same lines: the generated fresh fixtures pass Check.
func (h *rsmHome) rsmColumnRefusal(t *testing.T, c migrate.ObservationCategory) rsmRefusal {
	t.Helper()
	switch c {
	case migrate.ObservationForeign:
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalForeignHolder, ExpectedGeneration: h.gen},
			stderr: rsmRefused("the gateway port is held by a foreign process; stop it outside migration"),
		}
	case migrate.ObservationError:
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalProbeFailed, ExpectedGeneration: h.gen},
			cause:  rsmCause{is: errRsmCause},
			stderr: rsmRefused("could not observe the gateway: read supervisor record guardian.pid.json: permission denied; retry after resolving that cause"),
		}
	case migrate.ObservationOther:
		if h.gen != "" {
			return rsmRefusal{
				value:  migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: h.gen, ObservedGeneration: rsmOtherGeneration},
				stderr: rsmRefused("the supervisor record names another generation: expected generation " + h.gen + "; observed generation " + rsmOtherGeneration + "; the listener was left untouched"),
			}
		}
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalPreStartLive, ObservedGeneration: rsmOtherGeneration},
			stderr: rsmRefused("expected an empty gateway port and no live migration supervisor; observed live supervisor generation " + rsmOtherGeneration),
		}
	case migrate.ObservationMatch:
		if h.gen == "" {
			return rsmRefusal{
				value:  migrate.Refusal{Reason: migrate.RefusalPreStartLive},
				stderr: rsmRefused("expected an empty gateway port and no live migration supervisor; observed live supervisor generation none"),
			}
		}
	case migrate.ObservationPending:
		if h.gen == "" {
			return rsmRefusal{
				value:  migrate.Refusal{Reason: migrate.RefusalProbeFailed},
				cause:  rsmCause{text: "starting supervisor identity on the gateway port could not be established"},
				stderr: rsmRefused("could not observe the gateway: starting supervisor identity on the gateway port could not be established; retry after resolving that cause"),
			}
		}
	}
	t.Fatalf("row: no refusal for column %q at a point that journals generation %q", c, h.gen)
	return rsmRefusal{}
}

// rsmCheckLaunchTiming checks the one launch of a rerun that found the start intent open and the port empty: it
// came after the handoff wait, within its bracket, and right after an observation, so the last empty answer was read
// near the deadline and not reused from the admission.
func (h *rsmHome) rsmCheckLaunchTiming(t *testing.T) {
	t.Helper()
	rt := h.rt
	if len(rt.startAt) == 0 {
		return
	}
	at := rt.startAt[0]
	if at < rsmMinHandoffBudget || at > rsmMaxHandoffBudget+rsmPollSlack {
		t.Errorf("launched %s into the rerun on the fake clock, want within [%s, %s]", at, rsmMinHandoffBudget, rsmMaxHandoffBudget+rsmPollSlack)
	}
	if n := rt.startAfter[0]; n < 2 {
		t.Errorf("launched after %d observations, want the empty port re-observed", n)
	} else if last := rt.seen[n-1]; last.at < at-rsmPollSlack || last.obs.state != "absent" {
		t.Errorf("the observation before the launch was %q at %s, want an empty port read within %s of the launch at %s", last.obs.state, last.at, rsmPollSlack, at)
	}
}

// rsmPoints generates every forward interruption point of both end states. The item points come from the fixture's
// own inventory; a manifest that declares another inventory fails here instead of resizing the matrix.
func rsmPoints(t *testing.T) []rsmPoint {
	t.Helper()
	var points []rsmPoint
	for _, mode := range []string{"start", "keep-stopped"} {
		f := rsmNewFixture(t, mode)
		want := rsmWantItems(t, f)
		_, ctx := rsmNewRuntime(t, f)
		setupCtx, cancel := context.WithTimeout(ctx, rsmRealCap)
		var out, errOut bytes.Buffer
		code := migrate.Forward(setupCtx, f.opts, f.effects(), &out, &errOut)
		cancel()
		if code != 0 {
			t.Fatalf("probe Forward(%s) = %d, stderr %q", mode, code, errOut.String())
		}
		_, manifest, _, _ := engTLatestJournal(t, f.opts.StateDir)
		rsmCheckInventory(t, want, manifest)
		points = append(points, rsmPoint{mode: mode, kind: rsmFresh}, rsmPoint{mode: mode, kind: rsmNoEvents})
		for i := range want {
			for _, phase := range []byte{'I', 'E', 'D'} {
				points = append(points, rsmPoint{mode: mode, kind: rsmAtItem, index: i, phase: phase})
			}
		}
		if mode == "start" {
			points = append(points, rsmPoint{mode: mode, kind: rsmStartI}, rsmPoint{mode: mode, kind: rsmStartE}, rsmPoint{mode: mode, kind: rsmStartD})
		}
		points = append(points, rsmPoint{mode: mode, kind: rsmCommitI}, rsmPoint{mode: mode, kind: rsmCommitE}, rsmPoint{mode: mode, kind: rsmCommitD})
	}
	return points
}

// TestResumeDecisionForwardRows runs every cell of the forward rows of the resume decision table: each interruption
// point of both end states, every manifest item at its durable intent, its completed effect and its durable result,
// against each of the six observation columns.
func TestResumeDecisionForwardRows(t *testing.T) {
	tests := map[string]struct {
		point rsmPoint
		col   migrate.ObservationCategory
		cell  rsmCell
	}{}
	for _, p := range rsmPoints(t) {
		row := rsmOracle(p)
		for i, c := range rsmColumns {
			cell := row[i]
			prefix := "success: "
			if cell.act == rsmRefuse || cell.act == rsmLost {
				prefix = "error: "
			}
			label := string(p.kind)
			if p.kind == rsmAtItem {
				label = fmt.Sprintf("item %d/%c", p.index+1, p.phase)
			}
			tests[fmt.Sprintf("%s%s/%s/%s %s: %s", prefix, p.mode, label, c, cell.family, cell.act)] = struct {
				point rsmPoint
				col   migrate.ObservationCategory
				cell  rsmCell
			}{point: p, col: c, cell: cell}
		}
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, tt.point)
			code, stdout, stderr := h.rsmRun(t, h.rsmScript(t, tt.col))
			waits := tt.cell.family == "wait" || tt.cell.family == "wait-commit"

			switch tt.cell.act {
			case rsmContinue:
				installs := 0
				if tt.point.kind == rsmFresh || tt.point.kind == rsmNoEvents || (tt.point.kind == rsmAtItem && tt.point.index == 0 && tt.point.phase == 'I') {
					installs = 1
				}
				starts := 0
				if tt.point.mode == "start" {
					starts = 1
				}
				h.rsmCheckCommitted(t, code, stdout, stderr, starts, installs)
			case rsmLaunch:
				h.rsmCheckCommitted(t, code, stdout, stderr, 1, 0)
				h.rsmCheckLaunchTiming(t)
			case rsmAdopt, rsmCommit:
				h.rsmCheckCommitted(t, code, stdout, stderr, 0, 0)
				want := 1
				if waits {
					want = 2
				}
				if len(h.rt.seen) < want {
					t.Errorf("observations = %d, want at least %d: a recorded start is adopted or committed only on current proof, and a pending one is re-observed", len(h.rt.seen), want)
				}
			case rsmLost:
				h.rsmCheckCompensated(t, code, stdout, stderr, 0, rsmLostStream(h.gen))
				h.rsmCheckLossProved(t)
				if len(h.f.stopCalls) != 0 {
					t.Errorf("Stop calls = %v on an empty port, want none", h.f.stopCalls)
				}
			case rsmRefuse:
				h.rsmCheckRefusal(t, code, stdout, stderr, h.rsmColumnRefusal(t, tt.col))
			case rsmReceipt:
				if code != 0 || stdout != "migration committed: "+tt.point.mode+"\n" {
					t.Errorf("receipt = (%d, %q, %q), want (0, %q)", code, stdout, stderr, "migration committed: "+tt.point.mode+"\n")
				}
				if len(h.rt.seen) != 0 {
					t.Errorf("observations = %d, want a terminal receipt reported without probing", len(h.rt.seen))
				}
				if len(h.f.startCalls) != 0 || len(h.f.stopCalls) != 0 {
					t.Errorf("Start %v, Stop %v on a terminal receipt, want none", h.f.startCalls, h.f.stopCalls)
				}
				if diff := gocmp.Diff(h.before, rsmTree(t, h.f.root)); diff != "" {
					t.Errorf("inventory changed on a receipt (-before +after):\n%s", diff)
				}
			}
		})
	}
}

// TestRecordedStartRequiresCommitProof covers a durable start result before and after the commit intent: only
// current proof commits, a lost start compensates exactly once after the loss is rechecked, and every other
// observation refuses without appending.
func TestRecordedStartRequiresCommitProof(t *testing.T) {
	tests := map[string]struct {
		kind   rsmPointKind
		col    migrate.ObservationCategory
		append []string
	}{
		"error: before-intent/lost compensates exactly once":                                               {kind: rsmStartD, col: migrate.ObservationEmpty},
		"error: before-intent/other refuses without appending":                                             {kind: rsmStartD, col: migrate.ObservationOther},
		"error: before-intent/foreign refuses without appending":                                           {kind: rsmStartD, col: migrate.ObservationForeign},
		"success: before-intent/pending waits and commits on the match":                                    {kind: rsmStartD, col: migrate.ObservationPending, append: []string{"intent commit", "done commit"}},
		"error: before-intent/error refuses without appending":                                             {kind: rsmStartD, col: migrate.ObservationError},
		"success: before-intent/match commits":                                                             {kind: rsmStartD, col: migrate.ObservationMatch, append: []string{"intent commit", "done commit"}},
		"error: after-intent/lost compensates exactly once":                                                {kind: rsmCommitI, col: migrate.ObservationEmpty},
		"error: after-intent/other refuses without appending":                                              {kind: rsmCommitI, col: migrate.ObservationOther},
		"error: after-intent/foreign refuses without appending":                                            {kind: rsmCommitI, col: migrate.ObservationForeign},
		"success: after-intent/pending waits and commits on the match":                                     {kind: rsmCommitI, col: migrate.ObservationPending, append: []string{"done commit"}},
		"error: after-intent/error refuses without appending":                                              {kind: rsmCommitI, col: migrate.ObservationError},
		"success: after-intent/match commits":                                                              {kind: rsmCommitI, col: migrate.ObservationMatch, append: []string{"done commit"}},
		"success: before-intent/an empty port that serves again at the recheck is committed, not reversed": {kind: rsmStartD, append: []string{"intent commit", "done commit"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, rsmPoint{mode: "start", kind: tt.kind})
			prefix := rsmParseEvents(t, h.events)
			var script []rsmObs
			if tt.col == "" {
				script = []rsmObs{{state: "absent"}, {state: "serving", rec: h.rt.live(h.gen)}}
			} else {
				script = h.rsmScript(t, tt.col)
			}
			code, stdout, stderr := h.rsmRun(t, script)

			switch {
			case tt.col == migrate.ObservationEmpty:
				h.rsmCheckCompensated(t, code, stdout, stderr, 0, rsmLostStream(h.gen))
				h.rsmCheckLossProved(t)
				events, _, raw := h.rsmFinalEvents(t)
				if len(events) <= len(prefix) || events[len(prefix)].Action != "intent" || events[len(prefix)].Op != "reverse-auto" {
					t.Errorf("first appended event is not the reversal intent:\n%s", raw)
				}
				if len(h.f.stopCalls) != 0 {
					t.Errorf("Stop calls = %v on an empty port, want none", h.f.stopCalls)
				}
			case tt.append != nil:
				h.rsmCheckCommitted(t, code, stdout, stderr, 0, 0)
				events, _, raw := h.rsmFinalEvents(t)
				var got []string
				for _, e := range events[min(len(prefix), len(events)):] {
					got = append(got, e.Action+" "+e.Op)
				}
				if diff := gocmp.Diff(tt.append, got); diff != "" {
					t.Errorf("appended events mismatch (-want +got):\n%s\njournal:\n%s", diff, raw)
				}
				if gens := rsmStartGenerations(events, "done"); len(gens) != 1 || gens[0] != h.gen {
					t.Errorf("start results %v, want only the journaled %q", gens, h.gen)
				}
				want := 1
				if tt.col == migrate.ObservationPending || tt.col == "" {
					want = 2
				}
				if len(h.rt.seen) < want {
					t.Errorf("observations = %d, want at least %d before the commit", len(h.rt.seen), want)
				}
			default:
				h.rsmCheckRefusal(t, code, stdout, stderr, h.rsmColumnRefusal(t, tt.col))
			}
		})
	}
}

// TestCommitRequiresProofAfterIntent covers the proof of the end state, runtime and stop marker, that comes after the
// commit intent is durable and before the commit result. For a commit intent the rerun writes itself, on fresh and
// resumed runs of both end states, a row changes the world at the first observation made while that intent is
// durable and its result absent: the runtime turns adverse or the marker drifts from its intended image. The commit
// result is never appended then. A refusal leaves the home as it was at that boundary, with the work admitted before
// it. An empty port is a lost start only once a fresh recheck still finds it empty; a recheck that finds the
// generation serving commits, and one that finds it pending is waited on until it serves. Rows at an open commit
// intent change the marker before the rerun. A refusal is compared by its value (reason, generations, marker path and
// images) and by the whole stderr, one refusal line built from the fixture's own path and generations; a lost start
// prints its cause line and the outcome of the completed reversal.
func TestCommitRequiresProofAfterIntent(t *testing.T) {
	appear := func(t *testing.T, h *rsmHome) {
		engTWriteFile(t, h.f.markerPath, []byte(`{"stoppedAt":"2026-12-03T00:00:00.000Z"}`), 0o600)
	}
	rewrite := func(t *testing.T, h *rsmHome) {
		engTWriteFile(t, h.f.markerPath, []byte(`{"stoppedAt":"1999-01-01T00:00:00.000Z"}`), 0o600)
	}
	remove := func(t *testing.T, h *rsmHome) {
		if err := os.Remove(h.f.markerPath); err != nil {
			t.Fatalf("fixture: remove the marker: %v", err)
		}
	}
	// gen is the generation of the run: the journaled one, or the one this run launched.
	gen := func(h *rsmHome) string { return cmp.Or(h.gen, h.rt.launched) }
	empty := func(*rsmHome) rsmObs { return rsmObs{state: "absent"} }
	serving := func(h *rsmHome) rsmObs { return rsmObs{state: "serving", rec: h.rt.live(gen(h))} }
	pending := func(h *rsmHome) rsmObs { return rsmObs{state: "pending", rec: h.rt.live(gen(h))} }
	other := func(h *rsmHome) rsmObs { return rsmObs{state: "serving", rec: h.rt.live(rsmOtherGeneration)} }
	foreign := func(*rsmHome) rsmObs { return rsmObs{state: "foreign"} }
	seq := func(obs ...func(*rsmHome) rsmObs) func(h *rsmHome) []rsmObs {
		return func(h *rsmHome) []rsmObs {
			out := make([]rsmObs, 0, len(obs))
			for _, o := range obs {
				out = append(out, o(h))
			}
			return out
		}
	}
	// The refusals of these rows. The generation is the journaled one, or on a fresh run the one Start was called
	// with; the stop marker is named by its full path, as the fixture created it. A marker refusal carries no
	// generation, and a keep-stopped run journals none.
	both := func(h *rsmHome) rsmRefusal {
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: gen(h), ObservedGeneration: rsmOtherGeneration},
			stderr: rsmRefused("the supervisor record names another generation: expected generation " + gen(h) + "; observed generation " + rsmOtherGeneration + "; the listener was left untouched"),
		}
	}
	foreignHolder := func(*rsmHome) rsmRefusal {
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalForeignHolder},
			stderr: rsmRefused("the gateway port is held by a foreign process; stop it outside migration"),
		}
	}
	unexpectedMarker := func(h *rsmHome) rsmRefusal {
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalMarkerUnexpected, Path: h.f.markerPath, ExpectedImage: migrate.RefusalImageAbsent, ObservedImage: migrate.RefusalImagePresent},
			stderr: rsmRefused("stop marker " + h.f.markerPath + ": expected absent; observed present"),
		}
	}
	missingMarker := func(h *rsmHome) rsmRefusal {
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalMarkerMissing, Path: h.f.markerPath, ExpectedImage: migrate.RefusalImageIntended, ObservedImage: migrate.RefusalImageAbsent},
			stderr: rsmRefused("stop marker " + h.f.markerPath + ": expected the intended image; observed absent"),
		}
	}
	otherMarker := func(h *rsmHome) rsmRefusal {
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalMarkerOtherImage, Path: h.f.markerPath, ExpectedImage: migrate.RefusalImageIntended, ObservedImage: migrate.RefusalImageOther},
			stderr: rsmRefused("stop marker " + h.f.markerPath + ": expected the intended image; observed another image"),
		}
	}

	freshStart := rsmPoint{mode: "start", kind: rsmFresh}
	freshStopped := rsmPoint{mode: "keep-stopped", kind: rsmFresh}
	startD := rsmPoint{mode: "start", kind: rsmStartD}
	markerD := rsmPoint{mode: "keep-stopped", kind: rsmAtItem, index: rsmMarker, phase: 'D'}
	startCommit := rsmPoint{mode: "start", kind: rsmCommitI}
	stoppedCommit := rsmPoint{mode: "keep-stopped", kind: rsmCommitI}

	tests := map[string]struct {
		point rsmPoint
		// admit scripts the observations before the boundary.
		admit func(h *rsmHome) []rsmObs
		// world is what every observation answers from the first one made while the commit intent is durable.
		world func(h *rsmHome) []rsmObs
		// drift changes the stop marker at that observation; open changes it before the rerun instead.
		drift func(t *testing.T, h *rsmHome)
		open  func(t *testing.T, h *rsmHome)
		// act is rsmCommit, rsmLost, or rsmRefuse; refusal is the refusal of an rsmRefuse row.
		act     rsmAction
		refusal func(h *rsmHome) rsmRefusal
		// starts and installs are the Start and Install calls of the whole rerun.
		starts, installs int
		// lastServes requires the last observation made while the commit intent was durable to be the serving one.
		lastServes bool
	}{
		"error: fresh start/an empty port after the commit intent, still empty at the recheck, rolls back the lost start": {
			point: freshStart, world: seq(empty), act: rsmLost, starts: 1,
		},
		"success: fresh start/an empty port after the commit intent that serves again at the recheck commits": {
			point: freshStart, world: seq(empty, serving), act: rsmCommit, starts: 1, installs: 1, lastServes: true,
		},
		"success: fresh start/an empty port after the commit intent, pending at the recheck and then serving, commits": {
			point: freshStart, world: seq(empty, pending, serving), act: rsmCommit, starts: 1, installs: 1, lastServes: true,
		},
		"error: fresh start/an empty port after the commit intent and another generation at the recheck refuses": {
			point: freshStart, world: seq(empty, other), act: rsmRefuse, refusal: both,
		},
		"error: fresh start/another generation after the commit intent refuses": {
			point: freshStart, world: seq(other), act: rsmRefuse, refusal: both,
		},
		"error: fresh start/a stop marker that appears after the commit intent refuses": {
			point: freshStart, drift: appear, act: rsmRefuse, refusal: unexpectedMarker,
		},
		"error: fresh keep-stopped/a foreign holder after the commit intent refuses": {
			point: freshStopped, world: seq(foreign), act: rsmRefuse, refusal: foreignHolder,
		},
		"error: fresh keep-stopped/a stop marker rewritten after the commit intent refuses": {
			point: freshStopped, drift: rewrite, act: rsmRefuse, refusal: otherMarker,
		},
		"error: resumed start D/an empty port after the commit intent, still empty at the recheck, rolls back the lost start": {
			point: startD, admit: seq(serving), world: seq(empty), act: rsmLost,
		},
		"error: resumed start D/a stop marker that appears after the commit intent refuses": {
			point: startD, admit: seq(serving), drift: appear, act: rsmRefuse, refusal: unexpectedMarker,
		},
		"error: resumed keep-stopped marker D/a foreign holder after the commit intent refuses": {
			point: markerD, world: seq(foreign), act: rsmRefuse, refusal: foreignHolder,
		},
		"error: resumed keep-stopped marker D/a stop marker removed after the commit intent refuses": {
			point: markerD, drift: remove, act: rsmRefuse, refusal: missingMarker,
		},
		"error: resumed start commit I/a stop marker present refuses": {
			point: startCommit, admit: seq(serving), open: appear, act: rsmRefuse, refusal: unexpectedMarker,
		},
		"error: resumed keep-stopped commit I/a missing stop marker refuses": {
			point: stoppedCommit, open: remove, act: rsmRefuse, refusal: missingMarker,
		},
		"success: resumed keep-stopped commit I/the intended marker and an empty port commit": {
			point: stoppedCommit, act: rsmCommit,
		},
		"success: resumed start commit I/an empty port, pending at the recheck and then serving, commits": {
			point: startCommit, admit: seq(empty, pending, serving), act: rsmCommit, lastServes: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, tt.point)
			if tt.open != nil {
				tt.open(t, h)
				h.before = rsmTree(t, h.f.root)
			}
			h.rt.onCommitOpen = func() []rsmObs {
				if tt.drift != nil {
					tt.drift(t, h)
				}
				h.rsmMarkBoundary(t)
				if tt.world == nil {
					return nil
				}
				return tt.world(h)
			}
			var script []rsmObs
			if tt.admit != nil {
				script = tt.admit(h)
			}
			code, stdout, stderr := h.rsmRun(t, script)

			switch tt.act {
			case rsmCommit:
				h.rsmCheckCommitted(t, code, stdout, stderr, tt.starts, tt.installs)
				if last, ok := h.rt.lastCommitOpen(); tt.lastServes && (!ok || last.state != "serving" || last.rec.Generation != gen(h)) {
					t.Errorf("the last observation before the commit result was %+v, want the journaled generation serving", last)
				}
			case rsmLost:
				h.rsmCheckCompensated(t, code, stdout, stderr, tt.starts, rsmLostStream(gen(h)))
				h.rsmCheckLossProvedAfterIntent(t)
				if len(h.f.stopCalls) != 0 {
					t.Errorf("Stop calls = %v on an empty port, want none", h.f.stopCalls)
				}
			case rsmRefuse:
				if tt.open != nil {
					h.rsmCheckRefusal(t, code, stdout, stderr, tt.refusal(h))
					return
				}
				h.rsmCheckLateRefusal(t, code, stdout, stderr, tt.refusal(h))
			}
		})
	}
}

// TestResumeRefusalPreservesTornTailAndCause covers a journal whose last line was cut: a refusal leaves the events
// file byte for byte and inode for inode as it found it and reports its cause, an ambiguous open item is refused
// before any repair, and only a decision that admits a write repairs the tail.
func TestResumeRefusalPreservesTornTailAndCause(t *testing.T) {
	forward := rsmPoint{mode: "keep-stopped", kind: rsmAtItem, index: 1, phase: 'D'}
	commit := rsmPoint{mode: "start", kind: rsmCommitI}
	tests := map[string]struct {
		point rsmPoint
		col   migrate.ObservationCategory
		third bool
	}{
		"error: forward/foreign keeps the torn tail":                                    {point: forward, col: migrate.ObservationForeign},
		"error: forward/probe keeps the torn tail and the cause":                        {point: forward, col: migrate.ObservationError},
		"error: commit/foreign keeps the torn tail":                                     {point: commit, col: migrate.ObservationForeign},
		"error: commit/probe keeps the torn tail and the cause":                         {point: commit, col: migrate.ObservationError},
		"success: forward/empty repairs the torn tail once the decision admits a write": {point: forward, col: migrate.ObservationEmpty},
		"success: commit/match repairs the torn tail and commits":                       {point: commit, col: migrate.ObservationMatch},
		"error: forward/an open item at a third image is refused before the repair":     {point: rsmPoint{mode: "keep-stopped", kind: rsmAtItem, index: 1, phase: 'E'}, col: migrate.ObservationEmpty, third: true},
	}
	const torn = `{"seq":99,"action":"intent","op":"pub`
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, tt.point)
			eventsPath := filepath.Join(h.jDir, "events.jsonl")
			file, err := os.OpenFile(eventsPath, os.O_WRONLY|os.O_APPEND, 0)
			if err != nil {
				t.Fatalf("fixture: open events.jsonl: %v", err)
			}
			_, werr := file.WriteString(torn)
			if err := errors.Join(werr, file.Close()); err != nil {
				t.Fatalf("fixture: write the torn tail: %v", err)
			}
			if tt.third {
				engTWriteFile(t, h.items[tt.point.index].Target, []byte("a third image\n"), 0o600)
			}
			_, manifest, raw, st := engTLatestJournal(t, h.f.opts.StateDir)
			if !st.Torn || !bytes.HasSuffix(raw, []byte(torn)) {
				t.Fatalf("fixture: journal %+v does not end in the torn tail", st)
			}
			h.before = rsmTree(t, h.f.root)
			beforeFile := rsmStatFile(t, eventsPath)

			code, stdout, stderr := h.rsmRun(t, h.rsmScript(t, tt.col))

			switch {
			case tt.third:
				target := h.items[tt.point.index].Target
				h.rsmCheckRefusal(t, code, stdout, stderr, rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalItemOtherImage, Path: target, ExpectedImage: migrate.RefusalImageBeforeOrAfter, ObservedImage: migrate.RefusalImageOther},
					stderr: rsmRefused("the interrupted item " + target + " is at neither its before nor its after image"),
				})
				if diff := gocmp.Diff(beforeFile, rsmStatFile(t, eventsPath)); diff != "" {
					t.Errorf("events.jsonl changed on a refusal (-before +after):\n%s", diff)
				}
			case rsmOracle(tt.point)[slices.Index(rsmColumns, tt.col)].act == rsmRefuse:
				h.rsmCheckRefusal(t, code, stdout, stderr, h.rsmColumnRefusal(t, tt.col))
				if diff := gocmp.Diff(beforeFile, rsmStatFile(t, eventsPath)); diff != "" {
					t.Errorf("events.jsonl changed on a refusal (-before +after):\n%s", diff)
				}
			default:
				h.rsmCheckCommitted(t, code, stdout, stderr, 0, 0)
				_, _, after, st := engTLatestJournal(t, h.f.opts.StateDir)
				if st.Torn || bytes.Contains(after, []byte(torn)) {
					t.Errorf("journal after an admitted write still holds the torn tail:\n%s", after)
				}
				if _, err := migrate.InspectJournal(manifest, after); err != nil {
					t.Errorf("InspectJournal after repair: %v", err)
				}
			}
		})
	}
}

// TestResumeRefusalKeepsObservationCause covers the evidence a refusal of a resumed run reports. An Error observation
// keeps its producer's error unchanged as the cause: an unreadable supervisor record (an *fs.PathError of the record's
// path), the ownership probe's own timeout while the caller is live, and the caller's cancellation, each tagged by its
// producer, never told apart by its text. An Other observation names the journaled and the observed generation.
func TestResumeRefusalKeepsObservationCause(t *testing.T) {
	// Each cause returns the observation of one producer failure and the refusal it must end in; the injected error is
	// made once per row, so that the refusal's cause is that very error.
	causes := map[string]func(h *rsmHome) (rsmObs, rsmRefusal){
		"unreadable supervisor record": func(h *rsmHome) (rsmObs, rsmRefusal) {
			return rsmUnreadableRecord(h)
		},
		"owner probe timed out": func(h *rsmHome) (rsmObs, rsmRefusal) {
			err := fmt.Errorf("could not confirm the owner of :18764 (last observed PID 4242); the ownership probe exhausted its 250ms budget: %w", context.DeadlineExceeded)
			return rsmObs{state: "probe-timeout", err: err}, rsmRefusal{
				value:  migrate.Refusal{Reason: migrate.RefusalProbeTimeout, ExpectedGeneration: h.gen},
				cause:  rsmCause{is: err},
				stderr: rsmRefused("the gateway ownership probe timed out; retry after resolving the probe failure"),
			}
		},
		"cancelled context": func(h *rsmHome) (rsmObs, rsmRefusal) {
			err := fmt.Errorf("resolve the owner of :18764: %w", context.Canceled)
			return rsmObs{state: "caller-cancelled", err: err}, rsmRefusal{
				value:  migrate.Refusal{Reason: migrate.RefusalCallerCancelled, ExpectedGeneration: h.gen},
				cause:  rsmCause{is: err},
				stderr: rsmRefused("gateway observation was cancelled by the caller; retry with a live context"),
			}
		},
	}
	points := map[string]rsmPoint{
		"forward": {mode: "keep-stopped", kind: rsmAtItem, index: 1, phase: 'D'},
		"start":   {mode: "start", kind: rsmStartI},
		"commit":  {mode: "start", kind: rsmCommitI},
	}
	tests := map[string]struct {
		point rsmPoint
		obs   func(h *rsmHome) (rsmObs, rsmRefusal)
	}{}
	for pname, p := range points {
		for cname, c := range causes {
			tests["error: "+pname+"/"+cname+" is refused with its cause"] = struct {
				point rsmPoint
				obs   func(h *rsmHome) (rsmObs, rsmRefusal)
			}{point: p, obs: c}
		}
	}
	for _, pname := range []string{"start", "commit"} {
		tests["error: "+pname+"/other names the journaled and the observed generation"] = struct {
			point rsmPoint
			obs   func(h *rsmHome) (rsmObs, rsmRefusal)
		}{
			point: points[pname],
			obs: func(h *rsmHome) (rsmObs, rsmRefusal) {
				return rsmObs{state: "serving", rec: h.rt.live(rsmOtherGeneration)}, rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: h.gen, ObservedGeneration: rsmOtherGeneration},
					stderr: rsmRefused("the supervisor record names another generation: expected generation " + h.gen + "; observed generation " + rsmOtherGeneration + "; the listener was left untouched"),
				}
			},
		}
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, tt.point)
			obs, want := tt.obs(h)
			code, stdout, stderr := h.rsmRun(t, []rsmObs{obs})
			h.rsmCheckRefusal(t, code, stdout, stderr, want)
		})
	}
}

// rsmUnreadableRecord is the observation of a supervisor record that could not be read, as its producer tags it: an
// *fs.PathError of the home's record path with fs.ErrPermission, made anew for each call. It returns the refusal
// that observation ends in, which carries the journaled generation, the record's path and that very error.
func rsmUnreadableRecord(h *rsmHome) (rsmObs, rsmRefusal) {
	record := filepath.Join(h.f.opts.StateDir, "guardian.pid.json")
	err := &fs.PathError{Op: "open", Path: record, Err: fs.ErrPermission}
	return rsmObs{state: "record-unreadable", err: err}, rsmRefusal{
		value:  migrate.Refusal{Reason: migrate.RefusalRecordUnreadable, ExpectedGeneration: h.gen, Path: record},
		cause:  rsmCause{is: err, path: record},
		stderr: rsmRefused("could not read supervisor record " + record + "; retry after resolving the record failure"),
	}
}

// TestResumeOpenStartWaitsHandoffBudget covers a rerun that finds the start intent open and the port empty: it
// re-observes for the launch allowance on the injected clock, adopts a generation that appears meanwhile, refuses a
// holder that appears meanwhile instead of replacing it, and otherwise launches exactly once with the journaled
// generation. When that one launch fails it compensates on a proved loss, and refuses, launching nothing again, when
// adverse evidence follows the failure.
func TestResumeOpenStartWaitsHandoffBudget(t *testing.T) {
	tests := map[string]struct {
		script      func(h *rsmHome) func(time.Duration) rsmObs
		startServes bool
		startErr    error
		// afterStart is what every observation answers once the one launch has been made, and the refusal that
		// observation ends in.
		afterStart func(h *rsmHome) (rsmObs, rsmRefusal)
		want       rsmAction
	}{
		"success: empty then match within the budget adopts without a launch": {
			script: func(h *rsmHome) func(time.Duration) rsmObs {
				return func(at time.Duration) rsmObs {
					if at < time.Second {
						return rsmObs{state: "absent"}
					}
					return rsmObs{state: "serving", rec: h.rt.live(h.gen)}
				}
			},
			startServes: true,
			want:        rsmAdopt,
		},
		"success: empty for the whole budget launches once with the journaled generation": {
			startServes: true,
			want:        rsmLaunch,
		},
		"error: a launch that never serves compensates instead of launching again": {
			want: rsmLost,
		},
		"error: a launch that fails compensates instead of launching again": {
			startErr: errors.New("gateway failed to start"),
			want:     rsmLost,
		},
		"error: a launch that fails followed by another generation refuses and launches nothing again": {
			startErr: errors.New("gateway failed to start"),
			afterStart: func(h *rsmHome) (rsmObs, rsmRefusal) {
				return rsmObs{state: "serving", rec: h.rt.live(rsmOtherGeneration)}, rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: h.gen, ObservedGeneration: rsmOtherGeneration},
					stderr: rsmRefused("the supervisor record names another generation: expected generation " + h.gen + "; observed generation " + rsmOtherGeneration + "; the listener was left untouched"),
				}
			},
			want: rsmRefuse,
		},
		"error: a launch that fails followed by an unreadable record refuses with its cause and launches nothing again": {
			startErr:   errors.New("gateway failed to start"),
			afterStart: rsmUnreadableRecord,
			want:       rsmRefuse,
		},
		"error: a holder that appears before the deadline is refused, never replaced": {
			script: func(h *rsmHome) func(time.Duration) rsmObs {
				return func(at time.Duration) rsmObs {
					if at < rsmMinHandoffBudget-time.Second {
						return rsmObs{state: "absent"}
					}
					return rsmObs{state: "serving", rec: h.rt.live(rsmOtherGeneration)}
				}
			},
			startServes: true,
			want:        rsmRefuse,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, rsmPoint{mode: "start", kind: rsmStartI})
			h.rt.startServes, h.rt.startErr = tt.startServes, tt.startErr
			if tt.script != nil {
				h.rt.scriptAt = tt.script(h)
			}
			var late rsmRefusal
			if tt.afterStart != nil {
				var obs rsmObs
				obs, late = tt.afterStart(h)
				h.rt.onStart = func() {
					h.rsmMarkBoundary(t)
					h.rt.world, h.rt.worldNext = []rsmObs{obs}, 0
				}
			}
			code, stdout, stderr := h.rsmRun(t, []rsmObs{{state: "absent"}})
			if tt.afterStart != nil {
				h.rsmCheckLateRefusal(t, code, stdout, stderr, late)
				h.rsmCheckLaunchTiming(t)
				if diff := gocmp.Diff([]string{h.gen}, h.f.startCalls); diff != "" {
					t.Errorf("Start calls mismatch (-want +got):\n%s", diff)
				}
				return
			}

			switch tt.want {
			case rsmAdopt:
				h.rsmCheckCommitted(t, code, stdout, stderr, 0, 0)
				if len(h.rt.seen) < 2 {
					t.Errorf("observations = %d, want the empty port re-observed", len(h.rt.seen))
				}
			case rsmLaunch:
				h.rsmCheckCommitted(t, code, stdout, stderr, 1, 0)
				h.rsmCheckLaunchTiming(t)
			case rsmLost:
				h.rsmCheckCompensated(t, code, stdout, stderr, 1, rsmLostStream(h.gen))
				h.rsmCheckLaunchTiming(t)
				if diff := gocmp.Diff([]string{h.gen}, h.f.startCalls); diff != "" {
					t.Errorf("Start calls mismatch (-want +got):\n%s", diff)
				}
			case rsmRefuse:
				h.rsmCheckRefusal(t, code, stdout, stderr, rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: h.gen, ObservedGeneration: rsmOtherGeneration},
					stderr: rsmRefused("the supervisor record names another generation: expected generation " + h.gen + "; observed generation " + rsmOtherGeneration + "; the listener was left untouched"),
				})
			}
		})
	}
}

// TestResumeReadinessWaitExpiry covers the bounded wait for an authenticated pending start of the journaled
// generation: it lasts within the launch allowance's bracket, and past it the start could not become ready and only
// an owner that an observation authenticated at the stop boundary, after the reversal is durable, is stopped; a wait
// that ends on another observation redispatches on it.
func TestResumeReadinessWaitExpiry(t *testing.T) {
	tests := map[string]struct {
		kind  rsmPointKind
		at    func(h *rsmHome) func(time.Duration) rsmObs
		after func(h *rsmHome) []rsmObs
		// reversed is what every observation answers once the reversal is durable: the owner replaced after the
		// last observation of the wait.
		reversed func(h *rsmHome) rsmObs
		stops    func(h *rsmHome) []procinfo.Record
		act      rsmAction
		want     func(h *rsmHome) rsmRefusal
	}{
		"error: start I pending past the budget is stopped and rolled back":  {kind: rsmStartI, act: rsmLost},
		"error: start D pending past the budget is stopped and rolled back":  {kind: rsmStartD, act: rsmLost},
		"error: commit I pending past the budget is stopped and rolled back": {kind: rsmCommitI, act: rsmLost},
		"error: start I pending whose owner is replaced during the wait stops only the current owner": {
			kind: rsmStartI,
			at: func(h *rsmHome) func(time.Duration) rsmObs {
				return func(at time.Duration) rsmObs {
					if at < rsmMinHandoffBudget-time.Second {
						return rsmObs{state: "pending", rec: h.rt.liveAs(h.gen, 4242)}
					}
					return rsmObs{state: "pending", rec: h.rt.liveAs(h.gen, 5151)}
				}
			},
			stops: func(h *rsmHome) []procinfo.Record { return []procinfo.Record{h.rt.liveAs(h.gen, 5151)} },
			act:   rsmLost,
		},
		"error: start I pending past the budget whose owner is replaced by another generation once the reversal is durable is not stopped": {
			kind:     rsmStartI,
			reversed: func(h *rsmHome) rsmObs { return rsmObs{state: "serving", rec: h.rt.live(rsmOtherGeneration)} },
			act:      rsmRefuse,
			// The reversal was selected for the pending start before the owner was replaced: its cause line comes first,
			// and the refusal ends the run with no outcome line.
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: h.gen, ObservedGeneration: rsmOtherGeneration},
					stderr: rsmUnreadyCause(h.gen) + rsmRefused("the supervisor record names another generation: expected generation "+h.gen+"; observed generation "+rsmOtherGeneration+"; the listener was left untouched"),
				}
			},
		},
		"error: start I pending then other refuses with both generations": {
			kind:  rsmStartI,
			after: func(h *rsmHome) []rsmObs { return []rsmObs{{state: "serving", rec: h.rt.live(rsmOtherGeneration)}} },
			act:   rsmRefuse,
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalOtherRecord, ExpectedGeneration: h.gen, ObservedGeneration: rsmOtherGeneration},
					stderr: rsmRefused("the supervisor record names another generation: expected generation " + h.gen + "; observed generation " + rsmOtherGeneration + "; the listener was left untouched"),
				}
			},
		},
		"error: start I pending then foreign refuses": {
			kind:  rsmStartI,
			after: func(*rsmHome) []rsmObs { return []rsmObs{{state: "foreign"}} },
			act:   rsmRefuse,
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalForeignHolder, ExpectedGeneration: h.gen},
					stderr: rsmRefused("the gateway port is held by a foreign process; stop it outside migration"),
				}
			},
		},
		"error: commit I pending then error refuses with its cause": {
			kind:  rsmCommitI,
			after: func(*rsmHome) []rsmObs { return []rsmObs{{state: "unknown", err: errRsmCause}} },
			act:   rsmRefuse,
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalProbeFailed, ExpectedGeneration: h.gen},
					cause:  rsmCause{is: errRsmCause},
					stderr: rsmRefused("could not observe the gateway: read supervisor record guardian.pid.json: permission denied; retry after resolving that cause"),
				}
			},
		},
		"error: start D pending then empty rolls back the lost start": {
			kind:  rsmStartD,
			after: func(*rsmHome) []rsmObs { return []rsmObs{{state: "absent"}} },
			stops: func(*rsmHome) []procinfo.Record { return nil },
			act:   rsmLost,
		},
		"error: commit I pending then empty rolls back the lost start": {
			kind:  rsmCommitI,
			after: func(*rsmHome) []rsmObs { return []rsmObs{{state: "absent"}} },
			stops: func(*rsmHome) []procinfo.Record { return nil },
			act:   rsmLost,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, rsmPoint{mode: "start", kind: tt.kind})
			script := []rsmObs{{state: "pending", rec: h.rt.live(h.gen)}}
			if tt.after != nil {
				script = append(script, tt.after(h)...)
			}
			if tt.at != nil {
				h.rt.scriptAt = tt.at(h)
			}
			if tt.reversed != nil {
				h.rt.onReversed = func() []rsmObs {
					h.rsmMarkBoundary(t)
					return []rsmObs{tt.reversed(h)}
				}
			}
			code, stdout, stderr := h.rsmRun(t, script)
			if tt.reversed != nil {
				h.rsmCheckLateRefusal(t, code, stdout, stderr, tt.want(h))
				if len(h.f.stopCalls) != 0 {
					t.Errorf("Stop calls = %v, want none: the owner was replaced after the wait", h.f.stopCalls)
				}
				return
			}

			switch tt.act {
			case rsmLost:
				// A pending start that the wait ended on an empty port was lost; one still pending past the budget could
				// not become ready.
				wantStderr := rsmUnreadyCause(h.gen) + "model-gateway: migration failed; changes rolled back.\n"
				if tt.after != nil {
					wantStderr = rsmLostStream(h.gen)
				}
				h.rsmCheckCompensated(t, code, stdout, stderr, 0, wantStderr)
				wantStops := []procinfo.Record{h.rt.live(h.gen)}
				if tt.stops != nil {
					wantStops = tt.stops(h)
				}
				if diff := gocmp.Diff(wantStops, h.f.stopCalls); diff != "" {
					t.Errorf("Stop calls mismatch (-want +got):\n%s", diff)
				}
				for i, fresh := range h.rt.stopFresh {
					if !fresh {
						t.Errorf("Stop %d was not preceded, without a wait, by an observation of the record it signalled", i+1)
					}
				}
				if len(wantStops) > 0 && len(h.rt.stopAt) > 0 {
					if at := h.rt.stopAt[0]; at < rsmMinHandoffBudget || at > rsmMaxHandoffBudget+rsmPollSlack {
						t.Errorf("stopped the pending start %s into the rerun on the fake clock, want within [%s, %s]", at, rsmMinHandoffBudget, rsmMaxHandoffBudget+rsmPollSlack)
					}
				}
				if tt.after != nil {
					h.rsmCheckLossProved(t)
				}
			case rsmRefuse:
				h.rsmCheckRefusal(t, code, stdout, stderr, tt.want(h))
			}
			if len(h.rt.seen) < 2 {
				t.Errorf("observations = %d, want the pending start re-observed", len(h.rt.seen))
			}
		})
	}
}

// TestResumeRefusesBeforeObservation covers the journals that refuse before any runtime observation: terminal torn
// evidence, an invalid complete event, the other end state's journal, and an explicit reversal in progress.
func TestResumeRefusesBeforeObservation(t *testing.T) {
	// Each refusal names the selected journal directory in its value; the journal's contents are not printed.
	inconsistent := func(h *rsmHome) rsmRefusal {
		return rsmRefusal{
			value:  migrate.Refusal{Reason: migrate.RefusalJournalInconsistent, Path: h.jDir},
			cause:  rsmCause{set: true},
			stderr: rsmRefused("journal is inconsistent"),
		}
	}
	tests := map[string]struct {
		point  rsmPoint
		flag   string
		append string
		want   func(h *rsmHome) rsmRefusal
	}{
		"error: a committed journal with a torn tail is refused before any observation": {
			point:  rsmPoint{mode: "start", kind: rsmCommitD},
			flag:   "start",
			append: `{"seq":99,"action":"intent"`,
			want:   inconsistent,
		},
		"error: an invalid complete event is refused before any observation": {
			point:  rsmPoint{mode: "keep-stopped", kind: rsmAtItem, index: 1, phase: 'D'},
			flag:   "keep-stopped",
			append: "{}\n",
			want:   inconsistent,
		},
		"error: the other end state's forward journal is refused before any observation": {
			point: rsmPoint{mode: "start", kind: rsmAtItem, index: 1, phase: 'D'},
			flag:  "keep-stopped",
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalEndStateInProgress, ExpectedEndState: "start", ObservedEndState: "keep-stopped", Path: h.jDir},
					stderr: rsmRefused("migration in progress for start"),
				}
			},
		},
		"error: the other end state's committed journal is refused before any observation": {
			point: rsmPoint{mode: "start", kind: rsmCommitD},
			flag:  "keep-stopped",
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalEndStateCommitted, ExpectedEndState: "start", ObservedEndState: "keep-stopped", Path: h.jDir},
					stderr: rsmRefused("journal already committed for start"),
				}
			},
		},
		"error: an explicit reversal in progress is refused before any observation": {
			point:  rsmPoint{mode: "keep-stopped", kind: rsmCommitI},
			flag:   "keep-stopped",
			append: "reverse",
			want: func(h *rsmHome) rsmRefusal {
				return rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalRollbackInProgress, ExpectedEndState: "keep-stopped", ObservedEndState: "keep-stopped", Path: h.jDir},
					stderr: rsmRefused("rollback in progress"),
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, tt.point)
			if tt.append != "" {
				line := tt.append
				if line == "reverse" {
					line = fmt.Sprintf(`{"seq":%d,"action":"intent","op":"reverse","item":0,"pre":null,"post":null,"generation":null}`+"\n", len(rsmParseEvents(t, h.events))+1)
				}
				engTWriteFile(t, filepath.Join(h.jDir, "events.jsonl"), append(slices.Clone(h.events), line...), 0o600)
				h.before = rsmTree(t, h.f.root)
			}
			opts := h.f.opts
			opts.EndState = tt.flag
			h.rt.rerun([]rsmObs{{state: "foreign"}})
			var out, errOut bytes.Buffer
			ctx, cancel := context.WithTimeout(migrate.WithRefusal(h.ctx, &h.refusal), rsmRealCap)
			defer cancel()
			code := migrate.Forward(ctx, opts, h.f.effects(), &out, &errOut)
			h.rsmCheckRefusal(t, code, out.String(), errOut.String(), tt.want(h))
			if len(h.rt.seen) != 0 {
				t.Errorf("observations = %d, want the journal refused before any runtime observation", len(h.rt.seen))
			}
		})
	}
}

// TestFreshRunKeepsCheckFirst pins the order of a fresh run: the existing checks run first and keep their own
// generic reason, and only a run they admit observes the runtime.
func TestFreshRunKeepsCheckFirst(t *testing.T) {
	// A failing check keeps its own generic line and records no refusal value; the foreign holder that a passing
	// check lets the observation find is a typed refusal.
	tests := map[string]struct {
		mode     string
		checkErr error
		want     rsmRefusal
		observed bool
	}{
		"error: start/a failing fresh check refuses with its own reason before any observation": {
			mode:     "start",
			checkErr: errors.New("gateway port is occupied"),
			want:     rsmRefusal{stderr: "model-gateway: migration refused: gateway port is occupied.\n"},
		},
		"error: keep-stopped/a failing fresh check refuses with its own reason before any observation": {
			mode:     "keep-stopped",
			checkErr: errors.New("gateway port is occupied"),
			want:     rsmRefusal{stderr: "model-gateway: migration refused: gateway port is occupied.\n"},
		},
		"error: start/a passing fresh check is followed by the observation, which refuses a foreign holder": {
			mode: "start",
			want: rsmRefusal{
				value:  migrate.Refusal{Reason: migrate.RefusalForeignHolder},
				stderr: rsmRefused("the gateway port is held by a foreign process; stop it outside migration"),
			},
			observed: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, rsmPoint{mode: tt.mode, kind: rsmFresh})
			h.f.checkErr = tt.checkErr
			code, stdout, stderr := h.rsmRun(t, []rsmObs{{state: "foreign"}})
			h.rsmCheckRefusal(t, code, stdout, stderr, tt.want)
			if got := len(h.rt.seen) > 0; got != tt.observed {
				t.Errorf("observed = %t (%d observations), want %t", got, len(h.rt.seen), tt.observed)
			}
		})
	}
}

// TestForwardInstallFailureAbortsBeforePublication covers an install that fails before its swap: the install effect
// is attempted exactly once and its own cause is reported, the previous binary stays in place, untouched, nothing is
// published, nothing is launched and nothing commits.
func TestForwardInstallFailureAbortsBeforePublication(t *testing.T) {
	// cause is the text of the injected install error; stderr is the whole stderr it must end in, written out by hand:
	// the cause loses one trailing period before it is put in its slot, and a cause with a control character is a
	// quoted ASCII escape of that shortened text.
	tests := map[string]struct {
		mode   string
		cause  string
		stderr string
	}{
		"error: keep-stopped/an install that fails before its swap keeps the previous binary and publishes nothing": {
			mode:   "keep-stopped",
			cause:  "install failed before its swap",
			stderr: "model-gateway: migration refused: stable binary installation: install failed before its swap.\n",
		},
		"error: start/an install that fails before its swap keeps the previous binary and starts nothing": {
			mode:   "start",
			cause:  "install failed before its swap",
			stderr: "model-gateway: migration refused: stable binary installation: install failed before its swap.\n",
		},
		"error: keep-stopped/an install cause with a control character and a trailing period is quoted without that period": {
			mode:   "keep-stopped",
			cause:  "install before\u0085swap.",
			stderr: "model-gateway: migration refused: stable binary installation: \"install before\\u0085swap\".\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, rsmPoint{mode: tt.mode, kind: rsmFresh})
			errInstall := errors.New(tt.cause)
			h.f.onInstall = func(context.Context, string, string, string) error {
				return errInstall
			}
			stable, err := filepath.Rel(h.f.root, h.f.opts.StableBinary)
			if err != nil {
				t.Fatal(err)
			}
			code, stdout, stderr := h.rsmRun(t, nil)
			// The abort is not an admission refusal, so the home is not compared whole; the effect and target checks
			// below are its oracle.
			rsmCheckStreams(t, code, stdout, stderr, tt.stderr)
			rsmCheckValue(t, h.refusal, migrate.Refusal{Reason: migrate.RefusalInstallFailed, Path: h.f.opts.StableBinary}, rsmCause{is: errInstall})
			if n := len(h.f.installCalls); n != 1 {
				t.Errorf("Install calls = %d, want exactly 1: the install is attempted once, not refused before it or retried", n)
			}
			// The journal hard-links the previous binary as its protected pre-image, which changes only the link count
			// and the change time; everything else of the entry must stay as it was.
			kept := func(e rsmEntry) rsmEntry { e.Nlink, e.Ctime = 0, 0; return e }
			if diff := gocmp.Diff(kept(h.before[stable]), kept(rsmTree(t, h.f.root)[stable])); diff != "" {
				t.Errorf("the previous binary changed (-before +after):\n%s", diff)
			}
			for _, it := range h.items[1:] {
				if got := rsmImageAt(t, it.Target); !rsmSameImage(got, it.Before) {
					t.Errorf("item %d (%s) = %+v after a failed install, want its before image %+v", it.ID, it.Role, got, it.Before)
				}
			}
			if len(h.f.startCalls) != 0 {
				t.Errorf("Start calls = %v after a failed install, want none", h.f.startCalls)
			}
			if names := engTJournalDirs(t, h.f.opts.StateDir); len(names) > 0 {
				events, _, raw := h.rsmFinalEvents(t)
				if rsmCount(events, "done", "commit") != 0 {
					t.Errorf("a failed install committed:\n%s", raw)
				}
			}
		})
	}
}

// TestForwardEffectFailureCompensates covers a publisher, a settings and a stop marker effect that fails on a rerun
// admitted after the install: the rerun selects compensation, an automatic reversal before any further forward
// effect, instead of refusing or committing, and the failed item's target keeps its before image. The failure is the
// target's directory made unwritable; only journal facts and the failed target are checked, because how the reversal
// restores each item belongs to the reversal's own rows.
func TestForwardEffectFailureCompensates(t *testing.T) {
	tests := map[string]rsmPoint{
		"error: start/a publisher effect that fails selects compensation":     {mode: "start", kind: rsmAtItem, index: 3, phase: 'I'},
		"error: start/a settings effect that fails selects compensation":      {mode: "start", kind: rsmAtItem, index: 6, phase: 'I'},
		"error: keep-stopped/a marker effect that fails selects compensation": {mode: "keep-stopped", kind: rsmAtItem, index: rsmMarker, phase: 'I'},
	}
	for name, point := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, point)
			it := h.items[point.index]
			dir := filepath.Dir(it.Target)
			info, err := os.Stat(dir)
			if err != nil {
				t.Fatalf("fixture: Stat(%s): %v", dir, err)
			}
			restore := func() error { return os.Chmod(dir, info.Mode().Perm()) }
			t.Cleanup(func() {
				if err := restore(); err != nil {
					t.Errorf("restore the mode of %s: %v", dir, err)
				}
			})
			if err := os.Chmod(dir, 0o500); err != nil {
				t.Fatalf("fixture: Chmod(%s): %v", dir, err)
			}
			probe := filepath.Join(dir, ".rsm-writable-probe")
			if f, err := os.OpenFile(probe, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); err == nil {
				_ = f.Close()
				_ = os.Remove(probe)
				t.Fatalf("fixture: %s stays writable at mode 0500, so the effect cannot fail (is the test running as root?)", dir)
			}
			// A reversal that observes the port finds the directory writable again from then on. Only the selection of
			// the reversal is checked here, not its outcome, which this fixture may leave failed.
			h.rt.onReversed = func() []rsmObs {
				if err := restore(); err != nil {
					t.Errorf("restore the mode of %s: %v", dir, err)
				}
				return nil
			}
			prefix := rsmParseEvents(t, h.events)
			code, stdout, stderr := h.rsmRun(t, []rsmObs{{state: "absent"}})

			if code != 1 || stdout != "" {
				t.Errorf("rerun = (%d, %q, %q), want status 1 and empty stdout", code, stdout, stderr)
			}
			events, _, raw := h.rsmFinalEvents(t)
			appended := events[min(len(prefix), len(events)):]
			rev := slices.IndexFunc(appended, func(e rsmEvent) bool { return e.Action == "intent" && e.Op == "reverse-auto" })
			if rev < 0 {
				t.Fatalf("no automatic reversal was selected after the failed effect:\n%s", raw)
			}
			for _, e := range appended[:rev] {
				if e.Action == "intent" {
					t.Errorf("forward intent %+v appended before the reversal, want compensation selected at the failure:\n%s", e, raw)
				}
			}
			for _, e := range appended[:rev] {
				if e.Action == "done" && e.Item == it.ID {
					t.Errorf("the failed item %d has a forward result %+v:\n%s", it.ID, e, raw)
				}
			}
			if rsmCount(events, "intent", "commit") != 0 {
				t.Errorf("a commit intent follows the failed effect:\n%s", raw)
			}
			if got := rsmImageAt(t, it.Target); !rsmSameImage(got, it.Before) {
				t.Errorf("failed item %d (%s) = %+v, want its before image %+v", it.ID, it.Role, got, it.Before)
			}
			if len(h.f.startCalls) != 0 {
				t.Errorf("Start calls = %v after a failed effect, want none", h.f.startCalls)
			}
		})
	}
}

// TestResumeRefusalNamesPreStartCondition covers a resumed run at a point whose journal records no generation yet,
// while this home's live migration supervisor, still starting, holds the port: the condition the run needs, an empty
// port and no live migration supervisor, is unmet. The refusal states that condition and the live supervisor's
// generation, and its value carries no expected generation.
func TestResumeRefusalNamesPreStartCondition(t *testing.T) {
	tests := map[string]rsmPoint{
		"error: start/item 2 D/a live supervisor still starting is refused naming its generation":        {mode: "start", kind: rsmAtItem, index: 1, phase: 'D'},
		"error: keep-stopped/item 2 D/a live supervisor still starting is refused naming its generation": {mode: "keep-stopped", kind: rsmAtItem, index: 1, phase: 'D'},
	}
	for name, point := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuild(t, point)
			if h.gen != "" {
				t.Fatalf("fixture: point %s journals generation %q", rsmPointLabel(point), h.gen)
			}
			code, stdout, stderr := h.rsmRun(t, []rsmObs{{state: "pending", rec: h.rt.live(rsmOtherGeneration)}})
			h.rsmCheckRefusal(t, code, stdout, stderr, rsmRefusal{
				value:  migrate.Refusal{Reason: migrate.RefusalPreStartLive, ObservedGeneration: rsmOtherGeneration},
				stderr: rsmRefused("expected an empty gateway port and no live migration supervisor; observed live supervisor generation " + rsmOtherGeneration),
			})
		})
	}
}

// TestResumeRefusalQuotesExceptionalPath covers a refusal whose path slot must be quoted: the home's own path component
// holds a backslash and a tab, so the stop marker, the interrupted publisher item and the supervisor record are each
// printed as one double-quoted ASCII escape of the whole path, while the refusal value keeps the raw path. Each
// expected line is the fixture's temporary root, which rsmCheckRoot admitted as printable and free of escapes, between
// a literal opening quote and an escaped suffix written out by hand; the actual stderr is compared as it is.
func TestResumeRefusalQuotesExceptionalPath(t *testing.T) {
	tests := map[string]struct {
		point rsmPoint
		// arrange changes the home before the rerun and returns the rerun's observations and the refusal they end in,
		// given the temporary root.
		arrange func(t *testing.T, h *rsmHome, root string) ([]rsmObs, rsmRefusal)
	}{
		"error: resumed start commit I/a stop marker present under a home that needs quoting is refused naming its quoted path": {
			point: rsmPoint{mode: "start", kind: rsmCommitI},
			arrange: func(t *testing.T, h *rsmHome, root string) ([]rsmObs, rsmRefusal) {
				engTWriteFile(t, h.f.markerPath, []byte(`{"stoppedAt":"2026-12-03T00:00:00.000Z"}`), 0o600)
				return []rsmObs{{state: "serving", rec: h.rt.live(h.gen)}}, rsmRefusal{
					value: migrate.Refusal{
						Reason:        migrate.RefusalMarkerUnexpected,
						Path:          root + "/home\\fixture\tA/.claude/model-gateway/intentionally-stopped.json",
						ExpectedImage: migrate.RefusalImageAbsent,
						ObservedImage: migrate.RefusalImagePresent,
					},
					stderr: rsmRefused(`stop marker "` + root + `/home\\fixture\tA/.claude/model-gateway/intentionally-stopped.json": expected absent; observed present`),
				}
			},
		},
		"error: forward/an open item at a third image under a home that needs quoting is refused naming its quoted path": {
			point: rsmPoint{mode: "keep-stopped", kind: rsmAtItem, index: 1, phase: 'E'},
			arrange: func(t *testing.T, h *rsmHome, root string) ([]rsmObs, rsmRefusal) {
				engTWriteFile(t, h.items[1].Target, []byte("a third image\n"), 0o600)
				return []rsmObs{{state: "absent"}}, rsmRefusal{
					value: migrate.Refusal{
						Reason:        migrate.RefusalItemOtherImage,
						Path:          root + "/home\\fixture\tA/.claude/model-gateway/model-gateway.js",
						ExpectedImage: migrate.RefusalImageBeforeOrAfter,
						ObservedImage: migrate.RefusalImageOther,
					},
					stderr: rsmRefused(`the interrupted item "` + root + `/home\\fixture\tA/.claude/model-gateway/model-gateway.js" is at neither its before nor its after image`),
				}
			},
		},
		"error: forward/an unreadable supervisor record under a home that needs quoting is refused naming its quoted path": {
			point: rsmPoint{mode: "keep-stopped", kind: rsmAtItem, index: 1, phase: 'D'},
			arrange: func(_ *testing.T, _ *rsmHome, root string) ([]rsmObs, rsmRefusal) {
				record := root + "/home\\fixture\tA/.claude/model-gateway/guardian.pid.json"
				err := &fs.PathError{Op: "open", Path: record, Err: fs.ErrPermission}
				return []rsmObs{{state: "record-unreadable", err: err}}, rsmRefusal{
					value:  migrate.Refusal{Reason: migrate.RefusalRecordUnreadable, Path: record},
					cause:  rsmCause{is: err, path: record},
					stderr: rsmRefused(`could not read supervisor record "` + root + `/home\\fixture\tA/.claude/model-gateway/guardian.pid.json"; retry after resolving the record failure`),
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := rsmBuildAt(t, tt.point, rsmExceptionalHomeName)
			script, want := tt.arrange(t, h, h.f.root)
			h.before = rsmTree(t, h.f.root)
			code, stdout, stderr := h.rsmRun(t, script)
			h.rsmCheckRefusal(t, code, stdout, stderr, want)
		})
	}
}
