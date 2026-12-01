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
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

func TestLegacyPreconditions(t *testing.T) {
	t.Run("error: shadow or non-default StateDir refused before write", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		f.opts.StateDir = filepath.Join(f.root, "shadow-state")
		if err := os.MkdirAll(f.opts.StateDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		before := engTTree(t, f.root)

		var out, errOut bytes.Buffer
		code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 {
			t.Errorf("exit code = %d, want 1", code)
		}
		if diff := gocmp.Diff("", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		wantErr := "model-gateway: migration refused: migration requires the normal state directory.\n"
		if diff := gocmp.Diff(wantErr, errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
		if len(f.installCalls) != 0 || len(f.startCalls) != 0 || len(f.hookCalls) != 0 {
			t.Errorf("unexpected effect calls on StateDir refusal")
		}
		engTAssertTreeEqual(t, "shadow state refusal", before, engTTree(t, f.root))
	})

	nilCases := map[string]struct {
		clear func(*migrate.Effects)
	}{
		"error: nil Check callback refused pre-write":        {clear: func(e *migrate.Effects) { e.Check = nil }},
		"error: nil HookImage callback refused pre-write":    {clear: func(e *migrate.Effects) { e.HookImage = nil }},
		"error: nil RestoreHooks callback refused pre-write": {clear: func(e *migrate.Effects) { e.RestoreHooks = nil }},
		"error: nil Install callback refused pre-write":      {clear: func(e *migrate.Effects) { e.Install = nil }},
		"error: nil Start callback refused pre-write":        {clear: func(e *migrate.Effects) { e.Start = nil }},
		"error: nil Observe callback refused pre-write":      {clear: func(e *migrate.Effects) { e.Observe = nil }},
		"error: nil Stop callback refused pre-write":         {clear: func(e *migrate.Effects) { e.Stop = nil }},
	}
	for name, tt := range nilCases {
		t.Run(name, func(t *testing.T) {
			f := engTNewFixture(t, "keep-stopped")
			fx := f.effects()
			tt.clear(&fx)
			before := engTTree(t, f.root)

			var out, errOut bytes.Buffer
			code := migrate.Forward(t.Context(), f.opts, fx, &out, &errOut)
			if code != 1 {
				t.Errorf("exit code = %d, want 1", code)
			}
			if diff := gocmp.Diff("", out.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			if errOut.Len() == 0 {
				t.Errorf("expected diagnostic on stderr for nil callback")
			}
			if len(f.installCalls) != 0 || len(f.startCalls) != 0 || len(f.hookCalls) != 0 {
				t.Errorf("unexpected effect calls on nil callback refusal")
			}
			engTAssertTreeEqual(t, "nil callback refusal", before, engTTree(t, f.root))
		})
	}

	refusalCases := map[string]struct {
		setup func(t *testing.T, f *engTFixture) []string
		want  string
	}{
		"error: managed hosts block is present": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				hostsFile := filepath.Join(f.root, "hosts")
				f.findings = []string{
					"model-gateway: managed hosts block: " + hostsFile + "; run node " + engTPosixQuote(f.oldCLI) + " remote-control disable --confirm or remove the marked block by hand before the final Node stop.",
					"model-gateway: legacy ANTHROPIC_BASE_URL (process environment); unset ANTHROPIC_BASE_URL or correct it before relaunch.",
				}
				f.checkErr = errors.New("managed hosts block is present in " + hostsFile)
				return append(slices.Clone(f.findings), "model-gateway: migration refused: managed hosts block is present in "+hostsFile+".")
			},
		},
		"error: gateway port is occupied": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				f.checkErr = errors.New("gateway port is occupied")
				return []string{"model-gateway: migration refused: gateway port is occupied."}
			},
		},
		"error: legacy guardian or worker is alive": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				f.checkErr = errors.New("legacy guardian or worker is alive")
				return []string{"model-gateway: migration refused: legacy guardian or worker is alive."}
			},
		},
		"error: legacy plugin is not explicitly disabled in user settings": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				f.checkErr = errors.New("legacy plugin is not explicitly disabled in " + f.userSettings)
				return []string{"model-gateway: migration refused: legacy plugin is not explicitly disabled in " + f.userSettings + "."}
			},
		},
		"error: legacy plugin is not explicitly disabled in shared project settings": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				f.checkErr = errors.New("legacy plugin is not explicitly disabled in " + f.projShared)
				return []string{"model-gateway: migration refused: legacy plugin is not explicitly disabled in " + f.projShared + "."}
			},
		},
		"error: legacy plugin is not explicitly disabled in local project settings": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				f.checkErr = errors.New("legacy plugin is not explicitly disabled in " + f.projLocal)
				return []string{"model-gateway: migration refused: legacy plugin is not explicitly disabled in " + f.projLocal + "."}
			},
		},
		"error: Claude sessions are visible": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				f.checkErr = errors.New("Claude sessions are visible")
				return []string{"model-gateway: migration refused: Claude sessions are visible."}
			},
		},
		"error: attest closed sessions with --sessions-closed": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				f.checkErr = errors.New("attest closed sessions with --sessions-closed")
				return []string{"model-gateway: migration refused: attest closed sessions with --sessions-closed."}
			},
		},
		"error: installed legacy Node CLI not found": {
			setup: func(_ *testing.T, f *engTFixture) []string {
				f.nodeCLI = ""
				f.findings = []string{
					"model-gateway: legacy ANTHROPIC_BASE_URL (process environment); unset ANTHROPIC_BASE_URL or correct it before relaunch.",
					"model-gateway: legacy ANTHROPIC_BASE_URL (effective, " + f.userSettings + "); correct ANTHROPIC_BASE_URL there by hand before relaunch.",
				}
				return append(slices.Clone(f.findings), "model-gateway: migration refused: installed legacy Node CLI not found.")
			},
		},
	}

	for name, tt := range refusalCases {
		t.Run(name, func(t *testing.T) {
			f := engTNewFixture(t, "keep-stopped")
			wantLines := tt.setup(t, f)
			before := engTTree(t, f.root)

			var out, errOut bytes.Buffer
			code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
			if code != 1 {
				t.Errorf("exit code = %d, want 1 (stderr=%q)", code, errOut.String())
			}
			if diff := gocmp.Diff("", out.String()); diff != "" {
				t.Errorf("stdout mismatch (-want +got):\n%s", diff)
			}
			engTCheckSubstringsInOrder(t, "stderr findings and refusal", errOut.String(), wantLines)
			if len(f.installCalls) != 0 || len(f.startCalls) != 0 || len(f.hookCalls) != 0 {
				t.Errorf("unexpected effect calls on precondition refusal")
			}
			engTAssertTreeEqual(t, "precondition refusal", before, engTTree(t, f.root))
		})
	}

	t.Run("error: migration root is busy under exclusive home flock", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		fd, err := unix.Open(f.opts.Home, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("Open(%s): %v", f.opts.Home, err)
		}
		defer func() { _ = unix.Close(fd) }()
		if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
			t.Fatalf("Flock(%s): %v", f.opts.Home, err)
		}
		before := engTTree(t, f.root)

		var out, errOut bytes.Buffer
		code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 {
			t.Errorf("exit code = %d, want 1", code)
		}
		if diff := gocmp.Diff("", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		wantErr := "model-gateway: migration refused: migration root is busy.\n"
		if diff := gocmp.Diff(wantErr, errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
		engTAssertTreeEqual(t, "busy home lock", before, engTTree(t, f.root))
	})

	t.Run("success: URL-only findings print in order without blocking migration", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		ordered := []string{
			"model-gateway: legacy ANTHROPIC_BASE_URL (process environment); unset ANTHROPIC_BASE_URL or correct it before relaunch.",
			"model-gateway: legacy ANTHROPIC_BASE_URL (shadowed, " + f.projShared + "); run cd -- " + engTPosixQuote(f.opts.ProjectDir) + " && node " + engTPosixQuote(f.oldCLI) + " env --write-project or cd -- " + engTPosixQuote(f.opts.ProjectDir) + " && node " + engTPosixQuote(f.oldCLI) + " env --remove.",
			"model-gateway: verify " + f.projShared + "; if the legacy value remains, correct ANTHROPIC_BASE_URL there by hand.",
			"model-gateway: legacy ANTHROPIC_BASE_URL (effective, " + f.userSettings + "); run node " + engTPosixQuote(f.oldCLI) + " env --write-user or node " + engTPosixQuote(f.oldCLI) + " env --remove --write-user.",
		}
		f.findings = ordered

		var out, errOut bytes.Buffer
		code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr=%q)", code, errOut.String())
		}
		if diff := gocmp.Diff("migration committed: keep-stopped\n", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		engTCheckSubstringsInOrder(t, "ordered URL findings", errOut.String(), ordered)
	})
}

func TestReadOnlyDiagnosis(t *testing.T) {
	t.Run("success: primary record with missing PID mirror stays untouched on refusal", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		primaryRecord := filepath.Join(f.opts.StateDir, "guardian.pid.json")
		mirrorPath := filepath.Join(f.opts.StateDir, "guardian.pid")
		engTWriteFile(t, primaryRecord, []byte(`{"pid":999999,"command":"guardian","role":"supervisor"}`+"\n"), 0o600)

		f.findings = []string{
			"model-gateway: legacy ANTHROPIC_BASE_URL (effective, " + f.userSettings + "); run node " + engTPosixQuote(f.oldCLI) + " env --write-user or node " + engTPosixQuote(f.oldCLI) + " env --remove --write-user.",
		}
		f.checkErr = errors.New("legacy guardian or worker is alive")
		before := engTTree(t, f.root)

		var out, errOut bytes.Buffer
		code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 1 {
			t.Errorf("exit code = %d, want 1", code)
		}
		if diff := gocmp.Diff("", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		engTCheckSubstringsInOrder(t, "diagnosis stderr", errOut.String(), []string{
			f.findings[0],
			"model-gateway: migration refused: legacy guardian or worker is alive.",
		})
		if _, err := os.Lstat(mirrorPath); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("missing PID mirror was created or changed: stat err = %v", err)
		}
		engTAssertTreeEqual(t, "read-only diagnosis", before, engTTree(t, f.root))
	})

	t.Run("success: resumed rollback uses manifest.projectDir when caller ProjectDir is missing", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		var out, errOut bytes.Buffer
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Forward setup failed: code=%d stderr=%q", code, errOut.String())
		}

		deletedCwd := filepath.Join(f.root, "deleted-invoking-cwd")
		rbOpts := f.opts
		rbOpts.ProjectDir = deletedCwd

		out.Reset()
		errOut.Reset()
		code := migrate.Rollback(t.Context(), rbOpts, f.effects(), &out, &errOut)
		if code != 0 {
			t.Fatalf("Rollback with missing caller ProjectDir failed: code=%d stderr=%q", code, errOut.String())
		}
		wantOut := engTWantRollbackStdout("migration rolled back; no gateway was started.", f.opts.ProjectDir, f.oldCLI)
		if diff := gocmp.Diff(wantOut, out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		if diff := gocmp.Diff("", errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestForwardAndRollback(t *testing.T) {
	t.Run("success: start migration commits, preserves future breadcrumb, and rolls back cleanly", func(t *testing.T) {
		f := engTNewFixture(t, "start")
		// Seed future-schema breadcrumb and preexisting stop marker.
		futureBread := []byte(`{"schemaVersion":2,"custom":"preserve"}` + "\n")
		engTWriteFile(t, f.breadPath, futureBread, 0o600)
		engTWriteFile(t, f.markerPath, []byte(`{"stoppedAt":"2026-01-01T00:00:00.000Z"}`), 0o600)

		var stableStBefore unix.Stat_t
		if err := unix.Lstat(f.opts.StableBinary, &stableStBefore); err != nil {
			t.Fatalf("Lstat(StableBinary): %v", err)
		}
		preTree := engTTree(t, f.root)

		var markerMissingAtStart bool
		var startIntentGeneration string
		f.onStart = func(_ context.Context, generation, journalDir string) error {
			if _, err := os.Lstat(f.markerPath); errors.Is(err, fs.ErrNotExist) {
				markerMissingAtStart = true
			}
			evBytes, err := os.ReadFile(filepath.Join(journalDir, "events.jsonl"))
			if err != nil {
				return err
			}
			if strings.Contains(string(evBytes), `"op":"start"`) && strings.Contains(string(evBytes), generation) {
				startIntentGeneration = generation
			}
			f.observeState = "serving"
			f.observeRecord = procinfo.Record{
				PID:        5150,
				Command:    "guardian",
				StartedAt:  "2026-12-01T00:00:00Z",
				Role:       "supervisor",
				StateRoot:  f.opts.StateDir,
				Generation: generation,
				Port:       18764,
				Version:    f.opts.Version,
				StartToken: procinfo.StartToken("start-tok-1"),
			}
			return nil
		}

		var out, errOut bytes.Buffer
		code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 0 {
			t.Fatalf("Forward(--start) exit code = %d, want 0 (stderr=%q)", code, errOut.String())
		}
		if diff := gocmp.Diff("migration committed: start\n", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		if diff := gocmp.Diff("", errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
		if !markerMissingAtStart {
			t.Errorf("stop marker was still present when Start ran")
		}
		if len(f.startCalls) != 1 || startIntentGeneration != f.startCalls[0] {
			t.Errorf("start intent generation %q not persisted before Start (%v)", startIntentGeneration, f.startCalls)
		}
		if _, err := os.Lstat(f.projShared); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("absent projShared was created: stat err = %v", err)
		}
		gotBread, err := os.ReadFile(f.breadPath)
		if err != nil || string(gotBread) != string(futureBread) {
			t.Errorf("future breadcrumb mutated: got %q err=%v", gotBread, err)
		}
		gotUser, err := os.ReadFile(f.userSettings)
		if err != nil || !bytes.HasPrefix(gotUser, []byte("\xEF\xBB\xBF")) || !bytes.Contains(gotUser, []byte(`"theme":"solarized"`)) {
			t.Errorf("user settings lost BOM or unrelated scalar: %q (err=%v)", gotUser, err)
		}

		jDir, _, _, jState := engTLatestJournal(t, f.opts.StateDir)
		if jState.Phase != "committed" || jState.EndState != "start" || jState.Torn {
			t.Errorf("unexpected journal state after commit: %+v", jState)
		}
		// Verify modes: journal dir 0700, manifest/events/install-backup 0600, before/1 retains 0755 hard link.
		if dirInfo, err := os.Lstat(jDir); err != nil || dirInfo.Mode().Perm() != 0o700 {
			t.Errorf("%s mode = %v err=%v, want 0700", jDir, dirInfo.Mode().Perm(), err)
		}
		for _, path := range []string{filepath.Join(jDir, "manifest.json"), filepath.Join(jDir, "events.jsonl"), filepath.Join(jDir, "install-backup.json")} {
			info, err := os.Lstat(path)
			if err != nil || info.Mode().Perm() != 0o600 {
				t.Errorf("%s mode = %v err=%v, want 0600", path, info.Mode().Perm(), err)
			}
		}
		var beforeSt unix.Stat_t
		if err := unix.Lstat(filepath.Join(jDir, "before", "1"), &beforeSt); err != nil {
			t.Fatalf("Lstat(before/1): %v", err)
		}
		if beforeSt.Ino != stableStBefore.Ino || beforeSt.Dev != stableStBefore.Dev {
			t.Errorf("journal before/1 is not hard-linked to original stable binary inode")
		}
		if beforeInfo, err := os.Lstat(filepath.Join(jDir, "before", "1")); err != nil || beforeInfo.Mode().Perm() != 0o755 {
			t.Errorf("journal before/1 mode = %v err=%v, want 0755", beforeInfo.Mode().Perm(), err)
		}

		// Same-flag Forward is idempotent; opposite-flag Forward refuses.
		out.Reset()
		errOut.Reset()
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 || out.String() != "migration committed: start\n" {
			t.Errorf("repeat Forward(--start) = (%d, %q, %q), want (0, committed)", code, out.String(), errOut.String())
		}
		if len(f.startCalls) != 1 || len(engTJournalDirs(t, f.opts.StateDir)) != 1 {
			t.Errorf("repeat Forward(--start) re-ran start or added journal")
		}

		wrongOpts := f.opts
		wrongOpts.EndState = "keep-stopped"
		out.Reset()
		errOut.Reset()
		if code := migrate.Forward(t.Context(), wrongOpts, f.effects(), &out, &errOut); code != 1 || out.Len() != 0 || !strings.Contains(errOut.String(), "journal already committed for start") {
			t.Errorf("mismatched Forward(--keep-stopped) = (%d, %q, %q)", code, out.String(), errOut.String())
		}

		// Rollback stops exact recorded supervisor and restores all files, modes, and stop marker.
		out.Reset()
		errOut.Reset()
		code = migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 0 {
			t.Fatalf("Rollback exit code = %d, want 0 (stderr=%q)", code, errOut.String())
		}
		wantOut := engTWantRollbackStdout("migration rolled back; no gateway was started.", f.opts.ProjectDir, f.oldCLI)
		if diff := gocmp.Diff(wantOut, out.String()); diff != "" {
			t.Errorf("rollback stdout mismatch (-want +got):\n%s", diff)
		}
		if diff := gocmp.Diff("", errOut.String()); diff != "" {
			t.Errorf("rollback stderr mismatch (-want +got):\n%s", diff)
		}
		if len(f.stopCalls) != 1 || f.stopCalls[0].Generation != f.startCalls[0] || f.stopCalls[0].PID != 5150 {
			t.Errorf("Stop called with %+v, want generation %q PID 5150", f.stopCalls, f.startCalls[0])
		}
		_, _, _, rbState := engTLatestJournal(t, f.opts.StateDir)
		if rbState.Phase != "rolled-back" || rbState.Torn {
			t.Errorf("unexpected journal state after rollback: %+v", rbState)
		}

		// Verify restored user/project/launcher/stable/marker/breadcrumb match pre-migration bytes and modes.
		for _, p := range []string{f.userSettings, f.projLocal, f.launcherPath, f.opts.StableBinary, f.markerPath, f.breadPath} {
			rel, err := filepath.Rel(f.root, p)
			if err != nil {
				t.Fatalf("Rel(%s): %v", p, err)
			}
			postTree := engTTree(t, f.root)
			if diff := gocmp.Diff(preTree[rel].Data, postTree[rel].Data); diff != "" {
				t.Errorf("restored %s data mismatch (-want +got):\n%s", rel, diff)
			}
			if preTree[rel].Perm != postTree[rel].Perm {
				t.Errorf("restored %s perm = %v, want %v", rel, postTree[rel].Perm, preTree[rel].Perm)
			}
		}
		if _, err := os.Lstat(f.updaterPath); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("originally absent updaterPath was not removed on rollback: err=%v", err)
		}

		// Repeated Rollback is idempotent without calling Stop again.
		out.Reset()
		errOut.Reset()
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 || out.String() != wantOut || len(f.stopCalls) != 1 {
			t.Errorf("repeat Rollback = (%d, %q, stops=%d)", code, out.String(), len(f.stopCalls))
		}

		// Re-migration after terminal rolled-back creates a second journal.
		out.Reset()
		errOut.Reset()
		if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("re-migrate Forward failed: code=%d stderr=%q", code, errOut.String())
		}
		if dirs := engTJournalDirs(t, f.opts.StateDir); len(dirs) != 2 {
			t.Errorf("journal count after re-migration = %d, want 2 (%v)", len(dirs), dirs)
		}
	})

	t.Run("success: keep-stopped writes marker without LF and rolls back without Stop", func(t *testing.T) {
		f := engTNewFixture(t, "keep-stopped")
		var out, errOut bytes.Buffer
		code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut)
		if code != 0 {
			t.Fatalf("Forward(--keep-stopped) exit code = %d, want 0 (stderr=%q)", code, errOut.String())
		}
		if diff := gocmp.Diff("migration committed: keep-stopped\n", out.String()); diff != "" {
			t.Errorf("stdout mismatch (-want +got):\n%s", diff)
		}
		if len(f.startCalls) != 0 {
			t.Errorf("Start called during keep-stopped migration: %v", f.startCalls)
		}
		markerData, err := os.ReadFile(f.markerPath)
		if err != nil {
			t.Fatalf("ReadFile(marker): %v", err)
		}
		if bytes.HasSuffix(markerData, []byte{'\n'}) || !bytes.HasPrefix(markerData, []byte(`{"stoppedAt":"`)) {
			t.Errorf("stop marker = %q, want compact JSON without trailing LF", markerData)
		}
		if info, err := os.Lstat(f.markerPath); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("marker mode = %v err=%v, want 0600", info.Mode().Perm(), err)
		}

		out.Reset()
		errOut.Reset()
		if code := migrate.Rollback(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
			t.Fatalf("Rollback(keep-stopped) failed: code=%d stderr=%q", code, errOut.String())
		}
		if len(f.stopCalls) != 0 {
			t.Errorf("Stop called during keep-stopped rollback")
		}
		if _, err := os.Lstat(f.markerPath); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("created stop marker not removed on rollback: err=%v", err)
		}
	})
}
