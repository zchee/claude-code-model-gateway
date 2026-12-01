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

// engTTempDir returns an isolated temporary directory with all ancestor
// symlinks resolved so descriptor-relative no-follow opens work on macOS.
func engTTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	return dir
}

// engTEntry records the filesystem metadata and content of one path.
type engTEntry struct {
	Type fs.FileMode
	Perm fs.FileMode
	Dev  uint64
	Ino  uint64
	Link string
	Data string
}

// engTTree snapshots every entry under root without following symlinks or
// opening special files.
func engTTree(t *testing.T, root string) map[string]engTEntry {
	t.Helper()
	tree := make(map[string]engTEntry)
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
		e := engTEntry{
			Type: info.Mode().Type(),
			Perm: info.Mode().Perm(),
			Dev:  uint64(st.Dev),
			Ino:  uint64(st.Ino),
		}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			e.Link, err = os.Readlink(path)
			if err != nil {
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
		t.Fatalf("engTTree(%s): %v", root, err)
	}
	return tree
}

// engTWriteFile creates parent directories (0700) and writes path with perm.
func engTWriteFile(t *testing.T, path string, data []byte, perm fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("MkdirAll(%s): %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, data, perm); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
	if err := os.Chmod(path, perm); err != nil {
		t.Fatalf("Chmod(%s): %v", path, err)
	}
}

// engTFixture holds an isolated home, project, source binary and injected Effects
// for exercising Forward and Rollback without touching the host environment.
type engTFixture struct {
	root         string
	opts         migrate.Options
	oldCLI       string
	userSettings string
	projShared   string
	projLocal    string
	regShared    string
	regLocal     string
	launcherPath string
	updaterPath  string
	breadPath    string
	markerPath   string

	snapshotSettings []string
	findings         []string
	checkErr         error
	nodeCLI          string

	observeState  string
	observeRecord procinfo.Record
	observeErr    error

	hookCalls    []string
	restoreCalls []string
	installCalls []string
	startCalls   []string
	stopCalls    []procinfo.Record

	onHookImage func(path string, data []byte) ([]byte, error)
	onInstall   func(ctx context.Context, src, dst, journalDir string) error
	onStart     func(ctx context.Context, generation, journalDir string) error
	onObserve   func(ctx context.Context, generation, journalDir string) (string, procinfo.Record, error)
	onStop      func(ctx context.Context, expected procinfo.Record) error
}

// engTNewFixture creates a standard legacy home ready for forward migration.
func engTNewFixture(t *testing.T, endState string) *engTFixture {
	t.Helper()
	root := engTTempDir(t)
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "work", "my'proj dir")
	stateDir := filepath.Join(home, ".claude", "model-gateway")
	stableBin := filepath.Join(stateDir, "bin", "model-gateway")
	sourceBin := filepath.Join(root, "src-model-gateway")
	pluginRoot := filepath.Join(root, "plugin-root")
	oldCLI := filepath.Join(root, "legacy node", "bin'cli.js")

	for _, dir := range []string{home, project, stateDir, filepath.Dir(stableBin), pluginRoot, filepath.Dir(oldCLI)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("MkdirAll(%s): %v", dir, err)
		}
	}
	engTWriteFile(t, sourceBin, []byte("new-go-binary\n"), 0o755)
	engTWriteFile(t, stableBin, []byte("old-go-binary\n"), 0o755)
	engTWriteFile(t, oldCLI, []byte("#!/usr/bin/env node\n"), 0o755)
	engTWriteFile(t, filepath.Join(pluginRoot, ".claude-plugin", "plugin.json"), []byte(`{"name":"model-gateway","version":"0.57.0"}`+"\n"), 0o600)

	f := &engTFixture{
		root: root,
		opts: migrate.Options{
			Home:         home,
			ProjectDir:   project,
			StateDir:     stateDir,
			StableBinary: stableBin,
			SourceBinary: sourceBin,
			PluginRoot:   pluginRoot,
			Version:      "0.57.0",
			EndState:     endState,
		},
		oldCLI:       oldCLI,
		nodeCLI:      oldCLI,
		userSettings: filepath.Join(home, ".claude", "settings.json"),
		projShared:   filepath.Join(project, ".claude", "settings.json"),
		projLocal:    filepath.Join(project, ".claude", "settings.local.json"),
		regShared:    filepath.Join(root, "reg'proj", ".claude", "settings.json"),
		regLocal:     filepath.Join(root, "reg'proj", ".claude", "settings.local.json"),
		launcherPath: filepath.Join(stateDir, "model-gateway.js"),
		updaterPath:  filepath.Join(stateDir, "update.js"),
		breadPath:    filepath.Join(home, ".claude", "toolshed", "registry", "model-gateway.json"),
		markerPath:   filepath.Join(stateDir, "intentionally-stopped.json"),
		observeState: "absent",
	}

	// Seed legacy launcher and settings files.
	engTWriteFile(t, f.launcherPath, []byte("// legacy node launcher\n"), 0o600)
	engTWriteFile(t, f.userSettings, []byte("\xEF\xBB\xBF{\"theme\":\"solarized\",\"hooks\":{\"SessionStart\":[{\"hooks\":[{\"type\":\"command\",\"command\":\"node legacy-hook\"}]}]}}\n"), 0o644)
	engTWriteFile(t, f.projLocal, []byte("{\"keep\":42,\"hooks\":{\"SessionStart\":[{\"hooks\":[{\"type\":\"command\",\"command\":\"node legacy-hook\"}]}]}}\n"), 0o640)
	// Leave projShared absent so tests verify absent unwired files are skipped.
	f.snapshotSettings = []string{f.userSettings, f.projShared, f.projLocal}

	return f
}

func (f *engTFixture) effects() migrate.Effects {
	return migrate.Effects{
		Check: func(_ context.Context, _ migrate.Options, _ string) (migrate.Snapshot, error) {
			return migrate.Snapshot{
				Settings: slices.Clone(f.snapshotSettings),
				NodeCLI:  f.nodeCLI,
				Findings: slices.Clone(f.findings),
			}, f.checkErr
		},
		HookImage: func(path string, oldData []byte) ([]byte, error) {
			f.hookCalls = append(f.hookCalls, path)
			if f.onHookImage != nil {
				return f.onHookImage(path, oldData)
			}
			return engTReplaceHook(oldData, []byte("node legacy-hook"), []byte("go-readiness-gate")), nil
		},
		RestoreHooks: func(path string, cur, before, after []byte) ([]byte, bool, error) {
			f.restoreCalls = append(f.restoreCalls, path)
			return engTRestoreThreeWay(cur, before, after)
		},
		Install: func(ctx context.Context, src, dst, journalDir string) error {
			f.installCalls = append(f.installCalls, journalDir)
			if f.onInstall != nil {
				return f.onInstall(ctx, src, dst, journalDir)
			}
			return engTDefaultInstall(src, dst, journalDir)
		},
		Start: func(ctx context.Context, generation, journalDir string) error {
			f.startCalls = append(f.startCalls, generation)
			if f.onStart != nil {
				return f.onStart(ctx, generation, journalDir)
			}
			f.observeState = "serving"
			f.observeRecord = procinfo.Record{
				PID:        4242,
				Command:    "guardian",
				StartedAt:  "2026-12-01T00:00:00Z",
				Role:       "supervisor",
				StateRoot:  f.opts.StateDir,
				Generation: generation,
				Port:       18764,
				Version:    f.opts.Version,
				StartToken: procinfo.StartToken("tok-" + generation),
			}
			return nil
		},
		Observe: func(ctx context.Context, generation, journalDir string) (string, procinfo.Record, error) {
			if f.onObserve != nil {
				return f.onObserve(ctx, generation, journalDir)
			}
			return f.observeState, f.observeRecord, f.observeErr
		},
		Stop: func(ctx context.Context, expected procinfo.Record) error {
			f.stopCalls = append(f.stopCalls, expected)
			if f.onStop != nil {
				return f.onStop(ctx, expected)
			}
			f.observeState = "absent"
			f.observeRecord = procinfo.Record{}
			return nil
		},
	}
}

func engTReplaceHook(data, oldHook, newHook []byte) []byte {
	return bytes.ReplaceAll(data, oldHook, newHook)
}

func engTRestoreThreeWay(cur, before, after []byte) ([]byte, bool, error) {
	if bytes.Equal(cur, before) {
		return cur, true, nil
	}
	if bytes.Equal(cur, after) {
		return before, true, nil
	}
	const goHook = "go-readiness-gate"
	const legacyHook = "node legacy-hook"
	if bytes.Contains(after, []byte(goHook)) && bytes.Contains(cur, []byte(goHook)) {
		merged := bytes.ReplaceAll(cur, []byte(goHook), []byte(legacyHook))
		return merged, true, nil
	}
	if bytes.Contains(before, []byte(legacyHook)) && bytes.Contains(cur, []byte(legacyHook)) && !bytes.Contains(cur, []byte(goHook)) {
		return cur, true, nil
	}
	return nil, false, nil
}

type engTBackupRecord struct {
	Path string `json:"path"`
	Dev  uint64 `json:"dev"`
	Ino  uint64 `json:"ino"`
}

func engTDefaultInstall(src, dst, journalDir string) error {
	backupRaw, err := os.ReadFile(filepath.Join(journalDir, "install-backup.json"))
	if err != nil {
		return fmt.Errorf("read install-backup.json: %w", err)
	}
	trimmed := bytes.TrimSuffix(backupRaw, []byte{'\n'})
	if !bytes.Equal(trimmed, []byte("null")) {
		var rec engTBackupRecord
		if err := json.Unmarshal(trimmed, &rec); err != nil {
			return fmt.Errorf("decode install-backup.json: %w", err)
		}
		var dstSt unix.Stat_t
		if err := unix.Lstat(dst, &dstSt); err == nil && uint64(dstSt.Dev) == rec.Dev && uint64(dstSt.Ino) == rec.Ino {
			if _, err := os.Lstat(rec.Path); errors.Is(err, fs.ErrNotExist) {
				if err := os.Link(dst, rec.Path); err != nil {
					return fmt.Errorf("create backup hard link: %w", err)
				}
			}
		}
		var bkSt unix.Stat_t
		if err := unix.Lstat(rec.Path, &bkSt); err != nil {
			return fmt.Errorf("missing required backup %s: %w", rec.Path, err)
		}
		if uint64(bkSt.Dev) != rec.Dev || uint64(bkSt.Ino) != rec.Ino {
			return errors.New("journal is inconsistent")
		}
	}
	srcBytes, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	tmp := filepath.Join(filepath.Dir(dst), ".install-tmp")
	if err := os.WriteFile(tmp, srcBytes, 0o755); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

// engTPosixQuote applies POSIX single-quoting matching contract rules.
func engTPosixQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

// engTJournalDirs returns all non-preparing published journal directory names
// under <stateDir>/migration in lexicographic order.
func engTJournalDirs(t *testing.T, stateDir string) []string {
	t.Helper()
	migRoot := filepath.Join(stateDir, "migration")
	entries, err := os.ReadDir(migRoot)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", migRoot, err)
	}
	var names []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".preparing-") {
			continue
		}
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// engTLatestJournal reads and validates the latest published journal via InspectJournal.
func engTLatestJournal(t *testing.T, stateDir string) (dir string, manifest, events []byte, state migrate.JournalState) {
	t.Helper()
	names := engTJournalDirs(t, stateDir)
	if len(names) == 0 {
		t.Fatalf("no published journal in %s", stateDir)
	}
	dir = filepath.Join(stateDir, "migration", names[len(names)-1])
	var err error
	manifest, err = os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("ReadFile(manifest.json): %v", err)
	}
	events, err = os.ReadFile(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		t.Fatalf("ReadFile(events.jsonl): %v", err)
	}
	state, err = migrate.InspectJournal(manifest, events)
	if err != nil {
		t.Fatalf("InspectJournal(%s): %v", dir, err)
	}
	return dir, manifest, events, state
}

// engTCheckSubstringsInOrder verifies each expected substring appears in s in order.
func engTCheckSubstringsInOrder(t *testing.T, label, s string, want []string) {
	t.Helper()
	pos := 0
	for _, sub := range want {
		idx := strings.Index(s[pos:], sub)
		if idx < 0 {
			t.Errorf("%s missing %q after offset %d in:\n%s", label, sub, pos, s)
			return
		}
		pos += idx + len(sub)
	}
}

// engTWantRollbackStdout returns the exact 6 lines printed by a clean or conflicted rollback.
func engTWantRollbackStdout(firstLine, projectDir, oldCLI string) string {
	qp := engTPosixQuote(projectDir)
	qc := engTPosixQuote(oldCLI)
	return strings.Join([]string{
		firstLine,
		"claude plugin enable model-gateway@eigenwise-toolshed --scope user",
		"cd -- " + qp + " && claude plugin enable model-gateway@eigenwise-toolshed --scope project",
		"cd -- " + qp + " && claude plugin enable model-gateway@eigenwise-toolshed --scope local",
		"# If the Node gateway should serve:",
		"node " + qc + " start",
	}, "\n") + "\n"
}

// engTAssertTreeEqual compares two filesystem snapshots and fails with a diff on mismatch.
func engTAssertTreeEqual(t *testing.T, label string, want, got map[string]engTEntry) {
	t.Helper()
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("%s filesystem tree mismatch (-want +got):\n%s", label, diff)
	}
}
