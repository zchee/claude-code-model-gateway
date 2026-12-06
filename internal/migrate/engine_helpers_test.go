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
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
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
	return engTNewFixtureAt(t, endState, engTTempDir(t), "home")
}

// engTNewFixtureAt creates the standard legacy home of engTNewFixture under root, with homeName as the home's own path
// component, before anything is seeded in it.
func engTNewFixtureAt(t *testing.T, endState, root, homeName string) *engTFixture {
	t.Helper()
	home := filepath.Join(root, homeName)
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

// rsmOtherGeneration is a valid generation UUID that no journal in these rows records.
const rsmOtherGeneration = "7d1f4c2a-9b3e-4f60-8a15-2c6e0b9d4f31"

// The handoff wait of a rerun that finds a start intent open while the port is empty is the allowance the launch
// itself gets for a non-quiet start: launch.StartupLimit, the configured drain time plus 12 s. With no configuration
// reaching the engine these rows only bracket it: at least the 12 s floor and at most the 42 s of the default 30000 ms
// drain, plus rsmPollSlack for the poll that ends the wait. The process tier pins it exactly for the default and for
// one other configuration.
const (
	rsmMinHandoffBudget = 12 * time.Second
	rsmMaxHandoffBudget = 42 * time.Second
	rsmPollSlack        = 2 * time.Second
)

// rsmObserveCap and rsmRealCap bound one rerun. rsmRealCap is the deadline of the rerun's own context, independent
// of every callback; rsmObserveCap stops a rerun that keeps observing on the fake clock. Either fails the row naming
// the cap.
const (
	rsmObserveCap = 100000
	rsmRealCap    = 20 * time.Second
)

// errRsmCause is the cause of every scripted Error observation that a row does not choose itself.
var errRsmCause = errors.New("read supervisor record guardian.pid.json: permission denied")

// rsmObs is one scripted result of Effects.Observe in the existing spelling: the state, the owner record and the
// error.
type rsmObs struct {
	state string
	rec   procinfo.Record
	err   error
}

// rsmClock is a fake clock: Now advances only when the engine waits through it.
type rsmClock struct {
	mu   sync.Mutex
	base time.Time
	off  time.Duration
}

func (c *rsmClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.base.Add(c.off)
}

func (c *rsmClock) wait(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.off += max(d, 0)
	return nil
}

func (c *rsmClock) elapsed() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.off
}

// rsmSeen is one observation as the runtime answered it: when on the fake clock (from the rerun's entry), what it
// answered, and what the home's latest journal showed at that moment.
type rsmSeen struct {
	at         time.Duration
	obs        rsmObs
	commitOpen bool
	reversed   bool
}

// rsmRuntime is the gateway runtime that one home's Effects observe, start and stop. Until a script is set it
// answers absent; a Start that serves makes it answer serving for the started generation, and a Stop makes it answer
// absent. A scripted rerun answers from scriptAt when set, else consumes script in order and repeats its last entry.
//
// Two hooks change the world at a boundary the engine itself creates. onCommitOpen runs once, at the first
// observation made while the latest journal's last event is the commit intent; onReversed runs once, at the first
// observation made while a reverse-auto intent is durable. A hook may change the home, and a non-nil result becomes
// the world: from then on it answers every observation in order, repeating its last entry.
type rsmRuntime struct {
	f      *engTFixture
	clock  *rsmClock
	cancel context.CancelFunc

	script       []rsmObs
	next         int
	scriptAt     func(at time.Duration) rsmObs
	onCommitOpen func() []rsmObs
	onReversed   func() []rsmObs
	world        []rsmObs
	worldNext    int
	commitHooked bool
	revHooked    bool
	startServes  bool
	startErr     error
	onStart      func()
	started      string
	launched     string
	stopped      bool

	watch     bool
	fakeStart time.Duration
	capped    string

	seen       []rsmSeen
	startAt    []time.Duration
	startAfter []int
	stopAt     []time.Duration
	stopFresh  []bool
}

// rsmNewRuntime wires a runtime into f's effects and returns it with a context that carries its fake clock.
func rsmNewRuntime(t *testing.T, f *engTFixture) (*rsmRuntime, context.Context) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	rt := &rsmRuntime{
		f:           f,
		clock:       &rsmClock{base: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)},
		cancel:      cancel,
		startServes: true,
	}
	f.onObserve = rt.observe
	f.onStart = rt.start
	f.onStop = rt.stop
	ctx = migrate.WithClock(ctx, migrate.Clock{Now: rt.clock.now, Wait: rt.clock.wait})
	return rt, ctx
}

// live is the authenticated supervisor record of generation gen in this home.
func (rt *rsmRuntime) live(gen string) procinfo.Record {
	return rt.liveAs(gen, 4242)
}

// liveAs is the authenticated supervisor record of generation gen for process pid.
func (rt *rsmRuntime) liveAs(gen string, pid int) procinfo.Record {
	return procinfo.Record{
		PID:        pid,
		Command:    rt.f.opts.StableBinary + " serve-shim",
		StartedAt:  "2026-12-03T00:00:00Z",
		Role:       "supervisor",
		StateRoot:  rt.f.opts.StateDir,
		Generation: gen,
		Port:       18764,
		Version:    rt.f.opts.Version,
		StartToken: procinfo.StartToken("tok-" + gen + "-" + strconv.Itoa(pid)),
	}
}

// rerun resets every recorded call and arms the script for the invocation under test.
func (rt *rsmRuntime) rerun(script []rsmObs) {
	rt.script, rt.next = script, 0
	rt.started, rt.launched, rt.stopped = "", "", false
	rt.world, rt.worldNext, rt.commitHooked, rt.revHooked = nil, 0, false, false
	rt.seen, rt.startAt, rt.startAfter, rt.stopAt, rt.stopFresh = nil, nil, nil, nil, nil
	rt.f.hookCalls, rt.f.restoreCalls, rt.f.installCalls, rt.f.startCalls, rt.f.stopCalls = nil, nil, nil, nil, nil
	rt.watch, rt.fakeStart, rt.capped = true, rt.clock.elapsed(), ""
}

func (rt *rsmRuntime) at() time.Duration { return rt.clock.elapsed() - rt.fakeStart }

// journalAt reports what the home's latest published journal shows now: whether its last complete event is the
// commit intent, and whether a reverse-auto intent is durable. It reads the state directory itself, so that it does
// not depend on the journal directory an Observe call is given.
func (rt *rsmRuntime) journalAt() (commitOpen, reversed bool) {
	root := filepath.Join(rt.f.opts.StateDir, "migration")
	entries, err := os.ReadDir(root)
	if err != nil {
		return false, false
	}
	latest := ""
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), ".") && e.Name() > latest {
			latest = e.Name()
		}
	}
	if latest == "" {
		return false, false
	}
	data, err := os.ReadFile(filepath.Join(root, latest, "events.jsonl"))
	if err != nil {
		return false, false
	}
	var last rsmEvent
	valid := bytes.LastIndexByte(data, '\n') + 1
	for line := range bytes.Lines(data[:valid]) {
		var e rsmEvent
		if json.Unmarshal(bytes.TrimSuffix(line, []byte{'\n'}), &e) != nil {
			return false, false
		}
		if e.Action == "intent" && e.Op == "reverse-auto" {
			reversed = true
		}
		last = e
	}
	return last.Action == "intent" && last.Op == "commit", reversed
}

func (rt *rsmRuntime) observe(_ context.Context, _, _ string) (string, procinfo.Record, error) {
	commitOpen, reversed := rt.journalAt()
	if rt.watch && len(rt.seen) >= rsmObserveCap {
		if rt.capped == "" {
			rt.capped = fmt.Sprintf("observation cap: the rerun was still observing after %d observations and %s on the fake clock; its context was cancelled", len(rt.seen), rt.at())
		}
		rt.cancel()
		return "unknown", procinfo.Record{}, errors.New("observation cap reached")
	}
	if commitOpen && !rt.commitHooked {
		rt.commitHooked = true
		if rt.onCommitOpen != nil {
			if w := rt.onCommitOpen(); w != nil {
				rt.world, rt.worldNext = w, 0
			}
		}
	}
	if reversed && !rt.revHooked {
		rt.revHooked = true
		if rt.onReversed != nil {
			if w := rt.onReversed(); w != nil {
				rt.world, rt.worldNext = w, 0
			}
		}
	}
	var o rsmObs
	switch {
	case len(rt.world) > 0:
		o = rt.world[min(rt.worldNext, len(rt.world)-1)]
		rt.worldNext++
	case rt.stopped:
		o = rsmObs{state: "absent"}
	case rt.started != "":
		o = rsmObs{state: "serving", rec: rt.live(rt.started)}
	case rt.scriptAt != nil:
		o = rt.scriptAt(rt.at())
	case len(rt.script) == 0:
		o = rsmObs{state: "absent"}
	default:
		o = rt.script[min(rt.next, len(rt.script)-1)]
		rt.next++
	}
	rt.seen = append(rt.seen, rsmSeen{at: rt.at(), obs: o, commitOpen: commitOpen, reversed: reversed})
	return o.state, o.rec, o.err
}

func (rt *rsmRuntime) start(_ context.Context, generation, _ string) error {
	rt.startAt = append(rt.startAt, rt.at())
	rt.startAfter = append(rt.startAfter, len(rt.seen))
	rt.launched = generation
	if rt.onStart != nil {
		rt.onStart()
	}
	if rt.startErr != nil {
		return rt.startErr
	}
	if rt.startServes {
		rt.started = generation
	}
	return nil
}

// stop records whether the signal was revalidated: the observation right before it, with no wait in between, showed
// the very record that is stopped.
func (rt *rsmRuntime) stop(_ context.Context, expected procinfo.Record) error {
	n := len(rt.seen)
	rt.stopAt = append(rt.stopAt, rt.at())
	rt.stopFresh = append(rt.stopFresh, n > 0 && rt.seen[n-1].at == rt.at() && rt.seen[n-1].obs.rec == expected)
	rt.stopped, rt.started = true, ""
	return nil
}

// emptyBefore counts the empty observations made before a reversal intent was durable.
func (rt *rsmRuntime) emptyBefore() int {
	n := 0
	for _, s := range rt.seen {
		if !s.reversed && s.obs.state == "absent" && s.obs.err == nil {
			n++
		}
	}
	return n
}

// emptyAfterIntent counts the empty observations made while the commit intent was durable and its result absent,
// before a reversal intent was durable.
func (rt *rsmRuntime) emptyAfterIntent() int {
	n := 0
	for _, s := range rt.seen {
		if s.commitOpen && !s.reversed && s.obs.state == "absent" && s.obs.err == nil {
			n++
		}
	}
	return n
}

// sawCommitOpen reports whether an observation was made while the commit intent was durable and its result absent.
func (rt *rsmRuntime) sawCommitOpen() bool {
	return slices.ContainsFunc(rt.seen, func(s rsmSeen) bool { return s.commitOpen })
}

// lastCommitOpen is the last observation made while the commit intent was durable and its result absent.
func (rt *rsmRuntime) lastCommitOpen() (rsmObs, bool) {
	for _, v := range slices.Backward(rt.seen) {
		if v.commitOpen {
			return v.obs, true
		}
	}
	return rsmObs{}, false
}

// rsmPointKind names an interruption point of the forward rows of the resume decision table.
type rsmPointKind string

const (
	rsmFresh    rsmPointKind = "before journal publication, with a stale .preparing directory"
	rsmNoEvents rsmPointKind = "protected journal published, no events"
	rsmAtItem   rsmPointKind = "item"
	rsmStartI   rsmPointKind = "start I"
	rsmStartE   rsmPointKind = "start E"
	rsmStartD   rsmPointKind = "start D, before commit intent"
	rsmCommitI  rsmPointKind = "commit I"
	rsmCommitE  rsmPointKind = "commit E (last proof, no durable result)"
	rsmCommitD  rsmPointKind = "commit D"
)

// rsmPoint is one interruption point: the end state, the kind, and for an item point the manifest index and the
// phase, 'I' (durable intent), 'E' (effect done, result not durable) or 'D' (durable result).
type rsmPoint struct {
	mode  string
	kind  rsmPointKind
	index int
	phase byte
}

// rsmImage is a journal image. A regular image whose SHA256 is nil accepts any content of its mode.
type rsmImage struct {
	Kind   string  `json:"kind"`
	Mode   uint32  `json:"mode"`
	SHA256 *string `json:"sha256"`
}

// rsmItem is one manifest item: its role, its target, its link group and its images. data is the before content the
// fixture wrote.
type rsmItem struct {
	ID        uint64   `json:"id"`
	Role      string   `json:"role"`
	Target    string   `json:"target"`
	LinkGroup uint64   `json:"linkGroup"`
	Before    rsmImage `json:"before"`
	After     rsmImage `json:"after"`
	data      []byte
}

// rsmMarker is the manifest index of the stop marker, the last of the fixture's eight items.
const rsmMarker = 7

// rsmRootChars is every byte a temporary root of these rows may hold: printable ASCII other than the backslash and
// the double quote. A refusal line prints such a root verbatim, both as an ordinary path slot and inside a quoted
// one, so an expected line can be written as the root followed by a literal suffix.
const rsmRootChars = " !#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[]^_`abcdefghijklmnopqrstuvwxyz{|}~"

// rsmCheckRoot ends the row before its first Forward when the resolved temporary root holds a byte outside
// rsmRootChars: such a root is outside what the rows support, which is a fixture error, not a verdict on the
// behaviour.
func rsmCheckRoot(t *testing.T, root string) {
	t.Helper()
	for i := range len(root) {
		if !strings.Contains(rsmRootChars, root[i:i+1]) {
			t.Fatalf("fixture error: unsupported temporary root %q", root)
		}
	}
}

// rsmHomeName is the home's path component of an ordinary resume row.
const rsmHomeName = "home"

// rsmExceptionalHomeName is a home path component that a refusal line must quote: it holds a backslash and a tab.
// Every path under it, the stop marker, the publisher's launcher and the supervisor record included, is then
// rendered as a quoted ASCII escape.
const rsmExceptionalHomeName = "home\\fixture\tA"

// rsmNewFixture is the standard fixture home plus one hard-linked settings pair: the registered project's shared
// settings file is a second link of the project's local settings file, so that two manifest items share one inode
// and adoption is checked against link topology, not content alone.
func rsmNewFixture(t *testing.T, mode string) *engTFixture {
	t.Helper()
	return rsmNewFixtureAt(t, mode, rsmHomeName)
}

// rsmNewFixtureAt is rsmNewFixture with homeName as the home's path component, under a resolved temporary root that
// rsmCheckRoot admitted.
func rsmNewFixtureAt(t *testing.T, mode, homeName string) *engTFixture {
	t.Helper()
	root := engTTempDir(t)
	rsmCheckRoot(t, root)
	f := engTNewFixtureAt(t, mode, root, homeName)
	if err := os.MkdirAll(filepath.Dir(f.regShared), 0o700); err != nil {
		t.Fatalf("fixture: MkdirAll(%s): %v", filepath.Dir(f.regShared), err)
	}
	if err := os.Link(f.projLocal, f.regShared); err != nil {
		t.Fatalf("fixture: Link(%s, %s): %v", f.projLocal, f.regShared, err)
	}
	f.snapshotSettings = append(f.snapshotSettings, f.regShared)
	return f
}

// rsmEvent is one events.jsonl line as these rows read it.
type rsmEvent struct {
	Seq        uint64  `json:"seq"`
	Action     string  `json:"action"`
	Op         string  `json:"op"`
	Item       uint64  `json:"item"`
	Generation *string `json:"generation"`
}

func rsmRegular(data []byte, mode uint32) rsmImage {
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	return rsmImage{Kind: "regular", Mode: mode, SHA256: &digest}
}

func rsmReadInput(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("fixture: read %s: %v", path, err)
	}
	return data
}

// rsmWantItems is the manifest inventory a migration of the fixture home must declare, in effect order, specified
// from the fixture's own inputs and the publisher's images, not read back from the engine. Call it before the first
// Forward of the home.
func rsmWantItems(t *testing.T, f *engTFixture) []rsmItem {
	t.Helper()
	manifest := rsmReadInput(t, filepath.Join(f.opts.PluginRoot, ".claude-plugin", "plugin.json"))
	images, err := selfinstall.PublisherFiles(selfinstall.Publication{Home: f.opts.Home, PluginRoot: f.opts.PluginRoot, Version: f.opts.Version, Manifest: manifest})
	if err != nil || len(images) != 3 {
		t.Fatalf("fixture: publisher images = %d, %v", len(images), err)
	}
	stable, launcher := rsmReadInput(t, f.opts.StableBinary), rsmReadInput(t, f.launcherPath)
	user, local := rsmReadInput(t, f.userSettings), rsmReadInput(t, f.projLocal)
	hook := func(b []byte) []byte {
		return engTReplaceHook(b, []byte("node legacy-hook"), []byte("go-readiness-gate"))
	}
	absent := rsmImage{Kind: "absent"}
	marker := rsmItem{ID: 8, Role: "marker", Target: f.markerPath, Before: absent, After: absent}
	if f.opts.EndState == "keep-stopped" {
		marker.After = rsmImage{Kind: "regular", Mode: 0o600}
	}
	// Settings items are ordered by path: the home's file, the registered project's, then the project's own; the last
	// two are one inode, so they form link group 1.
	return []rsmItem{
		{ID: 1, Role: "stable", Target: f.opts.StableBinary, Before: rsmRegular(stable, 0o755), After: rsmRegular(rsmReadInput(t, f.opts.SourceBinary), 0o755), data: stable},
		{ID: 2, Role: "launcher", Target: images[0].Path, Before: rsmRegular(launcher, 0o600), After: rsmRegular(images[0].Data, uint32(images[0].Mode)), data: launcher},
		{ID: 3, Role: "updater", Target: images[1].Path, Before: absent, After: rsmRegular(images[1].Data, uint32(images[1].Mode))},
		{ID: 4, Role: "breadcrumb", Target: images[2].Path, Before: absent, After: rsmRegular(images[2].Data, uint32(images[2].Mode))},
		{ID: 5, Role: "settings", Target: f.userSettings, Before: rsmRegular(user, 0o644), After: rsmRegular(hook(user), 0o644), data: user},
		{ID: 6, Role: "settings", Target: f.regShared, LinkGroup: 1, Before: rsmRegular(local, 0o640), After: rsmRegular(hook(local), 0o640), data: local},
		{ID: 7, Role: "settings", Target: f.projLocal, LinkGroup: 1, Before: rsmRegular(local, 0o640), After: rsmRegular(hook(local), 0o640), data: local},
		marker,
	}
}

// rsmCheckInventory fails unless manifest declares exactly want, item for item.
func rsmCheckInventory(t *testing.T, want []rsmItem, manifest []byte) {
	t.Helper()
	var doc struct {
		Items []rsmItem `json:"items"`
	}
	if err := json.Unmarshal(manifest, &doc); err != nil {
		t.Fatalf("decode manifest.json: %v", err)
	}
	if len(doc.Items) != len(want) {
		t.Fatalf("manifest declares %d items, want the fixture's %d:\n%s", len(doc.Items), len(want), manifest)
	}
	for i, got := range doc.Items {
		w := want[i]
		if got.ID != w.ID || got.Role != w.Role || got.Target != w.Target || got.LinkGroup != w.LinkGroup || !rsmSameImage(got.Before, w.Before) || !rsmSameImage(got.After, w.After) {
			t.Fatalf("manifest item %d = %+v, want %+v", i+1, got, w)
		}
	}
}

func rsmParseEvents(t *testing.T, events []byte) []rsmEvent {
	t.Helper()
	var out []rsmEvent
	valid := bytes.LastIndexByte(events, '\n') + 1
	for line := range bytes.Lines(events[:valid]) {
		var e rsmEvent
		if err := json.Unmarshal(bytes.TrimSuffix(line, []byte{'\n'}), &e); err != nil {
			t.Fatalf("decode event %q: %v", line, err)
		}
		out = append(out, e)
	}
	return out
}

// rsmImageAt reads the image at path without following a final symlink.
func rsmImageAt(t *testing.T, path string) rsmImage {
	t.Helper()
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return rsmImage{Kind: "absent"}
	}
	if err != nil {
		t.Fatalf("Lstat(%s): %v", path, err)
	}
	if !info.Mode().IsRegular() {
		return rsmImage{Kind: info.Mode().Type().String()}
	}
	return rsmRegular(rsmReadInput(t, path), uint32(info.Mode().Perm()))
}

// rsmSameImage compares got with want; a regular want without a digest accepts any content of its mode.
func rsmSameImage(got, want rsmImage) bool {
	if got.Kind != want.Kind {
		return false
	}
	if want.Kind != "regular" {
		return true
	}
	if got.Mode != want.Mode {
		return false
	}
	return want.SHA256 == nil || (got.SHA256 != nil && *got.SHA256 == *want.SHA256)
}

// rsmRewind puts item it back to its before image and its topology before the effect. The stable binary is linked
// again from the journal's protected pre-image in jDir, which is the inode the journal recorded, and the backup link
// that only the install effect creates is removed. A settings file whose link group already has a member rewound in
// this pass (rewound maps a group to that member) is linked to it. Every other item is written from the fixture's
// own input.
func rsmRewind(t *testing.T, it rsmItem, jDir string, rewound map[uint64]string) {
	t.Helper()
	if err := os.Remove(it.Target); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("fixture: remove %s: %v", it.Target, err)
	}
	switch {
	case it.Before.Kind != "regular":
	case it.Role == "stable":
		raw := rsmReadInput(t, filepath.Join(jDir, "install-backup.json"))
		var rec engTBackupRecord
		if err := json.Unmarshal(bytes.TrimSuffix(raw, []byte{'\n'}), &rec); err != nil || rec.Path == "" {
			t.Fatalf("fixture: install-backup.json %q: %v", raw, err)
		}
		if err := os.Remove(rec.Path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("fixture: remove the install backup %s: %v", rec.Path, err)
		}
		if err := os.Link(filepath.Join(jDir, "before", strconv.FormatUint(it.ID, 10)), it.Target); err != nil {
			t.Fatalf("fixture: link the protected pre-image back to %s: %v", it.Target, err)
		}
		var st unix.Stat_t
		if err := unix.Lstat(it.Target, &st); err != nil || uint64(st.Dev) != rec.Dev || uint64(st.Ino) != rec.Ino {
			t.Fatalf("fixture: the rewound stable binary is not the inode the journal recorded (%d, %d): %+v, %v", rec.Dev, rec.Ino, st, err)
		}
	case it.LinkGroup > 0 && rewound[it.LinkGroup] != "":
		if err := os.Link(rewound[it.LinkGroup], it.Target); err != nil {
			t.Fatalf("fixture: link %s to its group's %s: %v", it.Target, rewound[it.LinkGroup], err)
		}
	default:
		engTWriteFile(t, it.Target, it.data, fs.FileMode(it.Before.Mode))
	}
	if it.LinkGroup > 0 && rewound[it.LinkGroup] == "" {
		rewound[it.LinkGroup] = it.Target
	}
}

// rsmInode is the device and inode of path, without following a final symlink.
func rsmInode(t *testing.T, path string) [2]uint64 {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatalf("Lstat(%s): %v", path, err)
	}
	return [2]uint64{uint64(st.Dev), uint64(st.Ino)}
}

// rsmIntendedMarker is the stop marker's intended image as the manifest in jDir declares it. For --start it is the
// fixture's absent image. For --keep-stopped it is a regular file of mode 0600 whose digest the manifest declares,
// and the journal's after image must hash to that digest and hold a stop record with its stoppedAt time; content that
// merely has the mode is not the intended image.
func rsmIntendedMarker(t *testing.T, jDir string, want rsmItem) rsmImage {
	t.Helper()
	if want.After.Kind != "regular" {
		return want.After
	}
	var doc struct {
		Items []rsmItem `json:"items"`
	}
	if err := json.Unmarshal(rsmReadInput(t, filepath.Join(jDir, "manifest.json")), &doc); err != nil {
		t.Fatalf("decode manifest.json: %v", err)
	}
	i := slices.IndexFunc(doc.Items, func(it rsmItem) bool { return it.ID == want.ID })
	if i < 0 || doc.Items[i].After.Kind != "regular" || doc.Items[i].After.Mode != 0o600 || doc.Items[i].After.SHA256 == nil {
		t.Fatalf("the manifest declares no regular 0600 marker image with a digest for item %d: %+v", want.ID, doc.Items)
	}
	declared := doc.Items[i].After
	blob := rsmReadInput(t, filepath.Join(jDir, "after", strconv.FormatUint(want.ID, 10)))
	if got := rsmRegular(blob, 0o600); *got.SHA256 != *declared.SHA256 {
		t.Errorf("the journal's marker image hashes to %s, the manifest declares %s", *got.SHA256, *declared.SHA256)
	}
	var rec struct {
		StoppedAt string `json:"stoppedAt"`
	}
	if err := json.Unmarshal(blob, &rec); err != nil {
		t.Errorf("the intended marker %q is not a stop record: %v", blob, err)
	} else if _, err := time.Parse(time.RFC3339Nano, rec.StoppedAt); err != nil {
		t.Errorf("the intended marker %q has no stoppedAt time: %v", blob, err)
	}
	return declared
}

// rsmEntry is the complete metadata and content of one path, read without following a final symlink. Only the
// access time is left out, because reading changes it.
type rsmEntry struct {
	Mode  fs.FileMode
	UID   uint32
	GID   uint32
	Nlink uint64
	Size  int64
	Data  string
	Link  string
	Dev   uint64
	Ino   uint64
	Mtime int64
	Ctime int64
}

// rsmTree inventories every path under root: kind and every mode bit, owner, link count, size, content, link target,
// device, inode, and modification and change times. A transient write that leaves the same bytes still changes a
// time or an inode.
func rsmTree(t *testing.T, root string) map[string]rsmEntry {
	t.Helper()
	tree := make(map[string]rsmEntry)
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
		e := rsmEntry{
			Mode:  info.Mode(),
			UID:   st.Uid,
			GID:   st.Gid,
			Nlink: uint64(st.Nlink),
			Size:  info.Size(),
			Dev:   uint64(st.Dev),
			Ino:   uint64(st.Ino),
			Mtime: st.Mtim.Nano(),
			Ctime: st.Ctim.Nano(),
		}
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
		t.Fatalf("rsmTree(%s): %v", root, err)
	}
	return tree
}

// rsmHome is one home brought to an interruption point, with the journal as the point left it. effected is the
// number of items whose target holds the after image at the point.
type rsmHome struct {
	f        *engTFixture
	rt       *rsmRuntime
	ctx      context.Context
	point    rsmPoint
	jDir     string
	gen      string
	items    []rsmItem
	events   []byte
	effected int
	before   map[string]rsmEntry

	// boundary and boundaryCalls are the home and the effect calls (Start, Stop, Install, RestoreHooks) at the
	// boundary a row injected its change at; nil until the rerun reaches it.
	boundary      map[string]rsmEntry
	boundaryCalls [4]int

	// refusal is the value the rerun's refusal sink received; zero when the rerun ended without a refusal.
	refusal migrate.Refusal
}

// rsmBuild brings a fresh home to point and verifies the point before returning: the manifest against the fixture's
// inventory, the replayed phase and pending operation, and every item's target against its before or after image.
// A failure of the build is a failure of the fixture or of the first Forward, and says which.
func rsmBuild(t *testing.T, p rsmPoint) *rsmHome {
	t.Helper()
	return rsmBuildAt(t, p, rsmHomeName)
}

// rsmBuildAt is rsmBuild with homeName as the home's path component.
func rsmBuildAt(t *testing.T, p rsmPoint, homeName string) *rsmHome {
	t.Helper()
	f := rsmNewFixtureAt(t, p.mode, homeName)
	rt, ctx := rsmNewRuntime(t, f)
	h := &rsmHome{f: f, rt: rt, ctx: ctx, point: p, items: rsmWantItems(t, f)}
	if p.kind == rsmFresh {
		engTWriteFile(t, filepath.Join(f.opts.StateDir, "migration", ".preparing-0123456789abcdef", "manifest.json"), []byte(`{"schema":1,`), 0o600)
		h.before = rsmTree(t, f.root)
		return h
	}

	setupCtx, cancel := context.WithTimeout(ctx, rsmRealCap)
	defer cancel()
	var out, errOut bytes.Buffer
	if code := migrate.Forward(setupCtx, f.opts, f.effects(), &out, &errOut); code != 0 {
		t.Fatalf("setup: the first Forward(%s) = %d, stderr %q", p.mode, code, errOut.String())
	}
	jDir, manifest, events, _ := engTLatestJournal(t, f.opts.StateDir)
	rsmCheckInventory(t, h.items, manifest)
	h.jDir = jDir
	h.items[rsmMarker].After = rsmIntendedMarker(t, jDir, h.items[rsmMarker])
	parsed := rsmParseEvents(t, events)
	lines := bytes.SplitAfter(events, []byte{'\n'})
	index := func(action, op string, item uint64) int {
		i := slices.IndexFunc(parsed, func(e rsmEvent) bool { return e.Action == action && e.Item == item && (op == "" || e.Op == op) })
		if i < 0 {
			t.Fatalf("setup: no %s %s item %d in:\n%s", action, op, item, events)
		}
		return i
	}
	keep, effected := len(parsed), len(h.items)
	wantPhase, wantOp, wantItem := "forward", "", uint64(0)
	switch p.kind {
	case rsmNoEvents:
		keep, effected = 0, 0
	case rsmAtItem:
		it := h.items[p.index]
		switch p.phase {
		case 'I':
			keep, effected = index("intent", "", it.ID)+1, p.index
			wantOp, wantItem = parsed[keep-1].Op, it.ID
		case 'E':
			keep, effected = index("intent", "", it.ID)+1, p.index+1
			wantOp, wantItem = parsed[keep-1].Op, it.ID
		case 'D':
			keep, effected = index("done", "", it.ID)+1, p.index+1
		default:
			t.Fatalf("fixture: unknown phase %q", p.phase)
		}
	case rsmStartI, rsmStartE:
		keep, wantOp = index("intent", "start", 0)+1, "start"
	case rsmStartD:
		keep = index("done", "start", 0) + 1
	case rsmCommitI, rsmCommitE:
		keep, wantOp = index("intent", "commit", 0)+1, "commit"
	case rsmCommitD:
		wantPhase = "committed"
	default:
		t.Fatalf("fixture: unknown point kind %q", p.kind)
	}
	rewound := make(map[uint64]string)
	for _, it := range h.items[effected:] {
		rsmRewind(t, it, jDir, rewound)
	}
	h.effected = effected
	h.events = bytes.Join(lines[:keep], nil)
	engTWriteFile(t, filepath.Join(jDir, "events.jsonl"), h.events, 0o600)
	for _, e := range parsed[:keep] {
		if e.Op == "start" && e.Generation != nil {
			h.gen = *e.Generation
		}
	}

	st, err := migrate.InspectJournal(manifest, h.events)
	if err != nil {
		t.Fatalf("fixture: InspectJournal at %s: %v", rsmPointLabel(p), err)
	}
	if st.Phase != wantPhase || st.PendingOp != wantOp || st.PendingItem != wantItem || st.Torn {
		t.Fatalf("fixture: point %s replays as %+v, want phase %q pending %q item %d", rsmPointLabel(p), st, wantPhase, wantOp, wantItem)
	}
	for i, it := range h.items {
		want := it.After
		if i >= effected {
			want = it.Before
		}
		if got := rsmImageAt(t, it.Target); !rsmSameImage(got, want) {
			t.Fatalf("fixture: point %s leaves item %d (%s) at %+v, want %+v", rsmPointLabel(p), it.ID, it.Role, got, want)
		}
	}
	// Members of a link group on the same side of the point share one inode; members on both sides do not.
	for i, a := range h.items {
		for j, b := range h.items[i+1:] {
			if a.LinkGroup == 0 || a.LinkGroup != b.LinkGroup {
				continue
			}
			same := (i < effected) == (i+1+j < effected)
			if (rsmInode(t, a.Target) == rsmInode(t, b.Target)) != same {
				t.Fatalf("fixture: point %s leaves link group %d with items %d and %d sharing an inode = %t, want %t", rsmPointLabel(p), a.LinkGroup, a.ID, b.ID, !same, same)
			}
		}
	}
	if (p.mode == "start" && p.kind != rsmNoEvents && p.kind != rsmAtItem) != (h.gen != "") {
		t.Fatalf("fixture: point %s journals generation %q", rsmPointLabel(p), h.gen)
	}
	h.before = rsmTree(t, f.root)
	return h
}

// rsmPointLabel names a point as the decision table does.
func rsmPointLabel(p rsmPoint) string {
	if p.kind != rsmAtItem {
		return p.mode + "/" + string(p.kind)
	}
	return fmt.Sprintf("%s/item %d/%c", p.mode, p.index+1, p.phase)
}

// rsmScript is the observation script of column c at the home's point, in the existing spelling of Effects.Observe.
// With a journaled generation, Pending is one authenticated pending observation of that generation followed by a
// serving one, so that the bounded wait redispatches on a match. Without one it is an unauthenticated pending
// observation, which the admission refuses at once; the foreign observation after it keeps a tree that does not
// observe at admission from polling the pending start until the real-time cap.
func (h *rsmHome) rsmScript(t *testing.T, c migrate.ObservationCategory) []rsmObs {
	t.Helper()
	rt := h.rt
	switch c {
	case migrate.ObservationEmpty:
		return []rsmObs{{state: "absent"}}
	case migrate.ObservationMatch:
		return []rsmObs{{state: "serving", rec: rt.live(h.gen)}}
	case migrate.ObservationOther:
		return []rsmObs{{state: "serving", rec: rt.live(rsmOtherGeneration)}}
	case migrate.ObservationForeign:
		return []rsmObs{{state: "foreign"}}
	case migrate.ObservationPending:
		if h.gen == "" {
			return []rsmObs{{state: "pending"}, {state: "foreign"}}
		}
		return []rsmObs{{state: "pending", rec: rt.live(h.gen)}, {state: "serving", rec: rt.live(h.gen)}}
	case migrate.ObservationError:
		return []rsmObs{{state: "unknown", err: errRsmCause}}
	}
	t.Fatalf("row: no observation script for column %q", c)
	return nil
}

// rsmMarkBoundary records the home and the effect calls made so far, at the boundary where a row changes the world:
// a refusal after it is compared with this state, which keeps the work admitted before it.
func (h *rsmHome) rsmMarkBoundary(t *testing.T) {
	t.Helper()
	f := h.f
	h.boundary = rsmTree(t, f.root)
	h.boundaryCalls = [4]int{len(f.startCalls), len(f.stopCalls), len(f.installCalls), len(f.restoreCalls)}
}

// rsmCause is what a refusal's Cause must be: nil when every field is zero; the very error a row injected, reached by
// errors.Is (and for a path error, an *fs.PathError of path in its chain); an error whose text is a fixed literal; or
// any non-nil error.
type rsmCause struct {
	is   error
	path string
	text string
	set  bool
}

// rsmRefusal is the refusal a row expects: the typed value with its Cause left nil, what that Cause must be, and the
// whole stderr, which the row builds from literals and from the ids its fixture recorded.
type rsmRefusal struct {
	value  migrate.Refusal
	cause  rsmCause
	stderr string
}

// rsmRefused is the whole stderr of a refusal line with body, standing alone: the fixed prefix, body, a period and a
// line feed.
func rsmRefused(body string) string {
	return "model-gateway: migration refused: " + body + ".\n"
}

// rsmCheckValue compares the refusal value got with want field by field, and its Cause with cause.
func rsmCheckValue(t *testing.T, got, want migrate.Refusal, cause rsmCause) {
	t.Helper()
	fields := got
	fields.Cause = nil
	if diff := gocmp.Diff(want, fields); diff != "" {
		t.Errorf("refusal value mismatch, Cause aside (-want +got):\n%s", diff)
	}
	switch {
	case cause.is != nil:
		if !errors.Is(got.Cause, cause.is) {
			t.Errorf("refusal cause = %v, want the injected error %v in its chain", got.Cause, cause.is)
		}
		if cause.path != "" {
			var pe *fs.PathError
			if !errors.As(got.Cause, &pe) || pe.Path != cause.path {
				t.Errorf("refusal cause = %v, want an *fs.PathError of %s in its chain", got.Cause, cause.path)
			}
		}
	case cause.text != "":
		if got.Cause == nil || got.Cause.Error() != cause.text {
			t.Errorf("refusal cause = %v, want an error whose text is %q", got.Cause, cause.text)
		}
	case cause.set:
		if got.Cause == nil {
			t.Error("refusal cause = nil, want the error behind the refusal")
		}
	default:
		if got.Cause != nil {
			t.Errorf("refusal cause = %v, want nil", got.Cause)
		}
	}
}

// rsmCheckStreams compares status, stdout and the whole stderr with what a refusal must print.
func rsmCheckStreams(t *testing.T, code int, stdout, stderr, wantStderr string) {
	t.Helper()
	if code != 1 {
		t.Errorf("status = %d, want 1 (stderr %q)", code, stderr)
	}
	if stdout != "" {
		t.Errorf("stdout = %q, want empty", stdout)
	}
	if diff := gocmp.Diff(wantStderr, stderr); diff != "" {
		t.Errorf("stderr mismatch (-want +got):\n%s", diff)
	}
}

// rsmCheckLateRefusal checks a refusal made after the boundary rsmMarkBoundary recorded: status 1, empty stdout, the
// whole stderr and the refusal value as want states them, no effect called after the boundary, and the complete
// inventory under the fixture root exactly as it was at the boundary.
func (h *rsmHome) rsmCheckLateRefusal(t *testing.T, code int, stdout, stderr string, want rsmRefusal) {
	t.Helper()
	if h.boundary == nil {
		t.Fatalf("the rerun never reached the boundary the row changes the world at: status %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	rsmCheckStreams(t, code, stdout, stderr, want.stderr)
	rsmCheckValue(t, h.refusal, want.value, want.cause)
	f := h.f
	if got := [4]int{len(f.startCalls), len(f.stopCalls), len(f.installCalls), len(f.restoreCalls)}; got != h.boundaryCalls {
		t.Errorf("effect calls (Start, Stop, Install, RestoreHooks) = %v, %v at the boundary: want none after it", got, h.boundaryCalls)
	}
	if diff := gocmp.Diff(h.boundary, rsmTree(t, f.root)); diff != "" {
		t.Errorf("inventory changed after the boundary on a refusal (-boundary +after):\n%s", diff)
	}
}

// rsmRun reruns Forward with the home's own end state under script, within a deadline of its own, and returns its
// status and output; the refusal sink of the rerun is h.refusal, zeroed first. A rerun that reaches the deadline or
// the observation cap fails the row naming the cap.
func (h *rsmHome) rsmRun(t *testing.T, script []rsmObs) (int, string, string) {
	t.Helper()
	h.rt.rerun(script)
	h.refusal = migrate.Refusal{}
	ctx, cancel := context.WithTimeout(migrate.WithRefusal(h.ctx, &h.refusal), rsmRealCap)
	defer cancel()
	var out, errOut bytes.Buffer
	code := migrate.Forward(ctx, h.f.opts, h.f.effects(), &out, &errOut)
	h.rt.watch = false
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Errorf("real-time cap: the rerun was still running after %s; its context was cancelled", rsmRealCap)
	}
	if h.rt.capped != "" {
		t.Error(h.rt.capped)
	}
	return code, out.String(), errOut.String()
}

// rsmFinalEvents reads the latest journal's events after the rerun.
func (h *rsmHome) rsmFinalEvents(t *testing.T) ([]rsmEvent, migrate.JournalState, []byte) {
	t.Helper()
	_, _, events, st := engTLatestJournal(t, h.f.opts.StateDir)
	return rsmParseEvents(t, events), st, events
}

func rsmCount(events []rsmEvent, action, op string) int {
	n := 0
	for _, e := range events {
		if e.Action == action && e.Op == op {
			n++
		}
	}
	return n
}

// rsmStartGenerations lists the generation of every start event with the given action.
func rsmStartGenerations(events []rsmEvent, action string) []string {
	var out []string
	for _, e := range events {
		if e.Op == "start" && e.Action == action && e.Generation != nil {
			out = append(out, *e.Generation)
		}
	}
	return out
}

// rsmFileStat is the identity and content of one file that a refusal must leave as it was.
type rsmFileStat struct {
	Data  string
	Mode  fs.FileMode
	Dev   uint64
	Ino   uint64
	Nlink uint64
}

func rsmStatFile(t *testing.T, path string) rsmFileStat {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatalf("Lstat(%s): %v", path, err)
	}
	return rsmFileStat{Data: string(rsmReadInput(t, path)), Mode: fs.FileMode(st.Mode & 0o7777), Dev: uint64(st.Dev), Ino: uint64(st.Ino), Nlink: uint64(st.Nlink)}
}

// rsmCheckRefusal checks a refusal with no mutation: status 1, empty stdout, the whole stderr and the refusal value as
// want states them, no effect that acts on the home or a process, and the complete inventory under the fixture root
// unchanged.
func (h *rsmHome) rsmCheckRefusal(t *testing.T, code int, stdout, stderr string, want rsmRefusal) {
	t.Helper()
	rsmCheckStreams(t, code, stdout, stderr, want.stderr)
	rsmCheckValue(t, h.refusal, want.value, want.cause)
	// HookImage only computes bytes; every effect that acts on the home or a process is counted.
	f := h.f
	if len(f.startCalls) != 0 || len(f.stopCalls) != 0 || len(f.installCalls) != 0 || len(f.restoreCalls) != 0 {
		t.Errorf("effects called on a refusal: Start %v, Stop %v, Install %v, RestoreHooks %v", f.startCalls, f.stopCalls, f.installCalls, f.restoreCalls)
	}
	if diff := gocmp.Diff(h.before, rsmTree(t, f.root)); diff != "" {
		t.Errorf("inventory changed on a refusal (-before +after):\n%s", diff)
	}
}

// rsmLostStream is the whole stderr of an automatic reversal selected because the recorded start gen was proved lost:
// the cause line, then the outcome line of a completed reversal. These fixtures restore no item with a notice.
func rsmLostStream(gen string) string {
	return "model-gateway: the recorded start " + gen + " is no longer serving.\n" + "model-gateway: migration failed; changes rolled back.\n"
}

// rsmUnreadyCause is the cause line of an automatic reversal selected because the authenticated pending start gen
// could not become ready within its allowance.
func rsmUnreadyCause(gen string) string {
	return "model-gateway: the recorded start " + gen + " could not become ready within the launch allowance.\n"
}

// rsmCheckCompensated checks an automatic reversal: status 1, empty stdout, the whole stderr wantStderr, no refusal
// value, the journal rolled back with exactly one reverse-auto intent and no commit result, and starts Start calls.
func (h *rsmHome) rsmCheckCompensated(t *testing.T, code int, stdout, stderr string, starts int, wantStderr string) {
	t.Helper()
	rsmCheckStreams(t, code, stdout, stderr, wantStderr)
	if h.refusal != (migrate.Refusal{}) {
		t.Errorf("refusal value = %+v on a completed compensation, want none", h.refusal)
	}
	events, st, raw := h.rsmFinalEvents(t)
	if st.Phase != "rolled-back" {
		t.Errorf("journal phase = %q, want rolled-back:\n%s", st.Phase, raw)
	}
	if n := rsmCount(events, "intent", "reverse-auto"); n != 1 {
		t.Errorf("reverse-auto intents = %d, want exactly 1:\n%s", n, raw)
	}
	if n := rsmCount(events, "done", "commit"); n != 0 {
		t.Errorf("commit results = %d, want 0:\n%s", n, raw)
	}
	if len(h.f.startCalls) != starts {
		t.Errorf("Start calls = %v, want %d", h.f.startCalls, starts)
	}
}

// rsmCheckLossProved checks that a reversal for a lost start came only after the port was observed empty twice
// before the reversal was written: the admission and its recheck.
func (h *rsmHome) rsmCheckLossProved(t *testing.T) {
	t.Helper()
	if n := h.rt.emptyBefore(); n < 2 {
		t.Errorf("empty observations before the reversal = %d, want the loss rechecked (at least 2)", n)
	}
}

// rsmCheckLossProvedAfterIntent checks that a reversal after a commit intent came only after the port was observed
// empty twice while that intent was durable: one late empty answer is a loss only once a recheck confirms it.
func (h *rsmHome) rsmCheckLossProvedAfterIntent(t *testing.T) {
	t.Helper()
	if n := h.rt.emptyAfterIntent(); n < 2 {
		t.Errorf("empty observations after the commit intent and before the reversal = %d, want the loss rechecked (at least 2)", n)
	}
}

// rsmCheckCommitted checks a rerun that ends committed: status 0, the receipt line, one commit pair, every item at
// the fixture's after image (the stop marker at the manifest's intended image), the members of a link group sharing
// one inode, an observation made while the commit intent was durable and its result absent, and for
// --start exactly one start intent whose generation is the one result. starts is the number of Start calls the rerun
// may make and installs the number of Install calls. Every item already effected at the point is left untouched:
// same inode, content and times.
func (h *rsmHome) rsmCheckCommitted(t *testing.T, code int, stdout, stderr string, starts, installs int) {
	t.Helper()
	if code != 0 {
		t.Errorf("status = %d, want 0 (stderr %q)", code, stderr)
	}
	if want := "migration committed: " + h.point.mode + "\n"; stdout != want {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
	// Check passes without findings, no release fails and a commit has no notices: a clean rerun prints nothing on
	// stderr.
	if diff := gocmp.Diff("", stderr); diff != "" {
		t.Errorf("stderr on a committed rerun mismatch (-want +got):\n%s", diff)
	}
	if h.refusal != (migrate.Refusal{}) {
		t.Errorf("refusal value = %+v on a committed rerun, want none", h.refusal)
	}
	events, st, raw := h.rsmFinalEvents(t)
	if st.Phase != "committed" || st.Torn {
		t.Errorf("journal = %+v, want committed and whole", st)
	}
	if rsmCount(events, "intent", "commit") != 1 || rsmCount(events, "done", "commit") != 1 || rsmCount(events, "intent", "reverse-auto") != 0 {
		t.Errorf("want exactly one commit pair and no reversal:\n%s", raw)
	}
	if !h.rt.sawCommitOpen() {
		t.Error("the commit result was appended without an observation made after the commit intent was durable")
	}
	intents, results := rsmStartGenerations(events, "intent"), rsmStartGenerations(events, "done")
	switch h.point.mode {
	case "start":
		if len(intents) != 1 || len(results) != 1 || intents[0] != results[0] {
			t.Errorf("start intents %v and results %v, want one of each with one generation:\n%s", intents, results, raw)
		}
		if h.gen != "" && (len(intents) != 1 || intents[0] != h.gen) {
			t.Errorf("start generation %v, want the journaled %q", intents, h.gen)
		}
		if len(h.f.startCalls) != starts || (starts == 1 && len(intents) == 1 && h.f.startCalls[0] != intents[0]) {
			t.Errorf("Start calls = %v, want %d with the journaled generation %v", h.f.startCalls, starts, intents)
		}
	default:
		if len(intents) != 0 || len(h.f.startCalls) != 0 {
			t.Errorf("keep-stopped journal starts %v, Start calls %v, want none", intents, h.f.startCalls)
		}
	}
	if len(h.f.stopCalls) != 0 {
		t.Errorf("Stop calls = %v, want none", h.f.stopCalls)
	}
	if len(h.f.installCalls) != installs {
		t.Errorf("Install calls = %d, want %d", len(h.f.installCalls), installs)
	}
	after := rsmTree(t, h.f.root)
	jDir, _, _, _ := engTLatestJournal(t, h.f.opts.StateDir)
	for i, it := range h.items {
		want := it.After
		if i == rsmMarker {
			want = rsmIntendedMarker(t, jDir, it)
		}
		if got := rsmImageAt(t, it.Target); !rsmSameImage(got, want) {
			t.Errorf("item %d (%s) = %+v, want its after image %+v", it.ID, it.Role, got, want)
		}
		for _, other := range h.items[i+1:] {
			if it.LinkGroup > 0 && other.LinkGroup == it.LinkGroup && rsmInode(t, it.Target) != rsmInode(t, other.Target) {
				t.Errorf("items %d and %d of link group %d no longer share one inode", it.ID, other.ID, it.LinkGroup)
			}
		}
		if i < h.effected && h.before != nil {
			rel, err := filepath.Rel(h.f.root, it.Target)
			if err != nil {
				t.Fatal(err)
			}
			// Linking a later member of its group to an effected item raises that item's link count and change time,
			// and nothing else of it.
			kept := func(e rsmEntry) rsmEntry {
				if it.LinkGroup > 0 {
					e.Nlink, e.Ctime = 0, 0
				}
				return e
			}
			if diff := gocmp.Diff(kept(h.before[rel]), kept(after[rel])); diff != "" {
				t.Errorf("item %d (%s), effected before the rerun, was rewritten (-before +after):\n%s", it.ID, it.Role, diff)
			}
		}
	}
}
