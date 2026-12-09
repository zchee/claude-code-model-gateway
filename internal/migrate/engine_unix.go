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

package migrate

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// maxBinaryFile bounds the streaming read of the source/stable executable.
	maxBinaryFile = 512 << 20
	// journalNameCandidates bounds collision retries when publishing a journal directory.
	journalNameCandidates = 16
	// startPollInterval bounds polling of a pending start handoff.
	startPollInterval = 300 * time.Millisecond
	// startPollTimeout bounds waiting for a pending start handoff to reach serving.
	startPollTimeout = 42 * time.Second
)

var errLaunchIdentityUnresolved = errors.New("launch identity unresolved")

type installBackupRecord struct {
	Path string `json:"path"`
	Dev  uint64 `json:"dev"`
	Ino  uint64 `json:"ino"`
}

type restorePlan struct {
	Result string        `json:"result"`
	Input  *journalImage `json:"input"`
	Output *journalImage `json:"output"`
	Target string        `json:"target"`
	Link   *string       `json:"link"`
}

type restoreConflictReceipt struct {
	Result    string  `json:"result"`
	Input     any     `json:"input"`
	Output    any     `json:"output"`
	Target    string  `json:"target"`
	Link      *string `json:"link"`
	EntryType string  `json:"entryType"`
	LinkText  *string `json:"linkText"`
}

type historySummary struct {
	hasLatest    bool
	latestName   string
	latestAt     time.Time
	latestDir    string
	latestState  JournalState
	manifest     []byte
	events       []byte
	preparing    []string
	preparingIDs map[string]unix.Stat_t
}

func scanHistory(stateDir string, scopes ...*migrationStorage) (historySummary, error) {
	var sum historySummary
	var storage *migrationStorage
	if len(scopes) != 0 {
		storage = scopes[0]
	}
	var root *migrationRoot
	var found bool
	var err error
	rootPath := filepath.Join(stateDir, migrationDirName)
	if storage == nil {
		root, found, err = openMigrationRoot(stateDir)
		if root != nil {
			defer root.close()
		}
	} else {
		root, found, err = openAnchoredMigrationRoot(storage.anchor)
		if found {
			storage.dirs[rootPath] = &migrationDirectory{file: root.dir, parent: storage.anchor.Gateway(), name: migrationDirName}
			err = storage.check()
		}
	}
	if err != nil || !found {
		return sum, err
	}

	for {
		names, listErr := root.nextNames(listBatch)
		for _, name := range names {
			path := filepath.Join(rootPath, name)
			if strings.HasPrefix(name, preparingPrefix) {
				if storage != nil {
					var st unix.Stat_t
					if err := statMigrationAt(root.dir, name, &st); err != nil {
						if errors.Is(err, fs.ErrNotExist) {
							continue
						}
						return historySummary{}, &fs.PathError{Op: "inspect preparation", Path: path, Err: err}
					}
					if sum.preparingIDs == nil {
						sum.preparingIDs = make(map[string]unix.Stat_t)
					}
					sum.preparingIDs[name] = st
				}
				sum.preparing = append(sum.preparing, name)
				continue
			}
			at, err := time.Parse(journalNameLayout, name)
			if err != nil || at.Format(journalNameLayout) != name {
				return historySummary{}, fmt.Errorf("migration root entry %q is not a valid journal name", name)
			}
			var manifest, events []byte
			if storage == nil {
				manifest, events, err = root.readJournal(name)
			} else {
				manifest, events, err = storage.readJournal(path)
			}
			if err != nil {
				return historySummary{}, err
			}
			st, err := InspectJournal(manifest, events)
			if err != nil {
				return historySummary{}, err
			}
			older, olderState := name, st
			if !sum.hasLatest || at.After(sum.latestAt) {
				older, olderState = sum.latestName, sum.latestState
				if older != "" && storage != nil {
					storage.forgetJournal(sum.latestDir)
				}
				sum.hasLatest = true
				sum.latestName = name
				sum.latestAt = at
				sum.latestDir = path
				sum.latestState = st
				sum.manifest = manifest
				sum.events = events
			} else if storage != nil {
				storage.forgetJournal(path)
			}
			if older != "" && unfinished(olderState) {
				return historySummary{}, fmt.Errorf("unfinished older journal %s", older)
			}
		}
		if errors.Is(listErr, io.EOF) {
			break
		}
		if listErr != nil {
			return historySummary{}, listErr
		}
	}
	return sum, storage.check()
}

func forwardPlatform(ctx context.Context, o Options, fx Effects, out, errOut io.Writer) int {
	ctx, fx, unlock, lockReason := beginMigration(ctx, o, fx)
	if unlock == nil {
		writeRefusal(errOut, lockReason)
		return 1
	}
	defer unlock()

	hist, err := scanHistory(o.StateDir, fx.storage)
	if err != nil {
		writeJournalRefusal(errOut, err)
		return 1
	}

	if hist.hasLatest && hist.latestState.Phase != phaseRolledBack {
		switch hist.latestState.Phase {
		case phaseCommitted:
			if hist.latestState.Torn {
				writeRefusal(errOut, "journal is inconsistent")
				return 1
			}
			if o.EndState != hist.latestState.EndState {
				writeRefusal(errOut, "journal already committed for "+hist.latestState.EndState)
				return 1
			}
			_, _ = fmt.Fprintf(out, "migration committed: %s\n", hist.latestState.EndState)
			return 0
		case phaseRollback:
			m, _, parsed, err := replayJournal(hist.manifest, hist.events)
			if err != nil {
				writeRefusal(errOut, "journal is inconsistent")
				return 1
			}
			if !hasReverseAuto(parsed) || o.EndState != m.EndState {
				writeRefusal(errOut, "rollback in progress")
				return 1
			}
			events, err := trimTornTail(hist.latestDir, hist.events, hist.latestState, fx.storage)
			if err != nil {
				writeJournalRefusal(errOut, err)
				return 1
			}
			return runRollback(ctx, o, fx, out, errOut, hist.latestDir, m, events, true)
		case phaseForward:
			if o.EndState != hist.latestState.EndState {
				writeRefusal(errOut, "migration in progress for "+hist.latestState.EndState)
				return 1
			}
			m, _, _, err := replayJournal(hist.manifest, hist.events)
			if err != nil {
				writeRefusal(errOut, "journal is inconsistent")
				return 1
			}
			events, err := trimTornTail(hist.latestDir, hist.events, hist.latestState, fx.storage)
			if err != nil {
				writeJournalRefusal(errOut, err)
				return 1
			}
			return runForward(ctx, o, fx, out, errOut, hist.latestDir, m, events)
		}
	}

	// Fresh migration (no published journals, or latest is terminal rolled-back).
	if err := checkClean("projectDir", o.ProjectDir); err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	snap, checkErr := fx.Check(ctx, o, "")
	for _, f := range snap.Findings {
		_, _ = io.WriteString(errOut, strings.TrimSuffix(f, "\n")+"\n")
	}
	if checkErr != nil {
		writeRefusal(errOut, checkErr.Error())
		return 1
	}
	if snap.NodeCLI == "" {
		writeRefusal(errOut, "installed legacy Node CLI not found")
		return 1
	}

	if err := cleanupPreparing(o.StateDir, hist, fx.storage); err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	jDir, m, reason := prepareJournal(o, fx, snap, hist)
	if reason != "" {
		writeRefusal(errOut, reason)
		return 1
	}
	return runForward(ctx, o, fx, out, errOut, jDir, m, nil)
}

func rollbackPlatform(ctx context.Context, o Options, fx Effects, out, errOut io.Writer) int {
	ctx, fx, unlock, lockReason := beginMigration(ctx, o, fx)
	if unlock == nil {
		writeRefusal(errOut, lockReason)
		return 1
	}
	defer unlock()

	hist, err := scanHistory(o.StateDir, fx.storage)
	if err != nil {
		writeJournalRefusal(errOut, err)
		return 1
	}
	if !hist.hasLatest {
		writeRefusal(errOut, "no migration journal")
		return 1
	}

	m, r, parsed, err := replayJournal(hist.manifest, hist.events)
	if err != nil {
		writeRefusal(errOut, "journal is inconsistent")
		return 1
	}
	if hist.latestState.Phase == phaseRolledBack {
		if hist.latestState.Torn {
			writeRefusal(errOut, "journal is inconsistent")
			return 1
		}
		return replayTerminalRollback(m, parsed, out, errOut)
	}

	events, err := trimTornTail(hist.latestDir, hist.events, hist.latestState, fx.storage)
	if err != nil {
		writeJournalRefusal(errOut, err)
		return 1
	}
	if err := fx.storage.validateTargets(o, m.Items); err != nil {
		writeJournalRefusal(errOut, err)
		return 1
	}
	if r.phase == phaseForward || r.phase == phaseCommitted {
		nextSeq := uint64(len(parsed)) + 1
		fx.report(opReverse, 0, nextSeq, PhasePrepared)
		ev, err := fx.storage.appendJournalEvent(hist.latestDir, nextSeq, actionIntent, opReverse, 0, nil, nil, nil)
		if err != nil {
			writeRefusal(errOut, err.Error())
			return 1
		}
		fx.report(opReverse, 0, nextSeq, PhaseIntentDurable)
		events = append(events, ev...)
		fx.report(opReverse, 0, nextSeq, PhaseEffectDone)
		ev, err = fx.storage.appendJournalEvent(hist.latestDir, nextSeq+1, actionDone, opReverse, 0, nil, nil, nil)
		if err != nil {
			writeRefusal(errOut, err.Error())
			return 1
		}
		fx.report(opReverse, 0, nextSeq, PhaseResultDurable)
		events = append(events, ev...)
	}
	return runRollback(ctx, o, fx, out, errOut, hist.latestDir, m, events, false)
}

func writeJournalRefusal(errOut io.Writer, err error) {
	if errors.Is(err, configanchor.ErrChanged) {
		writeRefusal(errOut, err.Error())
		return
	}
	writeRefusal(errOut, "journal is inconsistent")
}

func hasReverseAuto(events []journalEvent) bool {
	for _, e := range events {
		if e.Action == actionIntent && e.Op == opReverseAuto {
			return true
		}
	}
	return false
}

func trimTornTail(jDir string, events []byte, st JournalState, scopes ...*migrationStorage) ([]byte, error) {
	storage := onlyStorage(scopes)
	if !st.Torn {
		return events, nil
	}
	p := filepath.Join(jDir, eventsName)
	f, err := storage.openEvent(p, os.O_WRONLY)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if err := f.Truncate(int64(st.ValidBytes)); err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	return slices.Clone(events[:st.ValidBytes]), nil
}

func cleanupPreparing(stateDir string, hist historySummary, storage *migrationStorage) error {
	migRoot := filepath.Join(stateDir, migrationDirName)
	for _, name := range hist.preparing {
		if !strings.HasPrefix(name, preparingPrefix) {
			continue
		}
		path := filepath.Join(migRoot, name)
		if storage == nil {
			_ = os.RemoveAll(path)
			continue
		}
		if expected, ok := hist.preparingIDs[name]; ok {
			if err := storage.cleanupStalePreparation(path, expected); errors.Is(err, configanchor.ErrChanged) {
				return err
			}
		}
	}
	return storage.check()
}

func randomHex(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type preparedItem struct {
	item       journalItem
	beforeData []byte
	afterData  []byte
	hardLink   bool
	beforeDev  uint64
	beforeIno  uint64
}

func prepareJournal(o Options, fx Effects, snap Snapshot, hist historySummary) (string, *journalManifest, string) {
	storage := fx.storage
	migRoot := filepath.Join(o.StateDir, migrationDirName)
	if err := storage.prepareRoot(migRoot); err != nil {
		return "", nil, err.Error()
	}

	randSuffix, err := randomHex(8)
	if err != nil {
		return "", nil, err.Error()
	}
	prepDir := filepath.Join(migRoot, preparingPrefix+randSuffix)
	if err := storage.makeDirectory(prepDir); err != nil {
		return "", nil, err.Error()
	}
	cleanupPrep := true
	defer func() {
		if cleanupPrep {
			storage.cleanupPreparation(prepDir)
		}
	}()
	for _, sub := range []string{"before", "after", "restore"} {
		if err := storage.makeDirectory(filepath.Join(prepDir, sub)); err != nil {
			return "", nil, err.Error()
		}
	}

	var items []preparedItem
	var nextID uint64 = 1

	// 1. Stable binary.
	stableItem, backupRec, reason := prepareStableItem(o, nextID, fx.storage)
	if reason != "" {
		return "", nil, reason
	}
	items = append(items, stableItem)
	nextID++

	// 2. Launcher and updater.
	launcherPath := filepath.Join(o.StateDir, "model-gateway.js")
	launcherItem, err := preparePublishedItem(nextID, roleLauncher, launcherPath, []byte(launcherImage), fx.storage)
	if err != nil {
		return "", nil, err.Error()
	}
	items = append(items, launcherItem)
	nextID++

	updaterPath := filepath.Join(o.StateDir, "update.js")
	updaterItem, err := preparePublishedItem(nextID, roleUpdater, updaterPath, []byte(updaterImage), fx.storage)
	if err != nil {
		return "", nil, err.Error()
	}
	items = append(items, updaterItem)
	nextID++

	// 3. Optional breadcrumb when PluginRoot is non-empty.
	if o.PluginRoot != "" {
		breadItem, err := prepareBreadcrumbItem(o, nextID, fx.storage)
		if err != nil {
			return "", nil, err.Error()
		}
		items = append(items, breadItem)
		nextID++
	}

	// 4. Settings files in lexicographic path order.
	settingsItems, err := prepareSettingsItems(snap.Settings, fx.HookImage, nextID, fx.storage)
	if err != nil {
		return "", nil, err.Error()
	}
	items = append(items, settingsItems...)
	nextID += uint64(len(settingsItems))

	// 5. Stop marker.
	markerItem, err := prepareMarkerItem(o, nextID, fx.storage)
	if err != nil {
		return "", nil, err.Error()
	}
	items = append(items, markerItem)

	manifest := &journalManifest{
		Schema:     1,
		EndState:   o.EndState,
		OldCLI:     snap.NodeCLI,
		ProjectDir: o.ProjectDir,
		Items:      make([]journalItem, 0, len(items)),
	}
	for i := range items {
		it := &items[i]
		manifest.Items = append(manifest.Items, it.item)
		idStr := strconv.FormatUint(it.item.ID, 10)
		if it.item.Before.Kind == kindRegular {
			beforePath := filepath.Join(prepDir, "before", idStr)
			if it.hardLink {
				if err := storage.link(it.item.Target, beforePath); err != nil {
					if errors.Is(err, unix.EXDEV) {
						return "", nil, "cannot hard-link the previous stable binary across devices"
					}
					return "", nil, fmt.Sprintf("hard-link %s: %v", it.item.Target, err)
				}
			} else {
				if err := storage.writePrivate(beforePath, it.beforeData, 0o600); err != nil {
					return "", nil, err.Error()
				}
			}
		}
		if it.item.After.Kind == kindRegular {
			afterPath := filepath.Join(prepDir, "after", idStr)
			if err := storage.writePrivate(afterPath, it.afterData, 0o600); err != nil {
				return "", nil, err.Error()
			}
		}
	}

	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return "", nil, err.Error()
	}
	manifestBytes = append(manifestBytes, '\n')
	if err := storage.writePrivate(filepath.Join(prepDir, manifestName), manifestBytes, 0o600); err != nil {
		return "", nil, err.Error()
	}
	if err := storage.writePrivate(filepath.Join(prepDir, eventsName), nil, 0o600); err != nil {
		return "", nil, err.Error()
	}
	var backupBytes []byte
	if backupRec == nil {
		backupBytes = []byte("null\n")
	} else {
		backupBytes, err = json.Marshal(backupRec)
		if err != nil {
			return "", nil, err.Error()
		}
		backupBytes = append(backupBytes, '\n')
	}
	if err := storage.writePrivate(filepath.Join(prepDir, "install-backup.json"), backupBytes, 0o600); err != nil {
		return "", nil, err.Error()
	}
	if err := storage.writePrivate(filepath.Join(prepDir, "launch.claim"), nil, 0o600); err != nil {
		return "", nil, err.Error()
	}
	for _, d := range []string{
		filepath.Join(prepDir, "before"),
		filepath.Join(prepDir, "after"),
		filepath.Join(prepDir, "restore"),
		prepDir,
	} {
		if err := storage.syncDirectory(d); err != nil {
			return "", nil, err.Error()
		}
	}

	baseTS := time.Now().UTC()
	if hist.hasLatest && !baseTS.After(hist.latestAt) {
		baseTS = hist.latestAt.Add(time.Nanosecond)
	}
	for i := range journalNameCandidates {
		candName := baseTS.Add(time.Duration(i) * time.Nanosecond).Format(journalNameLayout)
		candPath := filepath.Join(migRoot, candName)
		var st unix.Stat_t
		if err := storage.lstat(candPath, &st); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, configanchor.ErrChanged) {
			if err != nil {
				return "", nil, err.Error()
			}
			continue
		}
		if err := storage.moveDirectory(prepDir, candPath); err != nil {
			if errors.Is(err, unix.EEXIST) || errors.Is(err, unix.ENOTEMPTY) || errors.Is(err, unix.EISDIR) {
				continue
			}
			return "", nil, err.Error()
		}
		if err := storage.syncDirectory(migRoot); err != nil {
			return "", nil, err.Error()
		}
		cleanupPrep = false
		if err := storage.guardJournal(candPath); err != nil {
			return "", nil, err.Error()
		}
		return candPath, manifest, ""
	}
	return "", nil, "journal name collision"
}

func prepareStableItem(o Options, id uint64, scopes ...*migrationStorage) (preparedItem, *installBackupRecord, string) {
	storage := onlyStorage(scopes)
	if err := checkClean("stable binary", o.StableBinary); err != nil {
		return preparedItem{}, nil, err.Error()
	}
	if err := checkClean("source binary", o.SourceBinary); err != nil {
		return preparedItem{}, nil, err.Error()
	}
	srcData, srcMode, _, _, err := readBoundedRegularPath(o.SourceBinary, maxBinaryFile)
	if err != nil {
		return preparedItem{}, nil, fmt.Sprintf("read source binary: %v", err)
	}
	_ = srcMode
	srcDigest := sha256Hex(srcData)

	beforeImg, beforeData, beforeDev, beforeIno, err := storage.inspectImage(o.StableBinary, maxBinaryFile)
	if err != nil {
		return preparedItem{}, nil, err.Error()
	}
	afterImg := journalImage{
		Kind:   kindRegular,
		Mode:   stableMode,
		SHA256: &srcDigest,
	}
	var backupRec *installBackupRecord
	if beforeImg.Kind == kindRegular {
		if sameDigest(beforeImg.SHA256, afterImg.SHA256) && beforeImg.Mode&untrustedWrite == 0 {
			afterImg = beforeImg
		} else {
			backupPath, err := selectFreeBackupPath(o.StableBinary, storage)
			if err != nil {
				return preparedItem{}, nil, err.Error()
			}
			backupRec = &installBackupRecord{
				Path: backupPath,
				Dev:  beforeDev,
				Ino:  beforeIno,
			}
		}
	}

	return preparedItem{
		item: journalItem{
			ID:      id,
			Role:    roleStable,
			Path:    o.StableBinary,
			Target:  o.StableBinary,
			Aliases: []journalAlias{},
			Before:  beforeImg,
			After:   afterImg,
		},
		beforeData: beforeData,
		afterData:  srcData,
		hardLink:   beforeImg.Kind == kindRegular,
		beforeDev:  beforeDev,
		beforeIno:  beforeIno,
	}, backupRec, ""
}

func selectFreeBackupPath(stablePath string, scopes ...*migrationStorage) (string, error) {
	storage := onlyStorage(scopes)
	for n := 1; n <= 1024; n++ {
		cand := fmt.Sprintf("%s.old-prior-%d", stablePath, n)
		var st unix.Stat_t
		if err := storage.lstat(cand, &st); errors.Is(err, fs.ErrNotExist) {
			return cand, nil
		}
	}
	return "", errors.New("no free backup path for prior binary")
}

func preparePublishedItem(id uint64, role, path string, afterData []byte, scopes ...*migrationStorage) (preparedItem, error) {
	storage := onlyStorage(scopes)
	beforeImg, beforeData, _, _, err := storage.inspectImage(path, maxJournalFile)
	if err != nil {
		return preparedItem{}, err
	}
	afterDigest := sha256Hex(afterData)
	return preparedItem{
		item: journalItem{
			ID:      id,
			Role:    role,
			Path:    path,
			Target:  path,
			Aliases: []journalAlias{},
			Before:  beforeImg,
			After:   journalImage{Kind: kindRegular, Mode: publishedMode, SHA256: &afterDigest},
		},
		beforeData: beforeData,
		afterData:  afterData,
	}, nil
}

func prepareBreadcrumbItem(o Options, id uint64, scopes ...*migrationStorage) (preparedItem, error) {
	storage := onlyStorage(scopes)
	if err := checkClean("plugin root", o.PluginRoot); err != nil {
		return preparedItem{}, err
	}
	breadPath := filepath.Join(o.Home, ".claude", "toolshed", "registry", "model-gateway.json")
	beforeImg, beforeData, _, _, err := storage.inspectImage(breadPath, maxJournalFile)
	if err != nil {
		return preparedItem{}, err
	}
	if beforeImg.Kind == kindRegular && isFutureBreadcrumb(beforeData) {
		return preparedItem{
			item: journalItem{
				ID:      id,
				Role:    roleBreadcrumb,
				Path:    breadPath,
				Target:  breadPath,
				Aliases: []journalAlias{},
				Before:  beforeImg,
				After:   beforeImg,
			},
			beforeData: beforeData,
			afterData:  beforeData,
		}, nil
	}

	manifestPath := filepath.Join(o.PluginRoot, ".claude-plugin", "plugin.json")
	pluginManifest, _, _, _, err := readBoundedRegularPath(manifestPath, maxJournalFile)
	if err != nil {
		return preparedItem{}, fmt.Errorf("read plugin manifest %s: %w", manifestPath, err)
	}
	catalogPath := filepath.Join(o.StateDir, "catalog.json")
	breadData, err := renderBreadcrumb(o.PluginRoot, o.Version, catalogPath, pluginManifest)
	if err != nil {
		return preparedItem{}, err
	}
	afterDigest := sha256Hex(breadData)
	return preparedItem{
		item: journalItem{
			ID:      id,
			Role:    roleBreadcrumb,
			Path:    breadPath,
			Target:  breadPath,
			Aliases: []journalAlias{},
			Before:  beforeImg,
			After:   journalImage{Kind: kindRegular, Mode: publishedMode, SHA256: &afterDigest},
		},
		beforeData: beforeData,
		afterData:  breadData,
	}, nil
}

func prepareSettingsItems(paths []string, hookImage func(string, []byte) ([]byte, error), startID uint64, scopes ...*migrationStorage) ([]preparedItem, error) {
	storage := onlyStorage(scopes)
	sorted := slices.Clone(paths)
	slices.Sort(sorted)

	type fileIdentity struct {
		dev, ino uint64
	}
	byTarget := make(map[string]int)
	seenEntry := make(map[string]bool)
	var items []preparedItem
	var ids []fileIdentity

	for _, p := range sorted {
		key := entryKey(p)
		if seenEntry[key] {
			continue
		}
		seenEntry[key] = true

		info, err := os.Lstat(p)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var link *string
		if info.Mode()&fs.ModeSymlink != 0 {
			lt, err := os.Readlink(p)
			if err != nil {
				return nil, err
			}
			link = &lt
			if err := checkLink(link); err != nil {
				return nil, err
			}
		}
		resolved, err := filepath.EvalSymlinks(p)
		if err != nil {
			return nil, fmt.Errorf("resolve settings symlink %s: %w", p, err)
		}
		if err := storage.bindSettings(p, resolved, link); err != nil {
			return nil, err
		}
		if idx, exists := byTarget[resolved]; exists {
			items[idx].item.Aliases = append(items[idx].item.Aliases, journalAlias{Path: p, Link: link})
			continue
		}

		oldBytes, mode, dev, ino, err := storage.readRegular(resolved, maxJournalFile)
		if err != nil {
			return nil, err
		}
		newBytes, err := hookImage(p, oldBytes)
		if err := errors.Join(err, storage.check()); err != nil {
			return nil, err
		}
		if bytes.Equal(newBytes, oldBytes) {
			continue
		}

		oldDigest := sha256Hex(oldBytes)
		newDigest := sha256Hex(newBytes)
		idx := len(items)
		byTarget[resolved] = idx
		ids = append(ids, fileIdentity{dev: dev, ino: ino})
		items = append(items, preparedItem{
			item: journalItem{
				ID:      startID + uint64(idx),
				Role:    roleSettings,
				Path:    p,
				Target:  resolved,
				Link:    link,
				Aliases: []journalAlias{},
				Before:  journalImage{Kind: kindRegular, Mode: uint32(mode), SHA256: &oldDigest},
				After:   journalImage{Kind: kindRegular, Mode: uint32(mode), SHA256: &newDigest},
			},
			beforeData: oldBytes,
			afterData:  newBytes,
			beforeDev:  dev,
			beforeIno:  ino,
		})
	}

	// Assign positive LinkGroup IDs in order of first appearance for shared inodes with >= 2 distinct targets.
	counts := make(map[fileIdentity]int)
	for _, id := range ids {
		counts[id]++
	}
	groupNum := make(map[fileIdentity]uint64)
	var nextGroup uint64 = 1
	for i, id := range ids {
		if counts[id] < 2 {
			continue
		}
		g, ok := groupNum[id]
		if !ok {
			g = nextGroup
			nextGroup++
			groupNum[id] = g
		}
		items[i].item.LinkGroup = g
	}
	return items, nil
}

func prepareMarkerItem(o Options, id uint64, scopes ...*migrationStorage) (preparedItem, error) {
	storage := onlyStorage(scopes)
	markerPath := filepath.Join(o.StateDir, "intentionally-stopped.json")
	beforeImg, beforeData, _, _, err := storage.inspectImage(markerPath, maxJournalFile)
	if err != nil {
		return preparedItem{}, err
	}
	var afterImg journalImage
	var afterData []byte
	if o.EndState == endStateStart {
		afterImg = journalImage{Kind: kindAbsent}
	} else {
		if beforeImg.Kind == kindRegular {
			afterImg = beforeImg
			afterData = beforeData
		} else {
			ts := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
			afterData = fmt.Appendf(nil, `{"stoppedAt":%q}`, ts)
			digest := sha256Hex(afterData)
			afterImg = journalImage{Kind: kindRegular, Mode: publishedMode, SHA256: &digest}
		}
	}
	return preparedItem{
		item: journalItem{
			ID:      id,
			Role:    roleMarker,
			Path:    markerPath,
			Target:  markerPath,
			Aliases: []journalAlias{},
			Before:  beforeImg,
			After:   afterImg,
		},
		beforeData: beforeData,
		afterData:  afterData,
	}, nil
}

func runForward(ctx context.Context, o Options, fx Effects, out, errOut io.Writer, jDir string, _ *journalManifest, events []byte) int {
	rawManifest, err := fx.storage.readFile(filepath.Join(jDir, manifestName))
	if err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	m, r, parsed, err := replayJournal(rawManifest, events)
	if err != nil {
		writeRefusal(errOut, "journal is inconsistent")
		return 1
	}
	if err := fx.storage.validateTargets(o, m.Items); err != nil {
		writeJournalRefusal(errOut, err)
		return 1
	}
	nextSeq := uint64(len(parsed)) + 1

	// Resolve an interrupted forward intent if one is currently open.
	if len(r.open) > 0 {
		in := r.open[len(r.open)-1]
		switch in.Op {
		case opInstall, opPublish, opSettings, opMarker:
			it := &m.Items[r.forward]
			done, err := resolveInterruptedForwardItem(ctx, fx, jDir, m.EndState, it, collectLinkTargets(m.Items[:r.forward]))
			if err != nil {
				return triggerReverseAuto(ctx, o, fx, out, errOut, jDir, m, events, err)
			}
			if done {
				fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
				ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, in.Op, in.Item, in.Pre, in.Post, nil)
				if err != nil {
					writeRefusal(errOut, err.Error())
					return 1
				}
				fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
				events = append(events, ev...)
			}
		case opStart:
			ok, err := completeStartIntent(ctx, fx, jDir, r.generation)
			if err != nil || !ok {
				if errors.Is(err, configanchor.ErrChanged) {
					writeRefusal(errOut, err.Error())
					return 1
				}
				if errors.Is(err, errLaunchIdentityUnresolved) {
					writeRefusal(errOut, errLaunchIdentityUnresolved.Error())
					return 1
				}
				return triggerReverseAuto(ctx, o, fx, out, errOut, jDir, m, events, err)
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
			ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opStart, 0, nil, nil, &r.generation)
			if err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
			events = append(events, ev...)
		case opCommit:
			if err := verifyForwardEndState(ctx, fx, jDir, m, r.generation); err != nil {
				return triggerReverseAuto(ctx, o, fx, out, errOut, jDir, m, events, err)
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
			if _, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opCommit, 0, nil, nil, nil); err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
			if err := fx.storage.check(); err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			_, _ = fmt.Fprintf(out, "migration committed: %s\n", m.EndState)
			return 0
		}
		_, r, parsed, err = replayJournal(rawManifest, events)
		if err != nil {
			writeRefusal(errOut, "journal is inconsistent")
			return 1
		}
		nextSeq = uint64(len(parsed)) + 1
	}

	linkTargets := collectLinkTargets(m.Items[:r.forward])

	for r.forward < len(m.Items) {
		it := &m.Items[r.forward]
		op := roleOp[it.Role]
		seq := nextSeq
		fx.report(op, it.ID, seq, PhasePrepared)
		ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionIntent, op, it.ID, it.Before.SHA256, it.After.SHA256, nil)
		if err != nil {
			writeRefusal(errOut, err.Error())
			return 1
		}
		fx.report(op, it.ID, seq, PhaseIntentDurable)
		events = append(events, ev...)
		nextSeq++

		if err := applyForwardItem(ctx, fx, jDir, m.EndState, it, linkTargets); err != nil {
			return triggerReverseAuto(ctx, o, fx, out, errOut, jDir, m, events, err)
		}
		fx.report(op, it.ID, seq, PhaseEffectDone)

		ev, err = fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, op, it.ID, it.Before.SHA256, it.After.SHA256, nil)
		if err != nil {
			writeRefusal(errOut, err.Error())
			return 1
		}
		fx.report(op, it.ID, seq, PhaseResultDurable)
		events = append(events, ev...)
		nextSeq++
		r.forward++
	}

	if m.EndState == endStateStart && r.start == startNone {
		gen, err := newUUIDv4()
		if err != nil {
			writeRefusal(errOut, err.Error())
			return 1
		}
		seq := nextSeq
		fx.report(opStart, 0, seq, PhasePrepared)
		ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionIntent, opStart, 0, nil, nil, &gen)
		if err != nil {
			writeRefusal(errOut, err.Error())
			return 1
		}
		fx.report(opStart, 0, seq, PhaseIntentDurable)
		events = append(events, ev...)
		nextSeq++
		r.generation = gen

		ok, err := completeStartIntent(ctx, fx, jDir, gen)
		if err != nil || !ok {
			return triggerReverseAuto(ctx, o, fx, out, errOut, jDir, m, events, err)
		}
		fx.report(opStart, 0, seq, PhaseEffectDone)
		if _, err = fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opStart, 0, nil, nil, &gen); err != nil {
			writeRefusal(errOut, err.Error())
			return 1
		}
		fx.report(opStart, 0, seq, PhaseResultDurable)
		nextSeq++
	} else if m.EndState == endStateKeepStopped {
		if err := verifyForwardEndState(ctx, fx, jDir, m, ""); err != nil {
			return triggerReverseAuto(ctx, o, fx, out, errOut, jDir, m, events, err)
		}
	}

	seq := nextSeq
	fx.report(opCommit, 0, seq, PhasePrepared)
	if _, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionIntent, opCommit, 0, nil, nil, nil); err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	fx.report(opCommit, 0, seq, PhaseIntentDurable)
	nextSeq++
	fx.report(opCommit, 0, seq, PhaseEffectDone)
	if _, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opCommit, 0, nil, nil, nil); err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	fx.report(opCommit, 0, seq, PhaseResultDurable)
	if err := fx.storage.check(); err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	_, _ = fmt.Fprintf(out, "migration committed: %s\n", m.EndState)
	return 0
}

func collectLinkTargets(items []journalItem) map[uint64]string {
	linkTargets := make(map[uint64]string)
	for i := range items {
		if g := items[i].LinkGroup; g > 0 && linkTargets[g] == "" {
			linkTargets[g] = items[i].Target
		}
	}
	return linkTargets
}

func resolveInterruptedForwardItem(ctx context.Context, fx Effects, jDir, endState string, it *journalItem, linkTargets map[uint64]string) (bool, error) {
	if err := fx.storage.checkSettings(it); err != nil {
		return false, err
	}
	if fx.storage.matchesImage(it.Target, it.After) {
		return true, nil
	}
	if fx.storage.matchesImage(it.Target, it.Before) {
		if err := applyForwardItem(ctx, fx, jDir, endState, it, linkTargets); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, errors.New("ambiguous interrupted target image")
}

func applyForwardItem(ctx context.Context, fx Effects, jDir, endState string, it *journalItem, linkTargets map[uint64]string) error {
	if err := errors.Join(fx.storage.check(), fx.storage.checkSettings(it)); err != nil {
		return err
	}
	idStr := strconv.FormatUint(it.ID, 10)
	switch it.Role {
	case roleStable:
		if sameImage(it.Before, it.After) {
			if !fx.storage.matchesImage(it.Target, it.Before) {
				return errors.New("stable binary changed before install")
			}
			return nil
		}
		afterBlob := filepath.Join(jDir, "after", idStr)
		if err := fx.storage.verifyBlobDigest(afterBlob, it.After.SHA256, maxBinaryFile); err != nil {
			return err
		}
		return fx.Install(ctx, afterBlob, it.Target, jDir)
	case roleLauncher, roleUpdater, roleBreadcrumb:
		if it.Role == roleBreadcrumb && sameImage(it.Before, it.After) {
			if !fx.storage.matchesImage(it.Target, it.Before) {
				return errors.New("protected breadcrumb changed during migration")
			}
			return nil
		}
		data, err := fx.storage.readVerifiedBlob(filepath.Join(jDir, "after", idStr), it.After.SHA256, maxJournalFile)
		if err != nil {
			return err
		}
		return fx.storage.replaceRegular(it.Target, data, fs.FileMode(it.After.Mode))
	case roleSettings:
		data, err := fx.storage.readVerifiedBlob(filepath.Join(jDir, "after", idStr), it.After.SHA256, maxJournalFile)
		if err != nil {
			return err
		}
		if it.LinkGroup > 0 {
			if leader, ok := linkTargets[it.LinkGroup]; ok && leader != "" {
				return fx.storage.replaceHardLink(leader, it.Target)
			}
		}
		if err := fx.storage.replaceRegular(it.Target, data, fs.FileMode(it.After.Mode)); err != nil {
			return err
		}
		if it.LinkGroup > 0 {
			linkTargets[it.LinkGroup] = it.Target
		}
		return nil
	case roleMarker:
		if endState == endStateStart || it.After.Kind == kindAbsent {
			if err := fx.storage.remove(it.Target); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			return fx.storage.syncDirectoryIfExists(filepath.Dir(it.Target))
		}
		if sameImage(it.Before, it.After) {
			return nil
		}
		data, err := fx.storage.readVerifiedBlob(filepath.Join(jDir, "after", idStr), it.After.SHA256, maxJournalFile)
		if err != nil {
			return err
		}
		return fx.storage.replaceRegular(it.Target, data, fs.FileMode(it.After.Mode))
	}
	return fmt.Errorf("unknown item role %q", it.Role)
}

func completeStartIntent(ctx context.Context, fx Effects, jDir, generation string) (bool, error) {
	state, rec, err := fx.Observe(ctx, generation, jDir)
	if err != nil {
		return false, fmt.Errorf("%w: %w", errLaunchIdentityUnresolved, err)
	}
	if state == "serving" && rec.Generation == generation {
		return true, nil
	}
	if state == "absent" && rec == (procinfo.Record{}) {
		if err := fx.Start(ctx, generation, jDir); err != nil {
			return false, err
		}
	} else if state != "pending" {
		if state == "foreign" || state == "unknown" || state == "serving" {
			return false, errLaunchIdentityUnresolved
		}
		return false, fmt.Errorf("unexpected start state %q", state)
	}
	deadline := time.Now().Add(startPollTimeout)
	for {
		state, rec, err := fx.Observe(ctx, generation, jDir)
		if err != nil {
			return false, fmt.Errorf("%w: %w", errLaunchIdentityUnresolved, err)
		}
		if state == "serving" && rec.Generation == generation {
			return true, nil
		}
		if state != "pending" {
			if state == "foreign" || state == "unknown" || state == "serving" {
				return false, errLaunchIdentityUnresolved
			}
			return false, fmt.Errorf("unexpected start state %q", state)
		}
		if time.Now().After(deadline) {
			return false, errors.New("start handoff timed out")
		}
		timer := time.NewTimer(startPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, ctx.Err()
		case <-timer.C:
		}
	}
}

func verifyForwardEndState(ctx context.Context, fx Effects, jDir string, m *journalManifest, generation string) error {
	state, rec, err := fx.Observe(ctx, generation, jDir)
	if err != nil {
		return err
	}
	if m.EndState == endStateKeepStopped {
		if state != "absent" {
			return fmt.Errorf("gateway port not empty (%s)", state)
		}
		return nil
	}
	if state != "serving" || rec.Generation != generation {
		return fmt.Errorf("gateway not serving recorded generation (%s)", state)
	}
	return nil
}

func triggerReverseAuto(ctx context.Context, o Options, fx Effects, out, errOut io.Writer, jDir string, m *journalManifest, events []byte, cause error) int {
	if errors.Is(cause, configanchor.ErrChanged) {
		writeRefusal(errOut, cause.Error())
		return 1
	}
	if err := fx.storage.check(); err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	rawManifest, err := fx.storage.readFile(filepath.Join(jDir, manifestName))
	if err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	_, _, parsed, err := replayJournal(rawManifest, events)
	if err != nil {
		writeRefusal(errOut, "journal is inconsistent")
		return 1
	}
	nextSeq := uint64(len(parsed)) + 1
	fx.report(opReverseAuto, 0, nextSeq, PhasePrepared)
	ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionIntent, opReverseAuto, 0, nil, nil, nil)
	if err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	fx.report(opReverseAuto, 0, nextSeq, PhaseIntentDurable)
	events = append(events, ev...)
	fx.report(opReverseAuto, 0, nextSeq, PhaseEffectDone)
	ev, err = fx.storage.appendJournalEvent(jDir, nextSeq+1, actionDone, opReverseAuto, 0, nil, nil, nil)
	if err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	fx.report(opReverseAuto, 0, nextSeq, PhaseResultDurable)
	events = append(events, ev...)
	return runRollback(ctx, o, fx, out, errOut, jDir, m, events, true)
}

func runRollback(ctx context.Context, o Options, fx Effects, out, errOut io.Writer, jDir string, _ *journalManifest, events []byte, automatic bool) int {
	rawManifest, err := fx.storage.readFile(filepath.Join(jDir, manifestName))
	if err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	m, r, parsed, err := replayJournal(rawManifest, events)
	if err != nil {
		writeRefusal(errOut, "journal is inconsistent")
		return 1
	}
	if err := fx.storage.validateTargets(o, m.Items); err != nil {
		writeJournalRefusal(errOut, err)
		return 1
	}
	nextSeq := uint64(len(parsed)) + 1

	// 1. Resolve open intents (top-of-stack first) before continuing rollback.
	for len(r.open) > 0 {
		in := r.open[len(r.open)-1]
		switch in.Op {
		case opReverse, opReverseAuto:
			fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
			ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, in.Op, 0, nil, nil, nil)
			if err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
			events = append(events, ev...)
		case opCommit:
			fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
			ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opSkip, 0, nil, nil, nil)
			if err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
			events = append(events, ev...)
		case opInstall, opPublish, opSettings, opMarker:
			it := &m.Items[r.forward]
			if err := fx.storage.checkSettings(it); err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			switch {
			case fx.storage.matchesImage(it.Target, it.After):
				fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
				ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, in.Op, in.Item, in.Pre, in.Post, nil)
				if err != nil {
					writeRefusal(errOut, err.Error())
					return 1
				}
				fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
				events = append(events, ev...)
			case fx.storage.matchesImage(it.Target, it.Before):
				fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
				ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opSkip, in.Item, in.Pre, in.Post, nil)
				if err != nil {
					writeRefusal(errOut, err.Error())
					return 1
				}
				fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
				events = append(events, ev...)
			default:
				writeRefusal(errOut, "journal is inconsistent")
				return 1
			}
		case opStart:
			obsState, obsRec, obsErr := fx.Observe(ctx, r.generation, jDir)
			if obsErr == nil && obsState == "pending" && obsRec == (procinfo.Record{}) {
				deadline := time.Now().Add(startPollTimeout)
				for obsErr == nil && obsState == "pending" && obsRec == (procinfo.Record{}) {
					if time.Now().After(deadline) {
						break
					}
					timer := time.NewTimer(startPollInterval)
					select {
					case <-ctx.Done():
						timer.Stop()
						writeRefusal(errOut, "launch identity unresolved")
						return 1
					case <-timer.C:
					}
					obsState, obsRec, obsErr = fx.Observe(ctx, r.generation, jDir)
				}
			}
			if obsErr != nil || obsState == "unknown" || obsState == "foreign" || (obsState == "pending" && obsRec == (procinfo.Record{})) {
				writeRefusal(errOut, "launch identity unresolved")
				return 1
			}
			if obsState == "serving" {
				if obsRec.Generation != r.generation {
					writeRefusal(errOut, "launch identity unresolved")
					return 1
				}
				fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
				ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opStart, 0, nil, nil, &r.generation)
				if err != nil {
					writeRefusal(errOut, err.Error())
					return 1
				}
				fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
				events = append(events, ev...)
			} else {
				fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
				ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opSkip, 0, nil, nil, &r.generation)
				if err != nil {
					writeRefusal(errOut, err.Error())
					return 1
				}
				fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
				events = append(events, ev...)
				nextSeq++
				if obsRec != (procinfo.Record{}) {
					stopSeq := nextSeq
					fx.report(opStop, 0, stopSeq, PhasePrepared)
					ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionIntent, opStop, 0, nil, nil, &r.generation)
					if err != nil {
						writeRefusal(errOut, err.Error())
						return 1
					}
					fx.report(opStop, 0, stopSeq, PhaseIntentDurable)
					events = append(events, ev...)
					nextSeq++
					if obsState == "pending" {
						if err := fx.Stop(ctx, obsRec); err != nil {
							writeRefusal(errOut, err.Error())
							return 1
						}
						afterState, _, afterErr := fx.Observe(ctx, r.generation, jDir)
						if afterErr != nil || afterState != "absent" {
							writeRefusal(errOut, "cannot establish ownership")
							return 1
						}
					}
					fx.report(opStop, 0, stopSeq, PhaseEffectDone)
					ev, err = fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opStop, 0, nil, nil, &r.generation)
					if err != nil {
						writeRefusal(errOut, err.Error())
						return 1
					}
					fx.report(opStop, 0, stopSeq, PhaseResultDurable)
					events = append(events, ev...)
				}
			}
		case opStop:
			obsState, obsRec, obsErr := fx.Observe(ctx, r.generation, jDir)
			if obsErr != nil || obsState == "unknown" || obsState == "foreign" {
				writeRefusal(errOut, "cannot establish ownership")
				return 1
			}
			if obsState == "serving" || obsState == "pending" {
				if obsRec == (procinfo.Record{}) {
					writeRefusal(errOut, "cannot establish ownership")
					return 1
				}
				if err := fx.Stop(ctx, obsRec); err != nil {
					writeRefusal(errOut, err.Error())
					return 1
				}
				afterState, _, afterErr := fx.Observe(ctx, r.generation, jDir)
				if afterErr != nil || afterState != "absent" {
					writeRefusal(errOut, "cannot establish ownership")
					return 1
				}
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
			ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opStop, 0, nil, nil, &r.generation)
			if err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
			events = append(events, ev...)
		case opRestore:
			it := r.restoreItem()
			restoredTargets, _ := restoreGroupState(m, parsed)
			ev, err := completeOpenRestoreIntent(fx, jDir, in, it, restoredTargets[it.LinkGroup])
			if err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			fx.report(in.Op, in.Item, in.Seq, PhaseResultDurable)
			events = append(events, ev...)
		}
		_, r, parsed, err = replayJournal(rawManifest, events)
		if err != nil {
			writeRefusal(errOut, "journal is inconsistent")
			return 1
		}
		nextSeq = uint64(len(parsed)) + 1
	}

	// 2. Stop supervisor if started or skipped with a saved owner, or verify port empty for keep-stopped.
	if (r.start == startDone && !r.stopped) || (r.start == startSkipped && !r.stopIntent) {
		obsState, obsRec, obsErr := fx.Observe(ctx, r.generation, jDir)
		if obsErr != nil || obsState == "unknown" || obsState == "foreign" {
			writeRefusal(errOut, "cannot establish ownership")
			return 1
		}
		if r.start == startDone || obsRec != (procinfo.Record{}) {
			stopSeq := nextSeq
			fx.report(opStop, 0, stopSeq, PhasePrepared)
			ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionIntent, opStop, 0, nil, nil, &r.generation)
			if err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			fx.report(opStop, 0, stopSeq, PhaseIntentDurable)
			events = append(events, ev...)
			nextSeq++
			if obsState == "serving" || obsState == "pending" {
				if obsRec == (procinfo.Record{}) {
					writeRefusal(errOut, "cannot establish ownership")
					return 1
				}
				if err := fx.Stop(ctx, obsRec); err != nil {
					writeRefusal(errOut, err.Error())
					return 1
				}
				afterState, _, afterErr := fx.Observe(ctx, r.generation, jDir)
				if afterErr != nil || afterState != "absent" {
					writeRefusal(errOut, "cannot establish ownership")
					return 1
				}
			}
			fx.report(opStop, 0, stopSeq, PhaseEffectDone)
			ev, err = fx.storage.appendJournalEvent(jDir, nextSeq, actionDone, opStop, 0, nil, nil, &r.generation)
			if err != nil {
				writeRefusal(errOut, err.Error())
				return 1
			}
			fx.report(opStop, 0, stopSeq, PhaseResultDurable)
			events = append(events, ev...)
			_, r, parsed, err = replayJournal(rawManifest, events)
			if err != nil {
				writeRefusal(errOut, "journal is inconsistent")
				return 1
			}
			nextSeq = uint64(len(parsed)) + 1
		}
	} else if m.EndState == endStateKeepStopped && r.start == startNone {
		obsState, _, obsErr := fx.Observe(ctx, "", jDir)
		if obsErr != nil || obsState != "absent" {
			writeRefusal(errOut, "gateway port is occupied")
			return 1
		}
	}

	// 3. Restore effected items in reverse order.
	restoredGroupTarget, brokenGroups := restoreGroupState(m, parsed)
	for r.restored < len(r.effected) {
		it := r.restoreItem()
		if it.LinkGroup > 0 && !brokenGroups[it.LinkGroup] && restoredGroupTarget[it.LinkGroup] == "" {
			if !linkGroupIntact(m, r.effected, it.LinkGroup, fx.storage) {
				brokenGroups[it.LinkGroup] = true
			}
		}

		ev, groupTarget, err := planAndApplyRestore(fx, jDir, nextSeq, it, restoredGroupTarget[it.LinkGroup], brokenGroups[it.LinkGroup])
		if err != nil {
			writeRefusal(errOut, err.Error())
			return 1
		}
		if groupTarget != "" && it.LinkGroup > 0 {
			restoredGroupTarget[it.LinkGroup] = groupTarget
		}
		events = append(events, ev...)
		_, r, parsed, err = replayJournal(rawManifest, events)
		if err != nil {
			writeRefusal(errOut, "journal is inconsistent")
			return 1
		}
		nextSeq = uint64(len(parsed)) + 1
	}

	// 4. Terminal rolled-back pair.
	fx.report(opRolledBack, 0, nextSeq, PhasePrepared)
	ev, err := fx.storage.appendJournalEvent(jDir, nextSeq, actionIntent, opRolledBack, 0, nil, nil, nil)
	if err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	fx.report(opRolledBack, 0, nextSeq, PhaseIntentDurable)
	events = append(events, ev...)
	fx.report(opRolledBack, 0, nextSeq, PhaseEffectDone)
	ev, err = fx.storage.appendJournalEvent(jDir, nextSeq+1, actionDone, opRolledBack, 0, nil, nil, nil)
	if err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	fx.report(opRolledBack, 0, nextSeq, PhaseResultDurable)
	events = append(events, ev...)

	_, _, parsed, err = replayJournal(rawManifest, events)
	if err != nil {
		writeRefusal(errOut, "journal is inconsistent")
		return 1
	}
	if err := fx.storage.check(); err != nil {
		writeRefusal(errOut, err.Error())
		return 1
	}
	if automatic {
		emitRollbackNotices(m, parsed, errOut)
		_, _ = io.WriteString(errOut, "model-gateway: migration failed; changes rolled back.\n")
		return 1
	}
	return replayTerminalRollback(m, parsed, out, errOut)
}

func linkGroupIntact(m *journalManifest, effected []int, group uint64, scopes ...*migrationStorage) bool {
	storage := onlyStorage(scopes)
	var haveID bool
	var wantDev uint64
	var wantIno uint64
	for _, idx := range effected {
		it := &m.Items[idx]
		if it.LinkGroup != group {
			continue
		}
		var st unix.Stat_t
		if err := errors.Join(storage.checkSettings(it), storage.lstat(it.Target, &st)); err != nil {
			return false
		}
		if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
			return false
		}
		if !haveID {
			haveID = true
			wantDev, wantIno = uint64(st.Dev), st.Ino
			continue
		}
		if uint64(st.Dev) != wantDev || st.Ino != wantIno {
			return false
		}
	}
	return haveID
}

func planAndApplyRestore(fx Effects, jDir string, seq uint64, it *journalItem, groupTarget string, groupBroken bool) ([]byte, string, error) {
	restoreDir := filepath.Join(jDir, "restore")
	planPath := filepath.Join(restoreDir, strconv.FormatUint(seq, 10)+".json")
	binPath := filepath.Join(restoreDir, strconv.FormatUint(seq, 10)+".bin")

	// Check entry topology and non-regular replacements without following unexpected links.
	entryType, linkText, isNonRegularOrBadLink, err := inspectEntryForRestore(it, fx.storage)
	if err != nil {
		return nil, "", err
	}
	if isNonRegularOrBadLink {
		receipt := restoreConflictReceipt{
			Result:    opConflict,
			Input:     nil,
			Output:    nil,
			Target:    it.Target,
			Link:      it.Link,
			EntryType: entryType,
			LinkText:  linkText,
		}
		raw, err := json.Marshal(receipt)
		if err != nil {
			return nil, "", err
		}
		raw = append(raw, '\n')
		if err := fx.storage.writePrivate(planPath, raw, 0o600); err != nil {
			return nil, "", err
		}
		if err := fx.storage.syncDirectory(restoreDir); err != nil {
			return nil, "", err
		}
		fx.report(opRestore, it.ID, seq, PhasePrepared)
		ev1, err := fx.storage.appendJournalEvent(jDir, seq, actionIntent, opRestore, it.ID, nil, nil, nil)
		if err != nil {
			return nil, "", err
		}
		fx.report(opRestore, it.ID, seq, PhaseIntentDurable)
		fx.report(opRestore, it.ID, seq, PhaseEffectDone)
		ev2, err := fx.storage.appendJournalEvent(jDir, seq+1, actionDone, opConflict, it.ID, nil, nil, nil)
		if err != nil {
			return nil, "", err
		}
		fx.report(opRestore, it.ID, seq, PhaseResultDurable)
		return append(ev1, ev2...), "", nil
	}

	curImg, curData, _, _, err := fx.storage.inspectImage(it.Target, maxBinaryFile)
	if err != nil {
		return nil, "", err
	}

	if groupBroken {
		plan := restorePlan{
			Result: opConflict,
			Input:  &curImg,
			Output: &curImg,
			Target: it.Target,
			Link:   it.Link,
		}
		return recordNoWriteConflict(fx, jDir, restoreDir, planPath, seq, it.ID, curImg.SHA256, plan)
	}

	// Absent preimage: either already absent or remove exact postimage.
	if it.Before.Kind == kindAbsent {
		if curImg.Kind == kindAbsent {
			plan := restorePlan{Result: "exact", Input: &curImg, Output: &it.Before, Target: it.Target, Link: it.Link}
			ev, err := recordExactOrSkipRestore(fx, jDir, restoreDir, planPath, seq, it.ID, curImg.SHA256, it.Before.SHA256, plan, func() error { return nil })
			return ev, "", err
		}
		if sameImage(curImg, it.After) {
			plan := restorePlan{Result: "exact", Input: &curImg, Output: &it.Before, Target: it.Target, Link: it.Link}
			ev, err := recordExactOrSkipRestore(fx, jDir, restoreDir, planPath, seq, it.ID, curImg.SHA256, it.Before.SHA256, plan, func() error {
				if err := fx.storage.remove(it.Target); err != nil && !errors.Is(err, fs.ErrNotExist) {
					return err
				}
				return fx.storage.syncDirectory(filepath.Dir(it.Target))
			})
			return ev, "", err
		}
		plan := restorePlan{Result: opConflict, Input: &curImg, Output: &curImg, Target: it.Target, Link: it.Link}
		return recordNoWriteConflict(fx, jDir, restoreDir, planPath, seq, it.ID, curImg.SHA256, plan)
	}

	// Regular preimage.
	beforeBlob := filepath.Join(jDir, "before", strconv.FormatUint(it.ID, 10))
	maxSz := int64(maxJournalFile)
	if it.Role == roleStable {
		maxSz = int64(maxBinaryFile)
	}
	beforeData, err := fx.storage.readVerifiedBlob(beforeBlob, it.Before.SHA256, maxSz)
	if err != nil {
		return nil, "", err
	}

	if sameImage(curImg, it.After) {
		plan := restorePlan{Result: "exact", Input: &curImg, Output: &it.Before, Target: it.Target, Link: it.Link}
		if err := fx.storage.writePrivate(binPath, beforeData, 0o600); err != nil {
			return nil, "", err
		}
		ev, err := recordExactOrSkipRestore(fx, jDir, restoreDir, planPath, seq, it.ID, curImg.SHA256, it.Before.SHA256, plan, func() error {
			if groupTarget != "" {
				return fx.storage.replaceHardLink(groupTarget, it.Target)
			}
			return fx.storage.replaceRegular(it.Target, beforeData, fs.FileMode(it.Before.Mode))
		})
		return ev, it.Target, err
	}
	if sameImage(curImg, it.Before) {
		plan := restorePlan{Result: "exact", Input: &curImg, Output: &it.Before, Target: it.Target, Link: it.Link}
		if err := fx.storage.writePrivate(binPath, beforeData, 0o600); err != nil {
			return nil, "", err
		}
		ev, err := recordExactOrSkipRestore(fx, jDir, restoreDir, planPath, seq, it.ID, curImg.SHA256, it.Before.SHA256, plan, func() error {
			if groupTarget != "" {
				return fx.storage.replaceHardLink(groupTarget, it.Target)
			}
			return nil
		})
		return ev, it.Target, err
	}
	if curImg.Kind == kindAbsent {
		plan := restorePlan{Result: opConflict, Input: &curImg, Output: &curImg, Target: it.Target, Link: it.Link}
		return recordNoWriteConflict(fx, jDir, restoreDir, planPath, seq, it.ID, nil, plan)
	}

	if it.Role == roleSettings {
		afterData, err := fx.storage.readVerifiedBlob(filepath.Join(jDir, "after", strconv.FormatUint(it.ID, 10)), it.After.SHA256, maxJournalFile)
		if err != nil {
			return nil, "", err
		}
		merged, ok, err := fx.RestoreHooks(it.Path, curData, beforeData, afterData)
		if checkErr := fx.storage.check(); checkErr != nil {
			return nil, "", checkErr
		}
		if err == nil && ok {
			mergedDigest := sha256Hex(merged)
			outImg := journalImage{Kind: kindRegular, Mode: curImg.Mode, SHA256: &mergedDigest}
			plan := restorePlan{Result: "preserved", Input: &curImg, Output: &outImg, Target: it.Target, Link: it.Link}
			raw, err := json.Marshal(plan)
			if err != nil {
				return nil, "", err
			}
			raw = append(raw, '\n')
			if err := fx.storage.writePrivate(binPath, merged, 0o600); err != nil {
				return nil, "", err
			}
			if err := fx.storage.writePrivate(planPath, raw, 0o600); err != nil {
				return nil, "", err
			}
			if err := fx.storage.syncDirectory(restoreDir); err != nil {
				return nil, "", err
			}
			fx.report(opRestore, it.ID, seq, PhasePrepared)
			ev1, err := fx.storage.appendJournalEvent(jDir, seq, actionIntent, opRestore, it.ID, curImg.SHA256, outImg.SHA256, nil)
			if err != nil {
				return nil, "", err
			}
			fx.report(opRestore, it.ID, seq, PhaseIntentDurable)
			if groupTarget != "" {
				if err := fx.storage.replaceHardLink(groupTarget, it.Target); err != nil {
					return nil, "", err
				}
			} else if !bytes.Equal(merged, curData) {
				if err := fx.storage.replaceRegular(it.Target, merged, fs.FileMode(outImg.Mode)); err != nil {
					return nil, "", err
				}
			}
			fx.report(opRestore, it.ID, seq, PhaseEffectDone)
			ev2, err := fx.storage.appendJournalEvent(jDir, seq+1, actionDone, opPreserved, it.ID, curImg.SHA256, outImg.SHA256, nil)
			if err != nil {
				return nil, "", err
			}
			fx.report(opRestore, it.ID, seq, PhaseResultDurable)
			return append(ev1, ev2...), it.Target, nil
		}
	}

	plan := restorePlan{Result: opConflict, Input: &curImg, Output: &curImg, Target: it.Target, Link: it.Link}
	return recordNoWriteConflict(fx, jDir, restoreDir, planPath, seq, it.ID, curImg.SHA256, plan)
}

func recordNoWriteConflict(fx Effects, jDir, restoreDir, planPath string, seq, itemID uint64, digest *string, plan restorePlan) ([]byte, string, error) {
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, "", err
	}
	raw = append(raw, '\n')
	if err := fx.storage.writePrivate(planPath, raw, 0o600); err != nil {
		return nil, "", err
	}
	if err := fx.storage.syncDirectory(restoreDir); err != nil {
		return nil, "", err
	}
	fx.report(opRestore, itemID, seq, PhasePrepared)
	ev1, err := fx.storage.appendJournalEvent(jDir, seq, actionIntent, opRestore, itemID, digest, digest, nil)
	if err != nil {
		return nil, "", err
	}
	fx.report(opRestore, itemID, seq, PhaseIntentDurable)
	fx.report(opRestore, itemID, seq, PhaseEffectDone)
	ev2, err := fx.storage.appendJournalEvent(jDir, seq+1, actionDone, opConflict, itemID, digest, digest, nil)
	if err != nil {
		return nil, "", err
	}
	fx.report(opRestore, itemID, seq, PhaseResultDurable)
	return append(ev1, ev2...), "", nil
}

func recordExactOrSkipRestore(fx Effects, jDir, restoreDir, planPath string, seq, itemID uint64, pre, post *string, plan restorePlan, apply func() error) ([]byte, error) {
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')
	if err := fx.storage.writePrivate(planPath, raw, 0o600); err != nil {
		return nil, err
	}
	if err := fx.storage.syncDirectory(restoreDir); err != nil {
		return nil, err
	}
	fx.report(opRestore, itemID, seq, PhasePrepared)
	ev1, err := fx.storage.appendJournalEvent(jDir, seq, actionIntent, opRestore, itemID, pre, post, nil)
	if err != nil {
		return nil, err
	}
	fx.report(opRestore, itemID, seq, PhaseIntentDurable)
	if err := apply(); err != nil {
		return nil, err
	}
	fx.report(opRestore, itemID, seq, PhaseEffectDone)
	ev2, err := fx.storage.appendJournalEvent(jDir, seq+1, actionDone, opRestore, itemID, pre, post, nil)
	if err != nil {
		return nil, err
	}
	fx.report(opRestore, itemID, seq, PhaseResultDurable)
	return append(ev1, ev2...), nil
}

func restoreGroupState(m *journalManifest, parsed []journalEvent) (restoredGroupTarget map[uint64]string, brokenGroups map[uint64]bool) {
	restoredGroupTarget = make(map[uint64]string)
	brokenGroups = make(map[uint64]bool)
	for _, e := range parsed {
		if e.Action != actionDone {
			continue
		}
		switch e.Op {
		case opRestore, opPreserved:
			for i := range m.Items {
				if m.Items[i].ID == e.Item && m.Items[i].LinkGroup > 0 && restoredGroupTarget[m.Items[i].LinkGroup] == "" {
					restoredGroupTarget[m.Items[i].LinkGroup] = m.Items[i].Target
				}
			}
		case opConflict:
			for i := range m.Items {
				if m.Items[i].ID == e.Item && m.Items[i].LinkGroup > 0 {
					brokenGroups[m.Items[i].LinkGroup] = true
				}
			}
		}
	}
	return restoredGroupTarget, brokenGroups
}

func completeOpenRestoreIntent(fx Effects, jDir string, in journalEvent, it *journalItem, groupTarget string) ([]byte, error) {
	restoreDir := filepath.Join(jDir, "restore")
	planPath := filepath.Join(restoreDir, strconv.FormatUint(in.Seq, 10)+".json")
	binPath := filepath.Join(restoreDir, strconv.FormatUint(in.Seq, 10)+".bin")

	raw, _, _, _, err := fx.storage.readRegular(planPath, maxJournalFile)
	if err != nil {
		return nil, err
	}
	var head struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(bytes.TrimSuffix(raw, []byte{'\n'}), &head); err != nil {
		return nil, err
	}
	if head.Result == opConflict {
		fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
		return fx.storage.appendJournalEvent(jDir, in.Seq+1, actionDone, opConflict, in.Item, in.Pre, in.Post, nil)
	}
	var plan restorePlan
	if err := json.Unmarshal(bytes.TrimSuffix(raw, []byte{'\n'}), &plan); err != nil || plan.Output == nil {
		return nil, errors.New("malformed restore plan")
	}
	doneOp := opRestore
	if head.Result == "preserved" {
		doneOp = opPreserved
	}

	_, _, isNonRegularOrBadLink, err := inspectEntryForRestore(it, fx.storage)
	if err != nil {
		return nil, err
	}
	if isNonRegularOrBadLink {
		fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
		return fx.storage.appendJournalEvent(jDir, in.Seq+1, actionDone, opSuperseded, in.Item, in.Pre, in.Post, nil)
	}

	curImg, _, curDev, curIno, err := fx.storage.inspectImage(it.Target, maxBinaryFile)
	if err != nil {
		return nil, err
	}
	if groupTarget != "" && plan.Output.Kind != kindAbsent {
		grpImg, _, grpDev, grpIno, err := fx.storage.inspectImage(groupTarget, maxBinaryFile)
		if err != nil {
			return nil, err
		}
		if !sameImage(grpImg, *plan.Output) || (plan.Input != nil && !sameImage(curImg, *plan.Input) && !sameImage(curImg, *plan.Output)) {
			fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
			return fx.storage.appendJournalEvent(jDir, in.Seq+1, actionDone, opSuperseded, in.Item, in.Pre, in.Post, nil)
		}
		if curImg.Kind == kindRegular && sameImage(curImg, *plan.Output) && curDev == grpDev && curIno == grpIno {
			fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
			return fx.storage.appendJournalEvent(jDir, in.Seq+1, actionDone, doneOp, in.Item, in.Pre, in.Post, nil)
		}
		if err := fx.storage.replaceHardLink(groupTarget, it.Target); err != nil {
			return nil, err
		}
		fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
		return fx.storage.appendJournalEvent(jDir, in.Seq+1, actionDone, doneOp, in.Item, in.Pre, in.Post, nil)
	}
	if sameImage(curImg, *plan.Output) {
		fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
		return fx.storage.appendJournalEvent(jDir, in.Seq+1, actionDone, doneOp, in.Item, in.Pre, in.Post, nil)
	}
	if plan.Output.Kind == kindAbsent {
		if err := fx.storage.remove(it.Target); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		if err := fx.storage.syncDirectory(filepath.Dir(it.Target)); err != nil {
			return nil, err
		}
		fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
		return fx.storage.appendJournalEvent(jDir, in.Seq+1, actionDone, doneOp, in.Item, in.Pre, in.Post, nil)
	}
	data, err := fx.storage.readVerifiedBlob(binPath, plan.Output.SHA256, maxBinaryFile)
	if err != nil {
		return nil, err
	}
	if err := fx.storage.replaceRegular(it.Target, data, fs.FileMode(plan.Output.Mode)); err != nil {
		return nil, err
	}
	fx.report(in.Op, in.Item, in.Seq, PhaseEffectDone)
	return fx.storage.appendJournalEvent(jDir, in.Seq+1, actionDone, doneOp, in.Item, in.Pre, in.Post, nil)
}

func inspectEntryForRestore(it *journalItem, scopes ...*migrationStorage) (entryType string, linkText *string, conflict bool, err error) {
	storage := onlyStorage(scopes)
	if err := storage.check(); err != nil {
		return "", nil, false, err
	}
	pathsToCheck := []journalAlias{{Path: it.Path, Link: it.Link}}
	pathsToCheck = append(pathsToCheck, it.Aliases...)

	for _, entry := range pathsToCheck {
		var st unix.Stat_t
		err := unix.Lstat(entry.Path, &st)
		if errors.Is(err, unix.ENOENT) {
			if entry.Link != nil {
				return "other", nil, true, nil
			}
			continue
		}
		if err != nil {
			return "", nil, false, err
		}
		typ := uint32(st.Mode) & unix.S_IFMT
		if typ == unix.S_IFLNK {
			lt, err := os.Readlink(entry.Path)
			if err != nil {
				return "", nil, false, err
			}
			if entry.Link == nil || lt != *entry.Link {
				return "symlink", &lt, true, nil
			}
			continue
		}
		if entry.Link != nil || typ != unix.S_IFREG {
			return statEntryTypeName(typ), nil, true, nil
		}
	}
	var st unix.Stat_t
	if err := storage.checkSettings(it); err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, configanchor.ErrChanged) && storage.check() == nil {
			return "other", nil, true, nil
		}
		return "", nil, false, err
	}
	err = storage.lstat(it.Target, &st)
	if errors.Is(err, unix.ENOENT) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, err
	}
	typ := uint32(st.Mode) & unix.S_IFMT
	if typ == unix.S_IFLNK {
		lt, err := os.Readlink(it.Target)
		if err != nil {
			return "", nil, false, err
		}
		return "symlink", &lt, true, nil
	}
	if typ != unix.S_IFREG {
		return statEntryTypeName(typ), nil, true, nil
	}
	return "", nil, false, nil
}

func statEntryTypeName(typ uint32) string {
	switch typ {
	case unix.S_IFDIR:
		return "directory"
	case unix.S_IFLNK:
		return "symlink"
	case unix.S_IFIFO:
		return "fifo"
	case unix.S_IFSOCK:
		return "socket"
	case unix.S_IFCHR:
		return "character-device"
	case unix.S_IFBLK:
		return "block-device"
	default:
		return "other"
	}
}

func replayTerminalRollback(m *journalManifest, events []journalEvent, out, errOut io.Writer) int {
	hasConflict := emitRollbackNotices(m, events, errOut)
	if hasConflict {
		writeRollbackInstructions(out, "migration rolled back with conflicts; no gateway was started.", m.ProjectDir, m.OldCLI)
		return 1
	}
	writeRollbackInstructions(out, "migration rolled back; no gateway was started.", m.ProjectDir, m.OldCLI)
	return 0
}

func emitRollbackNotices(m *journalManifest, events []journalEvent, errOut io.Writer) bool {
	byID := make(map[uint64]string, len(m.Items))
	for i := range m.Items {
		byID[m.Items[i].ID] = m.Items[i].Path
	}
	hasConflict := false
	for _, e := range events {
		if e.Action != actionDone {
			continue
		}
		switch e.Op {
		case opPreserved:
			if p := byID[e.Item]; p != "" {
				_, _ = fmt.Fprintf(errOut, "migration preserved edits: %s\n", p)
			}
		case opConflict:
			hasConflict = true
			if p := byID[e.Item]; p != "" {
				_, _ = fmt.Fprintf(errOut, "migration conflict: %s\n", p)
			}
		}
	}
	return hasConflict
}

func (s *migrationStorage) appendJournalEvent(jDir string, seq uint64, action, op string, item uint64, pre, post, generation *string) ([]byte, error) {
	if err := s.guardJournal(jDir); err != nil {
		return nil, err
	}
	ev := journalEvent{
		Seq:        seq,
		Action:     action,
		Op:         op,
		Item:       item,
		Pre:        pre,
		Post:       post,
		Generation: generation,
	}
	line, err := json.Marshal(ev)
	if err != nil {
		return nil, err
	}
	line = append(line, '\n')
	p := filepath.Join(jDir, eventsName)
	f, err := s.openEvent(p, os.O_WRONLY|os.O_APPEND)
	if err != nil {
		return nil, err
	}
	_, writeErr := f.Write(line)
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return nil, err
	}
	return line, nil
}

func inspectRegularOrAbsent(path string, limit int64) (journalImage, []byte, uint64, uint64, error) {
	var st unix.Stat_t
	err := unix.Lstat(path, &st)
	if errors.Is(err, unix.ENOENT) {
		return journalImage{Kind: kindAbsent}, nil, 0, 0, nil
	}
	if err != nil {
		return journalImage{}, nil, 0, 0, err
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		return journalImage{}, nil, 0, 0, fmt.Errorf("%s is not a regular file", path)
	}
	data, mode, dev, ino, err := readBoundedRegularPath(path, limit)
	if err != nil {
		return journalImage{}, nil, 0, 0, err
	}
	digest := sha256Hex(data)
	return journalImage{Kind: kindRegular, Mode: uint32(mode), SHA256: &digest}, data, dev, ino, nil
}

func matchesItemImage(path string, want journalImage) bool {
	got, _, _, _, err := inspectRegularOrAbsent(path, maxBinaryFile)
	return err == nil && sameImage(got, want)
}

func readBoundedRegularPath(path string, limit int64) ([]byte, fs.FileMode, uint64, uint64, error) {
	fd, err := openAt(unix.AT_FDCWD, path, readFlags)
	if err != nil {
		return nil, 0, 0, 0, &os.PathError{Op: "open", Path: path, Err: err}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		_ = unix.Close(fd)
		return nil, 0, 0, 0, &os.PathError{Op: "fcntl", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()
	return readMigrationFile(f, limit)
}

func readMigrationFile(f *os.File, limit int64) ([]byte, fs.FileMode, uint64, uint64, error) {
	path, fd := f.Name(), int(f.Fd())
	var st unix.Stat_t
	if err := migrationRetry(func() error { return unix.Fstat(fd, &st) }); err != nil {
		return nil, 0, 0, 0, &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		return nil, 0, 0, 0, fmt.Errorf("%s: not a regular file", path)
	}
	if st.Size > limit {
		return nil, 0, 0, 0, fmt.Errorf("%s: exceeds %d bytes", path, limit)
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, 0, 0, 0, err
	}
	if int64(len(data)) > limit {
		return nil, 0, 0, 0, fmt.Errorf("%s: exceeds %d bytes", path, limit)
	}
	return data, fs.FileMode(st.Mode) & fs.ModePerm, uint64(st.Dev), st.Ino, nil
}

func readVerifiedBlob(path string, want *string, limit int64) ([]byte, error) {
	data, _, _, _, err := readBoundedRegularPath(path, limit)
	if err != nil {
		return nil, err
	}
	if want == nil || sha256Hex(data) != *want {
		return nil, fmt.Errorf("blob %s digest mismatch", path)
	}
	return data, nil
}

func verifyBlobDigest(path string, want *string, limit int64) error {
	_, err := readVerifiedBlob(path, want, limit)
	return err
}

func writePrivateFile(path string, data []byte, mode fs.FileMode) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	chmodErr := f.Chmod(mode)
	syncErr := f.Sync()
	closeErr := f.Close()
	return errors.Join(writeErr, chmodErr, syncErr, closeErr)
}

func atomicReplaceRegular(target string, data []byte, mode fs.FileMode) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	suffix, err := randomHex(8)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, ".migrate-tmp-"+suffix)
	if err := writePrivateFile(tmp, data, mode); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return fsyncDir(dir)
}

func atomicReplaceHardLink(existingTarget, target string) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	suffix, err := randomHex(8)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, ".migrate-link-"+suffix)
	if err := os.Link(existingTarget, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return fsyncDir(dir)
}

func fsyncDir(dir string) error {
	fd, err := openAt(unix.AT_FDCWD, dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	for {
		err := unix.Fsync(fd)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func fsyncDirIfExists(dir string) error {
	err := fsyncDir(dir)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, unix.ENOENT) {
		return nil
	}
	return err
}
