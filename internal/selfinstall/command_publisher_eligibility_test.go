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

//go:build unix

package selfinstall

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// The journals below are built from the migration reader's own accepted fixtures: the item descriptors and events are
// copied from them byte for byte, and the builders encode them as those fixtures do. No journal is interpreted here;
// each is only placed where the predicate reads it, and the shared reader is the only one that evaluates it.

// Digests of the synthetic images. The reader validates syntax and
// transitions only, so these need not be the digests of real files.
var (
	cpeTStableBefore   = strings.Repeat("a", 64)
	cpeTStableAfter    = strings.Repeat("b", 64)
	cpeTLauncherBefore = strings.Repeat("c", 64)
	cpeTLauncherAfter  = strings.Repeat("d", 64)
	cpeTUpdaterAfter   = strings.Repeat("e", 64)
	cpeTSettingsBefore = strings.Repeat("f", 64)
	cpeTSettingsAfter  = strings.Repeat("1", 64)
)

// cpeTEmptyDigest is the SHA-256 of zero bytes: an empty regular file.
const cpeTEmptyDigest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// Item descriptors without their id, in the exact journal encoding. The
// stable binary is Home/.claude/model-gateway/bin/model-gateway.
var (
	cpeTItemStable   = `"role":"stable","path":"/home/u/.claude/model-gateway/bin/model-gateway","target":"/home/u/.claude/model-gateway/bin/model-gateway","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":493,"sha256":"` + cpeTStableBefore + `"},"after":{"kind":"regular","mode":493,"sha256":"` + cpeTStableAfter + `"}`
	cpeTItemLauncher = `"role":"launcher","path":"/home/u/.claude/model-gateway/model-gateway.js","target":"/home/u/.claude/model-gateway/model-gateway.js","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":384,"sha256":"` + cpeTLauncherBefore + `"},"after":{"kind":"regular","mode":384,"sha256":"` + cpeTLauncherAfter + `"}`
	cpeTItemUpdater  = `"role":"updater","path":"/home/u/.claude/model-gateway/update.js","target":"/home/u/.claude/model-gateway/update.js","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"absent","mode":0,"sha256":null},"after":{"kind":"regular","mode":384,"sha256":"` + cpeTUpdaterAfter + `"}`
	cpeTItemSettings = `"role":"settings","path":"/home/u/.claude/settings.json","target":"/home/u/dotfiles/claude/settings.json","link":"../dotfiles/claude/settings.json","aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":420,"sha256":"` + cpeTSettingsBefore + `"},"after":{"kind":"regular","mode":420,"sha256":"` + cpeTSettingsAfter + `"}`
	cpeTItemMarker   = `"role":"marker","path":"/home/u/.local/state/model-gateway/intentionally-stopped.json","target":"/home/u/.local/state/model-gateway/intentionally-stopped.json","link":null,"aliases":[],"linkGroup":0,"before":{"kind":"regular","mode":384,"sha256":"` + cpeTEmptyDigest + `"},"after":{"kind":"regular","mode":384,"sha256":"` + cpeTEmptyDigest + `"}`
)

// cpeTManifestOf encodes a manifest whose items are numbered from one in
// the given order.
func cpeTManifestOf(endState string, items ...string) string {
	var b strings.Builder
	b.WriteString(`{"schema":1,"endState":"` + endState + `","oldCLI":"/home/u/.npm-global/lib/node_modules/model-gateway/cli.js","projectDir":"/home/u/work/project","items":[`)
	for i, item := range items {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"id":%d,%s}`, i+1, item)
	}
	b.WriteString("]}\n")
	return b.String()
}

// cpeTKeepManifest is a keep-stopped manifest: a stable binary replaced in
// place, a launcher rewritten, an updater created where none existed, a
// settings file reached through a symlink, and an empty stop marker kept as
// it was.
var cpeTKeepManifest = cpeTManifestOf("keep-stopped", cpeTItemStable, cpeTItemLauncher, cpeTItemUpdater, cpeTItemSettings, cpeTItemMarker)

// cpeTEvent is one events.jsonl record; an empty digest or generation is
// written as null.
type cpeTEvent struct {
	seq        int
	action, op string
	item       int
	pre, post  string
	generation string
}

func cpeTNullable(s string) string {
	if s == "" {
		return "null"
	}
	return `"` + s + `"`
}

func cpeTEvents(events ...cpeTEvent) string {
	var b strings.Builder
	for _, e := range events {
		fmt.Fprintf(&b, `{"seq":%d,"action":"%s","op":"%s","item":%d,"pre":%s,"post":%s,"generation":%s}`+"\n",
			e.seq, e.action, e.op, e.item, cpeTNullable(e.pre), cpeTNullable(e.post), cpeTNullable(e.generation))
	}
	return b.String()
}

// cpeTKeepForward is a complete keep-stopped forward migration: every item
// in manifest order, then the commit.
var cpeTKeepForward = []cpeTEvent{
	{1, "intent", "install", 1, cpeTStableBefore, cpeTStableAfter, ""},
	{2, "done", "install", 1, cpeTStableBefore, cpeTStableAfter, ""},
	{3, "intent", "publish", 2, cpeTLauncherBefore, cpeTLauncherAfter, ""},
	{4, "done", "publish", 2, cpeTLauncherBefore, cpeTLauncherAfter, ""},
	{5, "intent", "publish", 3, "", cpeTUpdaterAfter, ""},
	{6, "done", "publish", 3, "", cpeTUpdaterAfter, ""},
	{7, "intent", "settings", 4, cpeTSettingsBefore, cpeTSettingsAfter, ""},
	{8, "done", "settings", 4, cpeTSettingsBefore, cpeTSettingsAfter, ""},
	{9, "intent", "marker", 5, cpeTEmptyDigest, cpeTEmptyDigest, ""},
	{10, "done", "marker", 5, cpeTEmptyDigest, cpeTEmptyDigest, ""},
	{11, "intent", "commit", 0, "", "", ""},
	{12, "done", "commit", 0, "", "", ""},
}

// cpeTKeepRollback continues cpeTKeepForward with an operator reverse: one
// restore per effected item in reverse order, the no-op marker included, then
// the terminal pair. A keep-stopped journal has no stop effect.
var cpeTKeepRollback = []cpeTEvent{
	{13, "intent", "reverse", 0, "", "", ""},
	{14, "done", "reverse", 0, "", "", ""},
	{15, "intent", "restore", 5, cpeTEmptyDigest, cpeTEmptyDigest, ""},
	{16, "done", "restore", 5, cpeTEmptyDigest, cpeTEmptyDigest, ""},
	{17, "intent", "restore", 4, cpeTSettingsAfter, cpeTSettingsBefore, ""},
	{18, "done", "restore", 4, cpeTSettingsAfter, cpeTSettingsBefore, ""},
	{19, "intent", "restore", 3, cpeTUpdaterAfter, "", ""},
	{20, "done", "restore", 3, cpeTUpdaterAfter, "", ""},
	{21, "intent", "restore", 2, cpeTLauncherAfter, cpeTLauncherBefore, ""},
	{22, "done", "restore", 2, cpeTLauncherAfter, cpeTLauncherBefore, ""},
	{23, "intent", "restore", 1, cpeTStableAfter, cpeTStableBefore, ""},
	{24, "done", "restore", 1, cpeTStableAfter, cpeTStableBefore, ""},
	{25, "intent", "rolled-back", 0, "", "", ""},
	{26, "done", "rolled-back", 0, "", "", ""},
}

// Published journal names, oldest first.
const (
	cpeTOlder  = "20261101T000000.000000001Z"
	cpeTLatest = "20261128T060000.000000001Z"
)

// cpeTVersion is the release every publication in these tests names.
const cpeTVersion = "1.2.3"

// cpeTRefusal is the refusal WithEligibleHome reports for a home whose history or legacy installation forbids
// publication.
const cpeTRefusal = "model-gateway: legacy installation detected; keep using the Node plugin."

// cpeTHistory is the published migration history placed in one state directory.
type cpeTHistory int

const (
	// cpeTNoHistory places nothing; the state directory need not exist.
	cpeTNoHistory cpeTHistory = iota
	// cpeTCommitted is one complete keep-stopped migration.
	cpeTCommitted
	// cpeTRolledBack is one keep-stopped migration reversed to its terminal rollback.
	cpeTRolledBack
	// cpeTPending is an older commit followed by a later journal whose install intent is still open.
	cpeTPending
	// cpeTInvalid is an older commit followed by a later journal whose manifest is cut in half.
	cpeTInvalid
)

// cpeTRolledBackEvents is the event log of a keep-stopped migration reversed to its terminal rollback.
func cpeTRolledBackEvents() string {
	return cpeTEvents(slices.Concat(cpeTKeepForward, cpeTKeepRollback)...)
}

// cpeTJournal publishes one journal of ordinary private files in the migration root below stateDir.
func cpeTJournal(t *testing.T, stateDir, name, manifest, events string) {
	t.Helper()
	dir := filepath.Join(stateDir, "migration", name)
	sinsTMkdir(t, dir, 0o700)
	sinsTWrite(t, filepath.Join(dir, "manifest.json"), []byte(manifest), 0o600)
	sinsTWrite(t, filepath.Join(dir, "events.jsonl"), []byte(events), 0o600)
}

// cpeTPlaceHistory publishes the journals of kind below stateDir.
func cpeTPlaceHistory(t *testing.T, stateDir string, kind cpeTHistory) {
	t.Helper()
	committed := cpeTEvents(cpeTKeepForward...)
	switch kind {
	case cpeTNoHistory:
	case cpeTCommitted:
		cpeTJournal(t, stateDir, cpeTOlder, cpeTKeepManifest, committed)
	case cpeTRolledBack:
		cpeTJournal(t, stateDir, cpeTOlder, cpeTKeepManifest, cpeTRolledBackEvents())
	case cpeTPending:
		cpeTJournal(t, stateDir, cpeTOlder, cpeTKeepManifest, committed)
		cpeTJournal(t, stateDir, cpeTLatest, cpeTKeepManifest, cpeTEvents(cpeTKeepForward[0]))
	case cpeTInvalid:
		cpeTJournal(t, stateDir, cpeTOlder, cpeTKeepManifest, committed)
		cpeTJournal(t, stateDir, cpeTLatest, cpeTKeepManifest[:len(cpeTKeepManifest)/2], "")
	default:
		t.Fatalf("fixture: unknown history %d", kind)
	}
}

// Registry documents. The legacy entry is the installed-plugin record the registry reader's own tests use.
const (
	cpeTRegistryLegacy        = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]}}`
	cpeTRegistryNoPlugins     = `{"other":{}}`
	cpeTRegistryTwoPlugins    = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}]},"plugins":{}}`
	cpeTRegistryTwoKeys       = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}],"model-gateway@eigenwise-toolshed":[]}}`
	cpeTRegistryNoInstallPath = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user"}]}}`
	cpeTRegistryNumberPath    = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":52}]}}`
	cpeTRegistryNULPath       = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"/installs/\u00000.52.0"}]}}`
	cpeTRegistryOtherKey      = `{"plugins":{"model-gateway@fork":[{"version":"0.40.0","scope":"user","installPath":"/installs/0.40.0"}]}}`
	cpeTRegistryEmptyKey      = `{"plugins":{"model-gateway@eigenwise-toolshed":[]}}`
	cpeTRegistryTruncated     = `{"plugins":{"model-gateway@eigenwise-toolshed":[`
	cpeTRegistryNotObject     = `["model-gateway@eigenwise-toolshed"]`
	cpeTRegistryPluginsArray  = `{"plugins":[{"model-gateway@eigenwise-toolshed":[{"installPath":"/installs/0.52.0"}]}]}`
	cpeTRegistryKeyObject     = `{"plugins":{"model-gateway@eigenwise-toolshed":{"version":"0.52.0","scope":"user","installPath":"/installs/0.52.0"}}}`
	cpeTRegistryRelative      = `{"plugins":{"model-gateway@eigenwise-toolshed":[{"version":"0.52.0","scope":"user","installPath":"installs/0.52.0"}]}}`
)

// cpeTRegistry is what sits at one registry path. The zero value is absence.
type cpeTRegistry struct {
	// data is the content of the regular file.
	data string
	// empty puts a regular file of zero bytes at the path.
	empty bool
	// directory puts an empty directory at the path instead.
	directory bool
}

// cpeTImage is what sits at one launcher name.
type cpeTImage int

const (
	cpeTAbsent cpeTImage = iota
	// cpeTGoCommand and cpeTGoUpdater are the Go renderer's launcher and updater.
	cpeTGoCommand
	cpeTGoUpdater
	// cpeTNodeCommand and cpeTNodeUpdater are the pinned images the Node plugin published.
	cpeTNodeCommand
	cpeTNodeUpdater
	// cpeTNodeCommandPart is the first half of the Node command launcher: historical bytes cut short.
	cpeTNodeCommandPart
	// cpeTGoCommandPart is the first half of the Go command launcher: a publication cut short.
	cpeTGoCommandPart
	// cpeTGoCommandAltered is the Go command launcher with one line appended.
	cpeTGoCommandAltered
	// cpeTUnknown is a launcher that neither publisher ever wrote.
	cpeTUnknown
	// cpeTLinkToGoCommand is a symbolic link to a regular file elsewhere holding the Go command launcher.
	cpeTLinkToGoCommand
	// cpeTDirectory is an empty directory.
	cpeTDirectory
)

// cpeTHome is one private home holding every path the eligibility rules consult. Its root is resolved, so that no
// component of any of these paths is a symbolic link. The state override always points away from the normal gateway
// home, so that a predicate evaluated at the override instead is caught.
type cpeTHome struct {
	root, home, gatewayHome, stateOverride string
	launcher, updater, breadcrumb          string
	cacheRegistry, configRegistry          string
	env                                    map[string]string
}

func cpeTNewHome(t *testing.T) *cpeTHome {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := &cpeTHome{root: root, home: filepath.Join(root, "home"), stateOverride: filepath.Join(root, "state-override")}
	h.gatewayHome = filepath.Join(h.home, ".claude", "model-gateway")
	h.launcher = filepath.Join(h.gatewayHome, "model-gateway.js")
	h.updater = filepath.Join(h.gatewayHome, "update.js")
	h.breadcrumb = filepath.Join(h.home, ".claude", "toolshed", "registry", "model-gateway.json")
	h.cacheRegistry = filepath.Join(root, "plugin-cache", "installed_plugins.json")
	h.configRegistry = filepath.Join(h.home, ".claude", "plugins", "installed_plugins.json")
	h.env = map[string]string{
		"HOME":                         h.home,
		"CLAUDE_CODE_PLUGIN_CACHE_DIR": filepath.Dir(h.cacheRegistry),
		"MODEL_GATEWAY_STATE_DIR":      h.stateOverride,
	}
	sinsTMkdir(t, h.home, 0o700)

	// The fixture is only meaningful while the resolver agrees with it: the normal gateway home, an effective state
	// override elsewhere, and the two registries in search order.
	type resolved struct {
		GatewayHome, StateDir string
		Registries            []string
	}
	var got resolved
	r := h.resolver()
	if got.GatewayHome, err = r.GatewayHome(); err != nil {
		t.Fatal(err)
	}
	if got.StateDir, err = r.StateDir(); err != nil {
		t.Fatal(err)
	}
	if got.Registries, err = r.PluginRegistryPaths(); err != nil {
		t.Fatal(err)
	}
	want := resolved{GatewayHome: h.gatewayHome, StateDir: h.stateOverride, Registries: []string{h.cacheRegistry, h.configRegistry}}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Fatalf("fixture precondition: resolver paths (-want +got):\n%s", diff)
	}
	return h
}

func (h *cpeTHome) resolver() paths.Resolver { return sinsTResolver(h.env) }

// publication is the command-only publication of this home.
func (h *cpeTHome) publication() Publication { return Publication{Home: h.home, Version: cpeTVersion} }

// goImages returns the renderer's command launcher and updater for this home.
func (h *cpeTHome) goImages(t *testing.T) (command, updater Image) {
	t.Helper()
	images, err := PublisherFiles(h.publication())
	if err != nil {
		t.Fatalf("fixture: PublisherFiles() = %v", err)
	}
	if len(images) < 2 || images[0].Path != h.launcher || images[1].Path != h.updater {
		t.Fatalf("fixture precondition: PublisherFiles() paths do not start with %s and %s", h.launcher, h.updater)
	}
	return images[0], images[1]
}

// imageBytes returns the bytes of kind. The Node images are the package's checked-in pinned fixtures, read relative to
// the package directory go test runs in; no environment variable or production path decides where they are read.
func (h *cpeTHome) imageBytes(t *testing.T, kind cpeTImage) []byte {
	t.Helper()
	command, updater := h.goImages(t)
	switch kind {
	case cpeTGoCommand:
		return command.Data
	case cpeTGoUpdater:
		return updater.Data
	case cpeTNodeCommand:
		return legacyImgTRead(t, legacyImgTCommandFile)
	case cpeTNodeUpdater:
		return legacyImgTRead(t, legacyImgTUpdaterFile)
	case cpeTNodeCommandPart:
		data := legacyImgTRead(t, legacyImgTCommandFile)
		return data[:len(data)/2]
	case cpeTGoCommandPart:
		return command.Data[:len(command.Data)/2]
	case cpeTGoCommandAltered:
		return append(slices.Clone(command.Data), "// altered\n"...)
	case cpeTUnknown:
		return []byte("#!/usr/bin/env node\n'use strict';\nconsole.log('written by neither publisher');\n")
	default:
		t.Fatalf("fixture: image %d has no bytes", kind)
		return nil
	}
}

// place puts kind at path with mode 0600, creating missing parents 0700.
func (h *cpeTHome) place(t *testing.T, path string, kind cpeTImage) {
	t.Helper()
	switch kind {
	case cpeTAbsent:
	case cpeTDirectory:
		sinsTMkdir(t, path, 0o700)
	case cpeTLinkToGoCommand:
		elsewhere := filepath.Join(h.root, "elsewhere", filepath.Base(path))
		sinsTWrite(t, elsewhere, h.imageBytes(t, cpeTGoCommand), 0o600)
		sinsTMkdir(t, filepath.Dir(path), 0o700)
		if err := os.Symlink(elsewhere, path); err != nil {
			t.Fatal(err)
		}
	default:
		sinsTWrite(t, path, h.imageBytes(t, kind), 0o600)
	}
}

// placeRegistry puts reg at path.
func (h *cpeTHome) placeRegistry(t *testing.T, path string, reg cpeTRegistry) {
	t.Helper()
	switch {
	case reg.directory:
		sinsTMkdir(t, path, 0o700)
	case reg.empty:
		sinsTWrite(t, path, nil, 0o600)
	case reg.data != "":
		sinsTWrite(t, path, []byte(reg.data), 0o600)
	}
}

// Inputs an error can name.
const (
	cpeTInputHistory  = "history"
	cpeTInputCache    = "cache registry"
	cpeTInputConfig   = "config registry"
	cpeTInputLauncher = "launcher"
	cpeTInputUpdater  = "updater"
)

// input returns the absolute path an error about role must name. A history error names the normal gateway home,
// never a journal inside it or the state override.
func (h *cpeTHome) input(t *testing.T, role string) string {
	t.Helper()
	switch role {
	case cpeTInputHistory:
		return h.gatewayHome
	case cpeTInputCache:
		return h.cacheRegistry
	case cpeTInputConfig:
		return h.configRegistry
	case cpeTInputLauncher:
		return h.launcher
	case cpeTInputUpdater:
		return h.updater
	default:
		t.Fatalf("fixture: unknown input %q", role)
		return ""
	}
}

// checkInput fails unless err reports the input of role exactly, as cpeTCheckPath requires, with every other input
// of this home as a competitor.
func (h *cpeTHome) checkInput(t *testing.T, call string, err error, role string) {
	t.Helper()
	cpeTCheckPath(t, call, err, h.input(t, role), h.competitors()...)
}

// competitors returns every path of this home a diagnostic could name instead of the reporting one: the home, the
// normal gateway home, both registries, both launchers and the state override. cpeTCheckPath skips the reporting path
// itself and its ancestors.
func (h *cpeTHome) competitors() []string {
	return []string{h.home, h.gatewayHome, h.cacheRegistry, h.configRegistry, h.launcher, h.updater, h.stateOverride}
}

// cpeTCheckDiagnostic checks a busy, cannot-lock or cannot-publish error as cpeTCheckPath does, and also requires its
// text to hold phrase immediately followed by the whole of want, which the end of the text or the ": " before a cause
// follows. A longer path that merely starts with want does not satisfy it.
func cpeTCheckDiagnostic(t *testing.T, call string, err error, phrase, want string, competitors ...string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s = nil; want %q followed by %s", call, phrase, want)
		return
	}
	cpeTCheckPath(t, call, err, want, competitors...)
	text, found := err.Error(), false
	for rest := text; ; {
		_, after, ok := strings.Cut(rest, phrase+want)
		if !ok {
			break
		}
		if after == "" || strings.HasPrefix(after, ": ") {
			found = true
			break
		}
		rest = after
	}
	if !found {
		t.Errorf("%s error %q; want %q followed by exactly %s, then the end or \": \"", call, text, phrase, want)
	}
}

// cpeTCheckPath fails unless the outermost *fs.PathError in the chain of a non-nil err, the one errors.As finds first,
// has want as its Path exactly, and unless the text of err names none of competitors. A competitor contained in want,
// want itself or one of its ancestors, is not checked there: an echo of want in an inner cause names it.
func cpeTCheckPath(t *testing.T, call string, err error, want string, competitors ...string) {
	t.Helper()
	if err == nil {
		return
	}
	if pathErr, ok := errors.AsType[*fs.PathError](err); !ok {
		t.Errorf("%s error %q carries no *fs.PathError; want one whose Path is %s", call, err, want)
	} else if pathErr.Path != want {
		t.Errorf("%s error reports the path %s; want exactly %s", call, pathErr.Path, want)
	}
	text := err.Error()
	for _, other := range competitors {
		if !strings.Contains(want, other) && strings.Contains(text, other) {
			t.Errorf("%s error %q names %s; want only %s", call, text, other, want)
		}
	}
}

// cpeTEntry is what an observer sees of one directory entry without following a symbolic link. Access and change
// times are left out: reading changes the one, and a legitimate rename can change the other. So a chmod to the mode
// an entry already has, or a write that is later undone, does not show in an entry.
type cpeTEntry struct {
	Mode       fs.FileMode
	Dev, Inode uint64
	ModTime    time.Time
	Digest     string
	Target     string
}

// cpeTStat describes one entry without following a final symbolic link.
func cpeTStat(t *testing.T, path string) cpeTEntry {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("lstat %s: no stat_t", path)
	}
	entry := cpeTEntry{Mode: info.Mode(), Dev: uint64(st.Dev), Inode: st.Ino, ModTime: info.ModTime()}
	switch {
	case info.Mode().IsRegular():
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		entry.Digest = sinsTDigest(data)
	case info.Mode()&fs.ModeSymlink != 0:
		if entry.Target, err = os.Readlink(path); err != nil {
			t.Fatalf("readlink %s: %v", path, err)
		}
	}
	return entry
}

// cpeTTree records every entry below root, root included as ".". An entry added or removed anywhere, a lock or
// temporary file included, changes the record, as does one whose mode, inode, bytes, link target or modification time
// differs. A change that is undone before the record is taken does not.
func cpeTTree(t *testing.T, root string) map[string]cpeTEntry {
	t.Helper()
	tree := map[string]cpeTEntry{}
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		tree[rel] = cpeTStat(t, path)
		return nil
	})
	if err != nil {
		t.Fatalf("record %s: %v", root, err)
	}
	return tree
}

func cpeTEligibleCall(t *testing.T, resolver paths.Resolver) (allowed bool, err error) {
	defer sinsTRecover(t, "Eligible", &err)
	return Eligible(resolver)
}

func cpeTWithEligibleHomeCall(t *testing.T, ctx context.Context, resolver paths.Resolver, operation func(context.Context) error) (err error) {
	defer sinsTRecover(t, "WithEligibleHome", &err)
	return WithEligibleHome(ctx, resolver, operation)
}

func cpeTPublishCommandCall(t *testing.T, ctx context.Context, resolver paths.Resolver, p Publication) (err error) {
	defer sinsTRecover(t, "PublishCommand", &err)
	return PublishCommand(ctx, resolver, p)
}

// cpeTUnchanged fails when the tree below root differs from before.
func cpeTUnchanged(t *testing.T, call, root string, before map[string]cpeTEntry) {
	t.Helper()
	if diff := gocmp.Diff(before, cpeTTree(t, root)); diff != "" {
		t.Errorf("%s changed the fixture (-before +after):\n%s", call, diff)
	}
}

func TestCommandPublisherEligibility(t *testing.T) {
	tests := map[string]struct {
		// normal is the history at the normal gateway home; override is the sentinel history at the state override.
		normal, override cpeTHistory
		// cache and config are the two registries in search order.
		cache, config cpeTRegistry
		// launcher and updater are the files at model-gateway.js and update.js in the gateway home.
		launcher, updater cpeTImage
		// want is the permission when wantErr is empty.
		want bool
		// wantErr names the input the error must report.
		wantErr string
	}{
		// History is evaluated first.

		// Catches a predicate that classifies the legacy installation before the history, or that reports the
		// registry instead of the gateway home.
		"error: invalid history is reported at the gateway home before a malformed registry": {
			normal: cpeTInvalid, config: cpeTRegistry{data: cpeTRegistryTruncated}, wantErr: cpeTInputHistory,
		},
		// Catches a predicate that lets legacy evidence decide when the history cannot be classified.
		"error: invalid history wins over a legacy entry and the Node command launcher": {
			normal: cpeTInvalid, cache: cpeTRegistry{data: cpeTRegistryLegacy}, launcher: cpeTNodeCommand, wantErr: cpeTInputHistory,
		},
		// Catches a predicate that inspects the launchers, and fails on the unknown updater, before the history.
		"success: rolled-back history refuses beside an unknown updater": {
			normal: cpeTRolledBack, launcher: cpeTGoCommand, updater: cpeTUnknown,
		},
		// Catches a predicate that lets an older commit authorize an active migration, or inspects the updater.
		"success: pending history refuses beside an unknown updater": {
			normal: cpeTPending, updater: cpeTUnknown,
		},
		// Catches a predicate that reads the registries before the history and lets a decode error mask an active
		// migration.
		"success: pending history refuses beside a truncated registry": {
			normal: cpeTPending, cache: cpeTRegistry{data: cpeTRegistryTruncated},
		},
		// Catches the same order with a registry of the wrong shape beside an active migration.
		"success: pending history refuses beside a registry whose plugins member is not an object": {
			normal: cpeTPending, config: cpeTRegistry{data: cpeTRegistryPluginsArray},
		},
		// Catches a predicate that reads the registries before the history and lets a decode error mask a rollback.
		"success: rolled-back history refuses beside a truncated registry": {
			normal: cpeTRolledBack, config: cpeTRegistry{data: cpeTRegistryTruncated},
		},
		// Catches the same order with a registry of the wrong shape beside a rollback.
		"success: rolled-back history refuses beside a registry whose plugins member is not an object": {
			normal: cpeTRolledBack, cache: cpeTRegistry{data: cpeTRegistryPluginsArray},
		},
		// Catches a predicate that falls back to legacy evidence, of which there is none, after a rollback.
		"success: rolled-back history refuses without any legacy evidence": {
			normal: cpeTRolledBack,
		},
		// Catches a predicate that classifies the legacy installation after a commit.
		"success: committed history allows beside an unreadable legacy-only registry": {
			normal: cpeTCommitted, config: cpeTRegistry{directory: true}, want: true,
		},
		// Catches a predicate that lets a retained legacy installation override a commit.
		"success: committed history allows beside a legacy entry and both Node launchers": {
			normal: cpeTCommitted, cache: cpeTRegistry{data: cpeTRegistryLegacy}, launcher: cpeTNodeCommand, updater: cpeTNodeUpdater, want: true,
		},
		// Catches a predicate that validates registries after a commit.
		"success: committed history allows beside a malformed registry": {
			normal: cpeTCommitted, cache: cpeTRegistry{data: cpeTRegistryTruncated}, want: true,
		},
		// Catches a predicate that compares launchers after a commit; the target is validated by the publisher.
		"success: committed history allows beside an altered command launcher": {
			normal: cpeTCommitted, launcher: cpeTGoCommandAltered, want: true,
		},

		// The normal gateway home decides, never the state override.

		// Catches a predicate evaluated at the state override.
		"success: rolled-back history at the gateway home refuses although the override holds a commit": {
			normal: cpeTRolledBack, override: cpeTCommitted,
		},
		// Catches a predicate that reads both homes and fails on either.
		"success: committed history at the gateway home allows although the override holds invalid history": {
			normal: cpeTCommitted, override: cpeTInvalid, want: true,
		},
		// Catches a predicate that refuses a fresh gateway home because of the override's rollback.
		"success: a fresh gateway home allows although the override holds a rollback": {
			override: cpeTRolledBack, want: true,
		},
		// Catches an error reported at the override, or a predicate that takes the override's commit.
		"error: invalid history at the gateway home is reported although the override holds a commit": {
			normal: cpeTInvalid, override: cpeTCommitted, wantErr: cpeTInputHistory,
		},

		// Without history, every registry is read strictly.

		// Catches a predicate that refuses a home with no evidence at all, both launcher names missing.
		"success: no history, no registry and no launcher is a fresh home": {
			want: true,
		},
		// Catches a prefix match on the plugin name, or a valid object without the key read as malformed.
		"success: an absent exact key in both registries is not an installation": {
			cache: cpeTRegistry{data: cpeTRegistryOtherKey}, config: cpeTRegistry{data: cpeTRegistryOtherKey}, want: true,
		},
		// Catches a present but empty exact-key list read as an installation.
		"success: an empty exact-key list is not an installation": {
			cache: cpeTRegistry{data: cpeTRegistryEmptyKey}, config: cpeTRegistry{data: cpeTRegistryEmptyKey}, want: true,
		},
		// Catches a predicate that ignores the cache registry.
		"success: a legacy entry in the cache registry refuses": {
			cache: cpeTRegistry{data: cpeTRegistryLegacy},
		},
		// Catches a predicate that stops at the first registry that exists.
		"success: a legacy entry in the config registry refuses behind a cache registry without the key": {
			cache: cpeTRegistry{data: cpeTRegistryOtherKey}, config: cpeTRegistry{data: cpeTRegistryLegacy},
		},
		// Catches a decode error read as absence and the home called fresh.
		"error: a truncated cache registry is reported": {
			cache: cpeTRegistry{data: cpeTRegistryTruncated}, wantErr: cpeTInputCache,
		},
		// Catches a predicate that stops after the absent cache registry, or reports the wrong registry.
		"error: a truncated config registry is reported after an absent cache registry": {
			config: cpeTRegistry{data: cpeTRegistryTruncated}, wantErr: cpeTInputConfig,
		},
		// Catches a predicate that stops reading at the first legacy entry and misses a damaged registry.
		"error: a truncated config registry is reported beside a legacy entry in the cache registry": {
			cache: cpeTRegistry{data: cpeTRegistryLegacy}, config: cpeTRegistry{data: cpeTRegistryTruncated}, wantErr: cpeTInputConfig,
		},
		// Catches a registry whose root is not an object read as having no plugins.
		"error: a registry that is not an object is reported": {
			config: cpeTRegistry{data: cpeTRegistryNotObject}, wantErr: cpeTInputConfig,
		},
		// Catches a plugins member of the wrong type read as having no plugins.
		"error: a registry whose plugins member is not an object is reported": {
			cache: cpeTRegistry{data: cpeTRegistryPluginsArray}, wantErr: cpeTInputCache,
		},
		// Catches an object without a plugins member read as a registry with no plugins.
		"error: a registry without a plugins member is reported": {
			config: cpeTRegistry{data: cpeTRegistryNoPlugins}, wantErr: cpeTInputConfig,
		},
		// Catches a present file of zero bytes read as absence.
		"error: an empty registry file is reported": {
			cache: cpeTRegistry{empty: true}, wantErr: cpeTInputCache,
		},
		// Catches two plugins members resolved by whichever a decoder keeps, the one with the entry or the empty one.
		"error: a registry with two plugins members is reported": {
			config: cpeTRegistry{data: cpeTRegistryTwoPlugins}, wantErr: cpeTInputConfig,
		},
		// Catches two exact-key members resolved by whichever a decoder keeps, the one with the entry or the empty one.
		"error: a registry with two exact-key members is reported": {
			cache: cpeTRegistry{data: cpeTRegistryTwoKeys}, wantErr: cpeTInputCache,
		},
		// Catches an entry without an install path counted as an installation or dropped.
		"error: a legacy entry without an install path is reported": {
			config: cpeTRegistry{data: cpeTRegistryNoInstallPath}, wantErr: cpeTInputConfig,
		},
		// Catches an install path that is not a string counted as an installation or dropped.
		"error: a legacy entry whose install path is not a string is reported": {
			cache: cpeTRegistry{data: cpeTRegistryNumberPath}, wantErr: cpeTInputCache,
		},
		// Catches an install path checked only for being a string that starts with a separator: a decoded NUL byte
		// cannot occur in a file name.
		"error: a legacy entry whose install path holds a NUL byte is reported": {
			config: cpeTRegistry{data: cpeTRegistryNULPath}, wantErr: cpeTInputConfig,
		},
		// Catches an exact key whose value is not an array read as no installation.
		"error: a registry whose exact key is not an array is reported": {
			config: cpeTRegistry{data: cpeTRegistryKeyObject}, wantErr: cpeTInputConfig,
		},
		// Catches an entry with a relative install path accepted, or dropped as install.ReadEntries drops errors.
		"error: a legacy entry with a relative install path is reported": {
			cache: cpeTRegistry{data: cpeTRegistryRelative}, wantErr: cpeTInputCache,
		},
		// Catches a read error at a registry path read as absence.
		"error: a directory at the config registry path is not absence": {
			config: cpeTRegistry{directory: true}, wantErr: cpeTInputConfig,
		},

		// Without history, each present launcher is compared with the images of its own role.

		// Catches a missing updater beside the Go command read as a partial image.
		"success: a Go command launcher without an updater is not legacy": {
			launcher: cpeTGoCommand, want: true,
		},
		// Catches the Go images mistaken for legacy evidence.
		"success: the Go command launcher and updater are not legacy": {
			launcher: cpeTGoCommand, updater: cpeTGoUpdater, want: true,
		},
		// Catches a predicate that consults only the registries.
		"success: the pinned Node command launcher is legacy evidence": {
			launcher: cpeTNodeCommand,
		},
		// Catches a predicate that inspects only the command launcher.
		"success: the pinned Node updater alone is legacy evidence": {
			updater: cpeTNodeUpdater,
		},
		// Catches a legacy updater outweighed by a Go command beside it.
		"success: the pinned Node updater beside a Go command launcher is legacy evidence": {
			launcher: cpeTGoCommand, updater: cpeTNodeUpdater,
		},
		// Catches a prefix comparison that accepts historical bytes cut short.
		"error: partial Node command bytes are reported": {
			launcher: cpeTNodeCommandPart, wantErr: cpeTInputLauncher,
		},
		// Catches a comparison that tolerates trailing bytes after the Go image.
		"error: an altered Go command launcher is reported": {
			launcher: cpeTGoCommandAltered, wantErr: cpeTInputLauncher,
		},
		// Catches images compared without their role: the Node updater at the command name.
		"error: the Node updater at the command name is the wrong role": {
			launcher: cpeTNodeUpdater, wantErr: cpeTInputLauncher,
		},
		// Catches the Go updater accepted at the command name.
		"error: the Go updater at the command name is the wrong role": {
			launcher: cpeTGoUpdater, wantErr: cpeTInputLauncher,
		},
		// Catches the Go command accepted at the updater name.
		"error: the Go command at the updater name is the wrong role": {
			launcher: cpeTGoCommand, updater: cpeTGoCommand, wantErr: cpeTInputUpdater,
		},
		// Catches the Node command accepted at the updater name.
		"error: the Node command at the updater name is the wrong role": {
			updater: cpeTNodeCommand, wantErr: cpeTInputUpdater,
		},
		// Catches an unrecognized updater excused because the command launcher beside it matches.
		"error: an unknown updater beside an exact Go command launcher is reported": {
			launcher: cpeTGoCommand, updater: cpeTUnknown, wantErr: cpeTInputUpdater,
		},
		// Catches an unrecognized updater excused because the legacy command launcher already decided.
		"error: an unknown updater beside the Node command launcher is reported": {
			launcher: cpeTNodeCommand, updater: cpeTUnknown, wantErr: cpeTInputUpdater,
		},
		// Catches a launcher read that follows a symbolic link to the Go image.
		"error: a symlinked command launcher is not followed": {
			launcher: cpeTLinkToGoCommand, wantErr: cpeTInputLauncher,
		},
		// Catches a read error at a launcher name read as absence.
		"error: a directory at the updater name is not absence": {
			updater: cpeTDirectory, wantErr: cpeTInputUpdater,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			cpeTPlaceHistory(t, h.gatewayHome, tt.normal)
			cpeTPlaceHistory(t, h.stateOverride, tt.override)
			h.placeRegistry(t, h.cacheRegistry, tt.cache)
			h.placeRegistry(t, h.configRegistry, tt.config)
			h.place(t, h.launcher, tt.launcher)
			h.place(t, h.updater, tt.updater)
			cpeTAge(t, h.root)
			resolver := h.resolver()
			before := cpeTTree(t, h.root)

			allowed, err := cpeTEligibleCall(t, resolver)
			if tt.wantErr != "" {
				if allowed || err == nil {
					t.Errorf("Eligible() = %v, %v; want false and an error naming the %s %s", allowed, err, tt.wantErr, h.input(t, tt.wantErr))
				}
				h.checkInput(t, "Eligible()", err, tt.wantErr)
			} else if allowed != tt.want || err != nil {
				t.Errorf("Eligible() = %v, %v; want %v, nil", allowed, err, tt.want)
			}
			cpeTUnchanged(t, "Eligible()", h.root, before)

			ran := false
			err = cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(context.Context) error {
				ran = true
				return nil
			})
			switch {
			case tt.wantErr != "":
				if ran || err == nil {
					t.Errorf("WithEligibleHome() ran the operation: %v, returned %v; want no operation and an error naming the %s", ran, err, tt.wantErr)
				}
				h.checkInput(t, "WithEligibleHome()", err, tt.wantErr)
			case !tt.want:
				if ran {
					t.Errorf("WithEligibleHome() ran the operation in an ineligible home")
				}
				cpeTCheckRefusal(t, "WithEligibleHome()", err)
			default:
				if !ran || err != nil {
					t.Errorf("WithEligibleHome() ran the operation: %v, returned %v; want it run and nil", ran, err)
				}
			}
			cpeTUnchanged(t, "WithEligibleHome()", h.root, before)
		})
	}
}

// cpeTCheckRefusal fails unless err is the refusal of an ineligible home.
func cpeTCheckRefusal(t *testing.T, call string, err error) {
	t.Helper()
	if !errors.Is(err, migrate.ErrLegacy) {
		t.Fatalf("%s = %v; want migrate.ErrLegacy", call, err)
	}
	if diff := gocmp.Diff(cpeTRefusal, err.Error()); diff != "" {
		t.Errorf("%s error mismatch (-want +got):\n%s", call, diff)
	}
}
