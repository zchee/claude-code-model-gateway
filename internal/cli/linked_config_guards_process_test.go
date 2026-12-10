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

//go:build process && (linux || darwin)

package cli_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/cli/version"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

const configLinkPriorStable = "#!/bin/sh\n[ \"$1\" = version ] || exit 2\nprintf '%s\\n' '0.9.0'\n"

const configLinkJournalName = "20200101T000000.000000000Z"

func (f configLinkHome) legacyInstall(t *testing.T, disabled bool) string {
	t.Helper()
	root := filepath.Join(f.base, "old-plugin")
	oldCLI := filepath.Join(root, "bin", "model-gateway.js")
	configLinkWrite(t, oldCLI, "#!/usr/bin/env node\nprocess.exitCode = 2;\n", 0o600)
	configLinkWrite(t, filepath.Join(f.physical, "plugins", "installed_plugins.json"), fmt.Sprintf("{\"plugins\":{\"model-gateway@eigenwise-toolshed\":[{\"version\":\"0.52.0\",\"scope\":\"user\",\"installPath\":%q}]}}\n", root), 0o600)
	configLinkWrite(t, f.userSettings(), fmt.Sprintf("{\"enabledPlugins\":{\"model-gateway@eigenwise-toolshed\":%t}}\n", !disabled), 0o600)
	return oldCLI
}

type configLinkJournal struct {
	dir, manifest, events, preSettings, currentSettings, restoredSettings, physicalSettings string
}

func (f configLinkHome) seedJournal(t *testing.T, committed, finalLink bool) configLinkJournal {
	t.Helper()
	oldCLI := f.legacyInstall(t, true)
	j := configLinkJournal{dir: filepath.Join(f.gateway, "migration", configLinkJournalName)}
	j.physicalSettings = f.userSettings()
	settingsLink := "null"
	if finalLink {
		if err := os.Remove(f.userSettings()); err != nil {
			t.Fatal(err)
		}
		j.physicalSettings = filepath.Join(f.physical, "real-settings.json")
		configLinkSymlink(t, "real-settings.json", f.userSettings())
		settingsLink = `"real-settings.json"`
	}
	stable, launcher := filepath.Join(f.logicalGateway(), "bin", "model-gateway"), filepath.Join(f.logicalGateway(), "model-gateway.js")
	legacyHook := fmt.Sprintf("node \"%s\" readiness-gate", launcher)
	j.preSettings = fmt.Sprintf("{\"theme\":\"dark\",\"hooks\":{\"SessionStart\":[{\"hooks\":[{\"type\":\"command\",\"command\":%q}]}]}}\n", legacyHook)
	const migrated = "{\"theme\":\"dark\",\"hooks\":{\"SessionStart\":[{\"hooks\":[{\"type\":\"command\",\"command\":%q,\"args\":[\"readiness-gate\"]}]}]}}\n"
	postSettings := fmt.Sprintf(migrated, stable)
	j.currentSettings = strings.Replace(postSettings, `"theme":"dark"`, `"theme":"light","added":true`, 1)
	j.restoredSettings = strings.Replace(j.preSettings, `"theme":"dark"`, `"theme":"light","added":true`, 1)
	entries := []struct {
		role, op, path, target, link, before, after string
		beforeMode, afterMode                       fs.FileMode
	}{
		{"stable", "install", stable, stable, "null", "old stable\n", configLinkPriorStable, 0o711, 0o755},
		{"launcher", "publish", launcher, launcher, "null", "old launcher\n", "new launcher\n", 0o640, 0o600},
		{"updater", "publish", filepath.Join(f.logicalGateway(), "update.js"), filepath.Join(f.logicalGateway(), "update.js"), "null", "", "new updater\n", 0, 0o600},
		{"settings", "settings", filepath.Join(f.config, "settings.json"), j.physicalSettings, settingsLink, j.preSettings, postSettings, 0o640, 0o640},
		{"marker", "marker", filepath.Join(f.logicalGateway(), "intentionally-stopped.json"), filepath.Join(f.logicalGateway(), "intentionally-stopped.json"), "null", "", "{}\n", 0, 0o600},
	}
	kindDigest := func(body string, mode fs.FileMode) (kind, digest string) {
		if mode == 0 {
			return "absent", "null"
		}
		return "regular", fmt.Sprintf("\"%x\"", sha256.Sum256([]byte(body)))
	}
	var items, events strings.Builder
	seq := 0
	appendEvent := func(action, op string, id int, pre, post string) {
		seq++
		fmt.Fprintf(&events, "{\"seq\":%d,\"action\":%q,\"op\":%q,\"item\":%d,\"pre\":%s,\"post\":%s,\"generation\":null}\n", seq, action, op, id, pre, post)
	}
	for i, e := range entries {
		id := i + 1
		if i != 0 {
			items.WriteByte(',')
		}
		bk, pre := kindDigest(e.before, e.beforeMode)
		ak, post := kindDigest(e.after, e.afterMode)
		fmt.Fprintf(&items, "{\"id\":%d,\"role\":%q,\"path\":%q,\"target\":%q,\"link\":%s,\"aliases\":[],\"linkGroup\":0,\"before\":{\"kind\":%q,\"mode\":%d,\"sha256\":%s},\"after\":{\"kind\":%q,\"mode\":%d,\"sha256\":%s}}", id, e.role, e.path, e.target, e.link, bk, e.beforeMode, pre, ak, e.afterMode, post)
		if committed || i == 0 {
			appendEvent("intent", e.op, id, pre, post)
		}
		if !committed {
			continue
		}
		appendEvent("done", e.op, id, pre, post)
		if e.beforeMode != 0 {
			configLinkWrite(t, filepath.Join(j.dir, "before", strconv.Itoa(id)), e.before, 0o600)
		}
		configLinkWrite(t, filepath.Join(j.dir, "after", strconv.Itoa(id)), e.after, 0o600)
		if e.role == "settings" {
			if err := os.Remove(j.physicalSettings); err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			configLinkWrite(t, j.physicalSettings, j.currentSettings, e.afterMode)
		} else {
			rel, err := filepath.Rel(f.logicalGateway(), e.path)
			if err != nil || !filepath.IsLocal(rel) {
				t.Fatalf("fixture item outside gateway: %s (%v)", e.path, err)
			}
			configLinkWrite(t, filepath.Join(f.gateway, rel), e.after, e.afterMode)
		}
	}
	if committed {
		appendEvent("intent", "commit", 0, "null", "null")
		appendEvent("done", "commit", 0, "null", "null")
		configLinkMkdir(t, filepath.Join(j.dir, "restore"))
	}
	j.manifest = fmt.Sprintf("{\"schema\":1,\"endState\":\"keep-stopped\",\"oldCLI\":%q,\"projectDir\":%q,\"items\":[%s]}\n", oldCLI, f.project, items.String())
	j.events = events.String()
	if state, err := migrate.InspectJournal([]byte(j.manifest), []byte(j.events)); err != nil || (committed && state.Phase != "committed") {
		t.Fatalf("invalid independent journal seed: state=%+v err=%v", state, err)
	}
	configLinkWrite(t, filepath.Join(j.dir, "manifest.json"), j.manifest, 0o600)
	configLinkWrite(t, filepath.Join(j.dir, "events.jsonl"), j.events, 0o600)
	return j
}

type configLinkTreeEntry struct {
	mode          fs.FileMode
	device, inode uint64
	mtime         time.Time
	data          string
}

func configLinkSnapshot(t testing.TB, root string) map[string]configLinkTreeEntry {
	t.Helper()
	tree := make(map[string]configLinkTreeEntry)
	if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return fmt.Errorf("missing native identity for %s", path)
		}
		item := configLinkTreeEntry{mode: info.Mode(), device: uint64(st.Dev), inode: st.Ino, mtime: info.ModTime()}
		switch {
		case entry.Type()&os.ModeSymlink != 0:
			item.data, err = os.Readlink(path)
		case entry.Type().IsRegular():
			var body []byte
			body, err = os.ReadFile(path)
			item.data = string(body)
		}
		if err != nil {
			return err
		}
		tree[path] = item
		return nil
	}); err != nil && (len(tree) != 0 || !errors.Is(err, fs.ErrNotExist)) {
		t.Fatalf("physical snapshot %s: %v", root, err)
	}
	return tree
}

func configLinkUnchanged(t testing.TB, root string, before map[string]configLinkTreeEntry) {
	t.Helper()
	if diff := gocmp.Diff(before, configLinkSnapshot(t, root), gocmp.AllowUnexported(configLinkTreeEntry{})); diff != "" {
		t.Errorf("physical tree %s changed (-before +after):\n%s", root, diff)
	}
}

func TestConfigLinkDoctorReadsJournal(t *testing.T) {
	for name, topology := range configLinkTopologies(true, true) {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, topology.linked)
			controlCode, controlOut, controlErr := f.run(t.Context(), "doctor")
			if controlCode != 1 || !strings.Contains(controlOut, "Codex dispatch refused:") {
				t.Fatalf("indeterminate: fixture did not independently show a down/uninstalled runtime: exit=%d stdout=%q stderr=%q", controlCode, controlOut, controlErr)
			}
			j := f.seedJournal(t, false, false)
			before := configLinkSnapshot(t, j.dir)
			code, out, stderr := f.run(t.Context(), "doctor")
			const journalHead = "migration journal:"
			const journalLine = "migration journal: forward, pending install; remedy: Migration is unavailable; keep using the Node plugin. Leave the files unchanged and inspect the migration history."
			var journals []string
			for line := range strings.SplitSeq(out, "\n") {
				if strings.Contains(line, journalHead) {
					journals = append(journals, line)
				}
			}
			if diff := gocmp.Diff([]string{journalLine}, journals); diff != "" {
				t.Errorf("doctor stdout journal findings (-want +got):\n%s", diff)
			}
			if code != controlCode || strings.Contains(stderr, journalHead) || strings.Contains(stderr, "cannot read migration history") {
				t.Errorf("doctor exit=%d stderr=%q; want exit %d and no journal findings on stderr", code, stderr, controlCode)
			}
			configLinkAssertDown(t, f)
			configLinkAbsent(t, filepath.Join(f.gateway, "bin", "claude-code-proxy"))
			configLinkUnchanged(t, j.dir, before)
		})
	}
}

func TestConfigLinkUntrustedConfiguration(t *testing.T) {
	tests := map[string]struct {
		arrange func(*testing.T, configLinkHome)
		cause   string
	}{
		"error: missing link target does not look like absent history": {arrange: func(t *testing.T, f configLinkHome) { configLinkReplace(t, f, "../absent") }, cause: "configuration link target is missing"},
		"error: ordinary file target is not a directory": {arrange: func(t *testing.T, f configLinkHome) {
			target := filepath.Join(f.base, "file")
			configLinkWrite(t, target, "not a directory\n", 0o600)
			configLinkReplace(t, f, target)
		}, cause: "configuration link target is not a directory"},
		"error: group-writable target is untrusted":           {arrange: func(t *testing.T, f configLinkHome) { configLinkChmod(t, f.physical, 0o770) }, cause: "configuration path is not trusted"},
		"error: other-writable target is untrusted":           {arrange: func(t *testing.T, f configLinkHome) { configLinkChmod(t, f.physical, 0o707) }, cause: "configuration path is not trusted"},
		"error: writable target ancestor is untrusted":        {arrange: func(t *testing.T, f configLinkHome) { configLinkUnsafeAncestor(t, f, 0o770) }, cause: "configuration path is not trusted"},
		"error: sticky writable target ancestor is untrusted": {arrange: func(t *testing.T, f configLinkHome) { configLinkUnsafeAncestor(t, f, 0o777|fs.ModeSticky) }, cause: "configuration path is not trusted"},
		"error: target traversal cannot clean away an extra link": {arrange: func(t *testing.T, f configLinkHome) {
			configLinkMkdir(t, filepath.Join(f.base, "other", "inside"))
			configLinkMkdir(t, filepath.Join(f.base, "other", "storage"))
			configLinkSymlink(t, "other/inside", filepath.Join(f.base, "hop"))
			configLinkReplace(t, f, "../hop/../storage")
		}, cause: "additional configuration path link is not allowed"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			tt.arrange(t, f)
			before := configLinkRefusalSnapshot(t, f)
			code, out, stderr := f.run(t.Context(), "doctor")
			prefix := fmt.Sprintf("model-gateway: ERROR: cannot read migration history in %q: ", filepath.Join(f.logicalGateway(), "migration"))
			const remedy = ". Inspect the history before retrying."
			matched := false
			for line := range strings.SplitSeq(stderr, "\n") {
				cause, hasPrefix := strings.CutPrefix(line, prefix)
				cause, hasRemedy := strings.CutSuffix(cause, remedy)
				if hasPrefix && hasRemedy && strings.Contains(cause, tt.cause) {
					matched = true
					break
				}
			}
			if code != 1 || !matched {
				t.Errorf("doctor exit=%d stdout=%q stderr=%q; want one line with %q, reason %q and remedy %q", code, out, stderr, prefix, tt.cause, remedy)
			}
			if diff := gocmp.Diff(before, configLinkRefusalSnapshot(t, f), gocmp.AllowUnexported(configLinkTreeEntry{})); diff != "" {
				t.Errorf("doctor changed the fixture (-before +after):\n%s", diff)
			}
		})
	}
}

func configLinkRefusalSnapshot(t *testing.T, f configLinkHome) map[string]configLinkTreeEntry {
	t.Helper()
	entries := configLinkSnapshot(t, f.base)
	if path := f.env["TMPDIR"]; entries[path].mode.IsDir() {
		entry := entries[path]
		entry.mtime = time.Time{}
		entries[path] = entry
	}
	return entries
}

func configLinkChmod(t *testing.T, path string, mode fs.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func configLinkUnsafeAncestor(t *testing.T, f configLinkHome, mode fs.FileMode) {
	t.Helper()
	parent := filepath.Join(f.base, "writable")
	target := filepath.Join(parent, "storage")
	configLinkMkdir(t, target)
	configLinkChmod(t, parent, mode)
	configLinkReplace(t, f, target)
}

func TestConfigLinkDescendantJournalRefusals(t *testing.T) {
	tests := map[string]struct{ components []string }{
		"error: migration root cannot be a link":      {components: []string{"migration"}},
		"error: timestamp directory cannot be a link": {components: []string{"migration", configLinkJournalName}},
		"error: manifest cannot be a link":            {components: []string{"migration", configLinkJournalName, "manifest.json"}},
		"error: events cannot be a link":              {components: []string{"migration", configLinkJournalName, "events.jsonl"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for topologyName, topology := range configLinkTopologies(false, false) {
				t.Run(topologyName, func(t *testing.T) {
					linked := topology.linked
					f := newConfigLinkHome(t, linked)
					j := f.seedJournal(t, true, false)
					code, out, stderr := f.runHistoricalMigration(t.Context(), "--keep-stopped")
					configLinkSuccess(t, code, out, stderr)
					if out != "migration committed: keep-stopped\n" {
						t.Fatalf("ordinary history control stdout=%q", out)
					}
					leaf := filepath.Join(append([]string{f.gateway}, tt.components...)...)
					moved := filepath.Join(f.base, "preserved")
					configLinkMove(t, leaf, moved)
					configLinkSymlink(t, moved, leaf)
					before := configLinkSnapshot(t, f.base)
					code, out, stderr = f.runHistoricalMigration(t.Context(), "--keep-stopped")
					configLinkUnchanged(t, f.base, before)
					if code != 1 || out != "" || stderr != "model-gateway: migration refused: journal is inconsistent.\n" {
						t.Errorf("migration exit=%d stdout=%q stderr=%q; want journal inconsistency refusal", code, out, stderr)
					}
					for path, want := range map[string]string{filepath.Join(j.dir, "manifest.json"): j.manifest, filepath.Join(j.dir, "events.jsonl"): j.events} {
						if path == leaf {
							path = moved
						} else if rel, err := filepath.Rel(leaf, path); err == nil && filepath.IsLocal(rel) {
							path = filepath.Join(moved, rel)
						}
						configLinkBytes(t, path, want, 0o600)
					}
				})
			}
		})
	}
}

func TestConfigLinkSetupDescendants(t *testing.T) {
	tests := map[string]struct{ leaf, diagnostic string }{
		"error: gateway state cannot be a link":                       {leaf: "claude-model-gateway", diagnostic: "cannot verify model-gateway installation"},
		"error: stable install lock cannot be a link":                 {leaf: "claude-model-gateway/bin/.model-gateway-install.lock", diagnostic: ".model-gateway-install.lock"},
		"success: direct layout permits a preexisting owned bin link": {leaf: "claude-model-gateway/bin"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for topologyName, topology := range configLinkTopologies(tt.leaf == "claude-model-gateway/bin", false) {
				t.Run(topologyName, func(t *testing.T) {
					linked := topology.linked
					f := newConfigLinkHome(t, linked)
					var started bool
					code, out, stderr := configLinkSetup(t, f, false, nil, &started)
					configLinkSuccess(t, code, out, stderr)
					if !started {
						t.Fatal("same-layout setup control did not reach start")
					}
					destination := filepath.Join(f.base, "destination")
					leaf := filepath.Join(f.physical, tt.leaf)
					configLinkMove(t, leaf, destination)
					configLinkSymlink(t, destination, leaf)
					switch tt.leaf {
					case "claude-model-gateway/bin":
						configLinkWrite(t, filepath.Join(destination, "model-gateway"), configLinkPriorStable, 0o755)
					case "claude-model-gateway/bin/.model-gateway-install.lock":
						configLinkWrite(t, destination, "nonempty permanent lock sentinel\n", 0o600)
					}
					before := configLinkSnapshot(t, destination)
					var staged bool
					started = false
					code, out, stderr = configLinkSetup(t, f, false, func(string) { staged = true }, &started)
					if tt.leaf == "claude-model-gateway/bin" && !linked {
						configLinkSuccess(t, code, out, stderr)
						if !started || !staged {
							t.Errorf("setup did not pass through an owned direct bin: stage=%v start=%v", staged, started)
						}
						configLinkBytes(t, filepath.Join(destination, "model-gateway"), configLinkFile(t, f.source, 0o700), 0o755)
						return
					}
					logicalLeaf := filepath.Join(f.config, tt.leaf)
					want := logicalLeaf + ":"
					if tt.leaf == "claude-model-gateway" {
						want = "cannot verify model-gateway installation at " + logicalLeaf + ":"
					}
					if code != 1 || started || staged || !strings.Contains(stderr, want) {
						t.Errorf("setup exit=%d stage=%v start=%v stdout=%q stderr=%q; want a refusal naming %q before staging", code, staged, started, out, stderr, want)
					}
					if target, err := os.Readlink(leaf); err != nil || target != destination {
						t.Errorf("refused link changed: %q %v", target, err)
					}
					configLinkUnchanged(t, destination, before)
					configLinkAbsent(t, filepath.Join(f.physicalGoGateway(), "lifecycle.lock"))
					if candidates, err := filepath.Glob(filepath.Join(f.physicalGoGateway(), "lifecycle.lock.candidate-*")); err != nil || len(candidates) != 0 {
						t.Errorf("setup left lifecycle candidates %v (%v)", candidates, err)
					}
				})
			}
		})
	}
}

func TestConfigLinkRegistryDescendants(t *testing.T) {
	tests := map[string]struct{ leaf string }{
		"error: registry link is rejected before writing a breadcrumb": {leaf: "toolshed/registry"},
		"error: toolshed link is rejected before writing a breadcrumb": {leaf: "toolshed"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			for topologyName, topology := range configLinkTopologies(false, false) {
				t.Run(topologyName, func(t *testing.T) {
					linked := topology.linked
					f := newConfigLinkHome(t, linked)
					plugin := f.installManifest(t)
					code, out, stderr := f.run(t.Context(), "hook", "session-start")
					configLinkSuccess(t, code, out, stderr)
					breadcrumb := filepath.Join(f.physical, "toolshed", "registry", "model-gateway.json")
					if err := os.Remove(breadcrumb); err != nil {
						t.Fatal(err)
					}
					leaf := filepath.Join(f.physical, tt.leaf)
					destination := filepath.Join(f.base, "registry-destination")
					configLinkMove(t, leaf, destination)
					configLinkSymlink(t, destination, leaf)
					before := configLinkSnapshot(t, destination)
					logicalLeaf := filepath.Join(f.config, tt.leaf)
					code, out, stderr = f.run(t.Context(), "hook", "session-start")
					if code != 1 || out != "" || stderr != "model-gateway: cannot publish "+logicalLeaf+".\n" {
						t.Errorf("hook exit=%d stdout=%q stderr=%q; want publication refusal", code, out, stderr)
					}
					p := f.process()
					resolver := paths.New(p.Lookup, p.Home, p.Cwd)
					manifest := configLinkFile(t, filepath.Join(plugin, ".claude-plugin", "plugin.json"), 0o600)
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					defer cancel()
					err := selfinstall.WithEligibleHome(ctx, resolver, func(ctx context.Context) error {
						_, err := selfinstall.PublishSessionStart(ctx, resolver, selfinstall.Publication{Home: f.home, Version: version.String(), PluginRoot: plugin, Manifest: []byte(manifest), CatalogPath: filepath.Join(f.logicalGoGateway(), "catalog.json")})
						return err
					})
					if pe, ok := errors.AsType[*fs.PathError](err); !ok || pe.Path != logicalLeaf {
						t.Errorf("publication error=%v; want exact refused PathError component %s", err, logicalLeaf)
					}
					configLinkUnchanged(t, destination, before)
					rel, err := filepath.Rel(leaf, breadcrumb)
					if err != nil || !filepath.IsLocal(rel) {
						t.Fatalf("fixture breadcrumb does not lie under link: %v", err)
					}
					configLinkAbsent(t, filepath.Join(destination, rel))
				})
			}
		})
	}
}

func TestConfigLinkUntrustedHome(t *testing.T) {
	tests := map[string]struct{ ancestor bool }{
		"error: writable home ancestor is refused before setup stages":     {ancestor: true},
		"error: group-writable home itself is refused before setup stages": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			untrusted := f.home
			if tt.ancestor {
				parent := filepath.Join(f.base, "home-route")
				configLinkMkdir(t, parent)
				configLinkMove(t, f.home, filepath.Join(parent, "home"))
				f.home = filepath.Join(parent, "home")
				f.config = filepath.Join(f.home, ".claude")
				f.env["HOME"], f.env["USERPROFILE"], f.env["CLAUDE_CONFIG_DIR"] = f.home, f.home, f.config
				configLinkReplace(t, f, f.physical)
				untrusted = parent
			}
			configLinkChmod(t, untrusted, 0o770)
			before := configLinkSnapshot(t, f.base)
			var started, staged bool
			code, out, stderr := configLinkSetup(t, f, false, func(string) { staged = true }, &started)
			if code != 1 || started || staged || !strings.Contains(stderr, "configuration path is not trusted") {
				t.Errorf("setup exit=%d stage=%v start=%v stdout=%q stderr=%q; want trust refusal on the home route", code, staged, started, out, stderr)
			}
			configLinkUnchanged(t, f.base, before)
		})
	}
}

func TestConfigLinkPublicMigrationLeavesFilesUnchanged(t *testing.T) {
	tests := map[string]struct {
		args     []string
		populate bool
		mutate   bool
	}{
		"error: start with neither gateway directory":                         {args: []string{"--start"}},
		"error: keep-stopped with unreadable settings":                        {args: []string{"--sessions-closed", "--keep-stopped"}, populate: true},
		"error: rollback with an existing journal":                            {args: []string{"--rollback", "--sessions-closed"}, populate: true},
		"success: snapshot detects ambient writes despite a matching refusal": {args: []string{"--rollback", "--sessions-closed"}, populate: true, mutate: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, true)
			var j configLinkJournal
			if tt.populate {
				j = f.seedJournal(t, true, true)
				configLinkWrite(t, filepath.Join(f.physical, "claude-model-gateway", "canary"), "Go state unchanged", 0o600)
				configLinkWrite(t, f.localSettings(), "{}\n", 0o600)
			}
			f.env["MODEL_GATEWAY_SHADOW"] = ""
			f.env["MODEL_GATEWAY_STATE_DIR"] = f.logicalGateway()
			for key, val := range f.env {
				t.Setenv(key, val)
			}
			t.Chdir(f.project)

			// The snapshot detects persistent fixture mutations, not filesystem reads or transient locks.
			before := configLinkSnapshot(t, f.base)
			if tt.populate {
				configLinkChmod(t, j.physicalSettings, 0o200)
			}
			got := observeMigrateDispatch(f.process(), false, func(stdin io.Reader, stdout, stderr io.Writer, p cli.Process) int {
				if tt.mutate {
					p.Lookup("MODEL_GATEWAY_SHADOW")
					home, err := os.UserHomeDir()
					if err != nil || home != f.home {
						t.Fatalf("ambient home = %q, %v; want fixture home %q", home, err, f.home)
					}
					configLinkWrite(t, filepath.Join(home, "home-mutation"), "absolute", 0o600)
					configLinkWrite(t, "cwd-mutation", "relative", 0o600)
					_, _ = io.WriteString(stderr, migrateRefusal)
					return 1
				}
				argv := append([]string{"model-gateway", "migrate"}, tt.args...)
				return cli.RunProcessContext(t.Context(), argv, stdin, stdout, stderr, p)
			})
			want := migrateDispatchResult{Code: 1, Stderr: migrateRefusal, Calls: []string{"Lookup(MODEL_GATEWAY_SHADOW)"}}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("public migration mismatch (-want +got):\n%s", diff)
			}
			if tt.populate {
				info, err := os.Lstat(j.physicalSettings)
				if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o200 {
					t.Fatalf("settings target not preserved as unreadable: info=%v err=%v", info, err)
				}
				configLinkChmod(t, j.physicalSettings, before[j.physicalSettings].mode.Perm())
			}
			if tt.mutate {
				after := configLinkSnapshot(t, f.base)
				for path, want := range map[string]string{
					filepath.Join(f.home, "home-mutation"):   "absolute",
					filepath.Join(f.project, "cwd-mutation"): "relative",
				} {
					if _, existed := before[path]; existed || after[path].data != want {
						t.Errorf("snapshot did not detect mutation of %s: existed before=%t, after=%q", path, existed, after[path].data)
					}
				}
				return
			}
			configLinkUnchanged(t, f.base, before)
		})
	}
}

func TestConfigLinkMigrationPreflight(t *testing.T) {
	for name, topology := range configLinkTopologies(false, false) {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, topology.linked)
			f.legacyInstall(t, false)
			before := configLinkSnapshot(t, f.base)
			code, out, stderr := f.runHistoricalMigration(t.Context(), "--keep-stopped")
			want := "model-gateway: migration refused: legacy plugin is not explicitly disabled in " + filepath.Join(f.config, "settings.json") + ".\n"
			if code != 1 || out != "" || stderr != want {
				t.Errorf("migration exit=%d stdout=%q stderr=%q; want refusal at legacy disablement preflight", code, out, stderr)
			}
			configLinkUnchanged(t, f.base, before)
		})
	}
}

func TestConfigLinkMigrationRootGuard(t *testing.T) {
	tests := map[string]struct{ override bool }{
		"error: real home anchor cannot be a link":                                  {},
		"error: an override naming the physical state inode is not the normal path": {override: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, tt.override)
			f.legacyInstall(t, true)
			want := "cannot lock migration root"
			if tt.override {
				configLinkMkdir(t, f.gateway)
				f.env["MODEL_GATEWAY_STATE_DIR"] = f.gateway
				want = "migration requires the normal state directory"
				fd, err := syscall.Open(f.home, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := syscall.Close(fd); err != nil {
						t.Error(err)
					}
				}()
				if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
					t.Fatalf("hold H before invalid override: %v", err)
				}
			} else {
				physicalHome := filepath.Join(f.base, "physical-home")
				configLinkMove(t, f.home, physicalHome)
				configLinkSymlink(t, physicalHome, f.home)
				f.gateway = filepath.Join(physicalHome, ".claude", "model-gateway")
			}
			before := configLinkSnapshot(t, f.base)
			code, out, stderr := f.runHistoricalMigration(t.Context(), "--keep-stopped")
			if code != 1 || out != "" || stderr != "model-gateway: migration refused: "+want+".\n" {
				t.Errorf("migration exit=%d stdout=%q stderr=%q; want %q", code, out, stderr, want)
			}
			configLinkUnchanged(t, f.base, before)
		})
	}
}

func TestConfigLinkKeepStopped(t *testing.T) {
	tests := map[string]struct{ linked, groupWritableHome bool }{
		"success: ordinary layout commits and replays keep-stopped":   {},
		"success: linked layout commits and replays keep-stopped":     {linked: true},
		"success: direct layout still supports a group-writable home": {groupWritableHome: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, tt.linked)
			f.legacyInstall(t, true)
			if tt.groupWritableHome {
				configLinkChmod(t, f.home, 0o770)
			}
			code, out, stderr := f.runHistoricalMigration(t.Context(), "--keep-stopped", "--sessions-closed")
			configLinkSuccess(t, code, out, stderr)
			configLinkNoServeInvocations(t, f, "commit")
			if out != "migration committed: keep-stopped\n" {
				t.Errorf("keep-stopped stdout=%q", out)
			}
			marker := filepath.Join(f.gateway, "intentionally-stopped.json")
			markerBefore := configLinkFile(t, marker, 0o600)
			var markerBody struct {
				StoppedAt string `json:"stoppedAt"`
			}
			if err := json.Unmarshal([]byte(markerBefore), &markerBody); err != nil {
				t.Errorf("stop marker is not a JSON object: %q (%v)", markerBefore, err)
			}
			if _, err := time.Parse("2006-01-02T15:04:05.000Z", markerBody.StoppedAt); err != nil {
				t.Errorf("stop marker must contain a UTC stoppedAt, got %q: %v", markerBody.StoppedAt, err)
			}
			configLinkAssertDown(t, f)
			journalDir, manifest, events := configLinkPublishedJournal(t, f)
			configLinkCheckMarkerAfterImage(t, manifest, markerBefore)
			beforeReplay := configLinkSnapshot(t, f.gateway)
			if state, err := migrate.InspectJournal([]byte(manifest), []byte(events)); err != nil || state.Phase != "committed" || state.EndState != "keep-stopped" || state.Torn {
				t.Errorf("keep-stopped journal state=%+v err=%v", state, err)
			}
			code, out, stderr = f.runHistoricalMigration(t.Context(), "--keep-stopped", "--sessions-closed")
			configLinkSuccess(t, code, out, stderr)
			configLinkNoServeInvocations(t, f, "replay")
			if out != "migration committed: keep-stopped\n" {
				t.Errorf("keep-stopped replay stdout=%q", out)
			}
			configLinkBytes(t, marker, markerBefore, 0o600)
			configLinkBytes(t, filepath.Join(journalDir, "manifest.json"), manifest, 0o600)
			configLinkBytes(t, filepath.Join(journalDir, "events.jsonl"), events, 0o600)
			configLinkUnchanged(t, f.gateway, beforeReplay)
			configLinkAssertDown(t, f)
		})
	}
}

func configLinkNoServeInvocations(t *testing.T, f configLinkHome, operation string) {
	t.Helper()
	body, err := os.ReadFile(f.serveInvocations())
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatalf("keep-stopped %s: read serving invocations: %v", operation, err)
	}
	if len(body) != 0 {
		t.Fatalf("keep-stopped %s: unexpected serving invocations: %q", operation, body)
	}
}

func configLinkCheckMarkerAfterImage(t *testing.T, manifest, body string) {
	t.Helper()
	var doc struct {
		Items []struct {
			Role  string `json:"role"`
			After struct {
				Kind   string `json:"kind"`
				Mode   int    `json:"mode"`
				SHA256 string `json:"sha256"`
			} `json:"after"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(manifest), &doc); err != nil {
		t.Fatal(err)
	}
	for _, entry := range doc.Items {
		if entry.Role == "marker" {
			if entry.After.Kind != "regular" || entry.After.Mode != 0o600 || entry.After.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(body))) {
				t.Errorf("marker after-image does not match physical bytes and mode: %+v", entry.After)
			}
			return
		}
	}
	t.Error("manifest has no marker after-image")
}

func configLinkPublishedJournal(t *testing.T, f configLinkHome) (dir, manifest, events string) {
	t.Helper()
	root := filepath.Join(f.gateway, "migration")
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 || !entries[0].IsDir() {
		t.Fatalf("migration root %s entries=%v err=%v; want one published journal", root, entries, err)
	}
	dir = filepath.Join(root, entries[0].Name())
	return dir, configLinkFile(t, filepath.Join(dir, "manifest.json"), 0o600), configLinkFile(t, filepath.Join(dir, "events.jsonl"), 0o600)
}

func configLinkAssertDown(t *testing.T, f configLinkHome) {
	t.Helper()
	for _, key := range []string{"CODEX_GATEWAY_PORT", "CODEX_GATEWAY_WORKER_PORT", "CODEX_GATEWAY_PROXY_PORT"} {
		configLinkAssertPortDown(t, f, key)
	}
}

func configLinkAssertPortDown(t *testing.T, f configLinkHome, key string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", "127.0.0.1:"+f.env[key])
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Errorf("reserved fixture port %s=%s is not confirmed closed: %v", key, f.env[key], err)
	}
}

func TestConfigLinkRollback(t *testing.T) {
	for name, topology := range configLinkTopologies(true, true) {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, topology.linked)
			quotedProject := filepath.Join(f.base, "project's checkout")
			configLinkMove(t, f.project, quotedProject)
			f.project = quotedProject
			j := f.seedJournal(t, true, true)
			for _, name := range []string{"node", "claude"} {
				receipt := filepath.Join(f.base, name+"-executed")
				configLinkWrite(t, filepath.Join(f.env["PATH"], name), "#!/bin/sh\nprintf 'ran\\n' > "+configLinkQuote(receipt)+"\nexit 19\n", 0o700)
				defer configLinkAbsent(t, receipt)
			}
			code, out, stderr := f.runHistoricalMigration(t.Context(), "--rollback", "--sessions-closed")
			wantNotice := "migration preserved edits: " + filepath.Join(f.config, "settings.json") + "\n"
			if code != 0 || stderr != wantNotice {
				t.Fatalf("rollback exit=%d stdout=%q stderr=%q; want exit 0, stderr=%q", code, out, stderr, wantNotice)
			}
			wantOutput := "migration rolled back; no gateway was started.\n" +
				"claude plugin enable model-gateway@eigenwise-toolshed --scope user\n" +
				"cd -- " + configLinkQuote(f.project) + " && claude plugin enable model-gateway@eigenwise-toolshed --scope project\n" +
				"cd -- " + configLinkQuote(f.project) + " && claude plugin enable model-gateway@eigenwise-toolshed --scope local\n" +
				"# If the Node gateway should serve:\n" +
				"node " + configLinkQuote(filepath.Join(f.base, "old-plugin", "bin", "model-gateway.js")) + " start\n"
			if diff := gocmp.Diff(wantOutput, out); diff != "" {
				t.Errorf("rollback guidance (-want +got):\n%s", diff)
			}
			configLinkBytes(t, filepath.Join(f.gateway, "bin", "model-gateway"), "old stable\n", 0o711)
			configLinkBytes(t, filepath.Join(f.gateway, "model-gateway.js"), "old launcher\n", 0o640)
			configLinkAbsent(t, filepath.Join(f.gateway, "update.js"))
			configLinkAbsent(t, filepath.Join(f.gateway, "intentionally-stopped.json"))
			if link, err := os.Readlink(f.userSettings()); err != nil || link != "real-settings.json" {
				t.Errorf("retained final settings link=%q err=%v", link, err)
			}
			var got, want map[string]any
			if err := errors.Join(json.Unmarshal([]byte(configLinkFile(t, j.physicalSettings, 0o640)), &got), json.Unmarshal([]byte(j.restoredSettings), &want)); err != nil {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("restored owned hook, preserving foreign edits (-want +got):\n%s", diff)
			}
			events := configLinkFile(t, filepath.Join(j.dir, "events.jsonl"), 0o600)
			if !strings.HasPrefix(events, j.events) || !strings.Contains(events, `"action":"done","op":"preserved","item":4,`) {
				t.Errorf("physical rollback history did not preserve original frames and record preserved settings:\n%s", events)
			}
			if state, err := migrate.InspectJournal([]byte(j.manifest), []byte(events)); err != nil || state.Phase != "rolled-back" || state.Torn {
				t.Errorf("rollback journal state=%+v err=%v", state, err)
			}
			configLinkAssertDown(t, f)
		})
	}
}

func TestConfigLinkForwardBoundary(t *testing.T) {
	f := newConfigLinkHome(t, true)
	oldCLI := f.legacyInstall(t, true)
	other := filepath.Join(f.base, "other")
	configLinkMkdir(t, other)
	var out, stderr bytes.Buffer
	var reached, effect bool
	var boundary map[string]configLinkTreeEntry
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	code := migrate.Forward(ctx, migrate.Options{
		Home: f.home, ProjectDir: f.project, StateDir: f.logicalGateway(),
		StableBinary: filepath.Join(f.logicalGateway(), "bin", "model-gateway"), SourceBinary: f.source,
		Version: "1.2.3", EndState: "keep-stopped", SessionsClosed: true,
	}, migrate.Effects{
		Check: func(context.Context, migrate.Options, string) (migrate.Snapshot, error) {
			reached = true
			configLinkReplace(t, f, "../other")
			boundary = configLinkSnapshot(t, f.base)
			return migrate.Snapshot{NodeCLI: oldCLI}, nil
		},
		HookImage:    func(_ string, data []byte) ([]byte, error) { return data, nil },
		RestoreHooks: func(_ string, data, _, _ []byte) ([]byte, bool, error) { return data, false, nil },
		Install: func(context.Context, string, string, string) error {
			effect = true
			return errors.New("unexpected install")
		},
		Start: func(context.Context, string, string) error { effect = true; return errors.New("unexpected start") },
		Observe: func(context.Context, string, string) (string, procinfo.Record, error) {
			effect = true
			return "", procinfo.Record{}, errors.New("unexpected process observation")
		},
		Stop: func(context.Context, procinfo.Record) error { effect = true; return errors.New("unexpected stop") },
	}, &out, &stderr)
	if !reached || effect || code != 1 || out.Len() != 0 || !strings.Contains(stderr.String(), "configuration anchor changed") {
		t.Errorf("forward check=%v next effect=%v exit=%d stdout=%q stderr=%q; want anchor-change refusal after Check", reached, effect, code, &out, &stderr)
	}
	if reached {
		configLinkUnchanged(t, f.base, boundary)
	}
	configLinkAbsent(t, filepath.Join(other, "model-gateway"))
	configLinkAbsent(t, filepath.Join(f.gateway, "migration"))
}

func TestConfigLinkReverseBoundary(t *testing.T) {
	f := newConfigLinkHome(t, true)
	j := f.seedJournal(t, true, true)
	other := filepath.Join(f.base, "other")
	otherDir := filepath.Join(other, "model-gateway", "migration", configLinkJournalName)
	otherEvents := filepath.Join(otherDir, "events.jsonl")
	otherSettings := filepath.Join(other, "settings.json")
	const sentinel = "{\"theme\":\"untouched\"}\n"
	configLinkWrite(t, otherEvents, j.events, 0o600)
	configLinkWrite(t, filepath.Join(otherDir, "manifest.json"), j.manifest, 0o600)
	configLinkWrite(t, otherSettings, sentinel, 0o600)
	p := f.process()
	reached := false
	var boundary map[string]configLinkTreeEntry
	p.ObserveMigration = func(frame migrate.EffectFrame) {
		if frame.Phase == migrate.PhasePrepared && frame.Op == "reverse" && !reached {
			reached = true
			configLinkBytes(t, filepath.Join(j.dir, "events.jsonl"), j.events, 0o600)
			configLinkBytes(t, otherEvents, j.events, 0o600)
			configLinkReplace(t, f, "../other")
			boundary = configLinkSnapshot(t, f.base)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	var out, stderr bytes.Buffer
	code := cli.RunHistoricalMigrationForTest(ctx, []string{"--rollback"}, &out, &stderr, p)
	if reached {
		configLinkUnchanged(t, f.base, boundary)
	}
	if !reached || code != 1 || out.Len() != 0 || !strings.Contains(stderr.String(), "configuration anchor changed") {
		t.Errorf("reverse checkpoint=%v exit=%d stdout=%q stderr=%q; want refusal before reverse intent", reached, code, &out, &stderr)
	}
	configLinkBytes(t, otherEvents, j.events, 0o600)
	configLinkBytes(t, otherSettings, sentinel, 0o600)
	configLinkBytes(t, filepath.Join(j.dir, "events.jsonl"), j.events, 0o600)
}
