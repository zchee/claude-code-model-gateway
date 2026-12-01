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

package migrate_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// Digests of synthetic images that the shared fixtures do not name.
var (
	jdecMarkerWritten    = strings.Repeat("6", 64)
	jdecBreadcrumbBefore = strings.Repeat("7", 64)
	jdecOtherBefore      = strings.Repeat("8", 64)
)

// jdecAbsent is the image of an entry that does not exist.
const jdecAbsent = `{"kind":"absent","mode":0,"sha256":null}`

// jdecRegular is the image of a regular file with the given permission bits
// and digest.
func jdecRegular(mode os.FileMode, digest string) string {
	return fmt.Sprintf(`{"kind":"regular","mode":%d,"sha256":"%s"}`, mode, digest)
}

// jdecDesc is one manifest item without its id. An empty link is null and
// empty aliases are an empty array.
type jdecDesc struct {
	role, path, target, link, aliases string
	group                             int
	before, after                     string
}

func (d jdecDesc) String() string {
	aliases := d.aliases
	if aliases == "" {
		aliases = "[]"
	}
	return fmt.Sprintf(`"role":"%s","path":"%s","target":"%s","link":%s,"aliases":%s,"linkGroup":%d,"before":%s,"after":%s`,
		d.role, d.path, d.target, jrnlTNullable(d.link), aliases, d.group, d.before, d.after)
}

// Paths of the synthetic home that the shared item fixtures use.
const (
	jdecLauncherPath   = "/home/u/.claude/model-gateway/model-gateway.js"
	jdecUpdaterPath    = "/home/u/.claude/model-gateway/update.js"
	jdecBreadcrumbPath = "/home/u/.claude/toolshed/registry/model-gateway.json"
	jdecUserSettings   = "/home/u/.claude/settings.json"
	jdecSharedSettings = "/home/u/work/project/.claude/settings.json"
	jdecLocalSettings  = "/home/u/work/project/.claude/settings.local.json"
	jdecMarkerPath     = "/home/u/.local/state/model-gateway/intentionally-stopped.json"
)

func jdecLauncher(before, after string) string {
	return jdecDesc{role: "launcher", path: jdecLauncherPath, target: jdecLauncherPath, before: before, after: after}.String()
}

func jdecUpdater(before, after string) string {
	return jdecDesc{role: "updater", path: jdecUpdaterPath, target: jdecUpdaterPath, before: before, after: after}.String()
}

func jdecBreadcrumb(before, after string) string {
	return jdecDesc{role: "breadcrumb", path: jdecBreadcrumbPath, target: jdecBreadcrumbPath, before: before, after: after}.String()
}

func jdecMarker(before, after string) string {
	return jdecDesc{role: "marker", path: jdecMarkerPath, target: jdecMarkerPath, before: before, after: after}.String()
}

// jdecSettings is a settings entry rewritten from the shared settings images
// with the given permission bits before and after.
func jdecSettings(path, target, link, aliases string, group int, beforeMode, afterMode os.FileMode) string {
	return jdecDesc{
		role: "settings", path: path, target: target, link: link, aliases: aliases, group: group,
		before: jdecRegular(beforeMode, jrnlTSettingsBefore), after: jdecRegular(afterMode, jrnlTSettingsAfter),
	}.String()
}

// jdecKeep encodes a keep-stopped manifest of the given items.
func jdecKeep(items ...string) string {
	return jrnlTManifestOf("keep-stopped", items...)
}

// jdecMarkerCommit is the complete keep-stopped forward migration with the
// marker's records naming the given images.
func jdecMarkerCommit(pre, post string) string {
	events := slices.Clone(jrnlTKeepForward)
	events[8].pre, events[8].post = pre, post
	events[9].pre, events[9].post = pre, post
	return jrnlTEvents(events...)
}

func TestJdecInspectJournal(t *testing.T) {
	fresh := migrate.JournalState{Phase: "forward", EndState: "keep-stopped", ProjectDir: "/home/u/work/project"}
	committedOf := func(events string) migrate.JournalState {
		return migrate.JournalState{Phase: "committed", EndState: "keep-stopped", ProjectDir: "/home/u/work/project", ValidBytes: len(events)}
	}
	rolledBackOf := func(events string) migrate.JournalState {
		return migrate.JournalState{Phase: "rolled-back", EndState: "keep-stopped", ProjectDir: "/home/u/work/project", ValidBytes: len(events)}
	}

	// A keep-stopped manifest whose marker had no file before and gets one.
	createdMarker := jdecKeep(jrnlTItemStable, jrnlTItemLauncher, jrnlTItemUpdater, jrnlTItemSettings,
		jdecMarker(jdecAbsent, jdecRegular(0o600, jdecMarkerWritten)))
	createdMarkerCommit := jdecMarkerCommit("", jdecMarkerWritten)
	replacedMarkerCommit := jdecMarkerCommit(jrnlTEmptyDigest, jdecMarkerWritten)

	// withLauncher, withUpdater, withSettings and withBreadcrumb replace one
	// item of the shared keep-stopped manifest.
	withLauncher := func(item string) string {
		return jdecKeep(jrnlTItemStable, item, jrnlTItemUpdater, jrnlTItemSettings, jrnlTItemMarker)
	}
	withUpdater := func(item string) string {
		return jdecKeep(jrnlTItemStable, jrnlTItemLauncher, item, jrnlTItemSettings, jrnlTItemMarker)
	}
	withSettings := func(items ...string) string {
		return jdecKeep(slices.Concat([]string{jrnlTItemStable, jrnlTItemLauncher, jrnlTItemUpdater}, items, []string{jrnlTItemMarker})...)
	}
	withBreadcrumb := func(item string) string {
		return jdecKeep(jrnlTItemStable, jrnlTItemLauncher, jrnlTItemUpdater, item, jrnlTItemSettings, jrnlTItemMarker)
	}

	// The user settings file linked to a dotfiles copy whose name is not a
	// settings name.
	userLinked := func(path, aliases string) string {
		return jdecSettings(path, "/home/u/dotfiles/claude-user.json", "../dotfiles/claude-user.json", aliases, 0, 0o644, 0o644)
	}
	localAlias := func(path string) string {
		return `[{"path":"` + path + `","link":"/home/u/dotfiles/claude-user.json"}]`
	}

	// Hard-linked user and local settings entries of one link group; the
	// local entry's images are given.
	grouped := func(localBefore, localAfter string) string {
		return withSettings(
			jdecSettings(jdecUserSettings, jdecUserSettings, "", "", 1, 0o644, 0o644),
			jdecDesc{role: "settings", path: jdecLocalSettings, target: jdecLocalSettings, group: 1, before: localBefore, after: localAfter}.String(),
		)
	}

	// Rollback records up to and including the restore of the updater: the
	// launcher's restore is next.
	beforeLauncherRestore := slices.Concat(jrnlTKeepForward, jrnlTKeepRollback[:8])
	launcherConflict := jrnlTEvents(slices.Concat(beforeLauncherRestore, []jrnlTEvent{
		{21, "intent", "restore", 2, jrnlTObserved, jrnlTObserved, ""},
		{22, "done", "conflict", 2, jrnlTObserved, jrnlTObserved, ""},
	}, jrnlTKeepRollback[10:])...)
	launcherConflictPending := jrnlTEvents(slices.Concat(beforeLauncherRestore, []jrnlTEvent{
		{21, "intent", "restore", 2, jrnlTObserved, jrnlTObserved, ""},
	})...)
	// settingsRetry supersedes a first settings restore plan whose output is
	// firstPost, then completes the rollback with a preserved merge.
	settingsRetry := func(firstPost string) string {
		return jrnlTEvents(slices.Concat(jrnlTKeepForward, jrnlTKeepRollback[:4], []jrnlTEvent{
			{17, "intent", "restore", 4, jrnlTSettingsAfter, firstPost, ""},
			{18, "done", "superseded", 4, jrnlTSettingsAfter, firstPost, ""},
			{19, "intent", "restore", 4, jrnlTPlannedInput, jrnlTPlannedOutput, ""},
			{20, "done", "preserved", 4, jrnlTPlannedInput, jrnlTPlannedOutput, ""},
		}, jrnlTFrom(21, jrnlTKeepRollback[6:]...))...)
	}
	settingsExactRetry := settingsRetry(jrnlTSettingsBefore)

	tests := map[string]struct {
		manifest string
		events   string
		want     migrate.JournalState
		wantErr  bool
	}{
		// Keep-stopped marker.

		// Catches a reader that rejects a marker written where none existed.
		"success: a keep-stopped commit that creates a 0600 marker is committed": {
			manifest: createdMarker,
			events:   createdMarkerCommit,
			want:     committedOf(createdMarkerCommit),
		},
		// Catches a reader that lets a keep-stopped migration overwrite the
		// marker bytes it must preserve; the mode stays 0600, only the bytes
		// differ.
		"error: a keep-stopped commit that replaces the existing marker bytes": {
			manifest: jdecKeep(jrnlTItemStable, jrnlTItemLauncher, jrnlTItemUpdater, jrnlTItemSettings,
				jdecMarker(jdecRegular(0o600, jrnlTEmptyDigest), jdecRegular(0o600, jdecMarkerWritten))),
			events:  replacedMarkerCommit,
			wantErr: true,
		},
		// Catches a reader that does not check the mode of a created marker.
		"error: a keep-stopped commit that creates a 0644 marker": {
			manifest: jdecKeep(jrnlTItemStable, jrnlTItemLauncher, jrnlTItemUpdater, jrnlTItemSettings,
				jdecMarker(jdecAbsent, jdecRegular(0o644, jdecMarkerWritten))),
			events:  createdMarkerCommit,
			wantErr: true,
		},

		// Compatibility launchers.

		// Catches a reader that requires the prior launcher to have been
		// private: a before image records whatever mode was found.
		"success: a 0644 launcher rewritten as 0600": {
			manifest: withLauncher(jdecLauncher(jdecRegular(0o644, jrnlTLauncherBefore), jdecRegular(0o600, jrnlTLauncherAfter))),
			want:     fresh,
		},
		// Catches a reader that does not check a launcher's post mode.
		"error: a 0644 launcher rewritten as 0644": {
			manifest: withLauncher(jdecLauncher(jdecRegular(0o644, jrnlTLauncherBefore), jdecRegular(0o644, jrnlTLauncherAfter))),
			wantErr:  true,
		},
		// Catches a reader that extends the protected breadcrumb's exemption to
		// a launcher: equal bytes with another mode are replaced, so an
		// unchanged 0644 launcher is no publication result.
		"error: a launcher left unchanged at 0644": {
			manifest: withLauncher(jdecLauncher(jdecRegular(0o644, jrnlTLauncherBefore), jdecRegular(0o644, jrnlTLauncherBefore))),
			wantErr:  true,
		},
		// Catches a reader that rejects a created 0600 updater.
		"success: an updater created as 0600": {
			manifest: withUpdater(jdecUpdater(jdecAbsent, jdecRegular(0o600, jrnlTUpdaterAfter))),
			want:     fresh,
		},
		// Catches a reader that does not check an updater's post mode.
		"error: an updater created as 0755": {
			manifest: withUpdater(jdecUpdater(jdecAbsent, jdecRegular(0o755, jrnlTUpdaterAfter))),
			wantErr:  true,
		},

		// Settings modes.

		// Catches a reader that requires settings files to be 0644.
		"success: a 0600 settings file rewritten as 0600": {
			manifest: withSettings(jdecSettings(jdecUserSettings, jdecUserSettings, "", "", 0, 0o600, 0o600)),
			want:     fresh,
		},
		// Catches a reader that does not compare a settings post mode with the
		// prior mode it must keep.
		"error: a 0644 settings file rewritten as 0600": {
			manifest: withSettings(jdecSettings(jdecUserSettings, jdecUserSettings, "", "", 0, 0o644, 0o600)),
			wantErr:  true,
		},

		// Breadcrumb: an unchanged image is a protected future-schema file that
		// keeps its mode; a changed or new one is published 0600.

		// Catches a reader that rejects a protected breadcrumb whose mode is
		// not 0600.
		"success: an unchanged 0644 breadcrumb is a protected image": {
			manifest: withBreadcrumb(jdecBreadcrumb(jdecRegular(0o644, jdecBreadcrumbBefore), jdecRegular(0o644, jdecBreadcrumbBefore))),
			want:     fresh,
		},
		// Catches a reader that rejects a republished breadcrumb whose prior
		// file was 0644.
		"success: a 0644 breadcrumb republished as 0600": {
			manifest: withBreadcrumb(jdecBreadcrumb(jdecRegular(0o644, jdecBreadcrumbBefore), jdecRegular(0o600, jrnlTBreadcrumbAfter))),
			want:     fresh,
		},
		// Catches a reader that exempts every breadcrumb from the 0600 rule
		// instead of only the unchanged one.
		"error: a changed breadcrumb left at 0644": {
			manifest: withBreadcrumb(jdecBreadcrumb(jdecRegular(0o644, jdecBreadcrumbBefore), jdecRegular(0o644, jrnlTBreadcrumbAfter))),
			wantErr:  true,
		},
		// Catches a reader that repairs a breadcrumb's mode only by rewriting
		// its bytes: equal bytes with a wrong mode are replaced as 0600.
		"success: a 0644 breadcrumb with unchanged bytes repaired as 0600": {
			manifest: withBreadcrumb(jdecBreadcrumb(jdecRegular(0o644, jdecBreadcrumbBefore), jdecRegular(0o600, jdecBreadcrumbBefore))),
			want:     fresh,
		},
		// Catches a reader that tells a protected breadcrumb by its digest
		// alone: a protected image keeps its mode as well as its bytes.
		"error: a breadcrumb with unchanged bytes whose mode changes from 0644 to 0640": {
			manifest: withBreadcrumb(jdecBreadcrumb(jdecRegular(0o644, jdecBreadcrumbBefore), jdecRegular(0o640, jdecBreadcrumbBefore))),
			wantErr:  true,
		},
		// Catches a reader that does not check a new breadcrumb's mode.
		"error: a new breadcrumb published as 0644": {
			manifest: withBreadcrumb(jdecBreadcrumb(jdecAbsent, jdecRegular(0o644, jrnlTBreadcrumbAfter))),
			wantErr:  true,
		},

		// Settings link groups: the members of one group are directory entries
		// of one prior inode, so their prior bytes and mode agree.

		// Catches a reader that rejects a group whose members agree.
		"success: grouped settings entries with one prior image": {
			manifest: grouped(jdecRegular(0o644, jrnlTSettingsBefore), jdecRegular(0o644, jrnlTSettingsAfter)),
			want:     fresh,
		},
		// Catches a reader that does not compare the prior digests of a group.
		"error: grouped settings entries with different prior digests": {
			manifest: grouped(jdecRegular(0o644, jdecOtherBefore), jdecRegular(0o644, jrnlTSettingsAfter)),
			wantErr:  true,
		},
		// Catches a reader that does not compare the prior modes of a group;
		// the second member keeps its own mode, so only the group disagrees.
		"error: grouped settings entries with different prior modes": {
			manifest: grouped(jdecRegular(0o600, jrnlTSettingsBefore), jdecRegular(0o600, jrnlTSettingsAfter)),
			wantErr:  true,
		},

		// Settings entry paths.

		// Catches a reader that requires a resolved target to carry a
		// settings name, or rejects a settings alias.
		"success: a settings target and its alias need no settings name": {
			manifest: withSettings(userLinked(jdecUserSettings, localAlias(jdecLocalSettings))),
			want:     fresh,
		},
		// Catches a reader that accepts a settings entry at a path settings
		// enumeration never returns.
		"error: a settings entry whose name is not a settings name": {
			manifest: withSettings(userLinked(jdecUserSettings+".orig", localAlias(jdecLocalSettings))),
			wantErr:  true,
		},
		// Catches a reader that accepts an alias at a path settings enumeration
		// never returns.
		"error: a settings alias whose name is not a settings name": {
			manifest: withSettings(userLinked(jdecUserSettings, localAlias(jdecLocalSettings+".orig"))),
			wantErr:  true,
		},
		// Catches a reader that checks only the base name of a settings entry:
		// enumeration returns settings files inside a .claude directory.
		"error: a settings entry outside a .claude directory": {
			manifest: withSettings(userLinked("/home/u/other/settings.json", localAlias(jdecLocalSettings))),
			wantErr:  true,
		},
		// Catches a reader that checks only the base name of an alias.
		"error: a settings alias outside a .claude directory": {
			manifest: withSettings(userLinked(jdecUserSettings, localAlias("/home/u/work/project/other/settings.local.json"))),
			wantErr:  true,
		},
		// Catches a reader that requires every entry path to be clean: an
		// entry path is the absolute spelling found, and its link and target
		// are clean.
		"success: a linked settings entry whose absolute path is not clean": {
			manifest: withSettings(jdecSettings("/home/./u/.claude/settings.json", "/home/u/dotfiles/claude-user.json", "/home/u/dotfiles/claude-user.json", "", 0, 0o644, 0o644)),
			want:     fresh,
		},
		// Catches a reader that rejects two linked settings entries with
		// distinct targets.
		"success: two linked settings entries with distinct targets": {
			manifest: withSettings(
				jdecSettings(jdecUserSettings, "/home/u/dotfiles/a.json", "/home/u/dotfiles/a.json", "", 0, 0o644, 0o644),
				jdecSettings(jdecSharedSettings, "/home/u/dotfiles/b.json", "/home/u/dotfiles/b.json", "", 0, 0o644, 0o644),
			),
			want: fresh,
		},
		// Catches a reader that checks only for repeated targets: the user
		// entry's recorded target is the shared entry, which is itself a link,
		// so that target is not resolved. The two targets differ.
		"error: a settings entry path equal to another item's target": {
			manifest: withSettings(
				jdecSettings(jdecUserSettings, jdecSharedSettings, jdecSharedSettings, "", 0, 0o644, 0o644),
				jdecSettings(jdecSharedSettings, "/home/u/dotfiles/b.json", "/home/u/dotfiles/b.json", "", 0, 0o644, 0o644),
			),
			wantErr: true,
		},

		// Catches a reader that compares targets only with later entries: the
		// shared entry's recorded target is the user entry, which is itself a
		// link. The entries stay sorted and the two targets differ.
		"error: a settings entry path equal to a later item's target": {
			manifest: withSettings(
				jdecSettings(jdecUserSettings, "/home/u/dotfiles/a.json", "/home/u/dotfiles/a.json", "", 0, 0o644, 0o644),
				jdecSettings(jdecSharedSettings, jdecUserSettings, jdecUserSettings, "", 0, 0o644, 0o644),
			),
			wantErr: true,
		},

		// Restore plans.

		// Catches a reader that rejects a launcher conflict plan.
		"success: a launcher conflict plan with equal halves completes the rollback": {
			manifest: jrnlTKeepManifest,
			events:   launcherConflict,
			want:     rolledBackOf(launcherConflict),
		},
		// Catches a reader that rejects every restore still outstanding at the
		// end of the events: a valid plan stays pending until its done.
		"success: a valid launcher restore intent without its done is pending": {
			manifest: jrnlTKeepManifest,
			events:   launcherConflictPending,
			want: migrate.JournalState{
				Phase: "rollback", EndState: "keep-stopped", ProjectDir: "/home/u/work/project",
				PendingOp: "restore", PendingItem: 2, ValidBytes: len(launcherConflictPending),
			},
		},
		// Catches a reader that checks a plan only at its done: a launcher can
		// be restored exactly, already restored or left in conflict, and this
		// plan writes the prior image over a third one.
		"error: a launcher restore intent that matches no plan": {
			manifest: jrnlTKeepManifest,
			events: jrnlTEvents(slices.Concat(beforeLauncherRestore, []jrnlTEvent{
				{21, "intent", "restore", 2, jrnlTObserved, jrnlTLauncherBefore, ""},
			})...),
			wantErr: true,
		},
		// Catches a reader that rejects a superseded plan and its retry.
		"success: a superseded settings restore and its retry complete the rollback": {
			manifest: jrnlTKeepManifest,
			events:   settingsExactRetry,
			want:     rolledBackOf(settingsExactRetry),
		},
		// Catches a reader that checks a plan only at its done: a settings file
		// that existed before the migration is never planned absent.
		"error: a settings restore intent planning an absent file": {
			manifest: jrnlTKeepManifest,
			events: jrnlTEvents(slices.Concat(jrnlTKeepForward, jrnlTKeepRollback[:4], []jrnlTEvent{
				{17, "intent", "restore", 4, jrnlTSettingsAfter, "", ""},
			})...),
			wantErr: true,
		},
		// Catches a reader that lets a superseded done erase a plan that
		// matched nothing.
		"error: a settings restore planning an absent file, superseded and retried": {
			manifest: jrnlTKeepManifest,
			events:   settingsRetry(""),
			wantErr:  true,
		},

		// Path spellings.

		// Catches a reader that requires the legacy CLI path to be clean: it is
		// the exact path found, only absolute.
		"success: a legacy CLI path with a dot component": {
			manifest: jrnlTEdit(t, jrnlTKeepManifest, `"oldCLI":"/home/u/.npm-global/lib/node_modules/model-gateway/cli.js"`, `"oldCLI":"/home/u/.npm-global/lib/node_modules/./model-gateway/cli.js"`),
			want:     fresh,
		},
		// Catches a reader that cleans the project directory instead of
		// requiring it clean.
		"error: a project directory with a dot component": {
			manifest: jrnlTEdit(t, jrnlTKeepManifest, `"projectDir":"/home/u/work/project"`, `"projectDir":"/home/u/work/./project"`),
			wantErr:  true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			manifest, events := []byte(tc.manifest), []byte(tc.events)
			got, ok, err := jrnlTInspect(t, manifest, events)
			if !ok {
				return
			}
			if tc.wantErr {
				if err == nil {
					t.Errorf("InspectJournal() error = nil, want an error; state = %+v", got)
				}
				if diff := gocmp.Diff(migrate.JournalState{}, got); diff != "" {
					t.Errorf("InspectJournal() state with an error is not the zero value (-want +got):\n%s", diff)
				}
			} else {
				if err != nil {
					t.Errorf("InspectJournal() error = %v, want nil", err)
				}
				if diff := gocmp.Diff(tc.want, got); diff != "" {
					t.Errorf("InspectJournal() state mismatch (-want +got):\n%s", diff)
				}
			}
			if diff := gocmp.Diff(tc.manifest, string(manifest)); diff != "" {
				t.Errorf("InspectJournal() edited the manifest bytes (-before +after):\n%s", diff)
			}
			if diff := gocmp.Diff(tc.events, string(events)); diff != "" {
				t.Errorf("InspectJournal() edited the event bytes (-before +after):\n%s", diff)
			}
		})
	}
}

// jdecExact sets every directory under root, root included, to 0700 and every
// regular file to 0600, so that a fixture's modes do not depend on the umask.
// Symlinks are neither followed nor changed.
func jdecExact(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			return os.Chmod(path, 0o700)
		case d.Type().IsRegular():
			return os.Chmod(path, 0o600)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// jdecSizedManifest encodes a valid keep-stopped manifest of exactly size
// bytes. Its user settings entry links to a dotfiles copy that the settings
// files of many registered projects alias too; the aliases are distinct and
// sorted, and the last one's directory name absorbs the remainder.
func jdecSizedManifest(t *testing.T, size int) string {
	t.Helper()
	const target = "/home/u/dotfiles/claude-user.json"
	alias := func(dir string) string {
		return `{"path":"/home/u/r/` + dir + `/.claude/settings.json","link":"` + target + `"}`
	}
	manifestOf := func(aliases string) string {
		return jdecKeep(jrnlTItemStable, jrnlTItemLauncher, jrnlTItemUpdater,
			jdecSettings(jdecUserSettings, target, "../dotfiles/claude-user.json", aliases, 0, 0o644, 0o644),
			jrnlTItemMarker)
	}
	base := len(manifestOf("[]"))
	entry := len(alias(fmt.Sprintf("%08d", 0)))
	// With n aliases the manifest has base + n*entry + n-1 bytes.
	n := (size - base + 1) / (entry + 1)
	pad := size - base - n*entry - (n - 1)
	var b strings.Builder
	b.Grow(size - base + 2)
	b.WriteString("[")
	for i := range n {
		if i > 0 {
			b.WriteString(",")
		}
		dir := fmt.Sprintf("%08d", i)
		if i == n-1 {
			dir += strings.Repeat("x", pad)
		}
		b.WriteString(alias(dir))
	}
	b.WriteString("]")
	manifest := manifestOf(b.String())
	if len(manifest) != size {
		t.Fatalf("sized manifest has %d bytes, want %d", len(manifest), size)
	}
	return manifest
}

func TestJdecPublisherAllowed(t *testing.T) {
	committed := jrnlTEvents(jrnlTKeepForward...)
	migration := func(stateDir string) string { return filepath.Join(stateDir, "migration") }
	olderCommit := func(t *testing.T, stateDir string) {
		jrnlTJournal(t, migration(stateDir), jrnlTOlder, jrnlTKeepManifest, committed)
	}

	// The journal files at the 16 MiB limit and one byte above it. The
	// events files hold the commit followed by an unterminated suffix.
	const limit = 16 << 20
	start := time.Now()
	manifestAtLimit := jdecSizedManifest(t, limit)
	manifestOverLimit := jdecSizedManifest(t, limit+1)
	eventsAtLimit := committed + strings.Repeat("x", limit-len(committed))
	eventsOverLimit := committed + strings.Repeat("x", limit+1-len(committed))
	// overLimit is one LF-terminated line that alone exceeds 16 MiB.
	overLimit := strings.Repeat("x", limit) + "\n"
	t.Logf("built the 16 MiB fixtures in %v", time.Since(start))

	// latest writes one latest journal with the given files.
	latest := func(manifest, events string) jrnlTHistory {
		return func(t *testing.T, root, stateDir string) {
			jrnlTJournal(t, migration(stateDir), jrnlTLatest, manifest, events)
			jdecExact(t, root)
		}
	}
	// afterOlderCommit writes an older commit and then the given latest
	// journal.
	afterOlderCommit := func(manifest, events string) jrnlTHistory {
		return func(t *testing.T, root, stateDir string) {
			olderCommit(t, stateDir)
			latest(manifest, events)(t, root, stateDir)
		}
	}
	// journalMode writes a committed latest journal and sets its directory's
	// permission bits; cleanup makes the directory removable again.
	journalMode := func(mode os.FileMode) jrnlTHistory {
		return func(t *testing.T, root, stateDir string) {
			dir := filepath.Join(migration(stateDir), jrnlTLatest)
			latest(jrnlTKeepManifest, committed)(t, root, stateDir)
			jrnlTChmod(t, dir, mode)
			t.Cleanup(func() {
				if err := os.Chmod(dir, 0o700); err != nil {
					t.Errorf("restore journal directory mode: %v", err)
				}
			})
		}
	}

	tests := map[string]struct {
		histories map[string]jrnlTHistory
		// want maps the legacy argument to the expected permission.
		want    map[bool]bool
		wantErr bool
	}{
		"error: state path is not a directory that can be opened": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that reads a dangling state link as an
				// absent state directory.
				"state path is a link to a missing entry": func(t *testing.T, root, stateDir string) {
					jdecExact(t, root)
					jrnlTSymlink(t, "missing", stateDir)
				},
				// Catches a predicate that reads an unresolvable state link as
				// an absent state directory.
				"state path is a link to itself": func(t *testing.T, root, stateDir string) {
					jdecExact(t, root)
					jrnlTSymlink(t, "state", stateDir)
				},
				// Catches a predicate that reads a state entry it cannot list
				// as a home without history.
				"state path is a regular file": func(t *testing.T, root, stateDir string) {
					jrnlTWrite(t, stateDir, "not a directory\n")
					jdecExact(t, root)
				},
				// Catches a predicate that rejects only broken links and follows
				// a substituted state directory to a commit.
				"state path is a link to a real directory holding a commit": func(t *testing.T, root, stateDir string) {
					jrnlTJournal(t, migration(filepath.Join(root, "real")), jrnlTLatest, jrnlTKeepManifest, committed)
					jdecExact(t, root)
					jrnlTSymlink(t, "real", stateDir)
				},
			},
			want:    map[bool]bool{true: false, false: false},
			wantErr: true,
		},
		"success: a real empty state directory has no history": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that refuses every state directory.
				"empty private state directory": func(t *testing.T, root, stateDir string) {
					jrnlTMkdir(t, stateDir)
					jdecExact(t, root)
				},
			},
			want: map[bool]bool{true: false, false: true},
		},
		"error: journal directory mode is not 0700": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that checks only that it can read the
				// journal.
				"committed journal in a 0500 directory": journalMode(0o500),
				// Catches a predicate that accepts a journal readable by its
				// group.
				"committed journal in a 0750 directory": journalMode(0o750),
			},
			want:    map[bool]bool{true: false, false: false},
			wantErr: true,
		},
		"success: committed journal permits publication": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that rejects an exact 0700 journal
				// directory.
				"committed journal in a 0700 directory": journalMode(0o700),
				// Catches a predicate whose bound is below 16 MiB, or that
				// rejects a manifest with many aliases.
				"committed manifest of exactly 16 MiB": latest(manifestAtLimit, committed),
			},
			want: map[bool]bool{true: true, false: true},
		},
		"success: an events file of exactly 16 MiB ending in a torn tail refuses": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate whose bound is below 16 MiB for the
				// events file: the commit with its torn tail is an ordinary
				// refusal, not an error.
				"commit and an unterminated suffix in exactly 16 MiB": latest(jrnlTKeepManifest, eventsAtLimit),
			},
			want: map[bool]bool{true: false, false: false},
		},
		"error: a journal file one byte over 16 MiB": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate with no bound on the manifest: the same
				// valid commit, one byte larger.
				"committed manifest of 16 MiB and one byte": latest(manifestOverLimit, committed),
				// Catches a predicate with no bound on the events file, or one
				// that calls the excess a torn tail.
				"commit and an unterminated suffix in 16 MiB and one byte": latest(jrnlTKeepManifest, eventsOverLimit),
			},
			want:    map[bool]bool{true: false, false: false},
			wantErr: true,
		},
		"error: journal file larger than 16 MiB": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that treats an oversized sole journal as
				// no history, or that stops reading at a bound and calls the
				// rest a torn tail: the excess ends in LF.
				"sole commit followed by an oversized complete line": latest(jrnlTKeepManifest, committed+overLimit),
				// Catches a predicate that skips an oversized latest journal and
				// trusts the older commit.
				"latest events over 16 MiB after an older commit": afterOlderCommit(jrnlTKeepManifest, committed+overLimit),
				// Catches a predicate that skips an oversized latest manifest
				// and trusts the older commit.
				"latest manifest over 16 MiB after an older commit": afterOlderCommit(jrnlTKeepManifest+overLimit, committed),
			},
			want:    map[bool]bool{true: false, false: false},
			wantErr: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			for historyName, history := range tc.histories {
				t.Run(historyName, func(t *testing.T) {
					for _, legacy := range []bool{true, false} {
						t.Run(fmt.Sprintf("legacy=%t", legacy), func(t *testing.T) {
							// The reader refuses a state directory reached through a link, and the
							// temporary directory may lie below one (/var on macOS): hand it the
							// physical path. The links a row plants below root stay in place.
							root, err := filepath.EvalSymlinks(t.TempDir())
							if err != nil {
								t.Fatal(err)
							}
							stateDir := filepath.Join(root, "state")
							history(t, root, stateDir)
							before := jrnlTTree(t, root)
							allowed, ok, err := jrnlTPublisher(t, stateDir, legacy)
							if ok {
								if tc.wantErr && err == nil {
									t.Errorf("PublisherAllowed(%q, %t) error = nil, want an error", stateDir, legacy)
								}
								if !tc.wantErr && err != nil {
									t.Errorf("PublisherAllowed(%q, %t) error = %v, want nil", stateDir, legacy, err)
								}
								if want := tc.want[legacy]; allowed != want {
									t.Errorf("PublisherAllowed(%q, %t) = %t, want %t", stateDir, legacy, allowed, want)
								}
							}
							if diff := gocmp.Diff(before, jrnlTTree(t, root)); diff != "" {
								t.Errorf("PublisherAllowed changed the filesystem (-before +after):\n%s", diff)
							}
						})
					}
				})
			}
		})
	}
}
