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
	"path/filepath"
	"slices"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/migrate"
)

// Resolved targets of the linked settings entries. Every entry links to its
// target with the absolute target itself, so the link text never depends on
// the recorded entry spelling.
const (
	jentUserTarget  = "/home/u/dotfiles/claude-user.json"
	jentPlainTarget = "/home/u/dotfiles/a.json"
	jentSpeltTarget = "/home/u/dotfiles/b.json"
)

// Spellings of the project's shared settings entry jdecSharedSettings. Each
// differs from it only in what follows the project directory, and cleaning any
// of them gives it back.
const (
	jentDotDotShared = "/home/u/work/project/link/../.claude/settings.json"
	jentDotShared    = "/home/u/work/project/./.claude/settings.json"
	jentSlashShared  = "/home/u/work/project//.claude/settings.json"
)

// jentUserLinked is the user settings entry recorded at path and linked to a
// dotfiles copy, with one alias recorded at aliasPath that links to the same
// copy.
func jentUserLinked(path, aliasPath string) string {
	aliases := `[{"path":"` + aliasPath + `","link":"` + jentUserTarget + `"}]`
	return jdecSettings(path, jentUserTarget, jentUserTarget, aliases, 0, 0o644, 0o644)
}

// jentLinked is a settings entry recorded at path, linked to target, with no
// alias.
func jentLinked(path, target string) string {
	return jdecSettings(path, target, target, "", 0, 0o644, 0o644)
}

// jentKeep is the shared keep-stopped manifest with the given settings
// entries in place of its own one.
func jentKeep(settings ...string) string {
	return jdecKeep(slices.Concat([]string{jrnlTItemStable, jrnlTItemLauncher, jrnlTItemUpdater}, settings, []string{jrnlTItemMarker})...)
}

// jentLauncherRestore is the complete keep-stopped commit and its operator
// reverse up to the updater's restore, followed by the given records: the
// launcher's restore is next. Every record is numbered here, so a row lists
// its records with seq 0.
func jentLauncherRestore(records ...jrnlTEvent) string {
	return jrnlTEvents(jrnlTFrom(1, slices.Concat(jrnlTKeepForward, jrnlTKeepRollback[:8], records)...)...)
}

// jentLauncherRollback is the complete keep-stopped commit and its operator
// reverse, with the given records in place of the launcher's restore pair.
func jentLauncherRollback(launcher ...jrnlTEvent) string {
	return jentLauncherRestore(slices.Concat(launcher, jrnlTKeepRollback[10:])...)
}

// Launcher restores whose only possible result is a conflict: the launcher is
// not a settings file, so a plan whose input is neither its after image nor
// its before image (a third digest, or no regular file at all) can only leave
// the entry untouched. The first two finish with that conflict; the next two
// supersede the conflict plan and finish the launcher with an exact restore;
// the last two end at the superseded done.
var (
	jentConflictEqual = jentLauncherRollback(
		jrnlTEvent{0, "intent", "restore", 2, jrnlTObserved, jrnlTObserved, ""},
		jrnlTEvent{0, "done", "conflict", 2, jrnlTObserved, jrnlTObserved, ""},
	)
	jentConflictNull = jentLauncherRollback(
		jrnlTEvent{0, "intent", "restore", 2, "", "", ""},
		jrnlTEvent{0, "done", "conflict", 2, "", "", ""},
	)
	jentSupersededEqual = jentLauncherRollback(
		jrnlTEvent{0, "intent", "restore", 2, jrnlTObserved, jrnlTObserved, ""},
		jrnlTEvent{0, "done", "superseded", 2, jrnlTObserved, jrnlTObserved, ""},
		jrnlTEvent{0, "intent", "restore", 2, jrnlTLauncherAfter, jrnlTLauncherBefore, ""},
		jrnlTEvent{0, "done", "restore", 2, jrnlTLauncherAfter, jrnlTLauncherBefore, ""},
	)
	jentSupersededNull = jentLauncherRollback(
		jrnlTEvent{0, "intent", "restore", 2, "", "", ""},
		jrnlTEvent{0, "done", "superseded", 2, "", "", ""},
		jrnlTEvent{0, "intent", "restore", 2, jrnlTLauncherAfter, jrnlTLauncherBefore, ""},
		jrnlTEvent{0, "done", "restore", 2, jrnlTLauncherAfter, jrnlTLauncherBefore, ""},
	)
	jentSupersededEqualOnly = jentLauncherRestore(
		jrnlTEvent{0, "intent", "restore", 2, jrnlTObserved, jrnlTObserved, ""},
		jrnlTEvent{0, "done", "superseded", 2, jrnlTObserved, jrnlTObserved, ""},
	)
	jentSupersededNullOnly = jentLauncherRestore(
		jrnlTEvent{0, "intent", "restore", 2, "", "", ""},
		jrnlTEvent{0, "done", "superseded", 2, "", "", ""},
	)
)

// jentExactSuperseded is the launcher's exact restore plan superseded once
// the launcher is found changed to a third image, then replaced by a conflict
// plan for that image which finishes as its conflict.
var jentExactSuperseded = jentLauncherRollback(
	jrnlTEvent{0, "intent", "restore", 2, jrnlTLauncherAfter, jrnlTLauncherBefore, ""},
	jrnlTEvent{0, "done", "superseded", 2, jrnlTLauncherAfter, jrnlTLauncherBefore, ""},
	jrnlTEvent{0, "intent", "restore", 2, jrnlTObserved, jrnlTObserved, ""},
	jrnlTEvent{0, "done", "conflict", 2, jrnlTObserved, jrnlTObserved, ""},
)

func TestJentInspectJournal(t *testing.T) {
	committed := jrnlTEvents(jrnlTKeepForward...)
	fresh := migrate.JournalState{Phase: "forward", EndState: "keep-stopped", ProjectDir: "/home/u/work/project"}
	committedOf := func(events string) migrate.JournalState {
		return migrate.JournalState{Phase: "committed", EndState: "keep-stopped", ProjectDir: "/home/u/work/project", ValidBytes: len(events)}
	}
	rolledBackOf := func(events string) migrate.JournalState {
		return migrate.JournalState{Phase: "rolled-back", EndState: "keep-stopped", ProjectDir: "/home/u/work/project", ValidBytes: len(events)}
	}

	tests := map[string]struct {
		manifest string
		events   string
		want     migrate.JournalState
		wantErr  bool
	}{
		// Settings entries end in a file name. Each spelling below can only
		// name a directory, and cleaning it gives back the accepted path, so
		// only a reader that validates the recorded spelling rejects it.

		// Catches a reader that rejects the linked entry and its alias at
		// their plain paths, so that the error rows below would decide
		// nothing.
		"success: a committed settings entry and alias ending in their file names": {
			manifest: jentKeep(jentUserLinked(jdecUserSettings, jdecLocalSettings)),
			events:   committed,
			want:     committedOf(committed),
		},
		// Catches a reader that strips trailing separators from an entry, or
		// takes its base name after doing so.
		"error: a committed settings entry ending in a separator": {
			manifest: jentKeep(jentUserLinked(jdecUserSettings+"/", jdecLocalSettings)),
			events:   committed,
			wantErr:  true,
		},
		// Catches a reader that cleans an entry before it checks the name.
		"error: a committed settings entry ending in a dot component": {
			manifest: jentKeep(jentUserLinked(jdecUserSettings+"/.", jdecLocalSettings)),
			events:   committed,
			wantErr:  true,
		},
		// Catches a reader that cleans an entry before it checks the name:
		// the dot-dot removes a component below the file name.
		"error: a committed settings entry ending in a dot-dot component": {
			manifest: jentKeep(jentUserLinked(jdecUserSettings+"/x/..", jdecLocalSettings)),
			events:   committed,
			wantErr:  true,
		},
		// Catches a reader that checks the ending of the entry but not of its
		// aliases, or strips an alias's trailing separators.
		"error: a committed settings alias ending in a separator": {
			manifest: jentKeep(jentUserLinked(jdecUserSettings, jdecLocalSettings+"/")),
			events:   committed,
			wantErr:  true,
		},
		// Catches a reader that cleans an alias before it checks the name.
		"error: a committed settings alias ending in a dot component": {
			manifest: jentKeep(jentUserLinked(jdecUserSettings, jdecLocalSettings+"/.")),
			events:   committed,
			wantErr:  true,
		},
		// Catches a reader that cleans an alias before it checks the name:
		// the dot-dot removes a component below the file name.
		"error: a committed settings alias ending in a dot-dot component": {
			manifest: jentKeep(jentUserLinked(jdecUserSettings, jdecLocalSettings+"/x/..")),
			events:   committed,
			wantErr:  true,
		},

		// Entry paths are compared as recorded. A dot-dot after a component
		// that the manifest does not resolve may lead elsewhere; a repeated
		// separator or an inner dot component cannot. Each manifest is
		// sorted both by its recorded bytes and by the cleaned spellings, and
		// the two entries always keep the same two distinct targets.

		// Catches a reader that cleans entry paths before it looks for a
		// repeated entry: link may be a symlink, so the two spellings may
		// name different files, and their targets differ.
		"success: a dot-dot entry beside the entry its cleaned spelling names": {
			manifest: jentKeep(jentLinked(jdecSharedSettings, jentPlainTarget), jentLinked(jentDotDotShared, jentSpeltTarget)),
			want:     fresh,
		},
		// Catches a reader that compares entry paths byte by byte: a
		// repeated separator names the same entry, which cannot reach two
		// targets.
		"error: one settings entry twice, once with a repeated separator": {
			manifest: jentKeep(jentLinked(jdecSharedSettings, jentPlainTarget), jentLinked(jentSlashShared, jentSpeltTarget)),
			wantErr:  true,
		},
		// Catches a reader that compares entry paths byte by byte: an inner
		// dot component names the same entry, which cannot reach two
		// targets.
		"error: one settings entry twice, once with an inner dot component": {
			manifest: jentKeep(jentLinked(jentDotShared, jentSpeltTarget), jentLinked(jdecSharedSettings, jentPlainTarget)),
			wantErr:  true,
		},
		// Catches a reader that rejects an inner dot component in an entry
		// instead of a repeated entry: the same manifest with the plain entry
		// replaced by the project's distinct local settings file.
		"success: an inner dot component in an entry beside a distinct entry": {
			manifest: jentKeep(jentLinked(jentDotShared, jentSpeltTarget), jentLinked(jdecLocalSettings, jentPlainTarget)),
			want:     fresh,
		},

		// A launcher restore planned as a conflict can only finish as that
		// conflict.

		// Catches a reader that rejects a launcher conflict with equal
		// observed halves, so that the superseded row would decide nothing.
		"success: a launcher conflict plan with equal halves finished by its conflict": {
			manifest: jrnlTKeepManifest,
			events:   jentConflictEqual,
			want:     rolledBackOf(jentConflictEqual),
		},
		// Catches a reader that lets a superseded done discard a conflict
		// plan and accepts a later exact restore of the same launcher.
		"error: a launcher conflict plan with equal halves superseded and restored exactly": {
			manifest: jrnlTKeepManifest,
			events:   jentSupersededEqual,
			wantErr:  true,
		},
		// Catches a reader that rejects the null receipt of a launcher
		// replaced by something other than a regular file.
		"success: a launcher conflict plan with null halves finished by its conflict": {
			manifest: jrnlTKeepManifest,
			events:   jentConflictNull,
			want:     rolledBackOf(jentConflictNull),
		},
		// Catches a reader that recognises a conflict plan only by equal
		// digests, and so lets a superseded done discard the null plan.
		"error: a launcher conflict plan with null halves superseded and restored exactly": {
			manifest: jrnlTKeepManifest,
			events:   jentSupersededNull,
			wantErr:  true,
		},
		// Catches a reader that accepts the superseded done of a conflict
		// plan and rejects only a later retry.
		"error: a launcher conflict plan with equal halves ending at its superseded done": {
			manifest: jrnlTKeepManifest,
			events:   jentSupersededEqualOnly,
			wantErr:  true,
		},
		// Catches a reader that accepts the superseded done of a null
		// conflict plan and rejects only a later retry.
		"error: a launcher conflict plan with null halves ending at its superseded done": {
			manifest: jrnlTKeepManifest,
			events:   jentSupersededNullOnly,
			wantErr:  true,
		},
		// Catches a reader that rejects every superseded launcher plan, which
		// would pass the superseded error rows for that reason alone: an exact
		// plan may be superseded when the launcher changes.
		"success: a launcher exact plan superseded and replaced by a conflict": {
			manifest: jrnlTKeepManifest,
			events:   jentExactSuperseded,
			want:     rolledBackOf(jentExactSuperseded),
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

// jentJournal is one published journal of a history.
type jentJournal struct {
	name, manifest, events string
}

// jentHistory writes the given published journals under the state directory
// and makes every mode exact.
func jentHistory(journals ...jentJournal) jrnlTHistory {
	return func(t *testing.T, root, stateDir string) {
		for _, j := range journals {
			jrnlTJournal(t, filepath.Join(stateDir, "migration"), j.name, j.manifest, j.events)
		}
		jdecExact(t, root)
	}
}

func TestJentPublisherAllowed(t *testing.T) {
	committed := jrnlTEvents(jrnlTKeepForward...)
	olderCommit := jentJournal{jrnlTOlder, jrnlTKeepManifest, committed}
	// latestCommitOf is an older commit and then a latest commit of the given
	// manifest.
	latestCommitOf := func(manifest string) jrnlTHistory {
		return jentHistory(olderCommit, jentJournal{jrnlTLatest, manifest, committed})
	}
	// latestRollback is an older commit and then a latest keep-stopped
	// journal in or after rollback with the given events.
	latestRollback := func(events string) jrnlTHistory {
		return jentHistory(olderCommit, jentJournal{jrnlTLatest, jrnlTKeepManifest, events})
	}
	// rollbackUnderCommit is an older journal rolled back with the given
	// events and then a latest commit.
	rollbackUnderCommit := func(events string) jrnlTHistory {
		return jentHistory(jentJournal{jrnlTOlder, jrnlTKeepManifest, events}, jentJournal{jrnlTLatest, jrnlTKeepManifest, committed})
	}

	tests := map[string]struct {
		histories map[string]jrnlTHistory
		// want maps the legacy argument to the expected permission.
		want    map[bool]bool
		wantErr bool
	}{
		"success: a latest commit whose settings entry and alias end in their file names": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that rejects the linked entry and alias
				// at their plain paths, so that the error rows would decide
				// nothing.
				"entry and alias at their file names": latestCommitOf(jentKeep(jentUserLinked(jdecUserSettings, jdecLocalSettings))),
			},
			want: map[bool]bool{true: true, false: true},
		},
		"error: a latest commit whose settings entry or alias can only name a directory": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that accepts a committed journal whose
				// entry or alias is valid only after cleaning, or that falls
				// back to the older commit.
				"entry ending in a separator":         latestCommitOf(jentKeep(jentUserLinked(jdecUserSettings+"/", jdecLocalSettings))),
				"entry ending in a dot component":     latestCommitOf(jentKeep(jentUserLinked(jdecUserSettings+"/.", jdecLocalSettings))),
				"entry ending in a dot-dot component": latestCommitOf(jentKeep(jentUserLinked(jdecUserSettings+"/x/..", jdecLocalSettings))),
				"alias ending in a separator":         latestCommitOf(jentKeep(jentUserLinked(jdecUserSettings, jdecLocalSettings+"/"))),
				"alias ending in a dot component":     latestCommitOf(jentKeep(jentUserLinked(jdecUserSettings, jdecLocalSettings+"/."))),
				"alias ending in a dot-dot component": latestCommitOf(jentKeep(jentUserLinked(jdecUserSettings, jdecLocalSettings+"/x/.."))),
			},
			want:    map[bool]bool{true: false, false: false},
			wantErr: true,
		},
		"success: a latest rollback whose launcher conflict plan finished by its conflict": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that turns a valid rollback with a
				// conflict into an error, so that the error rows would decide
				// nothing.
				"equal halves": latestRollback(jentConflictEqual),
				"null halves":  latestRollback(jentConflictNull),
			},
			want: map[bool]bool{true: false, false: false},
		},
		"success: a latest commit over an older rollback whose launcher conflict plan finished by its conflict": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that treats a valid older rollback with
				// a conflict as invalid, so that the error rows would decide
				// nothing.
				"equal halves": rollbackUnderCommit(jentConflictEqual),
				"null halves":  rollbackUnderCommit(jentConflictNull),
				// Catches a predicate that treats every superseded launcher
				// plan as invalid.
				"exact plan superseded and replaced by a conflict": rollbackUnderCommit(jentExactSuperseded),
			},
			want: map[bool]bool{true: true, false: true},
		},
		"error: a history holding a launcher conflict plan superseded and restored exactly": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that reads a superseded conflict plan
				// and its exact retry as a clean rollback.
				"latest rollback, equal halves": latestRollback(jentSupersededEqual),
				"latest rollback, null halves":  latestRollback(jentSupersededNull),
				// Catches a predicate that lets the later commit authorize
				// publication over an invalid older journal.
				"older rollback under a latest commit, equal halves": rollbackUnderCommit(jentSupersededEqual),
				"older rollback under a latest commit, null halves":  rollbackUnderCommit(jentSupersededNull),
			},
			want:    map[bool]bool{true: false, false: false},
			wantErr: true,
		},
		"error: a latest journal ending at a superseded launcher conflict plan": {
			histories: map[string]jrnlTHistory{
				// Catches a predicate that reads the superseded done of a
				// conflict plan as an open rollback and refuses without an
				// error.
				"equal halves": latestRollback(jentSupersededEqualOnly),
				"null halves":  latestRollback(jentSupersededNullOnly),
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
