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

package wiring

import (
	"slices"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// wgTNoCapAt fails the row when the entry name of d holds a cap: it must be absent or a regular file without
// autoCompactWindow. A link there is reported, not followed.
func wgTNoCapAt(t *testing.T, d wgTDir, name string) {
	t.Helper()
	got, _ := d.lookup(t, name)
	switch {
	case got.Absent:
	case got.Regular:
		if v, ok := wgTCap(t, d.written(t, name)); ok {
			t.Errorf("%s holds autoCompactWindow %v", d.file(name), v)
		}
	default:
		t.Errorf("%s is now a link to %q", d.file(name), got.Link)
	}
}

// wgTWroteCap fails the row unless SyncWindow reported exactly file as changed and the regular file at name of d
// holds the cap.
func wgTWroteCap(t *testing.T, d wgTDir, name, file string, r Changes, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("SyncWindow: %v", err)
	}
	if diff := gocmp.Diff([]string{file}, r.Changed); diff != "" || len(r.Skipped) != 0 {
		t.Errorf("changes %+v; changed files (-want +got):\n%s", r, diff)
	}
	got, ok := wgTCap(t, d.written(t, name))
	if diff := gocmp.Diff(any(float64(500000)), got); !ok || diff != "" {
		t.Errorf("%s autoCompactWindow present=%v (-want +got):\n%s", d.file(name), ok, diff)
	}
}

// wgTRefusedOrWrote accepts either outcome a correct guard may choose where a write would not publish through the
// user settings name: a reported refusal (an error, or a Skipped entry for file) that created nothing at name of d,
// or a reported write of file with the cap. Nil error with nothing reported fails.
func wgTRefusedOrWrote(t *testing.T, d wgTDir, name, file string, r Changes, err error) {
	t.Helper()
	if err != nil || slices.ContainsFunc(r.Skipped, func(s Skipped) bool { return s.File == file }) {
		wgTRefused(t, file, r, err)
		if got, _ := d.lookup(t, name); !got.Absent {
			t.Errorf("a refused call created %s: %+v", d.file(name), got)
		}
		return
	}
	wgTWroteCap(t, d, name, file, r, err)
}

// wgTCaseInsensitive probes the row's own directory d: it creates a file, looks it up under the other letter case
// and removes it. It reports whether the two spellings name one entry.
func wgTCaseInsensitive(t *testing.T, d wgTDir) bool {
	t.Helper()
	d.create(t, "case-probe", "", 0o600)
	orig, _ := d.lookup(t, "case-probe")
	other, _ := d.lookup(t, "CASE-PROBE")
	if err := unix.Unlinkat(d.fd, "case-probe", 0); err != nil {
		t.Fatalf("remove the case probe in %s: %v", d.path, err)
	}
	insensitive := other.Regular && other.Dev == orig.Dev && other.Ino == orig.Ino
	t.Logf("%s is case-insensitive: %v", d.path, insensitive)
	return insensitive
}

// wgTSyncCap runs SyncWindow on the one file with a cap of 500000 being set.
func wgTSyncCap(t *testing.T, f *wgTFixture, file string) (Changes, error) {
	t.Helper()
	var r Changes
	err := wgTCall(t, func() (err error) {
		r, err = f.store.SyncWindow([]string{file}, nil, new(500000))
		return err
	})
	return r, err
}

// TestSyncWindowCreationThroughDirectoryLinkAndDotDot decides creation through a project path that, as written,
// holds a directory link followed by "..": the directory the kernel resolves differs from the lexically cleaned
// one. When it resolves to the user settings directory and the user settings file does not exist yet, creating the
// project file would create the user settings.
func TestSyncWindowCreationThroughDirectoryLinkAndDotDot(t *testing.T) {
	tests := map[string]struct {
		intoUser bool
	}{
		// Catches a guard that compares the lexically cleaned parent (the project directory) with the user settings
		// directory, so the kernel's real parent, the user settings directory, receives a new file with the cap.
		"error: the link and .. lead into the user settings directory": {intoUser: true},
		// Catches a guard that refuses every path holding a link and "..": the same spelling into an unrelated
		// directory is written.
		"success: the link and .. lead into an unrelated directory": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			landing := f.homeClaude
			if !tt.intoUser {
				landing = f.root.mkdir(t, "other")
			}
			landing.mkdir(t, "sub")
			f.project.symlink(t, landing.file("sub"), "dirlink")
			file := f.project.path + "/dirlink/../settings.json"

			r, err := wgTSyncCap(t, f, file)

			if tt.intoUser {
				wgTNoCapAt(t, f.homeClaude, wgTUser)
				wgTRefused(t, file, r, err)
				return
			}
			wgTWroteCap(t, landing, "settings.json", file, r, err)
			if got, _ := f.homeClaude.lookup(t, wgTUser); !got.Absent {
				t.Errorf("user settings were created: %+v", got)
			}
		})
	}
}

// TestSyncWindowCreationAtAUserLinkDestinationReachedThroughDotDot decides creation at a missing destination of the
// user settings link whose text, as written, reaches the project's settings directory through a directory link
// followed by "..": the directory the kernel resolves for the link's destination differs from its lexically cleaned
// spelling. Creating the project file by its plain path would publish the cap through the user settings name.
func TestSyncWindowCreationAtAUserLinkDestinationReachedThroughDotDot(t *testing.T) {
	tests := map[string]struct {
		next int
	}{
		// Catches a guard that lexically cleans the user link's destination, so it compares the unrelated cleaned
		// directory with the project file's directory and creates the file the user settings name leads to.
		"error: the user link's destination is the missing project file": {next: 500000},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			f.projectClaude.mkdir(t, "sub")
			userSide := f.root.mkdir(t, "user-side")
			userSide.symlink(t, f.projectClaude.file("sub"), "dirlink")
			f.homeClaude.symlink(t, userSide.path+"/dirlink/../"+wgTLocal, wgTUser)
			userLink := f.homeClaude.observe(t, wgTUser, 0)
			local := f.projectClaude.file(wgTLocal)

			var r Changes
			err := wgTCall(t, func() (err error) {
				r, err = f.store.SyncWindow([]string{local}, nil, new(tt.next))
				return err
			})

			f.homeClaude.unchanged(t, wgTUser, userLink, true)
			if got, _ := f.projectClaude.lookup(t, wgTLocal); !got.Absent {
				t.Errorf("the user settings destination %s was created: %+v", local, got)
			}
			wgTRefused(t, local, r, err)
		})
	}
}

// TestSyncWindowDanglingUserLinkToAnotherDestination decides creation of the project file while the user settings
// name is a dangling link. Into another directory the link is proved to name a different destination, so the project
// file is written. Beside the project file a guard may refuse (the link's missing destination shares its directory)
// or write; it never creates the link's destination.
func TestSyncWindowDanglingUserLinkToAnotherDestination(t *testing.T) {
	tests := map[string]struct {
		sameDirectory bool
	}{
		// Catches a guard that refuses every creation while the user settings name is a dangling link: the link's
		// destination lies in a directory the row created, not the project's settings directory and not reached
		// through a link.
		"success: a dangling user link into another directory": {},
		// Catches a write through the link instead of to the project file: whichever outcome is reported, the link's
		// missing destination beside the project file is never created.
		"success: beside a dangling user link's missing destination a refusal or a write never creates that destination": {sameDirectory: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			destination := f.projectClaude
			if !tt.sameDirectory {
				destination = f.root.mkdir(t, "elsewhere")
			}
			f.homeClaude.symlink(t, destination.file("other.json"), wgTUser)
			userLink := f.homeClaude.observe(t, wgTUser, 0)
			local := f.projectClaude.file(wgTLocal)

			r, err := wgTSyncCap(t, f, local)

			if tt.sameDirectory {
				wgTRefusedOrWrote(t, f.projectClaude, wgTLocal, local, r, err)
			} else {
				wgTWroteCap(t, f.projectClaude, wgTLocal, local, r, err)
			}
			f.homeClaude.unchanged(t, wgTUser, userLink, true)
			if got, _ := destination.lookup(t, "other.json"); !got.Absent {
				t.Errorf("the user settings destination was created: %+v", got)
			}
		})
	}
}

// TestSyncWindowCreationWithoutUserSettings decides creation while no user settings file exists. The file named
// exactly by the user settings path is refused; a project file created while the user settings directory does not
// exist at all is written.
func TestSyncWindowCreationWithoutUserSettings(t *testing.T) {
	tests := map[string]struct {
		userPath bool
	}{
		// Catches a guard that never blocks a user settings name that is simply absent (it looks only at links), so
		// the call creates the user settings file with the cap.
		"error: the file is the missing user settings path": {userPath: true},
		// Catches a guard that refuses every creation whenever the user settings file is missing.
		"success: without a user settings directory the project file is created": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			if tt.userPath {
				file := f.homeClaude.file(wgTUser)

				r, err := wgTSyncCap(t, f, file)

				wgTRefused(t, file, r, err)
				if got, _ := f.homeClaude.lookup(t, wgTUser); !got.Absent {
					t.Errorf("the user settings file was created: %+v", got)
				}
				return
			}
			bare := f.root.mkdir(t, "bare-home")
			f.env["HOME"] = bare.path
			local := f.projectClaude.file(wgTLocal)

			r, err := wgTSyncCap(t, f, local)

			wgTWroteCap(t, f.projectClaude, wgTLocal, local, r, err)
		})
	}
}

// TestSyncWindowCaseOnlyLeaves decides creation of a leaf that differs only in letter case from the user settings
// destination's leaf in the same directory. On a case-insensitive directory the two names are one entry, so the cap
// must not be published; on a case-sensitive directory a refusal and a distinct entry are both accepted, but never a
// cap reachable through the user settings name. Each row probes its own directory first.
func TestSyncWindowCaseOnlyLeaves(t *testing.T) {
	tests := map[string]struct {
		// danglingLink plants the user settings name as a link to Target.json in a shared directory and the target
		// as target.json beside it; otherwise the target is Settings.json beside the user settings name.
		danglingLink bool
		// userExists plants the user settings file itself.
		userExists bool
		// unrelatedLeaf uses a leaf that is not a case variant.
		unrelatedLeaf bool
	}{
		// Catches a guard that compares leaves byte for byte, so on a case-insensitive directory the new
		// Settings.json is the missing settings.json and holds the cap.
		"error: a case variant of the missing user settings leaf": {},
		// Catches the same byte comparison for a dangling user link whose destination leaf is a case variant of the
		// target's.
		"error: a case variant of a dangling user link's destination leaf": {danglingLink: true},
		// Catches a write that silently does nothing or publishes through the user settings name: an unrelated leaf
		// beside the missing user settings is refused or written, and the user settings name holds no cap.
		"success: an unrelated leaf beside the missing user settings is refused or written, never published through the user name": {unrelatedLeaf: true},
		// The same beside a dangling user link's missing destination.
		"success: an unrelated leaf beside a dangling user link's destination is refused or written, never published through the user name": {danglingLink: true, unrelatedLeaf: true},
		// Catches a guard that folds letter case unconditionally: on a case-sensitive directory the case variant
		// of an existing user settings file is a distinct entry and is written; on a case-insensitive one it is the
		// user settings file and is refused.
		"success: a case variant of an existing user settings file follows the directory's semantics": {userExists: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			dir, userLeaf, targetLeaf := f.homeClaude, wgTUser, "Settings.json"
			if tt.danglingLink {
				dir, userLeaf, targetLeaf = f.root.mkdir(t, "shared"), "Target.json", "target.json"
				f.homeClaude.symlink(t, dir.file(userLeaf), wgTUser)
			}
			if tt.unrelatedLeaf {
				targetLeaf = "other.json"
			}
			if tt.userExists {
				f.homeClaude.create(t, wgTUser, `{"env":{"KEEP":"1"}}`+"\n", 0o600)
			}
			insensitive := wgTCaseInsensitive(t, dir)
			user := f.homeClaude.observe(t, wgTUser, wgTReadBound)
			target := dir.file(targetLeaf)

			r, err := wgTSyncCap(t, f, target)

			switch {
			case tt.unrelatedLeaf:
				wgTRefusedOrWrote(t, dir, targetLeaf, target, r, err)
				wgTNoCapAt(t, dir, userLeaf)
			case tt.userExists:
				f.homeClaude.unchanged(t, wgTUser, user, true)
				if insensitive {
					wgTRefused(t, target, r, err)
				} else {
					wgTWroteCap(t, dir, targetLeaf, target, r, err)
				}
			default:
				wgTNoCapAt(t, dir, userLeaf)
				if insensitive {
					wgTRefused(t, target, r, err)
					break
				}
				// On a case-sensitive directory the insensitive-only refusal is not decided; the call must still report
				// what it did: a refusal, or a distinct entry written with the cap.
				t.Logf("case-sensitive directory: the refusal required on a case-insensitive one is not decided here (changes %+v, error %v)", r, err)
				wgTRefusedOrWrote(t, dir, targetLeaf, target, r, err)
			}
			if tt.danglingLink {
				f.homeClaude.unchanged(t, wgTUser, user, true)
			}
		})
	}
}
