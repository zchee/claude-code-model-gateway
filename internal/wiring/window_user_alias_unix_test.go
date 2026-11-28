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
	"io/fs"
	"slices"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

// wgTRefused fails the row unless SyncWindow reported that it did not update file: either the call returned an
// error, or it returned a Skipped entry naming file as it was passed and did not list file as changed. The
// wording of the reason is not fixed.
func wgTRefused(t *testing.T, file string, r Changes, err error) {
	t.Helper()
	if err != nil {
		t.Logf("refused with an error: %v", err)
		return
	}
	if slices.Contains(r.Changed, file) {
		t.Errorf("%s is reported as changed: %+v", file, r)
	}
	if !slices.ContainsFunc(r.Skipped, func(s Skipped) bool { return s.File == file }) {
		t.Errorf("no error and no Skipped entry names %s: %+v", file, r)
	}
}

// wgTCap returns the top-level autoCompactWindow a written settings document holds.
func wgTCap(t *testing.T, raw string) (any, bool) {
	t.Helper()
	v, ok := wgTDecode(t, raw)["autoCompactWindow"]
	return v, ok
}

// TestSyncWindowNeverWritesUserSettingsThroughAlias decides that a project settings entry which is a symbolic link
// to the user settings file never carries a cap into the user settings, whether the cap is being set or removed.
func TestSyncWindowNeverWritesUserSettingsThroughAlias(t *testing.T) {
	tests := map[string]struct {
		userBody string
		// plant makes the project settings entry name the user settings file and returns how it is spelled.
		plant       func(t *testing.T, f *wgTFixture)
		owned, next *int
	}{
		// Catches a writer that follows the link and sets the cap in the user settings, as the landed one does.
		"error: absolute link to user settings while a cap is set": {
			userBody: `{"env":{"KEEP":"1"}}` + "\n",
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.symlink(t, f.homeClaude.file(wgTUser), wgTLocal)
			},
			next: new(500000),
		},
		// Catches a guard that runs only when a cap is written and still removes an owned cap from the user
		// settings through the link.
		"error: absolute link to user settings while an owned cap is removed": {
			userBody: `{"autoCompactWindow":400000}` + "\n",
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.symlink(t, f.homeClaude.file(wgTUser), wgTLocal)
			},
			owned: new(400000),
		},
		// Catches a guard that compares path spellings or reads only the first link: the project entry links to a
		// second link in its own directory whose relative target is the user settings file.
		"error: two-link relative chain to user settings while a cap is set": {
			userBody: `{"env":{"KEEP":"1"}}` + "\n",
			plant: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.symlink(t, "../../home/.claude/settings.json", "alias-hop.json")
				f.projectClaude.symlink(t, "alias-hop.json", wgTLocal)
			},
			next: new(500000),
		},
		// Catches a guard that compares the fully resolved project path with the user settings path as spelled:
		// HOME names the home directory through a link, so the two strings differ while the file is the same.
		"error: user settings spelled through a linked home directory while a cap is set": {
			userBody: `{"env":{"KEEP":"1"}}` + "\n",
			plant: func(t *testing.T, f *wgTFixture) {
				f.root.symlink(t, "home", "home-via-link")
				f.env["HOME"] = f.root.file("home-via-link")
				f.projectClaude.symlink(t, f.homeClaude.file(wgTUser), wgTLocal)
			},
			next: new(500000),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			f.homeClaude.create(t, wgTUser, tt.userBody, 0o640)
			tt.plant(t, f)
			user := f.homeClaude.observe(t, wgTUser, wgTReadBound)
			local := f.projectClaude.file(wgTLocal)

			var r Changes
			err := wgTCall(t, func() (err error) {
				r, err = f.store.SyncWindow([]string{local}, tt.owned, tt.next)
				return err
			})

			f.homeClaude.unchanged(t, wgTUser, user, true)
			wgTRefused(t, local, r, err)
		})
	}
}

// TestSyncWindowAliasLeavesOtherFilesToTheCall decides what a refused alias means for the other files of the same
// call. SyncWindow reports each file it cannot update as a Skipped entry and goes on with the next, and Changes
// lists updated and skipped files in input order; so when the refusal is a Skipped entry, the ordinary files
// before and after the alias are still updated. An error refusal leaves the other files undecided.
func TestSyncWindowAliasLeavesOtherFilesToTheCall(t *testing.T) {
	tests := map[string]struct {
		next int
	}{
		// Catches a refusal that stops the loop while reporting success, so a later project keeps its old cap.
		"success: ordinary files around a user settings alias are still updated": {next: 500000},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			f.homeClaude.create(t, wgTUser, `{"env":{"KEEP":"1"}}`+"\n", 0o600)
			first := f.root.mkdir(t, "first")
			last := f.root.mkdir(t, "last")
			first.create(t, wgTLocal, "{}\n", 0o600)
			last.create(t, wgTLocal, "{}\n", 0o600)
			f.projectClaude.symlink(t, f.homeClaude.file(wgTUser), wgTLocal)
			user := f.homeClaude.observe(t, wgTUser, wgTReadBound)
			files := []string{first.file(wgTLocal), f.projectClaude.file(wgTLocal), last.file(wgTLocal)}

			var r Changes
			err := wgTCall(t, func() (err error) {
				r, err = f.store.SyncWindow(files, nil, new(tt.next))
				return err
			})

			f.homeClaude.unchanged(t, wgTUser, user, true)
			wgTRefused(t, files[1], r, err)
			if err != nil {
				t.Logf("not decided by this row: the alias was refused with an error, and the other files of an error refusal are not fixed")
				return
			}
			if diff := gocmp.Diff([]string{files[0], files[2]}, r.Changed); diff != "" {
				t.Errorf("changed files (-want +got):\n%s", diff)
			}
			var skipped []string
			for _, s := range r.Skipped {
				skipped = append(skipped, s.File)
			}
			if diff := gocmp.Diff([]string{files[1]}, skipped); diff != "" {
				t.Errorf("skipped files (-want +got):\n%s", diff)
			}
			for _, d := range []wgTDir{first, last} {
				got, ok := wgTCap(t, d.written(t, wgTLocal))
				if diff := gocmp.Diff(any(float64(tt.next)), got); !ok || diff != "" {
					t.Errorf("%s autoCompactWindow present=%v (-want +got):\n%s", d.file(wgTLocal), ok, diff)
				}
			}
		})
	}
}

// TestSyncWindowWritesProjectFilesThatAreNotUserSettings decides what a guard against the user settings alias must
// keep: a project settings link to some other regular file is still followed and written, an ordinary project file
// is written, and a missing user settings file blocks nothing.
func TestSyncWindowWritesProjectFilesThatAreNotUserSettings(t *testing.T) {
	tests := map[string]struct {
		user        bool
		viaLink     bool
		localBody   string
		owned, next *int
		wantCap     any
	}{
		// Catches a guard that refuses every symbolic link instead of only one that reaches the user settings.
		"success: link to another regular file is followed and written": {
			user: true, viaLink: true, localBody: "{}\n", next: new(500000), wantCap: float64(500000),
		},
		// Catches a guard that refuses an ordinary project file.
		"success: ordinary project file gets the cap": {
			user: true, localBody: "{}\n", next: new(500000), wantCap: float64(500000),
		},
		// Catches a guard that refuses an ordinary project file only when an owned cap is removed.
		"success: ordinary project file loses an owned cap": {
			user: true, localBody: `{"autoCompactWindow":400000}` + "\n", owned: new(400000),
		},
		// Catches a guard that treats a user settings file that does not exist as an alias it cannot rule out.
		"success: missing user settings does not block a project write": {
			localBody: "{}\n", next: new(500000), wantCap: float64(500000),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			if tt.user {
				f.homeClaude.create(t, wgTUser, `{"env":{"KEEP":"1"}}`+"\n", 0o600)
			}
			written, writtenName := f.projectClaude, wgTLocal
			if tt.viaLink {
				written, writtenName = f.root.mkdir(t, "elsewhere"), "real.json"
				written.create(t, writtenName, tt.localBody, 0o600)
				f.projectClaude.symlink(t, written.file(writtenName), wgTLocal)
			} else {
				f.projectClaude.create(t, wgTLocal, tt.localBody, 0o600)
			}
			user := f.homeClaude.observe(t, wgTUser, wgTReadBound)
			local := f.projectClaude.file(wgTLocal)

			var r Changes
			err := wgTCall(t, func() (err error) {
				r, err = f.store.SyncWindow([]string{local}, tt.owned, tt.next)
				return err
			})
			if err != nil {
				t.Fatalf("SyncWindow: %v", err)
			}

			f.homeClaude.unchanged(t, wgTUser, user, true)
			if diff := gocmp.Diff([]string{local}, r.Changed); diff != "" || len(r.Skipped) != 0 {
				t.Errorf("changes %+v; changed files (-want +got):\n%s", r, diff)
			}
			got, ok := wgTCap(t, written.written(t, writtenName))
			if diff := gocmp.Diff(tt.wantCap, got); ok != (tt.wantCap != nil) || diff != "" {
				t.Errorf("autoCompactWindow present=%v (-want +got):\n%s", ok, diff)
			}
			if tt.viaLink {
				link := f.projectClaude.observe(t, wgTLocal, 0)
				if diff := gocmp.Diff(written.file(writtenName), link.Link); diff != "" {
					t.Errorf("project settings link target (-want +got):\n%s", diff)
				}
			}
		})
	}
}

// TestSyncWindowChecksTheFileTheReplacementOpened decides that the alias is judged on the file the settings
// replacement actually opened. The project settings path is an ordinary file when SyncWindow reads it and becomes a
// link to the user settings just before the replacement resolves it.
func TestSyncWindowChecksTheFileTheReplacementOpened(t *testing.T) {
	tests := map[string]struct {
		next int
	}{
		// Catches a guard that checks the path once before the write and then lets the replacement follow the new
		// link into the user settings.
		"error: project path becomes a user settings link after the pre-check": {next: 500000},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			f.homeClaude.create(t, wgTUser, `{"env":{"KEEP":"1"}}`+"\n", 0o600)
			f.projectClaude.create(t, wgTLocal, "{}\n", 0o600)
			f.projectClaude.symlink(t, f.homeClaude.file(wgTUser), "swap-link")
			user := f.homeClaude.observe(t, wgTUser, wgTReadBound)
			local := f.projectClaude.file(wgTLocal)
			swapped := false
			f.store.replaceSettingsInfo = func(file string, edit func([]byte, fs.FileInfo) ([]byte, error)) error {
				if file == local && !swapped {
					swapped = true
					if err := unix.Renameat(f.projectClaude.fd, "swap-link", f.projectClaude.fd, wgTLocal); err != nil {
						t.Errorf("swap %s for a link: %v", local, err)
						return err
					}
				}
				return atomicfile.ReplaceSettingsInfo(file, edit)
			}

			var r Changes
			err := wgTCall(t, func() (err error) {
				r, err = f.store.SyncWindow([]string{local}, nil, new(tt.next))
				return err
			})

			f.homeClaude.unchanged(t, wgTUser, user, true)
			if !swapped {
				t.Fatalf("inconclusive: the settings replacement was never asked to write %s (changes %+v, error %v)", local, r, err)
			}
			wgTRefused(t, local, r, err)
		})
	}
}

// TestSyncWindowNeverWritesThroughTheUserSettingsName decides the reverse alias: the project settings file is an
// ordinary name and the user settings name is a link to it. Writing the project file would publish the cap
// through the user settings name, whether the link's destination exists or would be created by the write.
func TestSyncWindowNeverWritesThroughTheUserSettingsName(t *testing.T) {
	tests := map[string]struct {
		// localBody is the project settings file's content; empty means the file does not exist yet.
		localBody string
	}{
		// Catches a guard that compares identities only when the project path is itself a link.
		"error: user settings link to an ordinary project file": {localBody: "{}\n"},
		// Catches a guard that treats a user settings link whose destination does not exist as absent user settings,
		// so creating the project file creates the user settings destination with the cap.
		"error: user settings link to a project file that does not exist yet": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			if tt.localBody != "" {
				f.projectClaude.create(t, wgTLocal, tt.localBody, 0o640)
			}
			local := f.projectClaude.file(wgTLocal)
			f.homeClaude.symlink(t, local, wgTUser)
			userLink := f.homeClaude.observe(t, wgTUser, 0)
			destination := f.projectClaude.observe(t, wgTLocal, wgTReadBound)

			var r Changes
			err := wgTCall(t, func() (err error) {
				r, err = f.store.SyncWindow([]string{local}, nil, new(500000))
				return err
			})

			f.homeClaude.unchanged(t, wgTUser, userLink, true)
			if destination.Absent {
				// A destination the call created must not hold the cap the user settings name now shows.
				if got, _ := f.projectClaude.lookup(t, wgTLocal); !got.Absent {
					if v, ok := wgTCap(t, f.projectClaude.written(t, wgTLocal)); ok {
						t.Errorf("the user settings name now resolves to a file with autoCompactWindow %v", v)
					}
				}
			} else {
				f.projectClaude.unchanged(t, wgTLocal, destination, true)
			}
			wgTRefused(t, local, r, err)
		})
	}
}

// TestSyncWindowChecksEveryReplacementAttempt decides that the alias decision is made again on every attempt of the
// settings replacement. The first attempt opens an ordinary project file while the user settings are an unrelated
// file; after that attempt has computed its edit, the row rewrites the project file (so the replacement must retry)
// and makes the user settings name a link to it, so the second snapshot is what the user settings name resolves to.
func TestSyncWindowChecksEveryReplacementAttempt(t *testing.T) {
	tests := map[string]struct {
		retried string
	}{
		// Catches a guard that decides once, on the first attempt, and keeps that decision for the retry.
		"error: the retried snapshot is what the user settings name resolves to": {retried: `{"KEEP":"second"}` + "\n"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			f.homeClaude.create(t, wgTUser, `{"env":{"KEEP":"1"}}`+"\n", 0o600)
			project := f.projectClaude.createHeld(t, wgTLocal, "{}\n", 0o640)
			local := f.projectClaude.file(wgTLocal)
			f.homeClaude.symlink(t, local, "user-swap-link")
			attempts := 0
			f.store.replaceSettingsInfo = func(file string, edit func([]byte, fs.FileInfo) ([]byte, error)) error {
				return atomicfile.ReplaceSettingsInfo(file, func(old []byte, info fs.FileInfo) ([]byte, error) {
					next, err := edit(old, info)
					if file != local {
						return next, err
					}
					attempts++
					if attempts == 1 && err == nil {
						// Another writer changes the project file after this attempt read it, through the descriptor
						// the row kept from creating it, and the user settings name now leads to it.
						if rerr := project.rewrite(tt.retried); rerr != nil {
							t.Errorf("rewrite %s: %v", local, rerr)
							return nil, rerr
						}
						if rerr := unix.Renameat(f.homeClaude.fd, "user-swap-link", f.homeClaude.fd, wgTUser); rerr != nil {
							t.Errorf("relink the user settings name: %v", rerr)
							return nil, rerr
						}
					}
					return next, err
				})
			}

			var r Changes
			err := wgTCall(t, func() (err error) {
				r, err = f.store.SyncWindow([]string{local}, nil, new(500000))
				return err
			})

			if attempts < 2 {
				t.Fatalf("inconclusive: the replacement of %s made %d attempts, not a retry (changes %+v, error %v)", local, attempts, r, err)
			}
			if got, _ := f.homeClaude.lookup(t, wgTUser); got.Link != local {
				t.Fatalf("the user settings name no longer links to %s: %+v", local, got)
			}
			got, _ := f.projectClaude.lookup(t, wgTLocal)
			if !got.Regular || got.Nlink != 1 {
				t.Fatalf("%s is not a singly linked regular file: %+v", local, got)
			}
			got = f.projectClaude.read(t, wgTLocal, got, len(tt.retried))
			if got.Data != tt.retried || got.Over || got.Mode != 0o640 {
				t.Errorf("the file the user settings name resolves to changed on the retry: mode %#o, longer %v, bytes %q, want %q", got.Mode, got.Over, got.Data, tt.retried)
			}
			wgTRefused(t, local, r, err)
		})
	}
}
