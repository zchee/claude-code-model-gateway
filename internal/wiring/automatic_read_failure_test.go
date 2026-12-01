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
	"errors"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// arTPersonalDoc is a user settings file without a base URL, so it is a dependency of the move that decides nothing.
const arTPersonalDoc = `{"env":{"PERSONAL_SETTING":"keep-me"}}` + "\n"

// arTUnreadable reports whether a file whose mode forbids reading fails to open for this process. A process that
// may read any file (root, or one holding the capability to override file modes) cannot decide the rows.
func arTUnreadable(t *testing.T, d wgTDir) bool {
	t.Helper()
	d.create(t, "probe", "probe\n", 0o000)
	fd, err := unix.Openat(d.fd, "probe", unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err == nil {
		_ = unix.Close(fd)
		return false
	}
	if !errors.Is(err, unix.EACCES) {
		t.Fatalf("open the unreadable probe: %v, want EACCES", err)
	}
	return true
}

// arTDeny makes the entry name of d unreadable to a fresh open while it keeps its identity. It opens the entry
// first, requires the opened file to be the regular file want recorded, registers a cleanup that restores the
// captured mode through that same descriptor, and only then sets mode 000 through it. The returned function
// restores the mode at once; calling it again does nothing.
func arTDeny(t *testing.T, d wgTDir, name string, want amTState) func() {
	t.Helper()
	fd, err := unix.Openat(d.fd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open %s before denying it: %v", d.file(name), err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		t.Fatalf("stat opened %s: %v", d.file(name), err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Dev) != want.Dev || st.Ino != want.Ino {
		_ = unix.Close(fd)
		t.Fatalf("%s is not the regular file recorded before (want dev %d ino %d)", d.file(name), want.Dev, want.Ino)
	}
	mode := uint32(st.Mode) & 0o7777
	done := false
	restore := func() {
		if done {
			return
		}
		done = true
		if err := unix.Fchmod(fd, mode); err != nil {
			t.Errorf("restore mode %#o of %s: %v", mode, d.file(name), err)
		}
		_ = unix.Close(fd)
	}
	t.Cleanup(restore)
	if err := unix.Fchmod(fd, 0); err != nil {
		t.Fatalf("deny %s: %v", d.file(name), err)
	}
	return restore
}

// arTEditedAfter reports whether the observer saw an after-edit report for file: an edit that failed produced none.
func arTEditedAfter(seen []amTPoint, file string) bool {
	for _, p := range seen {
		if p.File == file && p.Point == afterSettingsEdit {
			return true
		}
	}
	return false
}

// TestSetupWiringMoveFailsOnUnreadableDependency decides that a failed read of a file a setup move depends on is an
// error, not a decline: at the edit check and at the final check of the copy to the local file and of the
// deletion from the shared file, the dependency's mode is changed so that opening it fails with EACCES while the
// entry keeps its identity, and SetupWiring must return an error that wraps EACCES.
func TestSetupWiringMoveFailsOnUnreadableDependency(t *testing.T) {
	tests := map[string]struct {
		// watched and point name the report at which the dependency becomes unreadable.
		watched string
		point   settingsWritePoint
		// dependency is the settings file made unreadable.
		dependency string
		// copied is set when the local copy has committed before the failing read.
		copied bool
	}{
		"shared unreadable at the copy's edit check is an error":     {watched: "local", point: beforeSettingsSnapshot, dependency: "shared"},
		"user unreadable at the copy's edit check is an error":       {watched: "local", point: beforeSettingsSnapshot, dependency: "user"},
		"shared unreadable at the copy's final check is an error":    {watched: "local", point: afterSettingsEdit, dependency: "shared"},
		"user unreadable at the copy's final check is an error":      {watched: "local", point: afterSettingsEdit, dependency: "user"},
		"local unreadable at the deletion's edit check is an error":  {watched: "shared", point: beforeSettingsSnapshot, dependency: "local", copied: true},
		"user unreadable at the deletion's edit check is an error":   {watched: "shared", point: beforeSettingsSnapshot, dependency: "user", copied: true},
		"local unreadable at the deletion's final check is an error": {watched: "shared", point: afterSettingsEdit, dependency: "local", copied: true},
		"user unreadable at the deletion's final check is an error":  {watched: "shared", point: afterSettingsEdit, dependency: "user", copied: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := wgTNewFixture(t, false)
			if !arTUnreadable(t, f.root) {
				t.Log("not decided on this system: a mode that forbids reading does not stop this process from reading, so no read can be made to fail")
				return
			}
			f.projectClaude.create(t, wgTShared, amTSharedDefault, 0o600)
			f.homeClaude.create(t, wgTUser, arTPersonalDoc, 0o600)
			roles := amTRoles(f)
			var before [3]amTState
			var watched, dep amTRole
			depIndex := -1
			for i, r := range roles {
				before[i] = r.state(t)
				if r.name == tt.watched {
					watched = r
				}
				if r.name == tt.dependency {
					dep, depIndex = r, i
				}
			}
			if depIndex < 0 {
				t.Fatalf("no role %q", tt.dependency)
			}
			restore := func() {}
			watch := &amTWatch{file: watched.dir.file(watched.entry), point: tt.point}
			watch.intervene = func(t *testing.T) {
				restore = arTDeny(t, dep.dir, dep.entry, dep.state(t))
			}
			f.store.observeSettingsWrite = watch.observer(t)

			var got EditResult
			err := wgTCall(t, func() (err error) {
				got, err = f.store.SetupWiring()
				return err
			})
			restore()
			t.Logf("SetupWiring() = %+v, %v; points reported: %+v", got, err, watch.seen)
			if watch.hits != 1 {
				t.Fatalf("point %d of %s was reported %d times; the row needs exactly one report to intervene at", tt.point, watch.file, watch.hits)
			}
			if !errors.Is(err, unix.EACCES) {
				t.Errorf("SetupWiring() error = %v; want an error wrapping EACCES from reading %s", err, dep.dir.file(dep.entry))
			}
			if tt.point == beforeSettingsSnapshot && arTEditedAfter(watch.seen, watch.file) {
				t.Errorf("an after-edit report was made for %s; the read at the edit check must fail before the edit produces bytes", watch.file)
			}
			if !tt.copied {
				amTSame(t, f, before, "local", "shared", "user")
				return
			}
			// The committed copy is retained when the shared cleanup fails; only its default URL is fixed.
			amTSame(t, f, before, "shared", "user")
			if l := roles[0].state(t); !l.Regular {
				t.Fatalf("local settings %s is %+v; want the retained copy", roles[0].dir.file(roles[0].entry), l)
			}
			env, _ := wgTDecode(t, roles[0].state(t).Data)["env"].(map[string]any)
			if diff := gocmp.Diff(any("http://127.0.0.1:49123"), env["ANTHROPIC_BASE_URL"]); diff != "" {
				t.Errorf("retained local copy's ANTHROPIC_BASE_URL (-want +got):\n%s", diff)
			}
		})
	}
}
