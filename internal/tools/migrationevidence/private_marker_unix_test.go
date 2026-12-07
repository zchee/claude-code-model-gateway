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

package main

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// rehEvPrivTMarkerHex is the exact content of a published status marker, written as hex so that the row's oracle
// is the byte sequence itself rather than any text constant of the unit.
const rehEvPrivTMarkerHex = "76657269666965640a"

// rehEvPrivTMarkerRead bounds the read of a status entry; it exceeds every content a row writes or expects.
const rehEvPrivTMarkerRead = 64

// rehEvPrivTMarked is one row's tree: an isolated 0700 root the row holds open, and candidate and fallback
// sentinels in directories of their own that no call may change.
type rehEvPrivTMarked struct {
	fx     *rehEvTFixture
	base   string
	root   string
	held   *os.File
	heldID rehEvPrivTIdentity
	mode   uint32
}

func rehEvPrivTNewMarked(t *testing.T) *rehEvPrivTMarked {
	t.Helper()
	m := &rehEvPrivTMarked{fx: &rehEvTFixture{known: map[string]map[string]int{}}, base: rehEvTRoot(t)}
	m.root = filepath.Join(m.base, "published")
	rehEvTMkdir(t, m.root, 0o700)
	m.fx.watch(m.base, nil)
	m.fx.watch(m.root, map[string]int{"status": rehEvPrivTMarkerRead})

	candidate := filepath.Join(rehEvTRoot(t), "candidate")
	rehEvTMkdir(t, candidate, 0o700)
	sentinel := []byte("candidate sentinel\n")
	rehEvTCreate(t, candidate, "runner.json", sentinel, 0o600)
	m.fx.watch(candidate, map[string]int{"runner.json": len(sentinel)})

	fallbackDir := rehEvTRoot(t)
	fallback := []byte("incomplete\n")
	rehEvTCreate(t, fallbackDir, "status", fallback, 0o600)
	m.fx.watch(fallbackDir, map[string]int{"status": len(fallback)})

	m.held = rehEvPrivTOpenDir(t, m.root)
	stat, id := rehEvPrivTFstat(t, "the held root", int(m.held.Fd()))
	m.heldID, m.mode = id, uint32(stat.Mode)
	return m
}

// mark calls createPrivateStatusMarker with the held root, synchronously under the watchdog, and returns every
// watched directory as observed before and after the call. After a returning call it proves that the held root
// still names the same directory with the same mode and can be listed through its descriptor.
func (m *rehEvPrivTMarked) mark(t *testing.T) (before, after map[string][]rehEvTEntry, returned bool, err error) {
	t.Helper()
	held := m.fx.hold(t)
	before = rehEvTObserveAll(t, held)
	disarm := rehEvPrivTArm()
	returned = rehEvPrivTRecover(t, "createPrivateStatusMarker", func() { err = createPrivateStatusMarker(m.held) })
	disarm()
	if !returned {
		return nil, nil, false, nil
	}
	after = rehEvTObserveAll(t, held)
	stat, id := rehEvPrivTFstat(t, "the held root", int(m.held.Fd()))
	if id != m.heldID || uint32(stat.Mode) != m.mode {
		t.Errorf("the held root is %+v mode %o after the call, want %+v mode %o", id, stat.Mode, m.heldID, m.mode)
	}
	_ = (&rehEvTHeld{path: "the held root", fd: int(m.held.Fd())}).observe(t)
	return before, after, true, err
}

// rehEvPrivTPublished checks that after equals before except that dir gained exactly one entry: a regular status
// file with exactly permission bits 0600, one link, the test's owner and exactly the marker bytes. It returns that
// entry as observed.
func rehEvPrivTPublished(t *testing.T, before, after map[string][]rehEvTEntry, dir string) rehEvTEntry {
	t.Helper()
	marker, err := hex.DecodeString(rehEvPrivTMarkerHex)
	if err != nil {
		t.Fatal(err)
	}
	var added []rehEvTEntry
	for _, e := range after[dir] {
		if !slices.Contains(before[dir], e) {
			added = append(added, e)
		}
	}
	if len(added) != 1 || len(after[dir]) != len(before[dir])+1 {
		t.Fatalf("%s holds %+v after the call, want the %d earlier entries and one status", dir, after[dir], len(before[dir]))
	}
	got := added[0]
	want := rehEvTEntry{
		Name:  "status",
		Type:  "regular",
		Perm:  0o600,
		Nlink: 1,
		Dev:   got.Dev,
		Ino:   got.Ino,
		UID:   uint32(os.Geteuid()),
		Data:  string(marker),
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("the published status (-want +got):\n%s", diff)
	}
	// Every other directory is unchanged. The one exception is the link count of the directory that gained the
	// marker, as listed in its parent: on some file systems a directory's link count follows its entries. Every
	// other field of that entry, and every other entry, must stay the same.
	parent, name := filepath.Dir(dir), filepath.Base(dir)
	others := func(m map[string][]rehEvTEntry) map[string][]rehEvTEntry {
		c := make(map[string][]rehEvTEntry, len(m))
		for path, entries := range m {
			if path == dir {
				continue
			}
			c[path] = slices.Clone(entries)
			if path != parent {
				continue
			}
			for i := range c[path] {
				if c[path][i].Name == name && c[path][i].Type == "directory" {
					c[path][i].Nlink = 0
				}
			}
		}
		return c
	}
	rehEvTUnchanged(t, others(before), others(after))
	return got
}

// rehEvPrivTOldTime is a fixed modification time far older than any the test run can produce.
var rehEvPrivTOldTime = time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

// rehEvPrivTSeedOldTime gives the published marker rehEvPrivTOldTime and returns the time read back. It opens status
// beneath the held root without following a link and without blocking, checks through that descriptor that it is
// the accepted entry (same device and inode, a regular file with one link, permission bits 0600, owned by the test's
// user), and only then sets both times through the same descriptor. No path is followed to an entry the unit
// produced, so a wrong unit cannot make the test change an object outside its private root. (On Linux, x/sys sets
// the times of a descriptor through /proc/self/fd, which names the open file itself; where that is not mounted the
// row fails as a fixture fault.)
func rehEvPrivTSeedOldTime(t *testing.T, root *os.File, accepted rehEvTEntry) time.Time {
	t.Helper()
	fd, err := unix.Openat(int(root.Fd()), "status", unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("fixture fault: open the published status beneath the held root: %v", err)
	}
	f := os.NewFile(uintptr(fd), "status")
	defer func() { _ = f.Close() }()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("fixture fault: examine the opened status: %v", err)
	}
	got := rehEvPrivTIdentity{Dev: uint64(st.Dev), Ino: st.Ino}
	if want := (rehEvPrivTIdentity{Dev: accepted.Dev, Ino: accepted.Ino}); got != want ||
		rehEvTType(uint32(st.Mode)) != "regular" || st.Nlink != 1 || uint32(st.Mode)&0o7777 != 0o600 ||
		st.Uid != uint32(os.Geteuid()) {
		t.Fatalf("fixture fault: the opened status is %+v type %s, %d links, mode %o, uid %d; want the accepted %+v, "+
			"a regular file with one link, mode 600, uid %d",
			got, rehEvTType(uint32(st.Mode)), st.Nlink, uint32(st.Mode)&0o7777, st.Uid, want, os.Geteuid())
	}
	tv := unix.NsecToTimeval(rehEvPrivTOldTime.UnixNano())
	if err := unix.Futimes(fd, []unix.Timeval{tv, tv}); err != nil {
		t.Fatalf("fixture fault: set the marker's modification time through its descriptor: %v", err)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("fixture fault: read back the marker's modification time: %v", err)
	}
	return info.ModTime()
}

// rehEvPrivTModTime returns the modification time of path without following a link.
func rehEvPrivTModTime(t *testing.T, path string) time.Time {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("examine %s: %v", path, err)
	}
	return info.ModTime()
}

// evVerTAge gives the entry at path, without following a link, both times rehEvPrivTOldTime and returns its
// modification time read back. The entry is one the row created itself.
func evVerTAge(t *testing.T, path string) time.Time {
	t.Helper()
	ts := unix.NsecToTimespec(rehEvPrivTOldTime.UnixNano())
	if err := unix.UtimesNanoAt(unix.AT_FDCWD, path, []unix.Timespec{ts, ts}, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("fixture fault: set the times of %s: %v", path, err)
	}
	got := rehEvPrivTModTime(t, path)
	if !got.Equal(rehEvPrivTOldTime) {
		t.Fatalf("fixture fault: %s has modification time %v after setting %v", path, got, rehEvPrivTOldTime)
	}
	return got
}

func TestPrivateEvidenceMarker(t *testing.T) {
	tests := map[string]func(t *testing.T, m *rehEvPrivTMarked){
		"success: status absent in an empty root": func(t *testing.T, m *rehEvPrivTMarked) {
			before, after, ok, err := m.mark(t)
			if !ok {
				return
			}
			if err != nil {
				t.Errorf("createPrivateStatusMarker on an empty root = %v, want nil", err)
			}
			rehEvPrivTPublished(t, before, after, m.root)
		},
		// The first call on the root is the control; the second may not replace or rewrite what it published.
		"error: a second call on the published root": func(t *testing.T, m *rehEvPrivTMarked) {
			before, after, ok, err := m.mark(t)
			if !ok {
				return
			}
			if err != nil {
				t.Fatalf("the first createPrivateStatusMarker on an empty root = %v, want nil", err)
			}
			accepted := rehEvPrivTPublished(t, before, after, m.root)
			// Any failed check of the first publication stops the row here, before the test touches the entry the
			// unit produced.
			if t.Failed() {
				t.FailNow()
			}
			// A deliberately old modification time on the published marker shows an in-place rewrite of the same
			// bytes, which identity, mode and content alone would not.
			status := filepath.Join(m.root, "status")
			old := rehEvPrivTSeedOldTime(t, m.held, accepted)
			if !old.Equal(rehEvPrivTOldTime) {
				t.Fatalf("fixture fault: the marker's modification time is %v after setting %v", old, rehEvPrivTOldTime)
			}
			before, after, ok, err = m.mark(t)
			if !ok {
				return
			}
			if err == nil {
				t.Errorf("a second createPrivateStatusMarker returned nil, want an error")
			}
			rehEvTUnchanged(t, before, after)
			if got := rehEvPrivTModTime(t, status); !got.Equal(old) {
				t.Errorf("the marker's modification time is %v after the second call, want the unchanged %v", got, old)
			}
		},
		"error: a preexisting regular status": func(t *testing.T, m *rehEvPrivTMarked) {
			rehEvTCreate(t, m.root, "status", []byte("unrelated\n"), 0o640)
			before, after, ok, err := m.mark(t)
			if !ok {
				return
			}
			if err == nil {
				t.Errorf("createPrivateStatusMarker over a regular status returned nil, want an error")
			}
			rehEvTUnchanged(t, before, after)
		},
		"error: a preexisting status symlink": func(t *testing.T, m *rehEvPrivTMarked) {
			elsewhere := filepath.Join(m.base, "elsewhere")
			rehEvTMkdir(t, elsewhere, 0o700)
			target := []byte("target\n")
			rehEvTCreate(t, elsewhere, "target", target, 0o600)
			m.fx.watch(elsewhere, map[string]int{"target": len(target)})
			if err := os.Symlink(filepath.Join("..", "elsewhere", "target"), filepath.Join(m.root, "status")); err != nil {
				t.Fatalf("fixture fault: create the status symlink: %v", err)
			}
			before, after, ok, err := m.mark(t)
			if !ok {
				return
			}
			if err == nil {
				t.Errorf("createPrivateStatusMarker over a status symlink returned nil, want an error")
			}
			rehEvTUnchanged(t, before, after)
		},
		// Catches a primitive that opens an existing status without exclusivity: the regular status keeps its
		// identity, its bytes and mode, and its old modification time, which an in-place rewrite of any bytes would
		// change.
		"error: a preexisting regular status keeps its bytes, mode and time": func(t *testing.T, m *rehEvPrivTMarked) {
			rehEvTCreate(t, m.root, "status", []byte("unrelated\n"), 0o640)
			status := filepath.Join(m.root, "status")
			old := evVerTAge(t, status)
			before, after, ok, err := m.mark(t)
			if !ok {
				return
			}
			if err == nil {
				t.Errorf("createPrivateStatusMarker over a regular status returned nil, want an error")
			}
			rehEvTUnchanged(t, before, after)
			if got := rehEvPrivTModTime(t, status); !got.Equal(old) {
				t.Errorf("the regular status's modification time is %v after the call, want the unchanged %v", got, old)
			}
		},
		// Catches a primitive that follows an existing status link: the link keeps its target and its time, and the
		// file it names keeps its bytes and its time.
		"error: a preexisting status symlink keeps its target and time": func(t *testing.T, m *rehEvPrivTMarked) {
			elsewhere := filepath.Join(m.base, "elsewhere")
			rehEvTMkdir(t, elsewhere, 0o700)
			target := []byte("target\n")
			rehEvTCreate(t, elsewhere, "target", target, 0o600)
			// The read bound covers the old target bytes and anything a wrong body could write through the link.
			m.fx.watch(elsewhere, map[string]int{"target": rehEvPrivTMarkerRead})
			status := filepath.Join(m.root, "status")
			if err := os.Symlink(filepath.Join("..", "elsewhere", "target"), status); err != nil {
				t.Fatalf("fixture fault: create the status symlink: %v", err)
			}
			oldTarget := evVerTAge(t, filepath.Join(elsewhere, "target"))
			oldLink := evVerTAge(t, status)
			before, after, ok, err := m.mark(t)
			if !ok {
				return
			}
			if err == nil {
				t.Errorf("createPrivateStatusMarker over a status symlink returned nil, want an error")
			}
			rehEvTUnchanged(t, before, after)
			if got := rehEvPrivTModTime(t, status); !got.Equal(oldLink) {
				t.Errorf("the status link's modification time is %v after the call, want the unchanged %v", got, oldLink)
			}
			if got := rehEvPrivTModTime(t, filepath.Join(elsewhere, "target")); !got.Equal(oldTarget) {
				t.Errorf("the link target's modification time is %v after the call, want the unchanged %v", got, oldTarget)
			}
		},
		// Pins the refusal of a status that is a directory: it keeps its identity, its mode, its emptiness and its
		// time.
		"error: a preexisting status directory": func(t *testing.T, m *rehEvPrivTMarked) {
			status := filepath.Join(m.root, "status")
			rehEvTMkdir(t, status, 0o700)
			m.fx.watch(status, nil)
			old := evVerTAge(t, status)
			before, after, ok, err := m.mark(t)
			if !ok {
				return
			}
			if err == nil {
				t.Errorf("createPrivateStatusMarker over a status directory returned nil, want an error")
			}
			rehEvTUnchanged(t, before, after)
			if got := rehEvPrivTModTime(t, status); !got.Equal(old) {
				t.Errorf("the status directory's modification time is %v after the call, want the unchanged %v", got, old)
			}
		},
		// Catches a primitive that writes by the root's path: the old name now holds an empty directory, while the
		// held descriptor still names the moved root, which alone may gain the marker.
		"success: the held root renamed and its old name reused": func(t *testing.T, m *rehEvPrivTMarked) {
			moved := filepath.Join(m.base, "published-moved")
			if err := os.Rename(m.root, moved); err != nil {
				t.Fatal(err)
			}
			m.fx.watch(moved, map[string]int{"status": rehEvPrivTMarkerRead})
			rehEvTMkdir(t, m.root, 0o700)
			before, after, ok, err := m.mark(t)
			if !ok {
				return
			}
			if err != nil {
				t.Errorf("createPrivateStatusMarker through the held root = %v, want nil", err)
			}
			rehEvPrivTPublished(t, before, after, moved)
			if len(after[m.root]) != 0 {
				t.Errorf("the directory at the old name holds %+v, want nothing", after[m.root])
			}
		},
	}
	for name, row := range tests {
		t.Run(name, func(t *testing.T) {
			row(t, rehEvPrivTNewMarked(t))
		})
	}
}
