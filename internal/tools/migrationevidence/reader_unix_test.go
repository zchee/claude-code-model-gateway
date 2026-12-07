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
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// evidenceMoreTAjvPackage is the content of the staged Ajv package file in every row: small, and the same bytes
// wherever a row places them, so a reader that follows a link would return exactly what the control returns.
const evidenceMoreTAjvPackage = `{"name":"ajv","version":"8.20.0"}` + "\n"

// evidenceMoreTStage creates stage/legacy/node_modules below the fixture root as real private directories and returns
// the node_modules directory. Every directory is watched, so the row fails if the reader changes any of them.
func evidenceMoreTStage(t *testing.T, fx *rehEvTFixture) string {
	t.Helper()
	dir := fx.root
	for _, name := range []string{"stage", "legacy", "node_modules"} {
		next := filepath.Join(dir, name)
		rehEvTMkdir(t, next, 0o700)
		fx.watch(dir, nil)
		fx.watch(next, nil)
		dir = next
	}
	return dir
}

// evidenceMoreTPackageDir creates the ajv directory in parent with the package file holding the row's content, and
// returns the directory.
func evidenceMoreTPackageDir(t *testing.T, fx *rehEvTFixture, parent string) string {
	t.Helper()
	dir := filepath.Join(parent, "ajv")
	rehEvTMkdir(t, dir, 0o700)
	fx.watch(dir, nil)
	rehEvTCreate(t, dir, "package.json", []byte(evidenceMoreTAjvPackage), 0o600)
	fx.watch(dir, map[string]int{"package.json": len(evidenceMoreTAjvPackage)})
	return dir
}

// evidenceMoreTFIFODir creates the staged tree with a FIFO in place of the package file, checks through a descriptor
// of the ajv directory that the entry is the FIFO, and returns the directory. No writer is ever opened by name after
// the reader is called.
func evidenceMoreTFIFODir(t *testing.T, fx *rehEvTFixture) string {
	t.Helper()
	dir := filepath.Join(evidenceMoreTStage(t, fx), "ajv")
	rehEvTMkdir(t, dir, 0o700)
	fx.watch(dir, nil)
	if err := unix.Mkfifo(filepath.Join(dir, "package.json"), 0o600); err != nil {
		t.Fatalf("create FIFO: %v", err)
	}
	dfd := evidenceMoreTOpenDir(t, dir)
	var st unix.Stat_t
	if err := unix.Fstatat(dfd, "package.json", &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("examine the FIFO: %v", err)
	}
	if rehEvTType(uint32(st.Mode)) != "fifo" {
		t.Fatalf("package.json is %s, want the FIFO the fixture created", rehEvTType(uint32(st.Mode)))
	}
	return dir
}

// evidenceMoreTOpenDir opens a directory the fixture created, without following a link in its last component, and
// closes it when the row ends.
func evidenceMoreTOpenDir(t *testing.T, dir string) int {
	t.Helper()
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("hold %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return fd
}

// evidenceMoreTPreload fills the FIFO name in dir with data before the reader is called. Through a descriptor of dir
// it opens a reader end and then a writer end without blocking, checks that both are the examined FIFO, writes data
// in one write (shorter than the atomic pipe size every system guarantees) and closes the writer. The fixture's
// reader end stays open until the row ends, so the bytes stay in the FIFO, and no writer is left.
func evidenceMoreTPreload(t *testing.T, dir, name, data string) {
	t.Helper()
	dfd := evidenceMoreTOpenDir(t, dir)
	var st unix.Stat_t
	if err := unix.Fstatat(dfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("examine the FIFO: %v", err)
	}
	same := func(what string, fd int) {
		var opened unix.Stat_t
		if err := unix.Fstat(fd, &opened); err != nil {
			t.Fatalf("examine the FIFO's %s end: %v", what, err)
		}
		if rehEvTType(uint32(opened.Mode)) != "fifo" || opened.Dev != st.Dev || opened.Ino != st.Ino {
			t.Fatalf("the FIFO's %s end is not the examined FIFO", what)
		}
	}
	rfd, err := unix.Openat(dfd, name, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the FIFO's reader end: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(rfd) })
	same("reader", rfd)
	wfd, err := unix.Openat(dfd, name, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the FIFO's writer end: %v", err)
	}
	same("writer", wfd)
	n, err := unix.Write(wfd, []byte(data))
	if cerr := unix.Close(wfd); err == nil && cerr != nil {
		err = cerr
	}
	if err != nil || n != len(data) {
		t.Fatalf("preload the FIFO: wrote %d of %d bytes: %v", n, len(data), err)
	}
}

func TestStagedMeasurementReader(t *testing.T) {
	tests := map[string]struct {
		// arrange builds the staged tree below the fixture root and returns the path handed to the reader.
		arrange func(t *testing.T, fx *rehEvTFixture) string
		ok      bool
	}{
		// Catches a reader that refuses a correct staged file, for example one that requires private system
		// ancestors or reads a bound too small for the file. Every refusing row below differs from this one in one
		// entry only.
		"success: a regular file below real directories": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				dir := evidenceMoreTPackageDir(t, fx, evidenceMoreTStage(t, fx))
				return filepath.Join(dir, "package.json")
			},
			ok: true,
		},
		// Catches a reader that checks the final entry but resolves the path through a linked ancestor: the
		// node_modules component is a link to a real directory holding the same bytes.
		"error: an ancestor of the file is a symbolic link": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				modules := evidenceMoreTStage(t, fx)
				legacy := filepath.Dir(modules)
				if err := os.Remove(modules); err != nil {
					t.Fatal(err)
				}
				delete(fx.known, modules)
				realModules := filepath.Join(legacy, "modules-real")
				rehEvTMkdir(t, realModules, 0o700)
				fx.watch(realModules, nil)
				evidenceMoreTPackageDir(t, fx, realModules)
				if err := os.Symlink("modules-real", modules); err != nil {
					t.Fatal(err)
				}
				fx.watch(legacy, map[string]int{"node_modules": len("modules-real")})
				return filepath.Join(modules, "ajv", "package.json")
			},
		},
		// Catches a reader that opens the final entry with a following open: the package file is a link to a
		// regular file with the same bytes in the same directory.
		"error: the file is a symbolic link to a regular file": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				dir := filepath.Join(evidenceMoreTStage(t, fx), "ajv")
				rehEvTMkdir(t, dir, 0o700)
				rehEvTCreate(t, dir, "package-real.json", []byte(evidenceMoreTAjvPackage), 0o600)
				if err := os.Symlink("package-real.json", filepath.Join(dir, "package.json")); err != nil {
					t.Fatal(err)
				}
				fx.watch(dir, map[string]int{
					"package-real.json": len(evidenceMoreTAjvPackage),
					"package.json":      len("package-real.json"),
				})
				return filepath.Join(dir, "package.json")
			},
		},
		// Catches a reader that waits on a FIFO without a writer instead of refusing it promptly. Nothing releases it:
		// the row offers no writer, a reader still waiting at the ceiling fails the row and is abandoned, and a body
		// that blocks is never run against these rows.
		"error: the file is a FIFO without a writer": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				return filepath.Join(evidenceMoreTFIFODir(t, fx), "package.json")
			},
		},
		// Catches a reader that refuses a FIFO only because it reads as empty: this FIFO already holds the control's
		// bytes and has no writer left, so a nonblocking reader without a type check returns exactly what the control
		// returns.
		"error: the file is a FIFO holding the package bytes": {
			arrange: func(t *testing.T, fx *rehEvTFixture) string {
				dir := evidenceMoreTFIFODir(t, fx)
				evidenceMoreTPreload(t, dir, "package.json", evidenceMoreTAjvPackage)
				return filepath.Join(dir, "package.json")
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := rehEvTNewFixture(t, nil)
			path := tt.arrange(t, fx)
			held := fx.hold(t)
			before := rehEvTObserveAll(t, held)
			var (
				data []byte
				err  error
			)
			_, ok := rehEvTWithin(t, "evidenceMoreTReadStaged", fx.release, func() int {
				data, err = evidenceMoreTReadStaged(path)
				return 0
			})
			rehEvTUnchanged(t, before, rehEvTObserveAll(t, held))
			if !ok {
				// The helper has failed the row; a call that may still run is not read.
				return
			}
			if !tt.ok {
				if err == nil {
					t.Errorf("evidenceMoreTReadStaged returned %q and no error, want a refusal", data)
				}
				return
			}
			if err != nil {
				t.Fatalf("evidenceMoreTReadStaged: %v", err)
			}
			if diff := gocmp.Diff(evidenceMoreTAjvPackage, string(data)); diff != "" {
				t.Errorf("evidenceMoreTReadStaged bytes (-want +got):\n%s", diff)
			}
		})
	}
}

// evVerTLines is the byte reader rows' file: three complete records of nine bytes in all. The byte reader is checked
// on its own, so the records need not be candidate JSON.
const evVerTLines = "a\nbb\nccc\n"

// evVerTInterposed is a read operation for the bounded reader that hands every call to read(2), except that once,
// right before the call that finds the file's delivered byte count equal to at, it runs mutate. With earlyEOF set it
// instead answers that call and every later one with end of file, without touching the file. It counts what it
// delivered and records whether it acted, so a row can tell a fixture that never reached its edge from a reader that
// ignored it. When target is set, only reads of the file with that identity are counted or interposed; every other
// read passes through.
type evVerTInterposed struct {
	target    *rehEvPrivTIdentity
	at        int
	mutate    func() error
	earlyEOF  bool
	delivered int
	mutated   bool
	err       error
}

func (r *evVerTInterposed) read(fd int, p []byte) (int, error) {
	if r.target != nil {
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil || (rehEvPrivTIdentity{Dev: uint64(st.Dev), Ino: st.Ino}) != *r.target {
			return unix.Read(fd, p)
		}
	}
	if r.delivered >= r.at && (r.earlyEOF || r.mutate != nil) {
		if r.earlyEOF {
			r.mutated = true
			return 0, nil
		}
		if !r.mutated {
			r.mutated = true
			r.err = r.mutate()
		}
	}
	if r.earlyEOF && r.delivered < r.at {
		// The early end of file comes after exactly at bytes, so the delivered prefix ends where the row put it.
		p = p[:min(len(p), r.at-r.delivered)]
	}
	n, err := unix.Read(fd, p)
	if n > 0 {
		r.delivered += n
	}
	return n, err
}

// evVerTNameLookup is a name lookup for the bounded reader that answers from fstatat(2), except that for the name
// faulted it reports the inode one above the real one: the name then seems to name another file while the opened
// file and the directory stay as they are. It counts the lookups of each name.
type evVerTNameLookup struct {
	faulted string
	calls   map[string]int
}

func (l *evVerTNameLookup) nameID(dirfd int, name string) (dev, ino uint64, err error) {
	if l.calls == nil {
		l.calls = map[string]int{}
	}
	l.calls[name]++
	var st unix.Stat_t
	if err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return 0, 0, err
	}
	if name == l.faulted {
		return uint64(st.Dev), st.Ino + 1, nil
	}
	return uint64(st.Dev), st.Ino, nil
}

// evVerTIdentity returns the device and inode of path without following a link.
func evVerTIdentity(t *testing.T, path string) rehEvPrivTIdentity {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatalf("examine %s: %v", path, err)
	}
	return rehEvPrivTIdentity{Dev: uint64(st.Dev), Ino: st.Ino}
}

// evVerTOverwriteAged replaces the byte at offset 0 of path with b through a write that keeps the length, then sets
// the file's times to rehEvPrivTOldTime, so its modification time differs from the one it was opened with whatever
// the resolution of the file system's clock.
func evVerTOverwriteAged(path string, b byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if _, err := f.WriteAt([]byte{b}, 0); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	ts := unix.NsecToTimespec(rehEvPrivTOldTime.UnixNano())
	return unix.UtimesNanoAt(unix.AT_FDCWD, path, []unix.Timespec{ts, ts}, unix.AT_SYMLINK_NOFOLLOW)
}

// evVerTReplaceWithCopy writes a copy of data in scratch with mode 0600, pins the copy's identity in pinned, and only
// then moves it over path.
func evVerTReplaceWithCopy(path, scratch string, data []byte, pinned *rehEvPrivTIdentity) error {
	copied := filepath.Join(scratch, "copy")
	if err := os.WriteFile(copied, data, 0o600); err != nil {
		return err
	}
	if err := os.Chmod(copied, 0o600); err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Lstat(copied, &st); err != nil {
		return err
	}
	*pinned = rehEvPrivTIdentity{Dev: uint64(st.Dev), Ino: st.Ino}
	return os.Rename(copied, path)
}

func TestCandidateLineReaderBounds(t *testing.T) {
	const name = "cases.jsonl"
	tests := map[string]struct {
		content string
		// bytes and rows are the bounds of the file; zero keeps the production bound.
		bytes int64
		rows  int
		// at, mutate and earlyEOF interpose on the read (see evVerTInterposed). mutate gets the file's path, a scratch
		// directory on the same file system and the identity the row pins for a replacement.
		at       int
		mutate   func(path, scratch string, pinned *rehEvPrivTIdentity) error
		earlyEOF bool
		// nameFault makes the name lookup report another inode for the file's name.
		nameFault bool
		// replaced is whether the path names the pinned replacement after the call; otherwise the opened file.
		replaced  bool
		wantLines []string
		wantErr   bool
	}{
		// Catches a reader whose bounds are off by one: the file holds exactly as many bytes and lines as allowed.
		"success: complete lines at the byte bound and the row bound": {
			content: evVerTLines, bytes: 9, rows: 3,
			wantLines: []string{"a", "bb", "ccc"},
		},
		// Catches a reader whose only cap on a file's total is the size it had when it was opened.
		"error: one byte over the byte bound": {content: evVerTLines, bytes: 8, rows: 3, wantErr: true},
		// Catches a reader that bounds only the length of a line, not the number of lines.
		"error: one row over the row bound": {content: evVerTLines, bytes: 9, rows: 2, wantErr: true},
		// Catches a reader that delivers a final record without its line feed.
		"error: a final line without its line feed": {content: "a\nbb\nccc", bytes: 8, rows: 3, wantErr: true},
		// The control of the interposed rows: the read is interposed at the end of the file and the name lookup is
		// counted, but nothing changes.
		"success: an interposed read that changes nothing": {
			content: evVerTLines, at: 9,
			mutate:    func(string, string, *rehEvPrivTIdentity) error { return nil },
			wantLines: []string{"a", "bb", "ccc"},
		},
		// Catches a reader that accepts fewer bytes than the file held when it was opened: the opened file is cut to
		// its first two complete lines before the first read.
		"error: the opened file shrinks before it is read": {
			content: evVerTLines, at: 0,
			mutate:  func(path, _ string, _ *rehEvPrivTIdentity) error { return os.Truncate(path, 5) },
			wantErr: true,
		},
		// Catches a reader that does not count the bytes it was given: the read reports end of file after the first
		// two complete lines while the file, its metadata and its name stay as they were.
		"error: the read ends early after a complete prefix": {
			content: evVerTLines, at: 5, earlyEOF: true,
			wantErr: true,
		},
		// Catches a reader without a check after the read: every byte was delivered, then the opened file's mode
		// changes before the read that finds its end.
		"error: the opened file's mode changes during the read": {
			content: evVerTLines, at: 9,
			mutate:  func(path, _ string, _ *rehEvPrivTIdentity) error { return os.Chmod(path, 0o640) },
			wantErr: true,
		},
		// Catches a reader that compares the opened file's size, mode and links but not its times: every byte was
		// delivered, then one byte changes in place, keeping the length, and the modification time is set to a pinned
		// old time.
		"error: a same-length change with a new modification time during the read": {
			content: evVerTLines, at: 9,
			mutate:  func(path, _ string, _ *rehEvPrivTIdentity) error { return evVerTOverwriteAged(path, 'z') },
			wantErr: true,
		},
		// Catches a reader that checks the opened file but not the name it was opened by: every byte was delivered,
		// then a copy with the same bytes and mode, pinned before it is moved, replaces the name.
		"error: the name is replaced during the read": {
			content: evVerTLines, at: 9,
			mutate: func(path, scratch string, pinned *rehEvPrivTIdentity) error {
				return evVerTReplaceWithCopy(path, scratch, []byte(evVerTLines), pinned)
			},
			replaced: true,
			wantErr:  true,
		},
		// Catches a reader that checks the opened file but not the name, in isolation: the file and the directory do
		// not change, and only the name lookup reports another inode.
		"error: the name lookup reports another file after a stable read": {
			content: evVerTLines, nameFault: true,
			wantErr: true,
		},
	}
	for leaf, tt := range tests {
		t.Run(leaf, func(t *testing.T) {
			dir := filepath.Join(rehEvTRoot(t), "evidence")
			rehEvTMkdir(t, dir, 0o700)
			rehEvTCreate(t, dir, name, []byte(tt.content), 0o600)
			path := filepath.Join(dir, name)
			scratch := rehEvTRoot(t)
			opened := evVerTIdentity(t, path)
			dirfd := evidenceMoreTOpenDir(t, dir)

			bounds := defaultCandidateReadBounds()
			if tt.bytes != 0 {
				bounds.fileBytes = tt.bytes
			}
			if tt.rows != 0 {
				bounds.fileRows = tt.rows
			}
			var pinned rehEvPrivTIdentity
			r := &evVerTInterposed{at: tt.at, earlyEOF: tt.earlyEOF}
			if tt.mutate != nil {
				r.mutate = func() error { return tt.mutate(path, scratch, &pinned) }
			}
			bounds.read = r.read
			lookup := &evVerTNameLookup{}
			if tt.nameFault {
				lookup.faulted = name
			}
			bounds.nameID = lookup.nameID

			var lines []string
			var err error
			disarm := rehEvPrivTArm()
			returned := rehEvPrivTRecover(t, "readCandidateBounded", func() {
				err = readCandidateBounded(dirfd, name, bounds, func(_ string, _ int, data []byte) error {
					lines = append(lines, string(data))
					return nil
				})
			})
			disarm()
			if !returned {
				return
			}
			if (tt.mutate != nil || tt.earlyEOF) && (!r.mutated || r.err != nil) {
				t.Fatalf("fixture fault: the interposed read acted %t at %d delivered bytes (err %v); the reader "+
					"delivered %d bytes", r.mutated, tt.at, r.err, r.delivered)
			}
			want := opened
			if tt.replaced {
				want = pinned
			}
			if got := evVerTIdentity(t, path); got != want {
				t.Fatalf("fixture fault: %s names %+v after the call, want %+v", name, got, want)
			}
			if tt.wantErr {
				if err == nil {
					t.Errorf("readCandidateBounded delivered %q and returned nil, want a refusal", lines)
				}
				return
			}
			if err != nil {
				t.Fatalf("readCandidateBounded = %v, want nil (delivered %q)", err, lines)
			}
			if diff := gocmp.Diff(tt.wantLines, lines); diff != "" {
				t.Errorf("delivered lines (-want +got):\n%s", diff)
			}
		})
	}
}
