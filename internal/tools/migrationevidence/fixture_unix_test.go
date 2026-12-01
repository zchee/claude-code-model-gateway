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
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// rehEvTCeiling bounds the wait for one call of the unit under test. A call works on a few small files in a private
// temporary directory and returns in milliseconds; the ceiling leaves a margin of many seconds for a loaded venue. A
// call that has not returned by then fails its row. It is not a measurement of the unit.
const rehEvTCeiling = 20 * time.Second

// rehEvTReleaseBound bounds the wait after the ceiling, while the row keeps offering a writer to any FIFO it created.
// It bounds the row only: a call that still has not returned is abandoned, not contained, so an implementation that
// may block is never run against these rows.
const rehEvTReleaseBound = 5 * time.Second

// rehEvTReleaseTick is the interval between two offers of a writer during the release bound.
const rehEvTReleaseTick = 10 * time.Millisecond

// rehEvTOutputLimit bounds the read of a file that the unit wrote: the largest record the format allows, its line
// feed, and one byte that shows the bound was exceeded.
const rehEvTOutputLimit = 65536 + 2

// rehEvTEntry is what the fixture observes about one directory entry through a descriptor it holds.
type rehEvTEntry struct {
	Name  string
	Type  string
	Perm  uint32
	Nlink uint64
	Dev   uint64
	Ino   uint64
	UID   uint32
	Data  string
	Link  string
}

// rehEvTFixture is one private directory tree that a row creates, hands to the unit, and observes afterwards.
type rehEvTFixture struct {
	root     string
	evidence string
	target   string
	// known lists, per directory, the entries the fixture wrote itself and the largest byte count it reads from
	// each. Only these entries are ever opened or read; any other entry is observed by type and identity only.
	known   map[string]map[string]int
	release func() error
}

// rehEvTRoot returns a fresh private directory with no symbolic link in any component of its path, so that a reader
// that refuses links on its way to the candidates is not refused by the platform's temporary directory (on macOS the
// default one lies below the /var link).
func rehEvTRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve the temporary directory: %v", err)
	}
	return root
}

// rehEvTMkdir creates a directory that did not exist and gives it exactly mode.
func rehEvTMkdir(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("create directory: %v", err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("set directory mode: %v", err)
	}
}

// rehEvTCreate creates name in dir exclusively and without following a link, writes data and gives it exactly mode.
func rehEvTCreate(t *testing.T, dir, name string, data []byte, mode os.FileMode) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		t.Fatalf("write %s: %v", name, err)
	}
	if err := f.Chmod(mode); err != nil {
		_ = f.Close()
		t.Fatalf("set mode of %s: %v", name, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", name, err)
	}
}

// rehEvTNewFixture creates root/evidence with mode 0700 and the given candidates with mode 0600. The unit is handed
// the evidence directory unless a row changes the target.
func rehEvTNewFixture(t *testing.T, candidates map[string][]byte) *rehEvTFixture {
	t.Helper()
	root := rehEvTRoot(t)
	evidence := filepath.Join(root, "evidence")
	rehEvTMkdir(t, evidence, 0o700)
	fx := &rehEvTFixture{
		root:     root,
		evidence: evidence,
		target:   evidence,
		known:    map[string]map[string]int{root: {}, evidence: {}},
	}
	for _, name := range slices.Sorted(maps.Keys(candidates)) {
		rehEvTCreate(t, evidence, name, candidates[name], 0o600)
		fx.known[evidence][name] = len(candidates[name])
	}
	return fx
}

// watch adds a directory the fixture created to the set it observes, with the entries it wrote there.
func (fx *rehEvTFixture) watch(dir string, entries map[string]int) {
	if fx.known[dir] == nil {
		fx.known[dir] = map[string]int{}
	}
	maps.Copy(fx.known[dir], entries)
}

// rehEvTHeld is a directory descriptor the fixture opened before the call; every later observation of that
// directory goes through it, so a rename or replacement of the path by the unit cannot redirect the fixture.
type rehEvTHeld struct {
	path  string
	fd    int
	known map[string]int
}

// hold opens every watched directory without following a link in its last component, before the call.
func (fx *rehEvTFixture) hold(t *testing.T) []*rehEvTHeld {
	t.Helper()
	dirs := slices.Sorted(maps.Keys(fx.known))
	held := make([]*rehEvTHeld, 0, len(dirs))
	for _, dir := range dirs {
		fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("hold %s: %v", dir, err)
		}
		t.Cleanup(func() { _ = unix.Close(fd) })
		held = append(held, &rehEvTHeld{path: dir, fd: fd, known: fx.known[dir]})
	}
	return held
}

// rehEvTObserveAll observes every held directory.
func rehEvTObserveAll(t *testing.T, held []*rehEvTHeld) map[string][]rehEvTEntry {
	t.Helper()
	out := make(map[string][]rehEvTEntry, len(held))
	for _, h := range held {
		out[h.path] = h.observe(t)
	}
	return out
}

// observe lists the directory through a fresh descriptor opened relative to the held one and describes each entry.
// Any error other than a clean listing fails the observation: an entry that cannot be examined is not treated as
// absent.
func (h *rehEvTHeld) observe(t *testing.T) []rehEvTEntry {
	t.Helper()
	lfd, err := unix.Openat(h.fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("list %s: %v", h.path, err)
	}
	list := os.NewFile(uintptr(lfd), h.path)
	names, err := list.Readdirnames(-1)
	_ = list.Close()
	if err != nil {
		t.Fatalf("list %s: %v", h.path, err)
	}
	slices.Sort(names)
	entries := make([]rehEvTEntry, 0, len(names))
	for _, name := range names {
		entries = append(entries, h.entry(t, name))
	}
	return entries
}

func (h *rehEvTHeld) entry(t *testing.T, name string) rehEvTEntry {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstatat(h.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("examine %s in %s: %v", name, h.path, err)
	}
	e := rehEvTEntry{
		Name:  name,
		Type:  rehEvTType(uint32(st.Mode)),
		Perm:  uint32(st.Mode) & 0o7777,
		Nlink: uint64(st.Nlink),
		Dev:   uint64(st.Dev),
		Ino:   st.Ino,
		UID:   st.Uid,
	}
	limit, ok := h.known[name]
	if !ok {
		return e
	}
	switch e.Type {
	case "regular":
		e.Data = h.read(t, name, &st, limit)
	case "symlink":
		buf := make([]byte, limit+1)
		n, err := unix.Readlinkat(h.fd, name, buf)
		if err != nil {
			t.Fatalf("read link %s in %s: %v", name, h.path, err)
		}
		if n > limit {
			t.Fatalf("link %s in %s is longer than the %d bytes the fixture wrote", name, h.path, limit)
		}
		e.Link = string(buf[:n])
	}
	return e
}

// read opens a regular entry the fixture wrote, checks that the opened file is the examined one, and reads at most
// limit+1 bytes, so a file that grew is reported instead of read without bound.
func (h *rehEvTHeld) read(t *testing.T, name string, st *unix.Stat_t, limit int) string {
	t.Helper()
	fd, err := unix.Openat(h.fd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open %s in %s: %v", name, h.path, err)
	}
	defer func() { _ = unix.Close(fd) }()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		t.Fatalf("examine opened %s in %s: %v", name, h.path, err)
	}
	if rehEvTType(uint32(opened.Mode)) != "regular" || opened.Ino != st.Ino || opened.Dev != st.Dev {
		t.Fatalf("%s in %s changed between examination and open", name, h.path)
	}
	buf := make([]byte, 0, limit+1)
	chunk := make([]byte, limit+1)
	for len(buf) <= limit {
		n, err := unix.Read(fd, chunk[:limit+1-len(buf)])
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s in %s: %v", name, h.path, err)
		}
		if n == 0 {
			break
		}
		buf = append(buf, chunk[:n]...)
	}
	if len(buf) > limit {
		t.Fatalf("%s in %s is longer than the %d bytes expected there", name, h.path, limit)
	}
	return string(buf)
}

func rehEvTType(mode uint32) string {
	switch mode & unix.S_IFMT {
	case unix.S_IFREG:
		return "regular"
	case unix.S_IFDIR:
		return "directory"
	case unix.S_IFLNK:
		return "symlink"
	case unix.S_IFIFO:
		return "fifo"
	default:
		return "other"
	}
}

// rehEvTUnchanged fails the row when any observed directory differs from its observation before the call: an entry
// added (a status marker or a temporary file), removed, replaced, re-moded, re-linked or rewritten.
func rehEvTUnchanged(t *testing.T, before, after map[string][]rehEvTEntry) {
	t.Helper()
	if diff := gocmp.Diff(before, after); diff != "" {
		t.Errorf("the call changed the fixture's directories (-before +after):\n%s", diff)
	}
}

// rehEvTConsumeCreated removes createdName from after[dir] and returns it, then verifies that every remaining entry
// across all observed directories is unchanged except for the link count of dir in its parent (on file systems whose
// directory link count tracks its entries).
func rehEvTConsumeCreated(t *testing.T, before, after map[string][]rehEvTEntry, dir, createdName string) *rehEvTEntry {
	t.Helper()
	var created *rehEvTEntry
	rest := make([]rehEvTEntry, 0, len(after[dir]))
	for _, e := range after[dir] {
		if e.Name == createdName && created == nil {
			entry := e
			created = &entry
			continue
		}
		rest = append(rest, e)
	}
	parent, base := filepath.Dir(dir), filepath.Base(dir)
	normalize := func(obs map[string][]rehEvTEntry, stripped bool) map[string][]rehEvTEntry {
		out := make(map[string][]rehEvTEntry, len(obs))
		for path, entries := range obs {
			if stripped && path == dir {
				out[path] = rest
				continue
			}
			copied := slices.Clone(entries)
			if path == parent {
				for i := range copied {
					if copied[i].Name == base && copied[i].Type == "directory" {
						copied[i].Nlink = 0
					}
				}
			}
			out[path] = copied
		}
		return out
	}
	rehEvTUnchanged(t, normalize(before, false), normalize(after, true))
	return created
}

// rehEvTFIFORelease returns a function that offers one writer to the FIFO name in dir: it opens the FIFO for writing
// without blocking (which completes a reader's open that is waiting at that moment) and closes it at once, so the
// reader sees end of file. With no reader waiting the open fails with ENXIO, which is not an error: the offer is
// repeated until the call returns or the release bound ends. Any other failure is returned. It touches only the FIFO
// the fixture created.
func rehEvTFIFORelease(t *testing.T, dir, name string) func() error {
	t.Helper()
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("hold %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return func() error {
		w, err := unix.Openat(fd, name, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		switch {
		case errors.Is(err, unix.ENXIO):
			return nil
		case err != nil:
			return err
		}
		return unix.Close(w)
	}
}

// rehEvTCall is the result of one call of the unit under test.
type rehEvTCall struct {
	status   int
	panicked bool
	value    any
}

// rehEvTWithin runs call on its own goroutine and waits for it. A panic fails the row (the declarations panic until
// the unit exists). A call still running at the ceiling fails the row; the row then offers writers to its FIFO, if
// any, until the call returns or the release bound ends, and abandons a call that is still running. A result that
// is ready when the timer fires is used. When it returns false the call may still be running, so the caller must not
// read anything the call writes.
func rehEvTWithin(t *testing.T, what string, release func() error, call func() int) (int, bool) {
	t.Helper()
	done := make(chan rehEvTCall, 1)
	go func() {
		var r rehEvTCall
		defer func() {
			if v := recover(); v != nil {
				r = rehEvTCall{panicked: true, value: v}
			}
			done <- r
		}()
		r.status = call()
	}()
	timer := time.NewTimer(rehEvTCeiling)
	defer timer.Stop()
	var r rehEvTCall
	select {
	case r = <-done:
	case <-timer.C:
		select {
		case r = <-done:
		default:
			t.Errorf("%s did not return within %v", what, rehEvTCeiling)
			rehEvTRelease(t, what, release, done)
			return 0, false
		}
	}
	if r.panicked {
		t.Errorf("%s panicked: %v", what, r.value)
		return 0, false
	}
	return r.status, true
}

// rehEvTRelease offers writers through release every tick until done delivers or the release bound ends. A failed
// offer fails the row and stops further offers; a call that outlives the bound is reported and abandoned.
func rehEvTRelease(t *testing.T, what string, release func() error, done <-chan rehEvTCall) {
	t.Helper()
	bound := time.NewTimer(rehEvTReleaseBound)
	defer bound.Stop()
	tick := time.NewTicker(rehEvTReleaseTick)
	defer tick.Stop()
	for {
		if release != nil {
			if err := release(); err != nil {
				t.Errorf("offer a writer to the row's FIFO: %v", err)
				release = nil
			}
		}
		select {
		case <-done:
			return
		case <-bound.C:
			t.Errorf("%s had not returned %v after the ceiling; the call is abandoned", what, rehEvTReleaseBound)
			return
		case <-tick.C:
		}
	}
}

// rehEvTCheck runs the public check on the fixture's target with the fixture's held directories observed before and
// after, and returns the status. The row fails if any observed directory changed.
func rehEvTCheck(t *testing.T, fx *rehEvTFixture, revision string) (int, bool) {
	t.Helper()
	held := fx.hold(t)
	before := rehEvTObserveAll(t, held)
	status, ok := rehEvTWithin(t, "checkPublic", fx.release, func() int { return checkPublic(fx.target, revision) })
	rehEvTUnchanged(t, before, rehEvTObserveAll(t, held))
	return status, ok
}
