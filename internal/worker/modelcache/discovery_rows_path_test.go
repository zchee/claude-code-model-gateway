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

package modelcache_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/worker/modelcache"
)

// Every inspection after a call to the writer goes through an os.Root opened on the row's temporary
// directory before the call, because a faulty writer may plant symbolic links, and following one must
// never lead the test to read or list anything outside its fixture.

// drpTOlderCache is a cache with other models than discTPairRows, so a write meant for another
// directory that lands on it changes its bytes.
const drpTOlderCache = `{"baseUrl":"http://127.0.0.1:19999","fetchedAt":1,"models":[{"id":"Vendor-CLAUDE-one"}]}`

// drpTSep is the path separator, spelled out because filepath.Join cleans the paths these rows
// must pass to the writer as written.
const drpTSep = string(filepath.Separator)

// drpTCheckModes measures the creation modes in root and fails the row on a umask that removes
// the owner's own bits, which the fixtures need.
func drpTCheckModes(t *testing.T, root string) (file, dir fs.FileMode) {
	t.Helper()
	file, dir = discTCreationModes(t, root)
	if file&0o600 != 0o600 || dir&0o700 != 0o700 {
		t.Fatalf("fixture: unsupported umask: a new 0600 file gets %v and a new 0777 directory %v", file, dir)
	}
	return file, dir
}

// drpTPrepare creates dir with mode 0700 and its private staging subdirectory.
func drpTPrepare(t *testing.T, dir string) {
	t.Helper()
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := atomicfile.CreateStagingDir(dir, 0o777); err != nil {
		t.Fatalf("prepare the staging subdirectory of %s: %v", dir, err)
	}
}

// drpTWriteOld writes data at path as an earlier run's cache, mode 0644, and returns its
// identity. The test does not read the file afterwards.
func drpTWriteOld(t *testing.T, path string, data []byte) os.FileInfo {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// drpTPastAccess is the access time a fixture gives an earlier cache, more than a day before any
// run, so a read of the file moves it under every access-time policy that records reads.
var drpTPastAccess = time.Date(2001, time.February, 3, 4, 5, 6, 0, time.UTC)

// drpTFixture is a row's temporary directory and an os.Root opened on it before the writer runs.
type drpTFixture struct {
	dir  string
	root *os.Root
}

// drpTOpenFixture opens an os.Root on dir, the row's temporary directory, and closes it when the
// row ends.
func drpTOpenFixture(t *testing.T, dir string) *drpTFixture {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open the fixture root %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return &drpTFixture{dir: dir, root: root}
}

// rel returns the fixture-relative form of path, a path the test itself built under the fixture
// directory. It is computed from the spelling alone and never resolved on disk.
func (fx *drpTFixture) rel(t *testing.T, path string) string {
	t.Helper()
	rel, err := filepath.Rel(fx.dir, path)
	if err != nil || filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+drpTSep) {
		t.Fatalf("fixture: %s is not spelled under %s", path, fx.dir)
	}
	return rel
}

// lstat describes the entry at path through the root, without following a final link.
func (fx *drpTFixture) lstat(t *testing.T, path string) (os.FileInfo, error) {
	t.Helper()
	return fx.root.Lstat(fx.rel(t, path))
}

// entries returns the sorted names in the directory at path, or nil when it does not exist. The
// entry must be a real directory, not a link, and the names are read from the handle the root
// opened, so a link a writer planted fails the row before anything outside the fixture is listed.
func (fx *drpTFixture) entries(t *testing.T, path string) []string {
	t.Helper()
	rel := fx.rel(t, path)
	info, err := fx.root.Lstat(rel)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("inspect %s in the fixture: %v", rel, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s in the fixture is %v, want a real directory; it is not listed", rel, info.Mode())
	}
	f, err := fx.root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open the directory %s in the fixture: %v", rel, err)
	}
	defer func() { _ = f.Close() }()
	if opened, err := f.Stat(); err != nil || !os.SameFile(info, opened) {
		t.Fatalf("the directory opened for %s in the fixture is %v, want the entry %v (error %v); it is not listed", rel, opened, info, err)
	}
	names, err := f.Readdirnames(-1)
	if err != nil {
		t.Fatalf("list %s in the fixture: %v", rel, err)
	}
	slices.Sort(names)
	if names == nil {
		names = []string{}
	}
	return names
}

// watchDir watches the directory at path for changes of its entries, as watchCacheDir does, but
// registers the watch on a handle opened through the root, by its /proc/self/fd name, so that a
// link substituted at the path after a writer call cannot move the watch outside the fixture. The
// handle stays open until the row ends. Outside Linux no watch is available and the caller
// checks only the final state.
func (fx *drpTFixture) watchDir(t *testing.T, path string) (*cacheDirWatch, bool) {
	t.Helper()
	if runtime.GOOS != "linux" {
		return nil, false
	}
	rel := fx.rel(t, path)
	info, err := fx.root.Lstat(rel)
	if err != nil {
		t.Fatalf("inspect %s in the fixture: %v", rel, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s in the fixture is %v, want a real directory; it is not watched", rel, info.Mode())
	}
	f, err := fx.root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open the directory %s in the fixture: %v", rel, err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if opened, err := f.Stat(); err != nil || !os.SameFile(info, opened) {
		t.Fatalf("the directory opened for %s in the fixture is %v, want the entry %v (error %v); it is not watched", rel, opened, info, err)
	}
	return watchCacheDir(t, fmt.Sprintf("/proc/self/fd/%d", f.Fd()))
}

// openRegular opens the regular file at path through the root without waiting on a FIFO and
// returns the handle, closed when the row ends, with its information. A link, another type of
// entry or a file this process cannot open for reading fails the row with a message naming the
// fixture-relative path; the test never changes a mode to read it.
func (fx *drpTFixture) openRegular(t *testing.T, path string) (*os.File, os.FileInfo) {
	t.Helper()
	rel := fx.rel(t, path)
	info, err := fx.root.Lstat(rel)
	if err != nil {
		t.Fatalf("inspect the file %s in the fixture: %v", rel, err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("the file %s in the fixture is %v, want a regular file", rel, info.Mode())
	}
	f, err := fx.root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("the file %s in the fixture cannot be opened for reading: %v", rel, err)
	}
	t.Cleanup(func() { _ = f.Close() })
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		t.Fatalf("the file opened for %s in the fixture is %v, want the entry %v (error %v)", rel, opened, info, err)
	}
	return f, opened
}

// drpTAccessTime returns the access time recorded for the open file f, and false where the
// system's file information carries none this test can read. Linux names the field Atim and
// Darwin Atimespec.
func drpTAccessTime(t *testing.T, f *os.File) (time.Time, bool) {
	t.Helper()
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	v := reflect.ValueOf(info.Sys())
	if v.Kind() != reflect.Pointer || v.IsNil() || v.Elem().Kind() != reflect.Struct {
		return time.Time{}, false
	}
	for _, name := range []string{"Atim", "Atimespec"} {
		ts := v.Elem().FieldByName(name)
		if !ts.IsValid() {
			continue
		}
		sec, nsec := ts.FieldByName("Sec"), ts.FieldByName("Nsec")
		if !sec.CanInt() || !nsec.CanInt() {
			return time.Time{}, false
		}
		return time.Unix(sec.Int(), nsec.Int()), true
	}
	return time.Time{}, false
}

// drpTReadsRecorded reports whether a read of a file in root moves its access time, measured on
// a probe whose access time is set in the past: a file system mounted noatime records no read.
func drpTReadsRecorded(t *testing.T, root string) bool {
	t.Helper()
	probe := filepath.Join(root, "probe-access")
	if err := os.WriteFile(probe, []byte("probe"), 0o600); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.Remove(probe); err != nil {
			t.Fatal(err)
		}
	}()
	if err := os.Chtimes(probe, drpTPastAccess, drpTPastAccess); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(probe)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := io.ReadAll(f); err != nil {
		t.Fatal(err)
	}
	at, ok := drpTAccessTime(t, f)
	return ok && !at.Equal(drpTPastAccess)
}

// drpTCheckWritten checks that path holds the finished cache want, as a regular file with the
// creation mode of a new 0600 file, alone in its directory beside an empty private staging
// subdirectory, and returns its identity.
func drpTCheckWritten(t *testing.T, fx *drpTFixture, path, want string, fileMode fs.FileMode) os.FileInfo {
	t.Helper()
	rel := fx.rel(t, path)
	f, info := fx.openRegular(t, path)
	if info.Mode().Perm() != fileMode {
		t.Errorf("written cache %s mode %v, want the creation mode %v of a new 0600 file", rel, info.Mode().Perm(), fileMode)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("read the written cache %s in the fixture: %v", rel, err)
	}
	if d := gocmp.Diff(want, string(raw)); d != "" {
		t.Errorf("written cache %s bytes (-want +got):\n%s", rel, d)
	}
	dir := filepath.Dir(path)
	if d := gocmp.Diff([]string{atomicfile.StagingDirName, filepath.Base(path)}, fx.entries(t, dir)); d != "" {
		t.Errorf("entries of %s after the write (-want +got):\n%s", fx.rel(t, dir), d)
	}
	staging := filepath.Join(dir, atomicfile.StagingDirName)
	// A staging entry of another type, a symbolic link included, ends the row before anything
	// lists it.
	if info, err := fx.lstat(t, staging); err != nil || !info.IsDir() {
		t.Fatalf("staging subdirectory %s: %v, want a real directory (error %v)", fx.rel(t, staging), info, err)
	} else if info.Mode().Perm()&0o077 != 0 {
		t.Errorf("staging subdirectory %s mode %v, want a directory that grants nothing to group or others", fx.rel(t, staging), info.Mode().Perm())
	}
	if d := gocmp.Diff([]string{}, fx.entries(t, staging)); d != "" {
		t.Errorf("entries of the staging subdirectory %s after the write (-want +got):\n%s", fx.rel(t, staging), d)
	}
	return info
}

// drpTCheckKept checks that the regular file at path is still the file old, with its mode and the
// bytes want.
func drpTCheckKept(t *testing.T, fx *drpTFixture, path string, old os.FileInfo, want []byte) {
	t.Helper()
	rel := fx.rel(t, path)
	f, info := fx.openRegular(t, path)
	if !os.SameFile(old, info) {
		t.Fatalf("the older cache at %s was replaced, want it kept", rel)
	}
	if info.Mode().Perm() != old.Mode().Perm() {
		t.Errorf("older cache %s mode %v, want its original %v", rel, info.Mode().Perm(), old.Mode().Perm())
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("read the older cache %s in the fixture: %v", rel, err)
	}
	if !bytes.Equal(want, raw) {
		t.Errorf("the older cache %s changed:\n%s\nwant it kept:\n%s", rel, discTHead(raw), discTHead(want))
	}
}

// drpTCheckNoEvents fails the row when a watcher of dir saw any change of its entries.
func drpTCheckNoEvents(t *testing.T, watch *cacheDirWatch, observable bool, dir string) {
	t.Helper()
	if !observable {
		return
	}
	if d := gocmp.Diff([]cacheDirEvent(nil), watch.events(t)); d != "" {
		t.Errorf("changes a watcher of %s saw (-want +got):\n%s", dir, d)
	}
}

// TestDiscoveryRowsSymlinkDotDotParent decides where the raw discovery cache writer puts a file
// whose path spells its parent through a symbolic link followed by "..". The system resolves
// "link/.." to the parent of the link's target, while cleaning the path as a string removes both
// components and names another directory. The writer is given a path, so the file is the one the
// system finds at that path: the comparison read, the existence check of the parent, the creation
// of a missing parent with its staging subdirectory and the write all use the path as written,
// and the directory the cleaned spelling names is neither created nor written. A later call with
// the same rows through the same spelling then reads the file the first call wrote and is
// unchanged. The rows run where the system follows symbolic links in paths.
func TestDiscoveryRowsSymlinkDotDotParent(t *testing.T) {
	tests := map[string]struct {
		// lexicalPresent puts at the directory the cleaned spelling names a prepared directory
		// holding an older cache with other models; otherwise nothing is there.
		lexicalPresent bool
		// resolvedPrepared makes the directory the system resolves an existing directory with
		// its private staging subdirectory; otherwise it is missing while its parent exists.
		resolvedPrepared bool
		want             modelcache.DiscoverySyncResult
	}{
		// Catches a writer that cleans the path before it checks for and creates the parent,
		// which creates the cleaned directory and writes there; and a writer that cleans the
		// path only to write, which finds no directory there and fails. The resolved parent is
		// prepared, so a correct writer has nothing to create.
		"success: with the cleaned parent absent, the file is written where the system resolves the path and the cleaned parent is not created": {
			resolvedPrepared: true,
			want:             modelcache.DiscoverySyncResult{State: "wrote", ModelCount: 2},
		},
		// Catches a writer that checks the cleaned parent for existence and then writes through
		// the path as given, which fails because the resolved parent is missing; and a writer
		// that cleans the whole path, which replaces the older cache in the cleaned parent. A
		// correct writer creates the missing resolved parent with its staging subdirectory, as
		// it creates any missing parent, and leaves the cleaned parent as it was.
		"success: with the cleaned parent holding an older cache, the missing resolved parent is created and written and the older cache is untouched": {
			lexicalPresent: true,
			want:           modelcache.DiscoverySyncResult{State: "wrote", ModelCount: 2},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			fx := drpTOpenFixture(t, root)
			fileMode, dirMode := drpTCheckModes(t, root)

			// root/link points at root/target/inner, so root/link/.. is root/target.
			targetDir := filepath.Join(root, "target")
			if err := os.MkdirAll(filepath.Join(targetDir, "inner"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join("target", "inner"), filepath.Join(root, "link")); err != nil {
				t.Fatal(err)
			}
			callPath := filepath.Join(root, "link") + drpTSep + ".." + drpTSep + "cache" + drpTSep + discTFile
			resolvedDir := filepath.Join(targetDir, "cache")
			resolvedPath := filepath.Join(resolvedDir, discTFile)
			lexicalDir := filepath.Join(root, "cache")
			lexicalPath := filepath.Join(lexicalDir, discTFile)
			if got := filepath.Clean(callPath); got != lexicalPath {
				t.Fatalf("fixture: %s cleans to %s, want %s", callPath, got, lexicalPath)
			}
			if tt.resolvedPrepared {
				drpTPrepare(t, resolvedDir)
			}
			var older os.FileInfo
			var lexicalBefore []string
			if tt.lexicalPresent {
				drpTPrepare(t, lexicalDir)
				older = drpTWriteOld(t, lexicalPath, []byte(drpTOlderCache))
				lexicalBefore = fx.entries(t, lexicalDir)
			}
			// The fixture must resolve as the row says before the writer runs.
			if info, err := os.Stat(filepath.Join(root, "link") + drpTSep + ".."); err != nil || !os.SameFile(info, drpTStat(t, targetDir)) {
				t.Fatalf("fixture: %s/.. does not resolve to %s (error %v)", filepath.Join(root, "link"), targetDir, err)
			}
			rootBefore := fx.entries(t, root)

			// checkLexical checks the directory the cleaned spelling names: still absent, or
			// still holding exactly the older cache and an empty staging subdirectory.
			checkLexical := func(when string) {
				t.Helper()
				if !tt.lexicalPresent {
					if info, err := fx.lstat(t, lexicalDir); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("%s: the cleaned parent %s: %v (error %v), want it absent", when, lexicalDir, info, err)
					}
					return
				}
				if d := gocmp.Diff(lexicalBefore, fx.entries(t, lexicalDir)); d != "" {
					t.Errorf("%s: entries of the cleaned parent %s (-before +after):\n%s", when, lexicalDir, d)
				}
				if d := gocmp.Diff([]string{}, fx.entries(t, filepath.Join(lexicalDir, atomicfile.StagingDirName))); d != "" {
					t.Errorf("%s: entries of the staging subdirectory of the cleaned parent (-want +got):\n%s", when, d)
				}
				drpTCheckKept(t, fx, lexicalPath, older, []byte(drpTOlderCache))
			}

			rootWatch, rootObservable := watchCacheDir(t, root)
			var lexicalWatch, resolvedWatch *cacheDirWatch
			lexicalObservable, resolvedObservable := false, false
			if tt.lexicalPresent {
				lexicalWatch, lexicalObservable = watchCacheDir(t, lexicalDir)
			}
			if tt.resolvedPrepared {
				resolvedWatch, resolvedObservable = watchCacheDir(t, resolvedDir)
			}

			got, completed, err := discTWrite(t, callPath, discTBase, []byte(discTPairRows), policy.Resolver{}, discTFetchedAt, false)
			if !completed {
				return
			}
			if err != nil {
				t.Errorf("WriteDiscoveryRows: %v", err)
			}
			want := tt.want
			want.CachePath = callPath
			if d := gocmp.Diff(want, got); d != "" {
				t.Errorf("WriteDiscoveryRows result (-want +got):\n%s", d)
			}

			// The watches are drained before the test touches anything.
			drpTCheckNoEvents(t, rootWatch, rootObservable, root)
			drpTCheckNoEvents(t, lexicalWatch, lexicalObservable, lexicalDir)
			if resolvedObservable {
				if d := gocmp.Diff(arrivedWhole(discTFile), resolvedWatch.events(t)); d != "" {
					t.Errorf("changes a watcher of the resolved parent %s saw (-want +got):\n%s", resolvedDir, d)
				}
			}
			if d := gocmp.Diff(rootBefore, fx.entries(t, root)); d != "" {
				t.Errorf("entries of %s (-before +after):\n%s", root, d)
			}
			checkLexical("after the first call")
			written := drpTCheckWritten(t, fx, resolvedPath, discTPairFile, fileMode)
			if !tt.resolvedPrepared {
				// The missing parent gets the mode this process gives a new 0777 directory.
				if info, err := fx.lstat(t, resolvedDir); err != nil || !info.IsDir() || info.Mode().Perm() != dirMode {
					t.Errorf("created directory %s: %v, want a directory with the creation mode %v of a new 0777 directory (error %v)", resolvedDir, info, dirMode, err)
				}
			}

			// A later call with the same rows through the same spelling compares them with the
			// file the first call wrote. It changes nothing in the resolved parent: an "unchanged"
			// that rewrote the file in place, even with the same bytes, is seen by its watcher.
			secondWatch, secondObservable := fx.watchDir(t, resolvedDir)
			got, completed, err = discTWrite(t, callPath, discTBase, []byte(discTPairRows), policy.Resolver{}, discTFetchedAt+1, false)
			if !completed {
				return
			}
			if err != nil {
				t.Errorf("second WriteDiscoveryRows: %v", err)
			}
			if d := gocmp.Diff(modelcache.DiscoverySyncResult{State: "unchanged", ModelCount: 2, CachePath: callPath}, got); d != "" {
				t.Errorf("second WriteDiscoveryRows result (-want +got):\n%s", d)
			}
			drpTCheckNoEvents(t, rootWatch, rootObservable, root)
			drpTCheckNoEvents(t, secondWatch, secondObservable, resolvedDir)
			drpTCheckNoEvents(t, lexicalWatch, lexicalObservable, lexicalDir)
			if f, info := fx.openRegular(t, resolvedPath); !os.SameFile(written, info) {
				t.Errorf("the cache at %s after the second call is another file, want the file the first call wrote", fx.rel(t, resolvedPath))
			} else if raw, err := io.ReadAll(f); err != nil {
				t.Errorf("read %s in the fixture after the second call: %v", fx.rel(t, resolvedPath), err)
			} else if d := gocmp.Diff(discTPairFile, string(raw)); d != "" {
				t.Errorf("cache %s after the second call (-want +got):\n%s", fx.rel(t, resolvedPath), d)
			}
			if d := gocmp.Diff(rootBefore, fx.entries(t, root)); d != "" {
				t.Errorf("entries of %s after the second call (-before +after):\n%s", root, d)
			}
			checkLexical("after the second call")
		})
	}
}

// drpTStat returns the identity of the directory at path, following symbolic links.
func drpTStat(t *testing.T, path string) os.FileInfo {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// TestDiscoveryRowsTrailingSeparator decides that a cache path ending in a separator, whose base
// name is empty, is refused: it names a directory, never the regular file the writer publishes,
// so no success state can describe it. The error text is not fixed. The refusal creates and
// writes nothing: the directory the path names keeps its entries when it exists and is not
// created when it is missing, and its parent, prepared so that a writer that drops the separator
// could stage there, keeps its entries.
func TestDiscoveryRowsTrailingSeparator(t *testing.T) {
	tests := map[string]struct {
		// named makes the directory the path names an existing prepared directory.
		named bool
		force bool
	}{
		// Catches a writer that takes the last named directory as the base name and writes a
		// file of that name inside it.
		"error: a path naming an existing directory with a trailing separator is refused and changes nothing": {
			named: true,
		},
		// Catches a writer that takes the parent of the base name it derived as a missing parent
		// and creates it, and a writer that drops the separator and writes a file at the
		// directory's name. Force does not make the path writable.
		"error: a path naming a missing directory with a trailing separator is refused and creates nothing": {
			force: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			fx := drpTOpenFixture(t, root)
			drpTCheckModes(t, root)
			home := filepath.Join(root, "home")
			drpTPrepare(t, home)
			named := filepath.Join(home, "cache")
			if tt.named {
				drpTPrepare(t, named)
			}
			callPath := named + drpTSep
			homeBefore := fx.entries(t, home)
			namedBefore := fx.entries(t, named)
			// The staging subdirectories are watched too: a writer that stages a file there and
			// removes it after a failed rename created something before it refused. Where no
			// watch is available only the final entries are checked.
			homeStaging, namedStaging := filepath.Join(home, atomicfile.StagingDirName), filepath.Join(named, atomicfile.StagingDirName)
			homeStagingWatch, homeStagingObservable := watchCacheDir(t, homeStaging)
			var namedStagingWatch *cacheDirWatch
			namedStagingObservable := false
			homeWatch, homeObservable := watchCacheDir(t, home)
			var namedWatch *cacheDirWatch
			namedObservable := false
			if tt.named {
				namedWatch, namedObservable = watchCacheDir(t, named)
				namedStagingWatch, namedStagingObservable = watchCacheDir(t, namedStaging)
			}

			got, completed, err := discTWrite(t, callPath, discTBase, []byte(discTPairRows), policy.Resolver{}, discTFetchedAt, tt.force)
			if !completed {
				return
			}
			if err == nil {
				t.Errorf("WriteDiscoveryRows = %+v, want an error", got)
			}
			if got.State == "wrote" || got.State == "unchanged" {
				t.Errorf("WriteDiscoveryRows failed with state %q, want no success state", got.State)
			}
			if got.CachePath != callPath {
				t.Errorf("WriteDiscoveryRows failed with CachePath %q, want %q", got.CachePath, callPath)
			}

			drpTCheckNoEvents(t, homeWatch, homeObservable, home)
			drpTCheckNoEvents(t, namedWatch, namedObservable, named)
			drpTCheckNoEvents(t, homeStagingWatch, homeStagingObservable, homeStaging)
			drpTCheckNoEvents(t, namedStagingWatch, namedStagingObservable, namedStaging)
			if d := gocmp.Diff(homeBefore, fx.entries(t, home)); d != "" {
				t.Errorf("entries of %s (-before +after):\n%s", home, d)
			}
			if d := gocmp.Diff([]string{}, fx.entries(t, homeStaging)); d != "" {
				t.Errorf("entries of the staging subdirectory of %s (-want +got):\n%s", home, d)
			}
			if !tt.named {
				if info, err := fx.lstat(t, named); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("%s after the call: %v (error %v), want it absent", named, info, err)
				}
				return
			}
			if d := gocmp.Diff(namedBefore, fx.entries(t, named)); d != "" {
				t.Errorf("entries of %s (-before +after):\n%s", named, d)
			}
			if d := gocmp.Diff([]string{}, fx.entries(t, namedStaging)); d != "" {
				t.Errorf("entries of the staging subdirectory of %s (-want +got):\n%s", named, d)
			}
		})
	}
}

// TestDiscoveryRowsForcedWriteSkipsRead decides that a forced write does not depend on the
// earlier cache: force always writes, so it has no comparison to make and does not read the file
// it replaces. Opening that file only to look at its metadata reads nothing and is allowed. The
// earlier cache is one the writer cannot use as a cache. The result and the new file are what any
// forced write gives. A read is observed through the earlier file's access time, which the fixture
// sets more than a day in the past and which a read moves; where a probe shows that this file
// system records no reads (noatime), the row checks the result and the file only.
func TestDiscoveryRowsForcedWriteSkipsRead(t *testing.T) {
	tests := map[string]struct {
		existing string
		// existingPadTo, when set, pads existing with spaces to that many bytes.
		existingPadTo int
	}{
		// Catches a writer that reads the earlier cache before it looks at force: a cache over
		// the read bound is read, and found too large, by such a writer only.
		"success: a forced write replaces a cache over the read bound without reading it": {
			existing:      discTPairCompact,
			existingPadTo: discTReadBound + 1,
		},
		// Catches the same writer with a cache that does not parse.
		"success: a forced write replaces an unparseable cache without reading it": {
			existing: `{"models":[`,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			fx := drpTOpenFixture(t, root)
			fileMode, _ := drpTCheckModes(t, root)
			dir := filepath.Join(root, "cache")
			drpTPrepare(t, dir)
			path := filepath.Join(dir, discTFile)
			existing := []byte(tt.existing)
			if pad := tt.existingPadTo - len(existing); pad > 0 {
				existing = append(existing, bytes.Repeat([]byte(" "), pad)...)
			}
			old := drpTWriteOld(t, path, existing)
			if err := os.Chtimes(path, drpTPastAccess, drpTPastAccess); err != nil {
				t.Fatal(err)
			}
			// held keeps the earlier inode, so its access time can be read after the rename; an
			// open reads nothing and leaves the access time as it is.
			held, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = held.Close() })
			readsObservable := drpTReadsRecorded(t, root)
			if at, ok := drpTAccessTime(t, held); readsObservable && (!ok || !at.Equal(drpTPastAccess)) {
				t.Fatalf("fixture: the earlier cache's access time is %v (recorded %v), want %v", at, ok, drpTPastAccess)
			}
			dirWatch, dirObservable := watchCacheDir(t, dir)

			got, completed, err := discTWrite(t, path, discTBase, []byte(discTPairRows), policy.Resolver{}, discTFetchedAt, true)
			if !completed {
				return
			}
			if readsObservable {
				if at, _ := drpTAccessTime(t, held); !at.Equal(drpTPastAccess) {
					t.Errorf("the earlier cache was read by a forced write: its access time moved from %v to %v", drpTPastAccess, at)
				}
			} else {
				t.Log("reads of a file are not observed here: this file system records no access time for a read")
			}
			if err != nil {
				t.Errorf("WriteDiscoveryRows: %v", err)
			}
			if d := gocmp.Diff(modelcache.DiscoverySyncResult{State: "wrote", ModelCount: 2, CachePath: path}, got); d != "" {
				t.Errorf("WriteDiscoveryRows result (-want +got):\n%s", d)
			}
			if dirObservable {
				if d := gocmp.Diff(arrivedWhole(discTFile), dirWatch.events(t)); d != "" {
					t.Errorf("changes a watcher of %s saw (-want +got):\n%s", dir, d)
				}
			}
			written := drpTCheckWritten(t, fx, path, discTPairFile, fileMode)
			if os.SameFile(old, written) {
				t.Errorf("the earlier cache is still the file at %s: the write did not replace it", path)
			}
		})
	}
}
