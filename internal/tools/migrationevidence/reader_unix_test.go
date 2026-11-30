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
