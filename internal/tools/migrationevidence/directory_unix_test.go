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

	"golang.org/x/sys/unix"
)

// rehEvTDrop removes a candidate the fixture wrote, so a row can put something else under its name.
func rehEvTDrop(t *testing.T, fx *rehEvTFixture, name string) {
	t.Helper()
	if err := os.Remove(filepath.Join(fx.evidence, name)); err != nil {
		t.Fatal(err)
	}
	delete(fx.known[fx.evidence], name)
}

// rehEvTFIFO creates a FIFO the fixture owns at name in the evidence directory and arms its release.
func rehEvTFIFO(t *testing.T, fx *rehEvTFixture, name string) {
	t.Helper()
	if err := unix.Mkfifo(filepath.Join(fx.evidence, name), 0o600); err != nil {
		t.Fatalf("create FIFO: %v", err)
	}
	fx.release = rehEvTFIFORelease(t, fx.evidence, name)
}

// rehEvTChmod gives a candidate exactly mode and fails the fixture if the file system did not keep it.
func rehEvTChmod(t *testing.T, fx *rehEvTFixture, name string, mode os.FileMode) {
	t.Helper()
	path := filepath.Join(fx.evidence, name)
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky); got != mode {
		t.Fatalf("%s has mode %v after chmod, want %v", name, got, mode)
	}
}

func TestEvidenceDirectory(t *testing.T) {
	tests := map[string]struct {
		// arrange changes the fixture after the publicly valid candidates are in place.
		arrange func(t *testing.T, fx *rehEvTFixture)
		ok      bool
	}{
		// Catches a reader that refuses a correct set: for example one that requires private ancestors, follows
		// the platform's temporary directory, or miscounts the six names.
		"success: private directory holding exactly the six candidates": {
			ok: true,
		},
		// Catches a reader that follows a link in place of the candidate directory.
		"error: candidate directory is a symbolic link": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				link := filepath.Join(fx.root, "linked")
				if err := os.Symlink("evidence", link); err != nil {
					t.Fatal(err)
				}
				fx.watch(fx.root, map[string]int{"linked": len("evidence")})
				fx.target = link
			},
		},
		// Catches a reader that opens the candidate directory by path, following a link in an ancestor.
		"error: an ancestor of the candidate directory is a symbolic link": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				realDir := filepath.Join(fx.root, "real")
				rehEvTMkdir(t, realDir, 0o700)
				moved := filepath.Join(realDir, "evidence")
				if err := os.Rename(fx.evidence, moved); err != nil {
					t.Fatal(err)
				}
				fx.known[moved] = fx.known[fx.evidence]
				delete(fx.known, fx.evidence)
				fx.evidence = moved
				fx.watch(realDir, nil)
				if err := os.Symlink("real", filepath.Join(fx.root, "alias")); err != nil {
					t.Fatal(err)
				}
				fx.watch(fx.root, map[string]int{"alias": len("real")})
				fx.target = filepath.Join(fx.root, "alias", "evidence")
			},
		},
		// Catches a reader that accepts a candidate directory other users can enter.
		"error: candidate directory has mode 0750": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				if err := os.Chmod(fx.evidence, 0o750); err != nil {
					t.Fatal(err)
				}
			},
		},
		// Catches a reader that does not check that the candidate root is a directory.
		"error: candidate directory is a regular file": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTCreate(t, fx.root, "plain", []byte("plain\n"), 0o600)
				fx.watch(fx.root, map[string]int{"plain": len("plain\n")})
				fx.target = filepath.Join(fx.root, "plain")
			},
		},
		// Catches a reader that treats a missing directory as an empty, acceptable set.
		"error: candidate directory does not exist": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				fx.target = filepath.Join(fx.root, "absent")
			},
		},
		// Catches a reader that checks only the files present.
		"error: a candidate is missing": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTDrop(t, fx, "go-test.jsonl")
			},
		},
		// Catches a reader that opens the six names without enumerating the directory.
		"error: an extra regular file": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTCreate(t, fx.evidence, "notes", []byte("notes\n"), 0o600)
				fx.watch(fx.evidence, map[string]int{"notes": len("notes\n")})
			},
		},
		// Catches a reader that tolerates or overwrites an existing status marker.
		"error: a status marker already exists": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTCreate(t, fx.evidence, "status", []byte("verified\n"), 0o600)
				fx.watch(fx.evidence, map[string]int{"status": len("verified\n")})
			},
		},
		// Catches a reader that counts only regular entries.
		"error: an extra subdirectory": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				extra := filepath.Join(fx.evidence, "extra")
				rehEvTMkdir(t, extra, 0o700)
				fx.watch(extra, nil)
			},
		},
		// Catches a reader that opens an unexpected entry and blocks on it.
		"error: an extra FIFO": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTFIFO(t, fx, "pipe")
			},
		},
		// Catches a reader that accepts a candidate others can read.
		"error: a candidate has mode 0644": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTChmod(t, fx, "hooks.jsonl", 0o644)
			},
		},
		// Catches a reader that checks only for extra permission bits instead of exactly 0600.
		"error: a candidate has mode 0400": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTChmod(t, fx, "cases.jsonl", 0o400)
			},
		},
		// Catches a reader that compares only the permission bits and ignores special bits.
		"error: a candidate has the set-user-ID bit": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTChmod(t, fx, "files.jsonl", os.ModeSetuid|0o600)
			},
		},
		// Catches a reader that does not check the link count, so a second name elsewhere could change the bytes.
		"error: a candidate has a second hard link": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				if err := os.Link(filepath.Join(fx.evidence, "containment.json"), filepath.Join(fx.root, "second")); err != nil {
					t.Fatal(err)
				}
				fx.watch(fx.root, map[string]int{"second": fx.known[fx.evidence]["containment.json"]})
			},
		},
		// Catches a reader that follows a candidate that is a link, even to correct bytes.
		"error: a candidate is a symbolic link to a valid file": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				data, err := os.ReadFile(filepath.Join(fx.evidence, "runner.json"))
				if err != nil {
					t.Fatal(err)
				}
				rehEvTCreate(t, fx.root, "outside-runner.json", data, 0o600)
				fx.watch(fx.root, map[string]int{"outside-runner.json": len(data)})
				rehEvTDrop(t, fx, "runner.json")
				if err := os.Symlink("../outside-runner.json", filepath.Join(fx.evidence, "runner.json")); err != nil {
					t.Fatal(err)
				}
				fx.watch(fx.evidence, map[string]int{"runner.json": len("../outside-runner.json")})
			},
		},
		// Catches a reader that opens a candidate with a blocking open; the FIFO has no writer.
		"error: a candidate is a FIFO": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTDrop(t, fx, "hooks.jsonl")
				rehEvTFIFO(t, fx, "hooks.jsonl")
			},
		},
		// Catches a reader that accepts any openable entry under a candidate name.
		"error: a candidate is a directory": {
			arrange: func(t *testing.T, fx *rehEvTFixture) {
				rehEvTDrop(t, fx, "containment.json")
				dir := filepath.Join(fx.evidence, "containment.json")
				rehEvTMkdir(t, dir, 0o700)
				fx.watch(dir, nil)
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := rehEvTNewFixture(t, rehEvTSpecimen(t))
			if tt.arrange != nil {
				tt.arrange(t, fx)
			}
			status, ok := rehEvTCheck(t, fx, rehEvTRevision)
			if !ok {
				return
			}
			if tt.ok && status != 0 {
				t.Errorf("checkPublic = %d, want 0", status)
			}
			if !tt.ok && status == 0 {
				t.Error("checkPublic = 0, want nonzero")
			}
		})
	}
}
