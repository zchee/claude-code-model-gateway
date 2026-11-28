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

package selfinstall

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

// sinsTResolver resolves paths from env alone. The account lookup fails so that a test never reaches the real home.
func sinsTResolver(env map[string]string) paths.Resolver {
	lookup := func(key string) (string, bool) { value, ok := env[key]; return value, ok }
	home := func() (string, error) { return "", errors.New("no account home lookup in tests") }
	return paths.New(lookup, home, func() (string, error) { return "/", nil })
}

// sinsTPanicked is what a call returns when the code under test panicked. The row has already failed by then; the
// value only keeps a row that expects an error from reading the panic as that error.
type sinsTPanicked struct{ value any }

func (p sinsTPanicked) Error() string {
	return fmt.Sprintf("the code under test panicked: %v", p.value)
}

// sinsTRecover turns a panic of the code under test into a failure of the calling row, so that every row of a table
// fails on its own while the declarations are still stubs. It may be called from any goroutine.
func sinsTRecover(t *testing.T, call string, err *error) {
	if value := recover(); value != nil {
		*err = sinsTPanicked{value}
		t.Errorf("%s panicked: %v", call, value)
	}
}

func sinsTInstallCall(t *testing.T, ctx context.Context, opts Options) (replaced bool, err error) {
	defer sinsTRecover(t, "Install", &err)
	return Install(ctx, opts)
}

func sinsTTransactionCall(t *testing.T, ctx context.Context, opts Options, transition func(string) error, syncFile func(*os.File) error) (replaced bool, err error) {
	defer sinsTRecover(t, "install", &err)
	return install(ctx, opts, transition, syncFile)
}

func sinsTCheckReleaseCall(t *testing.T, version string) (err error) {
	defer sinsTRecover(t, "CheckRelease", &err)
	return CheckRelease(version)
}

func sinsTStableCommandPathCall(t *testing.T, resolver paths.Resolver) (path string, err error) {
	defer sinsTRecover(t, "StableCommandPath", &err)
	return StableCommandPath(resolver)
}

func sinsTSweepCall(t *testing.T, ctx context.Context, resolver paths.Resolver) (names []string, err error) {
	defer sinsTRecover(t, "Sweep", &err)
	return Sweep(ctx, resolver)
}

// sinsTEntry is what a test compares about one directory entry: the inode, the mode, the bytes or link target.
type sinsTEntry struct {
	Mode   fs.FileMode
	Dev    uint64
	Inode  uint64
	Links  uint64
	Digest string
	Target string
}

// sinsTTree records every entry below root, without following symbolic links. The root itself is the entry ".".
// A missing root yields an empty map.
func sinsTTree(t *testing.T, root string) map[string]sinsTEntry {
	t.Helper()
	tree := map[string]sinsTEntry{}
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			if path == root && errors.Is(err, fs.ErrNotExist) {
				return filepath.SkipAll
			}
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		tree[rel] = sinsTStat(t, path)
		return nil
	})
	if err != nil {
		t.Fatalf("record %s: %v", root, err)
	}
	return tree
}

// sinsTStat describes one entry without following a final symbolic link. A FIFO is never opened.
func sinsTStat(t *testing.T, path string) sinsTEntry {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("lstat %s: no stat_t", path)
	}
	entry := sinsTEntry{Mode: info.Mode(), Dev: uint64(stat.Dev), Inode: stat.Ino, Links: uint64(stat.Nlink)}
	switch {
	case info.Mode().IsRegular():
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		entry.Digest = sinsTDigest(data)
	case info.Mode()&fs.ModeSymlink != 0:
		if entry.Target, err = os.Readlink(path); err != nil {
			t.Fatalf("readlink %s: %v", path, err)
		}
	}
	return entry
}

func sinsTDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// sinsTWrite creates a regular file with exactly mode, whatever the creation mask.
func sinsTWrite(t *testing.T, path string, data []byte, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// sinsTMkdir creates a directory with exactly mode, whatever the creation mask.
func sinsTMkdir(t *testing.T, path string, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}
