// Copyright 2026 The claude-model-gateway Authors.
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

package proxyentry

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"
)

// OpenBin opens the real bin directory relative to a held gateway directory.
// The caller must close the returned file.
func OpenBin(gateway *os.File) (*os.File, error) {
	fd, err := retry(func() (int, error) {
		return unix.Openat(int(gateway.Fd()), "bin", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	})
	runtime.KeepAlive(gateway)
	path := filepath.Join(gateway.Name(), "bin")
	if err != nil {
		return nil, &fs.PathError{Op: "open directory", Path: path, Err: &fs.PathError{Op: "open directory", Path: "bin", Err: err}}
	}
	return os.NewFile(uintptr(fd), path), nil
}

// Inspect checks a link at the logical path without applying any policy to an
// ordinary entry. With bin held, it observes the entry relative to that directory.
// The result is a snapshot, not a guarantee about a subsequent pathname execution.
func Inspect(path, stateDir string, bin *os.File) (Entry, error) {
	return inspect(path, stateDir, bin, func(_ string, owner uint32) uint32 { return owner })
}

func inspect(path, stateDir string, bin *os.File, ownerOf func(string, uint32) uint32) (Entry, error) {
	fd, name := unix.AT_FDCWD, path
	if bin != nil {
		fd, name = int(bin.Fd()), filepath.Base(path)
		defer runtime.KeepAlive(bin)
	}
	var st unix.Stat_t
	if err := statAt(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, fs.ErrNotExist) {
		return Entry{Kind: Missing}, nil
	} else if err != nil {
		return Entry{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFLNK {
		return Entry{Kind: NonLink}, nil
	}

	e := Entry{Kind: Refused, link: statID(st)}
	uid := uint32(os.Geteuid())
	if ownerOf(path, st.Uid) != uid {
		return e, errors.New("not owned by current user")
	}
	raw, err := readlinkAt(fd, name)
	if err != nil {
		return e, err
	}
	if err := statAt(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || statID(st) != e.link {
		return e, errors.New("symlink changed while inspecting it")
	}
	if !filepath.IsAbs(raw) {
		parent, err := filepath.EvalSymlinks(filepath.Dir(path))
		if err != nil {
			return e, err
		}
		if !filepath.IsAbs(parent) {
			return e, errors.New("proxy bin path is not absolute")
		}
		if bin != nil {
			held, heldErr := bin.Stat()
			named, namedErr := os.Stat(parent)
			if heldErr != nil || namedErr != nil || !os.SameFile(held, named) {
				return e, errors.New("proxy bin changed while inspecting symlink")
			}
		}
		// Do not clean the raw route: a component before ".." may itself be a link.
		raw = parent + string(filepath.Separator) + raw
	}
	target, err := filepath.EvalSymlinks(raw)
	if errors.Is(err, fs.ErrNotExist) {
		return danglingAt(fd, name, e)
	}
	if err != nil {
		return e, errors.New("not a regular file")
	}
	info, err := os.Lstat(target)
	if errors.Is(err, fs.ErrNotExist) {
		return danglingAt(fd, name, e)
	}
	if err != nil || !info.Mode().IsRegular() {
		return e, errors.New("not a regular file")
	}
	meta, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return e, errors.New("could not read symlink target identity")
	}
	e.target = fileID{uint64(meta.Dev), uint64(meta.Ino), uint32(meta.Mode), meta.Uid}
	// Check what the kernel follows from the held bin, not just the spelling
	// used to resolve the relative link or to report the final target.
	if err := statAt(fd, name, &st, 0); err != nil || statID(st) != e.target {
		return e, errors.New("symlink target changed while inspecting it")
	}
	if err := statAt(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || statID(st) != e.link {
		return e, errors.New("symlink changed while inspecting it")
	}
	if ownerOf(target, meta.Uid) != uid {
		return e, errors.New("not owned by current user")
	}
	if info.Mode().Perm()&0o022 != 0 {
		return e, errors.New("writable by group or others")
	}
	if info.Mode().Perm()&0o111 == 0 {
		return e, errors.New("not executable")
	}
	inside, err := insideState(target, stateDir)
	if err != nil {
		return e, err
	}
	if inside {
		return e, errors.New("symlink target is inside the gateway state directory")
	}
	e.Kind, e.Target, e.Info = Accepted, target, info
	return e, nil
}

func danglingAt(fd int, name string, e Entry) (Entry, error) {
	var st unix.Stat_t
	if err := statAt(fd, name, &st, 0); !errors.Is(err, fs.ErrNotExist) {
		return e, errors.New("symlink target changed while inspecting it")
	}
	if err := statAt(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || statID(st) != e.link {
		return e, errors.New("symlink changed while inspecting it")
	}
	e.Kind = Dangling
	return e, nil
}

func insideState(target, stateDir string) (bool, error) {
	stat := func(path string) (fs.FileInfo, error) {
		info, err := os.Stat(path)
		if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
			return nil, fmt.Errorf("%s %q: %w", pathErr.Op, pathErr.Path, pathErr.Err)
		}
		return info, err
	}
	state, err := stat(stateDir)
	if err != nil {
		return false, err
	}
	// Compare physical directory identities so aliases and case-insensitive spellings
	// of the state directory cannot hide a target inside it.
	for dir := filepath.Dir(target); ; dir = filepath.Dir(dir) {
		info, err := stat(dir)
		if err != nil {
			return false, err
		}
		if os.SameFile(state, info) {
			return true, nil
		}
		if next := filepath.Dir(dir); next == dir {
			return false, nil
		}
	}
}

func statID(st unix.Stat_t) fileID {
	return fileID{uint64(st.Dev), uint64(st.Ino), uint32(st.Mode), st.Uid}
}

func statAt(fd int, name string, st *unix.Stat_t, flags int) error {
	_, err := retry(func() (struct{}, error) { return struct{}{}, unix.Fstatat(fd, name, st, flags) })
	return err
}

func readlinkAt(fd int, name string) (string, error) {
	for size := 256; size <= 1<<20; size *= 2 {
		buf := make([]byte, size)
		n, err := retry(func() (int, error) { return unix.Readlinkat(fd, name, buf) })
		if err != nil {
			return "", err
		}
		if n < size {
			return string(buf[:n]), nil
		}
	}
	return "", unix.ENAMETOOLONG
}

func retry[T any](op func() (T, error)) (T, error) {
	for {
		v, err := op()
		if !errors.Is(err, unix.EINTR) {
			return v, err
		}
	}
}
