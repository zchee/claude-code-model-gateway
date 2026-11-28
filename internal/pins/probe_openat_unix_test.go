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

package pins_test

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

// pinsTDir is a directory descriptor that was opened without following a link and verified, on the
// descriptor, to be a directory with the identity it was expected to have.
type pinsTDir struct {
	fd int
	id pinsTID
}

// pinsTOpenAt opens the single path component name relative to the trusted directory descriptor at,
// without following a link and without blocking, and returns the descriptor only after fstat on it
// shows the wanted type (a directory when dir, otherwise a regular file) and, when want is not nil,
// that device and inode. A FIFO or a device is therefore opened without waiting and never used, and
// a link, at any time before the open, fails the open itself.
func pinsTOpenAt(at int, name string, dir bool, want *pinsTID) (int, pinsTID, error) {
	if name == "" || name == ".." || strings.ContainsRune(name, '/') {
		return -1, pinsTID{}, fmt.Errorf("%q is not a single path component", name)
	}
	flags := unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	wantType := uint32(unix.S_IFREG)
	if dir {
		flags |= unix.O_DIRECTORY
		wantType = unix.S_IFDIR
	}
	var fd int
	var err error
	for {
		fd, err = unix.Openat(at, name, flags, 0)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		return -1, pinsTID{}, &fs.PathError{Op: "openat", Path: name, Err: err}
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, pinsTID{}, &fs.PathError{Op: "fstat", Path: name, Err: err}
	}
	got := pinsTID{dev: uint64(st.Dev), ino: st.Ino}
	switch {
	case uint32(st.Mode)&unix.S_IFMT != wantType:
		_ = unix.Close(fd)
		return -1, pinsTID{}, fmt.Errorf("%s is %v, not the wanted type", name, pinsTModeOf(uint32(st.Mode)).Type())
	case want != nil && got != *want:
		_ = unix.Close(fd)
		return -1, pinsTID{}, fmt.Errorf("%s is not the entry that was held", name)
	}
	return fd, got, nil
}

// pinsTOpenDirPath opens path, a directory the row made before the writer started, without following
// a final link and without blocking.
func pinsTOpenDirPath(path string) (*pinsTDir, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, &fs.PathError{Op: "fstat", Path: path, Err: err}
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFDIR {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("%s is not a directory", path)
	}
	return &pinsTDir{fd: fd, id: pinsTID{dev: uint64(st.Dev), ino: st.Ino}}, nil
}

// Close releases the descriptor.
func (d *pinsTDir) Close() error { return unix.Close(d.fd) }

// openDir opens the subdirectory name through pinsTOpenAt, with the identity want when it is not nil.
func (d *pinsTDir) openDir(name string, want *pinsTID) (*pinsTDir, error) {
	fd, id, err := pinsTOpenAt(d.fd, name, true, want)
	if err != nil {
		return nil, err
	}
	return &pinsTDir{fd: fd, id: id}, nil
}

// lstat describes the entry name without following a link and without opening it.
func (d *pinsTDir) lstat(name string) (pinsTEntry, error) {
	var st unix.Stat_t
	if err := unix.Fstatat(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return pinsTEntry{}, &fs.PathError{Op: "fstatat", Path: name, Err: err}
	}
	return pinsTEntry{
		mode:  pinsTModeOf(uint32(st.Mode)),
		id:    pinsTID{dev: uint64(st.Dev), ino: st.Ino},
		owned: st.Uid == uint32(os.Geteuid()),
	}, nil
}

// readFile reads the regular file name through pinsTOpenAt. present is false when name does not
// exist; anything other than a regular file is an error.
func (d *pinsTDir) readFile(name string) (data []byte, present bool, err error) {
	fd, _, err := pinsTOpenAt(d.fd, name, false, nil)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { _ = f.Close() }()
	data, err = io.ReadAll(f)
	return data, true, err
}

// readlink returns the target of the link name.
func (d *pinsTDir) readlink(name string) (string, error) {
	buf := make([]byte, 4096)
	n, err := unix.Readlinkat(d.fd, name, buf)
	if err != nil {
		return "", &fs.PathError{Op: "readlinkat", Path: name, Err: err}
	}
	return string(buf[:n]), nil
}

// names lists the directory, sorted, through a second descriptor that pinsTOpenAt verified to be this
// same directory, so the held descriptor's position is never moved.
func (d *pinsTDir) names() ([]string, error) {
	fd, _, err := pinsTOpenAt(d.fd, ".", true, &d.id)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), ".")
	defer func() { _ = f.Close() }()
	names, err := f.Readdirnames(-1)
	slices.Sort(names)
	return names, err
}

// removeDir removes the empty directory name.
func (d *pinsTDir) removeDir(name string) error {
	if err := unix.Unlinkat(d.fd, name, unix.AT_REMOVEDIR); err != nil {
		return &fs.PathError{Op: "unlinkat", Path: name, Err: err}
	}
	return nil
}

// pinsTModeOf converts a stat mode to an fs.FileMode.
func pinsTModeOf(m uint32) fs.FileMode {
	mode := fs.FileMode(m & 0o777)
	switch m & unix.S_IFMT {
	case unix.S_IFDIR:
		mode |= fs.ModeDir
	case unix.S_IFLNK:
		mode |= fs.ModeSymlink
	case unix.S_IFIFO:
		mode |= fs.ModeNamedPipe
	case unix.S_IFSOCK:
		mode |= fs.ModeSocket
	case unix.S_IFCHR:
		mode |= fs.ModeDevice | fs.ModeCharDevice
	case unix.S_IFBLK:
		mode |= fs.ModeDevice
	}
	if m&unix.S_ISUID != 0 {
		mode |= fs.ModeSetuid
	}
	if m&unix.S_ISGID != 0 {
		mode |= fs.ModeSetgid
	}
	if m&unix.S_ISVTX != 0 {
		mode |= fs.ModeSticky
	}
	return mode
}
