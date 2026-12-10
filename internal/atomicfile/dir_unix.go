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

package atomicfile

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"runtime"
	"strings"

	"golang.org/x/sys/unix"
)

// DupDir holds an independent close-on-exec descriptor for an already verified directory.
// Name is used only in diagnostics. The caller must close the returned Dir.
func DupDir(file *os.File) (*Dir, error) {
	fd, err := retryEINTR(func() (int, error) {
		return unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	})
	runtime.KeepAlive(file)
	if err != nil {
		return nil, err
	}
	return &Dir{root: directory{os.NewFile(uintptr(fd), file.Name())}}, nil
}

// OpenDir opens an existing directory, resolving path as written. Subsequent
// operations use this directory, not another lookup of path.
func OpenDir(path string) (*Dir, error) {
	fd, err := openDirectoryAt(unix.AT_FDCWD, path, false, 0)
	if err != nil {
		return nil, err
	}
	return &Dir{root: directory{os.NewFile(uintptr(fd), path)}}, nil
}

// OpenDirCreate opens path, creating missing directories with the permission
// bits of perm subject to the creation mask. Existing directories, including
// those made by concurrent callers, keep their modes. A non-directory or
// dangling symlink stops the walk; directories already created are not removed.
//
// The walk starts at the root or, for relative paths, the current directory.
// An empty path is invalid. Trailing slashes are accepted, and . and .. are
// resolved in place. Linux and Darwin need search, not read, permission on
// ancestors; the final directory is opened for reading as in [OpenDir].
// A component that resolves to a directory on its first lookup may be a
// symlink. After a missing component, only a real directory is accepted at
// that name. The walk is not confined to any root. Each lookup starts from
// the last directory opened. The returned Dir holds the directory actually
// opened, not necessarily the inode this call created; no subsequent rename
// or symlink change redirects its operations. The caller must close it.
func OpenDirCreate(path string, perm fs.FileMode) (*Dir, error) {
	return openDirCreate(path, perm, nil)
}

// CreateStagingDir opens path as [OpenDirCreate] does with perm, then creates inside it the
// private [StagingDirName] subdirectory (mode 0o700, subject to the creation mask) that
// [PrivateStaging] writes stage their files in. An existing subdirectory is kept and checked as
// [PrivateStaging] checks it. Creating the subdirectory is itself an event in path for a watcher
// of path, so it belongs before any reader watches, not before a write.
func CreateStagingDir(path string, perm fs.FileMode) error {
	d, err := OpenDirCreateStaging(path, perm)
	if err != nil {
		return err
	}
	return d.Close()
}

// OpenDirCreateStaging is [CreateStagingDir] that returns the opened directory, so that a write
// that has just prepared it goes through the same directory and not another lookup of path. The
// caller must close it.
func OpenDirCreateStaging(path string, perm fs.FileMode) (*Dir, error) {
	d, err := OpenDirCreate(path, perm)
	if err != nil {
		return nil, err
	}
	if err := d.PrepareStaging(); err != nil {
		return nil, errors.Join(err, d.Close())
	}
	return d, nil
}

// PrepareStaging creates and verifies the private staging child of a held directory.
func (d *Dir) PrepareStaging() error {
	staging, err := d.OpenPreparedStaging()
	if err != nil {
		return err
	}
	return staging.Close()
}

// OpenPreparedStaging prepares and holds the verified private staging child.
func (d *Dir) OpenPreparedStaging() (*Dir, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	fd := int(d.root.handle.Fd())
	_, err := retryEINTR(func() (int, error) { return 0, unix.Mkdirat(fd, StagingDirName, 0o700) })
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, &os.PathError{Op: "mkdir", Path: d.root.path(StagingDirName), Err: err}
	}
	staging, err := d.root.openStaging()
	if err != nil {
		return nil, err
	}
	return &Dir{root: *staging}, nil
}

func openDirCreate(path string, perm fs.FileMode, afterOpen func(string)) (*Dir, error) {
	f, err := openDirectoryFile(path, perm, afterOpen)
	if err != nil {
		return nil, err
	}
	return &Dir{root: directory{f}}, nil
}

// OpenDirectoryFile opens or creates path with the same traversal and permission
// rules as [OpenDirCreate], and returns the final directory as a readable file.
// The caller owns the file and must close it. Use this for directory-relative
// system calls not offered by [Dir]; otherwise prefer [OpenDirCreate].
//
// File.Name returns the original spelling of path for diagnostics; after a rename
// it may no longer name the held directory. Enumerate with File.Readdirnames and
// use descriptor-relative calls for metadata: DirEntry.Info from File.ReadDir
// may call Lstat by path. Keep the file open and alive until the last use of its
// raw descriptor (for example, call runtime.KeepAlive afterward).
func OpenDirectoryFile(path string, perm fs.FileMode) (*os.File, error) {
	return openDirectoryFile(path, perm, nil)
}

func openDirectoryFile(path string, perm fs.FileMode, afterOpen func(string)) (*os.File, error) {
	start := "."
	if path == "" {
		start = "" // Preserve the kernel's empty-path error.
	} else if strings.HasPrefix(path, "/") {
		start = "/"
	}
	remaining := strings.Trim(path, "/")
	flags := traversalFlags
	if remaining == "" { // The starting directory is also the final directory.
		flags = directoryFlags
	}
	fd, err := openDirectoryAtFlags(unix.AT_FDCWD, start, false, 0, flags)
	if err != nil {
		return nil, err
	}
	defer func() {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
	}()
	for remaining != "" {
		component, rest, _ := strings.Cut(remaining, "/")
		remaining = strings.TrimLeft(rest, "/")
		if remaining == "" {
			flags = directoryFlags
		}
		next, err := openDirectoryAtFlags(fd, component, true, perm, flags)
		if err != nil {
			return nil, err
		}
		_ = unix.Close(fd)
		fd = next
		if afterOpen != nil {
			afterOpen(component)
		}
	}
	f := os.NewFile(uintptr(fd), path)
	fd = -1 // Ownership transferred to f.
	return f, nil
}

// ReadFile reads a regular file named by one component. It does not follow
// symlinks; symlinks and special files yield a *NonRegularError.
func (d *Dir) ReadFile(name string) ([]byte, error) {
	return d.readFile(name, nil)
}

func (d *Dir) readFile(name string, beforeOpen func()) ([]byte, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	f, err := d.openRegular(name, beforeOpen)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(f)
}

// openRegular opens the regular file name relative to the open held directory for reading and returns it unread. The
// kind is judged by lstat relative to the held descriptor, then by fstat of the opened file; an open that meets a link
// put at name after the lstat is refused as nonregular. beforeOpen, when not nil, runs between the lstat and the open.
func (d *Dir) openRegular(name string, beforeOpen func()) (*os.File, error) {
	st, err := d.root.lstatRetry(name)
	if err != nil {
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, &NonRegularError{d.root.path(name)}
	}
	// The entry may have changed since lstat. Never follow a new link or
	// wait for a FIFO writer, and check the opened file before returning it.
	// ELOOP is the one open error read here: O_NOFOLLOW met a link put at name
	// after the lstat.
	if beforeOpen != nil {
		beforeOpen()
	}
	f, err := d.root.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if errors.Is(err, unix.ELOOP) {
		return nil, &NonRegularError{d.root.path(name)}
	}
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = &NonRegularError{d.root.path(name)}
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// WriteFile replaces a single named entry using the same semantics as WriteFile. A failure after
// the replacement named a staged sibling is returned as a [*StagedOperandError] around it, with
// the same text and the same wrapped errors.
func (d *Dir) WriteFile(name string, data []byte, mode fs.FileMode, opts ...WriteOption) error {
	if d.root.handle == nil {
		return fs.ErrClosed
	}
	if !validWriteBase(name) {
		return &DestinationError{name}
	}
	var staged []StagedPath
	w := newWriter(opts...)
	w.staged = &staged
	if err := w.writeFileAt(&d.root, name, data, mode); err != nil {
		if len(staged) == 0 {
			return err
		}
		return &StagedOperandError{Destination: d.root.path(name), Staged: staged, Err: err}
	}
	return nil
}

// CreateExclusive publishes a single named entry with the creation and cleanup
// guarantees of [CreateExclusive], including its [StageCleanupError].
// Guarded, BeforeCommit and BeforeExclusiveLink may be supplied; staging stays in the destination directory.
func (d *Dir) CreateExclusive(name string, data []byte, mode fs.FileMode, opts ...WriteOption) error {
	if d.root.handle == nil {
		return fs.ErrClosed
	}
	if !validWriteBase(name) {
		return &DestinationError{name}
	}
	w := newWriter(opts...)
	if w.privateStaging || w.stage != nil {
		return fs.ErrInvalid
	}
	return w.createExclusiveAt(&d.root, name, data, mode)
}

// Remove unlinks the entry name, one path component, relative to the held directory. A symbolic link is removed
// itself, never followed, and a directory is never removed. A missing entry returns an error matching fs.ErrNotExist.
func (d *Dir) Remove(name string) error {
	if d.root.handle == nil {
		return fs.ErrClosed
	}
	if err := d.root.Remove(name); err != nil {
		if _, ok := errors.AsType[*DestinationError](err); ok {
			return err
		}
		return &os.PathError{Op: "remove", Path: d.root.path(name), Err: err}
	}
	return nil
}

// OpenFile opens the entry name, one path component, relative to the held directory with flag and, when it creates
// the entry, the permission bits of perm. O_NOFOLLOW and O_CLOEXEC are always added, so a symbolic link at name is
// never followed and no executed child inherits the file. The caller owns the returned file and must close it.
//
// An open with O_CREATE and without O_EXCL that fails with ENOENT is repeated with the same name, flag and perm a
// few times, asking for less than 1.8 ms of sleep in all, while fstat of the held directory still reports a link. A
// repeat that succeeds opens the entry present at name at that moment, with the original flag and perm: it accepts
// an entry another opener created meanwhile, and a truncating flag, if one was passed, applies to that entry. An
// open with O_EXCL is not repeated, because a repeat could refuse an entry the failed attempt had itself created.
// A held directory whose fstat fails or reports no link stops the repeats at once. Any other error, or ENOENT once
// the repeats are used up, is returned unchanged. There is no context to end the repeats; their bound keeps them
// short.
func (d *Dir) OpenFile(name string, flag int, perm os.FileMode) (*os.File, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	return d.root.openRepeatingCreate(name, flag, perm, d.root.OpenFile)
}

// OpenFileFollowing opens one leaf with the legacy follow-final-link behavior.
// The caller owns the returned file. The directory descriptor remains the parent operand.
func (d *Dir) OpenFileFollowing(name string, flags int, mode fs.FileMode) (*os.File, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	if !validBase(name) {
		return nil, &DestinationError{name}
	}
	fd, err := retryEINTR(func() (int, error) {
		return unix.Openat(int(d.root.handle.Fd()), name, flags|unix.O_CLOEXEC, uint32(mode.Perm()))
	})
	runtime.KeepAlive(d)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: d.root.path(name), Err: err}
	}
	return os.NewFile(uintptr(fd), d.root.path(name)), nil
}

// Names lists the entries of the held directory through a fresh open of it, so that every listing starts at its beginning.
//
// The listing holds every entry name except "." and "..", each once, in no promised order. A symbolic link is listed
// by its own name and never followed.
func (d *Dir) Names() ([]string, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	names, err := d.root.entryNames()
	if err != nil {
		if _, ok := errors.AsType[*os.PathError](err); ok {
			return nil, err
		}
		return nil, &os.PathError{Op: "list", Path: d.root.handle.Name(), Err: err}
	}
	return names, nil
}

// Stat returns the file information of the held directory itself.
//
// It reports fstat of the held descriptor, so its Sys value is a *syscall.Stat_t carrying the owner and the POSIX mode.
func (d *Dir) Stat() (fs.FileInfo, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	return d.root.handle.Stat()
}

// OpenChildDir opens the directory name, one path component, relative to the held directory and returns it as its own
// Dir. With create, a missing name is first made with the permission bits of perm, subject to the creation mask. An
// existing symbolic link to a directory is followed; a link at name is never followed once name was found missing, so
// a dangling link is left as it is and its target is never created. The caller must close the returned Dir.
//
// An invalid name is refused with a [DestinationError]. The mode and owner of the directory opened are neither judged
// nor changed; Stat of the returned Dir shows them. The returned Dir stays usable after d is closed.
func (d *Dir) OpenChildDir(name string, create bool, perm fs.FileMode) (*Dir, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	if !validBase(name) || strings.ContainsRune(name, 0) {
		return nil, &DestinationError{name}
	}
	// Relative to the held descriptor, an existing entry is opened as the kernel resolves it; a missing one is made
	// with mkdirat and then opened without following a link, so a link put at name meanwhile is never followed.
	fd, err := openDirectoryAt(int(d.root.handle.Fd()), name, create, perm)
	runtime.KeepAlive(d)
	if err != nil {
		if pathErr, ok := errors.AsType[*os.PathError](err); ok {
			pathErr.Path = d.root.path(name)
		}
		return nil, err
	}
	return &Dir{root: directory{os.NewFile(uintptr(fd), d.root.path(name))}}, nil
}

// OpenChildDirNoFollow opens or creates a single real child of a held directory.
// The caller owns the returned directory. Neither open follows a link.
func (d *Dir) OpenChildDirNoFollow(name string, create bool, mode fs.FileMode) (*Dir, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	if !validBase(name) || strings.ContainsRune(name, 0) {
		return nil, &DestinationError{name}
	}
	fd, err := openDirectoryAtFlags(int(d.root.handle.Fd()), name, create, mode, directoryFlags|unix.O_NOFOLLOW)
	runtime.KeepAlive(d)
	if err != nil {
		return nil, &os.PathError{Op: "open directory", Path: d.root.path(name), Err: err}
	}
	return &Dir{root: directory{os.NewFile(uintptr(fd), d.root.path(name))}}, nil
}

// OpenRegular opens the regular file name, one path component, relative to the held directory for reading, without
// following a symbolic link at name and without blocking; any other kind of entry is refused with a *NonRegularError.
// It reads nothing. The caller must close the returned file.
//
// The kind is judged by descriptor-relative metadata of name taken without following a link, then by fstat of the
// opened file. The one open error it reads is ELOOP, which says that a symbolic link was put at name after the
// metadata was read, and it is refused as nonregular; no other kind is inferred from the error of an open. An invalid
// name is refused with a [DestinationError], and a missing name gives an error matching fs.ErrNotExist.
func (d *Dir) OpenRegular(name string) (*os.File, error) {
	if d.root.handle == nil {
		return nil, fs.ErrClosed
	}
	if strings.ContainsRune(name, 0) {
		return nil, &DestinationError{name}
	}
	return d.openRegular(name, nil)
}
