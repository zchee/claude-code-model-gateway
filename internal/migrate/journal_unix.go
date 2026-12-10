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

package migrate

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
)

// Layout of a published journal under the state directory.
const (
	migrationDirName = "migration"
	manifestName     = "manifest.json"
	eventsName       = "events.jsonl"
	// maxJournalFile bounds the bytes read from one journal file.
	maxJournalFile = 16 << 20
)

// migrationRoot is the opened migration root. Every later lookup is relative
// to this descriptor, so a rename or a symlink placed at its path afterwards
// does not redirect the reads.
type migrationRoot struct {
	dir *os.File
}

// readFlags open for reading only: nothing is created or truncated, a symlink
// at the final component fails instead of being followed, and a FIFO does not
// block the open.
const readFlags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_NOCTTY

// openAt opens name relative to dirfd, retrying an interrupted call.
func openAt(dirfd int, name string, flags int) (int, error) {
	for {
		fd, err := unix.Openat(dirfd, name, flags, 0)
		if !errors.Is(err, unix.EINTR) {
			return fd, err
		}
	}
}

// openMigrationRoot opens the state directory, then the migration root inside
// it without following a symlink. A false found with a nil error means that one
// of the two is proven absent; any other failure is an error.
func openMigrationRoot(stateDir string) (root *migrationRoot, found bool, err error) {
	state, found, err := openStateDir(stateDir)
	if err != nil || !found {
		return nil, false, err
	}
	defer func() { _ = unix.Close(state) }()
	return openMigrationRootAt(state, stateDir)
}

func openAnchoredMigrationRoot(anchor *configanchor.Anchor) (*migrationRoot, bool, error) {
	if err := anchor.Check(); err != nil {
		return nil, false, err
	}
	state := anchor.LegacyGateway()
	if state == nil {
		return nil, false, nil
	}
	fd := int(state.Fd())
	defer runtime.KeepAlive(state)
	if err := checkOwned(fd, anchor.LegacyGatewayPath(), unix.S_IFDIR, 0, 0); err != nil {
		return nil, false, err
	}
	return openMigrationRootAt(fd, anchor.LegacyGatewayPath())
}

func openMigrationRootAt(state int, stateDir string) (*migrationRoot, bool, error) {
	path := filepath.Join(stateDir, migrationDirName)
	fd, err := openAt(state, migrationDirName, readFlags|unix.O_DIRECTORY)
	if errors.Is(err, unix.ENOENT) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, &os.PathError{Op: "open migration root", Path: path, Err: err}
	}
	// Others must not be able to add, rename or remove journals in the root.
	if err := checkOwned(fd, path, unix.S_IFDIR, 0o022, 0); err != nil {
		_ = unix.Close(fd)
		return nil, false, err
	}
	return &migrationRoot{dir: os.NewFile(uintptr(fd), path)}, true, nil
}

// openStateDir opens the clean absolute stateDir one component at a time, each
// relative to the directory opened before it and none through a symbolic link:
// the state directory's components are not resolved through links here, and a
// caller that needs that resolves the path first. Only a component absent from
// its opened parent makes found false. A component that is a symbolic link or
// not a directory, or any other failure, is an error: O_NOFOLLOW and O_DIRECTORY
// make the kernel refuse both on each open. The final descriptor is checked
// with fstat to be a directory owned by the caller.
func openStateDir(stateDir string) (fd int, found bool, err error) {
	fd, err = openAt(unix.AT_FDCWD, "/", unix.O_RDONLY|unix.O_CLOEXEC|unix.O_DIRECTORY)
	if err != nil {
		return -1, false, &os.PathError{Op: "open", Path: "/", Err: err}
	}
	walked := "/"
	for component := range strings.SplitSeq(strings.TrimPrefix(stateDir, "/"), "/") {
		if component == "" {
			continue
		}
		walked = filepath.Join(walked, component)
		next, err := openAt(fd, component, readFlags|unix.O_DIRECTORY)
		_ = unix.Close(fd)
		if errors.Is(err, unix.ENOENT) {
			return -1, false, nil
		}
		if err != nil {
			return -1, false, &os.PathError{Op: "open state directory component", Path: walked, Err: err}
		}
		fd = next
	}
	if err := checkOwned(fd, stateDir, unix.S_IFDIR, 0, 0); err != nil {
		_ = unix.Close(fd)
		return -1, false, err
	}
	return fd, true, nil
}

// checkOwned requires the opened fd to be of type typ, owned by the effective
// user, with exactly the permission bits want among those in mask. Only the
// owner and the POSIX mode are examined, not an extended ACL.
func checkOwned(fd int, path string, typ, mask, want uint32) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return &os.PathError{Op: "stat", Path: path, Err: err}
	}
	mode := uint32(st.Mode)
	if mode&unix.S_IFMT != typ {
		return fmt.Errorf("%s: not a %s", path, typeName(typ))
	}
	if st.Uid != uint32(os.Geteuid()) || mode&mask != want {
		return &os.PathError{Op: "check owner and mode", Path: path, Err: fs.ErrPermission}
	}
	return nil
}

func typeName(typ uint32) string {
	if typ == unix.S_IFDIR {
		return "directory"
	}
	return "regular file"
}

// nextNames returns at most n further entry names of the root, without
// examining any entry, and io.EOF once the listing is complete.
func (r *migrationRoot) nextNames(n int) ([]string, error) {
	return r.dir.Readdirnames(n)
}

// readJournal reads the manifest and the events of the published journal name.
// The journal directory must be a directory of mode 0700 owned by the caller,
// and each file a regular file of mode 0600 owned by the caller, read up to
// maxJournalFile bytes; none is followed through a symlink.
func (r *migrationRoot) readJournal(name string) (manifest, events []byte, err error) {
	path := filepath.Join(r.dir.Name(), name)
	fd, err := openAt(int(r.dir.Fd()), name, readFlags|unix.O_DIRECTORY)
	runtime.KeepAlive(r.dir)
	if err != nil {
		return nil, nil, &os.PathError{Op: "open migration journal", Path: path, Err: err}
	}
	defer func() { _ = unix.Close(fd) }()
	if err := checkOwned(fd, path, unix.S_IFDIR, 0o777, 0o700); err != nil {
		return nil, nil, err
	}
	if manifest, err = readPrivateFile(fd, path, manifestName); err != nil {
		return nil, nil, err
	}
	if events, err = readPrivateFile(fd, path, eventsName); err != nil {
		return nil, nil, err
	}
	return manifest, events, nil
}

// readPrivateFile reads the journal file name in the directory dirfd.
func readPrivateFile(dirfd int, dir, name string) ([]byte, error) {
	path := filepath.Join(dir, name)
	fd, err := openAt(dirfd, name, readFlags)
	if err != nil {
		return nil, &os.PathError{Op: "open migration journal file", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()
	if err := checkOwned(fd, path, unix.S_IFREG, 0o7777, 0o600); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxJournalFile+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxJournalFile {
		return nil, fmt.Errorf("%s: larger than %d bytes", path, maxJournalFile)
	}
	return data, nil
}

func (r *migrationRoot) close() { _ = r.dir.Close() }
