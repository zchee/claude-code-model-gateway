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

//go:build linux || darwin

package main

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

// descriptorReads reports that this system has the descriptor-relative, no-follow opens every read and write of the
// tool needs.
const descriptorReads = true

// listBatch is how many directory entries the reader takes at a time. It refuses at the first name that is not a
// candidate, so a crowded directory is never listed in full.
const listBatch = 8

// readChunk is the size of one read from a candidate.
const readChunk = 64 << 10

// The release file's own policy: the path os-release(5) names first, the path it falls back to, and the two spellings
// of the link from the first to the second that distributions ship.
const (
	releaseDir      = "/etc"
	releaseName     = "os-release"
	releaseFallback = "/usr/lib/os-release"
)

var releaseLinks = []string{"../usr/lib/os-release", "/usr/lib/os-release"}

// readCandidates opens the evidence directory without following a link in any component, requires it to be private,
// requires its entries to be exactly the six candidates, and hands every line of each candidate to add. It opens only
// the six literal names, each only after the object behind the name was shown to be a regular file, and never blocks
// on another kind of entry. It writes nothing, and closes every descriptor it opened before it returns.
//
// The directory is private to the effective user, so only that user or the superuser can change its entries, and the
// reader runs after the rehearsal that wrote them has exited. That quiescence is what makes the listing and the six
// files one consistent set. On Linux nothing else depends on it. On darwin, which has no descriptor that pins an entry
// without opening it, the reader also relies on it for the name not changing between the examination of an entry and
// its open; the reader is used there only on a closed, quiescent directory.
func readCandidates(dir string, add func(name string, line int, data []byte) error) error {
	fd, err := openDirectory(dir)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := checkPrivate(fd); err != nil {
		return err
	}
	if err := listCandidates(fd); err != nil {
		return err
	}
	for _, name := range candidateFiles {
		if err := readCandidate(fd, name, add); err != nil {
			return err
		}
	}
	return nil
}

// writeRunnerRecord publishes runner.json in the private evidence directory with mode 0600. It refuses when any entry
// of that name exists, writes the complete record under a fresh name of its own that no other entry has, makes it
// durable, and only then moves it to runner.json with a rename that refuses to replace an existing entry. Nothing is
// ever unlinked.
//
// It runs before the rehearsal service starts, when the workflow is the only writer of the directory. A failure before
// the rename leaves the fresh file under its staged name, an entry that makes the directory a failed set the public
// check refuses. A failure of the directory's sync after the rename can leave runner.json visible though it is not
// known to be durable; the operation still refuses, and the workflow must treat that refusal as a failed run whatever
// the directory shows.
func writeRunnerRecord(dir string, data []byte) error {
	fd, err := openDirectory(dir)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := checkPrivate(fd); err != nil {
		return err
	}
	// Refusing an existing entry before creating anything leaves the directory as found; the rename below is what
	// guarantees that no entry is replaced.
	var st unix.Stat_t
	switch err := unix.Fstatat(fd, runnerFile, &st, unix.AT_SYMLINK_NOFOLLOW); {
	case err == nil:
		return errors.New("an entry of that name already exists")
	case !errors.Is(err, unix.ENOENT):
		return errors.New("the record's name cannot be examined")
	}
	staged := "." + runnerFile + "." + rand.Text()
	out, err := openat(fd, staged, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return errors.New("the record cannot be created")
	}
	// The creation mode passes through the umask; set the exact mode on the descriptor.
	err = unix.Fchmod(out, 0o600)
	if err == nil {
		err = writeAll(out, data)
	}
	if err == nil {
		err = unix.Fsync(out)
	}
	if closeErr := unix.Close(out); err == nil {
		err = closeErr
	}
	if err == nil {
		err = renameNoReplace(fd, staged, runnerFile)
		if errors.Is(err, unix.EEXIST) {
			return errors.New("an entry of that name appeared while the record was written")
		}
	}
	if err == nil {
		err = unix.Fsync(fd)
	}
	if err != nil {
		return errors.New("the record cannot be written completely")
	}
	return nil
}

func writeAll(fd int, data []byte) error {
	for len(data) > 0 {
		n, err := unix.Write(fd, data)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

// openat is unix.Openat retried after an interrupted call.
func openat(dirfd int, name string, flags int, mode uint32) (int, error) {
	for {
		fd, err := unix.Openat(dirfd, name, flags, mode)
		if !errors.Is(err, unix.EINTR) {
			return fd, err
		}
	}
}

// openDirectory opens the clean absolute path dir one component at a time, each relative to the descriptor of the
// previous one and without following a symbolic link, and returns a descriptor of the last component.
func openDirectory(dir string) (int, error) {
	fd, err := openat(unix.AT_FDCWD, "/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, errors.New("the root directory cannot be opened")
	}
	for component := range strings.SplitSeq(strings.TrimPrefix(dir, "/"), "/") {
		if component == "" {
			continue
		}
		next, err := openat(fd, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		_ = unix.Close(fd)
		if err != nil {
			return -1, errors.New("a directory cannot be opened without following a link")
		}
		fd = next
	}
	return fd, nil
}

// checkPrivate requires the opened evidence directory to be a directory owned by the effective user with mode
// exactly 0700.
func checkPrivate(fd int) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return errors.New("the evidence directory cannot be examined")
	}
	mode := uint32(st.Mode)
	if mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != uint32(os.Geteuid()) || mode&0o7777 != 0o700 {
		return errors.New("the evidence directory is not a private directory of the effective user")
	}
	return nil
}

// listCandidates requires the directory's entries to be exactly the six candidate names. It lists through its own
// descriptor of the directory, in small batches, and opens none of the entries.
func listCandidates(dirfd int) error {
	lfd, err := openat(dirfd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return errors.New("the evidence directory cannot be listed")
	}
	list := os.NewFile(uintptr(lfd), "evidence")
	defer func() { _ = list.Close() }()
	present := 0
	for {
		names, err := list.Readdirnames(listBatch)
		for _, name := range names {
			if !slices.Contains(candidateFiles[:], name) {
				return errors.New("the evidence directory holds an entry that is not a candidate")
			}
			present++
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return errors.New("the evidence directory cannot be listed")
		}
	}
	if present != len(candidateFiles) {
		return errors.New("a candidate is missing from the evidence directory")
	}
	return nil
}

// readCandidate opens name through openRegularAt, which refuses anything but a regular file before a data descriptor
// exists, checks that the file is owned by the effective user, with one link and mode exactly 0600, and streams its
// lines to add.
func readCandidate(dirfd int, name string, add func(name string, line int, data []byte) error) error {
	fd, st, err := openCandidate(dirfd, name)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	return readLines(fd, name, st.Size, add)
}

// readCandidateBounded is readCandidate at promotion: the bounds, the read and the final name lookup of the file are
// passed in, and a nil read or lookup is the system call itself. It refuses a file whose bytes delivered through end
// of file differ from the size it had when it was opened. After end of file it examines the opened file again and
// refuses any change of its type, identity, owner, group, mode, link count, size, modification time or change time,
// and then refuses unless name, looked up below dirfd without following a link, still names the opened file's device
// and inode. A file that fails any of these has no verification effect, even though add already saw its lines: the
// caller discards everything it decoded. It neither repairs nor reverses a change it detects. The checks make each
// file one stable object while it is read; they do not make the six files one snapshot.
func readCandidateBounded(dirfd int, name string, bounds candidateReadBounds, add func(name string, line int, data []byte) error) error {
	fd, st, err := openCandidate(dirfd, name)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if bounds.fileBytes > 0 && st.Size > bounds.fileBytes {
		return fmt.Errorf("%s is longer than the byte bound", name)
	}
	if bounds.read == nil {
		bounds.read = unix.Read
	}
	nameID := bounds.nameID
	if nameID == nil {
		nameID = candidateNameID
	}
	delivered, err := readLinesCounted(fd, name, st.Size, bounds, add)
	if err != nil {
		return err
	}
	if delivered != st.Size {
		return fmt.Errorf("%s ended before its size when it was opened", name)
	}
	var end unix.Stat_t
	if err := unix.Fstat(fd, &end); err != nil {
		return fmt.Errorf("%s cannot be examined after it was read", name)
	}
	if end.Dev != st.Dev || end.Ino != st.Ino || end.Mode != st.Mode || end.Uid != st.Uid || end.Gid != st.Gid ||
		end.Nlink != st.Nlink || end.Size != st.Size || end.Mtim != st.Mtim || end.Ctim != st.Ctim {
		return fmt.Errorf("%s changed while it was read", name)
	}
	dev, ino, err := nameID(dirfd, name)
	if err != nil {
		return fmt.Errorf("%s cannot be looked up after it was read", name)
	}
	if dev != uint64(st.Dev) || ino != st.Ino {
		return fmt.Errorf("%s names another file after it was read", name)
	}
	return nil
}

// openCandidate opens name through openRegularAt and checks that the file is owned by the effective user, with one
// link and mode exactly 0600. It returns the open descriptor, which the caller closes, and the file's examination;
// on a refusal it has closed the descriptor.
func openCandidate(dirfd int, name string) (int, unix.Stat_t, error) {
	fd, st, err := openRegularAt(dirfd, name)
	if err != nil {
		return -1, st, fmt.Errorf("%s: %w", name, err)
	}
	mode := uint32(st.Mode)
	switch {
	case st.Uid != uint32(os.Geteuid()):
		err = fmt.Errorf("%s is not owned by the effective user", name)
	case uint64(st.Nlink) != 1:
		err = fmt.Errorf("%s has more than one link", name)
	case mode&0o7777 != 0o600:
		err = fmt.Errorf("%s does not have mode 0600", name)
	}
	if err != nil {
		_ = unix.Close(fd)
		return -1, st, err
	}
	return fd, st, nil
}

// readLines streams the file's lines to add without their line feeds. It refuses a line longer than the record bound
// as soon as the bound is passed, a final line without its line feed, and a file that yields more bytes than its size
// when it was opened. That size is the only bound on the file's total; no quota is added to it.
func readLines(fd int, name string, size int64, add func(name string, line int, data []byte) error) error {
	return readLinesBounded(fd, name, size, candidateReadBounds{read: unix.Read}, add)
}

// readLinesBounded is readLines with the bounds and the read of the file passed in.
func readLinesBounded(fd int, name string, size int64, bounds candidateReadBounds, add func(name string, line int, data []byte) error) error {
	_, err := readLinesCounted(fd, name, size, bounds, add)
	return err
}

// readLinesCounted is readLinesBounded that also returns the number of bytes delivered through end of file. It counts
// every byte it is given, line feeds included, and refuses as soon as the count passes a nonzero byte bound or the
// number of completed lines passes a nonzero row bound, so neither memory nor work grows past them while the file is
// consumed. A zero bound is no bound.
func readLinesCounted(fd int, name string, size int64, bounds candidateReadBounds, add func(name string, line int, data []byte) error) (int64, error) {
	buf := make([]byte, readChunk)
	var pending []byte
	var total int64
	line := 0
	for {
		n, err := bounds.read(fd, buf)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return total, fmt.Errorf("%s cannot be read", name)
		}
		if n == 0 {
			break
		}
		if total += int64(n); total > size {
			return total, fmt.Errorf("%s grew while it was read", name)
		}
		if bounds.fileBytes > 0 && total > bounds.fileBytes {
			return total, fmt.Errorf("%s is longer than the byte bound", name)
		}
		chunk := buf[:n]
		for len(chunk) > 0 {
			end := bytes.IndexByte(chunk, '\n')
			if end < 0 {
				if len(pending)+len(chunk) > maxRecordBytes {
					return total, fmt.Errorf("%s line %d is longer than the record bound", name, line+1)
				}
				pending = append(pending, chunk...)
				break
			}
			if len(pending)+end > maxRecordBytes {
				return total, fmt.Errorf("%s line %d is longer than the record bound", name, line+1)
			}
			line++
			if bounds.fileRows > 0 && line > bounds.fileRows {
				return total, fmt.Errorf("%s holds more lines than the row bound", name)
			}
			if err := add(name, line, append(pending, chunk[:end]...)); err != nil {
				return total, err
			}
			pending = nil
			chunk = chunk[end+1:]
		}
	}
	if len(pending) != 0 {
		return total, fmt.Errorf("%s ends without a line feed", name)
	}
	return total, nil
}

// readStaged reads the clean absolute path of one staged measurement input. Every directory from the root down is
// opened relative to its parent without following a link, the file itself through openRegularAt, and at most limit
// bytes are accepted: a longer file is refused, not cut. Every descriptor is closed before it returns.
func readStaged(path string, limit int) ([]byte, error) {
	if !cleanAbsolute(path) || path == "/" {
		return nil, errors.New("a staged input is not named by a clean absolute path")
	}
	cut := strings.LastIndexByte(path, '/')
	dir, name := path[:cut], path[cut+1:]
	if dir == "" {
		dir = "/"
	}
	dirfd, err := openDirectory(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(dirfd) }()
	return readRegularAt(dirfd, name, limit)
}

// readRelease reads the operating system's release file by its own fixed policy, never by resolving a link: it reads
// /etc/os-release when that is a regular file, and /usr/lib/os-release when /etc/os-release does not exist or is a
// symbolic link whose target is exactly one of the two spellings distributions ship for that path. Any other link,
// and any other kind of entry, is refused. Both files are read like a staged input, at most limit bytes.
func readRelease(limit int) ([]byte, error) {
	etc, err := openDirectory(releaseDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(etc) }()
	var st unix.Stat_t
	err = unix.Fstatat(etc, releaseName, &st, unix.AT_SYMLINK_NOFOLLOW)
	switch {
	case err == nil && uint32(st.Mode)&unix.S_IFMT == unix.S_IFREG:
		return readRegularAt(etc, releaseName, limit)
	case err == nil && uint32(st.Mode)&unix.S_IFMT == unix.S_IFLNK:
		buf := make([]byte, 64)
		n, err := unix.Readlinkat(etc, releaseName, buf)
		if err != nil || n >= len(buf) || !slices.Contains(releaseLinks, string(buf[:n])) {
			return nil, errors.New("the operating system release file is a link the release policy does not name")
		}
	case !errors.Is(err, unix.ENOENT):
		return nil, errors.New("the operating system release file is missing or not a regular file")
	}
	return readStaged(releaseFallback, limit)
}

// readRegularAt reads name in dirfd through openRegularAt, accepting at most limit bytes.
func readRegularAt(dirfd int, name string, limit int) ([]byte, error) {
	fd, st, err := openRegularAt(dirfd, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(fd) }()
	if st.Size > int64(limit) {
		return nil, errors.New("a measurement file is longer than its bound")
	}
	data := make([]byte, 0, st.Size+1)
	buf := make([]byte, min(limit+1, readChunk))
	for {
		n, err := unix.Read(fd, buf)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return nil, errors.New("a measurement file cannot be read")
		}
		if n == 0 {
			return data, nil
		}
		if len(data)+n > limit {
			return nil, errors.New("a measurement file is longer than its bound")
		}
		data = append(data, buf[:n]...)
	}
}
