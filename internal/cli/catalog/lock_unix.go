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

package catalog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

const lockFileName = ".catalog.lock"

// readRegularBounded opens path without following a trailing symlink and without blocking on special
// files, verifies it is a regular file, and reads at most limit bytes.
func readRegularBounded(path string, limit int64) ([]byte, error) {
	fd, err := openNoFollowNonBlock(path)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()
	return readVerifiedRegularFile(f, path, limit)
}

func openNoFollowNonBlock(path string) (int, error) {
	flags := unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC
	for {
		fd, err := unix.Open(path, flags, 0)
		if !errors.Is(err, unix.EINTR) {
			return fd, err
		}
	}
}

func readVerifiedRegularFile(f *os.File, path string, limit int64) ([]byte, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, &fs.PathError{Op: "stat", Path: path, Err: err}
	}
	if !info.Mode().IsRegular() {
		return nil, &fs.PathError{Op: "read", Path: path, Err: errors.New("not a regular file")}
	}
	if info.Size() > limit {
		return nil, fmt.Errorf("%s: file exceeds %d-byte limit", path, limit)
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s: file exceeds %d-byte limit", path, limit)
	}
	return data, nil
}

// acquireCatalogLock opens or creates stateDir at mode 0700, opens the permanent 0600 regular lock
// file without following symlinks, and holds an exclusive flock until lock.Close is called.
func acquireCatalogLock(ctx context.Context, stateDir string) (*atomicfile.Dir, *os.File, error) {
	dir, err := atomicfile.OpenDirCreate(stateDir, 0o700)
	if err != nil {
		return nil, nil, err
	}
	lockFile, err := dir.OpenFile(lockFileName, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, nil, errors.Join(err, dir.Close())
	}
	info, err := lockFile.Stat()
	if err != nil {
		return nil, nil, errors.Join(err, lockFile.Close(), dir.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, nil, errors.Join(errors.New("catalog lock is not a regular file"), lockFile.Close(), dir.Close())
	}
	if err := flockExclusive(ctx, int(lockFile.Fd())); err != nil {
		return nil, nil, errors.Join(err, lockFile.Close(), dir.Close())
	}
	return dir, lockFile, nil
}

func flockExclusive(ctx context.Context, fd int) error {
	poll := 5 * time.Millisecond
	for {
		err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return ctx.Err()
		}
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		poll = min(poll*2, 25*time.Millisecond)
	}
}
