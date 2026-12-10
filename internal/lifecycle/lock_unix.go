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

package lifecycle

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
	"uuid"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

const lockName = "lifecycle.lock"

func openAt(dir *os.File, name string, flags int, mode uint32) (*os.File, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, flags|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, mode)
	runtime.KeepAlive(dir)
	if err != nil {
		return nil, &os.PathError{Op: "openat", Path: name, Err: err}
	}
	return os.NewFile(uintptr(fd), name), nil
}

// openOwner pins a validated token so reap can verify the same entry after the process probe.
func openOwner(dir *os.File) (owner *Owner, token *os.File) {
	names, err := dir.Readdirnames(2)
	if err != nil || len(names) != 1 {
		return nil, nil
	}
	file, err := openAt(dir, names[0], unix.O_RDONLY|unix.O_NOCTTY, 0)
	if err != nil {
		return nil, nil
	}
	defer func() {
		if token == nil {
			_ = file.Close()
		}
	}()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, nil
	}
	data, err := io.ReadAll(file)
	var record Owner
	if err != nil || !decodeRecord(data, &record) || record.Token != names[0] {
		return nil, nil
	}
	return &record, file
}

func removeOwned(parent, dir *os.File, name, token string, pins ...*os.File) {
	if len(pins) != 0 && !sameLockEntry(dir, pins[0], token, unix.S_IFREG) {
		return
	}
	if !sameLockDirectory(parent, dir, name) {
		return
	}
	if unix.Unlinkat(int(dir.Fd()), token, 0) == nil && sameLockDirectory(parent, dir, name) {
		_ = unix.Unlinkat(int(parent.Fd()), name, unix.AT_REMOVEDIR)
	}
	runtime.KeepAlive(parent)
	runtime.KeepAlive(dir)
}

func sameLockDirectory(parent, dir *os.File, name string) bool {
	return sameLockEntry(parent, dir, name, unix.S_IFDIR)
}

func sameLockEntry(parent, leaf *os.File, name string, kind uint32) bool {
	var held, named unix.Stat_t
	if unix.Fstat(int(leaf.Fd()), &held) != nil || held.Nlink == 0 {
		return false
	}
	return unix.Fstatat(int(parent.Fd()), name, &named, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		named.Dev == held.Dev && named.Ino == held.Ino && uint32(named.Mode)&unix.S_IFMT == kind
}

func (l Lock) reap(ctx context.Context, parent *os.File) {
	dir, err := openAt(parent, lockName, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		return
	}
	defer func() { _ = dir.Close() }()
	owner, token := openOwner(dir)
	if token != nil {
		defer func() { _ = token.Close() }()
	}
	if Stale(ctx, owner, l.Host, l.Processes) {
		if anchor := configanchor.From(ctx, l.StateDir); anchor != nil && anchor.Check() != nil {
			return
		}
		removeOwned(parent, dir, lockName, owner.Token, token)
	}
}

// Acquire atomically installs a prepared directory and returns a token-specific release.
func (l Lock) Acquire(ctx context.Context) (release func(), err error) {
	if l.Processes == nil {
		l.Processes = nativeProcesses{procinfo.New(nil)}
	}
	state, birth := l.Processes.Lookup(ctx, l.PID)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if state != Alive || birth == "" {
		return nil, errors.New("could not establish lifecycle lock process identity; run doctor")
	}
	if !validStateDir(l.StateDir) {
		return nil, fs.ErrInvalid
	}
	var token string
	if l.NewToken != nil {
		token = l.NewToken()
	} else {
		token = uuid.NewV4().String()
	}
	if !filepath.IsLocal(token) || token == "." || token != filepath.Base(token) {
		return nil, fs.ErrInvalid
	}
	data, err := compactRecord(Owner{Token: token, PID: l.PID, StartedAt: &birth, Host: l.Host})
	if err != nil {
		return nil, err
	}
	observe, _ := ctx.Value(lockObservationKey{}).(lockObservation)
	if observe.beforeOpen != nil {
		observe.beforeOpen()
	}
	anchor := configanchor.From(ctx, l.StateDir)
	var parent *os.File
	if anchor == nil {
		parent, err = atomicfile.OpenDirectoryFile(l.StateDir, 0o777)
	} else {
		if err := anchor.Check(); err != nil {
			return nil, err
		}
		gateway := anchor.Gateway()
		if gateway == nil {
			return nil, fs.ErrNotExist
		}
		parent, err = openAt(gateway, ".", unix.O_RDONLY|unix.O_DIRECTORY, 0)
	}
	if err != nil {
		return nil, err
	}
	defer runtime.KeepAlive(parent) // fd is borrowed across retries and candidate cleanup.
	defer func() {
		if release == nil {
			_ = parent.Close()
		}
	}()
	// Like the legacy protocol, rename assumes other writers in the state directory
	// leave this candidate name bound to our directory until installation.
	candidate := lockName + ".candidate-" + uuid.NewV4().String()
	fd := int(parent.Fd())
	if anchor != nil {
		if err := anchor.Check(); err != nil {
			return nil, err
		}
	}
	if err := unix.Mkdirat(fd, candidate, 0o700); err != nil {
		return nil, err
	}
	dir, err := openAt(parent, candidate, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	var tokenFile *os.File
	defer func() {
		if release == nil {
			if tokenFile != nil {
				removeOwned(parent, dir, candidate, token, tokenFile)
				_ = tokenFile.Close()
			} else if sameLockDirectory(parent, dir, candidate) {
				_ = unix.Unlinkat(fd, candidate, unix.AT_REMOVEDIR)
			}
			_ = dir.Close()
		}
	}()
	if anchor != nil {
		if err := anchor.Check(); err != nil {
			return nil, err
		}
	}
	// This file is private until the directory rename publishes its complete contents.
	tokenFile, err = openAt(dir, token, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	if _, err := tokenFile.Write(data); err != nil {
		return nil, err
	}
	timeout := 15 * time.Second
	if l.Timeout != nil {
		timeout = *l.Timeout
	}
	now := clock(l.Now)
	deadline := now().Add(timeout)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch {
		case !sameLockDirectory(parent, dir, candidate) || !sameLockEntry(dir, tokenFile, token, unix.S_IFREG):
			return nil, configanchor.ErrChanged
		case anchor != nil:
			if err := anchor.Check(); err != nil {
				return nil, err
			}
		}
		// os.Rename and os.Root.Rename refuse even an empty directory on Unix.
		err := unix.Renameat(fd, candidate, fd, lockName)
		if err == nil {
			if observe.afterAcquire != nil {
				observe.afterAcquire(parent)
			}
			if anchor != nil {
				if err := anchor.Check(); err != nil {
					removeOwned(parent, dir, lockName, token, tokenFile)
					_ = tokenFile.Close()
					tokenFile = nil
					return nil, err
				}
			}
			return sync.OnceFunc(func() {
				removeOwned(parent, dir, lockName, token, tokenFile)
				_ = tokenFile.Close()
				_ = dir.Close()
				_ = parent.Close()
			}), nil
		}
		if !errors.Is(err, fs.ErrExist) && !errors.Is(err, unix.ENOTEMPTY) && !errors.Is(err, fs.ErrPermission) {
			return nil, err
		}
		l.reap(ctx, parent)
		if !now().Before(deadline) {
			return nil, l.busy()
		}
		const interval = 50 * time.Millisecond
		if l.Wait != nil {
			if err := l.Wait(ctx, interval); err != nil {
				return nil, err
			}
		} else {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(interval):
			}
		}
	}
}
