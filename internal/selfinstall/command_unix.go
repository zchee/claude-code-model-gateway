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

package selfinstall

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
)

type homeLock struct {
	anchor    *configanchor.Anchor
	ownAnchor bool
	home      string
}

var legacyRuntimeNames = [...]string{"guardian.pid", "guardian.pid.json", "shim.pid", "shim.pid.json", "proxy.pid", "proxy.pid.json", "lifecycle.lock", "gateway.sock", "intentionally-stopped.json"}

// inspectLegacyRuntime observes only names used by the old runtime. The existence of
// a record, even malformed, vetoes admission; it grants no authority over a PID.
func inspectLegacyRuntime(ctx context.Context, anchor *configanchor.Anchor) (string, error) {
	parent := anchor.LegacyGateway()
	if parent == nil {
		return "", nil
	}
	for _, name := range legacyRuntimeNames {
		_, err := legacyEntryIdentity(ctx, parent, name)
		if !errors.Is(err, fs.ErrNotExist) {
			if err != nil {
				return "", err
			}
			return filepath.Join(anchor.LegacyGatewayPath(), name), nil
		}
	}
	return inspectLegacyProxy(ctx, anchor, parent)
}

// collectLegacyRuntime is a read-only census for doctor, not an admission check.
func collectLegacyRuntime(ctx context.Context, anchor *configanchor.Anchor) []string {
	parent := anchor.LegacyGateway()
	if parent == nil {
		return nil
	}
	var found []string
	for _, name := range legacyRuntimeNames {
		if ctx.Err() != nil {
			return found
		}
		if _, err := legacyEntryIdentity(ctx, parent, name); err == nil {
			found = append(found, filepath.Join(anchor.LegacyGatewayPath(), name))
		}
	}
	if ctx.Err() == nil {
		if path, err := inspectLegacyProxy(ctx, anchor, parent); err == nil && path != "" {
			found = append(found, path)
		}
	}
	return found
}

// runtimeEntryObserverKey lets tests record runtime identity probes without replacing them.
type runtimeEntryObserverKey struct{}

func legacyEntryIdentity(ctx context.Context, parent *os.File, name string) (identity, error) {
	if observe, ok := ctx.Value(runtimeEntryObserverKey{}).(func(string)); ok {
		observe(name)
	}
	return entryIdentity(parent, name)
}

// inspectLegacyProxy checks the legacy proxy name without following a replaced or linked bin directory.
func inspectLegacyProxy(ctx context.Context, anchor *configanchor.Anchor, parent *os.File) (string, error) {
	before, err := legacyEntryIdentity(ctx, parent, "bin")
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	path := filepath.Join(anchor.LegacyGatewayPath(), "bin")
	fd, err := retryEINTR(func() (int, error) {
		return unix.Openat(int(parent.Fd()), "bin", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		return "", &fs.PathError{Op: "open directory", Path: path, Err: err}
	}
	bin := os.NewFile(uintptr(fd), path)
	defer func() { _ = bin.Close() }()
	st, err := fstatFile(bin)
	if err != nil || identityOf(&st) != before {
		return "", anchor.Refuse(path, err)
	}
	if err := checkOwned(&st, path, "legacy bin directory", unix.S_IFDIR); err != nil {
		return "", err
	}
	_, err = legacyEntryIdentity(ctx, bin, "claude-code-proxy")
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	after, checkErr := legacyEntryIdentity(ctx, parent, "bin")
	if checkErr != nil || after != before {
		return "", anchor.Refuse(path, checkErr)
	}
	if err != nil {
		return "", nil
	}
	return filepath.Join(path, "claude-code-proxy"), nil
}

// readBoundedRegularAt uses path only for diagnostics when parent is supplied.
// A nil file info without an error means the named entry was observed absent.
func readBoundedRegularAt(parent *os.File, path string, limit int64) ([]byte, fs.FileInfo, error) {
	dirfd, name := unix.AT_FDCWD, path
	if parent != nil {
		dirfd, name = int(parent.Fd()), filepath.Base(path)
		defer runtime.KeepAlive(parent)
	}
	statNamed := func() (unix.Stat_t, error) {
		var st unix.Stat_t
		_, err := retryEINTR(func() (int, error) { return 0, unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW) })
		return st, err
	}
	before, err := statNamed()
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, &fs.PathError{Op: "stat", Path: path, Err: err}
	}
	if fileType(&before) != unix.S_IFREG || before.Nlink == 0 {
		return nil, nil, &fs.PathError{Op: "verify", Path: path, Err: errors.New("not a linked regular file")}
	}
	if parent != nil {
		if err := checkOwned(&before, path, "launcher", unix.S_IFREG); err != nil {
			return nil, nil, &fs.PathError{Op: "verify", Path: path, Err: err}
		}
	}
	fd, err := retryEINTR(func() (int, error) {
		return unix.Openat(dirfd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC|unix.O_NOCTTY, 0)
	})
	if err != nil {
		return nil, nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		return nil, nil, errors.Join(&fs.PathError{Op: "fcntl", Path: path, Err: err}, unix.Close(fd))
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() { _ = file.Close() }()

	matches := func(st unix.Stat_t, err error) error {
		if err != nil || identityOf(&st) != identityOf(&before) || st.Mode != before.Mode ||
			st.Uid != before.Uid || st.Nlink == 0 || st.Size != before.Size || st.Ctim != before.Ctim || st.Mtim != before.Mtim {
			return &fs.PathError{Op: "verify", Path: path, Err: errors.Join(configanchor.ErrChanged, err)}
		}
		return nil
	}
	if err := matches(fstatFile(file)); err != nil {
		return nil, nil, err
	}
	if before.Size > limit {
		return nil, nil, &fs.PathError{Op: "read", Path: path, Err: fmt.Errorf("file exceeds %d bytes", limit)}
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, nil, &fs.PathError{Op: "read", Path: path, Err: err}
	}
	if int64(len(data)) > limit {
		return nil, nil, &fs.PathError{Op: "read", Path: path, Err: fmt.Errorf("file exceeds %d bytes", limit)}
	}
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	if err := matches(statNamed()); err != nil {
		return nil, nil, err
	}
	return data, info, nil
}

// acquireHomeLock opens the existing user home directory without following a symlink, verifies ownership and
// permissions, and acquires a nonblocking exclusive flock on it.
func acquireHomeLock(home string, anchors ...*configanchor.Anchor) (*homeLock, error) {
	lockFail := func(op string, err error) (*homeLock, error) {
		return nil, &prefixedPathError{prefix: diagLockPrefix, err: &fs.PathError{Op: op, Path: home, Err: err}}
	}
	if !filepath.IsAbs(home) || filepath.Clean(home) != home {
		return lockFail("lock", errors.New("home directory is not a clean absolute path"))
	}
	var anchor *configanchor.Anchor
	owns := len(anchors) == 0
	if owns {
		var err error
		anchor, err = configanchor.Observe(home)
		if err != nil {
			return lockFail("verify", err)
		}
	} else {
		anchor = anchors[0]
	}
	if err := anchor.LockHome(true); err != nil {
		if owns {
			_ = anchor.Close()
		}
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, &prefixedPathError{prefix: diagBusyPrefix, err: &fs.PathError{Op: "lock", Path: home, Err: err}}
		}
		return lockFail("lock", err)
	}
	_, err := fstatFile(anchor.Home())
	if err != nil {
		unlockErr := anchor.UnlockHome()
		if owns {
			unlockErr = errors.Join(unlockErr, anchor.Close())
		}
		return lockFail("verify", errors.Join(err, unlockErr))
	}
	return &homeLock{home: home, anchor: anchor, ownAnchor: owns}, nil
}

// releaseHomeLock marks the lock released, unlocks the flock on the descriptor that took it and then closes that
// descriptor. A child forked while the lock was held shares the descriptor's open file description, and closing
// alone would leave the flock held until every reference to that description is closed: the child drops its copy
// only when it closes it or, the descriptor being close-on-exec, when it executes. The explicit unlock frees the
// flock at once. A failed unlock is returned with its cause, because the lock may then still be held.
func releaseHomeLock(lock *homeLock) error {
	if lock == nil {
		return nil
	}
	err := lock.anchor.UnlockHome()
	if lock.ownAnchor {
		err = errors.Join(err, lock.anchor.Close())
	}
	if err != nil {
		return &prefixedPathError{prefix: diagReleasePrefix, err: &fs.PathError{Op: "unlock", Path: lock.home, Err: err}}
	}
	return nil
}

// homeLockBusy reports whether err is a nonblocking home lock attempt that found the lock held.
func homeLockBusy(err error) bool { return errors.Is(err, unix.EWOULDBLOCK) }

// CheckLegacyLauncherDirectory verifies the legacy launcher parent when it exists, without creating it.
func CheckLegacyLauncherDirectory(anchor *configanchor.Anchor) error {
	if anchor == nil || anchor.LegacyGateway() == nil {
		return nil
	}
	dir := anchor.LegacyGatewayPath()
	st, err := fstatFile(anchor.LegacyGateway())
	if err == nil {
		err = checkOwned(&st, dir, "launcher directory", unix.S_IFDIR)
	}
	if err == nil {
		return nil
	}
	target := filepath.Join(dir, commandLauncherName)
	return &prefixedPathError{prefix: "cannot publish model-gateway command launcher at ", err: &fs.PathError{Op: "publish", Path: target, Err: err}}
}
