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

package shadow

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"golang.org/x/sys/unix"
)

var (
	errRecorderInvalidPath   = errors.New("shadow state directory must be clean and absolute")
	errRecorderUnsafeEntry   = errors.New("shadow state entry is not a private regular file")
	errRecorderLocked        = errors.New("shadow state directory is already locked")
	errRecorderInvalidSocket = errors.New("shadow correlation channel requires a Unix stream socket")
)

const (
	soakKeyLen      = 32
	soakOrderMaxLen = 512
)

func recorderValidateRootPath(stateDir string) error {
	if !filepath.IsAbs(stateDir) || filepath.Clean(stateDir) != stateDir || filepath.Dir(stateDir) == stateDir {
		return errRecorderInvalidPath
	}
	return nil
}

func recorderLockDir(stateDir string) (*os.File, error) {
	if err := recorderValidateRootPath(stateDir); err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := reportRetry(func() error { return unix.Lstat(stateDir, &st) }); err != nil {
		return nil, err
	}
	fd, err := reportOpenDirectory(unix.AT_FDCWD, stateDir, &st)
	if err != nil {
		return nil, err
	}
	if err := reportRetry(func() error { return unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) }); err != nil {
		_ = unix.Close(fd)
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, errRecorderLocked
		}
		return nil, err
	}
	return os.NewFile(uintptr(fd), stateDir), nil
}

func recorderUnlockDir(root *os.File) error {
	if root == nil {
		return nil
	}
	fd := int(root.Fd())
	_ = reportRetry(func() error { return unix.Flock(fd, unix.LOCK_UN) })
	runtime.KeepAlive(root)
	return root.Close()
}

func recorderVerifyRegularStat(st *unix.Stat_t) bool {
	return st.Mode&unix.S_IFMT == unix.S_IFREG &&
		st.Uid == uint32(os.Geteuid()) &&
		st.Nlink == 1 &&
		st.Mode&0o777 == 0o600
}

func recorderOpenRegularAt(dirFd int, name string, flags int, examined *unix.Stat_t) (*os.File, int64, error) {
	if !recorderVerifyRegularStat(examined) {
		return nil, 0, errRecorderUnsafeEntry
	}
	var fd int
	err := reportRetry(func() error {
		var openErr error
		fd, openErr = unix.Openat(dirFd, name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		return openErr
	})
	if err != nil {
		return nil, 0, err
	}
	var opened unix.Stat_t
	if err := reportRetry(func() error { return unix.Fstat(fd, &opened) }); err != nil {
		_ = unix.Close(fd)
		return nil, 0, err
	}
	if !recorderVerifyRegularStat(&opened) || opened.Dev != examined.Dev || opened.Ino != examined.Ino {
		_ = unix.Close(fd)
		return nil, 0, errRecorderUnsafeEntry
	}
	return os.NewFile(uintptr(fd), name), opened.Size, nil
}

func recorderReadBoundedRegularAt(dirFd int, name string, limit int64) ([]byte, error) {
	var st unix.Stat_t
	if err := reportRetry(func() error { return unix.Fstatat(dirFd, name, &st, unix.AT_SYMLINK_NOFOLLOW) }); err != nil {
		return nil, err
	}
	f, size, err := recorderOpenRegularAt(dirFd, name, unix.O_RDONLY|unix.O_NONBLOCK, &st)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if size > limit {
		return nil, errRecorderUnsafeEntry
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != size || int64(len(data)) > limit {
		return nil, errRecorderUnsafeEntry
	}
	return data, nil
}

func recorderReadKeyReadOnly(stateDir string) ([]byte, error) {
	if err := recorderValidateRootPath(stateDir); err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := reportRetry(func() error { return unix.Lstat(stateDir, &st) }); err != nil {
		return nil, err
	}
	rootFd, err := reportOpenDirectory(unix.AT_FDCWD, stateDir, &st)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(rootFd) }()
	key, err := recorderReadBoundedRegularAt(rootFd, "soak.key", soakKeyLen)
	if err != nil {
		return nil, err
	}
	if len(key) != soakKeyLen {
		return nil, errRecorderUnsafeEntry
	}
	return key, nil
}

func recorderReadExistingKey(root *os.File) ([]byte, error) {
	rootFd := int(root.Fd())
	defer runtime.KeepAlive(root)
	key, err := recorderReadBoundedRegularAt(rootFd, "soak.key", soakKeyLen)
	if err != nil {
		return nil, err
	}
	if len(key) != soakKeyLen {
		return nil, errRecorderUnsafeEntry
	}
	return key, nil
}

func recorderIsNotExist(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, os.ErrNotExist)
}

func recorderCreateKeyAt(root *os.File) ([]byte, error) {
	rootFd := int(root.Fd())
	defer runtime.KeepAlive(root)
	key := make([]byte, soakKeyLen)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	var fd int
	err := reportRetry(func() error {
		var openErr error
		fd, openErr = unix.Openat(rootFd, "soak.key", unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
		return openErr
	})
	if err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
		if cleanup {
			_ = unix.Unlinkat(rootFd, "soak.key", 0)
		}
	}()
	var st unix.Stat_t
	if err := reportRetry(func() error { return unix.Fstat(fd, &st) }); err != nil {
		return nil, err
	}
	if !recorderVerifyRegularStat(&st) {
		return nil, errRecorderUnsafeEntry
	}
	if err := recorderWriteAllFd(fd, key); err != nil {
		return nil, err
	}
	if err := reportRetry(func() error { return unix.Fsync(fd) }); err != nil {
		return nil, err
	}
	if err := unix.Close(fd); err != nil {
		fd = -1
		return nil, err
	}
	fd = -1
	if err := reportRetry(func() error { return unix.Fsync(rootFd) }); err != nil {
		return nil, err
	}
	cleanup = false
	return key, nil
}

func recorderReadOrderAt(root *os.File) ([]byte, bool, error) {
	rootFd := int(root.Fd())
	defer runtime.KeepAlive(root)
	data, err := recorderReadBoundedRegularAt(rootFd, "soak.order", soakOrderMaxLen)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return data, true, nil
}

func recorderWriteOrderAt(root *os.File, data []byte) error {
	rootFd := int(root.Fd())
	defer runtime.KeepAlive(root)
	var st unix.Stat_t
	err := reportRetry(func() error { return unix.Fstatat(rootFd, "soak.order", &st, unix.AT_SYMLINK_NOFOLLOW) })
	if err != nil {
		if !errors.Is(err, unix.ENOENT) {
			return err
		}
	} else if !recorderVerifyRegularStat(&st) {
		return errRecorderUnsafeEntry
	}

	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	tmpName := ".soak.order.tmp." + hex.EncodeToString(nonce[:])
	var fd int
	err = reportRetry(func() error {
		var openErr error
		fd, openErr = unix.Openat(rootFd, tmpName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
		return openErr
	})
	if err != nil {
		return err
	}
	unlinked := false
	cleanup := func() {
		if fd >= 0 {
			_ = unix.Close(fd)
			fd = -1
		}
		if !unlinked {
			_ = unix.Unlinkat(rootFd, tmpName, 0)
			unlinked = true
		}
	}
	if err := recorderWriteAllFd(fd, data); err != nil {
		cleanup()
		return err
	}
	if err := reportRetry(func() error { return unix.Fsync(fd) }); err != nil {
		cleanup()
		return err
	}
	if err := unix.Close(fd); err != nil {
		fd = -1
		cleanup()
		return err
	}
	fd = -1
	if err := reportRetry(func() error { return unix.Renameat(rootFd, tmpName, rootFd, "soak.order") }); err != nil {
		cleanup()
		return err
	}
	unlinked = true
	return reportRetry(func() error { return unix.Fsync(rootFd) })
}

func recorderInspectLogAt(root *os.File) (*os.File, int64, bool, error) {
	rootFd := int(root.Fd())
	defer runtime.KeepAlive(root)
	var st unix.Stat_t
	err := reportRetry(func() error { return unix.Fstatat(rootFd, "logs", &st, unix.AT_SYMLINK_NOFOLLOW) })
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, 0, false, nil
		}
		return nil, 0, false, err
	}
	logsFd, err := reportOpenDirectory(rootFd, "logs", &st)
	if err != nil {
		return nil, 0, false, err
	}
	defer func() { _ = unix.Close(logsFd) }()

	err = reportRetry(func() error { return unix.Fstatat(logsFd, "soak.jsonl", &st, unix.AT_SYMLINK_NOFOLLOW) })
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, 0, false, nil
		}
		return nil, 0, false, err
	}
	f, size, err := recorderOpenRegularAt(logsFd, "soak.jsonl", unix.O_RDONLY|unix.O_NONBLOCK, &st)
	if err != nil {
		return nil, 0, false, err
	}
	return f, size, true, nil
}

func recorderOpenLogAppendAt(root *os.File) (*os.File, error) {
	rootFd := int(root.Fd())
	defer runtime.KeepAlive(root)
	var st unix.Stat_t
	createdDir := false
	err := reportRetry(func() error { return unix.Fstatat(rootFd, "logs", &st, unix.AT_SYMLINK_NOFOLLOW) })
	if err != nil {
		if !errors.Is(err, unix.ENOENT) {
			return nil, err
		}
		if mkErr := unix.Mkdirat(rootFd, "logs", 0o700); mkErr != nil && !errors.Is(mkErr, unix.EEXIST) {
			return nil, mkErr
		}
		createdDir = true
		if err := reportRetry(func() error { return unix.Fstatat(rootFd, "logs", &st, unix.AT_SYMLINK_NOFOLLOW) }); err != nil {
			return nil, err
		}
	}
	logsFd, err := reportOpenDirectory(rootFd, "logs", &st)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(logsFd) }()

	if createdDir {
		if err := reportRetry(func() error { return unix.Fsync(rootFd) }); err != nil {
			return nil, err
		}
	}

	createdFile := false
	err = reportRetry(func() error { return unix.Fstatat(logsFd, "soak.jsonl", &st, unix.AT_SYMLINK_NOFOLLOW) })
	if err != nil {
		if !errors.Is(err, unix.ENOENT) {
			return nil, err
		}
		createdFile = true
	} else if !recorderVerifyRegularStat(&st) {
		return nil, errRecorderUnsafeEntry
	}

	var fd int
	err = reportRetry(func() error {
		var openErr error
		fd, openErr = unix.Openat(logsFd, "soak.jsonl", unix.O_WRONLY|unix.O_CREAT|unix.O_APPEND|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
		return openErr
	})
	if err != nil {
		return nil, err
	}
	var opened unix.Stat_t
	if err := reportRetry(func() error { return unix.Fstat(fd, &opened) }); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	if !recorderVerifyRegularStat(&opened) || (!createdFile && (opened.Dev != st.Dev || opened.Ino != st.Ino)) {
		_ = unix.Close(fd)
		return nil, errRecorderUnsafeEntry
	}
	if createdFile {
		if err := reportRetry(func() error { return unix.Fsync(logsFd) }); err != nil {
			_ = unix.Close(fd)
			return nil, err
		}
	}
	return os.NewFile(uintptr(fd), "soak.jsonl"), nil
}

func recorderAppendLine(f *os.File, line []byte) error {
	for len(line) > 0 {
		n, err := f.Write(line)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		line = line[n:]
	}
	return f.Sync()
}

func recorderWriteAllFd(fd int, data []byte) error {
	for len(data) > 0 {
		n, err := unix.Write(fd, data)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func recorderCheckSocket(socket *os.File) error {
	if socket == nil {
		return errRecorderInvalidSocket
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return errRecorderInvalidSocket
	}
	var checkErr error
	if ctrlErr := raw.Control(func(ufd uintptr) {
		fd := int(ufd)
		if fd <= 2 {
			checkErr = errRecorderInvalidSocket
			return
		}
		var st unix.Stat_t
		if err := reportRetry(func() error { return unix.Fstat(fd, &st) }); err != nil {
			checkErr = errRecorderInvalidSocket
			return
		}
		if st.Mode&unix.S_IFMT != unix.S_IFSOCK {
			checkErr = errRecorderInvalidSocket
			return
		}
		sockType, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
		if err != nil || sockType != unix.SOCK_STREAM {
			checkErr = errRecorderInvalidSocket
			return
		}
		sa, err := unix.Getsockname(fd)
		if err != nil {
			checkErr = errRecorderInvalidSocket
			return
		}
		if _, ok := sa.(*unix.SockaddrUnix); !ok {
			checkErr = errRecorderInvalidSocket
			return
		}
	}); ctrlErr != nil {
		return errRecorderInvalidSocket
	}
	return checkErr
}
