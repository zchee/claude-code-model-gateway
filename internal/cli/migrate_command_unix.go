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

package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
)

const (
	installMaxBinaryBytes = 512 << 20
	installCopyChunk      = 1 << 20
	installLockName       = ".model-gateway-install.lock"
	installLockPoll       = 20 * time.Millisecond
	installVersionBound   = 5 * time.Second
)

// errInstallLockBusy identifies contention at the install lock's acquisition deadline.
var errInstallLockBusy = errors.New("install lock busy")

type migrateInstallBackup struct {
	Path string `json:"path"`
	Dev  uint64 `json:"dev"`
	Ino  uint64 `json:"ino"`
}

func readBoundedRegularNoFollow(path string, limit int64) ([]byte, error) {
	if path == "" || !filepath.IsAbs(path) {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrInvalid}
	}
	var fd int
	var err error
	for {
		fd, err = unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		return nil, errors.Join(&os.PathError{Op: "fcntl", Path: path, Err: err}, unix.Close(fd))
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		return nil, &fs.PathError{Op: "read", Path: path, Err: fs.ErrInvalid}
	}
	if st.Size > limit {
		return nil, fmt.Errorf("%s: exceeds %d bytes", path, limit)
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s: exceeds %d bytes", path, limit)
	}
	return data, nil
}

func installBinary(ctx context.Context, sourceBinary, stableBinary, journalDir string, environ []string, ver string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, p := range []string{sourceBinary, stableBinary, journalDir} {
		if p == "" || !filepath.IsAbs(p) || filepath.Clean(p) != p {
			return fmt.Errorf("install: invalid path %q", p)
		}
	}

	backupRaw, err := readBoundedRegularNoFollow(filepath.Join(journalDir, "install-backup.json"), maxMigrateFileBytes)
	if err != nil {
		return fmt.Errorf("read install-backup.json: %w", err)
	}

	binDir := filepath.Dir(stableBinary)
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		return err
	}
	binFile, err := openOwnedDir(binDir)
	if err != nil {
		return err
	}
	defer func() { _ = binFile.Close() }()

	lock, err := acquireBinInstallLock(ctx, binFile)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()

	if err := ensureInstallBackup(stableBinary, int(binFile.Fd()), backupRaw); err != nil {
		return err
	}

	srcFD, srcSize, err := openSourceForInstall(sourceBinary)
	if err != nil {
		return err
	}
	srcFile := os.NewFile(uintptr(srcFD), sourceBinary)
	defer func() { _ = srcFile.Close() }()

	stageName := ".model-gateway-stage-" + rand.Text()
	stagePath := filepath.Join(binDir, stageName)
	stageFD, err := retryInstallEINTR(func() (int, error) {
		return unix.Openat(int(binFile.Fd()), stageName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	})
	if err != nil {
		return &os.PathError{Op: "create", Path: stagePath, Err: err}
	}
	stageFile := os.NewFile(uintptr(stageFD), stagePath)
	published := false
	defer func() {
		if !published {
			_ = os.Remove(stagePath)
		}
	}()

	if err := copyInstallExact(ctx, stageFile, srcFile, srcSize); err != nil {
		return errors.Join(err, stageFile.Close())
	}
	if err := stageFile.Chmod(0o755); err != nil {
		return errors.Join(err, stageFile.Close())
	}
	if err := stageFile.Sync(); err != nil {
		return errors.Join(err, stageFile.Close())
	}
	if err := stageFile.Close(); err != nil {
		return err
	}

	if selfinstall.CheckRelease(ver) == nil {
		if err := verifyInstalledRelease(ctx, stagePath, binDir, environ, ver); err != nil {
			return err
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := retryInstallEINTR(func() (int, error) {
		return 0, unix.Renameat(int(binFile.Fd()), stageName, int(binFile.Fd()), filepath.Base(stableBinary))
	}); err != nil {
		return &os.LinkError{Op: "rename", Old: stagePath, New: stableBinary, Err: err}
	}
	published = true
	return fsyncDirFD(int(binFile.Fd()))
}

func openOwnedDir(dir string) (*os.File, error) {
	fd, err := retryInstallEINTR(func() (int, error) {
		return unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		return nil, &os.PathError{Op: "open directory", Path: dir, Err: err}
	}
	f := os.NewFile(uintptr(fd), dir)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, errors.Join(&os.PathError{Op: "fstat", Path: dir, Err: err}, f.Close())
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFDIR {
		return nil, errors.Join(fmt.Errorf("install: %s is not a directory", dir), f.Close())
	}
	if st.Uid != uint32(os.Geteuid()) {
		return nil, errors.Join(fmt.Errorf("install: %s is not owned by the current user", dir), f.Close())
	}
	if st.Mode&0o022 != 0 {
		return nil, errors.Join(fmt.Errorf("install: %s is writable by its group or others", dir), f.Close())
	}
	return f, nil
}

func acquireBinInstallLock(ctx context.Context, bin *os.File) (*os.File, error) {
	lockPath := filepath.Join(bin.Name(), installLockName)
	flags := unix.O_RDWR | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC
	var fd int
	var err error
	for range 8 {
		fd, err = retryInstallEINTR(func() (int, error) {
			return unix.Openat(int(bin.Fd()), installLockName, flags|unix.O_CREAT|unix.O_EXCL, 0o600)
		})
		if err == nil || !errors.Is(err, unix.EEXIST) {
			break
		}
		fd, err = retryInstallEINTR(func() (int, error) {
			return unix.Openat(int(bin.Fd()), installLockName, flags, 0)
		})
		if !errors.Is(err, unix.ENOENT) {
			break
		}
	}
	if err != nil {
		return nil, &os.PathError{Op: "open install lock", Path: lockPath, Err: err}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		return nil, errors.Join(&os.PathError{Op: "fcntl", Path: lockPath, Err: err}, unix.Close(fd))
	}
	lock := os.NewFile(uintptr(fd), lockPath)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, errors.Join(&os.PathError{Op: "fstat", Path: lockPath, Err: err}, lock.Close())
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG || st.Uid != uint32(os.Geteuid()) || st.Mode&0o022 != 0 {
		return nil, errors.Join(fmt.Errorf("install: unsafe lock file %s", lockPath), lock.Close())
	}
	for {
		_, err := retryInstallEINTR(func() (int, error) {
			return 0, unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		})
		if err == nil {
			return lock, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			return nil, errors.Join(&os.PathError{Op: "lock", Path: lockPath, Err: err}, lock.Close())
		}
		timer := time.NewTimer(installLockPoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, errors.Join(ctx.Err(), lock.Close())
		case <-timer.C:
		}
	}
}

func ensureInstallBackup(stableBinary string, binFD int, backupRaw []byte) error {
	trimmed := bytes.TrimSuffix(backupRaw, []byte{'\n'})
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	var rec migrateInstallBackup
	if err := json.Unmarshal(trimmed, &rec); err != nil {
		return fmt.Errorf("decode install-backup.json: %w", err)
	}
	var dstSt unix.Stat_t
	if err := unix.Lstat(stableBinary, &dstSt); err == nil && uint64(dstSt.Dev) == rec.Dev && dstSt.Ino == rec.Ino {
		if _, err := os.Lstat(rec.Path); errors.Is(err, fs.ErrNotExist) {
			if err := os.Link(stableBinary, rec.Path); err != nil {
				return fmt.Errorf("create backup hard link: %w", err)
			}
			if syncErr := fsyncDirFD(binFD); syncErr != nil {
				return syncErr
			}
		}
	}
	var bkSt unix.Stat_t
	if err := unix.Lstat(rec.Path, &bkSt); err != nil {
		return fmt.Errorf("missing required backup %s: %w", rec.Path, err)
	}
	if uint64(bkSt.Dev) != rec.Dev || bkSt.Ino != rec.Ino {
		return errors.New("journal is inconsistent")
	}
	return nil
}

func openSourceForInstall(path string) (int, int64, error) {
	fd, err := retryInstallEINTR(func() (int, error) {
		return unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		return 0, 0, &os.PathError{Op: "open", Path: path, Err: err}
	}
	if err := unix.SetNonblock(fd, false); err != nil {
		return 0, 0, errors.Join(&os.PathError{Op: "fcntl", Path: path, Err: err}, unix.Close(fd))
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return 0, 0, errors.Join(&os.PathError{Op: "fstat", Path: path, Err: err}, unix.Close(fd))
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG || st.Size > installMaxBinaryBytes {
		return 0, 0, errors.Join(fmt.Errorf("install: invalid source binary %s", path), unix.Close(fd))
	}
	return fd, st.Size, nil
}

func copyInstallExact(ctx context.Context, dst, src *os.File, size int64) error {
	buf := make([]byte, min(installCopyChunk, max(size, 1)))
	for offset := int64(0); offset < size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := int(min(int64(len(buf)), size-offset))
		if m, err := src.ReadAt(buf[:n], offset); m < n {
			return fmt.Errorf("install: short read at %d/%d: %w", offset+int64(m), size, err)
		}
		if _, err := dst.Write(buf[:n]); err != nil {
			return err
		}
		offset += int64(n)
	}
	var probe [1]byte
	m, err := src.ReadAt(probe[:], size)
	if m != 0 {
		return fmt.Errorf("install: source %s grew beyond %d bytes during copy", src.Name(), size)
	}
	if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func verifyInstalledRelease(ctx context.Context, stagedPath, dir string, environ []string, wantVer string) error {
	vCtx, cancel := context.WithTimeout(ctx, installVersionBound)
	defer cancel()
	cmd := exec.CommandContext(vCtx, stagedPath, "version")
	cmd.Dir = dir
	cmd.Env = environ
	cmd.WaitDelay = time.Second
	var out bytes.Buffer
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("verify installed release version: %w", err)
	}
	if strings.TrimSpace(out.String()) != wantVer {
		return fmt.Errorf("installed binary reported version %q, want %q", strings.TrimSpace(out.String()), wantVer)
	}
	return nil
}

func fsyncDirFD(fd int) error {
	_, err := retryInstallEINTR(func() (int, error) {
		return 0, unix.Fsync(fd)
	})
	return err
}

func retryInstallEINTR(call func() (int, error)) (int, error) {
	for {
		n, err := call()
		if !errors.Is(err, unix.EINTR) {
			return n, err
		}
	}
}
