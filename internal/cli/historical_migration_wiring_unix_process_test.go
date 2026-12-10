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

//go:build process && unix && (darwin || linux)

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

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	engmigrate "github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

const (
	installMaxBinaryBytes = 512 << 20
	installCopyChunk      = 1 << 20
	installLockName       = ".model-gateway-install.lock"
	installLockPoll       = 20 * time.Millisecond
	installVersionBound   = 5 * time.Second
)

type migrateInstallBackup struct {
	Path string `json:"path"`
	Dev  uint64 `json:"dev"`
	Ino  uint64 `json:"ino"`
}

func readBoundedRegularNoFollow(path string, limit int64) ([]byte, error) {
	return readBoundedRegularAt(nil, path, limit)
}

func readBoundedRegularAt(parent *os.File, path string, limit int64) ([]byte, error) {
	if path == "" || !filepath.IsAbs(path) {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrInvalid}
	}
	at, name := unix.AT_FDCWD, path
	if parent != nil {
		at, name = int(parent.Fd()), filepath.Base(path)
	}
	fd, err := retryInstallEINTR(func() (int, error) {
		return unix.Openat(at, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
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

	after, binFile, journal, err := engmigrate.HeldInstallParents(ctx, sourceBinary, stableBinary, journalDir)
	if err != nil {
		return err
	}
	backupPath := filepath.Join(journalDir, "install-backup.json")
	backupRaw, err := readBoundedRegularAt(journal, backupPath, maxMigrateFileBytes)
	if err != nil {
		return fmt.Errorf("read install-backup.json: %w", err)
	}

	binDir := filepath.Dir(stableBinary)
	if binFile == nil {
		if err := os.MkdirAll(binDir, 0o700); err != nil {
			return err
		}
		binFile, err = openOwnedDir(binDir)
		if err != nil {
			return err
		}
		defer func() { _ = binFile.Close() }()
	}
	if err := engmigrate.CheckScope(ctx); err != nil {
		return err
	}
	lock, err := acquireBinInstallLock(ctx, binFile)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = retryInstallEINTR(func() (int, error) { return 0, unix.Flock(int(lock.Fd()), unix.LOCK_UN) })
		_ = lock.Close()
	}()

	if err := engmigrate.CheckScope(ctx); err != nil {
		return err
	}
	if err := ensureInstallBackup(stableBinary, int(binFile.Fd()), backupRaw); err != nil {
		return err
	}

	srcFD, srcSize, err := openSourceForInstall(sourceBinary, after)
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
	var staged unix.Stat_t
	if err := unix.Fstat(stageFD, &staged); err != nil {
		return errors.Join(err, stageFile.Close())
	}
	var pin *os.File
	published := false
	defer func() {
		if !published && migrationStageMatches(binFile, stageName, &staged) {
			_, _ = retryInstallEINTR(func() (int, error) { return 0, unix.Unlinkat(int(binFile.Fd()), stageName, 0) })
		}
		if pin != nil {
			_ = pin.Close()
		}
		_ = stageFile.Close()
	}()

	if err := copyInstallExact(ctx, stageFile, srcFile, srcSize); err != nil {
		return err
	}
	if err := stageFile.Chmod(0o755); err != nil {
		return err
	}
	if err := stageFile.Sync(); err != nil {
		return err
	}
	pinFD, _, err := openSourceForInstall(stagePath, binFile)
	if err != nil {
		return err
	}
	pin = os.NewFile(uintptr(pinFD), stagePath)
	var pinSt unix.Stat_t
	if err := unix.Fstat(pinFD, &pinSt); err != nil || pinSt.Dev != staged.Dev || pinSt.Ino != staged.Ino {
		return errors.Join(configanchor.ErrChanged, err)
	}
	if err := stageFile.Close(); err != nil {
		return err
	}

	if err := engmigrate.CheckScope(ctx); err != nil {
		return err
	}
	if selfinstall.CheckRelease(ver) == nil {
		if anchor := configanchor.From(ctx, filepath.Dir(binDir)); anchor != nil {
			physicalBin := filepath.Join(anchor.PhysicalGateway(), filepath.Base(binDir))
			if err := verifyInstalledRelease(ctx, filepath.Join(physicalBin, stageName), physicalBin, environ, ver); err != nil {
				return errors.Join(engmigrate.CheckScope(ctx), err)
			}
		} else if err := verifyInstalledRelease(ctx, stagePath, binDir, environ, ver); err != nil {
			return err
		}
	}

	if err := errors.Join(ctx.Err(), engmigrate.CheckScope(ctx)); err != nil {
		return err
	}
	if !migrationStageMatches(binFile, stageName, &staged) {
		return &fs.PathError{Op: "verify", Path: stagePath, Err: configanchor.ErrChanged}
	}
	if _, err := retryInstallEINTR(func() (int, error) {
		return 0, unix.Renameat(int(binFile.Fd()), stageName, int(binFile.Fd()), filepath.Base(stableBinary))
	}); err != nil {
		return &os.LinkError{Op: "rename", Old: stagePath, New: stableBinary, Err: err}
	}
	published = true
	return fsyncDirFD(int(binFile.Fd()))
}

func migrationStageMatches(parent *os.File, name string, expected *unix.Stat_t) bool {
	var named unix.Stat_t
	_, err := retryInstallEINTR(func() (int, error) {
		return 0, unix.Fstatat(int(parent.Fd()), name, &named, unix.AT_SYMLINK_NOFOLLOW)
	})
	return err == nil && named.Dev == expected.Dev && named.Ino == expected.Ino && named.Mode&unix.S_IFMT == unix.S_IFREG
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
	base, backup := filepath.Base(stableBinary), filepath.Base(rec.Path)
	counter, ok := strings.CutPrefix(backup, base+".old-prior-")
	if filepath.Dir(rec.Path) != filepath.Dir(stableBinary) || !ok || counter == "" || strings.Trim(counter, "0123456789") != "" {
		return errors.New("journal is inconsistent")
	}
	stat := func(name string, st *unix.Stat_t) error {
		_, err := retryInstallEINTR(func() (int, error) { return 0, unix.Fstatat(binFD, name, st, unix.AT_SYMLINK_NOFOLLOW) })
		return err
	}
	var dstSt, bkSt unix.Stat_t
	if err := stat(base, &dstSt); err == nil && dstSt.Mode&unix.S_IFMT == unix.S_IFREG && uint64(dstSt.Dev) == rec.Dev && dstSt.Ino == rec.Ino {
		if err := stat(backup, &bkSt); errors.Is(err, fs.ErrNotExist) {
			if _, err := retryInstallEINTR(func() (int, error) { return 0, unix.Linkat(binFD, base, binFD, backup, 0) }); err != nil {
				return fmt.Errorf("create backup hard link: %w", err)
			}
			if syncErr := fsyncDirFD(binFD); syncErr != nil {
				return syncErr
			}
		}
	}
	if err := stat(backup, &bkSt); err != nil {
		return fmt.Errorf("missing required backup %s: %w", rec.Path, err)
	}
	if bkSt.Mode&unix.S_IFMT != unix.S_IFREG || uint64(bkSt.Dev) != rec.Dev || bkSt.Ino != rec.Ino {
		return errors.New("journal is inconsistent")
	}
	return nil
}

func openSourceForInstall(path string, parents ...*os.File) (int, int64, error) {
	at, name := unix.AT_FDCWD, path
	if len(parents) != 0 && parents[0] != nil {
		at, name = int(parents[0].Fd()), filepath.Base(path)
	}
	fd, err := retryInstallEINTR(func() (int, error) {
		return unix.Openat(at, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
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
