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

//go:build darwin

package selfinstall

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	darwinTxPrefix             = ".model-gateway-tx-"
	darwinTxLeafName           = "leaf"
	kauthFilesecMagic   uint32 = 0x012cc16d
	kauthFilesecNoACL   uint32 = ^uint32(0)
	kauthACLMaxEntries  uint32 = 128
	kauthFilesecHdrSize        = 44
	kauthACESize               = 24
	kauthAttrRefSize           = 8
	kauthAttrReturnHdr         = 24
)

// versionTarget holds the private 0700 transaction directory and hard-linked verification leaf anchored to bin.
type versionTarget struct {
	bin          *os.File
	txName       string
	txDir        *os.File
	txID         identity
	txKnown      bool
	leafFile     *os.File
	leafID       identity
	leafActualID identity
	leafKnown    bool
}

// prepareVersionTarget establishes an isolated, custody-checked 0700 transaction directory under bin and links
// entryName into it without following symlinks or overwriting, confirming its dev:ino matches img and that no
// extended ACLs are present on bin, transaction directory, image, or leaf.
func prepareVersionTarget(bin *os.File, entryName string, img *image) (*versionTarget, error) {
	if bin == nil || entryName == "" || img == nil || img.file == nil {
		return nil, errUnverified
	}
	binStat, err := fstatFile(bin)
	if err != nil {
		return nil, errUnverified
	}
	if err := checkOwned(&binStat, bin.Name(), "bin directory", unix.S_IFDIR); err != nil {
		return nil, errUnverified
	}
	if err := verifyEmptyACL(int(bin.Fd())); err != nil {
		return nil, errUnverified
	}

	imgStat, err := fstatFile(img.file)
	if err != nil {
		return nil, errUnverified
	}
	if err := checkOwned(&imgStat, img.file.Name(), "executable image", unix.S_IFREG); err != nil {
		return nil, errUnverified
	}
	if identityOf(&imgStat) != img.id {
		return nil, errUnverified
	}
	if err := verifyEmptyACL(int(img.file.Fd())); err != nil {
		return nil, errUnverified
	}

	txName := darwinTxPrefix + rand.Text()
	_, err = retryEINTR(func() (int, error) {
		return 0, unix.Mkdirat(int(bin.Fd()), txName, 0o700)
	})
	if err != nil {
		return nil, errUnverified
	}
	txPath := filepath.Join(bin.Name(), txName)
	txFD, err := retryEINTR(func() (int, error) {
		return unix.Openat(int(bin.Fd()), txName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		return nil, errUnverified
	}
	vt := &versionTarget{
		bin:    bin,
		txName: txName,
		txDir:  os.NewFile(uintptr(txFD), txPath),
		leafID: img.id,
	}
	txStat, err := fstatFile(vt.txDir)
	if err != nil {
		_ = vt.txDir.Close()
		return nil, errUnverified
	}
	vt.txID = identityOf(&txStat)
	vt.txKnown = true

	if err := checkOwned(&txStat, txPath, "transaction directory", unix.S_IFDIR); err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	if permBits(&txStat)&0o777 != 0o700 {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	if err := verifyEmptyACL(int(vt.txDir.Fd())); err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	if err := expectEntry(bin, txName, vt.txID); err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}

	_, err = retryEINTR(func() (int, error) {
		return 0, unix.Linkat(int(bin.Fd()), entryName, int(vt.txDir.Fd()), darwinTxLeafName, 0)
	})
	if err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}

	leafPath := filepath.Join(txPath, darwinTxLeafName)
	leafFD, err := retryEINTR(func() (int, error) {
		return unix.Openat(int(vt.txDir.Fd()), darwinTxLeafName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	if err := unix.SetNonblock(leafFD, false); err != nil {
		_ = unix.Close(leafFD)
		_ = vt.cleanup()
		return nil, errUnverified
	}
	vt.leafFile = os.NewFile(uintptr(leafFD), leafPath)

	leafStat, err := fstatFile(vt.leafFile)
	if err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	vt.leafActualID = identityOf(&leafStat)
	vt.leafKnown = true

	if err := checkOwned(&leafStat, leafPath, "verification leaf", unix.S_IFREG); err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	if vt.leafActualID != img.id {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	if err := verifyEmptyACL(int(vt.leafFile.Fd())); err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	if err := expectEntry(vt.txDir, darwinTxLeafName, vt.leafID); err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	if err := expectEntry(bin, txName, vt.txID); err != nil {
		_ = vt.cleanup()
		return nil, errUnverified
	}
	return vt, nil
}

// start launches ./leaf inside the held private transaction directory on a locked OS thread using per-thread
// PthreadFchdir, unconditionally restoring process cwd before releasing the OS thread. If reset fails, the OS thread
// is retired without unlocking and any started child is returned to the caller for reaping.
func (vt *versionTarget) start(ctx context.Context, argv []string, attr *os.ProcAttr) (*os.Process, bool, error) {
	if attr == nil || attr.Dir != "" {
		return nil, false, errUnverified
	}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if attempt > 0 {
			if err := vt.recheckBeforeRetry(); err != nil {
				return nil, false, err
			}
		}
		proc, resetFailed, err := vt.startOnce(argv, attr)
		if resetFailed {
			return proc, true, err
		}
		if !errors.Is(err, unix.ETXTBSY) || attempt >= 50 {
			return proc, false, err
		}
		time.Sleep(time.Duration(attempt+1) * time.Millisecond)
	}
}

func (vt *versionTarget) startOnce(argv []string, attr *os.ProcAttr) (*os.Process, bool, error) {
	type outcome struct {
		proc     *os.Process
		startErr error
		resetErr error
	}
	done := make(chan outcome, 1)
	go func() {
		var out outcome
		defer func() { done <- out }()

		runtime.LockOSThread()
		if err := unix.PthreadFchdir(int(vt.txDir.Fd())); err != nil {
			runtime.UnlockOSThread()
			out.startErr = err
			return
		}
		out.proc, out.startErr = os.StartProcess("./"+darwinTxLeafName, argv, attr)
		out.resetErr = unix.PthreadFchdir(-1)
		if out.resetErr == nil {
			runtime.UnlockOSThread()
		}
	}()
	out := <-done
	if out.resetErr != nil {
		return out.proc, true, out.resetErr
	}
	return out.proc, false, out.startErr
}

func (vt *versionTarget) recheckBeforeRetry() error {
	if err := expectEntry(vt.bin, vt.txName, vt.txID); err != nil {
		return errUnverified
	}
	txStat, err := fstatFile(vt.txDir)
	if err != nil || identityOf(&txStat) != vt.txID ||
		checkOwned(&txStat, vt.txDir.Name(), "transaction directory", unix.S_IFDIR) != nil ||
		permBits(&txStat)&0o777 != 0o700 {
		return errUnverified
	}
	if err := verifyEmptyACL(int(vt.txDir.Fd())); err != nil {
		return errUnverified
	}
	if err := expectEntry(vt.txDir, darwinTxLeafName, vt.leafID); err != nil {
		return errUnverified
	}
	leafStat, err := fstatFile(vt.leafFile)
	if err != nil || identityOf(&leafStat) != vt.leafID ||
		checkOwned(&leafStat, vt.leafFile.Name(), "verification leaf", unix.S_IFREG) != nil {
		return errUnverified
	}
	if err := verifyEmptyACL(int(vt.leafFile.Fd())); err != nil {
		return errUnverified
	}
	return nil
}

// cleanup unlinks the verification leaf and removes the private transaction directory relative to held descriptors
// after verifying entry identities.
func (vt *versionTarget) cleanup() error {
	var errs []error
	if vt.txDir != nil {
		wantLeafID := vt.leafID
		if vt.leafKnown {
			wantLeafID = vt.leafActualID
		}
		id, err := entryIdentity(vt.txDir, darwinTxLeafName)
		switch {
		case errors.Is(err, unix.ENOENT):
		case err != nil:
			errs = append(errs, err)
		case id == wantLeafID:
			_, uerr := retryEINTR(func() (int, error) {
				return 0, unix.Unlinkat(int(vt.txDir.Fd()), darwinTxLeafName, 0)
			})
			if uerr != nil && !errors.Is(uerr, unix.ENOENT) {
				errs = append(errs, uerr)
			}
		}
		if vt.leafFile != nil {
			errs = append(errs, vt.leafFile.Close())
			vt.leafFile = nil
		}
		if vt.txKnown {
			id, err := entryIdentity(vt.bin, vt.txName)
			switch {
			case errors.Is(err, unix.ENOENT):
			case err != nil:
				errs = append(errs, err)
			case id == vt.txID:
				_, rerr := retryEINTR(func() (int, error) {
					return 0, unix.Unlinkat(int(vt.bin.Fd()), vt.txName, unix.AT_REMOVEDIR)
				})
				if rerr != nil && !errors.Is(rerr, unix.ENOENT) {
					errs = append(errs, rerr)
				}
			}
		}
		errs = append(errs, vt.txDir.Close())
		vt.txDir = nil
	}
	return errors.Join(errs...)
}

// verifyEmptyACL inspects fd's extended security attribute via fgetattrlist without CGO and accepts only a
// verified absent or empty ACL.
func verifyEmptyACL(fd int) error {
	al := unix.Attrlist{
		Bitmapcount: unix.ATTR_BIT_MAP_COUNT,
		Commonattr:  unix.ATTR_CMN_RETURNED_ATTRS | unix.ATTR_CMN_EXTENDED_SECURITY,
	}
	var buf [4096]byte
	_, err := retryEINTR(func() (int, error) {
		_, _, errno := unix.Syscall6(
			unix.SYS_FGETATTRLIST, //nolint:staticcheck // x/sys/unix offers no libSystem wrapper of fgetattrlist.
			uintptr(fd),
			uintptr(unsafe.Pointer(&al)),
			uintptr(unsafe.Pointer(&buf[0])),
			uintptr(len(buf)),
			uintptr(unix.FSOPT_REPORT_FULLSIZE|unix.FSOPT_NOFOLLOW),
			0,
		)
		if errno != 0 {
			return 0, errno
		}
		return 0, nil
	})
	if err != nil {
		return err
	}
	return verifyEmptyExtendedSecurity(buf[:])
}

func verifyEmptyExtendedSecurity(buf []byte) error {
	if len(buf) < kauthAttrReturnHdr {
		return fmt.Errorf("short extended attribute buffer (%d bytes)", len(buf))
	}
	totalLen := binary.LittleEndian.Uint32(buf[0:4])
	if totalLen > uint32(len(buf)) || totalLen < kauthAttrReturnHdr {
		return fmt.Errorf("invalid extended attribute length %d (buffer %d)", totalLen, len(buf))
	}
	commonReturned := binary.LittleEndian.Uint32(buf[4:8])
	if commonReturned&unix.ATTR_CMN_EXTENDED_SECURITY == 0 {
		return nil
	}
	if totalLen < kauthAttrReturnHdr+kauthAttrRefSize {
		return errors.New("missing attrreference for extended security")
	}
	relOff := int32(binary.LittleEndian.Uint32(buf[kauthAttrReturnHdr : kauthAttrReturnHdr+4]))
	secLen := binary.LittleEndian.Uint32(buf[kauthAttrReturnHdr+4 : kauthAttrReturnHdr+8])
	if relOff < kauthAttrRefSize {
		return fmt.Errorf("invalid extended security offset %d", relOff)
	}
	start := uint64(kauthAttrReturnHdr) + uint64(relOff)
	end := start + uint64(secLen)
	if end > uint64(totalLen) || secLen < kauthFilesecHdrSize {
		return fmt.Errorf("out-of-bounds kauth_filesec [%d:%d] in %d", start, end, totalLen)
	}
	sec := buf[start:end]
	magic := binary.LittleEndian.Uint32(sec[0:4])
	if magic != kauthFilesecMagic {
		return fmt.Errorf("unexpected kauth_filesec magic 0x%x", magic)
	}
	entryCount := binary.LittleEndian.Uint32(sec[36:40])
	if entryCount == kauthFilesecNoACL || entryCount == 0 {
		return nil
	}
	if entryCount > kauthACLMaxEntries {
		return fmt.Errorf("excessive ACL entry count %d", entryCount)
	}
	wantLen := uint64(kauthFilesecHdrSize) + uint64(entryCount)*uint64(kauthACESize)
	if uint64(secLen) < wantLen {
		return fmt.Errorf("truncated kauth_filesec (%d < %d)", secLen, wantLen)
	}
	return fmt.Errorf("non-empty extended ACL (%d entries)", entryCount)
}

// renameNoReplace renames from to to inside dir and fails with EEXIST rather than replace an entry at to. A
// filesystem without the exclusive rename fails the call; nothing falls back to a replacing rename.
func renameNoReplace(dir int, from, to string) error {
	return unix.RenameatxNp(dir, from, dir, to, unix.RENAME_EXCL)
}

// childExited reports whether the direct child pid, which this process has not reaped, has exited. The kernel's
// process table keeps an exited child as a zombie until it is reaped, so reading its state observes the exit without
// consuming it, and the process ID stays the child's own.
func childExited(pid int) (bool, error) {
	p, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return false, err
	}
	if int(p.Proc.P_pid) != pid || int(p.Eproc.Ppid) != unix.Getpid() {
		return false, unix.ECHILD
	}
	switch p.Proc.P_stat { // The states of sys/proc.h.
	case 1, 2, 3, 4: // SIDL, SRUN, SSLEEP, SSTOP.
		return false, nil
	case 5: // SZOMB.
		return true, nil
	default:
		return false, fmt.Errorf("process %d has the unknown state %d", pid, p.Proc.P_stat)
	}
}
