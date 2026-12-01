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

//go:build process && darwin

package selfinstall

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const (
	darwinFilesecMagic         uint32 = 0x012cc16d
	darwinFilesecNoACL         uint32 = ^uint32(0)
	darwinACLMaxEntries        uint32 = 128
	darwinFilesecHeaderSize           = 44
	darwinACESize                     = 24
	darwinACEPermit            uint32 = 1
	darwinACEFileInherit       uint32 = 1 << 5
	darwinACEDirInherit        uint32 = 1 << 6
	darwinVnodeReadData        uint32 = 1 << 1
	darwinAttrRefSize                 = 8
	darwinAttrReturnHeaderSize        = 24
)

func attachDarwinACL(t *testing.T, fd int, flags uint32) {
	t.Helper()
	var buf [darwinAttrRefSize + darwinFilesecHeaderSize + darwinACESize]byte
	binary.LittleEndian.PutUint32(buf[0:], darwinAttrRefSize)
	binary.LittleEndian.PutUint32(buf[4:], darwinFilesecHeaderSize+darwinACESize)

	sec := buf[darwinAttrRefSize:]
	binary.LittleEndian.PutUint32(sec[0:], darwinFilesecMagic)
	binary.LittleEndian.PutUint32(sec[36:], 1)
	everyone := [16]byte{0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0x00, 0x00, 0x00, 0x0c}
	copy(sec[44:60], everyone[:])
	binary.LittleEndian.PutUint32(sec[60:], flags)
	binary.LittleEndian.PutUint32(sec[64:], darwinVnodeReadData)

	al := unix.Attrlist{
		Bitmapcount: unix.ATTR_BIT_MAP_COUNT,
		Commonattr:  unix.ATTR_CMN_EXTENDED_SECURITY,
	}
	_, _, errno := unix.Syscall6(
		unix.SYS_FSETATTRLIST, //nolint:staticcheck // x/sys/unix offers no libSystem wrapper of fsetattrlist.
		uintptr(fd),
		uintptr(unsafe.Pointer(&al)),
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(len(buf)),
		uintptr(unix.FSOPT_NOFOLLOW),
		0,
	)
	if errno != 0 {
		t.Fatalf("fsetattrlist ACL: %v", errno)
	}
}

func fgetattrlistExtendedSecurity(fd int, buf []byte) error {
	al := unix.Attrlist{
		Bitmapcount: unix.ATTR_BIT_MAP_COUNT,
		Commonattr:  unix.ATTR_CMN_RETURNED_ATTRS | unix.ATTR_CMN_EXTENDED_SECURITY,
	}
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
		return errno
	}
	return nil
}

func parseDarwinExtendedSecurity(buf []byte) (nonempty bool, err error) {
	if len(buf) < darwinAttrReturnHeaderSize {
		return false, fmt.Errorf("short attribute buffer (%d bytes)", len(buf))
	}
	totalLen := binary.LittleEndian.Uint32(buf[0:4])
	if totalLen > uint32(len(buf)) || totalLen < darwinAttrReturnHeaderSize {
		return false, fmt.Errorf("invalid attribute length %d (buffer %d)", totalLen, len(buf))
	}
	commonReturned := binary.LittleEndian.Uint32(buf[4:8])
	if commonReturned&unix.ATTR_CMN_EXTENDED_SECURITY == 0 {
		return false, nil
	}
	if totalLen < darwinAttrReturnHeaderSize+darwinAttrRefSize {
		return false, errors.New("missing attrreference for extended security")
	}
	relOff := int32(binary.LittleEndian.Uint32(buf[darwinAttrReturnHeaderSize : darwinAttrReturnHeaderSize+4]))
	secLen := binary.LittleEndian.Uint32(buf[darwinAttrReturnHeaderSize+4 : darwinAttrReturnHeaderSize+8])
	if relOff < darwinAttrRefSize {
		return false, fmt.Errorf("invalid extended security offset %d", relOff)
	}
	start := uint64(darwinAttrReturnHeaderSize) + uint64(relOff)
	end := start + uint64(secLen)
	if end > uint64(totalLen) || secLen < darwinFilesecHeaderSize {
		return false, fmt.Errorf("out-of-bounds kauth_filesec [%d:%d] in %d", start, end, totalLen)
	}
	sec := buf[start:end]
	magic := binary.LittleEndian.Uint32(sec[0:4])
	if magic != darwinFilesecMagic {
		return false, fmt.Errorf("unexpected kauth_filesec magic 0x%x", magic)
	}
	entryCount := binary.LittleEndian.Uint32(sec[36:40])
	if entryCount == darwinFilesecNoACL || entryCount == 0 {
		return false, nil
	}
	if entryCount > darwinACLMaxEntries {
		return false, fmt.Errorf("excessive ACL entry count %d", entryCount)
	}
	wantLen := uint64(darwinFilesecHeaderSize) + uint64(entryCount)*uint64(darwinACESize)
	if uint64(secLen) < wantLen {
		return false, fmt.Errorf("truncated kauth_filesec (%d < %d)", secLen, wantLen)
	}
	return true, nil
}

func checkDarwinEmptyACL(fd int) error {
	var buf [4096]byte
	if err := fgetattrlistExtendedSecurity(fd, buf[:]); err != nil {
		return err
	}
	nonempty, err := parseDarwinExtendedSecurity(buf[:])
	if err != nil {
		return err
	}
	if nonempty {
		return errors.New("non-empty extended ACL")
	}
	return nil
}

func darwinOpenNoFollowDir(parentFD int, name string) (int, unix.Stat_t, error) {
	fd, err := unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, unix.Stat_t{}, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != uint32(os.Geteuid()) || st.Mode&0o777 != 0o700 {
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, fmt.Errorf("directory custody mismatch: mode=0%o uid=%d", st.Mode&0o777, st.Uid)
	}
	return fd, st, nil
}

func TestInstallDarwinAnchoredCustodyEndToEnd(t *testing.T) {
	a, b := sinsTRelease("A", "1.0.0"), sinsTRelease("B", "2.0.0")
	t.Run("success: replacement verifies child custody, private 0700 cwd, empty ACL, and fd3==exe", func(t *testing.T) {
		f := sinsTNewFixture(t)
		inherited, err := gatewaytest.NativeParentNonCLOEXECFDs(4)
		if err != nil {
			t.Fatalf("NativeParentNonCLOEXECFDs: %v", err)
		}
		prior := f.placeStable(a)
		source := f.image("model-gateway", b)
		binEntry := sinsTStat(t, f.bin)

		callerBefore, err := os.Stat(".")
		if err != nil {
			t.Fatal(err)
		}
		var drifted atomic.Bool
		stopPoll := make(chan struct{})
		polled := make(chan struct{})
		go func() {
			defer close(polled)
			for {
				cur, err := os.Stat(".")
				if err != nil || !os.SameFile(cur, callerBefore) {
					drifted.Store(true)
				}
				select {
				case <-stopPoll:
					return
				default:
					runtime.Gosched()
				}
			}
		}()

		replaced, err := sinsTInstallCall(t, t.Context(), f.options(source, "2.0.0"))
		close(stopPoll)
		<-polled
		if !replaced || err != nil {
			t.Fatalf("Install() = %v, %v; want true, nil", replaced, err)
		}
		if drifted.Load() {
			t.Errorf("caller or parallel goroutine working directory drifted during Install")
		}
		callerAfter, err := os.Stat(".")
		if err != nil || !os.SameFile(callerAfter, callerBefore) {
			t.Errorf("caller working directory changed across Install")
		}

		stableAfter := sinsTStat(t, f.stable)
		events := f.ctrl.Events()
		if len(events) != 2 {
			t.Fatalf("expected 2 version runs (stage + prior), got %d (%+v)", len(events), events)
		}
		wantByVariant := map[gatewaytest.NativeVariant]sinsTEntry{
			gatewaytest.NativeVariantB: stableAfter,
			gatewaytest.NativeVariantA: prior,
		}
		seen := make(map[gatewaytest.NativeVariant]bool, 2)
		for _, ev := range events {
			seen[ev.Variant] = true
			wantEntry, ok := wantByVariant[ev.Variant]
			if !ok {
				t.Fatalf("unexpected variant %d event: %+v", ev.Variant, ev)
			}
			if !ev.HasFD3 || !ev.HasExe {
				t.Fatalf("variant %d missing fd3/exe observation: %+v", ev.Variant, ev)
			}
			if ev.FD3Dev != wantEntry.Dev || ev.FD3Ino != wantEntry.Inode {
				t.Errorf("variant %d fd3 = %d:%d; want %d:%d", ev.Variant, ev.FD3Dev, ev.FD3Ino, wantEntry.Dev, wantEntry.Inode)
			}
			if ev.ExeDev != ev.FD3Dev || ev.ExeIno != ev.FD3Ino {
				t.Errorf("variant %d exe (%d:%d) != fd3 (%d:%d)", ev.Variant, ev.ExeDev, ev.ExeIno, ev.FD3Dev, ev.FD3Ino)
			}
			if !ev.HasCwd || ev.CwdMode != 0o700 || ev.CwdUID != uint32(os.Geteuid()) {
				t.Errorf("variant %d cwd custody failed: %+v", ev.Variant, ev)
			}
			if ev.CwdACL != gatewaytest.NativeACLEmpty {
				t.Errorf("variant %d cwd ACL = %d; want NativeACLEmpty (%d)", ev.Variant, ev.CwdACL, gatewaytest.NativeACLEmpty)
			}
			if ev.CwdIno == binEntry.Inode {
				t.Errorf("variant %d executed inside publication directory inode %d", ev.Variant, binEntry.Inode)
			}
			if err := gatewaytest.NativeCheckOpenFDs(ev.OpenFDs, ev.FDOverflow, inherited); err != nil {
				t.Errorf("variant %d leaked descriptors across exec: %v", ev.Variant, err)
			}
		}
		if !seen[gatewaytest.NativeVariantA] || !seen[gatewaytest.NativeVariantB] {
			t.Errorf("missing expected variant verification events: %+v", seen)
		}
	})

	t.Run("error: silent child deadline preserves caller cwd", func(t *testing.T) {
		f := sinsTNewFixture(t)
		source := f.image("model-gateway", sinsTImageSpec{Tag: "B", Witness: true, HoldSeconds: sinsTSilentHoldSeconds})
		callerBefore, err := os.Stat(".")
		if err != nil {
			t.Fatal(err)
		}
		replaced, err := sinsTInstallCall(t, t.Context(), f.options(source, "2.0.0"))
		f.checkEnded(true)
		if replaced || err == nil || err.Error() != sinsTUnverified {
			t.Fatalf("Install() = %v, %v; want false, %q", replaced, err, sinsTUnverified)
		}
		callerAfter, err := os.Stat(".")
		if err != nil || !os.SameFile(callerAfter, callerBefore) {
			t.Errorf("caller cwd changed after timed-out child")
		}
	})
}

func TestDarwinAnchoredCustodyDirectory(t *testing.T) {
	parent := t.TempDir()
	parentFD, err := unix.Open(parent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(parentFD) }()

	if err := unix.Mkdirat(parentFD, "tx", 0o700); err != nil {
		t.Fatal(err)
	}
	txFD, st, err := darwinOpenNoFollowDir(parentFD, "tx")
	if err != nil {
		t.Fatalf("valid 0700 custody open refused: %v", err)
	}
	_ = unix.Close(txFD)

	for _, badMode := range []uint32{0o750, 0o711, 0o701, 0o770} {
		name := fmt.Sprintf("bad-0%o", badMode)
		if err := unix.Mkdirat(parentFD, name, badMode); err != nil {
			t.Fatal(err)
		}
		if fd, _, err := darwinOpenNoFollowDir(parentFD, name); err == nil {
			_ = unix.Close(fd)
			t.Errorf("mode 0%o directory was accepted; want refusal", badMode)
		}
	}

	if err := unix.Symlinkat("tx", parentFD, "tx-link"); err != nil {
		t.Fatal(err)
	}
	// XNU returns ENOTDIR instead of ELOOP when O_DIRECTORY|O_NOFOLLOW opens a symlink vnode.
	if fd, _, err := darwinOpenNoFollowDir(parentFD, "tx-link"); !errors.Is(err, unix.ELOOP) && (runtime.GOOS != "darwin" || !errors.Is(err, unix.ENOTDIR)) {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
		t.Errorf("symlink open = %v; want ELOOP or ENOTDIR", err)
	}

	// Verify stat invariance detects directory replacement under parent.
	if err := unix.Renameat(parentFD, "tx", parentFD, "tx-moved"); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkdirat(parentFD, "tx", 0o700); err != nil {
		t.Fatal(err)
	}
	var swapped unix.Stat_t
	if err := unix.Fstatat(parentFD, "tx", &swapped, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatal(err)
	}
	if swapped.Ino == st.Ino {
		t.Fatalf("expected replaced directory inode to differ from %d", st.Ino)
	}
}

func TestDarwinAnchoredACLInspectionAndRefusal(t *testing.T) {
	parent := t.TempDir()
	parentFD, err := unix.Open(parent, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(parentFD) }()

	if err := unix.Mkdirat(parentFD, "clean", 0o700); err != nil {
		t.Fatal(err)
	}
	cleanFD, _, err := darwinOpenNoFollowDir(parentFD, "clean")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(cleanFD) }()
	if err := checkDarwinEmptyACL(cleanFD); err != nil {
		t.Errorf("clean 0700 directory ACL check failed: %v", err)
	}

	// Direct non-empty ACL must be refused.
	if err := unix.Mkdirat(parentFD, "explicit-acl", 0o700); err != nil {
		t.Fatal(err)
	}
	aclFD, _, err := darwinOpenNoFollowDir(parentFD, "explicit-acl")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(aclFD) }()
	attachDarwinACL(t, aclFD, darwinACEPermit)
	if err := checkDarwinEmptyACL(aclFD); err == nil {
		t.Errorf("directory with explicit ACL passed empty-ACL check; want refusal")
	}

	// Inherited ACE on a freshly created 0700 child directory must also be caught and refused.
	if err := unix.Mkdirat(parentFD, "acl-parent", 0o700); err != nil {
		t.Fatal(err)
	}
	aclParentFD, _, err := darwinOpenNoFollowDir(parentFD, "acl-parent")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(aclParentFD) }()
	attachDarwinACL(t, aclParentFD, darwinACEPermit|darwinACEFileInherit|darwinACEDirInherit)
	if err := unix.Mkdirat(aclParentFD, "inherited-child", 0o700); err != nil {
		t.Fatal(err)
	}
	childFD, _, err := darwinOpenNoFollowDir(aclParentFD, "inherited-child")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(childFD) }()
	if err := checkDarwinEmptyACL(childFD); err == nil {
		t.Errorf("0700 subdirectory inheriting parent ACL passed check; want refusal")
	}

	// Truncated fgetattrlist buffer on an ACL-bearing dir must fail closed, never report empty.
	var tiny [darwinAttrReturnHeaderSize + darwinAttrRefSize + 8]byte
	if err := fgetattrlistExtendedSecurity(aclFD, tiny[:]); err == nil {
		if nonempty, perr := parseDarwinExtendedSecurity(tiny[:]); perr == nil && !nonempty {
			t.Errorf("truncated buffer parsed as empty ACL; must fail closed")
		}
	}

	// Malformed parser inputs fail closed.
	var badMagic [64]byte
	binary.LittleEndian.PutUint32(badMagic[0:], 64)
	binary.LittleEndian.PutUint32(badMagic[4:], unix.ATTR_CMN_EXTENDED_SECURITY)
	binary.LittleEndian.PutUint32(badMagic[24:], 8)
	binary.LittleEndian.PutUint32(badMagic[28:], 32)
	if _, err := parseDarwinExtendedSecurity(badMagic[:]); err == nil {
		t.Errorf("short/bad-magic buffer accepted by parser; want refusal")
	}
}

func TestDarwinAnchoredHardLinkCustody(t *testing.T) {
	dir := t.TempDir()
	rootFD, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(rootFD) }()

	if err := unix.Mkdirat(rootFD, "tx", 0o700); err != nil {
		t.Fatal(err)
	}
	txFD, _, err := darwinOpenNoFollowDir(rootFD, "tx")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(txFD) }()

	data, err := gatewaytest.NativeInstallerBytes(sinsTNativeHostEnv(), gatewaytest.NativeVariantA)
	if err != nil {
		t.Fatal(err)
	}
	stagePath := filepath.Join(dir, "stage-a")
	if err := os.WriteFile(stagePath, data, 0o700); err != nil {
		t.Fatal(err)
	}
	priorPath := filepath.Join(dir, "prior-a")
	if err := os.WriteFile(priorPath, data, 0o700); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		src  string
		leaf string
	}{
		{name: "stage", src: "stage-a", leaf: "stage.leaf"},
		{name: "prior", src: "prior-a", leaf: "prior.leaf"},
	} {
		srcFD, err := unix.Openat(rootFD, tc.src, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		var srcStat unix.Stat_t
		if err := unix.Fstat(srcFD, &srcStat); err != nil {
			_ = unix.Close(srcFD)
			t.Fatal(err)
		}
		_ = unix.Close(srcFD)

		if err := unix.Linkat(rootFD, tc.src, txFD, tc.leaf, 0); err != nil {
			t.Fatalf("Linkat(%s): %v", tc.name, err)
		}
		var leafStat unix.Stat_t
		if err := unix.Fstatat(txFD, tc.leaf, &leafStat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			t.Fatal(err)
		}
		if leafStat.Dev != srcStat.Dev || leafStat.Ino != srcStat.Ino || leafStat.Nlink < 2 {
			t.Errorf("%s hard-link identity = (%d:%d nlink=%d); want (%d:%d nlink>=2)",
				tc.name, leafStat.Dev, leafStat.Ino, leafStat.Nlink, srcStat.Dev, srcStat.Ino)
		}
		// Collision on existing leaf must fail with EEXIST without replacing leaf.
		if err := unix.Linkat(rootFD, tc.src, txFD, tc.leaf, 0); !errors.Is(err, unix.EEXIST) {
			t.Errorf("%s collision Linkat = %v; want EEXIST", tc.name, err)
		}
	}

	// Swapped source between open and Linkat is detected via inode comparison and refused.
	swappedPath := filepath.Join(dir, "decoy")
	decoyBytes, err := gatewaytest.NativeInstallerBytes(sinsTNativeHostEnv(), gatewaytest.NativeVariantDecoy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(swappedPath, decoyBytes, 0o700); err != nil {
		t.Fatal(err)
	}
	origFD, err := unix.Openat(rootFD, "stage-a", unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	var wantStat unix.Stat_t
	if err := unix.Fstat(origFD, &wantStat); err != nil {
		_ = unix.Close(origFD)
		t.Fatal(err)
	}
	_ = unix.Close(origFD)

	if err := unix.Renameat(rootFD, "decoy", rootFD, "stage-a"); err != nil {
		t.Fatal(err)
	}
	if err := unix.Linkat(rootFD, "stage-a", txFD, "mismatch.leaf", 0); err != nil {
		t.Fatal(err)
	}
	var gotStat unix.Stat_t
	if err := unix.Fstatat(txFD, "mismatch.leaf", &gotStat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatal(err)
	}
	if gotStat.Ino == wantStat.Ino {
		t.Errorf("mismatch test did not observe distinct inode after source swap")
	}
	if err := unix.Unlinkat(txFD, "mismatch.leaf", 0); err != nil {
		t.Errorf("cleanup mismatched leaf: %v", err)
	}
}

func TestDarwinPthreadFchdirIsolationAndMovedAnchor(t *testing.T) {
	ctrl, err := gatewaytest.PrepareNativeInstaller(sinsTNativeHostEnv())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctrl.Close() }()
	ctrl.SetPlan(gatewaytest.NativeVariantA, gatewaytest.NativeInstallerPlan{Stdout: []byte("1.0.0\n")})

	root := t.TempDir()
	rootFD, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(rootFD) }()

	if err := unix.Mkdirat(rootFD, "tx-anchor", 0o700); err != nil {
		t.Fatal(err)
	}
	txFD, txStat, err := darwinOpenNoFollowDir(rootFD, "tx-anchor")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(txFD) }()

	data, err := gatewaytest.NativeInstallerBytes(sinsTNativeHostEnv(), gatewaytest.NativeVariantA)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "src"), data, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := unix.Linkat(rootFD, "src", txFD, "leaf", 0); err != nil {
		t.Fatal(err)
	}

	callerBefore, err := os.Stat(".")
	if err != nil {
		t.Fatal(err)
	}

	// Move the anchored tx directory while txFD stays open; relative ./leaf launch must still succeed.
	if err := unix.Renameat(rootFD, "tx-anchor", rootFD, "tx-moved"); err != nil {
		t.Fatal(err)
	}

	type threadOutcome struct {
		setErr     error
		resetErr   error
		parallelOK bool
		resetOK    bool
		unlocked   bool
		startErr   error
		stdout     string
		waitErr    error
	}

	runCycle := func(failReset bool) threadOutcome {
		done := make(chan threadOutcome, 1)
		go func() {
			var out threadOutcome
			defer func() { done <- out }()

			runtime.LockOSThread()
			out.setErr = unix.PthreadFchdir(txFD)
			if out.setErr != nil {
				runtime.UnlockOSThread()
				out.unlocked = true
				return
			}

			parallelCh := make(chan bool, 1)
			go func() {
				cur, perr := os.Stat(".")
				parallelCh <- perr == nil && os.SameFile(cur, callerBefore)
			}()
			out.parallelOK = <-parallelCh

			stdinNull, derr := os.Open(os.DevNull)
			if derr != nil {
				out.startErr = derr
			} else {
				stderrNull, werr := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
				if werr != nil {
					out.startErr = werr
				} else {
					r, w, perr := os.Pipe()
					if perr != nil {
						out.startErr = perr
					} else {
						srcOpen, oerr := os.Open(filepath.Join(root, "src"))
						if oerr != nil {
							out.startErr = oerr
						} else {
							attr := &os.ProcAttr{
								Env:   []string{gatewaytest.NativeInstallerTokenKey + "=" + ctrl.Token()},
								Files: []*os.File{stdinNull, w, stderrNull, srcOpen},
							}
							proc, serr := os.StartProcess("./leaf", []string{"model-gateway", "version"}, attr)
							out.startErr = serr
							_ = w.Close()
							if serr == nil {
								b, _ := io.ReadAll(r)
								out.stdout = string(b)
								st, werr := proc.Wait()
								out.waitErr = werr
								if werr == nil && !st.Success() {
									out.waitErr = fmt.Errorf("exit %d", st.ExitCode())
								}
							}
							_ = srcOpen.Close()
						}
						_ = r.Close()
					}
					_ = stderrNull.Close()
				}
				_ = stdinNull.Close()
			}

			if failReset {
				out.resetErr = errors.New("injected reset failure")
			} else {
				out.resetErr = unix.PthreadFchdir(-1)
			}
			after, aerr := os.Stat(".")
			out.resetOK = aerr == nil && os.SameFile(after, callerBefore)
			if out.resetErr == nil && out.resetOK {
				// Only unlock the OS thread back to Go's scheduler when reset succeeded and cwd matches.
				runtime.UnlockOSThread()
				out.unlocked = true
			}
		}()
		return <-done
	}

	normal := runCycle(false)
	if normal.setErr != nil || !normal.parallelOK || normal.startErr != nil || normal.waitErr != nil {
		t.Fatalf("normal moved-anchor PthreadFchdir cycle failed: setErr=%v parallelOK=%t startErr=%v waitErr=%v stdout=%q", normal.setErr, normal.parallelOK, normal.startErr, normal.waitErr, normal.stdout)
	}
	if normal.stdout != "1.0.0\n" {
		t.Errorf("normal child stdout = %q; want 1.0.0\\n", normal.stdout)
	}
	if !normal.resetOK || !normal.unlocked {
		t.Errorf("normal cycle did not cleanly reset and unlock thread: %+v", normal)
	}

	events := ctrl.Events()
	if len(events) != 1 || !events[0].HasCwd || events[0].CwdIno != txStat.Ino || events[0].ExeIno != events[0].FD3Ino {
		t.Errorf("moved-anchor child event = %+v; want cwd ino %d and exe==fd3", events, txStat.Ino)
	}

	// Failed reset must retire the locked OS thread without calling UnlockOSThread, leaving caller cwd intact.
	retired := runCycle(true)
	if retired.resetErr == nil || retired.unlocked || !retired.parallelOK {
		t.Errorf("failed-reset cycle = %+v; expected retired locked thread without unlock", retired)
	}
	callerAfter, err := os.Stat(".")
	if err != nil || !os.SameFile(callerAfter, callerBefore) {
		t.Errorf("caller working directory changed after PthreadFchdir cycles")
	}
}
