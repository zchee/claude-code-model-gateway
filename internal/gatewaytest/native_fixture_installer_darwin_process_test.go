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

package gatewaytest

import (
	"encoding/binary"
	"os"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

func attachTestDarwinPermitACL(t *testing.T, dir string) {
	t.Helper()
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(fd) }()

	const (
		filesecMagic      = 0x012cc16d
		kauthACEPermit    = 1
		kauthVnodeReadDat = 1 << 1
		attrRefSize       = 8
		filesecSize       = 4 + 16 + 16 + 4 + 4 + 24
	)
	var buf [attrRefSize + filesecSize]byte
	// attrreference_t: offset = 8, length = 68
	binary.LittleEndian.PutUint32(buf[0:], attrRefSize)
	binary.LittleEndian.PutUint32(buf[4:], filesecSize)
	// kauth_filesec: magic, zero owner/group guids, acl_entrycount=1, acl_flags=0, one ACE
	sec := buf[attrRefSize:]
	binary.LittleEndian.PutUint32(sec[0:], filesecMagic)
	binary.LittleEndian.PutUint32(sec[36:], 1)
	binary.LittleEndian.PutUint32(sec[40:], 0)
	// Well-known "everyone" synthetic GUID ABCDEFAB-CDEF-ABCD-EFAB-CDEF0000000C in big-endian byte order.
	everyone := [16]byte{0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0x00, 0x00, 0x00, 0x0c}
	copy(sec[44:60], everyone[:])
	binary.LittleEndian.PutUint32(sec[60:], kauthACEPermit)
	binary.LittleEndian.PutUint32(sec[64:], kauthVnodeReadDat)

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
		t.Fatalf("fsetattrlist ACL on %s: %v", dir, errno)
	}
}

func TestNativeInstallerDarwinCwdACL(t *testing.T) {
	env := hostInstallerEnv(t)
	ctrl, err := PrepareNativeInstaller(env)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ctrl.Close() }()
	ctrl.SetPlan(NativeVariantA, NativeInstallerPlan{Stdout: []byte("1.0.0\n")})

	cleanDir := t.TempDir()
	if err := os.Chmod(cleanDir, 0o700); err != nil {
		t.Fatal(err)
	}
	aclDir := t.TempDir()
	if err := os.Chmod(aclDir, 0o700); err != nil {
		t.Fatal(err)
	}
	attachTestDarwinPermitACL(t, aclDir)

	data, err := NativeInstallerBytes(env, NativeVariantA)
	if err != nil {
		t.Fatal(err)
	}
	binPath, fd3, _ := writeInstallerCopy(t, cleanDir, "acl-probe", data)

	if _, _, code, _ := runInstallerInvocation(t, cleanDir, binPath, fd3, []string{"model-gateway", "version"}, []string{NativeInstallerTokenKey + "=" + ctrl.Token()}); code != 0 {
		t.Fatalf("clean dir run exited %d", code)
	}
	if _, _, code, _ := runInstallerInvocation(t, aclDir, binPath, fd3, []string{"model-gateway", "version"}, []string{NativeInstallerTokenKey + "=" + ctrl.Token()}); code != 0 {
		t.Fatalf("acl dir run exited %d", code)
	}
	events := ctrl.Events()
	if len(events) != 2 {
		t.Fatalf("events = %d; want 2", len(events))
	}
	if events[0].CwdACL != NativeACLEmpty {
		t.Errorf("cleanDir CwdACL = %d; want NativeACLEmpty (%d)", events[0].CwdACL, NativeACLEmpty)
	}
	if events[1].CwdACL != NativeACLNonempty {
		t.Errorf("aclDir CwdACL = %d; want NativeACLNonempty (%d)", events[1].CwdACL, NativeACLNonempty)
	}
}
