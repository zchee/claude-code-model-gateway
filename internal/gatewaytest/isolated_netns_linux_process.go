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

//go:build process && linux

package gatewaytest

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

func configureIsolatedNetNSCmd(cmd *exec.Cmd) (uint64, error) {
	var st unix.Stat_t
	if err := unix.Stat("/proc/self/ns/net", &st); err != nil {
		return 0, fmt.Errorf("stat parent /proc/self/ns/net: %w", err)
	}
	if st.Ino == 0 {
		return 0, errors.New("parent /proc/self/ns/net reported zero inode")
	}
	uid := os.Getuid()
	gid := os.Getgid()
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: unix.CLONE_NEWUSER | unix.CLONE_NEWNET,
		UidMappings: []syscall.SysProcIDMap{
			{ContainerID: uid, HostID: uid, Size: 1},
		},
		GidMappings: []syscall.SysProcIDMap{
			{ContainerID: gid, HostID: gid, Size: 1},
		},
		GidMappingsEnableSetgroups: false,
		AmbientCaps:                []uintptr{unix.CAP_NET_ADMIN},
	}
	return st.Ino, nil
}

func enterIsolatedNetNS(parentIno uint64) error {
	if parentIno == 0 {
		return errors.New("missing parent network namespace inode")
	}
	var st unix.Stat_t
	if err := unix.Stat("/proc/self/ns/net", &st); err != nil {
		return fmt.Errorf("stat child /proc/self/ns/net: %w", err)
	}
	if st.Ino == 0 || st.Ino == parentIno {
		return fmt.Errorf("child shares parent network namespace inode %d", st.Ino)
	}

	ifaces, err := net.Interfaces()
	if err != nil {
		return fmt.Errorf("list interfaces in isolated netns: %w", err)
	}
	var loFound, loInitiallyDown bool
	for _, iface := range ifaces {
		if iface.Name == "lo" && iface.Flags&net.FlagLoopback != 0 {
			loFound = true
			loInitiallyDown = iface.Flags&net.FlagUp == 0
			continue
		}
		if iface.Flags&net.FlagUp != 0 {
			return fmt.Errorf("unexpected up interface %q in fresh netns: %+v", iface.Name, iface)
		}
		addrs, err := iface.Addrs()
		if err != nil {
			return fmt.Errorf("inspect interface %q in fresh netns: %w", iface.Name, err)
		}
		if len(addrs) != 0 {
			return fmt.Errorf("unexpected addresses on non-loopback interface %q in fresh netns: %v", iface.Name, addrs)
		}
	}
	if !loFound {
		return fmt.Errorf("loopback interface missing in fresh netns: %+v", ifaces)
	}
	if !loInitiallyDown {
		return errors.New("expected loopback interface initially down in fresh netns")
	}

	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open netdevice control socket: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()

	ifr, err := unix.NewIfreq("lo")
	if err != nil {
		return err
	}
	if err := unix.IoctlIfreq(fd, unix.SIOCGIFFLAGS, ifr); err != nil {
		return fmt.Errorf("read lo flags: %w", err)
	}
	ifr.SetUint16(ifr.Uint16() | unix.IFF_UP)
	if err := unix.IoctlIfreq(fd, unix.SIOCSIFFLAGS, ifr); err != nil {
		return fmt.Errorf("bring up lo in isolated netns: %w", err)
	}
	if err := unix.IoctlIfreq(fd, unix.SIOCGIFFLAGS, ifr); err != nil {
		return fmt.Errorf("re-read lo flags: %w", err)
	}
	if ifr.Uint16()&unix.IFF_UP == 0 {
		return errors.New("loopback interface stayed down after SIOCSIFFLAGS")
	}

	lo, err := net.InterfaceByName("lo")
	if err != nil {
		return fmt.Errorf("lookup lo after bring-up: %w", err)
	}
	addrs, err := lo.Addrs()
	if err != nil {
		return fmt.Errorf("read lo addresses: %w", err)
	}
	hasLoopbackV4 := false
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if ok && ipNet.IP.Equal(net.IPv4(127, 0, 0, 1)) {
			hasLoopbackV4 = true
			break
		}
	}
	if !hasLoopbackV4 {
		return fmt.Errorf("loopback missing 127.0.0.1 after bring-up: %v", addrs)
	}
	return nil
}
