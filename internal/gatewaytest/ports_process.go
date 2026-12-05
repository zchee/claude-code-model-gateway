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

//go:build process && (linux || darwin)

package gatewaytest

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// PortBlockFirst and PortBlockLast bound the block of loopback port numbers that ReservePort hands out. The block lies
// below every ephemeral range in use (Linux 32768-60999, macOS 49152-65535 by default), so the system never gives one
// of its numbers to a socket that binds port zero or connects without binding, and it avoids the gateway's own 18764
// and 18765.
const (
	PortBlockFirst = 21000
	PortBlockLast  = 22999
)

const (
	// portSkipLocked is why a number whose lock file another open file holds was passed over.
	portSkipLocked = "locked by another test"
	// portSkipBound is why a number that a socket already holds was passed over.
	portSkipBound = "bound by another socket"
)

// blockPorts is the state of ReservePort in this process: the next candidate, as an offset into the block, and how
// many candidates were tried. Every candidate is tried once per process, so no number is handed out twice.
var blockPorts struct {
	mu      sync.Mutex
	started bool
	next    int
	tried   int
}

// portSkip is a number that a reservation passed over, and why.
type portSkip struct {
	Port   int
	Reason string
}

// portsExhaustedError reports that a reservation found no number it could hand out, with every number it passed over.
type portsExhaustedError struct {
	among   string
	skipped []portSkip
}

func (e *portsExhaustedError) Error() string {
	passed := "nothing"
	if len(e.skipped) > 0 {
		parts := make([]string, 0, len(e.skipped))
		for _, s := range e.skipped {
			parts = append(parts, "port "+strconv.Itoa(s.Port)+" ("+s.Reason+")")
		}
		passed = strings.Join(parts, ", ")
	}
	return "test infrastructure: no port left among " + e.among + " for this test; passed over " + passed
}

// PortLockName returns the name of the lock file, in the lock directory, that a test holds while it owns port.
func PortLockName(port int) string {
	return "model-gateway-test-port-" + strconv.Itoa(port) + ".lock"
}

// PortLockHeld reports whether an open file holds the lock of port in dir now. It never creates the lock file: a
// missing one is an error. A lock it can take is released before it returns.
func PortLockHeld(dir string, port int) (bool, error) {
	f, err := os.OpenFile(filepath.Join(dir, PortLockName(port)), os.O_RDWR, 0)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	switch {
	case err == nil:
		return false, nil
	case errors.Is(err, unix.EWOULDBLOCK):
		return true, nil
	default:
		return false, fmt.Errorf("lock port %d: %w", port, err)
	}
}

// ReservePort returns a loopback port number from the block PortBlockFirst to PortBlockLast that the calling test owns
// until it ends, for a test that binds the number later or hands it to a process that binds it. dir is the directory
// of the lock files; every test of this repository passes the process's temporary directory, as the os package
// reports it, so that the process tests of every package share them. The caller names it because this package reads
// no process environment itself.
//
// A number from the ephemeral range could be given, between the reservation and the bind, to a connection or a
// port-zero listener of a test running in parallel, and the correct bind that follows would then fail the case. So
// the number comes from a block outside the system's ephemeral range, which is read and checked first, and the
// calling test holds an exclusive lock file for it in dir. A candidate locked by another test is passed over. So is a
// candidate that a socket already holds: the probe binds 127.0.0.1 and the number, without SO_REUSEADDR, on a socket
// that never listens, which fails beside a socket bound to that endpoint on 127.0.0.1 or the IPv4 wildcard address,
// listening or not. The probe socket exists only while syscall.ForkLock is held for reading, so no child that this
// process forks through Go can keep a copy of it, and since it never listens nothing can connect to it. Nothing is
// retried after a number is handed out, and every candidate is tried once per process.
//
// The guard covers cooperating test processes that share dir, as every test process of a venue run does: none of
// them is handed a number another one holds, and none of their probes can be mistaken for a listener. It does not
// cover a service that binds the number after the probe, nor a second job on the host with another temporary
// directory: either can still make the later bind fail, and that failure stays loud, as the case fails rather than
// passing. A test that needs a port occupied by a foreign listener binds that listener first and keeps it.
//
// The lock files are kept on purpose. A lock is released by closing its file; the file is never removed, since a path
// unlinked while another process holds or is about to lock its inode would let a third process lock a new file of
// the same name, and two tests would then hold the same number. The release is registered with t.Cleanup when the
// number is handed out, so it runs after every cleanup the test registers later, such as the one that stops a process
// bound to the number.
func ReservePort(t testing.TB, dir string) int {
	t.Helper()
	const size = PortBlockLast - PortBlockFirst + 1
	blockPorts.mu.Lock()
	defer blockPorts.mu.Unlock()
	if !blockPorts.started {
		low, high, err := ephemeralPortRange()
		if err != nil {
			t.Fatalf("test infrastructure: read the ephemeral port range: %v", err)
		}
		if low <= PortBlockLast && PortBlockFirst <= high {
			t.Fatalf("test infrastructure: the ephemeral port range %d-%d overlaps the test's own ports %d-%d", low, high, PortBlockFirst, PortBlockLast)
		}
		var seed [2]byte
		if _, err := rand.Read(seed[:]); err != nil {
			t.Fatal(err)
		}
		// Test processes start at different candidates, so that they seldom contend for the same lock files.
		blockPorts.next = (int(seed[0])<<8 | int(seed[1])) % size
		blockPorts.started = true
	}
	next := func() (int, bool) {
		if blockPorts.tried >= size {
			return 0, false
		}
		port := PortBlockFirst + blockPorts.next
		blockPorts.next = (blockPorts.next + 1) % size
		blockPorts.tried++
		return port, true
	}
	port, err := reservePort(t, dir, next, fmt.Sprintf("the ports %d to %d", PortBlockFirst, PortBlockLast))
	if err != nil {
		t.Fatal(err)
	}
	return port
}

// reservePort hands out the first candidate from next whose lock file in dir it can lock and that no socket holds,
// and keeps the lock until the test ends. among names the candidates in the error that reports none was left.
func reservePort(t testing.TB, dir string, next func() (int, bool), among string) (int, error) {
	t.Helper()
	var skipped []portSkip
	for {
		port, ok := next()
		if !ok {
			return 0, &portsExhaustedError{among: among, skipped: skipped}
		}
		lock, err := os.OpenFile(filepath.Join(dir, PortLockName(port)), os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			return 0, fmt.Errorf("test infrastructure: open the lock file of port %d: %w", port, err)
		}
		if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			_ = lock.Close()
			if errors.Is(err, unix.EWOULDBLOCK) {
				skipped = append(skipped, portSkip{Port: port, Reason: portSkipLocked})
				continue
			}
			return 0, fmt.Errorf("test infrastructure: lock port %d: %w", port, err)
		}
		if err := probePort(port); err != nil {
			_ = lock.Close()
			if errors.Is(err, syscall.EADDRINUSE) {
				skipped = append(skipped, portSkip{Port: port, Reason: portSkipBound})
				continue
			}
			return 0, fmt.Errorf("test infrastructure: probe port %d: %w", port, err)
		}
		// Closing the file releases the lock.
		t.Cleanup(func() { _ = lock.Close() })
		return port, nil
	}
}

// probePort shows whether a conflicting TCP socket holds 127.0.0.1:port: it binds a probe socket with bindProbe and
// releases it at once. The bind fails with EADDRINUSE beside a conflicting IPv4 TCP socket bound to that endpoint, on
// 127.0.0.1 or the IPv4 wildcard address, listening or not, including a dual-stack listener that occupies it; it shows
// nothing about other sockets.
func probePort(port int) error {
	_, release, err := bindProbe(port)
	if err != nil {
		return err
	}
	release()
	return nil
}

// bindProbe binds a TCP socket that never listens to 127.0.0.1:port, without SO_REUSEADDR, and returns its descriptor
// and the function that closes it. syscall.ForkLock is held for reading from before the socket exists until release
// has closed it, and on every error path the socket is closed before the lock is released. That keeps out of the
// socket's lifetime every fork of this process that Go coordinates through syscall.ForkLock, so no child forked that
// way can hold a copy of it when the test binds the port. The caller must call release once, from the same goroutine,
// and must make only raw system calls before it: net takes the same lock for reading on Darwin, and a reader that
// nests while a fork waits for the lock would deadlock.
func bindProbe(port int) (fd int, release func(), err error) {
	syscall.ForkLock.RLock()
	fd, err = syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		syscall.ForkLock.RUnlock()
		return -1, nil, os.NewSyscallError("socket", err)
	}
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		_ = syscall.Close(fd)
		syscall.ForkLock.RUnlock()
		return -1, nil, os.NewSyscallError("bind", err)
	}
	return fd, func() {
		_ = syscall.Close(fd)
		syscall.ForkLock.RUnlock()
	}, nil
}
