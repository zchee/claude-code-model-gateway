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
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// The rows below stage holders only on numbers the test first owns through ReservePort in the shared temporary
// directory, so no other test process is handed those numbers while the rows hold or bind them. The staged
// reservations then run over those numbers with a lock directory of their own.

// stagedPorts returns a candidate source that yields ports in order and then reports that none is left, and the
// numbers it yielded so far.
func stagedPorts(ports ...int) (next func() (int, bool), drawn func() []int) {
	var out []int
	next = func() (int, bool) {
		if len(out) == len(ports) {
			return 0, false
		}
		port := ports[len(out)]
		out = append(out, port)
		return port, true
	}
	return next, func() []int { return out }
}

// portLockState describes the lock of port in dir now: "held" when an open file holds it, "free" when nobody does, or
// why it could not be read, such as a missing lock file.
func portLockState(dir string, port int) string {
	held, err := PortLockHeld(dir, port)
	switch {
	case err != nil:
		return err.Error()
	case held:
		return "held"
	default:
		return "free"
	}
}

// bindAloneNow binds 127.0.0.1:port without SO_REUSEADDR on a socket that never listens and closes it, while
// syscall.ForkLock is held for reading; nil shows that no socket held the endpoint at that moment.
func bindAloneNow(port int) error {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		return os.NewSyscallError("socket", err)
	}
	defer func() { _ = syscall.Close(fd) }()
	return os.NewSyscallError("bind", syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}}))
}

// holdPortLock locks the lock file of port in dir through an open file of its own, until the test ends.
func holdPortLock(t *testing.T, dir string, port int) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, PortLockName(port)), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("test infrastructure: open the lock file of port %d: %v", port, err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("test infrastructure: lock port %d: %v", port, err)
	}
}

// holdPortSocket binds a TCP socket to addr:port, with or without SO_REUSEADDR, listening or not, and keeps it until
// the test ends. The socket is created and marked close-on-exec while syscall.ForkLock is held for reading, so no
// child forked by a parallel test keeps it. Nothing connects to it.
func holdPortSocket(t *testing.T, addr [4]byte, port int, reuseAddr, listen bool) {
	t.Helper()
	syscall.ForkLock.RLock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("test infrastructure: socket for the holder of port %d: %v", port, err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if reuseAddr {
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
			t.Fatalf("test infrastructure: SO_REUSEADDR on the holder of port %d: %v", port, err)
		}
	}
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: addr}); err != nil {
		t.Fatalf("test infrastructure: bind the holder of %v:%d: %v", addr, port, err)
	}
	if listen {
		if err := syscall.Listen(fd, 1); err != nil {
			t.Fatalf("test infrastructure: listen on the holder of %v:%d: %v", addr, port, err)
		}
	}
}

// TestReservePortHandsOutLockedNumbers checks the shared arbiter as the fixtures call it: every number lies in the
// block, no two calls give the same number, the caller holds the number's lock file in the shared directory, and no
// socket holds the number when it is handed out.
func TestReservePortHandsOutLockedNumbers(t *testing.T) {
	tests := map[string]struct {
		calls int
	}{
		"success: successive reservations give distinct numbers of the block, each locked by this test and bound by nobody": {
			calls: 3,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			type handed struct {
				InBlock bool
				Repeat  bool
				Lock    string
				Bind    string
			}
			dir := os.TempDir()
			seen := make(map[int]bool)
			var got, want []handed
			for range tc.calls {
				port := ReservePort(t, dir)
				bind := "free"
				if err := bindAloneNow(port); err != nil {
					bind = err.Error()
				}
				got = append(got, handed{
					InBlock: PortBlockFirst <= port && port <= PortBlockLast,
					Repeat:  seen[port],
					Lock:    portLockState(dir, port),
					Bind:    bind,
				})
				seen[port] = true
				want = append(want, handed{InBlock: true, Lock: "held", Bind: "free"})
				t.Logf("reserved port %d", port)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("reserved numbers mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestReservePortPassesOverHeldNumbers stages one holder on a number the test owns and runs a reservation over that
// number and a second owned one. The held number must be passed over for the stated reason and the second handed
// out. The holders are 127.0.0.1 sockets in each shape a probe can meet, and an IPv4 wildcard socket that is bound
// but never listens, so nothing can connect to it. On Linux and Darwin each holder makes the probe's exclusive bind
// fail with EADDRINUSE: measured on Darwin with an OS probe; on Linux it follows from the bind conflict rules, where a
// bind without SO_REUSEADDR conflicts with any socket bound to the same port on that address or the wildcard address.
func TestReservePortPassesOverHeldNumbers(t *testing.T) {
	tests := map[string]struct {
		hold   func(t *testing.T, dir string, port int)
		reason string
	}{
		"success: a number whose lock file another open file holds is passed over": {
			hold:   holdPortLock,
			reason: portSkipLocked,
		},
		"success: a number a listener holds on 127.0.0.1 is passed over": {
			hold: func(t *testing.T, _ string, port int) {
				holdPortSocket(t, [4]byte{127, 0, 0, 1}, port, true, true)
			},
			reason: portSkipBound,
		},
		"success: a number a socket holds on 127.0.0.1 with SO_REUSEADDR, bound without listening, is passed over": {
			hold: func(t *testing.T, _ string, port int) {
				holdPortSocket(t, [4]byte{127, 0, 0, 1}, port, true, false)
			},
			reason: portSkipBound,
		},
		"success: a number a socket holds on 127.0.0.1 without SO_REUSEADDR, bound without listening, is passed over": {
			hold: func(t *testing.T, _ string, port int) {
				holdPortSocket(t, [4]byte{127, 0, 0, 1}, port, false, false)
			},
			reason: portSkipBound,
		},
		"success: a number a socket holds on the IPv4 wildcard address with SO_REUSEADDR, bound without listening, is passed over": {
			hold: func(t *testing.T, _ string, port int) {
				holdPortSocket(t, [4]byte{0, 0, 0, 0}, port, true, false)
			},
			reason: portSkipBound,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			type outcome struct {
				AloneSkipped []portSkip
				AloneLock    string
				Port         int
				Drawn        []int
				HeldLock     string
				PortLock     string
			}
			held, spare := ReservePort(t, os.TempDir()), ReservePort(t, os.TempDir())
			dir := t.TempDir()
			tc.hold(t, dir, held)

			var got outcome
			alone, _ := stagedPorts(held)
			port, err := reservePort(t, dir, alone, "the staged candidates")
			if exhausted, ok := errors.AsType[*portsExhaustedError](err); ok {
				got.AloneSkipped = exhausted.skipped
			} else {
				t.Errorf("reservation over the held number alone = (%d, %v); want a portsExhaustedError", port, err)
			}
			got.AloneLock = portLockState(dir, held)

			next, drawn := stagedPorts(held, spare)
			got.Port, err = reservePort(t, dir, next, "the staged candidates")
			if err != nil {
				t.Fatalf("reservation over the held number and a free one: %v", err)
			}
			got.Drawn = drawn()
			got.HeldLock = portLockState(dir, held)
			got.PortLock = portLockState(dir, got.Port)

			// The row's own lock holder keeps the held number's lock; every other pass-over leaves its lock free.
			heldLock := "free"
			if tc.reason == portSkipLocked {
				heldLock = "held"
			}
			want := outcome{
				AloneSkipped: []portSkip{{Port: held, Reason: tc.reason}},
				AloneLock:    heldLock,
				Port:         spare,
				Drawn:        []int{held, spare},
				HeldLock:     heldLock,
				PortLock:     "held",
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("reservation over a held number mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestReservePortExhausted checks that a reservation with no number left fails as test infrastructure, names every
// number it passed over and why, and keeps none of their locks.
func TestReservePortExhausted(t *testing.T) {
	tests := map[string]struct {
		among string
	}{
		"error: when every candidate is passed over the reservation fails as test infrastructure and names each number and why": {
			among: "the staged candidates",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			type outcome struct {
				Port    int
				Skipped []portSkip
				Text    string
				Locks   []string
			}
			locked, bound := ReservePort(t, os.TempDir()), ReservePort(t, os.TempDir())
			dir := t.TempDir()
			holdPortLock(t, dir, locked)
			holdPortSocket(t, [4]byte{127, 0, 0, 1}, bound, true, true)

			next, _ := stagedPorts(locked, bound)
			port, err := reservePort(t, dir, next, tc.among)
			if err == nil {
				t.Fatalf("reservation with every candidate held handed out port %d; want an error", port)
			}
			got := outcome{Port: port, Text: err.Error(), Locks: []string{portLockState(dir, locked), portLockState(dir, bound)}}
			if exhausted, ok := errors.AsType[*portsExhaustedError](err); ok {
				got.Skipped = exhausted.skipped
			}
			want := outcome{
				Skipped: []portSkip{{Port: locked, Reason: "locked by another test"}, {Port: bound, Reason: "bound by another socket"}},
				Text:    fmt.Sprintf("test infrastructure: no port left among the staged candidates for this test; passed over port %d (locked by another test), port %d (bound by another socket)", locked, bound),
				Locks:   []string{"held", "free"},
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("exhausted reservation mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestReservePortProbe looks at the probe socket while it exists: it must be bound to 127.0.0.1 and the candidate
// without SO_REUSEADDR, must not listen, and must exist only while syscall.ForkLock is held for reading. A listening
// probe could be copied into a child forked meanwhile and accept a connection there after the probe closed; a probe
// with SO_REUSEADDR binds beside a wildcard holder on Darwin, and beside a bound socket with SO_REUSEADDR that does not
// listen on Linux. The row takes the probe socket from bindProbe, the acquisition the reservation's probe uses, keeps
// it only while it looks, and asks a non-blocking accept: EINVAL on a socket that does not listen, EAGAIN on one that
// listens with nothing pending (measured on Darwin with an OS probe; Linux returns the same by its accept rules).
// Whether syscall.ForkLock can be taken for writing shows the probe's own read hold only when nothing else in the
// process holds the lock, so each row runs alone in a subprocess of its own, where no other test forks or opens
// sockets. After the release the fork lock must be free at once, the number must be bound by nobody, and a
// reservation must hand it out. A probe whose bind fails must leave the fork lock free as well: a read hold kept on
// that path would pass every holder row unnoticed and hang the next fork of the process, so the error row asks for the
// write side without waiting right after the failed bind.
func TestReservePortProbe(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: the probe binds 127.0.0.1 alone, never listens, holds off forks while its socket exists, and is gone afterwards": {
			run: func(t *testing.T) {
				candidate := ReservePort(t, os.TempDir())
				fd, release, err := bindProbe(candidate)
				if err != nil {
					t.Fatalf("bind the probe socket of port %d: %v", candidate, err)
				}
				seen := lookAtProbe(fd)
				release()
				freeAfter := forkLockFreeNow()
				want := probeSeen{Addr: [4]byte{127, 0, 0, 1}, Port: candidate, Accept: "EINVAL", ForkLockFree: false}
				if diff := gocmp.Diff(want, seen); diff != "" {
					t.Errorf("probe socket mismatch (-want +got):\n%s", diff)
				}
				if !freeAfter {
					t.Errorf("syscall.ForkLock could not be taken for writing right after the probe's release; want it free")
				}
				if err := bindAloneNow(candidate); err != nil {
					t.Errorf("after the release a socket still holds port %d: %v", candidate, err)
				}
				next, _ := stagedPorts(candidate)
				if port, err := reservePort(t, t.TempDir(), next, "the staged candidates"); err != nil || port != candidate {
					t.Errorf("reservation after the release = (%d, %v); want (%d, nil)", port, err, candidate)
				}
			},
		},
		"error: a conflicting bind releases the fork lock": {
			run: func(t *testing.T) {
				candidate := ReservePort(t, os.TempDir())
				holdPortSocket(t, [4]byte{127, 0, 0, 1}, candidate, false, false)
				fd, release, err := bindProbe(candidate)
				if err == nil {
					release()
					t.Fatalf("probe bind of port %d beside a bound holder succeeded (descriptor %d); want EADDRINUSE", candidate, fd)
				}
				type outcome struct {
					AddrInUse    bool
					ForkLockFree bool
				}
				got := outcome{AddrInUse: errors.Is(err, syscall.EADDRINUSE), ForkLockFree: forkLockFreeNow()}
				if diff := gocmp.Diff(outcome{AddrInUse: true, ForkLockFree: true}, got); diff != "" {
					t.Errorf("failed probe bind of port %d (error %v) mismatch (-want +got):\n%s", candidate, err, diff)
				}
			},
		},
	}
	RunIsolatedRows(t, slices.Sorted(maps.Keys(tests)), func(t *testing.T, row string) {
		tc, ok := tests[row]
		if !ok {
			t.Fatalf("unknown isolated row %q", row)
		}
		tc.run(t)
	})
}

// forkLockFreeNow reports whether syscall.ForkLock can be taken for writing without waiting, and releases it at once
// when it could.
func forkLockFreeNow() bool {
	if !syscall.ForkLock.TryLock() {
		return false
	}
	syscall.ForkLock.Unlock()
	return true
}

// probeSeen is what TestReservePortProbe saw of a probe socket.
type probeSeen struct {
	Addr         [4]byte
	Port         int
	ReuseAddr    bool
	Accept       string
	ForkLockFree bool
	Errors       []string
}

// lookAtProbe reads a probe socket's bound address, its SO_REUSEADDR option and what a non-blocking accept on it
// returns, and whether syscall.ForkLock could be taken for writing. Raw system calls only. When the socket cannot be
// made non-blocking it returns before the accept, which could otherwise block while the caller holds the lock.
func lookAtProbe(fd int) probeSeen {
	var seen probeSeen
	sa, err := syscall.Getsockname(fd)
	if in4, ok := sa.(*syscall.SockaddrInet4); err == nil && ok {
		seen.Addr, seen.Port = in4.Addr, in4.Port
	} else {
		seen.Errors = append(seen.Errors, fmt.Sprintf("getsockname: %T, %v", sa, err))
	}
	reuse, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR)
	if err != nil {
		seen.Errors = append(seen.Errors, "SO_REUSEADDR: "+err.Error())
	}
	seen.ReuseAddr = reuse != 0
	if err := syscall.SetNonblock(fd, true); err != nil {
		seen.Errors = append(seen.Errors, "set non-blocking: "+err.Error())
		return seen
	}
	nfd, _, err := syscall.Accept(fd)
	switch {
	case err == nil:
		_ = syscall.Close(nfd)
		seen.Accept = "accepted"
	case errors.Is(err, syscall.EINVAL):
		seen.Accept = "EINVAL"
	case errors.Is(err, syscall.EAGAIN):
		seen.Accept = "EAGAIN"
	default:
		seen.Accept = err.Error()
	}
	seen.ForkLockFree = forkLockFreeNow()
	return seen
}

// TestReservePortRelease checks the end of a reservation: when the owning test ends its lock is free again, the lock
// file stays where it was, and the number can be reserved again.
func TestReservePortRelease(t *testing.T) {
	tests := map[string]struct {
		among string
	}{
		"success: a number's lock is released when its test ends, its lock file stays, and the number can be reserved again": {
			among: "the staged candidates",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			type outcome struct {
				During     int
				LockDuring string
				FileAfter  string
				LockAfter  string
				Again      int
			}
			candidate := ReservePort(t, os.TempDir())
			dir := t.TempDir()
			var got outcome
			t.Run("owner", func(t *testing.T) {
				next, _ := stagedPorts(candidate)
				port, err := reservePort(t, dir, next, tc.among)
				if err != nil {
					t.Fatalf("reservation: %v", err)
				}
				got.During, got.LockDuring = port, portLockState(dir, port)
				if got.LockDuring != "held" {
					t.Errorf("lock of port %d while its test runs = %q; want %q", port, got.LockDuring, "held")
				}
			})
			got.FileAfter = "regular file"
			if info, err := os.Lstat(filepath.Join(dir, PortLockName(candidate))); err != nil {
				got.FileAfter = err.Error()
			} else if !info.Mode().IsRegular() {
				got.FileAfter = info.Mode().String()
			}
			got.LockAfter = portLockState(dir, candidate)
			next, _ := stagedPorts(candidate)
			port, err := reservePort(t, dir, next, tc.among)
			if err != nil {
				t.Errorf("second reservation of port %d: %v", candidate, err)
			}
			got.Again = port
			want := outcome{During: candidate, LockDuring: "held", FileAfter: "regular file", LockAfter: "free", Again: candidate}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("released reservation mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
