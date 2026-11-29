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

package serveshim_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/shirou/gopsutil/v4/common"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

const (
	// sffTFakeInode is the socket inode of the listener in a planted process table.
	sffTFakeInode = 77
	// sffTFakeHolder is the pid that owns that listener in a planted process table: above the largest pid Linux can
	// give, so it can be neither this process nor any other.
	sffTFakeHolder = 4194305
	// sffTTimedOutAttempts bounds the attempts of the timed-out row whose lookup expired before it reached the table.
	sffTTimedOutAttempts = 3
)

// sffTWatchState watches the held directory dirfd for completed changes to its entries from now on and returns the
// function that reads what happened so far. The watch names the directory through the held descriptor, so it watches
// the directory the fixture made even if its path were replaced. A queue overflow or a lost watch fails the row as a
// fixture error, as the events would then be incomplete.
func sffTWatchState(t *testing.T, sc *sffTScope, dirfd int) func(t *testing.T) []sffTDirEvent {
	t.Helper()
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		t.Fatalf("test infrastructure: start a directory watch: %v", err)
	}
	sc.own(func() { _ = unix.Close(fd) })
	const mask = unix.IN_MOVED_TO | unix.IN_MOVED_FROM | unix.IN_CLOSE_WRITE | unix.IN_DELETE | unix.IN_CREATE | unix.IN_ONLYDIR
	if _, err := unix.InotifyAddWatch(fd, "/proc/self/fd/"+strconv.Itoa(dirfd), mask); err != nil {
		t.Fatalf("test infrastructure: watch the state directory: %v", err)
	}
	var events []sffTDirEvent
	return func(t *testing.T) []sffTDirEvent {
		t.Helper()
		buf := make([]byte, 64*1024)
		for {
			n, err := unix.Read(fd, buf)
			if errors.Is(err, unix.EAGAIN) {
				return events
			}
			if err != nil {
				t.Fatalf("test infrastructure: read the directory watch: %v", err)
			}
			for off := 0; off+unix.SizeofInotifyEvent <= n; {
				raw := buf[off:]
				m := binary.NativeEndian.Uint32(raw[4:8])
				cookie := binary.NativeEndian.Uint32(raw[8:12])
				size := int(binary.NativeEndian.Uint32(raw[12:16]))
				end := off + unix.SizeofInotifyEvent + size
				if end > n {
					t.Fatalf("test infrastructure: a truncated directory event")
				}
				name := string(bytes.TrimRight(buf[off+unix.SizeofInotifyEvent:end], "\x00"))
				off = end
				switch {
				case m&unix.IN_Q_OVERFLOW != 0:
					t.Fatal("test infrastructure: the directory watch overflowed; its events are incomplete")
				case m&unix.IN_IGNORED != 0:
					t.Fatal("test infrastructure: the directory watch ended; its events are incomplete")
				case m&unix.IN_MOVED_TO != 0:
					events = append(events, sffTDirEvent{kind: sffTRenamedTo, cookie: cookie, name: name})
				case m&unix.IN_CLOSE_WRITE != 0:
					events = append(events, sffTDirEvent{kind: sffTWritten, name: name})
				case m&unix.IN_DELETE != 0:
					events = append(events, sffTDirEvent{kind: sffTRemoved, name: name})
				default:
					events = append(events, sffTDirEvent{kind: sffTOther, cookie: cookie, name: name})
				}
			}
		}
	}
}

// sffTPeerPID returns the pid the kernel recorded for the peer of the Unix connection conn when it connected.
func sffTPeerPID(conn net.Conn) (int, error) {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return 0, fmt.Errorf("a %T is not a Unix connection", conn)
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return 0, err
	}
	var pid int
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		cred, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if err != nil {
			credErr = err
			return
		}
		pid = int(cred.Pid)
	}); err != nil {
		return 0, err
	}
	return pid, credErr
}

// sffTProcRoot makes the directory proc under home with a net directory, holds both, and returns the root's path and
// the held net directory.
func sffTProcRoot(t *testing.T, s *sffTShim) (root string, netFD int) {
	t.Helper()
	sffTPlantDirectory(t, s.homeFD, "sfft-proc")
	root = filepath.Join(s.home, "sfft-proc")
	procFD, _ := sffTOpenDir(t, s.scope, root)
	sffTPlantDirectory(t, procFD, "net")
	netFD, _ = sffTOpenDir(t, s.scope, filepath.Join(root, "net"))
	return root, netFD
}

// sffTWithProcRoot derives a context under which the listener probe reads its tables from root.
func sffTWithProcRoot(root *string) func(context.Context) context.Context {
	return func(ctx context.Context) context.Context {
		return context.WithValue(ctx, common.EnvKey, common.EnvMap{common.HostProcEnvKey: *root})
	}
}

// sffTOpenFIFOWriter opens the planted FIFO tcp in the held directory netFD for writing without blocking and without
// following a link, and returns whether a reader had it open. Only "no reader" and an interrupt mean that none had;
// every other error is returned. The opened descriptor must be the planted FIFO, by device and inode; it is closed at
// once, which lets the reader see the table's end.
func sffTOpenFIFOWriter(netFD int, planted unix.Stat_t) (bool, error) {
	fd, err := unix.Openat(netFD, "tcp", unix.O_WRONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENXIO) || errors.Is(err, unix.EINTR) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open the planted table: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return false, fmt.Errorf("inspect the planted table: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFIFO || st.Dev != planted.Dev || st.Ino != planted.Ino {
		return false, errors.New("the planted table was replaced")
	}
	return true, nil
}

// sffTTimedOutAttempt runs one supervisor whose bind fails and whose listener lookup reads a planted TCP table that is
// a FIFO, which blocks the lookup until its budget ends; the supervisor belongs to sc. It returns the supervisor and
// whether the lookup had reached the table; a reader still blocked on the table is released, also in cleanup.
func sffTTimedOutAttempt(t *testing.T, port int, sc *sffTScope) (*sffTShim, bool) {
	t.Helper()
	var root string
	var netFD int
	var planted unix.Stat_t
	released, tried := false, false
	release := func() (bool, error) {
		if released {
			return true, nil
		}
		// After the first full wait only one more look is taken: a reader that arrives later still finds it.
		bound := stopTBound
		if tried {
			bound = 0
		}
		tried = true
		deadline := time.Now().Add(bound)
		for {
			ok, err := sffTOpenFIFOWriter(netFD, planted)
			if err != nil || ok {
				released = ok
				return ok, err
			}
			if time.Now().After(deadline) {
				return false, nil
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
	s := sffTStart(t, sffTOptions{
		scope: sc,
		env:   map[string]string{"CODEX_GATEWAY_PORT": strconv.Itoa(port), "CODEX_GATEWAY_PROBE_TIMEOUT_MS": "200"},
		plant: func(s *sffTShim) {
			root, netFD = sffTProcRoot(t, s)
			if err := unix.Mkfifoat(netFD, "tcp", 0o600); err != nil {
				t.Fatalf("test infrastructure: make the planted table: %v", err)
			}
			if err := unix.Fstatat(netFD, "tcp", &planted, unix.AT_SYMLINK_NOFOLLOW); err != nil || planted.Mode&unix.S_IFMT != unix.S_IFIFO {
				t.Fatalf("test infrastructure: the planted table is not a FIFO (%v)", err)
			}
			// A lookup still blocked on the table is let go before the held directories are released.
			s.scope.own(func() {
				if _, err := release(); err != nil {
					t.Errorf("test infrastructure: release the planted table's reader: %v", err)
				}
			})
		},
		wrap: sffTWithProcRoot(&root),
	})
	s.awaitDone(t, stopTBound)
	reached, err := release()
	if err != nil {
		t.Fatalf("test infrastructure: %v", err)
	}
	return s, reached
}

// sffTPlatformRows are the rows that need the process table seam of Linux: the listener probe reads its tables from
// the process root a context names, so a row can give it a table whose answer the fixture decides.
func sffTPlatformRows() (map[string]struct{ run func(t *testing.T) }, string) {
	return map[string]struct{ run func(t *testing.T) }{
		"error: a bind failure whose holder lookup times out keeps the diagnostic without a holder": {func(t *testing.T) {
			// The supervisor's context names a process root whose TCP table is a FIFO the fixture owns, so the listener
			// lookup blocks until its budget ends. A lookup that expired before it reached the table proves nothing and
			// is tried again; after the last attempt that is a fixture error. Catches a supervisor that names a holder
			// when the lookup timed out, and one whose timed-out lookup replaces the bind diagnostic.
			// The port stays reserved until every attempt's supervisor was seen to end.
			sc := sffTNewScope(t)
			port := sffTListen(t, sc)
			var attempts []*sffTScope
			sc.settle = func(*testing.T) bool {
				for _, a := range attempts {
					if !a.confirmed {
						return false
					}
				}
				return true
			}
			for n := 1; n <= sffTTimedOutAttempts; n++ {
				// Each attempt's scope is known to the reservation's scope before the attempt can fail.
				attempt := sffTNewScope(t)
				attempts = append(attempts, attempt)
				s, reached := sffTTimedOutAttempt(t, port, attempt)
				if !reached {
					t.Logf("inconclusive attempt %d: the supervisor's lookup expired before it reached the planted table", n)
					continue
				}
				stable := sffTStable(s.home)
				want := fmt.Sprintf(`model-gateway: shim supervisor cannot bind 127.0.0.1:%d: EADDRINUSE; run "%s" stop, then "%s" ensure.`, port, stable, stable)
				if diff := gocmp.Diff(want, sffTResult(s.result)); diff != "" {
					t.Errorf("Run's result (-want +got):\n%s", diff)
				}
				sffTRequireRecord(t, s.sffTHome, os.Getpid(), sffTGeneration, want)
				return
			}
			t.Fatalf("test infrastructure: inconclusive: in %d attempts the supervisor's lookup never reached the planted table", sffTTimedOutAttempts)
		}},
		"error: a bind failure whose lookup identifies another holder names that holder": {func(t *testing.T) {
			// The supervisor's context names a process root whose tables say that a process the fixture made up holds
			// the port, so the lookup's identified result is decided by the fixture; the fixture's own lookup under the
			// same context proves it. Catches a supervisor that leaves the holder out, one that names itself instead,
			// and one that spells the holder's part otherwise.
			sc := sffTNewScope(t)
			port := sffTListen(t, sc)
			var root string
			s := sffTStart(t, sffTOptions{
				scope: sc,
				env:   map[string]string{"CODEX_GATEWAY_PORT": strconv.Itoa(port)},
				plant: func(s *sffTShim) {
					var netFD int
					root, netFD = sffTProcRoot(t, s)
					table := "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n" +
						fmt.Sprintf("   0: 0100007F:%04X 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 %d\n", port, sffTFakeInode)
					sffTWriteNew(t, netFD, "tcp", []byte(table), 0o600)
					procFD, _ := sffTOpenDir(t, s.scope, root)
					sffTPlantDirectory(t, procFD, strconv.Itoa(sffTFakeHolder))
					holderFD, _ := sffTOpenDir(t, s.scope, filepath.Join(root, strconv.Itoa(sffTFakeHolder)))
					sffTPlantDirectory(t, holderFD, "fd")
					fdFD, _ := sffTOpenDir(t, s.scope, filepath.Join(root, strconv.Itoa(sffTFakeHolder), "fd"))
					if err := unix.Symlinkat(fmt.Sprintf("socket:[%d]", sffTFakeInode), fdFD, "3"); err != nil {
						t.Fatalf("test infrastructure: plant the holder's descriptor: %v", err)
					}
					want := procinfo.Listener{State: procinfo.ListenerIdentified, PID: sffTFakeHolder}
					if got := procinfo.New(nil).Listener(sffTWithProcRoot(&root)(t.Context()), uint16(port)); got != want {
						t.Fatalf("test infrastructure: under the planted process root the listener probe reports %+v; want %+v", got, want)
					}
				},
				wrap: sffTWithProcRoot(&root),
			})
			s.awaitDone(t, stopTBound)
			stable := sffTStable(s.home)
			want := fmt.Sprintf(`model-gateway: shim supervisor cannot bind 127.0.0.1:%d: EADDRINUSE; PID %d owns 127.0.0.1:%d; run "%s" stop, then "%s" ensure.`, port, sffTFakeHolder, port, stable, stable)
			if diff := gocmp.Diff(want, sffTResult(s.result)); diff != "" {
				t.Errorf("Run's result (-want +got):\n%s", diff)
			}
			sffTRequireRecord(t, s.sffTHome, os.Getpid(), sffTGeneration, want)
		}},
	}, ""
}
