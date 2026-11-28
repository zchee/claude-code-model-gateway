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
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
)

// ownedFailListener makes the supervisor's public listener fail on its own, as a kernel error would: it finds the listening
// socket bound to public among this process's descriptors and shuts down its receiving side. Linux then ends the
// listener's pending accept with an error that is not temporary. Sockets the listener accepted share its local
// address, so only the one that is still listening is chosen.
//
// Each descriptor is duplicated before it is examined, and only the duplicate is examined and shut down. A descriptor
// number can be closed and reused by another socket at any moment; the duplicate keeps referring to the socket that
// was examined, so the shutdown can never reach a socket that was not validated. One socket can appear under several
// descriptor numbers, among them the duplicates another case makes while it examines this process's descriptors, so
// sockets are told apart by their inode rather than by their descriptor.
func ownedFailListener(t *testing.T, public string) {
	t.Helper()
	host, portText, err := net.SplitHostPort(public)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || host != "127.0.0.1" {
		t.Fatalf("unexpected public listener address %q", public)
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	// listening holds one duplicate per listening socket, keyed by the socket's inode.
	listening := make(map[uint64]int)
	defer func() {
		for _, dup := range listening {
			_ = unix.Close(dup)
		}
	}()
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			// The descriptor was closed after the directory was read.
			continue
		}
		var st unix.Stat_t
		if unix.Fstat(dup, &st) != nil || !ownedIsListeningOn(dup, port) {
			_ = unix.Close(dup)
			continue
		}
		if _, seen := listening[st.Ino]; seen {
			_ = unix.Close(dup)
			continue
		}
		listening[st.Ino] = dup
	}
	if len(listening) != 1 {
		t.Fatalf("found %d listening sockets on %s among this process's descriptors; want exactly the supervisor's one", len(listening), public)
	}
	for _, dup := range listening {
		if err := unix.Shutdown(dup, unix.SHUT_RD); err != nil {
			t.Fatalf("shut down the public listener's socket: %v", err)
		}
	}
}

// ownedIsListeningOn reports whether fd is a listening TCP socket bound to 127.0.0.1:port.
func ownedIsListeningOn(fd, port int) bool {
	sa, err := unix.Getsockname(fd)
	if err != nil {
		return false
	}
	inet, ok := sa.(*unix.SockaddrInet4)
	if !ok || inet.Port != port || inet.Addr != [4]byte{127, 0, 0, 1} {
		return false
	}
	accepting, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
	return err == nil && accepting == 1
}

// ownedConfirmAlive asks a lingering worker whether it still runs. The supervisor closes its public listener in order only
// after its worker has exited, so a worker that answers after the listener failed proves that the listener failed
// while the supervisor's stop was still in progress, before any orderly close.
func ownedConfirmAlive(t *testing.T, child *fixtureChild) {
	t.Helper()
	if _, err := io.WriteString(child.conn, "alive?\n"); err == nil && child.lines.Scan() && child.lines.Text() == "alive" {
		return
	}
	t.Fatalf("the worker did not confirm that it still runs (%v); the supervisor may have closed its listener in order before the listener failed, so the case's ordering does not hold", child.lines.Err())
}

// ownedRelease lets a lingering worker exit, which ends the supervisor's wait for it.
func ownedRelease(t *testing.T, child *fixtureChild) {
	t.Helper()
	if _, err := io.WriteString(child.conn, "release\n"); err != nil {
		t.Fatalf("release the worker: %v", err)
	}
}

// ownedListenerFailureText is the supervisor's diagnostic for the failure failListener causes on public.
func ownedListenerFailureText(public string) string {
	return fmt.Sprintf("model-gateway: the public listener stopped: accept tcp4 %s: accept4: invalid argument", public)
}

// stopTAwaitServeFailure waits for the result the supervisor's serving loop returned, reported by its ServeEnded
// hook on ended, and fails the test unless it is the accept failure ownedFailListener causes on public. A row calls it
// before it lets the supervisor go on: once the stop goes on, its deliberate close of the listener could otherwise
// overtake a failed accept that was not yet returned, and the supervisor would rightly take that close as no failure.
func stopTAwaitServeFailure(t *testing.T, public string, ended <-chan error) {
	t.Helper()
	// The bound is hang protection only: a result that is ready when it passes is still taken.
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	var err error
	select {
	case err = <-ended:
	case <-timer.C:
		select {
		case err = <-ended:
		default:
			t.Fatal("test infrastructure: the supervisor's serving loop did not return within 10s of the listener's failure")
		}
	}
	if err == nil || "model-gateway: the public listener stopped: "+err.Error() != ownedListenerFailureText(public) {
		t.Fatalf("the serving loop returned %v; want the accept failure, %q", err, ownedListenerFailureText(public))
	}
}

// stopTServeEnded returns a context wrap whose ServeEnded hook sends the serving loop's result on the returned channel.
func stopTServeEnded() (func(context.Context) context.Context, <-chan error) {
	ended := make(chan error, 1)
	return withHooks(serveshim.Hooks{ServeEnded: func(err error) { ended <- err }}), ended
}

// TestListenerFailureOrdering carries the listener failure ordering test under the supervisor's exclusive
// reservation of its worker's port. It checks how a failure of the public listener decides the supervisor's outcome against a
// worker failure and a stop request that came first. The failure that is selected first decides the exit status, and
// a listener failure that loses is printed once as a warning, never dropped and never turned into the exit status.
// The worker lingers after its supervisor disconnects it and ignores SIGTERM, so each stop stays in progress until the
// test releases the worker; the listener fails inside that window, the serving loop is seen to return that failure
// before anything is let go, and the worker confirms that it was still running afterwards.
func TestListenerFailureOrdering(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"error: listener failure with nothing else pending stops the supervisor with that failure": {func(t *testing.T) {
			// This case shows that failListener produces a listener failure the supervisor sees; the other cases rely on it.
			wrap, ended := stopTServeEnded()
			s := startOrderedShim(t, map[string]string{orderLingerKey: "1"}, wrap)
			child := s.awaitReady(t)
			ownedFailListener(t, s.public)
			stopTAwaitServeFailure(t, s.public, ended)
			if diff := gocmp.Diff("parent gone", child.farewell(t)); diff != "" {
				t.Fatalf("worker's view of the listener failure (-want +got):\n%s", diff)
			}
			ownedRelease(t, child)
			s.awaitStop(t)
			if s.result == nil || s.result.Error() != ownedListenerFailureText(s.public) {
				t.Errorf("supervisor stopped with %v; want exactly %q", s.result, ownedListenerFailureText(s.public))
			}
			if diff := gocmp.Diff("", s.stderr.String()); diff != "" {
				t.Errorf("stderr mismatch (-want +got):\n%s", diff)
			}
		}},
		"error: listener failure after a worker failure is warned about": {func(t *testing.T) {
			// The configured worker port is free for the supervisor's own reservation, which is exclusive: a port another
			// program holds would be refused before the child could report anything. The child only names it.
			port := configuredPort(t)
			wrap, ended := stopTServeEnded()
			s := startOrderedShim(t, map[string]string{"CODEX_GATEWAY_WORKER_PORT": strconv.Itoa(port), orderMisreportKey: "1", orderLingerKey: "1"}, wrap)
			child := s.awaitReady(t)
			// The child reported another port than the configured one; the supervisor stops for it and disconnects the
			// child before the listener fails.
			if diff := gocmp.Diff("parent gone", child.farewell(t)); diff != "" {
				t.Fatalf("worker's view of the worker failure (-want +got):\n%s", diff)
			}
			ownedFailListener(t, s.public)
			stopTAwaitServeFailure(t, s.public, ended)
			ownedConfirmAlive(t, child)
			ownedRelease(t, child)
			s.awaitStop(t)
			want := fmt.Sprintf("model-gateway: the shim worker reported port %d instead of CODEX_GATEWAY_WORKER_PORT %d", port%65535+1, port)
			if s.result == nil || s.result.Error() != want {
				t.Errorf("supervisor stopped with %v; want the worker failure that came first, exactly %q", s.result, want)
			}
			if diff := gocmp.Diff(ownedListenerFailureText(s.public)+"\n", s.stderr.String()); diff != "" {
				t.Errorf("stderr mismatch: want the listener failure printed once as a warning (-want +got):\n%s", diff)
			}
		}},
		"success: listener failure after a stop request keeps exit status 0": {func(t *testing.T) {
			wrap, ended := stopTServeEnded()
			s := startOrderedShim(t, map[string]string{orderLingerKey: "1"}, wrap)
			child := s.awaitReady(t)
			s.stop()
			if diff := gocmp.Diff("parent gone", child.farewell(t)); diff != "" {
				t.Fatalf("worker's view of the stop (-want +got):\n%s", diff)
			}
			ownedFailListener(t, s.public)
			stopTAwaitServeFailure(t, s.public, ended)
			ownedConfirmAlive(t, child)
			ownedRelease(t, child)
			s.awaitStop(t)
			if s.result != nil {
				t.Errorf("supervisor stopped with %v; want exit status 0 for the stop request that came first", s.result)
			}
			if diff := gocmp.Diff(ownedListenerFailureText(s.public)+"\n", s.stderr.String()); diff != "" {
				t.Errorf("stderr mismatch: want the listener failure printed once as a warning (-want +got):\n%s", diff)
			}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Each case waits for its own worker; the cases need not wait in turn.
			t.Parallel()
			tc.run(t)
		})
	}
}
