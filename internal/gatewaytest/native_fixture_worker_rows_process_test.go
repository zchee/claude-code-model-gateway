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
	"context"
	"errors"
	"net"
	"os"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

const (
	// natFixWorkerRowsTReportBudget is the supervisor's bound on a launch's listening report.
	natFixWorkerRowsTReportBudget = 5 * time.Second
	// natFixWorkerRowsTParentLoss is the ceiling, measured from the owner's start, by which a worker whose liveness
	// ended before its report must have ended on its own: its handshake bound, the supervisor's report budget and
	// the scheduling margin. It is far below the worker's 60 second alarm.
	natFixWorkerRowsTParentLoss = natFixWorkerTHandshake + natFixWorkerRowsTReportBudget + natFixWorkerTHandshakeMargin
	// natFixWorkerRowsTPause is how long the row keeps a full report pipe full after the admission.
	natFixWorkerRowsTPause = time.Second
	// natFixWorkerRowsTFillCeiling bounds the bytes a row writes to fill a pipe: a pipe that takes this many without
	// refusing a write cannot be filled, and the row is not runnable.
	natFixWorkerRowsTFillCeiling = 8 << 20
	// natFixWorkerRowsTFillByte is every byte the row writes to fill a pipe.
	natFixWorkerRowsTFillByte = '.'
	// natFixWorkerRowsTQueued is what the row's own client sends on the connection it queues before a launch.
	natFixWorkerRowsTQueued = "queued by the row before the launch\n"
)

// natFixWorkerRowsTListener returns the row's own loopback IPv4 listener, made and left in blocking mode, a duplicate
// of its descriptor for the launch's listener slot, and its port. Both descriptors close when the row ends. The row
// accepts on its own descriptor only after the launch was collected.
func natFixWorkerRowsTListener(t *testing.T) (*os.File, *os.File, uint16) {
	t.Helper()
	syscall.ForkLock.RLock() // Darwin has no atomic close-on-exec flag for a socket; no start may copy it meanwhile.
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	if err == nil {
		unix.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("fixture error: socket: %s", natFixWorkerTClass(err))
	}
	ln := os.NewFile(uintptr(fd), "listener")
	natFixWorkerTCloseAtCleanup(t, ln)
	if err := unix.Bind(fd, &unix.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("fixture error: bind: %s", natFixWorkerTClass(err))
	}
	if err := unix.Listen(fd, 8); err != nil {
		t.Fatalf("fixture error: listen: %s", natFixWorkerTClass(err))
	}
	sa, err := unix.Getsockname(fd)
	if err != nil {
		t.Fatalf("fixture error: getsockname: %s", natFixWorkerTClass(err))
	}
	in4, ok := sa.(*unix.SockaddrInet4)
	if !ok || in4.Port == 0 {
		t.Fatalf("fixture error: the row's listener has no IPv4 port")
	}
	return ln, natFixWorkerTDup(t, ln), uint16(in4.Port)
}

// natFixWorkerRowsTFlags returns the status flags of the open file f refers to, read on its descriptor.
func natFixWorkerRowsTFlags(t *testing.T, f *os.File) int {
	t.Helper()
	raw, err := f.SyscallConn()
	if err != nil {
		t.Fatalf("fixture error: the row's descriptor: %s", natFixWorkerTClass(err))
	}
	var (
		flags   int
		flagErr error
	)
	if err := raw.Control(func(fd uintptr) { flags, flagErr = unix.FcntlInt(fd, unix.F_GETFL, 0) }); err != nil || flagErr != nil {
		t.Fatalf("fixture error: read the status flags: %s", natFixWorkerTClass(errors.Join(err, flagErr)))
	}
	return flags
}

// natFixWorkerRowsTWatch polls c for input, without reading or accepting anything, until something is ready or
// until passes, and returns the events the system reported (zero when nothing was ready). A failing poll ends the
// row as a fixture failure, so zero is only ever the answer of a working watch.
func natFixWorkerRowsTWatch(t *testing.T, c syscall.Conn, until time.Time) int16 {
	t.Helper()
	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatalf("fixture error: the watched descriptor: %s", natFixWorkerTClass(err))
	}
	for {
		wait := max(time.Until(until), 0)
		var (
			revents int16
			pollErr error
		)
		if err := raw.Control(func(fd uintptr) {
			fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
			_, pollErr = unix.Poll(fds, int(min(wait, 100*time.Millisecond)/time.Millisecond))
			revents = fds[0].Revents
		}); err != nil {
			t.Fatalf("fixture error: watch a descriptor: %s", natFixWorkerTClass(err))
		}
		switch {
		case pollErr != nil && !errors.Is(pollErr, unix.EINTR):
			t.Fatalf("fixture error: watch a descriptor: %s", natFixWorkerTClass(pollErr))
		case revents != 0:
			return revents
		case wait == 0:
			return 0
		}
	}
}

// natFixWorkerRowsTQueue connects the row's own client to the row's listener, sends the known bytes and ends its
// sending side, so the connection waits in the listener's queue with a complete, ended stream. The client closes
// when the row ends.
func natFixWorkerRowsTQueue(t *testing.T, port uint16, deadline time.Time) *net.TCPConn {
	t.Helper()
	client := natFixWorkerTDial(t, port, deadline)
	if _, err := client.Write([]byte(natFixWorkerRowsTQueued)); err != nil {
		t.Fatalf("fixture error: write the queued bytes: %s", natFixWorkerTClass(err))
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatalf("fixture error: end the queued stream: %s", natFixWorkerTClass(err))
	}
	return client
}

// natFixWorkerRowsTAccept accepts once on the row's own listener without blocking. The descriptor is made
// non-blocking first: the launch that shared it was collected, so an empty queue answers would-block at once.
func natFixWorkerRowsTAccept(t *testing.T, ln *os.File) (int, unix.Sockaddr, error) {
	t.Helper()
	raw, err := ln.SyscallConn()
	if err != nil {
		t.Fatalf("fixture error: the row's listener: %s", natFixWorkerTClass(err))
	}
	nfd := -1
	var (
		sa        unix.Sockaddr
		acceptErr error
	)
	if err := raw.Control(func(fd uintptr) {
		if acceptErr = unix.SetNonblock(int(fd), true); acceptErr != nil {
			return
		}
		syscall.ForkLock.RLock() // The accepted descriptor gets close-on-exec before any start can copy it.
		defer syscall.ForkLock.RUnlock()
		for {
			nfd, sa, acceptErr = unix.Accept(int(fd))
			if !errors.Is(acceptErr, unix.EINTR) {
				break
			}
		}
		if acceptErr == nil {
			unix.CloseOnExec(nfd)
		}
	}); err != nil {
		return -1, nil, err
	}
	return nfd, sa, acceptErr
}

// natFixWorkerRowsTTakeQueued requires, after the launch was collected, that the one connection the row queued before
// the launch is still on the row's listener: the first accept returns it (the client's own address), its bytes arrive
// intact up to the client's end of stream, and a second accept finds nothing more.
func natFixWorkerRowsTTakeQueued(t *testing.T, ln *os.File, client *net.TCPConn, deadline time.Time) {
	t.Helper()
	nfd, sa, err := natFixWorkerRowsTAccept(t, ln)
	switch {
	case errors.Is(err, unix.EAGAIN), errors.Is(err, unix.EWOULDBLOCK):
		t.Errorf("the connection the row queued before the launch is no longer on the listener: the refused worker took it")
		return
	case err != nil:
		t.Fatalf("fixture error: accept on the row's listener: %s", natFixWorkerTClass(err))
	}
	accepted := os.NewFile(uintptr(nfd), "queued")
	natFixWorkerTCloseAtCleanup(t, accepted)
	local, _ := client.LocalAddr().(*net.TCPAddr)
	if in4, ok := sa.(*unix.SockaddrInet4); !ok || local == nil || in4.Port != local.Port || !local.IP.Equal(net.IP(in4.Addr[:])) {
		t.Errorf("the connection on the row's listener is not the one the row queued")
	}
	conn, err := net.FileConn(accepted)
	if err == nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	if err := errors.Join(err, accepted.Close()); err != nil {
		t.Fatalf("fixture error: the accepted connection: %s", natFixWorkerTClass(err))
	}
	got, err := natFixWorkerTRead(conn, len(natFixWorkerRowsTQueued), deadline)
	if err != nil {
		t.Errorf("the queued stream did not reach its end after %d bytes: %s", len(got), natFixWorkerTClass(err))
	}
	natFixWorkerTSame(t, "the queued connection's bytes", got, natFixWorkerRowsTQueued)
	switch extra, _, err := natFixWorkerRowsTAccept(t, ln); {
	case err == nil:
		_ = unix.Close(extra)
		t.Errorf("a second connection waited on the row's listener, want exactly the one the row queued")
	case !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EWOULDBLOCK):
		t.Fatalf("fixture error: the second accept on the row's listener: %s", natFixWorkerTClass(err))
	}
}

func TestNativeWorkerRefusalKeepsQueuedConnection(t *testing.T) {
	// A worker whose handoff is refused never takes a connection off the listener it was handed. The row holds the
	// listener itself, in blocking mode, and queues one connection with known bytes on it before the launch; the
	// launch is refused for a reason other than the listener, and once the refusal's exit status was collected the
	// row accepts on its own descriptor. The wrong implementation it catches tests the listener with an accept (the
	// listening check where the system offers no socket option for it) before every other refusal reason is cleared,
	// or makes the shared descriptor non-blocking for that accept, and then refuses: the connection it accepted dies
	// with it. The defect was seen by reading on macOS, where the listening check is such an accept; on Linux the
	// listening check is a socket option, so the same rows are a control there. Every row runs on both.
	tests := map[string]struct {
		env    func(env []string) []string
		drain  bool                     // The drain slot is an unconnected Unix stream socket.
		admit  func(id *NativeWorkerID) // Changes the admitted identity.
		reason NativeWorkerRefusal
	}{
		"error: an environment refusal leaves the queued connection on the listener": {
			// Decided before the listener is looked at: the environment comes first.
			env: natFixWorkerTSetting("CODEX_GATEWAY_USAGE_ENDPOINT", ""), reason: NativeRefusedEnvironment,
		},
		"error: a drain refusal leaves the queued connection on the listener": {
			// A drain defect is reported only once the listener's slot has no defect, since the listener comes first.
			drain: true, reason: NativeRefusedDrain,
		},
		"error: an identity refusal after the bound admission leaves the queued connection on the listener": {
			// Decided only after the ADMIT of the bound peer, once every slot passed its checks.
			admit: func(id *NativeWorkerID) { id.Generation = natFixWorkerTOther }, reason: NativeRefusedIdentity,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 1)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			ho := natFixWorkerTNewHandoff(t)
			ln, slot, port := natFixWorkerRowsTListener(t)
			files := slices.Clone(ho.files)
			files[2], ho.port = slot, port
			shapes := []string{"", "", natFixWorkerTShapeListener, natFixWorkerTShapeDrain}
			if tt.drain {
				decoy := natFixWorkerTSocket(t, "unix-unconnected")
				files[3], shapes[3] = decoy.file, natFixWorkerTShapes["unix-unconnected"]
			}
			// The expected reason follows the declarations' precedence, as in the handoff refusal rows: two handed
			// descriptors with one nonzero identity make an alias the only answer, except for the environment.
			want := tt.reason
			aliased, unresolved := natFixWorkerTAliased(t, files, shapes)
			switch {
			case tt.reason == NativeRefusedEnvironment:
			case aliased:
				t.Logf("%s: two handed descriptors share a nonzero identity; the alias takes precedence", runtime.GOOS)
				want = NativeRefusedAlias
			case unresolved:
				t.Logf("not decided on this system (%s): two handed sockets of one shape share device and inode zero, so an alias could change the expected reason", runtime.GOOS)
				return
			}
			mode := natFixWorkerRowsTFlags(t, ln) & unix.O_NONBLOCK
			if mode != 0 {
				t.Fatalf("fixture error: the row's listener is not in the blocking mode the row made it in")
			}
			client := natFixWorkerRowsTQueue(t, port, deadline)
			// Positive witness for the observation after the launch: the same watch sees the queued connection now.
			if natFixWorkerRowsTWatch(t, ln, time.Now().Add(natFixWorkerTNoIO))&unix.POLLIN == 0 {
				t.Fatalf("fixture error: the row's queued connection is not seen on its listener; inconclusive, never a pass")
			}
			env := natFixWorkerTEnv(h, ho.port, ho.generation)
			if tt.env != nil {
				env = tt.env(env)
			}
			child, stdout, stderr := natFixWorkerTStart(t, h, s, "", []string{"serve-worker"}, env, files)
			for _, f := range ho.files {
				_ = f.Close() // The row's copies of the endpoints the row replaced.
			}
			l := &natFixWorkerTLaunch{ho: ho, child: child, stdout: stdout, stderr: stderr}
			peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0)
			if err != nil {
				t.Fatalf("AcceptLaunch(worker, 0): %v", natFixWorkerTClass(err))
			}
			l.peer = peer
			if peer.PID() != child.cmd.Process.Pid {
				t.Fatalf("peer process %d is not the owned child %d", peer.PID(), child.cmd.Process.Pid)
			}
			id := NativeWorkerID{Generation: ho.generation, PID: child.cmd.Process.Pid, Port: ho.port}
			if tt.admit != nil {
				tt.admit(&id)
			}
			if err := natFixWorkerTGuardErr(t, "AdmitWorker", func() error { return peer.AdmitWorker(ctx, id, NativeExitAfterTERM, ho.token) }); err != nil {
				t.Fatalf("AdmitWorker: %v", natFixWorkerTClass(err))
			}
			got, err := natFixWorkerTEvent(ctx, t, peer)
			if err != nil || got != (NativeWorkerEvent{Kind: NativeWorkerRefused, Reason: want}) {
				t.Fatalf("first event = %s (%v), want a refusal with reason %d", natFixWorkerTShow(got, NativeWorkerEvent{}), natFixWorkerTClass(err), want)
			}
			if diff := gocmp.Diff(exitedWith(64), l.finish(t, deadline)); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
			// The launch was collected, so nothing else holds the listener: what is queued now is what it left.
			if natFixWorkerRowsTFlags(t, ln)&unix.O_NONBLOCK != mode {
				t.Errorf("the refused worker changed the blocking mode of the listener it was handed")
			}
			natFixWorkerRowsTTakeQueued(t, ln, client, deadline)
		})
	}
}

func TestNativeWorkerAcceptAfterContextEnded(t *testing.T) {
	// A launch is queued on the trial's listener when AcceptLaunch is called. Under a context that already ended,
	// with no deadline, the call returns the context's error, the ticket is spent, and the queued launch is never
	// admitted: it ends as an unadmitted launch does, by its own handshake bound. The wrong implementation it catches
	// accepts the queued connection because the end of the context is only seen through the listener's deadline, or
	// leaves the expectation pending so that a later call admits that launch. The control is the same queued launch
	// under the same kind of context, cancellable and without a deadline, that is not cancelled before the call: it is
	// accepted.
	tests := map[string]struct {
		ended bool
	}{
		"error: a context that ended before the call returns its error, spends the ticket and admits no queued launch": {ended: true},
		"success: the same queued launch under a live context is accepted":                                             {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 1)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			l := natFixWorkerTLaunchWorker(t, h, s)
			bound := l.child.start.Add(natFixWorkerTHandshake + natFixWorkerTHandshakeMargin)
			if !natFixWorkerTPending(t, s, bound) {
				t.Fatalf("fixture error: hosted condition not met: the launch did not connect within its handshake window; inconclusive, never a pass")
			}
			// Both rows use the same cancellable context without a deadline; only the negative cancels it before the call.
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if _, ok := ctx.Deadline(); ok {
				t.Fatalf("fixture error: the row's context must have no deadline")
			}
			if !tt.ended {
				peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0)
				if err != nil || peer.PID() != l.child.cmd.Process.Pid {
					t.Fatalf("AcceptLaunch(worker, 0) under a live context = %v, want the queued launch accepted", natFixWorkerTClass(err))
				}
				_ = peer.Close() // The launch then ends on its own, as a controller loss before admission.
				l.finish(t, deadline)
				return
			}
			cancel()
			if ctx.Err() == nil {
				t.Fatalf("fixture error: the row's context must have ended")
			}
			start := time.Now()
			peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0)
			if elapsed := time.Since(start); elapsed > natFixWorkerTNoIO {
				t.Errorf("AcceptLaunch under an ended context returned after %v, want within %v", elapsed, natFixWorkerTNoIO)
			}
			if peer != nil {
				_ = peer.Close()
				t.Errorf("AcceptLaunch under an ended context returned a peer, want none")
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("AcceptLaunch under an ended context = %v, want the context's error", natFixWorkerTClass(err))
			}
			// Asked while the launch can still be queued, so an expectation left pending would admit it here.
			natFixWorkerTRefusedQuickly(t, s.trial, NativeWorker, 0, ErrNativeCapabilityConsumed)
			natFixWorkerTFixtureFailure(t, l.finish(t, bound))
			if report, err := natFixWorkerTRead(l.ho.report, natFixWorkerTReportLimit, deadline); report != "" || err != nil {
				t.Errorf("report: %d bytes (%v), want an empty stream", len(report), natFixWorkerTClass(err))
			}
		})
	}
}

// natFixWorkerRowsTFill fills the pipe whose write end is w before a launch inherits it: raw writes on the
// non-blocking descriptor, in large chunks and then in single bytes, until a single byte is refused as would-block, so
// not one byte of a report fits. The fill leaves the access and blocking modes as they were; only those are compared,
// because Darwin also reports a flag its kernel sets on an open file once a write moved bytes. A changed mode, and a
// pipe that takes the ceiling without refusing a write, are fixture failures. It returns the number of bytes written.
func natFixWorkerRowsTFill(t *testing.T, w *os.File) int {
	t.Helper()
	raw, err := w.SyscallConn()
	if err != nil {
		t.Fatalf("fixture error: the report pipe's write end: %s", natFixWorkerTClass(err))
	}
	var (
		filled        int
		before, after int
		full          bool
		fillErr       error
	)
	if err := raw.Control(func(fd uintptr) {
		if before, fillErr = unix.FcntlInt(fd, unix.F_GETFL, 0); fillErr != nil || before&unix.O_NONBLOCK == 0 {
			return // A blocking write would hold the row once the pipe is full.
		}
		chunk := []byte(strings.Repeat(string(rune(natFixWorkerRowsTFillByte)), 64<<10))
		size := len(chunk)
	fill:
		for filled < natFixWorkerRowsTFillCeiling {
			n, err := unix.Write(int(fd), chunk[:size])
			switch {
			case err == nil && n > 0:
				filled += n
			case errors.Is(err, unix.EINTR):
			case (errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK)) && size > 1:
				size = 1 // A chunk can be refused while a shorter write still fits.
			case errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK):
				full = true
				break fill
			case err == nil:
				fillErr = errors.New("a write took no byte")
				return
			default:
				fillErr = err
				return
			}
		}
		after, fillErr = unix.FcntlInt(fd, unix.F_GETFL, 0)
	}); err != nil || fillErr != nil {
		t.Fatalf("fixture error: fill the report pipe: %s", natFixWorkerTClass(errors.Join(err, fillErr)))
	}
	switch {
	case before&unix.O_NONBLOCK == 0:
		t.Fatalf("fixture error: the report pipe's write end is not non-blocking, so the row cannot fill it")
	case !full:
		t.Fatalf("fixture error: the report pipe took %d bytes without refusing a write; it cannot be filled", filled)
	case after&(unix.O_ACCMODE|unix.O_NONBLOCK) != before&(unix.O_ACCMODE|unix.O_NONBLOCK):
		t.Fatalf("fixture error: filling the report pipe changed its access or blocking mode")
	}
	return filled
}

// natFixWorkerRowsTReport reads a filled report pipe to its end of stream and requires the row's fill back whole,
// followed by exactly want, which is what the worker wrote.
func natFixWorkerRowsTReport(t *testing.T, r *os.File, filled int, want string, deadline time.Time) {
	t.Helper()
	got, err := natFixWorkerTRead(r, filled+natFixWorkerTReportLimit, deadline)
	if err != nil {
		t.Errorf("the report stream did not reach its end after %d bytes: %s", len(got), natFixWorkerTClass(err))
		return
	}
	if len(got) < filled || got[:filled] != strings.Repeat(string(rune(natFixWorkerRowsTFillByte)), filled) {
		t.Errorf("the row's fill of %d bytes did not come back whole (%d bytes read)", filled, len(got))
		return
	}
	natFixWorkerTSame(t, "what the worker wrote to its report", got[filled:], want)
}

func TestNativeWorkerFullReportPipe(t *testing.T) {
	// The report pipe the worker inherits is already full, filled by the row before the launch. With the liveness
	// already ended, the worker ends as TestNativeWorkerLivenessEndedBeforeReport requires of a supervisor that left
	// before the report (status zero, nothing written, no READY), and does so by a bound far below its alarm: the wrong implementation it
	// catches writes its report with a blocking write before it looks at its liveness, and hangs until its alarm.
	// This row cannot show that the report write is non-blocking: a worker that looks at its liveness before writing
	// passes it whatever its write does.
	// With the liveness held, the row keeps the pipe full for a pause, sees no READY in it, then drains the pipe, and
	// the report arrives whole, then READY. The wrong implementation it catches treats a full pipe as a failure of the
	// report, or sends READY before the report is complete. The pause is no witness that the worker reached its write
	// while the pipe was full; a worker that reaches it only after the drain passes.
	tests := map[string]struct {
		held bool // The liveness pipe stays open.
	}{
		"success: with its liveness ended, a worker handed a full report pipe exits zero promptly without READY":              {},
		"success: with its liveness held and the full pipe drained after a pause, the report arrives whole and READY follows": {held: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 1)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			ho := natFixWorkerTNewHandoff(t)
			filled := natFixWorkerRowsTFill(t, ho.files[0])
			if !tt.held {
				if err := ho.liveness.Close(); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
			}
			l := &natFixWorkerTLaunch{ho: ho}
			l.child, l.stdout, l.stderr = natFixWorkerTStart(t, h, s, "", []string{"serve-worker"}, natFixWorkerTEnv(h, ho.port, ho.generation), ho.files)
			if !tt.held {
				// Liveness is rechecked throughout admission, so the worker may end before AUTH or ADMIT, as in
				// TestNativeWorkerLivenessEndedBeforeReport: neither an accept miss nor a refused admission decides this row.
				ctx, cancel := context.WithDeadline(t.Context(), l.child.start.Add(natFixWorkerTHandshake+natFixWorkerTHandshakeMargin))
				defer cancel()
				peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0)
				if err == nil && peer.PID() != l.child.cmd.Process.Pid {
					t.Fatalf("peer process %d is not the owned child %d", peer.PID(), l.child.cmd.Process.Pid)
				}
				if err == nil {
					id := NativeWorkerID{Generation: ho.generation, PID: l.child.cmd.Process.Pid, Port: ho.port}
					err = natFixWorkerTGuardErr(t, "AdmitWorker", func() error { return peer.AdmitWorker(ctx, id, NativeExitAfterTERM, ho.token) })
					if err == nil {
						if got, err := natFixWorkerTEvent(ctx, t, peer); err == nil {
							t.Errorf("event = %s, want the end of the stream without READY", natFixWorkerTShow(got, NativeWorkerEvent{}))
						}
					}
				}
				t.Logf("%s: admission ended with %v", runtime.GOOS, natFixWorkerTClass(err))
				// A worker still running at the ceiling is ended by its owner, and that outcome is not status zero.
				if diff := gocmp.Diff(exitedWith(0), l.finish(t, l.child.start.Add(natFixWorkerRowsTParentLoss))); diff != "" {
					t.Errorf("outcome mismatch (-want +got):\n%s", diff)
				}
				natFixWorkerRowsTReport(t, ho.report, filled, "", deadline)
				return
			}
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			l.peer = natFixWorkerTAdmitOwned(ctx, t, s.trial, 0, l.child, ho, NativeExitAfterTERM)
			// Nothing may arrive, and the worker may not hang up, while its report cannot be written. READY arriving
			// on the same watched connection after the drain is the positive witness that this watch sees an event.
			if revents := natFixWorkerRowsTWatch(t, l.peer.conn, time.Now().Add(natFixWorkerRowsTPause)); revents != 0 {
				t.Fatalf("the worker's control connection became ready (events %#x) while its report could not be written, want READY only after the whole report", revents)
			}
			natFixWorkerRowsTReport(t, ho.report, filled, natFixWorkerTListening(ho.port, ho.generation), deadline)
			natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerReady, 1))
			_ = ho.liveness.Close()
			if diff := gocmp.Diff(exitedWith(0), l.finish(t, deadline)); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
