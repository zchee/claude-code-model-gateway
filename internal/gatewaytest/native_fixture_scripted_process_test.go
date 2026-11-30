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
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

const (
	// natFixScriptTAlarm is the scripted child's own hard bound, measured from its entry, which follows the owner's
	// start. It is never extended.
	natFixScriptTAlarm = 20 * time.Second
	// natFixScriptTAuthLen is the scripted AUTH payload: nonce, ticket, process ID, job tag and image identity.
	natFixScriptTAuthLen = 2*nativeSecretLen + 4 + nativeSecretLen + 16
	// natFixScriptTLimit is the most stdout bytes an exit script may select, and the production reader's limit.
	natFixScriptTLimit = 4096
	// natFixScriptTMaxCount is the largest counted pattern a hold script may select.
	natFixScriptTMaxCount = 8192
	// natFixScriptTQuiet is how long a row watches a stream that must stay silent before it acts.
	natFixScriptTQuiet = 300 * time.Millisecond
	// natFixScriptTHeld is how long a held child must still be running after its output.
	natFixScriptTHeld = time.Second
	// natFixScriptTLateRelease is when, after its start, the alarm row releases a silent hold: past the handshake,
	// before the alarm armed at entry fires, and late enough that a timer armed again by that RELEASE could not expire
	// until this long after the entry alarm, which is the window the alarm row observes the end in.
	natFixScriptTLateRelease = 15 * time.Second
	// natFixScriptTFillCeiling bounds the bytes the row writes into a pipe to saturate it; every system the rows run on
	// gives a pipe a smaller buffer.
	natFixScriptTFillCeiling = 4 << 20
	// natFixScriptTFillRetries bounds the consecutive writes without progress the fill tolerates, interrupted or empty.
	natFixScriptTFillRetries = 64

	// The scripted frames as the specification fixes them.
	natFixScriptTOpChallenge byte = 1
	natFixScriptTOpAuth      byte = 2
	natFixScriptTOpAdmit     byte = 3
	natFixScriptTOpRelease   byte = 6
	natFixScriptTOpSpawned   byte = 9 // A legacy opcode that no scripted frame uses.
	natFixScriptTOpAnnounce  byte = 12
	natFixScriptTOpPrinted   byte = 13
	natFixScriptTOpReceived  byte = 14
	natFixScriptTOpUnknown   byte = 99 // Assigned to no frame of any role.

	// The environment catalog: bit 0 and bit 1, each with its fixed expected value.
	natFixScriptTSupplied      = "SERVESHIM_LAUNCH_CHOICE_SUPPLIED"
	natFixScriptTAmbient       = "SERVESHIM_LAUNCH_CHOICE_AMBIENT"
	natFixScriptTSuppliedValue = "supplied"
	natFixScriptTAmbientValue  = "ambient"

	// The child's exit statuses as the specification fixes them.
	natFixScriptTRefusedLocator = 64
	natFixScriptTMalformed      = 65
	natFixScriptTIO             = 74
	natFixScriptTTimeout        = 75
)

// natFixScriptTStaged is the scripted family's staged basename: role a, controller process, trial, and the tickets
// file's device and inode.
var natFixScriptTStaged = regexp.MustCompile(`^mgwf1\.a\.(0|[1-9][0-9]*)\.([0-9a-f]{32})\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)

// natFixScriptTPrepare stages one scripted trial before the row creates any pipe or process, so a failure of the
// declarations ends the row with nothing started, and retains its entries as the worker rows do: the staged
// directory through the held stage directory, the image, and the tickets identity the basename names. The bank is
// one version ticket and no worker ticket. When keeping is set the row replaces an entry, so Close's result is
// only logged; otherwise Close must succeed when the row ends.
func natFixScriptTPrepare(t *testing.T, h nativeHarness, probes NativeVersionEnv, keeping bool) *natFixWorkerTTrial {
	t.Helper()
	trial, err := natFixWorkerTGuard(t, "PrepareNativeScripted", func() (*NativeTrial, error) {
		return PrepareNativeScripted(h.env, h.stage, probes)
	})
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeScripted(%d): %v", probes, natFixWorkerTClass(err))
	}
	s := &natFixWorkerTTrial{trial: trial, versions: 1}
	t.Cleanup(func() {
		if err := s.trial.Close(); err != nil {
			if keeping {
				t.Logf("trial Close: %v", natFixWorkerTClass(err))
				return
			}
			t.Errorf("trial Close: %v", natFixWorkerTClass(err))
		}
	})
	path, err := s.trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath of a fresh scripted trial: %v", natFixWorkerTClass(err))
	}
	s.path, s.dirName, s.base = path, filepath.Base(filepath.Dir(path)), filepath.Base(path)
	if filepath.Dir(filepath.Dir(path)) != h.stage {
		t.Fatalf("staged image is not in a directory of the stage directory")
	}
	if s.dirInfo, err = h.held.Lstat(s.dirName); err != nil || !s.dirInfo.IsDir() {
		t.Fatalf("staged directory entry: %v", natFixWorkerTClass(err))
	}
	if s.dir, err = h.held.OpenRoot(s.dirName); err != nil {
		t.Fatalf("open the staged directory: %v", natFixWorkerTClass(err))
	}
	t.Cleanup(func() { _ = s.dir.Close() })
	if held, err := s.dir.Stat("."); err != nil || !os.SameFile(held, s.dirInfo) {
		t.Fatalf("staged directory changed while it was opened: %v", natFixWorkerTClass(err))
	}
	if s.image, err = s.dir.Lstat(s.base); err != nil || !s.image.Mode().IsRegular() {
		t.Fatalf("staged image entry: %v", natFixWorkerTClass(err))
	}
	m := natFixScriptTStaged.FindStringSubmatch(s.base)
	if m == nil {
		t.Fatalf("staged basename does not have the scripted family's form")
	}
	s.ticketsDev, _ = strconv.ParseUint(m[3], 10, 64)
	s.ticketsIno, _ = strconv.ParseUint(m[4], 10, 64)
	return s
}

// natFixScriptTLaunch is one owned scripted child: stdout is the read end of a pipe the row made, or nil when the
// row handed a pipe it fills itself; stderr is a capture the child must never write.
type natFixScriptTLaunch struct {
	child  *nativeChild
	stdout *os.File
	stderr *os.File
}

// natFixScriptTStart starts the staged image with args and env, stdin unset (the null device), stdout the given
// pipe end and stderr a fresh capture, and registers the owner at once. It is this file's one launch site: the
// staged image and the exec pathname are verified after the capture exists and immediately before the start, and
// the landed launcher starts it. The row's copy of the stdout write end is closed after the start, so the child
// holds the only one.
func natFixScriptTStart(t *testing.T, h nativeHarness, s *natFixWorkerTTrial, args, env []string, stdout *os.File) (*nativeChild, *os.File) {
	t.Helper()
	stderr := natFixWorkerTOutput(t, h, "stderr-")
	s.verifyImage(t, h)
	cmd := &exec.Cmd{Path: s.path, Args: append([]string{s.path}, args...), Env: env, Dir: h.work, Stdout: stdout, Stderr: stderr}
	child := startNativeChild(t, cmd, true, 0)
	natFixWorkerTOwn(t, child)
	natFixWorkerTExecuted(t)
	if err := stdout.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		t.Errorf("fixture error: %s", natFixWorkerTClass(err))
	}
	return child, stderr
}

// natFixScriptTLaunchPiped starts a scripted child whose stdout is a fresh pipe the row reads.
func natFixScriptTLaunchPiped(t *testing.T, h nativeHarness, s *natFixWorkerTTrial, args, env []string) *natFixScriptTLaunch {
	t.Helper()
	r, w := natFixWorkerTPipe(t)
	child, stderr := natFixScriptTStart(t, h, s, args, env, w)
	return &natFixScriptTLaunch{child: child, stdout: r, stderr: stderr}
}

// natFixScriptTEnd ends the launch through its owner by deadline and requires want, an untouched stderr and a
// stdout that holds exactly wantOut once the child is gone.
func natFixScriptTEnd(t *testing.T, l *natFixScriptTLaunch, deadline time.Time, want nativeOutcome, wantOut string) {
	t.Helper()
	got := natFixWorkerTFinish(t, l.child, deadline)
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("outcome mismatch (-want +got):\n%s", diff)
	}
	if l.stdout != nil {
		out, err := natFixWorkerTRead(l.stdout, natFixScriptTMaxCount, time.Now().Add(natFixWorkerTNoIO))
		if err != nil {
			t.Errorf("stdout after the end: %d bytes, %s", len(out), natFixWorkerTClass(err))
		}
		natFixWorkerTSame(t, "stdout", out, wantOut)
	}
	natFixWorkerTNoBytes(t, "stderr", natFixWorkerTReadHeld(t, l.stderr))
}

// natFixScriptTKilled kills a held launch through its owner and requires that it was still running to be killed.
func natFixScriptTKilled(t *testing.T, l *natFixScriptTLaunch) {
	t.Helper()
	natFixWorkerTKill(t, l.child)
	got := natFixWorkerTFinish(t, l.child, time.Now().Add(natFixWorkerTNoIO))
	if diff := gocmp.Diff(nativeOutcome{Code: -1, Signal: "killed"}, got); diff != "" {
		t.Errorf("a held child must be ended only by its owner's kill (-want +got):\n%s", diff)
	}
	natFixWorkerTNoBytes(t, "stderr", natFixWorkerTReadHeld(t, l.stderr))
}

// natFixScriptTReady reports whether f has a byte or an end of stream ready now, by a poll with a zero timeout on
// its descriptor; nothing is consumed and no flag changes. Only the row reads f, so whatever the writer sent stays
// ready until the row reads it: an empty answer at the end of a window shows that nothing arrived during it, even
// when the window's own read was descheduled past its deadline and never ran. It decides the window, never the
// writer's later behaviour.
func natFixScriptTReady(t *testing.T, f syscall.Conn) bool {
	t.Helper()
	raw, err := f.SyscallConn()
	if err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	var (
		revents int16
		pollErr error
	)
	if err := raw.Control(func(fd uintptr) {
		fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		for {
			if _, pollErr = unix.Poll(fds, 0); !errors.Is(pollErr, unix.EINTR) {
				break
			}
		}
		revents = fds[0].Revents
	}); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	switch {
	case pollErr != nil:
		t.Fatalf("fixture error: poll: %s", natFixWorkerTClass(pollErr))
	case revents&unix.POLLNVAL != 0:
		t.Fatalf("fixture error: the polled descriptor is not open")
	}
	return revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) != 0
}

// natFixScriptTQuietFor requires that r, whose writer must still hold it open, delivers no byte and no end of
// stream for window, confirmed at the window's end by natFixScriptTReady. It decides only the observed window.
func natFixScriptTQuietFor(t *testing.T, r *os.File, window time.Duration, what string) {
	t.Helper()
	if err := r.SetReadDeadline(time.Now().Add(window)); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	var b [1]byte
	n, err := r.Read(b[:])
	switch {
	case n != 0:
		t.Errorf("%s: a byte arrived, want none", what)
	case !errors.Is(err, os.ErrDeadlineExceeded):
		t.Errorf("%s: %s, want silence", what, natFixWorkerTClass(err))
	case natFixScriptTReady(t, r):
		t.Errorf("%s: a byte or the end of stream was ready at the end of the window, want silence", what)
	}
}

// natFixScriptTDrain reads exactly n bytes from r by deadline and returns them; a short read fails the row.
func natFixScriptTDrain(t *testing.T, r *os.File, n int, deadline time.Time) string {
	t.Helper()
	if err := r.SetReadDeadline(deadline); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	buf := make([]byte, n)
	got, err := io.ReadFull(r, buf)
	if err != nil {
		t.Errorf("stdout: %d of %d bytes, %s", got, n, natFixWorkerTClass(err))
	}
	return string(buf[:got])
}

// natFixScriptTAlive requires that the child is still running at the end of window, by its exit barrier: the read
// ends at its deadline and the barrier's end of stream is not ready afterwards. It decides only the window.
func natFixScriptTAlive(t *testing.T, child *nativeChild, window time.Duration, what string) {
	t.Helper()
	n, class := natFixWorkerTBarrierOnce(child, time.Now().Add(window))
	switch {
	case n != 0 || class != "deadline":
		t.Errorf("%s: the child did not stay running (exit barrier %s after %d bytes)", what, class, n)
	case natFixScriptTReady(t, child.exited):
		t.Errorf("%s: the child's exit barrier was ready at the end of the window", what)
	}
}

// natFixScriptTExpected is the exact stdout a valid script selects.
func natFixScriptTExpected(s NativeVersionScript) string {
	switch s.Output {
	case 1:
		return s.Line + "\n"
	case 2:
		return strconv.FormatUint(uint64(s.Version[0]), 10) + "." + strconv.FormatUint(uint64(s.Version[1]), 10) + "." + strconv.FormatUint(uint64(s.Version[2]), 10) + "\n"
	case 3:
		return "1.2.5+" + strings.Repeat("a", int(s.Count)-7) + "\n"
	}
	return ""
}

// natFixScriptTCall runs one peer operation under the guard that turns the declarations' panic into a failure of
// that row only, bounded by natFixWorkerTNoIO.
func natFixScriptTCall(t *testing.T, what string, call func(ctx context.Context) error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTNoIO)
	defer cancel()
	return natFixWorkerTGuardErr(t, what, func() error { return call(ctx) })
}

// natFixScriptTAnnounced accepts the launch's ticket, requires the owned child as the peer, admits script bound to
// the owned child's handle, and reads the invocation report. stdout must then stay silent for an observed window
// before the caller releases it.
func natFixScriptTAnnounced(t *testing.T, s *natFixWorkerTTrial, l *natFixScriptTLaunch, script NativeVersionScript) (*NativePeer, NativeInvocation) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
	defer cancel()
	peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeScriptedVersion, 0)
	if err != nil {
		t.Fatalf("AcceptLaunch(scripted, 0): %v (a fixture error, not a verdict, when this host's Unix peer credentials do not work)", natFixWorkerTClass(err))
	}
	if peer.PID() != l.child.cmd.Process.Pid {
		t.Fatalf("the peer is not the owned child")
	}
	if err := natFixScriptTCall(t, "AdmitScripted", func(ctx context.Context) error { return peer.AdmitScripted(ctx, l.child.cmd.Process.Pid, script) }); err != nil {
		t.Fatalf("AdmitScripted: %v", natFixWorkerTClass(err))
	}
	var inv NativeInvocation
	if err := natFixScriptTCall(t, "ReadScriptedAnnounce", func(ctx context.Context) error {
		var err error
		inv, err = peer.ReadScriptedAnnounce(ctx)
		return err
	}); err != nil {
		t.Fatalf("ReadScriptedAnnounce: %v", natFixWorkerTClass(err))
	}
	if l.stdout != nil {
		natFixScriptTQuietFor(t, l.stdout, natFixScriptTQuiet, "stdout in the observed window before RELEASE")
	}
	return peer, inv
}

// natFixScriptTInvocationFields compares a received invocation report with want privately and returns the names of
// the fields that differ, never their values: the report carries what the child observed.
func natFixScriptTInvocationFields(got, want NativeInvocation) []string {
	var bad []string
	if got.Argc != want.Argc {
		bad = append(bad, "argc")
	}
	if got.Argv1IsVersion != want.Argv1IsVersion {
		bad = append(bad, "argv[1] flag")
	}
	if len(got.Classes) != len(want.Classes) {
		bad = append(bad, "class count")
	} else if !slices.Equal(got.Classes, want.Classes) {
		bad = append(bad, "class values")
	}
	return bad
}

// natFixScriptTSole is the invocation report of the sole version argument with no catalog key selected.
var natFixScriptTSole = NativeInvocation{Argc: 2, Argv1IsVersion: true}

// natFixScriptTReleased runs natFixScriptTAnnounced, requires the sole version argument and releases stdout once.
// The release must return without waiting for the child's output.
func natFixScriptTReleased(t *testing.T, s *natFixWorkerTTrial, l *natFixScriptTLaunch, script NativeVersionScript) *NativePeer {
	t.Helper()
	peer, inv := natFixScriptTAnnounced(t, s, l, script)
	if bad := natFixScriptTInvocationFields(inv, natFixScriptTSole); bad != nil {
		t.Errorf("invocation: %v differ from the sole version argument", bad)
	}
	if err := natFixScriptTCall(t, "ReleaseScripted", peer.ReleaseScripted); err != nil {
		t.Fatalf("ReleaseScripted: %v", natFixWorkerTClass(err))
	}
	return peer
}

// natFixScriptTNoWire requires that a seam peer wrote no byte to the row's end within natFixScriptTQuiet. Whether a
// local refusal also closes the peer is not fixed, so a zero-byte end of stream or reset passes like silence; any
// byte fails.
func natFixScriptTNoWire(t *testing.T, row *net.UnixConn, what string) {
	t.Helper()
	got, err := natFixWorkerTRead(row, natFixWorkerTResponseLimit, time.Now().Add(natFixScriptTQuiet))
	switch {
	case len(got) != 0:
		t.Errorf("%s: %d bytes reached the wire, want none", what, len(got))
	case err == nil, errors.Is(err, syscall.ECONNRESET):
	case !errors.Is(err, os.ErrDeadlineExceeded):
		t.Errorf("%s: %s, want silence or a close", what, natFixWorkerTClass(err))
	case natFixScriptTReady(t, row):
		// Something became ready at the window's end: classify it by a fresh bounded read.
		late, err := natFixWorkerTRead(row, natFixWorkerTResponseLimit, time.Now().Add(natFixWorkerTNoIO))
		switch {
		case len(late) != 0:
			t.Errorf("%s: %d bytes reached the wire, want none", what, len(late))
		case err != nil && !errors.Is(err, syscall.ECONNRESET):
			t.Errorf("%s: %s after a ready end of the window, want silence or a close", what, natFixWorkerTClass(err))
		}
	}
}

// natFixScriptTSilent requires that a raw control connection to a live child stays open and silent for window: the
// read must end at its deadline after zero bytes. An end of stream or a reset is the child's close, not silence.
func natFixScriptTSilent(t *testing.T, conn *net.UnixConn, window time.Duration, what string) {
	t.Helper()
	got, err := natFixWorkerTRead(conn, natFixWorkerTResponseLimit, time.Now().Add(window))
	switch {
	case len(got) != 0:
		t.Errorf("%s: the child sent %d control bytes, want none", what, len(got))
	case !errors.Is(err, os.ErrDeadlineExceeded):
		t.Errorf("%s: control ended with %s, want an open, silent connection", what, natFixWorkerTClass(err))
	case natFixScriptTReady(t, conn):
		t.Errorf("%s: a control byte or the end of stream was ready at the end of the window, want silence", what)
	}
}

// natFixScriptTLegal is the call that is valid next for a seam peer in the state before a refused call, and the
// frame the row writes first when that call reads; call is nil where no transition is valid next.
type natFixScriptTLegal struct {
	call  func(ctx context.Context) error
	frame []byte
}

// natFixScriptTLocal makes the illegal call on a seam peer and requires a local refusal: a protocol rejection that
// is not a deadline, within natFixWorkerTNoIO although the row's end stays open, and no byte on the wire. When
// pending is set, the row wrote it before the call as a valid frame a wrongly started read would consume.
//
// Whether a local refusal also closes the peer is not fixed. When the peer's own descriptor is witnessed closed,
// nothing is claimed about a read. Otherwise the row reads the pending frame itself from the peer's end of the seam
// and requires every byte, in order. Where a transition is valid next (legal.call set), the peer's state must be
// unchanged, and a peer left in the failed state on that open connection must refuse legal with no byte reaching the
// row's end under a fresh bound. Where none is valid next, the refusal is judged by its error and the wire alone,
// never by the peer's state.
func natFixScriptTLocal(t *testing.T, peer *NativePeer, row *net.UnixConn, pending []byte, illegal func(ctx context.Context) error, legal natFixScriptTLegal) {
	t.Helper()
	if pending != nil {
		natFixWorkerTWrite(t, row, pending)
	}
	before := peer.state
	start := time.Now()
	err := natFixScriptTCall(t, "the illegal call", illegal)
	if elapsed := time.Since(start); elapsed > natFixWorkerTNoIO {
		t.Errorf("the refusal took %v, want it within %v without any wire operation", elapsed, natFixWorkerTNoIO)
	}
	if !natFixWorkerTRejected(err) {
		t.Errorf("the call returned %s, want a local %v that is not a deadline", natFixWorkerTClass(err), ErrNativeProtocol)
	}
	natFixScriptTNoWire(t, row, "after the refused call")
	if err := peer.conn.SetReadDeadline(time.Now().Add(natFixWorkerTNoIO)); errors.Is(err, net.ErrClosed) {
		t.Logf("the peer closed its connection after the refusal; that no read was started is decided by reading")
		return
	} else if err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	if pending != nil {
		left := make([]byte, len(pending))
		n, err := io.ReadFull(peer.conn, left)
		if err != nil || string(left) != string(pending) {
			t.Errorf("the pending frame was not left unread: %d of %d bytes read back (%s), or they differ", n, len(pending), natFixWorkerTClass(err))
		}
	}
	if err := peer.conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	if legal.call == nil {
		return
	}
	switch after := peer.state; {
	case after == before:
	case after != nativeFailed:
		t.Errorf("the refused call moved the peer to another state")
	default:
		if legal.frame != nil {
			natFixWorkerTWrite(t, row, legal.frame)
		}
		if err := natFixScriptTCall(t, "the next legal call", legal.call); !natFixWorkerTRejected(err) {
			t.Errorf("a peer left failed on an open connection accepted the next legal call (%s)", natFixWorkerTClass(err))
		}
		natFixScriptTNoWire(t, row, "after the next legal call was refused")
	}
}

// natFixScriptTAdmitPayload is the ADMIT payload a valid script selects for the trial's probes, computed by the row.
func natFixScriptTAdmitPayload(probes NativeVersionEnv, script NativeVersionScript) []byte {
	var operand []byte
	switch script.Output {
	case 1:
		operand = []byte(script.Line)
	case 2:
		operand = natFixScriptTVersionOperand(script.Version[0], script.Version[1], script.Version[2])
	case 3:
		operand = binary.BigEndian.AppendUint16(nil, script.Count)
	}
	var after byte
	if script.Hold {
		after = 1
	}
	return natFixScriptTAdmit(byte(probes), after, script.Status, byte(script.Output), operand)
}

// natFixScriptTExpect reads one frame the seam peer sent and requires it byte for byte; a mismatch names the
// header fields or the payload, never the bytes.
func natFixScriptTExpect(t *testing.T, row *net.UnixConn, op byte, payload []byte, what string) bool {
	t.Helper()
	if err := row.SetReadDeadline(time.Now().Add(natFixWorkerTNoIO)); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	frame, err := natFixWorkerTReadFrame(row)
	if err != nil {
		t.Errorf("%s: %s", what, natFixWorkerTClass(err))
		return false
	}
	if bad := natFixWorkerTFrameFields(frame, NativeScriptedVersion, op, len(payload)); bad != nil {
		t.Errorf("%s: %v differ", what, bad)
		return false
	}
	if string(frame[nativeFrameHeader:]) != string(payload) {
		t.Errorf("%s: the payload differs", what)
		return false
	}
	return true
}

// natFixScriptTSeamAdmit admits script on a role-a seam peer of the trial, bound to the seam's process, and requires
// the ADMIT frame exactly as the row computes it from probes and script.
func natFixScriptTSeamAdmit(t *testing.T, s *natFixWorkerTTrial, probes NativeVersionEnv, script NativeVersionScript) (*NativePeer, *net.UnixConn) {
	t.Helper()
	peer, row := natFixWorkerTSeam(t, s.trial, NativeScriptedVersion)
	if err := natFixScriptTCall(t, "AdmitScripted", func(ctx context.Context) error { return peer.AdmitScripted(ctx, natFixWorkerTSeamPID, script) }); err != nil {
		t.Fatalf("AdmitScripted on the seam: %v", natFixWorkerTClass(err))
	}
	if !natFixScriptTExpect(t, row, natFixScriptTOpAdmit, natFixScriptTAdmitPayload(probes, script), "ADMIT frame") {
		t.FailNow()
	}
	return peer, row
}

// natFixScriptTAnnouncePayload is an ANNOUNCE payload: argc, the argv[1] flag and one class per selected key.
func natFixScriptTAnnouncePayload(argc uint32, flag byte, classes ...byte) []byte {
	return slices.Concat(binary.BigEndian.AppendUint32(nil, argc), []byte{flag}, classes)
}

// natFixScriptTSeamRead runs ReadScriptedAnnounce on a seam peer after the row wrote frames.
func natFixScriptTSeamRead(t *testing.T, peer *NativePeer, row *net.UnixConn, frames ...[]byte) (NativeInvocation, error) {
	t.Helper()
	natFixWorkerTWrite(t, row, frames...)
	var inv NativeInvocation
	err := natFixScriptTCall(t, "ReadScriptedAnnounce", func(ctx context.Context) error {
		var err error
		inv, err = peer.ReadScriptedAnnounce(ctx)
		return err
	})
	return inv, err
}

// natFixScriptTSeamReleased drives a seam peer with probes zero through ADMIT of script, a valid ANNOUNCE of the sole
// version argument and RELEASE, requiring the RELEASE frame exactly.
func natFixScriptTSeamReleased(t *testing.T, s *natFixWorkerTTrial, script NativeVersionScript) (*NativePeer, *net.UnixConn) {
	t.Helper()
	peer, row := natFixScriptTSeamAdmit(t, s, 0, script)
	if _, err := natFixScriptTSeamRead(t, peer, row, natFixScriptTFrame(natFixScriptTOpAnnounce, natFixScriptTAnnouncePayload(2, 1))); err != nil {
		t.Fatalf("ReadScriptedAnnounce on the seam: %v", natFixWorkerTClass(err))
	}
	if err := natFixScriptTCall(t, "ReleaseScripted", peer.ReleaseScripted); err != nil {
		t.Fatalf("ReleaseScripted on the seam: %v", natFixWorkerTClass(err))
	}
	if !natFixScriptTExpect(t, row, natFixScriptTOpRelease, nil, "RELEASE frame") {
		t.FailNow()
	}
	return peer, row
}

// natFixScriptTSaturated returns the write end of a fresh pipe whose buffer the row filled before any launch, by
// write system calls on the retained write descriptor: bulk writes until one returns would-block, then one-byte
// writes until one returns would-block, all within natFixScriptTFillCeiling bytes and natFixScriptTFillRetries
// attempts without progress. Only that state counts as saturated. The descriptor's flags are read first; when it is
// blocking, nonblocking is set for the probe only, and on every return path after the flags were read they are
// restored and read back, before the row starts any child: the access and blocking modes must equal the original
// ones. The rest of the word is not compared, because Darwin also reports a flag its kernel sets on an open file once
// a write moved bytes, and restoring the flags does not clear it. A fill that never reaches would-block, or a
// restoration that fails, is a fixture failure, never a pass. The read end stays open and undrained until the row
// ends, so the pipe is still saturated when the row releases.
func natFixScriptTSaturated(t *testing.T) *os.File {
	t.Helper()
	_, w := natFixWorkerTPipe(t)
	raw, err := w.SyscallConn()
	if err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	var (
		total                         int
		full                          bool
		flagsErr, fillErr, restoreErr error
	)
	if err := raw.Control(func(fd uintptr) {
		orig, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
		if err != nil {
			flagsErr = err
			return
		}
		defer func() {
			if orig&unix.O_NONBLOCK == 0 {
				if _, err := unix.FcntlInt(fd, unix.F_SETFL, orig); err != nil {
					restoreErr = err
					return
				}
			}
			switch got, err := unix.FcntlInt(fd, unix.F_GETFL, 0); {
			case err != nil:
				restoreErr = err
			case got&(unix.O_ACCMODE|unix.O_NONBLOCK) != orig&(unix.O_ACCMODE|unix.O_NONBLOCK):
				restoreErr = errors.New("the access or blocking mode read back differs from the original")
			}
		}()
		if orig&unix.O_NONBLOCK == 0 {
			if _, err := unix.FcntlInt(fd, unix.F_SETFL, orig|unix.O_NONBLOCK); err != nil {
				fillErr = err
				return
			}
		}
		fill := func(chunk []byte) bool {
			for stalled := 0; total < natFixScriptTFillCeiling; {
				n, err := unix.Write(int(fd), chunk)
				switch {
				case errors.Is(err, unix.EAGAIN):
					return true
				case err != nil && !errors.Is(err, unix.EINTR):
					fillErr = err
					return false
				case n > 0:
					total += n
					stalled = 0
				default:
					if stalled++; stalled > natFixScriptTFillRetries {
						return false
					}
				}
			}
			return false
		}
		full = fill(make([]byte, 4096)) && fill([]byte{0})
	}); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	switch {
	case flagsErr != nil:
		t.Fatalf("fixture error: read the pipe's flags: %s", natFixWorkerTClass(flagsErr))
	case restoreErr != nil:
		t.Fatalf("fixture error: restore the pipe's flags: %s", natFixWorkerTClass(restoreErr))
	case fillErr != nil:
		t.Fatalf("fixture error: fill the pipe: %s", natFixWorkerTClass(fillErr))
	case !full:
		t.Fatalf("fixture error: hosted condition not met: %d bytes written without a would-block on a bulk and then a one-byte write; inconclusive, never a pass", total)
	}
	return w
}

// natFixScriptTEntries lists the names in the stage directory, sorted, through the descriptor the harness held
// before any trial existed. The names are compared, never printed.
func natFixScriptTEntries(t *testing.T, h nativeHarness) []string {
	t.Helper()
	d, err := h.held.Open(".")
	if err != nil {
		t.Fatalf("fixture error: open the held stage directory: %s", natFixWorkerTClass(err))
	}
	defer func() { _ = d.Close() }()
	names, err := d.Readdirnames(-1)
	if err != nil {
		t.Fatalf("fixture error: list the held stage directory: %s", natFixWorkerTClass(err))
	}
	slices.Sort(names)
	return names
}

func TestNativeScriptedPrepare(t *testing.T) {
	tests := map[string]struct {
		probes  NativeVersionEnv
		refused bool
	}{
		"success: no probe selected":                    {probes: 0},
		"success: the supplied probe selected":          {probes: 1},
		"success: the ambient probe selected":           {probes: 2},
		"success: both probes selected":                 {probes: 3},
		"error: a reserved probe bit is refused":        {probes: 4, refused: true},
		"error: the highest reserved bit is refused":    {probes: 0x80, refused: true},
		"error: a reserved bit beside valid ones fails": {probes: 0x13, refused: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			if !tt.refused {
				// A wrong implementation stages another family's name or bank, or names another controller: the
				// basename must name role a and this process, and the tickets file must hold one version ticket that
				// is not all zero bytes and no worker ticket. No byte of the file is printed.
				s := natFixScriptTPrepare(t, h, tt.probes, false)
				m := natFixScriptTStaged.FindStringSubmatch(s.base)
				if m[1] != strconv.Itoa(os.Getpid()) {
					t.Errorf("the staged basename names another controller process")
				}
				data := s.tickets(t)
				if data[0] != 1 || data[1] != 0 {
					t.Errorf("the tickets header does not name one version ticket and no worker ticket")
				}
				ticket := data[2 : 2+nativeSecretLen]
				if !slices.ContainsFunc(ticket, func(b byte) bool { return b != 0 }) {
					t.Errorf("the one ticket is all zero bytes")
				}
				// The capability must not be derivable from the locator: compared privately with the trial-id field and
				// with the whole basename, in the hexadecimal the locator uses.
				if encoded := hex.EncodeToString(ticket); m[2] == encoded || strings.Contains(strings.ToLower(s.base), encoded) {
					t.Errorf("the staged basename discloses the ticket")
				}
				return
			}
			// The selection is validated before staging. The held stage directory is listed before the call and again
			// right after it, before anything is closed, so a trial that was staged and returned, or staged and left
			// for Close to remove, is seen. The refusal's error is not a named sentinel.
			before := natFixScriptTEntries(t, h)
			trial, err := natFixWorkerTGuard(t, "PrepareNativeScripted", func() (*NativeTrial, error) {
				return PrepareNativeScripted(h.env, h.stage, tt.probes)
			})
			after := natFixScriptTEntries(t, h)
			if trial != nil {
				t.Errorf("PrepareNativeScripted(%d) returned a trial with its refusal", tt.probes)
				natFixWorkerTLogClose(t, trial)
			}
			if err == nil {
				t.Errorf("PrepareNativeScripted(%d) returned no error, want a refusal", tt.probes)
			}
			if !slices.Equal(after, before) {
				t.Errorf("the held stage directory holds %d entries after the refusal and %d before, or other names", len(after), len(before))
			}
		})
	}
}

func TestNativeScriptedScriptRefusedLocally(t *testing.T) {
	// Every script is validated, and every unused field must be zero, before any byte is sent. On the seam the row
	// owns the other end of the control connection, so the refusal is observed where it happens: a local protocol
	// rejection, no byte on the wire, no admission, and a valid frame queued before the call left unread.
	line := func(s string) NativeVersionScript { return NativeVersionScript{Output: 1, Line: s} }
	tests := map[string]NativeVersionScript{
		"error: an unknown output kind":                    {Output: 4},
		"error: an empty literal line":                     line(""),
		"error: a literal line of 97 bytes":                line(strings.Repeat("x", 97)),
		"error: a literal line holding a line feed":        line("1.2.5" + string([]byte{0x0a})),
		"error: a literal line holding a carriage return":  line("1.2.5" + string([]byte{0x0d})),
		"error: a literal line holding a unit separator":   line("1.2.5" + string([]byte{0x1f})),
		"error: a literal line holding a delete byte":      line("1.2.5" + string([]byte{0x7f})),
		"error: a literal line holding a non-ASCII byte":   line("1.2.5" + string([]byte{0xc3, 0xa9})),
		"error: a version component over 999999999":        {Output: 2, Version: [3]uint32{1_000_000_000, 0, 0}},
		"error: a pattern count of 7":                      {Output: 3, Count: 7},
		"error: a pattern count of 8193":                   {Output: 3, Count: natFixScriptTMaxCount + 1, Hold: true},
		"error: an exit script of 4097 bytes":              {Output: 3, Count: natFixScriptTLimit + 1},
		"error: a hold with a nonzero status":              {Output: 3, Count: natFixScriptTLimit + 1, Hold: true, Status: 3},
		"error: an empty output with a line":               {Output: 0, Line: "1.2.5"},
		"error: an empty output with a version":            {Output: 0, Version: [3]uint32{1, 2, 5}},
		"error: an empty output with a count":              {Output: 0, Count: 8},
		"error: a literal line with a version":             {Output: 1, Line: "1.2.5", Version: [3]uint32{1, 2, 5}},
		"error: a numeric version with a line":             {Output: 2, Version: [3]uint32{1, 2, 5}, Line: "1.2.5"},
		"error: a numeric version with a count":            {Output: 2, Version: [3]uint32{1, 2, 5}, Count: 8},
		"error: a counted pattern with a line":             {Output: 3, Count: 8, Line: "1.2.5"},
		"error: a counted pattern with a version":          {Output: 3, Count: 8, Version: [3]uint32{1, 2, 5}},
		"error: a counted pattern with a version and hold": {Output: 3, Count: natFixScriptTLimit + 1, Hold: true, Version: [3]uint32{1, 2, 5}},
	}
	for name, script := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, false)
			peer, row := natFixWorkerTSeam(t, s.trial, NativeScriptedVersion)
			valid := NativeVersionScript{Output: 2, Version: [3]uint32{1, 2, 5}}
			pending := natFixScriptTFrame(natFixScriptTOpAnnounce, natFixScriptTAnnouncePayload(2, 1))
			natFixScriptTLocal(t, peer, row, pending, func(ctx context.Context) error {
				return peer.AdmitScripted(ctx, natFixWorkerTSeamPID, script)
			}, natFixScriptTLegal{call: func(ctx context.Context) error { return peer.AdmitScripted(ctx, natFixWorkerTSeamPID, valid) }})
		})
	}
}

// natFixScriptTRefusedUntouched requires that AcceptLaunch(role, index) is refused with a protocol rejection while an
// owned scripted launch is queued on the trial's listener, and that the same launch is then accepted for role a at
// index zero as the owned child: a refusal that did listener I/O, or that spent the role-a ticket, would leave
// nothing to accept.
func natFixScriptTRefusedUntouched(t *testing.T, h nativeHarness, s *natFixWorkerTTrial, role NativeRole, index int) {
	t.Helper()
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
	// The launch must already be queued when the invalid call is made, or an untouched queue would prove nothing.
	if !natFixWorkerTPending(t, s, l.child.start.Add(natFixWorkerTHandshake+natFixWorkerTHandshakeMargin)) {
		t.Fatalf("fixture error: hosted condition not met: the launch did not connect within its handshake window; inconclusive, never a pass")
	}
	natFixWorkerTRefusedQuickly(t, s.trial, role, index, ErrNativeProtocol)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeScriptedVersion, 0)
	switch {
	case err != nil:
		t.Errorf("AcceptLaunch(scripted, 0) after the refusal: %v, want the queued launch untouched", natFixWorkerTClass(err))
	case peer.PID() != l.child.cmd.Process.Pid:
		t.Errorf("AcceptLaunch(scripted, 0) accepted another process, want the queued launch")
	}
	if peer != nil {
		_ = peer.Close() // The launch then ends on its own, as a controller loss before admission.
	}
	_ = natFixWorkerTFinish(t, l.child, deadline)
}

func TestNativeScriptedAcceptRefusals(t *testing.T) {
	// The one ticket is scoped to role a at index zero; any other role or index is refused without touching a
	// queued launch or the ticket. A consumed or an expired expectation is refused as consumed on reuse.
	tests := map[string]struct {
		role  NativeRole
		index int
	}{
		"error: a scripted index beyond the bank": {role: NativeScriptedVersion, index: 1},
		"error: a negative scripted index":        {role: NativeScriptedVersion, index: -1},
		"error: the legacy version role":          {role: NativeVersion, index: 0},
		"error: the worker role":                  {role: NativeWorker, index: 0},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, false)
			natFixScriptTRefusedUntouched(t, h, s, tt.role, tt.index)
		})
	}
	t.Run("error: the consumed ticket is refused on reuse", func(t *testing.T) {
		h := newNativeHarness(t)
		s := natFixScriptTPrepare(t, h, 0, false)
		deadline := time.Now().Add(natFixWorkerTRowLimit)
		l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		defer cancel()
		peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeScriptedVersion, 0)
		if err != nil || peer.PID() != l.child.cmd.Process.Pid {
			t.Fatalf("AcceptLaunch(scripted, 0): %v; the peer must be the owned child", natFixWorkerTClass(err))
		}
		natFixWorkerTRefusedQuickly(t, s.trial, NativeScriptedVersion, 0, ErrNativeCapabilityConsumed)
		_ = peer.Close()
		_ = natFixWorkerTFinish(t, l.child, deadline)
	})
	t.Run("error: an expired expectation is refused on reuse", func(t *testing.T) {
		h := newNativeHarness(t)
		s := natFixScriptTPrepare(t, h, 0, false)
		// Nothing is launched, so the accept can only expire. The expiry is witnessed three ways: the error is of the
		// deadline class, the call returned no earlier than the context's own deadline by the monotonic clock, and the
		// context itself expired. An instant refusal, a credential or a transport failure is not an expiry.
		ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTMiss)
		defer cancel()
		deadline, _ := ctx.Deadline()
		// Immediately before the call the deadline must still be ahead and the context live; otherwise the call could
		// only see an expectation that had already expired, and the invocation window was missed.
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			t.Fatalf("fixture error: the accept's context was no longer live when the call was made; inconclusive, never a pass")
		}
		peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeScriptedVersion, 0)
		returned := time.Now()
		switch {
		case peer != nil || err == nil:
			t.Fatalf("AcceptLaunch with no launch returned a peer")
		case !errors.Is(err, os.ErrDeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded):
			t.Fatalf("AcceptLaunch with no launch returned %s, want an expiry of the deadline class", natFixWorkerTClass(err))
		case returned.Before(deadline):
			t.Fatalf("AcceptLaunch returned %v before its deadline; an expiry waits for it", deadline.Sub(returned))
		}
		select {
		case <-ctx.Done():
		case <-time.After(natFixWorkerTNoIO):
		}
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatalf("the accept's context did not expire (%s)", natFixWorkerTClass(ctx.Err()))
		}
		natFixWorkerTRefusedQuickly(t, s.trial, NativeScriptedVersion, 0, ErrNativeCapabilityConsumed)
	})
}

func TestNativeScriptedOrder(t *testing.T) {
	// A call out of its state, or an operation of another role made in that operation's own legal state, is refused
	// locally on the seam. A valid frame is already pending on the row's end, so a wrongly started read is seen when
	// the row reads that frame back and finds it missing, whatever the call returned.
	exit := NativeVersionScript{Output: 2, Version: [3]uint32{1, 2, 5}}
	announce := natFixScriptTFrame(natFixScriptTOpAnnounce, natFixScriptTAnnouncePayload(2, 1))
	printed := natFixScriptTFrame(natFixScriptTOpPrinted, nil)
	const (
		authenticated = iota
		admitted
		announced
		released
	)
	tests := map[string]struct {
		stage   int
		hold    bool
		pending []byte
		illegal func(ctx context.Context, p *NativePeer) error
	}{
		"error: ordinary Admit of a scripted peer": {stage: authenticated, pending: announce, illegal: func(_ context.Context, p *NativePeer) error {
			return p.Admit(natFixWorkerTSeamPID)
		}},
		"error: a worker admission of a scripted peer": {stage: authenticated, pending: announce, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.AdmitWorker(ctx, NativeWorkerID{Generation: natFixWorkerTGeneration, PID: natFixWorkerTSeamPID, Port: natFixWorkerTPort}, NativeExitAfterTERM, natFixWorkerTToken)
		}},
		"error: an announcement read before ADMIT": {stage: authenticated, pending: announce, illegal: func(ctx context.Context, p *NativePeer) error {
			_, err := p.ReadScriptedAnnounce(ctx)
			return err
		}},
		"error: the legacy announcement read": {stage: admitted, pending: natFixScriptTFrame(natFixScriptTOpAnnounce, nil), illegal: func(ctx context.Context, p *NativePeer) error {
			return p.ReadAnnounce(ctx)
		}},
		"error: a release before the announcement": {stage: admitted, pending: announce, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.ReleaseScripted(ctx)
		}},
		"error: a second admission": {stage: admitted, pending: announce, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.AdmitScripted(ctx, natFixWorkerTSeamPID, exit)
		}},
		"error: the legacy version request": {stage: announced, pending: printed, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.RequestVersion(ctx)
		}},
		"error: a second announcement read": {stage: announced, pending: announce, illegal: func(ctx context.Context, p *NativePeer) error {
			_, err := p.ReadScriptedAnnounce(ctx)
			return err
		}},
		"error: PRINTED read before the release": {stage: announced, pending: printed, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.ReadScriptedPrinted(ctx)
		}},
		"error: an acknowledgment before PRINTED": {stage: released, pending: printed, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.Acknowledge(ctx)
		}},
		"error: a second release": {stage: released, pending: printed, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.ReleaseScripted(ctx)
		}},
		"error: PRINTED read for a hold": {stage: released, hold: true, pending: printed, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.ReadScriptedPrinted(ctx)
		}},
		"error: an acknowledgment of a hold": {stage: released, hold: true, pending: printed, illegal: func(ctx context.Context, p *NativePeer) error {
			return p.Acknowledge(ctx)
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, false)
			script := exit
			script.Hold = tt.hold
			var (
				peer *NativePeer
				row  *net.UnixConn
			)
			switch tt.stage {
			case authenticated:
				peer, row = natFixWorkerTSeam(t, s.trial, NativeScriptedVersion)
			case admitted:
				peer, row = natFixScriptTSeamAdmit(t, s, 0, script)
			case announced:
				peer, row = natFixScriptTSeamAdmit(t, s, 0, script)
				if _, err := natFixScriptTSeamRead(t, peer, row, announce); err != nil {
					t.Fatalf("ReadScriptedAnnounce on the seam: %v", natFixWorkerTClass(err))
				}
			case released:
				peer, row = natFixScriptTSeamReleased(t, s, script)
			}
			// The transition valid next in the stage the row reached, for a peer a refusal left failed but open.
			var legal natFixScriptTLegal
			switch {
			case tt.stage == authenticated:
				legal.call = func(ctx context.Context) error { return peer.AdmitScripted(ctx, natFixWorkerTSeamPID, script) }
			case tt.stage == admitted:
				legal.call = func(ctx context.Context) error {
					_, err := peer.ReadScriptedAnnounce(ctx)
					return err
				}
				legal.frame = announce
			case tt.stage == announced:
				legal.call = peer.ReleaseScripted
			case !tt.hold:
				legal.call, legal.frame = peer.ReadScriptedPrinted, printed
			}
			natFixScriptTLocal(t, peer, row, tt.pending, func(ctx context.Context) error { return tt.illegal(ctx, peer) }, legal)
		})
	}
}

func TestNativeScriptedExit(t *testing.T) {
	// An exit script writes exactly its stdout after RELEASE, reports PRINTED, is still running until RECEIVED, and
	// then exits with exactly the selected status. The row reads the selected bytes before it waits for PRINTED, so
	// no pipe capacity is assumed. A wrong implementation writes in the observed window before RELEASE, changes or
	// truncates bytes, exits before RECEIVED, or exits 0.
	version := func(a, b, c uint32, status uint8) NativeVersionScript {
		return NativeVersionScript{Output: 2, Version: [3]uint32{a, b, c}, Status: status}
	}
	tests := map[string]NativeVersionScript{
		"success: an empty output exits 0":                          {Output: 0},
		"success: an empty output exits 3":                          {Output: 0, Status: 3},
		"success: a valid version exits 0":                          version(1, 2, 5, 0),
		"success: a valid version exits 3 after its output":         version(1, 2, 5, 3),
		"success: the largest version components print canonically": version(999_999_999, 0, 999_999_999, 0),
		"success: zero components print canonically":                version(0, 0, 0, 0),
		"success: status 255 is kept":                               version(1, 2, 4, 255),
		"success: a chosen invalid line is written as given":        {Output: 1, Line: "not-a-version"},
		"success: a literal line holding spaces":                    {Output: 1, Line: "not a version"},
		"success: a literal line of 96 bytes":                       {Output: 1, Line: strings.Repeat("~", 96)},
		"success: the shortest counted pattern":                     {Output: 3, Count: 8},
		"success: a counted pattern of exactly 4096 bytes":          {Output: 3, Count: natFixScriptTLimit},
	}
	for name, script := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, false)
			l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
			peer := natFixScriptTReleased(t, s, l, script)
			want := natFixScriptTExpected(script)
			natFixWorkerTSame(t, "stdout after RELEASE", natFixScriptTDrain(t, l.stdout, len(want), time.Now().Add(natFixWorkerTNoIO)), want)
			if err := natFixScriptTCall(t, "ReadScriptedPrinted", peer.ReadScriptedPrinted); err != nil {
				t.Fatalf("ReadScriptedPrinted: %v", natFixWorkerTClass(err))
			}
			natFixScriptTAlive(t, l.child, natFixScriptTQuiet, "after PRINTED and before RECEIVED")
			if err := natFixScriptTCall(t, "Acknowledge", peer.Acknowledge); err != nil {
				t.Fatalf("Acknowledge: %v", natFixWorkerTClass(err))
			}
			natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTRowLimit), exitedWith(int(script.Status)), "")
		})
	}
}

// natFixScriptTRawAnnounced plays the controller for an owned launch: CHALLENGE and the verified AUTH, then the given
// ADMIT payload, then the exact ANNOUNCE of the sole version argument with no catalog key selected. It returns the
// connection, or nil after failing the row; no later command is sent after a failed step.
func natFixScriptTRawAnnounced(t *testing.T, s *natFixWorkerTTrial, l *natFixScriptTLaunch, admit []byte, deadline time.Time) *net.UnixConn {
	t.Helper()
	conn := natFixScriptTRaw(t, s, l.child, deadline)
	if conn == nil {
		return nil
	}
	natFixWorkerTWriteRaw(t, conn, deadline, natFixScriptTFrame(natFixScriptTOpAdmit, admit))
	if !natFixScriptTExpect(t, conn, natFixScriptTOpAnnounce, natFixScriptTAnnouncePayload(2, 1), "ANNOUNCE") {
		return nil
	}
	return conn
}

func TestNativeScriptedHold(t *testing.T) {
	// A hold script writes its bytes, keeps stdout open and waits silently: no PRINTED, no other control byte, no
	// exit. The row plays the controller, so the control connection itself is watched; it must stay open and silent
	// while the child keeps running. Only the owner's kill ends it. That the API never waits for a hold's PRINTED is
	// decided on the seam by TestNativeScriptedOrder.
	tests := map[string]NativeVersionScript{
		"success: an overflow of 4097 bytes is held":    {Output: 3, Count: natFixScriptTLimit + 1, Hold: true},
		"success: the largest pattern of 8192 bytes":    {Output: 3, Count: natFixScriptTMaxCount, Hold: true},
		"success: a valid version is held":              {Output: 2, Version: [3]uint32{1, 2, 5}, Hold: true},
		"success: an empty output is a silent hang":     {Output: 0, Hold: true},
		"success: a counted pattern of 4096 bytes held": {Output: 3, Count: natFixScriptTLimit, Hold: true},
	}
	release := natFixScriptTFrame(natFixScriptTOpRelease, nil)
	for name, script := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, false)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
			conn := natFixScriptTRawAnnounced(t, s, l, natFixScriptTAdmitPayload(0, script), deadline)
			if conn == nil {
				return
			}
			natFixScriptTQuietFor(t, l.stdout, natFixScriptTQuiet, "stdout in the observed window before RELEASE")
			natFixWorkerTWriteRaw(t, conn, deadline, release)
			want := natFixScriptTExpected(script)
			natFixWorkerTSame(t, "held stdout", natFixScriptTDrain(t, l.stdout, len(want), time.Now().Add(natFixWorkerTNoIO)), want)
			natFixScriptTQuietFor(t, l.stdout, natFixScriptTQuiet, "stdout after the selected bytes")
			natFixScriptTSilent(t, conn, natFixScriptTHeld, "control while holding")
			natFixScriptTAlive(t, l.child, natFixScriptTQuiet, "after a held output")
			natFixScriptTKilled(t, l)
		})
	}
}

func TestNativeScriptedHoldReaderGone(t *testing.T) {
	// The reader closes stdout before RELEASE, so before the write starts. The hold then stays held for its owner's
	// kill: a broken pipe is never turned into an exit, successful or not, and SIGPIPE does not end it. A reader that
	// goes away while a write is in progress is decided by reading.
	h := newNativeHarness(t)
	s := natFixScriptTPrepare(t, h, 0, false)
	l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
	peer, _ := natFixScriptTAnnounced(t, s, l, NativeVersionScript{Output: 3, Count: natFixScriptTMaxCount, Hold: true})
	if err := l.stdout.Close(); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	l.stdout = nil
	if err := natFixScriptTCall(t, "ReleaseScripted", peer.ReleaseScripted); err != nil {
		t.Fatalf("ReleaseScripted: %v", natFixWorkerTClass(err))
	}
	natFixScriptTAlive(t, l.child, natFixScriptTHeld, "after its reader closed stdout")
	natFixScriptTKilled(t, l)
}

func TestNativeScriptedInvocation(t *testing.T) {
	// ANNOUNCE reports argc, whether argv[1] is exactly version, and one class per selected catalog key in bit
	// order: absent (0), present once with the expected bytes (1), present otherwise (2). Repeated entries cannot be
	// handed through the launcher, which keeps the last of them; that class is decided by reading. The report is
	// compared privately; a mismatch names only the field.
	sole := func(classes ...uint8) NativeInvocation {
		return NativeInvocation{Argc: 2, Argv1IsVersion: true, Classes: classes}
	}
	tests := map[string]struct {
		args   []string
		env    []string
		probes NativeVersionEnv
		want   NativeInvocation
	}{
		"success: the sole version argument":             {args: []string{"version"}, want: sole()},
		"error: no argument":                             {args: nil, want: NativeInvocation{Argc: 1}},
		"error: version and a second argument":           {args: []string{"version", "x"}, want: NativeInvocation{Argc: 3, Argv1IsVersion: true}},
		"error: a capitalised version":                   {args: []string{"Version"}, want: NativeInvocation{Argc: 2}},
		"error: a version argument with a trailing byte": {args: []string{"version "}, want: NativeInvocation{Argc: 2}},
		"error: a prefix of version":                     {args: []string{"versio"}, want: NativeInvocation{Argc: 2}},
		"error: version as the second argument":          {args: []string{"--", "version"}, want: NativeInvocation{Argc: 3}},
		"success: an empty environment with both probes": {args: []string{"version"}, probes: 3, want: sole(0, 0)},
		"success: the supplied key alone": {
			args: []string{"version"}, probes: 3, env: []string{natFixScriptTSupplied + "=" + natFixScriptTSuppliedValue},
			want: sole(1, 0),
		},
		"success: both keys with their expected values": {
			args: []string{"version"}, probes: 3, env: []string{natFixScriptTSupplied + "=" + natFixScriptTSuppliedValue, natFixScriptTAmbient + "=" + natFixScriptTAmbientValue},
			want: sole(1, 1),
		},
		"error: an empty supplied value": {
			args: []string{"version"}, probes: 1, env: []string{natFixScriptTSupplied + "="},
			want: sole(2),
		},
		"error: a different ambient value": {
			args: []string{"version"}, probes: 2, env: []string{natFixScriptTAmbient + "=" + natFixScriptTSuppliedValue},
			want: sole(2),
		},
		"error: a supplied value with a trailing byte": {
			args: []string{"version"}, probes: 1, env: []string{natFixScriptTSupplied + "=" + natFixScriptTSuppliedValue + "x"},
			want: sole(2),
		},
		"success: an unselected key is not reported": {
			args: []string{"version"}, probes: 2, env: []string{natFixScriptTSupplied + "=" + natFixScriptTSuppliedValue},
			want: sole(0),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, tt.probes, false)
			env := tt.env
			if env == nil {
				env = []string{}
			}
			l := natFixScriptTLaunchPiped(t, h, s, tt.args, env)
			peer, got := natFixScriptTAnnounced(t, s, l, NativeVersionScript{})
			if bad := natFixScriptTInvocationFields(got, tt.want); bad != nil {
				t.Errorf("invocation: %v differ", bad)
			}
			for _, step := range []struct {
				name string
				call func(ctx context.Context) error
			}{
				{"ReleaseScripted", peer.ReleaseScripted},
				{"ReadScriptedPrinted", peer.ReadScriptedPrinted},
				{"Acknowledge", peer.Acknowledge},
			} {
				if err := natFixScriptTCall(t, step.name, step.call); err != nil {
					t.Fatalf("%s: %v", step.name, natFixWorkerTClass(err))
				}
			}
			natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTRowLimit), exitedWith(0), "")
		})
	}
}

func TestNativeScriptedUnbound(t *testing.T) {
	// A bound process that is not the authenticated peer is refused with ErrNativeUnbound before any ADMIT; the peer
	// is closed and its ticket stays burned.
	script := NativeVersionScript{Output: 2, Version: [3]uint32{1, 2, 5}}
	t.Run("error: an owned launch bound to another process is closed before ADMIT", func(t *testing.T) {
		// The peer is first required to be the owned child by its kernel credentials; the bound value is this test
		// process. The child then sees its controller's close before any ADMIT and ends with its early-EOF status. A
		// controller that kept the connection open would leave it to its handshake timeout, and one that sent the
		// ADMIT would let it announce instead.
		h := newNativeHarness(t)
		s := natFixScriptTPrepare(t, h, 0, false)
		l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
		ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
		defer cancel()
		peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeScriptedVersion, 0)
		if err != nil || peer.PID() != l.child.cmd.Process.Pid {
			t.Fatalf("AcceptLaunch(scripted, 0): %v; the peer must be the owned child", natFixWorkerTClass(err))
		}
		err = natFixScriptTCall(t, "AdmitScripted", func(ctx context.Context) error { return peer.AdmitScripted(ctx, os.Getpid(), script) })
		if !errors.Is(err, ErrNativeUnbound) {
			t.Errorf("AdmitScripted with another process returned %s, want %v", natFixWorkerTClass(err), ErrNativeUnbound)
		}
		natFixWorkerTRefusedQuickly(t, s.trial, NativeScriptedVersion, 0, ErrNativeCapabilityConsumed)
		natFixScriptTEnd(t, l, l.child.start.Add(natFixWorkerTHandshake+natFixWorkerTHandshakeMargin), exitedWith(natFixScriptTIO), "")
	})
	t.Run("error: a seam peer bound to another process closes with no byte", func(t *testing.T) {
		// On the seam the row owns the other end: the binding failure must close it, and no byte may come first. A
		// deadline is not a close.
		h := newNativeHarness(t)
		s := natFixScriptTPrepare(t, h, 0, false)
		peer, row := natFixWorkerTSeam(t, s.trial, NativeScriptedVersion)
		err := natFixScriptTCall(t, "AdmitScripted", func(ctx context.Context) error {
			return peer.AdmitScripted(ctx, natFixWorkerTSeamPID+1, script)
		})
		if !errors.Is(err, ErrNativeUnbound) {
			t.Errorf("AdmitScripted with another process returned %s, want %v", natFixWorkerTClass(err), ErrNativeUnbound)
		}
		natFixWorkerTEOF(t, row, "after the binding failure")
	})
}

// natFixScriptTLost requires that a child whose controller closed ends with a nonzero exit, not a signal, within
// natFixWorkerTNoIO, long before its alarm, and that it wrote nothing to stderr.
func natFixScriptTLost(t *testing.T, l *natFixScriptTLaunch) {
	t.Helper()
	got := natFixWorkerTFinish(t, l.child, time.Now().Add(natFixWorkerTNoIO))
	if !got.Exited || got.Code == 0 {
		t.Errorf("a child that lost its controller ended with %+v, want a nonzero exit within %v", got, natFixWorkerTNoIO)
	}
	natFixWorkerTNoBytes(t, "stderr", natFixWorkerTReadHeld(t, l.stderr))
}

func TestNativeScriptedBlockedOutput(t *testing.T) {
	// The row fills the stdout pipe before the start and observes it full, so a released exit script cannot complete
	// its output: the challenge is a saturated pipe. The child must not report PRINTED for output it could not write,
	// ReleaseScripted must not wait for the output, and the child ends nonzero soon after its controller's loss
	// instead of blocking until its alarm. That the child keeps polling its controller while a write is pending is
	// decided by reading. The read end stays open, undrained, until the row ends.
	script := NativeVersionScript{Output: 3, Count: natFixScriptTLimit}
	t.Run("error: a blocked output reports no PRINTED and ends on its controller's loss", func(t *testing.T) {
		h := newNativeHarness(t)
		s := natFixScriptTPrepare(t, h, 0, false)
		w := natFixScriptTSaturated(t)
		deadline := time.Now().Add(natFixWorkerTRowLimit)
		child, stderr := natFixScriptTStart(t, h, s, []string{"version"}, []string{}, w)
		l := &natFixScriptTLaunch{child: child, stderr: stderr}
		conn := natFixScriptTRawAnnounced(t, s, l, natFixScriptTAdmitPayload(0, script), deadline)
		if conn == nil {
			return
		}
		natFixWorkerTWriteRaw(t, conn, deadline, natFixScriptTFrame(natFixScriptTOpRelease, nil))
		natFixScriptTSilent(t, conn, natFixScriptTHeld, "control while the output is blocked")
		natFixScriptTAlive(t, child, natFixScriptTQuiet, "with its output blocked")
		if err := conn.Close(); err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		natFixScriptTLost(t, l)
	})
	t.Run("success: ReleaseScripted does not wait for a blocked output", func(t *testing.T) {
		h := newNativeHarness(t)
		s := natFixScriptTPrepare(t, h, 0, false)
		w := natFixScriptTSaturated(t)
		child, stderr := natFixScriptTStart(t, h, s, []string{"version"}, []string{}, w)
		l := &natFixScriptTLaunch{child: child, stderr: stderr}
		peer, _ := natFixScriptTAnnounced(t, s, l, script)
		start := time.Now()
		if err := natFixScriptTCall(t, "ReleaseScripted", peer.ReleaseScripted); err != nil {
			t.Fatalf("ReleaseScripted with the output blocked: %v", natFixWorkerTClass(err))
		}
		if elapsed := time.Since(start); elapsed > natFixWorkerTNoIO {
			t.Errorf("ReleaseScripted took %v, want it within %v without waiting for the output", elapsed, natFixWorkerTNoIO)
		}
		natFixScriptTAlive(t, child, natFixScriptTQuiet, "with its output blocked")
		if err := peer.Close(); err != nil {
			t.Errorf("Close: %s", natFixWorkerTClass(err))
		}
		natFixScriptTLost(t, l)
	})
}

func TestNativeScriptedAlarm(t *testing.T) {
	// With its controller and stdout held, nothing but the child's own 20 second alarm ends a silent hold: it ends by
	// SIGALRM and leaves stdout and stderr empty. The row plays the controller and sends RELEASE
	// natFixScriptTLateRelease after the start, before the entry alarm can fire. A timer armed again by that RELEASE
	// could expire no earlier than the instant the row began sending it plus the alarm, so the row's terminal
	// observation must be made, on a single read of the exit barrier with no recheck, before that instant; a later
	// observation is inconclusive and fails the row. No exact exit time is inferred. That the alarm is never armed
	// again at entry or at ADMIT is decided by reading.
	h := newNativeHarness(t)
	s := natFixScriptTPrepare(t, h, 0, false)
	l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
	payload := natFixScriptTAdmitPayload(0, NativeVersionScript{Output: 0, Hold: true})
	conn := natFixScriptTRawAnnounced(t, s, l, payload, l.child.start.Add(natFixScriptTLateRelease+natFixWorkerTNoIO))
	if conn == nil {
		return
	}
	natFixScriptTAlive(t, l.child, time.Until(l.child.start.Add(natFixScriptTLateRelease)), "until the late release")
	released := time.Now()
	natFixWorkerTWriteRaw(t, conn, released.Add(natFixWorkerTNoIO), natFixScriptTFrame(natFixScriptTOpRelease, nil))
	if sent := time.Since(l.child.start); sent >= natFixScriptTAlarm {
		t.Fatalf("fixture error: hosted condition not met: RELEASE completed %v after the start, not before the entry alarm could fire; inconclusive, never a pass", sent)
	}
	rearmed := released.Add(natFixScriptTAlarm) // The earliest expiry of a timer armed again by this RELEASE.
	n, class := natFixWorkerTBarrierOnce(l.child, rearmed)
	observed := time.Now()
	switch {
	case n != 0:
		t.Errorf("the child wrote %d bytes to its exit barrier", n)
	case class != "end":
		t.Errorf("no end was observed before a timer armed again by RELEASE could expire (exit barrier %s); inconclusive, never a pass", class)
	case !observed.Before(rearmed):
		t.Errorf("the end was observed %v after RELEASE, when a timer armed again by RELEASE could already have expired; inconclusive, never a pass", observed.Sub(released))
	}
	natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTNoIO), nativeOutcome{Code: -1, Signal: "alarm clock"}, "")
}

// natFixScriptTWatchedControl launches a scripted control child beside the original files, requires that the
// listener watch sees it queued within its handshake window, and authenticates it on the one ticket as the owned
// child. It proves the watch a row then relies on for "no connection" works on this host, with this trial; the
// row's later launch needs no ticket, since it must not connect at all.
func natFixScriptTWatchedControl(t *testing.T, h nativeHarness, s *natFixWorkerTTrial) {
	t.Helper()
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
	if !natFixWorkerTPending(t, s, l.child.start.Add(natFixWorkerTHandshake+natFixWorkerTHandshakeMargin)) {
		t.Fatalf("fixture error: the control launch was not seen queued within its handshake window; the watch cannot decide")
	}
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeScriptedVersion, 0)
	if err != nil || peer.PID() != l.child.cmd.Process.Pid {
		t.Fatalf("fixture error: the control launch did not authenticate as the owned child (%v)", natFixWorkerTClass(err))
	}
	_ = peer.Close() // The control then ends on its own, as a controller loss before admission.
	_ = natFixWorkerTFinish(t, l.child, deadline)
}

func TestNativeScriptedStaging(t *testing.T) {
	images := map[string]bool{
		"error: a staged image replaced by a copy is refused and left in place":    false,
		"error: a staged image replaced by a symlink is refused and left in place": true,
	}
	for name, symlink := range images {
		t.Run(name, func(t *testing.T) {
			// A wrong implementation checks the name or follows the symlink instead of the retained staged file, or
			// removes the substitute by name. This is the accessor's refusal only; the executed image is not observed.
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, true)
			substitute := s.substituteImage(t, symlink)
			if _, err := natFixWorkerTGuard(t, "VerifiedPath", s.trial.VerifiedPath); !errors.Is(err, ErrNativeImage) {
				t.Errorf("VerifiedPath after a substitution returned %s, want %v", natFixWorkerTClass(err), ErrNativeImage)
			}
			if err := s.trial.Close(); err == nil {
				t.Errorf("Close after the substitution reported nothing, want the foreign entry reported")
			}
			if info, err := s.dir.Lstat(s.base); err != nil || !os.SameFile(info, substitute) {
				t.Errorf("the substitute after Close: %v, want it left in place", natFixWorkerTClass(err))
			}
		})
	}
	tickets := map[string]bool{
		"error: a launch whose tickets file was replaced never connects": false,
		"error: a launch whose tickets file is missing never connects":   true,
	}
	for name, remove := range tickets {
		t.Run(name, func(t *testing.T) {
			// The staged image itself runs, verified again right before the start; only the sidecar beside it
			// changed. The replacement holds the very same bytes, so a child that opens the file by name without
			// checking the identity its basename records would connect. The row never accepts during the launch: a
			// control launch beside the original file proves the listener watch, which must then see no connection
			// through the launch's whole handshake window. A replaced file ends the child as an invalid locator (64);
			// a missing one as an invalid locator or a genuine open or I/O failure (64 or 74), and nothing else. No
			// data reaches stdout or stderr.
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, true)
			natFixScriptTWatchedControl(t, h, s)
			var data []byte
			if !remove {
				data = s.tickets(t)
			}
			s.replaceTickets(t, data)
			l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
			natFixWorkerTNoConnection(t, s, l.child)
			if remove {
				got := natFixWorkerTFinish(t, l.child, time.Now().Add(natFixWorkerTRowLimit))
				if got != exitedWith(natFixScriptTRefusedLocator) && got != exitedWith(natFixScriptTIO) {
					t.Errorf("a launch with a missing tickets file ended with %+v, want exit %d (invalid locator) or %d (open or I/O failure)", got, natFixScriptTRefusedLocator, natFixScriptTIO)
				}
				out, err := natFixWorkerTRead(l.stdout, natFixScriptTMaxCount, time.Now().Add(natFixWorkerTNoIO))
				if err != nil {
					t.Errorf("stdout after the end: %d bytes, %s", len(out), natFixWorkerTClass(err))
				}
				natFixWorkerTNoBytes(t, "stdout", out)
				natFixWorkerTNoBytes(t, "stderr", natFixWorkerTReadHeld(t, l.stderr))
				return
			}
			natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTRowLimit), exitedWith(natFixScriptTRefusedLocator), "")
		})
	}
	t.Run("error: Close keeps a foreign tickets file", func(t *testing.T) {
		// The tickets file was replaced after preparation: Close removes only what the trial created and reports the
		// foreign entry. A wrong implementation removes by name.
		h := newNativeHarness(t)
		s := natFixScriptTPrepare(t, h, 0, true)
		created := s.replaceTickets(t, make([]byte, s.ticketsLen()))
		if err := s.trial.Close(); err == nil {
			t.Errorf("Close after the tickets file was replaced reported nothing, want the foreign entry reported")
		}
		if info, err := s.dir.Lstat("tickets"); err != nil || !os.SameFile(info, created) {
			t.Errorf("the foreign tickets file after Close: %v, want it left in place", natFixWorkerTClass(err))
		}
	})
}

// natFixScriptTFrame is a scripted frame with the given header bytes and payload.
func natFixScriptTFrame(op byte, payload []byte) []byte {
	return natFixWorkerTFrame(NativeScriptedVersion, op, len(payload), payload)
}

// natFixScriptTAdmit is an ADMIT payload: mask, after, status, output kind, operand length and operand.
func natFixScriptTAdmit(mask, after, status, kind byte, operand []byte) []byte {
	return slices.Concat([]byte{mask, after, status, kind}, binary.BigEndian.AppendUint16(nil, uint16(len(operand))), operand)
}

// natFixScriptTVersionOperand is the numeric version operand: three big-endian components.
func natFixScriptTVersionOperand(a, b, c uint32) []byte {
	return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, a), b), c)
}

// natFixScriptTRawConn accepts one connection on the trial's listener without the API under test and requires that
// it is the owned child by the kernel's peer credentials. Nothing is sent on it.
func natFixScriptTRawConn(t *testing.T, s *natFixWorkerTTrial, child *nativeChild, deadline time.Time) *net.UnixConn {
	t.Helper()
	conn := natFixWorkerTAcceptRaw(t, s.trial, deadline)
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	uid, pid, err := peerCredentials(conn)
	if err != nil || uid != os.Geteuid() || pid != child.cmd.Process.Pid {
		t.Fatalf("fixture error: the raw connection is not the owned child by its kernel credentials (%v)", natFixWorkerTClass(err))
	}
	return conn
}

// natFixScriptTRaw plays the controller on the trial's listener without the API under test: natFixScriptTRawConn,
// then CHALLENGE for index zero, and the AUTH verified field by field: nonce, the one ticket, the claimed process,
// the linked tag, and the staged image's device and inode, the device in its unsigned 32-bit pattern on Darwin. It
// returns the connection, or nil after failing the row when the AUTH does not verify. Mismatches are named by field
// only.
func natFixScriptTRaw(t *testing.T, s *natFixWorkerTTrial, child *nativeChild, deadline time.Time) *net.UnixConn {
	t.Helper()
	conn := natFixScriptTRawConn(t, s, child, deadline)
	nonce := natFixWorkerTMustHex(natFixWorkerTHex(t, nativeSecretLen))
	natFixWorkerTWriteRaw(t, conn, deadline, natFixScriptTFrame(natFixScriptTOpChallenge, slices.Concat([]byte{0}, nonce)))
	auth, err := natFixWorkerTReadFrame(conn)
	if err != nil {
		t.Errorf("no AUTH after CHALLENGE: %s", natFixWorkerTClass(err))
		return nil
	}
	if bad := natFixWorkerTFrameFields(auth, NativeScriptedVersion, natFixScriptTOpAuth, natFixScriptTAuthLen); bad != nil {
		t.Errorf("AUTH frame: %v differ", bad)
		return nil
	}
	image, ok := identityOf(s.image)
	if !ok {
		t.Fatalf("fixture error: the staged image has no identity")
	}
	dev := image.dev
	if runtime.GOOS == "darwin" {
		if uint32(dev)&(1<<31) == 0 {
			t.Logf("not decided on this host (%s): the image's device number has its sign bit clear, so a sign-extended encoding of it is not told apart", runtime.GOOS)
		}
		dev = uint64(uint32(dev))
	}
	p := auth[nativeFrameHeader:]
	o := 2 * nativeSecretLen
	for _, f := range []struct {
		name string
		ok   bool
	}{
		{"nonce", string(p[:nativeSecretLen]) == string(nonce)},
		{"ticket", string(p[nativeSecretLen:o]) == string(s.ticket(t, NativeScriptedVersion, 0))},
		{"claimed process", int64(binary.BigEndian.Uint32(p[o:])) == int64(child.cmd.Process.Pid)},
		{"tag", string(p[o+4:o+4+nativeSecretLen]) == string(s.trial.id.tag[:])},
		{"image device", binary.BigEndian.Uint64(p[o+4+nativeSecretLen:]) == dev},
		{"image inode", binary.BigEndian.Uint64(p[o+4+nativeSecretLen+8:]) == image.ino},
	} {
		if !f.ok {
			t.Errorf("AUTH frame: the %s field differs", f.name)
			return nil
		}
	}
	return conn
}

func TestNativeScriptedControlLoss(t *testing.T) {
	// The controller's loss before RECEIVED is never product evidence: the child exits 74 in every state, holding or
	// not, and writes nothing before RELEASE. After RECEIVED the selected status is committed. Each step stops the
	// row before any later command once it failed, and the row's own close is the only loss; it comes long before
	// the alarm and before the row's cleanup.
	exit := natFixScriptTAdmitPayload(0, NativeVersionScript{Output: 2, Version: [3]uint32{1, 2, 5}, Status: 3})
	hold := natFixScriptTAdmitPayload(0, NativeVersionScript{Output: 3, Count: natFixScriptTLimit + 1, Hold: true})
	release := natFixScriptTFrame(natFixScriptTOpRelease, nil)
	printed := func(t *testing.T, conn *net.UnixConn, deadline time.Time) bool {
		natFixWorkerTWriteRaw(t, conn, deadline, release)
		return natFixScriptTExpect(t, conn, natFixScriptTOpPrinted, nil, "PRINTED")
	}
	tests := map[string]struct {
		unchallenged bool   // The row closes right after the accept, before any CHALLENGE.
		admit        []byte // The ADMIT payload; nil to close after AUTH.
		steps        func(t *testing.T, conn *net.UnixConn, l *natFixScriptTLaunch, deadline time.Time) bool
		want         nativeOutcome
		out          string
	}{
		"error: lost before CHALLENGE": {unchallenged: true, want: exitedWith(natFixScriptTIO)},
		"error: lost after AUTH":       {want: exitedWith(natFixScriptTIO)},
		"error: lost after ANNOUNCE":   {admit: exit, want: exitedWith(natFixScriptTIO)},
		"error: lost after PRINTED": {
			admit: exit,
			steps: func(t *testing.T, conn *net.UnixConn, _ *natFixScriptTLaunch, deadline time.Time) bool {
				return printed(t, conn, deadline)
			},
			want: exitedWith(natFixScriptTIO), out: "1.2.5\n",
		},
		"error: lost while holding an overflow": {
			admit: hold,
			steps: func(t *testing.T, conn *net.UnixConn, l *natFixScriptTLaunch, deadline time.Time) bool {
				natFixWorkerTWriteRaw(t, conn, deadline, release)
				want := natFixScriptTExpected(NativeVersionScript{Output: 3, Count: natFixScriptTLimit + 1})
				ok := natFixWorkerTSame(t, "held stdout", natFixScriptTDrain(t, l.stdout, len(want), deadline), want)
				natFixScriptTAlive(t, l.child, natFixScriptTQuiet, "while holding")
				return ok
			},
			want: exitedWith(natFixScriptTIO),
		},
		"success: lost after RECEIVED keeps the selected status": {
			admit: exit,
			steps: func(t *testing.T, conn *net.UnixConn, _ *natFixScriptTLaunch, deadline time.Time) bool {
				if !printed(t, conn, deadline) {
					return false
				}
				natFixWorkerTWriteRaw(t, conn, deadline, natFixScriptTFrame(natFixScriptTOpReceived, nil))
				return true
			},
			want: exitedWith(3), out: "1.2.5\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, false)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
			var conn *net.UnixConn
			switch {
			case tt.unchallenged:
				conn = natFixScriptTRawConn(t, s, l.child, deadline)
			case tt.admit == nil:
				conn = natFixScriptTRaw(t, s, l.child, deadline)
			default:
				conn = natFixScriptTRawAnnounced(t, s, l, tt.admit, deadline)
			}
			if conn == nil {
				return
			}
			if tt.steps != nil && !tt.steps(t, conn, l, deadline) {
				return
			}
			if err := conn.Close(); err != nil {
				t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
			}
			natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTNoIO), tt.want, tt.out)
		})
	}
}

func TestNativeScriptedMalformedControl(t *testing.T) {
	// A malformed or out-of-state frame ends the child as malformed (65) without waiting for more bytes; rows before
	// RELEASE require that nothing reached stdout, and a hold that receives any frame ends the same way after the
	// bytes it already wrote. A frame the controller cuts short by closing is an early end of stream (74), not a
	// malformed frame.
	admit := func(mask, after, status, kind byte, operand []byte) []byte {
		return natFixScriptTFrame(natFixScriptTOpAdmit, natFixScriptTAdmit(mask, after, status, kind, operand))
	}
	valid := admit(0, 0, 0, 2, natFixScriptTVersionOperand(1, 2, 5))
	header := func(change func(f []byte)) []byte {
		f := slices.Clone(valid)
		change(f)
		return f
	}
	count := func(n uint16) []byte { return binary.BigEndian.AppendUint16(nil, n) }
	release := natFixScriptTFrame(natFixScriptTOpRelease, nil)
	tests := map[string]struct {
		before []byte // Written in place of the ADMIT; nil when the valid ADMIT and ANNOUNCE come first.
		cut    bool   // The row closes the connection right after before.
		after  []byte // Written after ANNOUNCE in place of RELEASE.
		late   []byte // Written after PRINTED in place of RECEIVED.
		hold   []byte // Written once a hold's bytes were drained.
		out    string
	}{
		"error: a reserved mask bit":             {before: admit(4, 0, 0, 2, natFixScriptTVersionOperand(1, 2, 5))},
		"error: an unknown after value":          {before: admit(0, 2, 0, 2, natFixScriptTVersionOperand(1, 2, 5))},
		"error: a hold with a nonzero status":    {before: admit(0, 1, 3, 3, count(natFixScriptTLimit+1))},
		"error: an unknown output kind":          {before: admit(0, 0, 0, 4, nil)},
		"error: an empty output with an operand": {before: admit(0, 0, 0, 0, []byte{0})},
		"error: an operand length beyond the payload": {before: header(func(f []byte) {
			binary.BigEndian.PutUint16(f[nativeFrameHeader+4:], 13)
		})},
		"error: a trailing byte after the operand":                 {before: natFixScriptTFrame(natFixScriptTOpAdmit, append(natFixScriptTAdmit(0, 0, 0, 2, natFixScriptTVersionOperand(1, 2, 5)), 0))},
		"error: a literal line holding a line feed":                {before: admit(0, 0, 0, 1, []byte("1.2.5"+string([]byte{0x0a})))},
		"error: an empty literal line":                             {before: admit(0, 0, 0, 1, nil)},
		"error: a literal line of 97 bytes":                        {before: admit(0, 0, 0, 1, []byte(strings.Repeat("x", 97)))},
		"error: a version component over 999999999":                {before: admit(0, 0, 0, 2, natFixScriptTVersionOperand(1_000_000_000, 0, 0))},
		"error: a short version operand":                           {before: admit(0, 0, 0, 2, natFixScriptTVersionOperand(1, 2, 5)[:11])},
		"error: a pattern count of 7":                              {before: admit(0, 1, 0, 3, count(7))},
		"error: a pattern count of 8193":                           {before: admit(0, 1, 0, 3, count(natFixScriptTMaxCount+1))},
		"error: an exit script of 4097 bytes":                      {before: admit(0, 0, 0, 3, count(natFixScriptTLimit+1))},
		"error: a wrong magic":                                     {before: header(func(f []byte) { f[0] = 'X' })},
		"error: a nonzero reserved header byte":                    {before: header(func(f []byte) { f[7] = 1 })},
		"error: the legacy version role byte":                      {before: header(func(f []byte) { f[5] = byte(NativeVersion) })},
		"error: an unknown protocol version":                       {before: header(func(f []byte) { f[4] = 2 })},
		"error: an opcode assigned to no frame":                    {before: header(func(f []byte) { f[6] = natFixScriptTOpUnknown })},
		"error: a legacy opcode in place of ADMIT":                 {before: header(func(f []byte) { f[6] = natFixScriptTOpSpawned })},
		"error: an advertised payload beyond the protocol's limit": {before: natFixWorkerTFrame(NativeScriptedVersion, natFixScriptTOpAdmit, nativeMaxPayload+1, nil)},
		"error: RELEASE in place of ADMIT":                         {before: release},
		"error: an ADMIT cut short by the controller's close":      {before: valid[:nativeFrameHeader+3], cut: true},
		"error: a second ADMIT after ANNOUNCE":                     {after: valid},
		"error: a RELEASE with a payload":                          {after: natFixScriptTFrame(natFixScriptTOpRelease, []byte{0})},
		"error: RECEIVED before RELEASE":                           {after: natFixScriptTFrame(natFixScriptTOpReceived, nil)},
		"error: RELEASE in place of RECEIVED":                      {late: release, out: "1.2.5\n"},
		"error: a RECEIVED with a payload":                         {late: natFixScriptTFrame(natFixScriptTOpReceived, []byte{0}), out: "1.2.5\n"},
		"error: any frame during a hold":                           {hold: release, out: "1.2.5\n"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, false)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
			conn := natFixScriptTRaw(t, s, l.child, deadline)
			if conn == nil {
				return
			}
			sole := natFixScriptTAnnouncePayload(2, 1)
			switch {
			case tt.before != nil:
				natFixWorkerTWriteRaw(t, conn, deadline, tt.before)
			case tt.hold != nil:
				natFixWorkerTWriteRaw(t, conn, deadline, admit(0, 1, 0, 2, natFixScriptTVersionOperand(1, 2, 5)))
				if !natFixScriptTExpect(t, conn, natFixScriptTOpAnnounce, sole, "ANNOUNCE") {
					return
				}
				natFixWorkerTWriteRaw(t, conn, deadline, release)
				if !natFixWorkerTSame(t, "held stdout", natFixScriptTDrain(t, l.stdout, len(tt.out), deadline), tt.out) {
					return
				}
				natFixWorkerTWriteRaw(t, conn, deadline, tt.hold)
			default:
				natFixWorkerTWriteRaw(t, conn, deadline, valid)
				if !natFixScriptTExpect(t, conn, natFixScriptTOpAnnounce, sole, "ANNOUNCE") {
					return
				}
				if tt.after != nil {
					natFixWorkerTWriteRaw(t, conn, deadline, tt.after)
					break
				}
				natFixWorkerTWriteRaw(t, conn, deadline, release)
				if !natFixScriptTExpect(t, conn, natFixScriptTOpPrinted, nil, "PRINTED") {
					return
				}
				natFixWorkerTWriteRaw(t, conn, deadline, tt.late)
			}
			if tt.cut {
				if err := conn.Close(); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
				natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTNoIO), exitedWith(natFixScriptTIO), "")
				return
			}
			out := tt.out
			if tt.hold != nil {
				out = "" // Already drained.
			}
			natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTNoIO), exitedWith(natFixScriptTMalformed), out)
			// Nothing follows a malformed frame but the end of the stream.
			if rest, err := natFixWorkerTRead(conn, 0, time.Now().Add(natFixWorkerTNoIO)); err != nil && !errors.Is(err, syscall.ECONNRESET) {
				t.Errorf("after the malformed frame the child sent %d more bytes or did not close: %s", len(rest), natFixWorkerTClass(err))
			}
		})
	}
}

func TestNativeScriptedResponseFraming(t *testing.T) {
	// The controller's reading of the child's frames, on the seam where the row plays the child. ANNOUNCE is exactly
	// argc, a flag of zero or one, which is one only with at least two arguments, and one class of 0, 1 or 2 per
	// selected key; PRINTED is empty. A frame of another
	// role, magic, version, reserved byte, opcode or length, an advertised length beyond the protocol's limit, or a
	// stream that ends before or inside the frame is rejected at once, poisons the peer for every later call and
	// closes it with no byte. The row's writing side stays open unless the row hangs up, so a reader that waits for
	// more runs into its bound instead of rejecting. Both catalog keys are selected for the ANNOUNCE rows.
	const probes NativeVersionEnv = 3
	exit := NativeVersionScript{Output: 2, Version: [3]uint32{1, 2, 5}}
	valid := natFixScriptTAnnouncePayload(2, 1, 1, 0)
	announce := func(p []byte) []byte { return natFixScriptTFrame(natFixScriptTOpAnnounce, p) }
	printed := natFixScriptTFrame(natFixScriptTOpPrinted, nil)
	changed := func(frame []byte, change func(f []byte)) []byte {
		f := slices.Clone(frame)
		change(f)
		return f
	}
	tests := map[string]struct {
		printed bool // The frames stand in place of PRINTED after RELEASE; otherwise in place of ANNOUNCE.
		frames  [][]byte
		hangUp  bool
		want    *NativeInvocation // A valid ANNOUNCE and what it reports.
	}{
		"success: the sole version argument with both keys classified": {
			frames: [][]byte{announce(valid)}, want: &NativeInvocation{Argc: 2, Argv1IsVersion: true, Classes: []uint8{1, 0}},
		},
		"success: another invocation is reported as received": {
			frames: [][]byte{announce(natFixScriptTAnnouncePayload(3, 0, 2, 0))}, want: &NativeInvocation{Argc: 3, Classes: []uint8{2, 0}},
		},
		"error: one class short":                                   {frames: [][]byte{announce(valid[:len(valid)-1])}},
		"error: one class too many":                                {frames: [][]byte{announce(slices.Concat(valid, []byte{0}))}},
		"error: a class outside the catalog's classes":             {frames: [][]byte{announce(natFixScriptTAnnouncePayload(2, 1, 3, 0))}},
		"error: an argv flag other than zero or one":               {frames: [][]byte{announce(natFixScriptTAnnouncePayload(2, 2, 1, 0))}},
		"error: the version flag with a single argument":           {frames: [][]byte{announce(natFixScriptTAnnouncePayload(1, 1, 1, 0))}},
		"error: ANNOUNCE under the legacy role byte":               {frames: [][]byte{changed(announce(valid), func(f []byte) { f[5] = byte(NativeVersion) })}},
		"error: ANNOUNCE with a wrong magic":                       {frames: [][]byte{changed(announce(valid), func(f []byte) { f[0] = 'X' })}},
		"error: ANNOUNCE with an unknown protocol version":         {frames: [][]byte{changed(announce(valid), func(f []byte) { f[4] = 2 })}},
		"error: ANNOUNCE with a nonzero reserved header byte":      {frames: [][]byte{changed(announce(valid), func(f []byte) { f[7] = 1 })}},
		"error: PRINTED in place of ANNOUNCE":                      {frames: [][]byte{printed}},
		"error: an advertised payload beyond the protocol's limit": {frames: [][]byte{natFixWorkerTFrame(NativeScriptedVersion, natFixScriptTOpAnnounce, nativeMaxPayload+1, nil)}},
		"error: an ANNOUNCE cut short by the end of stream":        {frames: [][]byte{announce(valid)[:nativeFrameHeader+3]}, hangUp: true},
		"error: an end of stream before ANNOUNCE":                  {hangUp: true},
		"error: PRINTED with a payload byte":                       {printed: true, frames: [][]byte{natFixScriptTFrame(natFixScriptTOpPrinted, []byte{0})}},
		"error: RECEIVED in place of PRINTED":                      {printed: true, frames: [][]byte{natFixScriptTFrame(natFixScriptTOpReceived, nil)}},
		"error: a second ANNOUNCE in place of PRINTED":             {printed: true, frames: [][]byte{announce(natFixScriptTAnnouncePayload(2, 1))}},
		"error: PRINTED under the legacy role byte":                {printed: true, frames: [][]byte{changed(printed, func(f []byte) { f[5] = byte(NativeVersion) })}},
		"error: a PRINTED header cut short by the end of stream":   {printed: true, frames: [][]byte{printed[:5]}, hangUp: true},
		"error: an end of stream before PRINTED":                   {printed: true, hangUp: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			var (
				peer  *NativePeer
				row   *net.UnixConn
				later func(ctx context.Context) error
				read  func(ctx context.Context) error
				got   NativeInvocation
			)
			if tt.printed {
				s := natFixScriptTPrepare(t, h, 0, false)
				peer, row = natFixScriptTSeamReleased(t, s, exit)
				read, later = peer.ReadScriptedPrinted, peer.Acknowledge
			} else {
				s := natFixScriptTPrepare(t, h, probes, false)
				peer, row = natFixScriptTSeamAdmit(t, s, probes, exit)
				read = func(ctx context.Context) error {
					var err error
					got, err = peer.ReadScriptedAnnounce(ctx)
					return err
				}
				later = peer.ReleaseScripted
			}
			natFixWorkerTWrite(t, row, tt.frames...)
			if tt.hangUp {
				if err := row.CloseWrite(); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
			}
			start := time.Now()
			err := natFixScriptTCall(t, "the read", read)
			if tt.want != nil {
				if err != nil {
					t.Fatalf("ReadScriptedAnnounce of a valid frame: %v", natFixWorkerTClass(err))
				}
				if bad := natFixScriptTInvocationFields(got, *tt.want); bad != nil {
					t.Errorf("invocation: %v differ", bad)
				}
				// The rest of the exchange on the same seam: RELEASE and RECEIVED exactly, around an empty PRINTED.
				if err := natFixScriptTCall(t, "ReleaseScripted", peer.ReleaseScripted); err != nil {
					t.Fatalf("ReleaseScripted: %v", natFixWorkerTClass(err))
				}
				if !natFixScriptTExpect(t, row, natFixScriptTOpRelease, nil, "RELEASE frame") {
					return
				}
				natFixWorkerTWrite(t, row, printed)
				if err := natFixScriptTCall(t, "ReadScriptedPrinted", peer.ReadScriptedPrinted); err != nil {
					t.Fatalf("ReadScriptedPrinted: %v", natFixWorkerTClass(err))
				}
				if err := natFixScriptTCall(t, "Acknowledge", peer.Acknowledge); err != nil {
					t.Fatalf("Acknowledge: %v", natFixWorkerTClass(err))
				}
				natFixScriptTExpect(t, row, natFixScriptTOpReceived, nil, "RECEIVED frame")
				return
			}
			if !natFixWorkerTRejected(err) {
				t.Errorf("the read returned %s, want a protocol rejection that is not a deadline", natFixWorkerTClass(err))
			}
			if elapsed := time.Since(start); elapsed > natFixWorkerTNoIO {
				t.Errorf("the read rejected the frame only after %v, want within %v", elapsed, natFixWorkerTNoIO)
			}
			if err := natFixScriptTCall(t, "a later call", later); !errors.Is(err, ErrNativeProtocol) {
				t.Errorf("a later call on the poisoned peer returned %s, want %v", natFixWorkerTClass(err), ErrNativeProtocol)
			}
			natFixWorkerTEOF(t, row, "after the rejected frame")
		})
	}
}
