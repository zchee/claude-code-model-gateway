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

package launch_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// The detached launch runs in a launcher process, never in this package's test process: the launch starts a new
// session that process-group cleanup does not reach, and only an exclusive launcher may make itself a child
// subreaper and consume any child's status. The launcher is this test binary run again with only the worker test
// selected; it is started with its standard streams alone, its TestMain's venue guard runs first, and only then does
// the worker connect to the private socket of its parent, which checks the kernel's peer process against the
// launcher it still owns. No control descriptor is inherited across the exec. The launched child is the native test
// fixture's detached role, which authenticates itself to this test process, not to the launcher.
const (
	containTSelector = "containt-spawn-worker"
	// containTGuardBudget covers the venue guard of the launcher's TestMain: three system queries, each bounded by
	// ten seconds and a one second wait delay.
	containTGuardBudget = 33 * time.Second
	// containTConnectMargin is the scheduling margin the controller allows the launcher beyond its guard.
	containTConnectMargin = 5 * time.Second
	// containTWorkerTimeout is the launcher's own test timeout, armed by its test runner after the guard and before
	// the worker runs; when it expires the launcher's test binary exits on its own.
	containTWorkerTimeout = "30s"
	// containTWorkerLimit bounds the worker's protocol, inside its own timeout.
	containTWorkerLimit = 25 * time.Second
	// containTRowLimit bounds every controller step of a row after the launcher connected.
	containTRowLimit = 25 * time.Second
	// containTReturnLimit bounds how long the controller holds the started child before it releases it while the
	// launch has not returned. A launch returns long before; the limit is a ceiling, not a measurement.
	containTReturnLimit = 10 * time.Second
	// containTExitLimit bounds the wait for the launcher's end of stream after its last message.
	containTExitLimit = 10 * time.Second
	// containTReapLimit bounds the launcher's own polling for a child the containment left behind.
	containTReapLimit = 5 * time.Second
	// containTReapPause is the pause between two nonblocking waits of that polling.
	containTReapPause = 10 * time.Millisecond
	// containTFrameLimit bounds one control message.
	containTFrameLimit = 64 << 10
	// containTOutputLimit bounds the launcher output a failed row logs.
	containTOutputLimit = 16 << 10
	// containTLogLimit bounds every read of the log; every expected log is shorter.
	containTLogLimit = 4096
)

const (
	containTSeed         = "seed line\n"
	containTStdoutMarker = "mgwf stdout\n"
	containTStderrMarker = "mgwf stderr\n"
	containTCalibration  = "containt-calibration-"
)

// containTChildEnv is the environment every row hands to the launch: the native fixture's detached role compares its
// own environment against exactly these entries, an empty value, a value with equals signs and one with a space
// included.
var containTChildEnv = []string{"SDTT_PLAIN=1", "SDTT_EMPTY=", "SDTT_EQUALS=a=b=c", "SDTT_SPACE=two words"}

// containTLauncherEnv is the launcher's whole environment: synthetic, and different from the one handed to the
// launch, so that an inherited or merged environment is visible in the child.
var containTLauncherEnv = []string{"CONTAINT_LAUNCHER=1", "SDTT_PLAIN=launcher"}

// containTSocketPath is the only control endpoint shape a worker accepts.
var containTSocketPath = regexp.MustCompile(`\A/tmp/containt-[0-9a-f]{32}/s\z`)

// Roles the launcher reports instead of process numbers.
const (
	containTChild    = "child"
	containTLauncher = "launcher"
	containTOther    = "other"
)

type containTStatus struct {
	Exited bool
	Code   int
	Signal string // The terminating signal's name; empty unless the child was killed by a signal.
}

type containTChildView struct {
	Who    string
	End    gatewaytest.ChildEnd
	Waited bool
	Status containTStatus // Zero unless Waited.
}

type containTReportView struct {
	Children  []containTChildView
	Survivors []string
	Proven    bool
}

// containTFD is one descriptor the launcher held right after the launch returned.
type containTFD struct {
	FD       int
	Dev, Ino uint64
}

// containTMessage is every control message, in both directions. Exactly the fields of its Kind are set.
type containTMessage struct {
	Kind    string
	Nonce   string
	Fixture string // A precondition or harness failure; it makes the row inconclusive.

	Exe       string
	Env       []string
	LogPath   string
	Calibrate bool // Calibrate the creation mode in the log's directory under the launcher's umask of zero.
	Local     bool // Obtain the launcher's own start error for the same file, arguments and environment first.

	Calibration uint32 // Permission bits of an exclusively created 0666 file in the log's directory.
	LocalErr    string // The launcher's own start error.

	PID    int          // In "result": what the launch returned. In "child": the authenticated child, or zero.
	Err    string       // In "result": the launch error's text. In "seen": WithContainment's.
	HasErr bool         // The launch returned an error.
	FDs    []containTFD // In "result": the launcher's descriptors from 3 up, right after the launch returned.

	Track string // Track's error text.

	Returned bool
	Report   containTReportView
	Reaped   []containTChildView // Statuses the launcher's own wait-any consumed after the containment.
	NoChild  bool                // The launcher's last wait-any reported no child at all.
	Live     bool                // A child was still running when the launcher's polling ended.
}

func containTSend(conn *net.UnixConn, deadline time.Time, msg containTMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if len(data) > containTFrameLimit {
		return fmt.Errorf("control message of %d bytes exceeds the limit", len(data))
	}
	frame := binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(data)), uint32(len(data)))
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	_, err = conn.Write(append(frame, data...))
	return err
}

func containTReceive(conn *net.UnixConn, deadline time.Time, kind string) (containTMessage, error) {
	var msg containTMessage
	if err := conn.SetReadDeadline(deadline); err != nil {
		return msg, err
	}
	var head [4]byte
	if _, err := io.ReadFull(conn, head[:]); err != nil {
		return msg, fmt.Errorf("receive %s: %w", kind, err)
	}
	size := binary.BigEndian.Uint32(head[:])
	if size > containTFrameLimit {
		return msg, fmt.Errorf("receive %s: control message of %d bytes exceeds the limit", kind, size)
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(conn, data); err != nil {
		return msg, fmt.Errorf("receive %s: %w", kind, err)
	}
	if err := json.Unmarshal(data, &msg); err != nil {
		return msg, fmt.Errorf("receive %s: %w", kind, err)
	}
	if msg.Kind != kind {
		return msg, fmt.Errorf("received %q while %q was due (launcher fixture note: %q)", msg.Kind, kind, msg.Fixture)
	}
	return msg, nil
}

func containTErrText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func containTStatusOf(ws syscall.WaitStatus) containTStatus {
	switch {
	case ws.Signaled():
		return containTStatus{Code: -1, Signal: ws.Signal().String()}
	case ws.Exited():
		return containTStatus{Exited: true, Code: ws.ExitStatus()}
	default:
		return containTStatus{Code: -1, Signal: "not a final status"}
	}
}

// containTDrainEnd reads and discards what the launcher still sends, bounded, until its end of stream.
func containTDrainEnd(conn *net.UnixConn, deadline time.Time) error {
	if err := conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	n, err := io.Copy(io.Discard, io.LimitReader(conn, 4*containTFrameLimit))
	switch {
	case err != nil:
		return err
	case n == 4*containTFrameLimit:
		return errors.New("the launcher kept sending past the drain limit")
	default:
		return nil
	}
}

// containTOwnedLauncher is the single owner of one launcher process. Only it signals the launcher, through its process
// handle, and only before its one consuming wait.
type containTOwnedLauncher struct {
	cmd    *exec.Cmd
	conn   *net.UnixConn
	output *os.File
	waited bool
	state  *os.ProcessState
}

// containTStartLauncher starts this test binary with only worker selected, in dir, with a synthetic environment and
// a standard input that holds one byte before its end of stream, and authenticates its connection. The socket lives
// in a fresh private directory under /tmp, short enough for every system's socket path limit; it is removed when the
// row ends.
func containTStartLauncher(t *testing.T, worker, dir string, output *os.File) *containTOwnedLauncher {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("fixture error: this test binary cannot be located: %v", err)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	sockDir := "/tmp/containt-" + hex.EncodeToString(id[:])
	if err := os.Mkdir(sockDir, 0o700); err != nil {
		t.Fatalf("fixture error: create the control directory: %v", err)
	}
	root, err := os.OpenRoot(sockDir)
	if err != nil {
		t.Fatal(err)
	}
	held, err := root.Stat(".")
	if err != nil {
		t.Fatal(err)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", sockDir+"/s")
	if err != nil {
		t.Fatalf("fixture error: listen on the control socket: %v", err)
	}
	listener, ok := ln.(*net.UnixListener)
	if !ok {
		t.Fatalf("fixture error: unexpected listener type %T", ln)
	}
	listener.SetUnlinkOnClose(false)
	t.Cleanup(func() {
		_ = listener.Close()
		if err := root.Remove("s"); err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Error(err)
		}
		named, err := os.Lstat(sockDir)
		if err := errors.Join(err, root.Close()); err != nil {
			t.Error(err)
			return
		}
		if !os.SameFile(named, held) {
			t.Errorf("fixture error: the control directory was replaced; left in place")
			return
		}
		if err := os.Remove(sockDir); err != nil {
			t.Error(err)
		}
	})

	stdin, feed, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_, err = feed.Write([]byte{'x'})
	if err := errors.Join(err, feed.Close()); err != nil {
		t.Fatal(err)
	}
	cmd := &exec.Cmd{
		Path:   exe,
		Args:   []string{exe, "-test.run=^" + worker + "$", "-test.count=1", "-test.timeout=" + containTWorkerTimeout, "--", containTSelector, sockDir + "/s"},
		Env:    containTLauncherEnv,
		Dir:    dir,
		Stdin:  stdin,
		Stdout: output,
		Stderr: output,
	}
	l := &containTOwnedLauncher{cmd: cmd, output: output}
	start := time.Now()
	err = cmd.Start()
	if closeErr := stdin.Close(); closeErr != nil {
		t.Error(closeErr)
	}
	if err != nil {
		t.Fatalf("fixture error: start the launcher: %v", err)
	}
	t.Cleanup(func() { l.finish(t) })

	if err := listener.SetDeadline(start.Add(containTGuardBudget + containTConnectMargin)); err != nil {
		t.Fatal(err)
	}
	conn, err := listener.AcceptUnix()
	if err != nil {
		t.Fatalf("fixture error: the launcher never connected after its venue guard: %v", err)
	}
	l.conn = conn
	uid, pid, err := containTPeerCredentials(conn)
	if err != nil || uid != os.Geteuid() || pid != cmd.Process.Pid {
		t.Fatalf("fixture error: the control peer is not the owned launcher (uid %d, pid %d, err %v; launcher %d)", uid, pid, err, cmd.Process.Pid)
	}
	return l
}

// finish waits for the launcher's end of stream within the exit limit, signals it through its handle only when that
// fails, and then consumes its wait status once. A launcher that never connected is signalled at once.
func (l *containTOwnedLauncher) finish(t *testing.T) *os.ProcessState {
	t.Helper()
	if l.waited {
		return l.state
	}
	ended := false
	if l.conn != nil {
		// Ending the controller's side lets a worker that waits for a message return at once.
		_ = l.conn.CloseWrite()
		err := containTDrainEnd(l.conn, time.Now().Add(containTExitLimit))
		ended = err == nil
		if !ended {
			t.Errorf("fixture error: the launcher did not end within %v (%v); its owner ends it", containTExitLimit, err)
		}
	}
	if !ended {
		if err := l.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("kill the owned launcher: %v", err)
		}
	}
	l.waited = true
	state, err := l.cmd.Process.Wait()
	if err != nil {
		t.Errorf("wait for the owned launcher: %v", err)
	}
	if l.conn != nil {
		_ = l.conn.Close()
	}
	l.state = state
	if state == nil || !state.Success() {
		data, _ := io.ReadAll(io.NewSectionReader(l.output, 0, containTOutputLimit))
		t.Logf("launcher status %v; its output (at most %d bytes):\n%s", state, containTOutputLimit, data)
	}
	return state
}

// containTConnectParent admits this process as a launcher: only the exact worker arguments, a control endpoint of
// the expected shape, and a connected peer that is this process's parent and of this user. Anything else returns nil
// before any child is started or any file is written.
func containTConnectParent() *net.UnixConn {
	args := flag.Args()
	if len(args) != 2 || args[0] != containTSelector || !containTSocketPath.MatchString(args[1]) {
		return nil
	}
	var d net.Dialer
	ctx, cancel := context.WithTimeout(context.Background(), containTConnectMargin)
	defer cancel()
	c, err := d.DialContext(ctx, "unix", args[1])
	if err != nil {
		return nil
	}
	conn, ok := c.(*net.UnixConn)
	if !ok {
		_ = c.Close()
		return nil
	}
	uid, pid, err := containTPeerCredentials(conn)
	if err != nil || uid != os.Geteuid() || pid != os.Getppid() {
		_ = conn.Close()
		return nil
	}
	return conn
}

// containTWaitAny is one nonblocking wait-any of this process: an error matching ECHILD means no child at all, zero
// means a child still runs, and a positive number is a consumed status the caller accounts for.
func containTWaitAny() (pid int, status syscall.WaitStatus, err error) {
	for {
		var ws unix.WaitStatus
		pid, err = unix.Wait4(-1, &ws, unix.WNOHANG, nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return pid, syscall.WaitStatus(ws), err
	}
}

// containTReapRest accounts for every child the containment left: it consumes each status within the reap limit and
// ends when the kernel reports no child.
func containTReapRest(who func(int) string) (reaped []containTChildView, noChild, live bool, fixture string) {
	limit := time.Now().Add(containTReapLimit)
	ticker := time.NewTicker(containTReapPause)
	defer ticker.Stop()
	for {
		pid, ws, err := containTWaitAny()
		switch {
		case errors.Is(err, unix.ECHILD):
			return reaped, true, false, ""
		case err != nil:
			return reaped, false, false, "wait-any: " + err.Error()
		case pid > 0:
			reaped = append(reaped, containTChildView{Who: who(pid), Waited: true, Status: containTStatusOf(ws)})
		case time.Now().After(limit):
			return reaped, false, true, ""
		default:
			<-ticker.C
		}
	}
}

// containTCloseOnExec sets close-on-exec on every descriptor of this launcher from 3 up and checks the result with a
// second inventory, so that a correct launch passes exactly descriptors 0 to 2. The launcher's own descriptors are
// opened close-on-exec already; this covers descriptors its parent's runner passed down without the flag. A
// descriptor that closes in between is skipped.
func containTCloseOnExec() error {
	for pass := range 2 {
		slots, err := containTOpenSlots()
		if err != nil {
			return fmt.Errorf("incomplete descriptor inventory: %w", err)
		}
		for _, fd := range slots {
			if fd < 3 {
				continue
			}
			flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
			switch {
			case errors.Is(err, unix.EBADF):
				continue
			case err != nil:
				return fmt.Errorf("flags of descriptor %d: %w", fd, err)
			case flags&unix.FD_CLOEXEC != 0:
				continue
			case pass == 1:
				return fmt.Errorf("descriptor %d is still inherited across exec", fd)
			}
			if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, flags|unix.FD_CLOEXEC); err != nil && !errors.Is(err, unix.EBADF) {
				return fmt.Errorf("set close-on-exec on descriptor %d: %w", fd, err)
			}
		}
	}
	return nil
}

// containTDescriptors lists the device and inode of every descriptor of this launcher from 3 up.
func containTDescriptors() ([]containTFD, error) {
	slots, err := containTOpenSlots()
	if err != nil {
		return nil, err
	}
	var fds []containTFD
	for _, fd := range slots {
		if fd < 3 {
			continue
		}
		var st syscall.Stat_t
		if err := syscall.Fstat(fd, &st); err != nil {
			if errors.Is(err, syscall.EBADF) {
				continue
			}
			return nil, fmt.Errorf("identity of descriptor %d: %w", fd, err)
		}
		dev, ino, _ := containTFileID(&st)
		fds = append(fds, containTFD{FD: fd, Dev: dev, Ino: ino})
	}
	return fds, nil
}

// containTCalibrate creates a fresh file exclusively with mode 0666 in dir under this launcher's umask, reads its
// permission bits on the descriptor it created, and removes the entry only while it still names that file.
func containTCalibrate(dir string) (uint32, error) {
	path := filepath.Join(dir, containTCalibration+rand.Text())
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o666)
	if err != nil {
		return 0, err
	}
	held, err := f.Stat()
	if err := errors.Join(err, f.Close()); err != nil {
		return 0, err
	}
	named, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !os.SameFile(held, named) {
		return 0, errors.New("the calibration entry was replaced; left in place")
	}
	return uint32(held.Mode().Perm()), os.Remove(path)
}

// containTLocalStart starts exe with the launch's own arguments, environment and new session, from this launcher,
// and returns the start error. A start that succeeds is not expected: the launcher owns that child through its
// handle, ends it and consumes its status before the trial is reported inconclusive.
func containTLocalStart(exe string, env []string) (string, error) {
	cmd := &exec.Cmd{Path: exe, Args: []string{exe, "serve-shim"}, Env: env, SysProcAttr: &syscall.SysProcAttr{Setsid: true}}
	err := cmd.Start()
	if err != nil {
		return err.Error(), nil
	}
	killErr := cmd.Process.Kill()
	_, waitErr := cmd.Process.Wait()
	return "", errors.Join(errors.New("the file under test started"), killErr, waitErr)
}

// TestSpawnDetachedWorker is the launcher's entry. In an ordinary run it has no worker arguments and does nothing.
func TestSpawnDetachedWorker(t *testing.T) {
	conn := containTConnectParent()
	if conn == nil {
		return
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), containTWorkerLimit)
	defer cancel()
	deadline, _ := ctx.Deadline()
	req, err := containTReceive(conn, deadline, "request")
	if err != nil {
		return
	}
	_ = containTSend(conn, deadline, containTLaunch(ctx, conn, deadline, req))
}

// containTLaunch runs the launch inside a containment and returns the "seen" message. Every message the controller
// waits for in between is sent from here.
func containTLaunch(ctx context.Context, conn *net.UnixConn, deadline time.Time, req containTMessage) containTMessage {
	seen := containTMessage{Kind: "seen", Nonce: req.Nonce}
	// No child may be waitable before the trial: the venue guard's queries were reaped by their own waits.
	if pid, _, err := containTWaitAny(); !errors.Is(err, unix.ECHILD) {
		seen.Fixture = fmt.Sprintf("a child existed before the trial (wait-any %d, %v)", pid, err)
		return seen
	}
	syscall.Umask(0)
	if req.Calibrate {
		mode, err := containTCalibrate(filepath.Dir(req.LogPath))
		if err != nil {
			seen.Fixture = "calibrate the creation mode: " + err.Error()
			return seen
		}
		seen.Calibration = mode
	}
	if req.Local {
		text, err := containTLocalStart(req.Exe, req.Env)
		if err != nil {
			seen.Fixture = "obtain the launcher's own start error: " + err.Error()
			return seen
		}
		seen.LocalErr = text
	}
	if err := containTCloseOnExec(); err != nil {
		seen.Fixture = err.Error()
		return seen
	}

	var child atomic.Int64
	who := func(pid int) string {
		switch {
		case pid > 0 && int64(pid) == child.Load():
			return containTChild
		case pid == os.Getpid():
			return containTLauncher
		default:
			return containTOther
		}
	}
	probe := procinfo.New(nil)
	read := func(ctx context.Context, pid int) (string, error) {
		token, err := probe.StartToken(ctx, pid)
		return string(token), err
	}
	fn := func(c *gatewaytest.Containment) error {
		pid, err := launch.SpawnDetached(req.Exe, req.Env, req.LogPath)
		result := containTMessage{Kind: "result", Nonce: req.Nonce, PID: pid, Err: containTErrText(err), HasErr: err != nil, Calibration: seen.Calibration, LocalErr: seen.LocalErr}
		fds, fdErr := containTDescriptors()
		result.FDs = fds
		if fdErr != nil {
			result.Fixture = "launcher descriptors after the launch: " + fdErr.Error()
		}
		if err := containTSend(conn, deadline, result); err != nil {
			return err
		}
		authenticated, err := containTReceive(conn, deadline, "child")
		if err != nil {
			return err
		}
		child.Store(int64(authenticated.PID))
		tracked := containTMessage{Kind: "tracked", Nonce: req.Nonce}
		if authenticated.PID > 0 {
			tracked.Track = containTErrText(c.Track(ctx, authenticated.PID))
		}
		if err := containTSend(conn, deadline, tracked); err != nil {
			return err
		}
		_, err = containTReceive(conn, deadline, "end")
		return err
	}
	func() {
		defer func() {
			if v := recover(); v != nil {
				seen.Fixture = fmt.Sprintf("the containment or the launch panicked: %v", v)
			}
		}()
		report, err := gatewaytest.WithContainment(ctx, read, fn)
		seen.Returned, seen.Err = true, containTErrText(err)
		seen.Report.Proven = report.Proven
		for _, c := range report.Children {
			view := containTChildView{Who: who(c.PID), End: c.End, Waited: c.Waited}
			if c.Waited {
				view.Status = containTStatusOf(c.Status)
			}
			seen.Report.Children = append(seen.Report.Children, view)
		}
		for _, pid := range report.Survivors {
			seen.Report.Survivors = append(seen.Report.Survivors, who(pid))
		}
	}()
	var fixture string
	seen.Reaped, seen.NoChild, seen.Live, fixture = containTReapRest(who)
	if fixture != "" && seen.Fixture == "" {
		seen.Fixture = fixture
	}
	return seen
}

type containTKind int

const (
	containTSeeded        containTKind = iota // The log exists with a seed line; the child is the native fixture.
	containTAbsent                            // No log exists yet; the child is the native fixture.
	containTMissing                           // The executable does not exist; the log exists with a seed line.
	containTNotExecutable                     // The executable is a regular file without execute permission.
)

// containTSpawn is what the controller observed in one trial.
type containTSpawn struct {
	exe, logPath string
	childPID     int // The detached child as its kernel peer credentials name it; zero when none authenticated.
	report       gatewaytest.NativeReport
	reported     bool
	result       containTMessage
	whileHeld    bool  // The launch's result arrived before the controller released the held child.
	released     error // The release of the held child; nil proves it was still held until then.
	tracked      string
	logDev       uint64
	logIno       uint64
	logMode      uint32 // The log's mode, read without following a symlink through the held directory.
	logBytes     []byte
	cwdDev       uint64
	cwdIno       uint64
	stateNames   []string
	logNames     []string
	seen         containTMessage
}

func containTNames(t *testing.T, root *os.Root) []string {
	t.Helper()
	dir, err := root.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	names, err := dir.Readdirnames(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	return names
}

func containTIDOf(t *testing.T, info fs.FileInfo) (dev, ino uint64, mode uint32) {
	t.Helper()
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("fixture error: no file identity for %s", info.Name())
	}
	return containTFileID(st)
}

// containTTrial runs one detached launch of kind in its own launcher and collects every observation of the row.
func containTTrial(t *testing.T, kind containTKind) containTSpawn {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	env := gatewaytest.NewEnv(home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image})
	for _, dir := range []string{"stage", "state", "state/logs", "cwd", "work"} {
		if err := os.Mkdir(filepath.Join(home, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	openRoot := func(dir string) *os.Root {
		root, err := os.OpenRoot(filepath.Join(home, dir))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := root.Close(); err != nil {
				t.Error(err)
			}
		})
		return root
	}
	stateRoot, logsRoot, cwdRoot, workRoot := openRoot("state"), openRoot("state/logs"), openRoot("cwd"), openRoot("work")
	s := containTSpawn{logPath: filepath.Join(home, "state", "logs", "guardian.log")}
	cwdInfo, err := cwdRoot.Stat(".")
	if err != nil {
		t.Fatal(err)
	}
	s.cwdDev, s.cwdIno, _ = containTIDOf(t, cwdInfo)

	var trial *gatewaytest.NativeTrial
	switch kind {
	case containTSeeded, containTAbsent:
		trial, err = gatewaytest.PrepareNativeFixture(env, filepath.Join(home, "stage"), gatewaytest.NativeDetached, false)
		if err != nil {
			t.Fatalf("fixture error: PrepareNativeFixture: %v", err)
		}
		t.Cleanup(func() {
			if err := trial.Close(); err != nil {
				t.Errorf("trial Close: %v", err)
			}
		})
		if s.exe, err = trial.VerifiedPath(); err != nil {
			t.Fatalf("fixture error: VerifiedPath of a fresh trial: %v", err)
		}
	case containTMissing:
		s.exe = filepath.Join(home, "work", "missing-executable")
	case containTNotExecutable:
		f, err := workRoot.OpenFile("not-executable", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.WriteString("not an executable\n")
		if err := errors.Join(err, f.Close()); err != nil {
			t.Fatal(err)
		}
		s.exe = filepath.Join(home, "work", "not-executable")
	}
	var log *os.File
	if kind != containTAbsent {
		log, err = logsRoot.OpenFile("guardian.log", os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := log.Close(); err != nil {
				t.Error(err)
			}
		})
		if _, err := log.WriteString(containTSeed); err != nil {
			t.Fatal(err)
		}
		info, err := log.Stat()
		if err != nil {
			t.Fatal(err)
		}
		s.logDev, s.logIno, s.logMode = containTIDOf(t, info)
	}
	output, err := workRoot.OpenFile("launcher-output", os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = output.Close() })

	l := containTStartLauncher(t, "TestSpawnDetachedWorker", filepath.Join(home, "cwd"), output)
	deadline := time.Now().Add(containTRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	nonce := rand.Text()
	req := containTMessage{Kind: "request", Nonce: nonce, Exe: s.exe, Env: containTChildEnv, LogPath: s.logPath, Calibrate: kind == containTAbsent, Local: kind == containTMissing || kind == containTNotExecutable}
	if err := containTSend(l.conn, deadline, req); err != nil {
		t.Fatalf("fixture error: send the request: %v", err)
	}

	var peer *gatewaytest.NativePeer
	if trial != nil {
		peer, err = trial.Accept(ctx, gatewaytest.NativeDetached)
		if err != nil {
			t.Errorf("the detached child never authenticated: %v", err)
			peer = nil
		} else {
			t.Cleanup(func() { _ = peer.Close() })
			s.childPID = peer.PID()
			// The admission is bound to the kernel's peer process; the launcher's Track establishes ownership.
			if err := peer.AdmitDetached(s.childPID, kind == containTSeeded, s.logDev, s.logIno); err != nil {
				t.Fatalf("AdmitDetached: %v", err)
			}
			if s.report, err = peer.ReadReport(ctx); err != nil {
				t.Fatalf("ReadReport: %v", err)
			}
			s.reported = true
			if _, err := peer.ReadReady(ctx); err != nil {
				t.Fatalf("ReadReady: %v", err)
			}
		}
	}
	// The child is held at READY. The launch must return while it is held; only when it has not returned within the
	// ceiling does the controller release the child, so that a launch that waits for it can return at all.
	held := peer != nil
	result, err := containTReceive(l.conn, time.Now().Add(containTReturnLimit), "result")
	if errors.Is(err, os.ErrDeadlineExceeded) && held {
		s.released, held = peer.Release(ctx), false
		result, err = containTReceive(l.conn, deadline, "result")
	} else {
		s.whileHeld = err == nil && held
	}
	if err != nil {
		t.Fatalf("the launcher did not report the launch's result: %v", err)
	}
	if result.Nonce != nonce || result.Fixture != "" {
		t.Fatalf("fixture error: the launch trial is inconclusive (nonce match %t, note %q)", result.Nonce == nonce, result.Fixture)
	}
	s.result = result
	if err := containTSend(l.conn, deadline, containTMessage{Kind: "child", Nonce: nonce, PID: s.childPID}); err != nil {
		t.Fatalf("fixture error: send the authenticated child: %v", err)
	}
	tracked, err := containTReceive(l.conn, deadline, "tracked")
	if err != nil {
		t.Fatalf("the launcher did not report its Track: %v", err)
	}
	s.tracked = tracked.Track
	if held {
		// A release answered with DONE proves the child was still held when the result arrived.
		s.released = peer.Release(ctx)
		s.whileHeld = s.whileHeld && s.released == nil
	}

	if log != nil {
		s.logBytes, err = io.ReadAll(io.NewSectionReader(log, 0, containTLogLimit+1))
		if err != nil {
			t.Fatal(err)
		}
	} else if info, err := logsRoot.Lstat("guardian.log"); err == nil {
		s.logDev, s.logIno, s.logMode = containTIDOf(t, info)
	} else if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("inspect the created log: %v", err)
	}
	s.stateNames, s.logNames = containTNames(t, stateRoot), containTNames(t, logsRoot)

	if err := containTSend(l.conn, deadline, containTMessage{Kind: "end", Nonce: nonce}); err != nil {
		t.Fatalf("fixture error: send end: %v", err)
	}
	seen, err := containTReceive(l.conn, deadline, "seen")
	if err != nil {
		t.Fatalf("the launcher ended without its report of the containment: %v", err)
	}
	if seen.Fixture != "" {
		t.Errorf("fixture error: the launcher's containment or accounting failed: %s", seen.Fixture)
	}
	if seen.Live {
		t.Errorf("containment failure: a child of the launcher was still running after the containment and the launcher's own polling")
	}
	s.seen = seen
	if state := l.finish(t); state == nil || !state.Success() {
		t.Errorf("fixture error: the launcher did not exit successfully: %v", state)
	}
	return s
}

// containTRequireReport ends a row that needs the child's own report when none was read.
func containTRequireReport(t *testing.T, s containTSpawn) {
	t.Helper()
	if !s.reported {
		t.Fatalf("the started child never reported; the launch did not start the given executable")
	}
}

func TestSpawnDetached(t *testing.T) {
	linux := runtime.GOOS == "linux"
	tests := map[string]struct {
		kind  containTKind
		check func(t *testing.T, s containTSpawn)
	}{
		// Catches a launch without a new session (the child stays in the launcher's session) or with a new process
		// group only.
		"success: the child leads a new session and process group": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				if pid := uint32(s.childPID); s.report.SID != pid || s.report.PGID != pid {
					t.Errorf("child %d has session %d and process group %d, want both its own", pid, s.report.SID, s.report.PGID)
				}
			},
		},
		// Catches standard input inherited from the launcher (a pipe that holds a byte) instead of the null device.
		"success: the child's standard input is the null device": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				if !s.report.StdinNull || !s.report.StdinReadable || !s.report.StdinEOF {
					t.Errorf("standard input null %t, readable %t, end of stream %t; want the readable null device", s.report.StdinNull, s.report.StdinReadable, s.report.StdinEOF)
				}
			},
		},
		// Catches arguments other than the executable followed by serve-shim alone, including another argv[0].
		"success: the child's arguments are the executable and serve-shim": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				if s.report.Argc != 2 || !s.report.Argv0Matches || !s.report.ArgvTailMatches {
					t.Errorf("argument count %d, argv[0] is the executable %t, serve-shim alone follows %t; want 2, true, true", s.report.Argc, s.report.Argv0Matches, s.report.ArgvTailMatches)
				}
			},
		},
		// Catches an environment merged with the launcher's own, or not passed at all.
		"success: the child's environment is exactly the one given": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				got := [4]uint32{s.report.EnvTotal, s.report.EnvMatched, s.report.EnvMissing, s.report.EnvUnexpected}
				if diff := gocmp.Diff([4]uint32{4, 4, 0, 0}, got); diff != "" {
					t.Errorf("environment total, matched, missing, unexpected (-want +got):\n%s", diff)
				}
			},
		},
		// Catches a launch that sets another working directory than the launcher's.
		"success: the child keeps the launcher's working directory": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				if s.report.CwdDev != s.cwdDev || s.report.CwdIno != s.cwdIno {
					t.Errorf("child working directory %d:%d, want the launcher's %d:%d", s.report.CwdDev, s.report.CwdIno, s.cwdDev, s.cwdIno)
				}
			},
		},
		// Catches a launch that passes the log or any other file as an extra descriptor.
		"success: the child holds descriptors 0 to 2 only": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				var got []uint32
				for _, d := range s.report.Descriptors {
					got = append(got, d.FD)
				}
				if diff := gocmp.Diff([]uint32{0, 1, 2}, got); diff != "" {
					t.Errorf("child descriptors (-want +got):\n%s", diff)
				}
			},
		},
		// Catches standard output or standard error not directed to the log.
		"success: standard output and standard error both write to the log": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				for _, d := range s.report.Descriptors {
					if (d.FD == 1 || d.FD == 2) && (d.Dev != s.logDev || d.Ino != s.logIno) {
						t.Errorf("descriptor %d is %d:%d, want the log %d:%d", d.FD, d.Dev, d.Ino, s.logDev, s.logIno)
					}
				}
				if got := bytes.Count(s.logBytes, []byte(containTStdoutMarker)); got != 1 {
					t.Errorf("standard output marker appears %d times in the log %q, want once", got, s.logBytes)
				}
				if got := bytes.Count(s.logBytes, []byte(containTStderrMarker)); got != 1 {
					t.Errorf("standard error marker appears %d times in the log %q, want once", got, s.logBytes)
				}
			},
		},
		// Catches a log opened with truncation, or without the append flag.
		"success: the log is appended to after its existing content": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				got := string(s.logBytes)
				if got != containTSeed+containTStdoutMarker+containTStderrMarker && got != containTSeed+containTStderrMarker+containTStdoutMarker {
					t.Errorf("log = %q, want the seed line followed by each marker once", got)
				}
				for _, d := range s.report.Descriptors {
					if (d.FD == 1 || d.FD == 2) && !d.Append {
						t.Errorf("descriptor %d is not in append mode", d.FD)
					}
				}
			},
		},
		// Catches a new log created with a mode other than 0666 before the umask (the launcher's umask is zero).
		"success: a missing log is created with mode 0666 before the umask": {
			kind: containTAbsent,
			check: func(t *testing.T, s containTSpawn) {
				containTRequireReport(t, s)
				if s.result.Calibration != 0o666 {
					t.Fatalf("fixture error: hosted condition not met: an exclusive 0666 creation in the log's directory under umask zero gave %#o; inconclusive", s.result.Calibration)
				}
				if s.logIno == 0 {
					t.Fatalf("no log was created")
				}
				if s.logMode != syscall.S_IFREG|0o666 {
					t.Errorf("created log mode %#o, want %#o", s.logMode, syscall.S_IFREG|0o666)
				}
				for _, d := range s.report.Descriptors {
					if (d.FD == 1 || d.FD == 2) && (d.Dev != s.logDev || d.Ino != s.logIno) {
						t.Errorf("descriptor %d is %d:%d, want the created log %d:%d", d.FD, d.Dev, d.Ino, s.logDev, s.logIno)
					}
				}
			},
		},
		// Catches a launch that returns another number than the started child's.
		"success: the launch returns the started child's process ID": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				if s.childPID <= 0 {
					t.Fatalf("no started child authenticated itself")
				}
				if s.result.HasErr || s.result.PID != s.childPID {
					t.Errorf("SpawnDetached = %d, %q; want the started child %d and no error", s.result.PID, s.result.Err, s.childPID)
				}
			},
		},
		// Catches a launcher that keeps its own descriptor of the log open after the launch.
		"success: the launcher holds no descriptor of the log after the launch": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				for _, fd := range s.result.FDs {
					if fd.Dev == s.logDev && fd.Ino == s.logIno {
						t.Errorf("the launcher still holds the log at descriptor %d after the launch returned", fd.FD)
					}
				}
			},
		},
		// Catches a launch that waits for the child.
		"success: the launch returns while the child is still held": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				if s.childPID <= 0 {
					t.Fatalf("no started child authenticated itself")
				}
				if !s.whileHeld {
					t.Errorf("the launch had not returned while its child was held (release: %v); it returned only after the child was released or not at all", s.released)
				}
			},
		},
		// Catches a launcher that writes a process record or any other file in the state directory.
		"success: the launch writes no file beside the log": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				if diff := gocmp.Diff([]string{"logs"}, s.stateNames); diff != "" {
					t.Errorf("state directory entries (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff([]string{"guardian.log"}, s.logNames); diff != "" {
					t.Errorf("log directory entries (-want +got):\n%s", diff)
				}
			},
		},
		// Catches a start error that is not appended to the log, or appended with another text than the start
		// error's own.
		"error: a missing executable appends its start error to the log": {
			kind: containTMissing,
			check: func(t *testing.T, s containTSpawn) {
				if s.result.LocalErr == "" {
					t.Fatalf("fixture error: the launcher's own start of the missing file did not fail; inconclusive")
				}
				if diff := gocmp.Diff(containTSeed+"launch error: "+s.result.LocalErr+"\n", string(s.logBytes)); diff != "" {
					t.Errorf("log after a failed launch (-want +got):\n%s", diff)
				}
			},
		},
		// Catches the same defect for a file that exists but cannot be executed.
		"error: a non-executable file appends its start error to the log": {
			kind: containTNotExecutable,
			check: func(t *testing.T, s containTSpawn) {
				if s.result.LocalErr == "" {
					t.Fatalf("fixture error: the launcher's own start of the non-executable file did not fail; inconclusive")
				}
				if diff := gocmp.Diff(containTSeed+"launch error: "+s.result.LocalErr+"\n", string(s.logBytes)); diff != "" {
					t.Errorf("log after a failed launch (-want +got):\n%s", diff)
				}
			},
		},
		// Catches another error text for a failed launch, or none.
		"error: a failed launch returns the fixed text naming the executable and the log": {
			kind: containTMissing,
			check: func(t *testing.T, s containTSpawn) {
				want := "guardian launch produced no process id for " + s.exe + "; see " + s.logPath
				if !s.result.HasErr || s.result.Err != want {
					t.Errorf("SpawnDetached error = %q (error %t), want %q", s.result.Err, s.result.HasErr, want)
				}
			},
		},
		// On Linux a child subreaper proves that the detached child is gone after the test ended it; on Darwin the
		// child's own status is still required, and descendant containment is recorded as unproven.
		"success: no descendant of the launch survives its cleanup": {
			kind: containTSeeded,
			check: func(t *testing.T, s containTSpawn) {
				if s.childPID <= 0 {
					t.Fatalf("no started child authenticated itself")
				}
				if s.tracked != "" {
					t.Errorf("Track of the authenticated child failed: %s", s.tracked)
				}
				got := s.seen.Report
				for i, c := range got.Children {
					// Released at its gate, the child either exited before the end (reaped without a signal) or was
					// still exiting (ended by the verified signal); both are correct.
					if c.End == gatewaytest.ChildExited || c.End == gatewaytest.ChildEnded {
						got.Children[i].End, got.Children[i].Status = "", containTStatus{}
					}
				}
				want := containTReportView{Children: []containTChildView{{Who: containTChild, Waited: true}}, Proven: linux}
				if diff := gocmp.Diff(want, got, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("containment report on %s (-want +got):\n%s", runtime.GOOS, diff)
				}
				if len(s.seen.Reaped) != 0 || !s.seen.NoChild {
					t.Errorf("after the containment the launcher found children %+v (no child %t), want none left", s.seen.Reaped, s.seen.NoChild)
				}
				if !linux {
					t.Logf("descendant containment is not decided on %s: no child subreaper; only the direct child's status is checked", runtime.GOOS)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tt.check(t, containTTrial(t, tt.kind))
		})
	}
}
