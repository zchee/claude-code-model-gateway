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
	"regexp"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"golang.org/x/sys/unix"
)

// The launcher of a containment row is this package's test binary, run again with only the worker test selected.
// It is started with its standard streams alone; the venue guard of TestMain runs first, and only then does the
// worker connect to the private socket of its parent, which checks the kernel's peer process against the launcher it
// still owns. No control descriptor is inherited across the exec.
const (
	containTSelector = "containt-worker"
	// containTGuardBudget covers the venue guard of the launcher's TestMain: three system queries, each bounded by
	// ten seconds and a one second wait delay.
	containTGuardBudget = 33 * time.Second
	// containTConnectMargin is the scheduling margin R allows the launcher beyond the guard before it connects.
	containTConnectMargin = 5 * time.Second
	// containTWorkerTimeout is the launcher's own test timeout, armed by its test runner after the guard and before
	// the worker runs; when it expires the launcher's test binary exits on its own.
	containTWorkerTimeout = "30s"
	// containTWorkerLimit bounds the worker's protocol, inside its own timeout.
	containTWorkerLimit = 25 * time.Second
	// containTRowLimit bounds every controller step of a row after the launcher connected.
	containTRowLimit = 25 * time.Second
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
)

// containTLauncherEnv is the launcher's whole environment: synthetic, and different from any environment a row
// hands to a child.
var containTLauncherEnv = []string{"CONTAINT_LAUNCHER=1", "SDTT_PLAIN=launcher"}

// containTEquateEmpty compares slices that crossed the control socket: an empty list arrives as an empty slice.
var containTEquateEmpty = cmpopts.EquateEmpty()

// containTSocketPath is the only control endpoint shape a worker accepts.
var containTSocketPath = regexp.MustCompile(`\A/tmp/containt-[0-9a-f]{32}/s\z`)

// Roles a launcher reports instead of process numbers.
const (
	containTStandIn    = "stand-in"
	containTGrandchild = "grandchild"
	containTSelf       = "self"
	containTOther      = "other"
)

// containTCallbackError is the error a callback returns in the error row.
type containTCallbackError struct{}

func (containTCallbackError) Error() string { return "containment test callback failed" }

// containTPanicValue is the value a callback panics with in the unwind row.
const containTPanicValue = "containment test callback panicked"

// containTAnswer is the scripted token reader's answer for the stand-in.
type containTAnswer struct {
	Token  string
	Absent bool
}

// containTPlan is what the launcher does inside one containment.
type containTPlan struct {
	StandIn    bool              // Start the stand-in inside the callback and track it.
	Grandchild bool              // The stand-in was prepared with a grandchild, which the controller has it create.
	TrackSelf  bool              // Track the launcher's own process number.
	Answers    [2]containTAnswer // The reader's answer for the stand-in at Track and at End.
	Ends       int               // Explicit End calls inside the callback.
	Exit       string            // How the callback ends: "return", "error" or "panic".
	SavedBit   int               // Linux: the child subreaper attribute set before the containment; -1 leaves it.
}

type containTStatus struct {
	Exited bool
	Code   int
	Signal string // The terminating signal's name; empty unless the child was killed by a signal.
}

type containTChildView struct {
	Who    string
	End    ChildEnd
	Waited bool
	Status containTStatus // Zero unless Waited.
}

type containTReportView struct {
	Children  []containTChildView
	Survivors []string
	Proven    bool
}

type containTEndCall struct {
	Report containTReportView
	Err    string
	Calls  int // Reader calls made before this End returned.
}

type containTCall struct {
	Who   string
	Phase string // "track" before the callback's first End, "end" afterwards.
}

// containTMessage is every control message, in both directions. Exactly the fields of its Kind are set.
type containTMessage struct {
	Kind       string
	Nonce      string
	Plan       containTPlan
	StandIn    string // The staged stand-in path.
	PID        int    // The stand-in the launcher started.
	Grandchild int    // The grandchild the stand-in reported and that authenticated itself.
	Track      string // Track's error text.
	Fixture    string // A precondition or harness failure; it makes the row inconclusive.

	Returned      bool // WithContainment returned instead of unwinding.
	Unwound       bool // A panic left WithContainment.
	Report        containTReportView
	Err           string
	ErrIsCallback bool
	TrackSelf     string
	TrackSelfErr  bool
	Explicit      []containTEndCall
	Calls         []containTCall
	BitAfter      int

	Reaped  []containTChildView // Statuses the launcher's own wait-any consumed after the containment.
	NoChild bool                // The launcher's last wait-any reported no child at all.
	Live    bool                // A child was still running when the launcher's polling ended.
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

func containTNonce() string { return rand.Text() }

func containTErrText(err error) string {
	if err == nil {
		return ""
	}
	return redact(err).Error()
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

// containTLauncher is the single owner of one launcher process. Only it signals the launcher, through its process
// handle, and only before its one consuming wait.
type containTLauncher struct {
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
func containTStartLauncher(t *testing.T, worker, dir string, output *os.File) *containTLauncher {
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
	l := &containTLauncher{cmd: cmd, output: output}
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
	uid, pid, err := peerCredentials(conn)
	if err != nil || uid != os.Geteuid() || pid != cmd.Process.Pid {
		t.Fatalf("fixture error: the control peer is not the owned launcher (uid %d, pid %d, err %v; launcher %d)", uid, pid, err, cmd.Process.Pid)
	}
	return l
}

// finish waits for the launcher's end of stream within the exit limit, signals it through its handle only when that
// fails, and then consumes its wait status once. A launcher that never connected is signalled at once.
func (l *containTLauncher) finish(t *testing.T) *os.ProcessState {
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
	uid, pid, err := peerCredentials(conn)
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

// TestContainmentWorker is the launcher's entry. In an ordinary run it has no worker arguments and does nothing.
func TestContainmentWorker(t *testing.T) {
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
	seen, final := containTRunPlan(ctx, conn, deadline, req)
	if seen.Kind == "" {
		return
	}
	if err := containTSend(conn, deadline, seen); err != nil {
		return
	}
	if _, err := containTReceive(conn, deadline, "go"); err != nil {
		return
	}
	if final.Kind == "" {
		final = containTMessage{Kind: "final", Nonce: req.Nonce}
		final.Reaped, final.NoChild, final.Live, final.Fixture = containTReapRest(seen.who)
	}
	_ = containTSend(conn, deadline, final)
}

// who names a process number by its role in the row.
func (m containTMessage) who(pid int) string {
	switch {
	case pid == m.PID && pid > 0:
		return containTStandIn
	case pid == m.Grandchild && pid > 0:
		return containTGrandchild
	case pid == os.Getpid():
		return containTSelf
	default:
		return containTOther
	}
}

func containTViewOf(r ContainmentReport, who func(int) string) containTReportView {
	v := containTReportView{Proven: r.Proven}
	for _, c := range r.Children {
		child := containTChildView{Who: who(c.PID), End: c.End, Waited: c.Waited}
		if c.Waited {
			child.Status = containTStatusOf(c.Status)
		}
		v.Children = append(v.Children, child)
	}
	for _, pid := range r.Survivors {
		v.Survivors = append(v.Survivors, who(pid))
	}
	return v
}

// containTRunPlan runs one plan inside a containment. A precondition failure is returned as the Fixture note of
// the seen message, with a final message that makes the controller skip its release step.
func containTRunPlan(ctx context.Context, conn *net.UnixConn, deadline time.Time, req containTMessage) (seen, final containTMessage) {
	plan := req.Plan
	seen = containTMessage{Kind: "seen", Nonce: req.Nonce, BitAfter: -1}
	// No child may be waitable before the trial: the venue guard's queries were reaped by their own waits.
	if pid, _, err := containTWaitAny(); !errors.Is(err, unix.ECHILD) {
		seen.Fixture = fmt.Sprintf("a child existed before the trial (wait-any %d, %v)", pid, err)
		return seen, containTMessage{}
	}
	if plan.SavedBit >= 0 {
		got, err := containTSetSubreaper(plan.SavedBit)
		if err != nil || got != plan.SavedBit {
			seen.Fixture = fmt.Sprintf("the saved subreaper attribute could not be prepared (%d, %v)", got, err)
			return seen, containTMessage{}
		}
	}

	var standIn, grandchild atomic.Int64
	var phase atomic.Int32 // 0 before the callback's first End, 1 afterwards.
	var mu sync.Mutex
	var calls []containTCall
	who := func(pid int) string {
		return containTMessage{PID: int(standIn.Load()), Grandchild: int(grandchild.Load())}.who(pid)
	}
	read := func(_ context.Context, pid int) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		p := phase.Load()
		calls = append(calls, containTCall{Who: who(pid), Phase: [2]string{"track", "end"}[p]})
		switch who(pid) {
		case containTStandIn:
			if a := plan.Answers[p]; !a.Absent {
				return a.Token, nil
			}
			return "", fs.ErrNotExist
		case containTGrandchild:
			return "grandchild-token", nil
		default:
			return "", errors.New("containment test reader: not a process of this row")
		}
	}
	callCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(calls)
	}

	var releaseNote string
	fn := func(c *Containment) error {
		if plan.StandIn {
			cmd := &exec.Cmd{Path: req.StandIn, Args: []string{req.StandIn}, Env: []string{}}
			if err := cmd.Start(); err != nil {
				return fmt.Errorf("start the stand-in: %w", redact(err))
			}
			pid := cmd.Process.Pid
			standIn.Store(int64(pid))
			// The containment is the stand-in's single wait owner from here on; the Go handle never waits or signals.
			releaseNote = containTErrText(cmd.Process.Release())
			trackErr := c.Track(ctx, pid)
			started := containTMessage{Kind: "started", Nonce: req.Nonce, PID: pid, Track: containTErrText(trackErr), Fixture: releaseNote}
			if err := containTSend(conn, deadline, started); err != nil {
				return err
			}
			ack, err := containTReceive(conn, deadline, "ack")
			if err != nil {
				return err
			}
			grandchild.Store(int64(ack.Grandchild))
		}
		if plan.TrackSelf {
			err := c.Track(ctx, os.Getpid())
			seen.TrackSelf, seen.TrackSelfErr = containTErrText(err), err != nil
		}
		phase.Store(1)
		for range plan.Ends {
			r, err := c.End()
			seen.Explicit = append(seen.Explicit, containTEndCall{Report: containTViewOf(r, who), Err: containTErrText(err), Calls: callCount()})
		}
		switch plan.Exit {
		case "error":
			return containTCallbackError{}
		case "panic":
			panic(containTPanicValue)
		}
		return nil
	}
	func() {
		defer func() {
			if v := recover(); v != nil {
				seen.Unwound = true
				// Only the row whose callback panics expects a panic, with whatever value the containment passes on.
				if plan.Exit != "panic" {
					seen.Fixture = fmt.Sprintf("WithContainment panicked with %v", v)
				}
			}
		}()
		report, err := WithContainment(ctx, read, fn)
		seen.Returned, seen.Report, seen.Err, seen.ErrIsCallback = true, containTViewOf(report, who), containTErrText(err), errors.Is(err, containTCallbackError{})
	}()
	if plan.SavedBit >= 0 {
		got, err := containTSubreaper()
		if err != nil {
			seen.Fixture = fmt.Sprintf("the subreaper attribute could not be read after the containment: %v", err)
		}
		seen.BitAfter = got
	}
	seen.PID, seen.Grandchild = int(standIn.Load()), int(grandchild.Load())
	mu.Lock()
	seen.Calls = calls
	mu.Unlock()
	return seen, containTMessage{}
}

// containTRun is what the controller observed in one row.
type containTRun struct {
	seen, final containTMessage
	standIn     *NativePeer // Nil when the row started no stand-in or it never authenticated.
	grandchild  *NativePeer
	released    error // The controller's release of the stand-in after the containment, in rows that release it.
}

// containTDrive starts a launcher for plan, drives the stand-in's protocol from this controller and collects the
// launcher's messages. The stand-in is authenticated here, bound to the process number its launcher started.
func containTDrive(t *testing.T, plan containTPlan, release bool) containTRun {
	t.Helper()
	h := newNativeHarness(t)
	var trial *NativeTrial
	var path string
	if plan.StandIn {
		trial, path = h.prepare(t, NativeStandIn, plan.Grandchild)
	}
	l := containTStartLauncher(t, "TestContainmentWorker", h.work, h.capture(t, "launcher-output"))
	deadline := time.Now().Add(containTRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	nonce := containTNonce()
	if err := containTSend(l.conn, deadline, containTMessage{Kind: "request", Nonce: nonce, Plan: plan, StandIn: path}); err != nil {
		t.Fatalf("fixture error: send the request: %v", err)
	}
	var run containTRun
	if plan.StandIn {
		started, err := containTReceive(l.conn, deadline, "started")
		if err != nil {
			t.Fatalf("the launcher did not report a started stand-in: %v", err)
		}
		if started.Nonce != nonce || started.Fixture != "" {
			t.Fatalf("fixture error: the stand-in start was not clean (nonce match %t, note %q)", started.Nonce == nonce, started.Fixture)
		}
		if started.Track != "" {
			t.Errorf("Track of the launcher's own held child failed: %s", started.Track)
		}
		ack := containTMessage{Kind: "ack", Nonce: nonce}
		peer, err := trial.Accept(ctx, NativeStandIn)
		switch {
		case err != nil:
			ack.Fixture = "the stand-in never authenticated"
			t.Errorf("fixture error: the stand-in never authenticated: %v", err)
		case peer.PID() != started.PID:
			ack.Fixture = "the authenticated stand-in is not the started one"
			t.Errorf("fixture error: authenticated stand-in %d is not the started %d", peer.PID(), started.PID)
		default:
			t.Cleanup(func() { _ = peer.Close() })
			if err := peer.Admit(started.PID); err != nil {
				t.Fatalf("Admit stand-in: %v", err)
			}
			if _, err := peer.ReadReady(ctx); err != nil {
				t.Fatalf("ReadReady stand-in: %v", err)
			}
			run.standIn = peer
		}
		if run.standIn != nil && plan.Grandchild {
			spawned, err := run.standIn.Spawn(ctx)
			if err != nil {
				t.Fatalf("Spawn: %v", err)
			}
			g, err := trial.Accept(ctx, NativeGrandchild)
			if err != nil {
				t.Fatalf("fixture error: the grandchild never authenticated: %v", err)
			}
			t.Cleanup(func() { _ = g.Close() })
			if err := g.Admit(spawned); err != nil {
				t.Fatalf("Admit grandchild: %v", err)
			}
			ready, err := g.ReadReady(ctx)
			if err != nil {
				t.Fatalf("ReadReady grandchild: %v", err)
			}
			if ready.SID != uint32(spawned) || ready.PGID != uint32(spawned) || spawned == started.PID {
				t.Fatalf("fixture error: grandchild READY %+v does not lead its own session apart from the stand-in %d", ready, started.PID)
			}
			ack.Grandchild = spawned
			run.grandchild = g
		}
		if err := containTSend(l.conn, deadline, ack); err != nil {
			t.Fatalf("fixture error: send the acknowledgment: %v", err)
		}
	}
	seen, err := containTReceive(l.conn, deadline, "seen")
	if err != nil {
		t.Fatalf("the launcher ended without its report of the containment: %v", err)
	}
	if seen.Nonce != nonce || seen.Fixture != "" {
		t.Fatalf("fixture error: the containment trial is inconclusive (nonce match %t, note %q)", seen.Nonce == nonce, seen.Fixture)
	}
	run.seen = seen
	if release && run.standIn != nil {
		run.released = run.standIn.Release(ctx)
	}
	if err := containTSend(l.conn, deadline, containTMessage{Kind: "go", Nonce: nonce}); err != nil {
		t.Fatalf("fixture error: send go: %v", err)
	}
	final, err := containTReceive(l.conn, deadline, "final")
	if err != nil {
		t.Fatalf("the launcher ended without its final accounting: %v", err)
	}
	if final.Fixture != "" {
		t.Errorf("fixture error: the launcher's own accounting failed: %s", final.Fixture)
	}
	run.final = final
	if state := l.finish(t); state == nil || !state.Success() {
		t.Errorf("fixture error: the launcher did not exit successfully: %v", state)
	}
	return run
}

// containTEnded reports whether peer's connection reached its end of stream, which the fixture's death closes.
func containTEnded(peer *NativePeer) error {
	if peer == nil {
		return errors.New("no authenticated peer")
	}
	return nativeAwaitEnd(peer.conn, time.Now().Add(containTExitLimit))
}

// containTKilled is the projection of an outcome that a signal ended: the signal's name is not fixed, so it is
// checked separately against the fixture's own alarm.
func containTKilled(t *testing.T, v containTChildView) containTChildView {
	t.Helper()
	if v.Status.Signal == "" || v.Status.Signal == syscall.SIGALRM.String() {
		t.Errorf("%s status %+v: want a signal sent by the containment, not an exit or the fixture's own alarm", v.Who, v.Status)
	}
	v.Status = containTStatus{}
	return v
}

func TestWithContainment(t *testing.T) {
	answerA, answerB := containTAnswer{Token: "token-a"}, containTAnswer{Token: "token-b"}
	held := containTPlan{StandIn: true, Answers: [2]containTAnswer{answerA, answerA}, Ends: 1, Exit: "return", SavedBit: -1}
	ended := containTChildView{Who: containTStandIn, End: ChildEnded, Waited: true}
	linux := runtime.GOOS == "linux"

	tests := map[string]struct {
		plan      containTPlan
		linuxOnly bool // The observation needs a child subreaper; Darwin has none.
		release   bool // The controller releases the stand-in after the containment; it must still be alive.
		check     func(t *testing.T, run containTRun)
	}{
		// Catches an End that does not signal its held, verified child, or that signals it and leaves it unreaped.
		"success: a held tracked child is ended by a signal and reaped by End": {
			plan: held,
			check: func(t *testing.T, run containTRun) {
				if len(run.seen.Explicit) != 1 || len(run.seen.Explicit[0].Report.Children) != 1 {
					t.Fatalf("End report = %+v, want one tracked child", run.seen.Explicit)
				}
				if diff := gocmp.Diff(ended, containTKilled(t, run.seen.Explicit[0].Report.Children[0])); diff != "" {
					t.Errorf("tracked child outcome (-want +got):\n%s", diff)
				}
				if err := containTEnded(run.standIn); err != nil {
					t.Errorf("the stand-in's connection did not end after End: %v", err)
				}
				if len(run.final.Reaped) != 0 || !run.final.NoChild {
					t.Errorf("after the containment the launcher found children %+v (no child: %t), want none left", run.final.Reaped, run.final.NoChild)
				}
			},
		},
		// Catches a report that claims proof on Darwin, or that withholds it on Linux after the whole tree was
		// reaped and the kernel reported no child.
		"success: an emptied tree is proven on Linux and never on Darwin": {
			plan: held,
			check: func(t *testing.T, run containTRun) {
				want := containTReportView{Children: []containTChildView{ended}, Proven: linux}
				got := run.seen.Report
				for i := range got.Children {
					got.Children[i].Status = containTStatus{}
				}
				if diff := gocmp.Diff(want, got, containTEquateEmpty); diff != "" {
					t.Errorf("containment report on %s (-want +got):\n%s", runtime.GOOS, diff)
				}
				if !linux {
					t.Logf("descendant containment is not decided on %s: the report must not claim it", runtime.GOOS)
				}
			},
		},
		// Catches an End that trusts the token Track read, or that signals or reaps a child the reader reports
		// absent.
		"error: a child the reader reports absent at End is neither signalled nor reaped by End": {
			plan:    containTPlan{StandIn: true, Answers: [2]containTAnswer{answerA, {Absent: true}}, Ends: 1, Exit: "return", SavedBit: -1},
			release: true,
			check: func(t *testing.T, run containTRun) {
				want := containTReportView{Children: []containTChildView{{Who: containTStandIn, End: ChildAbsent}}}
				if diff := gocmp.Diff(want, run.seen.Report, containTEquateEmpty); diff != "" {
					t.Errorf("containment report (-want +got):\n%s", diff)
				}
				if run.released != nil {
					t.Errorf("the stand-in did not answer its release after End: %v", run.released)
				}
				if diff := gocmp.Diff([]containTChildView{{Who: containTStandIn, Waited: true, Status: containTStatus{Exited: true}}}, run.final.Reaped, containTEquateEmpty); diff != "" || !run.final.NoChild {
					t.Errorf("the launcher's own accounting (no child %t) (-want +got):\n%s", run.final.NoChild, diff)
				}
			},
		},
		// Catches an End that compares nothing, or only the token cached at Track, before it signals.
		"error: a child whose token changed at End is neither signalled nor reaped by End": {
			plan:    containTPlan{StandIn: true, Answers: [2]containTAnswer{answerA, answerB}, Ends: 1, Exit: "return", SavedBit: -1},
			release: true,
			check: func(t *testing.T, run containTRun) {
				want := containTReportView{Children: []containTChildView{{Who: containTStandIn, End: ChildReplaced}}}
				if diff := gocmp.Diff(want, run.seen.Report, containTEquateEmpty); diff != "" {
					t.Errorf("containment report (-want +got):\n%s", diff)
				}
				if run.released != nil {
					t.Errorf("the stand-in did not answer its release after End: %v", run.released)
				}
				if diff := gocmp.Diff([]containTChildView{{Who: containTStandIn, Waited: true, Status: containTStatus{Exited: true}}}, run.final.Reaped, containTEquateEmpty); diff != "" || !run.final.NoChild {
					t.Errorf("the launcher's own accounting (no child %t) (-want +got):\n%s", run.final.NoChild, diff)
				}
			},
		},
		// Catches a Track that reads a token, probes or signals before it has verified that the number is this
		// process's own child. The number is the launcher itself, so a wrong signal ends only the launcher.
		"error: Track refuses this process's own number without reading its token": {
			plan: containTPlan{TrackSelf: true, Exit: "return", SavedBit: -1},
			check: func(t *testing.T, run containTRun) {
				if !run.seen.TrackSelfErr {
					t.Errorf("Track(own process number) succeeded, want a refusal")
				}
				if len(run.seen.Calls) != 0 {
					t.Errorf("token reader calls = %+v, want none for a number that is not a child", run.seen.Calls)
				}
			},
		},
		// Catches a WithContainment that ends nothing when the callback returns without calling End.
		"success: the containment ends the tracked child when the callback returns without End": {
			plan: containTPlan{StandIn: true, Answers: [2]containTAnswer{answerA, answerA}, Exit: "return", SavedBit: -1},
			check: func(t *testing.T, run containTRun) {
				if !run.seen.Returned || len(run.seen.Report.Children) != 1 {
					t.Fatalf("WithContainment returned %t with report %+v, want one tracked child", run.seen.Returned, run.seen.Report)
				}
				if diff := gocmp.Diff(ended, containTKilled(t, run.seen.Report.Children[0])); diff != "" {
					t.Errorf("tracked child outcome (-want +got):\n%s", diff)
				}
				if len(run.final.Reaped) != 0 || !run.final.NoChild {
					t.Errorf("after the containment the launcher found children %+v (no child: %t), want none left", run.final.Reaped, run.final.NoChild)
				}
			},
		},
		// Catches a WithContainment that skips the end, or loses the callback's error, when the callback fails.
		"error: a failing callback's error is returned and its tracked child is still ended": {
			plan: containTPlan{StandIn: true, Answers: [2]containTAnswer{answerA, answerA}, Exit: "error", SavedBit: -1},
			check: func(t *testing.T, run containTRun) {
				if !run.seen.ErrIsCallback {
					t.Errorf("WithContainment error %q does not wrap the callback's error", run.seen.Err)
				}
				if len(run.seen.Report.Children) != 1 {
					t.Fatalf("report %+v, want one tracked child", run.seen.Report)
				}
				if diff := gocmp.Diff(ended, containTKilled(t, run.seen.Report.Children[0])); diff != "" {
					t.Errorf("tracked child outcome (-want +got):\n%s", diff)
				}
			},
		},
		// Catches a containment whose end runs only on a normal return, so a panicking callback leaves its child.
		"error: a panicking callback still has its tracked child ended and reaped": {
			plan: containTPlan{StandIn: true, Answers: [2]containTAnswer{answerA, answerA}, Exit: "panic", SavedBit: -1},
			check: func(t *testing.T, run containTRun) {
				if err := containTEnded(run.standIn); err != nil {
					t.Errorf("the stand-in's connection did not end after the unwind: %v", err)
				}
				if len(run.final.Reaped) != 0 || !run.final.NoChild {
					t.Errorf("after the unwind the launcher found children %+v (no child: %t), want the containment to have reaped them", run.final.Reaped, run.final.NoChild)
				}
			},
		},
		// Catches a second End that repeats the cleanup (reading tokens again) or returns another report or error.
		"success: a second End returns the first report and error without reading a token again": {
			plan: containTPlan{StandIn: true, Answers: [2]containTAnswer{answerA, answerA}, Ends: 2, Exit: "return", SavedBit: -1},
			check: func(t *testing.T, run containTRun) {
				if len(run.seen.Explicit) != 2 {
					t.Fatalf("explicit End calls = %d, want 2", len(run.seen.Explicit))
				}
				if diff := gocmp.Diff(run.seen.Explicit[0], run.seen.Explicit[1], containTEquateEmpty); diff != "" {
					t.Errorf("second End differs from the first (-first +second):\n%s", diff)
				}
				if diff := gocmp.Diff(run.seen.Explicit[0].Report, run.seen.Report, containTEquateEmpty); diff != "" {
					t.Errorf("WithContainment's report differs from End's (-End +WithContainment):\n%s", diff)
				}
			},
		},
		// Catches a containment that does not make the launcher a child subreaper, or that does not drain the
		// adopted session leader to the kernel's "no child".
		"success: a session-leading grandchild adopted after its parent's end is reported and reaped": {
			plan:      containTPlan{StandIn: true, Grandchild: true, Answers: [2]containTAnswer{answerA, answerA}, Ends: 1, Exit: "return", SavedBit: -1},
			linuxOnly: true,
			check: func(t *testing.T, run containTRun) {
				if len(run.seen.Explicit) != 1 {
					t.Fatalf("explicit End calls = %d, want 1", len(run.seen.Explicit))
				}
				got := run.seen.Explicit[0].Report
				for i := range got.Children {
					got.Children[i].Status = containTStatus{}
				}
				want := containTReportView{Children: []containTChildView{ended}, Survivors: []string{containTGrandchild}, Proven: true}
				if diff := gocmp.Diff(want, got, containTEquateEmpty); diff != "" {
					t.Errorf("containment report (-want +got):\n%s", diff)
				}
				if err := containTEnded(run.grandchild); err != nil {
					t.Errorf("the grandchild's connection did not end: %v", err)
				}
				if len(run.final.Reaped) != 0 || !run.final.NoChild {
					t.Errorf("after the containment the launcher found children %+v (no child: %t), want none left", run.final.Reaped, run.final.NoChild)
				}
			},
		},
		// Catches a containment that leaves the child subreaper attribute set instead of restoring the saved zero.
		"success: a child subreaper attribute saved as zero is restored to zero": {
			plan:      containTPlan{Exit: "return", SavedBit: 0},
			linuxOnly: true,
			check: func(t *testing.T, run containTRun) {
				if run.seen.BitAfter != 0 {
					t.Errorf("child subreaper attribute after the containment = %d, want the saved 0", run.seen.BitAfter)
				}
			},
		},
		// Catches a containment that clears the attribute unconditionally instead of restoring the saved one.
		"success: a child subreaper attribute saved as one is restored to one": {
			plan:      containTPlan{Exit: "return", SavedBit: 1},
			linuxOnly: true,
			check: func(t *testing.T, run containTRun) {
				if run.seen.BitAfter != 1 {
					t.Errorf("child subreaper attribute after the containment = %d, want the saved 1", run.seen.BitAfter)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.linuxOnly && !linux {
				t.Logf("not decided on %s: the row needs a child subreaper, which this system does not have; no process is started", runtime.GOOS)
				return
			}
			tt.check(t, containTDrive(t, tt.plan, tt.release))
		})
	}
}
