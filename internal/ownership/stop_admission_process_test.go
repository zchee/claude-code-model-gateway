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

package ownership_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// errAdmTIntent is the cause a condition gives when the intent it guards is no longer valid.
var errAdmTIntent = errors.New("the selected stop intent is no longer valid")

// errAdmTCallerGone is the cause the condition gives the caller's end.
var errAdmTCallerGone = errors.New("the migration caller went away")

// Script answers that end the caller's context, with errAdmTCallerGone, before the condition returns: the first then
// admits, the second then refuses with errAdmTIntent.
var (
	errAdmTEndCaller       = errors.New("end the caller, then admit")
	errAdmTEndCallerRefuse = errors.New("end the caller, then refuse")
)

// admTCondition is a condition for StopExactAdmitted. It answers from a script indexed by its call number (from 1),
// the last entry repeating, or, with invalid set, refuses with errAdmTIntent once invalid holds. It records every
// context it was called with.
type admTCondition struct {
	mu      sync.Mutex
	script  []error
	invalid *atomic.Bool
	end     context.CancelCauseFunc
	// callerCause is the cause the condition ends the caller with; nil means errAdmTCallerGone.
	callerCause error
	seen        []context.Context
}

func (c *admTCondition) endCaller() {
	if c.callerCause != nil {
		c.end(c.callerCause)
		return
	}
	c.end(errAdmTCallerGone)
}

func (c *admTCondition) admit(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, ctx)
	if c.invalid != nil {
		if c.invalid.Load() {
			return errAdmTIntent
		}
		return nil
	}
	answer := c.script[min(len(c.seen), len(c.script))-1]
	switch {
	case errors.Is(answer, errAdmTEndCaller):
		c.endCaller()
		return nil
	case errors.Is(answer, errAdmTEndCallerRefuse):
		c.endCaller()
		return errAdmTIntent
	}
	return answer
}

// check fails unless the condition was called want times, each time with ctx itself.
func (c *admTCondition) check(t *testing.T, ctx context.Context, want int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.seen) != want {
		t.Errorf("the condition was consulted %d times; want %d", len(c.seen), want)
	}
	for i, got := range c.seen {
		if got != ctx {
			t.Errorf("call %d of the condition received another context than the caller's original one", i+1)
		}
	}
}

// admTKind classifies a result of StopExactAdmitted by what happened, the original caller's end first: "success";
// once the caller's context has ended, "caller" for an error matching the context's error and its cause, and
// "caller-ended-other" for any other error, so that a veto type found only in the caller's cause never makes this call
// a veto; then, with the caller live, "veto" for an *EffectVetoedError whatever its cause wraps; "no-condition";
// "not-owned"; or "other".
func admTKind(err error, ctx context.Context) string {
	var veto *ownership.EffectVetoedError
	switch {
	case err == nil:
		return "success"
	case ctx.Err() != nil && errors.Is(err, ctx.Err()) && errors.Is(err, context.Cause(ctx)):
		return "caller"
	case ctx.Err() != nil:
		return "caller-ended-other"
	case errors.As(err, &veto):
		return "veto"
	case errors.Is(err, ownership.ErrNoCondition):
		return "no-condition"
	case errors.Is(err, ownership.ErrNotOwned):
		return "not-owned"
	}
	return "other"
}

// admTVeto fails unless err is a veto of sig on the record name holding cause itself.
func admTVeto(t *testing.T, err error, name string, sig os.Signal, cause error) {
	t.Helper()
	var veto *ownership.EffectVetoedError
	if !errors.As(err, &veto) {
		t.Fatalf("StopExactAdmitted: %v; want an *EffectVetoedError", err)
	}
	if veto.Name != name || veto.Signal != sig || veto.Cause != cause || !errors.Is(err, ownership.ErrEffectVetoed) { //nolint:errorlint // The cause must be the condition's own error, unchanged.
		t.Errorf("veto = {%q, %v, %v}; want {%q, %v, %v} matching ErrEffectVetoed", veto.Name, veto.Signal, veto.Cause, name, sig, cause)
	}
}

// admTExpiryMarker is the line a row's cleanup reports, as a failure, whenever the child's lifetime ended the run: the
// row's results are then the fixture's, not the stop's.
const admTExpiryMarker = "fixture expiry: runner-cutoff"

// admTHeld is the one owner of a proxy fixture child of a native stop, from its start to its single reap. The row
// starts the child itself rather than through gatewaytest's runner: the runner reaps a child the moment it ends, which
// frees its number while a guard that forwards signals to that number could still be armed.
//
// The child's lifetime is enforced from its start by a watchdog of its own, whatever the row is doing: at the end of
// the lifetime the watchdog revokes the guard and kills the child. Everything else runs on the row's
// goroutine, its cleanups included, except one reader that copies the child's output and observes its end. mu orders
// the watchdog, the reader and the row; it is never held across a probe, the stop, a read, the guard's revocation or
// release, or the reap.
type admTHeld struct {
	pid  int
	port uint16
	cmd  *exec.Cmd
	// stdin is the child's input, out its standard output and error, and report the line it reports on: the row's
	// ends of the three pipes.
	stdin, out, report *os.File
	// deadline ends the child's lifetime, counted from its start.
	deadline time.Time
	written  lockedBuffer
	// watchdog ends the lifetime; watchdogDone is closed when its function has returned. eof is closed when the
	// child's output has ended, and readerDone when the reader has returned.
	watchdog                      *time.Timer
	watchdogDone, eof, readerDone chan struct{}
	// killErr is the result of the watchdog's termination of the child, written before watchdogDone is closed.
	killErr error
	trace   []string

	mu sync.Mutex
	// guard is the guard once it is armed.
	guard *ownership.AdmTGuard
	// cutoff is set for good when the lifetime ends; from then on no guard is armed and no action of the row's own
	// reaches the child.
	cutoff bool
	// ending is set when end begins; from then on no action of the row's own reaches the child and end returns its
	// first outcome.
	ending  bool
	outcome string
}

// admTLaunch starts the child from the row's private copy of the test executable at bin, with the fixture's fixed
// command line, exactly the environment env names, the home as its directory, the proxy working directory on
// descriptor 3, the report pipe on descriptor 4 and a process group of its own, as gatewaytest's runner starts it, but
// with nothing that reaps it behind the row's back. As soon as the child exists its lifetime starts, its output is
// read and the cleanup is registered. It then reads the child's report, which must name the process it started and a
// listener port, installs the guard for that child and arms it unless the lifetime has ended; a host that cannot give
// the guard its capability fails the row's setup.
func admTLaunch(t *testing.T, home string, env gatewaytest.Environment, bin string) *admTHeld {
	t.Helper()
	if bin != filepath.Join(home, "bin", "claude-code-proxy") {
		t.Fatalf("fixture error: %s is not the row's private copy of the test executable", bin)
	}
	workDir := filepath.Join(home, "proxy-cwd")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cwd, err := os.Open(workDir)
	if err != nil {
		t.Fatal(err)
	}
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		_ = cwd.Close()
		t.Fatal(err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		_ = errors.Join(cwd.Close(), stdinR.Close(), stdinW.Close())
		t.Fatal(err)
	}
	reportR, reportW, err := os.Pipe()
	if err != nil {
		_ = errors.Join(cwd.Close(), stdinR.Close(), stdinW.Close(), outR.Close(), outW.Close())
		t.Fatal(err)
	}
	entries := make([]string, 0, len(env))
	for name, value := range env {
		entries = append(entries, name+"="+value)
	}
	slices.Sort(entries)
	cmd := &exec.Cmd{
		Path:        bin,
		Args:        []string{bin, "-test.run=^TestGatewayFixtureHelper$", "--", "--gatewaytest-helper=hold"},
		Dir:         home,
		Env:         entries,
		Stdin:       stdinR,
		Stdout:      outW,
		Stderr:      outW,
		ExtraFiles:  []*os.File{cwd, reportW},
		SysProcAttr: &syscall.SysProcAttr{Setpgid: true},
	}
	err = cmd.Start()
	// The child has its own copies of these ends; the row keeps only its ends, on every path.
	_ = errors.Join(cwd.Close(), stdinR.Close(), outW.Close(), reportW.Close())
	if err != nil {
		_ = errors.Join(stdinW.Close(), outR.Close(), reportR.Close())
		t.Fatalf("start the proxy fixture child: %v", err)
	}
	h := &admTHeld{
		cmd: cmd, stdin: stdinW, out: outR, report: reportR, deadline: time.Now().Add(fixtureLifetime),
		watchdogDone: make(chan struct{}), eof: make(chan struct{}), readerDone: make(chan struct{}),
	}
	h.watchdog = time.AfterFunc(time.Until(h.deadline), h.expire)
	go h.read()
	t.Cleanup(func() { h.cleanup(t) })
	if err := reportR.SetReadDeadline(h.deadline); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(reportR).ReadString('\n')
	if err != nil {
		t.Fatalf("proxy fixture child (%s) did not report: %v", bin, err)
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		t.Fatalf("proxy fixture reported %q", line)
	}
	pid, perr := strconv.Atoi(fields[0])
	port, qerr := strconv.ParseUint(fields[1], 10, 16)
	if perr != nil || qerr != nil || pid != cmd.Process.Pid || port == 0 {
		t.Fatalf("proxy fixture reported %q for pid %d", line, cmd.Process.Pid)
	}
	h.pid, h.port = pid, uint16(port)
	g, err := ownership.AdmTHoldChild(pid)
	if err != nil {
		t.Fatalf("fixture capability missing (not a stop failure): %v", err)
	}
	h.mu.Lock()
	armed := !h.cutoff && !h.ending && g.Arm()
	if armed {
		h.guard = g
	}
	h.mu.Unlock()
	if !armed {
		// Nothing runs the stop yet, so the release is quiescent.
		h.trace = g.Release()
		t.Fatal("fixture error: the child's lifetime ended before its guard was armed")
	}
	return h
}

// expire ends the child's lifetime, on the watchdog's own goroutine: it marks the cutoff for good, so that no guard is
// armed and no action of the row's own reaches the child from here on; it revokes an armed guard, which waits for a
// forwarded call in flight; and it kills the child, which is still the row's unreaped child because the owner reaps
// only after this function has returned, and keeps the result for the owner. It neither reaps, nor puts back the
// package's calls, nor closes any descriptor.
func (h *admTHeld) expire() {
	defer close(h.watchdogDone)
	h.mu.Lock()
	h.cutoff = true
	g := h.guard
	h.mu.Unlock()
	if g != nil {
		g.Revoke()
	}
	h.killErr = h.cmd.Process.Kill()
}

// read copies the child's output until it ends, which the child's exit causes, and marks that end.
func (h *admTHeld) read() {
	defer close(h.readerDone)
	if _, err := io.Copy(&h.written, h.out); err == nil {
		close(h.eof)
	}
}

// own sends sig to the child through the process the row started, while its lifetime lasts and the row has not begun
// to reap it.
func (h *admTHeld) own(sig syscall.Signal) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cutoff || h.ending {
		return fmt.Errorf("the fixture child's lifetime has ended or it is being reaped; %v was not sent", sig)
	}
	return h.cmd.Process.Signal(sig)
}

// closeInput ends the child's input while its lifetime lasts and the row has not begun to reap it; after that, end
// closes it.
func (h *admTHeld) closeInput() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cutoff || h.ending {
		return
	}
	_ = h.stdin.Close()
}

// output is what the child wrote, as far as it has been read.
func (h *admTHeld) output() string { return h.written.String() }

// end is the only reap of the child. It first revokes the guard, which waits for a forwarded call in flight, so that
// nothing forwarded overlaps a signal of the row's own; in cleanup it then ends the child's input and continues a
// stopped child whose lifetime lasts. It then waits for one of two events: the end of the child's output, after which
// alone it cancels the watchdog, or joins it when it has already fired; or the watchdog's completion, which it never
// cancels. A watchdog that ran has made its termination attempt, whose result is reported before the reap: an error
// other than the child having already finished is a fixture error. Only then does it release the guard, which puts
// back the package's calls once the stop has returned, reap the child exactly once, close the row's pipe ends and
// join the reader. A cutoff wins over any wait status. A later call returns the first outcome.
func (h *admTHeld) end(t *testing.T, cleanup bool) string {
	t.Helper()
	h.mu.Lock()
	if h.ending {
		h.mu.Unlock()
		return h.outcome
	}
	h.ending = true
	g := h.guard
	h.mu.Unlock()
	if g != nil {
		g.Revoke()
	}
	if cleanup {
		h.mu.Lock()
		_ = h.stdin.Close()
		if !h.cutoff {
			_ = h.cmd.Process.Signal(syscall.SIGCONT)
		}
		h.mu.Unlock()
	}
	fired := false
	select {
	case <-h.eof:
		if !h.watchdog.Stop() {
			<-h.watchdogDone
			fired = true
		}
	case <-h.watchdogDone:
		fired = true
	}
	if fired {
		switch err := h.killErr; {
		case err == nil:
		case errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH):
			t.Logf("fixture: process %d had already finished when its lifetime ended", h.cmd.Process.Pid)
		default:
			t.Errorf("fixture error: the lifetime watchdog could not terminate process %d: %v", h.cmd.Process.Pid, err)
		}
	}
	if g != nil {
		h.trace = g.Release()
	}
	err := h.cmd.Wait()
	_ = errors.Join(h.stdin.Close(), h.out.Close(), h.report.Close())
	<-h.readerDone
	h.mu.Lock()
	defer h.mu.Unlock()
	h.outcome = admTOutcome(h.cutoff, err)
	return h.outcome
}

// cleanup reaps a child the row has not reaped, and takes the outcome, the first one when joined already reaped it.
// When the child's lifetime ended the run it reports the expiry marker as a failure, whatever else the row reported,
// so that no result of the row counts as the stop's; for a failed row it also reports what the guard was asked.
func (h *admTHeld) cleanup(t *testing.T) {
	if h.end(t, true) == "runner-cutoff" {
		t.Error(admTExpiryMarker)
	}
	if t.Failed() && len(h.trace) > 0 {
		t.Logf("calls the guard of process %d received:\n%s", h.pid, strings.Join(h.trace, "\n"))
	}
}

// admTOutcome names how a reaped child ended: "runner-cutoff" for a cutoff, whatever the wait status shows; then
// "clean-exit" for status zero, "signal:<name>" for a death by a signal and "exit:<n>" for a nonzero status.
func admTOutcome(cutoff bool, err error) string {
	if cutoff {
		return "runner-cutoff"
	}
	if err == nil {
		return "clean-exit"
	}
	exit, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		return fmt.Sprintf("other: %v", err)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	switch {
	case !ok:
		return fmt.Sprintf("other: %v", err)
	case status.Signaled():
		return "signal:" + status.Signal().String()
	}
	return fmt.Sprintf("exit:%d", status.ExitStatus())
}

// admTNative is one proxy fixture child of a native stop: the child runs a copy of the test executable named as the
// proxy binary and holds its own loopback listener, its record is the one a publisher writes, and the authority uses
// the native probe with the built-in delivery, so every signal goes through the native process handle, whose system
// calls the row's guard confines to this child.
type admTNative struct {
	c        *admTHeld
	root     string
	expected procinfo.Record
	raw      rawState
	probe    procinfo.Probe
	auth     ownership.Authority
}

// admTStartNative starts the child from the proxy binary at bin and records it under the record name "proxy". With
// stopped, it stops the child through the test's own handle and waits until it is stopped, so that a terminate stays
// pending and only a kill ends it; the owner's end continues a child still stopped before it reaps it.
func admTStartNative(t *testing.T, ctx context.Context, home, bin string, stopped bool) *admTNative {
	t.Helper()
	env := gatewaytest.NewEnv(home, nil, nil, nil)
	c := admTLaunch(t, home, env, bin)
	p := probe()
	id, err := p.Identity(ctx, c.pid)
	if err != nil {
		t.Fatalf("Identity(%d): %v; output: %s", c.pid, err, c.output())
	}
	var st unix.Stat_t
	if err := unix.Stat(bin, &st); err != nil {
		t.Fatal(err)
	}
	root := stateRoot(t)
	seed(t, root, "proxy", procinfo.Record{
		PID:        c.pid,
		Role:       roleProxy,
		Port:       c.port,
		StateRoot:  root,
		Generation: "gen-1",
		Version:    "1.0.0",
		StartedAt:  procinfo.LegacyStart(id.Birth),
		StartToken: id.StartToken,
		Command:    strings.Join(id.Argv, " "),
		Image:      procinfo.Image{Path: bin, Device: uint64(st.Dev), Inode: st.Ino},
	})
	raw := readRaw(t, root, "proxy")
	n := &admTNative{
		c:        c,
		root:     root,
		expected: raw.decoded(t),
		raw:      raw,
		probe:    p,
		auth:     ownership.Authority{Records: ownership.Store{Root: root}, Processes: p, Probe: &p, Wait: timerWait},
	}
	if stopped {
		if err := c.own(syscall.SIGSTOP); err != nil {
			t.Fatalf("SIGSTOP %d: %v", c.pid, err)
		}
		admTAwaitStopped(t, ctx, c.pid)
	}
	return n
}

// admTAwaitStopped polls /bin/ps, with a fixed minimal environment and only the state column of pid, until it reports
// the stopped state. One bounded context caps the whole wait and every single invocation.
func admTAwaitStopped(t *testing.T, ctx context.Context, pid int) {
	t.Helper()
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		ps := exec.CommandContext(pctx, "/bin/ps", "-o", "state=", "-p", strconv.Itoa(pid))
		ps.Env = []string{"LC_ALL=C"}
		out, err := ps.Output()
		if err == nil && strings.HasPrefix(strings.TrimSpace(string(out)), "T") {
			return
		}
		select {
		case <-pctx.Done():
			t.Fatalf("fixture error: process %d is not stopped (ps: %q, %v): %v", pid, out, err, pctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// joined reaps the child through its owner and names how the child ended: "runner-cutoff" when the fixture's own
// lifetime ended the run, whatever the wait status shows; "signal:<name>" for a death by a signal; "exit:<n>" for an
// exit with a nonzero status; "clean-exit" for status zero.
func (n *admTNative) joined(t *testing.T) string {
	t.Helper()
	return n.c.end(t, false)
}

// liveOwned fails unless a fresh native sample still shows the recorded lifetime of the child.
func (n *admTNative) liveOwned(t *testing.T, ctx context.Context) {
	t.Helper()
	id, err := n.probe.Identity(ctx, n.c.pid)
	if err != nil || id.StartToken != n.expected.StartToken {
		t.Errorf("after the stop the child is not the recorded live process: %+v, %v", id, err)
	}
}

// kept fails unless both files of the record are byte for byte as they were seeded.
func (n *admTNative) kept(t *testing.T) {
	t.Helper()
	if diff := gocmp.Diff(n.raw, readRaw(t, n.root, "proxy")); diff != "" {
		t.Errorf("the record was not kept as it was (-want +got):\n%s", diff)
	}
}

// retired fails unless both files of the record are gone.
func (n *admTNative) retired(t *testing.T) {
	t.Helper()
	if got := readRaw(t, n.root, "proxy"); got.HasJSON || got.HasMirror {
		t.Errorf("the record of the stopped child is still present: %+v", got)
	}
}

var (
	admTTerminated = "signal:" + syscall.SIGTERM.String()
	admTKilled     = "signal:" + syscall.SIGKILL.String()
)

// TestStopExactAdmittedNativeDelivery decides, on a real child signalled through the native process handle, that the
// condition is consulted at each signal and that its refusal or the caller's end at that point prevents that signal:
// at the terminate, and at the kill after an admitted terminate that the child survived. Every joined outcome
// excludes an end by the fixture runner's own limit.
func TestStopExactAdmittedNativeDelivery(t *testing.T) {
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(home, "bin", "claude-code-proxy")
	copyTestExecutable(t, bin)

	t.Run("success: an admitting condition lets the terminate through and the record is retired", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		n := admTStartNative(t, ctx, home, bin, false)
		cond := &admTCondition{script: []error{nil}}
		if err := n.auth.StopExactAdmitted(ctx, "proxy", n.expected, cond.admit); err != nil {
			t.Fatalf("StopExactAdmitted: %v", err)
		}
		cond.check(t, ctx, 1)
		n.retired(t)
		if got := n.joined(t); got != admTTerminated {
			t.Errorf("the child ended by %s; want %s; output: %s", got, admTTerminated, n.c.output())
		}
	})

	t.Run("error: a refusing condition at the terminate sends nothing and keeps its cause", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		n := admTStartNative(t, ctx, home, bin, false)
		cond := &admTCondition{script: []error{errAdmTIntent}}
		err := n.auth.StopExactAdmitted(ctx, "proxy", n.expected, cond.admit)
		if got := admTKind(err, ctx); got != "veto" {
			t.Fatalf("StopExactAdmitted: %v, kind %s; want veto", err, got)
		}
		admTVeto(t, err, "proxy", syscall.SIGTERM, errAdmTIntent)
		cond.check(t, ctx, 1)
		n.kept(t)
		n.liveOwned(t, ctx)
		n.c.closeInput()
		if got := n.joined(t); got != "clean-exit" {
			t.Errorf("after its input ended the child ended by %s; want clean-exit", got)
		}
	})

	t.Run("error: a caller that ends during an admitting condition at the terminate sends nothing", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		n := admTStartNative(t, ctx, home, bin, false)
		cond := &admTCondition{script: []error{errAdmTEndCaller}, end: cancel}
		err := n.auth.StopExactAdmitted(ctx, "proxy", n.expected, cond.admit)
		if got := admTKind(err, ctx); got != "caller" || !errors.Is(err, errAdmTCallerGone) {
			t.Fatalf("StopExactAdmitted: %v, kind %s; want caller, with the cause %v", err, got, errAdmTCallerGone)
		}
		cond.check(t, ctx, 1)
		n.kept(t)
		n.liveOwned(t, context.WithoutCancel(ctx))
		n.c.closeInput()
		if got := n.joined(t); got != "clean-exit" {
			t.Errorf("after its input ended the child ended by %s; want clean-exit", got)
		}
	})

	t.Run("success: an admitting condition at both signals lets the kill end a child that survived the terminate", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		n := admTStartNative(t, ctx, home, bin, true)
		cond := &admTCondition{script: []error{nil}}
		if err := n.auth.StopExactAdmitted(ctx, "proxy", n.expected, cond.admit); err != nil {
			t.Fatalf("StopExactAdmitted: %v", err)
		}
		cond.check(t, ctx, 2)
		n.retired(t)
		// This row does not itself identify the terminate; the two stopped-child refusal rows below do.
		if got := n.joined(t); got != admTKilled {
			t.Errorf("the child ended by %s; want %s; output: %s", got, admTKilled, n.c.output())
		}
	})

	t.Run("error: a condition that refuses the kill after an admitted terminate sends no kill and keeps its cause", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		n := admTStartNative(t, ctx, home, bin, true)
		cond := &admTCondition{script: []error{nil, errAdmTIntent}}
		err := n.auth.StopExactAdmitted(ctx, "proxy", n.expected, cond.admit)
		if got := admTKind(err, ctx); got != "veto" {
			t.Fatalf("StopExactAdmitted: %v, kind %s; want veto", err, got)
		}
		admTVeto(t, err, "proxy", syscall.SIGKILL, errAdmTIntent)
		cond.check(t, ctx, 2)
		n.kept(t)
		n.liveOwned(t, ctx)
		if err := n.c.own(syscall.SIGCONT); err != nil {
			t.Fatalf("SIGCONT: %v", err)
		}
		if got := n.joined(t); got != admTTerminated {
			t.Errorf("the continued child ended by %s; want %s, its pending terminate and no kill", got, admTTerminated)
		}
	})

	t.Run("error: a caller that ends during an admitting condition at the kill sends no kill", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		n := admTStartNative(t, ctx, home, bin, true)
		cond := &admTCondition{script: []error{nil, errAdmTEndCaller}, end: cancel}
		err := n.auth.StopExactAdmitted(ctx, "proxy", n.expected, cond.admit)
		if got := admTKind(err, ctx); got != "caller" || !errors.Is(err, errAdmTCallerGone) {
			t.Fatalf("StopExactAdmitted: %v, kind %s; want caller, with the cause %v", err, got, errAdmTCallerGone)
		}
		cond.check(t, ctx, 2)
		n.kept(t)
		n.liveOwned(t, context.WithoutCancel(ctx))
		if err := n.c.own(syscall.SIGCONT); err != nil {
			t.Fatalf("SIGCONT: %v", err)
		}
		if got := n.joined(t); got != admTTerminated {
			t.Errorf("the continued child ended by %s; want %s, its pending terminate and no kill", got, admTTerminated)
		}
	})

	t.Run("success: StopExact without a condition keeps its policy and ends the child with the terminate", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		n := admTStartNative(t, ctx, home, bin, false)
		if err := n.auth.StopExact(ctx, "proxy", n.expected); err != nil {
			t.Fatalf("StopExact: %v", err)
		}
		n.retired(t)
		if got := n.joined(t); got != admTTerminated {
			t.Errorf("the child ended by %s; want %s; output: %s", got, admTTerminated, n.c.output())
		}
	})
}

// TestStopExactAdmittedOrder decides where the condition sits among the stop's checks, on scripted evidence whose
// identity samples can change the stored record or the intent between the decision and the signal: after the stored
// record is found unchanged under the store's exclusion, at each signal itself rather than at the call's entry, not at
// all for a process that has already ended, never for a nil condition, and with the caller's end classified before a
// refusal.
func TestStopExactAdmittedOrder(t *testing.T) {
	const pid = 4100
	var (
		errSentinelLike = fmt.Errorf("the intent check saw %w and %w", context.Canceled, ownership.ErrNotOwned)
		terminate       = []sent{{PID: pid, Signal: syscall.SIGTERM}}
		// nestedVeto is a veto of an earlier stop that the caller ends with as its own cause.
		nestedVeto = &ownership.EffectVetoedError{Name: "an-earlier-stop", Signal: syscall.SIGTERM, Cause: errAdmTIntent}
	)
	tests := map[string]struct {
		// prepare adjusts the host before the stop and returns the condition, or nil for a nil condition, and, for a
		// row that replaces the stored record during the stop, where its hook records the record's files as they are in
		// the original root immediately after the replacement.
		prepare func(t *testing.T, root string, host *fakeHost, expected procinfo.Record) (*admTCondition, *rawState)
		// wantKind is the classification by admTKind; wantVetoSignal and wantCause, for a veto, its signal and cause,
		// and wantCause, for the caller's end, its cause.
		wantKind       string
		wantVetoSignal os.Signal
		wantCause      error
		wantCalls      int
		wantSignals    []sent
		// wantRecord is "kept", "replaced" or "retired".
		wantRecord string
	}{
		"error: a record replaced before the terminate is refused as replaced without consulting the condition": {
			prepare: func(t *testing.T, root string, host *fakeHost, expected procinfo.Record) (*admTCondition, *rawState) {
				replacement := expected
				replacement.Version = "9.9.9"
				replaced := new(rawState)
				host.beforeIdentity = func(_ *fakeHost, p, n int) {
					if p == pid && n == 2 {
						seed(t, root, "worker", replacement)
						*replaced = readRaw(t, root, "worker")
					}
				}
				return &admTCondition{script: []error{nil}}, replaced
			},
			wantKind:   "not-owned",
			wantCalls:  0,
			wantRecord: "replaced",
		},
		"error: an intent that becomes invalid after the call began is refused at the terminate": {
			prepare: func(_ *testing.T, _ string, host *fakeHost, _ procinfo.Record) (*admTCondition, *rawState) {
				invalid := new(atomic.Bool)
				host.beforeIdentity = func(_ *fakeHost, p, n int) {
					if p == pid && n == 2 {
						invalid.Store(true)
					}
				}
				return &admTCondition{invalid: invalid}, nil
			},
			wantKind:       "veto",
			wantVetoSignal: syscall.SIGTERM,
			wantCause:      errAdmTIntent,
			wantCalls:      1,
			wantRecord:     "kept",
		},
		"success: a process that has already ended is retired without consulting the condition": {
			prepare: func(_ *testing.T, _ string, host *fakeHost, _ procinfo.Record) (*admTCondition, *rawState) {
				host.processes[pid].id.StartToken = "2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/another-lifetime"
				return &admTCondition{script: []error{errAdmTIntent}}, nil
			},
			wantKind:   "success",
			wantCalls:  0,
			wantRecord: "retired",
		},
		"error: a record replaced between the kill's samples is refused as replaced after the admitted terminate without consulting the condition again": {
			prepare: func(t *testing.T, root string, host *fakeHost, expected procinfo.Record) (*admTCondition, *rawState) {
				host.processes[pid].survives[syscall.SIGTERM] = true
				replacement := expected
				replacement.Version = "9.9.9"
				replaced := new(rawState)
				host.beforeIdentity = func(_ *fakeHost, p, n int) {
					// Samples 1 and 2 decide the terminate; 3 and 4 decide the kill.
					if p == pid && n == 4 {
						seed(t, root, "worker", replacement)
						*replaced = readRaw(t, root, "worker")
					}
				}
				return &admTCondition{script: []error{nil}}, replaced
			},
			wantKind:    "not-owned",
			wantCalls:   1,
			wantSignals: terminate,
			wantRecord:  "replaced",
		},
		"error: a nil condition is refused before anything is read or signalled": {
			prepare: func(_ *testing.T, _ string, _ *fakeHost, _ procinfo.Record) (*admTCondition, *rawState) {
				return nil, nil
			},
			wantKind:   "no-condition",
			wantRecord: "kept",
		},
		"error: a caller that ends while the condition refuses gets the caller's end with its cause, not a veto": {
			prepare: func(_ *testing.T, _ string, _ *fakeHost, _ procinfo.Record) (*admTCondition, *rawState) {
				// The caller's own cause is itself a veto, of another stop; it must not make this call a veto.
				return &admTCondition{script: []error{errAdmTEndCallerRefuse}, callerCause: nestedVeto}, nil
			},
			wantKind:   "caller",
			wantCause:  nestedVeto,
			wantCalls:  1,
			wantRecord: "kept",
		},
		"error: a refusal whose cause wraps context and ownership sentinels is a veto while the caller is live": {
			prepare: func(_ *testing.T, _ string, _ *fakeHost, _ procinfo.Record) (*admTCondition, *rawState) {
				return &admTCondition{script: []error{errSentinelLike}}, nil
			},
			wantKind:       "veto",
			wantVetoSignal: syscall.SIGTERM,
			wantCause:      errSentinelLike,
			wantCalls:      1,
			wantRecord:     "kept",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := stateRoot(t)
			id := workerSample(pid)
			seed(t, root, "worker", recordFor(root, id, roleWorker, workerPort))
			before := readRaw(t, root, "worker")
			expected := before.decoded(t)
			host := newHost(id)
			auth := authorityOn(root, host)
			cond, replaced := tt.prepare(t, root, host, expected)
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			var admit func(context.Context) error
			if cond != nil {
				cond.end = cancel
				admit = cond.admit
			}
			err := guarded("StopExactAdmitted", func() error { return auth.StopExactAdmitted(ctx, "worker", expected, admit) })
			if got := admTKind(err, ctx); got != tt.wantKind {
				t.Fatalf("StopExactAdmitted: %v, kind %s; want %s", err, got, tt.wantKind)
			}
			switch tt.wantKind {
			case "veto":
				admTVeto(t, err, "worker", tt.wantVetoSignal, tt.wantCause)
				if ctx.Err() != nil {
					t.Errorf("the caller's context ended during a veto: %v", ctx.Err())
				}
			case "caller":
				if !errors.Is(err, tt.wantCause) {
					t.Errorf("StopExactAdmitted: %v; want the caller's cause %v", err, tt.wantCause)
				}
			}
			if cond != nil {
				cond.check(t, ctx, tt.wantCalls)
			} else if events := host.snapshot(); len(events) != 0 {
				t.Errorf("a nil condition was refused after %d evidence calls:\n%s", len(events), describe(events))
			}
			if diff := gocmp.Diff(tt.wantSignals, host.signals()); diff != "" {
				t.Errorf("signals (-want +got):\n%s\n%s", diff, describe(host.snapshot()))
			}
			got := readRaw(t, root, "worker")
			switch tt.wantRecord {
			case "retired":
				if got.HasJSON || got.HasMirror {
					t.Errorf("the record of the ended process is still present: %+v", got)
				}
			case "kept":
				if diff := gocmp.Diff(before, got); diff != "" {
					t.Errorf("the record was not kept byte for byte (-want +got):\n%s", diff)
				}
			case "replaced":
				if !replaced.HasJSON {
					t.Fatalf("the replacement hook never ran, so nothing replaced the record during the stop")
				}
				if diff := gocmp.Diff(*replaced, got); diff != "" {
					t.Errorf("the replacement was not kept byte for byte (-want +got):\n%s", diff)
				}
			}
		})
	}
}
