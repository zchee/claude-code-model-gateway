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
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// A migration crash child is a registered helper of the consuming test package that runs a migration in process and
// reports every checkpoint the migration engine reaches as one typed frame on a pipe the harness owns. After each
// frame it blocks until the harness writes one acknowledgement byte on a second pipe. The harness chooses one frame,
// leaves it unacknowledged, and ends the held child with SIGKILL; nothing else is signalled.
const (
	// MigrationCrashFrameFD is the descriptor on which a crash child writes its frames.
	MigrationCrashFrameFD = 4
	// MigrationCrashAckFD is the descriptor from which a crash child reads its acknowledgements.
	MigrationCrashAckFD = 5
	// MigrationCrashLostStatus is the exit status of a crash child whose harness channel failed or closed; such a
	// child performs no further effect.
	MigrationCrashLostStatus = 75
	// MigrationCrashFrameLimit bounds one encoded frame, including its LF.
	MigrationCrashFrameLimit = 512
	// MigrationCrashStreamLimit bounds the captured bytes of each of the child's standard output and error.
	MigrationCrashStreamLimit = 1 << 20
	// MigrationCrashDrain bounds the wait for the end of a captured stream after the child was reaped; a descendant
	// that inherited the stream can withhold its end, and the result then reports the stream as held.
	MigrationCrashDrain = 2 * time.Second

	migrationCrashAck        = 'a'
	migrationCrashReapBound  = 10 * time.Second
	migrationCrashJoinBound  = 5 * time.Second
	migrationCrashMaxRuntime = LifecycleRealFixtureTimeout
)

// migrationCrashBounds are the bounds of one teardown: each of the two waits for the child's exit, each join of a
// helper goroutine, the drain of a captured stream after the exit, and the wait for a reap slot that another teardown
// holds.
type migrationCrashBounds struct {
	reap, join, drain, slot time.Duration
}

var migrationCrashTeardownBounds = migrationCrashBounds{
	reap:  migrationCrashReapBound,
	join:  migrationCrashJoinBound,
	drain: MigrationCrashDrain,
	slot:  2*migrationCrashReapBound + 2*migrationCrashJoinBound + 2*MigrationCrashDrain,
}

var (
	// ErrMigrationCrashAdmission identifies a crash request refused before any process was started.
	ErrMigrationCrashAdmission = errors.New("migration crash request refused before start")
	// ErrMigrationCrashEnded identifies a frame pipe that reached end of file: the child exited or closed the pipe
	// before the frame. It is a fixture failure, never a crash row.
	ErrMigrationCrashEnded = errors.New("migration crash child ended before the frame")
	// ErrMigrationCrashDeadline identifies a frame that did not arrive within the caller's bound.
	ErrMigrationCrashDeadline = errors.New("migration crash frame deadline expired")
	// ErrMigrationCrashFrame identifies bytes on the frame pipe that are not one valid frame.
	ErrMigrationCrashFrame = errors.New("migration crash frame malformed")
	// ErrMigrationCrashSignal identifies a deliberately killed child whose wait status is not a SIGKILL termination.
	ErrMigrationCrashSignal = errors.New("migration crash child did not end by SIGKILL")
	// ErrMigrationCrashTimedOut identifies a child that the whole-lifetime limit ended; such an end is never a
	// deliberate crash, even when a frame was held at the time.
	ErrMigrationCrashTimedOut = errors.New("migration crash child was ended by its lifetime limit")
	// ErrMigrationCrashState identifies a call that does not fit the child's state, such as a second Next while a
	// frame is held, an acknowledgement or a deliberate kill with no held frame, or any call after the reap.
	ErrMigrationCrashState = errors.New("migration crash child is not in the state the call requires")
	// ErrMigrationCrashTeardown identifies a reap whose wait returned no terminal status or did not return, whose
	// timer, frame reader or capture could not be joined within its bound, or a signal the harness could not deliver.
	// Such a result is incomplete: it carries no status, and a later Abort or Close retries what is still outstanding.
	ErrMigrationCrashTeardown = errors.New("migration crash child teardown did not complete")

	// errMigrationCrashJoinPending marks a join that did not complete within its bound; a later Abort or Close retries
	// it, and once it completes the error is not reported again.
	errMigrationCrashJoinPending = fmt.Errorf("%w: a join is still pending", ErrMigrationCrashTeardown)
	// errMigrationCrashSlotBusy marks a teardown that could not take the reap slot because another teardown holds it.
	errMigrationCrashSlotBusy = fmt.Errorf("%w: another teardown holds the reap slot", ErrMigrationCrashTeardown)
)

// The values a frame may carry; they are the engine's checkpoint vocabulary.
var (
	migrationCrashModes  = []string{"start", "keep-stopped", "rollback"}
	migrationCrashOps    = []string{"install", "publish", "settings", "marker", "start", "commit", "reverse", "reverse-auto", "stop", "restore", "rolled-back"}
	migrationCrashPhases = []string{"prepared", "intent-durable", "effect-done", "result-durable"}
)

// MigrationCrashFrame is one checkpoint a crash child reports, in the engine's own field names.
type MigrationCrashFrame struct {
	Mode  string `json:"mode"`
	Op    string `json:"op"`
	Item  uint64 `json:"item"`
	Seq   uint64 `json:"seq"`
	Phase string `json:"phase"`
}

// String formats the frame for structured failure output.
func (f MigrationCrashFrame) String() string {
	return fmt.Sprintf("mode=%s op=%s item=%d seq=%d phase=%s", f.Mode, f.Op, f.Item, f.Seq, f.Phase)
}

func (f MigrationCrashFrame) valid() error {
	switch {
	case !slices.Contains(migrationCrashModes, f.Mode):
		return fmt.Errorf("%w: mode %q", ErrMigrationCrashFrame, f.Mode)
	case !slices.Contains(migrationCrashOps, f.Op):
		return fmt.Errorf("%w: op %q", ErrMigrationCrashFrame, f.Op)
	case !slices.Contains(migrationCrashPhases, f.Phase):
		return fmt.Errorf("%w: phase %q", ErrMigrationCrashFrame, f.Phase)
	case f.Seq == 0:
		return fmt.Errorf("%w: sequence 0", ErrMigrationCrashFrame)
	}
	return nil
}

// DecodeMigrationCrashFrame decodes one frame line without its LF. Every one of the five members must be present and
// not null; an unknown or duplicate member and any value outside the engine's checkpoint vocabulary are refused.
func DecodeMigrationCrashFrame(line []byte) (MigrationCrashFrame, error) {
	if len(line) == 0 || len(line) >= MigrationCrashFrameLimit || bytes.IndexByte(line, '\n') >= 0 {
		return MigrationCrashFrame{}, fmt.Errorf("%w: line of %d bytes", ErrMigrationCrashFrame, len(line))
	}
	var wire struct {
		Mode  *string `json:"mode"`
		Op    *string `json:"op"`
		Item  *uint64 `json:"item"`
		Seq   *uint64 `json:"seq"`
		Phase *string `json:"phase"`
	}
	if err := json.Unmarshal(line, &wire, json.RejectUnknownMembers(true)); err != nil {
		return MigrationCrashFrame{}, fmt.Errorf("%w: %w", ErrMigrationCrashFrame, err)
	}
	if wire.Mode == nil || wire.Op == nil || wire.Item == nil || wire.Seq == nil || wire.Phase == nil {
		return MigrationCrashFrame{}, fmt.Errorf("%w: a member is missing or null in %s", ErrMigrationCrashFrame, line)
	}
	f := MigrationCrashFrame{Mode: *wire.Mode, Op: *wire.Op, Item: *wire.Item, Seq: *wire.Seq, Phase: *wire.Phase}
	if err := f.valid(); err != nil {
		return MigrationCrashFrame{}, err
	}
	return f, nil
}

// MigrationCrashRequest names a registered crash helper of the consuming package and the working directory it runs in.
type MigrationCrashRequest struct {
	// Helper is the name the consuming package's TestGatewayFixtureHelper registers.
	Helper string
	// Args are the helper's arguments.
	Args []string
	// Dir is the absolute, clean working directory inside the sandbox; the helper enters it before doing any work.
	Dir string
	// Limit bounds the child's whole lifetime; on expiry the child is killed and the result reports TimedOut.
	Limit time.Duration
	// Containment, when set, reserves the child in it for the harness's own waiter from its start until that Wait
	// returned: the containment's End neither adopts nor reaps the child and runs no wait-any meanwhile, so the
	// child's status reaches the harness alone. A containment that has ended refuses the start.
	Containment *Containment
}

// MigrationCrashResult is the reaped end of a crash child.
type MigrationCrashResult struct {
	PID    int
	Status syscall.WaitStatus
	// StatusKnown reports that the wait returned a terminal status and that every helper goroutine was joined. An
	// incomplete result has it false; its Status then claims neither an exit nor a signal.
	StatusKnown     bool
	Stdout, Stderr  []byte
	StdoutTruncated bool
	StderrTruncated bool
	// StdoutHeld and StderrHeld report a stream whose drain ended at MigrationCrashDrain after the exit while a
	// descendant still held its writer; they do not report that the stream reached its end. The bytes kept are those
	// read before the bound.
	StdoutHeld bool
	StderrHeld bool
	// TimedOut reports that the whole-lifetime limit ended the child.
	TimedOut bool
	// Deliberate reports that Kill ended the child at a held frame.
	Deliberate bool
	// Frames are every frame the harness received, in order.
	Frames []MigrationCrashFrame
}

// Exit returns the exit status of a child that exited, or -1 for a child ended by a signal and for an incomplete
// result.
func (r MigrationCrashResult) Exit() int {
	if r.StatusKnown && r.Status.Exited() {
		return r.Status.ExitStatus()
	}
	return -1
}

// KilledBySIGKILL reports whether the confirmed wait status is a SIGKILL termination.
func (r MigrationCrashResult) KilledBySIGKILL() bool {
	return r.StatusKnown && r.Status.Signaled() && r.Status.Signal() == syscall.SIGKILL
}

type migrationCrashRead struct {
	frame MigrationCrashFrame
	err   error
}

// MigrationCrashChild is one started crash child and the harness ends of its pipes. Goroutines serve it: the waiter,
// which alone calls Wait, the lifetime timer's callback, the frame reader and one capture reader per stream. Its
// status and its cleanup are separate: the status is active until the wait returns, and then confirmed when the wait
// returned a terminal status or unknown when it did not; the cleanup joins the timer, the frame reader and each
// capture reader one by one, and a result is cached only once the status is confirmed and every join completed.
type MigrationCrashChild struct {
	pid int
	// signal sends SIGKILL to this child alone. The caller holds mu.
	signal func() error
	bounds migrationCrashBounds
	frames chan migrationCrashRead
	// release ends a frame reader that waits to hand over a frame nobody takes.
	release     chan struct{}
	releaseOnce sync.Once
	readerDone  chan struct{}
	// waited is closed once Wait returned, whatever it returned; exited only once it returned a terminal status.
	waited    chan struct{}
	exited    chan struct{}
	frameR    *os.File
	ackW      *os.File
	stdout    *migrationCrashCapture
	stderr    *migrationCrashCapture
	limit     *time.Timer
	limitDone chan struct{}
	// reapSlot admits one teardown at a time. Its holder alone touches the join records below.
	reapSlot    chan struct{}
	limitJoined bool
	frameJoined bool
	// endFailures are the failures to close a harness end; they are reported by every later teardown.
	endFailures []error

	mu sync.Mutex
	// leaseEnd is the monotonic end of the lifetime lease, recorded where its timer is armed.
	leaseEnd     time.Time
	waitReturned bool
	statusKnown  bool
	status       syscall.WaitStatus
	waitErr      error
	held         bool
	ended        error
	seen         []MigrationCrashFrame
	timedOut     bool
	deliberate   bool
	// killClaimed records that Kill consumed the held frame and claimed the child's stop; ACK and CloseAck are refused
	// until the reap confirmed the exit.
	killClaimed bool
	stopping    bool
	// signalErrs are the signals the harness could not deliver, kept for the reap's error.
	signalErrs []error
	// finalRequested records a final close that could not take the reap slot; the slot's holder performs it before
	// it gives the slot up.
	finalRequested bool
	reaped         bool
	result         MigrationCrashResult
	reapErr        error
}

// newMigrationCrashChild returns the harness state of the child pid, before its waiter, frame reader and lifetime
// timer exist.
func newMigrationCrashChild(pid int, signal func() error, frameR, ackW *os.File, stdout, stderr *migrationCrashCapture, bounds migrationCrashBounds) *MigrationCrashChild {
	return &MigrationCrashChild{
		pid:        pid,
		signal:     signal,
		bounds:     bounds,
		frames:     make(chan migrationCrashRead),
		release:    make(chan struct{}),
		readerDone: make(chan struct{}),
		waited:     make(chan struct{}),
		exited:     make(chan struct{}),
		limitDone:  make(chan struct{}),
		reapSlot:   make(chan struct{}, 1),
		frameR:     frameR,
		ackW:       ackW,
		stdout:     stdout,
		stderr:     stderr,
	}
}

// admitMigrationCrash makes every check StartMigrationCrash makes before it opens a pipe or starts anything: the
// request, the sandbox root, HOME inside that root and not the root itself, usage reporting off, a representable
// environment and the working directory opened through the sandbox handle. On admission it returns the child's
// environment entries, the sandbox handle and the opened working directory, which the caller closes.
func (env Environment) admitMigrationCrash(req MigrationCrashRequest) ([]string, *os.Root, *os.File, error) {
	refuse := func(format string, args ...any) ([]string, *os.Root, *os.File, error) {
		return nil, nil, nil, fmt.Errorf("%w: %s", ErrMigrationCrashAdmission, fmt.Sprintf(format, args...))
	}
	if !validHelperName(req.Helper) || legacyHelperName(req.Helper) || req.Helper == claudeHelperName || req.Helper == usageHelperName {
		return refuse("helper name %q is not a registrable custom helper", req.Helper)
	}
	for _, arg := range req.Args {
		if strings.IndexByte(arg, 0) >= 0 {
			return refuse("helper argument holds NUL")
		}
	}
	if req.Limit <= 0 || req.Limit > migrationCrashMaxRuntime {
		return refuse("limit %s outside (0, %s]", req.Limit, migrationCrashMaxRuntime)
	}
	if !env.guarded() {
		return refuse("environment carries no sandbox root")
	}
	if home, ok := env["HOME"]; !ok || !env.contains(home) {
		return refuse("HOME missing or outside the sandbox")
	}
	entries := make([]string, 0, len(env))
	for name, value := range env {
		hasNUL := strings.IndexByte(value, 0) >= 0
		if otlpExporterKey(name) || (name == usageEndpointKey && value != "0") {
			return refuse("usage reporting is not disabled")
		}
		if name == "" || strings.ContainsAny(name, "=\x00") || hasNUL {
			return refuse("environment entry cannot be represented")
		}
		entries = append(entries, name+"="+value)
	}
	if env[usageEndpointKey] != "0" {
		return refuse("usage reporting is not disabled")
	}
	if !filepath.IsAbs(req.Dir) || filepath.Clean(req.Dir) != req.Dir {
		return refuse("working directory %q is not absolute and clean", req.Dir)
	}
	root, err := env.openSandboxDir(req.Dir, false)
	if err != nil {
		return refuse("working directory %q: %v", req.Dir, err)
	}
	dir, err := root.Open(".")
	if err != nil {
		return nil, nil, nil, errors.Join(fmt.Errorf("%w: open working directory: %w", ErrMigrationCrashAdmission, err), root.Close())
	}
	return entries, root, dir, nil
}

// StartMigrationCrash admits req against env and starts the crash child with exactly env, in req.Dir, with harness
// owned frame and acknowledgement pipes and bounded capture of its standard output and error. Nothing is started on
// a refusal. Abort of the child is registered with t at once and is idempotent. When the start succeeded but a
// harness-side descriptor could not be closed, the child is aborted and reaped before the error is returned.
func (env Environment) StartMigrationCrash(t testing.TB, req MigrationCrashRequest) (*MigrationCrashChild, error) {
	t.Helper()
	entries, root, dir, err := env.admitMigrationCrash(req)
	if err != nil {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("%w: %w", ErrMigrationCrashAdmission, err), dir.Close(), root.Close())
	}

	var opened []*os.File
	closeAll := func() error {
		var errs []error
		for _, f := range opened {
			if err := f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	opened = append(opened, dir)
	pipe := func() (*os.File, *os.File, error) {
		r, w, err := os.Pipe()
		if err == nil {
			opened = append(opened, r, w)
		}
		return r, w, err
	}
	frameR, frameW, err1 := pipe()
	ackR, ackW, err2 := pipe()
	outR, outW, err3 := pipe()
	errR, errW, err4 := pipe()
	devNull, err5 := os.Open(os.DevNull)
	if err5 == nil {
		opened = append(opened, devNull)
	}
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
		return nil, errors.Join(err, closeAll(), root.Close())
	}

	dispatch := append([]string{exe, helperSelector, "--", helperDispatchPrefix + req.Helper}, req.Args...)
	cmd := &exec.Cmd{
		Path:   exe,
		Args:   dispatch,
		Env:    entries,
		Dir:    env.sandboxRoot(),
		Stdin:  devNull,
		Stdout: outW,
		Stderr: errW,
		// The fixture working directory is descriptor 3, as DispatchHelper expects; the frame and acknowledgement
		// ends follow at MigrationCrashFrameFD and MigrationCrashAckFD.
		ExtraFiles:  []*os.File{dir, frameW, ackR},
		SysProcAttr: &syscall.SysProcAttr{Setpgid: true},
	}
	start := func() (int, error) {
		if err := cmd.Start(); err != nil {
			return 0, err
		}
		return cmd.Process.Pid, nil
	}
	release := func() {}
	var startErr error
	if req.Containment != nil {
		release, startErr = req.Containment.reserveStart(start)
	} else {
		_, startErr = start()
	}
	if startErr != nil {
		return nil, errors.Join(fmt.Errorf("%w: start: %w", ErrMigrationCrashAdmission, startErr), closeAll(), root.Close())
	}
	// The child holds its own copies; the harness keeps only the frame reader, the acknowledgement writer and the
	// two capture readers.
	closeErr := errors.Join(dir.Close(), frameW.Close(), ackR.Close(), outW.Close(), errW.Close(), devNull.Close(), root.Close())

	proc := cmd.Process
	c := newMigrationCrashChild(proc.Pid, func() error { return proc.Signal(syscall.SIGKILL) }, frameR, ackW, newMigrationCrashCapture(outR), newMigrationCrashCapture(errR), migrationCrashTeardownBounds)
	go func() {
		// The reservation ends once Wait returned, on return and on unwind, and before the wait is published: a
		// containment end that follows a confirmed wait finds no reservation outstanding.
		err := func() error {
			defer release()
			return cmd.Wait()
		}()
		var status syscall.WaitStatus
		known := false
		if cmd.ProcessState != nil {
			if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && (ws.Exited() || ws.Signaled()) {
				status, known = ws, true
			}
		}
		c.recordWait(status, known, err)
	}()
	c.mu.Lock()
	c.leaseEnd = time.Now().Add(req.Limit)
	c.limit = time.AfterFunc(req.Limit, func() {
		defer close(c.limitDone)
		c.expireLease()
	})
	c.mu.Unlock()
	go c.readFrames()
	// The last cleanup releases every descriptor even when the child's exit cannot be confirmed; the error then says
	// that its wait is still outstanding.
	t.Cleanup(func() {
		if _, err := c.abort(true); err != nil {
			t.Errorf("migration crash child %d cleanup: %v", c.pid, err)
		}
	})
	if closeErr != nil {
		_, abortErr := c.abort(true)
		return nil, errors.Join(fmt.Errorf("close child ends: %w", closeErr), abortErr)
	}
	return c, nil
}

// recordWait records what Wait returned. Only a terminal status confirms the exit and closes Exited; a Wait that
// returned without one wakes every waiter with the status unknown.
func (c *MigrationCrashChild) recordWait(status syscall.WaitStatus, known bool, err error) {
	c.mu.Lock()
	c.waitReturned = true
	c.status, c.statusKnown, c.waitErr = status, known, err
	c.mu.Unlock()
	if known {
		close(c.exited)
	}
	close(c.waited)
}

// expireLease is the lifetime timer's callback: unless the child was already waited for, deliberately killed or
// aborted, or the expiry was already claimed, the limit ends it and the result reports TimedOut.
func (c *MigrationCrashChild) expireLease() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expireLocked()
}

// expireLocked is the one transition that claims the lease's expiry: the first caller, the timer's callback or a Kill
// that finds the armed deadline passed, records TimedOut and sends the single expiry signal; every later caller finds
// the expiry claimed and sends nothing. The caller holds c.mu.
func (c *MigrationCrashChild) expireLocked() {
	if c.timedOut || c.waitReturned || c.deliberate || c.stopping {
		return
	}
	c.timedOut = true
	c.signalLocked("lifetime limit")
}

// signalLocked sends SIGKILL to this child alone and keeps a failure other than an already finished process for the
// reap's error. The caller holds c.mu.
func (c *MigrationCrashChild) signalLocked(why string) {
	if err := c.signal(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		c.signalErrs = append(c.signalErrs, fmt.Errorf("%w: %s signal to child %d: %w", ErrMigrationCrashTeardown, why, c.pid, err))
	}
}

// leaseLiveLocked reports whether a frame may still be held: the lease has not expired by the limit or by the clock,
// the wait has not returned and no abort has begun. The caller holds c.mu.
func (c *MigrationCrashChild) leaseLiveLocked() error {
	switch {
	case c.timedOut || !time.Now().Before(c.leaseEnd):
		return fmt.Errorf("%w: a frame arrived after the lifetime lease ended", ErrMigrationCrashTimedOut)
	case c.waitReturned:
		return fmt.Errorf("%w: a frame arrived after the child was waited for", ErrMigrationCrashEnded)
	case c.stopping:
		return fmt.Errorf("%w: a frame arrived after the child's abort began", ErrMigrationCrashState)
	}
	return nil
}

// deliver hands r to Next, or gives up when the reap releases the reader.
func (c *MigrationCrashChild) deliver(r migrationCrashRead) bool {
	select {
	case c.frames <- r:
		return true
	case <-c.release:
		return false
	}
}

func (c *MigrationCrashChild) readFrames() {
	defer close(c.readerDone)
	r := bufio.NewReaderSize(c.frameR, MigrationCrashFrameLimit)
	for {
		line, err := r.ReadSlice('\n')
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			c.deliver(migrationCrashRead{err: fmt.Errorf("%w: line exceeds %d bytes", ErrMigrationCrashFrame, MigrationCrashFrameLimit)})
			return
		case err != nil && len(line) > 0:
			c.deliver(migrationCrashRead{err: fmt.Errorf("%w: %d bytes without LF before %w", ErrMigrationCrashFrame, len(line), err)})
			return
		case errors.Is(err, io.EOF) || errors.Is(err, os.ErrClosed):
			c.deliver(migrationCrashRead{err: ErrMigrationCrashEnded})
			return
		case err != nil:
			c.deliver(migrationCrashRead{err: fmt.Errorf("%w: read: %w", ErrMigrationCrashEnded, err)})
			return
		}
		f, derr := DecodeMigrationCrashFrame(line[:len(line)-1])
		if !c.deliver(migrationCrashRead{frame: f, err: derr}) || derr != nil {
			return
		}
	}
}

// PID returns the child's process number.
func (c *MigrationCrashChild) PID() int { return c.pid }

// Exited is closed once the child's wait returned a terminal status, whoever ended it. A wait that returned without
// one never closes it.
func (c *MigrationCrashChild) Exited() <-chan struct{} { return c.exited }

// Frames returns the frames received so far, in order.
func (c *MigrationCrashChild) Frames() []MigrationCrashFrame {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.seen)
}

// Next waits at most wait for the next frame and holds it: the child stays blocked until Ack or Kill. End of file,
// a malformed frame and the deadline are errors; after one of them every later Next returns the same error at once.
// A frame is held only while the lifetime lease is live, the wait has not returned and no abort has begun; a frame
// that arrives later is an error and is never held. Next has a single caller at a time: the row that consumes the
// child's frames.
func (c *MigrationCrashChild) Next(ctx context.Context, wait time.Duration) (MigrationCrashFrame, error) {
	c.mu.Lock()
	switch {
	case c.reaped:
		c.mu.Unlock()
		return MigrationCrashFrame{}, fmt.Errorf("%w: the child was reaped", ErrMigrationCrashState)
	case c.held:
		c.mu.Unlock()
		return MigrationCrashFrame{}, fmt.Errorf("%w: a frame is already held", ErrMigrationCrashState)
	case c.ended != nil:
		err := c.ended
		c.mu.Unlock()
		return MigrationCrashFrame{}, err
	}
	c.mu.Unlock()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	var got migrationCrashRead
	select {
	case got = <-c.frames:
	case <-timer.C:
		got.err = fmt.Errorf("%w after %s", ErrMigrationCrashDeadline, wait)
	case <-ctx.Done():
		got.err = fmt.Errorf("%w: %w", ErrMigrationCrashDeadline, ctx.Err())
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if got.err == nil {
		if err := c.leaseLiveLocked(); err != nil {
			got.err = fmt.Errorf("%w (frame %s)", err, got.frame)
		}
	}
	if got.err != nil {
		c.ended = got.err
		return MigrationCrashFrame{}, got.err
	}
	c.held = true
	c.seen = append(c.seen, got.frame)
	return got.frame, nil
}

// Ack releases the held frame; the child proceeds to its next checkpoint.
func (c *MigrationCrashChild) Ack() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.held || c.reaped {
		return fmt.Errorf("%w: no frame is held", ErrMigrationCrashState)
	}
	c.held = false
	if _, err := c.ackW.Write([]byte{migrationCrashAck}); err != nil {
		return fmt.Errorf("acknowledge frame: %w", err)
	}
	return nil
}

// CloseAck closes the acknowledgement writer, as a harness that went away would. A child blocked on a frame then
// exits with MigrationCrashLostStatus without taking another step. It is refused while a deliberate kill is claimed
// and its exit is not confirmed.
func (c *MigrationCrashChild) CloseAck() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.killClaimed && !c.reaped {
		return fmt.Errorf("%w: a deliberate kill is claimed and its exit is not confirmed", ErrMigrationCrashState)
	}
	c.held = false
	return ignoreClosed(c.ackW.Close())
}

// Kill is the deliberate crash. It requires a held frame, sends SIGKILL to this child alone through its process
// handle while the acknowledgement writer is still open, reaps it and joins every helper goroutine. The held frame is
// consumed under the state lock, so a second Kill, an Ack and a CloseAck find nothing to act on. It returns
// ErrMigrationCrashState and signals nothing when no frame is held or an abort already claimed the stop,
// ErrMigrationCrashTimedOut when the lifetime lease had ended, by its callback or by its armed deadline, and
// ErrMigrationCrashEnded when the child's wait had already returned. It succeeds only when the signal was delivered
// and the confirmed wait status is a SIGKILL termination; otherwise the signal, the status and every teardown error
// are returned together.
func (c *MigrationCrashChild) Kill() (MigrationCrashResult, error) {
	c.mu.Lock()
	switch {
	case c.reaped:
		c.mu.Unlock()
		return c.result, fmt.Errorf("%w: the child was already reaped", ErrMigrationCrashState)
	case !c.held:
		c.mu.Unlock()
		return MigrationCrashResult{}, fmt.Errorf("%w: no frame is held, so there is no checkpoint to crash at", ErrMigrationCrashState)
	}
	c.held = false
	if !time.Now().Before(c.leaseEnd) {
		// The armed deadline passed before its callback ran: the lease ended, claimed through the callback's own
		// transition so that the callback, when it runs later, finds the expiry taken.
		c.expireLocked()
	}
	switch {
	case c.timedOut:
		c.mu.Unlock()
		res, err := c.reap(false)
		return res, errors.Join(ErrMigrationCrashTimedOut, err)
	case c.stopping:
		c.mu.Unlock()
		return MigrationCrashResult{}, fmt.Errorf("%w: an abort already claimed the child's stop", ErrMigrationCrashState)
	case c.waitReturned:
		c.mu.Unlock()
		res, err := c.reap(false)
		return res, errors.Join(fmt.Errorf("%w: the child's wait returned before the kill", ErrMigrationCrashEnded), err)
	}
	c.stopping, c.killClaimed = true, true
	sigErr := c.signal()
	c.deliberate = sigErr == nil
	c.mu.Unlock()
	// The acknowledgement writer stays open until the reap confirms the exit; an unconfirmed exit returns the
	// incomplete teardown with no status.
	res, err := c.reap(false)
	var errs []error
	if sigErr != nil {
		errs = append(errs, fmt.Errorf("%w: SIGKILL to child %d: %w", ErrMigrationCrashSignal, c.pid, sigErr))
	}
	errs = append(errs, err)
	if res.StatusKnown && !res.KilledBySIGKILL() {
		errs = append(errs, fmt.Errorf("%w: wait status %#x (exited=%t code=%d signaled=%t)", ErrMigrationCrashSignal, uint32(res.Status), res.Status.Exited(), res.Status.ExitStatus(), res.Status.Signaled()))
	}
	return res, errors.Join(errs...)
}

// Finish acknowledges every frame until the child closes its frame pipe, waiting at most wait for each, and reaps
// the child.
func (c *MigrationCrashChild) Finish(ctx context.Context, wait time.Duration) (MigrationCrashResult, error) {
	for {
		_, err := c.Next(ctx, wait)
		if errors.Is(err, ErrMigrationCrashEnded) {
			break
		}
		if err != nil {
			res, abortErr := c.Abort()
			return res, errors.Join(err, abortErr)
		}
		if err := c.Ack(); err != nil {
			res, abortErr := c.Abort()
			return res, errors.Join(err, abortErr)
		}
	}
	return c.Reap(ctx)
}

// Reap waits for a child that ends by itself, bounded by ctx; on expiry it aborts the child and returns
// ErrMigrationCrashDeadline. A child the lifetime limit ended returns ErrMigrationCrashTimedOut.
func (c *MigrationCrashChild) Reap(ctx context.Context) (MigrationCrashResult, error) {
	select {
	case <-c.waited:
	case <-ctx.Done():
		res, err := c.Abort()
		return res, errors.Join(fmt.Errorf("%w: child %d did not exit: %w", ErrMigrationCrashDeadline, c.pid, ctx.Err()), err)
	}
	res, err := c.reap(false)
	if res.TimedOut {
		err = errors.Join(ErrMigrationCrashTimedOut, err)
	}
	return res, err
}

// Abort is cleanup, never a crash row: it ends the child if it still runs, whatever its state, reaps it and joins
// every helper goroutine. It is idempotent once the result is complete; until then its error reports the incomplete
// teardown and a later Abort or Close retries what is still outstanding.
func (c *MigrationCrashChild) Abort() (MigrationCrashResult, error) {
	return c.abort(false)
}

// abort is Abort; final releases every descriptor even when the exit cannot be confirmed.
func (c *MigrationCrashChild) abort(final bool) (MigrationCrashResult, error) {
	c.mu.Lock()
	if !c.reaped && !c.waitReturned {
		c.stopping = true
		c.signalLocked("abort")
	}
	c.mu.Unlock()
	return c.reap(final)
}

// Close aborts the child and returns only the teardown error, so that a row can defer it on every path.
func (c *MigrationCrashChild) Close() error {
	_, err := c.Abort()
	return err
}

// reap runs one teardown while it holds the reap slot. Every wait is bounded. A final caller that finds the slot held
// past its bound leaves its final close to the slot's holder.
func (c *MigrationCrashChild) reap(final bool) (MigrationCrashResult, error) {
	if err := c.enterReap(final); err != nil {
		return c.partial(), err
	}
	res, err := c.reapOwned(final)
	return c.leaveReap(res, err, final)
}

// enterReap takes the reap slot within its bound. A final caller that still cannot take it records the final close
// under c.mu, the lock under which the holder checks for it before it gives the slot up, so that the request cannot
// fall between that check and the release.
func (c *MigrationCrashChild) enterReap(final bool) error {
	timer := time.NewTimer(c.bounds.slot)
	defer timer.Stop()
	select {
	case c.reapSlot <- struct{}{}:
		return nil
	case <-timer.C:
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case c.reapSlot <- struct{}{}:
		return nil
	default:
	}
	if !final {
		return fmt.Errorf("%w: child %d", errMigrationCrashSlotBusy, c.pid)
	}
	c.finalRequested = true
	return fmt.Errorf("%w: child %d; that teardown now owns the final close of the wait and every remaining descriptor and join", errMigrationCrashSlotBusy, c.pid)
}

// leaveReap gives the reap slot up. A final close requested while the slot was held is performed first, and the
// check and the release happen under one hold of c.mu.
func (c *MigrationCrashChild) leaveReap(res MigrationCrashResult, err error, final bool) (MigrationCrashResult, error) {
	for {
		c.mu.Lock()
		if final || c.reaped || !c.finalRequested {
			<-c.reapSlot
			c.mu.Unlock()
			return res, err
		}
		c.mu.Unlock()
		final = true
		var finalErr error
		res, finalErr = c.reapOwned(true)
		err = errors.Join(err, finalErr)
	}
}

// reapOwned waits for the child's wait, then closes the harness ends and joins what is still outstanding. While the
// wait has not returned, or returned without a terminal status, a non-final teardown touches nothing: the
// acknowledgement writer stays open, so a held child is never released by a closed channel. A final teardown releases
// every descriptor and joins within its bounds, still without a status. Only a confirmed status with every join
// complete is cached; anything else is an incomplete result without a status.
func (c *MigrationCrashChild) reapOwned(final bool) (MigrationCrashResult, error) {
	c.mu.Lock()
	if c.reaped {
		defer c.mu.Unlock()
		return c.result, c.reapErr
	}
	c.mu.Unlock()

	var errs []error
	if !waitClosed(c.waited, c.bounds.reap) {
		// Only a child that a deliberate kill did not reach can still run here; it is ended as cleanup.
		c.mu.Lock()
		c.stopping = true
		c.signalLocked("teardown")
		c.mu.Unlock()
		if !waitClosed(c.waited, c.bounds.reap) {
			errs = append(errs, fmt.Errorf("%w: child %d exit not confirmed within %s; its wait is still outstanding", ErrMigrationCrashTeardown, c.pid, 2*c.bounds.reap))
			if final {
				errs = append(errs, c.releaseEnds()...)
			}
			return c.partial(), c.withSignalErrs(errs)
		}
	}

	c.mu.Lock()
	known, waitErr := c.statusKnown, c.waitErr
	c.mu.Unlock()
	if !known {
		errs = append(errs, fmt.Errorf("%w: the wait for child %d returned without a terminal status: %w", ErrMigrationCrashTeardown, c.pid, waitErr))
		if !final {
			return c.partial(), c.withSignalErrs(errs)
		}
	} else if _, exited := errors.AsType[*exec.ExitError](waitErr); waitErr != nil && !exited {
		errs = append(errs, fmt.Errorf("%w: wait child %d: %w", ErrMigrationCrashTeardown, c.pid, waitErr))
	}
	errs = append(errs, c.releaseEnds()...)
	complete := c.limitJoined && c.frameJoined && c.stdout.joined && c.stderr.joined

	c.mu.Lock()
	defer c.mu.Unlock()
	errs = append(errs, c.signalErrs...)
	err := errors.Join(errs...)
	res := MigrationCrashResult{PID: c.pid, Frames: slices.Clone(c.seen)}
	if !complete {
		return res, err
	}
	if known {
		res = MigrationCrashResult{
			PID:             c.pid,
			Status:          c.status,
			StatusKnown:     true,
			Stdout:          c.stdout.out.data,
			Stderr:          c.stderr.out.data,
			StdoutTruncated: c.stdout.out.truncated,
			StderrTruncated: c.stderr.out.truncated,
			StdoutHeld:      c.stdout.out.held,
			StderrHeld:      c.stderr.out.held,
			TimedOut:        c.timedOut,
			Deliberate:      c.deliberate && !c.timedOut,
			Frames:          slices.Clone(c.seen),
		}
	}
	c.reaped, c.held, c.result, c.reapErr = true, false, res, err
	return res, err
}

// partial is the result of an incomplete teardown: the process number and the frames, with no status.
func (c *MigrationCrashChild) partial() MigrationCrashResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	return MigrationCrashResult{PID: c.pid, Frames: slices.Clone(c.seen)}
}

// withSignalErrs joins errs with the signals the harness could not deliver.
func (c *MigrationCrashChild) withSignalErrs(errs []error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return errors.Join(append(errs, c.signalErrs...)...)
}

// waitClosed reports whether ch was closed within bound.
func waitClosed(ch <-chan struct{}, bound time.Duration) bool {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	}
}

// joinLimit stops the lifetime timer and, when its callback already began, waits for that callback to return. Stop
// alone is not a join. The caller holds the reap slot.
func (c *MigrationCrashChild) joinLimit() error {
	if c.limitJoined {
		return nil
	}
	if !c.limit.Stop() && !waitClosed(c.limitDone, c.bounds.join) {
		return fmt.Errorf("%w: lifetime timer of child %d not joined within %s", errMigrationCrashJoinPending, c.pid, c.bounds.join)
	}
	c.limitJoined = true
	return nil
}

// releaseEnds closes the acknowledgement writer and the frame reader, ends the frame reader's hand-over, and joins the
// timer, the frame reader and each capture that is not joined yet, each within its bound. Each capture closes its
// read end on every path. A completed join is never repeated and a closed descriptor stays closed; an outstanding
// join is retried by a later call. A failure to close an end, or a capture's own failure, is permanent and reported
// by every later call; a pending join is reported only until it completes. The caller holds the reap slot.
func (c *MigrationCrashChild) releaseEnds() []error {
	c.releaseOnce.Do(func() { close(c.release) })
	for _, end := range []struct {
		name string
		err  error
	}{{"acknowledgement writer", ignoreClosed(c.ackW.Close())}, {"frame reader", ignoreClosed(c.frameR.Close())}} {
		if end.err != nil {
			c.endFailures = append(c.endFailures, fmt.Errorf("%w: close the %s of child %d: %w", ErrMigrationCrashTeardown, end.name, c.pid, end.err))
		}
	}
	errs := append(slices.Clone(c.endFailures), c.joinLimit())
	if !c.frameJoined {
		if waitClosed(c.readerDone, c.bounds.join) {
			c.frameJoined = true
		} else {
			errs = append(errs, fmt.Errorf("%w: frame reader of child %d not joined within %s", errMigrationCrashJoinPending, c.pid, c.bounds.join))
		}
	}
	errs = append(errs, c.stdout.finish("stdout", c.bounds), c.stderr.finish("stderr", c.bounds))
	return errs
}

func ignoreClosed(err error) error {
	if errors.Is(err, os.ErrClosed) {
		return nil
	}
	return err
}

// migrationCrashStream is what a joined capture kept.
type migrationCrashStream struct {
	data      []byte
	truncated bool
	held      bool
}

// migrationCrashCapture keeps the first MigrationCrashStreamLimit bytes of a stream and discards the rest.
type migrationCrashCapture struct {
	r         *os.File
	mu        sync.Mutex
	buf       bytes.Buffer
	truncated bool
	endErr    error
	done      chan struct{}

	// The holder of the child's reap slot alone touches these.
	drainArmed bool
	joined     bool
	out        migrationCrashStream
	// failed are the capture's permanent failures: an unbounded drain, a read end that could not be closed, a reader
	// that ended only when its read end was closed, and a read error.
	failed []error
}

func newMigrationCrashCapture(r *os.File) *migrationCrashCapture {
	c := &migrationCrashCapture{r: r, done: make(chan struct{})}
	go func() {
		defer close(c.done)
		chunk := make([]byte, 32<<10)
		for {
			n, err := r.Read(chunk)
			c.mu.Lock()
			if n > 0 {
				keep := min(n, MigrationCrashStreamLimit-c.buf.Len())
				c.buf.Write(chunk[:keep])
				if keep < n {
					c.truncated = true
				}
			}
			if err != nil {
				c.endErr = err
			}
			c.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return c
}

// finish bounds the drain of the stream at b.drain from its first call, joins the reader and records what was kept.
// The read end is closed on every path: a drain deadline that cannot be set closes it at once, and a reader still
// not done at its bound is ended by the close and joined once more. Closing is not joining: a reader that is still
// not done leaves the capture unjoined, and a later call joins it again within b.join. Once joined it is never
// joined again. A drain that ended at its deadline reports held: a descendant still held the writer. The capture's
// permanent failures are returned by every call, the pending join only by the calls that did not complete it.
func (c *migrationCrashCapture) finish(name string, b migrationCrashBounds) error {
	if c.joined {
		return errors.Join(c.failed...)
	}
	bound := b.join
	if !c.drainArmed {
		c.drainArmed = true
		bound = b.drain + b.join
		if err := c.r.SetReadDeadline(time.Now().Add(b.drain)); err != nil && !errors.Is(err, os.ErrClosed) {
			c.failed = append(c.failed, fmt.Errorf("%w: bound the %s drain: %w", ErrMigrationCrashTeardown, name, err))
			c.closeRead(name)
		}
	}
	if !waitClosed(c.done, bound) {
		c.closeRead(name)
		if !waitClosed(c.done, b.join) {
			return errors.Join(append(slices.Clone(c.failed), fmt.Errorf("%w: %s capture reader not joined within its bound, nor after its read end was closed", errMigrationCrashJoinPending, name))...)
		}
		c.failed = append(c.failed, fmt.Errorf("%w: %s capture reader ended only when its read end was closed", ErrMigrationCrashTeardown, name))
	}
	c.closeRead(name)
	c.mu.Lock()
	defer c.mu.Unlock()
	held := errors.Is(c.endErr, os.ErrDeadlineExceeded)
	if c.endErr != nil && !held && !errors.Is(c.endErr, io.EOF) && !errors.Is(c.endErr, os.ErrClosed) {
		c.failed = append(c.failed, fmt.Errorf("%w: %s capture read: %w", ErrMigrationCrashTeardown, name, c.endErr))
	}
	c.out = migrationCrashStream{data: bytes.Clone(c.buf.Bytes()), truncated: c.truncated, held: held}
	c.joined = true
	return errors.Join(c.failed...)
}

// closeRead closes the capture's read end; a failure other than an end already closed is permanent.
func (c *migrationCrashCapture) closeRead(name string) {
	if err := ignoreClosed(c.r.Close()); err != nil {
		c.failed = append(c.failed, fmt.Errorf("%w: close the %s capture: %w", ErrMigrationCrashTeardown, name, err))
	}
}

// MigrationCrashChannel is the crash child's end of the harness pipes.
type MigrationCrashChannel struct {
	mu     sync.Mutex
	frames *os.File
	acks   *os.File
}

// OpenMigrationCrashChannel takes the frame and acknowledgement descriptors a crash child inherits, checks that they
// are a write-only and a read-only pipe, and marks both close-on-exec so that no process the migration launches,
// such as a detached supervisor, holds them.
func OpenMigrationCrashChannel() (*MigrationCrashChannel, error) {
	check := func(fd, mode int, name string) (*os.File, error) {
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil {
			return nil, fmt.Errorf("%s descriptor %d: %w", name, fd, err)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFIFO {
			return nil, fmt.Errorf("%s descriptor %d is not a pipe", name, fd)
		}
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
		if err != nil {
			return nil, fmt.Errorf("%s descriptor %d flags: %w", name, fd, err)
		}
		if flags&unix.O_ACCMODE != mode {
			return nil, fmt.Errorf("%s descriptor %d has access mode %#o, want %#o", name, fd, flags&unix.O_ACCMODE, mode)
		}
		syscall.CloseOnExec(fd)
		return os.NewFile(uintptr(fd), name), nil
	}
	frames, err := check(MigrationCrashFrameFD, unix.O_WRONLY, "migration crash frame")
	if err != nil {
		return nil, err
	}
	acks, err := check(MigrationCrashAckFD, unix.O_RDONLY, "migration crash acknowledgement")
	if err != nil {
		return nil, errors.Join(err, frames.Close())
	}
	return &MigrationCrashChannel{frames: frames, acks: acks}, nil
}

// Report writes f as one frame line and blocks until the harness acknowledges it. If the frame cannot be written or
// the acknowledgement is not exactly one acknowledgement byte, the process exits at once with
// MigrationCrashLostStatus, before the engine can perform another effect.
func (ch *MigrationCrashChannel) Report(f MigrationCrashFrame) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	line, err := json.Marshal(f)
	if err != nil || len(line)+1 > MigrationCrashFrameLimit {
		syscall.Exit(MigrationCrashLostStatus)
	}
	if _, err := ch.frames.Write(append(line, '\n')); err != nil {
		syscall.Exit(MigrationCrashLostStatus)
	}
	var ack [1]byte
	if _, err := io.ReadFull(ch.acks, ack[:]); err != nil || ack[0] != migrationCrashAck {
		syscall.Exit(MigrationCrashLostStatus)
	}
}

// WriteRaw writes b on the frame pipe unchanged. It exists for the harness's own tests of malformed input.
func (ch *MigrationCrashChannel) WriteRaw(b []byte) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	_, err := ch.frames.Write(b)
	return err
}

// Close closes both of the child's ends.
func (ch *MigrationCrashChannel) Close() error {
	return errors.Join(ignoreClosed(ch.frames.Close()), ignoreClosed(ch.acks.Close()))
}

// ProcStartToken reads the start token of a process from /proc: its number and its start time in clock ticks since
// boot. An absent process returns an error that matches fs.ErrNotExist.
func ProcStartToken(_ context.Context, pid int) (string, error) {
	_, _, token, err := readProcStatStartToken(pid)
	return token, err
}

// ProcLiveStartToken is ProcStartToken for a process that must be running: a zombie, which has exited and waits to be
// reaped, returns an error that matches fs.ErrNotExist as an absent process does.
func ProcLiveStartToken(_ context.Context, pid int) (string, error) {
	state, _, token, err := readProcStatStartToken(pid)
	if err != nil {
		return "", err
	}
	if state == "Z" || state == "X" {
		return "", fmt.Errorf("process %d has exited (state %s): %w", pid, state, fs.ErrNotExist)
	}
	return token, nil
}

// ContainmentUnprovenMarker is the one line a test binary writes on standard error when the cleanup of a real
// containment ended unproven. The binary exits at once after it with a non-zero status, so that no further test runs
// in that process. A run that shows the line has no verdict: it is neither green nor red, and the boundary it ran in is
// destroyed and verified empty before another run starts there.
const ContainmentUnprovenMarker = "gatewaytest: NO VERDICT: real containment cleanup unproven; the test binary stops and its run boundary must be destroyed"

// containmentUnprovenStatus is the exit status that follows ContainmentUnprovenMarker.
const containmentUnprovenStatus = 86

// StopUnlessContainmentProven stops the test binary at once, with ContainmentUnprovenMarker on standard error and a
// non-zero exit, unless report proves that the containment ended with no child left. A row that ran real processes
// in a containment calls it as soon as WithContainment returned, before any assertion can end the row. It does not
// return when it stops the binary.
func StopUnlessContainmentProven(report ContainmentReport, err error) {
	stopUnlessContainmentProven(report, err, os.Stderr, os.Exit)
}

// stopUnlessContainmentProven is StopUnlessContainmentProven with its standard error and its exit supplied.
func stopUnlessContainmentProven(report ContainmentReport, err error, stderr io.Writer, exit func(int)) {
	if report.Proven {
		return
	}
	_, _ = fmt.Fprintf(stderr, "gatewaytest: containment report %+v, error: %v\n%s\n", report, err, ContainmentUnprovenMarker)
	exit(containmentUnprovenStatus)
}
