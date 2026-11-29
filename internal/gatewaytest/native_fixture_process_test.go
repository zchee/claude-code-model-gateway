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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"
	"unsafe"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

const (
	// nativeRowLimit bounds every controller step and barrier of a row that ends on its own.
	nativeRowLimit = 25 * time.Second
	// nativeHangAlarm is the hang role's own alarm, measured from its entry, which follows the owner's start time.
	nativeHangAlarm = 20 * time.Second
	// nativeAlarmMargin is the scheduling margin the liveness check keeps before the hang role's alarm.
	nativeAlarmMargin = time.Second
	// nativeHangLimit outlasts the hang role's own alarm by a ten second margin.
	nativeHangLimit = 30 * time.Second
	// nativeAbandonLimit bounds the owner's wait for a child to end after the row's connections closed.
	nativeAbandonLimit = 10 * time.Second
	// nativeCooperativeReserve outlasts a stand-in prepared with a grandchild: its hard alarm ends it 15 seconds
	// after its entry, after its own bounded reap of the grandchild, and the owner adds five seconds.
	nativeCooperativeReserve = 20 * time.Second
	// nativeRecheck is the fresh read an owner makes after a barrier timed out, so a ready end of stream is used.
	nativeRecheck = 250 * time.Millisecond
	// nativeCaptureLimit bounds every read of a capture; every expected capture is shorter.
	nativeCaptureLimit = 64
)

const (
	nativeStdoutMarker = "mgwf stdout\n"
	nativeStderrMarker = "mgwf stderr\n"
	nativeVersionLine  = "1.2.4\n"
)

// nativeEnvironment is the exact environment the detached role compares against.
var nativeEnvironment = []string{"SDTT_PLAIN=1", "SDTT_EMPTY=", "SDTT_EQUALS=a=b=c", "SDTT_SPACE=two words"}

type nativeHarness struct {
	env      Environment
	stage    string   // Private directory the accessor stages into.
	work     string   // Directory for the files and working directories the row creates.
	held     *os.Root // The stage directory, held from before any trial exists.
	workRoot *os.Root // The work directory, held from before any file is created in it.
}

// newNativeHarness gives a row a guarded environment that locates the job's image. A missing image is an
// infrastructure failure of the tier, never a skip.
func newNativeHarness(t *testing.T) nativeHarness {
	t.Helper()
	image := os.Getenv(NativeImageKey)
	if image == "" || nativeFixtureIdentity == "" {
		t.Fatalf("infrastructure: the native fixture image or its linked identity is missing; run the process tier through make")
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := nativeHarness{env: NewEnv(home, nil, nil, map[string]string{NativeImageKey: image}), stage: filepath.Join(home, "stage"), work: filepath.Join(home, "work")}
	for _, dir := range []string{h.stage, h.work} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if h.held, err = os.OpenRoot(h.stage); err != nil {
		t.Fatal(err)
	}
	if h.workRoot, err = os.OpenRoot(h.work); err != nil {
		t.Fatal(err)
	}
	for _, root := range []*os.Root{h.held, h.workRoot} {
		t.Cleanup(func() {
			if err := root.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	return h
}

func linkedNativeIdentity(t *testing.T) nativeIdentity {
	t.Helper()
	id, err := parseNativeIdentity(nativeFixtureIdentity)
	if err != nil {
		t.Fatalf("infrastructure: %v", err)
	}
	return id
}

func formatNativeIdentity(id nativeIdentity) string {
	return hex.EncodeToString(id.tag[:]) + ":" + hex.EncodeToString(id.digest[:]) + ":" + strconv.FormatUint(id.dev, 10) + ":" + strconv.FormatUint(id.ino, 10)
}

// buildBytes returns the build image's bytes as the accessor verified them on its own descriptor against the
// linked identity; the locator is never reopened by name.
func (h nativeHarness) buildBytes(t *testing.T) []byte {
	t.Helper()
	_, image, data, err := openNativeBuildImage(h.env, linkedNativeIdentity(t))
	if err != nil {
		t.Fatalf("fixture error: the build image does not verify: %v", err)
	}
	if err := image.Close(); err != nil {
		t.Fatal(err)
	}
	return data
}

// prepare stages role and requires that the trial closes without error when the row ends.
func (h nativeHarness) prepare(t *testing.T, role NativeRole, withGrandchild bool) (*NativeTrial, string) {
	t.Helper()
	trial, path := h.prepareTrial(t, role, withGrandchild)
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("trial Close: %v", err)
		}
	})
	return trial, path
}

// prepareKeeping stages role for a row that replaces or changes a trial entry: the contract fixes what Close
// preserves, not which error it reports, so Close's result is only logged.
func (h nativeHarness) prepareKeeping(t *testing.T, role NativeRole) (*NativeTrial, string) {
	t.Helper()
	trial, path := h.prepareTrial(t, role, false)
	t.Cleanup(func() { logClose(t, trial) })
	return trial, path
}

func (h nativeHarness) prepareTrial(t *testing.T, role NativeRole, withGrandchild bool) (*NativeTrial, string) {
	t.Helper()
	trial, err := PrepareNativeFixture(h.env, h.stage, role, withGrandchild)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeFixture(%q): %v", rune(role), err)
	}
	path, err := trial.VerifiedPath()
	if err != nil {
		logClose(t, trial)
		t.Fatalf("fixture error: VerifiedPath of a fresh trial: %v", err)
	}
	return trial, path
}

func logClose(t *testing.T, trial *NativeTrial) {
	t.Helper()
	if err := trial.Close(); err != nil {
		t.Logf("trial Close: %v", err)
	}
}

// closeAtCleanup closes a file the row opened when the row ends, unless the row closed it already. The error is
// redacted: a staged image's name carries a capability.
func closeAtCleanup(t *testing.T, f *os.File) {
	t.Helper()
	t.Cleanup(func() {
		if err := f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(redact(err))
		}
	})
}

// create makes a new regular file in the held work directory and keeps the descriptor it was created with, after
// checking that the directory entry is that file.
func (h nativeHarness) create(t *testing.T, name string, flag int) *os.File {
	t.Helper()
	f, err := h.workRoot.OpenFile(name, flag|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("fixture error: create %s: %v", name, err)
	}
	closeAtCleanup(t, f)
	held, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	named, err := h.workRoot.Lstat(name)
	if err != nil {
		t.Fatal(err)
	}
	if !held.Mode().IsRegular() || !os.SameFile(held, named) || held.Size() != 0 {
		t.Fatalf("fixture error: %s is not the empty regular file the row created", name)
	}
	return f
}

// capture creates an output destination the row hands to a fixture. Its descriptor is opened for reading too, so
// the row reads it back through the same open file and never reopens the name.
func (h nativeHarness) capture(t *testing.T, name string) *os.File {
	t.Helper()
	return h.create(t, name, os.O_RDWR|os.O_APPEND)
}

// readHeld reads a capture from offset zero without moving a file offset a live child may share, bounded by the
// capture limit plus one byte.
func readHeld(t *testing.T, f *os.File) string {
	t.Helper()
	data, err := io.ReadAll(io.NewSectionReader(f, 0, nativeCaptureLimit+1))
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	if len(data) > nativeCaptureLimit {
		t.Errorf("capture holds more than %d bytes", nativeCaptureLimit)
	}
	return string(data)
}

// nativeChild is the single owner of one fixture process a row started. Only it signals the process, through its
// process handle, and only before its one consuming wait.
type nativeChild struct {
	cmd     *exec.Cmd
	start   time.Time     // Taken immediately before Start.
	exited  *os.File      // Read end of a pipe whose write ends only the child and its descendants hold.
	reserve time.Duration // The time after start before which the owner never signals the child.
	release func() error  // Closes the cooperative control connections; nil for every other child.
	waited  bool          // Set before the one consuming wait, whatever that wait returns.
}

// startNativeChild starts cmd and registers its owner at once. With barrier the child also inherits the write end
// of a pipe whose end of stream shows that the child and any descendant still holding it have exited.
func startNativeChild(t *testing.T, cmd *exec.Cmd, barrier bool, reserve time.Duration) *nativeChild {
	t.Helper()
	c := &nativeChild{cmd: cmd, reserve: reserve}
	var write *os.File
	if barrier {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		c.exited, write = r, w
		cmd.ExtraFiles = append(cmd.ExtraFiles, w)
	}
	c.start = time.Now()
	err := cmd.Start()
	if write != nil {
		if closeErr := write.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	}
	if err != nil {
		if c.exited != nil {
			_ = c.exited.Close()
		}
		t.Fatalf("fixture error: start fixture (a launch needs executable temporary storage): %v", redact(err)) // A start error names the staged path.
	}
	t.Cleanup(func() { c.abandon(t) })
	return c
}

// await reads end until its end of stream, never giving up before the owner's reserve. After a timeout it reads
// once more with a fresh short deadline, so an end of stream that is ready is used rather than signalled over.
func (c *nativeChild) await(end nativeStream, deadline time.Time) error {
	if end == nil {
		return errors.New("no end-of-stream barrier")
	}
	if floor := c.start.Add(c.reserve); deadline.Before(floor) {
		deadline = floor
	}
	err := nativeAwaitEnd(end, deadline)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		err = nativeAwaitEnd(end, time.Now().Add(nativeRecheck))
	}
	return err
}

// finish observes the child's end through its exit barrier, or through end when the child has none, and then
// consumes its wait status. A barrier that fails is followed by a kill through the handle before the wait.
func (c *nativeChild) finish(t *testing.T, end nativeStream, deadline time.Time) *os.ProcessState {
	t.Helper()
	if c.waited {
		t.Fatalf("fixture owner: the one consuming wait was already attempted")
	}
	if c.exited != nil {
		end = c.exited
	}
	if err := c.await(end, deadline); err != nil {
		c.escalate(t, end, err)
	}
	return c.consume(t)
}

// abandon ends a child the row did not finish. The row's connections were closed by cleanups registered after
// this one, so a cooperating child is already ending; the owner waits for its barrier within the abandonment
// limit and its reserve, and kills it only when that fails or when it has no barrier.
func (c *nativeChild) abandon(t *testing.T) {
	if !c.waited {
		if c.exited == nil {
			t.Logf("fixture owner: the child has no exit barrier; its owner ends it before the one wait")
			c.kill(t)
		} else if err := c.await(c.exited, time.Now().Add(nativeAbandonLimit)); err != nil {
			c.escalate(t, c.exited, err)
		}
		c.consume(t)
	}
	if c.exited != nil {
		if err := c.exited.Close(); err != nil {
			t.Error(err)
		}
		c.exited = nil
	}
}

// escalate follows a failed barrier. An ordinary child is killed at once. A cooperative stand-in may still be
// reaping its grandchild, which nothing else can reap once the stand-in is dead, so a barrier that failed early (a
// byte, a deadline that could not be set) is recorded as a containment failure, the control connections are
// closed, the reserve is allowed to elapse, and the barrier is read again; only a stand-in that still has not
// ended is killed.
func (c *nativeChild) escalate(t *testing.T, end nativeStream, err error) {
	t.Helper()
	if c.reserve == 0 {
		t.Errorf("fixture did not end by its deadline (%v); its owner ends it", err)
		c.kill(t)
		return
	}
	t.Errorf("containment failure: the stand-in's exit barrier failed (%v); its owner closes the control connections and waits out its reserve of %v before any signal", err, c.reserve)
	if c.release != nil {
		if err := c.release(); err != nil {
			t.Errorf("close the cooperative control connections: %v", err)
		}
	}
	time.Sleep(time.Until(c.start.Add(c.reserve)))
	recheck := errors.New("no exit barrier")
	if end != nil {
		recheck = nativeAwaitEnd(end, time.Now().Add(nativeRecheck))
	}
	if recheck == nil {
		return // It ended within its reserve; the one wait consumes its status without a signal.
	}
	t.Errorf("containment failure: the stand-in has not ended after its reserve (%v); its owner ends it", recheck)
	c.kill(t)
}

// kill signals the child through its handle. The reserve is a precondition of the signal on every path: a child
// with a reserve is never signalled before start plus its reserve.
func (c *nativeChild) kill(t *testing.T) {
	t.Helper()
	time.Sleep(time.Until(c.start.Add(c.reserve)))
	if err := c.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("kill owned fixture: %v", err)
	}
}

func (c *nativeChild) consume(t *testing.T) *os.ProcessState {
	t.Helper()
	c.waited = true
	state, err := c.cmd.Process.Wait()
	if err != nil {
		t.Errorf("wait owned fixture: %v", err)
		return nil
	}
	return state
}

// nativeStream is a connection or pipe end that can wait for its end of stream with a deadline.
type nativeStream interface {
	io.Reader
	SetReadDeadline(t time.Time) error
}

// nativeAwaitEnd reads until the end of stream. A connection reset also ends the stream; any byte is a failure.
// A timeout wraps os.ErrDeadlineExceeded.
func nativeAwaitEnd(r nativeStream, deadline time.Time) error {
	if err := r.SetReadDeadline(deadline); err != nil {
		return err
	}
	var buf [1]byte
	n, err := r.Read(buf[:])
	switch {
	case n > 0:
		return fmt.Errorf("unexpected byte %#x before the end of stream", buf[0])
	case errors.Is(err, io.EOF), errors.Is(err, syscall.ECONNRESET):
		return nil
	case err == nil:
		return errors.New("empty read without end of stream")
	default:
		return err
	}
}

type nativeOutcome struct {
	Exited bool
	Code   int
	Signal string
}

func outcomeOf(state *os.ProcessState) nativeOutcome {
	if state == nil {
		return nativeOutcome{Code: -1, Signal: "no wait status"}
	}
	status, ok := state.Sys().(syscall.WaitStatus)
	switch {
	case !ok:
		return nativeOutcome{Code: -1}
	case status.Signaled():
		return nativeOutcome{Code: -1, Signal: status.Signal().String()}
	default:
		return nativeOutcome{Exited: status.Exited(), Code: status.ExitStatus()}
	}
}

func exitedWith(code int) nativeOutcome { return nativeOutcome{Exited: true, Code: code} }

func descriptorOf(t *testing.T, fd uint32, f *os.File, access uint8, appendMode bool) NativeDescriptor {
	t.Helper()
	id, err := fileIdentity(f)
	if err != nil {
		t.Fatal(err)
	}
	return NativeDescriptor{FD: fd, Mode: id.mode & (syscall.S_IFMT | 0o7777), Dev: id.dev, Ino: id.ino, Rdev: id.rdev, Access: access, Append: appendMode}
}

// The Darwin proc_info system call lists a process's open descriptors. The numbers are those of <sys/syscall.h>,
// <sys/proc_info.h> and xnu's proc_info_private.h; the golang.org/x/sys module has no wrapper for the call.
const (
	darwinSysProcInfo  = 336 // SYS_proc_info.
	darwinCallPIDInfo  = 2   // PROC_INFO_CALL_PIDINFO.
	darwinListFDs      = 1   // PROC_PIDLISTFDS.
	darwinFDInfoLength = 8   // sizeof(struct proc_fdinfo): an int32 descriptor and a uint32 type.
)

// darwinOpenSlots returns every open descriptor of this process from one complete kernel list. The kernel copies
// at most the buffer's capacity, so a list that fills its buffer may be truncated and is fetched again larger.
func darwinOpenSlots() ([]int, error) {
	pid := uintptr(os.Getpid())
	estimate, _, errno := syscall.Syscall6(darwinSysProcInfo, darwinCallPIDInfo, pid, darwinListFDs, 0, 0, 0)
	if errno != 0 {
		return nil, fmt.Errorf("size the descriptor list: %w", errno)
	}
	capacity := int(estimate)/darwinFDInfoLength + 64
	for range 4 {
		buf := make([]byte, capacity*darwinFDInfoLength)
		n, _, errno := syscall.Syscall6(darwinSysProcInfo, darwinCallPIDInfo, pid, darwinListFDs, 0, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
		if errno != 0 {
			return nil, fmt.Errorf("list descriptors: %w", errno)
		}
		if int(n) > len(buf) || int(n)%darwinFDInfoLength != 0 {
			return nil, fmt.Errorf("malformed descriptor list of %d bytes", n)
		}
		if int(n) == len(buf) {
			capacity *= 2
			continue
		}
		slots := make([]int, 0, int(n)/darwinFDInfoLength)
		for rec := buf[:n]; len(rec) > 0; rec = rec[darwinFDInfoLength:] {
			slots = append(slots, int(int32(binary.NativeEndian.Uint32(rec))))
		}
		return slots, nil
	}
	return nil, errors.New("the descriptor list stayed truncated")
}

// linuxOpenSlots returns every open descriptor of this process from procfs, and the descriptor of the listing
// itself, which the caller excludes.
func linuxOpenSlots() ([]int, int, error) {
	fd, err := unix.Open("/proc/self/fd", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, -1, err
	}
	dir := os.NewFile(uintptr(fd), "/proc/self/fd")
	names, err := dir.Readdirnames(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, -1, err
	}
	slots := make([]int, 0, len(names))
	for _, name := range names {
		slot, err := strconv.Atoi(name)
		if err != nil || slot < 0 || strconv.Itoa(slot) != name {
			return nil, -1, fmt.Errorf("unexpected descriptor entry %q", name)
		}
		slots = append(slots, slot)
	}
	return slots, fd, nil
}

// nativeMaxReportSlots is the most descriptor records one REPORT carries: its 4096-byte payload holds the 57-byte
// fixed part and 34 bytes per record.
const nativeMaxReportSlots = (4096 - 57) / 34

// nativeAmbient is a descriptor this test process holds without close-on-exec outside the child's destination
// slots, so the child inherits it at the same number. Only its number and what fstat measured are known: its
// contents are never read, and it is never wrapped in an owning file, flagged or closed.
type nativeAmbient struct {
	FD       uint32
	Type     uint32 // The S_IFMT bits.
	Dev, Ino uint64
}

// nativeAmbientSample takes one complete kernel inventory of this process, uses the row's passed files as a
// positive control, and records number, type, device and inode of every remaining descriptor without close-on-exec.
// The enumeration descriptor and the child's destination slots, which the launch replaces, are excluded.
func nativeAmbientSample(passed []*os.File) ([]nativeAmbient, error) {
	var slots []int
	enumeration := -1
	var err error
	switch runtime.GOOS {
	case "linux":
		slots, enumeration, err = linuxOpenSlots()
	case "darwin":
		slots, err = darwinOpenSlots()
	default:
		err = fmt.Errorf("no complete descriptor inventory on %s", runtime.GOOS)
	}
	if err != nil {
		return nil, fmt.Errorf("incomplete inventory: %w", err)
	}
	for i, f := range passed {
		if !slices.Contains(slots, int(f.Fd())) {
			return nil, fmt.Errorf("incomplete inventory: it misses descriptor %d, which the row passes to slot %d", f.Fd(), i)
		}
	}
	var ambient []nativeAmbient
	for _, fd := range slots {
		if fd == enumeration || fd < len(passed) {
			continue
		}
		if uint64(fd) > math.MaxUint32 {
			return nil, fmt.Errorf("unrepresentable inventory: descriptor %d does not fit a report record", fd)
		}
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != nil {
			return nil, fmt.Errorf("unstable inventory: flags of descriptor %d: %w", fd, err)
		}
		if flags&unix.FD_CLOEXEC != 0 {
			continue
		}
		var st syscall.Stat_t
		if err := syscall.Fstat(fd, &st); err != nil {
			return nil, fmt.Errorf("unstable inventory: identity of descriptor %d: %w", fd, err)
		}
		id := statIdentity(&st)
		ambient = append(ambient, nativeAmbient{FD: uint32(fd), Type: id.mode & syscall.S_IFMT, Dev: id.dev, Ino: id.ino})
	}
	slices.SortFunc(ambient, func(a, b nativeAmbient) int { return int(a.FD) - int(b.FD) })
	return ambient, nil
}

// nativeAmbientSlots returns, immediately before a launch, the descriptors the child inherits beyond the files
// passed to slots 0 to len(passed)-1. Two samples must agree. A descriptor the exec-time shuffle could overwrite in
// the child, a sample the report cannot carry, or one above the hard descriptor limit ends the row as a fixture
// error before Start; none of them is ever left out of the expected set.
func nativeAmbientSlots(t *testing.T, passed []*os.File) []nativeAmbient {
	t.Helper()
	first, err := nativeAmbientSample(passed)
	if err == nil {
		var second []nativeAmbient
		if second, err = nativeAmbientSample(passed); err == nil && !gocmp.Equal(first, second) {
			err = errors.New("unstable inventory: two samples differ")
		}
	}
	if err != nil {
		t.Fatalf("fixture error: the descriptors this test process passes on cannot be sampled: %v", err)
	}
	// In the child, before exec, Go's forkExec starts its scratch numbers one above the highest passed
	// descriptor (at least the number of passed files). It may move its error pipe there and one copy of every
	// passed descriptor whose number is below its slot, skipping the pipe's own number at most once, so the
	// numbers next to next+moved may be overwritten in the child.
	next, moved := len(passed), 0
	for i, f := range passed {
		fd := int(f.Fd())
		next = max(next, fd)
		if fd < i {
			moved++
		}
	}
	next++
	for _, a := range first {
		if int(a.FD) >= next && int(a.FD) <= next+moved {
			t.Fatalf("fixture error: launch precondition inconclusive: inherited descriptor %d lies in %d to %d, which the descriptor shuffle at exec may overwrite in the child", a.FD, next, next+moved)
		}
	}
	if n := len(passed) + len(first); n > nativeMaxReportSlots {
		t.Fatalf("fixture error: hosted condition not met: the child would hold %d descriptors, more than the %d reportable slots", n, nativeMaxReportSlots)
	}
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		t.Fatalf("fixture error: the descriptor limit cannot be read: %v", err)
	}
	for _, a := range first {
		if uint64(a.FD) >= uint64(lim.Max) {
			t.Fatalf("fixture error: hosted condition not met: inherited descriptor %d is above the hard descriptor limit %d", a.FD, lim.Max)
		}
	}
	return first
}

// nativeExpectedDescriptors is the exact expected inventory in numeric order: the row's known slots as full records
// and the ambient slots with only the fields the sample measured.
func nativeExpectedDescriptors(known []NativeDescriptor, ambient []nativeAmbient) []NativeDescriptor {
	want := slices.Clone(known)
	for _, a := range ambient {
		want = append(want, NativeDescriptor{FD: a.FD, Mode: a.Type, Dev: a.Dev, Ino: a.Ino})
	}
	slices.SortFunc(want, func(a, b NativeDescriptor) int { return int(a.FD) - int(b.FD) })
	return want
}

// nativeMeasuredView reduces each reported record at an ambient number to number, type, device and inode, the
// fields measured for it; every other record stays whole, so an unexpected or missing slot remains a mismatch.
func nativeMeasuredView(reported []NativeDescriptor, ambient []nativeAmbient) []NativeDescriptor {
	view := make([]NativeDescriptor, 0, len(reported))
	for _, d := range reported {
		if slices.ContainsFunc(ambient, func(a nativeAmbient) bool { return a.FD == d.FD }) {
			d = NativeDescriptor{FD: d.FD, Mode: d.Mode & syscall.S_IFMT, Dev: d.Dev, Ino: d.Ino}
		}
		view = append(view, d)
	}
	return view
}

func TestNativeFixtureDetached(t *testing.T) {
	tests := map[string]struct {
		shared     bool // Standard output and error share one file, the admitted log.
		admit      int  // With separate outputs: 1 admits standard output as the log, 2 standard error, 0 none.
		extra      bool // A read-only file that is not the log is inherited at descriptor 3.
		wantStdout string
		wantStderr string
	}{
		"success: a shared admitted log receives each marker once": {shared: true},
		"success: a non-log extra descriptor is visible":           {shared: true, extra: true},
		"success: disabled markers leave both outputs empty":       {},
		"success: only standard output matches the admitted log":   {admit: 1, wantStdout: nativeStdoutMarker},
		"success: only standard error matches the admitted log":    {admit: 2, wantStderr: nativeStderrMarker},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			trial, path := h.prepare(t, NativeDetached, false)
			var stdout, stderr, admitted *os.File
			if tt.shared {
				log := h.capture(t, "log")
				stdout, stderr, admitted = log, log, log
			} else {
				stdout, stderr = h.capture(t, "stdout"), h.capture(t, "stderr")
				switch tt.admit {
				case 1:
					admitted = stdout
				case 2:
					admitted = stderr
				}
			}
			if err := h.workRoot.Mkdir("cwd", 0o700); err != nil {
				t.Fatal(err)
			}
			cwdInfo, err := h.workRoot.Lstat("cwd")
			if err != nil {
				t.Fatal(err)
			}
			cwdID, ok := identityOf(cwdInfo)
			if !ok || !cwdInfo.IsDir() {
				t.Fatalf("fixture error: the working directory has no identity")
			}
			devNull, err := os.Open(os.DevNull)
			if err != nil {
				t.Fatal(err)
			}
			closeAtCleanup(t, devNull)
			want := []NativeDescriptor{descriptorOf(t, 0, devNull, 0, false), descriptorOf(t, 1, stdout, 2, true), descriptorOf(t, 2, stderr, 2, true)}
			var extra []*os.File
			if tt.extra {
				f := h.create(t, "extra", os.O_RDONLY)
				extra = []*os.File{f}
				want = append(want, descriptorOf(t, 3, f, 0, false))
			}
			sid, err := unix.Getsid(0)
			if err != nil {
				t.Fatal(err)
			}

			// Beyond its destination slots the child inherits every descriptor this process holds without
			// close-on-exec; a hosted runner hands such descriptors to the processes it starts. They are sampled
			// immediately before Start and expected at the same numbers with the same identities.
			ambient := nativeAmbientSlots(t, append([]*os.File{devNull, stdout, stderr}, extra...))
			cmd := &exec.Cmd{Path: path, Args: []string{path, "serve-shim"}, Env: nativeEnvironment, Dir: filepath.Join(h.work, "cwd"), Stdin: devNull, Stdout: stdout, Stderr: stderr, ExtraFiles: extra}
			child := startNativeChild(t, cmd, false, 0)
			deadline := time.Now().Add(nativeRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			peer, err := trial.Accept(ctx, NativeDetached)
			if err != nil {
				// The status is taken after the owner's fallback kill; neither it nor the error proves why the
				// detached role was never authenticated.
				child.kill(t)
				outcome := outcomeOf(child.consume(t))
				t.Fatalf("fixture error: the detached role was never authenticated (Accept: %v; status after the owner's fallback kill: %+v; neither proves a cause). Unconfirmed prerequisites: working Unix peer credentials of controller and fixture (SO_PEERCRED on Linux, LOCAL_PEERPID and LOCAL_PEERCRED on Darwin), a finite, representable soft descriptor limit, no inherited descriptor above it, a descriptor scan within the handshake budget, at most %d reportable slots", err, outcome, nativeMaxReportSlots)
			}
			t.Cleanup(func() { _ = peer.Close() })
			if peer.PID() != cmd.Process.Pid {
				t.Fatalf("peer process %d is not the started child %d", peer.PID(), cmd.Process.Pid)
			}
			var logDev, logIno uint64
			if admitted != nil {
				logID, err := fileIdentity(admitted)
				if err != nil {
					t.Fatal(err)
				}
				logDev, logIno = logID.dev, logID.ino
			}
			if err := peer.AdmitDetached(cmd.Process.Pid, admitted != nil, logDev, logIno); err != nil {
				t.Fatalf("AdmitDetached: %v", err)
			}
			got, err := peer.ReadReport(ctx)
			if err != nil {
				t.Fatalf("ReadReport: %v", err)
			}
			wantReport := NativeReport{
				PID: uint32(cmd.Process.Pid), SID: uint32(sid), PGID: uint32(unix.Getpgrp()),
				CwdDev: cwdID.dev, CwdIno: cwdID.ino,
				Argc: 2, Argv0Matches: true, ArgvTailMatches: true,
				EnvTotal: 4, EnvMatched: 4,
				StdinNull: true, StdinReadable: true, StdinEOF: true,
				Descriptors: nativeExpectedDescriptors(want, ambient),
			}
			got.Descriptors = nativeMeasuredView(got.Descriptors, ambient)
			if diff := gocmp.Diff(wantReport, got); diff != "" {
				t.Errorf("detached report mismatch (-want +got):\n%s", diff)
			}
			if _, err := peer.ReadReady(ctx); err != nil {
				t.Fatalf("ReadReady: %v", err)
			}

			// At READY every authorized marker is written and no other destination received one. The two
			// streams' markers have no promised order.
			atReady := map[*os.File]string{}
			for _, f := range []*os.File{stdout, stderr} {
				atReady[f] = readHeld(t, f)
			}
			if tt.shared {
				if got := atReady[stdout]; got != nativeStdoutMarker+nativeStderrMarker && got != nativeStderrMarker+nativeStdoutMarker {
					t.Errorf("shared log at READY = %q, want each of %q and %q exactly once", got, nativeStdoutMarker, nativeStderrMarker)
				}
			} else {
				if got := atReady[stdout]; got != tt.wantStdout {
					t.Errorf("standard output at READY = %q, want %q", got, tt.wantStdout)
				}
				if got := atReady[stderr]; got != tt.wantStderr {
					t.Errorf("standard error at READY = %q, want %q", got, tt.wantStderr)
				}
			}
			if err := peer.Release(ctx); err != nil {
				t.Fatalf("Release: %v", err)
			}
			if diff := gocmp.Diff(exitedWith(0), outcomeOf(child.finish(t, peer.conn, deadline))); diff != "" {
				t.Errorf("fixture outcome mismatch (-want +got):\n%s", diff)
			}
			for f, before := range atReady {
				if got := readHeld(t, f); got != before {
					t.Errorf("output changed after READY from %q to %q", before, got)
				}
			}
		})
	}
}

// startRole stages role and starts it with an empty environment, row-owned output captures and an exit barrier.
// A stand-in prepared with a grandchild gets its cleanup reserve before its owner may signal it.
func (h nativeHarness) startRole(t *testing.T, role NativeRole, withGrandchild bool) (trial *NativeTrial, child *nativeChild, stdout, stderr *os.File) {
	t.Helper()
	trial, path := h.prepare(t, role, withGrandchild)
	stdout, stderr = h.capture(t, "stdout"), h.capture(t, "stderr")
	var reserve time.Duration
	if withGrandchild {
		reserve = nativeCooperativeReserve
	}
	cmd := &exec.Cmd{Path: path, Args: []string{path}, Env: []string{}, Dir: h.work, Stdout: stdout, Stderr: stderr}
	child = startNativeChild(t, cmd, true, reserve)
	if withGrandchild {
		child.release = trial.Close // Closes every accepted peer; it never signals or waits.
	}
	return trial, child, stdout, stderr
}

// acceptBound accepts role and requires that its kernel process ID is the given owned process.
func acceptBound(ctx context.Context, t *testing.T, trial *NativeTrial, role NativeRole, owned int) *NativePeer {
	t.Helper()
	peer, err := trial.Accept(ctx, role)
	if err != nil {
		t.Fatalf("Accept(%q): %v (a fixture error, not a verdict, when this host's Unix peer credentials do not work: the row needs SO_PEERCRED on Linux, LOCAL_PEERPID and LOCAL_PEERCRED on Darwin)", rune(role), err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if peer.PID() != owned {
		t.Fatalf("peer process %d is not the owned process %d", peer.PID(), owned)
	}
	return peer
}

func TestNativeFixtureRoles(t *testing.T) {
	tests := map[string]struct {
		role       NativeRole
		drive      func(ctx context.Context, t *testing.T, peer *NativePeer, stdout *os.File)
		want       nativeOutcome
		wantStdout string
	}{
		"success: stand-in holds until released": {
			role: NativeStandIn,
			drive: func(ctx context.Context, t *testing.T, peer *NativePeer, _ *os.File) {
				if _, err := peer.ReadReady(ctx); err != nil {
					t.Fatalf("ReadReady: %v", err)
				}
				if err := peer.Release(ctx); err != nil {
					t.Fatalf("Release: %v", err)
				}
			},
			want: exitedWith(0),
		},
		"success: version line is written before PRINTED and the exit waits for RECEIVED": {
			role: NativeVersion,
			drive: func(ctx context.Context, t *testing.T, peer *NativePeer, stdout *os.File) {
				if err := peer.ReadAnnounce(ctx); err != nil {
					t.Fatalf("ReadAnnounce: %v", err)
				}
				if got := readHeld(t, stdout); got != "" {
					t.Errorf("standard output before RELEASE = %q, want empty", got)
				}
				if err := peer.RequestVersion(ctx); err != nil {
					t.Fatalf("RequestVersion: %v", err)
				}
				if got := readHeld(t, stdout); got != nativeVersionLine {
					t.Errorf("standard output at PRINTED = %q, want %q", got, nativeVersionLine)
				}
				if err := peer.Acknowledge(ctx); err != nil {
					t.Fatalf("Acknowledge: %v", err)
				}
			},
			want:       exitedWith(0),
			wantStdout: nativeVersionLine,
		},
		"error: a version role whose acknowledgment never arrives does not exit successfully": {
			role: NativeVersion,
			drive: func(ctx context.Context, t *testing.T, peer *NativePeer, stdout *os.File) {
				if err := peer.ReadAnnounce(ctx); err != nil {
					t.Fatalf("ReadAnnounce: %v", err)
				}
				if err := peer.RequestVersion(ctx); err != nil {
					t.Fatalf("RequestVersion: %v", err)
				}
				if got := readHeld(t, stdout); got != nativeVersionLine {
					t.Fatalf("fixture error: standard output at PRINTED = %q, want %q", got, nativeVersionLine)
				}
				// The controller ends its side of the stream where RECEIVED would follow.
				if err := peer.conn.CloseWrite(); err != nil {
					t.Fatalf("close the controller's write side: %v", err)
				}
			},
			want:       exitedWith(74),
			wantStdout: nativeVersionLine,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			trial, child, stdout, stderr := h.startRole(t, tt.role, false)
			deadline := time.Now().Add(nativeRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			peer := acceptBound(ctx, t, trial, tt.role, child.cmd.Process.Pid)
			if err := peer.Admit(child.cmd.Process.Pid); err != nil {
				t.Fatalf("Admit: %v", err)
			}
			tt.drive(ctx, t, peer, stdout)
			if diff := gocmp.Diff(tt.want, outcomeOf(child.finish(t, nil, deadline))); diff != "" {
				t.Errorf("fixture outcome mismatch (-want +got):\n%s", diff)
			}
			// The fixture has exited; its connection holds no further frame.
			if err := nativeAwaitEnd(peer.conn, time.Now().Add(time.Second)); err != nil {
				t.Errorf("control connection after exit: %v", err)
			}
			if got := readHeld(t, stdout); got != tt.wantStdout {
				t.Errorf("standard output = %q, want %q", got, tt.wantStdout)
			}
			if got := readHeld(t, stderr); got != "" {
				t.Errorf("standard error = %q, want empty", got)
			}
		})
	}
}

func TestNativeFixtureVersionHang(t *testing.T) {
	tests := map[string]struct {
		want nativeOutcome
	}{
		"success: the hang role stays silent and alive until its own alarm": {
			want: nativeOutcome{Code: -1, Signal: syscall.SIGALRM.String()},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			trial, child, stdout, stderr := h.startRole(t, NativeVersionHang, false)
			outer := child.start.Add(nativeHangLimit)
			ctx, cancel := context.WithDeadline(t.Context(), outer)
			defer cancel()
			peer := acceptBound(ctx, t, trial, NativeVersionHang, child.cmd.Process.Pid)
			if err := peer.Admit(child.cmd.Process.Pid); err != nil {
				t.Fatalf("Admit: %v", err)
			}
			if err := peer.ReadAnnounce(ctx); err != nil {
				t.Fatalf("ReadAnnounce: %v", err)
			}

			// The connection stays open and idle. The alarm runs from the fixture's entry, which follows the
			// owner's start time, so the child must still hold its exit barrier one margin before the alarm.
			check := nativeHangAlarm - nativeAlarmMargin
			err := nativeAwaitEnd(child.exited, child.start.Add(check))
			observed := time.Since(child.start)
			switch {
			case errors.Is(err, os.ErrDeadlineExceeded) && observed < nativeHangAlarm:
				// Alive at the check; its connection must be silent and open at the same point.
				silent := nativeAwaitEnd(peer.conn, time.Now().Add(nativeRecheck))
				at := time.Since(child.start)
				switch {
				case errors.Is(silent, os.ErrDeadlineExceeded) && at < nativeHangAlarm:
					t.Logf("the hang role was alive and silent %v after its start", at)
				case errors.Is(silent, os.ErrDeadlineExceeded):
					t.Errorf("fixture error: hosted condition not met: the silence observation finished %v after start, not before the %v alarm; inconclusive, never a pass", at, nativeHangAlarm)
				case at < nativeHangAlarm:
					if silent == nil {
						silent = io.EOF
					}
					t.Errorf("the hang role's connection was not silent and open %v after its start: %v", at, silent)
				default:
					t.Errorf("fixture error: hosted condition not met: the silence check returned %v after start, outside the 19 to 20 second observation window; inconclusive", at)
				}
			case errors.Is(err, os.ErrDeadlineExceeded):
				t.Errorf("fixture error: hosted condition not met: the liveness check due %v after start returned at %v, outside the 19 to 20 second observation window; inconclusive", check, observed)
			case err == nil && observed < check:
				t.Errorf("the hang role ended %v after its start, before its %v alarm", observed, nativeHangAlarm)
			case err == nil:
				t.Errorf("fixture error: hosted condition not met: the liveness check due %v after start saw the end at %v, outside the 19 to 20 second observation window; inconclusive", check, observed)
			default:
				t.Errorf("fixture error: the liveness check of the 19 to 20 second observation window failed: %v", err)
			}
			if diff := gocmp.Diff(tt.want, outcomeOf(child.finish(t, nil, outer))); diff != "" {
				t.Errorf("fixture outcome mismatch (-want +got):\n%s", diff)
			}
			// No byte follows ANNOUNCE on the connection; its end of stream comes with the alarm.
			if err := nativeAwaitEnd(peer.conn, time.Now().Add(time.Second)); err != nil {
				t.Errorf("control connection after ANNOUNCE: %v", err)
			}
			if got := readHeld(t, stdout) + readHeld(t, stderr); got != "" {
				t.Errorf("hang role output = %q, want none", got)
			}
		})
	}
}

func TestNativeFixtureGrandchild(t *testing.T) {
	tests := map[string]struct {
		join bool
		want nativeOutcome
	}{
		"success: the stand-in joins its released session-leading grandchild": {
			join: true,
			want: exitedWith(0),
		},
		"error: a release before join fails only after the stand-in reaped its grandchild": {
			want: exitedWith(65),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			trial, child, _, _ := h.startRole(t, NativeStandIn, true)
			deadline := time.Now().Add(nativeRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			standIn := acceptBound(ctx, t, trial, NativeStandIn, child.cmd.Process.Pid)
			if err := standIn.Admit(child.cmd.Process.Pid); err != nil {
				t.Fatalf("Admit stand-in: %v", err)
			}
			if _, err := standIn.ReadReady(ctx); err != nil {
				t.Fatalf("ReadReady stand-in: %v", err)
			}
			spawned, err := standIn.Spawn(ctx)
			if err != nil {
				t.Fatalf("Spawn: %v", err)
			}
			grandchild := acceptBound(ctx, t, trial, NativeGrandchild, spawned)
			if err := grandchild.Admit(spawned); err != nil {
				t.Fatalf("Admit grandchild: %v", err)
			}
			ready, err := grandchild.ReadReady(ctx)
			if err != nil {
				t.Fatalf("ReadReady grandchild: %v", err)
			}
			if want := (NativeReady{PID: uint32(spawned), SID: uint32(spawned), PGID: uint32(spawned)}); ready != want || spawned == child.cmd.Process.Pid {
				t.Errorf("grandchild READY = %+v, want %+v distinct from the stand-in %d", ready, want, child.cmd.Process.Pid)
			}
			if tt.join {
				if err := grandchild.Release(ctx); err != nil {
					t.Fatalf("Release grandchild: %v", err)
				}
				if err := nativeAwaitEnd(grandchild.conn, deadline); err != nil {
					t.Errorf("grandchild connection did not end: %v", err)
				}
				joined, err := standIn.Join(ctx)
				if err != nil {
					t.Fatalf("Join: %v", err)
				}
				if want := (NativeJoin{PID: uint32(spawned)}); joined != want {
					t.Errorf("JOINED = %+v, want %+v", joined, want)
				}
				if err := standIn.Release(ctx); err != nil {
					t.Fatalf("Release stand-in: %v", err)
				}
			} else {
				// The typed transitions refuse this order; the raw frame reaches the stand-in's own refusal
				// path while the grandchild's connection stays open and held.
				if err := standIn.send(ctx, deadline, nativeOpRelease, nil); err != nil {
					t.Fatalf("send RELEASE: %v", err)
				}
				if err := nativeAwaitEnd(grandchild.conn, deadline); err != nil {
					t.Errorf("grandchild connection did not end after the refused release: %v", err)
				}
				t.Logf("the grandchild's end of stream does not prove its reap; only the stand-in's own status reports its consuming wait")
			}
			if diff := gocmp.Diff(tt.want, outcomeOf(child.finish(t, nil, deadline))); diff != "" {
				t.Errorf("stand-in outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// nativeRawFrame builds one version-role frame from its parts, so a row can change exactly one of them.
func nativeRawFrame(magic string, op byte, length int, body []byte) []byte {
	frame := make([]byte, nativeFrameHeader, nativeFrameHeader+len(body))
	copy(frame, magic)
	frame[4], frame[5], frame[6], frame[7] = 1, byte(NativeVersion), op, 0
	binary.BigEndian.PutUint16(frame[8:], uint16(length))
	return append(frame, body...)
}

// writeRaw writes frame to a connection accepted without authentication.
func writeRaw(t *testing.T, conn *net.UnixConn, deadline time.Time, frame []byte) {
	t.Helper()
	if err := conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("write frame: %v", err)
	}
}

func TestNativeFixtureUnadmitted(t *testing.T) {
	tests := map[string]struct {
		identity func(nativeIdentity) nativeIdentity
		control  bool // Prove first that credentials and authentication succeed with the linked tag.
		drive    func(ctx context.Context, t *testing.T, trial *NativeTrial, child *nativeChild, deadline time.Time)
		want     nativeOutcome
	}{
		"error: a challenge with a wrong magic ends the fixture before authentication": {
			drive: func(_ context.Context, t *testing.T, trial *NativeTrial, _ *nativeChild, deadline time.Time) {
				conn := acceptRaw(t, trial, deadline)
				challenge := make([]byte, nativeSecretLen)
				if _, err := rand.Read(challenge); err != nil {
					t.Fatal(err)
				}
				writeRaw(t, conn, deadline, nativeRawFrame("MGWX", nativeOpChallenge, nativeSecretLen, challenge))
				// Any byte before the end of stream would be an AUTH frame.
				if err := nativeAwaitEnd(conn, deadline); err != nil {
					t.Errorf("connection after the bad magic: %v", err)
				}
			},
			want: exitedWith(65),
		},
		"error: a challenge header with a wrong length ends the fixture from its header": {
			drive: func(_ context.Context, t *testing.T, trial *NativeTrial, _ *nativeChild, deadline time.Time) {
				conn := acceptRaw(t, trial, deadline)
				// No body follows and the write side stays open: only the header can decide.
				writeRaw(t, conn, deadline, nativeRawFrame("MGWF", nativeOpChallenge, nativeSecretLen+1, nil))
				if err := nativeAwaitEnd(conn, deadline); err != nil {
					t.Errorf("connection after the bad length: %v", err)
				}
			},
			want: exitedWith(65),
		},
		"error: end of stream before the challenge ends the fixture": {
			drive: func(_ context.Context, t *testing.T, trial *NativeTrial, _ *nativeChild, deadline time.Time) {
				conn := acceptRaw(t, trial, deadline)
				if err := conn.CloseWrite(); err != nil {
					t.Fatal(err)
				}
				if err := nativeAwaitEnd(conn, deadline); err != nil {
					t.Errorf("connection did not end: %v", err)
				}
			},
			want: exitedWith(74),
		},
		"error: a peer bound to another process is refused and its capability stays consumed": {
			drive: func(ctx context.Context, t *testing.T, trial *NativeTrial, child *nativeChild, _ time.Time) {
				peer := acceptBound(ctx, t, trial, NativeVersion, child.cmd.Process.Pid)
				if err := peer.Admit(os.Getpid()); !errors.Is(err, ErrNativeUnbound) {
					t.Fatalf("fixture error: Admit with another process = %v, want %v", err, ErrNativeUnbound)
				}
				// No second connection exists; the context is live, so only the consumed capability decides.
				if _, err := trial.Accept(ctx, NativeVersion); !errors.Is(err, ErrNativeCapabilityConsumed) {
					t.Errorf("second Accept = %v, want %v", err, ErrNativeCapabilityConsumed)
				}
			},
			want: exitedWith(74),
		},
		"error: a job tag other than the linked one is refused before admission": {
			identity: func(id nativeIdentity) nativeIdentity {
				id.tag[0] ^= 0xff
				return id
			},
			control: true,
			drive: func(ctx context.Context, t *testing.T, trial *NativeTrial, _ *nativeChild, _ time.Time) {
				if _, err := trial.Accept(ctx, NativeVersion); !errors.Is(err, ErrNativeProtocol) {
					t.Errorf("Accept with a different job tag = %v, want %v", err, ErrNativeProtocol)
				}
			},
			want: exitedWith(74),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			if tt.control {
				h.authenticationControl(t)
			}
			id := linkedNativeIdentity(t)
			if tt.identity != nil {
				id = tt.identity(id)
			}
			trial, err := prepareNativeFixture(h.env, h.stage, NativeVersion, false, formatNativeIdentity(id))
			if err != nil {
				t.Fatalf("fixture error: prepare: %v", err)
			}
			t.Cleanup(func() {
				if err := trial.Close(); err != nil {
					t.Errorf("trial Close: %v", err)
				}
			})
			path, err := trial.VerifiedPath()
			if err != nil {
				t.Fatalf("fixture error: VerifiedPath: %v", err)
			}
			stdout, stderr := h.capture(t, "stdout"), h.capture(t, "stderr")
			child := startNativeChild(t, &exec.Cmd{Path: path, Args: []string{path}, Env: []string{}, Dir: h.work, Stdout: stdout, Stderr: stderr}, true, 0)
			deadline := time.Now().Add(nativeRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			tt.drive(ctx, t, trial, child, deadline)
			got := outcomeOf(child.finish(t, nil, deadline))
			if got == exitedWith(64) {
				t.Fatalf("fixture error: the fixture ended unadmitted (status 64), as it does when it refuses its controller's Unix peer credentials; the row needs SO_PEERCRED on Linux, LOCAL_PEERPID and LOCAL_PEERCRED on Darwin")
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("fixture outcome mismatch (-want +got):\n%s", diff)
			}
			if got := readHeld(t, stdout) + readHeld(t, stderr); got != "" {
				t.Errorf("fixture output = %q, want none", got)
			}
		})
	}
}

// authenticationControl proves, with the linked identity and the same controller, launch and staging as the row,
// that peer credentials and authentication succeed on this host. Accept returns a peer only after the controller
// read the kernel's peer credentials and the fixture's AUTH matched challenge, capability, process and the linked
// tag; the fixture sends AUTH only after it accepted the controller's own credentials. The peer's process must be
// the started child. A refusal the row observes afterwards with a different tag is then attributable to the tag.
func (h nativeHarness) authenticationControl(t *testing.T) {
	t.Helper()
	trial, path := h.prepare(t, NativeVersion, false)
	child := startNativeChild(t, &exec.Cmd{Path: path, Args: []string{path}, Env: []string{}, Dir: h.work}, true, 0)
	deadline := time.Now().Add(nativeRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	peer, err := trial.Accept(ctx, NativeVersion)
	if err == nil && peer.PID() != child.cmd.Process.Pid {
		err = fmt.Errorf("peer process %d is not the started child %d", peer.PID(), child.cmd.Process.Pid)
	}
	if peer != nil {
		_ = peer.Close() // The control child then ends on its own, before admission.
	}
	outcome := outcomeOf(child.finish(t, nil, deadline))
	if err != nil {
		t.Fatalf("fixture error: the control with the linked tag did not authenticate (Accept: %v; control status %+v), so a refusal cannot be attributed to the tag; the row needs working Unix peer credentials (SO_PEERCRED on Linux, LOCAL_PEERPID and LOCAL_PEERCRED on Darwin)", err, outcome)
	}
	t.Logf("control: credentials and authentication with the linked tag succeeded; control status %+v", outcome)
}

// acceptRaw accepts one connection on the trial's listener without authenticating it.
func acceptRaw(t *testing.T, trial *NativeTrial, deadline time.Time) *net.UnixConn {
	t.Helper()
	if err := trial.listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	conn, err := trial.listener.AcceptUnix()
	if err != nil {
		t.Fatalf("accept: %v", redact(err))
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestNativeFixtureBareImage(t *testing.T) {
	tests := map[string]struct {
		args []string
	}{
		"error: the bare build image run as version prints nothing":    {args: []string{"version"}},
		"error: the bare build image without arguments prints nothing": {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			path, image, _, err := openNativeBuildImage(h.env, linkedNativeIdentity(t))
			if err != nil {
				t.Fatalf("infrastructure: %v", err)
			}
			held, err := image.Stat()
			if err := errors.Join(err, image.Close()); err != nil {
				t.Fatal(err)
			}
			named, err := os.Lstat(path)
			if err != nil || !os.SameFile(held, named) {
				t.Fatalf("fixture error: build image entry changed after verification: %v", err)
			}
			stdout, stderr := h.capture(t, "stdout"), h.capture(t, "stderr")
			cmd := &exec.Cmd{Path: path, Args: append([]string{path}, tt.args...), Env: []string{}, Dir: h.work, Stdout: stdout, Stderr: stderr}
			child := startNativeChild(t, cmd, true, 0)
			if diff := gocmp.Diff(exitedWith(64), outcomeOf(child.finish(t, nil, time.Now().Add(nativeRowLimit)))); diff != "" {
				t.Errorf("bare image outcome mismatch (-want +got):\n%s", diff)
			}
			if got := readHeld(t, stdout) + readHeld(t, stderr); got != "" {
				t.Errorf("bare image output = %q, want none", got)
			}
		})
	}
}

func TestNativeFixtureRefusesImage(t *testing.T) {
	tests := map[string]struct {
		identity func(nativeIdentity) string
		locator  func(t *testing.T, h nativeHarness, image string) (string, bool)
	}{
		"error: missing linked identity": {
			identity: func(nativeIdentity) string { return "" },
		},
		"error: linked identity with uppercase digest": {
			identity: func(id nativeIdentity) string {
				return hex.EncodeToString(id.tag[:]) + ":" + fmt.Sprintf("%X", id.digest[:]) + ":" + strconv.FormatUint(id.dev, 10) + ":" + strconv.FormatUint(id.ino, 10)
			},
		},
		"error: image bytes differ from the linked digest": {
			identity: func(id nativeIdentity) string {
				id.digest[0] ^= 0xff
				return formatNativeIdentity(id)
			},
		},
		"error: build image inode differs from the linked inode": {
			identity: func(id nativeIdentity) string {
				id.ino++
				return formatNativeIdentity(id)
			},
		},
		"error: no image locator": {
			locator: func(*testing.T, nativeHarness, string) (string, bool) { return "", false },
		},
		"error: image locator names no file": {
			locator: func(_ *testing.T, h nativeHarness, _ string) (string, bool) {
				return filepath.Join(h.work, "missing-image"), true
			},
		},
		"error: image locator is a symlink to the image": {
			locator: func(t *testing.T, h nativeHarness, image string) (string, bool) {
				if err := h.workRoot.Symlink(image, "image-link"); err != nil {
					t.Fatal(err)
				}
				return filepath.Join(h.work, "image-link"), true
			},
		},
		"error: same bytes at another inode": {
			locator: func(t *testing.T, h nativeHarness, _ string) (string, bool) {
				f := h.create(t, "image-copy", os.O_WRONLY)
				_, err := f.Write(h.buildBytes(t))
				if err := errors.Join(err, f.Chmod(0o500), f.Close()); err != nil {
					t.Fatal(err)
				}
				return filepath.Join(h.work, "image-copy"), true
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			linked := formatNativeIdentity(linkedNativeIdentity(t))
			if tt.identity != nil {
				linked = tt.identity(linkedNativeIdentity(t))
			}
			env := h.env
			if tt.locator != nil {
				env = NewEnv(h.env[sandboxKey], nil, nil, nil)
				if path, ok := tt.locator(t, h, h.env[NativeImageKey]); ok {
					env[NativeImageKey] = path
				}
			}
			trial, err := prepareNativeFixture(env, h.stage, NativeVersion, false, linked)
			if trial != nil {
				logClose(t, trial)
			}
			if !errors.Is(err, ErrNativeImage) || trial != nil {
				t.Fatalf("prepare returned a trial: %t, error %v; want only a refusal wrapping %v", trial != nil, err, ErrNativeImage)
			}
			entries, err := fs.ReadDir(h.held.FS(), ".")
			if err != nil || len(entries) != 0 {
				t.Errorf("stage directory after refusal holds %d entries (%v), want none", len(entries), err)
			}
		})
	}
}

func randomName(t *testing.T, prefix string) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return prefix + hex.EncodeToString(b[:])
}

// nativeSurvivor is an entry a row put in place of a trial's own, which the trial's Close must leave as it is.
type nativeSurvivor struct {
	dir  *os.Root
	name string
	info fs.FileInfo
}

// stagedDir opens the staged image's directory through the held stage directory.
func (h nativeHarness) stagedDir(t *testing.T, staged string) (dirName, base string, dir *os.Root) {
	t.Helper()
	dirName, base = filepath.Base(filepath.Dir(staged)), filepath.Base(staged)
	if filepath.Dir(filepath.Dir(staged)) != h.stage {
		t.Fatalf("fixture error: the staged image is not in a directory of the stage directory")
	}
	dir, err := h.held.OpenRoot(dirName)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dir.Close(); err != nil {
			t.Error(err)
		}
	})
	return dirName, base, dir
}

// openStaged opens the trial's staged image without following a symlink and checks before any change that it is
// the regular, read-only, owner-executable file the trial verified, at an inode distinct from the build image's.
func (h nativeHarness) openStaged(t *testing.T, staged string) (*os.Root, string, *os.File, nativeFileIdentity) {
	t.Helper()
	_, base, dir := h.stagedDir(t, staged)
	f, err := dir.OpenFile(base, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("fixture error: open the staged image: %v", redact(err))
	}
	closeAtCleanup(t, f)
	held, err := f.Stat()
	if err != nil {
		t.Fatal(redact(err))
	}
	anchored, err := dir.Lstat(base)
	if err != nil {
		t.Fatal(redact(err))
	}
	named, err := os.Lstat(staged)
	if err != nil {
		t.Fatal(redact(err))
	}
	id, ok := identityOf(held)
	build := linkedNativeIdentity(t)
	switch {
	case !ok || !held.Mode().IsRegular() || !os.SameFile(held, anchored) || !os.SameFile(held, named):
		t.Fatalf("fixture error: the staged entry is not the regular file the row opened")
	case id.dev == build.dev && id.ino == build.ino:
		t.Fatalf("fixture error: the staged copy shares the build image's inode")
	case id.mode&0o100 == 0 || id.mode&0o222 != 0:
		t.Fatalf("fixture error: the staged copy is not read-only and owner-executable before the change")
	}
	return dir, base, f, id
}

// substitute replaces the staged entry through the held directory. The substitute is a file or symlink the row
// created under a fresh name and renamed over the staged name; it is never run.
func substitute(t *testing.T, h nativeHarness, trial *NativeTrial, staged string, symlink bool) *nativeSurvivor {
	t.Helper()
	dirName, base, dir := h.stagedDir(t, staged)
	// The directory is made writable only for the rename and is read-only again before the check, so the
	// replaced entry is the row's one change.
	if err := h.held.Chmod(dirName, 0o700); err != nil {
		t.Fatal(err)
	}
	name := randomName(t, "substitute-")
	var err error
	if symlink {
		err = dir.Symlink(h.env[NativeImageKey], name)
	} else {
		var f *os.File
		if f, err = dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o700); err == nil {
			_, err = f.Write(h.buildBytes(t))
			err = errors.Join(err, f.Chmod(0o500), f.Close())
		}
	}
	if err != nil {
		t.Fatal(redact(err)) // The staged basename carries a capability and is never logged.
	}
	created, err := dir.Lstat(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.Rename(name, base); err != nil {
		t.Fatal(redact(err))
	}
	if err := h.held.Chmod(dirName, 0o500); err != nil {
		t.Fatal(err)
	}
	// After the trial's Close, remove the substitute the row created, and only that entry.
	t.Cleanup(func() {
		logClose(t, trial)
		info, err := dir.Lstat(base)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return
		case err != nil:
			t.Errorf("substitute entry before cleanup: %v", redact(err))
		case !os.SameFile(info, created):
			t.Errorf("substitute entry changed before cleanup; left in place")
		default:
			if err := errors.Join(h.held.Chmod(dirName, 0o700), dir.Remove(base)); err != nil {
				t.Error(redact(err))
			}
		}
	})
	return &nativeSurvivor{dir: dir, name: base, info: created}
}

func TestNativeFixtureRefusesStaged(t *testing.T) {
	tests := map[string]struct {
		change func(t *testing.T, h nativeHarness, trial *NativeTrial, staged string) *nativeSurvivor
	}{
		"error: staged entry replaced by a copy of the same bytes": {
			change: func(t *testing.T, h nativeHarness, trial *NativeTrial, staged string) *nativeSurvivor {
				return substitute(t, h, trial, staged, false)
			},
		},
		"error: staged entry replaced by a symlink": {
			change: func(t *testing.T, h nativeHarness, trial *NativeTrial, staged string) *nativeSurvivor {
				return substitute(t, h, trial, staged, true)
			},
		},
		"error: staged copy without owner execute permission": {
			change: func(t *testing.T, h nativeHarness, _ *NativeTrial, staged string) *nativeSurvivor {
				_, _, f, id := h.openStaged(t, staged)
				if err := f.Chmod(fs.FileMode(id.mode & 0o777 &^ 0o100)); err != nil {
					t.Fatal(redact(err))
				}
				return nil
			},
		},
		"error: staged copy with a changed length": {
			change: func(t *testing.T, h nativeHarness, _ *NativeTrial, staged string) *nativeSurvivor {
				dir, base, f, id := h.openStaged(t, staged)
				original := fs.FileMode(id.mode & 0o777)
				if err := f.Chmod(original | 0o200); err != nil {
					t.Fatal(redact(err))
				}
				w, err := dir.OpenFile(base, os.O_WRONLY|syscall.O_NOFOLLOW, 0)
				if err != nil {
					t.Fatal(redact(err))
				}
				written, err := w.Stat()
				if err == nil && !written.Mode().IsRegular() {
					err = errors.New("not a regular file")
				}
				if err == nil {
					held, statErr := f.Stat()
					if err = statErr; err == nil && !os.SameFile(held, written) {
						err = errors.New("not the staged file the row opened")
					}
				}
				// One byte more, only through a writer proven to be the staged file; the mode is restored before
				// the check either way.
				if err == nil {
					err = w.Truncate(id.size + 1)
				}
				if err := errors.Join(err, w.Close(), f.Chmod(original)); err != nil {
					t.Fatalf("fixture error: change the staged length: %v", redact(err))
				}
				after, err := fileIdentity(f)
				if err != nil {
					t.Fatal(err)
				}
				if after.dev != id.dev || after.ino != id.ino || after.mode != id.mode || after.size != id.size+1 {
					t.Fatalf("fixture error: the staged copy changed more than its length")
				}
				return nil
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			trial, staged := h.prepareKeeping(t, NativeVersion)
			survivor := tt.change(t, h, trial, staged)
			if _, err := trial.VerifiedPath(); !errors.Is(err, ErrNativeImage) {
				t.Errorf("VerifiedPath after the change = %v, want a refusal wrapping %v", err, ErrNativeImage)
			}
			logClose(t, trial)
			if survivor == nil {
				return
			}
			info, err := survivor.dir.Lstat(survivor.name)
			switch {
			case errors.Is(err, fs.ErrNotExist):
				t.Errorf("Close removed the entry the row put in place of the staged image")
			case err != nil:
				t.Errorf("the row's entry after Close: %v", redact(err))
			case !os.SameFile(info, survivor.info):
				t.Errorf("the row's entry was replaced during Close")
			}
		})
	}
}

func TestNativeFixtureCloseKeepsForeignSocket(t *testing.T) {
	tests := map[string]struct {
		role NativeRole
	}{
		"error: a socket entry bound by another listener survives Close": {role: NativeVersion},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			trial, _ := h.prepareKeeping(t, tt.role)
			addr, ok := trial.listener.Addr().(*net.UnixAddr)
			if !ok || filepath.Base(addr.Name) != "s" {
				t.Fatalf("fixture error: the trial's listener has no socket entry named s")
			}
			dirPath := filepath.Dir(addr.Name)
			dir, err := os.OpenRoot(dirPath)
			if err != nil {
				t.Fatalf("fixture error: open the socket directory: %v", redact(err))
			}
			t.Cleanup(func() {
				if err := dir.Close(); err != nil {
					t.Error(err)
				}
			})
			held, err := dir.Stat(".")
			if err != nil {
				t.Fatal(err)
			}
			heldID, ok := identityOf(held)
			if !ok || !held.IsDir() || heldID.uid != uint32(os.Geteuid()) || heldID.mode&0o077 != 0 {
				t.Fatalf("fixture error: the socket directory is not a private directory of the test user")
			}
			original, err := dir.Lstat("s")
			if err != nil || original.Mode().Type() != fs.ModeSocket {
				t.Fatalf("fixture error: the trial's socket entry is not a socket: %v", err)
			}
			// The original entry moves aside, which keeps its inode allocated, and a second listener the row
			// owns binds the name.
			aside := randomName(t, "aside-")
			if err := dir.Rename("s", aside); err != nil {
				t.Fatal(err)
			}
			ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(dirPath, "s"))
			if err != nil {
				t.Fatalf("fixture error: bind the second socket: %v", redact(err))
			}
			foreign, ok := ln.(*net.UnixListener)
			if !ok {
				t.Fatalf("fixture error: unexpected listener type %T", ln)
			}
			foreign.SetUnlinkOnClose(false)
			bound, err := dir.Lstat("s")
			if err != nil || bound.Mode().Type() != fs.ModeSocket {
				t.Fatalf("fixture error: the second socket entry is not a socket: %v", err)
			}
			t.Cleanup(func() {
				logClose(t, trial)
				errs := []error{foreign.Close()}
				for name, want := range map[string]fs.FileInfo{"s": bound, aside: original} {
					info, err := dir.Lstat(name)
					switch {
					case errors.Is(err, fs.ErrNotExist):
					case err != nil:
						errs = append(errs, err)
					case !os.SameFile(info, want):
						errs = append(errs, errors.New("socket entry changed before cleanup; left in place"))
					default:
						errs = append(errs, dir.Remove(name))
					}
				}
				named, err := os.Lstat(dirPath)
				switch {
				case errors.Is(err, fs.ErrNotExist):
				case err != nil:
					errs = append(errs, redact(err))
				case !os.SameFile(named, held):
					errs = append(errs, errors.New("socket directory changed before cleanup; left in place"))
				default:
					errs = append(errs, redact(os.Remove(dirPath)))
				}
				if err := errors.Join(errs...); err != nil {
					t.Error(err)
				}
			})

			logClose(t, trial)
			info, err := dir.Lstat("s")
			switch {
			case errors.Is(err, fs.ErrNotExist):
				t.Errorf("Close removed a socket entry the trial did not bind")
			case err != nil:
				t.Errorf("the second socket entry after Close: %v", err)
			case !os.SameFile(info, bound):
				t.Errorf("the second socket entry was replaced during Close")
			}
		})
	}
}
