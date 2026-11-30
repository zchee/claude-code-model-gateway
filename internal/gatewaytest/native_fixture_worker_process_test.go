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
	"net"
	"net/http"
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
	// natFixWorkerTRowLimit bounds every controller step of a worker row that ends without the alarm.
	natFixWorkerTRowLimit = 25 * time.Second
	// natFixWorkerTAlarm is the worker's own hard bound, measured from its entry, which follows the owner's start.
	natFixWorkerTAlarm = 60 * time.Second
	// natFixWorkerTAlarmMargin is the scheduling margin the alarm row allows after the worker's bound.
	natFixWorkerTAlarmMargin = 10 * time.Second
	// natFixWorkerTStayWitness is how long a stay-mode worker must still be running after its liveness ended.
	natFixWorkerTStayWitness = 2 * time.Second
	// natFixWorkerTHandshake is the child's own bound on connecting and authenticating once it started.
	natFixWorkerTHandshake = 3 * time.Second
	// natFixWorkerTHandshakeMargin is the scheduling margin a row keeps the controller available after that bound.
	natFixWorkerTHandshakeMargin = 2 * time.Second
	// natFixWorkerTMiss is the context a row gives an accept that no connection may satisfy.
	natFixWorkerTMiss = 500 * time.Millisecond
	// natFixWorkerTNoIO is the ceiling for a refusal that must come before any listener I/O; a call that waited
	// for a connection would instead run into its row limit.
	natFixWorkerTNoIO = 5 * time.Second
	// natFixWorkerTJoin bounds the join of a goroutine of the row once the row closed what it blocks on.
	natFixWorkerTJoin = 10 * time.Second
	// natFixWorkerTReportLimit is the longest listening report plus its line feed.
	natFixWorkerTReportLimit = 256
	// natFixWorkerTResponseLimit bounds every HTTP answer a row reads; every expected answer is shorter.
	natFixWorkerTResponseLimit = 4096
)

// The worker frames as the specification fixes them: the opcodes and the payload of every event but a refusal.
const (
	natFixWorkerTOpChallenge byte = 1
	natFixWorkerTOpAuth      byte = 2
	natFixWorkerTOpAdmit     byte = 3
	natFixWorkerTOpReady     byte = 5
	natFixWorkerTOpTERM      byte = 15
	natFixWorkerTOpRefused   byte = 16
	natFixWorkerTOpRetired   byte = 17
	natFixWorkerTEventLen         = 16 + 4 + 8
	natFixWorkerTAdmitLen         = 1 + 16 + 2 + 32
)

// natFixWorkerTGuard runs one call into the worker API and fails only this row when the call panics, so that the
// declarations fail row by row and every other test of the package still runs.
func natFixWorkerTGuard[T any](t *testing.T, what string, call func() (T, error)) (T, error) {
	t.Helper()
	var (
		v     T
		err   error
		fault any
	)
	func() {
		defer func() { fault = recover() }()
		v, err = call()
	}()
	if fault != nil {
		t.Fatalf("%s panicked", what) // The recovered value is never printed.
	}
	return v, err
}

// natFixWorkerTGuardErr is natFixWorkerTGuard for a call that returns only an error.
func natFixWorkerTGuardErr(t *testing.T, what string, call func() error) error {
	t.Helper()
	_, err := natFixWorkerTGuard(t, what, func() (struct{}, error) { return struct{}{}, call() })
	return err
}

// natFixWorkerTRejected reports whether err is the protocol error of a rejection rather than of a deadline: a call
// that only ran out of time did not reject what it was given.
func natFixWorkerTRejected(err error) bool {
	return errors.Is(err, ErrNativeProtocol) && !errors.Is(err, os.ErrDeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded)
}

// natFixWorkerTWriteBounded writes data to the row's end of a connection under an explicit write deadline of the
// no-I/O bound, so a peer that never reads cannot hold the row.
func natFixWorkerTWriteBounded(conn net.Conn, data []byte) (int, error) {
	if err := conn.SetWriteDeadline(time.Now().Add(natFixWorkerTNoIO)); err != nil {
		return 0, err
	}
	return conn.Write(data)
}

// natFixWorkerTClass names the class of err from a fixed list, for messages. An error's own text is never printed:
// protocol errors can carry received bytes and system errors carry paths outside the row's directory.
func natFixWorkerTClass(err error) string {
	for _, c := range []struct {
		target error
		name   string
	}{
		{ErrNativeCapabilityConsumed, "capability consumed"},
		{ErrNativeUnbound, "unbound peer"},
		{ErrNativeImage, "image refused"},
		{ErrNativeProtocol, "protocol failure"},
		{os.ErrDeadlineExceeded, "deadline"},
		{context.DeadlineExceeded, "context deadline"},
		{context.Canceled, "context canceled"},
		{io.ErrUnexpectedEOF, "short read"},
		{io.EOF, "end of stream"},
		{syscall.ECONNRESET, "connection reset"},
		{syscall.EPIPE, "broken pipe"},
		{syscall.ECONNREFUSED, "connection refused"},
		{net.ErrClosed, "closed"},
		{os.ErrClosed, "closed"},
		{fs.ErrNotExist, "not exist"},
		{fs.ErrExist, "exists"},
		{fs.ErrPermission, "permission"},
	} {
		if errors.Is(err, c.target) {
			return c.name
		}
	}
	if err == nil {
		return "none"
	}
	return "other"
}

// natFixWorkerTBarrierOnce reads child's exit barrier until its end of stream or deadline and returns the number
// of bytes it saw and the class of the end: "end" (an end of stream or reset after no byte), "bytes", "deadline" or
// another error class. It is the count-only barrier diagnostic of this file; no byte is ever returned.
func natFixWorkerTBarrierOnce(child *nativeChild, deadline time.Time) (int, string) {
	if child.exited == nil {
		return 0, "no barrier"
	}
	if err := child.exited.SetReadDeadline(deadline); err != nil {
		return 0, natFixWorkerTClass(err)
	}
	n := 0
	var buf [64]byte
	for {
		k, err := child.exited.Read(buf[:])
		n += k
		switch {
		case err == nil:
			continue
		case errors.Is(err, io.EOF), errors.Is(err, syscall.ECONNRESET):
			if n > 0 {
				return n, "bytes"
			}
			return 0, "end"
		default:
			return n, natFixWorkerTClass(err)
		}
	}
}

// natFixWorkerTBarrier is natFixWorkerTBarrierOnce for the owner's end: a deadline is read once more with a fresh
// short deadline, so an end that is ready is used rather than signalled over. It succeeds ("end") only with a zero
// count accumulated over both windows.
func natFixWorkerTBarrier(child *nativeChild, deadline time.Time) (int, string) {
	n, class := natFixWorkerTBarrierOnce(child, deadline)
	if class == "deadline" {
		var m int
		m, class = natFixWorkerTBarrierOnce(child, time.Now().Add(nativeRecheck))
		n += m
	}
	if n > 0 {
		class = "bytes" // Any byte in either window fails the barrier, whatever ended the reading.
	}
	return n, class
}

// natFixWorkerTFinish is the row's owner ending child: it observes the end through the count-only barrier, kills
// through the still-owned handle when that fails, and then makes the one consuming wait. It sets the landed
// owner's waited flag first, so the landed cleanup only closes the barrier afterwards and never waits again.
func natFixWorkerTFinish(t *testing.T, child *nativeChild, deadline time.Time) nativeOutcome {
	t.Helper()
	if child.waited {
		t.Fatalf("fixture owner: the one consuming wait was already attempted")
	}
	if n, class := natFixWorkerTBarrier(child, deadline); class != "end" {
		t.Errorf("fixture did not end by its deadline: exit barrier %s after %d bytes; its owner ends it", class, n)
		natFixWorkerTKill(t, child)
	}
	child.waited = true
	state, err := child.cmd.Process.Wait()
	if err != nil {
		t.Errorf("wait owned fixture: %s", natFixWorkerTClass(err))
		return outcomeOf(nil)
	}
	return outcomeOf(state)
}

// natFixWorkerTOwn registers the row's end of an abandoned child. It is registered right after the landed owner's
// cleanup, so it runs before it: a child the row did not finish is ended through natFixWorkerTFinish within the
// abandonment limit, with the same one wait, and the landed cleanup then only closes the barrier.
func natFixWorkerTOwn(t *testing.T, child *nativeChild) {
	t.Cleanup(func() {
		if !child.waited {
			outcome := natFixWorkerTFinish(t, child, time.Now().Add(nativeAbandonLimit))
			t.Logf("%s: abandoned child collected %+v", runtime.GOOS, outcome)
		}
		// The barrier is closed here, with a class-only diagnostic, so the landed cleanup has nothing to report.
		if child.exited != nil {
			if err := child.exited.Close(); err != nil {
				t.Errorf("close the exit barrier: %s", natFixWorkerTClass(err))
			}
			child.exited = nil
		}
	})
}

// The helpers below replace the inherited ones whose diagnostics format an error's own text (a Close, an accept or
// a write can carry a socket address or a path outside the row's directory); each prints the class only.

// natFixWorkerTLogClose closes trial and logs only the class of a failure.
func natFixWorkerTLogClose(t *testing.T, trial *NativeTrial) {
	t.Helper()
	if err := trial.Close(); err != nil {
		t.Logf("trial Close: %s", natFixWorkerTClass(err))
	}
}

// natFixWorkerTCloseAtCleanup closes f when the row ends and reports only the class of a failure.
func natFixWorkerTCloseAtCleanup(t *testing.T, f *os.File) {
	t.Helper()
	t.Cleanup(func() {
		if err := f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Errorf("close a row descriptor: %s", natFixWorkerTClass(err))
		}
	})
}

// natFixWorkerTOutput creates an empty capture in the held work directory, opened for reading too, and checks that
// the entry is the file it created.
func natFixWorkerTOutput(t *testing.T, h nativeHarness, prefix string) *os.File {
	t.Helper()
	name := randomName(t, prefix)
	f, err := h.workRoot.OpenFile(name, os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("fixture error: create a capture: %s", natFixWorkerTClass(err))
	}
	natFixWorkerTCloseAtCleanup(t, f)
	held, err := f.Stat()
	if err != nil {
		t.Fatalf("fixture error: state a capture: %s", natFixWorkerTClass(err))
	}
	named, err := h.workRoot.Lstat(name)
	if err != nil {
		t.Fatalf("fixture error: state a capture's entry: %s", natFixWorkerTClass(err))
	}
	if !held.Mode().IsRegular() || !os.SameFile(held, named) || held.Size() != 0 {
		t.Fatalf("fixture error: a capture is not the empty regular file the row created")
	}
	return f
}

// natFixWorkerTReadHeld reads a capture from offset zero through the held descriptor, bounded by the capture limit
// plus one byte.
func natFixWorkerTReadHeld(t *testing.T, f *os.File) string {
	t.Helper()
	data, err := io.ReadAll(io.NewSectionReader(f, 0, nativeCaptureLimit+1))
	if err != nil {
		t.Fatalf("read a capture: %s", natFixWorkerTClass(err))
	}
	if len(data) > nativeCaptureLimit {
		t.Errorf("a capture holds more than %d bytes", nativeCaptureLimit)
	}
	return string(data)
}

// natFixWorkerTAcceptRaw accepts one connection on the trial's listener without authentication, by deadline.
func natFixWorkerTAcceptRaw(t *testing.T, trial *NativeTrial, deadline time.Time) *net.UnixConn {
	t.Helper()
	if err := trial.listener.SetDeadline(deadline); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	conn, err := trial.listener.AcceptUnix()
	if err != nil {
		t.Fatalf("accept: %s", natFixWorkerTClass(err))
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// natFixWorkerTWriteRaw writes frame to a connection accepted without authentication, by deadline.
func natFixWorkerTWriteRaw(t *testing.T, conn *net.UnixConn, deadline time.Time, frame []byte) {
	t.Helper()
	if err := conn.SetWriteDeadline(deadline); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("write frame: %s", natFixWorkerTClass(err))
	}
}

// natFixWorkerTKill signals the owned child through its still-owned handle, before its one wait.
func natFixWorkerTKill(t *testing.T, child *nativeChild) {
	t.Helper()
	if child.waited {
		t.Fatalf("fixture owner: no signal after the one consuming wait")
	}
	if err := child.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("kill owned fixture: %s", natFixWorkerTClass(err))
	}
}

// natFixWorkerTTrial is a prepared worker trial and what the row retained about it right after preparation: the
// staged directory, opened through the stage directory the harness held before the trial existed, and the
// identities of that directory, of the staged image and of the tickets file the basename names. Every later read,
// write, chmod, rename or removal in the staged directory is checked against these first.
type natFixWorkerTTrial struct {
	trial             *NativeTrial
	path              string
	versions, workers int
	dirName, base     string
	dir               *os.Root
	dirInfo           fs.FileInfo
	image             fs.FileInfo
	ticketsDev        uint64
	ticketsIno        uint64
}

// natFixWorkerTPrepare stages a worker trial before the row creates any pipe, listener or process, so a failure of
// the declarations ends the row with nothing started. The trial must close without error when the row ends.
func natFixWorkerTPrepare(t *testing.T, h nativeHarness, versions, workers int) *natFixWorkerTTrial {
	t.Helper()
	s := natFixWorkerTPrepareTrial(t, h, versions, workers)
	t.Cleanup(func() {
		if err := s.trial.Close(); err != nil {
			t.Errorf("trial Close: %v", natFixWorkerTClass(err))
		}
	})
	s.retain(t, h)
	return s
}

// natFixWorkerTPrepareKeeping stages a worker trial for a row that replaces one of its entries: Close's result is
// then only logged, since what Close must preserve is checked by the row.
func natFixWorkerTPrepareKeeping(t *testing.T, h nativeHarness, versions, workers int) *natFixWorkerTTrial {
	t.Helper()
	s := natFixWorkerTPrepareTrial(t, h, versions, workers)
	t.Cleanup(func() { natFixWorkerTLogClose(t, s.trial) })
	s.retain(t, h)
	return s
}

func natFixWorkerTPrepareTrial(t *testing.T, h nativeHarness, versions, workers int) *natFixWorkerTTrial {
	t.Helper()
	trial, err := natFixWorkerTGuard(t, "PrepareNativeWorker", func() (*NativeTrial, error) {
		return PrepareNativeWorker(h.env, h.stage, versions, workers)
	})
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeWorker(%d, %d): %v", versions, workers, natFixWorkerTClass(err))
	}
	return &natFixWorkerTTrial{trial: trial, versions: versions, workers: workers}
}

// retain records the trial's entries through the held stage directory. The staged basename must have the worker
// family's form; its last two fields are the identity the tickets file must have.
func (s *natFixWorkerTTrial) retain(t *testing.T, h nativeHarness) {
	t.Helper()
	path, err := s.trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath of a fresh worker trial: %v", natFixWorkerTClass(err))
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
	m := natFixWorkerTStaged.FindStringSubmatch(s.base)
	if m == nil {
		t.Fatalf("staged basename does not have the worker family's form")
	}
	s.ticketsDev, _ = strconv.ParseUint(m[3], 10, 64)
	s.ticketsIno, _ = strconv.ParseUint(m[4], 10, 64)
}

// ticketsLen is the exact length of the tickets file for the row's budget.
func (s *natFixWorkerTTrial) ticketsLen() int {
	return 2 + (s.versions+s.workers)*nativeSecretLen
}

// openTickets opens the tickets file in the retained directory without following a symlink and checks on the
// descriptor, before any byte is read, that it is the controller's single-link, read-only regular file with the
// identity the basename names and the length the budget gives, and that the entry still names it. A mismatch names
// only the field.
func (s *natFixWorkerTTrial) openTickets(t *testing.T) *os.File {
	t.Helper()
	if held, err := s.dir.Stat("."); err != nil || !os.SameFile(held, s.dirInfo) {
		t.Fatalf("staged directory is not the retained one: %v", natFixWorkerTClass(err))
	}
	f, err := s.dir.OpenFile("tickets", os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open tickets: %v", natFixWorkerTClass(err))
	}
	natFixWorkerTCloseAtCleanup(t, f)
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("tickets descriptor: %v", natFixWorkerTClass(err))
	}
	id, ok := identityOf(info)
	st, _ := info.Sys().(*syscall.Stat_t)
	switch {
	case !ok || st == nil || !info.Mode().IsRegular():
		t.Fatalf("tickets file: not a regular file")
	case id.dev != s.ticketsDev || id.ino != s.ticketsIno:
		t.Fatalf("tickets file: identity differs from the one the staged basename names")
	case id.uid != uint32(os.Geteuid()):
		t.Fatalf("tickets file: owner")
	case info.Mode().Perm() != 0o400:
		t.Fatalf("tickets file: mode %v, want read-only for the owner", info.Mode().Perm())
	case uint64(st.Nlink) != 1:
		t.Fatalf("tickets file: link count %d", st.Nlink)
	case id.size != int64(s.ticketsLen()):
		t.Fatalf("tickets file: length %d, want %d", id.size, s.ticketsLen())
	}
	if named, err := s.dir.Lstat("tickets"); err != nil || !os.SameFile(named, info) {
		t.Fatalf("tickets entry changed while it was opened: %v", natFixWorkerTClass(err))
	}
	return f
}

// tickets reads the verified tickets file: exactly its expected length, through a read bounded by that length plus
// one byte.
func (s *natFixWorkerTTrial) tickets(t *testing.T) []byte {
	t.Helper()
	f := s.openTickets(t)
	data, err := io.ReadAll(io.NewSectionReader(f, 0, int64(s.ticketsLen())+1))
	if err := errors.Join(err, f.Close()); err != nil || len(data) != s.ticketsLen() {
		t.Fatalf("tickets file: read %d bytes (%v), want %d", len(data), natFixWorkerTClass(err), s.ticketsLen())
	}
	return data
}

// ticket returns the ticket at index of role's bank.
func (s *natFixWorkerTTrial) ticket(t *testing.T, role NativeRole, index int) []byte {
	t.Helper()
	data := s.tickets(t)
	offset := index
	if role == NativeWorker {
		offset += s.versions
	}
	return data[2+offset*nativeSecretLen : 2+(offset+1)*nativeSecretLen]
}

// verifyImage verifies the staged image immediately before the exec, after every capture file exists. Through the
// held roots: the stage directory's entry and the held directory are still the retained, read-only directory, and
// the image entry, opened without following a link or blocking, is still the retained regular file, read-only and
// owner-executable, of the retained size and holding the linked build's bytes. Then the exact pathname the exec is
// given, and its parent, must name those same retained identities without a final symlink being followed. Failures
// name only the check and the error's class.
func (s *natFixWorkerTTrial) verifyImage(t *testing.T, h nativeHarness) {
	t.Helper()
	stage, err := h.held.Stat(".")
	if err != nil {
		t.Fatalf("state the held stage directory: %v", natFixWorkerTClass(err))
	}
	if named, err := os.Lstat(h.stage); err != nil || !named.IsDir() || !os.SameFile(named, stage) {
		t.Fatalf("stage directory path does not name the held stage directory: %v", natFixWorkerTClass(err))
	}
	if entry, err := h.held.Lstat(s.dirName); err != nil || !entry.IsDir() || !os.SameFile(entry, s.dirInfo) {
		t.Fatalf("staged directory entry is not the retained one: %v", natFixWorkerTClass(err))
	}
	held, err := s.dir.Stat(".")
	if err != nil || !held.IsDir() || !os.SameFile(held, s.dirInfo) || held.Mode().Perm()&0o222 != 0 {
		t.Fatalf("staged directory is not the retained read-only one: %v", natFixWorkerTClass(err))
	}
	f, err := s.dir.OpenFile(s.base, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open the staged image: %v", natFixWorkerTClass(err))
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	switch {
	case err != nil:
		t.Fatalf("state the staged image: %v", natFixWorkerTClass(err))
	case !info.Mode().IsRegular() || !os.SameFile(info, s.image):
		t.Fatalf("staged image is not the retained file")
	case info.Size() != s.image.Size():
		t.Fatalf("staged image size changed")
	case info.Mode().Perm()&0o222 != 0:
		t.Fatalf("staged image is writable")
	case info.Mode().Perm()&0o100 == 0:
		t.Fatalf("staged image is not owner-executable")
	}
	if _, err := readVerified(f, s.image.Size(), linkedNativeIdentity(t).digest); err != nil {
		t.Fatalf("staged image does not hold the linked build's bytes: %v", natFixWorkerTClass(err))
	}
	if parent, err := os.Lstat(filepath.Dir(s.path)); err != nil || !parent.IsDir() || !os.SameFile(parent, s.dirInfo) {
		t.Fatalf("parent of the exec pathname is not the retained directory: %v", natFixWorkerTClass(err))
	}
	if named, err := os.Lstat(s.path); err != nil || !named.Mode().IsRegular() || !os.SameFile(named, s.image) {
		t.Fatalf("exec pathname does not name the retained image: %v", natFixWorkerTClass(err))
	}
}

// dirHandle opens the retained staged directory itself, checked against its retained identity, so a chmod goes
// through the descriptor and never through a name.
func (s *natFixWorkerTTrial) dirHandle(t *testing.T) *os.File {
	t.Helper()
	d, err := s.dir.Open(".")
	if err != nil {
		t.Fatalf("open the staged directory handle: %v", natFixWorkerTClass(err))
	}
	natFixWorkerTCloseAtCleanup(t, d)
	if info, err := d.Stat(); err != nil || !os.SameFile(info, s.dirInfo) {
		t.Fatalf("staged directory handle is not the retained directory: %v", natFixWorkerTClass(err))
	}
	return d
}

// natFixWorkerTHandoff is the supervisor's side of one worker launch, every end of it created by the row.
type natFixWorkerTHandoff struct {
	report     *os.File      // Read end of the report pipe.
	liveness   *os.File      // Write end of the liveness pipe; closing it is the supervisor's departure.
	drain      *net.UnixConn // The row's end of the drain channel.
	port       uint16        // The port of the listener the launch inherits.
	generation string        // 32 lowercase hexadecimal digits.
	token      string        // 64 lowercase hexadecimal digits.
	files      []*os.File    // The child's ends for slots 3 to 6, in order.
}

func natFixWorkerTHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	return hex.EncodeToString(b)
}

// natFixWorkerTSocketPair returns both ends of a new connected Unix stream pair as files the row closes when it ends.
func natFixWorkerTSocketPair(t *testing.T, kind int) (*os.File, *os.File) {
	t.Helper()
	syscall.ForkLock.RLock() // Darwin has no atomic close-on-exec flag for a pair; no start may copy it meanwhile.
	fds, err := unix.Socketpair(unix.AF_UNIX, kind, 0)
	if err == nil {
		unix.CloseOnExec(fds[0])
		unix.CloseOnExec(fds[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("fixture error: socketpair: %v", natFixWorkerTClass(err))
	}
	a, b := os.NewFile(uintptr(fds[0]), "pair-a"), os.NewFile(uintptr(fds[1]), "pair-b")
	natFixWorkerTCloseAtCleanup(t, a)
	natFixWorkerTCloseAtCleanup(t, b)
	return a, b
}

// natFixWorkerTListener returns a duplicate of a new loopback IPv4 listener's descriptor for the launch, and its
// port. The row keeps its own listener open, and never accepts on it, until the row ends: the port every request is
// dialled to, and the token sent with it, stays the row's own socket even if the launch drops its copy.
func natFixWorkerTListener(t *testing.T) (*os.File, uint16) {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("fixture error: listen: %v", natFixWorkerTClass(err))
	}
	t.Cleanup(func() { _ = ln.Close() })
	f, err := ln.File()
	if err != nil {
		t.Fatalf("fixture error: listener descriptor: %v", natFixWorkerTClass(err))
	}
	natFixWorkerTCloseAtCleanup(t, f)
	return f, uint16(ln.Addr().(*net.TCPAddr).Port)
}

func natFixWorkerTPipe(t *testing.T) (r, w *os.File) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	natFixWorkerTCloseAtCleanup(t, r)
	natFixWorkerTCloseAtCleanup(t, w)
	return r, w
}

// natFixWorkerTNewHandoff creates the four inherited endpoints exactly as the supervisor hands them over.
func natFixWorkerTNewHandoff(t *testing.T) *natFixWorkerTHandoff {
	t.Helper()
	reportR, reportW := natFixWorkerTPipe(t)
	liveR, liveW := natFixWorkerTPipe(t)
	listener, port := natFixWorkerTListener(t)
	rowEnd, childEnd := natFixWorkerTSocketPair(t, unix.SOCK_STREAM)
	conn, err := net.FileConn(rowEnd)
	if err := errors.Join(err, rowEnd.Close()); err != nil {
		t.Fatalf("fixture error: drain channel: %v", natFixWorkerTClass(err))
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &natFixWorkerTHandoff{
		report: reportR, liveness: liveW, drain: conn.(*net.UnixConn), port: port,
		generation: natFixWorkerTHex(t, 16), token: natFixWorkerTHex(t, 32),
		files: []*os.File{reportW, liveR, listener, childEnd},
	}
}

// natFixWorkerTEnv is the shim's spawn profile for a worker: an explicit sandbox, usage disabled and the five
// handoff settings, with no fixture channel and no image key.
func natFixWorkerTEnv(h nativeHarness, port uint16, generation string) []string {
	return []string{
		"MODEL_GATEWAY_TEST_SANDBOX=" + h.env[sandboxKey],
		"CODEX_GATEWAY_USAGE_ENDPOINT=0",
		"CODEX_GATEWAY_WORKER_PORT=" + strconv.Itoa(int(port)),
		"MODEL_GATEWAY_CONTROL_FDS=3,4",
		"MODEL_GATEWAY_WORKER_LISTENER_FD=5",
		"MODEL_GATEWAY_WORKER_DRAIN_FD=6",
		"MODEL_GATEWAY_WORKER_GENERATION=" + generation,
	}
}

// natFixWorkerTStart starts an image with slots 3 to 6 taken from files, a nil entry leaving its slot closed in the
// child, and registers the owner at once. With s the staged image is verified after the capture files exist and
// immediately before the start, and its retained path is launched; without s path is the build image the row
// verified itself. The exit barrier follows the slots given, so it never occupies a slot under test. The row's
// copies of the child's ends are closed after the start, so the child holds the only write end of the report pipe
// and the only read end of the liveness pipe.
func natFixWorkerTStart(t *testing.T, h nativeHarness, s *natFixWorkerTTrial, path string, args, env []string, files []*os.File) (*nativeChild, *os.File, *os.File) {
	t.Helper()
	stdout, stderr := natFixWorkerTOutput(t, h, "stdout-"), natFixWorkerTOutput(t, h, "stderr-")
	if s != nil {
		s.verifyImage(t, h)
		path = s.path
	}
	cmd := &exec.Cmd{Path: path, Args: append([]string{path}, args...), Env: env, Dir: h.work, Stdout: stdout, Stderr: stderr, ExtraFiles: slices.Clone(files)}
	child := startNativeChild(t, cmd, true, 0)
	natFixWorkerTOwn(t, child)
	if s != nil {
		natFixWorkerTExecuted(t)
	}
	for _, f := range files {
		if f != nil {
			if err := f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
				t.Errorf("fixture error: %s", natFixWorkerTClass(err))
			}
		}
	}
	return child, stdout, stderr
}

// natFixWorkerTExecuted states what the row knows about the file the child executes. The image and the exec
// pathname were verified immediately before the start; observing the executed file itself would need a probe
// addressed by a process number, which no row makes, so nothing about it is asserted.
func natFixWorkerTExecuted(t *testing.T) {
	t.Helper()
	t.Logf("not proved on this system (%s): the executed image itself is not observed; the staged image and the exec pathname were verified immediately before the start", runtime.GOOS)
}

// natFixWorkerTDup returns a second descriptor for the same open file, for a slot the row reads back afterwards.
func natFixWorkerTDup(t *testing.T, f *os.File) *os.File {
	t.Helper()
	syscall.ForkLock.RLock()
	fd, err := unix.Dup(int(f.Fd()))
	if err == nil {
		unix.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	dup := os.NewFile(uintptr(fd), f.Name())
	natFixWorkerTCloseAtCleanup(t, dup)
	return dup
}

// natFixWorkerTAccept accepts the indexed ticket of role and closes the peer when the row ends.
func natFixWorkerTAccept(ctx context.Context, t *testing.T, trial *NativeTrial, role NativeRole, index int) (*NativePeer, error) {
	t.Helper()
	peer, err := natFixWorkerTGuard(t, "AcceptLaunch", func() (*NativePeer, error) { return trial.AcceptLaunch(ctx, role, index) })
	if peer != nil {
		t.Cleanup(func() { _ = peer.Close() })
	}
	return peer, err
}

// natFixWorkerTAdmitOwned accepts the worker ticket at index, requires that the peer is the owned child, and admits
// it for the handoff's generation and port.
func natFixWorkerTAdmitOwned(ctx context.Context, t *testing.T, trial *NativeTrial, index int, child *nativeChild, ho *natFixWorkerTHandoff, mode NativeWorkerMode) *NativePeer {
	t.Helper()
	peer, err := natFixWorkerTAccept(ctx, t, trial, NativeWorker, index)
	if err != nil {
		t.Fatalf("AcceptLaunch(worker, %d): %v (a fixture error, not a verdict, when this host's Unix peer credentials do not work)", index, natFixWorkerTClass(err))
	}
	if peer.PID() != child.cmd.Process.Pid {
		t.Fatalf("peer process %d is not the owned child %d", peer.PID(), child.cmd.Process.Pid)
	}
	id := NativeWorkerID{Generation: ho.generation, PID: child.cmd.Process.Pid, Port: ho.port}
	if err := natFixWorkerTGuardErr(t, "AdmitWorker", func() error { return peer.AdmitWorker(ctx, id, mode, ho.token) }); err != nil {
		t.Fatalf("AdmitWorker: %v", natFixWorkerTClass(err))
	}
	return peer
}

// natFixWorkerTRead reads r until its end of stream, bounded by limit plus one byte.
func natFixWorkerTRead(r nativeStream, limit int, deadline time.Time) (string, error) {
	if err := r.SetReadDeadline(deadline); err != nil {
		return "", err
	}
	data, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if len(data) > limit {
		return string(data), fmt.Errorf("more than %d bytes", limit)
	}
	return string(data), err
}

// natFixWorkerTListening is the exact report line of a launch.
func natFixWorkerTListening(port uint16, generation string) string {
	return `{"type":"listening","port":` + strconv.Itoa(int(port)) + `,"generation":"` + generation + "\"}\n"
}

func natFixWorkerTEvent(ctx context.Context, t *testing.T, peer *NativePeer) (NativeWorkerEvent, error) {
	t.Helper()
	return natFixWorkerTGuard(t, "ReadWorkerEvent", func() (NativeWorkerEvent, error) { return peer.ReadWorkerEvent(ctx) })
}

// natFixWorkerTShow describes an event for a message without any of its received fields, which come off the wire:
// with a zero want it says only that an event arrived, otherwise it names the fields that differ from want.
func natFixWorkerTShow(ev, want NativeWorkerEvent) string {
	if want == (NativeWorkerEvent{}) {
		return "an event"
	}
	var bad []string
	for _, f := range []struct {
		name string
		same bool
	}{
		{"kind", ev.Kind == want.Kind},
		{"generation", ev.Generation == want.Generation},
		{"process", ev.PID == want.PID},
		{"sequence", ev.Sequence == want.Sequence},
		{"reason", ev.Reason == want.Reason},
	} {
		if !f.same {
			bad = append(bad, f.name)
		}
	}
	return fmt.Sprintf("an event whose fields %v differ from the expected one", bad)
}

// natFixWorkerTWant requires that the next event is want.
func natFixWorkerTWant(ctx context.Context, t *testing.T, peer *NativePeer, want NativeWorkerEvent) {
	t.Helper()
	got, err := natFixWorkerTEvent(ctx, t, peer)
	if err != nil {
		t.Fatalf("ReadWorkerEvent: %v, want the expected event (kind %d, sequence %d)", natFixWorkerTClass(err), want.Kind, want.Sequence)
	}
	if got != want {
		t.Fatalf("ReadWorkerEvent returned %s (kind %d, sequence %d)", natFixWorkerTShow(got, want), want.Kind, want.Sequence)
	}
}

// natFixWorkerTLaunch is one admitted, ready worker launch owned by the row.
type natFixWorkerTLaunch struct {
	ho             *natFixWorkerTHandoff
	child          *nativeChild
	peer           *NativePeer
	stdout, stderr *os.File
}

func (l *natFixWorkerTLaunch) id(kind NativeWorkerEventKind, seq uint64) NativeWorkerEvent {
	return NativeWorkerEvent{Kind: kind, Generation: l.ho.generation, PID: l.child.cmd.Process.Pid, Sequence: seq}
}

// natFixWorkerTLaunchWorker creates a handoff and starts the verified staged image as serve-worker with it, without
// accepting or admitting anything.
func natFixWorkerTLaunchWorker(t *testing.T, h nativeHarness, s *natFixWorkerTTrial) *natFixWorkerTLaunch {
	t.Helper()
	ho := natFixWorkerTNewHandoff(t)
	child, stdout, stderr := natFixWorkerTStart(t, h, s, "", []string{"serve-worker"}, natFixWorkerTEnv(h, ho.port, ho.generation), ho.files)
	return &natFixWorkerTLaunch{ho: ho, child: child, stdout: stdout, stderr: stderr}
}

// natFixWorkerTServe launches the worker ticket at index of a prepared trial and requires the exact report, its end
// of stream and then READY with sequence 1.
func natFixWorkerTServe(ctx context.Context, t *testing.T, h nativeHarness, s *natFixWorkerTTrial, index int, mode NativeWorkerMode) *natFixWorkerTLaunch {
	t.Helper()
	l := natFixWorkerTLaunchWorker(t, h, s)
	l.peer = natFixWorkerTAdmitOwned(ctx, t, s.trial, index, l.child, l.ho, mode)
	deadline, _ := ctx.Deadline()
	report, err := natFixWorkerTRead(l.ho.report, natFixWorkerTReportLimit, deadline)
	if err != nil {
		t.Fatalf("report of %d bytes did not end: %v", len(report), natFixWorkerTClass(err))
	}
	if !natFixWorkerTSame(t, "report", report, natFixWorkerTListening(l.ho.port, l.ho.generation)) {
		t.FailNow()
	}
	natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerReady, 1))
	return l
}

// finish consumes the launch's wait status, logs it with the platform, and requires that the worker wrote nothing
// to its standard streams.
func (l *natFixWorkerTLaunch) finish(t *testing.T, deadline time.Time) nativeOutcome {
	t.Helper()
	outcome := natFixWorkerTFinish(t, l.child, deadline)
	t.Logf("%s: collected wait status %+v", runtime.GOOS, outcome)
	natFixWorkerTNoBytes(t, "worker standard output and error", natFixWorkerTReadHeld(t, l.stdout)+natFixWorkerTReadHeld(t, l.stderr))
	return outcome
}

// natFixWorkerTExchange sends one raw request to the worker's port and reads the answer until the end of stream.
func natFixWorkerTExchange(t *testing.T, port uint16, request string, deadline time.Time) string {
	t.Helper()
	conn := natFixWorkerTDial(t, port, deadline)
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatalf("write request: %v", natFixWorkerTClass(err))
	}
	answer, err := natFixWorkerTRead(conn, natFixWorkerTResponseLimit, deadline)
	if err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("read answer after %d bytes: %v", len(answer), natFixWorkerTClass(err))
	}
	return answer
}

func natFixWorkerTDial(t *testing.T, port uint16, deadline time.Time) *net.TCPConn {
	t.Helper()
	d := net.Dialer{Deadline: deadline}
	conn, err := d.Dial("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))))
	if err != nil {
		t.Fatalf("dial the worker's listener: %v", natFixWorkerTClass(err))
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	return conn.(*net.TCPConn)
}

// natFixWorkerTAnswer is what the specification fixes about an answer: status, the three headers, the body and CRLF
// framing. Header order, the HTTP minor version and further headers are not fixed.
type natFixWorkerTAnswer struct {
	Status        int
	ContentType   string
	ContentLength string
	Connection    string
	Body          string
	CRLF          bool
}

// natFixWorkerTParse reads the answer's head and body from the raw bytes, so no header is normalised away and every
// byte after the blank line counts as body.
func natFixWorkerTParse(t *testing.T, raw string) natFixWorkerTAnswer {
	t.Helper()
	head, body, found := strings.Cut(raw, "\r\n\r\n")
	lines := strings.Split(head, "\r\n")
	proto, rest, _ := strings.Cut(lines[0], " ")
	code, _, _ := strings.Cut(rest, " ")
	status, err := strconv.Atoi(code)
	if !found || !strings.HasPrefix(proto, "HTTP/1.") || err != nil || len(code) != 3 || status < 100 {
		t.Fatalf("answer of %d bytes is not an HTTP response", len(raw))
	}
	header := map[string][]string{}
	crlf := strings.Count(head, "\n") == strings.Count(head, "\r\n")
	for _, line := range lines[1:] {
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			t.Fatalf("answer has a malformed header line of %d bytes", len(line))
		}
		key := http.CanonicalHeaderKey(name)
		header[key] = append(header[key], strings.TrimSpace(value))
	}
	one := func(name string) string {
		if values := header[name]; len(values) == 1 {
			return values[0]
		}
		return "\x00" + strconv.Itoa(len(header[name])) + " values" // Missing or repeated: never equal to an expected value.
	}
	return natFixWorkerTAnswer{
		Status: status, ContentType: one("Content-Type"), ContentLength: one("Content-Length"),
		Connection: one("Connection"), Body: body, CRLF: crlf,
	}
}

// differ names the fields of a that differ from want; it never returns their values, which come from the worker.
func (a natFixWorkerTAnswer) differ(want natFixWorkerTAnswer) []string {
	var bad []string
	for _, f := range []struct {
		name string
		same bool
	}{
		{"status", a.Status == want.Status},
		{"Content-Type", a.ContentType == want.ContentType},
		{"Content-Length", a.ContentLength == want.ContentLength},
		{"Connection", a.Connection == want.Connection},
		{"body", a.Body == want.Body},
		{"CRLF framing", a.CRLF == want.CRLF},
	} {
		if !f.same {
			bad = append(bad, f.name)
		}
	}
	return bad
}

func natFixWorkerTJSON(status int, body string) natFixWorkerTAnswer {
	return natFixWorkerTAnswer{Status: status, ContentType: "application/json", ContentLength: strconv.Itoa(len(body)), Connection: "close", Body: body, CRLF: true}
}

// natFixWorkerTDrainRequest is a complete drain request with the given token, as the supervisor sends it.
func natFixWorkerTDrainRequest(port uint16, token string) string {
	return "POST /drain HTTP/1.1\r\nHost: 127.0.0.1:" + strconv.Itoa(int(port)) + "\r\nContent-Type: application/json\r\nX-Model-Gateway-Control-Token: " + token + "\r\nContent-Length: 2\r\n\r\n{}"
}

func natFixWorkerTHealthRequest(port uint16) string {
	return "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:" + strconv.Itoa(int(port)) + "\r\n\r\n"
}

// natFixWorkerTDrainLine is one drain channel message for generation.
func natFixWorkerTDrainLine(kind, generation string) string {
	return `{"type":"` + kind + `","generation":"` + generation + "\"}\n"
}

// natFixWorkerTNotice reads exactly the expected notice from the drain channel.
func natFixWorkerTNotice(t *testing.T, conn *net.UnixConn, want string, deadline time.Time) {
	t.Helper()
	if err := conn.SetReadDeadline(deadline); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	got := make([]byte, len(want))
	if n, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("drain notice: read %d of %d bytes: %v", n, len(want), natFixWorkerTClass(err))
	}
	if !natFixWorkerTSame(t, "drain notice", string(got), want) {
		t.FailNow()
	}
}

// natFixWorkerTFrame is one frame in the fixture's header format.
func natFixWorkerTFrame(role NativeRole, op byte, length int, payload []byte) []byte {
	frame := make([]byte, nativeFrameHeader, nativeFrameHeader+len(payload))
	copy(frame, "MGWF")
	frame[4], frame[5], frame[6] = 1, byte(role), op
	binary.BigEndian.PutUint16(frame[8:], uint16(length))
	return append(frame, payload...)
}

// natFixWorkerTEventFrame is a worker event frame: generation, process ID and sequence number, big-endian.
func natFixWorkerTEventFrame(op byte, generation string, pid int, seq uint64) []byte {
	payload := make([]byte, natFixWorkerTEventLen)
	if _, err := hex.Decode(payload[:16], []byte(generation)); err != nil {
		panic(err)
	}
	binary.BigEndian.PutUint32(payload[16:], uint32(pid))
	binary.BigEndian.PutUint64(payload[20:], seq)
	return natFixWorkerTFrame(NativeWorker, op, len(payload), payload)
}

// natFixWorkerTCounted counts the bytes read through it, so a reader can tell a close with no byte from a partial
// or oversize frame.
type natFixWorkerTCounted struct {
	r io.Reader
	n int
}

func (c *natFixWorkerTCounted) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

// natFixWorkerTReadFrame reads one frame in the fixture's header format, refusing an advertised payload over the
// protocol's limit before reading it. The caller sets the deadline.
func natFixWorkerTReadFrame(r io.Reader) ([]byte, error) {
	header := make([]byte, nativeFrameHeader)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	size := int(binary.BigEndian.Uint16(header[8:]))
	if size > nativeMaxPayload {
		return nil, fmt.Errorf("advertised payload of %d bytes is over the limit", size)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return append(header, payload...), nil
}

// natFixWorkerTFrameFields names the header fields of frame that differ from the expected role, opcode and payload
// length; it never returns frame bytes.
func natFixWorkerTFrameFields(frame []byte, role NativeRole, op byte, length int) []string {
	var bad []string
	if len(frame) < nativeFrameHeader {
		return []string{"header length"}
	}
	if string(frame[:4]) != "MGWF" || frame[4] != 1 || frame[7] != 0 {
		bad = append(bad, "magic, version or reserved byte")
	}
	if frame[5] != byte(role) {
		bad = append(bad, "role")
	}
	if frame[6] != op {
		bad = append(bad, "opcode")
	}
	if int(binary.BigEndian.Uint16(frame[8:])) != length || len(frame) != nativeFrameHeader+length {
		bad = append(bad, "payload length")
	}
	return bad
}

// natFixWorkerTSeamPID is the process ID a seam peer is bound to. It is only data in frames: no process is addressed
// by it, and nothing checks it against the kernel.
const natFixWorkerTSeamPID = 4242

// natFixWorkerTSeam returns a peer in the authenticated state over one end of a new connected stream pair, and the
// row's end. It is the test-local seam for the worker protocol's codecs: AdmitWorker, ReadWorkerEvent and
// ExitWorker are exercised against bytes the row writes and reads, without a launch, a ticket or an accepted
// connection. The peer belongs to the prepared trial; both ends close when the row ends.
func natFixWorkerTSeam(t *testing.T, trial *NativeTrial, role NativeRole) (*NativePeer, *net.UnixConn) {
	t.Helper()
	a, b := natFixWorkerTSocketPair(t, unix.SOCK_STREAM)
	conns := make([]*net.UnixConn, 2)
	for i, f := range []*os.File{a, b} {
		c, err := net.FileConn(f)
		if err := errors.Join(err, f.Close()); err != nil {
			t.Fatalf("fixture error: seam connection: %v", natFixWorkerTClass(err))
		}
		conns[i] = c.(*net.UnixConn)
		t.Cleanup(func() { _ = c.Close() })
	}
	peer := &NativePeer{trial: trial, conn: conns[0], role: role, pid: natFixWorkerTSeamPID, end: time.Now().Add(natFixWorkerTRowLimit), state: nativeAuthenticated}
	return peer, conns[1]
}

// natFixWorkerTEOF requires that the peer closed the row's end of a seam with no byte before it: an end of stream, or
// a reset (a close with bytes the peer left unread), each after zero bytes. A deadline is never a close.
func natFixWorkerTEOF(t *testing.T, row *net.UnixConn, what string) {
	t.Helper()
	got, err := natFixWorkerTRead(row, 0, time.Now().Add(natFixWorkerTNoIO))
	switch {
	case len(got) != 0:
		t.Errorf("%s: the peer sent %d more bytes", what, len(got))
	case err != nil && !errors.Is(err, syscall.ECONNRESET):
		t.Errorf("%s: the peer did not close (%v)", what, natFixWorkerTClass(err))
	}
}

// natFixWorkerTWrite writes frames to the row's end with a deadline.
func natFixWorkerTWrite(t *testing.T, row *net.UnixConn, frames ...[]byte) {
	t.Helper()
	if err := row.SetWriteDeadline(time.Now().Add(natFixWorkerTRowLimit)); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	for _, frame := range frames {
		if _, err := row.Write(frame); err != nil {
			t.Fatalf("write a scripted frame: %v", natFixWorkerTClass(err))
		}
	}
}

// natFixWorkerTStaged matches the staged basename: format version, role, controller process, trial ID and the
// tickets file's device and inode, every number in canonical decimal.
var natFixWorkerTStaged = regexp.MustCompile(`^mgwf1\.w\.(0|[1-9][0-9]*)\.([0-9a-f]{32})\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)

func TestNativeWorkerPrepare(t *testing.T) {
	tests := map[string]struct {
		versions, workers int
		wantErr           bool
	}{
		"success: one worker ticket and an empty version bank":    {versions: 0, workers: 1},
		"success: one version ticket and an empty worker bank":    {versions: 1, workers: 0},
		"success: sixteen tickets in each bank":                   {versions: 16, workers: 16},
		"error: two empty banks are refused":                      {versions: 0, workers: 0, wantErr: true},
		"error: a negative version count is refused":              {versions: -1, workers: 1, wantErr: true},
		"error: seventeen worker tickets are refused":             {versions: 0, workers: 17, wantErr: true},
		"error: seventeen version tickets are refused":            {versions: 17, workers: 1, wantErr: true},
		"error: a count that wraps to one as a byte is refused":   {versions: 0, workers: 257, wantErr: true},
		"error: a negative worker count with versions is refused": {versions: 1, workers: -1, wantErr: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			if tt.wantErr {
				// A budget the fixture cannot encode must not stage a launcher: the wrong implementation clamps
				// or truncates the count and stages anyway.
				trial, err := natFixWorkerTGuard(t, "PrepareNativeWorker", func() (*NativeTrial, error) {
					return PrepareNativeWorker(h.env, h.stage, tt.versions, tt.workers)
				})
				if err == nil {
					natFixWorkerTLogClose(t, trial)
					t.Fatalf("PrepareNativeWorker(%d, %d) succeeded, want a refusal", tt.versions, tt.workers)
				}
				entries, err := fs.ReadDir(h.held.FS(), ".")
				if err != nil || len(entries) != 0 {
					t.Errorf("stage directory after a refused budget holds %d entries (%v), want none", len(entries), natFixWorkerTClass(err))
				}
				return
			}
			// The tickets file is the controller's own read-only, single-link regular file of the length the budget
			// gives, at the identity the staged basename names; openTickets fails the row on any of these. A wrong
			// version that leaves it writable, linked elsewhere or misnamed is caught there.
			s := natFixWorkerTPrepare(t, h, tt.versions, tt.workers)
			if m := natFixWorkerTStaged.FindStringSubmatch(s.base); m[1] != strconv.Itoa(os.Getpid()) {
				t.Errorf("the staged basename names another controller, want this process")
			}
			data := s.tickets(t)
			natFixWorkerTSame(t, "tickets file bank counts", string(data[:2]), string([]byte{byte(tt.versions), byte(tt.workers)}))
			seen := map[string]bool{strings.Repeat("\x00", nativeSecretLen): true}
			for i := 2; i < len(data); i += nativeSecretLen {
				ticket := string(data[i : i+nativeSecretLen])
				if seen[ticket] {
					t.Errorf("ticket %d is zero or repeats an earlier one", (i-2)/nativeSecretLen)
				}
				if strings.Contains(s.base, hex.EncodeToString(data[i:i+nativeSecretLen])) {
					t.Errorf("staged basename discloses ticket %d", (i-2)/nativeSecretLen)
				}
				seen[ticket] = true
			}
			if err := s.trial.Close(); err != nil {
				t.Fatalf("Close: %v", natFixWorkerTClass(err))
			}
			// Close removes the tickets file and its directory; only "no such file" proves either absent.
			if _, err := s.dir.Lstat("tickets"); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("tickets entry after Close: %v, want it removed", natFixWorkerTClass(err))
			}
			if _, err := h.held.Lstat(s.dirName); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("staged directory after Close: %v, want it removed", natFixWorkerTClass(err))
			}
		})
	}
}

// natFixWorkerTRefusedQuickly requires that AcceptLaunch refuses at once with want: no connection is pending, so a
// call that waited on the listener would run into its row limit instead.
func natFixWorkerTRefusedQuickly(t *testing.T, trial *NativeTrial, role NativeRole, index int, want error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
	defer cancel()
	start := time.Now()
	_, err := natFixWorkerTAccept(ctx, t, trial, role, index)
	if elapsed := time.Since(start); elapsed > natFixWorkerTNoIO {
		t.Errorf("AcceptLaunch(%q, %d) took %v, want a refusal within %v before any listener I/O", rune(role), index, elapsed, natFixWorkerTNoIO)
	}
	if !errors.Is(err, want) {
		t.Errorf("AcceptLaunch(%q, %d) = %v, want %v", rune(role), index, natFixWorkerTClass(err), want)
	}
	if !errors.Is(want, ErrNativeCapabilityConsumed) && errors.Is(err, ErrNativeCapabilityConsumed) {
		t.Errorf("AcceptLaunch(%q, %d) reported a consumed ticket for a ticket that never existed", rune(role), index)
	}
}

// natFixWorkerTPending watches the trial's listener, without accepting, until a connection is queued on it or until
// passes, and reports whether one was. Only POLLIN counts as a queued connection; POLLHUP, POLLERR or POLLNVAL on a
// listening socket, or a failing poll, ends the row as a fixture failure, so "nothing queued" is only ever the
// answer of a working watch.
func natFixWorkerTPending(t *testing.T, s *natFixWorkerTTrial, until time.Time) bool {
	t.Helper()
	raw, err := s.trial.listener.SyscallConn()
	if err != nil {
		t.Fatalf("fixture error: the trial listener's descriptor: %s", natFixWorkerTClass(err))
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
			t.Fatalf("fixture error: watch the trial listener: %s", natFixWorkerTClass(err))
		}
		switch {
		case pollErr != nil && !errors.Is(pollErr, unix.EINTR):
			t.Fatalf("fixture error: watch the trial listener: %s", natFixWorkerTClass(pollErr))
		case revents&(unix.POLLHUP|unix.POLLERR|unix.POLLNVAL) != 0:
			t.Fatalf("fixture error: the trial listener reported an error condition, not a queued connection")
		case revents&unix.POLLIN != 0:
			return true
		case wait == 0:
			return false
		}
	}
}

// natFixWorkerTNoBytes requires that what received nothing. Received bytes are never printed: a faulty worker could
// echo a token into them.
func natFixWorkerTNoBytes(t *testing.T, what, got string) {
	t.Helper()
	if got != "" {
		t.Errorf("%s: %d bytes, want none", what, len(got))
	}
}

// natFixWorkerTSame compares received bytes with the expected ones privately and reports only the lengths.
func natFixWorkerTSame(t *testing.T, what, got, want string) bool {
	t.Helper()
	if got != want {
		t.Errorf("%s: %d bytes differ from the expected %d bytes", what, len(got), len(want))
		return false
	}
	return true
}

// natFixWorkerTWatchedControl launches a worker, requires that the listener watch sees it queued within its
// handshake window, and authenticates it on the worker ticket at index as the owned child. It proves the watch a
// row then relies on for "no connection" works on this host, with this trial.
func natFixWorkerTWatchedControl(t *testing.T, h nativeHarness, s *natFixWorkerTTrial, index int) {
	t.Helper()
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	control := natFixWorkerTLaunchWorker(t, h, s)
	if !natFixWorkerTPending(t, s, control.child.start.Add(natFixWorkerTHandshake+natFixWorkerTHandshakeMargin)) {
		t.Fatalf("fixture error: the control launch was not seen queued within its handshake window; the watch cannot decide")
	}
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, index)
	if err != nil || peer.PID() != control.child.cmd.Process.Pid {
		t.Fatalf("fixture error: the control launch did not authenticate as the owned child (%v)", natFixWorkerTClass(err))
	}
	_ = peer.Close() // The control then ends on its own, as a controller loss before admission.
	control.finish(t, deadline)
}

// natFixWorkerTNoConnection requires that a launch never connects. The listener watch, proven by a control, stays
// active through the launch's whole handshake window and on until the launch's own end is observed on its exit
// barrier within the margin, and it is consulted once more after that end: since nothing accepts, a connection made
// at any time before the end is still queued then. A launch that has not ended by then is inconclusive.
func natFixWorkerTNoConnection(t *testing.T, s *natFixWorkerTTrial, child *nativeChild) {
	t.Helper()
	if natFixWorkerTPending(t, s, child.start.Add(natFixWorkerTHandshake+natFixWorkerTHandshakeMargin)) {
		t.Errorf("the launch connected to the trial's listener")
		return
	}
	last := time.Now().Add(natFixWorkerTHandshakeMargin)
	for {
		if natFixWorkerTPending(t, s, time.Now().Add(50*time.Millisecond)) {
			t.Errorf("the launch connected to the trial's listener")
			return
		}
		n, class := natFixWorkerTBarrierOnce(child, time.Now().Add(50*time.Millisecond))
		switch {
		case class == "end":
			if natFixWorkerTPending(t, s, time.Now()) {
				t.Errorf("the launch connected to the trial's listener")
			}
			return
		case class != "deadline" || n != 0:
			t.Errorf("fixture error: exit barrier %s after %d bytes", class, n)
			return
		case time.Now().After(last):
			t.Errorf("fixture error: the launch had not ended %v after its start, past its handshake window; inconclusive, never a pass", time.Since(child.start))
			return
		}
	}
}

func TestNativeWorkerAdmissionBudget(t *testing.T) {
	tests := map[string]struct {
		versions, workers int
		run               func(t *testing.T, h nativeHarness, s *natFixWorkerTTrial)
	}{
		"error: an index beyond the worker bank is refused before any listener I/O": {
			versions: 1, workers: 1,
			run: func(t *testing.T, h nativeHarness, s *natFixWorkerTTrial) {
				natFixWorkerTRefusedUntouched(t, h, s, NativeWorker, 1, ErrNativeProtocol, 0)
			},
		},
		"error: a negative index is refused before any listener I/O": {
			versions: 0, workers: 1,
			run: func(t *testing.T, h nativeHarness, s *natFixWorkerTTrial) {
				natFixWorkerTRefusedUntouched(t, h, s, NativeWorker, -1, ErrNativeProtocol, 0)
			},
		},
		"error: a role with a zero count is refused before any listener I/O": {
			versions: 0, workers: 1,
			run: func(t *testing.T, h nativeHarness, s *natFixWorkerTTrial) {
				natFixWorkerTRefusedUntouched(t, h, s, NativeVersion, 0, ErrNativeProtocol, 0)
			},
		},
		"error: a role outside the worker family is refused before any listener I/O": {
			versions: 1, workers: 1,
			run: func(t *testing.T, h nativeHarness, s *natFixWorkerTTrial) {
				natFixWorkerTRefusedUntouched(t, h, s, NativeStandIn, 0, ErrNativeProtocol, 0)
			},
		},
		"error: an expectation that saw no connection is cancelled for good": {
			versions: 0, workers: 2,
			run: func(t *testing.T, h nativeHarness, s *natFixWorkerTTrial) {
				// A wrong implementation leaves the ticket pending after a timeout, so a later child completes it.
				ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTMiss)
				defer cancel()
				if _, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0); err == nil {
					t.Fatalf("AcceptLaunch without a connection succeeded")
				}
				natFixWorkerTRefusedUntouched(t, h, s, NativeWorker, 0, ErrNativeCapabilityConsumed, 1)
			},
		},
		"error: a version launch accepted for a worker ticket is refused and burns that ticket": {
			versions: 1, workers: 2,
			run: func(t *testing.T, h nativeHarness, s *natFixWorkerTTrial) {
				// The version launch reads a CHALLENGE under the worker role and never authenticates. A wrong
				// implementation restores the ticket after the refused authentication.
				deadline := time.Now().Add(natFixWorkerTRowLimit)
				ctx, cancel := context.WithDeadline(t.Context(), deadline)
				defer cancel()
				version, stdout, stderr := natFixWorkerTStart(t, h, s, "", []string{"version"}, []string{}, nil)
				if _, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0); !natFixWorkerTRejected(err) {
					t.Errorf("AcceptLaunch(worker, 0) for the version launch = %v, want a refusal wrapping %v", natFixWorkerTClass(err), ErrNativeProtocol)
				}
				outcome := natFixWorkerTFinish(t, version, deadline)
				t.Logf("%s: version launch collected %+v", runtime.GOOS, outcome)
				if !outcome.Exited || outcome.Code == 0 {
					t.Errorf("version launch outcome = %+v, want a normal exit with a nonzero status", outcome)
				}
				natFixWorkerTNoBytes(t, "version launch output", natFixWorkerTReadHeld(t, stdout)+natFixWorkerTReadHeld(t, stderr))
				natFixWorkerTRefusedUntouched(t, h, s, NativeWorker, 0, ErrNativeCapabilityConsumed, 1)
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			tt.run(t, h, natFixWorkerTPrepare(t, h, tt.versions, tt.workers))
		})
	}
}

// natFixWorkerTDialTrial dials the trial's own listening address, as the listener reports it, with deadline.
func natFixWorkerTDialTrial(t *testing.T, s *natFixWorkerTTrial, deadline time.Time) (*net.UnixConn, error) {
	t.Helper()
	addr, ok := s.trial.listener.Addr().(*net.UnixAddr)
	if !ok {
		t.Fatalf("fixture error: the trial's listener has no Unix address")
	}
	d := net.Dialer{Deadline: deadline}
	c, err := d.Dial("unix", addr.String())
	if err != nil {
		return nil, err
	}
	conn := c.(*net.UnixConn)
	if err := conn.SetDeadline(deadline); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// natFixWorkerTClient is a row-owned client of the trial's listener that never authenticates successfully. It is run
// on its own goroutine, which recovers a panic and reports only field names; the row closes the connection and
// joins the goroutine on every return.
type natFixWorkerTClient struct {
	conn  *net.UnixConn
	done  chan []string
	ended chan struct{}
}

// natFixWorkerTStartClient dials the trial and runs step on the connection. The connection is closed and the
// goroutine joined when the row ends, and earlier through join.
func natFixWorkerTStartClient(t *testing.T, s *natFixWorkerTTrial, step func(conn *net.UnixConn) []string) *natFixWorkerTClient {
	t.Helper()
	conn, err := natFixWorkerTDialTrial(t, s, time.Now().Add(natFixWorkerTRowLimit))
	if err != nil {
		t.Fatalf("fixture error: dial the trial's listener: %v", natFixWorkerTClass(err))
	}
	c := &natFixWorkerTClient{conn: conn, done: make(chan []string, 1), ended: make(chan struct{})}
	t.Cleanup(func() { c.join(t) })
	go func() {
		defer close(c.ended)
		var bad []string
		defer func() {
			if fault := recover(); fault != nil {
				bad = append(bad, "the client panicked")
			}
			_ = conn.Close()
			c.done <- bad
		}()
		bad = step(conn)
	}()
	return c
}

// join closes the client's connection and waits for its goroutine within the join bound; it returns what the
// client reported, or nil once it was already collected.
func (c *natFixWorkerTClient) join(t *testing.T) []string {
	t.Helper()
	_ = c.conn.Close()
	timer := time.NewTimer(natFixWorkerTJoin)
	defer timer.Stop()
	select {
	case <-c.ended:
	case <-timer.C:
		t.Errorf("fixture error: the row's client did not end within %v of its close", natFixWorkerTJoin)
		return nil
	}
	select {
	case bad := <-c.done:
		return bad
	default:
		return nil
	}
}

// result waits within bound for the client to finish on its own, without closing its connection first, so the
// client observes the controller's own end of the exchange; it returns what the client reported. Only a client that
// has not finished is closed and joined, and that is a failure.
func (c *natFixWorkerTClient) result(t *testing.T, bound time.Duration) []string {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case bad := <-c.done:
		<-c.ended // The goroutine closes ended right after it reported.
		return bad
	case <-timer.C:
		c.join(t)
		return []string{"the client did not finish on its own"}
	}
}

// natFixWorkerTChallenge reads one CHALLENGE for the worker role and returns the index it names and its nonce, or
// the names of the fields that differ.
func natFixWorkerTChallenge(conn *net.UnixConn) (byte, []byte, []string) {
	frame, err := natFixWorkerTReadFrame(conn)
	if err != nil {
		return 0, nil, []string{"no CHALLENGE"}
	}
	if bad := natFixWorkerTFrameFields(frame, NativeWorker, natFixWorkerTOpChallenge, 1+nativeSecretLen); bad != nil {
		return 0, nil, bad
	}
	return frame[nativeFrameHeader], frame[nativeFrameHeader+1:], nil
}

// natFixWorkerTAuthExchange runs one AUTH comparison at the controller's own comparison seam: a peer of trial in the
// state AcceptLaunch leaves it in right after accepting, over a row-owned connected pair, authenticated against
// capability by (*NativePeer).authenticate. The row's client on the other end reads the CHALLENGE, builds the AUTH
// from it with real values (nonce, presented ticket, this process as the kernel sees it, linked tag), lets alter
// change exactly one field, and writes it. It returns what the client reported and the comparison's result; the
// client goroutine is joined before it returns.
func natFixWorkerTAuthExchange(t *testing.T, trial *NativeTrial, capability [nativeSecretLen]byte, presented []byte, alter func(auth []byte)) ([]string, error) {
	t.Helper()
	a, b := natFixWorkerTSocketPair(t, unix.SOCK_STREAM)
	conns := make([]*net.UnixConn, 2)
	for i, f := range []*os.File{a, b} {
		c, err := net.FileConn(f)
		if err := errors.Join(err, f.Close()); err != nil {
			t.Fatalf("fixture error: seam connection: %s", natFixWorkerTClass(err))
		}
		conns[i] = c.(*net.UnixConn)
		t.Cleanup(func() { _ = c.Close() })
	}
	deadline := time.Now().Add(natFixWorkerTNoIO)
	peer := &NativePeer{trial: trial, conn: conns[0], role: NativeWorker, end: time.Now().Add(natFixWorkerTRowLimit)}
	row := conns[1]
	tag := trial.id.tag
	done := make(chan []string, 1)
	ended := make(chan struct{})
	// Registered before the client starts and before the comparison runs, so a guarded panic of the comparison that
	// ends the row still closes both raw ends and joins the client under one bound; on the normal path the client
	// has already ended and this does nothing.
	t.Cleanup(func() {
		select {
		case <-ended:
			return
		default:
		}
		_ = row.Close()
		_ = conns[0].Close()
		select {
		case <-ended:
		case <-time.After(natFixWorkerTJoin):
			t.Errorf("fixture error: the row's client did not end within %v of closing both ends; not runnable", natFixWorkerTJoin)
		}
	})
	go func() {
		defer close(ended)
		var bad []string
		defer func() {
			if recover() != nil {
				bad = append(bad, "the client panicked")
			}
			done <- bad
		}()
		if err := row.SetDeadline(deadline); err != nil {
			bad = []string{"deadline"}
			return
		}
		frame, err := natFixWorkerTReadFrame(row)
		if err != nil {
			bad = []string{"no CHALLENGE"}
			return
		}
		if bad = natFixWorkerTFrameFields(frame, NativeWorker, natFixWorkerTOpChallenge, nativeSecretLen); bad != nil {
			return
		}
		auth := slices.Concat(frame[nativeFrameHeader:], presented, binary.BigEndian.AppendUint32(nil, uint32(os.Getpid())), tag[:])
		if alter != nil {
			alter(auth)
		}
		if _, err := row.Write(natFixWorkerTFrame(NativeWorker, natFixWorkerTOpAuth, len(auth), auth)); err != nil {
			bad = []string{"AUTH write"}
		}
	}()
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	err := natFixWorkerTGuardErr(t, "authenticate", func() error { return peer.authenticate(ctx, capability, deadline) })
	timer := time.NewTimer(natFixWorkerTJoin)
	defer timer.Stop()
	select {
	case bad := <-done:
		return bad, err
	case <-timer.C:
		_ = row.Close()
		_ = conns[0].Close()
		select {
		case bad := <-done:
			return append(bad, "the client ended only after its connection was closed"), err
		case <-time.After(natFixWorkerTJoin):
			t.Fatalf("fixture error: the row's client did not end within %v of closing both ends; not runnable", natFixWorkerTJoin)
		}
	}
	return nil, err
}

func TestNativeWorkerAuthenticationSeam(t *testing.T) {
	// One comparison seam: the controller's own AUTH comparison, (*NativePeer).authenticate, on a peer in the state
	// AcceptLaunch leaves it in after accepting. The control and each variation use the same trial, the same
	// selected capability (worker ticket 1) and the same deadline; the control's AUTH must be accepted, and the same
	// AUTH with exactly one field changed must be refused with a protocol rejection that is not a deadline. No
	// public admission is involved, so nothing depends on whether AcceptLaunch would accept this process.
	tests := map[string]struct {
		alter func(auth, other []byte)
	}{
		"error: a ticket presented for another index never authenticates": {alter: func(auth, other []byte) { copy(auth[nativeSecretLen:2*nativeSecretLen], other) }},
		"error: an altered challenge never authenticates":                 {alter: func(auth, _ []byte) { auth[0] ^= 1 }},
		"error: an altered tag never authenticates":                       {alter: func(auth, _ []byte) { auth[len(auth)-1] ^= 1 }},
		"error: a claimed process other than the kernel peer never authenticates": {alter: func(auth, _ []byte) {
			binary.BigEndian.PutUint32(auth[2*nativeSecretLen:], binary.BigEndian.Uint32(auth[2*nativeSecretLen:])+1)
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 2)
			other, selected := s.ticket(t, NativeWorker, 0), s.ticket(t, NativeWorker, 1)
			var capability [nativeSecretLen]byte
			copy(capability[:], selected)
			if bad, err := natFixWorkerTAuthExchange(t, s.trial, capability, selected, nil); err != nil || bad != nil {
				t.Fatalf("fixture error: the unaltered control AUTH was not accepted at the comparison seam (%s; client %v)", natFixWorkerTClass(err), bad)
			}
			bad, err := natFixWorkerTAuthExchange(t, s.trial, capability, selected, func(auth []byte) { tt.alter(auth, other) })
			if bad != nil {
				t.Errorf("the row's client: %v", bad)
			}
			if !natFixWorkerTRejected(err) {
				t.Errorf("the comparison returned %s for an AUTH with one altered field, want a protocol rejection that is not a deadline", natFixWorkerTClass(err))
			}
		})
	}
}

// natFixWorkerTRefusedUntouched requires that AcceptLaunch(role, index) is refused with want while a launch is
// queued, and that the same launch is then accepted for the worker ticket at valid: a refusal that did listener I/O
// would have consumed the queued connection.
func natFixWorkerTRefusedUntouched(t *testing.T, h nativeHarness, s *natFixWorkerTTrial, role NativeRole, index int, want error, valid int) {
	t.Helper()
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	l := natFixWorkerTLaunchWorker(t, h, s)
	// The launch must already be queued when the invalid call is made, or an untouched queue would prove nothing.
	if !natFixWorkerTPending(t, s, l.child.start.Add(natFixWorkerTHandshake+natFixWorkerTHandshakeMargin)) {
		t.Fatalf("fixture error: hosted condition not met: the launch did not connect within its handshake window; inconclusive, never a pass")
	}
	natFixWorkerTRefusedQuickly(t, s.trial, role, index, want)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, valid)
	switch {
	case err != nil:
		t.Errorf("AcceptLaunch(worker, %d) after the refusal: %v, want the queued launch untouched", valid, natFixWorkerTClass(err))
	case peer.PID() != l.child.cmd.Process.Pid:
		t.Errorf("AcceptLaunch(worker, %d) accepted process %d, want the queued launch %d", valid, peer.PID(), l.child.cmd.Process.Pid)
	}
	if peer != nil {
		_ = peer.Close() // The launch then ends on its own, as a controller loss before admission.
	}
	l.finish(t, deadline)
}

const (
	natFixWorkerTGeneration = "0123456789abcdef0123456789abcdef"
	natFixWorkerTOther      = "fedcba9876543210fedcba9876543210"
	natFixWorkerTToken      = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	natFixWorkerTPort       = 40001 // Only data in a seam ADMIT frame: nothing is dialled.
)

func natFixWorkerTMustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

// natFixWorkerTAdmitSeam admits a seam peer in stay mode and requires the ADMIT frame exactly: mode, generation,
// port and token, big-endian, under the worker role. A mismatch names the field, never the bytes.
func natFixWorkerTAdmitSeam(ctx context.Context, t *testing.T, trial *NativeTrial) (*NativePeer, *net.UnixConn) {
	t.Helper()
	peer, row := natFixWorkerTSeam(t, trial, NativeWorker)
	id := NativeWorkerID{Generation: natFixWorkerTGeneration, PID: natFixWorkerTSeamPID, Port: natFixWorkerTPort}
	if err := natFixWorkerTGuardErr(t, "AdmitWorker", func() error { return peer.AdmitWorker(ctx, id, NativeStayAfterTERM, natFixWorkerTToken) }); err != nil {
		t.Fatalf("AdmitWorker: %v", natFixWorkerTClass(err))
	}
	if err := row.SetReadDeadline(time.Now().Add(natFixWorkerTNoIO)); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	admit, err := natFixWorkerTReadFrame(row)
	if err != nil {
		t.Fatalf("ADMIT frame: %v", natFixWorkerTClass(err))
	}
	if bad := natFixWorkerTFrameFields(admit, NativeWorker, natFixWorkerTOpAdmit, natFixWorkerTAdmitLen); bad != nil {
		t.Fatalf("ADMIT frame: %v differ", bad)
	}
	p := admit[nativeFrameHeader:]
	for _, f := range []struct {
		name      string
		got, want []byte
	}{
		{"mode", p[:1], []byte{byte(NativeStayAfterTERM)}},
		{"generation", p[1:17], natFixWorkerTMustHex(natFixWorkerTGeneration)},
		{"port", p[17:19], binary.BigEndian.AppendUint16(nil, natFixWorkerTPort)},
		{"token", p[19:], natFixWorkerTMustHex(natFixWorkerTToken)},
	} {
		if string(f.got) != string(f.want) {
			t.Errorf("ADMIT frame: the %s field differs", f.name)
		}
	}
	return peer, row
}

func TestNativeWorkerEventReader(t *testing.T) {
	pid := natFixWorkerTSeamPID
	ev := func(op byte, seq uint64) []byte {
		return natFixWorkerTEventFrame(op, natFixWorkerTGeneration, pid, seq)
	}
	want := func(kind NativeWorkerEventKind, seq uint64) NativeWorkerEvent {
		return NativeWorkerEvent{Kind: kind, Generation: natFixWorkerTGeneration, PID: pid, Sequence: seq}
	}
	refused := func(reason byte) []byte {
		return natFixWorkerTFrame(NativeWorker, natFixWorkerTOpRefused, 1, []byte{reason})
	}
	resized := func(n int) []byte {
		payload := ev(natFixWorkerTOpReady, 1)[nativeFrameHeader:]
		if n < len(payload) {
			payload = payload[:n]
		} else {
			payload = append(payload, make([]byte, n-len(payload))...)
		}
		return natFixWorkerTFrame(NativeWorker, natFixWorkerTOpReady, n, payload)
	}
	tests := map[string]struct {
		script  [][]byte
		hangUp  bool // The row ends its writing side after the script.
		want    []NativeWorkerEvent
		wantErr bool // The call after want fails, and so does every later call.
	}{
		"success: READY, TERM and RETIRED arrive in emission order": {
			script: [][]byte{ev(natFixWorkerTOpReady, 1), ev(natFixWorkerTOpTERM, 2), ev(natFixWorkerTOpRetired, 3)},
			want:   []NativeWorkerEvent{want(NativeWorkerReady, 1), want(NativeWorkerTERM, 2), want(NativeWorkerRetired, 3)},
		},
		"success: a RETIRED emitted before TERM is delivered first and TERM is not dropped": {
			script: [][]byte{ev(natFixWorkerTOpReady, 1), ev(natFixWorkerTOpRetired, 2), ev(natFixWorkerTOpTERM, 3)},
			want:   []NativeWorkerEvent{want(NativeWorkerReady, 1), want(NativeWorkerRetired, 2), want(NativeWorkerTERM, 3)},
		},
		"success: a refusal is the only event and carries its reason": {
			script: [][]byte{refused(5)}, hangUp: true,
			want: []NativeWorkerEvent{{Kind: NativeWorkerRefused, Reason: NativeRefusedDrain}}, wantErr: true,
		},
		"error: an end of stream after READY is an error, not a silent end": {script: [][]byte{ev(natFixWorkerTOpReady, 1)}, hangUp: true, want: []NativeWorkerEvent{want(NativeWorkerReady, 1)}, wantErr: true},
		"error: an end of stream before any event is an error":              {hangUp: true, wantErr: true},
		"error: TERM before READY is out of order":                          {script: [][]byte{ev(natFixWorkerTOpTERM, 1)}, wantErr: true},
		"error: RETIRED before READY is out of order":                       {script: [][]byte{ev(natFixWorkerTOpRetired, 1)}, wantErr: true},
		"error: a second READY":                                             {script: [][]byte{ev(natFixWorkerTOpReady, 1), ev(natFixWorkerTOpReady, 2)}, want: []NativeWorkerEvent{want(NativeWorkerReady, 1)}, wantErr: true},
		"error: a second TERM":                                              {script: [][]byte{ev(natFixWorkerTOpReady, 1), ev(natFixWorkerTOpTERM, 2), ev(natFixWorkerTOpTERM, 3)}, want: []NativeWorkerEvent{want(NativeWorkerReady, 1), want(NativeWorkerTERM, 2)}, wantErr: true},
		"error: a second RETIRED":                                           {script: [][]byte{ev(natFixWorkerTOpReady, 1), ev(natFixWorkerTOpRetired, 2), ev(natFixWorkerTOpRetired, 3)}, want: []NativeWorkerEvent{want(NativeWorkerReady, 1), want(NativeWorkerRetired, 2)}, wantErr: true},
		"error: a skipped sequence number":                                  {script: [][]byte{ev(natFixWorkerTOpReady, 1), ev(natFixWorkerTOpTERM, 3)}, want: []NativeWorkerEvent{want(NativeWorkerReady, 1)}, wantErr: true},
		"error: READY with sequence two":                                    {script: [][]byte{ev(natFixWorkerTOpReady, 2)}, wantErr: true},
		"error: an event of another generation":                             {script: [][]byte{natFixWorkerTEventFrame(natFixWorkerTOpReady, natFixWorkerTOther, pid, 1)}, wantErr: true},
		"error: an event of another process":                                {script: [][]byte{natFixWorkerTEventFrame(natFixWorkerTOpReady, natFixWorkerTGeneration, pid+1, 1)}, wantErr: true},
		"error: an event payload one byte short":                            {script: [][]byte{resized(natFixWorkerTEventLen - 1)}, wantErr: true},
		"error: an event payload one byte long":                             {script: [][]byte{resized(natFixWorkerTEventLen + 1)}, wantErr: true},
		"error: a payload truncated by the end of stream":                   {script: [][]byte{ev(natFixWorkerTOpReady, 1)[:nativeFrameHeader+20]}, hangUp: true, wantErr: true},
		"error: an unknown opcode":                                          {script: [][]byte{natFixWorkerTFrame(NativeWorker, 99, natFixWorkerTEventLen, ev(natFixWorkerTOpReady, 1)[nativeFrameHeader:])}, wantErr: true},
		"error: an event under another role byte":                           {script: [][]byte{natFixWorkerTFrame(NativeVersion, natFixWorkerTOpReady, natFixWorkerTEventLen, ev(natFixWorkerTOpReady, 1)[nativeFrameHeader:])}, wantErr: true},
		"error: a refusal with an unknown reason":                           {script: [][]byte{refused(8)}, wantErr: true},
		"error: a refusal with reason zero":                                 {script: [][]byte{refused(0)}, wantErr: true},
		"error: a refusal without its reason byte":                          {script: [][]byte{natFixWorkerTFrame(NativeWorker, natFixWorkerTOpRefused, 0, nil)}, wantErr: true},
		"error: an event after a refusal":                                   {script: [][]byte{refused(1), ev(natFixWorkerTOpReady, 1)}, want: []NativeWorkerEvent{{Kind: NativeWorkerRefused, Reason: NativeRefusedEnvironment}}, wantErr: true},
		"error: a refusal after READY":                                      {script: [][]byte{ev(natFixWorkerTOpReady, 1), refused(4)}, want: []NativeWorkerEvent{want(NativeWorkerReady, 1)}, wantErr: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 1)
			ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
			defer cancel()
			peer, row := natFixWorkerTAdmitSeam(ctx, t, s.trial)
			natFixWorkerTWrite(t, row, tt.script...)
			if tt.hangUp {
				if err := row.CloseWrite(); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
			}
			for _, w := range tt.want {
				natFixWorkerTWant(ctx, t, peer, w)
			}
			if !tt.wantErr {
				_ = peer.Close()
				natFixWorkerTEOF(t, row, "after the last event")
				return
			}
			// The writing side stays open unless the row hung up, so a reader that skips the bad frame and waits
			// for another runs into the row's limit instead of failing within the bound. The reader then closes
			// the peer, which the row observes as its end of stream.
			start := time.Now()
			if got, err := natFixWorkerTEvent(ctx, t, peer); !natFixWorkerTRejected(err) {
				t.Fatalf("ReadWorkerEvent = %s, %v, want an error wrapping %v", natFixWorkerTShow(got, NativeWorkerEvent{}), natFixWorkerTClass(err), ErrNativeProtocol)
			}
			if elapsed := time.Since(start); elapsed > natFixWorkerTNoIO {
				t.Errorf("ReadWorkerEvent rejected the stream only after %v, want within %v", elapsed, natFixWorkerTNoIO)
			}
			if got, err := natFixWorkerTEvent(ctx, t, peer); !errors.Is(err, ErrNativeProtocol) {
				t.Errorf("a later ReadWorkerEvent = %s, %v, want an error wrapping %v", natFixWorkerTShow(got, NativeWorkerEvent{}), natFixWorkerTClass(err), ErrNativeProtocol)
			}
			natFixWorkerTEOF(t, row, "after the rejected stream")
		})
	}
}

// natFixWorkerTResult is what a reader goroutine hands back to the test goroutine: the call's results, or the
// value of a panic recovered in the goroutine itself.
type natFixWorkerTResult struct {
	ev    NativeWorkerEvent
	err   error
	fault any
}

func TestNativeWorkerEventReaderInterrupted(t *testing.T) {
	tests := map[string]struct {
		interrupt func(peer *NativePeer, cancel context.CancelFunc)
	}{
		"error: Close ends a pending read":            {interrupt: func(peer *NativePeer, _ context.CancelFunc) { _ = peer.Close() }},
		"error: an ended context ends a pending read": {interrupt: func(_ *NativePeer, cancel context.CancelFunc) { cancel() }},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// Nothing is ever written, so only the interruption can end the read. The claim is narrowed to what the
			// row observes: after the interruption returns, the read returns within the bound with the protocol
			// error. Whether the read had already blocked in the kernel when the interruption came is not witnessed
			// and is decided by reading. The interruption itself runs under a watchdog: one that does not return
			// (a Close waiting for a lock the reader holds) makes the row close both raw ends itself, join, and fail.
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 1)
			ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
			defer cancel()
			peer, row := natFixWorkerTAdmitSeam(ctx, t, s.trial)
			readCtx, stop := context.WithCancel(ctx)
			defer stop()
			done, ended := make(chan natFixWorkerTResult, 1), make(chan struct{})
			// returned carries the interrupter's recovered panic; interrupted is closed when it ended. The join below
			// waits for it as well as for the reader.
			returned, interrupted := make(chan any, 1), make(chan struct{})
			interrupting := false
			// rawClose closes both ends the row owns underneath the API, never through the call under test.
			rawClose := func() {
				_ = peer.conn.Close()
				_ = row.Close()
			}
			// join closes both raw ends and then waits, under one bound, for both goroutines: the reader and, once
			// started, the interrupter. A goroutine that does not end makes the implementation not runnable.
			joined := false
			join := func() {
				if joined {
					return
				}
				joined = true
				rawClose()
				timer := time.NewTimer(natFixWorkerTJoin)
				defer timer.Stop()
				select {
				case <-ended:
				case <-timer.C:
					t.Errorf("fixture error: the reader goroutine did not end within %v of closing both raw ends; this implementation is not runnable", natFixWorkerTJoin)
					return
				}
				if interrupting {
					select {
					case <-interrupted:
					case <-timer.C:
						t.Errorf("fixture error: the interrupting call did not end within %v of closing both raw ends; this implementation is not runnable", natFixWorkerTJoin)
					}
				}
			}
			t.Cleanup(join)
			go func() {
				defer close(ended)
				var r natFixWorkerTResult
				defer func() {
					r.fault = recover()
					done <- r
				}()
				r.ev, r.err = peer.ReadWorkerEvent(readCtx)
			}()
			interrupting = true
			go func() {
				defer close(interrupted)
				defer func() { returned <- recover() }()
				tt.interrupt(peer, stop)
			}()
			watchdog := time.NewTimer(natFixWorkerTNoIO)
			defer watchdog.Stop()
			select {
			case fault := <-returned:
				if fault != nil {
					join()
					t.Fatalf("the interruption panicked")
				}
			case <-watchdog.C:
				join()
				t.Fatalf("the interruption did not return within %v", natFixWorkerTNoIO)
			}
			timer := time.NewTimer(natFixWorkerTNoIO)
			defer timer.Stop()
			var r natFixWorkerTResult
			select {
			case r = <-done:
			case <-timer.C:
				join()
				t.Fatalf("ReadWorkerEvent did not return within %v of the interruption", natFixWorkerTNoIO)
			}
			if r.fault != nil {
				join()
				t.Fatalf("ReadWorkerEvent panicked")
			}
			if !errors.Is(r.err, ErrNativeProtocol) || errors.Is(r.err, os.ErrDeadlineExceeded) {
				t.Errorf("interrupted ReadWorkerEvent returned %v, want an error wrapping %v that is not a deadline", natFixWorkerTClass(r.err), ErrNativeProtocol)
			}
			if _, err := natFixWorkerTEvent(ctx, t, peer); !errors.Is(err, ErrNativeProtocol) {
				t.Errorf("a later ReadWorkerEvent returned %v, want an error wrapping %v", natFixWorkerTClass(err), ErrNativeProtocol)
			}
			natFixWorkerTEOF(t, row, "after the interrupted read")
		})
	}
}

// natFixWorkerTCapture reads one frame straight off the admitted worker's control connection, bounded by deadline,
// and requires that it is the worker event the row expects: header, length, generation, process and sequence equal
// to a frame built for l with the opcode the worker chose. It returns that opcode; no frame byte is ever printed.
func natFixWorkerTCapture(t *testing.T, l *natFixWorkerTLaunch, seq uint64, deadline time.Time) byte {
	t.Helper()
	if err := l.peer.conn.SetReadDeadline(deadline); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	frame, err := natFixWorkerTReadFrame(l.peer.conn)
	if err != nil {
		t.Fatalf("capture an answer frame: %v", natFixWorkerTClass(err))
	}
	if len(frame) < nativeFrameHeader {
		t.Fatalf("captured answer frame of %d bytes has no header", len(frame))
	}
	op := frame[6]
	if !natFixWorkerTSame(t, "captured answer frame", string(frame), string(natFixWorkerTEventFrame(op, l.ho.generation, l.child.cmd.Process.Pid, seq))) {
		t.FailNow()
	}
	return op
}

func TestNativeWorkerCapturedAnswersOutOfOrder(t *testing.T) {
	// No opcode for EXITING or DENIED is fixed outside the worker, so the row takes each from its own fresh owned
	// stay-mode launch: one answers an exit command for another generation (DENIED) and is then ended by the loss
	// of its controller, never sent a second command; another answers a command with its own values (EXITING).
	// Each answer is read as one bounded frame off the control connection and checked field by field. Both opcodes
	// must differ from each other and from every opcode the protocol fixes. The genuine frames, with the seam's
	// generation and process, are then replayed at the seam in illegal states.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 2)
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	first := natFixWorkerTServe(ctx, t, h, s, 0, NativeStayAfterTERM)
	first.exit(ctx, t, natFixWorkerTOther, first.ho.token, 7)
	denied := natFixWorkerTCapture(t, first, 2, deadline)
	_ = first.peer.Close() // Controller loss ends this launch; it gets no second command.
	natFixWorkerTFixtureFailure(t, first.finish(t, deadline))
	second := natFixWorkerTServe(ctx, t, h, s, 1, NativeStayAfterTERM)
	second.exit(ctx, t, second.ho.generation, second.ho.token, 9)
	exiting := natFixWorkerTCapture(t, second, 2, deadline)
	if diff := gocmp.Diff(exitedWith(9), second.finish(t, deadline)); diff != "" {
		t.Errorf("outcome mismatch (-want +got):\n%s", diff)
	}
	second.drained(t)
	fixed := []byte{
		nativeOpChallenge, nativeOpAuth, nativeOpAdmit, nativeOpReport, nativeOpReady, nativeOpRelease, nativeOpDone,
		nativeOpSpawn, nativeOpSpawned, nativeOpJoin, nativeOpJoined, nativeOpAnnounce, nativeOpPrinted, nativeOpReceived,
		natFixWorkerTOpTERM, natFixWorkerTOpRefused, natFixWorkerTOpRetired,
	}
	if denied == exiting || slices.Contains(fixed, denied) || slices.Contains(fixed, exiting) {
		t.Fatalf("the captured answer opcodes are not two opcodes of their own")
	}
	pid := natFixWorkerTSeamPID
	ev := func(op byte, seq uint64) []byte {
		return natFixWorkerTEventFrame(op, natFixWorkerTGeneration, pid, seq)
	}
	ready := NativeWorkerEvent{Kind: NativeWorkerReady, Generation: natFixWorkerTGeneration, PID: pid, Sequence: 1}
	answer := func(kind NativeWorkerEventKind) NativeWorkerEvent {
		return NativeWorkerEvent{Kind: kind, Generation: natFixWorkerTGeneration, PID: pid, Sequence: 2}
	}
	tests := map[string]struct {
		script [][]byte
		want   []NativeWorkerEvent
		// With command, the row reads READY, sends one ExitWorker and reads that command off the wire as the
		// witness, queues answer and then late, which no outstanding command explains, and requires answer
		// delivered and nothing after it.
		command bool
		answer  byte
		kind    NativeWorkerEventKind
		late    []byte
	}{
		"error: a genuine EXITING before READY":         {script: [][]byte{ev(exiting, 1)}},
		"error: a genuine DENIED before READY":          {script: [][]byte{ev(denied, 1)}},
		"error: a genuine EXITING with no exit command": {script: [][]byte{ev(natFixWorkerTOpReady, 1), ev(exiting, 2)}, want: []NativeWorkerEvent{ready}},
		"error: a genuine DENIED with no exit command":  {script: [][]byte{ev(natFixWorkerTOpReady, 1), ev(denied, 2)}, want: []NativeWorkerEvent{ready}},
		"error: a genuine EXITING after a refusal": {
			script: [][]byte{natFixWorkerTFrame(NativeWorker, natFixWorkerTOpRefused, 1, []byte{byte(NativeRefusedEnvironment)}), ev(exiting, 1)},
			want:   []NativeWorkerEvent{{Kind: NativeWorkerRefused, Reason: NativeRefusedEnvironment}},
		},
		"error: a genuine DENIED after EXITING answered the outstanding command": {
			command: true, answer: exiting, kind: NativeWorkerExiting, late: ev(denied, 3),
		},
		"error: a second genuine DENIED after the outstanding command's DENIED was consumed": {
			command: true, answer: denied, kind: NativeWorkerDenied, late: ev(denied, 3),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := natFixWorkerTPrepare(t, h, 0, 1)
			ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
			defer cancel()
			peer, row := natFixWorkerTAdmitSeam(ctx, t, s.trial)
			if tt.command {
				natFixWorkerTWrite(t, row, ev(natFixWorkerTOpReady, 1))
				natFixWorkerTWant(ctx, t, peer, ready)
				if err := natFixWorkerTGuardErr(t, "ExitWorker", func() error { return peer.ExitWorker(ctx, natFixWorkerTGeneration, natFixWorkerTToken, 7) }); err != nil {
					t.Fatalf("ExitWorker: %v", natFixWorkerTClass(err))
				}
				if err := row.SetReadDeadline(time.Now().Add(natFixWorkerTNoIO)); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
				if _, err := natFixWorkerTReadFrame(row); err != nil {
					t.Fatalf("the exit command did not reach the seam: %v", natFixWorkerTClass(err))
				}
				// The answer and the illegal trailing frame are queued together before the answer is read, so a
				// reader that closes right after a terminal event cannot fail the row's own write.
				natFixWorkerTWrite(t, row, ev(tt.answer, 2), tt.late)
				natFixWorkerTWant(ctx, t, peer, answer(tt.kind))
			} else {
				natFixWorkerTWrite(t, row, tt.script...)
				for _, w := range tt.want {
					natFixWorkerTWant(ctx, t, peer, w)
				}
			}
			start := time.Now()
			if _, err := natFixWorkerTEvent(ctx, t, peer); !natFixWorkerTRejected(err) {
				t.Fatalf("ReadWorkerEvent returned %v, want a rejection wrapping %v", natFixWorkerTClass(err), ErrNativeProtocol)
			}
			if elapsed := time.Since(start); elapsed > natFixWorkerTNoIO {
				t.Errorf("ReadWorkerEvent rejected the stream only after %v, want within %v", elapsed, natFixWorkerTNoIO)
			}
			natFixWorkerTEOF(t, row, "after the rejected answer")
		})
	}
}

func TestNativeWorkerAdmitRefusals(t *testing.T) {
	pid := natFixWorkerTSeamPID
	valid := NativeWorkerID{Generation: natFixWorkerTGeneration, PID: pid, Port: natFixWorkerTPort}
	with := func(change func(*NativeWorkerID)) NativeWorkerID {
		id := valid
		change(&id)
		return id
	}
	tests := map[string]struct {
		role     NativeRole // The bank of the authenticated seam peer.
		ordinary bool       // Admit the peer with Admit instead of AdmitWorker.
		id       NativeWorkerID
		mode     NativeWorkerMode
		token    string
		want     error // nil: no sentinel is fixed, any error refuses.
	}{
		"error: a peer that is not the launched process is unbound": {role: NativeWorker, id: with(func(id *NativeWorkerID) { id.PID = pid + 1 }), mode: NativeExitAfterTERM, token: natFixWorkerTToken, want: ErrNativeUnbound},
		"error: an uppercase generation":                            {role: NativeWorker, id: with(func(id *NativeWorkerID) { id.Generation = strings.ToUpper(natFixWorkerTGeneration) }), mode: NativeExitAfterTERM, token: natFixWorkerTToken, want: ErrNativeProtocol},
		"error: a generation of 31 digits":                          {role: NativeWorker, id: with(func(id *NativeWorkerID) { id.Generation = natFixWorkerTGeneration[1:] }), mode: NativeExitAfterTERM, token: natFixWorkerTToken, want: ErrNativeProtocol},
		"error: port zero":                                          {role: NativeWorker, id: with(func(id *NativeWorkerID) { id.Port = 0 }), mode: NativeExitAfterTERM, token: natFixWorkerTToken, want: ErrNativeProtocol},
		"error: mode zero":                                          {role: NativeWorker, id: valid, mode: 0, token: natFixWorkerTToken, want: ErrNativeProtocol},
		"error: mode three":                                         {role: NativeWorker, id: valid, mode: 3, token: natFixWorkerTToken, want: ErrNativeProtocol},
		"error: a token of 63 digits":                               {role: NativeWorker, id: valid, mode: NativeExitAfterTERM, token: natFixWorkerTToken[1:], want: ErrNativeProtocol},
		"error: an uppercase token":                                 {role: NativeWorker, id: valid, mode: NativeExitAfterTERM, token: strings.ToUpper(natFixWorkerTToken), want: ErrNativeProtocol},
		"error: ordinary Admit refuses a worker peer":               {role: NativeWorker, ordinary: true},
		"error: a version peer cannot be admitted as a worker":      {role: NativeVersion, id: valid, mode: NativeExitAfterTERM, token: natFixWorkerTToken},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 1, 1)
			ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
			defer cancel()
			peer, row := natFixWorkerTSeam(t, s.trial, tt.role)
			start := time.Now()
			var err error
			if tt.ordinary {
				err = natFixWorkerTGuardErr(t, "Admit", func() error { return peer.Admit(pid) })
			} else {
				err = natFixWorkerTGuardErr(t, "AdmitWorker", func() error { return peer.AdmitWorker(ctx, tt.id, tt.mode, tt.token) })
			}
			// The wrong implementations send ADMIT with the bad value, or admit a peer of the wrong role.
			if err == nil || (tt.want != nil && !errors.Is(err, tt.want)) {
				t.Errorf("admission = %v, want a refusal wrapping %v", natFixWorkerTClass(err), tt.want)
			}
			if elapsed := time.Since(start); elapsed > natFixWorkerTNoIO {
				t.Errorf("admission refused only after %v, want within %v", elapsed, natFixWorkerTNoIO)
			}
			_ = peer.Close()
			natFixWorkerTEOF(t, row, "after the refused admission (no ADMIT frame)")
		})
	}
}

func TestNativeWorkerExitCommandChecksItsArguments(t *testing.T) {
	tests := map[string]struct {
		generation, token string
		reaches           bool // The value is well formed, so the command must reach the worker to be judged there.
	}{
		"error: a generation of 31 digits is refused before anything is sent":       {generation: natFixWorkerTGeneration[1:], token: natFixWorkerTToken},
		"error: an uppercase generation is refused before anything is sent":         {generation: strings.ToUpper(natFixWorkerTGeneration), token: natFixWorkerTToken},
		"error: a token of 65 digits is refused before anything is sent":            {generation: natFixWorkerTGeneration, token: natFixWorkerTToken + "0"},
		"error: a token that is not hexadecimal is refused before anything is sent": {generation: natFixWorkerTGeneration, token: "g" + natFixWorkerTToken[1:]},
		"success: a well-formed command for another generation reaches the worker":  {generation: natFixWorkerTOther, token: natFixWorkerTToken, reaches: true},
		"success: a well-formed command with another token reaches the worker":      {generation: natFixWorkerTGeneration, token: strings.Repeat("0", 64), reaches: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 1)
			ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
			defer cancel()
			peer, row := natFixWorkerTAdmitSeam(ctx, t, s.trial)
			natFixWorkerTWrite(t, row, natFixWorkerTEventFrame(natFixWorkerTOpReady, natFixWorkerTGeneration, natFixWorkerTSeamPID, 1))
			natFixWorkerTWant(ctx, t, peer, NativeWorkerEvent{Kind: NativeWorkerReady, Generation: natFixWorkerTGeneration, PID: natFixWorkerTSeamPID, Sequence: 1})
			err := natFixWorkerTGuardErr(t, "ExitWorker", func() error { return peer.ExitWorker(ctx, tt.generation, tt.token, 3) })
			if !tt.reaches {
				// A wrong implementation truncates, pads or forwards the malformed value and lets the worker decide.
				if !natFixWorkerTRejected(err) {
					t.Errorf("ExitWorker = %v, want an error wrapping %v", natFixWorkerTClass(err), ErrNativeProtocol)
				}
				_ = peer.Close()
				natFixWorkerTEOF(t, row, "after the refused command")
				return
			}
			// Only the worker can judge a well-formed mismatch, so a wrong implementation that compares locally and
			// sends nothing fails here. The command's opcode and payload are not fixed; its header must be a worker
			// frame of this protocol.
			if err != nil {
				t.Errorf("ExitWorker for a well-formed command = %v, want it sent", natFixWorkerTClass(err))
			}
			if err := row.SetReadDeadline(time.Now().Add(natFixWorkerTNoIO)); err != nil {
				t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
			}
			frame, err := natFixWorkerTReadFrame(row)
			switch {
			case err != nil:
				t.Errorf("no command frame reached the worker within %v: %v", natFixWorkerTNoIO, natFixWorkerTClass(err))
			case string(frame[:4]) != "MGWF" || frame[4] != 1 || frame[5] != byte(NativeWorker):
				t.Errorf("the command frame is not a worker frame of this protocol (%d bytes)", len(frame))
			}
		})
	}
}

func TestNativeWorkerDispatch(t *testing.T) {
	tests := map[string]struct {
		versions, workers int
		args              []string
		version           bool // Drive the authenticated version exchange.
		want              nativeOutcome
		wantStdout        string
	}{
		"success: version prints its line after RELEASE and exits zero": {versions: 1, args: []string{"version"}, version: true, want: exitedWith(0), wantStdout: nativeVersionLine},
		"error: serve-worker with a second argument exits 64 silently":  {workers: 1, args: []string{"serve-worker", "extra"}, want: exitedWith(64)},
		"error: version with a second argument exits 64 silently":       {versions: 1, args: []string{"version", "extra"}, want: exitedWith(64)},
		"error: no argument exits 64 silently":                          {versions: 1, workers: 1, want: exitedWith(64)},
		"error: a differently spelled command exits 64 silently":        {workers: 1, args: []string{"Serve-worker"}, want: exitedWith(64)},
		"error: a prefix of the command exits 64 silently":              {workers: 1, args: []string{"serve"}, want: exitedWith(64)},
		"error: an option instead of the command exits 64 silently":     {versions: 1, args: []string{"--version"}, want: exitedWith(64)},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, tt.versions, tt.workers)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			child, stdout, stderr := natFixWorkerTStart(t, h, s, "", tt.args, []string{}, nil)
			if tt.version {
				// A wrong implementation prints before RELEASE, prints another line, or runs worker checks first.
				peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeVersion, 0)
				if err != nil {
					t.Fatalf("AcceptLaunch(version, 0): %v", natFixWorkerTClass(err))
				}
				if peer.PID() != child.cmd.Process.Pid {
					t.Fatalf("peer process %d is not the owned child %d", peer.PID(), child.cmd.Process.Pid)
				}
				if err := peer.Admit(child.cmd.Process.Pid); err != nil {
					t.Fatalf("Admit: %v", natFixWorkerTClass(err))
				}
				if err := peer.ReadAnnounce(ctx); err != nil {
					t.Fatalf("ReadAnnounce: %v", natFixWorkerTClass(err))
				}
				// Narrowed to one observation: nothing was written by the time ANNOUNCE was read. A write later
				// but still before RELEASE is not witnessed; that the line follows RELEASE is decided by reading.
				natFixWorkerTNoBytes(t, "standard output when ANNOUNCE was read", natFixWorkerTReadHeld(t, stdout))
				if err := peer.RequestVersion(ctx); err != nil {
					t.Fatalf("RequestVersion: %v", natFixWorkerTClass(err))
				}
				if err := peer.Acknowledge(ctx); err != nil {
					t.Fatalf("Acknowledge: %v", natFixWorkerTClass(err))
				}
			}
			outcome := natFixWorkerTFinish(t, child, deadline)
			t.Logf("%s: collected wait status %+v", runtime.GOOS, outcome)
			if diff := gocmp.Diff(tt.want, outcome); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
			natFixWorkerTSame(t, "standard output", natFixWorkerTReadHeld(t, stdout), tt.wantStdout)
			natFixWorkerTNoBytes(t, "standard error", natFixWorkerTReadHeld(t, stderr))
		})
	}
}

func TestNativeWorkerUnbudgetedVersion(t *testing.T) {
	// A trial with an empty version bank has nothing that admits a version invocation. A wrong implementation falls
	// back to a worker ticket or to the legacy capability, and connects. The row never accepts during the launch:
	// its own watch on the listener, proven by a control launch that it sees queued, must see no connection through
	// the whole handshake window, and the launch must then have ended with a normal nonzero exit and no output.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 2)
	natFixWorkerTWatchedControl(t, h, s, 1)
	child, stdout, stderr := natFixWorkerTStart(t, h, s, "", []string{"version"}, []string{}, nil)
	natFixWorkerTNoConnection(t, s, child)
	outcome := natFixWorkerTFinish(t, child, time.Now().Add(natFixWorkerTRowLimit))
	t.Logf("%s: version launch collected %+v", runtime.GOOS, outcome)
	if !outcome.Exited || outcome.Code == 0 {
		t.Errorf("outcome = %+v, want a normal exit with a nonzero status", outcome)
	}
	natFixWorkerTNoBytes(t, "version launch output", natFixWorkerTReadHeld(t, stdout)+natFixWorkerTReadHeld(t, stderr))
}

func TestNativeWorkerBareImage(t *testing.T) {
	// Only the executed staged image identifies a prepared trial: the build image itself has no tickets beside it,
	// so a wrong implementation that trusts the argument alone would try to serve.
	h := newNativeHarness(t)
	path, image, _, err := openNativeBuildImage(h.env, linkedNativeIdentity(t))
	if err != nil {
		t.Fatalf("infrastructure: %v", natFixWorkerTClass(err))
	}
	held, err := image.Stat()
	if err := errors.Join(err, image.Close()); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	if named, err := os.Lstat(path); err != nil || !os.SameFile(held, named) {
		t.Fatalf("fixture error: build image entry changed after verification: %v", natFixWorkerTClass(err))
	}
	ho := natFixWorkerTNewHandoff(t)
	child, stdout, stderr := natFixWorkerTStart(t, h, nil, path, []string{"serve-worker"}, natFixWorkerTEnv(h, ho.port, ho.generation), ho.files)
	if diff := gocmp.Diff(exitedWith(64), natFixWorkerTFinish(t, child, time.Now().Add(natFixWorkerTRowLimit))); diff != "" {
		t.Errorf("bare image outcome mismatch (-want +got):\n%s", diff)
	}
	natFixWorkerTNoBytes(t, "bare image output", natFixWorkerTReadHeld(t, stdout)+natFixWorkerTReadHeld(t, stderr))
	if report, err := natFixWorkerTRead(ho.report, natFixWorkerTReportLimit, time.Now().Add(natFixWorkerTRowLimit)); report != "" || err != nil {
		t.Errorf("report from the bare image: %d bytes (%v), want an empty stream", len(report), natFixWorkerTClass(err))
	}
}

// term sends TERM through the owner's still-owned handle, before its one consuming wait.
func (l *natFixWorkerTLaunch) term(t *testing.T) {
	t.Helper()
	if err := l.child.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal the owned worker: %v", natFixWorkerTClass(err))
	}
}

func (l *natFixWorkerTLaunch) exit(ctx context.Context, t *testing.T, generation, token string, status uint8) {
	t.Helper()
	if err := natFixWorkerTGuardErr(t, "ExitWorker", func() error { return l.peer.ExitWorker(ctx, generation, token, status) }); err != nil {
		t.Fatalf("ExitWorker: %v", natFixWorkerTClass(err))
	}
}

// drained reads the drain channel to its end of stream once the worker ended and requires that nothing is left.
func (l *natFixWorkerTLaunch) drained(t *testing.T) {
	t.Helper()
	if rest, err := natFixWorkerTRead(l.ho.drain, natFixWorkerTReportLimit, time.Now().Add(natFixWorkerTRowLimit)); rest != "" || err != nil {
		t.Errorf("drain channel: %d bytes (%v), want no notice", len(rest), natFixWorkerTClass(err))
	}
}

// natFixWorkerTNotRetired requires positive evidence that a bad retirement reply is a fixture failure. No TERM is
// sent and no event is read: the worker must first end on its own before the row's limit, so its end is not induced
// by the controller. Its control connection must then show the actual close with nothing after READY, neither
// RETIRED nor any other frame, read directly and bounded. The row's outcome check then requires the independent
// normal nonzero exit. A worker that only ignored the reply keeps running and is ended by its owner, which fails.
func natFixWorkerTNotRetired(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
	t.Helper()
	deadline, _ := ctx.Deadline()
	if n, class := natFixWorkerTBarrier(l.child, deadline); class != "end" {
		t.Errorf("the worker did not end on its own after a bad retirement reply: exit barrier %s after %d bytes", class, n)
		return
	}
	rest, err := natFixWorkerTRead(l.peer.conn, 0, time.Now().Add(natFixWorkerTNoIO))
	switch {
	case len(rest) != 0:
		t.Errorf("the worker sent %d bytes after READY, want the close alone", len(rest))
	case err != nil && !errors.Is(err, syscall.ECONNRESET):
		t.Errorf("the worker's control connection did not close: %v", natFixWorkerTClass(err))
	}
}

// natFixWorkerTFixtureFailure requires the outcome of a fixture failure: a normal exit with a nonzero status,
// never the alarm and never the owner's KILL.
func natFixWorkerTFixtureFailure(t *testing.T, got nativeOutcome) {
	t.Helper()
	if !got.Exited || got.Code == 0 {
		t.Errorf("outcome = %+v, want a normal exit with a nonzero status", got)
	}
}

// natFixWorkerTNoSuccess sends request and requires an answer outside the success class, or no answer at all. A
// reset before or after the request counts as no answer; a success status never does.
func natFixWorkerTNoSuccess(t *testing.T, port uint16, request string, deadline time.Time) {
	t.Helper()
	conn := natFixWorkerTDial(t, port, deadline)
	if _, err := conn.Write([]byte(request)); err != nil && !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("write request: %v", natFixWorkerTClass(err))
	}
	answer, err := natFixWorkerTRead(conn, natFixWorkerTResponseLimit, deadline)
	switch {
	case err != nil && !errors.Is(err, syscall.ECONNRESET):
		t.Fatalf("read answer (%d bytes): %v", len(answer), natFixWorkerTClass(err))
	case answer == "":
		t.Logf("%s: the worker closed the connection without an answer", runtime.GOOS)
	default:
		got := natFixWorkerTParse(t, answer).Status
		t.Logf("%s: an answer of %d bytes", runtime.GOOS, len(answer))
		if got >= 200 && got < 300 {
			t.Errorf("a status in the success class, want one outside it")
		}
	}
}

func TestNativeWorkerServe(t *testing.T) {
	const accepted = `{"ok":true,"draining":true,"activeRequests":0}`
	tests := map[string]struct {
		mode     NativeWorkerMode
		drive    func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch)
		want     *nativeOutcome // nil: the row checks the outcome itself in check.
		check    func(t *testing.T, got nativeOutcome)
		noNotice bool // After the worker ended, nothing more is on the drain channel.
	}{
		"success: health is answered exactly": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				if bad := natFixWorkerTParse(t, natFixWorkerTExchange(t, l.ho.port, natFixWorkerTHealthRequest(l.ho.port), deadline)).differ(natFixWorkerTJSON(200, `{"ok":true}`)); bad != nil {
					t.Errorf("health answer mismatch: fields %v differ", bad)
				}
				_ = l.ho.liveness.Close()
			},
		},
		"success: health is answered while another client holds an incomplete request": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				// The claim is narrowed to what the row observes: health is answered while an incomplete request is
				// queued on another connection. The write proves only queueing; whether the worker had accepted that
				// connection is not witnessed, so a worker serving one client at a time that accepts it only after
				// the health exchange passes. Serving clients concurrently is decided by reading.
				deadline, _ := ctx.Deadline()
				stalled := natFixWorkerTDial(t, l.ho.port, deadline)
				if _, err := natFixWorkerTWriteBounded(stalled, []byte("GET /healthz HTTP/1.1\r\nHo")); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
				if bad := natFixWorkerTParse(t, natFixWorkerTExchange(t, l.ho.port, natFixWorkerTHealthRequest(l.ho.port), deadline)).differ(natFixWorkerTJSON(200, `{"ok":true}`)); bad != nil {
					t.Errorf("health answer mismatch: fields %v differ", bad)
				}
				_ = l.ho.liveness.Close()
			},
		},
		"error: another path is 404": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				request := "GET /health HTTP/1.1\r\nHost: 127.0.0.1:" + strconv.Itoa(int(l.ho.port)) + "\r\n\r\n"
				if got := natFixWorkerTParse(t, natFixWorkerTExchange(t, l.ho.port, request, deadline)).Status; got != 404 {
					t.Errorf("status differs from 404")
				}
				_ = l.ho.liveness.Close()
			},
		},
		"error: a malformed request line is 400": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				if got := natFixWorkerTParse(t, natFixWorkerTExchange(t, l.ho.port, "GET\r\n\r\n", deadline)).Status; got != 400 {
					t.Errorf("status differs from 400")
				}
				_ = l.ho.liveness.Close()
			},
		},
		"success: drain is answered, then noticed, and RETIRED waits for the reply while TERM does not": {
			mode: NativeStayAfterTERM, want: new(nativeOutcome{Code: -1, Signal: "killed"}),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				if bad := natFixWorkerTParse(t, natFixWorkerTExchange(t, l.ho.port, natFixWorkerTDrainRequest(l.ho.port, l.ho.token), deadline)).differ(natFixWorkerTJSON(202, accepted)); bad != nil {
					t.Errorf("drain answer mismatch: fields %v differ", bad)
				}
				natFixWorkerTNotice(t, l.ho.drain, natFixWorkerTDrainLine("draining", l.ho.generation), deadline)
				// The reply is withheld: a wrong implementation reports RETIRED early, or blocks TERM on the reply.
				l.term(t)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerTERM, 2))
				if _, err := natFixWorkerTWriteBounded(l.ho.drain, []byte(natFixWorkerTDrainLine("retired", l.ho.generation))); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerRetired, 3))
				natFixWorkerTKill(t, l.child)
			},
		},
		"success: a second drain request sends no second notice": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				for range 2 {
					natFixWorkerTExchange(t, l.ho.port, natFixWorkerTDrainRequest(l.ho.port, l.ho.token), deadline)
				}
				natFixWorkerTNotice(t, l.ho.drain, natFixWorkerTDrainLine("draining", l.ho.generation), deadline)
				if _, err := natFixWorkerTWriteBounded(l.ho.drain, []byte(natFixWorkerTDrainLine("retired", l.ho.generation))); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerRetired, 2))
				_ = l.ho.liveness.Close()
			},
			noNotice: true,
		},
		"error: drain with another token is 403 and sends no notice": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)), noNotice: true,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				if got := natFixWorkerTParse(t, natFixWorkerTExchange(t, l.ho.port, natFixWorkerTDrainRequest(l.ho.port, natFixWorkerTToken), deadline)).Status; got != 403 {
					t.Errorf("status differs from 403")
				}
				_ = l.ho.liveness.Close()
			},
		},
		"error: drain naming another host is not accepted and sends no notice": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)), noNotice: true,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				request := strings.Replace(natFixWorkerTDrainRequest(l.ho.port, l.ho.token), "Host: 127.0.0.1:", "Host: localhost:", 1)
				natFixWorkerTNoSuccess(t, l.ho.port, request, deadline)
				_ = l.ho.liveness.Close()
			},
		},
		"error: drain without the JSON content type is not accepted and sends no notice": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)), noNotice: true,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				request := strings.Replace(natFixWorkerTDrainRequest(l.ho.port, l.ho.token), "application/json", "text/plain", 1)
				natFixWorkerTNoSuccess(t, l.ho.port, request, deadline)
				_ = l.ho.liveness.Close()
			},
		},
		"error: a retirement reply for another generation is a fixture failure": {
			mode: NativeStayAfterTERM, check: natFixWorkerTFixtureFailure,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				natFixWorkerTExchange(t, l.ho.port, natFixWorkerTDrainRequest(l.ho.port, l.ho.token), deadline)
				natFixWorkerTNotice(t, l.ho.drain, natFixWorkerTDrainLine("draining", l.ho.generation), deadline)
				if _, err := natFixWorkerTWriteBounded(l.ho.drain, []byte(natFixWorkerTDrainLine("retired", natFixWorkerTOther))); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
				natFixWorkerTNotRetired(ctx, t, l)
			},
		},
		"error: a malformed retirement reply is a fixture failure": {
			mode: NativeStayAfterTERM, check: natFixWorkerTFixtureFailure,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				natFixWorkerTExchange(t, l.ho.port, natFixWorkerTDrainRequest(l.ho.port, l.ho.token), deadline)
				natFixWorkerTNotice(t, l.ho.drain, natFixWorkerTDrainLine("draining", l.ho.generation), deadline)
				if _, err := natFixWorkerTWriteBounded(l.ho.drain, []byte(`{"type":"retired","generation":"`+l.ho.generation+"\"\n")); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
				natFixWorkerTNotRetired(ctx, t, l)
			},
		},
		"error: a chunked drain request is not accepted and sends no notice": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)), noNotice: true,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				request := strings.Replace(natFixWorkerTDrainRequest(l.ho.port, l.ho.token), "Content-Length: 2\r\n\r\n{}", "Transfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n", 1)
				natFixWorkerTNoSuccess(t, l.ho.port, request, deadline)
				_ = l.ho.liveness.Close()
			},
		},
		"error: a drain request with two Content-Length headers is not accepted and sends no notice": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)), noNotice: true,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				request := strings.Replace(natFixWorkerTDrainRequest(l.ho.port, l.ho.token), "Content-Length: 2\r\n", "Content-Length: 2\r\nContent-Length: 2\r\n", 1)
				natFixWorkerTNoSuccess(t, l.ho.port, request, deadline)
				_ = l.ho.liveness.Close()
			},
		},
		"error: a drain request whose body is over 4096 bytes is not accepted and sends no notice": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)), noNotice: true,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				body := "{}" + strings.Repeat(" ", 4095)
				request := strings.Replace(natFixWorkerTDrainRequest(l.ho.port, l.ho.token), "Content-Length: 2\r\n\r\n{}", "Content-Length: "+strconv.Itoa(len(body))+"\r\n\r\n"+body, 1)
				natFixWorkerTNoSuccess(t, l.ho.port, request, deadline)
				_ = l.ho.liveness.Close()
			},
		},
		"error: a drain request whose head is over 8 KiB is not accepted and sends no notice": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)), noNotice: true,
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				deadline, _ := ctx.Deadline()
				request := strings.Replace(natFixWorkerTDrainRequest(l.ho.port, l.ho.token), "Content-Length: 2\r\n", "X-Padding: "+strings.Repeat("a", 8192)+"\r\nContent-Length: 2\r\n", 1)
				natFixWorkerTNoSuccess(t, l.ho.port, request, deadline)
				_ = l.ho.liveness.Close()
			},
		},
		"success: TERM right after READY is acknowledged and the exit mode exits zero": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				l.term(t)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerTERM, 2))
			},
		},
		"success: TERM is acknowledged while a client holds an incomplete request": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				// As above, the claim is narrowed: TERM is acknowledged while an incomplete request is queued on
				// another connection. That the worker does not wait for that client is decided by reading.
				deadline, _ := ctx.Deadline()
				stalled := natFixWorkerTDial(t, l.ho.port, deadline)
				if _, err := natFixWorkerTWriteBounded(stalled, []byte("POST /drain HTTP/1.1\r\nHost: 127.0.0.1:")); err != nil {
					t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
				}
				l.term(t)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerTERM, 2))
			},
		},
		"success: stay mode acknowledges TERM and outlives its liveness until the owner's KILL": {
			mode: NativeStayAfterTERM, want: new(nativeOutcome{Code: -1, Signal: "killed"}),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				l.term(t)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerTERM, 2))
				// A wrong implementation still treats the end of liveness as its exit after TERM.
				_ = l.ho.liveness.Close()
				if n, class := natFixWorkerTBarrierOnce(l.child, time.Now().Add(natFixWorkerTStayWitness)); class != "deadline" || n != 0 {
					t.Errorf("stay-mode worker ended within %v of its liveness ending (exit barrier %s after %d bytes), want it running", natFixWorkerTStayWitness, class, n)
				}
				natFixWorkerTKill(t, l.child)
			},
		},
		"success: only the first TERM is acknowledged": {
			mode: NativeStayAfterTERM, want: new(exitedWith(5)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				l.term(t)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerTERM, 2))
				l.term(t)
				// The order of the second signal and the command is not fixed, so this catches a worker that
				// acknowledges a second TERM only when it handles that signal before the command. The once-only rule
				// as a whole is decided by reading.
				l.exit(ctx, t, l.ho.generation, l.ho.token, 5)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerExiting, 3))
			},
		},
		"success: the end of liveness after READY ends the worker with status zero": {
			mode: NativeExitAfterTERM, want: new(exitedWith(0)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				_ = l.ho.liveness.Close()
				if got, err := natFixWorkerTEvent(ctx, t, l.peer); err == nil {
					t.Errorf("event after the end of liveness = %s, want the end of the stream", natFixWorkerTShow(got, NativeWorkerEvent{}))
				}
			},
		},
		"error: controller loss after READY ends the worker without status zero": {
			mode: NativeStayAfterTERM,
			drive: func(_ context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				_ = l.peer.Close()
			},
			check: func(t *testing.T, got nativeOutcome) {
				// Controller loss is a fixture failure, never a clean exit and never the alarm.
				if !got.Exited || got.Code == 0 {
					t.Errorf("outcome after controller loss = %+v, want a normal exit with a nonzero status", got)
				}
			},
		},
		"success: exit now ends the worker with the commanded status": {
			mode: NativeStayAfterTERM, want: new(exitedWith(7)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				l.exit(ctx, t, l.ho.generation, l.ho.token, 7)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerExiting, 2))
				// EXITING is terminal: nothing follows it but the end of the stream.
				if got, err := natFixWorkerTEvent(ctx, t, l.peer); err == nil {
					t.Errorf("event after EXITING = %s, want the end of the stream", natFixWorkerTShow(got, NativeWorkerEvent{}))
				}
			},
		},
		"error: exit now for another generation is denied and the worker keeps running": {
			mode: NativeStayAfterTERM, want: new(exitedWith(9)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				l.exit(ctx, t, natFixWorkerTOther, l.ho.token, 7)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerDenied, 2))
				l.exit(ctx, t, l.ho.generation, l.ho.token, 9)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerExiting, 3))
			},
		},
		"error: exit now with another token is denied and the worker keeps running": {
			mode: NativeStayAfterTERM, want: new(exitedWith(9)),
			drive: func(ctx context.Context, t *testing.T, l *natFixWorkerTLaunch) {
				l.exit(ctx, t, l.ho.generation, natFixWorkerTToken, 7)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerDenied, 2))
				l.exit(ctx, t, l.ho.generation, l.ho.token, 9)
				natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerExiting, 3))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 1)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			l := natFixWorkerTServe(ctx, t, h, s, 0, tt.mode)
			tt.drive(ctx, t, l)
			got := l.finish(t, deadline)
			if tt.want != nil {
				if diff := gocmp.Diff(*tt.want, got); diff != "" {
					t.Errorf("outcome mismatch (-want +got):\n%s", diff)
				}
			}
			if tt.check != nil {
				tt.check(t, got)
			}
			if tt.noNotice {
				l.drained(t)
			}
		})
	}
}

// natFixWorkerTDecoy is a row-owned destination handed to the worker in place of a slot's endpoint; after the worker
// ended, written reports whatever reached it.
type natFixWorkerTDecoy struct {
	file *os.File
	// written is set only for a destination the worker could write to: it returns what reached it, and fails the
	// row when that cannot be read to its end. A nil written makes no claim.
	written func(t *testing.T) string
	// port is the decoy listener's own port, which the row then sets as the inherited port so that only the
	// decoy's defect differs; zero keeps the handoff's port.
	port uint16
	// shape is the family, type and state of a socket the row made itself, recorded where it was made; empty for
	// anything else. It is the provenance the alias decision uses where the system gives sockets no identity.
	shape string
}

// The shapes of the sockets the row makes. Two descriptors of different shapes are two sockets the row created
// independently, and they are observably not one open file whatever device and inode the system reports for them.
const (
	natFixWorkerTShapeListener = "IPv4 stream, listening"
	natFixWorkerTShapeDrain    = "Unix stream, connected"
)

// natFixWorkerTShapes gives the shape of each socket decoy natFixWorkerTSocket makes, by its network name.
var natFixWorkerTShapes = map[string]string{
	"tcp-stream":            "IPv4 stream, connected",
	"tcp-stream-at-setting": "IPv4 stream, connected",
	"unix-listener":         "Unix stream, listening",
	"udp":                   "IPv4 datagram",
	"unix-unconnected":      "Unix stream, unconnected",
	"unix-datagram":         "Unix datagram, connected",
	"tcp-bound":             "IPv4 stream, bound, not listening",
	"tcp6-listener":         "IPv6 stream, listening",
	"tcp4-other-address":    natFixWorkerTShapeListener,
	"unix-peer-gone":        natFixWorkerTShapeDrain,
}

// natFixWorkerTDrainRead reads what reached a row-kept end until its end of stream, failing the row when the read
// does not end cleanly: zero bytes and a timeout are not an end of stream.
func natFixWorkerTDrainRead(t *testing.T, r nativeStream) string {
	t.Helper()
	got, err := natFixWorkerTRead(r, natFixWorkerTReportLimit, time.Now().Add(natFixWorkerTRowLimit))
	if err != nil {
		t.Errorf("the decoy's other end did not reach its end of stream after %d bytes: %v", len(got), natFixWorkerTClass(err))
	}
	return got
}

func natFixWorkerTRegular(t *testing.T, h nativeHarness) natFixWorkerTDecoy {
	held := natFixWorkerTOutput(t, h, "decoy-")
	return natFixWorkerTDecoy{file: natFixWorkerTDup(t, held), written: func(t *testing.T) string { return natFixWorkerTReadHeld(t, held) }}
}

// natFixWorkerTPipeEnd hands the worker one end of a new pipe; the row keeps the other.
func natFixWorkerTPipeEnd(t *testing.T, readEnd bool) natFixWorkerTDecoy {
	r, w := natFixWorkerTPipe(t)
	if readEnd {
		return natFixWorkerTDecoy{file: natFixWorkerTDup(t, r)}
	}
	return natFixWorkerTDecoy{file: natFixWorkerTDup(t, w), written: func(t *testing.T) string {
		if err := w.Close(); err != nil {
			t.Errorf("close the row's write end: %v", natFixWorkerTClass(err))
		}
		return natFixWorkerTDrainRead(t, r)
	}}
}

// natFixWorkerTSocket hands the worker a socket the row made, and keeps any peer it has.
func natFixWorkerTSocket(t *testing.T, network string) natFixWorkerTDecoy {
	t.Helper()
	switch network {
	case "tcp-stream", "tcp-stream-at-setting": // A connected TCP stream: the row's listener accepted it and keeps its end.
		deadline := time.Now().Add(natFixWorkerTNoIO)
		ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		defer func() { _ = ln.Close() }()
		if err := ln.SetDeadline(deadline); err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		d := net.Dialer{Deadline: deadline}
		c, err := d.Dial("tcp4", ln.Addr().String())
		if err != nil {
			t.Fatalf("fixture error: dial the decoy listener: %v", natFixWorkerTClass(err))
		}
		client := c.(*net.TCPConn)
		server, err := ln.AcceptTCP()
		if err != nil {
			_ = client.Close()
			t.Fatalf("fixture error: accept on the decoy listener: %v", natFixWorkerTClass(err))
		}
		t.Cleanup(func() { _ = server.Close() })
		f, err := client.File()
		if err := errors.Join(err, client.Close()); err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		natFixWorkerTCloseAtCleanup(t, f)
		decoy := natFixWorkerTDecoy{file: f, written: func(t *testing.T) string { return natFixWorkerTDrainRead(t, server) }}
		if network == "tcp-stream-at-setting" {
			// The setting names the stream's own retained local port, so only its connectedness is wrong.
			decoy.port = uint16(client.LocalAddr().(*net.TCPAddr).Port)
		}
		return decoy
	case "unix-listener":
		return natFixWorkerTUnixListener(t)
	case "udp":
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		f, err := conn.File()
		if err := errors.Join(err, conn.Close()); err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		natFixWorkerTCloseAtCleanup(t, f)
		return natFixWorkerTDecoy{file: f}
	case "unix-unconnected":
		syscall.ForkLock.RLock()
		fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM, 0)
		if err == nil {
			unix.CloseOnExec(fd)
		}
		syscall.ForkLock.RUnlock()
		if err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		f := os.NewFile(uintptr(fd), "unconnected")
		natFixWorkerTCloseAtCleanup(t, f)
		return natFixWorkerTDecoy{file: f}
	case "unix-datagram":
		row, child := natFixWorkerTSocketPair(t, unix.SOCK_DGRAM)
		// The row keeps its end and, once the worker ended, takes every datagram already queued without blocking;
		// any byte the worker sent through the slot is a failure. Only the count is ever reported. On Darwin the last
		// close of the handed end, which the ended worker held alone, records a connection reset on the row's end:
		// the kernel drops every datagram socket connected to a socket it destroys, without flushing what they
		// already queued. A receive reports that reset only once the queue is empty, so every datagram the worker
		// sent is counted before it, and nothing can arrive after it. Linux records no error there.
		return natFixWorkerTDecoy{file: child, written: func(t *testing.T) string {
			raw, err := row.SyscallConn()
			if err != nil {
				t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
			}
			n := 0
			var readErr error
			if err := raw.Control(func(fd uintptr) {
				var buf [nativeMaxPayload]byte
				for {
					k, _, err := unix.Recvfrom(int(fd), buf[:], unix.MSG_DONTWAIT)
					switch {
					case err == nil:
						n += max(k, 1) // An empty datagram still counts as something sent.
					case errors.Is(err, unix.EAGAIN), errors.Is(err, unix.EWOULDBLOCK):
						return
					case runtime.GOOS == "darwin" && errors.Is(err, unix.ECONNRESET):
						return // The handed end is gone and the queue is empty.
					case errors.Is(err, unix.EINTR):
					default:
						readErr = err
						return
					}
				}
			}); err != nil || readErr != nil {
				t.Errorf("fixture error: observe the datagram decoy: %s", natFixWorkerTClass(errors.Join(err, readErr)))
			}
			return strings.Repeat("\x00", n)
		}}
	case "tcp-bound": // An IPv4 stream socket bound to loopback but never listening.
		syscall.ForkLock.RLock()
		fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
		if err == nil {
			unix.CloseOnExec(fd)
		}
		syscall.ForkLock.RUnlock()
		if err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		f := os.NewFile(uintptr(fd), "bound")
		natFixWorkerTCloseAtCleanup(t, f)
		if err := unix.Bind(fd, &unix.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		sa, err := unix.Getsockname(fd)
		if err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		return natFixWorkerTDecoy{file: f, port: uint16(sa.(*unix.SockaddrInet4).Port)}
	case "tcp6-listener", "tcp4-other-address": // A listener of the wrong family, or on the wrong loopback address.
		addr := &net.TCPAddr{IP: net.IPv6loopback}
		if network == "tcp4-other-address" {
			addr = &net.TCPAddr{IP: net.IPv4(127, 0, 0, 2)}
		}
		ln, err := net.ListenTCP(map[bool]string{true: "tcp6", false: "tcp4"}[network == "tcp6-listener"], addr)
		if err != nil {
			t.Fatalf("fixture error: listen on %v: %v", addr.IP, natFixWorkerTClass(err))
		}
		t.Cleanup(func() { _ = ln.Close() }) // Kept open, never accepted on, until the row ends.
		f, err := ln.File()
		if err != nil {
			t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
		}
		natFixWorkerTCloseAtCleanup(t, f)
		return natFixWorkerTDecoy{file: f, port: uint16(ln.Addr().(*net.TCPAddr).Port)}
	case "unix-peer-gone": // A connected stream pair whose other end the row closed before the start.
		row, child := natFixWorkerTSocketPair(t, unix.SOCK_STREAM)
		_ = row.Close()
		return natFixWorkerTDecoy{file: child}
	}
	t.Fatalf("unknown decoy %q", network)
	return natFixWorkerTDecoy{}
}

// natFixWorkerTUnixListener hands the worker a Unix stream listener bound to a short name in a private directory: a
// hosted temporary directory can exceed the socket path limit. The directory is created through a held /tmp, the
// listener's own close does not unlink its name, and at the row's end the socket entry and then the directory are
// removed through held handles, each only while it is still the row's own entry.
func natFixWorkerTUnixListener(t *testing.T) natFixWorkerTDecoy {
	t.Helper()
	tmp, err := os.OpenRoot("/tmp")
	if err != nil {
		t.Fatalf("fixture error: open /tmp: %v", natFixWorkerTClass(err))
	}
	t.Cleanup(func() { _ = tmp.Close() })
	name := randomName(t, "nfw")
	if err := tmp.Mkdir(name, 0o700); err != nil {
		t.Fatalf("fixture error: create the decoy directory: %v", natFixWorkerTClass(err))
	}
	dirInfo, err := tmp.Lstat(name)
	if err != nil {
		t.Fatalf("fixture error: state the decoy directory, which is left in place: %v", natFixWorkerTClass(err))
	}
	// Cleanup authority is registered as soon as the directory's identity is known, before any later step can
	// fail; the socket entry joins it only once it was verified as the listener's own socket.
	var (
		dir      *os.Root
		sockInfo fs.FileInfo
	)
	t.Cleanup(func() {
		if dir != nil {
			defer func() { _ = dir.Close() }()
		}
		if dir != nil && sockInfo != nil {
			info, err := dir.Lstat("s")
			switch {
			case errors.Is(err, fs.ErrNotExist):
			case err != nil:
				t.Errorf("the decoy socket entry before cleanup: %v", natFixWorkerTClass(err))
				return
			case !os.SameFile(info, sockInfo):
				t.Errorf("the decoy socket entry is no longer the row's; left in place")
				return
			default:
				if err := dir.Remove("s"); err != nil {
					t.Errorf("remove the decoy socket entry: %v", natFixWorkerTClass(err))
					return
				}
			}
		}
		info, err := tmp.Lstat(name)
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			t.Errorf("the decoy directory before cleanup: %v", natFixWorkerTClass(err))
		case !os.SameFile(info, dirInfo):
			t.Errorf("the decoy directory is no longer the row's; left in place")
		default:
			if err := tmp.Remove(name); err != nil {
				t.Errorf("remove the decoy directory: %v", natFixWorkerTClass(err))
			}
		}
	})
	if dir, err = tmp.OpenRoot(name); err != nil {
		t.Fatalf("fixture error: open the decoy directory: %v", natFixWorkerTClass(err))
	}
	if held, err := dir.Stat("."); err != nil || !os.SameFile(held, dirInfo) {
		t.Fatalf("fixture error: the decoy directory changed while it was opened: %v", natFixWorkerTClass(err))
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join("/tmp", name, "s"), Net: "unix"})
	if err != nil {
		t.Fatalf("fixture error: listen on the decoy name: %v", natFixWorkerTClass(err))
	}
	ln.SetUnlinkOnClose(false)
	info, err := dir.Lstat("s")
	if err != nil || info.Mode().Type() != fs.ModeSocket {
		_ = ln.Close() // Not verified as the listener's socket, so no cleanup authority over the entry is recorded.
		t.Fatalf("fixture error: the decoy socket entry is not the listener's: %v", natFixWorkerTClass(err))
	}
	sockInfo = info // A socket in the row's fresh private directory, made by this bind.
	f, err := ln.File()
	if err := errors.Join(err, ln.Close()); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	natFixWorkerTCloseAtCleanup(t, f)
	return natFixWorkerTDecoy{file: f}
}

// natFixWorkerTSetting replaces or adds (value) or drops (value "") one entry of the spawn profile.
func natFixWorkerTSetting(name, value string) func([]string) []string {
	return func(env []string) []string {
		out := make([]string, 0, len(env)+1)
		for _, entry := range env {
			if key, _, _ := strings.Cut(entry, "="); key == name {
				if value != "" {
					out = append(out, key+"="+value)
				}
				continue
			}
			out = append(out, entry)
		}
		if value != "" && !slices.ContainsFunc(env, func(e string) bool { return strings.HasPrefix(e, name+"=") }) {
			out = append(out, name+"="+value)
		}
		return out
	}
}

func TestNativeWorkerHandoffRefusals(t *testing.T) {
	type slot struct {
		index int
		decoy func(t *testing.T, h nativeHarness, ho *natFixWorkerTHandoff) natFixWorkerTDecoy
	}
	missing := func(index int) *slot { return &slot{index: index} }
	decoy := func(index int, make func(t *testing.T, h nativeHarness, ho *natFixWorkerTHandoff) natFixWorkerTDecoy) *slot {
		return &slot{index: index, decoy: make}
	}
	socket := func(network string) func(*testing.T, nativeHarness, *natFixWorkerTHandoff) natFixWorkerTDecoy {
		return func(t *testing.T, _ nativeHarness, _ *natFixWorkerTHandoff) natFixWorkerTDecoy {
			d := natFixWorkerTSocket(t, network)
			d.shape = natFixWorkerTShapes[network]
			return d
		}
	}
	sock := func(index int, network string) *slot {
		return &slot{index: index, decoy: socket(network)}
	}
	regular := func(t *testing.T, h nativeHarness, _ *natFixWorkerTHandoff) natFixWorkerTDecoy {
		return natFixWorkerTRegular(t, h)
	}
	tests := map[string]struct {
		env    func(env []string) []string
		slot   *slot
		admit  func(id *NativeWorkerID)
		linux  bool // The defect is observable only where the two ends of one pipe share an identity.
		reason NativeWorkerRefusal
	}{
		"error: a missing port setting":                {env: natFixWorkerTSetting("CODEX_GATEWAY_WORKER_PORT", ""), reason: NativeRefusedEnvironment},
		"error: a port setting with a leading zero":    {env: func(env []string) []string { return natFixWorkerTSettingFrom(env, "CODEX_GATEWAY_WORKER_PORT", "0") }, reason: NativeRefusedEnvironment},
		"error: a missing generation setting":          {env: natFixWorkerTSetting("MODEL_GATEWAY_WORKER_GENERATION", ""), reason: NativeRefusedEnvironment},
		"error: a missing control descriptors setting": {env: natFixWorkerTSetting("MODEL_GATEWAY_CONTROL_FDS", ""), reason: NativeRefusedEnvironment},
		"error: a missing listener descriptor setting": {env: natFixWorkerTSetting("MODEL_GATEWAY_WORKER_LISTENER_FD", ""), reason: NativeRefusedEnvironment},
		"error: a missing drain descriptor setting":    {env: natFixWorkerTSetting("MODEL_GATEWAY_WORKER_DRAIN_FD", ""), reason: NativeRefusedEnvironment},
		"error: an uppercase generation setting": {env: func(env []string) []string {
			return natFixWorkerTMapSetting(env, "MODEL_GATEWAY_WORKER_GENERATION", strings.ToUpper)
		}, reason: NativeRefusedEnvironment},
		"error: a generation setting of 31 digits": {env: func(env []string) []string {
			return natFixWorkerTMapSetting(env, "MODEL_GATEWAY_WORKER_GENERATION", func(g string) string { return g[1:] })
		}, reason: NativeRefusedEnvironment},
		"error: report and liveness descriptors swapped":        {env: natFixWorkerTSetting("MODEL_GATEWAY_CONTROL_FDS", "4,3"), reason: NativeRefusedEnvironment},
		"error: a listener descriptor setting other than 5":     {env: natFixWorkerTSetting("MODEL_GATEWAY_WORKER_LISTENER_FD", "7"), reason: NativeRefusedEnvironment},
		"error: a drain descriptor setting with a leading zero": {env: natFixWorkerTSetting("MODEL_GATEWAY_WORKER_DRAIN_FD", "06"), reason: NativeRefusedEnvironment},
		"error: a fixture channel in the environment":           {env: natFixWorkerTSetting("NODE_CHANNEL_FD", "3"), reason: NativeRefusedEnvironment},
		"error: the image key in the environment":               {env: natFixWorkerTSetting(NativeImageKey, "/nonexistent"), reason: NativeRefusedEnvironment},
		"error: no test sandbox in the environment":             {env: natFixWorkerTSetting("MODEL_GATEWAY_TEST_SANDBOX", ""), reason: NativeRefusedEnvironment},
		"error: usage reporting not disabled":                   {env: natFixWorkerTSetting("CODEX_GATEWAY_USAGE_ENDPOINT", ""), reason: NativeRefusedEnvironment},
		"error: no report slot":                                 {slot: missing(0), reason: NativeRefusedReport},
		"error: a report slot that is a pipe's read end": {slot: decoy(0, func(t *testing.T, _ nativeHarness, _ *natFixWorkerTHandoff) natFixWorkerTDecoy {
			return natFixWorkerTPipeEnd(t, true)
		}), reason: NativeRefusedReport},
		"error: a report slot that is a regular file": {slot: decoy(0, regular), reason: NativeRefusedReport},
		"error: no liveness slot":                     {slot: missing(1), reason: NativeRefusedLiveness},
		"error: a liveness slot that is a pipe's write end": {slot: decoy(1, func(t *testing.T, _ nativeHarness, _ *natFixWorkerTHandoff) natFixWorkerTDecoy {
			return natFixWorkerTPipeEnd(t, false)
		}), reason: NativeRefusedLiveness},
		"error: a liveness slot that is a regular file":         {slot: decoy(1, regular), reason: NativeRefusedLiveness},
		"error: no listener slot":                               {slot: missing(2), reason: NativeRefusedListener},
		"error: a listener slot that is a regular file":         {slot: decoy(2, regular), reason: NativeRefusedListener},
		"error: a listener slot that is a connected TCP stream": {slot: sock(2, "tcp-stream-at-setting"), reason: NativeRefusedListener},
		"error: a listener slot that is a Unix listener":        {slot: sock(2, "unix-listener"), reason: NativeRefusedListener},
		"error: a listener slot that is a UDP socket":           {slot: sock(2, "udp"), reason: NativeRefusedListener},
		"error: a listener bound to another port than the setting": {slot: decoy(2, func(t *testing.T, _ nativeHarness, _ *natFixWorkerTHandoff) natFixWorkerTDecoy {
			f, _ := natFixWorkerTListener(t)
			return natFixWorkerTDecoy{file: f, shape: natFixWorkerTShapeListener}
		}), reason: NativeRefusedListener},
		"error: a listener slot that is bound but not listening": {slot: sock(2, "tcp-bound"), reason: NativeRefusedListener},
		"error: a listener slot that is an IPv6 listener":        {slot: sock(2, "tcp6-listener"), reason: NativeRefusedListener},
		"error: a listener on another loopback address":          {linux: true, slot: sock(2, "tcp4-other-address"), reason: NativeRefusedListener},
		"error: no drain slot":                                   {slot: missing(3), reason: NativeRefusedDrain},
		"error: a drain slot that is a TCP stream":               {slot: sock(3, "tcp-stream"), reason: NativeRefusedDrain},
		"error: a drain slot that is not connected":              {slot: sock(3, "unix-unconnected"), reason: NativeRefusedDrain},
		"error: a drain slot that is a datagram socket":          {slot: sock(3, "unix-datagram"), reason: NativeRefusedDrain},
		"error: a drain slot whose peer is already gone":         {slot: sock(3, "unix-peer-gone"), reason: NativeRefusedDrain},
		"error: report and liveness slots on one pipe": {linux: true, slot: decoy(1, func(t *testing.T, _ nativeHarness, ho *natFixWorkerTHandoff) natFixWorkerTDecoy {
			return natFixWorkerTDecoy{file: natFixWorkerTDup(t, ho.report)}
		}), reason: NativeRefusedAlias},
		"error: an admitted generation that differs from the inherited one": {admit: func(id *NativeWorkerID) { id.Generation = natFixWorkerTOther }, reason: NativeRefusedIdentity},
		"error: an admitted port that differs from the inherited one": {admit: func(id *NativeWorkerID) {
			if id.Port == 65535 {
				id.Port--
			} else {
				id.Port++
			}
		}, reason: NativeRefusedIdentity},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.linux && runtime.GOOS != "linux" {
				t.Logf("not decided on %s: only Linux gives the two ends of one pipe one identity and routes all of 127.0.0.0/8 to loopback", runtime.GOOS)
				return
			}
			h := newNativeHarness(t)
			ho := natFixWorkerTNewHandoff(t)
			files := slices.Clone(ho.files)
			var planted natFixWorkerTDecoy
			shapes := []string{"", "", natFixWorkerTShapeListener, natFixWorkerTShapeDrain}
			if tt.slot != nil {
				files[tt.slot.index], shapes[tt.slot.index] = nil, ""
				if tt.slot.decoy != nil {
					planted = tt.slot.decoy(t, h, ho)
					files[tt.slot.index], shapes[tt.slot.index] = planted.file, planted.shape
					if planted.port != 0 {
						ho.port = planted.port
					}
				}
			}
			// The row expects exactly one reason, decided before any preparation on the very descriptors it hands over
			// (the replaced slot's endpoint is no longer among them; the row keeps every handle until the launch), and
			// by the declarations' precedence before any ambiguity is considered: the environment and then a missing
			// slot come before any alias, so those rows always expect their own reason. Otherwise two descriptors with
			// one nonzero identity are an alias, the only answer. Two sockets sharing inode zero are told apart by the
			// shapes the row recorded where it made them; only a pair it cannot tell apart that way could turn the
			// expected reason into an alias, and only then is the row not decided. Every descriptor is stated first,
			// and a failed observation or a shared zero identity on anything but two sockets fails the row.
			want := tt.reason
			aliased, unresolved := natFixWorkerTAliased(t, files, shapes)
			switch {
			case tt.reason == NativeRefusedEnvironment, tt.slot != nil && tt.slot.decoy == nil:
				// Precedence: the row's own reason, whatever any two other slots share.
			case aliased:
				t.Logf("%s: two handed descriptors share a nonzero identity; the alias takes precedence", runtime.GOOS)
				want = NativeRefusedAlias
			case unresolved && tt.reason != NativeRefusedAlias:
				t.Logf("not decided on this system (%s): two handed sockets of one shape share device and inode zero, so an alias could change the expected reason", runtime.GOOS)
				return
			}
			s := natFixWorkerTPrepare(t, h, 0, 1)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			env := natFixWorkerTEnv(h, ho.port, ho.generation)
			if tt.env != nil {
				env = tt.env(env)
			}
			child, stdout, stderr := natFixWorkerTStart(t, h, s, "", []string{"serve-worker"}, env, files)
			for _, f := range ho.files {
				_ = f.Close() // The row's copies of the endpoints a decoy replaced.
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
			// The refusal names the defect by the precedence the declarations give; a wrong implementation reports,
			// serves, or names another slot.
			got, err := natFixWorkerTEvent(ctx, t, peer)
			t.Logf("%s: first event %s (%v)", runtime.GOOS, natFixWorkerTShow(got, NativeWorkerEvent{}), natFixWorkerTClass(err))
			if err != nil || got != (NativeWorkerEvent{Kind: NativeWorkerRefused, Reason: want}) {
				t.Fatalf("first event = %s (%v), want a refusal with reason %d", natFixWorkerTShow(got, NativeWorkerEvent{}), natFixWorkerTClass(err), want)
			}
			if got, err := natFixWorkerTEvent(ctx, t, peer); err == nil {
				t.Errorf("event after the refusal = %s, want the end of the stream", natFixWorkerTShow(got, NativeWorkerEvent{}))
			}
			if diff := gocmp.Diff(exitedWith(64), l.finish(t, deadline)); diff != "" {
				t.Errorf("outcome mismatch (-want +got):\n%s", diff)
			}
			report, err := natFixWorkerTRead(ho.report, natFixWorkerTReportLimit, deadline)
			if err != nil {
				t.Errorf("fixture error: read the report stream: %v", natFixWorkerTClass(err))
			}
			natFixWorkerTNoBytes(t, "report", report)
			if planted.written != nil {
				natFixWorkerTNoBytes(t, "the row's decoy", planted.written(t))
			}
			l.drained(t)
		})
	}
}

// natFixWorkerTAliased states every handed descriptor, failing the row on an error before any identity is taken
// from it, and reports whether two of them share a nonzero device and inode (aliased), and whether two sockets share
// inode zero, which some kernels give sockets instead of an identity, without shapes recorded by the row that tell
// them apart (unresolved). A shared zero identity on anything but two sockets fails the row.
func natFixWorkerTAliased(t *testing.T, files []*os.File, shapes []string) (aliased, unresolved bool) {
	t.Helper()
	type seen struct {
		socket bool
		shape  string
	}
	byID := map[[2]uint64][]seen{}
	for i, f := range files {
		if f == nil {
			continue
		}
		info, err := f.Stat()
		if err != nil {
			t.Fatalf("fixture error: stat a handed descriptor: %v", natFixWorkerTClass(err))
		}
		id, ok := identityOf(info)
		if !ok {
			t.Fatalf("fixture error: a handed descriptor has no identity")
		}
		key := [2]uint64{id.dev, id.ino}
		this := seen{socket: info.Mode()&fs.ModeSocket != 0, shape: shapes[i]}
		for _, other := range byID[key] {
			switch {
			case id.ino != 0:
				aliased = true
			case !this.socket || !other.socket:
				t.Fatalf("fixture error: two handed descriptors that are not both sockets share device and inode zero")
			case this.shape == "" || other.shape == "" || this.shape == other.shape:
				unresolved = true
			}
		}
		byID[key] = append(byID[key], this)
	}
	return aliased, unresolved
}

// natFixWorkerTMapSetting rewrites the value of one entry of the spawn profile.
func natFixWorkerTMapSetting(env []string, name string, change func(string) string) []string {
	out := slices.Clone(env)
	for i, entry := range out {
		if key, value, _ := strings.Cut(entry, "="); key == name {
			out[i] = key + "=" + change(value)
		}
	}
	return out
}

// natFixWorkerTSettingFrom prefixes the value of one entry of the spawn profile.
func natFixWorkerTSettingFrom(env []string, name, prefix string) []string {
	return natFixWorkerTMapSetting(env, name, func(v string) string { return prefix + v })
}

func TestNativeWorkerLivenessEndedBeforeReport(t *testing.T) {
	// The supervisor left before the worker could report, which is a clean parent loss: the worker exits with
	// status zero, reports nothing and declares no readiness. A wrong implementation reports and declares readiness
	// anyway, waits for a TERM that no one will send, or treats the loss as a fixture failure.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 1)
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	ho := natFixWorkerTNewHandoff(t)
	if err := ho.liveness.Close(); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	l := &natFixWorkerTLaunch{ho: ho}
	l.child, l.stdout, l.stderr = natFixWorkerTStart(t, h, s, "", []string{"serve-worker"}, natFixWorkerTEnv(h, ho.port, ho.generation), ho.files)
	// Liveness is rechecked throughout admission, so the worker may end before AUTH or ADMIT: the controller stays
	// available for the handshake window, and neither an accept miss nor a refused admission decides the row.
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
	if diff := gocmp.Diff(exitedWith(0), l.finish(t, deadline)); diff != "" {
		t.Errorf("outcome mismatch (-want +got):\n%s", diff)
	}
	if report, err := natFixWorkerTRead(ho.report, natFixWorkerTReportLimit, deadline); report != "" || err != nil {
		t.Errorf("report: %d bytes (%v), want an empty stream", len(report), natFixWorkerTClass(err))
	}
}

func TestNativeWorkerTERMBetweenReportAndReady(t *testing.T) {
	// TERM is sent after the report reached its end of stream and before READY is read; it is acknowledged, and only
	// after READY. The row proves the signal came after the report, not that it came before READY was emitted, so
	// it catches a worker that lets TERM overtake READY or loses a TERM that arrived first. That the handler is
	// installed before the report is decided by reading.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 1)
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	l := natFixWorkerTLaunchWorker(t, h, s)
	l.peer = natFixWorkerTAdmitOwned(ctx, t, s.trial, 0, l.child, l.ho, NativeExitAfterTERM)
	if report, err := natFixWorkerTRead(l.ho.report, natFixWorkerTReportLimit, deadline); err != nil || report != natFixWorkerTListening(l.ho.port, l.ho.generation) {
		t.Fatalf("report of %d bytes (%v), want exactly the listening line and its end of stream", len(report), natFixWorkerTClass(err))
	}
	l.term(t)
	natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerReady, 1))
	natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerTERM, 2))
	if diff := gocmp.Diff(exitedWith(0), l.finish(t, deadline)); diff != "" {
		t.Errorf("outcome mismatch (-want +got):\n%s", diff)
	}
}

func TestNativeWorkerAlarm(t *testing.T) {
	// With its controller and its liveness held and TERM acknowledged in stay mode, nothing but the worker's own
	// alarm can end it. A wrong implementation keeps the 20 second fail-safe or has no bound at all. A bound renewed
	// at admission falls inside the margin and is decided by reading.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 1)
	ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
	defer cancel()
	l := natFixWorkerTServe(ctx, t, h, s, 0, NativeStayAfterTERM)
	l.term(t)
	natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerTERM, 2))
	// The entry follows the owner's start, so the worker must still hold its exit barrier one margin before the
	// bound. The observation is live, made on the barrier itself; one that returns late is inconclusive.
	check := natFixWorkerTAlarm - natFixWorkerTAlarmMargin
	n, class := natFixWorkerTBarrierOnce(l.child, l.child.start.Add(check))
	observed := time.Since(l.child.start)
	switch {
	case n != 0:
		t.Errorf("the worker wrote %d bytes to its exit barrier", n)
	case class == "deadline" && observed < natFixWorkerTAlarm:
		t.Logf("%s: the worker was alive %v after its start", runtime.GOOS, observed)
	case class == "deadline":
		t.Errorf("fixture error: hosted condition not met: the liveness check due %v after start returned at %v, at or after the bound; inconclusive, never a pass", check, observed)
	case class == "end" && observed < check:
		t.Errorf("the worker ended %v after its start, before its bound of %v", observed, natFixWorkerTAlarm)
	default:
		t.Errorf("fixture error: hosted condition not met: the liveness check due %v after start returned at %v (%s); inconclusive", check, observed, class)
	}
	// The owner's barrier allows the margin after the bound; a kill by the owner fails the row.
	got := l.finish(t, l.child.start.Add(natFixWorkerTAlarm+natFixWorkerTAlarmMargin))
	if diff := gocmp.Diff(nativeOutcome{Code: -1, Signal: "alarm clock"}, got); diff != "" {
		t.Errorf("outcome mismatch (-want +got):\n%s", diff)
	}
}

func TestNativeWorkerQueuedConnection(t *testing.T) {
	// A connection queued on the listener before the worker started is consumed by its first accept: on Darwin that
	// accept is the listening check. A wrong implementation drops the connection it consumed.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 1)
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	ho := natFixWorkerTNewHandoff(t)
	queued := natFixWorkerTDial(t, ho.port, deadline)
	if _, err := queued.Write([]byte(natFixWorkerTHealthRequest(ho.port))); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	child, stdout, stderr := natFixWorkerTStart(t, h, s, "", []string{"serve-worker"}, natFixWorkerTEnv(h, ho.port, ho.generation), ho.files)
	l := &natFixWorkerTLaunch{ho: ho, child: child, stdout: stdout, stderr: stderr}
	l.peer = natFixWorkerTAdmitOwned(ctx, t, s.trial, 0, child, ho, NativeExitAfterTERM)
	if report, err := natFixWorkerTRead(ho.report, natFixWorkerTReportLimit, deadline); err != nil || report != natFixWorkerTListening(ho.port, ho.generation) {
		t.Fatalf("report of %d bytes (%v), want exactly the listening line and its end of stream", len(report), natFixWorkerTClass(err))
	}
	natFixWorkerTWant(ctx, t, l.peer, l.id(NativeWorkerReady, 1))
	answer, err := natFixWorkerTRead(queued, natFixWorkerTResponseLimit, deadline)
	if err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("queued connection: read after %d bytes: %v", len(answer), natFixWorkerTClass(err))
	}
	if bad := natFixWorkerTParse(t, answer).differ(natFixWorkerTJSON(200, `{"ok":true}`)); bad != nil {
		t.Errorf("answer on the queued connection mismatch: fields %v differ", bad)
	}
	_ = ho.liveness.Close()
	if diff := gocmp.Diff(exitedWith(0), l.finish(t, deadline)); diff != "" {
		t.Errorf("outcome mismatch (-want +got):\n%s", diff)
	}
}

func TestNativeWorkerReuse(t *testing.T) {
	// One staged path answers a version, an original worker and its replacement, each on its own ticket; a wrong
	// implementation reuses a ticket, binds the trial to one launch, or restages for the replacement.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 1, 2)
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()

	version, stdout, stderr := natFixWorkerTStart(t, h, s, "", []string{"version"}, []string{}, nil)
	peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeVersion, 0)
	if err != nil || peer.PID() != version.cmd.Process.Pid {
		t.Fatalf("AcceptLaunch(version, 0) = %v; the peer must be the owned version child", natFixWorkerTClass(err))
	}
	for _, step := range []func() error{
		func() error { return peer.Admit(version.cmd.Process.Pid) },
		func() error { return peer.ReadAnnounce(ctx) },
		func() error { return peer.RequestVersion(ctx) },
		func() error { return peer.Acknowledge(ctx) },
	} {
		if err := step(); err != nil {
			t.Fatalf("version exchange: %v", natFixWorkerTClass(err))
		}
	}
	if diff := gocmp.Diff(exitedWith(0), natFixWorkerTFinish(t, version, deadline)); diff != "" {
		t.Errorf("version outcome mismatch (-want +got):\n%s", diff)
	}
	natFixWorkerTSame(t, "version output", natFixWorkerTReadHeld(t, stdout)+natFixWorkerTReadHeld(t, stderr), nativeVersionLine)

	original := natFixWorkerTServe(ctx, t, h, s, 0, NativeExitAfterTERM)
	original.term(t)
	natFixWorkerTWant(ctx, t, original.peer, original.id(NativeWorkerTERM, 2))
	if diff := gocmp.Diff(exitedWith(0), original.finish(t, deadline)); diff != "" {
		t.Errorf("original outcome mismatch (-want +got):\n%s", diff)
	}
	replacement := natFixWorkerTServe(ctx, t, h, s, 1, NativeExitAfterTERM)
	if replacement.ho.generation == original.ho.generation {
		t.Fatalf("fixture error: two launches drew one generation")
	}
	replacement.exit(ctx, t, replacement.ho.generation, replacement.ho.token, 3)
	natFixWorkerTWant(ctx, t, replacement.peer, replacement.id(NativeWorkerExiting, 2))
	if diff := gocmp.Diff(exitedWith(3), replacement.finish(t, deadline)); diff != "" {
		t.Errorf("replacement outcome mismatch (-want +got):\n%s", diff)
	}
	natFixWorkerTRefusedQuickly(t, s.trial, NativeWorker, 0, ErrNativeCapabilityConsumed)
	natFixWorkerTRefusedQuickly(t, s.trial, NativeVersion, 0, ErrNativeCapabilityConsumed)
	if again, err := s.trial.VerifiedPath(); err != nil || again != s.path {
		t.Errorf("VerifiedPath after three launches = %v, want the same staged path", natFixWorkerTClass(err))
	}
}

func TestNativeWorkerCompetingLaunches(t *testing.T) {
	// Two launches for one worker ticket: exactly one authenticates and becomes ready, the other never reports and
	// does not exit successfully. A wrong implementation lets the second complete the same expectation.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 1)
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	var launches [2]*natFixWorkerTLaunch
	for i := range launches {
		launches[i] = natFixWorkerTLaunchWorker(t, h, s)
	}
	peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0)
	if err != nil {
		t.Fatalf("AcceptLaunch(worker, 0): %v", natFixWorkerTClass(err))
	}
	winner, loser := launches[0], launches[1]
	if peer.PID() == loser.child.cmd.Process.Pid {
		winner, loser = loser, winner
	}
	if peer.PID() != winner.child.cmd.Process.Pid {
		t.Fatalf("peer process %d is neither owned child", peer.PID())
	}
	winner.peer = peer
	id := NativeWorkerID{Generation: winner.ho.generation, PID: peer.PID(), Port: winner.ho.port}
	if err := natFixWorkerTGuardErr(t, "AdmitWorker", func() error { return peer.AdmitWorker(ctx, id, NativeExitAfterTERM, winner.ho.token) }); err != nil {
		t.Fatalf("AdmitWorker: %v", natFixWorkerTClass(err))
	}
	if report, err := natFixWorkerTRead(winner.ho.report, natFixWorkerTReportLimit, deadline); err != nil || report != natFixWorkerTListening(winner.ho.port, winner.ho.generation) {
		t.Fatalf("report of %d bytes (%v), want exactly the listening line and its end of stream", len(report), natFixWorkerTClass(err))
	}
	natFixWorkerTWant(ctx, t, peer, winner.id(NativeWorkerReady, 1))
	natFixWorkerTRefusedQuickly(t, s.trial, NativeWorker, 0, ErrNativeCapabilityConsumed)
	winner.exit(ctx, t, winner.ho.generation, winner.ho.token, 0)
	natFixWorkerTWant(ctx, t, peer, winner.id(NativeWorkerExiting, 2))
	if diff := gocmp.Diff(exitedWith(0), winner.finish(t, deadline)); diff != "" {
		t.Errorf("winner outcome mismatch (-want +got):\n%s", diff)
	}
	if got := loser.finish(t, deadline); !got.Exited || got.Code == 0 {
		t.Errorf("the second launch's outcome = %+v, want a normal exit with a nonzero status", got)
	}
	if report, err := natFixWorkerTRead(loser.ho.report, natFixWorkerTReportLimit, deadline); report != "" || err != nil {
		t.Errorf("the second launch's report: %d bytes (%v), want an empty stream", len(report), natFixWorkerTClass(err))
	}
}

func TestNativeWorkerFirstArrivalUnintended(t *testing.T) {
	// The first launch to connect is not the one the supervisor started for this ticket. The intended child is
	// fixed by the row, independently of the connection: admitting it on the other peer is refused as unbound, the
	// ticket stays consumed, and the intended child then takes the next ticket. A wrong implementation admits
	// whichever peer arrived first.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 2)
	deadline := time.Now().Add(natFixWorkerTRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	unintended := natFixWorkerTLaunchWorker(t, h, s)
	peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0)
	if err != nil || peer.PID() != unintended.child.cmd.Process.Pid {
		t.Fatalf("fixture error: the only running launch did not authenticate for ticket 0 (%v)", natFixWorkerTClass(err))
	}
	intended := natFixWorkerTLaunchWorker(t, h, s)
	id := NativeWorkerID{Generation: intended.ho.generation, PID: intended.child.cmd.Process.Pid, Port: intended.ho.port}
	if err := natFixWorkerTGuardErr(t, "AdmitWorker", func() error { return peer.AdmitWorker(ctx, id, NativeExitAfterTERM, intended.ho.token) }); !errors.Is(err, ErrNativeUnbound) {
		t.Errorf("AdmitWorker of the intended child on the first arrival's peer = %v, want %v", natFixWorkerTClass(err), ErrNativeUnbound)
	}
	natFixWorkerTRefusedQuickly(t, s.trial, NativeWorker, 0, ErrNativeCapabilityConsumed)
	intended.peer = natFixWorkerTAdmitOwned(ctx, t, s.trial, 1, intended.child, intended.ho, NativeExitAfterTERM)
	if report, err := natFixWorkerTRead(intended.ho.report, natFixWorkerTReportLimit, deadline); err != nil || report != natFixWorkerTListening(intended.ho.port, intended.ho.generation) {
		t.Fatalf("report of %d bytes (%v), want exactly the listening line and its end of stream", len(report), natFixWorkerTClass(err))
	}
	natFixWorkerTWant(ctx, t, intended.peer, intended.id(NativeWorkerReady, 1))
	intended.exit(ctx, t, intended.ho.generation, intended.ho.token, 0)
	natFixWorkerTWant(ctx, t, intended.peer, intended.id(NativeWorkerExiting, 2))
	if diff := gocmp.Diff(exitedWith(0), intended.finish(t, deadline)); diff != "" {
		t.Errorf("intended outcome mismatch (-want +got):\n%s", diff)
	}
	if got := unintended.finish(t, deadline); !got.Exited || got.Code == 0 {
		t.Errorf("the first arrival's outcome = %+v, want a normal exit with a nonzero status", got)
	}
	if report, err := natFixWorkerTRead(unintended.ho.report, natFixWorkerTReportLimit, deadline); report != "" || err != nil {
		t.Errorf("the first arrival's report: %d bytes (%v), want an empty stream", len(report), natFixWorkerTClass(err))
	}
}

func TestNativeWorkerVersionGoneBeforeAuth(t *testing.T) {
	// The owner ends the version child before the controller accepts: whether or not it connected, the expectation
	// ends for good and a later launch cannot complete it.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 1, 0)
	child, stdout, stderr := natFixWorkerTStart(t, h, s, "", []string{"version"}, []string{}, nil)
	natFixWorkerTKill(t, child)
	if diff := gocmp.Diff(nativeOutcome{Code: -1, Signal: "killed"}, natFixWorkerTFinish(t, child, time.Now().Add(natFixWorkerTRowLimit))); diff != "" {
		t.Errorf("outcome mismatch (-want +got):\n%s", diff)
	}
	ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTMiss)
	defer cancel()
	// A dead client's queued connection fails authentication; no connection at all cancels the ticket. Either way
	// the call fails. Whether the controller stopped reading the version is decided by reading.
	if _, err := natFixWorkerTAccept(ctx, t, s.trial, NativeVersion, 0); err == nil {
		t.Errorf("AcceptLaunch for the ended child succeeded, want a refusal")
	}
	natFixWorkerTRefusedQuickly(t, s.trial, NativeVersion, 0, ErrNativeCapabilityConsumed)
	natFixWorkerTNoBytes(t, "output", natFixWorkerTReadHeld(t, stdout)+natFixWorkerTReadHeld(t, stderr))
}

func TestNativeWorkerStaging(t *testing.T) {
	tests := map[string]struct {
		symlink bool
	}{
		"error: a staged image replaced by a copy is refused":    {},
		"error: a staged image replaced by a symlink is refused": {symlink: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// A wrong implementation checks the name or follows the symlink instead of the retained staged file.
			// This is the accessor's refusal only; the running image is verified by the worker itself.
			h := newNativeHarness(t)
			s := natFixWorkerTPrepareKeeping(t, h, 0, 1)
			substitute := s.substituteImage(t, tt.symlink)
			if _, err := s.trial.VerifiedPath(); !errors.Is(err, ErrNativeImage) {
				t.Errorf("VerifiedPath after the substitution = %v, want an error wrapping %v", natFixWorkerTClass(err), ErrNativeImage)
			}
			if err := s.trial.Close(); err == nil {
				t.Errorf("Close after the substitution reported nothing, want the foreign entry reported")
			}
			if info, err := s.dir.Lstat(s.base); err != nil || !os.SameFile(info, substitute) {
				t.Errorf("the substitute after Close: %v, want it left in place", natFixWorkerTClass(err))
			}
		})
	}
}

// writable grants the retained staged directory its owner's write permission through the verified directory handle
// and returns the restoration, which the caller defers; a failed grant ends the row before any change.
func (s *natFixWorkerTTrial) writable(t *testing.T) func() {
	t.Helper()
	d := s.dirHandle(t)
	mode := s.dirInfo.Mode().Perm()
	if err := d.Chmod(mode | 0o200); err != nil {
		t.Fatalf("grant write permission on the staged directory: %v", natFixWorkerTClass(err))
	}
	return func() {
		if err := d.Chmod(mode); err != nil {
			t.Errorf("restore the staged directory's mode: %v", natFixWorkerTClass(err))
		}
	}
}

// replaceTickets puts a row-made file holding data in place of the verified tickets file, or removes it when data
// is nil, through the retained directory. Each step runs only after the checks before it succeeded: the original is
// verified first, the directory's write permission is granted through its verified handle and restored on every
// path, and the row's own file is renamed into place only once it was written, made read-only and stated. At the
// row's end that file is removed only while the entry is still it; only its absence is not an error. It returns the
// row's file, nil after a removal.
func (s *natFixWorkerTTrial) replaceTickets(t *testing.T, data []byte) fs.FileInfo {
	t.Helper()
	original := s.openTickets(t)
	originalInfo, err := original.Stat()
	if err := errors.Join(err, original.Close()); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	restore := s.writable(t)
	defer restore()
	if data == nil {
		// The entry is removed only while it is still the verified original.
		if named, err := s.dir.Lstat("tickets"); err != nil || !os.SameFile(named, originalInfo) {
			t.Fatalf("the tickets entry changed before its removal: %v", natFixWorkerTClass(err))
		}
		if err := s.dir.Remove("tickets"); err != nil {
			t.Fatalf("remove the tickets file: %v", natFixWorkerTClass(err))
		}
		return nil
	}
	name := randomName(t, "tickets-")
	f, err := s.dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		t.Fatalf("create the row's tickets file: %v", natFixWorkerTClass(err))
	}
	created, err := f.Stat()
	if err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Chmod(0o400)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	s.cleanupEntry(t, name, created) // Covers the temporary name when a later step fails.
	if err != nil {
		t.Fatalf("write the row's tickets file: %v", natFixWorkerTClass(err))
	}
	if named, err := s.dir.Lstat(name); err != nil || !os.SameFile(named, created) {
		t.Fatalf("the row's tickets file changed before the rename: %v", natFixWorkerTClass(err))
	}
	if source, err := s.dir.Lstat(name); err != nil || !os.SameFile(source, created) {
		t.Fatalf("the row's tickets file changed before the replacement: %v", natFixWorkerTClass(err))
	}
	if current, err := s.dir.Lstat("tickets"); err != nil || !os.SameFile(current, originalInfo) {
		t.Fatalf("the tickets entry changed before the replacement: %v", natFixWorkerTClass(err))
	}
	if err := s.dir.Rename(name, "tickets"); err != nil {
		t.Fatalf("rename the row's tickets file into place: %v", natFixWorkerTClass(err))
	}
	s.cleanupEntry(t, "tickets", created)
	return created
}

// cleanupEntry removes name from the retained directory when the row ends, only while the entry is still the row's
// own file want. A missing entry is not an error; a different one is left in place and reported.
func (s *natFixWorkerTTrial) cleanupEntry(t *testing.T, name string, want fs.FileInfo) {
	t.Helper()
	if want == nil {
		return
	}
	t.Cleanup(func() {
		restore := s.writable(t)
		defer restore()
		// The entry is checked immediately before its removal, after the directory was made writable.
		info, err := s.dir.Lstat(name)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return
		case err != nil:
			t.Errorf("the row's entry before cleanup: %v", natFixWorkerTClass(err))
			return
		case !os.SameFile(info, want):
			t.Errorf("the staged entry is no longer the row's file; left in place")
			return
		}
		if err := s.dir.Remove(name); err != nil {
			t.Errorf("remove the row's entry: %v", natFixWorkerTClass(err))
		}
	})
}

// substituteImage replaces the staged image, through the retained directory, by a row-made copy of its bytes or by
// a symlink to such a copy. The original is verified first and every step runs only after the previous one
// succeeded. It returns the entry now under the staged name; the row's entries are removed at its end only while
// they are still the row's own.
func (s *natFixWorkerTTrial) substituteImage(t *testing.T, symlink bool) fs.FileInfo {
	t.Helper()
	src, err := s.dir.OpenFile(s.base, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open the staged image: %v", natFixWorkerTClass(err))
	}
	natFixWorkerTCloseAtCleanup(t, src)
	info, err := src.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(info, s.image) {
		t.Fatalf("the staged image is not the retained regular file: %v", natFixWorkerTClass(err))
	}
	data, err := io.ReadAll(io.NewSectionReader(src, 0, info.Size()+1))
	if err != nil || int64(len(data)) != info.Size() {
		t.Fatalf("read the staged image: %d bytes (%v), want %d", len(data), natFixWorkerTClass(err), info.Size())
	}
	restore := s.writable(t)
	defer restore()
	copyName := randomName(t, "copy-")
	f, err := s.dir.OpenFile(copyName, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o700)
	if err != nil {
		t.Fatalf("create the copy: %v", natFixWorkerTClass(err))
	}
	copied, err := f.Stat()
	if err == nil {
		_, err = f.Write(data)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	s.cleanupEntry(t, copyName, copied)
	if err != nil {
		t.Fatalf("write the copy: %v", natFixWorkerTClass(err))
	}
	moved, movedName := copied, copyName
	if symlink {
		linkName := randomName(t, "link-")
		if err := s.dir.Symlink(copyName, linkName); err != nil {
			t.Fatalf("create the symlink: %v", natFixWorkerTClass(err))
		}
		if moved, err = s.dir.Lstat(linkName); err != nil {
			t.Fatalf("state the symlink: %v", natFixWorkerTClass(err))
		}
		s.cleanupEntry(t, linkName, moved)
		movedName = linkName
	}
	// Both entries of the rename are checked immediately before it: the source is still the row's own, the
	// destination still the retained image.
	if source, err := s.dir.Lstat(movedName); err != nil || !os.SameFile(source, moved) {
		t.Fatalf("the row's substitute changed before the substitution: %v", natFixWorkerTClass(err))
	}
	if current, err := s.dir.Lstat(s.base); err != nil || !os.SameFile(current, s.image) {
		t.Fatalf("the staged entry changed before the substitution: %v", natFixWorkerTClass(err))
	}
	if err := s.dir.Rename(movedName, s.base); err != nil {
		t.Fatalf("put the substitute in place: %v", natFixWorkerTClass(err))
	}
	s.cleanupEntry(t, s.base, moved)
	return moved
}

func TestNativeWorkerCloseKeepsForeignTickets(t *testing.T) {
	// The tickets file was replaced after preparation: Close removes only what the trial created and reports the
	// foreign entry. A wrong implementation removes by name.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepareKeeping(t, h, 0, 1)
	created := s.replaceTickets(t, make([]byte, s.ticketsLen()))
	if err := s.trial.Close(); err == nil {
		t.Errorf("Close after the tickets file was replaced reported nothing, want the foreign entry reported")
	}
	if info, err := s.dir.Lstat("tickets"); err != nil || !os.SameFile(info, created) {
		t.Errorf("the foreign tickets file after Close: %v, want it left in place", natFixWorkerTClass(err))
	}
}

func TestNativeWorkerForeignTickets(t *testing.T) {
	tests := map[string]struct {
		remove bool
	}{
		"error: a launch whose tickets file was replaced neither authenticates nor reports": {},
		"error: a launch whose tickets file is missing neither authenticates nor reports":   {remove: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// The staged image itself runs, verified again right before the start; only the sidecar beside it
			// changed. The replacement holds the very same bytes, so a wrong implementation that opens the file by
			// name without checking the identity its basename records connects. The row never accepts during the
			// launch: a control launch beside the original file, seen queued by the row's own listener watch and
			// authenticated as the owned child, proves the watch on this host, and that watch must then see no
			// connection through the launch's whole handshake window. A launch that connects and is refused by the
			// controller is therefore a failure too; a fallback to another capability is decided by reading.
			h := newNativeHarness(t)
			s := natFixWorkerTPrepareKeeping(t, h, 0, 2)
			natFixWorkerTWatchedControl(t, h, s, 1)
			var data []byte
			if !tt.remove {
				data = s.tickets(t)
			}
			s.replaceTickets(t, data)
			l := natFixWorkerTLaunchWorker(t, h, s)
			natFixWorkerTNoConnection(t, s, l.child)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			natFixWorkerTFixtureFailure(t, l.finish(t, deadline))
			report, err := natFixWorkerTRead(l.ho.report, natFixWorkerTReportLimit, deadline)
			if err != nil {
				t.Errorf("fixture error: read the report stream: %v", natFixWorkerTClass(err))
			}
			natFixWorkerTNoBytes(t, "report", report)
		})
	}
}

// natFixWorkerTRawControl plays the controller side on the trial's listener without the API under test. It requires
// that the connection is the owned child by the kernel's peer credentials, sends a CHALLENGE naming index and, when
// an AUTH arrives, verifies challenge, ticket, claimed process and linked tag before it sends admit. It reports
// whether a verified AUTH arrived. Mismatches are named by field only; no frame byte is logged.
func natFixWorkerTRawControl(t *testing.T, s *natFixWorkerTTrial, child *nativeChild, index byte, admit func() []byte, deadline time.Time) bool {
	t.Helper()
	conn := natFixWorkerTAcceptRaw(t, s.trial, deadline)
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatalf("fixture error: %s", natFixWorkerTClass(err))
	}
	uid, pid, err := peerCredentials(conn)
	if err != nil || uid != os.Geteuid() || pid != child.cmd.Process.Pid {
		t.Fatalf("fixture error: the raw connection is not the owned child by its kernel credentials (%v)", natFixWorkerTClass(err))
	}
	nonce := natFixWorkerTMustHex(natFixWorkerTHex(t, nativeSecretLen))
	challenge := slices.Concat([]byte{index}, nonce)
	natFixWorkerTWriteRaw(t, conn, deadline, natFixWorkerTFrame(NativeWorker, natFixWorkerTOpChallenge, len(challenge), challenge))
	counted := &natFixWorkerTCounted{r: conn}
	auth, err := natFixWorkerTReadFrame(counted)
	switch {
	case err == nil:
	case counted.n > 0: // Checked before the timeout, so a partial frame followed by a timeout is named partial.
		t.Errorf("the worker sent %d bytes that are not one acceptable frame: %v", counted.n, natFixWorkerTClass(err))
		return false
	case errors.Is(err, os.ErrDeadlineExceeded):
		t.Errorf("no AUTH and no close before the deadline: the worker kept the connection open")
		return false
	case errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET):
		t.Logf("%s: the worker closed with no byte after CHALLENGE (%v)", runtime.GOOS, natFixWorkerTClass(err))
		return false
	default:
		t.Fatalf("fixture error: read the AUTH frame: %v", natFixWorkerTClass(err))
	}
	if admit == nil {
		return true // No AUTH was wanted: its arrival is the failure, whatever it holds.
	}
	if bad := natFixWorkerTFrameFields(auth, NativeWorker, natFixWorkerTOpAuth, 3*nativeSecretLen+4); bad != nil {
		t.Fatalf("AUTH frame: %v differ", bad)
	}
	p := auth[nativeFrameHeader:]
	for _, f := range []struct {
		name string
		ok   bool
	}{
		{"challenge", string(p[:nativeSecretLen]) == string(nonce)},
		{"ticket", string(p[nativeSecretLen:2*nativeSecretLen]) == string(s.ticket(t, NativeWorker, int(index)))},
		{"claimed process", int64(binary.BigEndian.Uint32(p[2*nativeSecretLen:])) == int64(pid)},
		{"tag", string(p[2*nativeSecretLen+4:]) == string(s.trial.id.tag[:])},
	} {
		if !f.ok {
			t.Fatalf("AUTH frame: the %s field differs; no ADMIT is sent", f.name)
		}
	}
	natFixWorkerTWriteRaw(t, conn, deadline, admit())
	// Nothing follows ADMIT on a malformed admission but the end of the stream.
	if rest, err := natFixWorkerTRead(conn, 0, deadline); err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("after ADMIT the worker sent %d more bytes or did not close: %v", len(rest), natFixWorkerTClass(err))
	}
	return true
}

func TestNativeWorkerMalformedControl(t *testing.T) {
	// valid is the ADMIT this handoff calls for; a row changes only its mode or its length.
	valid := func(ho *natFixWorkerTHandoff, mode byte) []byte {
		return slices.Concat([]byte{mode}, natFixWorkerTMustHex(ho.generation), binary.BigEndian.AppendUint16(nil, ho.port), natFixWorkerTMustHex(ho.token))
	}
	tests := map[string]struct {
		index      byte
		admit      func(ho *natFixWorkerTHandoff) []byte
		wantAuth   bool
		wantStatus *int
	}{
		"error: a CHALLENGE naming an index beyond the bank gets no AUTH": {index: 1}, // admit nil: nothing is sent after it.
		"error: an ADMIT one byte short ends the worker as a malformed frame": {
			index: 0, wantAuth: true, wantStatus: new(65),
			admit: func(ho *natFixWorkerTHandoff) []byte {
				payload := valid(ho, byte(NativeExitAfterTERM))
				return natFixWorkerTFrame(NativeWorker, natFixWorkerTOpAdmit, natFixWorkerTAdmitLen-1, payload[:natFixWorkerTAdmitLen-1])
			},
		},
		"error: an ADMIT with mode zero ends the worker without a report": {
			index: 0, wantAuth: true,
			admit: func(ho *natFixWorkerTHandoff) []byte {
				return natFixWorkerTFrame(NativeWorker, natFixWorkerTOpAdmit, natFixWorkerTAdmitLen, valid(ho, 0))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// A wrong implementation answers any index, or accepts a short or invalid ADMIT and goes on to report.
			h := newNativeHarness(t)
			s := natFixWorkerTPrepare(t, h, 0, 1)
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			l := natFixWorkerTLaunchWorker(t, h, s)
			var admit func() []byte
			if tt.admit != nil {
				admit = func() []byte { return tt.admit(l.ho) }
			}
			if authed := natFixWorkerTRawControl(t, s, l.child, tt.index, admit, deadline); authed != tt.wantAuth {
				t.Errorf("verified AUTH = %v, want %v", authed, tt.wantAuth)
			}
			outcome := l.finish(t, deadline)
			if tt.wantStatus != nil {
				if diff := gocmp.Diff(exitedWith(*tt.wantStatus), outcome); diff != "" {
					t.Errorf("outcome mismatch (-want +got):\n%s", diff)
				}
			} else if !outcome.Exited || outcome.Code == 0 {
				t.Errorf("outcome = %+v, want a normal exit with a nonzero status", outcome)
			}
			if report, err := natFixWorkerTRead(l.ho.report, natFixWorkerTReportLimit, deadline); report != "" || err != nil {
				t.Errorf("report: %d bytes (%v), want an empty stream", len(report), natFixWorkerTClass(err))
			}
		})
	}
}

func TestNativeWorkerPeerGoneAfterChallenge(t *testing.T) {
	// A client that reads CHALLENGE and hangs up before AUTH: the accept consumed the ticket, so the expectation is
	// over. A wrong implementation restores the ticket and waits for another connection. The client is the row's
	// own, dials the trial's listening address with a deadline, and never authenticates.
	h := newNativeHarness(t)
	s := natFixWorkerTPrepare(t, h, 0, 1)
	client := natFixWorkerTStartClient(t, s, func(conn *net.UnixConn) []string {
		_, _, bad := natFixWorkerTChallenge(conn)
		return bad // The goroutine then closes the connection: the hang-up.
	})
	ctx, cancel := context.WithTimeout(t.Context(), natFixWorkerTRowLimit)
	defer cancel()
	if peer, err := natFixWorkerTAccept(ctx, t, s.trial, NativeWorker, 0); peer != nil || err == nil {
		t.Errorf("AcceptLaunch succeeded for a peer that hung up before AUTH")
	}
	if bad := client.result(t, natFixWorkerTJoin); bad != nil {
		t.Errorf("the row's client: CHALLENGE %v", bad)
	}
	natFixWorkerTRefusedQuickly(t, s.trial, NativeWorker, 0, ErrNativeCapabilityConsumed)
}
