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

// The record store's lock is an advisory flock on a retained file of the state root; these rows hold it from the test
// process through an open file description of their own, which only a Unix flock provides.

//go:build unix

package shimstate_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"go.uber.org/goleak"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

const (
	// shimCtxTWatchdog is the real-time bound of each wait of these rows taken separately: every wait has its own, so
	// together they are not one bound on the row. It proves nothing about the reader by itself: it only turns a reader
	// that waits for the lock into a row that stops waiting, settles, and is judged by whether its plant was established.
	shimCtxTWatchdog = 2 * time.Second
	// shimCtxTDeadline is the caller's deadline, counted from the case's start, in the rows that plant one.
	shimCtxTDeadline = 750 * time.Millisecond
	// shimCtxTMargin is the part of the caller's deadline that must still be left when the reading reaches the point the
	// row plants its event at; with less, the row is inconclusive and says so.
	shimCtxTMargin = 250 * time.Millisecond
	// shimCtxTLockName is the record store's retained lock file in the state root.
	shimCtxTLockName = "process-records.lock"
	// shimCtxTJSON and shimCtxTMirror are the supervisor record and its decimal mirror.
	shimCtxTJSON   = shimTRecordName + ".pid.json"
	shimCtxTMirror = shimTRecordName + ".pid"
	// shimCtxTStaleMirror is a mirror that names another process than the record; any read through the store repairs it.
	shimCtxTStaleMirror = "1"
	// shimCtxTRepairedMirror is the mirror of the recorded supervisor.
	shimCtxTRepairedMirror = "900"
	// shimCtxTFileLimit bounds every read of a record file.
	shimCtxTFileLimit = 4096
	// shimCtxTContainBudget is one row's settlement budget, separate from the watchdogs: one absolute deadline on the
	// monotonic clock, taken once when the row stops waiting for Read and never renewed, for everything that follows
	// until the row's goroutines are drained (the diagnostic scan, the collection while the lock is held, and the settle
	// with its joins and drain scans). When it ends before the row has finished, a goroutine of its own panics, which no
	// recovery of the testing package reaches, and the process stops: nothing the row left running may act beside a
	// later row or after the fixture is torn down.
	shimCtxTContainBudget = 10 * time.Second
)

// The settlement of one row is decided exactly once, by whichever of the row and its budget's timer swaps the state
// out of shimCtxTRunning first.
const (
	// shimCtxTRunning is a row that has not settled yet.
	shimCtxTRunning int32 = iota
	// shimCtxTFinished is a row that drained everything before its budget ended; its cleanups run.
	shimCtxTFinished
	// shimCtxTExpired is a row whose budget ended first; its timer's goroutine panics and the row blocks until the
	// process stops.
	shimCtxTExpired
)

// shimCtxTFate is what a row requires of one record file after the reading.
type shimCtxTFate int

const (
	// shimCtxTKept is the file as it was before the reading: the same bytes and the same file.
	shimCtxTKept shimCtxTFate = iota
	// shimCtxTGone is no such file.
	shimCtxTGone
	// shimCtxTRepaired is a mirror that holds shimCtxTRepairedMirror.
	shimCtxTRepaired
	// shimCtxTStale is the same mirror file still holding shimCtxTStaleMirror.
	shimCtxTStale
)

// shimCtxTFiles is what a row requires of the record and its mirror.
type shimCtxTFiles struct {
	JSON, Mirror shimCtxTFate
}

// shimCtxTEnd is how and when a row ends the caller's context.
type shimCtxTEnd int

const (
	// shimCtxTLive never ends it.
	shimCtxTLive shimCtxTEnd = iota
	// shimCtxTByPlant ends it inside the case's own barrier; the row waits for that.
	shimCtxTByPlant
	// shimCtxTAfterExchange cancels it once the client has closed the health exchange.
	shimCtxTAfterExchange
	// shimCtxTExpire gives it a deadline shimCtxTDeadline after the case's start.
	shimCtxTExpire
)

// shimCtxTLock holds the record store's lock from the test process through an open file description of its own. The
// store takes the same flock on a fresh open file description for every operation, so the two exclude each other within
// one process on Linux and on Darwin alike.
type shimCtxTLock struct {
	mu       sync.Mutex
	file     *os.File
	fd       int
	held     bool
	released bool
	// acquired is closed once the lock is held.
	acquired chan struct{}
}

// hold takes the lock without waiting; it fails when anyone else holds it, since every row takes it only where the
// store cannot.
func (l *shimCtxTLock) hold() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return errors.New("the record lock was already given up")
	}
	if l.held {
		return nil
	}
	for {
		err := unix.Flock(l.fd, unix.LOCK_EX|unix.LOCK_NB)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return fmt.Errorf("take the record lock: %w", err)
		}
		break
	}
	l.held = true
	close(l.acquired)
	return nil
}

// release gives the lock up and closes the file; it is safe to call more than once.
func (l *shimCtxTLock) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return
	}
	l.released = true
	for l.held {
		if err := unix.Flock(l.fd, unix.LOCK_UN); !errors.Is(err, unix.EINTR) {
			break
		}
	}
	_ = l.file.Close()
}

// shimCtxTServer answers FetchHealth through the dial seam on in-memory pipes, so that no socket is opened; it records
// when the client's own close of the first connection has returned.
type shimCtxTServer struct {
	wg     sync.WaitGroup
	mu     sync.Mutex
	conns  []net.Conn
	dials  int
	closed bool
	// clientClosed is closed once the client's own Close of the first connection it was handed has returned, which
	// ends the health exchange; closedAt is when that Close returned. A close of the pipes by the row is not the
	// client's and is not recorded.
	clientClosed chan struct{}
	closedAt     time.Time
	once         sync.Once
}

// shimCtxTClientConn is the client end of a pipe that reports the client's own Close once it has returned.
type shimCtxTClientConn struct {
	net.Conn
	onClose func()
}

func (c *shimCtxTClientConn) Close() error {
	err := c.Conn.Close()
	c.onClose()
	return err
}

// shimCtxTServe installs the seam until t ends. serve answers the one request on the server end of a pipe; it is given
// the channel that is closed by the client's own close.
func shimCtxTServe(t *testing.T, serve func(conn net.Conn, clientClosed <-chan struct{})) *shimCtxTServer {
	t.Helper()
	srv := &shimCtxTServer{clientClosed: make(chan struct{})}
	shimstate.ShimTSetDialHealth(t, func(_ context.Context, _, _ string) (net.Conn, error) {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		srv.dials++
		if srv.closed {
			return nil, net.ErrClosed
		}
		client, server := net.Pipe()
		srv.conns = append(srv.conns, client, server)
		onClose := func() {}
		if srv.dials == 1 {
			onClose = func() {
				srv.once.Do(func() {
					srv.mu.Lock()
					srv.closedAt = time.Now()
					srv.mu.Unlock()
					close(srv.clientClosed)
				})
			}
		}
		srv.wg.Go(func() {
			defer func() { _ = server.Close() }()
			if _, err := http.ReadRequest(bufio.NewReader(server)); err != nil {
				return
			}
			// The rest of the client's input is drained, so that the client's close is never held up by the server.
			srv.wg.Go(func() { _, _ = io.Copy(io.Discard, server) })
			serve(server, srv.clientClosed)
		})
		return &shimCtxTClientConn{Conn: client, onClose: onClose}, nil
	})
	t.Cleanup(srv.join)
	return srv
}

// closePipes refuses every later dial and closes both ends of every pipe, which ends every serving goroutine's read or
// write; it does not wait for them.
func (srv *shimCtxTServer) closePipes() {
	srv.mu.Lock()
	srv.closed = true
	conns := srv.conns
	srv.conns = nil
	srv.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// join closes the pipes and waits for every serving goroutine.
func (srv *shimCtxTServer) join() {
	srv.closePipes()
	srv.wg.Wait()
}

// exchangeEnd reports when the client's close of the health exchange returned, or the zero time.
func (srv *shimCtxTServer) exchangeEnd() time.Time {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.closedAt
}

// shimCtxTCall is one Read running on a goroutine of the row.
type shimCtxTCall struct {
	done   chan shimCtxTResult
	res    shimCtxTResult
	joined bool
}

// shimCtxTResult is what Read returned and, observed on the reader's own goroutine the moment Read returned, whether
// its caller had already ended then.
type shimCtxTResult struct {
	shim        shimstate.Shim
	panicked    any
	callerEnded bool
}

func shimCtxTStart(ctx context.Context, r shimstate.Reader) *shimCtxTCall {
	call := &shimCtxTCall{done: make(chan shimCtxTResult, 1)}
	go func() {
		var res shimCtxTResult
		defer func() {
			res.panicked = recover()
			call.done <- res
		}()
		res.shim = r.Read(ctx)
		res.callerEnded = ctx.Err() != nil
	}()
	return call
}

// wait waits at most d for Read to return and reports whether it has; a result that is ready when d has passed is
// still taken.
func (call *shimCtxTCall) wait(d time.Duration) bool {
	if call.joined {
		return true
	}
	res, ok := shimTReceive(call.done, d)
	if ok {
		call.res, call.joined = res, true
	}
	return ok
}

// join waits for Read to return, without a bound of its own: the row's settlement budget bounds it.
func (call *shimCtxTCall) join() {
	if !call.joined {
		call.res, call.joined = <-call.done, true
	}
}

// shimCtxTWait waits at most d for ch to close and reports whether it has; a channel closed when d has passed counts.
func shimCtxTWait(ch <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return shimTClosed(ch)
	}
}

// shimCtxTEntry is one record file as the row saw it.
type shimCtxTEntry struct {
	exists bool
	data   string
	info   os.FileInfo
	// err is why the file could not be observed; such an entry proves nothing.
	err error
}

// shimCtxTCase is one reading's world: the landed reading fixture's state root, record store and evidence hosts, the
// caller's own context, and the record lock the row holds.
type shimCtxTCase struct {
	t      *testing.T
	s      *shimTReading
	root   *os.Root
	lock   *shimCtxTLock
	ctx    context.Context
	cancel context.CancelFunc
	srv    *shimCtxTServer
	warn   bytes.Buffer
	mu     sync.Mutex
	// evidence is the context of every evidence call of the classification.
	evidence []context.Context
	// undecided lists why the row's plant was not established in time; such a row decides nothing.
	undecided []string
	// listenerAt is when the classification's first listener query was observed, stored after its margin was judged;
	// nil until then.
	listenerAt atomic.Pointer[time.Time]
	// replied is set once the health answer's write has returned without an error; answered is closed once that
	// write has returned, with or without one.
	replied    atomic.Bool
	answered   chan struct{}
	answerOnce sync.Once
}

// shimCtxTNewCase prepares a case. The lock file is created here, by the fixture, and the release of the lock is
// registered before anything can hold it.
func shimCtxTNewCase(t *testing.T) *shimCtxTCase {
	t.Helper()
	c := &shimCtxTCase{t: t, s: shimTNewReading(t), answered: make(chan struct{})}
	root, err := os.OpenRoot(c.s.root)
	if err != nil {
		t.Fatalf("open the state root: %v", err)
	}
	t.Cleanup(func() { _ = root.Close() })
	c.root = root
	file, err := root.OpenFile(shimCtxTLockName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create the record lock file: %v", err)
	}
	c.lock = &shimCtxTLock{file: file, fd: int(file.Fd()), acquired: make(chan struct{})}
	t.Cleanup(c.lock.release)
	c.s.auth.onListener = func(ctx context.Context) {
		c.noteEvidence(ctx)
		// Every listener query's margin is judged; the first query's time is the one recorded, and it is recorded only
		// after its margin was judged, so that a recorded observation always carries its verdict.
		at := time.Now()
		c.checkMargin("the classification's listener query", at)
		c.listenerAt.CompareAndSwap(nil, &at)
	}
	c.s.auth.onIdentity = func(ctx context.Context, _ int) { c.noteEvidence(ctx) }
	return c
}

// begin makes the caller's context immediately before Read starts, so that a planted deadline starts as close to the
// operation it bounds as the reading allows.
func (c *shimCtxTCase) begin(end shimCtxTEnd) {
	if end == shimCtxTExpire {
		c.ctx, c.cancel = context.WithTimeout(c.t.Context(), shimCtxTDeadline)
	} else {
		c.ctx, c.cancel = context.WithCancel(c.t.Context())
	}
	c.t.Cleanup(c.cancel)
}

func (c *shimCtxTCase) noteEvidence(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evidence = append(c.evidence, ctx)
}

// notDecided records that the row's plant was not established as the row needs it.
func (c *shimCtxTCase) notDecided(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.undecided = append(c.undecided, fmt.Sprintf(format, args...))
}

func (c *shimCtxTCase) undecidedReasons() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.undecided)
}

// holdPlanted takes the lock from a goroutine of the reading's world; when it cannot, the plant is not established.
func (c *shimCtxTCase) holdPlanted() bool {
	if err := c.lock.hold(); err != nil {
		c.notDecided("the row's fixture could not take the record lock: %v", err)
		return false
	}
	return true
}

// awaitClassified waits, in the health server, until the classification has returned while the caller is still live.
//
// It rests on one invariant of the landed classification: every evidence call of one Resolve runs under the one context
// Resolve derives for the whole classification, and Resolve cancels that context when it returns. That context ending
// Canceled while the caller's has not ended is then the classification's return. The check of the invariant is best
// effort: it compares only the evidence calls seen when the barrier fires (on an unowned port, the one listener
// query), and cannot speak for calls it did not see. A difference among those makes the row not decided.
func (c *shimCtxTCase) awaitClassified() bool {
	if !shimCtxTWait(c.s.auth.called, shimCtxTWatchdog) {
		c.notDecided("the classification made no evidence call within %v of the health request", shimCtxTWatchdog)
		return false
	}
	resolveCtx := c.s.auth.evidenceContext()
	if !shimCtxTWait(resolveCtx.Done(), shimCtxTWatchdog) {
		c.notDecided("the classification had not returned within %v of the health request", shimCtxTWatchdog)
		return false
	}
	c.mu.Lock()
	evidence := slices.Clone(c.evidence)
	c.mu.Unlock()
	for _, ctx := range evidence {
		if ctx != resolveCtx {
			c.notDecided("the classification ran its evidence calls under more than one context, so its return cannot be observed through them")
			return false
		}
	}
	switch {
	case c.ctx.Err() != nil:
		c.notDecided("the caller's context had ended before the classification returned: %v", c.ctx.Err())
		return false
	case !errors.Is(resolveCtx.Err(), context.Canceled):
		c.notDecided("the classification's context ended with %v, not by the classification returning", resolveCtx.Err())
		return false
	}
	return true
}

// checkMargin records an undecided row when less than shimCtxTMargin of the caller's deadline was left at the time at
// which the row observed a planted event; the last such event is the last point before the operation the deadline
// bounds.
func (c *shimCtxTCase) checkMargin(where string, at time.Time) {
	deadline, ok := c.ctx.Deadline()
	if !ok {
		return
	}
	if left := deadline.Sub(at); left < shimCtxTMargin {
		c.notDecided("only %v of the caller's deadline was left at %s; at least %v is needed", left, where, shimCtxTMargin)
	}
}

// staleMirror makes the mirror the fixture published name another process, so that any read through the store would
// repair it.
func (c *shimCtxTCase) staleMirror() {
	c.t.Helper()
	if err := c.root.WriteFile(shimCtxTMirror, []byte(shimCtxTStaleMirror), 0o600); err != nil {
		c.t.Fatalf("make the mirror stale: %v", err)
	}
}

// staleMirrorPlanted is staleMirror from a goroutine of the reading's world.
func (c *shimCtxTCase) staleMirrorPlanted() bool {
	if err := c.root.WriteFile(shimCtxTMirror, []byte(shimCtxTStaleMirror), 0o600); err != nil {
		c.notDecided("make the mirror stale after the classification: %v", err)
		return false
	}
	return true
}

// answer writes one complete response on the server end of the pipe. A pipe's write returns only once the client has
// read every byte, so a write that returned without an error is a delivered reply. A write that failed (the client
// gave up on the exchange, its own timeout for one, or the row closed the pipes) is a reply the plant lacks: the row
// is then not decided, never failed.
func (c *shimCtxTCase) answer(conn net.Conn, status, body string) {
	defer c.answerOnce.Do(func() { close(c.answered) })
	if _, err := io.WriteString(conn, shimTResponse(status, nil, body, len(body))); err != nil {
		c.notDecided("the health answer could not be written: %v", err)
		return
	}
	c.replied.Store(true)
}

// awaitClientClose waits until the client's close of the exchange has returned.
func (c *shimCtxTCase) awaitClientClose(clientClosed <-chan struct{}) {
	if !shimCtxTWait(clientClosed, shimCtxTWatchdog) {
		c.notDecided("the client had not closed the health exchange %v after its caller ended", shimCtxTWatchdog)
	}
}

// cancelDuringExchange ends the caller while the health exchange is still open. An exchange the client had already
// closed (its own health timeout, for one) means the caller was not ended during the health read, and the row is not
// decided.
func (c *shimCtxTCase) cancelDuringExchange(clientClosed <-chan struct{}) {
	if shimTClosed(clientClosed) {
		c.notDecided("the client had closed the health exchange before the caller was cancelled")
	}
	c.cancel()
}

// missingAt lists the positive events of the row's plant that the fixture had not recorded when it was called. The
// row calls it once, when it stops waiting for Read: an event recorded later, a write, a close or a lock that the
// settle itself brought about included, does not establish the plant.
func (c *shimCtxTCase) missingAt(held, reply bool, end shimCtxTEnd) []string {
	var missing []string
	if c.listenerAt.Load() == nil {
		missing = append(missing, "the classification's listener query was not observed")
	}
	if !shimTClosed(c.srv.clientClosed) {
		missing = append(missing, "the health client's close of the exchange had not returned")
	}
	if reply && !c.replied.Load() {
		missing = append(missing, "the health answer had not been written")
	}
	if held && !shimTClosed(c.lock.acquired) {
		missing = append(missing, "the row's fixture did not hold the record lock")
	}
	if end != shimCtxTLive && c.ctx.Err() == nil {
		missing = append(missing, "the caller's context had not ended")
	}
	return missing
}

// entry reads one record file through the state root the row holds open: its type and identity are checked before it
// is read, the read is bounded, and only "no such file" counts as absence. It reports nothing itself: an observation
// that failed is kept in err and judged with the row's other verdicts, after the settle.
func (c *shimCtxTCase) entry(name string) shimCtxTEntry {
	info, err := c.root.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return shimCtxTEntry{}
	case err != nil:
		return shimCtxTEntry{err: fmt.Errorf("inspect %s: %w", name, err)}
	case !info.Mode().IsRegular():
		return shimCtxTEntry{exists: true, info: info, err: fmt.Errorf("%s is not a regular file: %v", name, info.Mode())}
	}
	f, err := c.root.Open(name)
	if err != nil {
		return shimCtxTEntry{exists: true, info: info, err: fmt.Errorf("open %s: %w", name, err)}
	}
	defer func() { _ = f.Close() }()
	opened, err := f.Stat()
	switch {
	case err != nil:
		return shimCtxTEntry{exists: true, info: info, err: fmt.Errorf("stat the opened %s: %w", name, err)}
	case !os.SameFile(info, opened):
		return shimCtxTEntry{exists: true, info: info, err: fmt.Errorf("%s was replaced between its inspection and its open", name)}
	}
	data, err := io.ReadAll(io.LimitReader(f, shimCtxTFileLimit+1))
	switch {
	case err != nil:
		return shimCtxTEntry{exists: true, info: info, err: fmt.Errorf("read %s: %w", name, err)}
	case len(data) > shimCtxTFileLimit:
		return shimCtxTEntry{exists: true, info: info, err: fmt.Errorf("%s holds more than %d bytes", name, shimCtxTFileLimit)}
	}
	return shimCtxTEntry{exists: true, data: string(data), info: info}
}

// snapshot returns the record and its mirror.
func (c *shimCtxTCase) snapshot() map[string]shimCtxTEntry {
	return map[string]shimCtxTEntry{shimCtxTJSON: c.entry(shimCtxTJSON), shimCtxTMirror: c.entry(shimCtxTMirror)}
}

// requireFiles fails the row unless each file of now meets its fate against before.
func (c *shimCtxTCase) requireFiles(when string, before, after map[string]shimCtxTEntry, want shimCtxTFiles) {
	c.t.Helper()
	for _, f := range []struct {
		name string
		fate shimCtxTFate
	}{{shimCtxTJSON, want.JSON}, {shimCtxTMirror, want.Mirror}} {
		was, now := before[f.name], after[f.name]
		if was.err != nil || now.err != nil {
			c.t.Errorf("%s: %s could not be observed: before %v, now %v", when, f.name, was.err, now.err)
			continue
		}
		switch f.fate {
		case shimCtxTKept:
			switch {
			case !now.exists:
				c.t.Errorf("%s: %s was removed; it must be kept", when, f.name)
			case now.data != was.data:
				c.t.Errorf("%s: %s changed from %q to %q; it must be kept", when, f.name, was.data, now.data)
			case !os.SameFile(was.info, now.info):
				c.t.Errorf("%s: %s was replaced by another file with the same bytes; it must be kept", when, f.name)
			}
		case shimCtxTGone:
			if now.exists {
				c.t.Errorf("%s: %s still exists with %q; it must be removed", when, f.name, now.data)
			}
		case shimCtxTRepaired:
			if !now.exists || now.data != shimCtxTRepairedMirror {
				c.t.Errorf("%s: %s exists %v with %q; want %q", when, f.name, now.exists, now.data, shimCtxTRepairedMirror)
			}
		case shimCtxTStale:
			switch {
			case !now.exists || now.data != shimCtxTStaleMirror:
				c.t.Errorf("%s: %s exists %v with %q; it must still be the stale %q: the reading read the record again and repaired it", when, f.name, now.exists, now.data, shimCtxTStaleMirror)
			case !os.SameFile(was.info, now.info):
				c.t.Errorf("%s: %s was replaced; it must be the same file", when, f.name)
			}
		}
	}
}

// TestReaderEndsWithItsCaller decides that a reading ends with its caller although the record store's lock is held:
// a starting supervisor of this root shows the start of the record it was classified on and reads no record again; on
// an unowned port the read of the record and the retirement of a supervisor that is gone or that another lifetime
// replaced wait for the lock until the caller ends and then end with it, without a repair, a removal or a warning, also
// once the lock is released; a caller that ended before the record is consulted gets no visible repair and no sample;
// and no store operation is left running behind the reading. Each group has a control with the lock free that shows
// its fixture reaches the operation it names.
//
// The rows run on the real clock: the lock is a real flock that another open file description holds. Each wait of a
// row has its own watchdog, shimCtxTWatchdog; the watchdogs are separate and are not one bound on the row. When the
// row stops waiting for Read it arms one settlement budget, shimCtxTContainBudget, and records which events of its
// plant the fixture had observed by then: the classification's listener query (inside the margin when the caller has
// a deadline), the return of the health client's own close, the reply's write where the row answers, the lock held
// where the row holds it, and the caller ended where the row ends it. While the lock is still held the row only
// collects (the goroutines left behind, then the files); it then releases the lock, ends the caller, closes the health
// pipes, joins the reader and drains every goroutine it started, and only then asserts. A reader that had not returned
// at the watchdog fails a row whose plant was established, a free-lock control included; a row whose plant was not
// established logs that it is not decided on this system, names the missing event, and asserts nothing more. No row
// can be immune to an arbitrary pause of the scheduler.
func TestReaderEndsWithItsCaller(t *testing.T) {
	retired := func(reason string) string {
		return "model-gateway: pid record guardian retired because " + reason + "\n"
	}
	notOK := func() *shimTParsed {
		return &shimTParsed{HasServingVersion: true, ServingVersion: "0.50.0", ProxyRecovery: true, Document: shimTNotOKBody}
	}
	oursStarting := func(health *shimTParsed) shimTView {
		return shimTView{
			State:  shimstate.Starting,
			PID:    shimTHolder,
			Since:  shimTSince,
			Owner:  shimTOwner{Class: ownership.Ours, PID: shimTHolder, Image: shimTGatewayExe},
			Health: health,
		}
	}
	stopped := shimTView{State: shimstate.Stopped, Owner: shimTOwner{Class: ownership.Unowned}}
	starting := shimTView{State: shimstate.Starting, PID: shimTRecordedPID, Since: shimTSince, Owner: shimTOwner{Class: ownership.Unowned}}
	live := func(token procinfo.StartToken, argv ...string) *shimTProcess {
		return &shimTProcess{id: shimTSample(shimTRecordedPID, token, argv...)}
	}
	starting503 := func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
		return func(conn net.Conn, _ <-chan struct{}) { c.answer(conn, "503 Service Unavailable", "starting\n") }
	}
	// retirement publishes the record of a supervisor that holds no port; the sampler shows hidden as the live process,
	// or nothing when it is nil. With hold, the lock is taken inside the sample, after the record was read and before
	// the sample answers, so that only the removal can meet it.
	retirement := func(hold bool, process *shimTProcess) func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
		return func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
			c.s.recorded(shimTTokenA, process)
			if hold {
				c.s.sampler.onIdentity = func(context.Context, int) {
					c.holdPlanted()
					c.checkMargin("the answer of the sample, after which the reading removes the record", time.Now())
				}
			}
			return starting503(c)
		}
	}
	mismatch := live(shimTTokenB, "/usr/bin/python3", "-m", "http.server")

	tests := map[string]struct {
		// plant prepares the case and returns how the health server answers the one request.
		plant func(c *shimCtxTCase) func(conn net.Conn, clientClosed <-chan struct{})
		// holdFirst takes the record lock before Read starts.
		holdFirst bool
		// held requires the lock to be held, by holdFirst or by the plant, when Read is required to have returned.
		held bool
		// waits requires that Read had not returned while its caller was live, as the reader's own goroutine saw it
		// when Read returned: a reading that gives up on the held lock early fails.
		waits bool
		// silent marks a plant whose health server never answers because the caller is cancelled during the health
		// exchange; every other plant is established only by a reply whose write returned without an error.
		silent bool
		end    shimCtxTEnd
		want   shimTView
		// files is what the record and its mirror are after the reading; a held row also requires both kept while the
		// lock is still held.
		files shimCtxTFiles
		// warn is everything the reading wrote on Warn.
		warn string
		// samples is every process number sampled through Reader.Processes.
		samples []int
	}{
		// A starting supervisor of this root.
		"error: a starting supervisor of this root shows its classified start while the record lock is held": {
			// Catches a reading that reads the record again for the start (with or without the caller's context): the
			// caller stays live, so the read waits for the lock.
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.ours()
				return func(conn net.Conn, _ <-chan struct{}) {
					if c.awaitClassified() {
						c.holdPlanted()
					}
					c.answer(conn, "503 Service Unavailable", shimTNotOKBody)
				}
			},
			held:  true,
			end:   shimCtxTLive,
			want:  oursStarting(notOK()),
			files: shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept},
		},
		"error: a starting supervisor of this root whose caller ended during the health read shows its classified start while the record lock is held": {
			// Catches a reading that reads the record again without the caller's context: it waits for the lock after
			// its caller ended.
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.ours()
				return func(_ net.Conn, clientClosed <-chan struct{}) {
					if c.awaitClassified() && c.holdPlanted() {
						c.cancelDuringExchange(clientClosed)
					}
					c.awaitClientClose(clientClosed)
				}
			},
			held:   true,
			silent: true,
			end:    shimCtxTByPlant,
			want:   oursStarting(nil),
			files:  shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept},
		},
		"success: with the record lock free a starting supervisor of this root shows its record's start": {
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.ours()
				return func(conn net.Conn, _ <-chan struct{}) {
					c.awaitClassified()
					c.answer(conn, "503 Service Unavailable", shimTNotOKBody)
				}
			},
			want:  oursStarting(notOK()),
			files: shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept},
		},
		"error: with the record lock free a starting supervisor of this root reads no record again, so a mirror made stale after its classification stays stale": {
			// Catches a reading that reads the record again for the display without waiting (a read that gives up on
			// a busy lock and falls back to the classified record): with the lock free that read succeeds and
			// repairs the mirror.
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.ours()
				return func(conn net.Conn, _ <-chan struct{}) {
					if c.awaitClassified() {
						c.staleMirrorPlanted()
					}
					c.answer(conn, "503 Service Unavailable", shimTNotOKBody)
				}
			},
			want:  oursStarting(notOK()),
			files: shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTStale},
		},

		// The read of an unowned port's record.
		"error: an unowned port's record read ends when the caller is cancelled while the record lock is held": {
			// Catches a reading that reads the record without the caller's context: it waits for the lock after its
			// caller ended and repairs the stale mirror once the lock is released. The answer waits for the
			// classification to return, so that the cancellation after the exchange cannot reach the classification.
			// The cancellation can come before the reading reaches the store: this row decides that a cancelled
			// caller ends the read, and only catches a read that gives up on the busy lock when it returned before
			// the cancellation; the deadline row below decides that the read waits.
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.recorded(shimTTokenA, live(shimTTokenA))
				c.staleMirror()
				return func(conn net.Conn, _ <-chan struct{}) {
					c.awaitClassified()
					c.answer(conn, "503 Service Unavailable", "starting\n")
				}
			},
			holdFirst: true,
			held:      true,
			waits:     true,
			end:       shimCtxTAfterExchange,
			want:      stopped,
			files:     shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept},
		},
		"error: an unowned port's record read ends when the caller's deadline passes while the record lock is held": {
			// Catches a reading that checks its caller once before the read and then waits for the lock without it
			// (the deadline passes during the wait), and a read that gives up on the busy lock or caps its wait
			// below the caller's deadline (it returns while its caller is live).
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.recorded(shimTTokenA, live(shimTTokenA))
				c.staleMirror()
				return starting503(c)
			},
			holdFirst: true,
			held:      true,
			waits:     true,
			end:       shimCtxTExpire,
			want:      stopped,
			files:     shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept},
		},
		"success: with the record lock free an unowned port's record is read, its mirror repaired and its supervisor sampled": {
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.recorded(shimTTokenA, live(shimTTokenA))
				c.staleMirror()
				return starting503(c)
			},
			want:    starting,
			files:   shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTRepaired},
			samples: []int{shimTRecordedPID},
		},

		// The retirement of the recorded supervisor of an unowned port.
		"error: retiring the record of a supervisor that is gone ends when the caller's deadline passes while the record lock is held": {
			// Catches a retirement that removes without the caller's context (it waits for the lock after the deadline
			// and removes the record once the lock is released), and a removal that gives up on the busy lock or caps
			// its wait below the caller's deadline (it returns while its caller is live).
			plant:   retirement(true, nil),
			held:    true,
			waits:   true,
			end:     shimCtxTExpire,
			want:    stopped,
			files:   shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept},
			samples: []int{shimTRecordedPID},
		},
		"error: retiring the record of a supervisor whose number another lifetime holds ends when the caller's deadline passes while the record lock is held": {
			// Catches the same defects on the other reason for a retirement.
			plant:   retirement(true, mismatch),
			held:    true,
			waits:   true,
			end:     shimCtxTExpire,
			want:    stopped,
			files:   shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept},
			samples: []int{shimTRecordedPID},
		},
		"success: with the record lock free the record of a supervisor that is gone is retired with one warning": {
			plant:   retirement(false, nil),
			want:    stopped,
			files:   shimCtxTFiles{JSON: shimCtxTGone, Mirror: shimCtxTGone},
			warn:    retired("PID 900 is gone"),
			samples: []int{shimTRecordedPID},
		},
		"success: with the record lock free the record of a supervisor whose number another lifetime holds is retired with one warning": {
			plant:   retirement(false, mismatch),
			want:    stopped,
			files:   shimCtxTFiles{JSON: shimCtxTGone, Mirror: shimCtxTGone},
			warn:    retired("PID 900 no longer belongs to this gateway: /usr/bin/python3 -m http.server"),
			samples: []int{shimTRecordedPID},
		},

		// A caller that ended before the record is consulted.
		"error: a caller that ended during the health read gets no visible repair and no sample on an unowned port": {
			// Catches a reading that starts new work after its caller ended: with the lock free it would repair the
			// stale mirror and sample the recorded supervisor. It sees only effects: a store call that the store
			// refuses at once for the ended caller passes, and is left to reading.
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.recorded(shimTTokenA, live(shimTTokenA))
				c.staleMirror()
				return func(_ net.Conn, clientClosed <-chan struct{}) {
					if c.awaitClassified() {
						c.cancelDuringExchange(clientClosed)
					}
					c.awaitClientClose(clientClosed)
				}
			},
			silent: true,
			end:    shimCtxTByPlant,
			want:   stopped,
			files:  shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept},
		},
		"success: a live caller after the same health read gets the record read, its mirror repaired and its supervisor sampled": {
			plant: func(c *shimCtxTCase) func(net.Conn, <-chan struct{}) {
				c.s.recorded(shimTTokenA, live(shimTTokenA))
				c.staleMirror()
				return func(conn net.Conn, _ <-chan struct{}) {
					c.awaitClassified()
					c.answer(conn, "503 Service Unavailable", "starting\n")
				}
			},
			want:    starting,
			files:   shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTRepaired},
			samples: []int{shimTRecordedPID},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c := shimCtxTNewCase(t)
			c.s.auth.listener = procinfo.Listener{State: procinfo.ListenerAbsent}
			serve := tt.plant(c)
			c.srv = shimCtxTServe(t, serve)
			if tt.holdFirst && !c.holdPlanted() {
				t.Logf("not decided on this system: %s", strings.Join(c.undecidedReasons(), "; "))
				return
			}
			before := c.snapshot()
			// Every goroutine that exists now is someone else's. The scans below are detection, not proof of ownership:
			// a goroutine started after this point by anyone can be counted, and one that already existed is not. Not
			// every new goroutine is counted either: goleak's default filters leave out the testing package's own
			// goroutines, the signal handling of os/signal, the runtime's execution tracer, and a goroutine sitting in a
			// system call.
			baseline := goleak.IgnoreCurrent()
			r := shimstate.Reader{
				Authority:  c.s.authority,
				Processes:  c.s.sampler,
				PublicPort: c.s.publicPort(),
				HealthPort: c.s.healthPort,
				Warn:       &c.warn,
			}
			c.begin(tt.end)
			call := shimCtxTStart(c.ctx, r)

			// Settlement. arm takes the row's one absolute deadline on the monotonic clock and arms one timer for it,
			// once; the timer is never renewed. The row and the timer each try to swap the state out of
			// shimCtxTRunning, and only the first swap counts: the timer's goroutine panics only when its swap wins,
			// with the row's name and the stage stored last. settle runs once, on the row's path or from its cleanup,
			// which runs before the cleanups that tear the fixture, the dial seam and the state root down; its joins
			// block without a bound of their own. After its last drain scan the row finishes only when the deadline
			// has not passed and its own swap wins; otherwise it blocks until the timer's goroutine stops the process,
			// so that no cleanup runs beside what the row left running.
			var (
				stage      atomic.Pointer[string]
				state      atomic.Int32
				armOnce    sync.Once
				settleBy   time.Time
				timer      *time.Timer
				settleOnce sync.Once
			)
			setStage := func(what string) { stage.Store(&what) }
			setStage("nothing yet")
			arm := func() {
				armOnce.Do(func() {
					// The deadline is taken before the timer is armed, so that the timer never fires before it.
					settleBy = time.Now().Add(shimCtxTContainBudget)
					timer = time.AfterFunc(shimCtxTContainBudget, func() {
						if state.CompareAndSwap(shimCtxTRunning, shimCtxTExpired) {
							panic(fmt.Sprintf("%s: the row had not settled %v after it stopped waiting for Read; it was at %s; the test binary stops so that nothing the row left running can act beside a later test or after the row's fixture is torn down", t.Name(), shimCtxTContainBudget, *stage.Load()))
						}
					})
				})
			}
			settle := func() {
				settleOnce.Do(func() {
					arm()
					setStage("the release of the record lock")
					c.lock.release()
					setStage("the end of the caller's context")
					c.cancel()
					setStage("the close of the health pipes")
					c.srv.closePipes()
					setStage("the join of the health server's goroutines")
					c.srv.wg.Wait()
					setStage("the join of Reader.Read")
					call.join()
					setStage("the first drain scan for goroutines started since the row's baseline")
					for scan := 2; ; scan++ {
						err := goleak.Find(baseline)
						if err == nil {
							break
						}
						setStage(fmt.Sprintf("drain scan %d for goroutines started since the row's baseline; the scan before it found:\n%v", scan, err))
					}
					// Both times carry a monotonic reading, so the comparison is made on the monotonic clock. Once the
					// deadline has passed the row does not try to finish: the armed timer wins whenever it runs.
					if !time.Now().Before(settleBy) {
						select {}
					}
					if !state.CompareAndSwap(shimCtxTRunning, shimCtxTFinished) {
						select {}
					}
					timer.Stop()
				})
			}
			t.Cleanup(settle)

			// The plant, observed by the fixture itself: the lock taken, the reply's write returned where the row
			// answers, the return of the client's own close of the health exchange, and the caller ended as the row
			// plants it. Each wait has its own watchdog; a missing or late event makes the row not decided.
			if tt.held && !shimCtxTWait(c.lock.acquired, shimCtxTWatchdog) {
				c.notDecided("the row's fixture had not taken the record lock within %v", shimCtxTWatchdog)
			}
			if !tt.silent && !shimCtxTWait(c.answered, shimCtxTWatchdog) {
				c.notDecided("the write of the health answer had not returned within %v", shimCtxTWatchdog)
			}
			if !shimCtxTWait(c.srv.clientClosed, shimCtxTWatchdog) {
				c.notDecided("the health client's close of the exchange had not returned within %v", shimCtxTWatchdog)
			} else {
				c.checkMargin("the return of the health client's close of the exchange", c.srv.exchangeEnd())
			}
			switch tt.end {
			case shimCtxTAfterExchange:
				c.cancel()
			case shimCtxTByPlant, shimCtxTExpire:
				limit := shimCtxTWatchdog
				if deadline, ok := c.ctx.Deadline(); ok {
					limit += time.Until(deadline)
				}
				if !shimCtxTWait(c.ctx.Done(), limit) {
					c.notDecided("the caller's context had not ended within %v", limit)
				}
			}
			returned := call.wait(shimCtxTWatchdog)
			// The settlement budget is armed first, before anything else is observed, scanned or collected.
			arm()
			// Establishment is recorded here, at the watchdog, from what the fixture had observed by now. What is
			// recorded later, a write, a close or a lock that the settle itself brought about included, can only take
			// it away, never give it.
			missing := c.missingAt(tt.held, !tt.silent, tt.end)
			established := len(missing) == 0 && len(c.undecidedReasons()) == 0
			// The stack scan is a diagnostic only and decides nothing: it is process-wide, and a goroutine in the
			// store's lock loop may belong to anyone.
			storeWaiting := false
			if !returned {
				setStage("the diagnostic scan of every goroutine's stack")
				storeWaiting = shimCtxTStoreWaiting()
			}

			// Collection, while the lock is still held, only once Read is known to have returned and only for an
			// established plant: the health server is joined first, so that its goroutines are not taken for a store
			// operation left behind; then the scan; then, only when nothing was left behind, the files. Nothing is
			// asserted here: every assertion follows the release and the settle.
			var (
				leftBehind error
				whileHeld  map[string]shimCtxTEntry
			)
			if returned && tt.held && established {
				setStage("the close of the health pipes, while the lock was held")
				c.srv.closePipes()
				setStage("the join of the health server's goroutines, while the lock was held")
				c.srv.wg.Wait()
				setStage("the scan for goroutines left behind while the lock was held")
				if leftBehind = goleak.Find(baseline); leftBehind == nil {
					setStage("the snapshot of the record files while the lock was held")
					whileHeld = c.snapshot()
				}
			}
			settle()

			// Verdicts, after the settle. The reasons recorded by now are read again, but only to take establishment
			// away: the events missing at the watchdog stay missing.
			if storeWaiting {
				t.Logf("diagnostic: a goroutine was seen in the record store's lock loop when the watchdog fired; the scan is process-wide and does not attribute it to this row")
			}
			if reasons := slices.Concat(missing, c.undecidedReasons()); len(reasons) != 0 {
				t.Logf("not decided on this system: %s", strings.Join(reasons, "; "))
				return
			}
			if !returned {
				t.Errorf("Reader.Read had not returned %v after the plant was established", shimCtxTWatchdog)
				return
			}
			if call.res.panicked != nil {
				t.Fatalf("Reader.Read panicked: %v", call.res.panicked)
			}
			if tt.waits && !call.res.callerEnded {
				t.Errorf("Reader.Read returned while its caller was still live and the record lock was held: it gave up on the lock instead of waiting until its caller ended")
			}
			if leftBehind != nil {
				t.Errorf("a goroutine was still running after Read returned and the health server was joined, while the lock was held: a goroutine started since the row's baseline, such as a store operation left behind by the reading, was detected\n%v", leftBehind)
			}
			if whileHeld != nil {
				c.requireFiles("after Read returned, with the lock still held", before, whileHeld, shimCtxTFiles{JSON: shimCtxTKept, Mirror: shimCtxTKept})
			}
			// Nothing happens to the files once the lock is released and every goroutine the row started has ended.
			c.requireFiles("after the lock was released and the reading joined", before, c.snapshot(), tt.files)

			c.s.mu.Lock()
			failures := slices.Clone(c.s.failures)
			c.s.mu.Unlock()
			for _, f := range failures {
				t.Error(f)
			}
			if diff := gocmp.Diff(tt.want, shimTViewOf(call.res.shim)); diff != "" {
				t.Errorf("reading (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.warn, c.warn.String()); diff != "" {
				t.Errorf("lines written on Warn (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.samples, c.s.sampler.samples()); diff != "" {
				t.Errorf("process numbers sampled through Reader.Processes (-want +got):\n%s", diff)
			}
			if n := c.s.signalled.Load(); n != 0 {
				t.Errorf("the reading sent %d signals; it never signals", n)
			}
		})
	}
}

// shimCtxTStoreWaiting reports whether any goroutine's stack shows the record store's lock loop.
func shimCtxTStoreWaiting() bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return bytes.Contains(buf[:n], []byte("internal/ownership.lockRecords("))
		}
		buf = make([]byte, 2*len(buf))
	}
}
