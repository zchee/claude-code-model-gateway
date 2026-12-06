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

//go:build linux && !android

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// rehObsTBound is the longest any row waits for one observable step.
const rehObsTBound = 5 * time.Second

// rehObsTNoReturnWatch is how long a row watches for a premature return while it holds a gate shut. It is a failure
// watch only: a correct body never returns while the gate is shut, so its length never decides a passing row.
const rehObsTNoReturnWatch = 200 * time.Millisecond

// rehObsTSocketParents holds the one short private socket parent of each top-level socket test.
var rehObsTSocketParents sync.Map

const (
	// rehObsTSocketMax is the longest socket path, in bytes, a row may build: a Unix socket path holds at most 107.
	rehObsTSocketMax = 104
	// rehObsTSocketTail is the longest tail a row puts below its socket directory: a private directory with a
	// ten-digit name and the socket inside it.
	rehObsTSocketTail = "/.observer-0123456789/observer.sock"
	// rehObsTSocketRandom is the longest random part os.MkdirTemp appends to a name: a uint32 in decimal.
	rehObsTSocketRandom = "4294967295"
	// rehObsTSocketParentPrefix and rehObsTSocketRowPrefix begin the names of a test's socket parent and of its rows'
	// socket directories.
	rehObsTSocketParentPrefix = "mgo"
	rehObsTSocketRowPrefix    = "r"
	// rehObsTSocketFallback is the short fixed root of the socket parents when the process temporary directory is too
	// long for the longest row socket path.
	rehObsTSocketFallback = "/tmp"
)

// rehObsTSocketWorst returns the length in bytes of the longest socket path a row can build below root: the socket
// parent and row directory names os.MkdirTemp joins below it, each with its longest random part, and the row's tail.
func rehObsTSocketWorst(root string) int {
	sep := len("/")
	if strings.HasSuffix(root, "/") {
		sep = 0
	}
	parent := len(root) + sep + len(rehObsTSocketParentPrefix) + len(rehObsTSocketRandom)
	return parent + len("/") + len(rehObsTSocketRowPrefix) + len(rehObsTSocketRandom) + len(rehObsTSocketTail)
}

// rehObsTSocketRoot returns the directory a top-level socket test creates its socket parent in: tmp when the longest
// row socket path below it fits, and otherwise the short fixed fallback, which fallback reports.
func rehObsTSocketRoot(tmp string) (root string, fallback bool) {
	if rehObsTSocketWorst(tmp) <= rehObsTSocketMax {
		return tmp, false
	}
	return rehObsTSocketFallback, true
}

// rehObsTSocketParent creates the top-level test's own socket parent, a new private directory with a short unique name
// in rehObsTSocketRoot(os.TempDir()), and registers it for the test's socket rows. The parent is removed after every
// row of the test has finished and run its own cleanups. The test's temporary directory is not used, because its name
// embeds the test's long name and a sequence directory.
func rehObsTSocketParent(t *testing.T) {
	t.Helper()
	root, fallback := rehObsTSocketRoot(os.TempDir())
	parent, err := os.MkdirTemp(root, rehObsTSocketParentPrefix)
	if err != nil {
		t.Fatalf("create the socket parent in %q (fallback %v): %v", root, fallback, err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(parent); err != nil {
			t.Errorf("remove the socket parent %s: %v", parent, err)
		}
	})
	rehObsTSocketParents.Store(t.Name(), parent)
	t.Cleanup(func() { rehObsTSocketParents.Delete(t.Name()) })
}

// rehObsTSocketDir returns a fresh directory with a short name in the top-level test's socket parent, because a Unix
// socket path holds at most 107 bytes and a subtest's own temporary directory embeds its long name.
func rehObsTSocketDir(t *testing.T) string {
	t.Helper()
	top, _, _ := strings.Cut(t.Name(), "/")
	parent, ok := rehObsTSocketParents.Load(top)
	if !ok {
		t.Fatalf("top-level test %s registered no socket parent", top)
	}
	dir, err := rehObsTSocketRow(parent.(string))
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// rehObsTSocketRow creates a fresh private directory in parent and returns it when the longest socket path a row
// builds below it fits. A directory that does not fit is removed again and refused.
func rehObsTSocketRow(parent string) (string, error) {
	dir, err := os.MkdirTemp(parent, rehObsTSocketRowPrefix)
	if err != nil {
		return "", fmt.Errorf("create socket directory: %w", err)
	}
	if len(dir)+len(rehObsTSocketTail) > rehObsTSocketMax {
		refused := fmt.Errorf("socket directory %q is too long for a Unix socket path", dir)
		if err := os.Remove(dir); err != nil {
			return "", errors.Join(refused, fmt.Errorf("remove the refused socket directory: %w", err))
		}
		return "", refused
	}
	return dir, nil
}

// rehObsTWatchListener records every connection it accepts, so a row can see whether the server ever read one, when
// it started a write and when it closed it. A fixture's abort seals it: a connection accepted after that is closed at
// once and never registered, and every registered connection is closed through its wrapper. Every read and write on
// a registered connection is fixture work tracked by io: after the abort sealed io, a new read or write fails at once,
// and the abort joins every one that began before.
type rehObsTWatchListener struct {
	net.Listener
	mu     sync.Mutex
	conns  []*rehObsTWatchConn
	sealed bool
	io     rehObsTWork
	// grew is closed and replaced on every accept, so a waiter wakes once per new connection.
	grew chan struct{}
	// expireFirst scripts the first accepted connection's read deadline: its reads wait for the row to release it and
	// then fail as a missed deadline, so no row depends on a short real window.
	expireFirst bool
	// stallFirst scripts the first accepted connection's reads to wait for its server side to be closed and then for
	// the seal of the listener's I/O, whatever the peer sends or closes: only a fixture abort that closes the wrapper and
	// joins its I/O ends them.
	stallFirst bool
	// onFirstRead, when not nil, is called with the connection at the entry of each accepted connection's first read,
	// before it reads.
	onFirstRead func(*rehObsTWatchConn)
	// gates are the releases of fixture gates outside the connections, run by releaseAll.
	gates []func()
}

// grown returns the channel the next accept closes. The caller holds l.mu.
func (l *rehObsTWatchListener) grown() chan struct{} {
	if l.grew == nil {
		l.grew = make(chan struct{})
	}
	return l.grew
}

func (l *rehObsTWatchListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	w := &rehObsTWatchConn{
		Conn: c, acceptedAt: time.Now(), writing: make(chan struct{}), closed: make(chan struct{}), armed: make(chan struct{}),
		firstRead: make(chan struct{}), credentialed: make(chan struct{}),
	}
	l.mu.Lock()
	if l.sealed {
		l.mu.Unlock()
		_ = c.Close()
		return nil, net.ErrClosed
	}
	first := len(l.conns) == 0
	if l.expireFirst && first {
		w.expire = make(chan struct{})
	}
	w.stall = l.stallFirst && first
	w.onFirstRead = l.onFirstRead
	w.io = &l.io
	l.conns = append(l.conns, w)
	close(l.grown())
	l.grew = nil
	l.mu.Unlock()
	return w, nil
}

// watch is the watch listener under a served listener.
func (l *rehObsTWatchListener) watch() *rehObsTWatchListener { return l }

// gate registers release as a fixture gate that releaseAll opens.
func (l *rehObsTWatchListener) gate(release func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.gates = append(l.gates, release)
}

// seal makes every later accept close its connection without registering it.
func (l *rehObsTWatchListener) seal() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sealed = true
}

// registered returns the registered connections.
func (l *rehObsTWatchListener) registered() []*rehObsTWatchConn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.conns)
}

// releaseAll opens every fixture gate: the scripted read deadline of each connection and the listener's own gates.
func (l *rehObsTWatchListener) releaseAll() {
	l.mu.Lock()
	gates := slices.Clone(l.gates)
	l.mu.Unlock()
	for _, c := range l.registered() {
		c.release()
	}
	for _, g := range gates {
		g()
	}
}

// closeAll closes the server side of every registered connection through its wrapper.
func (l *rehObsTWatchListener) closeAll() {
	for _, c := range l.registered() {
		_ = c.Close()
	}
}

// inflight is the number of reads and writes in progress on the registered connections.
func (l *rehObsTWatchListener) inflight() int32 {
	var n int32
	for _, c := range l.registered() {
		n += c.inflight.Load()
	}
	return n
}

// open is the number of registered connections whose server side is not closed.
func (l *rehObsTWatchListener) open() int32 {
	var n int32
	for _, c := range l.registered() {
		select {
		case <-c.closed:
		default:
			n++
		}
	}
	return n
}

// accepted returns the i-th accepted connection, failing t when the server has not accepted it within the bound.
func (l *rehObsTWatchListener) accepted(t *testing.T, i int) *rehObsTWatchConn {
	t.Helper()
	timeout := time.After(rehObsTBound)
	for {
		l.mu.Lock()
		if i < len(l.conns) {
			c := l.conns[i]
			l.mu.Unlock()
			return c
		}
		grew := l.grown()
		l.mu.Unlock()
		select {
		case <-grew:
		case <-timeout:
			t.Fatalf("the server did not accept connection %d within %v", i, rehObsTBound)
		}
	}
}

// await fails t unless ch is closed within the bound.
func rehObsTAwait(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(rehObsTBound):
		t.Fatalf("%s did not happen within %v", what, rehObsTBound)
	}
}

// rehObsTWaitBound reports whether ch is closed within the bound, with one timer and no further receive.
func rehObsTWaitBound(ch <-chan struct{}) bool {
	timer := time.NewTimer(rehObsTBound)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	}
}

// reads returns the number of Read calls the server made on each accepted connection, in accept order.
func (l *rehObsTWatchListener) reads() []int32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]int32, 0, len(l.conns))
	for _, c := range l.conns {
		out = append(out, c.reads.Load())
	}
	return out
}

// rehObsTWatchConn counts the server's reads of one accepted connection and the reads and writes in progress,
// signals the server's first read, its first write and its close, records the read deadline it armed first, and keeps
// its kernel credentials reachable.
type rehObsTWatchConn struct {
	net.Conn
	reads, inflight      atomic.Int32
	acceptedAt           time.Time
	writing, closed      chan struct{}
	writeOnce, closeOnce sync.Once
	firstRead            chan struct{}
	firstReadOnce        sync.Once
	onFirstRead          func(*rehObsTWatchConn)
	// armed is closed the first time the server sets a nonzero read deadline; armedAt is the time of that call and
	// armedDeadline the deadline it set.
	armed         chan struct{}
	armOnce       sync.Once
	armedAt       time.Time
	armedDeadline time.Time
	// expire, when not nil, scripts the read deadline: a read waits until the row releases it and then fails as a
	// missed deadline, or until the server closes the connection.
	expire     chan struct{}
	expireOnce sync.Once
	// stall makes every read wait for the server's close of the connection and then for the seal of io.
	stall bool
	// io is the I/O tracker of the listener that accepted the connection.
	io *rehObsTWork
	// credentialed is closed once the first Control call on the connection's raw connection, the kernel credential
	// read, returned.
	credentialed chan struct{}
	credOnce     sync.Once
}

func (c *rehObsTWatchConn) arm(d time.Time) {
	if !d.IsZero() {
		at := time.Now()
		c.armOnce.Do(func() {
			c.armedAt, c.armedDeadline = at, d
			close(c.armed)
		})
	}
}

// release lets a scripted read deadline expire, once.
func (c *rehObsTWatchConn) release() {
	if c.expire != nil {
		c.expireOnce.Do(func() { close(c.expire) })
	}
}

func (c *rehObsTWatchConn) SetReadDeadline(d time.Time) error {
	c.arm(d)
	return c.Conn.SetReadDeadline(d)
}

func (c *rehObsTWatchConn) SetDeadline(d time.Time) error {
	c.arm(d)
	return c.Conn.SetDeadline(d)
}

func (c *rehObsTWatchConn) Write(p []byte) (int, error) {
	if !c.io.enter() {
		return 0, net.ErrClosed
	}
	defer c.io.exit()
	c.inflight.Add(1)
	defer c.inflight.Add(-1)
	c.writeOnce.Do(func() { close(c.writing) })
	return c.Conn.Write(p)
}

func (c *rehObsTWatchConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func (c *rehObsTWatchConn) Read(p []byte) (int, error) {
	if !c.io.enter() {
		return 0, net.ErrClosed
	}
	defer c.io.exit()
	c.inflight.Add(1)
	defer c.inflight.Add(-1)
	c.firstReadOnce.Do(func() {
		if c.onFirstRead != nil {
			c.onFirstRead(c)
		}
		close(c.firstRead)
	})
	c.reads.Add(1)
	if c.stall {
		<-c.closed
		<-c.io.sealedC()
		return 0, net.ErrClosed
	}
	if c.expire != nil {
		select {
		case <-c.expire:
			return 0, &net.OpError{Op: "read", Net: "unix", Err: os.ErrDeadlineExceeded}
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	return c.Conn.Read(p)
}

func (c *rehObsTWatchConn) SyscallConn() (syscall.RawConn, error) {
	raw, err := c.Conn.(syscall.Conn).SyscallConn()
	if err != nil {
		return nil, err
	}
	return rehObsTRawConn{RawConn: raw, c: c}, nil
}

// rehObsTRawConn is the raw connection of a watched connection: it closes the connection's credentialed channel once
// a Control call on it returned.
type rehObsTRawConn struct {
	syscall.RawConn
	c *rehObsTWatchConn
}

func (r rehObsTRawConn) Control(f func(fd uintptr)) error {
	err := r.RawConn.Control(f)
	r.c.credOnce.Do(func() { close(r.c.credentialed) })
	return err
}

// rehObsTWithEpoch is a fence frame of the legacy fixture with exactly the epoch member the wire requires: epoch on a
// slot frame, and no epoch member at all, whatever the frame struct marshals, for epoch zero on a step frame.
func rehObsTWithEpoch(t *testing.T, frame any, epoch uint64) jsontext.Value {
	t.Helper()
	raw, err := json.Marshal(frame)
	if err != nil {
		t.Fatalf("marshal frame: %v", err)
	}
	var members map[string]jsontext.Value
	if err := json.Unmarshal(raw, &members); err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	delete(members, "epoch")
	if epoch != 0 {
		members["epoch"] = jsontext.Value(fmt.Sprint(epoch))
	}
	out, err := json.Marshal(members)
	if err != nil {
		t.Fatalf("encode frame: %v", err)
	}
	return out
}

// rehObsTSelf returns the test process as the kernel and procfs report it to a socket peer, read without the code
// under test: effective UID and PID, birth from /proc/self/stat, the unified cgroup line of /proc/self/cgroup and the
// SHA-256 digest of /proc/self/exe.
func rehObsTSelf(t *testing.T) observerPeer {
	t.Helper()
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		t.Fatalf("read /proc/self/stat: %v", err)
	}
	end := strings.LastIndex(string(stat), ")")
	fields := strings.Fields(string(stat)[end+1:])
	if end < 0 || len(fields) < 20 {
		t.Fatalf("malformed /proc/self/stat %q", stat)
	}
	birth, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		t.Fatalf("parse birth: %v", err)
	}
	cgroups, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatalf("read /proc/self/cgroup: %v", err)
	}
	var cgroup string
	for line := range strings.SplitSeq(strings.TrimSuffix(string(cgroups), "\n"), "\n") {
		if path, found := strings.CutPrefix(line, "0::"); found {
			cgroup = path
		}
	}
	if cgroup == "" {
		t.Fatalf("no unified cgroup line in %q", cgroups)
	}
	exe, err := os.Open("/proc/self/exe")
	if err != nil {
		t.Fatalf("open /proc/self/exe: %v", err)
	}
	defer func() { _ = exe.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, exe); err != nil {
		t.Fatalf("hash /proc/self/exe: %v", err)
	}
	return observerPeer{
		UID:    uint32(os.Geteuid()),
		PID:    int32(os.Getpid()),
		Birth:  birth,
		Cgroup: cgroup,
		Image:  hex.EncodeToString(h.Sum(nil)),
	}
}

// rehObsTListen listens on a fresh Unix socket of the test, not through the code under test.
func rehObsTListen(t *testing.T) (net.Listener, string) {
	t.Helper()
	path := filepath.Join(rehObsTSocketDir(t), "observer.sock")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	if err != nil {
		t.Fatalf("listen on %s: %v", path, err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln, path
}

// rehObsTCall is one call of the handler a row gives serveObserverSocket.
type rehObsTCall struct {
	Peer observerPeer
	Line string
}

// rehObsTJoin is what a fixture's abort observed after its bounded joins: whether everything it owns returned, and
// how many handler calls, reads and writes were still in progress and how many handler calls began after the server
// returned.
type rehObsTJoin struct {
	Joined     bool
	InHandler  int32
	InFlightIO int32
	Late       int32
}

// rehObsTAtReturn is the state of the served connections at the moment serveObserverSocket returned: handler calls,
// reads and writes still in progress, and accepted connections it left open.
type rehObsTAtReturn struct {
	InHandler  int32
	InFlightIO int32
	Open       int32
}

// rehObsTLeakMark is set, and never cleared, once any fixture of the test binary could not join its work. The mark
// is terminal: from then on no package seam is restored or replaced and no borrowed descriptor or stream is freed,
// in that row or in any later one, since the unjoined work may still use them.
var rehObsTLeakMark atomic.Bool

// rehObsTLeaked reports whether a fixture of the test binary left work running.
func rehObsTLeaked(*testing.T) bool { return rehObsTLeakMark.Load() }

// rehObsTLeak records that a fixture of t left work running. It registers nothing, so it is safe to call from a
// cleanup.
func rehObsTLeak(*testing.T) { rehObsTLeakMark.Store(true) }

// rehObsTRestore restores a package seam at cleanup unless a fixture left work running that may still use it.
func rehObsTRestore(t *testing.T, what string, restore func()) {
	t.Cleanup(func() {
		if rehObsTLeaked(t) {
			t.Errorf("%s is left installed: work of a row is still running", what)
			return
		}
		restore()
	})
}

// rehObsTInstall fails t before a package seam is replaced once a fixture left work running that may still use the
// installed one.
func rehObsTInstall(t *testing.T, what string) {
	t.Helper()
	if rehObsTLeaked(t) {
		t.Fatalf("%s is not replaced: an earlier row left work running that may still use it", what)
	}
}

// rehObsTRelease frees a borrowed resource at cleanup unless a fixture left work running that may still use it.
func rehObsTRelease(t *testing.T, what string, release func()) {
	t.Cleanup(func() {
		if rehObsTLeaked(t) {
			t.Errorf("%s is left open: work of a row is still running", what)
			return
		}
		release()
	})
}

// rehObsTWork tracks fixture-owned calls at a sealed registration boundary: a call that begins after the seal runs
// no fixture code, and the channel seal returns is closed once every call that began before it has ended. The zero
// value is ready to use.
type rehObsTWork struct {
	mu     sync.Mutex
	sealed bool
	active int32
	// idle is made by the first seal and closed once no admitted call is running.
	idle chan struct{}
	// sealedCh is closed by the first seal.
	sealedCh chan struct{}
}

// enter registers one call and reports whether it may run; a call after the seal may not.
func (w *rehObsTWork) enter() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sealed {
		return false
	}
	w.active++
	return true
}

// exit ends one call that enter admitted.
func (w *rehObsTWork) exit() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.active--
	if w.sealed && w.active == 0 {
		close(w.idle)
	}
}

// seal refuses every later call, once, and returns the channel that is closed when no admitted call is running.
func (w *rehObsTWork) seal() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.sealed {
		w.sealed = true
		w.idle = make(chan struct{})
		if w.active == 0 {
			close(w.idle)
		}
		if w.sealedCh == nil {
			w.sealedCh = make(chan struct{})
		}
		close(w.sealedCh)
	}
	return w.idle
}

// sealedC returns the channel the first seal closes.
func (w *rehObsTWork) sealedC() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sealedCh == nil {
		w.sealedCh = make(chan struct{})
	}
	return w.sealedCh
}

// running is the number of admitted calls that have not ended.
func (w *rehObsTWork) running() int32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.active
}

// rehObsTWaitAll reports whether every channel of chs is closed within one bound shared by all of them. It starts
// no goroutine, so a channel that is never closed leaves nothing behind.
func rehObsTWaitAll(chs ...<-chan struct{}) bool {
	timer := time.NewTimer(rehObsTBound)
	defer timer.Stop()
	for _, ch := range chs {
		select {
		case <-ch:
		case <-timer.C:
			return false
		}
	}
	return true
}

// rehObsTClientSet holds the client connections of one running test, so its fixtures' abort closes them.
type rehObsTClientSet struct {
	mu     sync.Mutex
	conns  []net.Conn
	closed bool
}

// rehObsTClients maps a running test to its client connections.
var rehObsTClients sync.Map

// rehObsTClientsOf returns the client set of t, creating it.
func rehObsTClientsOf(t *testing.T) *rehObsTClientSet {
	v, loaded := rehObsTClients.LoadOrStore(t, &rehObsTClientSet{})
	if !loaded {
		t.Cleanup(func() { rehObsTClients.Delete(t) })
	}
	return v.(*rehObsTClientSet)
}

// add registers conn; a connection dialed after the set was closed is closed at once.
func (s *rehObsTClientSet) add(conn net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		_ = conn.Close()
		return
	}
	s.conns = append(s.conns, conn)
}

// closeAll closes every client connection and every later one.
func (s *rehObsTClientSet) closeAll() {
	s.mu.Lock()
	s.closed = true
	conns := slices.Clone(s.conns)
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// rehObsTServed is a listener a row serves: the watch listener itself or a wrapper around it.
type rehObsTServed interface {
	net.Listener
	watch() *rehObsTWatchListener
}

// rehObsTServeFunc is the server a socket fixture runs: serveObserverSocket, or a stand-in in the fixture's own check.
type rehObsTServeFunc func(ctx context.Context, ln net.Listener, admit observerAdmission, limits observerSocketLimits, handle observerHandler) error

// rehObsTServer runs serveObserverSocket in a goroutine that one owned abort path ends and joins.
type rehObsTServer struct {
	served    rehObsTServed
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	err       error
	atReturn  rehObsTAtReturn
	returned  atomic.Bool
	inHandler atomic.Int32
	late      atomic.Int32
	hold      chan struct{}
	holdOnce  sync.Once
	mu        sync.Mutex
	log       []rehObsTCall
	called    chan struct{}
	clients   *rehObsTClientSet
	// real marks the server as serveObserverSocket itself: only its state at its return is compared at cleanup, since
	// a stand-in of the fixture's own check returns with its work still running by design.
	real bool
	// handlers tracks the handler calls at a sealed registration boundary: a call after the abort's seal runs no row
	// code and is answered with a transport refusal.
	handlers rehObsTWork
	// abort is the one owned abort path, registered at cleanup before the server starts: it seals the listener,
	// releases every fixture gate, cancels, closes every client and wrapped server connection and the listener, and
	// then, within one bound, joins the server, every handler call and every read and write on a wrapped connection,
	// also those that outlive the server's return.
	abort func() rehObsTJoin
}

// rehObsTServe starts serveObserverSocket on served with a recording handler that answers with reply, or
// {"ok":true} when reply is nil. reply may wait on hold, the handler gate that only releaseHold and the abort open.
func rehObsTServe(t *testing.T, served rehObsTServed, admit observerAdmission, limits observerSocketLimits, reply func(line []byte, hold <-chan struct{}) fenceResponse) *rehObsTServer {
	t.Helper()
	s := rehObsTServeWith(t, served, admit, limits, reply, serveObserverSocket)
	s.real = true
	return s
}

// rehObsTServeWith is rehObsTServe with the server serve.
func rehObsTServeWith(t *testing.T, served rehObsTServed, admit observerAdmission, limits observerSocketLimits, reply func(line []byte, hold <-chan struct{}) fenceResponse, serve rehObsTServeFunc) *rehObsTServer {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	s := &rehObsTServer{
		served: served, ctx: ctx, cancel: cancel, done: make(chan struct{}), hold: make(chan struct{}),
		called: make(chan struct{}, 64), clients: rehObsTClientsOf(t),
	}
	w := served.watch()
	s.abort = sync.OnceValue(func() rehObsTJoin {
		w.seal()
		s.releaseHold()
		w.releaseAll()
		cancel()
		s.clients.closeAll()
		w.closeAll()
		_ = served.Close()
		j := rehObsTJoin{Joined: rehObsTWaitAll(s.done, s.handlers.seal(), w.io.seal())}
		j.InHandler, j.InFlightIO, j.Late = s.handlers.running(), w.io.running(), s.late.Load()
		if !j.Joined {
			rehObsTLeak(t)
		}
		return j
	})
	t.Cleanup(func() {
		if diff := gocmp.Diff(rehObsTJoin{Joined: true}, s.abort()); diff != "" {
			t.Errorf("the socket fixture's abort left work running (-want +got):\n%s", diff)
			return
		}
		if s.real {
			if diff := gocmp.Diff(rehObsTAtReturn{}, s.atReturn); diff != "" {
				t.Errorf("serveObserverSocket returned with work in progress or a connection open (-want +got):\n%s", diff)
			}
		}
	})
	handle := func(_ context.Context, peer observerPeer, line []byte) fenceResponse {
		if s.returned.Load() {
			s.late.Add(1)
		}
		if !s.handlers.enter() {
			return fenceResponse{OK: false, Error: "transport"}
		}
		defer s.handlers.exit()
		s.inHandler.Add(1)
		defer s.inHandler.Add(-1)
		s.mu.Lock()
		s.log = append(s.log, rehObsTCall{Peer: peer, Line: string(line)})
		s.mu.Unlock()
		select {
		case s.called <- struct{}{}:
		default:
		}
		if reply != nil {
			return reply(line, s.hold)
		}
		return fenceResponse{OK: true}
	}
	go func() {
		defer close(s.done)
		err := serve(ctx, served, admit, limits, handle)
		s.atReturn = rehObsTAtReturn{InHandler: s.inHandler.Load(), InFlightIO: w.inflight(), Open: w.open()}
		s.err = err
		s.returned.Store(true)
	}()
	return s
}

// releaseHold opens the handler gate, once.
func (s *rehObsTServer) releaseHold() {
	s.holdOnce.Do(func() { close(s.hold) })
}

// entered fails t unless a handler call begins within the bound.
func (s *rehObsTServer) entered(t *testing.T, what string) {
	t.Helper()
	select {
	case <-s.called:
	case <-time.After(rehObsTBound):
		t.Fatalf("%s did not reach the handler within %v", what, rehObsTBound)
	}
}

// wait reports whether serveObserverSocket returned within d, and its result.
func (s *rehObsTServer) wait(d time.Duration) (bool, error) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-s.done:
		return true, s.err
	case <-timer.C:
		return false, nil
	}
}

// stop cancels serveObserverSocket and returns its result, failing t when it does not return within the bound.
func (s *rehObsTServer) stop(t *testing.T) error {
	t.Helper()
	s.cancel()
	returned, err := s.wait(rehObsTBound)
	if !returned {
		t.Fatalf("serveObserverSocket did not return within %v of cancellation", rehObsTBound)
	}
	return err
}

func (s *rehObsTServer) calls() []rehObsTCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

// rehObsTClient is a fence peer of a row: every read and write carries a deadline.
type rehObsTClient struct {
	conn *net.UnixConn
	r    *bufio.Reader
}

// rehObsTDial dials path as a peer of the row. The connection belongs to the row's fixtures, whose abort closes it.
func rehObsTDial(t *testing.T, path string) *rehObsTClient {
	t.Helper()
	conn, err := (&net.Dialer{Timeout: rehObsTBound}).DialContext(t.Context(), "unix", path)
	if err != nil {
		t.Fatalf("dial %s: %v", path, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	rehObsTClientsOf(t).add(conn)
	return &rehObsTClient{conn: conn.(*net.UnixConn), r: bufio.NewReader(conn)}
}

// rehObsTClosedByServer reports whether a read ended because the server closed the connection: end of file, or
// ECONNRESET, which Linux reports instead when a Unix stream socket is closed with this client's bytes unread.
func rehObsTClosedByServer(err error) bool {
	return err == nil || errors.Is(err, io.EOF) || errors.Is(err, unix.ECONNRESET)
}

// send writes data and reports whether the server still had the connection open: a write after the server closed
// it fails with EPIPE or ECONNRESET, which a row that expects a refusal accepts.
func (c *rehObsTClient) send(t *testing.T, data string) bool {
	t.Helper()
	if err := c.conn.SetWriteDeadline(time.Now().Add(rehObsTBound)); err != nil {
		t.Fatal(err)
	}
	_, err := c.conn.Write([]byte(data))
	switch {
	case err == nil:
		return true
	case errors.Is(err, unix.EPIPE) || errors.Is(err, unix.ECONNRESET):
		return false
	}
	t.Fatalf("write %q: %v", data, err)
	return false
}

// reply reads one reply line.
func (c *rehObsTClient) reply(t *testing.T) (string, error) {
	t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(rehObsTBound)); err != nil {
		t.Fatal(err)
	}
	return c.r.ReadString('\n')
}

// drain reads until the server closes the connection and reports the bytes and whether the close, not the deadline,
// ended the read.
func (c *rehObsTClient) drain(t *testing.T) (string, bool) {
	t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(rehObsTBound)); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(c.r)
	return string(data), rehObsTClosedByServer(err)
}

func (c *rehObsTClient) exchange(t *testing.T, frame string) string {
	t.Helper()
	if !c.send(t, frame) {
		t.Fatalf("the server closed the connection before %q", frame)
	}
	line, err := c.reply(t)
	if err != nil {
		t.Fatalf("no reply to %q: %v (got %q)", frame, err, line)
	}
	return line
}

// rehObsTLimits are generous bounds that the rows below override one at a time.
func rehObsTLimits() observerSocketLimits {
	return observerSocketLimits{MaxPeers: 4, MaxLine: 1 << 10, MaxStream: 1 << 20, IOTimeout: time.Minute}
}

func TestListenObserverSocket(t *testing.T) {
	rehObsTSocketParent(t)
	tests := map[string]struct {
		uid, gid uint32
	}{
		"success: the observer socket is a 0600 socket owned by the given uid and gid": {
			uid: uint32(os.Geteuid()),
			gid: uint32(os.Getegid()),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(rehObsTSocketDir(t), "observer.sock")
			ln, err := listenObserverSocket(t.Context(), path, tt.uid, tt.gid)
			if err != nil {
				t.Fatalf("listenObserverSocket: %v", err)
			}
			t.Cleanup(func() { _ = ln.Close() })
			var st unix.Stat_t
			if err := unix.Lstat(path, &st); err != nil {
				t.Fatalf("lstat socket: %v", err)
			}
			type socketMode struct {
				Type, Perm uint32
				UID, GID   uint32
			}
			want := socketMode{Type: unix.S_IFSOCK, Perm: 0o600, UID: tt.uid, GID: tt.gid}
			got := socketMode{Type: st.Mode & unix.S_IFMT, Perm: st.Mode & 0o7777, UID: st.Uid, GID: st.Gid}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Fatalf("socket type, mode and owner mismatch (-want +got):\n%s", diff)
			}
			conn, err := (&net.Dialer{Timeout: rehObsTBound}).DialContext(t.Context(), "unix", path)
			if err != nil {
				t.Fatalf("dial the observer socket as its owner: %v", err)
			}
			_ = conn.Close()
		})
	}
}

func TestServeObserverSocketAdmission(t *testing.T) {
	rehObsTSocketParent(t)
	self := rehObsTSelf(t)
	const frame = `{"op":"slot_begin","case":"hosts"}` + "\n"
	otherCgroup := "/system.slice/mg-rehearsal-0-0.service"
	if self.Cgroup == otherCgroup {
		otherCgroup = "/system.slice/mg-rehearsal-0-1.service"
	}
	tests := map[string]struct {
		admit observerAdmission
		// admitted reports whether the test's own connection must reach the handler.
		admitted bool
	}{
		"success: the test's own peer is admitted with its kernel identity and answered": {
			admit:    observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: self.Image},
			admitted: true,
		},
		"error: the same uid with another admitted image is closed without a read": {
			admit: observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: strings.Repeat("0", 64)},
		},
		"error: the same uid outside the admitted cgroup is closed without a read": {
			admit: observerAdmission{UID: self.UID, Cgroup: otherCgroup, Image: self.Image},
		},
		"error: another admitted uid is closed without a read": {
			admit: observerAdmission{UID: self.UID + 1, Cgroup: self.Cgroup, Image: self.Image},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ln, path := rehObsTListen(t)
			w := &rehObsTWatchListener{Listener: ln}
			s := rehObsTServe(t, w, tt.admit, rehObsTLimits(), nil)
			c := rehObsTDial(t, path)
			if !tt.admitted {
				// The refused peer stays silent: the server must close it from credentials and procfs alone.
				data, eof := c.drain(t)
				if !eof || data != "" {
					t.Fatalf("refused peer read %q (end of file %v), want end of file with no reply", data, eof)
				}
				if diff := gocmp.Diff([]int32{0}, w.reads()); diff != "" {
					t.Fatalf("server reads of the refused connection mismatch (-want +got):\n%s", diff)
				}
				if calls := s.calls(); len(calls) != 0 {
					t.Fatalf("handler saw the refused peer's payload: %+v", calls)
				}
				return
			}
			c.send(t, frame)
			line, err := c.reply(t)
			if err != nil {
				t.Fatalf("admitted peer got no reply: %v", err)
			}
			if line != `{"ok":true}`+"\n" {
				t.Fatalf("reply = %q, want the unchanged success line", line)
			}
			want := []rehObsTCall{{Peer: self, Line: frame}}
			if diff := gocmp.Diff(want, s.calls()); diff != "" {
				t.Fatalf("handler calls mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestServeObserverSocketReplyWire(t *testing.T) {
	rehObsTSocketParent(t)
	self := rehObsTSelf(t)
	admit := observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: self.Image}
	tests := map[string]struct {
		reply fenceResponse
		want  string
	}{
		"success: an accepted frame replies with only ok": {
			reply: fenceResponse{OK: true},
			want:  `{"ok":true}` + "\n",
		},
		"success: a refused frame replies with ok false and its error text": {
			reply: fenceResponse{OK: false, Error: "fence"},
			want:  `{"ok":false,"error":"fence"}` + "\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ln, path := rehObsTListen(t)
			rehObsTServe(t, &rehObsTWatchListener{Listener: ln}, admit, rehObsTLimits(), func([]byte, <-chan struct{}) fenceResponse { return tt.reply })
			c := rehObsTDial(t, path)
			if got := c.exchange(t, `{"op":"step_end"}`+"\n"); got != tt.want {
				t.Fatalf("reply = %q, want %q", got, tt.want)
			}
		})
	}
}

// rehObsTFaultListener fails its second Accept, or its at-th when at is not zero, once the row trips it, with an
// error that is not a closed listener; a close of the listener ends that Accept as a closed listener. Its trip is a
// fixture gate the abort releases.
type rehObsTFaultListener struct {
	*rehObsTWatchListener
	at          int32
	accepts     atomic.Int32
	trip        chan struct{}
	tripOnce    sync.Once
	closing     chan struct{}
	closingOnce sync.Once
}

func newRehObsTFaultListener(w *rehObsTWatchListener) *rehObsTFaultListener {
	l := &rehObsTFaultListener{rehObsTWatchListener: w, trip: make(chan struct{}), closing: make(chan struct{})}
	w.gate(l.tripFault)
	return l
}

// tripFault lets the second Accept fail, once.
func (l *rehObsTFaultListener) tripFault() {
	l.tripOnce.Do(func() { close(l.trip) })
}

func (l *rehObsTFaultListener) Accept() (net.Conn, error) {
	at := l.at
	if at == 0 {
		at = 2
	}
	if l.accepts.Add(1) == at {
		select {
		case <-l.trip:
			return nil, errors.New("injected accept fault")
		case <-l.closing:
			return nil, net.ErrClosed
		}
	}
	return l.rehObsTWatchListener.Accept()
}

func (l *rehObsTFaultListener) Close() error {
	l.closingOnce.Do(func() { close(l.closing) })
	return l.rehObsTWatchListener.Close()
}

func TestServeObserverSocketBounds(t *testing.T) {
	rehObsTSocketParent(t)
	self := rehObsTSelf(t)
	admit := observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: self.Image}
	const frame = `{"op":"x"}` + "\n"
	ok := `{"ok":true}` + "\n"
	tests := map[string]struct {
		limits func(*observerSocketLimits)
		reply  func(line []byte, hold <-chan struct{}) fenceResponse
		wrap   func(*rehObsTWatchListener) rehObsTServed
		run    func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener)
	}{
		"success: frames of exactly the stream limit then end of file are answered": {
			limits: func(l *observerSocketLimits) { l.MaxStream = int64(2 * len(frame)) },
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				if !c.send(t, frame+frame) {
					t.Fatal("the server closed the connection before the frames were written")
				}
				if err := c.conn.CloseWrite(); err != nil {
					t.Fatal(err)
				}
				data, eof := c.drain(t)
				if !eof || data != ok+ok {
					t.Fatalf("read %q (end of file %v), want two success replies then end of file", data, eof)
				}
				if err := s.stop(t); err != nil {
					t.Fatalf("serveObserverSocket after a clean peer = %v, want nil", err)
				}
				if n := len(s.calls()); n != 2 {
					t.Fatalf("handler called %d times, want 2", n)
				}
			},
		},
		"error: a frame past the stream limit is a stream refusal, not an end of stream": {
			limits: func(l *observerSocketLimits) { l.MaxStream = int64(2 * len(frame)) },
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				c.send(t, frame+frame+`{"op":"y"}`+"\n")
				_ = c.conn.CloseWrite() // The server may already have closed the connection.
				if _, eof := c.drain(t); !eof {
					t.Fatal("the connection was not closed after bytes past the stream limit")
				}
				rehObsTRefused(t, s.stop(t), "stream")
				var lines []string
				for _, call := range s.calls() {
					lines = append(lines, call.Line)
				}
				if diff := gocmp.Diff([]string{frame, frame}, lines); diff != "" {
					t.Fatalf("the handler did not see exactly the two frames within the stream limit (-want +got):\n%s", diff)
				}
			},
		},
		"error: an unterminated final frame is a stream refusal": {
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				c.send(t, strings.TrimSuffix(frame, "\n"))
				_ = c.conn.CloseWrite() // The server may already have closed the connection.
				if data, eof := c.drain(t); !eof || data != "" {
					t.Fatalf("read %q (end of file %v), want end of file with no reply", data, eof)
				}
				rehObsTRefused(t, s.stop(t), "stream")
				if calls := s.calls(); len(calls) != 0 {
					t.Fatalf("an unterminated frame reached the handler: %+v", calls)
				}
			},
		},
		"success: a frame of exactly the line limit is answered": {
			limits: func(l *observerSocketLimits) { l.MaxLine = len(`{"op":"abcdef"}` + "\n") },
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				if got := c.exchange(t, `{"op":"abcdef"}`+"\n"); got != ok {
					t.Fatalf("reply = %q, want %q", got, ok)
				}
			},
		},
		"error: a frame one byte over the line limit is a stream refusal": {
			limits: func(l *observerSocketLimits) { l.MaxLine = len(`{"op":"abcdef"}` + "\n") },
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				c.send(t, `{"op":"abcdefg"}`+"\n")
				if data, eof := c.drain(t); !eof || data != "" {
					t.Fatalf("read %q (end of file %v), want end of file with no reply", data, eof)
				}
				rehObsTRefused(t, s.stop(t), "stream")
				if calls := s.calls(); len(calls) != 0 {
					t.Fatalf("an oversized frame reached the handler: %+v", calls)
				}
			},
		},
		"error: a frame stalled past the I/O deadline is closed as a transport refusal": {
			limits: func(l *observerSocketLimits) { l.IOTimeout = 200 * time.Millisecond },
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				c.send(t, `{"op":`)
				if data, eof := c.drain(t); !eof || data != "" {
					t.Fatalf("read %q (end of file %v), want the stalled peer closed before the row's bound", data, eof)
				}
				rehObsTRefused(t, s.stop(t), "transport")
			},
		},
		"success: cancellation closes an idle admitted connection and serve returns": {
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				if got := c.exchange(t, frame); got != ok {
					t.Fatalf("reply = %q, want %q", got, ok)
				}
				if err := s.stop(t); err != nil {
					t.Fatalf("serveObserverSocket after a deliberate stop with an idle peer = %v, want nil", err)
				}
				if _, eof := c.drain(t); !eof {
					t.Fatal("the idle admitted connection was not closed by cancellation")
				}
			},
		},
		"success: cancellation closes a connection blocked writing its reply and serve returns": {
			reply: func([]byte, <-chan struct{}) fenceResponse {
				return fenceResponse{OK: false, Error: strings.Repeat("x", 8<<20)}
			},
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				if !c.send(t, frame) {
					t.Fatal("the server closed the connection before the frame was written")
				}
				// The barrier is the server's entry into the write of its reply, which blocks: the reply is larger
				// than the socket buffers and the peer reads nothing.
				rehObsTAwait(t, w.accepted(t, 0).writing, "the server's write of its reply")
				if err := s.stop(t); err != nil {
					t.Fatalf("serveObserverSocket after a deliberate stop during a blocked write = %v, want nil", err)
				}
				rehObsTAwait(t, w.accepted(t, 0).closed, "the close of the blocked connection")
			},
		},
		"error: a reply write that misses the I/O deadline is closed as a transport refusal": {
			limits: func(l *observerSocketLimits) { l.IOTimeout = 200 * time.Millisecond },
			reply: func([]byte, <-chan struct{}) fenceResponse {
				return fenceResponse{OK: false, Error: strings.Repeat("x", 8<<20)}
			},
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				if !c.send(t, frame) {
					t.Fatal("the server closed the connection before the frame was written")
				}
				conn := w.accepted(t, 0)
				rehObsTAwait(t, conn.writing, "the server's write of its reply")
				// Nothing reads the reply and nothing cancels the server: only the write deadline can close it.
				rehObsTAwait(t, conn.closed, "the close of the connection whose write missed its deadline")
				rehObsTRefused(t, s.stop(t), "transport")
			},
		},
		"error: a byte past the stream limit inside an unterminated frame is refused without waiting for its LF": {
			limits: func(l *observerSocketLimits) { l.MaxStream = int64(len(frame) + 3) },
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				// The fourth byte after the first frame is past the limit; no LF and no end of file follow, and the
				// read deadline is a minute away.
				if !c.send(t, frame+`{"op`) {
					t.Fatal("the server closed the connection before the bytes were written")
				}
				if data, eof := c.drain(t); !eof || data != ok {
					t.Fatalf("read %q (end of file %v), want the first frame's reply and then the close", data, eof)
				}
				rehObsTRefused(t, s.stop(t), "stream")
				if n := len(s.calls()); n != 1 {
					t.Fatalf("handler called %d times, want only the first frame", n)
				}
			},
		},
		// The admitted worker is held inside its handler before the fault: the server must close its connection, and
		// may return only after the row released the handler and the worker returned.
		"error: a listener fault while an admitted worker is in its handler is a transport refusal after that worker's close, release and join": {
			wrap:  func(w *rehObsTWatchListener) rehObsTServed { return newRehObsTFaultListener(w) },
			reply: func(_ []byte, hold <-chan struct{}) fenceResponse { <-hold; return fenceResponse{OK: true} },
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				c := rehObsTDial(t, path)
				if !c.send(t, frame) {
					t.Fatal("the server closed the connection before the frame was written")
				}
				s.entered(t, "the admitted frame")
				s.served.(*rehObsTFaultListener).tripFault()
				rehObsTAwait(t, w.accepted(t, 0).closed, "the server's close of the admitted connection after the listener fault")
				// A failure watch only: a correct server cannot return while its worker is held in the handler.
				if returned, err := s.wait(rehObsTNoReturnWatch); returned {
					t.Fatalf("serveObserverSocket returned %v while its admitted worker was still in its handler", err)
				}
				s.releaseHold()
				returned, err := s.wait(rehObsTBound)
				if !returned {
					t.Fatalf("serveObserverSocket did not return within %v of the handler's release", rehObsTBound)
				}
				rehObsTRefused(t, err, "transport")
				if diff := gocmp.Diff(rehObsTAtReturn{}, s.atReturn); diff != "" {
					t.Fatalf("serveObserverSocket returned before its admitted worker was joined (-want +got):\n%s", diff)
				}
				if _, eof := c.drain(t); !eof {
					t.Fatal("the admitted connection was left open after the listener fault")
				}
			},
		},
		// Both admitted slots are held inside their handlers when the silent extra peer arrives: it must be closed
		// without a single read, and the held peers are answered once released.
		"error: a silent connection over the peer limit is closed unread while every admitted slot is held, and the admitted peers are answered": {
			limits: func(l *observerSocketLimits) { l.MaxPeers = 2 },
			reply:  func(_ []byte, hold <-chan struct{}) fenceResponse { <-hold; return fenceResponse{OK: true} },
			run: func(t *testing.T, s *rehObsTServer, path string, w *rehObsTWatchListener) {
				first, second := rehObsTDial(t, path), rehObsTDial(t, path)
				if !first.send(t, `{"op":"first"}`+"\n") {
					t.Fatal("the server closed the first connection before its frame")
				}
				s.entered(t, "the first peer's frame")
				if !second.send(t, `{"op":"second"}`+"\n") {
					t.Fatal("the server closed the second connection before its frame")
				}
				s.entered(t, "the second peer's frame")
				third := rehObsTDial(t, path)
				data, eof := third.drain(t)
				type extra struct {
					Rest   string
					Closed bool
					Reads  int32
					Calls  int
				}
				got := extra{Rest: data, Closed: eof, Reads: w.accepted(t, 2).reads.Load(), Calls: len(s.calls())}
				if diff := gocmp.Diff(extra{Closed: true, Calls: 2}, got); diff != "" {
					t.Fatalf("the silent peer over the limit (-want +got):\n%s", diff)
				}
				s.releaseHold()
				for _, c := range []*rehObsTClient{first, second} {
					if line, err := c.reply(t); err != nil || line != ok {
						t.Fatalf("a held admitted peer got %q (%v) after its release, want %q", line, err, ok)
					}
				}
				if got := first.exchange(t, `{"op":"again"}`+"\n"); got != ok {
					t.Fatalf("first peer after the refusal got %q", got)
				}
				var lines []string
				for _, call := range s.calls() {
					lines = append(lines, call.Line)
				}
				want := []string{`{"op":"first"}` + "\n", `{"op":"second"}` + "\n", `{"op":"again"}` + "\n"}
				if diff := gocmp.Diff(want, lines); diff != "" {
					t.Fatalf("handled frames mismatch (-want +got):\n%s", diff)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ln, path := rehObsTListen(t)
			w := &rehObsTWatchListener{Listener: ln}
			var served rehObsTServed = w
			if tt.wrap != nil {
				served = tt.wrap(w)
			}
			limits := rehObsTLimits()
			if tt.limits != nil {
				tt.limits(&limits)
			}
			tt.run(t, rehObsTServe(t, served, admit, limits, tt.reply), path, w)
		})
	}
}

func TestFenceReply(t *testing.T) {
	pathCause := errors.New("open /stage/slots/hosts-start/main/home: permission denied")
	tests := map[string]struct {
		err  error
		want string
	}{
		"success: no error replies with only ok":                              {want: `{"ok":true}`},
		"success: a refusal replies with only its class":                      {err: newObserveRefusal("journal", pathCause), want: `{"ok":false,"error":"journal"}`},
		"success: a refusal wrapped with a path replies with only its class":  {err: fmt.Errorf("step_end %s: %w", "/stage/x", newObserveRefusal("health", pathCause)), want: `{"ok":false,"error":"health"}`},
		"success: an error without a class replies with the fence class only": {err: pathCause, want: `{"ok":false,"error":"fence"}`},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := fenceReply(tt.err)
			wire, err := json.Marshal(&got)
			if err != nil {
				t.Fatal(err)
			}
			if string(wire) != tt.want {
				t.Fatalf("reply wire = %s, want %s", wire, tt.want)
			}
		})
	}
}

func TestFenceResponseTags(t *testing.T) {
	tests := map[string]struct {
		field string
		want  string
	}{
		"success: the error member is omitted by omitzero": {field: "Error", want: "error,omitzero"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			field, ok := reflect.TypeFor[fenceResponse]().FieldByName(tt.field)
			if !ok {
				t.Fatalf("fenceResponse has no %s field", tt.field)
			}
			if got := field.Tag.Get("json"); got != tt.want {
				t.Fatalf("%s json tag = %q, want %q", tt.field, got, tt.want)
			}
		})
	}
}

func TestValidateLaunchIdentity(t *testing.T) {
	lookup := func(name string) (uint32, uint32, error) {
		switch name {
		case "root":
			return 0, 0, nil
		case "ghost":
			return 0, 0, errors.New("unknown account")
		case "uzero":
			return 0, 1001, nil
		case "gzero":
			return 1001, 0, nil
		default:
			return 1001, 1001, nil
		}
	}
	valid := launchIdentity{Unit: "mg-rehearsal-7-2.service", Account: "runner", UID: 1001, GID: 1001}
	tests := map[string]struct {
		unit, account string
		uid, gid      uint32
		want          *launchIdentity
	}{
		"success: a base unit name gets exactly one service suffix": {
			unit: "mg-rehearsal-7-2", account: "runner", uid: 1001, gid: 1001, want: &valid,
		},
		"success: a service unit name is kept": {
			unit: "mg-rehearsal-7-2.service", account: "runner", uid: 1001, gid: 1001, want: &valid,
		},
		"success: underscores and digits are allowed": {
			unit: "mg_rehearsal_7", account: "runner_2", uid: 1001, gid: 1001,
			want: &launchIdentity{Unit: "mg_rehearsal_7.service", Account: "runner_2", UID: 1001, GID: 1001},
		},
		"error: an empty unit is refused":                 {unit: "", account: "runner", uid: 1001, gid: 1001},
		"error: a bare service suffix is refused":         {unit: ".service", account: "runner", uid: 1001, gid: 1001},
		"error: a scope unit is refused":                  {unit: "mg-rehearsal-7-2.scope", account: "runner", uid: 1001, gid: 1001},
		"error: a doubled service suffix is refused":      {unit: "mg-rehearsal-7-2.service.service", account: "runner", uid: 1001, gid: 1001},
		"error: a unit with a space is refused":           {unit: "mg rehearsal", account: "runner", uid: 1001, gid: 1001},
		"error: a unit with an equals sign is refused":    {unit: "mg=rehearsal", account: "runner", uid: 1001, gid: 1001},
		"error: a unit with a path separator is refused":  {unit: "../mg", account: "runner", uid: 1001, gid: 1001},
		"error: a unit starting with a hyphen is refused": {unit: "-mg", account: "runner", uid: 1001, gid: 1001},
		"error: a unit with a NUL byte is refused":        {unit: "mg\x00x", account: "runner", uid: 1001, gid: 1001},
		"error: a template unit is refused":               {unit: "mg@1", account: "runner", uid: 1001, gid: 1001},
		"success: a unit of exactly 255 bytes with its service suffix is kept": {
			unit: strings.Repeat("a", 247), account: "runner", uid: 1001, gid: 1001,
			want: &launchIdentity{Unit: strings.Repeat("a", 247) + ".service", Account: "runner", UID: 1001, GID: 1001},
		},
		"error: a unit of 256 bytes with its service suffix is refused": {unit: strings.Repeat("a", 248), account: "runner", uid: 1001, gid: 1001},
		"success: an account of exactly 32 bytes is kept": {
			unit: "mg-rehearsal-7-2", account: strings.Repeat("a", 32), uid: 1001, gid: 1001,
			want: &launchIdentity{Unit: "mg-rehearsal-7-2.service", Account: strings.Repeat("a", 32), UID: 1001, GID: 1001},
		},
		"error: a zero uid of a nonroot account is refused":  {unit: "mg-rehearsal-7-2", account: "uzero", uid: 0, gid: 1001},
		"error: a zero gid of a nonroot account is refused":  {unit: "mg-rehearsal-7-2", account: "gzero", uid: 1001, gid: 0},
		"error: an empty account is refused":                 {unit: "mg-rehearsal-7-2", account: "", uid: 1001, gid: 1001},
		"error: an account with a space is refused":          {unit: "mg-rehearsal-7-2", account: "run ner", uid: 1001, gid: 1001},
		"error: an account with an equals sign is refused":   {unit: "mg-rehearsal-7-2", account: "runner=x", uid: 1001, gid: 1001},
		"error: an account starting with a digit is refused": {unit: "mg-rehearsal-7-2", account: "1runner", uid: 1001, gid: 1001},
		"error: an account of 33 bytes is refused":           {unit: "mg-rehearsal-7-2", account: strings.Repeat("a", 33), uid: 1001, gid: 1001},
		"error: a uid other than the account's is refused":   {unit: "mg-rehearsal-7-2", account: "runner", uid: 1002, gid: 1001},
		"error: a gid other than the account's is refused":   {unit: "mg-rehearsal-7-2", account: "runner", uid: 1001, gid: 1002},
		"error: the root account is refused":                 {unit: "mg-rehearsal-7-2", account: "root", uid: 0, gid: 0},
		"error: an account the lookup cannot resolve is refused": {
			unit: "mg-rehearsal-7-2", account: "ghost", uid: 1001, gid: 1001,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := validateLaunchIdentity(lookup, tt.unit, tt.account, tt.uid, tt.gid)
			if tt.want == nil {
				rehObsTRefused(t, err, "launch")
				return
			}
			if err != nil {
				t.Fatalf("validateLaunchIdentity: %v", err)
			}
			if diff := gocmp.Diff(*tt.want, got); diff != "" {
				t.Fatalf("identity mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTPoison sets ambient variables that no command the observer builds may carry.
func rehObsTPoison(t *testing.T) {
	t.Helper()
	t.Setenv("PATH", "/poisoned-ambient/bin")
	t.Setenv("GOFLAGS", "-poisoned-ambient")
	t.Setenv("GITHUB_WORKSPACE", "/poisoned-ambient/workspace")
}

func rehObsTNoAmbient(t *testing.T, cmd launchCommand) {
	t.Helper()
	for _, s := range slices.Concat([]string{cmd.Path}, cmd.Args, cmd.Env) {
		if strings.Contains(s, "poisoned-ambient") {
			t.Fatalf("command carries an ambient value %q: %+v", s, cmd)
		}
	}
}

func rehObsTLaunchSpec() launchSpec {
	return launchSpec{
		Identity:    launchIdentity{Unit: "mg-rehearsal-7-2.service", Account: "runner", UID: 1001, GID: 1001},
		StageDir:    "/run/mg/stage",
		EvidenceDir: "/run/mg/evidence",
		ObsDir:      "/run/mg/observation",
		UploadDir:   "/run/mg/upload",
		Workspace:   "/home/runner/work/gateway/gateway",
		GoBin:       "/opt/go/bin/go",
		NodeBin:     "/opt/node/bin/node",
		ServicePath: "/opt/go/bin:/usr/bin:/bin",
		Socket:      "/run/mg/stage/observer.sock",
	}
}

func TestBuildLaunch(t *testing.T) {
	rehObsTPoison(t)
	tests := map[string]struct {
		edit   func(*launchSpec)
		refuse bool
	}{
		"success: systemd-run by its fixed path, the exact unit and account, and the given service PATH": {
			edit: func(*launchSpec) {},
		},
		"error: a relative go binary is refused":               {edit: func(s *launchSpec) { s.GoBin = "go" }, refuse: true},
		"error: a relative stage directory is refused":         {edit: func(s *launchSpec) { s.StageDir = "stage" }, refuse: true},
		"error: an unclean socket path is refused":             {edit: func(s *launchSpec) { s.Socket = "/run/mg/stage/../observer.sock" }, refuse: true},
		"error: an empty service PATH is refused":              {edit: func(s *launchSpec) { s.ServicePath = "" }, refuse: true},
		"error: a relative service PATH entry is refused":      {edit: func(s *launchSpec) { s.ServicePath = "/usr/bin:." }, refuse: true},
		"error: an empty service PATH entry is refused":        {edit: func(s *launchSpec) { s.ServicePath = "/usr/bin::/bin" }, refuse: true},
		"error: an identity that was not validated is refused": {edit: func(s *launchSpec) { s.Identity = launchIdentity{} }, refuse: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			spec := rehObsTLaunchSpec()
			tt.edit(&spec)
			cmd, err := buildLaunch(spec)
			if tt.refuse {
				rehObsTRefused(t, err, "launch")
				return
			}
			if err != nil {
				t.Fatalf("buildLaunch: %v", err)
			}
			rehObsTNoAmbient(t, cmd)
			// The complete command, written independently of the product. The systemd-run options before the inner
			// command have no order the contract fixes, so they are compared as a multiset with counts; the inner
			// command starts with "/usr/bin/env -i", its assignments are again a multiset, and the go binary and its
			// arguments after them keep their order.
			type launchShape struct {
				Path          string
				EnvNil        bool
				Env           []string
				SetCredential bool
				UID, GID      uint32
				Options       []string
				EnvProgram    []string
				Assignments   []string
				Program       []string
			}
			got := launchShape{Path: cmd.Path, EnvNil: cmd.Env == nil, Env: cmd.Env, SetCredential: cmd.SetCredential, UID: cmd.UID, GID: cmd.GID}
			envAt := slices.Index(cmd.Args, "/usr/bin/env")
			goAt := slices.Index(cmd.Args, "/opt/go/bin/go")
			if envAt < 0 || goAt < envAt+2 {
				t.Fatalf("no inner command \"/usr/bin/env -i ... /opt/go/bin/go\" in %q", cmd.Args)
			}
			got.Options = slices.Sorted(slices.Values(cmd.Args[:envAt]))
			got.EnvProgram = cmd.Args[envAt : envAt+2]
			got.Assignments = slices.Sorted(slices.Values(cmd.Args[envAt+2 : goAt]))
			got.Program = cmd.Args[goAt:]
			want := launchShape{
				Path: "/usr/bin/systemd-run", Env: []string{},
				Options: slices.Sorted(slices.Values([]string{
					"--unit=mg-rehearsal-7-2.service",
					"--wait",
					"--pipe",
					"--collect",
					"--property=User=runner",
					"--property=NoNewPrivileges=yes",
					"--property=PrivateNetwork=yes",
					"--property=KillMode=control-group",
					"--property=UMask=0077",
					"--property=ProtectSystem=strict",
					"--property=ReadWritePaths=/run/mg/stage /run/mg/evidence",
					"--property=InaccessiblePaths=/run/mg/observation /run/mg/upload",
					"--property=RuntimeMaxSec=2700",
					"--working-directory=/home/runner/work/gateway/gateway",
				})),
				EnvProgram: []string{"/usr/bin/env", "-i"},
				Assignments: slices.Sorted(slices.Values([]string{
					"HOME=/run/mg/stage/home",
					"XDG_CONFIG_HOME=/run/mg/stage/config",
					"XDG_CACHE_HOME=/run/mg/stage/cache",
					"TMPDIR=/run/mg/stage/tmp",
					"GOTOOLCHAIN=local",
					"PATH=/opt/go/bin:/usr/bin:/bin",
					"REHEARSAL_STAGE=/run/mg/stage",
					"REHEARSAL_EVIDENCE=/run/mg/evidence",
					"REHEARSAL_UNIT=mg-rehearsal-7-2.service",
					"REHEARSAL_NODE=/opt/node/bin/node",
					"REHEARSAL_OBSERVER_SOCK=/run/mg/stage/observer.sock",
				})),
				Program: []string{
					"/opt/go/bin/go", "tool", "test2json", "-p", "github.com/zchee/claude-code-model-gateway/internal/migrate",
					"/run/mg/stage/migrate.test", "-test.v=test2json", "-test.timeout=40m", "-test.run=^TestMigrationRehearsal$",
				},
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Fatalf("launch command mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestVerifyCommand(t *testing.T) {
	rehObsTPoison(t)
	id := launchIdentity{Unit: "mg-rehearsal-7-2.service", Account: "runner", UID: 1001, GID: 1001}
	args := []string{"verify", "/run/mg/evidence", strings.Repeat("7", 40), "/run/mg/stage"}
	tests := map[string]struct {
		self   string
		id     launchIdentity
		refuse bool
	}{
		"success: the prebuilt executable runs as the service identity with no ambient value": {
			self: "/opt/mg/bin/migration-evidence", id: id,
		},
		"error: a relative executable is refused":      {self: "migration-evidence", id: id, refuse: true},
		"error: an unclean executable path is refused": {self: "/opt/mg/../mg/bin/migration-evidence", id: id, refuse: true},
		"error: a root identity is refused": {
			self: "/opt/mg/bin/migration-evidence", id: launchIdentity{Unit: id.Unit, Account: "root"}, refuse: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cmd, err := verifyCommand(tt.self, tt.id, args)
			if tt.refuse {
				rehObsTRefused(t, err, "launch")
				return
			}
			if err != nil {
				t.Fatalf("verifyCommand: %v", err)
			}
			rehObsTNoAmbient(t, cmd)
			// The whole command, written independently of the arguments handed in: the environment names exactly the
			// two inherited descriptors, in any order, and nothing else; an empty or missing environment is a mismatch.
			want := launchCommand{
				Path: tt.self, Args: []string{"verify", "/run/mg/evidence", strings.Repeat("7", 40), "/run/mg/stage"}, SetCredential: true, UID: 1001, GID: 1001,
				Env: []string{"MIGRATION_EVIDENCE_OBSERVATION_FD=3", "MIGRATION_EVIDENCE_ORACLE_FD=4"},
			}
			got := cmd
			got.Env = slices.Sorted(slices.Values(cmd.Env))
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Fatalf("verifier command mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTRunCall is one command a scripted runner was asked for: a deep copy of the command taken at the call, the
// context instance it ran under with that context's state and deadline at the call, and the time of the call.
type rehObsTRunCall struct {
	Start    bool
	Cmd      launchCommand
	Ctx      context.Context
	CtxErr   error
	Deadline time.Time
	At       time.Time
}

// rehObsTCopyCommand returns a deep copy of c; Args and Env keep their nilness.
func rehObsTCopyCommand(c launchCommand) launchCommand {
	c.Args = slices.Clone(c.Args)
	c.Env = slices.Clone(c.Env)
	return c
}

// errRehObsTReleased is what a scripted state answers once the row's abort released it.
var errRehObsTReleased = errors.New("released by the row's abort")

// rehObsTProcess is the scripted runner's systemd-run client: its stdout is a pipe the row feeds, or a scripted reader;
// its wait returns the exit the row or a stop gives it, and then waits for its gate when the row holds one. Every wait
// and every read of its stdout is runner work tracked at the runner's sealed boundaries.
type rehObsTProcess struct {
	r       *io.PipeReader
	w       *io.PipeWriter
	out     io.Reader
	exit    chan error
	once    sync.Once
	gate    chan struct{}
	gateRel sync.Once
	event   func(string)
	runner  *rehObsTRunner
	waited  atomic.Bool
}

// rehObsTClientOut is the client's stdout as the observer reads it: each read is runner work, refused once the
// runner's abort sealed it.
type rehObsTClientOut struct{ p *rehObsTProcess }

func (o rehObsTClientOut) Read(b []byte) (int, error) {
	r := o.p.runner
	if !r.ops.enter() {
		return 0, errRehObsTReleased
	}
	defer r.ops.exit()
	defer r.outlive(&r.ops)
	return o.p.out.Read(b)
}

func (p *rehObsTProcess) stdout() io.Reader { return rehObsTClientOut{p} }

func (p *rehObsTProcess) wait() error {
	r := p.runner
	if !r.waits.enter() {
		return errRehObsTReleased
	}
	defer r.waits.exit()
	defer r.outlive(&r.waits)
	p.event("wait entered")
	err := <-p.exit
	if p.gate != nil {
		<-p.gate
	}
	p.waited.Store(true)
	p.event("wait returned")
	return err
}

// end closes the client's stdout and lets wait return err, once.
func (p *rehObsTProcess) end(err error) {
	p.once.Do(func() {
		_ = p.w.Close()
		p.exit <- err
	})
}

// openGate lets a held wait return, once.
func (p *rehObsTProcess) openGate() {
	if p.gate != nil {
		p.gateRel.Do(func() { close(p.gate) })
	}
}

// rehObsTRunner is a scripted launch runner. It records every command, deep-copied, with its context, and an ordered
// log of its calls and of the client's events. The client's stop ends the client (stopMode ""), answers without
// ending it ("ignore"), or answers nothing before its context ends and then returns that context's error
// ("expire"); either way it returns stopErr. An ActiveState query before any stop is refused. The n-th ActiveState
// query answers answers[n] (the last repeats; "inactive" when there is none), or queryErr; the answer "hold" is given
// only when the query's context ends, as "active" or queryErr; a query whose context already ended gets no answer
// but that context's error. The ControlGroup query answers cgroup or cgroupErr. Once the row's abort released the
// runner, every blocked or later query answers "inactive".
type rehObsTRunner struct {
	unit   string
	client *rehObsTProcess
	// acceptRelative also accepts the relative program name "systemd-run" for the start: the public-output rows use
	// it so that every tree reaches their injected events.
	acceptRelative bool
	startErr       error
	stopMode       string
	stopErr        error
	answers        []string
	queryErr       error
	cgroup         string
	cgroupErr      error
	// childErrText is what the client writes to the standard error writer the observer handed when it starts.
	childErrText string
	// cgEntered, when not nil, is closed when the ControlGroup query is entered; cgGate, when not nil, holds that
	// query's answer until the row opens it or the abort releases the runner.
	cgEntered, cgGate  chan struct{}
	cgOnce, cgGateOnce sync.Once
	release            chan struct{}
	releaseOnce        sync.Once
	mu                 sync.Mutex
	log                []rehObsTRunCall
	events             []string
	childErr           io.Writer
	stderrN            int
	stderrErr          error
	queries            int
	teardown           context.Context
	stopResult         error
	kills              int
	killCtxErr         error
	// feeders are the row's goroutines that feed the client's stdout; ops are the runner's start, output and kill
	// calls and the reads of the client's stdout; waits are the client's waits; drains are the drain calls a supervision
	// fixture wraps. Each is tracked at its own sealed boundary, and the abort joins every one that began.
	feeders, ops, waits, drains rehObsTWork
	// outliving makes every tracked call, once it has its result, wait for the seal of its tracker before it returns:
	// only the abort check sets it, so the work it holds outlives everything but the abort's owned join.
	outliving bool
}

// outlive holds a tracked call that has its result until w is sealed, when the row's abort check scripts it.
func (r *rehObsTRunner) outlive(w *rehObsTWork) {
	if r.outliving {
		<-w.sealedC()
	}
}

// feed runs f on a feeder goroutine of the runner, unless the abort already sealed the feeders.
func (r *rehObsTRunner) feed(f func()) {
	if !r.feeders.enter() {
		return
	}
	go func() {
		defer r.feeders.exit()
		f()
	}()
}

// drainWith returns drain as tracked runner work that logs its entry and its return and calls returned after drain;
// a drain that begins after the abort sealed the drains reads nothing.
func (r *rehObsTRunner) drainWith(drain func(io.Reader) error, returned func()) func(io.Reader) error {
	return func(rd io.Reader) error {
		if !r.drains.enter() {
			return errRehObsTReleased
		}
		defer r.drains.exit()
		defer r.outlive(&r.drains)
		r.event("drain entered")
		err := drain(rd)
		returned()
		r.event("drain returned")
		return err
	}
}

func newRehObsTRunner(unit string) *rehObsTRunner {
	r := &rehObsTRunner{unit: unit, release: make(chan struct{})}
	pr, pw := io.Pipe()
	r.client = &rehObsTProcess{r: pr, w: pw, out: pr, exit: make(chan error, 1), event: r.event, runner: r}
	return r
}

// event appends one entry to the ordered log.
func (r *rehObsTRunner) event(e string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

// eventLog returns the ordered log.
func (r *rehObsTRunner) eventLog() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// releaseAll is the runner's part of every abort: it releases every scripted state, ends the client, closes both
// ends of its stdout pipe and opens its wait gate.
func (r *rehObsTRunner) releaseAll() {
	r.releaseOnce.Do(func() { close(r.release) })
	r.client.end(errRehObsTReleased)
	_ = r.client.w.CloseWithError(errRehObsTReleased)
	_ = r.client.r.CloseWithError(errRehObsTReleased)
	r.client.openGate()
}

// openCgGate lets a held ControlGroup query answer, once.
func (r *rehObsTRunner) openCgGate() {
	r.cgGateOnce.Do(func() { close(r.cgGate) })
}

// released reports whether the row's abort released the runner.
func (r *rehObsTRunner) released() bool {
	select {
	case <-r.release:
		return true
	default:
		return false
	}
}

func (r *rehObsTRunner) record(start bool, ctx context.Context, cmd launchCommand) {
	deadline, _ := ctx.Deadline()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = append(r.log, rehObsTRunCall{Start: start, Cmd: rehObsTCopyCommand(cmd), Ctx: ctx, CtxErr: ctx.Err(), Deadline: deadline, At: time.Now()})
}

// calls returns a deep copy of the recorded commands.
func (r *rehObsTRunner) calls() []rehObsTRunCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := slices.Clone(r.log)
	for i := range out {
		out[i].Cmd = rehObsTCopyCommand(out[i].Cmd)
	}
	return out
}

func (r *rehObsTRunner) start(ctx context.Context, cmd launchCommand) (launchProcess, error) {
	if !r.ops.enter() {
		return nil, errRehObsTReleased
	}
	defer r.ops.exit()
	r.record(true, ctx, cmd)
	if cmd.Path != "/usr/bin/systemd-run" && (!r.acceptRelative || cmd.Path != "systemd-run") {
		r.event("start refused")
		return nil, fmt.Errorf("unexpected program %q", cmd.Path)
	}
	r.event("start")
	if r.startErr != nil {
		r.event("start error returned")
		return nil, r.startErr
	}
	r.mu.Lock()
	w, text := r.childErr, r.childErrText
	r.mu.Unlock()
	if w != nil && text != "" {
		n, err := io.WriteString(w, text)
		r.mu.Lock()
		r.stderrN, r.stderrErr = n, err
		r.mu.Unlock()
		r.event("stderr written")
	}
	return r.client, nil
}

func (r *rehObsTRunner) output(ctx context.Context, cmd launchCommand) ([]byte, error) {
	if !r.ops.enter() {
		return nil, errRehObsTReleased
	}
	defer r.ops.exit()
	defer r.outlive(&r.ops)
	r.record(false, ctx, cmd)
	switch {
	case cmd.Path != "/usr/bin/systemctl":
		return nil, fmt.Errorf("unexpected program %q", cmd.Path)
	case rehObsTIsStop(cmd, r.unit):
		r.event("stop")
		r.mu.Lock()
		if r.teardown == nil {
			r.teardown = ctx
		}
		r.mu.Unlock()
		err := r.stopErr
		switch r.stopMode {
		case "expire":
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-r.release:
				err = errRehObsTReleased
			}
		case "ignore":
		default:
			r.client.end(errors.New("signal: terminated"))
		}
		r.mu.Lock()
		r.stopResult = err
		r.mu.Unlock()
		return nil, err
	case rehObsTIsShow(cmd, "ActiveState", r.unit):
		r.mu.Lock()
		stopped := r.teardown != nil
		n := r.queries
		r.queries++
		r.mu.Unlock()
		if !stopped {
			r.event("query before stop")
			return nil, errors.New("a teardown query before any stop")
		}
		r.event("query")
		if r.released() {
			return []byte("inactive\n"), nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		answer := "inactive\n"
		if len(r.answers) > 0 {
			answer = r.answers[min(n, len(r.answers)-1)]
		}
		if answer == "hold" {
			select {
			case <-ctx.Done():
			case <-r.release:
				return []byte("inactive\n"), nil
			}
			if r.queryErr != nil {
				return nil, r.queryErr
			}
			return []byte("active\n"), nil
		}
		if r.queryErr != nil {
			return nil, r.queryErr
		}
		return []byte(answer), nil
	case rehObsTIsShow(cmd, "ControlGroup", r.unit):
		r.event("query ControlGroup")
		if r.cgEntered != nil {
			r.cgOnce.Do(func() { close(r.cgEntered) })
		}
		if r.cgGate != nil {
			select {
			case <-r.cgGate:
			case <-r.release:
				return nil, errRehObsTReleased
			}
		}
		if r.cgroupErr != nil {
			r.event("query ControlGroup failed")
			return nil, r.cgroupErr
		}
		r.event("query ControlGroup answered")
		return []byte(r.cgroup), nil
	}
	return nil, fmt.Errorf("unexpected systemctl arguments %q", cmd.Args)
}

// kill records the kill with the state of the stop's context at that moment and ends the client.
func (p *rehObsTProcess) kill() error {
	r := p.runner
	if !r.ops.enter() {
		return errRehObsTReleased
	}
	defer r.ops.exit()
	r.mu.Lock()
	r.kills++
	if r.teardown != nil {
		r.killCtxErr = r.teardown.Err()
	}
	r.mu.Unlock()
	p.event("kill")
	p.end(errors.New("signal: killed"))
	return nil
}

// rehObsTSetLaunch makes runConfinedUnit start its unit through r for the row's duration and records the writer the
// observer hands for the client's standard error.
func rehObsTSetLaunch(t *testing.T, r *rehObsTRunner) {
	t.Helper()
	rehObsTInstall(t, "observerLaunch")
	old := observerLaunch
	observerLaunch = func(stderr io.Writer) launchRunner {
		r.mu.Lock()
		r.childErr = stderr
		r.mu.Unlock()
		return r
	}
	rehObsTRestore(t, "observerLaunch", func() { observerLaunch = old })
}

// rehObsTSystemctl reports whether cmd is exactly one systemctl command of the observer: the program
// /usr/bin/systemctl with an empty environment and no credential, verb at index zero, then exactly the options as a
// multiset (each with its count, in any order), then the delimiter "--" (required: exactly one, right before the
// operand; optional: at most that one), and exactly unit as the one operand at the end. No other "--" may appear.
func rehObsTSystemctl(cmd launchCommand, verb string, options []string, delimiter, unit string) bool {
	if cmd.Path != "/usr/bin/systemctl" || cmd.Env == nil || len(cmd.Env) != 0 || cmd.SetCredential || cmd.UID != 0 || cmd.GID != 0 {
		return false
	}
	args := cmd.Args
	if len(args) < 2 || args[0] != verb || args[len(args)-1] != unit {
		return false
	}
	middle := args[1 : len(args)-1]
	switch n := len(middle); {
	case n > 0 && middle[n-1] == "--":
		middle = middle[:n-1]
	case delimiter == "required":
		return false
	}
	if slices.Contains(middle, "--") {
		return false
	}
	return slices.Equal(slices.Sorted(slices.Values(middle)), slices.Sorted(slices.Values(options)))
}

// rehObsTIsShow reports whether cmd is the contract's systemctl query of exactly one property of exactly unit:
// "show" first, "--property=" with the property and "--value" in any order, then exactly one "--" and unit.
func rehObsTIsShow(cmd launchCommand, property, unit string) bool {
	return rehObsTSystemctl(cmd, "show", []string{"--property=" + property, "--value"}, "required", unit)
}

// rehObsTIsStop reports whether cmd is the contract's systemctl stop of exactly unit: "stop UNIT" or "stop -- UNIT",
// with no option.
func rehObsTIsStop(cmd launchCommand, unit string) bool {
	return rehObsTSystemctl(cmd, "stop", nil, "optional", unit)
}

// rehObsTKinds names each recorded command: start, stop, query (ActiveState) or the ControlGroup query.
func rehObsTKinds(calls []rehObsTRunCall, unit string) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		switch {
		case c.Start:
			out = append(out, "start")
		case rehObsTIsStop(c.Cmd, unit):
			out = append(out, "stop")
		case rehObsTIsShow(c.Cmd, "ActiveState", unit):
			out = append(out, "query")
		case rehObsTIsShow(c.Cmd, "ControlGroup", unit):
			out = append(out, "query ControlGroup")
		default:
			out = append(out, fmt.Sprintf("other %q %q", c.Cmd.Path, c.Cmd.Args))
		}
	}
	return out
}

// rehObsTTeardownUnconfirmed is the private terminal cause an unconfirmed teardown carries; rows find it
// structurally, never by its text.
type rehObsTTeardownUnconfirmed interface{ TeardownUnconfirmed() bool }

// rehObsTUnconfirmed reports whether err carries the unconfirmed-teardown cause.
func rehObsTUnconfirmed(err error) bool {
	var cause rehObsTTeardownUnconfirmed
	return errors.As(err, &cause) && cause.TeardownUnconfirmed()
}

// rehObsTSupervision runs superviseLaunch with a scripted runner and owns its abort: the runner's release, then one
// bounded join of the supervisor and of every drain, client wait, runner call and feeder that began, also those that
// outlive the supervisor's return.
type rehObsTSupervision struct {
	r       *rehObsTRunner
	done    chan struct{}
	err     error
	drained atomic.Bool
	// atReturn holds whether the drain and the client's wait had returned when superviseLaunch returned.
	atReturn struct{ Drained, Waited bool }
	abort    func() rehObsTJoin
}

// rehObsTSupervise starts superviseLaunch(ctx, r, id, launch, cleanup, drain) on its own goroutine with the abort
// registered at cleanup before it starts.
func rehObsTSupervise(t *testing.T, ctx context.Context, r *rehObsTRunner, id launchIdentity, launch launchCommand, cleanup time.Duration, drain func(io.Reader) error) *rehObsTSupervision {
	t.Helper()
	s := &rehObsTSupervision{r: r, done: make(chan struct{})}
	s.abort = rehObsTRunnerAbort(t, r, s.done)
	t.Cleanup(func() {
		if diff := gocmp.Diff(rehObsTJoin{Joined: true}, s.abort()); diff != "" {
			t.Errorf("the launch fixture's abort left work running (-want +got):\n%s", diff)
		}
	})
	tracked := r.drainWith(drain, func() { s.drained.Store(true) })
	go func() {
		defer close(s.done)
		err := superviseLaunch(ctx, r, id, launch, cleanup, tracked)
		s.atReturn.Drained, s.atReturn.Waited = s.drained.Load(), r.client.waited.Load()
		s.err = err
	}()
	return s
}

// rehObsTRunnerAbort returns the one owned abort of a launch fixture: it releases every scripted state of r, then
// seals r's feeders, ops, waits and drains and joins, within one bound, the goroutine that closes done and every
// one of them that began.
func rehObsTRunnerAbort(t *testing.T, r *rehObsTRunner, done <-chan struct{}) func() rehObsTJoin {
	return sync.OnceValue(func() rehObsTJoin {
		r.releaseAll()
		j := rehObsTJoin{Joined: rehObsTWaitAll(done, r.feeders.seal(), r.ops.seal(), r.waits.seal(), r.drains.seal())}
		j.InHandler = r.ops.running() + r.waits.running() + r.drains.running() + r.feeders.running()
		if !j.Joined {
			rehObsTLeak(t)
		}
		return j
	})
}

// wait returns superviseLaunch's result, or fails t when it does not return within bound.
func (s *rehObsTSupervision) wait(t *testing.T, bound time.Duration) error {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-s.done:
		return s.err
	case <-timer.C:
		t.Fatalf("superviseLaunch did not return within %v", bound)
		return nil
	}
}

// returned reports whether superviseLaunch has returned.
func (s *rehObsTSupervision) returned() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func TestSuperviseLaunch(t *testing.T) {
	id := launchIdentity{Unit: "mg-rehearsal-7-2.service", Account: "runner", UID: 1001, GID: 1001}
	// The launch command handed to superviseLaunch and, independently, the command its start must carry.
	launchArgs := func() []string { return []string{"--unit=mg-rehearsal-7-2", "--wait", "--pipe"} }
	wantStart := launchCommand{Path: "/usr/bin/systemd-run", Args: []string{"--unit=mg-rehearsal-7-2", "--wait", "--pipe"}, Env: []string{}}
	const cleanup = time.Minute
	readLine := func(r io.Reader) error {
		b := make([]byte, len("partial\n"))
		_, err := io.ReadFull(r, b)
		return err
	}
	type drainKind int
	const (
		drainAll drainKind = iota
		drainCancel
		drainFail
	)
	type want struct {
		Calls       []string
		Class       string
		Unconfirmed bool
		Kills       int
	}
	tests := map[string]struct {
		script func(r *rehObsTRunner)
		// feed writes the client's first line and may end it.
		exit  error
		ends  bool
		drain drainKind
		want  want
		// expiredQuery marks the row whose stop used up the teardown deadline: its query runs under that same,
		// expired context. Every other teardown command runs under the live one.
		expiredQuery bool
		// stopExpired marks the row whose stop got no answer before its deadline.
		stopExpired bool
	}{
		"success: a client that exits zero after a drained stream returns nil and nothing is stopped": {
			ends: true, drain: drainAll,
			want: want{Calls: []string{"start"}},
		},
		"error: cancellation stops exactly the launched unit and one inactive answer confirms its teardown": {
			drain: drainCancel,
			want:  want{Calls: []string{"start", "stop", "query"}, Class: "unit"},
		},
		"error: a drain failure stops exactly the launched unit and one inactive answer confirms its teardown": {
			drain: drainFail,
			want:  want{Calls: []string{"start", "stop", "query"}, Class: "unit"},
		},
		"error: a nonzero client exit stops the unit and one inactive answer confirms its teardown": {
			ends: true, exit: errors.New("exit status 1"), drain: drainAll,
			want: want{Calls: []string{"start", "stop", "query"}, Class: "unit"},
		},
		"error: a teardown that answers active, then deactivating, then inactive is confirmed by exactly three queries": {
			script: func(r *rehObsTRunner) { r.answers = []string{"active\n", "deactivating\n", "inactive\n"} },
			drain:  drainCancel,
			want:   want{Calls: []string{"start", "stop", "query", "query", "query"}, Class: "unit"},
		},
		"error: a teardown that answers failed is confirmed by that one query": {
			script: func(r *rehObsTRunner) { r.answers = []string{"failed\n"} },
			drain:  drainCancel,
			want:   want{Calls: []string{"start", "stop", "query"}, Class: "unit"},
		},
		"error: a teardown query held live through its deadline is unconfirmed": {
			script: func(r *rehObsTRunner) { r.answers = []string{"hold"} },
			drain:  drainCancel,
			want:   want{Calls: []string{"start", "stop", "query"}, Class: "unit", Unconfirmed: true},
		},
		"error: a teardown query that fails at its deadline with a path is unconfirmed": {
			script: func(r *rehObsTRunner) {
				r.answers = []string{"hold"}
				r.queryErr = errors.New("Failed to connect to bus: /run/mg/secret")
			},
			drain: drainCancel,
			want:  want{Calls: []string{"start", "stop", "query"}, Class: "unit", Unconfirmed: true},
		},
		"error: a stop that fails is still followed by a live inactive answer and the teardown stays unconfirmed": {
			script: func(r *rehObsTRunner) {
				r.stopErr = errors.New("Job for mg-rehearsal-7-2.service failed: /run/mg/secret")
			},
			drain: drainCancel,
			want:  want{Calls: []string{"start", "stop", "query"}, Class: "unit", Unconfirmed: true},
		},
		"error: a stop with no answer before its deadline is unconfirmed, its query sees the same expired context and the client is killed": {
			script: func(r *rehObsTRunner) { r.stopMode = "expire" },
			drain:  drainCancel, expiredQuery: true, stopExpired: true,
			want: want{Calls: []string{"start", "stop", "query"}, Class: "unit", Unconfirmed: true, Kills: 1},
		},
		"error: a client that outlives a confirmed stop gets a live terminal query and one kill after the deadline": {
			script: func(r *rehObsTRunner) { r.stopMode = "ignore" },
			drain:  drainCancel,
			want:   want{Calls: []string{"start", "stop", "query"}, Class: "unit", Kills: 1},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRehObsTRunner(id.Unit)
				if tt.script != nil {
					tt.script(r)
				}
				runCtx, cancel := context.WithCancel(t.Context())
				defer cancel()
				r.feed(func() {
					_, _ = r.client.w.Write([]byte("partial\n"))
					if tt.ends {
						r.client.end(tt.exit)
					}
				})
				drain := map[drainKind]func(io.Reader) error{
					drainAll: func(rd io.Reader) error {
						data, err := io.ReadAll(rd)
						if err == nil && string(data) != "partial\n" {
							err = fmt.Errorf("drained %q", data)
						}
						return err
					},
					drainCancel: func(rd io.Reader) error {
						if err := readLine(rd); err != nil {
							return err
						}
						cancel()
						_, _ = io.Copy(io.Discard, rd)
						return nil
					},
					drainFail: func(rd io.Reader) error {
						if err := readLine(rd); err != nil {
							return err
						}
						return errors.New("test2json record is not JSON")
					},
				}[tt.drain]
				launch := launchCommand{Path: "/usr/bin/systemd-run", Args: launchArgs(), Env: []string{}}
				// The watchdog releases every scripted state if a body stops making progress; it is a failure, never
				// a result.
				watchdog := time.AfterFunc(cleanup+rehObsTBound, r.releaseAll)
				defer watchdog.Stop()
				s := rehObsTSupervise(t, runCtx, r, id, launch, cleanup, drain)
				err := s.wait(t, cleanup+2*rehObsTBound)
				calls := r.calls()
				rehObsTCheckTeardown(t, rehObsTTeardownCheck{
					r: r, s: s, err: err, calls: calls, runCtx: runCtx, cleanup: cleanup, launch: launch, wantStart: wantStart,
					wantLaunchArgs: launchArgs(), expiredQuery: tt.expiredQuery, stopExpired: tt.stopExpired,
				})
				r.mu.Lock()
				kills := r.kills
				r.mu.Unlock()
				got := want{Calls: rehObsTKinds(calls, id.Unit), Class: rehObsTClass(err), Unconfirmed: rehObsTUnconfirmed(err), Kills: kills}
				if diff := gocmp.Diff(tt.want, got); diff != "" {
					t.Errorf("supervision outcome mismatch (-want +got):\n%s\nerror: %v\nlog: %q", diff, err, r.eventLog())
				}
			})
		})
	}

	// The barrier rows hold the drain and the client's wait after the teardown was confirmed and release them one at
	// a time; quiescence of the bubble, not a wall-clock window, shows that superviseLaunch has not returned.
	barrier := map[string]struct {
		drainFirst bool
	}{
		"error: cancellation does not return before its drain and its wait returned, with the drain released first": {drainFirst: true},
		"error: cancellation does not return before its drain and its wait returned, with the wait released first":  {drainFirst: false},
	}
	for name, tt := range barrier {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRehObsTRunner(id.Unit)
				r.client.gate = make(chan struct{})
				drainGate := make(chan struct{})
				var drainGateOnce sync.Once
				openDrain := func() { drainGateOnce.Do(func() { close(drainGate) }) }
				defer openDrain()
				runCtx, cancel := context.WithCancel(t.Context())
				defer cancel()
				r.feed(func() { _, _ = r.client.w.Write([]byte("partial\n")) })
				watchdog := time.AfterFunc(cleanup+rehObsTBound, func() {
					openDrain()
					r.releaseAll()
				})
				defer watchdog.Stop()
				launch := launchCommand{Path: "/usr/bin/systemd-run", Args: launchArgs(), Env: []string{}}
				var held atomic.Bool
				s := rehObsTSupervise(t, runCtx, r, id, launch, cleanup, func(rd io.Reader) error {
					if err := readLine(rd); err != nil {
						return err
					}
					cancel()
					_, _ = io.Copy(io.Discard, rd)
					held.Store(true)
					<-drainGate
					return nil
				})
				synctest.Wait()
				type state struct {
					Calls             []string
					DrainHeld         bool
					WaitHeld          bool
					Returned          bool
					DrainAck, WaitAck bool
				}
				look := func() state {
					log := r.eventLog()
					return state{
						Calls: rehObsTKinds(r.calls(), id.Unit), DrainHeld: held.Load(), WaitHeld: slices.Contains(log, "wait entered"),
						Returned: s.returned(), DrainAck: slices.Contains(log, "drain returned"), WaitAck: slices.Contains(log, "wait returned"),
					}
				}
				confirmed := []string{"start", "stop", "query"}
				if diff := gocmp.Diff(state{Calls: confirmed, DrainHeld: true, WaitHeld: true}, look()); diff != "" {
					t.Fatalf("before any release (-want +got):\n%s", diff)
				}
				first, second := openDrain, r.client.openGate
				wantFirst := state{Calls: confirmed, DrainHeld: true, WaitHeld: true, DrainAck: true}
				if !tt.drainFirst {
					first, second = r.client.openGate, openDrain
					wantFirst = state{Calls: confirmed, DrainHeld: true, WaitHeld: true, WaitAck: true}
				}
				first()
				synctest.Wait()
				if diff := gocmp.Diff(wantFirst, look()); diff != "" {
					t.Fatalf("after the first release superviseLaunch must still wait (-want +got):\n%s", diff)
				}
				second()
				synctest.Wait()
				if diff := gocmp.Diff(state{Calls: confirmed, DrainHeld: true, WaitHeld: true, Returned: true, DrainAck: true, WaitAck: true}, look()); diff != "" {
					t.Fatalf("after both releases (-want +got):\n%s", diff)
				}
				err := s.wait(t, rehObsTBound)
				if diff := gocmp.Diff(struct{ Drained, Waited bool }{true, true}, s.atReturn); diff != "" {
					t.Errorf("superviseLaunch returned before both acknowledgments (-want +got):\n%s", diff)
				}
				type result struct {
					Class       string
					Unconfirmed bool
				}
				if diff := gocmp.Diff(result{Class: "unit"}, result{Class: rehObsTClass(err), Unconfirmed: rehObsTUnconfirmed(err)}); diff != "" {
					t.Errorf("supervisor result mismatch (-want +got):\n%s\nerror: %v", diff, err)
				}
			})
		})
	}
}

// rehObsTTeardownCheck is the input of the checks every supervision row shares.
type rehObsTTeardownCheck struct {
	r                         *rehObsTRunner
	s                         *rehObsTSupervision
	err                       error
	calls                     []rehObsTRunCall
	runCtx                    context.Context
	cleanup                   time.Duration
	launch, wantStart         launchCommand
	wantLaunchArgs            []string
	expiredQuery, stopExpired bool
}

// rehObsTCheckTeardown checks what every supervision row requires: the start of exactly the independently written
// launch command, an input left unchanged, both acknowledgments before the return, and for a teardown one fresh
// context instance, live at the stop with one deadline within cleanup and distinct from the run's, shared by every
// teardown command, with the expiry and the kill where the row scripts them.
func rehObsTCheckTeardown(t *testing.T, c rehObsTTeardownCheck) {
	t.Helper()
	if len(c.calls) == 0 || !c.calls[0].Start {
		t.Fatalf("first runner call = %+v, want the start of the launch command", c.calls)
	}
	if diff := gocmp.Diff(c.wantStart, c.calls[0].Cmd); diff != "" {
		t.Errorf("started command mismatch (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(c.wantLaunchArgs, c.launch.Args); diff != "" {
		t.Errorf("superviseLaunch changed its input command's arguments (-want +got):\n%s", diff)
	}
	if diff := gocmp.Diff(struct{ Drained, Waited bool }{true, true}, c.s.atReturn); diff != "" {
		t.Errorf("superviseLaunch returned before its drain and the client's wait returned (-want +got):\n%s", diff)
	}
	if len(c.calls) < 2 {
		return
	}
	stop := c.calls[1]
	if stop.Ctx == c.runCtx {
		t.Errorf("the stop ran under the run's own context")
	}
	if stop.CtxErr != nil {
		t.Errorf("the stop ran under a context that was already done: %v", stop.CtxErr)
	}
	if left := stop.Deadline.Sub(stop.At); stop.Deadline.IsZero() || left <= 0 || left > c.cleanup {
		t.Errorf("the stop ran with deadline %v at %v, want one within %v after the stop", stop.Deadline, stop.At, c.cleanup)
	}
	for i, call := range c.calls[2:] {
		if call.Ctx != stop.Ctx {
			t.Errorf("teardown command %d ran under another context than the stop", i+2)
		}
		switch {
		case c.expiredQuery && !errors.Is(call.CtxErr, context.DeadlineExceeded):
			t.Errorf("teardown command %d after the expired stop ran under a context in state %v, want the expired one", i+2, call.CtxErr)
		case !c.expiredQuery && call.CtxErr != nil:
			t.Errorf("teardown command %d ran under a context that was already done: %v", i+2, call.CtxErr)
		}
	}
	c.r.mu.Lock()
	stopResult, kills, killCtxErr := c.r.stopResult, c.r.kills, c.r.killCtxErr
	c.r.mu.Unlock()
	if c.stopExpired && !errors.Is(stopResult, context.DeadlineExceeded) {
		t.Errorf("the stop returned %v, want its own deadline", stopResult)
	}
	if kills > 0 && !errors.Is(killCtxErr, context.DeadlineExceeded) {
		t.Errorf("the client was killed while the teardown context was in state %v, want after its deadline", killCtxErr)
	}
	if log := c.r.eventLog(); kills > 0 && slices.Index(log, "kill") < slices.Index(log, "query") {
		t.Errorf("the client was killed before the teardown query: %q", log)
	}
}

func TestUnitControlGroup(t *testing.T) {
	id := launchIdentity{Unit: "mg-rehearsal-7-2.service", Account: "runner", UID: 1001, GID: 1001}
	tests := map[string]struct {
		answer string
		want   string
	}{
		"success: the reported control group of the exact unit is returned": {
			answer: "/system.slice/mg-rehearsal-7-2.service\n",
			want:   "/system.slice/mg-rehearsal-7-2.service",
		},
		"success: a control group below a parent other than system.slice is returned as reported": {
			answer: "/runner.slice/rehearsal-7.slice/mg-rehearsal-7-2.service\n",
			want:   "/runner.slice/rehearsal-7.slice/mg-rehearsal-7-2.service",
		},
		"error: an empty answer for a unit that is not running is refused": {answer: "\n"},
		"error: another unit's control group is refused":                   {answer: "/system.slice/mg-rehearsal-7-3.service\n"},
		"error: a scope with the unit's base name is refused":              {answer: "/system.slice/mg-rehearsal-7-2.scope\n"},
		"error: a path below the unit is refused":                          {answer: "/system.slice/mg-rehearsal-7-2.service/payload\n"},
		"error: two lines are refused":                                     {answer: "/system.slice/mg-rehearsal-7-2.service\n/x\n"},
		"error: a relative path is refused":                                {answer: "system.slice/mg-rehearsal-7-2.service\n"},
		"error: an unterminated answer is refused":                         {answer: "/system.slice/mg-rehearsal-7-2.service"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := newRehObsTRunner(id.Unit)
			r.cgroup = tt.answer
			got, err := unitControlGroup(t.Context(), r, id)
			// The whole call log: exactly one query, of the unit's control group with its verb first and exactly one
			// "--" before the unit, and nothing else.
			if calls := r.calls(); len(calls) != 1 || calls[0].Start || !rehObsTIsShow(calls[0].Cmd, "ControlGroup", id.Unit) {
				t.Fatalf("runner calls = %+v, want exactly one control group query of %s", calls, id.Unit)
			}
			if tt.want == "" {
				rehObsTRefused(t, err, "unit")
				return
			}
			if err != nil {
				t.Fatalf("unitControlGroup: %v", err)
			}
			if got != tt.want {
				t.Fatalf("control group = %q, want %q", got, tt.want)
			}
		})
	}
}

// rehObsTFailingReader returns data and then a read error.
type rehObsTFailingReader struct{ data *bytes.Reader }

func (r rehObsTFailingReader) Read(p []byte) (int, error) {
	if r.data.Len() == 0 {
		return 0, errors.New("injected pipe read failure")
	}
	return r.data.Read(p)
}

func TestProjectTest2JSON(t *testing.T) {
	const (
		run    = `{"Action":"run","Package":"p","Test":"TestMigrationRehearsal"}` + "\n"
		output = `{"Action":"output","Package":"p","Test":"TestMigrationRehearsal","Output":"secret-child-output /stage/x\n"}` + "\n"
		pass   = `{"Action":"pass","Package":"p","Test":"TestMigrationRehearsal"}` + "\n"
		pkg    = `{"Action":"pass","Package":"p"}` + "\n"
	)
	stream := run + output + pass + pkg
	filtered := `{"action":"run","package":"p","test":"TestMigrationRehearsal"}` + "\n" +
		`{"action":"pass","package":"p","test":"TestMigrationRehearsal"}` + "\n" +
		`{"action":"pass","package":"p","test":null}` + "\n"
	digest := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return hex.EncodeToString(sum[:])
	}
	complete := test2jsonProjection{Raw: digest(stream), Filtered: digest(filtered), Bytes: []byte(filtered), Rows: 3}
	generous := streamLimits{MaxRecord: 1 << 10, MaxTotal: 1 << 20, MaxRows: 64}
	tests := map[string]struct {
		input  io.Reader
		limits streamLimits
		want   *test2jsonProjection
	}{
		"success: a complete stream projects its run and pass rows": {
			input: strings.NewReader(stream), limits: generous, want: &complete,
		},
		"success: a stream of exactly the total limit ending in LF is complete": {
			input:  strings.NewReader(stream),
			limits: streamLimits{MaxRecord: 1 << 10, MaxTotal: int64(len(stream)), MaxRows: 64},
			want:   &complete,
		},
		"success: a record of exactly the record limit is read": {
			input:  strings.NewReader(stream),
			limits: streamLimits{MaxRecord: len(output), MaxTotal: 1 << 20, MaxRows: 64},
			want:   &complete,
		},
		"error: a record past the total limit is refused, not read as the end": {
			input:  strings.NewReader(stream + pkg),
			limits: streamLimits{MaxRecord: 1 << 10, MaxTotal: int64(len(stream)), MaxRows: 64},
		},
		"error: an unterminated final record is refused": {
			input: strings.NewReader(strings.TrimSuffix(stream, "\n")), limits: generous,
		},
		"error: a record one byte over the record limit is refused": {
			input:  strings.NewReader(stream),
			limits: streamLimits{MaxRecord: len(output) - 1, MaxTotal: 1 << 20, MaxRows: 64},
		},
		"error: more rows than the row limit are refused": {
			input:  strings.NewReader(stream),
			limits: streamLimits{MaxRecord: 1 << 10, MaxTotal: 1 << 20, MaxRows: 2},
		},
		"success: fail and skip events are projected": {
			input:  strings.NewReader(`{"Action":"skip","Package":"p","Test":"TestA"}` + "\n" + `{"Action":"fail","Package":"p"}` + "\n"),
			limits: generous,
			want: &test2jsonProjection{
				Raw:      digest(`{"Action":"skip","Package":"p","Test":"TestA"}` + "\n" + `{"Action":"fail","Package":"p"}` + "\n"),
				Filtered: digest(`{"action":"skip","package":"p","test":"TestA"}` + "\n" + `{"action":"fail","package":"p","test":null}` + "\n"),
				Bytes:    []byte(`{"action":"skip","package":"p","test":"TestA"}` + "\n" + `{"action":"fail","package":"p","test":null}` + "\n"),
				Rows:     2,
			},
		},
		"error: an event whose Action is not a string is refused": {
			input: strings.NewReader(run + `{"Action":1,"Package":"p"}` + "\n"), limits: generous,
		},
		"error: an event without an Action is refused": {
			input: strings.NewReader(run + `{"Package":"p","Test":"TestA"}` + "\n"), limits: generous,
		},
		"error: an event with a null Action is refused": {
			input: strings.NewReader(run + `{"Action":null,"Package":"p"}` + "\n"), limits: generous,
		},
		"error: an event without a Package is refused": {
			input: strings.NewReader(run + `{"Action":"pass","Test":"TestA"}` + "\n"), limits: generous,
		},
		"error: an event with a null Package is refused": {
			input: strings.NewReader(run + `{"Action":"pass","Package":null}` + "\n"), limits: generous,
		},
		"error: a record that is not JSON is refused": {
			input: strings.NewReader(run + "not json\n"), limits: generous,
		},
		"error: a read failure is refused": {
			input: rehObsTFailingReader{data: bytes.NewReader([]byte(run))}, limits: generous,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := projectTest2JSON(tt.input, tt.limits)
			if tt.want == nil {
				rehObsTRefused(t, err, "stream")
				return
			}
			if err != nil {
				t.Fatalf("projectTest2JSON: %v", err)
			}
			if diff := gocmp.Diff(*tt.want, got); diff != "" {
				t.Fatalf("projection mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRunObserveRefusalLine(t *testing.T) {
	root := rehEvTRoot(t)
	args := func(unit string) []string {
		return []string{
			"--obs", filepath.Join(root, "missing-observation-marker"),
			"--evidence", filepath.Join(root, "evidence"),
			"--revision", rehEvTRevision,
			"--stage", filepath.Join(root, "stage"),
			"--upload", filepath.Join(root, "upload"),
			"--unit", unit,
			"--service-uid", "1001",
			"--service-gid", "1001",
			"--service-user", "runner",
			"--go-bin", "/usr/bin/go",
			"--node-bin", "/usr/bin/node",
		}
	}
	tests := map[string]struct {
		args       []string
		wantStatus int
		wantLine   string
	}{
		"error: a scope unit is a launch refusal with the fixed launch line": {
			args: args("mg-rehearsal-7-2.scope"), wantStatus: 2, wantLine: "migration-evidence: observe refused: launch\n",
		},
		"error: a missing observation directory is a path refusal that names no path": {
			args: args("mg-rehearsal-7-2"), wantStatus: 1, wantLine: "migration-evidence: observe refused: path\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			status := runObserve(tt.args, &stderr)
			type outcome struct {
				Status int
				Stderr string
			}
			want := outcome{Status: tt.wantStatus, Stderr: tt.wantLine}
			if diff := gocmp.Diff(want, outcome{Status: status, Stderr: stderr.String()}); diff != "" {
				t.Fatalf("observe refusal mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestRunObserveLaunchInput runs the observe command with invalid launch input and an observation directory whose
// parent exists and whose leaf is deliberately absent: invalid launch input wins before any filesystem or child work,
// so the command is refused with the fixed launch line and status, writes nothing else, and starts nothing, not even
// its launch runner. A tree that does not validate the input first stops at the absent observation directory, never
// at the host measurements behind it.
func TestRunObserveLaunchInput(t *testing.T) {
	tests := map[string]struct {
		unit, account string
	}{
		"error: a service account that is not a portable user name starts nothing": {unit: "mg-rehearsal-7-2", account: "Runner"},
		"error: a unit name with a dot starts nothing":                             {unit: "mg.rehearsal-7-2", account: "runner"},
		"error: a service account of thirty-three bytes starts nothing":            {unit: "mg-rehearsal-7-2", account: strings.Repeat("r", 33)},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := rehEvTRoot(t)
			for _, d := range []string{"evidence", "stage", "upload"} {
				rehEvTMkdir(t, filepath.Join(root, d), 0o700)
			}
			obs := filepath.Join(root, "obs")
			if _, err := os.Lstat(obs); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the observation leaf %s must be absent: %v", obs, err)
			}
			r := newRehObsTRunner("mg-rehearsal-7-2.service")
			rehObsTSetLaunch(t, r)
			args := []string{
				"--obs", obs,
				"--evidence", filepath.Join(root, "evidence"),
				"--revision", rehEvTRevision,
				"--stage", filepath.Join(root, "stage"),
				"--upload", filepath.Join(root, "upload"),
				"--unit", tt.unit,
				"--service-uid", "1001",
				"--service-gid", "1001",
				"--service-user", tt.account,
				"--go-bin", "/usr/bin/go",
				"--node-bin", "/usr/bin/node",
			}
			var stdout, stderr bytes.Buffer
			status := runObserveOutput(args, &stdout, &stderr)
			type outcome struct {
				Status         int
				Stdout, Stderr string
				RunnerCalls    int
				RunnerHanded   bool
			}
			r.mu.Lock()
			handed := r.childErr != nil
			r.mu.Unlock()
			got := outcome{Status: status, Stdout: stdout.String(), Stderr: stderr.String(), RunnerCalls: len(r.calls()), RunnerHanded: handed}
			want := outcome{Status: 2, Stderr: "migration-evidence: observe refused: launch\n"}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Fatalf("observe outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTScriptedOut is a client stdout that yields prefix and then fails every read with err, recording that the
// failure was returned.
type rehObsTScriptedOut struct {
	prefix *bytes.Reader
	err    error
	event  func(string)
}

func (s *rehObsTScriptedOut) Read(p []byte) (int, error) {
	if s.prefix.Len() > 0 {
		return s.prefix.Read(p)
	}
	s.event("stdout error returned")
	return 0, s.err
}

// rehObsTEOFOut is a client stdout that records the end of file it returns.
type rehObsTEOFOut struct {
	r     io.Reader
	event func(string)
}

func (e *rehObsTEOFOut) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if errors.Is(err, io.EOF) {
		e.event("stdout end of file")
	}
	return n, err
}

// rehObsTPublicWriter is a public writer handed to the observer. Every Write is fixture work at a sealed boundary: the
// buffer is read only after the seal and the join of every write that began before it, and a write after the seal
// keeps nothing.
type rehObsTPublicWriter struct {
	work rehObsTWork
	mu   sync.Mutex
	buf  bytes.Buffer
}

func (w *rehObsTPublicWriter) Write(p []byte) (int, error) {
	if !w.work.enter() {
		return 0, errRehObsTReleased
	}
	defer w.work.exit()
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

// sealed seals w, joins every write that began before the seal within the bound and returns what was written; ok is
// false, and nothing is returned, when a write was still running.
func (w *rehObsTPublicWriter) sealed() (written string, ok bool) {
	if !rehObsTWaitAll(w.work.seal()) {
		return "", false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String(), true
}

// TestRunConfinedUnitPublicOutput starts the confined unit through runConfinedUnit, the observer's real call site,
// with the scripted launch runner of the row, which accepts either spelling of the systemd-run program here so that
// every tree reaches the injected event. Each row proves that its input was consumed: the path-bearing start error was
// returned by the start, the path-bearing read error was returned by the client's stdout after a legal record, and
// the client's standard error was written in full and its output read to the end of file. None of it ever reaches
// the observer's public writers, which are read only after the launch fixture's joins, after the bubble is quiescent
// (every goroutine of the row, the drain's included, has returned or waits durably) and after the seal and the join of
// every write to them.
func TestRunConfinedUnitPublicOutput(t *testing.T) {
	const (
		secret = "/run/mg/secret/payload"
		run    = `{"Action":"run","Package":"p","Test":"TestMigrationRehearsal"}` + "\n"
		output = `{"Action":"output","Package":"p","Test":"TestMigrationRehearsal","Output":"child output ` + secret + `\n"}` + "\n"
		pass   = `{"Action":"pass","Package":"p","Test":"TestMigrationRehearsal"}` + "\n"
		stderr = "systemd-run: child stderr " + secret + "\n"
	)
	type outcome struct {
		Class          string
		Stdout, Stderr string
		Starts         int
		Consumed       bool
		StderrN        int
		StderrErr      error
	}
	tests := map[string]struct {
		setup func(r *rehObsTRunner)
		// consumed is the event that proves the row's input was consumed.
		consumed string
		want     outcome
	}{
		"error: a start failure that names a path is a unit refusal and writes nothing public": {
			setup:    func(r *rehObsTRunner) { r.startErr = errors.New("fork/exec " + secret + ": permission denied") },
			consumed: "start error returned",
			want:     outcome{Class: "unit", Starts: 1, Consumed: true},
		},
		"error: a drain failure that names a path is a unit refusal and writes nothing public": {
			setup: func(r *rehObsTRunner) {
				r.client.out = &rehObsTScriptedOut{prefix: bytes.NewReader([]byte(run)), err: errors.New("read " + secret + ": input/output error"), event: r.event}
			},
			consumed: "stdout error returned",
			want:     outcome{Class: "unit", Starts: 1, Consumed: true},
		},
		"success: the client's standard error and the test output never reach the public writers": {
			setup: func(r *rehObsTRunner) {
				r.childErrText = stderr
				r.client.out = &rehObsTEOFOut{r: r.client.r, event: r.event}
				r.feed(func() {
					_, _ = r.client.w.Write([]byte(run + output + pass))
					r.client.end(nil)
				})
			},
			consumed: "stdout end of file",
			want:     outcome{Starts: 1, Consumed: true, StderrN: len(stderr)},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv("GITHUB_WORKSPACE", "/home/runner/work/gateway/gateway")
			t.Setenv("PATH", "/usr/bin:/bin")
			root := rehEvTRoot(t)
			synctest.Test(t, func(t *testing.T) {
				r := newRehObsTRunner("mg-rehearsal-7-2.service")
				r.acceptRelative = true
				r.cgroup = "/system.slice/mg-rehearsal-7-2.service\n"
				rehObsTSetLaunch(t, r)
				tt.setup(r)
				cfg := observeConfig{
					obsDir: filepath.Join(root, "obs"), evidenceDir: filepath.Join(root, "ev"), revision: rehEvTRevision,
					stageDir: filepath.Join(root, "stage"), uploadDir: filepath.Join(root, "up"), unit: "mg-rehearsal-7-2",
					serviceUID: 1001, serviceGID: 1001, serviceUser: "runner", goBin: "/opt/go/bin/go", nodeBin: "/opt/node/bin/node",
				}
				obs := newHostObserver(cfg, privateOriginal{}, "mg-rehearsal-7-2.service", -1, -1, -1, -1)
				var stdout, stderr rehObsTPublicWriter
				done := make(chan struct{})
				var err error
				abort := rehObsTRunnerAbort(t, r, done)
				t.Cleanup(func() {
					if diff := gocmp.Diff(rehObsTJoin{Joined: true}, abort()); diff != "" {
						t.Errorf("the launch fixture's abort left work running (-want +got):\n%s", diff)
					}
				})
				go func() {
					defer close(done)
					_, _, _, _, err = obs.runConfinedUnit(t.Context(), filepath.Join(root, "stage", "observer.sock"), &stdout, &stderr)
				}()
				if !rehObsTWaitBound(done) {
					t.Errorf("runConfinedUnit did not return within %v of its bubble's clock\nlog: %q", rehObsTBound, r.eventLog())
				}
				// The public writers are read only after the launch fixture's joins, the bubble's quiescence and their own
				// seal and join.
				if diff := gocmp.Diff(rehObsTJoin{Joined: true}, abort()); diff != "" {
					t.Fatalf("runConfinedUnit and the launch fixture did not finish (-want +got):\n%s\nlog: %q", diff, r.eventLog())
				}
				synctest.Wait()
				pubOut, okOut := stdout.sealed()
				pubErr, okErr := stderr.sealed()
				if !okOut || !okErr {
					t.Fatalf("a write to a public writer was still running %v after its seal\nlog: %q", rehObsTBound, r.eventLog())
				}
				r.mu.Lock()
				n, werr := r.stderrN, r.stderrErr
				r.mu.Unlock()
				starts := 0
				for _, c := range r.calls() {
					if c.Start {
						starts++
					}
				}
				got := outcome{
					Class: rehObsTClass(err), Stdout: pubOut, Stderr: pubErr, Starts: starts,
					Consumed: slices.Contains(r.eventLog(), tt.consumed), StderrN: n, StderrErr: werr,
				}
				if diff := gocmp.Diff(tt.want, got, gocmp.Comparer(func(a, b error) bool { return errors.Is(a, b) })); diff != "" {
					t.Fatalf("public outcome mismatch (-want +got):\n%s\nerror: %v\nlog: %q", diff, err, r.eventLog())
				}
			})
		})
	}
}

// rehObsTLaunchView is the command runConfinedUnit started, in the partitions the contract fixes: the program, its
// environment and credential; the outer options as a sorted multiset; the inner program "/usr/bin/env -i"; the inner
// assignments as a sorted multiset; and the ordered test2json argv. The working directory option and the PATH
// assignment keep only their names, so their values are not compared, but their count and their partition are.
type rehObsTLaunchView struct {
	Path          string
	EnvNil        bool
	Env           []string
	SetCredential bool
	UID, GID      uint32
	Options       []string
	Inner         []string
	Assignments   []string
	Program       []string
}

// rehObsTViewLaunch partitions cmd: the outer options end at the first "/usr/bin/env", the assignments at the first
// goBin after its "-i". A command without that boundary has empty inner partitions.
func rehObsTViewLaunch(cmd launchCommand, goBin string) rehObsTLaunchView {
	v := rehObsTLaunchView{Path: cmd.Path, EnvNil: cmd.Env == nil, Env: cmd.Env, SetCredential: cmd.SetCredential, UID: cmd.UID, GID: cmd.GID}
	envAt := slices.Index(cmd.Args, "/usr/bin/env")
	if envAt < 0 {
		v.Options = slices.Sorted(slices.Values(cmd.Args))
		return v
	}
	goAt := -1
	if envAt+2 <= len(cmd.Args) {
		if i := slices.Index(cmd.Args[envAt+2:], goBin); i >= 0 {
			goAt = envAt + 2 + i
		}
	}
	unpin := func(part []string, prefix string) []string {
		out := make([]string, 0, len(part))
		for _, a := range part {
			if strings.HasPrefix(a, prefix) {
				a = prefix
			}
			out = append(out, a)
		}
		return slices.Sorted(slices.Values(out))
	}
	v.Options = unpin(cmd.Args[:envAt], "--working-directory=")
	if goAt < 0 {
		v.Inner = cmd.Args[envAt:]
		return v
	}
	v.Inner = cmd.Args[envAt : envAt+2]
	v.Assignments = unpin(cmd.Args[envAt+2:goAt], "PATH=")
	v.Program = cmd.Args[goAt:]
	return v
}

// TestRunConfinedUnitLaunchCommand compares the command runConfinedUnit asks its launch runner to start, at that real
// call site, with the launch command of its configuration, written independently, partition by partition. The values
// of the working directory option and of the PATH assignment are not compared: the contract names no source for them
// at this call site. Each must still appear exactly once and in its own partition.
func TestRunConfinedUnitLaunchCommand(t *testing.T) {
	tests := map[string]struct {
		want rehObsTLaunchView
	}{
		"success: the started command is systemd-run with the complete options, assignments and test program": {
			want: rehObsTLaunchView{
				Path: "/usr/bin/systemd-run", Env: []string{},
				Options: slices.Sorted(slices.Values([]string{
					"--unit=mg-rehearsal-7-2.service", "--wait", "--pipe", "--collect", "--property=User=runner",
					"--property=NoNewPrivileges=yes", "--property=PrivateNetwork=yes", "--property=KillMode=control-group",
					"--property=UMask=0077", "--property=ProtectSystem=strict",
					"--property=ReadWritePaths=/srv/mg/stage /srv/mg/ev", "--property=InaccessiblePaths=/srv/mg/obs /srv/mg/up",
					"--property=RuntimeMaxSec=2700", "--working-directory=",
				})),
				Inner: []string{"/usr/bin/env", "-i"},
				Assignments: slices.Sorted(slices.Values([]string{
					"GOTOOLCHAIN=local", "HOME=/srv/mg/stage/home", "PATH=", "REHEARSAL_EVIDENCE=/srv/mg/ev", "REHEARSAL_NODE=/opt/node/bin/node",
					"REHEARSAL_OBSERVER_SOCK=/srv/mg/stage/observer.sock", "REHEARSAL_STAGE=/srv/mg/stage",
					"REHEARSAL_UNIT=mg-rehearsal-7-2.service", "TMPDIR=/srv/mg/stage/tmp", "XDG_CACHE_HOME=/srv/mg/stage/cache",
					"XDG_CONFIG_HOME=/srv/mg/stage/config",
				})),
				Program: []string{
					"/opt/go/bin/go", "tool", "test2json", "-p", "github.com/zchee/claude-code-model-gateway/internal/migrate",
					"/srv/mg/stage/migrate.test", "-test.v=test2json", "-test.timeout=40m", "-test.run=^TestMigrationRehearsal$",
				},
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv("GITHUB_WORKSPACE", "/home/runner/work/gateway/gateway")
			t.Setenv("PATH", "/usr/bin:/bin")
			r := newRehObsTRunner("mg-rehearsal-7-2.service")
			r.startErr = errors.New("the row starts nothing")
			rehObsTSetLaunch(t, r)
			cfg := observeConfig{
				obsDir: "/srv/mg/obs", evidenceDir: "/srv/mg/ev", revision: rehEvTRevision, stageDir: "/srv/mg/stage",
				uploadDir: "/srv/mg/up", unit: "mg-rehearsal-7-2", serviceUID: 1001, serviceGID: 1001, serviceUser: "runner",
				goBin: "/opt/go/bin/go", nodeBin: "/opt/node/bin/node",
			}
			obs := newHostObserver(cfg, privateOriginal{}, "mg-rehearsal-7-2.service", -1, -1, -1, -1)
			_, _, _, _, _ = obs.runConfinedUnit(t.Context(), "/srv/mg/stage/observer.sock", io.Discard, io.Discard)
			calls := r.calls()
			if len(calls) != 1 || !calls[0].Start {
				t.Fatalf("runner calls = %+v, want exactly one start", calls)
			}
			if diff := gocmp.Diff(tt.want, rehObsTViewLaunch(calls[0].Cmd, "/opt/go/bin/go")); diff != "" {
				t.Fatalf("started launch command mismatch (-want +got):\n%s\nstarted %q", diff, calls[0].Cmd.Args)
			}
		})
	}
}

func TestProjectTest2JSONWithoutEndOfFile(t *testing.T) {
	const run = `{"Action":"run","Package":"p","Test":"TestMigrationRehearsal"}` + "\n"
	tests := map[string]struct {
		written string
		limits  streamLimits
	}{
		// Exactly one byte is past the total limit, and nothing follows it: no LF and no end of file.
		"error: a byte past the total limit inside an unterminated record is refused without waiting for its LF": {
			written: run + `{"Action":"pa`,
			limits:  streamLimits{MaxRecord: 1 << 10, MaxTotal: int64(len(run) + len(`{"Action":"pa`) - 1), MaxRows: 64},
		},
		"error: a record one byte over the record limit is refused without waiting for its LF": {
			written: run + strings.Repeat("x", len(run)+1),
			limits:  streamLimits{MaxRecord: len(run), MaxTotal: 1 << 20, MaxRows: 64},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// The writer never sends an LF or an end of file after these bytes; only the row's cleanup ends it.
			r, w := io.Pipe()
			wrote := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				defer close(wrote)
				_, _ = w.Write([]byte(tt.written))
			}()
			go func() {
				_, err := projectTest2JSON(r, tt.limits)
				done <- err
			}()
			t.Cleanup(func() {
				_ = w.CloseWithError(errors.New("released by the row"))
				_ = r.Close()
				for _, ch := range []<-chan struct{}{wrote} {
					select {
					case <-ch:
					case <-time.After(rehObsTBound):
						t.Error("the row's writer did not return after the pipe was closed")
					}
				}
				select {
				case <-done:
				case <-time.After(rehObsTBound):
					t.Error("projectTest2JSON did not return after the pipe was closed")
				}
			})
			select {
			case err := <-done:
				done <- err
				rehObsTRefused(t, err, "stream")
			case <-time.After(rehObsTBound):
				t.Fatalf("projectTest2JSON waited %v for an LF after a byte past its limit", rehObsTBound)
			}
		})
	}
}

// rehObsTIntake is an observer that newHostObserver built exactly as executeObserve builds it, with its streams opened
// by openStreams, serving a real Unix socket of the row through serveSocket, the observer's own accept loop. The unit
// is seeded as captured with the actual cgroup path of the test process, the only part of the capture that needs no
// privilege; the cgroup hierarchy the observer reads is a directory of the row whose cgroup.procs lists the test
// process alone.
type rehObsTIntake struct {
	// t is the row the fixture belongs to; finish fails it when the joins miss their bound.
	t                                  *testing.T
	obs                                *hostObserver
	obsDir, stageDir                   string
	slotRoot, slotHome, projDir, cgDir string
	self                               observerPeer
	ln                                 *rehObsTWatchListener
	sock                               string
	// ctx is the run context the accept loop serves with; the fixture cancels it only after its joins, and a row
	// cancels it early with cancel.
	ctx    context.Context
	cancel context.CancelFunc
	// join is executeObserve's order: the listener is closed, then the accept loop and every connection worker are
	// joined within one bound. It reports whether they were; a join that misses its bound ends in the abort.
	join func() bool
	// abort is the one owned abort path, registered at cleanup before the server starts: it seals the listener,
	// releases every fixture gate, cancels, closes every client and wrapped server connection and the listener, and
	// joins the accept loop and every worker within one bound.
	abort func() rehObsTJoin
	// joined is closed once the accept loop and every connection worker returned.
	joined chan struct{}
	// acceptDone is closed once the accept loop returned.
	acceptDone chan struct{}
	// closeListener closes the served listener as executeObserve's deliberate stop does, and joins nothing.
	closeListener func()
	// dial is the health dial a row installs while the server runs; nil means no dial is expected.
	dial atomic.Pointer[func(ctx context.Context, port uint16) (net.Conn, error)]
}

// ask sends frame and returns its reply line, or the bytes read before the server closed the connection.
func (c *rehObsTClient) ask(t *testing.T, frame string) string {
	t.Helper()
	if !c.send(t, frame) {
		return ""
	}
	line, _ := c.reply(t)
	return line
}

// rehObsTSetRoot points observerCgroupRoot at dir for the row and restores it at cleanup. Rows that change a package
// seam never run in parallel; the restore is registered before the server, so the server is joined before it runs,
// and it is skipped while work of the row is still running.
func rehObsTSetRoot(t *testing.T, dir string) {
	t.Helper()
	rehObsTInstall(t, "observerCgroupRoot")
	old := observerCgroupRoot
	observerCgroupRoot = dir
	rehObsTRestore(t, "observerCgroupRoot", func() { observerCgroupRoot = old })
}

// rehObsTSetDial makes dial the observer's health dial for the row and restores it at cleanup, registered before the
// server for the same reason.
func rehObsTSetDial(t *testing.T, dial func(ctx context.Context, netnsFD int, port uint16) (net.Conn, error)) {
	t.Helper()
	rehObsTInstall(t, "observerHealthDial")
	old := observerHealthDial
	observerHealthDial = dial
	rehObsTRestore(t, "observerHealthDial", func() { observerHealthDial = old })
}

// rehObsTNoDial is the health dial of rows that expect no probe: any call is recorded as a failure of the row.
func rehObsTNoDial(t *testing.T) func(ctx context.Context, netnsFD int, port uint16) (net.Conn, error) {
	return func(context.Context, int, uint16) (net.Conn, error) {
		t.Errorf("the observer dialed a health port on a step that names no listener")
		return nil, errors.New("no health dial in this row")
	}
}

// rehObsTNewIntakeBound is rehObsTNewIntake with the unit bound to the cgroup path bind returns for the test process,
// set before the server starts.
func rehObsTNewIntakeBound(t *testing.T, bind func(self observerPeer) string) *rehObsTIntake {
	t.Helper()
	return rehObsTNewIntakeWith(t, bind, rehObsTIntakeOpts{})
}

// rehObsTIntakeOpts vary the intake fixture. script is applied to the watch listener before the server starts; wrap,
// when not nil, returns the listener served in place of the watch listener, around it; image, when not empty, is the
// executable image digest the observer admits instead of the test process's own; serve replaces the observer's accept
// loop, and only the fixture's own abort check sets it; unbound leaves the unit's cgroup unbound, so an admitted peer's
// worker waits for the binding.
type rehObsTIntakeOpts struct {
	script  func(*rehObsTWatchListener)
	wrap    func(*rehObsTWatchListener) rehObsTServed
	image   string
	serve   func(ctx context.Context, ln net.Listener, wg *sync.WaitGroup)
	unbound bool
}

// rehObsTNewIntakeWith is rehObsTNewIntakeBound varied by opts.
func rehObsTNewIntakeWith(t *testing.T, bind func(self observerPeer) string, opts rehObsTIntakeOpts) *rehObsTIntake {
	t.Helper()
	root := rehObsTSocketDir(t)
	in := &rehObsTIntake{
		t:        t,
		obsDir:   filepath.Join(root, "obs"),
		stageDir: filepath.Join(root, "stage"),
		cgDir:    filepath.Join(root, "cg"),
		self:     rehObsTSelf(t),
	}
	evidenceDir := filepath.Join(root, "ev")
	in.slotRoot = filepath.Join(in.stageDir, "slots", "hosts-start", "main")
	in.slotHome = filepath.Join(in.slotRoot, "home")
	in.projDir = filepath.Join(in.slotRoot, "proj")
	for _, d := range []string{
		in.obsDir, filepath.Join(in.obsDir, "objects"), in.stageDir, evidenceDir,
		filepath.Join(in.stageDir, "slots"), filepath.Join(in.stageDir, "slots", "hosts-start"), in.slotRoot,
		in.slotHome, in.projDir, filepath.Join(in.slotHome, ".claude"), filepath.Join(in.slotHome, ".claude", "model-gateway"),
	} {
		rehEvTMkdir(t, d, 0o700)
	}
	// The cgroup directory of the row mirrors the canonical absolute cgroup path of the test process ("/" included)
	// below the row's own root, and nothing is created or written before that destination is known to stay inside it.
	cg := in.self.Cgroup
	if !strings.HasPrefix(cg, "/") || filepath.Clean(cg) != cg {
		t.Fatalf("the test process's unified cgroup %q is not a canonical absolute path", cg)
	}
	cgLeaf := filepath.Join(in.cgDir, strings.TrimPrefix(cg, "/"))
	if rel, err := filepath.Rel(in.cgDir, cgLeaf); err != nil || !filepath.IsLocal(rel) {
		t.Fatalf("the row's cgroup directory %q is not below its root %q", cgLeaf, in.cgDir)
	}
	if err := os.MkdirAll(cgLeaf, 0o700); err != nil {
		t.Fatalf("create the row's cgroup directory: %v", err)
	}
	rehEvTCreate(t, cgLeaf, "cgroup.procs", []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600)
	rehObsTSetRoot(t, in.cgDir)
	noDial := rehObsTNoDial(t)
	rehObsTSetDial(t, func(ctx context.Context, netnsFD int, port uint16) (net.Conn, error) {
		if d := in.dial.Load(); d != nil {
			return (*d)(ctx, port)
		}
		return noDial(ctx, netnsFD, port)
	})

	fds := make([]int, 0, 4)
	for _, d := range []string{in.obsDir, filepath.Join(in.obsDir, "objects"), in.stageDir, evidenceDir} {
		fd, err := openDirectory(d)
		if err != nil {
			t.Fatalf("open %s: %v", d, err)
		}
		rehObsTRelease(t, "a borrowed directory descriptor", func() { _ = unix.Close(fd) })
		fds = append(fds, fd)
	}
	bound := bind(in.self)
	_, unit, _ := strings.Cut(bound[strings.LastIndex(bound, "/"):], "/")
	cfg := observeConfig{
		obsDir:      in.obsDir,
		evidenceDir: evidenceDir,
		revision:    rehEvTRevision,
		stageDir:    in.stageDir,
		unit:        strings.TrimSuffix(unit, ".service"),
		serviceUID:  in.self.UID,
		serviceGID:  uint32(os.Getegid()),
	}
	image := in.self.Image
	if opts.image != "" {
		image = opts.image
	}
	orig := privateOriginal{Test: image, Recipe: rehEvPrivTRecipe, Filter: rehEvPrivTFilter}
	in.obs = newHostObserver(cfg, orig, unit, fds[0], fds[1], fds[2], fds[3])
	if err := in.obs.openStreams(); err != nil {
		in.obs.closeStreams()
		t.Fatalf("openStreams: %v", err)
	}
	rehObsTRelease(t, "the observer's private streams", in.obs.closeStreams)
	in.obs.unitCaptured = true
	if !opts.unbound {
		in.obs.cgroupRel = bound
	}

	in.sock = filepath.Join(root, "o.sock")
	raw, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", in.sock)
	if err != nil {
		t.Fatalf("listen on %s: %v", in.sock, err)
	}
	in.ln = &rehObsTWatchListener{Listener: raw}
	if opts.script != nil {
		opts.script(in.ln)
	}
	var served rehObsTServed = in.ln
	if opts.wrap != nil {
		served = opts.wrap(in.ln)
	}
	serve := opts.serve
	if serve == nil {
		serve = in.obs.serveSocket
	}
	ctx, cancel := context.WithCancel(t.Context())
	in.ctx, in.cancel = ctx, cancel
	clients := rehObsTClientsOf(t)
	var wg sync.WaitGroup
	acceptDone := make(chan struct{})
	in.acceptDone = acceptDone
	in.closeListener = func() { _ = served.Close() }
	// joined is closed once the accept loop and then every connection worker returned; no worker starts after the
	// accept loop returned, so the Wait never races an Add.
	joined := make(chan struct{})
	in.joined = joined
	in.abort = sync.OnceValue(func() rehObsTJoin {
		in.ln.seal()
		in.ln.releaseAll()
		cancel()
		clients.closeAll()
		in.ln.closeAll()
		_ = served.Close()
		_ = raw.Close()
		j := rehObsTJoin{Joined: rehObsTWaitAll(joined, in.ln.io.seal())}
		j.InFlightIO = in.ln.io.running()
		if !j.Joined {
			rehObsTLeak(t)
		}
		return j
	})
	t.Cleanup(func() {
		if diff := gocmp.Diff(rehObsTJoin{Joined: true}, in.abort()); diff != "" {
			t.Errorf("the intake fixture's abort left work running (-want +got):\n%s", diff)
		}
	})
	in.join = sync.OnceValue(func() bool {
		_ = served.Close()
		if !rehObsTWaitBound(joined) {
			in.abort()
			return false
		}
		cancel()
		return true
	})
	go func() {
		defer close(acceptDone)
		serve(ctx, served, &wg)
	}()
	go func() {
		<-acceptDone
		wg.Wait()
		close(joined)
	}()
	return in
}

// finish closes the peer, joins the server as executeObserve does and returns the post-join gate's decision. When
// the joins miss their bound it fails the row at once: the gate and the observer's state are never read while work of
// the server may still run.
func (in *rehObsTIntake) finish(c *rehObsTClient) error {
	in.t.Helper()
	if c != nil {
		_ = c.conn.Close()
	}
	if !in.join() {
		in.t.Fatalf("the accept loop or a connection worker was still running %v after the listener close; the gate is not read", rehObsTBound)
	}
	return observePostJoinGate(in.obs, nil)
}

// stream returns the lines of one private stream of the observation directory; an absent stream has none.
func (in *rehObsTIntake) stream(t *testing.T, name string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(in.obsDir, name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	if len(data) == 0 {
		return nil
	}
	if data[len(data)-1] != '\n' {
		t.Fatalf("%s does not end in LF: %q", name, data)
	}
	return strings.Split(string(data[:len(data)-1]), "\n")
}

// rehObsTFrameTemplates are the intake frames that name the row's paths; %[1]s is the slot root, %[2]s its home and
// %[3]s the project directory. Only these are rendered.
var rehObsTFrameTemplates = map[string]string{
	"slot_begin 1": `{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":1,"purpose":"main","root":"%[1]s","home":"%[2]s","projectDir":"%[3]s","ports":[41001,41002,41003,41004],"paths":{}}`,
	"slot_begin 2": `{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":2,"purpose":"main","root":"%[1]s","home":"%[2]s","projectDir":"%[3]s","ports":[41001,41002,41003,41004],"paths":{}}`,
	"slot_begin 1 paths": `{"op":"slot_begin","case":"hosts","branch":"start","slot":"main","epoch":1,"purpose":"main","root":"%[1]s","home":"%[2]s","projectDir":"%[3]s","ports":[41001,41002,41003,41004],` +
		`"paths":{"hosts":"%[1]s/hosts","manifest":"%[2]s/.claude/model-gateway/migration/20261202T120000.000000000Z/manifest.json"}}`,
	"step_begin 1": `{"op":"step_begin","case":"hosts","branch":"start","slot":"main","seq":1,"step":"old-hook","operation":"old-hook","cwd":"%[3]s"}`,
	"step_end 1":   `{"op":"step_end","case":"hosts","branch":"start","slot":"main","seq":1,"step":"old-hook","operation":"old-hook","cwd":"%[3]s","exit":0,"listener":"none","hooks":[]}`,
	"step_begin 2": `{"op":"step_begin","case":"hosts","branch":"start","slot":"main","seq":2,"step":"new-start","operation":"migrate-start","cwd":"%[3]s"}`,
	"step_end 2":   `{"op":"step_end","case":"hosts","branch":"start","slot":"main","seq":2,"step":"new-start","operation":"migrate-start","cwd":"%[3]s","signal":9,"listener":"none","hooks":[]}`,
	"step_end 1 hooks": `{"op":"step_end","case":"hosts","branch":"start","slot":"main","seq":1,"step":"old-hook","operation":"old-hook","cwd":"%[3]s","listener":"none","hooks":[` +
		`{"plugin":"legacy","event":"SessionStart","matcher":null,"trigger":"startup","disabled":false,"dispatched":true,"form":"shell","exit":3},` +
		`{"plugin":"legacy","event":"SessionStart","matcher":null,"trigger":"resume","disabled":false,"dispatched":true,"form":"shell","exit":null},` +
		`{"plugin":"legacy","event":"Stop","matcher":null,"trigger":null,"disabled":true,"dispatched":false,"form":"shell","exit":null}]}`,
}

// rehObsTFrameConstants are the intake frames that name no path; each is sent byte for byte, never rendered.
var rehObsTFrameConstants = map[string]string{
	"slot_end 1": `{"op":"slot_end","case":"hosts","branch":"start","slot":"main","epoch":1}`,
	"slot_end 2": `{"op":"slot_end","case":"hosts","branch":"start","slot":"main","epoch":2}`,
}

// frame returns the frame name with its LF: a constant verbatim, a template with the row's paths substituted. A
// template whose rendering reports a formatting fault fails the row.
func (in *rehObsTIntake) frame(t *testing.T, name string) string {
	t.Helper()
	if f, ok := rehObsTFrameConstants[name]; ok {
		return f + "\n"
	}
	f, ok := rehObsTFrameTemplates[name]
	if !ok {
		t.Fatalf("no frame %q", name)
	}
	out := fmt.Sprintf(f, in.slotRoot, in.slotHome, in.projDir)
	if strings.Contains(out, "%!") {
		t.Fatalf("frame %q renders with a formatting fault: %q", name, out)
	}
	return out + "\n"
}

// rehObsTClass is the refusal class of err as a row compares it: "" for nil and "unclassified" for an error without
// a class.
func rehObsTClass(err error) string {
	if err == nil {
		return ""
	}
	class, ok := observeRefusalOf(err)
	if !ok {
		return "unclassified"
	}
	return string(class)
}

// TestObserverIntakeAdmission sends a silent peer to the real intake. A peer outside the bound unit's cgroup has one
// outcome: its connection is closed with no reply and no read, the refusal is recorded with the class "admission",
// and the post-join gate ends the observation with it, although every other part of the observation is admissible.
// The admitted control runs through the same listener wrapper and the same gate.
func TestObserverIntakeAdmission(t *testing.T) {
	rehObsTSocketParent(t)
	type outcome struct {
		Replies []string
		Rest    string
		Closed  bool
		Read    bool
		Gate    string
	}
	tests := map[string]struct {
		bind   func(self observerPeer) string
		frames []string
		want   outcome
	}{
		"success: a peer in the bound unit's cgroup is read, answered and passes the gate": {
			bind:   func(self observerPeer) string { return self.Cgroup },
			frames: []string{"slot_begin 1", "slot_end 1"},
			want:   outcome{Replies: []string{"{\"ok\":true}\n", "{\"ok\":true}\n"}, Read: true},
		},
		"error: a silent peer in a sibling cgroup of the same parent is closed unread and refused at the gate": {
			bind: func(self observerPeer) string {
				cut := strings.LastIndex(self.Cgroup, "/")
				parent, leaf := self.Cgroup[:cut], self.Cgroup[cut+1:]
				sibling := "rehev-sibling.service"
				if leaf == sibling {
					sibling = "rehev-sibling-other.service"
				}
				return parent + "/" + sibling
			},
			want: outcome{Closed: true, Gate: "admission"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			in := rehObsTNewIntakeBound(t, tt.bind)
			c := rehObsTDial(t, in.sock)
			conn := in.ln.accepted(t, 0)
			var got outcome
			// Each frame of the admitted control must succeed before the next is written; nothing follows a refusal.
			for _, f := range tt.frames {
				reply := c.ask(t, in.frame(t, f))
				got.Replies = append(got.Replies, reply)
				if reply != "{\"ok\":true}\n" {
					break
				}
			}
			if len(tt.frames) == 0 {
				rehObsTAwait(t, conn.closed, "the server's close of the refused peer")
				got.Rest, got.Closed = c.drain(t)
			}
			got.Read = conn.reads.Load() > 0
			got.Gate = rehObsTClass(in.finish(c))
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("peer outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTArmedWindow reports whether the read deadline the server armed first on c is the window d counted from a
// moment between the connection's accept and the deadline's installation: the deadline is captured exactly and the
// window subtracted from it must fall inside that bracket.
func rehObsTArmedWindow(c *rehObsTWatchConn, d time.Duration) bool {
	from := c.armedDeadline.Add(-d)
	return !from.Before(c.acceptedAt) && !from.After(c.armedAt)
}

// TestServeObserverSocketIdle admits a silent peer and requires the server to close it once its idle window passes,
// on its own and before anything is canceled, while a second admitted connection is still answered; the serve result
// after the deliberate stop is the transport refusal. The configured window is an hour, so no connection of the row
// can reach it in real time: the first connection's missed deadline is scripted and released by the row only after
// the server armed it.
func TestServeObserverSocketIdle(t *testing.T) {
	rehObsTSocketParent(t)
	type outcome struct {
		WindowArmed, ClosedBeforeStop, RunLive, Closed bool
		Rest, SecondReply                              string
		Calls                                          int
		Result                                         string
	}
	tests := map[string]struct {
		idle time.Duration
		want outcome
	}{
		"error: an admitted peer silent for its idle window is closed as a transport refusal and nothing is canceled": {
			idle: time.Hour,
			want: outcome{WindowArmed: true, ClosedBeforeStop: true, RunLive: true, Closed: true, SecondReply: "{\"ok\":true}\n", Calls: 1, Result: "transport"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			raw, path := rehObsTListen(t)
			wl := &rehObsTWatchListener{Listener: raw, expireFirst: true}
			self := rehObsTSelf(t)
			limits := rehObsTLimits()
			limits.IdleTimeout = tt.idle
			s := rehObsTServe(t, wl, observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: self.Image}, limits, nil)
			c := rehObsTDial(t, path)
			conn := wl.accepted(t, 0)
			var got outcome
			rehObsTAwait(t, conn.armed, "the idle deadline of the admitted connection")
			// The deadline armed for the first byte is the configured window, not the shorter I/O deadline of a frame.
			got.WindowArmed = rehObsTArmedWindow(conn, tt.idle)
			conn.release()
			rehObsTAwait(t, conn.closed, "the server's close of the idle connection")
			got.ClosedBeforeStop = !s.returned.Load()
			got.RunLive = s.ctx.Err() == nil
			got.Rest, got.Closed = c.drain(t)
			second := rehObsTDial(t, path)
			got.SecondReply = second.ask(t, "{\"op\":\"slot_begin\"}\n")
			_ = second.conn.Close()
			got.Calls = len(s.calls())
			got.Result = rehObsTClass(s.stop(t))
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("idle peer outcome mismatch (-want +got):\n%s\narmed %v at %v, accepted at %v", diff, conn.armedDeadline, conn.armedAt, conn.acceptedAt)
			}
		})
	}
}

// TestObserverIdleWindowDefault pins the idle window the observer serves its socket with.
func TestObserverIdleWindowDefault(t *testing.T) {
	tests := map[string]struct {
		want time.Duration
	}{
		"success: the observer's idle window is thirty seconds": {want: 30 * time.Second},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if diff := gocmp.Diff(tt.want, defaultObserverIdleTimeout); diff != "" {
				t.Errorf("idle window mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTSetPeerCgroup makes procfs report cgroup as the unified cgroup of the test process, the socket peer of the
// row, and of no other process, for the row's duration.
func rehObsTSetPeerCgroup(t *testing.T, cgroup string) {
	t.Helper()
	rehObsTInstall(t, "observerProcOps")
	base := observerProcOps
	var mu sync.Mutex
	pids := map[int]int{}
	observerProcOps = procReadOps{
		Open: func(pid int) (int, error) {
			fd, err := base.Open(pid)
			if err == nil {
				mu.Lock()
				pids[fd] = pid
				mu.Unlock()
			}
			return fd, err
		},
		ReadAt: func(dirfd int, name string) ([]byte, error) {
			mu.Lock()
			pid := pids[dirfd]
			mu.Unlock()
			if name == "cgroup" && pid == os.Getpid() {
				return []byte("0::" + cgroup + "\n"), nil
			}
			return base.ReadAt(dirfd, name)
		},
		StatAt: base.StatAt,
		Close: func(fd int) error {
			mu.Lock()
			delete(pids, fd)
			mu.Unlock()
			return base.Close(fd)
		},
	}
	rehObsTRestore(t, "observerProcOps", func() { observerProcOps = base })
}

// rehObsTStartup is an observer newHostObserver built as executeObserve builds it, with nothing of the unit seeded:
// no capture and no cgroup. It serves a real Unix socket of the row through its own accept loop while runConfinedUnit
// starts the unit through the row's scripted runner, as executeObserve runs both. The peer is the test process, whose
// cgroup procfs reports as the unit's reported path; it connects before the start and never writes a byte, so the
// server's first read sees the end of its stream and no frame reaches the first-frame capture.
type rehObsTStartup struct {
	obs      *hostObserver
	ln       *rehObsTWatchListener
	r        *rehObsTRunner
	peer     *rehObsTClient
	conn     *rehObsTWatchConn
	runDone  chan struct{}
	runErr   error
	raw, flt string
	data     []byte
	rows     uint64
	// atReturn is sampled right after runConfinedUnit returned: whether the client's wait had returned, and how many
	// runner calls, reads of the client's stdout and client waits were still in progress then. It counts only those
	// fixture-owned calls; it shows nothing about the drain callback's own code after its last such call.
	atReturn struct {
		Waited     bool
		InProgress int32
	}
	// firstRead is what the server's first read of the peer saw at its entry.
	firstRead rehObsTFirstRead
	// serveStarted and runStarted record, on the row's goroutine, that the accept loop and runConfinedUnit were
	// started: the abort joins only what was started.
	serveStarted, runStarted bool
	// join is executeObserve's order after runConfinedUnit returned: the listener is closed, then the accept loop and
	// every connection worker are joined within one bound.
	join  func() bool
	abort func() rehObsTJoin
}

// rehObsTFirstRead is the state at the entry of the server's first read of a peer: the unit cgroup the observer had
// published, whether the observer's lock stayed held for the whole bound so that nothing could be read, and whether
// the read deadline armed before it is the observer's default window of 30 s counted from the accept.
type rehObsTFirstRead struct {
	Bound  string
	Locked bool
	Armed  bool
}

// rehObsTNewStartup is rehObsTStartupWith without an injected setup failure; a setup failure fails t.
func rehObsTNewStartup(t *testing.T, unit, reported string, script func(r *rehObsTRunner)) *rehObsTStartup {
	t.Helper()
	st, err := rehObsTStartupWith(t, unit, reported, script, nil)
	if err != nil {
		t.Fatalf("the startup fixture's setup failed before the unit started: %v", err)
	}
	return st
}

// rehObsTStartupWith builds the startup fixture. beforeRun, when not nil, runs after the accept loop started and
// before the peer connects and runConfinedUnit starts; its error ends the setup there and is returned with the
// fixture, whose abort then joins only what was started. Only the fixture's own abort check injects it.
func rehObsTStartupWith(t *testing.T, unit, reported string, script func(r *rehObsTRunner), beforeRun func() error) (*rehObsTStartup, error) {
	t.Helper()
	root := rehObsTSocketDir(t)
	dirs := map[string]string{}
	for _, d := range []string{"obs", "obs/objects", "stage", "ev", "up", "cg"} {
		dirs[d] = filepath.Join(root, d)
		rehEvTMkdir(t, dirs[d], 0o700)
	}
	t.Setenv("GITHUB_WORKSPACE", "/home/runner/work/gateway/gateway")
	t.Setenv("PATH", "/usr/bin:/bin")
	rehObsTSetRoot(t, dirs["cg"])
	rehObsTSetPeerCgroup(t, reported)
	rehObsTSetDial(t, rehObsTNoDial(t))
	st := &rehObsTStartup{r: newRehObsTRunner(unit), runDone: make(chan struct{})}
	if script != nil {
		script(st.r)
	}
	rehObsTSetLaunch(t, st.r)
	self := rehObsTSelf(t)
	fds := make([]int, 0, 4)
	for _, d := range []string{"obs", "obs/objects", "stage", "ev"} {
		fd, err := openDirectory(dirs[d])
		if err != nil {
			t.Fatalf("open %s: %v", dirs[d], err)
		}
		rehObsTRelease(t, "a borrowed directory descriptor", func() { _ = unix.Close(fd) })
		fds = append(fds, fd)
	}
	cfg := observeConfig{
		obsDir: dirs["obs"], evidenceDir: dirs["ev"], revision: rehEvTRevision, stageDir: dirs["stage"], uploadDir: dirs["up"],
		unit: strings.TrimSuffix(unit, ".service"), serviceUID: self.UID, serviceGID: uint32(os.Getegid()), serviceUser: "runner",
		goBin: "/opt/go/bin/go", nodeBin: "/opt/node/bin/node",
	}
	orig := privateOriginal{Test: self.Image, Recipe: rehEvPrivTRecipe, Filter: rehEvPrivTFilter}
	st.obs = newHostObserver(cfg, orig, unit, fds[0], fds[1], fds[2], fds[3])
	if err := st.obs.openStreams(); err != nil {
		st.obs.closeStreams()
		t.Fatalf("openStreams: %v", err)
	}
	rehObsTRelease(t, "the observer's private streams", st.obs.closeStreams)

	sock := filepath.Join(dirs["stage"], "observer.sock")
	raw, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock)
	if err != nil {
		t.Fatalf("listen on %s: %v", sock, err)
	}
	st.ln = &rehObsTWatchListener{Listener: raw, onFirstRead: func(c *rehObsTWatchConn) {
		st.firstRead = rehObsTObserveFirstRead(st.obs, c)
		st.r.event("server read")
	}}
	ctx, cancel := context.WithCancel(t.Context())
	clients := rehObsTClientsOf(t)
	var wg sync.WaitGroup
	acceptDone, joined := make(chan struct{}), make(chan struct{})
	st.abort = sync.OnceValue(func() rehObsTJoin {
		st.ln.seal()
		st.ln.releaseAll()
		st.r.releaseAll()
		cancel()
		clients.closeAll()
		st.ln.closeAll()
		_ = raw.Close()
		chs := []<-chan struct{}{st.r.feeders.seal(), st.r.ops.seal(), st.r.waits.seal(), st.r.drains.seal(), st.ln.io.seal()}
		if st.serveStarted {
			chs = append(chs, joined)
		}
		if st.runStarted {
			chs = append(chs, st.runDone)
		}
		j := rehObsTJoin{Joined: rehObsTWaitAll(chs...)}
		j.InHandler = st.r.ops.running() + st.r.waits.running() + st.r.drains.running() + st.r.feeders.running()
		j.InFlightIO = st.ln.io.running()
		if !j.Joined {
			rehObsTLeak(t)
		}
		return j
	})
	t.Cleanup(func() {
		if diff := gocmp.Diff(rehObsTJoin{Joined: true}, st.abort()); diff != "" {
			t.Errorf("the startup fixture's abort left work running (-want +got):\n%s", diff)
		}
	})
	st.join = sync.OnceValue(func() bool {
		_ = raw.Close()
		return rehObsTWaitBound(joined)
	})
	st.serveStarted = true
	go func() {
		defer close(acceptDone)
		st.obs.serveSocket(ctx, st.ln, &wg)
	}()
	go func() {
		<-acceptDone
		wg.Wait()
		close(joined)
	}()
	if beforeRun != nil {
		if err := beforeRun(); err != nil {
			return st, err
		}
	}
	st.peer = rehObsTDial(t, sock)
	if err := st.peer.conn.CloseWrite(); err != nil {
		t.Fatalf("end the peer's stream: %v", err)
	}
	st.conn = st.ln.accepted(t, 0)
	st.runStarted = true
	go func() {
		defer close(st.runDone)
		st.raw, st.flt, st.data, st.rows, st.runErr = st.obs.runConfinedUnit(ctx, sock, io.Discard, io.Discard)
		st.atReturn.Waited = st.r.client.waited.Load()
		st.atReturn.InProgress = st.r.ops.running() + st.r.waits.running()
		st.r.event("run returned")
	}()
	return st, nil
}

// rehObsTObserveFirstRead reads, at the entry of the server's first read of c, the unit cgroup obs had published
// under its own lock, never waiting on that lock past the bound, and whether the read deadline armed before it is the
// default window of 30 s, written independently of the product constant.
func rehObsTObserveFirstRead(obs *hostObserver, c *rehObsTWatchConn) rehObsTFirstRead {
	var fr rehObsTFirstRead
	select {
	case <-c.armed:
		fr.Armed = rehObsTArmedWindow(c, 30*time.Second)
	default:
	}
	until := time.Now().Add(rehObsTBound)
	for {
		if obs.mu.TryLock() {
			fr.Bound = obs.cgroupRel
			obs.mu.Unlock()
			return fr
		}
		if time.Now().After(until) {
			fr.Locked = true
			return fr
		}
		runtime.Gosched()
	}
}

// order is the ordered log of the start, the ControlGroup query and its answer, the server's first read and the
// return of runConfinedUnit.
func (st *rehObsTStartup) order() []string {
	var out []string
	for _, e := range st.r.eventLog() {
		switch e {
		case "start", "query ControlGroup", "query ControlGroup answered", "query ControlGroup failed", "server read", "run returned":
			out = append(out, e)
		}
	}
	return out
}

// TestObserverStartedUnitAdmission starts the unit of an observer that has nothing seeded. The started unit's cgroup
// comes only from the ControlGroup query through the same runner after the start, and it is published before the
// server reads the waiting peer at all: the server's first read is a single read, entered with the published path and
// the default idle window armed; the scripted client completes only after that read. A query that fails after the
// client started is a unit refusal: the peer is never read, no result is eligible, the exact bounded teardown follows
// the query, and the client's wait and the runner's work have returned when runConfinedUnit returns. A reported cgroup
// that is not the peer's is published as reported, and the peer is refused unread with an admission refusal.
func TestObserverStartedUnitAdmission(t *testing.T) {
	rehObsTSocketParent(t)
	const (
		unit     = "mg-rehearsal-7-2.service"
		reported = "/runner.slice/rehearsal-7.slice/mg-rehearsal-7-2.service"
		other    = "/runner.slice/rehearsal-8.slice/mg-rehearsal-7-2.service"
	)
	type outcome struct {
		// PreBindingReads is the number of server reads of the peer when the ControlGroup query was entered and held.
		PreBindingReads int32
		FirstRead       rehObsTFirstRead
		Order           []string
		Calls           []string
		Class           string
		Recorded        string
		Eligible        bool
		Bound           string
		Captured        bool
		Reads           int32
		Waited          bool
		InProgress      int32
		Joined          bool
	}
	tests := map[string]struct {
		script func(r *rehObsTRunner)
		// read marks the row whose peer must be read: the row ends the client after that read.
		read bool
		// refused marks the row whose peer is refused: the row ends the client after the server closed the peer.
		refused bool
		want    outcome
	}{
		"success: an unseeded started unit binds the reported cgroup before the first read": {
			script: func(r *rehObsTRunner) { r.cgroup = reported + "\n" },
			read:   true,
			want: outcome{
				FirstRead: rehObsTFirstRead{Bound: reported, Armed: true},
				Order:     []string{"start", "query ControlGroup", "query ControlGroup answered", "server read", "run returned"},
				Calls:     []string{"start", "query ControlGroup"},
				Eligible:  true, Bound: reported, Reads: 1, Waited: true, Joined: true,
			},
		},
		"error: a control group query that fails after the client started is a unit refusal and the peer is never read": {
			script: func(r *rehObsTRunner) { r.cgroupErr = errors.New("Failed to get properties: /run/mg/secret") },
			want: outcome{
				Order: []string{"start", "query ControlGroup", "query ControlGroup failed", "run returned"},
				Calls: []string{"start", "query ControlGroup", "stop", "query"},
				Class: "unit", Waited: true, Joined: true,
			},
		},
		"error: a reported control group that is not the peer's is bound as reported and the peer is refused unread": {
			script:  func(r *rehObsTRunner) { r.cgroup = other + "\n" },
			refused: true,
			want: outcome{
				Order:    []string{"start", "query ControlGroup", "query ControlGroup answered", "run returned"},
				Calls:    []string{"start", "query ControlGroup"},
				Recorded: "admission", Eligible: true, Bound: other, Waited: true, Joined: true,
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var got outcome
			st := rehObsTNewStartup(t, unit, reported, func(r *rehObsTRunner) {
				tt.script(r)
				r.cgGate = make(chan struct{})
				r.cgEntered = make(chan struct{})
			})
			// The pre-binding rendezvous: the ControlGroup query is held until the row has looked at the peer's
			// connection; nothing of the unit is bound yet.
			rehObsTAwait(t, st.r.cgEntered, "the ControlGroup query of the started unit")
			got.PreBindingReads = st.conn.reads.Load()
			st.r.openCgGate()
			switch {
			case tt.read:
				rehObsTAwait(t, st.conn.firstRead, "the server's first read of the started unit's peer")
				st.r.client.end(nil)
			case tt.refused:
				rehObsTAwait(t, st.conn.closed, "the server's close of the refused peer")
				st.r.client.end(nil)
			}
			if !rehObsTWaitBound(st.runDone) {
				t.Fatalf("runConfinedUnit did not return within %v\nlog: %q", rehObsTBound, st.r.eventLog())
			}
			got.Joined = st.join()
			if !got.Joined {
				t.Fatalf("the accept loop or a connection worker did not return within %v; nothing of the observer is read", rehObsTBound)
			}
			if tt.read {
				got.FirstRead = st.firstRead
			}
			got.Order = st.order()
			got.Calls = rehObsTKinds(st.r.calls(), unit)
			got.Waited, got.InProgress = st.atReturn.Waited, st.atReturn.InProgress
			got.Class = rehObsTClass(st.runErr)
			got.Eligible = st.raw != "" && st.flt != ""
			st.obs.mu.Lock()
			got.Bound, got.Captured = st.obs.cgroupRel, st.obs.unitCaptured
			if tt.refused {
				// Only the refused peer's record is the contract's; what is recorded for a peer still waiting when the unit
				// fails is not prescribed.
				got.Recorded = rehObsTClass(st.obs.observerErr)
			}
			st.obs.mu.Unlock()
			got.Reads = st.conn.reads.Load()
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("started unit outcome mismatch (-want +got):\n%s\nerror: %v\nlog: %q", diff, st.runErr, st.r.eventLog())
			}
			if calls := st.r.calls(); len(calls) > 1 && !rehObsTIsShow(calls[1].Cmd, "ControlGroup", unit) {
				t.Errorf("the second runner call is not the exact ControlGroup query of %s: %+v", unit, calls[1].Cmd)
			}
		})
	}
}

// TestObserverHostIdle admits a silent peer at the observer's own connection handler, through the existing listener
// wrapper, and requires the observer's default idle window, counted from a moment between the accept and the
// deadline's installation, to close it as a transport refusal that is recorded in the observer's sticky error before
// the close is seen and before any stop, while the run is live and a second peer is still read and answered. The
// missed deadline is scripted, so no row waits thirty seconds. The sticky class is compared as soon as the close is
// seen, before any step that waits on the worker; when it differs, the fixture's abort cancels, closes and joins that
// same worker and nothing more is read.
func TestObserverHostIdle(t *testing.T) {
	rehObsTSocketParent(t)
	type outcome struct {
		WindowArmed bool
		Recorded    string
		RunLive     bool
		Rest        string
		Closed      bool
		SecondReply string
		Gate        string
	}
	tests := map[string]struct {
		want outcome
	}{
		"error: an admitted host peer silent for the default idle window is closed with a transport refusal recorded before the stop": {
			want: outcome{WindowArmed: true, Recorded: "transport", RunLive: true, Closed: true, SecondReply: "{\"ok\":true}\n", Gate: "transport"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			in := rehObsTNewIntakeWith(t, func(self observerPeer) string { return self.Cgroup }, rehObsTIntakeOpts{script: func(l *rehObsTWatchListener) { l.expireFirst = true }})
			c := rehObsTDial(t, in.sock)
			conn := in.ln.accepted(t, 0)
			var got outcome
			rehObsTAwait(t, conn.armed, "the idle deadline of the admitted host connection")
			// The contract's default window, written independently of the product constant.
			got.WindowArmed = rehObsTArmedWindow(conn, 30*time.Second)
			conn.release()
			rehObsTAwait(t, conn.closed, "the host's close of the idle connection")
			in.obs.mu.Lock()
			got.Recorded = rehObsTClass(in.obs.observerErr)
			in.obs.mu.Unlock()
			got.RunLive = in.ctx.Err() == nil
			if got.Recorded != tt.want.Recorded {
				t.Errorf("the observer's sticky refusal when the host's close of the idle connection is seen = %q, want %q, before any stop", got.Recorded, tt.want.Recorded)
				in.abort()
				return
			}
			got.Rest, got.Closed = c.drain(t)
			second := rehObsTDial(t, in.sock)
			got.SecondReply = second.ask(t, in.frame(t, "slot_begin 1"))
			got.Gate = rehObsTClass(in.finish(second))
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("host idle outcome mismatch (-want +got):\n%s\narmed %v at %v, accepted at %v", diff, conn.armedDeadline, conn.armedAt, conn.acceptedAt)
			}
		})
	}
}

// TestObserverHostBoundary drives the observer's own accept loop and connection handler through the fixture's
// listener wrapper and requires the host boundary of the contract: a peer whose executable image is not the admitted
// image is closed before any read with an admission refusal; canceling the run closes an admitted connection and joins
// its worker with no refusal, also when it comes after the accept loop ended at a deliberate listener close; a listener
// fault is a transport refusal recorded by the host, and it closes an admitted connection and joins its worker, also
// one still waiting for the unit's binding, whose worker returns without a read and keeps the fault as the refusal.
// None of these joins waits for the fixture to close the listener, and a join that misses its bound fails the row at
// its comparison: the fixture's abort then cancels, closes and joins the worker, and nothing more is read.
func TestObserverHostBoundary(t *testing.T) {
	rehObsTSocketParent(t)
	type outcome struct {
		Closed   bool
		Rest     string
		Joined   bool
		Reads    int32
		Recorded string
		Windows  []string
		Gate     string
	}
	tests := map[string]struct {
		image string
		// fault is the accept the fault listener fails once tripped; zero serves the watch listener unwrapped.
		fault int32
		// unbound leaves the unit's cgroup unbound, so the admitted peer's worker waits for the binding.
		unbound bool
		run     func(t *testing.T, in *rehObsTIntake, f *rehObsTFaultListener) outcome
		want    outcome
	}{
		"error: a host peer whose executable image is not the admitted image is closed unread with an admission refusal": {
			image: strings.Repeat("0", 64),
			run: func(t *testing.T, in *rehObsTIntake, _ *rehObsTFaultListener) outcome {
				c := rehObsTDial(t, in.sock)
				// The peer sends a valid first frame; only the image can refuse it.
				c.send(t, in.frame(t, "slot_begin 1"))
				conn := in.ln.accepted(t, 0)
				rehObsTAwait(t, conn.closed, "the host's close of the refused peer")
				var got outcome
				got.Rest, got.Closed = c.drain(t)
				got.Gate = rehObsTClass(in.finish(c))
				got.Reads = conn.reads.Load()
				got.Windows = in.stream(t, privateWindowsName)
				return got
			},
			want: outcome{Closed: true, Recorded: "admission", Gate: "admission"},
		},
		"success: canceling the run closes an admitted idle host peer and joins its worker without a refusal": {
			run: func(t *testing.T, in *rehObsTIntake, _ *rehObsTFaultListener) outcome {
				c := rehObsTDial(t, in.sock)
				conn := in.ln.accepted(t, 0)
				rehObsTAwait(t, conn.armed, "the idle deadline of the admitted host connection")
				in.cancel()
				rehObsTAwait(t, conn.closed, "the host's close of the admitted connection after the cancellation")
				var got outcome
				got.Joined = rehObsTWaitBound(in.joined)
				got.Rest, got.Closed = c.drain(t)
				got.Gate = rehObsTClass(in.finish(c))
				return got
			},
			want: outcome{Closed: true, Joined: true},
		},
		"error: a listener fault with no peer is a transport refusal recorded by the host": {
			fault: 1,
			run: func(t *testing.T, in *rehObsTIntake, f *rehObsTFaultListener) outcome {
				f.tripFault()
				var got outcome
				got.Joined = rehObsTWaitBound(in.joined)
				got.Gate = rehObsTClass(in.finish(nil))
				return got
			},
			want: outcome{Joined: true, Recorded: "transport", Gate: "transport"},
		},
		"error: a listener fault closes an admitted idle host peer and joins its worker": {
			fault: 2,
			run: func(t *testing.T, in *rehObsTIntake, f *rehObsTFaultListener) outcome {
				c := rehObsTDial(t, in.sock)
				conn := in.ln.accepted(t, 0)
				rehObsTAwait(t, conn.armed, "the idle deadline of the admitted host connection")
				f.tripFault()
				rehObsTAwait(t, conn.closed, "the host's close of the admitted connection after the listener fault")
				var got outcome
				got.Joined = rehObsTWaitBound(in.joined)
				got.Rest, got.Closed = c.drain(t)
				got.Gate = rehObsTClass(in.finish(c))
				return got
			},
			want: outcome{Closed: true, Joined: true, Recorded: "transport", Gate: "transport"},
		},
		"error: a listener fault releases an admitted host peer still waiting for the unit's binding, joins its worker unread and keeps the fault": {
			fault:   2,
			unbound: true,
			run: func(t *testing.T, in *rehObsTIntake, f *rehObsTFaultListener) outcome {
				c := rehObsTDial(t, in.sock)
				conn := in.ln.accepted(t, 0)
				// Once its credential read returned, the worker touches the connection no more before the binding: from here
				// it waits for the binding whatever the fault closes.
				rehObsTAwait(t, conn.credentialed, "the admitted host peer's credential read")
				f.tripFault()
				var got outcome
				got.Joined = rehObsTWaitBound(in.joined)
				if !got.Joined {
					// The worker still waits: the row fails at its comparison, and only the abort's cancellation ends it.
					in.abort()
					return got
				}
				got.Rest, got.Closed = c.drain(t)
				got.Gate = rehObsTClass(in.finish(c))
				got.Reads = conn.reads.Load()
				return got
			},
			want: outcome{Closed: true, Joined: true, Recorded: "transport", Gate: "transport"},
		},
		"success: canceling the run after the accept loop ended at a deliberate listener close closes an admitted idle host peer and joins its worker": {
			run: func(t *testing.T, in *rehObsTIntake, _ *rehObsTFaultListener) outcome {
				c := rehObsTDial(t, in.sock)
				conn := in.ln.accepted(t, 0)
				rehObsTAwait(t, conn.armed, "the idle deadline of the admitted host connection")
				in.closeListener()
				rehObsTAwait(t, in.acceptDone, "the accept loop's return after the deliberate listener close")
				in.cancel()
				var got outcome
				got.Joined = rehObsTWaitBound(in.joined)
				if !got.Joined {
					// The worker still waits for its peer: the row fails at its comparison, and the abort closes it.
					in.abort()
					return got
				}
				got.Rest, got.Closed = c.drain(t)
				got.Gate = rehObsTClass(in.finish(c))
				return got
			},
			want: outcome{Closed: true, Joined: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var f *rehObsTFaultListener
			opts := rehObsTIntakeOpts{image: tt.image, unbound: tt.unbound}
			if tt.fault != 0 {
				opts.wrap = func(w *rehObsTWatchListener) rehObsTServed {
					f = newRehObsTFaultListener(w)
					f.at = tt.fault
					return f
				}
			}
			in := rehObsTNewIntakeWith(t, func(self observerPeer) string { return self.Cgroup }, opts)
			got := tt.run(t, in, f)
			// The run returned after the joins: the observer's sticky refusal is final.
			in.obs.mu.Lock()
			got.Recorded = rehObsTClass(in.obs.observerErr)
			in.obs.mu.Unlock()
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("host boundary outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTPipeListener is a listener stand-in of a synctest row: Accept hands out the queued connections and then
// waits for the listener's close, on channels of the row's bubble only.
type rehObsTPipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func (l *rehObsTPipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *rehObsTPipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (*rehObsTPipeListener) Addr() net.Addr { return &net.UnixAddr{Name: "stand-in", Net: "unix"} }

// rehObsTPipeConn is a server connection stand-in of a synctest row. Its bytes come from the row through in and its
// replies are kept; every wait in it is on a channel of the row's bubble. Its kernel credentials are those of cred, a
// real socket of the test process, so the server admits it from SO_PEERCRED and procfs as it admits a real peer. It
// sets no deadline: the row never waits for one.
type rehObsTPipeConn struct {
	cred   syscall.Conn
	in     chan []byte
	buf    []byte
	closed chan struct{}
	once   sync.Once
	mu     sync.Mutex
	out    bytes.Buffer
}

func (c *rehObsTPipeConn) Read(p []byte) (int, error) {
	if len(c.buf) == 0 {
		select {
		case b := <-c.in:
			c.buf = b
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	n := copy(p, c.buf)
	c.buf = c.buf[n:]
	return n, nil
}

func (c *rehObsTPipeConn) Write(p []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.out.Write(p)
}

func (c *rehObsTPipeConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *rehObsTPipeConn) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func (*rehObsTPipeConn) LocalAddr() net.Addr { return &net.UnixAddr{Name: "stand-in", Net: "unix"} }

func (*rehObsTPipeConn) RemoteAddr() net.Addr                    { return &net.UnixAddr{Name: "stand-in", Net: "unix"} }
func (*rehObsTPipeConn) SetDeadline(time.Time) error             { return nil }
func (*rehObsTPipeConn) SetReadDeadline(time.Time) error         { return nil }
func (*rehObsTPipeConn) SetWriteDeadline(time.Time) error        { return nil }
func (c *rehObsTPipeConn) SyscallConn() (syscall.RawConn, error) { return c.cred.SyscallConn() }

// rehObsTCredSocket returns one end of a real Unix socket pair of the test process, whose SO_PEERCRED names the test
// process; both ends are closed at cleanup. Both original descriptors are owned as soon as the pair exists, so a
// failed conversion of either end leaves neither open; each converted end owns its own duplicate.
func rehObsTCredSocket(t *testing.T) syscall.Conn {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	files := []*os.File{os.NewFile(uintptr(fds[0]), "socketpair"), os.NewFile(uintptr(fds[1]), "socketpair")}
	t.Cleanup(func() {
		for _, f := range files {
			_ = f.Close()
		}
	})
	var conns []net.Conn
	for i, f := range files {
		c, err := net.FileConn(f)
		if err != nil {
			t.Fatalf("socketpair end %d: %v", i, err)
		}
		t.Cleanup(func() { _ = c.Close() })
		_ = f.Close()
		conns = append(conns, c)
	}
	return conns[0].(syscall.Conn)
}

// TestServeObserverSocketFaultJoin runs serveObserverSocket in a synctest bubble on stand-in endpoints whose every wait
// is on a channel of the bubble, so the bubble's quiescence, not a wall-clock window, shows whether the server has
// returned: after a listener fault the server must close the admitted connection and must not return while its worker
// is held in the handler, and once the handler is released it returns the transport refusal with nothing in
// progress.
func TestServeObserverSocketFaultJoin(t *testing.T) {
	self := rehObsTSelf(t)
	admit := observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: self.Image}
	const frame = `{"op":"x"}` + "\n"
	type state struct {
		InHandler int32
		Closed    bool
		Returned  bool
	}
	tests := map[string]struct {
		before, afterFault, afterRelease state
		result                           string
	}{
		"error: a listener fault does not return before the admitted worker held in its handler returned, and then is a transport refusal": {
			before:       state{InHandler: 1},
			afterFault:   state{InHandler: 1, Closed: true},
			afterRelease: state{Closed: true, Returned: true},
			result:       "transport",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cred := rehObsTCredSocket(t)
			synctest.Test(t, func(t *testing.T) {
				pl := &rehObsTPipeListener{conns: make(chan net.Conn, 1), closed: make(chan struct{})}
				pc := &rehObsTPipeConn{cred: cred, in: make(chan []byte, 1), closed: make(chan struct{})}
				pl.conns <- pc
				f := newRehObsTFaultListener(&rehObsTWatchListener{Listener: pl})
				s := rehObsTServe(t, f, admit, rehObsTLimits(), func(_ []byte, hold <-chan struct{}) fenceResponse { <-hold; return fenceResponse{OK: true} })
				look := func() state {
					returned := false
					select {
					case <-s.done:
						returned = true
					default:
					}
					return state{InHandler: s.handlers.running(), Closed: pc.isClosed(), Returned: returned}
				}
				pc.in <- []byte(frame)
				synctest.Wait()
				if diff := gocmp.Diff(tt.before, look()); diff != "" {
					t.Fatalf("the admitted frame did not hold its worker in the handler (-want +got):\n%s", diff)
				}
				f.tripFault()
				synctest.Wait()
				if diff := gocmp.Diff(tt.afterFault, look()); diff != "" {
					t.Errorf("after the listener fault, with the worker held (-want +got):\n%s", diff)
				}
				s.releaseHold()
				synctest.Wait()
				if diff := gocmp.Diff(tt.afterRelease, look()); diff != "" {
					t.Fatalf("after the handler's release (-want +got):\n%s", diff)
				}
				rehObsTRefused(t, s.err, tt.result)
				if diff := gocmp.Diff(rehObsTAtReturn{}, s.atReturn); diff != "" {
					t.Errorf("serveObserverSocket returned with work in progress (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// TestObserverFixtureAbort proves each fixture's own abort path: a stand-in that ignores cancellation and closes
// nothing starts work that outlives its own return and holds the states only the abort can release, the abort is
// called mid-flight, and its report after the bounded joins must show everything joined. Where a report shows work
// left running the check releases it itself, so the row still ends; that is a failure, never a result.
func TestObserverFixtureAbort(t *testing.T) {
	rehObsTSocketParent(t)
	clean := rehObsTJoin{Joined: true}
	tests := map[string]struct {
		run func(t *testing.T) rehObsTJoin
	}{
		"success: the socket fixture's abort releases a handler held at its gate and closes a read stalled until its close, both outliving the server's return, and joins them": {
			run: func(t *testing.T) rehObsTJoin {
				raw, path := rehObsTListen(t)
				wl := &rehObsTWatchListener{Listener: raw, stallFirst: true}
				var handlers atomic.Pointer[rehObsTWork]
				entered := make(chan struct{})
				var enteredOnce sync.Once
				// The held handler ends only once the abort released its gate and sealed the handler calls.
				reply := func(_ []byte, hold <-chan struct{}) fenceResponse {
					enteredOnce.Do(func() { close(entered) })
					<-hold
					<-handlers.Load().sealedC()
					return fenceResponse{OK: true}
				}
				standIn := func(ctx context.Context, ln net.Listener, _ observerAdmission, _ observerSocketLimits, handle observerHandler) error {
					conn, err := ln.Accept()
					if err != nil {
						return err
					}
					go handle(ctx, observerPeer{}, []byte("held\n"))
					<-entered
					go func() { _, _ = conn.Read(make([]byte, 1)) }()
					<-conn.(*rehObsTWatchConn).firstRead
					return nil
				}
				s := rehObsTServeWith(t, wl, observerAdmission{}, rehObsTLimits(), reply, standIn)
				handlers.Store(&s.handlers)
				rehObsTDial(t, path)
				rehObsTAwait(t, s.done, "the stand-in's return with its handler call and its read still running")
				j := s.abort()
				if j != clean {
					s.releaseHold()
					wl.closeAll()
					rehObsTWaitAll(s.done, s.handlers.seal(), wl.io.seal())
				}
				return j
			},
		},
		"success: the intake fixture's abort closes a read stalled until its close that outlives the accept loop's join, and joins it": {
			run: func(t *testing.T) rehObsTJoin {
				// The read is outside the accept loop's group: only the fixture's own join of its I/O can end it.
				standIn := func(ctx context.Context, ln net.Listener, wg *sync.WaitGroup) {
					for {
						conn, err := ln.Accept()
						if err != nil {
							return
						}
						go func() { _, _ = conn.Read(make([]byte, 1)) }()
					}
				}
				in := rehObsTNewIntakeWith(t, func(self observerPeer) string { return self.Cgroup }, rehObsTIntakeOpts{script: func(l *rehObsTWatchListener) { l.stallFirst = true }, serve: standIn})
				rehObsTDial(t, in.sock)
				rehObsTAwait(t, in.ln.accepted(t, 0).firstRead, "the stand-in's stalled read")
				j := in.abort()
				if j != clean {
					in.ln.closeAll()
					rehObsTWaitAll(in.joined, in.ln.io.seal())
				}
				return j
			},
		},
		"success: the launch fixture's abort releases a stop without a deadline, a held wait and a blocked drain, all outliving the supervisor's return, and joins them": {
			run: func(t *testing.T) rehObsTJoin {
				var j rehObsTJoin
				synctest.Test(t, func(t *testing.T) {
					r := newRehObsTRunner("mg-rehearsal-7-2.service")
					r.stopMode = "expire"
					r.client.gate = make(chan struct{})
					r.outliving = true
					done := make(chan struct{})
					abort := rehObsTRunnerAbort(t, r, done)
					stop := launchCommand{Path: "/usr/bin/systemctl", Args: []string{"stop", "--", "mg-rehearsal-7-2.service"}, Env: []string{}}
					drain := r.drainWith(func(rd io.Reader) error {
						_, err := io.Copy(io.Discard, rd)
						return err
					}, func() {})
					// The stand-in supervisor starts the three and returns at once.
					go func() { _, _ = r.output(context.WithoutCancel(t.Context()), stop) }()
					go func() { _ = r.client.wait() }()
					go func() { _ = drain(r.client.stdout()) }()
					close(done)
					synctest.Wait()
					j = abort()
					if j != clean {
						// Released by hand, so a check whose own release is the defect still ends.
						r.releaseOnce.Do(func() { close(r.release) })
						r.client.end(errRehObsTReleased)
						_ = r.client.r.CloseWithError(errRehObsTReleased)
						r.client.openGate()
						rehObsTWaitAll(r.feeders.seal(), r.ops.seal(), r.waits.seal(), r.drains.seal())
					}
				})
				return j
			},
		},
		"success: the health fixture's abort releases a handler that waits only for its release and joins the server": {
			run: func(t *testing.T) rehObsTJoin {
				entered := make(chan struct{})
				var once sync.Once
				h := rehObsTNewHealth(t, func(_ http.ResponseWriter, _ *http.Request, release <-chan struct{}) {
					once.Do(func() { close(entered) })
					<-release
				})
				reqCtx, cancelReq := context.WithCancel(t.Context())
				req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://127.0.0.1:"+strconv.Itoa(int(h.port))+"/healthz", nil)
				if err != nil {
					cancelReq()
					t.Fatalf("build the health request: %v", err)
				}
				client := &http.Client{Timeout: 2 * rehObsTBound}
				asked := make(chan struct{})
				// Registered before the request starts, and run before the health fixture's own cleanup: the request is
				// canceled and the handler released by the fixture's abort before the client is joined, also when the row
				// fails before its own abort.
				t.Cleanup(func() {
					cancelReq()
					h.abort()
					if !rehObsTWaitBound(asked) {
						t.Error("the health request of the check did not return")
					}
				})
				go func() {
					defer close(asked)
					if resp, err := client.Do(req); err == nil {
						_ = resp.Body.Close()
					}
				}()
				rehObsTAwait(t, entered, "the health handler")
				j := h.abort()
				if j != clean {
					h.releaseOnce.Do(func() { close(h.release) })
					rehObsTWaitBound(h.joined)
				}
				return j
			},
		},
		"success: the health fixture's abort joins a server whose Serve returned on its own with no handler running": {
			run: func(t *testing.T) rehObsTJoin {
				h := rehObsTNewHealth(t, rehObsTAnswer(http.StatusOK, "{}"))
				// Serve returns with nothing sealed and no handler running; its join then waits for an exit or the seal.
				_ = h.ln.Close()
				rehObsTAwait(t, h.waiting, "the health fixture's join waiting after Serve returned")
				j := h.abort()
				if j != clean {
					select {
					case h.exited <- struct{}{}:
					default:
					}
					rehObsTWaitBound(h.joined)
				}
				return j
			},
		},
		"success: the startup fixture's abort after a setup failure before the unit started joins only what was started": {
			run: func(t *testing.T) rehObsTJoin {
				errInjected := errors.New("injected setup failure before the unit started")
				st, err := rehObsTStartupWith(t, "mg-rehearsal-7-2.service", "/system.slice/mg-rehearsal-7-2.service", nil, func() error { return errInjected })
				if !errors.Is(err, errInjected) {
					t.Fatalf("the startup fixture's setup returned %v, want the injected failure", err)
				}
				return st.abort()
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if diff := gocmp.Diff(clean, tt.run(t)); diff != "" {
				t.Errorf("the fixture's abort left work running (-want +got):\n%s", diff)
			}
		})
	}
}
