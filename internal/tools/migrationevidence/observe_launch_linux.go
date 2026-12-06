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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// observeRefusalClasses are the ten refusal classes, the only refusal texts the observer ever makes public.
var observeRefusalClasses = []observeRefusal{
	"admission", "transport", "stream", "fence", "identity", "health", "journal", "path", "launch", "unit",
}

// knownObserveRefusal reports whether class is one of the ten refusal classes.
func knownObserveRefusal(class observeRefusal) bool {
	return slices.Contains(observeRefusalClasses, class)
}

// asObserveRefusal returns err unchanged when it already carries a class, and otherwise a refusal of class with err
// as its cause.
func asObserveRefusal(class observeRefusal, err error) error {
	if _, ok := observeRefusalOf(err); ok {
		return err
	}
	return newObserveRefusal(class, err)
}

// validate reports whether apply would admit f, and changes nothing.
func (l *fenceLedger) validate(f fenceFrame) error {
	_, err := l.transition(f, 0, false)
	return err
}

// observerSocketLimits bounds the observer socket.
type observerSocketLimits struct {
	// MaxPeers is the number of connections served at once; a further connection is closed without a read.
	MaxPeers int
	// MaxLine is the largest frame in bytes, including its LF.
	MaxLine int
	// MaxStream is the number of bytes one connection may send in total; a byte past it is a stream refusal as soon as
	// it is read, never an end of stream and never a wait for the rest of its frame.
	MaxStream int64
	// IOTimeout is the deadline of the rest of a frame once its first byte arrived, of each write of a reply, and of
	// the answers to the frames that preceded a refused stream. It does not bound a handler, which has its own
	// observeFenceHandlerInterval.
	IOTimeout time.Duration
	// IdleTimeout is the idle window of an admitted connection: the time it has, from its admission and from the end
	// of each reply, to send the first byte of its next frame. A connection that sends none within it is closed as a
	// transport refusal; nothing is canceled by it.
	IdleTimeout time.Duration
}

// defaultObserverIdleTimeout is the IdleTimeout the observer serves its socket with.
const defaultObserverIdleTimeout = 30 * time.Second

// observerHandler answers one admitted frame line, LF included, from peer.
type observerHandler func(ctx context.Context, peer observerPeer, line []byte) fenceResponse

// listenObserverSocket creates the observer's Unix socket at path as a socket owned by uid and gid with mode exactly
// 0600, and returns its listener. The socket is never reachable with a wider mode. The mode is a guarantee at publication: the socket is
// bound in a private directory only its creator can enter, where its inode may briefly have the umask's mode, and is
// renamed to path only after it is 0600 and owned by uid and gid.
func listenObserverSocket(ctx context.Context, path string, uid, gid uint32) (*net.UnixListener, error) {
	if !cleanAbsolute(path) {
		return nil, newObserveRefusal("path", errors.New("the observer socket path is not clean and absolute"))
	}
	// The socket is bound inside a fresh directory only its creator can enter, given its final mode and owner there,
	// and only then renamed to path, so it is never reachable with the mode the process umask would give it.
	private, err := os.MkdirTemp(filepath.Dir(path), ".observer-")
	if err != nil {
		return nil, newObserveRefusal("path", fmt.Errorf("create the socket's private directory: %w", err))
	}
	defer func() { _ = os.Remove(private) }()
	if err := os.Chmod(private, 0o700); err != nil {
		return nil, newObserveRefusal("path", fmt.Errorf("restrict the socket's private directory: %w", err))
	}
	bound := filepath.Join(private, filepath.Base(path))
	ln, err := (&net.ListenConfig{}).Listen(ctx, "unix", bound)
	if err != nil {
		return nil, newObserveRefusal("path", fmt.Errorf("listen on the observer socket: %w", err))
	}
	ul := ln.(*net.UnixListener)
	// The bound name moves away below; closing the listener must not unlink whatever has that name later.
	ul.SetUnlinkOnClose(false)
	fail := func(step string, err error) (*net.UnixListener, error) {
		_ = ul.Close()
		_ = os.Remove(bound)
		return nil, newObserveRefusal("path", fmt.Errorf("%s: %w", step, err))
	}
	if err := unix.Fchmodat(unix.AT_FDCWD, bound, 0o600, 0); err != nil {
		return fail("chmod the observer socket", err)
	}
	if err := unix.Fchownat(unix.AT_FDCWD, bound, int(uid), int(gid), unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fail("chown the observer socket", err)
	}
	if err := os.Rename(bound, path); err != nil {
		return fail("publish the observer socket", err)
	}
	return ul, nil
}

// serveObserverSocket serves ln until ctx is canceled or ln fails, and owns ln. Each accepted connection must
// implement syscall.Conn; its peer is admitted with admitObserverPeer from its SO_PEERCRED credentials and procfs
// before the connection is read at all: a refused peer, or a connection over limits.MaxPeers, is closed without a read
// and never reaches handle; a refused peer is an admission refusal and a connection over limits.MaxPeers a transport
// refusal. An admitted connection is read as LF-terminated frames within limits; each frame is passed to handle, under
// a context that ends with the server's stop or after observeFenceHandlerInterval, and its reply written back as one
// JSON line within limits.IOTimeout.
// Waiting for the first byte of a frame is bounded by limits.IdleTimeout: an admitted connection idle for that long is
// closed as a transport refusal, without canceling ctx or any other connection. A failed admitted connection (an idle
// window or a deadline missed, an unterminated or oversized frame, bytes past MaxStream, a failed write) is closed at
// once.
//
// On cancellation of ctx it closes ln and every accepted connection, joins the accept loop and then every connection
// worker, and returns: nil after a deliberate stop when no connection was refused and none failed independently of
// that stop, and otherwise the first such refusal or failure, an admission refusal included. An accept failure that is
// not the deliberate stop is a transport refusal, recorded before the closes it causes and returned after the same
// closes and joins. handle is never called after serveObserverSocket returns, and no accept or connection operation is
// still in progress then.
func serveObserverSocket(ctx context.Context, ln net.Listener, admit observerAdmission, limits observerSocketLimits, handle observerHandler) error {
	var mu sync.Mutex
	var first error
	s := newObserverPeerServer(limits, admit.UID, admit.Image,
		func(context.Context, <-chan struct{}) (string, bool) { return admit.Cgroup, true },
		func(ctx context.Context, peer observerPeer, _ procIdentity, line []byte) fenceResponse {
			return handle(ctx, peer, line)
		},
		func(err error) {
			mu.Lock()
			defer mu.Unlock()
			if first == nil {
				first = err
			}
		}, nil)
	// ln has one closer: the server's stop and the final close below share it.
	owned := newOnceCloseListener(ln)
	// The group holds the server's one cancellation owner and every connection worker; it is joined after the accept
	// loop returned, so nothing of the server runs after this function returns.
	var wg sync.WaitGroup
	s.acceptLoop(ctx, owned, &wg)
	wg.Wait()
	_ = owned.Close()
	mu.Lock()
	defer mu.Unlock()
	return first
}

// onceCloseListener is a listener whose Close closes the underlying listener once, whoever calls it, and returns
// that one close's result every time.
type onceCloseListener struct {
	net.Listener
	close func() error
}

func newOnceCloseListener(ln net.Listener) *onceCloseListener {
	return &onceCloseListener{Listener: ln, close: sync.OnceValue(ln.Close)}
}

func (l *onceCloseListener) Close() error { return l.close() }

// fenceReply is the reply to a fence frame: {"ok":true} for a nil error, and otherwise ok false with the error's
// refusal class as the error text, or "fence" for an error without a class, never the error's own text.
func fenceReply(err error) fenceResponse {
	if err == nil {
		return fenceResponse{OK: true}
	}
	class, ok := observeRefusalOf(err)
	if !ok {
		class = "fence"
	}
	return fenceResponse{OK: false, Error: string(class)}
}

// observeMaxHostPeers is the cap on the observer's own socket: at most 16 accepted connections are registered at once,
// counted from their accept, before any read, until their close completed. The rehearsal test process holds one fence
// connection; the margin admits a reconnect while an old connection is still closing. A peer over the cap is recorded
// as a transport refusal and then closed unread. The cap bounds connections at once, not the run's records; the fence
// ledger bounds those.
const observeMaxHostPeers = 16

// observeFenceIOTimeout is the observer's deadline for the rest of a fence frame, counted from the arrival of its first
// byte, and for each write of a reply.
const observeFenceIOTimeout = 30 * time.Second

// observeFenceHandlerInterval is the finite interval one frame's handler gets, counted from its dispatch, on both
// socket entry points. It is separate from the socket's I/O deadline, which bounds reads and reply writes only, so a
// shorter I/O deadline never shortens a handler. The server's stop or a refused stream's prefix bound ends it sooner.
const observeFenceHandlerInterval = 30 * time.Second

// errFrameIntervalExpired is the cause of a frame context that ended because the frame's own interval ran out while
// the server was live: the one end of a frame that is an independent refusal.
var errFrameIntervalExpired = errors.New("the frame's handling missed its interval")

// errObserverPeerReleased ends a worker whose peer the server's own stop or seal ended before it was read: the peer is
// closed unread and nothing is recorded for it.
var errObserverPeerReleased = errors.New("the socket stopped admitting before the peer was read")

// observerPeerServer serves one observer socket for serveObserverSocket and for the observer's own accept loop. Its
// registry holds every accepted connection from before any read until its close completed, and never more than
// limits.MaxPeers of them. One owner, a goroutine of the server's group, turns cancellation into the server's stop.
type observerPeerServer struct {
	limits observerSocketLimits
	uid    uint32
	image  string
	// cgroup waits for the cgroup a peer must be in and reports false when the wait was released or canceled.
	cgroup func(ctx context.Context, released <-chan struct{}) (string, bool)
	handle func(ctx context.Context, peer observerPeer, pinned procIdentity, line []byte) fenceResponse
	// record keeps a refusal; it never waits for a handler or a frame.
	record func(error)
	// onSeal, when not nil, runs once inside the seal, under the registry lock, before the release of the peers
	// waiting for the binding and before anything is closed: the observer fences its binding there, so no cgroup is
	// published after the seal; a cgroup published before it is kept.
	onSeal func()
	images *imageDigests
	// ctx is the server's own context, given to binding waits and handlers; stop cancels it.
	ctx    context.Context
	cancel context.CancelFunc
	ln     net.Listener

	mu sync.Mutex
	// sealed admits no further registration and no first read; stopped (cancellation or an accept fault) also closes
	// every endpoint, and nothing is read or dispatched after it. stopped is set under mu, so a host frame's commit
	// decision and a frame interval's end, both made under mu, are ordered against it.
	sealed, stopped bool
	peers           map[*observerEndpoint]struct{}
	// released is closed by the seal, so a peer still waiting for the binding is closed unread.
	released chan struct{}
	// idle is closed once the registry is sealed and empty.
	idle chan struct{}
}

// observerEndpoint is one registered connection. close is its one closer, shared by the stop, the bound of a refused
// stream and the worker's own end; it returns once the close completed.
type observerEndpoint struct {
	conn  net.Conn
	close func()
	// byStop is set, under the server's lock, by the stop that closes the endpoint: an I/O failure on a closed
	// connection is then that stop's doing, not a refusal. reading is set, under the same lock, when the first read is
	// admitted.
	byStop, reading bool
}

// newObserverPeerServer returns a server whose zero or negative limits are replaced by the observer's own: the host
// cap, the 1 MiB frame and 32 MiB stream limits, and the 30 s I/O and idle windows, so every wait stays bounded. The
// handler interval, observeFenceHandlerInterval, is a fixed constant and not one of limits, so no limit shortens it.
func newObserverPeerServer(limits observerSocketLimits, uid uint32, image string, cgroup func(context.Context, <-chan struct{}) (string, bool), handle func(context.Context, observerPeer, procIdentity, []byte) fenceResponse, record func(error), onSeal func()) *observerPeerServer {
	if limits.MaxPeers <= 0 {
		limits.MaxPeers = observeMaxHostPeers
	}
	if limits.MaxLine <= 0 {
		limits.MaxLine = observeMaxFenceLineBytes
	}
	if limits.MaxStream <= 0 {
		limits.MaxStream = observeMaxFenceStream
	}
	if limits.IOTimeout <= 0 {
		limits.IOTimeout = observeFenceIOTimeout
	}
	if limits.IdleTimeout <= 0 {
		limits.IdleTimeout = defaultObserverIdleTimeout
	}
	return &observerPeerServer{
		limits: limits, uid: uid, image: image, cgroup: cgroup, handle: handle, record: record, onSeal: onSeal,
		images: newImageDigests(), peers: make(map[*observerEndpoint]struct{}), released: make(chan struct{}), idle: make(chan struct{}),
	}
}

// acceptLoop accepts connections from ln and starts one worker of wg for each registered connection; it never starts a
// worker after it returned. Before accepting it starts the server's cancellation owner in wg, which stops the server
// when ctx is canceled and returns once the registry is sealed and empty, so a cancellation after the loop ended still
// closes every endpoint. A close of ln (Accept reports net.ErrClosed) seals the registry: no peer that has not been
// read yet is read, and the peers waiting for the binding are released; endpoints already being read keep being served
// until their peers end or the server stops. Any other accept error is a fault: the server stops and records it as a
// transport refusal before it closes anything.
func (s *observerPeerServer) acceptLoop(ctx context.Context, ln net.Listener, wg *sync.WaitGroup) {
	s.ctx, s.cancel = context.WithCancel(ctx)
	s.ln = ln
	wg.Go(func() {
		defer s.cancel()
		select {
		case <-s.ctx.Done():
			s.stop(nil)
		case <-s.idle:
		}
	})
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				s.seal()
			} else {
				s.stop(newObserveRefusal("transport", fmt.Errorf("accept: %w", err)))
			}
			return
		}
		ep, over := s.register(conn)
		if ep == nil {
			if over {
				s.record(newObserveRefusal("transport", errors.New("a peer over the connection cap")))
			}
			// Never registered, so this is its only close.
			_ = conn.Close()
			continue
		}
		wg.Go(func() {
			defer s.unregister(ep)
			s.serveConn(ep)
		})
	}
}

// register adds conn to the registry and returns its endpoint; it returns nil when the registry is sealed or full, and
// over when full.
func (s *observerPeerServer) register(conn net.Conn) (ep *observerEndpoint, over bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sealed {
		return nil, false
	}
	if len(s.peers) >= s.limits.MaxPeers {
		return nil, true
	}
	ep = &observerEndpoint{conn: conn, close: sync.OnceFunc(func() { _ = conn.Close() })}
	s.peers[ep] = struct{}{}
	return ep, false
}

// unregister closes ep and only then removes it from the registry, so the cap counts it until its close completed,
// also when a stop is closing it at the same time.
func (s *observerPeerServer) unregister(ep *observerEndpoint) {
	ep.close()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.peers, ep)
	s.idleLocked()
}

// seal admits no further registration and no first read, fences the binding through onSeal, and only then releases
// the peers waiting for the binding.
func (s *observerPeerServer) seal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sealLocked()
}

func (s *observerPeerServer) sealLocked() {
	if !s.sealed {
		s.sealed = true
		// The binding is fenced before the release is visible: a waiting peer can wake only once no later
		// publication can succeed.
		if s.onSeal != nil {
			s.onSeal()
		}
		close(s.released)
	}
	s.idleLocked()
}

func (s *observerPeerServer) idleLocked() {
	if s.sealed && len(s.peers) == 0 {
		select {
		case <-s.idle:
		default:
			close(s.idle)
		}
	}
}

// stop makes one transition under the registry lock, before anything is closed or woken: it marks the server stopped,
// records cause when there is one, and seals, which fences the binding and only then releases the peers waiting for
// it. A worker those wake or close therefore finds the cause already recorded and no cgroup publishable. The transition
// is also the point a host frame's commit decision and a frame interval's end are ordered against: a commit decided
// before it stands, one decided after it is taken back even before the cancellation below reaches the frame, and an
// interval that ends after it is no refusal. Outside the lock it then cancels the handlers' context, closes the
// listener and closes every registered endpoint, each through its one closer. Only the first stop closes; a later one
// still records its cause. The caller joins the workers.
func (s *observerPeerServer) stop(cause error) {
	s.mu.Lock()
	first := !s.stopped
	s.stopped = true
	if cause != nil {
		// record takes only its own lock and never waits for a handler or a frame.
		s.record(cause)
	}
	s.sealLocked()
	var eps []*observerEndpoint
	if first {
		eps = make([]*observerEndpoint, 0, len(s.peers))
		for ep := range s.peers {
			ep.byStop = true
			eps = append(eps, ep)
		}
	}
	s.mu.Unlock()
	if !first {
		return
	}
	s.cancel()
	_ = s.ln.Close()
	for _, ep := range eps {
		ep.close()
	}
}

// live reports whether the server has neither stopped nor seen its context end. A check under the registry lock
// serializes against stop: work admitted after a live check is interrupted by the closes of a stop that follows it.
func (s *observerPeerServer) live() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.stopped && s.ctx.Err() == nil
}

// admitRead is the check made immediately before every read of ep: the server is live and, for the first read, has not
// been sealed. An endpoint not yet read when the seal came is never read.
func (s *observerPeerServer) admitRead(ep *observerEndpoint) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.ctx.Err() != nil {
		return false
	}
	if !ep.reading {
		if s.sealed {
			return false
		}
		ep.reading = true
	}
	return true
}

// closedByStop reports whether err is the failure of an operation on ep that the server's own stop closed: a
// deliberate end, not a refusal. Any other failure, a missed deadline included, is independent.
func (s *observerPeerServer) closedByStop(ep *observerEndpoint, err error) bool {
	if !errors.Is(err, net.ErrClosed) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return ep.byStop
}

// serveConn admits ep's peer and serves its frames. Every independent refusal is recorded here, before the worker
// closes the connection; a failure caused by the server's own stop is not a refusal.
func (s *observerPeerServer) serveConn(ep *observerEndpoint) {
	peer, pinned, err := s.admit(ep)
	if errors.Is(err, errObserverPeerReleased) {
		return
	}
	if err == nil {
		err = s.exchange(ep, peer, pinned)
	}
	if err != nil {
		s.record(err)
	}
}

// admit reads the kernel credentials of ep's peer, waits for the cgroup it must be in, samples the peer's process and
// image, and admits it; nothing of the connection is read. Every independent failure here is an admission refusal; a
// credential read the server's own stop interrupted, or a peer the stop or seal released, ends unread with nothing
// recorded.
func (s *observerPeerServer) admit(ep *observerEndpoint) (observerPeer, procIdentity, error) {
	refuse := func(err error) (observerPeer, procIdentity, error) {
		if s.closedByStop(ep, err) {
			return observerPeer{}, procIdentity{}, errObserverPeerReleased
		}
		return observerPeer{}, procIdentity{}, newObserveRefusal("admission", err)
	}
	sc, ok := ep.conn.(syscall.Conn)
	if !ok {
		return refuse(errors.New("the connection has no kernel credentials"))
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return refuse(fmt.Errorf("raw connection: %w", err))
	}
	var cred *unix.Ucred
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		cred, credErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return refuse(fmt.Errorf("read the peer credentials: %w", err))
	}
	if credErr != nil {
		return refuse(fmt.Errorf("read the peer credentials: %w", credErr))
	}
	if cred.Uid != s.uid || cred.Pid <= 0 {
		return refuse(errors.New("the peer runs as another uid or has no pid"))
	}
	cgroup, bound := s.cgroup(s.ctx, s.released)
	if !bound || !s.live() {
		return observerPeer{}, procIdentity{}, errObserverPeerReleased
	}
	pinned, image, err := samplePeer(s.images, int(cred.Pid))
	if err != nil {
		return refuse(err)
	}
	peer := observerPeer{UID: cred.Uid, PID: cred.Pid, Birth: pinned.Birth, Cgroup: pinned.Cgroup, Image: image}
	if err := admitObserverPeer(observerAdmission{UID: s.uid, Cgroup: cgroup, Image: s.image}, peer); err != nil {
		return refuse(err)
	}
	return peer, pinned, nil
}

// samplePeer samples process pid through observerProcOps, hashes the executable it opened through a procfs directory
// of the process, which must be the sampled executable inode, and samples the process again: the two samples must
// agree. Each sample and the executable open their own directory of the process.
func samplePeer(images *imageDigests, pid int) (procIdentity, string, error) {
	first, err := sampleProcIdentity(observerProcOps, pid)
	if err != nil {
		return procIdentity{}, "", err
	}
	dirfd, err := observerProcOps.Open(pid)
	if err != nil {
		return procIdentity{}, "", newObserveRefusal("identity", err)
	}
	defer func() { _ = observerProcOps.Close(dirfd) }()
	fd, err := unix.Openat(dirfd, "exe", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return procIdentity{}, "", newObserveRefusal("identity", fmt.Errorf("open the executable: %w", err))
	}
	exe := os.NewFile(uintptr(fd), "exe")
	defer func() { _ = exe.Close() }()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return procIdentity{}, "", newObserveRefusal("identity", err)
	}
	if (privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino}) != first.Exe {
		return procIdentity{}, "", newObserveRefusal("identity", errors.New("the opened executable is not the sampled one"))
	}
	image, err := images.measure(pid, exe)
	if err != nil {
		return procIdentity{}, "", err
	}
	again, err := sampleProcIdentity(observerProcOps, pid)
	if err != nil {
		return procIdentity{}, "", err
	}
	if err := checkPinnedIdentity(first, again); err != nil {
		return procIdentity{}, "", err
	}
	return first, image, nil
}

// exchange serves the frames of an admitted endpoint. The first byte of each frame must arrive within the idle window
// counted from the admission or from the end of the previous reply; the rest of the frame must arrive within the I/O
// deadline counted from that frame's own first byte, and each reply must be written within the I/O deadline. Each
// read is admitted by admitRead immediately before it. A byte past MaxStream, a frame past MaxLine and a final frame
// without its LF are stream refusals. A refusal known from what was read is recorded at once, before any deadline is
// set and before the complete frames that preceded it are answered; those frames are then answered under one bound of
// their own (see answerPrefix) and the connection ends with the stream refusal. A refused frame gets its one reply and
// ends the connection. It returns nil when the peer ended at a frame boundary or the server's own stop ended it.
func (s *observerPeerServer) exchange(ep *observerEndpoint, peer observerPeer, pinned procIdentity) error {
	conn, lim := ep.conn, s.limits
	transport := func(err error) error {
		if s.closedByStop(ep, err) {
			return nil
		}
		return newObserveRefusal("transport", err)
	}
	stream := func(reason string) error { return newObserveRefusal("stream", errors.New(reason)) }
	if err := conn.SetReadDeadline(time.Now().Add(lim.IdleTimeout)); err != nil {
		return transport(err)
	}
	chunk := make([]byte, readChunk)
	var buf []byte
	// scan is how much of buf is known to hold no LF; partialAt is when buf's first byte arrived.
	scan := 0
	var partialAt time.Time
	var total int64
	for {
		// The admission of this read, immediately before it and after its deadline was set.
		if !s.admitRead(ep) {
			return nil
		}
		// At most one byte past the stream budget is ever read.
		n, rerr := conn.Read(chunk[:min(int64(len(chunk)), lim.MaxStream-total+1)])
		readAt := time.Now()
		if n > 0 {
			data := chunk[:n]
			var fault error
			if total+int64(n) > lim.MaxStream {
				fault, data = stream("a byte past the stream limit"), data[:lim.MaxStream-total]
			}
			total += int64(len(data))
			wasEmpty := len(buf) == 0
			oldLen := len(buf)
			buf = append(buf, data...)
			// Find the complete frames, keeping the scan offset, and the first frame over the line limit.
			var ends []int
			start := 0
			for {
				i := bytes.IndexByte(buf[scan:], '\n')
				if i < 0 {
					break
				}
				end := scan + i
				if end+1-start > lim.MaxLine {
					fault = stream("a frame over the line limit")
					break
				}
				ends = append(ends, end)
				start, scan = end+1, end+1
			}
			if fault == nil && len(buf)-start >= lim.MaxLine {
				fault = stream("a frame over the line limit")
			}
			if fault != nil {
				// Recorded before anything that can fail or wait: a deadline, a handler, a reply.
				s.record(fault)
				s.answerPrefix(ep, peer, pinned, buf, ends)
				return fault
			}
			if wasEmpty && len(data) > 0 {
				partialAt = readAt
				if err := conn.SetReadDeadline(partialAt.Add(lim.IOTimeout)); err != nil {
					return transport(err)
				}
			}
			start = 0
			for _, end := range ends {
				if done, err := s.answer(s.ctx, ep, peer, pinned, buf[start:end+1], transport); done {
					return err
				}
				start = end + 1
				// A next frame that already began arrived with this read; it keeps that first-byte time.
				deadline := time.Now().Add(lim.IdleTimeout)
				if start < len(buf) {
					if start >= oldLen {
						partialAt = readAt
					}
					deadline = partialAt.Add(lim.IOTimeout)
				}
				if err := conn.SetReadDeadline(deadline); err != nil {
					return transport(err)
				}
			}
			buf = buf[:copy(buf, buf[start:])]
			scan = len(buf)
		}
		switch {
		case rerr == nil:
		case errors.Is(rerr, io.EOF):
			if len(buf) > 0 {
				return stream("an unterminated final frame")
			}
			return nil
		default:
			return transport(rerr)
		}
	}
}

// answer passes one complete frame to the handler and writes its reply. The dispatch is admitted only while the server
// is live, and the handler gets a context of its own (frameContext) that ends with ctx, the server's stop, or after
// observeFenceHandlerInterval, whichever comes first; limits.IOTimeout bounds only the reply's write. The handler gets
// its own copy of the frame, as it may keep it. The frame's context is checked once it exists, before the dispatch,
// and again when the handler returned, before it is released and before any reply: a frame whose context ended gets
// no reply, however the handler answered. The handler is always waited for, never abandoned; its context's end does not
// by itself make it return. done reports that the exchange ends: err is then the refusal, or nil when the server's own
// stop or the end of ctx ended it.
func (s *observerPeerServer) answer(ctx context.Context, ep *observerEndpoint, peer observerPeer, pinned procIdentity, line []byte, transport func(error) error) (done bool, err error) {
	if !s.live() {
		return true, nil
	}
	fctx, release := s.frameContext(ctx)
	defer release()
	if done, err := s.frameEnded(ctx, fctx); done {
		return true, err
	}
	resp := s.handle(fctx, peer, pinned, slices.Clone(line))
	if done, err := s.frameEnded(ctx, fctx); done {
		return true, err
	}
	if err := writeFenceReply(ep.conn, &resp, s.limits.IOTimeout); err != nil {
		return true, transport(err)
	}
	if !resp.OK {
		// The recorded class is normalized: a handler text that is not a class records "fence".
		class := observeRefusal(resp.Error)
		if !knownObserveRefusal(class) {
			class = "fence"
		}
		return true, newObserveRefusal(class, errors.New("a refused frame"))
	}
	return false, nil
}

// frameContext returns the context of one frame's handler, which ends with ctx and when observeFenceHandlerInterval
// has run out. The interval's end is decided under the registry lock, the lock of stop, and the context is ended there:
// when the server is still live then, its cause is errFrameIntervalExpired, and otherwise it ends as canceled. A frame
// whose interval ran out before the server stopped keeps that cause whatever ends later; one that the stop, ctx or a
// prefix bound ended first never gets it. release stops the timer, waits for a callback already running, and ends the
// context; nothing of the timer outlives it.
func (s *observerPeerServer) frameContext(ctx context.Context) (context.Context, func()) {
	fctx, cancel := context.WithCancelCause(ctx)
	fired := make(chan struct{})
	timer := time.AfterFunc(observeFenceHandlerInterval, func() {
		defer close(fired)
		s.mu.Lock()
		defer s.mu.Unlock()
		// Ending a context takes only its own locks, never the registry lock, so it is safe under it.
		if !s.stopped && s.ctx.Err() == nil {
			cancel(errFrameIntervalExpired)
		} else {
			cancel(context.Canceled)
		}
	})
	return fctx, func() {
		if !timer.Stop() {
			<-fired
		}
		cancel(context.Canceled)
	}
}

// frameEnded is the admission decision for a frame's dispatch and for its reply: it reports whether a frame whose own
// context is fctx, made from ctx, must end without a reply. The whole decision is one reading under the registry lock,
// the lock of stop and of the frame interval's end, so neither can change it halfway: a frame context whose cause is
// errFrameIntervalExpired is an independent refusal, transport, which the caller records before the connection is
// closed, and it keeps that outcome even when a stop or the end of ctx followed; any other end of fctx, the server's
// stop, or the end of the server's context or of ctx (a refused stream's prefix bound) is deliberate, and nothing new
// is refused; otherwise the frame is admitted. The lock is released before the caller dispatches, replies or releases
// the frame.
func (s *observerPeerServer) frameEnded(ctx, fctx context.Context) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cause := context.Cause(fctx)
	if errors.Is(cause, errFrameIntervalExpired) {
		return true, newObserveRefusal("transport", cause)
	}
	if cause != nil || s.stopped || s.ctx.Err() != nil || ctx.Err() != nil {
		return true, nil
	}
	return false, nil
}

// commitLive is the live predicate of a host frame whose context is fctx, read under the registry lock, the lock of
// stop and of the frame interval's end, so it is serialized with both: it reports true only when the server has not
// stopped, its context and fctx have not ended. The host takes it once it holds its frame-state lock, before any
// producer work, and again as the final commit decision: a frame that wins it committed before any stop; one that
// loses takes its work back. The caller holds no lock of the server across any I/O.
func (s *observerPeerServer) commitLive(fctx context.Context) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.stopped && s.ctx.Err() == nil && fctx.Err() == nil
}

// answerPrefix answers, in order, the complete frames that preceded a recorded stream refusal, under one bound counted
// from now: limits.IOTimeout. When the bound expires the endpoint is closed through its one closer, whether or not a
// handler or a reply write has returned, and the handler's context ends; no further frame is dispatched. The closer is
// joined, and a handler still running is waited for, before it returns: nothing it started outlives it. The caller
// ends the connection with the stream refusal whatever these answers were.
func (s *observerPeerServer) answerPrefix(ep *observerEndpoint, peer observerPeer, pinned procIdentity, buf []byte, ends []int) {
	if len(ends) == 0 {
		return
	}
	pctx, cancel := context.WithTimeout(s.ctx, s.limits.IOTimeout)
	closed := make(chan struct{})
	stopCloser := context.AfterFunc(pctx, func() {
		defer close(closed)
		ep.close()
	})
	defer func() {
		if !stopCloser() {
			<-closed
		}
		cancel()
	}()
	discard := func(error) error { return nil }
	start := 0
	for _, end := range ends {
		if pctx.Err() != nil {
			return
		}
		if done, _ := s.answer(pctx, ep, peer, pinned, buf[start:end+1], discard); done {
			return
		}
		start = end + 1
	}
}

// writeFenceReply writes resp, as the handler returned it, as one JSON line within the I/O deadline; a short write is a
// failed reply. The observer's own handler only ever answers with fenceReply, whose error text is a class.
func writeFenceReply(conn net.Conn, resp *fenceResponse, timeout time.Duration) error {
	encoded, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	n, err := conn.Write(encoded)
	if err == nil && n != len(encoded) {
		err = io.ErrShortWrite
	}
	return err
}

// launchIdentity is the validated identity of the confined unit: the exact transient service name, ending in
// ".service", and the nonroot account it runs as with that account's UID and GID.
type launchIdentity struct {
	Unit    string
	Account string
	UID     uint32
	GID     uint32
}

// accountLookup resolves an account name to its UID and primary GID.
type accountLookup func(name string) (uid, gid uint32, err error)

// validateLaunchIdentity validates the launch identity before any command starts. The policy limits are ratified
// operational policy: unit is a base name, optionally followed by exactly one ".service"; the base starts with an ASCII
// letter or digit and holds only ASCII letters, digits, '-' and '_'; the base with ".service" is at most 255 bytes.
// Any other unit type, such as ".scope", is refused. account is a portable POSIX user name of at most 32 bytes:
// lowercase letters, digits, '_' and '-', not starting with a digit or '-'. lookup must resolve account to exactly uid
// and gid, and neither may be zero. Every refusal is a launch refusal.
func validateLaunchIdentity(lookup accountLookup, unit, account string, uid, gid uint32) (launchIdentity, error) {
	id, err := launchSyntax(unit, account, uid, gid)
	if err != nil {
		return launchIdentity{}, err
	}
	if lookup == nil {
		return launchIdentity{}, newObserveRefusal("launch", errors.New("no account lookup"))
	}
	luid, lgid, err := lookup(account)
	if err != nil {
		return launchIdentity{}, newObserveRefusal("launch", fmt.Errorf("resolve the service account: %w", err))
	}
	if luid != uid || lgid != gid {
		return launchIdentity{}, newObserveRefusal("launch", errors.New("the service account has another uid or primary gid"))
	}
	return id, nil
}

// launchSyntax checks the form of a launch identity without resolving the account: the unit and account policy of
// validateLaunchIdentity and a nonzero UID and GID that are not the all-ones "no id" value.
func launchSyntax(unit, account string, uid, gid uint32) (launchIdentity, error) {
	refuse := func(reason string) (launchIdentity, error) {
		return launchIdentity{}, newObserveRefusal("launch", errors.New(reason))
	}
	base := strings.TrimSuffix(unit, ".service")
	if !launchUnitBase(base) || len(base)+len(".service") > 255 {
		return refuse("invalid unit name")
	}
	if !launchAccountName(account) {
		return refuse("invalid service account name")
	}
	if uid == 0 || gid == 0 || uid == ^uint32(0) || gid == ^uint32(0) {
		return refuse("invalid service uid or gid")
	}
	return launchIdentity{Unit: base + ".service", Account: account, UID: uid, GID: gid}, nil
}

// launchUnitBase reports whether base is a unit base name: an ASCII letter or digit, then ASCII letters, digits, '-'
// and '_'.
func launchUnitBase(base string) bool {
	if base == "" || !asciiAlnum(base[0]) {
		return false
	}
	for i := range len(base) {
		if c := base[i]; !asciiAlnum(c) && c != '-' && c != '_' {
			return false
		}
	}
	return true
}

// launchAccountName reports whether name is a portable user name of at most 32 bytes: lowercase letters, digits, '_'
// and '-', not starting with a digit or '-'.
func launchAccountName(name string) bool {
	if name == "" || len(name) > 32 || name[0] == '-' || (name[0] >= '0' && name[0] <= '9') {
		return false
	}
	for i := range len(name) {
		if c := name[i]; (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// asciiAlnum reports whether c is an ASCII letter or digit.
func asciiAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// validLaunchIdentity reports whether id is an identity launchSyntax returns.
func validLaunchIdentity(id launchIdentity) bool {
	checked, err := launchSyntax(id.Unit, id.Account, id.UID, id.GID)
	return err == nil && checked == id
}

// launchCommand is one command the observer starts: an absolute program, its arguments after the program name, its
// complete environment (never inherited from the observer; empty, not nil, when nothing is passed), and the credential
// it runs with when SetCredential is true.
type launchCommand struct {
	Path          string
	Args          []string
	Env           []string
	SetCredential bool
	UID           uint32
	GID           uint32
}

// launchSpec is the complete input of the confined unit launch. Nothing in it is read from the observer's own
// environment: ServicePath is the PATH the unit's test process gets, given explicitly.
type launchSpec struct {
	Identity    launchIdentity
	StageDir    string
	EvidenceDir string
	ObsDir      string
	UploadDir   string
	Workspace   string
	GoBin       string
	NodeBin     string
	ServicePath string
	Socket      string
}

// buildLaunch returns the systemd-run command for spec: /usr/bin/systemd-run with an empty environment, the exact unit
// and account of spec.Identity, the confinement properties, and an inner command started through "/usr/bin/env -i"
// whose environment is fixed by spec, whose PATH is exactly spec.ServicePath and whose test2json program is the
// absolute spec.GoBin. Every directory and program of spec must be clean and absolute, and ServicePath a nonempty list
// of clean absolute directories; anything else is a launch refusal.
func buildLaunch(spec launchSpec) (launchCommand, error) {
	refuse := func(reason string) (launchCommand, error) {
		return launchCommand{}, newObserveRefusal("launch", errors.New(reason))
	}
	id := spec.Identity
	if !validLaunchIdentity(id) {
		return refuse("the launch identity was not validated")
	}
	for _, p := range []string{spec.StageDir, spec.EvidenceDir, spec.ObsDir, spec.UploadDir, spec.Workspace, spec.GoBin, spec.NodeBin, spec.Socket} {
		if !launchPath(p) {
			return refuse("a launch path is not clean and absolute")
		}
	}
	if spec.ServicePath == "" {
		return refuse("an empty service PATH")
	}
	for dir := range strings.SplitSeq(spec.ServicePath, ":") {
		if !launchPath(dir) {
			return refuse("a service PATH entry is not a clean absolute directory")
		}
	}
	args := []string{
		"--unit=" + id.Unit,
		"--wait",
		"--pipe",
		"--collect",
		"--property=User=" + id.Account,
		"--property=NoNewPrivileges=yes",
		"--property=PrivateNetwork=yes",
		"--property=KillMode=control-group",
		"--property=UMask=0077",
		"--property=ProtectSystem=strict",
		"--property=ReadWritePaths=" + spec.StageDir + " " + spec.EvidenceDir,
		"--property=InaccessiblePaths=" + spec.ObsDir + " " + spec.UploadDir,
		"--property=RuntimeMaxSec=2700",
		"--working-directory=" + spec.Workspace,
		"/usr/bin/env", "-i",
		"HOME=" + path.Join(spec.StageDir, "home"),
		"XDG_CONFIG_HOME=" + path.Join(spec.StageDir, "config"),
		"XDG_CACHE_HOME=" + path.Join(spec.StageDir, "cache"),
		"TMPDIR=" + path.Join(spec.StageDir, "tmp"),
		"GOTOOLCHAIN=local",
		"PATH=" + spec.ServicePath,
		"REHEARSAL_STAGE=" + spec.StageDir,
		"REHEARSAL_EVIDENCE=" + spec.EvidenceDir,
		"REHEARSAL_UNIT=" + id.Unit,
		"REHEARSAL_NODE=" + spec.NodeBin,
		"REHEARSAL_OBSERVER_SOCK=" + spec.Socket,
		spec.GoBin, "tool", "test2json", "-p", rehearsalPackage,
		path.Join(spec.StageDir, "migrate.test"),
		"-test.v=test2json", "-test.timeout=40m", "-test.run=^TestMigrationRehearsal$",
	}
	return launchCommand{Path: systemdRunPath, Args: args, Env: []string{}}, nil
}

// launchPath reports whether p is clean and absolute and holds no space or control byte, which would split or
// corrupt a space-separated systemd property or an argument.
func launchPath(p string) bool {
	return cleanAbsolute(p) && !strings.ContainsFunc(p, func(r rune) bool { return r <= ' ' || r == 0x7f })
}

// The fixed system tools the observer runs, never looked up through PATH.
const (
	systemdRunPath = "/usr/bin/systemd-run"
	systemctlPath  = "/usr/bin/systemctl"
)

// verifyCommand returns the command that runs the verifier: self, the observer's own prebuilt executable, which must
// be clean and absolute, with args, an environment that names only the two inherited descriptors
// (MIGRATION_EVIDENCE_OBSERVATION_FD=3 and MIGRATION_EVIDENCE_ORACLE_FD=4), and the nonzero UID and GID of id.
func verifyCommand(self string, id launchIdentity, args []string) (launchCommand, error) {
	if !launchPath(self) {
		return launchCommand{}, newObserveRefusal("launch", errors.New("the verifier executable is not clean and absolute"))
	}
	if !validLaunchIdentity(id) {
		return launchCommand{}, newObserveRefusal("launch", errors.New("the verifier identity was not validated"))
	}
	return launchCommand{
		Path:          self,
		Args:          slices.Clone(args),
		Env:           []string{observerFDEnv + "=3", oracleFDEnv + "=4"},
		SetCredential: true,
		UID:           id.UID,
		GID:           id.GID,
	}, nil
}

// launchProcess is a started command.
type launchProcess interface {
	// stdout is the command's standard output.
	stdout() io.Reader
	// wait waits for the command and returns its failure, including a nonzero exit.
	wait() error
	// kill signals the command's own process, and nothing else, so its wait returns. It does not touch stdout: the
	// supervisor closes a stdout it can close itself, once.
	kill() error
}

// launchRunner starts fixed commands for the observer. The observer's runner uses os/exec with exactly the command's
// environment and credential and sends the command's standard error nowhere public.
type launchRunner interface {
	// start starts cmd.
	start(ctx context.Context, cmd launchCommand) (launchProcess, error)
	// output runs cmd to completion and returns its standard output.
	output(ctx context.Context, cmd launchCommand) ([]byte, error)
}

// launchAttribution is implemented by a runner that knows whether the service manager attributed a started unit to
// this invocation. When the runner says it did not, the supervisor never stops or queries the unit: a unit of the
// same name may be another invocation's. A runner without this method is taken as the manager's own answer, as the
// scripted runners of the rows are.
type launchAttribution interface {
	managerAttributed(proc launchProcess, id launchIdentity) bool
}

// errUnitNotAttributed is the private cause of a teardown that did not stop the unit because the manager never
// attributed it to this invocation.
var errUnitNotAttributed = errors.New("the started unit is not attributed to this invocation; it was not stopped")

// superviseLaunch starts launch through run, passes its stdout to drain and waits for both. It returns nil only when
// drain returned nil and the client exited zero; then no stop is sent. Everything else is superviseDrain's.
func superviseLaunch(ctx context.Context, run launchRunner, id launchIdentity, launch launchCommand, cleanup time.Duration, drain func(io.Reader) error) error {
	return superviseDrain(ctx, run, id, launch, cleanup, func(_ context.Context, r io.Reader) error { return drain(r) })
}

// superviseDrain is superviseLaunch with a drain that gets a context of its own: it ends with ctx, and it ends as soon
// as a failure starts the teardown, before any teardown command, so work the drain still has in flight (the cgroup
// query of the observer) is abandoned and cannot publish anything.
//
// On cancellation of ctx, a drain failure or a failed client (a nonzero exit included), it sends exactly one stop of
// exactly id.Unit, and nothing else, with "/usr/bin/systemctl stop", then asks
// "/usr/bin/systemctl show --property=ActiveState --value -- UNIT" again and again until the answer is inactive or
// failed. The stop and every query run under one fresh context with a deadline of cleanup, never under ctx. It
// signals the client when the client outlives that deadline, and it returns only after both drain and the client's
// wait returned. Every such outcome, a stop or query that fails, and a teardown it cannot confirm within cleanup, is a
// unit refusal.
//
// When run says the manager did not attribute the unit to this invocation (launchAttribution), nothing is stopped or
// queried: the client of this run, and nothing else, is signaled at once if its wait is pending, its stdout is closed
// if the drain is pending, and the refusal carries the unconfirmed cause; the unit itself keeps running until it ends.
//
// A run already canceled starts nothing. Clean results that raced a cancellation are a refusal, not a success. A
// terminal answer counts only when it came back before the cleanup deadline. At the deadline only a client whose wait
// has not returned is signaled, once; after that the joins have no further bound (see launchJoin.join).
func superviseDrain(ctx context.Context, run launchRunner, id launchIdentity, launch launchCommand, cleanup time.Duration, drain func(context.Context, io.Reader) error) error {
	// A run that is already canceled starts nothing.
	if err := ctx.Err(); err != nil {
		return newObserveRefusal("unit", fmt.Errorf("the run was canceled before the start: %w", err))
	}
	proc, err := run.start(ctx, launch)
	if err != nil {
		return newObserveRefusal("unit", fmt.Errorf("start the confined unit: %w", err))
	}
	out := proc.stdout()
	// The one closer of a stdout the runner can close: used to abort a pending drain, and at return once both the
	// drain and the wait returned.
	closeOut := sync.OnceFunc(func() {
		if c, ok := out.(io.Closer); ok {
			_ = c.Close()
		}
	})
	defer closeOut()
	dctx, dcancel := context.WithCancel(ctx)
	defer dcancel()
	drained := make(chan error, 1)
	waited := make(chan error, 1)
	go func() { drained <- drain(dctx, out) }()
	go func() { waited <- proc.wait() }()
	j := launchJoin{drained: drained, waited: waited}

	var cause error
	for cause == nil && !j.done() {
		select {
		case <-ctx.Done():
			cause = fmt.Errorf("the run was canceled: %w", context.Cause(ctx))
		case err := <-j.drained:
			j.drained, j.drainErr = nil, err
			if err != nil {
				cause = fmt.Errorf("drain: %w", err)
			}
		case err := <-j.waited:
			j.waited, j.waitErr = nil, err
			if err != nil {
				cause = fmt.Errorf("client: %w", err)
			}
		}
	}
	// Clean results that raced a cancellation are not a success.
	if cause == nil && ctx.Err() != nil {
		cause = fmt.Errorf("the run was canceled: %w", context.Cause(ctx))
	}
	if cause == nil {
		return nil
	}
	// The drain's own work ends before the teardown starts.
	dcancel()

	if a, ok := run.(launchAttribution); ok && !a.managerAttributed(proc, id) {
		failures := []error{cause, errUnitNotAttributed, teardownUnconfirmedError{}}
		// Only this run's own client is cleaned up, at once: the join's bound is already over.
		now, end := context.WithCancel(context.Background())
		end()
		if err := j.join(now, proc, closeOut); err != nil {
			failures = append(failures, err)
		}
		return newObserveRefusal("unit", errors.Join(failures...))
	}

	// One fresh bounded context, never the run's, carries the stop and every query; it is not canceled before the
	// joins below, so a kill sees whether it expired.
	tctx, tcancel := context.WithTimeout(context.WithoutCancel(ctx), cleanup)
	defer tcancel()
	_, stopErr := run.output(tctx, systemctlCommand("stop", nil, id.Unit))
	terminal := waitUnitTerminal(tctx, run, id)
	failures := []error{cause}
	if stopErr != nil {
		failures = append(failures, fmt.Errorf("stop: %w", stopErr))
	}
	if stopErr != nil || !terminal {
		failures = append(failures, teardownUnconfirmedError{})
	}
	if err := j.join(tctx, proc, closeOut); err != nil {
		failures = append(failures, err)
	}
	return newObserveRefusal("unit", errors.Join(failures...))
}

// launchJoin is the pending part of a started client: the drain's and the wait's result channels, nil once received.
type launchJoin struct {
	drained, waited   chan error
	drainErr, waitErr error
}

func (j *launchJoin) done() bool { return j.drained == nil && j.waited == nil }

// take receives every result that is already there, without waiting.
func (j *launchJoin) take() {
	for {
		select {
		case err := <-j.drained:
			j.drained, j.drainErr = nil, err
		case err := <-j.waited:
			j.waited, j.waitErr = nil, err
		default:
			return
		}
	}
}

// join waits for the drain and the client's wait. When tctx expires with either still running, it signals the client
// once, only if its wait has not returned, and calls closeOut, the supervisor's one closer of the client's stdout, only
// if the drain has not returned; the pipe and the process are handled apart, and a pending drain alone signals
// nothing. A failed signal is returned. It then waits for both without a further bound: the final reap of a client
// the kernel does not let go, or a drain that ignores its closed stdout, holds the supervisor, which never returns
// with either still running.
func (j *launchJoin) join(tctx context.Context, proc launchProcess, closeOut func()) error {
	var killErr error
	expired := tctx.Done()
	for {
		j.take()
		if j.done() {
			return killErr
		}
		select {
		case err := <-j.drained:
			j.drained, j.drainErr = nil, err
		case err := <-j.waited:
			j.waited, j.waitErr = nil, err
		case <-expired:
			expired = nil
			j.take()
			if j.waited != nil {
				if err := proc.kill(); err != nil {
					killErr = fmt.Errorf("kill the client: %w", err)
				}
			}
			if j.drained != nil {
				closeOut()
			}
		}
	}
}

// waitUnitTerminal asks for the unit's ActiveState under tctx until it is inactive or failed, and reports whether it
// was. It asks once even under an expired context, never again after tctx expired, and accepts an answer only when it
// came back before the expiry.
func waitUnitTerminal(tctx context.Context, run launchRunner, id launchIdentity) bool {
	query := systemctlCommand("show", []string{"--property=ActiveState", "--value"}, id.Unit)
	for {
		answer, err := run.output(tctx, query)
		if tctx.Err() != nil {
			return false
		}
		if err == nil && (string(answer) == "inactive\n" || string(answer) == "failed\n") {
			return true
		}
		timer := time.NewTimer(observeTeardownPoll)
		select {
		case <-tctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
		if tctx.Err() != nil {
			return false
		}
	}
}

// observeTeardownPoll is the pause between two ActiveState queries of a teardown.
const observeTeardownPoll = 100 * time.Millisecond

// systemctlCommand is "/usr/bin/systemctl VERB OPTIONS... -- UNIT" with an empty environment and no credential.
func systemctlCommand(verb string, options []string, unit string) launchCommand {
	args := slices.Concat([]string{verb}, options, []string{"--", unit})
	return launchCommand{Path: systemctlPath, Args: args, Env: []string{}}
}

// teardownUnconfirmedError is the private cause of a unit refusal whose teardown was not confirmed.
type teardownUnconfirmedError struct{}

func (teardownUnconfirmedError) Error() string { return "the unit's teardown is not confirmed" }

// TeardownUnconfirmed reports that the teardown was not confirmed.
func (teardownUnconfirmedError) TeardownUnconfirmed() bool { return true }

// unitControlGroup asks systemd, through run, for the exact unified cgroup path of the launched unit with
// "/usr/bin/systemctl show --property=ControlGroup --value -- UNIT". The answer must be one LF-terminated clean absolute
// path whose final component is exactly id.Unit; anything else, including an empty answer for a unit that is not
// running, is a unit refusal. The path is never derived from the unit name.
func unitControlGroup(ctx context.Context, run launchRunner, id launchIdentity) (string, error) {
	answer, err := run.output(ctx, systemctlCommand("show", []string{"--property=ControlGroup", "--value"}, id.Unit))
	if err != nil {
		return "", newObserveRefusal("unit", fmt.Errorf("query the unit's control group: %w", err))
	}
	cgroup, ok := strings.CutSuffix(string(answer), "\n")
	switch {
	case !ok || strings.Contains(cgroup, "\n"):
		return "", newObserveRefusal("unit", errors.New("the control group answer is not one line"))
	case cgroup == "":
		return "", newObserveRefusal("unit", errors.New("systemd reports no control group for the unit"))
	case !strings.HasPrefix(cgroup, "/") || path.Clean(cgroup) != cgroup || path.Base(cgroup) != id.Unit:
		return "", newObserveRefusal("unit", errors.New("the control group is not the unit's own canonical path"))
	case strings.ContainsFunc(cgroup, func(r rune) bool { return r < ' ' || r == 0x7f }):
		return "", newObserveRefusal("unit", errors.New("the control group holds a control character"))
	}
	return cgroup, nil
}

// streamLimits bounds the test2json stream of the confined unit.
type streamLimits struct {
	// MaxRecord is the largest record in bytes, including its LF.
	MaxRecord int
	// MaxTotal is the number of bytes the stream may hold in total.
	MaxTotal int64
	// MaxRows is the number of rows the projection may hold.
	MaxRows uint64
}

// test2jsonProjection is the filtered projection of one complete test2json stream.
type test2jsonProjection struct {
	// Raw is the hex SHA-256 digest of every byte read.
	Raw string
	// Filtered is the hex SHA-256 digest of Bytes.
	Filtered string
	// Bytes holds one LF-terminated {"action","package","test"} record per run, pass, fail or skip event, in order.
	Bytes []byte
	// Rows is the number of records in Bytes.
	Rows uint64
}

// projectTest2JSON reads r to its true end of file and returns the projection. Every record must be one JSON object
// with a string Action and Package and an optional string Test, ending in LF. An unterminated record, a record over
// limits.MaxRecord, more than limits.MaxTotal bytes or more than limits.MaxRows rows is a stream refusal as soon as the
// offending byte or row is read, without waiting for the record's LF or the end of file; so is a read error. The
// output of an event is never written anywhere.
func projectTest2JSON(r io.Reader, limits streamLimits) (test2jsonProjection, error) {
	refuse := func(err error) (test2jsonProjection, error) {
		return test2jsonProjection{}, asObserveRefusal("stream", err)
	}
	raw, filteredHash := sha256.New(), sha256.New()
	var filtered bytes.Buffer
	var pending []byte
	// scan is how much of pending is known to hold no LF.
	scan := 0
	var total int64
	var rows uint64
	chunk := make([]byte, readChunk)
	for {
		// At most one byte past the total limit is ever read.
		n, rerr := r.Read(chunk[:max(min(int64(len(chunk)), limits.MaxTotal-total+1), 1)])
		if n > 0 {
			data := chunk[:n]
			over := total+int64(n) > limits.MaxTotal
			if over {
				data = data[:max(limits.MaxTotal-total, 0)]
			}
			total += int64(len(data))
			_, _ = raw.Write(data)
			pending = append(pending, data...)
			start := 0
			for {
				i := bytes.IndexByte(pending[scan:], '\n')
				if i < 0 {
					scan = len(pending)
					break
				}
				end := scan + i
				if end+1-start > limits.MaxRecord {
					return refuse(errors.New("a record over the record limit"))
				}
				if err := projectTest2JSONRecord(pending[start:end], &filtered, filteredHash, &rows); err != nil {
					return refuse(err)
				}
				if rows > limits.MaxRows {
					return refuse(errors.New("more rows than the row limit"))
				}
				start, scan = end+1, end+1
			}
			// The unterminated rest is moved to the front once per read.
			pending = pending[:copy(pending, pending[start:])]
			scan -= start
			if len(pending) >= limits.MaxRecord {
				return refuse(errors.New("a record over the record limit"))
			}
			if over {
				return refuse(errors.New("a byte past the total limit"))
			}
		}
		switch {
		case rerr == nil:
		case errors.Is(rerr, io.EOF):
			if len(pending) > 0 {
				return refuse(errors.New("an unterminated final record"))
			}
			return test2jsonProjection{
				Raw:      hex.EncodeToString(raw.Sum(nil)),
				Filtered: hex.EncodeToString(filteredHash.Sum(nil)),
				Bytes:    filtered.Bytes(),
				Rows:     rows,
			}, nil
		default:
			return refuse(fmt.Errorf("read the test2json stream: %w", rerr))
		}
	}
}

// projectTest2JSONRecord checks one test2json record without its LF and, for a run, pass, fail or skip event, appends
// its {"action","package","test"} line to out and h and counts it in rows. The record is one JSON object with a string
// Action and Package and, when present, a string Test; its Output, and every other member, is never written anywhere.
func projectTest2JSONRecord(record []byte, out *bytes.Buffer, h hash.Hash, rows *uint64) error {
	var ev struct {
		Action  jsontext.Value `json:"Action"`
		Package jsontext.Value `json:"Package"`
		Test    jsontext.Value `json:"Test"`
	}
	if err := json.Unmarshal(record, &ev); err != nil {
		return errors.New("a test2json record is not one JSON object")
	}
	text := func(v jsontext.Value) (string, bool) {
		var s string
		if v.Kind() != '"' || json.Unmarshal(v, &s) != nil {
			return "", false
		}
		return s, true
	}
	action, okAction := text(ev.Action)
	pkg, okPackage := text(ev.Package)
	if !okAction || !okPackage {
		return errors.New("a test2json record without a string Action and Package")
	}
	var test *string
	if len(ev.Test) != 0 {
		name, ok := text(ev.Test)
		if !ok {
			return errors.New("a test2json record whose Test is not a string")
		}
		test = &name
	}
	switch action {
	case "run", "pass", "fail", "skip":
	default:
		return nil
	}
	row := struct {
		Action  string  `json:"action"`
		Package string  `json:"package"`
		Test    *string `json:"test"`
	}{Action: action, Package: pkg, Test: test}
	encoded, err := json.Marshal(&row)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	out.Write(encoded)
	_, _ = h.Write(encoded)
	*rows++
	return nil
}
