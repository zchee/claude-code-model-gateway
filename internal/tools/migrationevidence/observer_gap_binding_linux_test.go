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
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// rehObsTBindingListener reports the row's exact accept fault when tripped instead of a deliberate close.
type rehObsTBindingListener struct {
	*rehObsTPipeListener
	fault   error
	tripped atomic.Bool
}

func (l *rehObsTBindingListener) Accept() (net.Conn, error) {
	peer, err := l.rehObsTPipeListener.Accept()
	if errors.Is(err, net.ErrClosed) && l.tripped.Load() {
		return nil, l.fault
	}
	return peer, err
}

// rehObsTBindingConn keeps kernel credential discovery real and gates the first deadline and endpoint close.
type rehObsTBindingConn struct {
	*rehObsTPipeConn
	credentialed    chan struct{}
	credentialOnce  sync.Once
	atDeadline      chan struct{}
	allowDeadline   func()
	deadlineGate    chan struct{}
	deadlineStarted atomic.Bool
	deadlineExpired atomic.Bool
	atClose         chan struct{}
	allowClose      func()
	closeGate       chan struct{}
	closeExpired    atomic.Bool
	closeOnce       sync.Once
	onClose         func()
	reads           atomic.Int32
}

type rehObsTBindingRawConn struct {
	syscall.RawConn
	peer *rehObsTBindingConn
}

func (c rehObsTBindingRawConn) Control(fn func(uintptr)) error {
	err := c.RawConn.Control(fn)
	if err == nil {
		c.peer.credentialOnce.Do(func() { close(c.peer.credentialed) })
	}
	return err
}

func (c *rehObsTBindingConn) SyscallConn() (syscall.RawConn, error) {
	raw, err := c.rehObsTPipeConn.SyscallConn()
	if err != nil {
		return nil, err
	}
	return rehObsTBindingRawConn{RawConn: raw, peer: c}, nil
}

func (c *rehObsTBindingConn) Read([]byte) (int, error) {
	c.reads.Add(1)
	return 0, io.EOF
}

func (c *rehObsTBindingConn) SetDeadline(d time.Time) error { return c.firstDeadline(d) }

func (c *rehObsTBindingConn) SetReadDeadline(d time.Time) error { return c.firstDeadline(d) }

func (c *rehObsTBindingConn) firstDeadline(d time.Time) error {
	if d.IsZero() || !c.deadlineStarted.CompareAndSwap(false, true) {
		return nil
	}
	close(c.atDeadline)
	if !rehObsTWaitBound(c.deadlineGate) {
		c.deadlineExpired.Store(true)
		return os.ErrDeadlineExceeded
	}
	return nil
}

func (c *rehObsTBindingConn) Close() error {
	c.closeOnce.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
		close(c.atClose)
		if !rehObsTWaitBound(c.closeGate) {
			c.closeExpired.Store(true)
		}
	})
	return c.rehObsTPipeConn.Close()
}

// rehObsTBindingRunner witnesses delivery at the output boundary without depending on diagnostic events.
type rehObsTBindingRunner struct {
	*rehObsTRunner
	delivered bool
}

func (r *rehObsTBindingRunner) output(ctx context.Context, cmd launchCommand) ([]byte, error) {
	answer, err := r.rehObsTRunner.output(ctx, cmd)
	r.delivered = err == nil && string(answer) == r.cgroup
	return answer, err
}

// rehObsTBindingRun owns the socket, lookup, peer gates and credentials for one row.
type rehObsTBindingRun struct {
	obs        *hostObserver
	ctx        context.Context
	cancel     context.CancelFunc
	listener   *rehObsTBindingListener
	peer       *rehObsTBindingConn
	cred       *net.UnixConn
	otherEnd   *os.File
	acceptDone chan struct{}
	joined     chan struct{}
	runner     *rehObsTBindingRunner
	lookupDone chan struct{}
	lookupErr  error
}

func rehObsTStartBinding(t *testing.T, obs *hostObserver, withPeer bool, onClose func()) *rehObsTBindingRun {
	t.Helper()
	rehObsTInstall(t, "observer binding fixture")
	ctx, cancel := context.WithCancel(t.Context())
	r := &rehObsTBindingRun{
		obs: obs, ctx: ctx, cancel: cancel,
		listener: &rehObsTBindingListener{
			rehObsTPipeListener: &rehObsTPipeListener{conns: make(chan net.Conn, 1), closed: make(chan struct{})},
			fault:               errors.New("accept fault injected by the listener"),
		},
	}
	t.Cleanup(func() { r.abort(t) })
	if withPeer {
		fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("create credential socket pair: %v", err)
		}
		original := os.NewFile(uintptr(fds[0]), "credential socket")
		r.otherEnd = os.NewFile(uintptr(fds[1]), "credential peer")
		conn, err := net.FileConn(original)
		_ = original.Close()
		if err != nil {
			t.Fatalf("duplicate credential socket: %v", err)
		}
		r.cred = conn.(*net.UnixConn)
		p := &rehObsTBindingConn{
			rehObsTPipeConn: &rehObsTPipeConn{cred: r.cred, closed: make(chan struct{})},
			credentialed:    make(chan struct{}),
			atDeadline:      make(chan struct{}),
			deadlineGate:    make(chan struct{}),
			atClose:         make(chan struct{}),
			closeGate:       make(chan struct{}),
			onClose:         onClose,
		}
		p.allowDeadline = sync.OnceFunc(func() { close(p.deadlineGate) })
		p.allowClose = sync.OnceFunc(func() { close(p.closeGate) })
		r.peer = p
		r.listener.conns <- p
	}
	r.acceptDone, r.joined = make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	go func() {
		obs.serveSocket(ctx, r.listener, &wg)
		close(r.acceptDone)
		wg.Wait()
		close(r.joined)
	}()
	return r
}

func (r *rehObsTBindingRun) abort(t *testing.T) {
	t.Helper()
	r.cancel()
	if r.peer != nil {
		r.peer.allowDeadline()
		r.peer.allowClose()
	}
	if r.runner != nil {
		r.runner.releaseAll()
	}
	_ = r.listener.Close()
	if r.peer != nil {
		// Wake any endpoint I/O without running the observer-facing close hook on the cleanup goroutine.
		_ = r.peer.rehObsTPipeConn.Close()
	}
	for what, done := range map[string]<-chan struct{}{"host and peer": r.joined, "binding lookup": r.lookupDone} {
		if done != nil && !rehObsTWaitBound(done) {
			rehObsTLeak(t)
			t.Errorf("%s did not join during cleanup within %v", what, rehObsTBound)
		}
	}
	if rehObsTLeaked(t) {
		return
	}
	if r.cred != nil {
		_ = r.cred.Close()
	}
	if r.otherEnd != nil {
		_ = r.otherEnd.Close()
	}
}

func (r *rehObsTBindingRun) seal(fault bool) {
	r.listener.tripped.Store(fault)
	_ = r.listener.Close()
}

func (r *rehObsTBindingRun) lookup(answer string) {
	runner := newRehObsTRunner(r.obs.unitService)
	runner.cgroup = answer + "\n"
	runner.cgEntered, runner.cgGate = make(chan struct{}), make(chan struct{})
	r.runner = &rehObsTBindingRunner{rehObsTRunner: runner}
	r.lookupDone = make(chan struct{})
	go func() {
		defer close(r.lookupDone)
		r.lookupErr = r.obs.bindUnitCgroup(r.ctx, r.runner, launchIdentity{Unit: r.obs.unitService})
	}()
}

func (r *rehObsTBindingRun) awaitPeer(t *testing.T, bound bool) {
	t.Helper()
	rehObsTAwait(t, r.peer.credentialed, "the host's kernel credential read")
	if bound {
		rehObsTAwait(t, r.peer.atDeadline, "the idle deadline before first-read admission")
	} else {
		synctest.Wait()
	}
	select {
	case <-r.peer.atClose:
		t.Fatal("peer started closing before the listener was sealed")
	default:
	}
	if got := r.peer.deadlineStarted.Load(); got != bound {
		t.Fatalf("peer reached its first-read deadline setter = %v, want %v", got, bound)
	}
	if got := r.peer.reads.Load(); got != 0 {
		t.Fatalf("read calls before the seal = %d, want 0", got)
	}
}

func (r *rehObsTBindingRun) joinPeer(t *testing.T) {
	t.Helper()
	r.peer.allowClose()
	rehObsTAwait(t, r.joined, "the host socket's join after releasing the peer close")
	if r.peer.deadlineExpired.Load() || r.peer.closeExpired.Load() {
		t.Fatalf("peer gate expired before release (deadline %v, close %v)", r.peer.deadlineExpired.Load(), r.peer.closeExpired.Load())
	}
}

func TestObserverFaultWhileBinding(t *testing.T) {
	type closeState struct {
		Class       string
		AcceptFault bool
	}
	tests := map[string]struct {
		fault     bool
		inspect   bool
		wantGate  string
		checkRead bool
	}{
		"error: the accept refusal is sticky at the first fault-induced peer close":          {fault: true, inspect: true},
		"error: the final gate refuses transport after a fault while binding is pending":     {fault: true, wantGate: "transport"},
		"error: an accept fault closes the peer waiting for its binding unread":              {fault: true, checkRead: true},
		"success: a deliberate listener seal closes the peer waiting for its binding unread": {checkRead: true},
	}
	self := rehObsTSelf(t)
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obs := newHostObserver(observeConfig{serviceUID: self.UID}, privateOriginal{Test: self.Image}, "runner.service", -1, -1, -1, -1)
				obs.unitCaptured = true
				var sticky error
				var atClose func()
				if tt.inspect {
					atClose = func() {
						obs.errMu.Lock()
						defer obs.errMu.Unlock()
						sticky = obs.observerErr
					}
				}
				r := rehObsTStartBinding(t, obs, true, atClose)
				r.awaitPeer(t, false)
				r.seal(tt.fault)
				rehObsTAwait(t, r.peer.atClose, "the first close of the unbound peer")
				if tt.inspect {
					want := closeState{Class: "transport", AcceptFault: true}
					got := closeState{Class: rehObsTClass(sticky), AcceptFault: errors.Is(sticky, r.listener.fault)}
					if diff := gocmp.Diff(want, got); diff != "" {
						t.Errorf("sticky refusal at first close (-want +got):\n%s", diff)
					}
				}
				r.joinPeer(t)
				if tt.wantGate != "" {
					err := observePostJoinGate(obs, nil)
					if diff := gocmp.Diff(tt.wantGate, rehObsTClass(err)); diff != "" {
						t.Errorf("post-join gate class (-want +got):\n%s\nerror: %v", diff, err)
					}
				}
				if tt.checkRead {
					if diff := gocmp.Diff(int32(0), r.peer.reads.Load()); diff != "" {
						t.Errorf("read calls on the unbound peer (-want +got):\n%s", diff)
					}
				}
			})
		})
	}
}

func TestObserverPendingBindingSeal(t *testing.T) {
	const (
		unit   = "runner.service"
		before = "/first.slice/runner.service"
		answer = "/second.slice/runner.service"
	)
	tests := map[string]struct {
		fault bool
		bound bool
		live  bool
		empty bool
	}{
		"error: a pending answer cannot bind after a deliberate listener seal":      {},
		"error: a pending answer cannot bind after an accept fault":                 {fault: true},
		"success: a deliberate listener seal retains the earlier binding":           {bound: true},
		"success: an accept fault retains the earlier binding":                      {fault: true, bound: true},
		"success: the same pending answer binds while the listener is live":         {live: true},
		"error: a pending answer cannot bind after a deliberate seal without peers": {empty: true},
		"error: a pending answer cannot bind after an accept fault without peers":   {fault: true, empty: true},
		"success: a deliberate seal without peers retains the earlier binding":      {bound: true, empty: true},
		"success: an accept fault without peers retains the earlier binding":        {fault: true, bound: true, empty: true},
	}
	self := rehObsTSelf(t)
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obs := newHostObserver(observeConfig{serviceUID: self.UID}, privateOriginal{Test: self.Image}, unit, -1, -1, -1, -1)
				binding := func() string {
					obs.bindMu.Lock()
					defer obs.bindMu.Unlock()
					return obs.cgroupRel
				}
				withPeer := !tt.live && !tt.empty
				want := ""
				if tt.bound {
					want = before
					if withPeer {
						rehObsTSetPeerCgroup(t, before)
					}
					if err := obs.publishCgroup(t.Context(), before); err != nil {
						t.Fatalf("publish the earlier binding %q: %v", before, err)
					}
				}
				r := rehObsTStartBinding(t, obs, withPeer, nil)
				if withPeer {
					r.awaitPeer(t, tt.bound)
				}
				r.lookup(answer)
				rehObsTAwait(t, r.runner.cgEntered, "the pending lookup's entry")
				if !tt.live {
					r.seal(tt.fault)
					if withPeer {
						if tt.bound && !tt.fault {
							// A deliberate seal lets the bound worker reach its own read decision and close itself.
							rehObsTAwait(t, r.acceptDone, "the deliberate seal before releasing the worker's read decision")
							r.peer.allowDeadline()
						}
						rehObsTAwait(t, r.peer.atClose, "the registered peer to enter its held close")
					} else {
						rehObsTAwait(t, r.joined, "the host socket's join before answering the lookup")
					}
					if diff := gocmp.Diff(want, binding()); diff != "" {
						t.Errorf("binding at the seal, before the answer (-want +got):\n%s", diff)
					}
				}
				r.runner.openCgGate()
				rehObsTAwait(t, r.lookupDone, "the pending lookup's return")
				if !r.runner.delivered || r.ctx.Err() != nil {
					t.Fatalf("lookup delivered the valid answer = %v, caller error = %v, want true and nil", r.runner.delivered, r.ctx.Err())
				}
				if tt.live {
					if got := binding(); got != answer || r.lookupErr != nil {
						t.Errorf("live answer binding = %q with error %v, want %q and nil", got, r.lookupErr, answer)
					}
					return
				}
				if withPeer && (r.peer.isClosed() || r.peer.closeExpired.Load()) {
					t.Fatal("registered peer's close did not stay held until the lookup returned")
				}
				if diff := gocmp.Diff(want, binding()); diff != "" {
					t.Errorf("binding after the late answer (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff("unit", rehObsTClass(r.lookupErr)); diff != "" {
					t.Errorf("late binding refusal class (-want +got):\n%s\nerror: %v", diff, r.lookupErr)
				}
				if withPeer {
					r.peer.allowDeadline()
					r.joinPeer(t)
				}
			})
		})
	}
}

func TestObserverFirstReadSealed(t *testing.T) {
	tests := map[string]struct {
		fault bool
		class string
	}{
		"success: a deliberate seal prevents the unadmitted first read after binding": {},
		"error: an accept fault prevents the unadmitted first read after binding":     {fault: true, class: "transport"},
	}
	self := rehObsTSelf(t)
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obs := newHostObserver(observeConfig{serviceUID: self.UID}, privateOriginal{Test: self.Image}, "runner.service", -1, -1, -1, -1)
				obs.unitCaptured = true
				if err := obs.publishCgroup(t.Context(), self.Cgroup); err != nil {
					t.Fatalf("publish the peer's binding %q: %v", self.Cgroup, err)
				}
				r := rehObsTStartBinding(t, obs, true, nil)
				r.awaitPeer(t, true)
				r.seal(tt.fault)
				if tt.fault {
					rehObsTAwait(t, r.peer.atClose, "the accept fault to seal before closing the peer")
				} else {
					rehObsTAwait(t, r.acceptDone, "the deliberate seal before the first-read decision")
				}
				r.peer.allowDeadline()
				r.joinPeer(t)
				if diff := gocmp.Diff(int32(0), r.peer.reads.Load()); diff != "" {
					t.Errorf("read calls after the seal (-want +got):\n%s", diff)
				}
				err := observePostJoinGate(obs, nil)
				if got := rehObsTClass(err); got != tt.class || tt.class == "" && err != nil {
					t.Errorf("post-join gate class = %q, want %q; error: %v", got, tt.class, err)
				}
			})
		})
	}
}
