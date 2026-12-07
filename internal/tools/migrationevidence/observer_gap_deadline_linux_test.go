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
	json "encoding/json/v2"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

const (
	deadlineFirst  = `{"op":"first"}` + "\n"
	deadlineSecond = `{"op":"second"}` + "\n"
	deadlineOK     = `{"ok":true}` + "\n"
	// The guards are virtual-time watchdogs, not the deadlines under test.
	deadlineBound = time.Hour
	deadlineGate  = 2 * deadlineBound
)

func recvDeadlineEvent[T any](t *testing.T, event <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-event:
		return v
	case <-time.After(deadlineBound):
		t.Fatalf("wanted %s; not observed within %v of virtual time", what, deadlineBound)
		var zero T
		return zero
	}
}

// newDeadlineGate holds an operation until the row releases it, also releasing it on any fatal path.
func newDeadlineGate(t *testing.T) (hold func() bool, release func()) {
	t.Helper()
	gate := make(chan struct{})
	release = sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)
	return func() bool {
		select {
		case <-gate:
			return true
		case <-time.After(deadlineGate):
			t.Errorf("fixture gate was still held after %v of virtual time", deadlineGate)
			return false
		}
	}, release
}

// deadlineListener can hold the underlying listener close after stop has committed.
type deadlineListener struct {
	*rehObsTPipeListener
	beforeClose func()
}

func (l *deadlineListener) Close() error {
	if l.beforeClose != nil {
		l.beforeClose()
	}
	return l.rehObsTPipeListener.Close()
}

type deadlineReply struct {
	Wire   string
	Writes int
}

// deadlineConn observes writes even after peer close. A write can be held after reaching a cumulative wire target,
// so delivery and the return of Write need not coincide, regardless of how a reply is packetized.
type deadlineConn struct {
	*rehObsTPipeConn
	input       []byte
	writeTarget int
	holdWrite   func() bool
	finishClose func()

	mu     sync.Mutex
	out    bytes.Buffer
	writes int
	held   bool
}

func (c *deadlineConn) Read(p []byte) (int, error) {
	if c.isClosed() {
		return 0, net.ErrClosed
	}
	if len(c.input) == 0 {
		return 0, io.EOF
	}
	n := copy(p, c.input)
	c.input = c.input[n:]
	return n, nil
}

func (c *deadlineConn) Close() error {
	c.mu.Lock()
	err := c.rehObsTPipeConn.Close()
	c.mu.Unlock()
	if c.finishClose != nil {
		c.finishClose()
	}
	return err
}

func (c *deadlineConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	c.writes++
	if c.isClosed() {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}
	n := len(p)
	if c.holdWrite != nil && !c.held {
		n = min(n, c.writeTarget-c.out.Len())
	}
	_, _ = c.out.Write(p[:n])
	shouldHold := c.holdWrite != nil && !c.held && c.out.Len() == c.writeTarget
	c.held = c.held || shouldHold
	c.mu.Unlock()
	if shouldHold && !c.holdWrite() {
		return n, net.ErrClosed
	}
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func (c *deadlineConn) reply() deadlineReply {
	c.mu.Lock()
	defer c.mu.Unlock()
	return deadlineReply{Wire: c.out.String(), Writes: c.writes}
}

// startDeadlineServer starts the real standalone server over a queued connection of the row. Its Close and the
// fixture gates unblock operations before the bounded cleanup join.
func startDeadlineServer(t *testing.T, ln *deadlineListener, conn *deadlineConn, admit observerAdmission, limits observerSocketLimits, handler observerHandler, release func()) (stop func(), done <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	joined := make(chan struct{})
	t.Cleanup(func() {
		release()
		cancel()
		_ = ln.rehObsTPipeListener.Close()
		_ = conn.rehObsTPipeConn.Close()
		recvDeadlineEvent(t, joined, "server join during cleanup")
	})
	ln.conns <- conn
	go func() {
		defer close(joined)
		result <- serveObserverSocket(ctx, ln, admit, limits, handler)
	}()
	return cancel, result
}

func newDeadlineConn(cred syscall.Conn, input string) (*deadlineListener, *deadlineConn) {
	ln := &deadlineListener{rehObsTPipeListener: &rehObsTPipeListener{conns: make(chan net.Conn, 1), closed: make(chan struct{})}}
	conn := &deadlineConn{rehObsTPipeConn: &rehObsTPipeConn{cred: cred, closed: make(chan struct{})}, input: []byte(input)}
	return ln, conn
}

func requireNoDeadlineSuccess(t *testing.T, wire string) {
	t.Helper()
	if wire == "" {
		return
	}
	line, ends := strings.CutSuffix(wire, "\n")
	var reply struct {
		OK    *bool  `json:"ok"`
		Error string `json:"error"`
	}
	err := json.Unmarshal([]byte(line), &reply, json.RejectUnknownMembers(true))
	if !ends || strings.ContainsRune(line, '\n') || err != nil || reply.OK == nil || *reply.OK || !knownObserveRefusal(observeRefusal(reply.Error)) {
		t.Errorf("late callback reply = %q (decode error %v), want no reply or one valid refusal", wire, err)
	}
}

func TestObserverCallbackDeadline(t *testing.T) {
	self := rehObsTSelf(t)
	admit := observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: self.Image}
	tests := map[string]struct {
		stopFirst, stopAfterClose, stopDuringCallback bool
		checkWire                                     bool
		want                                          observeRefusal
	}{
		"error: late callback success sends no success reply":                     {checkWire: true},
		"error: a callback that misses its own deadline records transport":        {want: "transport"},
		"success: deliberate stop alone records no refusal":                       {stopFirst: true},
		"error: stop preserves an earlier recorded deadline refusal":              {stopAfterClose: true, want: "transport"},
		"error: stop in progress does not mask an independently expired callback": {stopDuringCallback: true, checkWire: true, want: "transport"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cred := rehObsTCredSocket(t)
			synctest.Test(t, func(t *testing.T) {
				ln, conn := newDeadlineConn(cred, deadlineFirst)
				holdCallback, releaseCallback := newDeadlineGate(t)
				holdStop, releaseStop := newDeadlineGate(t)
				stopStarted := make(chan struct{})
				if tt.stopDuringCallback {
					signalStop := sync.OnceFunc(func() { close(stopStarted) })
					ln.beforeClose = func() {
						signalStop()
						holdStop()
					}
				}
				entered := make(chan context.Context, 1)
				callbackReturning := make(chan struct{})
				signalReturn := sync.OnceFunc(func() { close(callbackReturning) })
				handler := func(ctx context.Context, _ observerPeer, _ []byte) fenceResponse {
					defer signalReturn()
					select {
					case entered <- ctx:
					default:
					}
					holdCallback()
					return fenceResponse{OK: true}
				}
				stop, done := startDeadlineServer(t, ln, conn, admit, rehObsTLimits(), handler, func() {
					releaseCallback()
					releaseStop()
				})
				frameCtx := recvDeadlineEvent(t, entered, "the first callback to enter")
				if tt.stopFirst {
					stop()
				}
				recvDeadlineEvent(t, frameCtx.Done(), "the held callback's context to end")
				if tt.stopDuringCallback {
					// The deadline won independently, before the callback returned. Stop has committed when its
					// listener Close starts. The endpoint itself may close before or after that listener close.
					stop()
					recvDeadlineEvent(t, stopStarted, "stop to reach the held listener close")
				}
				releaseCallback()
				if tt.stopDuringCallback {
					recvDeadlineEvent(t, callbackReturning, "the expired callback to return during stop")
					synctest.Wait()
					releaseStop()
				}
				recvDeadlineEvent(t, conn.closed, "the endpoint to close after the callback")
				switch {
				case tt.stopAfterClose:
					stop()
				case !tt.stopFirst && !tt.stopDuringCallback:
					_ = ln.Close()
				}
				err := recvDeadlineEvent(t, done, "the server to return")
				if tt.checkWire {
					requireNoDeadlineSuccess(t, conn.reply().Wire)
				}
				if tt.want != "" {
					rehObsTRefused(t, err, string(tt.want))
				} else if tt.stopFirst && err != nil {
					t.Errorf("server after deliberate stop alone = %v, want nil", err)
				}
			})
		})
	}
}

func TestObserverOverflowPrefixDeadline(t *testing.T) {
	self := rehObsTSelf(t)
	admit := observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: self.Image}
	tests := map[string]struct {
		writeBytes           int
		holdWrite, atBound   bool
		checkCalls           bool
		checkWire, checkJoin bool
		checkCloseJoin       bool
		wantRefusal          bool
	}{
		"error: expiry closes the peer while its callback is still held":    {atBound: true},
		"error: expiry closes the peer while its reply write is still held": {holdWrite: true, atBound: true},
		"error: late callback success never attempts a reply":               {checkWire: true},
		"error: no further frame dispatches after a late callback":          {checkCalls: true},
		"error: no further frame dispatches after a late write completion":  {holdWrite: true, writeBytes: len(deadlineOK), checkCalls: true},
		"error: no further reply is written after expiry":                   {holdWrite: true, writeBytes: len(deadlineOK), checkWire: true},
		"error: callback expiry keeps the first stream refusal":             {wantRefusal: true},
		"error: write expiry keeps the first stream refusal":                {holdWrite: true, wantRefusal: true},
		"error: server completion joins the held callback":                  {checkJoin: true},
		"error: server completion joins the held reply write":               {holdWrite: true, checkJoin: true},
		"error: server completion joins the held endpoint close":            {checkCloseJoin: true},
		"success: bytes already written before expiry remain visible":       {holdWrite: true, writeBytes: 3, checkWire: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cred := rehObsTCredSocket(t)
			synctest.Test(t, func(t *testing.T) {
				// One read supplies both complete frames and the first byte outside the stream budget.
				ln, conn := newDeadlineConn(cred, deadlineFirst+deadlineSecond+"x")
				limits := rehObsTLimits()
				limits.MaxPeers = 1
				limits.MaxStream = int64(len(deadlineFirst) + len(deadlineSecond))
				limits.IOTimeout = 50 * time.Millisecond
				hold, release := newDeadlineGate(t)
				entered := make(chan struct{})
				var calls atomic.Int32
				if tt.holdWrite {
					conn.writeTarget = tt.writeBytes
					conn.holdWrite = func() bool {
						close(entered)
						return hold()
					}
				}
				handler := func(_ context.Context, _ observerPeer, _ []byte) fenceResponse {
					if calls.Add(1) == 1 && !tt.holdWrite {
						close(entered)
						hold()
					}
					return fenceResponse{OK: true}
				}
				holdClose, releaseClose := newDeadlineGate(t)
				if tt.checkCloseJoin {
					conn.finishClose = func() { holdClose() }
				}
				_, done := startDeadlineServer(t, ln, conn, admit, limits, handler, func() {
					release()
					releaseClose()
				})
				recvDeadlineEvent(t, entered, "the selected prefix operation to enter its gate")
				if tt.wantRefusal {
					// The extra peer incurs transport after the overflow is known but before the expired
					// prefix finishes. The cap refusal is recorded before its close is visible.
					extra := &rehObsTPipeConn{cred: cred, closed: make(chan struct{})}
					t.Cleanup(func() { _ = extra.Close() })
					ln.conns <- extra
					recvDeadlineEvent(t, extra.closed, "the extra peer refused at the connection cap")
				}
				if tt.atBound {
					// The bubble has not advanced since dispatch or entry into Write: there was always runnable
					// work. Let the configured prefix timer run, then let its closer settle at that same instant.
					<-time.After(limits.IOTimeout)
					synctest.Wait()
					if !conn.isClosed() {
						t.Fatalf("peer remains open at the %v prefix bound with its work held, want closed", limits.IOTimeout)
					}
				}
				recvDeadlineEvent(t, conn.closed, "prefix expiry to close the peer with work still held")
				atExpiry := conn.reply()
				if tt.checkWire && atExpiry.Wire != deadlineOK[:tt.writeBytes] {
					t.Errorf("reply bytes at prefix expiry = %q, want %q", atExpiry.Wire, deadlineOK[:tt.writeBytes])
				}
				if tt.checkJoin || tt.checkCloseJoin {
					// Seal acceptance without canceling the worker. The serving result must wait for whichever
					// of the held operations the row has not released yet.
					_ = ln.Close()
					if tt.checkJoin {
						deadlineStillJoining(t, done, "the held prefix operation")
					}
				}
				release()
				if tt.checkCloseJoin {
					deadlineStillJoining(t, done, "the endpoint close")
					releaseClose()
				}
				if tt.wantRefusal {
					// Allow the first worker to record any final error and unregister while the listener is
					// still open. A later non-credential-capable peer then independently incurs admission,
					// which distinguishes first-wins from last-wins even if the worker re-recorded stream.
					synctest.Wait()
					late := &rehObsTPipeConn{closed: make(chan struct{})}
					t.Cleanup(func() { _ = late.Close() })
					ln.conns <- struct{ net.Conn }{Conn: late}
					recvDeadlineEvent(t, late.closed, "the later peer refused for missing credentials")
					synctest.Wait()
				}
				_ = ln.Close()
				err := recvDeadlineEvent(t, done, "all released prefix work to join")
				if tt.checkCalls && calls.Load() != 1 {
					t.Errorf("prefix dispatched %d frames, want only the first", calls.Load())
				}
				if tt.checkWire {
					if diff := gocmp.Diff(atExpiry, conn.reply()); diff != "" {
						t.Errorf("reply bytes or attempts changed after prefix expiry (-at expiry +after join):\n%s", diff)
					}
				}
				if tt.wantRefusal {
					rehObsTRefused(t, err, "stream")
				}
			})
		})
	}
}

// deadlineStillJoining observes a forbidden return while a gate stays shut, using only the bubble's clock.
func deadlineStillJoining(t *testing.T, done <-chan error, work string) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("server returned %v while %s was still held, want it joined before return", err, work)
	case <-time.After(deadlineBound):
	}
}
