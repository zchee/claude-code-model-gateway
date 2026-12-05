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

//go:build process && linux && !android

package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

const (
	// rehObsTPeerHelper is the helper that connects to an observer socket as a second process.
	rehObsTPeerHelper = "observer-peer"
	// rehObsTPeerResult is the file the helper writes its outcome to in its fixture directory.
	rehObsTPeerResult = "observer-peer-result"
	// rehObsTPeerReplyCap is the most reply bytes the helper keeps; one more is reported, not read.
	rehObsTPeerReplyCap = 4 << 10
	// rehObsTChildResultCap is the most result bytes the parent reads; one more is a refusal.
	rehObsTChildResultCap = 4 << 10
	// rehObsTChildOutputCap is the most combined output bytes the parent keeps of a helper.
	rehObsTChildOutputCap = 64 << 10
	// rehObsTChildLimit is the fixture deadline of a helper: RunFixtureWithin kills it there and reaps it.
	rehObsTChildLimit = 10 * time.Second
	// rehObsTPeerDeadline is the helper's own deadline for its socket in modes send and silent.
	rehObsTPeerDeadline = 3 * time.Second
	// rehObsTHolding is the line a helper in mode hold writes once it holds its connection.
	rehObsTHolding = "holding\n"
)

// errRehObsTOverCap is a helper result past rehObsTChildResultCap.
var errRehObsTOverCap = errors.New("the helper result is over its cap")

// rehObsTPeerOutcome dials path and, in mode send, writes one frame and reads one reply line; in mode silent it writes
// nothing and reads until the server closes or its deadline passes. In mode hold it writes rehObsTHolding and then
// reads with no deadline of its own, so it never ends by itself before the fixture deadline: only that deadline, or the
// fixture's release of its connection, ends it. Every socket call is checked, and a reply is kept only up to
// rehObsTPeerReplyCap bytes.
func rehObsTPeerOutcome(path, mode string) string {
	conn, err := (&net.Dialer{Timeout: rehObsTPeerDeadline}).Dial("unix", path)
	if err != nil {
		return "dial failed\n"
	}
	defer func() { _ = conn.Close() }()
	if mode != "hold" {
		if err := conn.SetDeadline(time.Now().Add(rehObsTPeerDeadline)); err != nil {
			return "deadline failed\n"
		}
	}
	if mode == "hold" {
		if _, err := conn.Write([]byte(rehObsTHolding)); err != nil {
			return "write failed\n"
		}
	}
	if mode == "send" {
		if _, err := conn.Write([]byte(`{"op":"slot_begin","case":"hosts"}` + "\n")); err != nil {
			return "write failed\n"
		}
	}
	reply := make([]byte, 0, 64)
	buf := make([]byte, 64)
	var rerr error
	for {
		n, err := conn.Read(buf)
		reply = append(reply, buf[:n]...)
		if len(reply) > rehObsTPeerReplyCap {
			return "reply over the cap\n"
		}
		if err != nil || (mode == "send" && bytes.HasSuffix(reply, []byte("\n"))) {
			rerr = err
			break
		}
	}
	if mode == "hold" {
		return "released\n"
	}
	closed := errors.Is(rerr, io.EOF) || errors.Is(rerr, unix.ECONNRESET)
	return fmt.Sprintf("reply=%q closed=%t\n", reply, closed)
}

// rehObsTHelpers are the subprocess helpers of the package's process rows, by name. A process file registers its own
// helpers in a package-level variable's initializer, var _ = rehObsTRegisterHelper(name, helper), so a new process
// file adds helpers without editing this one; TestGatewayFixtureHelper dispatches every registered helper.
var rehObsTHelpers = map[string]gatewaytest.HelperFunc{}

// rehObsTRegisterHelper registers helper under name during package initialization and reports true. A second
// registration of a name panics there, before any test runs.
func rehObsTRegisterHelper(name string, helper gatewaytest.HelperFunc) bool {
	if _, dup := rehObsTHelpers[name]; dup {
		panic("the gateway fixture helper " + name + " is registered twice")
	}
	rehObsTHelpers[name] = helper
	return true
}

var _ = rehObsTRegisterHelper(rehObsTPeerHelper, rehObsTPeerHelperRun)

// rehObsTPeerHelperRun is the observer peer helper: it takes the socket path and a mode and writes its outcome to
// rehObsTPeerResult in its fixture directory.
func rehObsTPeerHelperRun(t testing.TB, args []string) {
	if len(args) != 2 || !strings.Contains(" send silent hold flood ", " "+args[1]+" ") {
		t.Fatalf("the observer peer helper takes the socket path and send, silent, hold or flood, got %q", args)
	}
	result := ""
	switch args[1] {
	case "flood":
		// Fixture-owned excess: a result one byte over the parent's cap and output one byte over its cap.
		result = strings.Repeat("r", rehObsTChildResultCap+1)
		if _, err := os.Stdout.Write(bytes.Repeat([]byte("o"), rehObsTChildOutputCap+1)); err != nil {
			t.Fatal(err)
		}
	default:
		result = rehObsTPeerOutcome(args[0], args[1])
	}
	if err := os.WriteFile(rehObsTPeerResult, []byte(result), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, maps.Clone(rehObsTHelpers))
}

// rehObsTCappedBuffer keeps at most limit bytes of what is written to it and records whether more was offered; every
// write succeeds in full, so the child never sees a short write.
type rehObsTCappedBuffer struct {
	mu    sync.Mutex
	limit int
	buf   bytes.Buffer
	over  bool
}

func (b *rehObsTCappedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if room := b.limit - b.buf.Len(); len(p) > room {
		b.buf.Write(p[:max(room, 0)])
		b.over = true
		return len(p), nil
	}
	b.buf.Write(p)
	return len(p), nil
}

// kept returns the kept bytes and whether more was offered.
func (b *rehObsTCappedBuffer) kept() (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String(), b.over
}

// rehObsTChild is a helper child the row owns: started on its own goroutine through RunFixtureWithin, which applies
// the fixture deadline, kills the child there and returns only after waiting for it. Its combined output is kept up
// to rehObsTChildOutputCap bytes.
type rehObsTChild struct {
	dir string
	out *rehObsTCappedBuffer
	// cmd is the helper's command; its ProcessState is read only after done.
	cmd *exec.Cmd
	// done is closed once RunFixtureWithin returned; err is its result, read only after done.
	done   chan struct{}
	err    error
	reaped atomic.Bool
	// reap is the owned reaping path, used by the row and registered at cleanup before the child starts: it joins
	// RunFixtureWithin within the fixture deadline and one bound.
	reap func() bool
}

// rehObsTReaper returns the reaping path of a child whose completion closes done: it returns true once done is closed,
// and false, after calling leak, when done is not closed within limit and one bound. Its first result is final.
func rehObsTReaper(done <-chan struct{}, limit time.Duration, leak func()) func() bool {
	return sync.OnceValue(func() bool {
		ok := rehObsTWaitWithin(done, limit+rehObsTBound)
		if !ok {
			leak()
		}
		return ok
	})
}

// rehObsTClosed reports whether ch is already closed, without waiting.
func rehObsTClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// rehObsTWaitWithin reports whether ch is closed within d, with one timer and no further receive.
func rehObsTWaitWithin(ch <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	}
}

// rehObsTStartChild starts the observer peer helper with args.
func rehObsTStartChild(t *testing.T, args ...string) *rehObsTChild {
	t.Helper()
	env := gatewaytest.NewEnv(rehEvTRoot(t), nil, nil, nil)
	cmd, err := env.HelperCommand(t, rehObsTPeerHelper, args...)
	if err != nil {
		t.Fatal(err)
	}
	c := &rehObsTChild{dir: cmd.Dir, out: &rehObsTCappedBuffer{limit: rehObsTChildOutputCap}, cmd: cmd, done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = c.out, c.out
	c.reap = rehObsTReaper(c.done, rehObsTChildLimit, func() { rehObsTLeak(t) })
	launched := false
	// The independent completion fallback is installed before the launch and runs after the reaping path's cleanup on
	// every exit of the row, fatal ones included: it waits for RunFixtureWithin's real return itself, never through the
	// reaping path.
	t.Cleanup(func() {
		if launched && !rehObsTWaitWithin(c.done, rehObsTChildLimit+rehObsTBound) {
			rehObsTLeak(t)
			t.Errorf("the helper child did not complete within %v", rehObsTChildLimit+rehObsTBound)
		}
	})
	t.Cleanup(func() {
		if launched && !c.reap() {
			t.Errorf("the helper child was not reaped within %v", rehObsTChildLimit+rehObsTBound)
		}
	})
	launched = true
	go func() {
		defer close(c.done)
		c.err = env.RunFixtureWithin(cmd, rehObsTChildLimit)
		c.reaped.Store(true)
	}()
	return c
}

// result reads the helper's result file, at most rehObsTChildResultCap bytes of it; more is errRehObsTOverCap.
func (c *rehObsTChild) result() (string, error) {
	f, err := os.Open(filepath.Join(c.dir, rehObsTPeerResult))
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, rehObsTChildResultCap+1))
	if err != nil {
		return "", err
	}
	if len(data) > rehObsTChildResultCap {
		return "", errRehObsTOverCap
	}
	return string(data), nil
}

func TestServeObserverSocketSecondProcess(t *testing.T) {
	rehObsTSocketParent(t)
	self := rehObsTSelf(t)
	const frame = `{"op":"slot_begin","case":"hosts"}` + "\n"
	tests := map[string]struct {
		admit      observerAdmission
		mode       string
		wantResult string
		wantCalls  int
		wantReads  []int32
	}{
		"success: a second process with the admitted uid, cgroup and image is read and answered": {
			admit: observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: self.Image}, mode: "send",
			wantResult: "reply=\"{\\\"ok\\\":true}\\n\" closed=false\n", wantCalls: 1,
		},
		"error: a silent second process whose image is not the admitted image is closed without a read": {
			admit: observerAdmission{UID: self.UID, Cgroup: self.Cgroup, Image: strings.Repeat("0", 64)}, mode: "silent",
			wantResult: "reply=\"\" closed=true\n", wantReads: []int32{0},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ln, path := rehObsTListen(t)
			w := &rehObsTWatchListener{Listener: ln}
			s := rehObsTServe(t, w, tt.admit, rehObsTLimits(), nil)
			child := rehObsTStartChild(t, path, tt.mode)
			if !child.reap() || !rehObsTClosed(child.done) {
				t.Fatalf("the helper child was not reaped within %v; nothing of it is read", rehObsTChildLimit+rehObsTBound)
			}
			output, _ := child.out.kept()
			if child.err != nil {
				t.Fatalf("observer peer helper: %v\n%s", child.err, output)
			}
			result, err := child.result()
			if err != nil {
				t.Fatalf("read the helper's result: %v\n%s", err, output)
			}
			if result != tt.wantResult {
				t.Fatalf("second process result = %q, want %q", result, tt.wantResult)
			}
			calls := s.calls()
			if len(calls) != tt.wantCalls {
				t.Fatalf("handler calls = %+v, want %d", calls, tt.wantCalls)
			}
			for _, call := range calls {
				if call.Peer.PID == self.PID || call.Peer.UID != self.UID || call.Peer.Cgroup != self.Cgroup || call.Peer.Image != self.Image || call.Line != frame {
					t.Fatalf("handler call %+v is not the second process's frame", call)
				}
			}
			if tt.wantReads != nil {
				if diff := gocmp.Diff(tt.wantReads, w.reads()); diff != "" {
					t.Fatalf("server reads of the refused connection mismatch (-want +got):\n%s", diff)
				}
			}
		})
	}
}

// rehObsTHoldSrv is a socket server of the row that accepts one connection, writes its reply and reads the
// helper's first line.
type rehObsTHoldSrv struct {
	path string
	// accepted is closed when the connection was accepted; read is closed when its first line was read or the read
	// failed, and first holds that line.
	accepted, read chan struct{}
	first          string
}

// rehObsTHoldServer accepts one connection on a fresh Unix socket of the row, writes reply to it without an LF when
// reply is not empty, and reads the helper's first line within the bound. The server's goroutine owns the connection:
// it keeps it open until the row's cleanup stops it and then closes it itself, also when it was accepted just as the
// cleanup began. The goroutine is joined at cleanup, and a failed deadline, write or read of the server fails the row.
func rehObsTHoldServer(t *testing.T, reply []byte) *rehObsTHoldSrv {
	t.Helper()
	ln, path := rehObsTListen(t)
	srv := &rehObsTHoldSrv{path: path, accepted: make(chan struct{}), read: make(chan struct{})}
	done, stop := make(chan struct{}), make(chan struct{})
	var serverErr error
	t.Cleanup(func() {
		close(stop)
		_ = ln.Close()
		if !rehObsTWaitBound(done) {
			rehObsTLeak(t)
			t.Error("the row's socket server did not return")
			return
		}
		if serverErr != nil {
			t.Errorf("the row's socket server: %v", serverErr)
		}
	})
	go func() {
		defer close(done)
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		close(srv.accepted)
		err = c.SetDeadline(time.Now().Add(rehObsTBound))
		if err == nil && len(reply) > 0 {
			_, err = c.Write(reply)
		}
		if err == nil {
			srv.first, err = bufio.NewReader(io.LimitReader(c, 64)).ReadString('\n')
		}
		serverErr = err
		close(srv.read)
		<-stop
	}()
	return srv
}

// TestObserverChildFixture proves the helper child fixture with fixture-owned synthetic input only: excess result
// and output bytes, an excess reply, and a helper that holds its connection with no deadline of its own, so only the
// fixture deadline of gatewaytest ends it: RunFixtureWithin must return that deadline's error after it killed and
// waited for the helper, and the owned reaping path must return only after that.
func TestObserverChildFixture(t *testing.T) {
	rehObsTSocketParent(t)
	type outcome struct {
		Reaped         bool
		ResultErr      bool
		ResultAbsent   bool
		Result         string
		OutputLen      int
		OutputOver     bool
		ReapedAtReturn bool
		DeadlineErr    bool
		Waited         bool
		Signaled       bool
	}
	tests := map[string]struct {
		mode  string
		reply []byte
		want  outcome
	}{
		"error: a helper result and output over their caps are refused and kept only up to the caps": {
			mode: "flood",
			want: outcome{Reaped: true, ResultErr: true, OutputLen: rehObsTChildOutputCap, OutputOver: true, ReapedAtReturn: true, Waited: true},
		},
		"error: a peer reply over the cap is reported by the helper, not read whole": {
			mode: "send", reply: bytes.Repeat([]byte("x"), rehObsTPeerReplyCap+1),
			want: outcome{Reaped: true, Result: "reply over the cap\n", ReapedAtReturn: true, Waited: true},
		},
		"success: a helper held past its fixture deadline is killed there and reaped before the fixture's reaping path returns": {
			mode: "hold",
			want: outcome{Reaped: true, ResultAbsent: true, ReapedAtReturn: true, DeadlineErr: true, Waited: true, Signaled: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(rehObsTSocketDir(t), "none.sock")
			var srv *rehObsTHoldSrv
			if tt.mode != "flood" {
				srv = rehObsTHoldServer(t, tt.reply)
				path = srv.path
			}
			child := rehObsTStartChild(t, path, tt.mode)
			if srv != nil {
				rehObsTAwait(t, srv.read, "the helper's first line")
				if tt.mode == "hold" && srv.first != rehObsTHolding {
					t.Fatalf("the helper's first line is %q, want %q: it does not hold its connection", srv.first, rehObsTHolding)
				}
			}
			var got outcome
			got.Reaped = child.reap()
			got.ReapedAtReturn = child.reaped.Load()
			// Nothing of the child is read before its real return.
			if !rehObsTWaitWithin(child.done, rehObsTChildLimit+rehObsTBound) {
				t.Fatalf("the helper child was not reaped within %v; nothing of it is read", rehObsTChildLimit+rehObsTBound)
			}
			got.DeadlineErr = errors.Is(child.err, context.DeadlineExceeded)
			if st := child.cmd.ProcessState; st != nil {
				got.Waited = true
				ws, ok := st.Sys().(syscall.WaitStatus)
				got.Signaled = ok && ws.Signaled()
			}
			output, over := child.out.kept()
			got.OutputLen, got.OutputOver = len(output), over
			result, err := child.result()
			got.Result, got.ResultErr, got.ResultAbsent = result, errors.Is(err, errRehObsTOverCap), errors.Is(err, os.ErrNotExist)
			if err != nil && !got.ResultErr && !got.ResultAbsent {
				t.Fatalf("read the helper's result: %v", err)
			}
			if tt.mode != "flood" {
				got.OutputLen, got.OutputOver = 0, false
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("helper child fixture outcome mismatch (-want +got):\n%s\nhelper error: %v", diff, child.err)
			}
		})
	}
}

// TestObserverChildReap proves the reaping path the helper child fixture shares on a completion signal the row
// controls, in a synctest bubble, so quiescence rather than a wall-clock window shows whether it returned: it does not
// return while the child has not completed, and once the child completed it returns and reports it reaped.
func TestObserverChildReap(t *testing.T) {
	type state struct {
		Returned bool
		Reaped   bool
		Leaked   bool
	}
	tests := map[string]struct {
		before, after state
	}{
		"success: the reaping path returns only after the child completed and then reports it reaped": {
			after: state{Returned: true, Reaped: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				done := make(chan struct{})
				var reaped, leaked atomic.Bool
				reap := rehObsTReaper(done, rehObsTChildLimit, func() { leaked.Store(true) })
				returned := make(chan struct{})
				go func() {
					defer close(returned)
					reaped.Store(reap())
				}()
				look := func() state {
					return state{Returned: rehObsTClosed(returned), Reaped: reaped.Load(), Leaked: leaked.Load()}
				}
				synctest.Wait()
				if diff := gocmp.Diff(tt.before, look()); diff != "" {
					t.Errorf("before the child completed (-want +got):\n%s", diff)
				}
				close(done)
				synctest.Wait()
				if diff := gocmp.Diff(tt.after, look()); diff != "" {
					t.Errorf("after the child completed (-want +got):\n%s", diff)
				}
			})
		})
	}
}
