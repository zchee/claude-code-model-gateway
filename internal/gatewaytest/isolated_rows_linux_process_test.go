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
	"context"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// rowsChildExited is CLD_EXITED, the si_code of a child that exited normally (<signal.h>).
const rowsChildExited = 1

func TestDirectChildPIDsLinux(t *testing.T) {
	tests := map[string]struct {
		run func(t *testing.T)
	}{
		"success: an exited child that is not reaped is observed and its owner still collects its status": {
			run: rowsUnreaped,
		},
		"success: a child started by a thread other than the thread-group leader is observed": {
			run: func(t *testing.T) {
				runtime.LockOSThread()
				defer runtime.UnlockOSThread()
				if unix.Gettid() != unix.Getpid() {
					rowsNonLeaderStart(t)
					return
				}
				// This goroutine holds the leader thread while it waits for the nested test, so the nested test's
				// goroutine runs on another thread.
				t.Run("on a non-leader thread", func(t *testing.T) {
					runtime.LockOSThread()
					defer runtime.UnlockOSThread()
					rowsNonLeaderStart(t)
				})
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, tt.run)
	}
}

// rowsUnreaped releases a stand-in, witnesses with one non-consuming waitid on its own child that its exit is
// already waitable, observes it, and only then lets the owner make its one consuming wait.
func rowsUnreaped(t *testing.T) {
	rowsObserve(t, rowsCensus(t))
	deadline := time.Now().Add(nativeRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	child, peer := rowsStandIn(ctx, t)
	pid := child.cmd.Process.Pid
	if err := peer.Release(ctx); err != nil {
		t.Fatalf("UNDETERMINED: RELEASE failed, so the stand-in is not shown to exit: %v", err)
	}
	// WNOWAIT leaves the status for the owner. Without WNOHANG the call returns when the released stand-in has
	// exited; its own alarm bounds that.
	var info unix.Siginfo
	if err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil); err != nil {
		t.Fatalf("UNDETERMINED: no non-consuming witness that the stand-in's exit is waitable: %v", err)
	}
	if info.Signo != int32(unix.SIGCHLD) || info.Code != rowsChildExited {
		t.Fatalf("UNDETERMINED: the non-consuming witness reports signal %d code %d, not a normal exit", info.Signo, info.Code)
	}
	got := rowsCensus(t)
	// The exit was waitable before the observation; only a status nothing consumed since is left for the owner.
	if diff := gocmp.Diff(exitedWith(0), outcomeOf(child.consume(t))); diff != "" {
		t.Errorf("the owner's one wait after the observation did not collect the stand-in's exit 0 (-want +got):\n%s", diff)
	}
	rowsObserve(t, got, pid)
	rowsObserve(t, rowsCensus(t))
}

// rowsNonLeaderStart starts a stand-in from the calling goroutine's locked thread, which must not be the
// thread-group leader, finds it in that thread's own children list, and requires DirectChildPIDs to observe it
// while the thread is still locked.
func rowsNonLeaderStart(t *testing.T) {
	t.Helper()
	tid := unix.Gettid()
	if tid == unix.Getpid() {
		t.Fatalf("UNDETERMINED: the starting thread %d is the thread-group leader, so no child of a non-leader thread is witnessed", tid)
	}
	rowsObserve(t, rowsCensus(t))
	deadline := time.Now().Add(nativeRowLimit)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	child, peer := rowsStandIn(ctx, t)
	pid := child.cmd.Process.Pid
	children, err := os.ReadFile("/proc/self/task/" + strconv.Itoa(tid) + "/children")
	if err != nil {
		t.Fatalf("UNDETERMINED: the children list of the locked thread %d cannot be read: %v", tid, err)
	}
	if !slices.Contains(strings.Fields(string(children)), strconv.Itoa(pid)) {
		t.Fatalf("UNDETERMINED: the locked thread %d's own children list %q does not hold the stand-in %d", tid, children, pid)
	}
	got := rowsCensus(t)
	rowsJoinStandIn(ctx, t, child, peer, deadline)
	rowsObserve(t, got, pid)
	rowsObserve(t, rowsCensus(t))
}
