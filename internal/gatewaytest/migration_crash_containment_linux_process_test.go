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

//go:build process && containment && linux

package gatewaytest_test

// The tests in this file start real processes inside a real containment. A containment whose end is unproven can leave
// a process of the test behind, so these tests build only with the containment tag, never in the process tier, and
// each runs alone in its own run boundary: hack/containment-leaves runs one test per go test process and per boundary,
// and verifies that the boundary was destroyed before it starts the next. When a containment end is unproven, the
// test binary stops at once with gatewaytest.ContainmentUnprovenMarker on standard error; that run has no verdict.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// TestMigrationCrashKillScope proves that the deliberate kill reaches the held child alone. Its descendant, which keeps
// the child's output open, survives the kill and bounds the capture drain; containment then ends it by its verified
// identity.
func TestMigrationCrashKillScope(t *testing.T) {
	tests := map[string]struct {
		helper string
	}{
		"success: the held child alone is killed and a descendant holding its output bounds the drain": {
			helper: "crash-descendant",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			env, work := crashTEnv(t)
			var writer crashTWriter
			probe := func(w crashTWriter) crashTLife { return crashTProbe(t.Context(), w) }
			report, err := gatewaytest.WithContainment(t.Context(), gatewaytest.ProcStartToken, func(c *gatewaytest.Containment) (rowErr error) {
				// The child is reserved in the containment for the harness's own waiter from its start.
				child, err := env.StartMigrationCrash(t, gatewaytest.MigrationCrashRequest{Helper: tt.helper, Dir: work, Limit: 30 * time.Second, Containment: c})
				if err != nil {
					return fmt.Errorf("start crash helper %s: %w", tt.helper, err)
				}
				// Installed before the first assertion; its teardown error is part of the row's result.
				defer func() { rowErr = errors.Join(rowErr, child.Close()) }()
				if f, err := child.Next(t.Context(), 20*time.Second); err != nil || f != crashTFrames[0] {
					return fmt.Errorf("Next = %v, %w; want %v", f, err, crashTFrames[0])
				}
				// The descendant that holds the child's output, identified by its own lifetime before the kill.
				if writer, err = crashTOnlyDescendant(t.Context(), child.PID()); err != nil {
					return fmt.Errorf("NO VERDICT: %w", err)
				}
				done := make(chan crashTKilled, 1)
				go func() {
					res, err := child.Kill()
					done <- crashTKilled{res, err}
				}()
				bound := time.NewTimer(gatewaytest.MigrationCrashDrain + 20*time.Second)
				defer bound.Stop()
				var k crashTKilled
				select {
				case k = <-done:
				case <-bound.C:
					return crashTKillExpiry(child.Exited(), writer, probe, c.End, done, 30*time.Second)
				}
				if k.err != nil || !k.res.KilledBySIGKILL() || !k.res.Deliberate {
					return fmt.Errorf("Kill = status %#x deliberate %t, %w; want SIGKILL, deliberate", uint32(k.res.Status), k.res.Deliberate, k.err)
				}
				if !k.res.StdoutHeld || !k.res.StderrHeld {
					return fmt.Errorf("streams held stdout=%t stderr=%t, want both reported held by the descendant", k.res.StdoutHeld, k.res.StderrHeld)
				}
				// The same lifetime survived the kill of its parent and is now this process's own child, adopted by
				// the containment.
				if life := probe(writer); life != crashTLive {
					return fmt.Errorf("descendant %d did not survive the kill of its parent: %v", writer.pid, life)
				}
				after, err := gatewaytest.DirectChildPIDs()
				if err != nil {
					return err
				}
				if !slices.Contains(after, writer.pid) {
					return fmt.Errorf("descendant %d was not adopted: direct children %v", writer.pid, after)
				}
				return nil
			})
			// An unproven end may have left a process of this test behind: the binary stops before any assertion.
			gatewaytest.StopUnlessContainmentProven(report, err)
			if err != nil {
				t.Fatalf("row: %v (containment report %+v)", err, report)
			}
			if !slices.Contains(report.Survivors, writer.pid) {
				t.Errorf("containment survivors %v do not name the descendant %d", report.Survivors, writer.pid)
			}
			if life := probe(writer); life != crashTGone {
				t.Errorf("descendant %d after containment ended: %v, want gone", writer.pid, life)
			}
		})
	}
}

// TestMigrationCrashReservedWait drives the kill-scope row's pre-confirm branch through the outer WithContainment: the
// row ends nothing and returns while the crash child's own wait is outstanding, and the containment end that follows
// must leave that child, reserved since its start, to the harness's waiter. The existing Track API is refused for the
// reserved child, so that End never waits for it a second time. The end is unproven by design; the binary goes on
// only once the harness's own waiter returned the child's status and neither the child nor any other child of this
// process is left.
func TestMigrationCrashReservedWait(t *testing.T) {
	tests := map[string]struct {
		helper string
	}{
		"error: a containment end on the pre-confirm branch leaves the reserved child to its own waiter": {
			helper: "crash-silent",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			env, work := crashTEnv(t)
			probe := func(w crashTWriter) crashTLife { return crashTProbe(t.Context(), w) }
			var child *gatewaytest.MigrationCrashChild
			var reserved crashTWriter
			var trackErr error
			report, err := gatewaytest.WithContainment(t.Context(), gatewaytest.ProcStartToken, func(c *gatewaytest.Containment) error {
				var err error
				child, err = env.StartMigrationCrash(t, gatewaytest.MigrationCrashRequest{Helper: tt.helper, Dir: work, Limit: 30 * time.Second, Containment: c})
				if err != nil {
					return fmt.Errorf("start crash helper %s: %w", tt.helper, err)
				}
				token, err := gatewaytest.ProcLiveStartToken(t.Context(), child.PID())
				if err != nil {
					return fmt.Errorf("child %d is not running: %w", child.PID(), err)
				}
				reserved = crashTWriter{pid: child.PID(), token: token}
				trackErr = c.Track(t.Context(), child.PID())
				// The child never reports and nothing signalled it, so its wait is outstanding: the row takes its
				// pre-confirm branch and ends nothing.
				return crashTKillExpiry(child.Exited(), crashTWriter{}, probe, c.End, make(chan crashTKilled), 0)
			})
			afterEnd := probe(reserved)
			// The harness's own waiter is joined: the abort's SIGKILL reaches the child, and its wait returns the status.
			var joined crashTKilled
			cleaned := false
			if child != nil {
				joined.res, joined.err = child.Abort()
				left, dirErr := gatewaytest.DirectChildPIDs()
				cleaned = joined.err == nil && joined.res.StatusKnown && probe(reserved) == crashTGone && dirErr == nil && len(left) == 0
			}
			if !cleaned {
				gatewaytest.StopUnlessContainmentProven(report, err)
			}
			if reserved.pid == 0 || !errors.Is(err, errCrashTIncomplete) {
				t.Fatalf("NO VERDICT: the row did not reach its pre-confirm branch with a running child: %v", err)
			}
			if !errors.Is(trackErr, gatewaytest.ErrContainmentReserved) {
				t.Errorf("Track of the reserved child = %v, want %v", trackErr, gatewaytest.ErrContainmentReserved)
			}
			if report.Proven {
				t.Errorf("containment report %+v is proven while the reserved child's own wait was outstanding", report)
			}
			if !errors.Is(err, gatewaytest.ErrContainmentReservedWait) {
				t.Errorf("WithContainment = %v, want %v", err, gatewaytest.ErrContainmentReservedWait)
			}
			if errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("WithContainment = %v: a wait-any ran while the reserved wait was outstanding", err)
			}
			if slices.Contains(report.Survivors, reserved.pid) {
				t.Errorf("containment survivors %v take the reserved child %d as adopted", report.Survivors, reserved.pid)
			}
			if afterEnd != crashTLive {
				t.Errorf("reserved child %d after the containment end: %v, want it still running for its own waiter", reserved.pid, afterEnd)
			}
			if joined.err != nil || !joined.res.KilledBySIGKILL() || joined.res.Deliberate {
				t.Errorf("the harness's own wait = SIGKILL %t deliberate %t, %v; want the abort's SIGKILL status", joined.res.KilledBySIGKILL(), joined.res.Deliberate, joined.err)
			}
		})
	}
}

// crashTProbe reports whether the lifetime w names still runs: gone once its process is absent, a zombie or another
// process, unknown when w names no process or its token cannot be read for another reason.
func crashTProbe(ctx context.Context, w crashTWriter) crashTLife {
	if w.pid <= 0 {
		return crashTUnknown
	}
	token, err := gatewaytest.ProcLiveStartToken(ctx, w.pid)
	switch {
	case err == nil && token == w.token:
		return crashTLive
	case err == nil || errors.Is(err, fs.ErrNotExist):
		return crashTGone
	}
	return crashTUnknown
}

// crashTOnlyDescendant identifies the one child of pid, read from every task of pid, by its process number and start
// token.
func crashTOnlyDescendant(ctx context.Context, pid int) (crashTWriter, error) {
	tasks, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	if err != nil {
		return crashTWriter{}, err
	}
	var kids []int
	for _, task := range tasks {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/task/%s/children", pid, task.Name()))
		if err != nil {
			return crashTWriter{}, err
		}
		for field := range strings.FieldsSeq(string(data)) {
			kid, err := strconv.Atoi(field)
			if err != nil {
				return crashTWriter{}, fmt.Errorf("child %q of %d: %w", field, pid, err)
			}
			if !slices.Contains(kids, kid) {
				kids = append(kids, kid)
			}
		}
	}
	if len(kids) != 1 {
		return crashTWriter{}, fmt.Errorf("children %v of %d, want exactly the one descendant", kids, pid)
	}
	token, err := gatewaytest.ProcLiveStartToken(ctx, kids[0])
	if err != nil {
		return crashTWriter{}, fmt.Errorf("descendant %d of %d: %w", kids[0], pid, err)
	}
	return crashTWriter{pid: kids[0], token: token}, nil
}
