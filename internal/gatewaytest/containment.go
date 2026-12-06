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
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"slices"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	containmentCleanupTimeout  = 5 * time.Second
	containmentWaitInterval    = 5 * time.Millisecond
	containmentSnapshotRetries = 5
)

// ErrContainmentReservedWait identifies an End that ran while the waiter of a reserved child had not returned: End
// neither adopted nor reaped that child, ran no wait-any, and the report is not proven. The child and its disposal
// stay with its own waiter.
var ErrContainmentReservedWait = errors.New("containment ended while a reserved child's own wait was outstanding")

// ErrContainmentReserved identifies a Track of a child that is reserved for its own waiter: tracking it would give the
// containment's End a second wait on that child.
var ErrContainmentReserved = errors.New("child is reserved for its own waiter")

// TokenReader reads a nonempty start token for an already-owned, unreaped child.
type TokenReader func(ctx context.Context, pid int) (string, error)

type trackedChild struct {
	pid   int
	token string
}

// Containment is exclusive to one isolated launcher and its serialized wait owner.
type Containment struct {
	mu         sync.Mutex
	read       TokenReader
	tracked    []trackedChild
	trackedSet map[int]struct{}
	ended      bool
	report     ContainmentReport
	endErr     error
	platform   containmentPlatform
	// reserved are the children reserveStart started whose own waiter has not returned yet.
	reserved map[int]struct{}
}

// ChildEnd distinguishes ended by verified signal, already exited and reaped, reported absent, changed token, refused
// ownership and unconfirmed.
type ChildEnd string

const (
	// ChildEnded means the child was ended by a signal sent after its identity was verified, and then reaped.
	ChildEnded ChildEnd = "ended"
	// ChildExited means the child had already exited and was reaped without a signal.
	ChildExited ChildEnd = "exited"
	// ChildAbsent means the token reader reported the child absent; nothing was signalled.
	ChildAbsent ChildEnd = "absent"
	// ChildReplaced means the token reader returned another token than the one Track recorded; nothing was signalled.
	ChildReplaced ChildEnd = "replaced"
	// ChildRefused means the process number was not this process's own unreaped child; nothing was signalled.
	ChildRefused ChildEnd = "refused"
	// ChildUnconfirmed means the child's end could not be confirmed; it may still run.
	ChildUnconfirmed ChildEnd = "unconfirmed"
)

// ChildOutcome records the tracked lifetime, disposition, and actual kernel wait status if consumed.
type ChildOutcome struct {
	PID    int
	End    ChildEnd
	Waited bool
	Status syscall.WaitStatus
}

// ContainmentReport records tracked outcomes, observed adopted descendants, and proof of an empty tree.
type ContainmentReport struct {
	// Children has one outcome per tracked child.
	Children []ChildOutcome
	// Survivors are the descendants found after a tracked parent's exit, not those still alive after End.
	Survivors []int
	// Proven is true only when a kernel wait-any ended with no child left; it is always false on Darwin.
	Proven bool
}

// WithContainment establishes containment before fn starts children and ends it on every normal, error or unwind path.
func WithContainment(ctx context.Context, read TokenReader, fn func(*Containment) error) (ContainmentReport, error) {
	if ctx == nil {
		return ContainmentReport{}, errors.New("containment requires a non-nil context")
	}
	if read == nil {
		return ContainmentReport{}, errors.New("containment requires a non-nil token reader")
	}
	if fn == nil {
		return ContainmentReport{}, errors.New("containment requires a non-nil callback")
	}
	platform, err := setupContainment(ctx)
	if err != nil {
		return ContainmentReport{}, err
	}
	c := &Containment{
		read:       read,
		trackedSet: make(map[int]struct{}),
		platform:   platform,
	}
	defer func() {
		_, _ = c.End()
	}()
	cbErr := fn(c)
	report, endErr := c.End()
	if cbErr == nil {
		return report, endErr
	}
	if endErr == nil {
		return report, cbErr
	}
	return report, errors.Join(cbErr, endErr)
}

// Track verifies direct-child ownership and records the initial token of an independently identified child.
func (c *Containment) Track(ctx context.Context, pid int) error {
	if c == nil {
		return errors.New("containment is nil")
	}
	if ctx == nil {
		return errors.New("track requires a non-nil context")
	}
	if pid <= 1 || pid == os.Getpid() || pid > math.MaxInt32 {
		return fmt.Errorf("refuse invalid child pid %d", pid)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return errors.New("containment has already ended")
	}
	if _, dup := c.trackedSet[pid]; dup {
		return fmt.Errorf("child pid %d is already tracked", pid)
	}
	if _, reserved := c.reserved[pid]; reserved {
		return fmt.Errorf("%w: refuse to track child %d", ErrContainmentReserved, pid)
	}
	pids, err := stableDirectChildPIDs(ctx)
	if err != nil {
		return fmt.Errorf("verify direct child %d: %w", pid, err)
	}
	if !slices.Contains(pids, pid) {
		return fmt.Errorf("pid %d is not a direct child of this process", pid)
	}
	token, err := c.read(ctx, pid)
	if err != nil {
		return fmt.Errorf("read start token for child %d: %w", pid, err)
	}
	if token == "" {
		return fmt.Errorf("empty start token for child %d", pid)
	}
	c.trackedSet[pid] = struct{}{}
	c.tracked = append(c.tracked, trackedChild{pid: pid, token: token})
	return nil
}

// End verifies identities again, performs bounded cleanup once and returns the cached report and errors thereafter.
func (c *Containment) End() (ContainmentReport, error) {
	if c == nil {
		return ContainmentReport{}, errors.New("containment is nil")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return c.report, c.endErr
	}
	c.ended = true

	cleanupCtx, cancel := context.WithTimeout(context.Background(), containmentCleanupTimeout)
	defer cancel()

	c.report, c.endErr = c.endLocked(cleanupCtx)
	return c.report, c.endErr
}

func (c *Containment) endLocked(ctx context.Context) (ContainmentReport, error) {
	var errs []error
	directSet, dirErr := stableDirectChildSet(ctx)
	if dirErr != nil {
		errs = append(errs, fmt.Errorf("enumerate direct children at end: %w", dirErr))
	}

	outcomes := make([]ChildOutcome, 0, len(c.tracked))
	reapedSet := make(map[int]struct{}, len(c.tracked))
	sparedSet := make(map[int]struct{})
	for _, tc := range c.tracked {
		var outcome ChildOutcome
		var reaped bool
		var err error
		if dirErr != nil {
			outcome = ChildOutcome{PID: tc.pid, End: ChildUnconfirmed}
		} else {
			outcome, reaped, err = c.endTrackedChild(ctx, tc, directSet)
		}
		if err != nil {
			errs = append(errs, err)
		}
		if reaped {
			reapedSet[tc.pid] = struct{}{}
		} else {
			sparedSet[tc.pid] = struct{}{}
		}
		outcomes = append(outcomes, outcome)
	}

	skipSet := c.trackedSet
	if len(c.reserved) > 0 {
		// A reserved child belongs to its own waiter: the adopted-child scan skips it as it skips a tracked child, and
		// it holds the wait-any back as an unreaped tracked child does, so the report cannot be proven.
		skipSet = maps.Clone(c.trackedSet)
		pids := slices.Sorted(maps.Keys(c.reserved))
		for _, pid := range pids {
			skipSet[pid] = struct{}{}
			sparedSet[pid] = struct{}{}
		}
		errs = append(errs, fmt.Errorf("%w: children %v", ErrContainmentReservedWait, pids))
	}
	survivors, proven, finErr := finishContainment(ctx, c.platform, c.read, skipSet, reapedSet, sparedSet)
	if finErr != nil {
		errs = append(errs, finErr)
	}
	if len(errs) > 0 {
		proven = false
	}
	return ContainmentReport{
		Children:  outcomes,
		Survivors: survivors,
		Proven:    proven,
	}, errors.Join(errs...)
}

func (c *Containment) endTrackedChild(ctx context.Context, tc trackedChild, directSet map[int]struct{}) (ChildOutcome, bool, error) {
	if _, ok := directSet[tc.pid]; !ok {
		return ChildOutcome{PID: tc.pid, End: ChildRefused}, false, fmt.Errorf("tracked child %d is not an unreaped direct child", tc.pid)
	}
	wpid, ws, werr := waitPIDNoHang(tc.pid)
	if werr != nil {
		if errors.Is(werr, unix.ECHILD) {
			return ChildOutcome{PID: tc.pid, End: ChildRefused}, false, fmt.Errorf("tracked child %d has no waitable kernel child: %w", tc.pid, werr)
		}
		return ChildOutcome{PID: tc.pid, End: ChildUnconfirmed}, false, fmt.Errorf("wait tracked child %d: %w", tc.pid, werr)
	}
	if wpid == tc.pid {
		return ChildOutcome{PID: tc.pid, End: ChildExited, Waited: true, Status: ws}, true, nil
	}

	token, err := c.read(ctx, tc.pid)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if wpid2, ws2, werr2 := waitPIDNoHang(tc.pid); werr2 == nil && wpid2 == tc.pid {
				return ChildOutcome{PID: tc.pid, End: ChildExited, Waited: true, Status: ws2}, true, nil
			}
			return ChildOutcome{PID: tc.pid, End: ChildAbsent}, false, fmt.Errorf("tracked child %d absent at end: %w", tc.pid, err)
		}
		return ChildOutcome{PID: tc.pid, End: ChildUnconfirmed}, false, fmt.Errorf("read start token for tracked child %d at end: %w", tc.pid, err)
	}
	if token == "" {
		return ChildOutcome{PID: tc.pid, End: ChildUnconfirmed}, false, fmt.Errorf("empty start token for tracked child %d at end", tc.pid)
	}
	if token != tc.token {
		return ChildOutcome{PID: tc.pid, End: ChildReplaced}, false, fmt.Errorf("tracked child %d start token changed", tc.pid)
	}

	killErr := unix.Kill(tc.pid, unix.SIGKILL)
	if errors.Is(killErr, unix.ESRCH) {
		killErr = nil
	}
	ws, waitErr := waitPIDBounded(ctx, tc.pid)
	if waitErr != nil {
		return ChildOutcome{PID: tc.pid, End: ChildUnconfirmed}, false, errors.Join(killErr, fmt.Errorf("reap tracked child %d: %w", tc.pid, waitErr))
	}
	endKind := ChildExited
	if ws.Signaled() {
		endKind = ChildEnded
	}
	return ChildOutcome{PID: tc.pid, End: endKind, Waited: true, Status: ws}, true, killErr
}

func stableDirectChildPIDs(ctx context.Context) ([]int, error) {
	var lastErr error
	for attempt := range containmentSnapshotRetries {
		pids, err := directChildPIDs()
		if err == nil {
			return pids, nil
		}
		lastErr = err
		if attempt+1 < containmentSnapshotRetries {
			if sleepErr := sleepWithContext(ctx, containmentWaitInterval); sleepErr != nil {
				return nil, errors.Join(lastErr, sleepErr)
			}
		}
	}
	return nil, lastErr
}

func stableDirectChildSet(ctx context.Context) (map[int]struct{}, error) {
	pids, err := stableDirectChildPIDs(ctx)
	if err != nil {
		return nil, err
	}
	set := make(map[int]struct{}, len(pids))
	for _, pid := range pids {
		set[pid] = struct{}{}
	}
	return set, nil
}

func waitPIDNoHang(pid int) (int, syscall.WaitStatus, error) {
	for {
		var ws unix.WaitStatus
		wpid, err := unix.Wait4(pid, &ws, unix.WNOHANG, nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return wpid, syscall.WaitStatus(ws), err
	}
}

func waitAnyNoHang() (int, syscall.WaitStatus, error) {
	return waitPIDNoHang(-1)
}

func waitPIDBounded(ctx context.Context, pid int) (syscall.WaitStatus, error) {
	wpid, ws, err := waitPIDNoHang(pid)
	if err != nil {
		return 0, err
	}
	if wpid == pid {
		return ws, nil
	}
	ticker := time.NewTicker(containmentWaitInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ticker.C:
		}
		wpid, ws, err = waitPIDNoHang(pid)
		if err != nil {
			return 0, err
		}
		if wpid == pid {
			return ws, nil
		}
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
