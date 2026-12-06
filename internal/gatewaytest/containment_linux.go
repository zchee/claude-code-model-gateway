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
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"
)

const linuxSANocldwait = 0x2

type containmentPlatform struct {
	savedSubreaper int
}

type linuxKernelSigaction struct {
	handler  uintptr
	flags    uintptr
	restorer uintptr
	mask     uint64
}

func setupContainment(ctx context.Context) (containmentPlatform, error) {
	if err := requireWaitableSIGCHLD(); err != nil {
		return containmentPlatform{}, err
	}
	wpid, _, werr := waitAnyNoHang()
	if !errors.Is(werr, unix.ECHILD) {
		return containmentPlatform{}, fmt.Errorf("containment requires no pre-existing children (wait-any %d, %w)", wpid, werr)
	}
	saved, err := getChildSubreaper()
	if err != nil {
		return containmentPlatform{}, fmt.Errorf("read saved child subreaper: %w", err)
	}
	if err := setAndVerifySubreaper(1); err != nil {
		_ = setAndVerifySubreaper(saved)
		return containmentPlatform{}, fmt.Errorf("enable child subreaper: %w", err)
	}
	if _, err := stableDirectChildPIDs(ctx); err != nil {
		return containmentPlatform{}, errors.Join(fmt.Errorf("preflight direct child enumeration: %w", err), setAndVerifySubreaper(saved))
	}
	return containmentPlatform{savedSubreaper: saved}, nil
}

// reserveStart runs start, which starts one direct child and returns its process number, while it holds the
// containment, and reserves that child for the waiter its caller runs: until release is called, End neither adopts nor
// reaps the child and runs no wait-any, so the child's status reaches that waiter alone. The caller calls release once
// its own Wait returned, on every path; later calls do nothing. Nothing is started once the containment ended.
func (c *Containment) reserveStart(start func() (int, error)) (release func(), err error) {
	if c == nil {
		return nil, errors.New("containment is nil")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return nil, errors.New("containment has already ended")
	}
	pid, err := start()
	if err != nil {
		return nil, err
	}
	if c.reserved == nil {
		c.reserved = make(map[int]struct{})
	}
	c.reserved[pid] = struct{}{}
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			delete(c.reserved, pid)
		})
	}, nil
}

func requireWaitableSIGCHLD() error {
	if signal.Ignored(unix.SIGCHLD) {
		return errors.New("containment requires waitable SIGCHLD, currently ignored")
	}
	if runtime.GOARCH == "amd64" || runtime.GOARCH == "arm64" {
		var oldact linuxKernelSigaction
		_, _, errno := unix.Syscall6(unix.SYS_RT_SIGACTION, uintptr(unix.SIGCHLD), 0, uintptr(unsafe.Pointer(&oldact)), unsafe.Sizeof(oldact.mask), 0, 0)
		if errno != 0 {
			return fmt.Errorf("inspect SIGCHLD disposition: %w", errno)
		}
		if oldact.handler == 1 || oldact.flags&linuxSANocldwait != 0 {
			return errors.New("containment requires waitable SIGCHLD without SIG_IGN or SA_NOCLDWAIT")
		}
	}
	return nil
}

func getChildSubreaper() (int, error) {
	var value int32
	if err := unix.Prctl(unix.PR_GET_CHILD_SUBREAPER, uintptr(unsafe.Pointer(&value)), 0, 0, 0); err != nil {
		return -1, err
	}
	return int(value), nil
}

func setAndVerifySubreaper(value int) error {
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, uintptr(value), 0, 0, 0); err != nil {
		return err
	}
	got, err := getChildSubreaper()
	if err != nil {
		return fmt.Errorf("reread child subreaper: %w", err)
	}
	if got != value {
		return fmt.Errorf("child subreaper verification mismatch: got %d, want %d", got, value)
	}
	return nil
}

func finishContainment(ctx context.Context, p containmentPlatform, read TokenReader, trackedSet, reapedSet, sparedSet map[int]struct{}) ([]int, bool, error) {
	var errs []error
	var survivors []int
	survivorSeen := make(map[int]struct{})
	unreapedAdopted := make(map[int]struct{})

	recordSurvivor := func(pid int) {
		if _, ok := trackedSet[pid]; ok {
			return
		}
		if _, ok := survivorSeen[pid]; !ok {
			survivorSeen[pid] = struct{}{}
			survivors = append(survivors, pid)
		}
	}

	canProve := len(sparedSet) == 0

	for {
		if ctx.Err() != nil {
			canProve = false
			errs = append(errs, fmt.Errorf("containment cleanup timed out: %w", ctx.Err()))
			break
		}
		pids, err := stableDirectChildPIDs(ctx)
		if err != nil {
			canProve = false
			errs = append(errs, fmt.Errorf("enumerate adopted children: %w", err))
			break
		}
		progressed := false
		for _, pid := range pids {
			if _, tracked := trackedSet[pid]; tracked {
				continue
			}
			if _, reaped := reapedSet[pid]; reaped {
				continue
			}
			if _, failed := unreapedAdopted[pid]; failed {
				continue
			}
			recordSurvivor(pid)
			reapedNow, ok, err := reapAdoptedChild(ctx, read, pid)
			if err != nil {
				errs = append(errs, err)
			}
			if !ok {
				canProve = false
			}
			if reapedNow {
				reapedSet[pid] = struct{}{}
				progressed = true
			} else {
				unreapedAdopted[pid] = struct{}{}
			}
		}
		if progressed {
			continue
		}
		if len(sparedSet) > 0 || len(unreapedAdopted) > 0 {
			canProve = false
			goto restore
		}

		wpid, _, werr := waitAnyNoHang()
		switch {
		case errors.Is(werr, unix.ECHILD):
			goto restore
		case werr != nil:
			canProve = false
			errs = append(errs, fmt.Errorf("wait-any check: %w", werr))
			goto restore
		case wpid > 0:
			if _, tracked := trackedSet[wpid]; !tracked {
				if _, reaped := reapedSet[wpid]; !reaped {
					recordSurvivor(wpid)
					reapedSet[wpid] = struct{}{}
				}
			}
			continue
		default:
			if err := sleepWithContext(ctx, containmentWaitInterval); err != nil {
				canProve = false
				errs = append(errs, fmt.Errorf("wait for remaining children: %w", err))
				goto restore
			}
		}
	}

restore:
	activeBit, err := getChildSubreaper()
	if err != nil {
		canProve = false
		errs = append(errs, fmt.Errorf("verify active child subreaper: %w", err))
	} else if activeBit != 1 {
		canProve = false
		errs = append(errs, fmt.Errorf("child subreaper changed during containment to %d", activeBit))
	}
	if err := setAndVerifySubreaper(p.savedSubreaper); err != nil {
		canProve = false
		errs = append(errs, fmt.Errorf("restore child subreaper to %d: %w", p.savedSubreaper, err))
	}
	proven := canProve && len(errs) == 0
	return survivors, proven, errors.Join(errs...)
}

func reapAdoptedChild(ctx context.Context, read TokenReader, pid int) (bool, bool, error) {
	if pid <= 1 || pid == os.Getpid() || pid > math.MaxInt32 {
		return false, false, fmt.Errorf("refuse invalid adopted pid %d", pid)
	}
	wpid, _, werr := waitPIDNoHang(pid)
	if werr != nil {
		return false, false, fmt.Errorf("wait adopted child %d: %w", pid, werr)
	}
	if wpid == pid {
		return true, true, nil
	}

	tok1, err1 := read(ctx, pid)
	if err1 != nil {
		if errors.Is(err1, fs.ErrNotExist) {
			if wpid2, _, werr2 := waitPIDNoHang(pid); werr2 == nil && wpid2 == pid {
				return true, true, nil
			}
			return false, false, fmt.Errorf("adopted child %d absent before verification: %w", pid, err1)
		}
		return false, false, fmt.Errorf("read start token for adopted child %d: %w", pid, err1)
	}
	if tok1 == "" {
		return false, false, fmt.Errorf("empty start token for adopted child %d", pid)
	}

	pids, err := stableDirectChildPIDs(ctx)
	if err != nil {
		return false, false, fmt.Errorf("reverify adopted child %d membership: %w", pid, err)
	}
	if !slices.Contains(pids, pid) {
		return false, false, fmt.Errorf("adopted child %d left kernel-owned direct children", pid)
	}
	wpid2, _, werr2 := waitPIDNoHang(pid)
	if werr2 != nil {
		return false, false, fmt.Errorf("reverify wait adopted child %d: %w", pid, werr2)
	}
	if wpid2 == pid {
		return true, true, nil
	}
	tok2, err2 := read(ctx, pid)
	if err2 != nil {
		if errors.Is(err2, fs.ErrNotExist) {
			if wpid3, _, werr3 := waitPIDNoHang(pid); werr3 == nil && wpid3 == pid {
				return true, true, nil
			}
		}
		return false, false, fmt.Errorf("recheck start token for adopted child %d: %w", pid, err2)
	}
	if tok2 != tok1 {
		return false, false, fmt.Errorf("adopted child %d start token changed before signal", pid)
	}

	killErr := unix.Kill(pid, unix.SIGKILL)
	if errors.Is(killErr, unix.ESRCH) {
		killErr = nil
	}
	_, waitErr := waitPIDBounded(ctx, pid)
	if waitErr != nil {
		return false, false, errors.Join(killErr, fmt.Errorf("reap adopted child %d: %w", pid, waitErr))
	}
	if killErr != nil {
		return true, false, killErr
	}
	return true, true, nil
}
