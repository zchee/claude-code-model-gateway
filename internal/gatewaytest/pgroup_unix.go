// Copyright 2026 The claude-model-gateway Authors.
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

//go:build unix

package gatewaytest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

type pgroupRunResult struct {
	started        bool
	canceledByCmd  bool
	err            error
	observationErr error
}

type pgroupGuard struct {
	mu            sync.Mutex
	process       *os.Process
	pid           int
	pgid          int
	selfPGID      int
	allowGroup    bool
	killed        bool
	reaped        bool
	canceledByCmd bool
	origCancel    func() error
}

func pgroupKillAllowed(pid, pgid, selfPGID int) bool {
	return pid > 1 && pgid > 1 && pgid == pid && pgid != selfPGID
}

// runCommandWithProcessGroup starts cmd in a process group of its own and waits for it. Once Start returned without
// error and the cancellation of ctx is armed, it calls each non-nil started on this goroutine, before the wait.
// A non-nil observationErr in the result means the runner could not observe the child's exit before Wait.
// The runner still attempts its existing cleanup sweep when observation fails, and the guard may suppress the group signal.
func runCommandWithProcessGroup(ctx context.Context, cmd *exec.Cmd, started ...func()) pgroupRunResult {
	return runCommandWithProcessGroupObserving(ctx, cmd, observeChildExit, started...)
}

func runCommandWithProcessGroupObserving(ctx context.Context, cmd *exec.Cmd, observe func(int) error, started ...func()) pgroupRunResult {
	origSys := cmd.SysProcAttr
	origCancel := cmd.Cancel
	allowGroup := origSys == nil || origSys.Setpgid
	if origSys == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}

	guard := &pgroupGuard{
		selfPGID:   unix.Getpgrp(),
		allowGroup: allowGroup,
		origCancel: origCancel,
	}
	if origCancel != nil {
		cmd.Cancel = guard.cancel
	}

	// Hold guard.mu across Start so an immediate CommandContext cancellation sees initialized pid/pgid state.
	guard.mu.Lock()
	if err := cmd.Start(); err != nil {
		guard.mu.Unlock()
		cmd.SysProcAttr = origSys
		cmd.Cancel = origCancel
		return pgroupRunResult{err: err}
	}
	guard.process = cmd.Process
	guard.pid = cmd.Process.Pid
	if allowGroup {
		if pgid, err := unix.Getpgid(guard.pid); err == nil && pgroupKillAllowed(guard.pid, pgid, guard.selfPGID) {
			guard.pgid = pgid
		}
	}
	pid := guard.pid
	guard.mu.Unlock()

	killDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(killDone)
		guard.kill(true)
	})
	for _, notify := range started {
		if notify != nil {
			notify()
		}
	}

	observationErr := observe(pid)
	canceledByCmd := guard.sweepAndMarkReaped()
	if !stop() {
		<-killDone
	}

	waitErr := cmd.Wait()
	if observationErr != nil {
		observationErr = fmt.Errorf("observe child %d exit: %w", pid, observationErr)
	}
	return pgroupRunResult{
		started:        true,
		canceledByCmd:  canceledByCmd,
		err:            waitErr,
		observationErr: observationErr,
	}
}

func (g *pgroupGuard) cancel() error {
	g.mu.Lock()
	if g.reaped {
		g.mu.Unlock()
		return os.ErrProcessDone
	}
	g.canceledByCmd = true
	err := g.killLocked(true)
	g.mu.Unlock()
	return err
}

func (g *pgroupGuard) kill(fromCancel bool) {
	g.mu.Lock()
	_ = g.killLocked(fromCancel)
	g.mu.Unlock()
}

func (g *pgroupGuard) sweepAndMarkReaped() bool {
	g.mu.Lock()
	_ = g.killLocked(false)
	g.reaped = true
	canceledByCmd := g.canceledByCmd
	g.mu.Unlock()
	return canceledByCmd
}

func (g *pgroupGuard) killLocked(fromCancel bool) error {
	if g.reaped || g.killed {
		return nil
	}
	if pgroupKillAllowed(g.pid, g.pgid, g.selfPGID) {
		err := signalProcessGroup(g.pgid)
		g.killed = true
		if err != nil && g.process != nil {
			_ = g.process.Kill()
		}
		return err
	}
	if !fromCancel {
		return nil
	}
	g.killed = true
	if g.origCancel != nil {
		return g.origCancel()
	}
	if g.process != nil {
		return g.process.Kill()
	}
	return nil
}
