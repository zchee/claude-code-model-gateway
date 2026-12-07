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

//go:build process && darwin

package ownership

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// admTArmed is the one adapter of the native stop rows that may hold the package's system call; a second one is
// refused from its installation until its release.
var admTArmed struct {
	mu sync.Mutex
	on bool
}

// AdmTGuard confines kill, the only delivery call of this platform, to the terminate and the kill of one child a
// native stop row started and has not reaped. It is installed inert by AdmTHoldChild, forwards only between Arm and
// Revoke, and is finalized by Release: while it forwards, it forwards kill of SIGTERM or SIGKILL to the child's number
// only while the child is still this process's unreaped child, which holds the number. Every other call, every call
// before Arm and every call after Revoke is recorded as refused and answered EPERM without being made. A real call is
// made only with the guard's lock held, which Revoke also takes, so Revoke returns only after a call in flight has
// returned.
type AdmTGuard struct {
	held int

	savedKill func(pid int, sig syscall.Signal) error

	mu       sync.Mutex
	armed    bool
	revoked  bool
	released bool
	trace    []string
}

// AdmTHoldChild installs an inert guard for held, a child this process started and has not reaped. Before making any
// call that could reach a process it refuses a copy of the package, a number that cannot be such a child and a process
// that is not this process's child; it then asks HandleTFixture, whose probe delivers no signal, and refuses any
// answer other than the number backend; only then does it refuse while another guard is installed. Nothing is replaced
// unless every check passed. The guard forwards nothing until Arm; the caller releases it before it reaps the child.
func AdmTHoldChild(held int) (*AdmTGuard, error) {
	if !handleTIsReference() {
		return nil, errors.New("not the package itself: the native stop rows run with the reference alone")
	}
	if held <= 1 || held > math.MaxInt32 || held == os.Getpid() {
		return nil, fmt.Errorf("process %d cannot be a child this row started", held)
	}
	if err := admTChild(held); err != nil {
		return nil, err
	}
	backend, err := HandleTFixture(held)
	if err != nil {
		return nil, fmt.Errorf("live evidence for process %d is unavailable on this host: %w", held, err)
	}
	if backend != "number" {
		return nil, fmt.Errorf("the host answers %s for process %d; the native stop rows need the number backend", backend, held)
	}
	admTArmed.mu.Lock()
	defer admTArmed.mu.Unlock()
	if admTArmed.on {
		return nil, errors.New("another native stop row's guard is still armed")
	}
	admTArmed.on = true
	g := &AdmTGuard{held: held, savedKill: kill}
	kill = g.kill
	return g, nil
}

// admTChild returns nil when pid is a child of this process that has not been reaped: a zombie still names its
// parent, and a reaped process is nobody's child of this process.
func admTChild(pid int) error {
	parent, err := admTParent(pid)
	if err != nil {
		return fmt.Errorf("the parent of process %d is unreadable: %w", pid, err)
	}
	if parent != os.Getpid() {
		return fmt.Errorf("process %d is not an unreaped child of this process: its parent is %d", pid, parent)
	}
	return nil
}

// admTParent reads the parent of pid from the kernel's process table; a zombie still names its parent.
func admTParent(pid int) (int, error) {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return 0, err
	}
	if int(info.Proc.P_pid) != pid {
		return 0, fmt.Errorf("the process table has no entry for process %d", pid)
	}
	return int(info.Eproc.Ppid), nil
}

func (g *AdmTGuard) kill(pid int, sig syscall.Signal) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	who := "other"
	if pid == g.held {
		who = "held"
	}
	call := fmt.Sprintf("kill(%s, %v)", who, sig)
	if !g.armed || pid != g.held || (sig != syscall.SIGTERM && sig != syscall.SIGKILL) {
		g.trace = append(g.trace, "refused "+call)
		return unix.EPERM
	}
	if err := admTChild(g.held); err != nil {
		g.trace = append(g.trace, "refused "+call+": "+err.Error())
		return unix.EPERM
	}
	err := unix.Kill(g.held, sig)
	if err != nil {
		call += ": " + err.Error()
	}
	g.trace = append(g.trace, call)
	return err
}

// Arm starts the forwarding, unless the guard has been revoked; it reports whether it did.
func (g *AdmTGuard) Arm() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.revoked {
		return false
	}
	g.armed = true
	return true
}

// Revoke ends the forwarding for good, once any call in flight has returned. It does not touch the package's call, so
// it may run while the stop it guards is still running, from any goroutine; it is idempotent.
func (g *AdmTGuard) Revoke() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.revoked, g.armed = true, false
}

// Release revokes the guard and puts back the call it replaced, which in this test binary is the refusing default.
// It returns the calls traced, and is idempotent. Only the row's owner calls it, after the stop it guarded has
// returned and before it reaps the child.
func (g *AdmTGuard) Release() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.revoked, g.armed = true, false
	if !g.released {
		g.released = true
		admTArmed.mu.Lock()
		kill = g.savedKill
		admTArmed.on = false
		admTArmed.mu.Unlock()
	}
	return slices.Clone(g.trace)
}
