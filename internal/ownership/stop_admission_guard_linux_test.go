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

package ownership

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// admTArmed is the one adapter of the native stop rows that may hold the package's system calls; a second one is
// refused from its installation until its release.
var admTArmed struct {
	mu sync.Mutex
	on bool
}

// AdmTGuard confines the package's three system calls to the terminate and the kill of one child a native stop row
// started and has not reaped. It is installed inert by AdmTHoldChild, forwards only between Arm and Revoke, and is
// finalized by Release. The backend is the one HandleTFixture found for that child, never one the row chooses.
//
// With the pidfd backend it forwards pidfd_open of the child's number with no flags, checks that the descriptor names
// the child and keeps a private duplicate of it; it forwards pidfd_send_signal of SIGTERM or SIGKILL with no siginfo
// and no flags only through that duplicate, only while the caller's descriptor is still the description it issued
// and the duplicate still names the child; it refuses every kill. With the ENOSYS backend it forwards pidfd_open of
// the child's number with no flags so that the handle sees the kernel's ENOSYS, refuses every pidfd_send_signal, and
// forwards kill of SIGTERM or SIGKILL to the child's number only while the child is still this process's unreaped
// child. Every other call, every call before Arm and every call after Revoke is recorded as refused and answered EPERM
// without being made. A real call is made only with the guard's lock held, which Revoke also takes, so Revoke returns
// only after a call in flight has returned.
type AdmTGuard struct {
	held    int
	backend string

	savedOpen func(pid, flags int) (int, error)
	savedSend func(fd int, sig syscall.Signal, info *unix.Siginfo, flags int) error
	savedKill func(pid int, sig syscall.Signal) error

	mu       sync.Mutex
	armed    bool
	revoked  bool
	released bool
	trace    []string
	issued   []handleTIssue
}

// AdmTHoldChild installs an inert guard for held, a child this process started and has not reaped. Before making any
// call that could reach a process it refuses a copy of the package, a number that cannot be such a child and a process
// that is not this process's child; it then asks HandleTFixture, whose probes deliver no signal, and refuses any answer
// other than the pidfd or ENOSYS backend; only then does it refuse while another guard is installed. Nothing is
// replaced unless every check passed. The guard forwards nothing until Arm; the caller releases it before it reaps the
// child.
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
	if backend != "pidfd" && backend != "ENOSYS" {
		return nil, fmt.Errorf("the host answers %s for process %d; the native stop rows need the pidfd or ENOSYS backend", backend, held)
	}
	admTArmed.mu.Lock()
	defer admTArmed.mu.Unlock()
	if admTArmed.on {
		return nil, errors.New("another native stop row's guard is still armed")
	}
	admTArmed.on = true
	g := &AdmTGuard{held: held, backend: backend, savedOpen: pidfdOpen, savedSend: pidfdSendSignal, savedKill: kill}
	pidfdOpen, pidfdSendSignal, kill = g.open, g.send, g.kill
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

// admTParent reads the parent of pid from the kernel's description of the process.
func admTParent(pid int) (int, error) {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, err
	}
	// The command name in parentheses may hold spaces and parentheses; the state and the parent follow the last one.
	s := string(data)
	_, after, ok := strings.CutLast(s, ")")
	if !ok {
		return 0, fmt.Errorf("the description of process %d is malformed", pid)
	}
	fields := strings.Fields(after)
	if len(fields) < 2 {
		return 0, fmt.Errorf("the description of process %d is malformed", pid)
	}
	return strconv.Atoi(fields[1])
}

func (g *AdmTGuard) note(call string, err error) {
	if err != nil {
		call += ": " + err.Error()
	}
	g.trace = append(g.trace, call)
}

func (g *AdmTGuard) who(pid int) string {
	if pid == g.held {
		return "held"
	}
	return "other"
}

// admTDeliverable reports whether sig is one of the two signals a stop sends.
func admTDeliverable(sig syscall.Signal) bool {
	return sig == syscall.SIGTERM || sig == syscall.SIGKILL
}

func (g *AdmTGuard) open(pid, flags int) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.armed || pid != g.held || flags != 0 {
		g.note(fmt.Sprintf("refused pidfd_open(%s, %d)", g.who(pid), flags), nil)
		return -1, unix.EPERM
	}
	fd, err := unix.PidfdOpen(g.held, 0)
	if errors.Is(err, unix.EINTR) {
		// Leading interrupted attempts are the handle's to retry; only answered opens are traced.
		return -1, err
	}
	if err != nil {
		g.note("pidfd_open(held, 0)", err)
		return -1, err
	}
	if g.backend != "pidfd" {
		_ = unix.Close(fd)
		g.note("pidfd_open(held, 0)", errors.New("a descriptor was issued although the fixture found ENOSYS"))
		return -1, unix.EPERM
	}
	if target := handleTPidfdTarget(fd); target != g.held {
		_ = unix.Close(fd)
		g.note("pidfd_open(held, 0)", fmt.Errorf("the descriptor names %d, not the held child", target))
		return -1, unix.EPERM
	}
	dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		_ = unix.Close(fd)
		g.note("pidfd_open(held, 0)", err)
		return -1, err
	}
	g.issued = append(g.issued, handleTIssue{fd: fd, dup: dup})
	g.note("pidfd_open(held, 0)", nil)
	return fd, nil
}

// current returns the private duplicate of the issuance that fd still is: the latest one whose description fd still
// refers to.
func (g *AdmTGuard) current(fd int) (int, bool) {
	for _, e := range slices.Backward(g.issued) {
		if e.fd == fd && handleTSameFile(fd, e.dup) {
			return e.dup, true
		}
	}
	return -1, false
}

func (g *AdmTGuard) send(fd int, sig syscall.Signal, info *unix.Siginfo, flags int) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	dup, ok := g.current(fd)
	label := "other"
	if ok {
		label = "issued"
	}
	call := fmt.Sprintf("pidfd_send_signal(%s, %v, %s, flags=%d)", label, sig, handleTInfo(info), flags)
	if !g.armed || g.backend != "pidfd" || !ok || !admTDeliverable(sig) || info != nil || flags != 0 || handleTPidfdTarget(dup) != g.held {
		g.note("refused "+call, nil)
		return unix.EPERM
	}
	err := unix.PidfdSendSignal(dup, sig, nil, 0)
	g.note(call, err)
	return err
}

func (g *AdmTGuard) kill(pid int, sig syscall.Signal) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	call := fmt.Sprintf("kill(%s, %v)", g.who(pid), sig)
	if !g.armed || g.backend != "ENOSYS" || pid != g.held || !admTDeliverable(sig) {
		g.note("refused "+call, nil)
		return unix.EPERM
	}
	if err := admTChild(g.held); err != nil {
		g.note("refused "+call, err)
		return unix.EPERM
	}
	err := unix.Kill(g.held, sig)
	g.note(call, err)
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

// Revoke ends the forwarding for good, once any call in flight has returned. It touches neither the package's calls
// nor any descriptor, so it may run while the stop it guards is still running, from any goroutine; it is idempotent.
func (g *AdmTGuard) Revoke() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.revoked, g.armed = true, false
}

// Release revokes the guard and puts back the calls it replaced, which in this test binary are the refusing defaults.
// A descriptor the handle left open that is still the description the guard issued is closed, and so is every
// duplicate the guard kept; a number that now names another file is left alone. It returns the calls traced, and is
// idempotent. Only the row's owner calls it, after the stop it guarded has returned and before it reaps the child.
func (g *AdmTGuard) Release() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.revoked, g.armed = true, false
	if !g.released {
		g.released = true
		admTArmed.mu.Lock()
		pidfdOpen, pidfdSendSignal, kill = g.savedOpen, g.savedSend, g.savedKill
		admTArmed.on = false
		admTArmed.mu.Unlock()
		for _, e := range g.issued {
			if handleTSameFile(e.fd, e.dup) {
				_ = unix.Close(e.fd)
				g.note("leaked descriptor closed", nil)
			}
			_ = unix.Close(e.dup)
		}
		g.issued = nil
	}
	return slices.Clone(g.trace)
}
