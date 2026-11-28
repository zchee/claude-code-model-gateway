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

//go:build linux || darwin

package pins

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// probeSupported reports that this platform can observe a child's exit without reaping it and signal
// its process group, which a probe needs before it starts anything.
const probeSupported = true

const (
	// exitPoll is how often a probe looks, without reaping, whether its child has exited.
	exitPoll = 5 * time.Millisecond
	// terminateGrace is how long a terminated probe's child has between TERM and KILL
	// (lib/pins.js:185-195).
	terminateGrace = 250 * time.Millisecond
)

// runProbe starts c.path directly, without a shell, as the leader of a new private session, which no
// outside process can join, and so of a new process group that the leader cannot leave, with standard output
// and standard error on one pipe that out consumes, and supervises it to the end. It reports true only
// when the child exited with status 0 by itself and its output reached its end before c.timeout,
// before ctx ended and without out refusing the output; an expired or cancelled probe reports false
// whatever output it had already produced.
//
// The calling goroutine is the only one that signals the child's group and the only one that reaps the
// child, and it signals before its single Wait on every way the probe ends. While the leader is
// unreaped, running or a zombie, it keeps its process ID, and so the group ID, from being reused, so
// no observation is needed before a group signal. When the probe ends abnormally (overflow, read
// error, deadline, cancellation, or a leader not observed to exit) the group gets TERM, then up to
// terminateGrace for the leader to exit, then KILL. When the leader was observed to exit and its output
// reached its end, the group gets KILL at once whatever the exit status, so that a member that closed
// its descriptors does not outlive the probe; the source does not signal after a clean exit. The final
// group KILL is always attempted. When it is not confirmed, the leader is killed through its own
// process handle and the probe reports false. A failed exit observation never disables this; it only
// removes the early wake-up. Group signals reach the members that stay in the probe's
// group: a descendant can still move to another group inside the private session and is then outside
// the cleanup. The cleanup of the group is guaranteed where the runtime lets this process signal every
// member that stays in it; where every signal to the direct child is denied, the single
// Wait lasts until the child exits by itself. Nothing returns before the reap, no waiter is abandoned,
// and nothing is signalled after the reap. Nothing else may reap the child: the process must not run a
// wait-for-any-child reaper, ignore SIGCHLD or set SA_NOCLDWAIT.
//
// The output reader is joined before runProbe returns. Its read deadline is installed and checked
// before anything starts, so a pipe that cannot take one starts nothing. A cancellation of ctx moves
// the deadline to the past through one callback that touches no process; after the reap that callback
// is stopped, or waited for when it had already started, the deadline is moved to the past, and the
// reader is joined before the pipe is closed.
func runProbe(ctx context.Context, c probeCommand, out *probeOutput) bool {
	if c.path == "" || ctx.Err() != nil {
		return false
	}
	r, w, err := os.Pipe()
	if err != nil {
		return false
	}
	if err := r.SetReadDeadline(time.Time{}); err != nil {
		_, _ = r.Close(), w.Close()
		return false
	}
	env := c.env
	if env == nil {
		// A nil Env would give the child this process's environment.
		env = []string{}
	}
	// The Cmd is built directly so that no PATH lookup and no context watcher are involved.
	cmd := &exec.Cmd{
		Path:        c.path,
		Args:        append([]string{c.path}, c.args...),
		Env:         env,
		Stdout:      w,
		Stderr:      w,
		SysProcAttr: &syscall.SysProcAttr{Setsid: true},
	}
	var stdin *os.File
	if c.stdin != "" {
		var input *os.File
		if stdin, input, err = os.Pipe(); err != nil {
			_, _ = r.Close(), w.Close()
			return false
		}
		// The input is shorter than the pipe's atomic write size, so the write cannot wait for the
		// child; closing the write end gives the child its end of input.
		_, err = input.WriteString(c.stdin)
		if err = errors.Join(err, input.Close()); err != nil {
			_, _, _ = r.Close(), w.Close(), stdin.Close()
			return false
		}
		cmd.Stdin = stdin
	}
	err = cmd.Start()
	// The child holds its own copies; the parent's would keep the output open after the child exits.
	_ = w.Close()
	if stdin != nil {
		_ = stdin.Close()
	}
	if err != nil {
		_ = r.Close()
		return false
	}

	// The callback only moves the read deadline; it never touches the process.
	unblocked := make(chan struct{})
	stopUnblock := context.AfterFunc(ctx, func() {
		defer close(unblocked)
		_ = r.SetReadDeadline(time.Now())
	})
	overflow, drained := make(chan struct{}), make(chan struct{})
	var readErr error
	go func() {
		defer close(drained)
		buf := make([]byte, probeReadSize)
		accepting := true
		for {
			n, err := r.Read(buf)
			if n > 0 && accepting && !out.write(buf[:n]) {
				accepting = false
				close(overflow)
			}
			if err != nil {
				if errors.Is(err, io.EOF) && accepting && !out.finish() {
					close(overflow)
				}
				readErr = err
				return
			}
		}
	}()

	pid := cmd.Process.Pid
	timer := time.NewTimer(c.timeout)
	defer timer.Stop()
	tick := time.NewTicker(exitPoll)
	defer tick.Stop()
	finished := supervise(ctx, pid, timer.C, tick.C, overflow, drained, &readErr)
	confirmed := cleanup(pid, finished)
	if !confirmed {
		// Not group cleanup: the leader alone, through its own handle, before the one reap.
		_ = cmd.Process.Kill()
	}
	// The one reap. Every signal above was sent by this goroutine before it.
	waitErr := cmd.Wait()
	if !stopUnblock() {
		<-unblocked
	}
	// A descendant that left the session may still hold the output pipe; a past deadline ends the
	// read, and the reader is joined before the pipe is closed.
	_ = r.SetReadDeadline(time.Now())
	<-drained
	_ = r.Close()
	if !finished || !confirmed {
		return false
	}
	// A deadline, cancellation or overflow that is already due wins over output that happened to be
	// complete.
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	case <-overflow:
		return false
	default:
	}
	return waitErr == nil
}

// supervise waits until the child with process ID pid has been observed to exit and its output has
// reached its end without a read error (true), or until ctx ends, the deadline passes, the output
// overflows or the read fails (false). An observation that fails stops further observations; the wait
// then ends only on one of the other events. readErr is read only after drained is closed. Before a
// completion is reported as clean, an overflow, cancellation or deadline that is already pending wins,
// so that the caller's cleanup sends TERM before KILL for it.
func supervise(ctx context.Context, pid int, deadline, tick <-chan time.Time, overflow, drained <-chan struct{}, readErr *error) bool {
	exited, ended := false, false
	for !exited || !ended {
		select {
		case <-ctx.Done():
			return false
		case <-deadline:
			return false
		case <-overflow:
			return false
		case <-drained:
			if !errors.Is(*readErr, io.EOF) {
				return false
			}
			ended, drained = true, nil
		case <-tick:
			var err error
			if exited, err = leaderExited(pid); err != nil {
				exited, tick = false, nil
			}
		}
	}
	// The reader closes overflow before drained, so an overflow at the end of input is visible here.
	select {
	case <-overflow:
		return false
	case <-ctx.Done():
		return false
	case <-deadline:
		return false
	default:
	}
	return true
}

// cleanup signals the probe's process group, led by the caller's unreaped child pid, before the reap.
// After a finished probe the group gets KILL at once; otherwise TERM, up to terminateGrace for the
// leader to exit (observed without reaping where that works, otherwise on the clock alone), then
// KILL. The final KILL is attempted even when the TERM failed. It reports whether that final KILL was
// confirmed done.
func cleanup(pid int, finished bool) bool {
	if !finished {
		_ = signalGroup(pid, unix.SIGTERM)
		for end := time.Now().Add(terminateGrace); time.Now().Before(end); time.Sleep(exitPoll) {
			if exited, err := leaderExited(pid); err == nil && exited {
				break
			}
		}
	}
	return signalGroup(pid, unix.SIGKILL) == nil
}
