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

package serveshim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// versionDeadline is the version probe's own deadline, counted from the call: no start, read or success happens
	// after it. It does not bound the reaping of a child that a kill did not end.
	versionDeadline = 5 * time.Second
	// versionLimit is the most standard output a version command may print.
	versionLimit = 4096
	// versionPoll is the pause between two turns of the loop that watches the version command.
	versionPoll = 5 * time.Millisecond
)

// versionRead is what the reader goroutine took from the version command's standard output, and how its read ended.
type versionRead struct {
	out []byte
	err error
}

// runVersion queries one version argument and returns only after disposing of any child it started.
//
// It is readVersion on Linux and macOS with arg as the child's single argument in place of version; readVersion
// documents everything else.
func runVersion(ctx context.Context, path, arg string, env []string) ([]byte, error) {
	childEnv := slices.Clone(env)
	if childEnv == nil {
		// os.StartProcess gives a child with a nil environment the caller's own.
		childEnv = []string{}
	}
	// The one deadline of the call, fixed before anything is opened: the caller's, when it is earlier.
	deadline := time.Now().Add(versionDeadline)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	stdin, err := os.Open(os.DevNull)
	if err != nil {
		return nil, fmt.Errorf("version command %s: %w", path, err)
	}
	defer func() { _ = stdin.Close() }()
	stderr, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("version command %s: %w", path, err)
	}
	defer func() { _ = stderr.Close() }()
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("version command %s: %w", path, err)
	}
	readerClosed := false
	closeReader := func() {
		if !readerClosed {
			readerClosed = true
			_ = reader.Close()
		}
	}
	defer closeReader()
	// The deadline is the pipe's read deadline from before anything starts. A pipe that does not take a deadline could
	// leave the read unbounded, so nothing is started on it.
	if err := reader.SetReadDeadline(deadline); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("version command %s: its output pipe takes no read deadline: %w", path, err)
	}
	// A cancellation of ctx moves the read deadline to the past at once, whatever the calling goroutine is doing. The
	// callback touches only the pipe, never the process. joinWake stops it, or joins it when it has started; it runs
	// before the reader is closed on every path, the deferred call included.
	woken := make(chan struct{})
	stopWake := context.AfterFunc(ctx, func() {
		defer close(woken)
		_ = reader.SetReadDeadline(time.Unix(1, 0))
	})
	wakeJoined := false
	joinWake := func() {
		if !wakeJoined {
			wakeJoined = true
			if !stopWake() {
				<-woken
			}
		}
	}
	defer joinWake()
	if err := versionEnd(ctx, deadline); err != nil {
		_ = writer.Close()
		return nil, versionEndError(path, err)
	}
	// os.StartProcess starts the child with no watcher of its own: nothing but this goroutine signals or reaps it.
	proc, err := os.StartProcess(path, []string{path, arg}, &os.ProcAttr{Env: childEnv, Files: []*os.File{stdin, writer, stderr}})
	// The parent's write end is closed whether or not the child started, so that only the child holds it.
	closeErr := writer.Close()
	if err != nil {
		return nil, fmt.Errorf("start the version command %s: %w", path, err)
	}
	pid := proc.Pid

	reads := make(chan versionRead, 1)
	go func() {
		out, err := io.ReadAll(io.LimitReader(reader, versionLimit+1))
		reads <- versionRead{out: out, err: err}
	}()
	var (
		read     versionRead
		haveRead bool
		pending  = reads
		// cause is the abnormal end that stops the child; lost is the proof that pid is no longer this process's
		// child; exited reports the child's own exit.
		cause, lost error
		exited      bool
	)
	tick := time.NewTicker(versionPoll)
	// Every turn of this loop compares the clock with the deadline, looks at ctx and observes the child's exit
	// without reaping it.
	for cause == nil && lost == nil && !exited {
		select {
		case read = <-pending:
			pending, haveRead = nil, true
			switch {
			case len(read.out) > versionLimit:
				cause = fmt.Errorf("version command %s printed more than %d bytes", path, versionLimit)
			case errors.Is(read.err, os.ErrDeadlineExceeded):
				// Only the deadline and a cancellation of ctx move the read deadline: the call's time is over.
				end := versionEnd(ctx, deadline)
				if end == nil {
					end = context.DeadlineExceeded
				}
				cause = versionEndError(path, end)
			case read.err != nil:
				cause = fmt.Errorf("read the output of the version command %s: %w", path, read.err)
			}
		case <-ctx.Done():
		case <-tick.C:
		}
		if cause != nil {
			break
		}
		if err := versionEnd(ctx, deadline); err != nil {
			cause = versionEndError(path, err)
			break
		}
		done, err := childExited(pid)
		switch {
		case errors.Is(err, errNotOwnChild):
			lost = err
		case err != nil:
			// An unavailable observation proves nothing about ownership: the child is still this goroutine's to stop.
			cause = fmt.Errorf("observe the exit of the version command %s: %w", path, err)
		default:
			exited = done
		}
	}
	tick.Stop()

	// stopReading ends the read on an abnormal end before the child is touched: the callback is joined, the parent's
	// read end closed, which wakes a pending read, and the reader goroutine joined.
	stopReading := func() {
		joinWake()
		closeReader()
		if !haveRead {
			read, haveRead = <-reads, true
		}
	}
	if lost != nil {
		// The number may now name another process, so it is neither signalled nor waited for: the handle is released
		// instead of the one Wait.
		stopReading()
		_ = proc.Release()
		return nil, fmt.Errorf("version command %s: process %d is no longer this process's child, so it was neither signalled nor reaped: %w", path, pid, lost)
	}
	if cause != nil {
		stopReading()
		// The one kill, through the process handle, strictly before the one Wait.
		killErr := proc.Kill()
		state, waitErr := proc.Wait()
		failure := withTermination(cause, state)
		if killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
			failure = fmt.Errorf("%w; it could not be killed: %w", failure, killErr)
		}
		if waitErr != nil {
			_ = proc.Release()
			failure = fmt.Errorf("%w; its wait failed, so it may be left unreaped: %w", failure, waitErr)
		}
		return nil, failure
	}

	// The child exited by itself: the one Wait returns at once.
	state, waitErr := proc.Wait()
	if waitErr != nil {
		_ = proc.Release()
	}
	if !haveRead {
		// A descendant may still hold the pipe, so the read is ended now rather than at end of file, and joined.
		_ = reader.SetReadDeadline(time.Unix(1, 0))
		read = <-reads
		if errors.Is(read.err, os.ErrDeadlineExceeded) {
			// An expired deadline ends a read before it looks at the pipe: what the child wrote before it exited
			// may still be there, and is taken without waiting for more.
			read.out, read.err = takeBuffered(reader, deadline, read.out)
		}
	}
	var failure error
	if err := versionEnd(ctx, deadline); err != nil {
		// The end of ctx or of the deadline comes first; a failed Wait is still reported beside it.
		failure = versionEndError(path, err)
		if waitErr != nil {
			failure = fmt.Errorf("%w; its wait failed, so it may be left unreaped: %w", failure, waitErr)
		}
	} else {
		switch {
		case waitErr != nil:
			failure = fmt.Errorf("wait for the version command %s, which may be left unreaped: %w", path, waitErr)
		case read.err != nil:
			failure = fmt.Errorf("read the output of the version command %s: %w", path, read.err)
		case len(read.out) > versionLimit:
			failure = fmt.Errorf("version command %s printed more than %d bytes", path, versionLimit)
		case closeErr != nil:
			failure = fmt.Errorf("version command %s: close the output pipe's write end: %w", path, closeErr)
		}
	}
	switch {
	case failure != nil:
		return nil, withTermination(failure, state)
	case !state.Success():
		return nil, fmt.Errorf("version command %s %s", path, termination(state))
	}
	// The end of ctx or of the deadline is terminal even when valid output arrived with it.
	if err := versionEnd(ctx, deadline); err != nil {
		return nil, versionEndError(path, err)
	}
	return read.out, nil
}

// versionEnd reports whether the call's time is over: ctx's own error when ctx has ended, which wins over the
// deadline, then context.DeadlineExceeded once the clock has reached deadline, even before ctx delivers its own
// expiry, and nil otherwise.
func versionEnd(ctx context.Context, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// versionEndError is the failure of a version command whose time ended with end, which it wraps.
func versionEndError(path string, end error) error {
	return fmt.Errorf("version command %s did not finish in time: %w", path, end)
}

// withTermination adds to failure how the reaped version command ended when that was not success. A nil state, from
// a Wait that failed, adds nothing.
func withTermination(failure error, state *os.ProcessState) error {
	if state == nil || state.Success() {
		return failure
	}
	return fmt.Errorf("%w; it %s", failure, termination(state))
}

// termination names how a version command that did not succeed ended: the signal that terminated it or its exit
// status.
func termination(state *os.ProcessState) string {
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return "was terminated by signal " + signalName(status.Signal())
	}
	return fmt.Sprintf("exited with status %d", state.ExitCode())
}

// takeBuffered appends to out what the pipe r holds now, until out holds versionLimit+1 bytes, and never waits for
// more: an empty pipe and end of file both end it. It re-installs deadline, the read's bound, which an expired
// deadline would otherwise refuse before the pipe is looked at.
func takeBuffered(r *os.File, deadline time.Time, out []byte) ([]byte, error) {
	const most = versionLimit + 1
	if len(out) >= most {
		return out, nil
	}
	if err := r.SetReadDeadline(deadline); err != nil {
		return out, err
	}
	raw, err := r.SyscallConn()
	if err != nil {
		return out, err
	}
	out = slices.Grow(out, most-len(out))
	var readErr error
	// The callback always reports that it is done, so the runtime never parks this read to wait for data.
	err = raw.Read(func(fd uintptr) bool {
		for len(out) < most {
			n, err := unix.Read(int(fd), out[len(out):most]) //nolint:gosec // A descriptor fits in an int.
			switch {
			case errors.Is(err, unix.EINTR):
				continue
			case errors.Is(err, unix.EAGAIN):
				return true
			case err != nil:
				readErr = err
				return true
			case n == 0:
				return true
			}
			out = out[:len(out)+n]
		}
		return true
	})
	if err != nil {
		return out, err
	}
	return out, readErr
}
