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

package serveshim

import (
	"context"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// inspect resolves path and describes the file it names for the launch rules.
//
// On Unix it accepts only an absolute path. It resolves every symbolic link of the path, in its directories as in its
// last name, with filepath.EvalSymlinks, which also cleans it, and describes the resolved clean absolute path as
// os.Lstat reports it: the path itself, the device, inode and owner from that file's syscall.Stat_t, the device
// converted as imageOf converts it, and the file's whole mode, its type and special bits included. It opens nothing.
// A relative path, a path that names nothing and a link whose target does not exist are refused. On other systems it
// returns an error without looking the path up.
func inspect(path string) (workerproc.Executable, error) {
	return inspectExecutable(path)
}

// readVersion runs path with the single argument version under env and returns its standard output.
//
// The child's environment is exactly env: a nil or empty env is an empty environment, never the caller's, and no entry
// is added, removed or merged. Its standard input and standard error are the null device, so it reads nothing of the
// caller's input and its diagnostics are discarded; its standard output is a pipe, of which at most 4097 bytes are
// read. The output is returned byte for byte when the child exits by itself with status zero after writing at most
// 4096 bytes. Every other end fails the call, and whenever the child was reaped and did not succeed, the error names
// the signal that terminated it or its non-zero exit status, after the failure that came first.
//
// The call has one deadline, fixed before anything is opened: five seconds from the call, or the caller's deadline
// when that is earlier. It is installed as the pipe's read deadline before the child starts, and a pipe that does
// not take it is refused before the start. A cancellation of ctx moves that read deadline to the past at once; the
// callback that does so touches only the pipe. Just before the start, on every turn of the loop that watches the
// child, and just before success is returned, the call checks ctx and then the clock: a cancellation of ctx wins
// over the deadline, a passed deadline fails the call with context.DeadlineExceeded even before ctx reports its own
// expiry, and a read that its deadline ended fails it at once. The deadline does not bound reaping.
//
// The calling goroutine is the only one that signals the child and the only one that reaps it, and it watches the
// child's exit without reaping it. When the child exits by itself the call waits for it, then ends the read without
// waiting for end of file, so a descendant that still holds the pipe does not hold the call, and judges the child by
// its status, the limit and what it had written to the pipe. On every other end (overflow, a failed read, the
// deadline, a cancellation, an exit that cannot be observed) it first stops or joins the callback, closes its end of
// the pipe and joins the reader goroutine, then kills the child through its process handle, then waits for it once.
// When the observation proves that the process is no longer this process's child, the number may name another
// process: that one case sends no signal and makes no Wait, releases the handle instead and fails with an error that
// says the child was neither signalled nor reaped.
//
// After a delivered kill the Wait returns when the kernel has ended the child. Where the kill is denied the call fails
// and the one Wait lasts until the child exits by itself: that wait has no bound. A Wait that fails is not a reap: on
// every path its error is part of the error the call returns, after any failure that came first, the handle is
// released, and the child may be left unreaped; a system on which Go's Wait cannot reap this process's own child is
// outside the supported runtime. The process ID stays the child's until that Wait as long as this process does not reap
// its children automatically (SIGCHLD ignored, or SA_NOCLDWAIT) and no other code in it reaps a child it did not start.
// The start itself is not interrupted by ctx. The supervisor is supported on Linux and macOS only, where a child's exit
// can be observed without reaping it; on other systems readVersion starts nothing and returns one fixed error.
func readVersion(ctx context.Context, path string, env []string) ([]byte, error) {
	return runVersion(ctx, path, "version", env)
}
