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

package release

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// helperBudget bounds gh from the moment it is launched; its expiry is terminal.
	helperBudget = 5 * time.Second
	// helperPoll is how often the supervisor observes gh's exit.
	helperPoll = 5 * time.Millisecond
	// helperOutputLimit bounds what is kept of gh's standard output; more than this yields no credential.
	helperOutputLimit = 64 << 10
)

// boundedOutput keeps at most helperOutputLimit bytes and accepts everything, so the child never blocks on a
// full pipe.
type boundedOutput struct {
	data []byte
	over bool
}

func (b *boundedOutput) Write(p []byte) (int, error) {
	if len(b.data)+len(p) > helperOutputLimit {
		b.over = true
	} else {
		b.data = append(b.data, p...)
	}
	return len(p), nil
}

// lookPath finds name in the absolute directories of the PATH in environ: the first entry that is a regular file
// the effective user may execute. Entries this user cannot execute are skipped, and relative directories are
// never searched. It returns "" when there is none.
func lookPath(environ []string, name string) string {
	for _, dir := range filepath.SplitList(lookupEnv(environ, "PATH")) {
		if !filepath.IsAbs(dir) {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if retryEINTR(func() error { return unix.Faccessat(unix.AT_FDCWD, path, unix.X_OK, unix.AT_EACCESS) }) == nil {
			return path
		}
	}
	return ""
}

// ghToken runs `gh auth token --hostname github.com`, found only on the PATH of environ, with exactly environ as
// its environment, no standard input and its error output discarded. It returns gh's trimmed standard output when
// gh was observed to exit 0 before the deadline taken at its launch and that deadline has still not passed once
// Wait has returned and the output has drained, and "" otherwise. Its only error is the parent's own.
//
// This goroutine is gh's sole owner from launch to its one Wait: it alone signals and reaps gh. That holds only
// while no other code in the process reaps children it did not start and the process does not reap them
// automatically (SIGCHLD ignored or SA_NOCLDWAIT set); under those preconditions gh stays unreaped, so its
// process ID and process group ID cannot name another process, until that Wait. gh leads its own process group.
// The goroutine observes gh's exit without consuming its wait status until gh exits, the deadline passes, the
// parent ends or an observation fails; a failed observation is not an exit. Then, whatever ended the
// observation, it sends SIGKILL to the group (anything gh left in it, and gh itself if it is still running); if
// that signal is not confirmed, it kills gh through its process handle. Only then does it call Wait, and it sends
// nothing afterwards. os/exec gets a context that is never done, so it starts no watcher, and its Cancel is
// cleared. Wait returns once gh has exited and its output pipe has drained, at most WaitDelay after that exit;
// if every signal to gh is denied, Wait lasts until gh exits by itself.
func ghToken(ctx context.Context, environ []string) (string, error) {
	path := lookPath(environ, "gh")
	if path == "" {
		return "", nil
	}
	env := slices.Clone(environ)
	if env == nil {
		env = []string{}
	}
	// A context that is never done keeps os/exec from starting a watcher that could signal gh.
	cmd := exec.CommandContext(context.WithoutCancel(ctx), path, "auth", "token", "--hostname", "github.com")
	cmd.Cancel = nil
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// After gh has exited, this bounds how long Wait drains a pipe that a process outside the group still holds.
	cmd.WaitDelay = 100 * time.Millisecond
	var out boundedOutput
	cmd.Stdout = &out
	// The deadline is absolute and taken from the monotonic clock at launch.
	deadline := time.Now().Add(helperBudget)
	if err := cmd.Start(); err != nil {
		return "", nil
	}
	pid := cmd.Process.Pid
	exitedInTime := superviseHelper(ctx, pid, deadline)
	if err := retryEINTR(func() error { return signalGroup(-pid, unix.SIGKILL) }); err != nil {
		_ = cmd.Process.Kill()
	}
	waitErr := cmd.Wait()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// The output has drained only now; the deadline taken at launch is compared again before it is accepted.
	if !exitedInTime || waitErr != nil || out.over || !time.Now().Before(deadline) {
		return "", nil
	}
	return jsTrim(string(out.data)), nil
}

// superviseHelper observes pid, without reaping it, until it exits, deadline passes, ctx ends or an observation
// fails; the deadline or the parent's end also stops the retry of an interrupted observation. It reports true only
// for an exit observed while deadline had not passed: expiry is checked after each observation, before an
// observed exit is accepted. Its timer and ticker are stopped before it returns.
func superviseHelper(ctx context.Context, pid int, deadline time.Time) bool {
	expiry := time.NewTimer(time.Until(deadline))
	defer expiry.Stop()
	tick := time.NewTicker(helperPoll)
	defer tick.Stop()
	for {
		exited, err := leaderExited(pid)
		// An interrupted observation is retried only while the deadline has not passed and the parent is live.
		for errors.Is(err, unix.EINTR) && ctx.Err() == nil && time.Now().Before(deadline) {
			exited, err = leaderExited(pid)
		}
		if err != nil || !time.Now().Before(deadline) {
			return false
		}
		if exited {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-expiry.C:
			return false
		case <-tick.C:
		}
	}
}
