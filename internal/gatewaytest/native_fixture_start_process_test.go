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
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// nativeStartAttempt is what a row observed of one start attempt: its number, the errno it failed with (empty when
// it started a process), whether it started one, and how its command differs from a fresh copy of the template
// (empty when it is one). A start error names the staged path, whose basename carries a capability, so rows compare
// errnos and never print or compare the error text.
type nativeStartAttempt struct {
	N       int
	Errno   string
	Started bool
	Command string
}

// nativeStartVerdict classifies the error and the command a call of the staged-image start returned.
type nativeStartVerdict struct {
	Started  bool
	Busy     bool
	Canceled bool
	Refused  bool
	NotExist bool
}

func verdictOf(child *nativeChild, err error) nativeStartVerdict {
	return nativeStartVerdict{
		Started:  child != nil,
		Busy:     errors.Is(err, syscall.ETXTBSY),
		Canceled: errors.Is(err, context.Canceled),
		Refused:  errors.Is(err, ErrNativeImage),
		NotExist: errors.Is(err, fs.ErrNotExist),
	}
}

// rowTemplate is the command a row asks for: the staged image with arguments, an environment and a directory of
// its own, so that a retry which drops or changes any of them is visible.
func rowTemplate(staged, work string) *exec.Cmd {
	return &exec.Cmd{Path: staged, Args: []string{"mgwf-row", "first", "second word"}, Env: []string{"MGWF_ROW_ENV=kept", "MGWF_ROW_EMPTY="}, Dir: work}
}

// commandDefect describes how cmd differs from a fresh command with template's path, arguments, environment,
// directory and extra files, or returns "" when it is one. earlier holds the commands of the call's earlier
// attempts. A nil environment inherits the controller's and is not the empty one.
func commandDefect(template, cmd *exec.Cmd, earlier []*exec.Cmd) string {
	var defects []string
	if cmd == template || slices.Contains(earlier, cmd) {
		defects = append(defects, "not a fresh command")
	}
	if cmd.Path != template.Path {
		defects = append(defects, "another path")
	}
	if !slices.Equal(cmd.Args, template.Args) {
		defects = append(defects, "other arguments")
	}
	if (cmd.Env == nil) != (template.Env == nil) || !slices.Equal(cmd.Env, template.Env) {
		defects = append(defects, "another environment")
	}
	if cmd.Dir != template.Dir {
		defects = append(defects, "another directory")
	}
	if !slices.Equal(cmd.ExtraFiles, template.ExtraFiles) {
		defects = append(defects, "other extra files")
	}
	return strings.Join(defects, "; ")
}

// startStaged calls the trial's staged-image start with template and policy, owns every process any attempt starts
// and returns the owner of the command the call returned, or nil when it returned none.
//
// The template gets the write end of an exit barrier as its last extra descriptor. The row's observer records every
// attempt and owns a started process at the attempt that started it, before policy's own observer runs: the first
// one through the barrier, by a cleanup that closes the controller's copy of the barrier before it waits; any later
// one, which only a broken start makes, is reported and at once ended through its handle and waited for. The
// controller's copy of the barrier is closed when the call returns, never earlier, so no attempt reuses a closed
// descriptor. A returned command that is not the first one an attempt started is reported, and owned and ended
// when no attempt started it.
func startStaged(ctx context.Context, t *testing.T, trial *NativeTrial, template *exec.Cmd, policy nativeStartPolicy) (*nativeChild, []nativeStartAttempt, time.Duration, error) {
	t.Helper()
	exited, barrier, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	closeAtCleanup(t, exited)
	closeAtCleanup(t, barrier)
	closeBarrier := func() {
		if err := barrier.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(err)
		}
	}
	template.ExtraFiles = append(template.ExtraFiles, barrier)
	var (
		attempts []nativeStartAttempt
		seen     []*exec.Cmd
		first    *nativeChild
		owned    = make(map[*exec.Cmd]bool)
	)
	observe := policy.observe
	policy.observe = func(n int, cmd *exec.Cmd, err error) {
		got := nativeStartAttempt{N: n, Started: cmd.Process != nil, Command: commandDefect(template, cmd, seen)}
		if errno := syscall.Errno(0); errors.As(err, &errno) {
			got.Errno = errno.Error()
		} else if err != nil {
			got.Errno = "not an errno"
		}
		attempts = append(attempts, got)
		seen = append(seen, cmd)
		if cmd.Process != nil {
			owned[cmd] = true
			owner := &nativeChild{cmd: cmd, start: time.Now(), exited: exited}
			if first == nil {
				first = owner
				t.Cleanup(func() {
					closeBarrier()
					owner.abandon(t)
				})
			} else {
				t.Errorf("attempt %d started a second process; its owner ends it at once", n)
				owner.exited = nil
				owner.kill(t)
				owner.consume(t)
			}
		}
		if observe != nil {
			observe(n, cmd, err)
		}
	}
	began := time.Now()
	cmd, err := trial.startVerified(ctx, template, policy)
	elapsed := time.Since(began)
	closeBarrier()
	switch {
	case cmd == nil:
		return nil, attempts, elapsed, err
	case first != nil && cmd == first.cmd:
		return first, attempts, elapsed, err
	}
	t.Errorf("the start returned a command that is not the one its first successful attempt started")
	if !owned[cmd] && cmd.Process != nil && (first == nil || cmd.Process != first.cmd.Process) {
		stray := &nativeChild{cmd: cmd}
		stray.kill(t)
		stray.consume(t)
	}
	return nil, attempts, elapsed, err
}

func TestNativeTrialStartVerified(t *testing.T) {
	tests := map[string]struct {
		// template is the command the row asks for, given the staged path and the row's work directory.
		template func(staged, work string) *exec.Cmd
		// done cancels the context before the call.
		done         bool
		wantAttempts []nativeStartAttempt
		want         nativeStartVerdict
	}{
		"success: an image that is not busy starts at the first attempt as a fresh command with the requested path, arguments, environment and directory": {
			template:     rowTemplate,
			wantAttempts: []nativeStartAttempt{{N: 1, Started: true}},
			want:         nativeStartVerdict{Started: true},
		},
		"error: a start error other than a busy image is returned after one attempt": {
			template: func(staged, work string) *exec.Cmd {
				cmd := rowTemplate(staged, work)
				cmd.Dir = filepath.Join(work, "missing")
				return cmd
			},
			wantAttempts: []nativeStartAttempt{{N: 1, Errno: syscall.ENOENT.Error()}},
			want:         nativeStartVerdict{NotExist: true},
		},
		"error: a command that names another path than the verified image is refused before any start": {
			template: func(_, work string) *exec.Cmd {
				return rowTemplate(filepath.Join(work, "other"), work)
			},
			want: nativeStartVerdict{Refused: true},
		},
		"error: a context that is done when an attempt is due starts nothing": {
			template: rowTemplate,
			done:     true,
			want:     nativeStartVerdict{Canceled: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			trial, staged := h.prepare(t, NativeStandIn, false)
			deadline := time.Now().Add(nativeRowLimit)
			ctl, cancelCtl := context.WithDeadline(t.Context(), deadline)
			defer cancelCtl()
			start, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			if tt.done {
				cancel()
			}
			policy := nativeStartPolicy{attempts: 3, step: time.Millisecond}
			child, attempts, _, err := startStaged(start, t, trial, tt.template(staged, h.work), policy)
			if diff := gocmp.Diff(tt.wantAttempts, attempts); diff != "" {
				t.Errorf("start attempts mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.want, verdictOf(child, err)); diff != "" {
				t.Errorf("start result mismatch (-want +got):\n%s\nerror: %v", diff, redact(err))
			}
			if path, err := trial.VerifiedPath(); err != nil || path != staged {
				t.Errorf("the staged image after the call: VerifiedPath names it: %t (%v); want the same verified image", path == staged, redact(err))
			}
			if child == nil || !tt.want.Started {
				return
			}

			pid := child.cmd.Process.Pid
			peer := acceptBound(ctl, t, trial, NativeStandIn, pid)
			if err := peer.Admit(pid); err != nil {
				t.Fatalf("Admit: %v", err)
			}
			if _, err := peer.ReadReady(ctl); err != nil {
				t.Fatalf("ReadReady: %v", err)
			}
			if err := peer.Release(ctl); err != nil {
				t.Errorf("Release: %v", err)
			}
			if diff := gocmp.Diff(exitedWith(0), outcomeOf(child.finish(t, nil, deadline))); diff != "" {
				t.Errorf("fixture outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
