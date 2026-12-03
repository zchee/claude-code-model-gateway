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
	"io/fs"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// nativePauseGuard bounds the row's wait for a start it cancelled during a pause. A start that honours the
// cancellation returns at once; only one that ignores it reaches the guard, and the row then fires the pause itself
// so the call can end.
const nativePauseGuard = 5 * time.Second

// nativeBusyRow is one row whose staged stand-in image another process holds open for writing. The holder is a
// stand-in of a second trial that inherited a writer on the image's own inode as its descriptor 3; the controller
// keeps no copy, so the image stays busy exactly until the holder exits.
type nativeBusyRow struct {
	h        nativeHarness
	trial    *NativeTrial
	staged   string
	image    nativeFileIdentity // The staged file as the row opened it before handing out the writer.
	ctl      context.Context    // Bounds the control connections; never cancelled by the row.
	deadline time.Time
	cancel   context.CancelFunc // Cancels only the start under test.
	holder   *nativeChild
	peer     *NativePeer // The holder's control connection.
	released bool
}

// holdWriter opens a writer on the staged image's own inode through the held stage directory, hands it to a
// cooperating stand-in as its descriptor 3, closes the controller's copy and waits until that stand-in is ready. The
// mode is made owner-writable only for the open and is read-only again before the image is rechecked, so the open
// writer is the row's one change to the image.
func (r *nativeBusyRow) holdWriter(t *testing.T) {
	t.Helper()
	dir, base, f, id := r.h.openStaged(t, r.staged)
	r.image = id
	mode := fs.FileMode(id.mode & 0o777)
	if err := f.Chmod(mode | 0o200); err != nil {
		t.Fatal(redact(err))
	}
	w, err := dir.OpenFile(base, os.O_WRONLY|syscall.O_NOFOLLOW, 0)
	if err := errors.Join(err, f.Chmod(mode)); err != nil {
		if w != nil {
			_ = w.Close()
		}
		t.Fatalf("fixture error: open a writer on the staged image: %v", redact(err))
	}
	closeAtCleanup(t, w)
	if got, err := fileIdentity(w); err != nil || got.dev != id.dev || got.ino != id.ino {
		t.Fatalf("fixture error: the writer is not on the staged image the row opened (%v)", redact(err))
	}
	if path, err := r.trial.VerifiedPath(); err != nil || path != r.staged {
		t.Fatalf("fixture error: the staged image does not verify with a writer open (%v)", redact(err))
	}

	holderTrial, holderPath := r.h.prepare(t, NativeStandIn, false)
	cmd := &exec.Cmd{Path: holderPath, Args: []string{holderPath}, Env: []string{}, Dir: r.h.work, ExtraFiles: []*os.File{w}}
	r.holder = startNativeChild(t, cmd, true, 0)
	if err := w.Close(); err != nil {
		t.Fatal(redact(err))
	}
	r.peer = acceptBound(r.ctl, t, holderTrial, NativeStandIn, r.holder.cmd.Process.Pid)
	if err := r.peer.Admit(r.holder.cmd.Process.Pid); err != nil {
		t.Fatalf("Admit the holder: %v", err)
	}
	if _, err := r.peer.ReadReady(r.ctl); err != nil {
		t.Fatalf("ReadReady of the holder: %v", err)
	}
}

// releaseHolder releases the holder and joins its exit, which closes the last writer on the image. A holder that
// answers its release and exits with status zero held the writer, alive, from its start until this call.
func (r *nativeBusyRow) releaseHolder(t *testing.T) {
	t.Helper()
	if r.released {
		return
	}
	r.released = true
	if err := r.peer.Release(r.ctl); err != nil {
		t.Errorf("the holder did not answer its release: %v", err)
	}
	if diff := gocmp.Diff(exitedWith(0), outcomeOf(r.holder.finish(t, nil, r.deadline))); diff != "" {
		t.Errorf("holder outcome mismatch (-want +got):\n%s", diff)
	}
}

// busyAttempt is an attempt the kernel refused because the image was open for writing.
func busyAttempt(n int) nativeStartAttempt {
	return nativeStartAttempt{N: n, Errno: syscall.ETXTBSY.Error()}
}

// nativeProcessView is what the kernel shows of a running process, read from its own /proc entries. The
// environment is only compared, never printed: a wrong start may have given the process the controller's.
type nativeProcessView struct {
	Args       []string
	EnvAsAsked bool
	InDir      bool
	RunsImage  bool
}

// procList splits a /proc list of NUL-terminated strings.
func procList(data []byte) []string {
	if len(data) == 0 {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(data), "\x00"), "\x00")
}

// viewProcess reads process pid's arguments, environment, working directory and executable from the kernel and
// compares the last three with what template asked for and with the retained staged image.
func viewProcess(t *testing.T, pid int, template *exec.Cmd, image nativeFileIdentity) nativeProcessView {
	t.Helper()
	proc := "/proc/" + strconv.Itoa(pid)
	var view nativeProcessView
	args, err := os.ReadFile(proc + "/cmdline")
	if err != nil {
		t.Errorf("read the started process's arguments: %v", err)
	}
	view.Args = procList(args)
	env, err := os.ReadFile(proc + "/environ")
	if err != nil {
		t.Errorf("read the started process's environment: %v", err)
	}
	view.EnvAsAsked = err == nil && slices.Equal(procList(env), template.Env)
	cwd, cwdErr := os.Stat(proc + "/cwd")
	dir, dirErr := os.Stat(template.Dir)
	if err := errors.Join(cwdErr, dirErr); err != nil {
		t.Errorf("compare the started process's directory: %v", err)
	}
	view.InDir = cwdErr == nil && dirErr == nil && os.SameFile(cwd, dir)
	exe, err := os.Stat(proc + "/exe")
	if err != nil {
		t.Errorf("stat the started process's executable: %v", err)
	} else if got, ok := identityOf(exe); ok {
		view.RunsImage = got.dev == image.dev && got.ino == image.ino
	}
	return view
}

func TestNativeTrialStartVerifiedBusy(t *testing.T) {
	tests := map[string]struct {
		policy nativeStartPolicy
		// keep stages the image with a trial whose Close result is only logged, for a row that replaces its entry.
		keep bool
		// busy runs after every attempt the busy image refused, before the start's pause.
		busy func(t *testing.T, r *nativeBusyRow, attempt int)
		// pauseSeam makes every pause wait on a channel only the row fires, and cancels the start once the first
		// pause has been entered; wantPauses are the durations the start asked to pause for.
		pauseSeam    bool
		wantPauses   []time.Duration
		wantAttempts []nativeStartAttempt
		want         nativeStartVerdict
		// promptly, when set, is the duration the call must stay below.
		promptly time.Duration
	}{
		"success: a start refused while another process held the image open for writing runs the same image once that holder exited": {
			policy: nativeStartPolicy{attempts: nativeStartAttempts, step: nativeStartStep},
			busy: func(t *testing.T, r *nativeBusyRow, attempt int) {
				if attempt > 1 {
					t.Errorf("attempt %d was refused after the holder exited", attempt)
				}
				r.releaseHolder(t)
			},
			wantAttempts: []nativeStartAttempt{busyAttempt(1), {N: 2, Started: true}},
			want:         nativeStartVerdict{Started: true},
		},
		"error: an image busy for longer than the bound returns the busy error and starts nothing": {
			policy: nativeStartPolicy{attempts: 3, step: time.Millisecond},
			busy: func(t *testing.T, r *nativeBusyRow, attempt int) {
				if attempt > 3 {
					t.Errorf("attempt %d exceeds the bound of 3 attempts; the row cancels the start", attempt)
					r.cancel()
				}
			},
			wantAttempts: []nativeStartAttempt{busyAttempt(1), busyAttempt(2), busyAttempt(3)},
			want:         nativeStartVerdict{Busy: true},
		},
		"error: a cancellation before the pause returns at once with the busy error and starts nothing": {
			policy: nativeStartPolicy{attempts: 5, step: 10 * time.Second},
			busy: func(t *testing.T, r *nativeBusyRow, attempt int) {
				if attempt > 1 {
					t.Errorf("attempt %d followed the cancellation", attempt)
				}
				r.cancel()
			},
			wantAttempts: []nativeStartAttempt{busyAttempt(1)},
			want:         nativeStartVerdict{Busy: true, Canceled: true},
			promptly:     10 * time.Second,
		},
		"error: a cancellation while the start waits out its pause returns at once with the busy error and starts nothing": {
			policy: nativeStartPolicy{attempts: 5, step: 2 * time.Second},
			busy: func(t *testing.T, r *nativeBusyRow, attempt int) {
				if attempt > 1 {
					t.Errorf("attempt %d ran although the row cancelled the start during its first pause", attempt)
					r.cancel()
				}
			},
			pauseSeam:    true,
			wantPauses:   []time.Duration{2 * time.Second},
			wantAttempts: []nativeStartAttempt{busyAttempt(1)},
			want:         nativeStartVerdict{Busy: true, Canceled: true},
		},
		"error: an image replaced while it was busy is refused before another start": {
			policy: nativeStartPolicy{attempts: 3, step: time.Millisecond},
			keep:   true,
			busy: func(t *testing.T, r *nativeBusyRow, attempt int) {
				if attempt > 1 {
					t.Errorf("attempt %d ran after the staged entry was replaced", attempt)
					return
				}
				substitute(t, r.h, r.trial, r.staged, false)
			},
			wantAttempts: []nativeStartAttempt{busyAttempt(1)},
			want:         nativeStartVerdict{Refused: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := &nativeBusyRow{h: newNativeHarness(t), deadline: time.Now().Add(nativeRowLimit)}
			if tt.keep {
				r.trial, r.staged = r.h.prepareKeeping(t, NativeStandIn)
			} else {
				r.trial, r.staged = r.h.prepare(t, NativeStandIn, false)
			}
			var cancelCtl context.CancelFunc
			r.ctl, cancelCtl = context.WithDeadline(t.Context(), r.deadline)
			defer cancelCtl()
			start, cancel := context.WithDeadline(t.Context(), r.deadline)
			defer cancel()
			r.cancel = cancel
			r.holdWriter(t)

			policy := tt.policy
			policy.observe = func(attempt int, _ *exec.Cmd, err error) {
				switch {
				case attempt == 1 && err == nil:
					t.Errorf("infrastructure: the kernel started an image another process held open for writing; this row needs a kernel that refuses that start with ETXTBSY")
				case errors.Is(err, syscall.ETXTBSY):
					tt.busy(t, r, attempt)
				}
			}
			var pauses []time.Duration
			joinPause := func() bool { return false }
			if tt.pauseSeam {
				entered, fire, returned, joined := make(chan struct{}), make(chan time.Time), make(chan struct{}), make(chan bool, 1)
				policy.after = func(d time.Duration) <-chan time.Time {
					pauses = append(pauses, d)
					if len(pauses) == 1 {
						close(entered)
					}
					return fire
				}
				// The canceller is the row's one goroutine. It cancels only after the start entered its pause, and it
				// fires the pause itself only when the start has not returned within the guard.
				go func() {
					forced := false
					select {
					case <-entered:
						r.cancel()
						select {
						case <-returned:
						case <-time.After(nativePauseGuard):
							forced = true
							close(fire)
						}
					case <-returned:
					}
					joined <- forced
				}()
				var once sync.Once
				var forced bool
				joinPause = func() bool {
					once.Do(func() {
						close(returned)
						forced = <-joined
					})
					return forced
				}
				t.Cleanup(func() { joinPause() })
			}
			template := rowTemplate(r.staged, r.h.work)
			child, attempts, elapsed, err := startStaged(start, t, r.trial, template, policy)
			if joinPause() {
				t.Errorf("the start did not return within %v of its cancellation during the pause; the row fired the pause to end the call", nativePauseGuard)
			}
			if diff := gocmp.Diff(tt.wantAttempts, attempts); diff != "" {
				t.Errorf("start attempts mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.want, verdictOf(child, err)); diff != "" {
				t.Errorf("start result mismatch (-want +got):\n%s\nerror: %v", diff, redact(err))
			}
			if tt.pauseSeam {
				if diff := gocmp.Diff(tt.wantPauses, pauses); diff != "" {
					t.Errorf("pauses mismatch (-want +got):\n%s", diff)
				}
			}
			if tt.promptly > 0 && elapsed >= tt.promptly {
				t.Errorf("the start returned after %v, want it to return before the %v pause ended", elapsed, tt.promptly)
			}
			// A holder still alive here held the writer through every attempt of the call.
			r.releaseHolder(t)
			if child == nil || !tt.want.Started {
				return
			}

			pid := child.cmd.Process.Pid
			peer := acceptBound(r.ctl, t, r.trial, NativeStandIn, pid)
			if err := peer.Admit(pid); err != nil {
				t.Fatalf("Admit: %v", err)
			}
			if _, err := peer.ReadReady(r.ctl); err != nil {
				t.Fatalf("ReadReady: %v", err)
			}
			want := nativeProcessView{Args: template.Args, EnvAsAsked: true, InDir: true, RunsImage: true}
			if diff := gocmp.Diff(want, viewProcess(t, pid, template, r.image)); diff != "" {
				t.Errorf("started process mismatch (-want +got):\n%s", diff)
			}
			if err := peer.Release(r.ctl); err != nil {
				t.Errorf("Release: %v", err)
			}
			if diff := gocmp.Diff(exitedWith(0), outcomeOf(child.finish(t, nil, r.deadline))); diff != "" {
				t.Errorf("fixture outcome mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
