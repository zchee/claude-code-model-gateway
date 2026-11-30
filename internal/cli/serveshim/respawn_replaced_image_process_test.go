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

//go:build process && (darwin || linux)

package serveshim_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// launchChoiceTReplacedText returns the fatal text of a launch path that no longer names the launched executable.
func launchChoiceTReplacedText(path string) string {
	return "model-gateway: could not start the shim worker: " + path + " is no longer the executable this supervisor launches; restart the gateway or adopt the new file with a restart"
}

// launchChoiceTEvents records, in order, what the start of a worker went through.
type launchChoiceTEvents struct {
	mu   sync.Mutex
	list []string
	errs []error
}

func (e *launchChoiceTEvents) add(event string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.list = append(e.list, event)
	if err != nil {
		e.errs = append(e.errs, err)
	}
}

func (e *launchChoiceTEvents) get(t *testing.T) []string {
	t.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, err := range e.errs {
		t.Fatal(err)
	}
	return e.list
}

// launchChoiceTRespawn is a supervisor whose configured executable is a launcher of the row's held directory: its
// version command is the native version role, which the row answers, and its worker is the native stand-in, which
// never enters this test binary and ends by itself; the decoy "replacement" is a file that must never run.
type launchChoiceTRespawn struct {
	h       launchChoiceTHome
	exe     workerproc.Executable
	standIn *gatewaytest.NativeTrial
	prep    *launchChoiceTPrep
	version *gatewaytest.NativeTrial
}

func launchChoiceTNewRespawn(t *testing.T) *launchChoiceTRespawn {
	t.Helper()
	r := &launchChoiceTRespawn{h: launchChoiceTNewHome(t)}
	var versionStaged, standInStaged string
	r.version, versionStaged = launchChoiceTTrial(t, r.h, gatewaytest.NativeVersion)
	r.standIn, standInStaged = launchChoiceTTrial(t, r.h, gatewaytest.NativeStandIn)
	r.exe = r.h.work.launcher(t, "worker", launchChoiceTExec(t, versionStaged), launchChoiceTExec(t, standInStaged))
	r.h.work.decoy(t, "replacement")
	r.prep = launchChoiceTNewPrep(t)
	return r
}

// start starts the supervisor under hooks and answers its one preparation.
func (r *launchChoiceTRespawn) start(t *testing.T, hooks serveshim.Hooks) *launchChoiceTRun {
	t.Helper()
	run := launchChoiceTStart(t, r.h, r.exe.Image.Path, fixtureVersion, nil, r.prep.hooks(hooks))
	r.prep.answer(t, r.prep.admit(t, r.version, gatewaytest.NativeVersion))
	return run
}

// launchChoiceTRespawnRow is a row of TestRespawnRefusesReplacedImage: atCheck runs in the LaunchCheck hook of the
// first start, on the supervisor's goroutine, and check judges the row.
type launchChoiceTRespawnRow struct {
	// run, when set, is the whole row.
	run     func(t *testing.T)
	atCheck func(h launchChoiceTHome, r *launchChoiceTRun, stopped <-chan struct{}) error
	check   func(t *testing.T, s *launchChoiceTRespawn, r *launchChoiceTRun, events []string)
}

// TestRespawnRefusesReplacedImage checks the final inspection at the start fence: a file put at the launch path after
// the launch was chosen makes the start fatal with its named failure and starts nothing; a replacement while a stop
// has won starts nothing and is not fatal; and an unchanged launch path starts the worker after the check. A start is
// observed through the Starting hook, which runs immediately before it, and a worker that ran through its admission
// on the native fixture's control channel.
func TestRespawnRefusesReplacedImage(t *testing.T) {
	replacement := func(h launchChoiceTHome, _ *launchChoiceTRun, _ <-chan struct{}) error {
		return h.work.replace("replacement", "worker")
	}
	fatal := func(t *testing.T, s *launchChoiceTRespawn, r *launchChoiceTRun, events []string) {
		if !r.wait(t, launchChoiceTWait) {
			t.FailNow()
		}
		want := launchChoiceTReplacedText(s.exe.Image.Path)
		got := ""
		if r.result != nil {
			got = r.result.Error()
		}
		if diff := gocmp.Diff(want, got); diff != "" {
			t.Errorf("Run's result (-want +got):\n%s", diff)
		}
		if diff := gocmp.Diff([]string{"check"}, events); diff != "" {
			t.Errorf("the start's events (-want +got):\n%s", diff)
		}
		launchChoiceTFailed(t, s.h.state, want)
	}
	stopWins := func(t *testing.T, s *launchChoiceTRespawn, r *launchChoiceTRun, events []string) {
		if !r.wait(t, launchChoiceTWait) {
			t.FailNow()
		}
		if r.result != nil {
			t.Errorf("Run's result = %v; want nil, as the stop won", r.result)
		}
		if diff := gocmp.Diff([]string{"check"}, events); diff != "" {
			t.Errorf("the start's events (-want +got):\n%s", diff)
		}
		launchChoiceTNoFailure(t, s.h.state)
	}
	stop := func(r *launchChoiceTRun, stopped <-chan struct{}) error {
		r.cancel()
		select {
		case <-stopped:
			return nil
		case <-time.After(launchChoiceTWait):
			return errors.New("fixture error: the stop did not inhibit further starts while the start was held at its check")
		}
	}
	tests := map[string]launchChoiceTRespawnRow{
		// Catches a start that execs whatever file is at the launch path without a final inspection.
		"error: a file put at the launch path makes the start fatal with its named failure": {atCheck: replacement, check: fatal},
		// Catches a final inspection that resolves the final component: a link at the launch path to the launched
		// file itself would then pass.
		"error: a link at the launch path to the launched file makes the start fatal": {
			atCheck: func(h launchChoiceTHome, _ *launchChoiceTRun, _ <-chan struct{}) error {
				if err := h.work.verify("worker"); err != nil {
					return err
				}
				return errors.Join(h.work.root.Rename("worker", "worker-original"), h.work.root.Symlink("worker-original", "worker"))
			},
			check: fatal,
		},
		// Catches a check made only at the first start, and a supervisor that prepares its launch again before a
		// restart (it would run the decoy as its version command and fail with another text): the launcher is
		// replaced while the first worker is alive and admitted, and only then may it end.
		"error: a launcher replaced while its first worker ran makes the restart fatal": {run: func(t *testing.T) {
			s := launchChoiceTNewRespawn(t)
			var events launchChoiceTEvents
			started, sawStart := launchChoiceTSignal()
			r := s.start(t, serveshim.Hooks{
				LaunchCheck: func() { events.add("check", nil) },
				Starting:    func() { events.add("starting", nil); sawStart() },
			})
			select {
			case <-started:
			case <-r.done:
				t.Fatalf("Run returned %v before the first worker started", r.result)
			case <-time.After(launchChoiceTWait):
				t.Fatal("the first worker did not start")
			}
			if diff := gocmp.Diff([]string{"check", "starting"}, events.get(t)); diff != "" {
				t.Fatalf("the first start's events (-want +got):\n%s", diff)
			}
			ctx, cancel := context.WithTimeout(t.Context(), launchChoiceTWait)
			defer cancel()
			peer := launchChoiceTAdmitWorker(ctx, t, s.standIn)
			if _, err := peer.ReadReady(ctx); err != nil {
				t.Fatalf("fixture error: the first worker did not report ready: %v", err)
			}
			if err := s.h.work.replace("replacement", "worker"); err != nil {
				t.Fatal(err)
			}
			// The first worker's owned exit: the stand-in ends once released, and the supervisor restarts it.
			if err := peer.Release(ctx); err != nil {
				t.Fatalf("fixture error: Release: %v", err)
			}
			if !r.wait(t, launchChoiceTWait) {
				t.FailNow()
			}
			want := launchChoiceTReplacedText(s.exe.Image.Path)
			got := ""
			if r.result != nil {
				got = r.result.Error()
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("Run's result (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff([]string{"check", "starting", "check"}, events.get(t)); diff != "" {
				t.Errorf("the starts' events (-want +got):\n%s", diff)
			}
			launchChoiceTFailed(t, s.h.state, want)
		}},
		// Catches a start that goes on after a stop won during its check.
		"success: a stop that wins during the launch check starts nothing": {
			atCheck: func(_ launchChoiceTHome, r *launchChoiceTRun, stopped <-chan struct{}) error { return stop(r, stopped) },
			check:   stopWins,
		},
		// Catches a replacement judged fatal although a stop had already won.
		"success: a replacement while a stop has won starts nothing and is not fatal": {
			atCheck: func(h launchChoiceTHome, r *launchChoiceTRun, stopped <-chan struct{}) error {
				if err := h.work.replace("replacement", "worker"); err != nil {
					return err
				}
				return stop(r, stopped)
			},
			check: stopWins,
		},
		// Catches a check that refuses an unchanged launch path, or that runs after the start.
		"success: an unchanged launch path is checked and then started": {
			atCheck: func(launchChoiceTHome, *launchChoiceTRun, <-chan struct{}) error { return nil },
			check: func(t *testing.T, s *launchChoiceTRespawn, r *launchChoiceTRun, events []string) {
				select {
				case <-r.done:
					t.Fatalf("Run returned %v; want the worker started", r.result)
				default:
				}
				if diff := gocmp.Diff([]string{"check", "starting"}, events); diff != "" {
					t.Errorf("the start's events (-want +got):\n%s", diff)
				}
				// The Starting hook runs before the process exists; the worker's admission shows that it ran.
				ctx, cancel := context.WithTimeout(t.Context(), launchChoiceTWait)
				defer cancel()
				if _, err := launchChoiceTAdmitWorker(ctx, t, s.standIn).ReadReady(ctx); err != nil {
					t.Errorf("fixture error: the worker did not report ready: %v", err)
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.run != nil {
				tt.run(t)
				return
			}
			s := launchChoiceTNewRespawn(t)
			var events launchChoiceTEvents
			stopped, sawStop := launchChoiceTSignal()
			started, sawStart := launchChoiceTSignal()
			var r *launchChoiceTRun
			ready := make(chan struct{})
			var calls atomic.Int32
			r = s.start(t, serveshim.Hooks{
				LaunchCheck: func() {
					<-ready
					if calls.Add(1) == 1 {
						events.add("check", tt.atCheck(s.h, r, stopped))
						return
					}
					events.add("check", nil)
				},
				Starting:      func() { events.add("starting", nil); sawStart() },
				StopInhibited: sawStop,
			})
			close(ready)
			// The row is judged once Run returned or the worker's start was observed. A start without the check before
			// it is positive evidence that the start fence makes no final check, and fails the row at once; the
			// worker it starts is the stand-in, which ends by itself.
			select {
			case <-r.done:
			case <-started:
				if got := events.get(t); len(got) == 0 || got[0] != "check" {
					t.Fatalf("a worker started with the events %v; want the final check before the start", got)
				}
			case <-time.After(launchChoiceTWait):
				t.Fatal("neither Run's return nor a worker start was observed")
			}
			tt.check(t, s, r, events.get(t))
		})
	}
}
