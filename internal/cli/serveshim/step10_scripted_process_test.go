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

package serveshim_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

const step10ScriptedSupervisorVersion = "9.9.9"

func step10RequireEmptyChildren(t *testing.T, when string) {
	t.Helper()
	pids, err := gatewaytest.DirectChildPIDs()
	if err != nil {
		t.Fatalf("fixture error: DirectChildPIDs %s: %v", when, err)
	}
	if len(pids) != 0 {
		t.Fatalf("unexpected direct child PIDs %v %s; want empty baseline", pids, when)
	}
}

func launchChoiceTScriptedTrial(t *testing.T, h launchChoiceTHome, probes gatewaytest.NativeVersionEnv) (*gatewaytest.NativeTrial, string) {
	t.Helper()
	image := os.Getenv(gatewaytest.NativeImageKey)
	if image == "" {
		t.Fatalf("infrastructure: the native fixture image is missing; run the process tier through make")
	}
	trial, err := gatewaytest.PrepareNativeScripted(
		gatewaytest.NewEnv(h.home, nil, nil, map[string]string{gatewaytest.NativeImageKey: image}),
		h.stage,
		probes,
	)
	if err != nil {
		t.Fatalf("fixture error: PrepareNativeScripted(%d): %v", probes, err)
	}
	t.Cleanup(func() {
		if err := trial.Close(); err != nil {
			t.Errorf("fixture error: close the native scripted trial: %v", err)
		}
	})
	path, err := trial.VerifiedPath()
	if err != nil {
		t.Fatalf("fixture error: VerifiedPath: %v", err)
	}
	return trial, path
}

func launchChoiceTAdmitScripted(
	ctx context.Context,
	t *testing.T,
	trial *gatewaytest.NativeTrial,
	pendingDone <-chan struct{},
	script gatewaytest.NativeVersionScript,
) (*gatewaytest.NativePeer, gatewaytest.NativeInvocation) {
	t.Helper()
	acceptCtx, cancel := context.WithTimeout(ctx, launchChoiceTWait)
	defer cancel()
	go func() {
		select {
		case <-pendingDone:
			cancel()
		case <-acceptCtx.Done():
		}
	}()
	peer, err := trial.AcceptLaunch(acceptCtx, gatewaytest.NativeScriptedVersion, 0)
	if err != nil {
		select {
		case <-pendingDone:
			t.Fatalf("operation ended before the scripted version command connected: %v", err)
		default:
			t.Fatalf("fixture error: AcceptLaunch(NativeScriptedVersion): %v", err)
		}
	}
	t.Cleanup(func() { _ = peer.Close() })

	pids, err := gatewaytest.DirectChildPIDs()
	if err != nil {
		t.Fatalf("fixture error: DirectChildPIDs before ADMIT: %v", err)
	}
	select {
	case <-pendingDone:
		t.Fatal("originating operation completed before scripted ADMIT")
	default:
	}
	if len(pids) != 1 {
		t.Fatalf("direct child PIDs before ADMIT = %v; want exactly one child", pids)
	}
	boundPID := pids[0]
	if boundPID != peer.PID() {
		t.Fatalf("direct child inventory PID %d != kernel peer PID %d", boundPID, peer.PID())
	}
	if err := peer.AdmitScripted(ctx, boundPID, script); err != nil {
		t.Fatalf("fixture error: AdmitScripted(%d): %v", boundPID, err)
	}
	inv, err := peer.ReadScriptedAnnounce(ctx)
	if err != nil {
		t.Fatalf("fixture error: ReadScriptedAnnounce: %v", err)
	}
	if inv.Argc != 2 || !inv.Argv1IsVersion {
		t.Errorf("ANNOUNCE argv = (argc=%d, argv1IsVersion=%v); want argc=2 and argv1IsVersion=true", inv.Argc, inv.Argv1IsVersion)
	}
	return peer, inv
}

func step10ReleaseAndFinishExit(
	ctx context.Context,
	t *testing.T,
	peer *gatewaytest.NativePeer,
	prep *launchChoiceTPrep,
	done <-chan struct{},
) time.Time {
	t.Helper()
	if err := peer.ReleaseScripted(ctx); err != nil {
		t.Fatalf("fixture error: ReleaseScripted: %v", err)
	}
	if err := peer.ReadScriptedPrinted(ctx); err != nil {
		t.Fatalf("fixture error: ReadScriptedPrinted: %v", err)
	}
	if prep != nil {
		prep.mu.Lock()
		prep.printed = true
		prep.mu.Unlock()
		prep.failUnprepared(t)
	}
	select {
	case <-done:
		t.Fatal("operation returned before Acknowledge was sent")
	default:
	}
	acknowledged := time.Now()
	if err := peer.Acknowledge(ctx); err != nil {
		t.Fatalf("fixture error: Acknowledge: %v", err)
	}
	return acknowledged
}

func step10OverflowCauseCheck(t *testing.T, err error, probePath string) {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil; want overflow failure")
	}
	wantFragment := "version command " + probePath + " printed more than 4096 bytes"
	if !strings.Contains(err.Error(), wantFragment) {
		t.Errorf("error %q does not contain overflow fragment %q", err.Error(), wantFragment)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Errorf("error %v looks like deadline/cancellation instead of overflow", err)
	}
}

type step10HeldScripted struct {
	chooser *launchChoiceTChooser
	prep    *launchChoiceTPrep
}

func step10StartHeldConfiguredScripted(t *testing.T, version [3]uint32) *step10HeldScripted {
	t.Helper()
	step10RequireEmptyChildren(t, "before starting held scripted supervisor")
	h := launchChoiceTNewHome(t)
	trial, staged := launchChoiceTScriptedTrial(t, h, 0)
	configured := h.work.wrapper(t, "configured", staged)
	prep := launchChoiceTNewPrep(t)

	c := &launchChoiceTChooser{
		h:          h,
		configured: configured,
		chooser:    make(chan func(context.Context, []byte) (workerproc.Launch, error), 1),
		bin:        launchChoiceTNewDir(t, filepath.Dir(h.stable())),
		stopped:    make(chan struct{}),
	}
	var stopOnce, releaseOnce sync.Once
	gate := make(chan struct{})
	hooks := prep.hooks(serveshim.Hooks{
		RestartChooser: func(choose func(context.Context, []byte) (workerproc.Launch, error)) {
			select {
			case c.chooser <- choose:
			default:
			}
		},
		Launching:     func() { <-gate },
		StopInhibited: func() { stopOnce.Do(func() { close(c.stopped) }) },
	})
	c.run = launchChoiceTStart(t, h, configured.Image.Path, step10ScriptedSupervisorVersion, nil, hooks)
	t.Cleanup(func() {
		c.run.cancel()
		_, _ = stopTAwait(t, (<-chan struct{})(c.stopped), launchChoiceTWait, "the stop's inhibition of further starts")
		releaseOnce.Do(func() { close(gate) })
	})

	peer, _ := launchChoiceTAdmitScripted(t.Context(), t, trial, c.run.done, gatewaytest.NativeVersionScript{
		Output:  2,
		Version: version,
	})
	step10ReleaseAndFinishExit(t.Context(), t, peer, prep, c.run.done)
	c.awaitDecision(t, prep.first, prep.failUnprepared)
	step10RequireEmptyChildren(t, "after configured scripted preparation")
	return &step10HeldScripted{chooser: c, prep: prep}
}

func step10RunOlderCandidateScripted(t *testing.T, member string) {
	t.Helper()
	launchChoiceTTrials(t, func(t *testing.T) bool {
		held := step10StartHeldConfiguredScripted(t, [3]uint32{1, 2, 5})
		c := held.chooser
		configuredWant := launchChoiceTGot{Image: c.configured.Image, Version: "1.2.5"}
		launchChoiceTAccepted(t.Context(), t, c, []byte("{}"), nil, configuredWant)
		step10RequireEmptyChildren(t, "after no-candidate baseline check")

		trial, stable := c.stableScripted(t, 0)
		entered := time.Now()
		call := c.call(t.Context(), t, launchChoiceTBody(member, stable.Image.Path))
		peer, _ := launchChoiceTAdmitScripted(t.Context(), t, trial, call.done, gatewaytest.NativeVersionScript{
			Output:  2,
			Version: [3]uint32{1, 2, 4},
		})
		acknowledged := step10ReleaseAndFinishExit(t.Context(), t, peer, nil, call.done)
		call.await(t)
		if call.at.Before(acknowledged) {
			t.Fatal("fixture error: chooseRestart return precedes Acknowledge")
		}
		earliest := entered.Add(launchChoiceTVersionBound)
		if acknowledged.After(earliest.Add(-launchChoiceTMargin)) || !call.at.Before(earliest) {
			t.Logf("does not count: ack %v and return %v before earliest expiry", earliest.Sub(acknowledged), earliest.Sub(call.at))
			return false
		}
		step10RequireEmptyChildren(t, "after candidate refusal join")
		if !launchChoiceTIsCandidate(call.err) {
			t.Errorf("chooseRestart(%s) = %+v, %v; want workerproc.ErrCandidate", member, launchChoiceTOf(call.launch), call.err)
		}
		launchChoiceTAccepted(t.Context(), t, c, []byte("{}"), nil, configuredWant)
		return true
	})
}

func (c *launchChoiceTChooser) stableScripted(t *testing.T, probes gatewaytest.NativeVersionEnv) (*gatewaytest.NativeTrial, workerproc.Executable) {
	t.Helper()
	trial, staged := launchChoiceTScriptedTrial(t, c.h, probes)
	return trial, c.bin.wrapper(t, filepath.Base(c.h.stable()), staged)
}

// TestStep10ScriptedObservations covers the deferred scripted-version observations in isolated per-row processes
// with non-consuming direct-child census binding before every admission.
func TestStep10ScriptedObservations(t *testing.T) {
	rows := map[string]func(t *testing.T){
		"error: a configured executable printing an invalid nonempty version is a named start failure": func(t *testing.T) {
			launchChoiceTTrials(t, func(t *testing.T) bool {
				step10RequireEmptyChildren(t, "before starting configured invalid-version trial")
				h := launchChoiceTNewHome(t)
				trial, staged := launchChoiceTScriptedTrial(t, h, 0)
				exe := h.work.wrapper(t, "worker", staged)
				prep := launchChoiceTNewPrep(t)
				run := launchChoiceTStart(t, h, exe.Image.Path, step10ScriptedSupervisorVersion, nil, prep.hooks(serveshim.Hooks{}))
				c := &launchChoiceTConfigured{h: h, exe: exe, run: run, prep: prep}

				peer, _ := launchChoiceTAdmitScripted(t.Context(), t, trial, run.done, gatewaytest.NativeVersionScript{
					Output: 1,
					Line:   "not-a-version",
					Status: 0,
				})
				acknowledged := step10ReleaseAndFinishExit(t.Context(), t, peer, prep, run.done)
				c.awaitEnd(t)
				if run.doneAt.Before(acknowledged) {
					t.Fatal("fixture error: Run return precedes Acknowledge")
				}
				earliest := run.startedAt.Add(launchChoiceTVersionBound)
				if acknowledged.After(earliest.Add(-launchChoiceTMargin)) || !run.doneAt.Before(earliest) {
					t.Logf("does not count: ack %v and return %v before earliest expiry", earliest.Sub(acknowledged), earliest.Sub(run.doneAt))
					return false
				}
				step10RequireEmptyChildren(t, "after configured invalid-version failure")
				launchChoiceTVersionFailed(t, run.result, exe.Image.Path)
				if run.result == nil || !strings.Contains(run.result.Error(), "not one valid version line") {
					t.Errorf("Run result = %v; want invalid-version failure naming bad output line", run.result)
				}
				if run.result != nil {
					launchChoiceTFailed(t, h.state, run.result.Error())
				}
				return true
			})
		},
		"error: a configured executable printing more than 4096 bytes of version output is a named start failure": func(t *testing.T) {
			launchChoiceTTrials(t, func(t *testing.T) bool {
				step10RequireEmptyChildren(t, "before starting configured overflow trial")
				h := launchChoiceTNewHome(t)
				trial, staged := launchChoiceTScriptedTrial(t, h, 0)
				exe := h.work.wrapper(t, "worker", staged)
				prep := launchChoiceTNewPrep(t)
				run := launchChoiceTStart(t, h, exe.Image.Path, step10ScriptedSupervisorVersion, nil, prep.hooks(serveshim.Hooks{}))
				c := &launchChoiceTConfigured{h: h, exe: exe, run: run, prep: prep}

				peer, _ := launchChoiceTAdmitScripted(t.Context(), t, trial, run.done, gatewaytest.NativeVersionScript{
					Output: 3,
					Count:  4097,
					Hold:   true,
				})
				released := time.Now()
				if err := peer.ReleaseScripted(t.Context()); err != nil {
					t.Fatalf("fixture error: ReleaseScripted: %v", err)
				}
				c.awaitEnd(t)
				if run.doneAt.Before(released) {
					t.Fatal("fixture error: Run return precedes ReleaseScripted")
				}
				earliest := run.startedAt.Add(launchChoiceTVersionBound)
				alarm := run.startedAt.Add(launchChoiceTAlarm)
				if released.After(earliest.Add(-launchChoiceTMargin)) {
					t.Logf("does not count: release came %v before earliest expiry", earliest.Sub(released))
					return false
				}
				if !run.doneAt.Before(alarm) {
					t.Errorf("Run returned %v after fixture alarm (%v); want overflow termination first", run.doneAt.Sub(alarm), alarm)
				} else if !run.doneAt.Before(earliest) {
					t.Logf("does not count: Run returned %v after earliest version expiry", run.doneAt.Sub(earliest))
					return false
				}
				step10RequireEmptyChildren(t, "after configured overflow join")
				launchChoiceTVersionFailed(t, run.result, exe.Image.Path)
				step10OverflowCauseCheck(t, run.result, exe.Image.Path)
				if run.result != nil {
					launchChoiceTFailed(t, h.state, run.result.Error())
				}
				return true
			})
		},
		"success: a configured version command receives only the supplied environment and reports its sole version argument": func(t *testing.T) {
			t.Setenv("SERVESHIM_LAUNCH_CHOICE_AMBIENT", "ambient")
			step10RequireEmptyChildren(t, "before starting supplied-vs-ambient trial")
			h := launchChoiceTNewHome(t)
			trial, staged := launchChoiceTScriptedTrial(t, h, 3)
			exe := h.work.wrapper(t, "worker", staged)
			prep := launchChoiceTNewPrep(t)
			gate := make(chan struct{})
			stopped := make(chan struct{})
			var stopOnce, releaseOnce sync.Once
			hooks := prep.hooks(serveshim.Hooks{
				Launching:     func() { <-gate },
				StopInhibited: func() { stopOnce.Do(func() { close(stopped) }) },
			})
			run := launchChoiceTStart(t, h, exe.Image.Path, step10ScriptedSupervisorVersion, map[string]string{
				"SERVESHIM_LAUNCH_CHOICE_SUPPLIED": "supplied",
			}, hooks)
			t.Cleanup(func() {
				run.cancel()
				_, _ = stopTAwait(t, (<-chan struct{})(stopped), launchChoiceTWait, "the stop's inhibition of further starts")
				releaseOnce.Do(func() { close(gate) })
			})

			peer, inv := launchChoiceTAdmitScripted(t.Context(), t, trial, run.done, gatewaytest.NativeVersionScript{
				Output:  2,
				Version: [3]uint32{1, 2, 5},
			})
			if diff := gocmp.Diff([]uint8{1, 0}, inv.Classes); diff != "" {
				t.Fatalf("ANNOUNCE env classes (-want +got):\n%s", diff)
			}
			_ = step10ReleaseAndFinishExit(t.Context(), t, peer, prep, run.done)
			if _, ok := stopTAwait(t, (<-chan struct{})(prep.first), launchChoiceTWait, "first worker launch attempt after PRINTED"); !ok {
				t.FailNow()
			}
			prep.failUnprepared(t)
			step10RequireEmptyChildren(t, "while first worker launch attempt is held")
			run.cancel()
			if _, ok := stopTAwait(t, (<-chan struct{})(stopped), launchChoiceTWait, "stop inhibition"); !ok {
				t.FailNow()
			}
			releaseOnce.Do(func() { close(gate) })
			if !run.wait(t, launchChoiceTWait) {
				t.FailNow()
			}
		},
		"error: a stable candidate printing more than 4096 bytes of version output is refused": func(t *testing.T) {
			launchChoiceTTrials(t, func(t *testing.T) bool {
				held := step10StartHeldConfiguredScripted(t, [3]uint32{1, 2, 4})
				c := held.chooser
				trial, stable := c.stableScripted(t, 0)
				entered := time.Now()
				call := c.call(t.Context(), t, launchChoiceTBody("script", stable.Image.Path))
				peer, _ := launchChoiceTAdmitScripted(t.Context(), t, trial, call.done, gatewaytest.NativeVersionScript{
					Output: 3,
					Count:  4097,
					Hold:   true,
				})
				released := time.Now()
				if err := peer.ReleaseScripted(t.Context()); err != nil {
					t.Fatalf("fixture error: ReleaseScripted: %v", err)
				}
				call.await(t)
				if call.at.Before(released) {
					t.Fatal("fixture error: chooseRestart return precedes ReleaseScripted")
				}
				earliest := entered.Add(launchChoiceTVersionBound)
				alarm := entered.Add(launchChoiceTAlarm)
				if released.After(earliest.Add(-launchChoiceTMargin)) {
					t.Logf("does not count: release came %v before earliest expiry", earliest.Sub(released))
					return false
				}
				if !call.at.Before(alarm) {
					t.Errorf("chooseRestart returned %v after fixture alarm (%v); want overflow refusal first", call.at.Sub(alarm), alarm)
				} else if !call.at.Before(earliest) {
					t.Logf("does not count: chooseRestart returned %v after earliest version expiry", call.at.Sub(earliest))
					return false
				}
				step10RequireEmptyChildren(t, "after candidate overflow join")
				if !launchChoiceTIsCandidate(call.err) {
					t.Errorf("chooseRestart error = %v; want workerproc.ErrCandidate", call.err)
				}
				step10OverflowCauseCheck(t, call.err, stable.Image.Path)
				launchChoiceTAccepted(t.Context(), t, c, []byte("{}"), nil, launchChoiceTGot{Image: c.configured.Image, Version: "1.2.4"})
				return true
			})
		},
		"error: a scripted stable binary older than the scripted current version is refused through script": func(t *testing.T) {
			step10RunOlderCandidateScripted(t, "script")
		},
		"error: a scripted stable binary older than the scripted current version is refused through binary": func(t *testing.T) {
			step10RunOlderCandidateScripted(t, "binary")
		},
		"success: a scripted stable binary newer than the scripted current version is accepted with its reported version": func(t *testing.T) {
			launchChoiceTTrials(t, func(t *testing.T) bool {
				held := step10StartHeldConfiguredScripted(t, [3]uint32{1, 2, 4})
				c := held.chooser
				configuredWant := launchChoiceTGot{Image: c.configured.Image, Version: "1.2.4"}

				trial, stable := c.stableScripted(t, 0)
				entered := time.Now()
				call := c.call(t.Context(), t, launchChoiceTBody("script", stable.Image.Path))
				peer, _ := launchChoiceTAdmitScripted(t.Context(), t, trial, call.done, gatewaytest.NativeVersionScript{
					Output:  2,
					Version: [3]uint32{1, 2, 5},
				})
				acknowledged := step10ReleaseAndFinishExit(t.Context(), t, peer, nil, call.done)
				call.await(t)
				if call.at.Before(acknowledged) {
					t.Fatal("fixture error: chooseRestart return precedes Acknowledge")
				}
				earliest := entered.Add(launchChoiceTVersionBound)
				if acknowledged.After(earliest.Add(-launchChoiceTMargin)) || !call.at.Before(earliest) {
					t.Logf("does not count: ack %v and return %v before earliest expiry", earliest.Sub(acknowledged), earliest.Sub(call.at))
					return false
				}
				step10RequireEmptyChildren(t, "after candidate acceptance join")
				if call.err != nil {
					t.Fatalf("chooseRestart returned error %v; want accepted stable launch", call.err)
				}
				if diff := gocmp.Diff(launchChoiceTGot{Image: stable.Image, Version: "1.2.5"}, launchChoiceTOf(call.launch)); diff != "" {
					t.Errorf("accepted launch (-want +got):\n%s", diff)
				}
				if !call.launch.Matches(stable) {
					t.Errorf("accepted launch does not match verified stable executable %s", stable.Image.Path)
				}
				launchChoiceTAccepted(t.Context(), t, c, []byte("{}"), nil, configuredWant)
				return true
			})
		},
	}

	gatewaytest.RunIsolatedRows(t, slices.Sorted(maps.Keys(rows)), func(t *testing.T, row string) {
		run, ok := rows[row]
		if !ok {
			t.Fatalf("unknown isolated row %q", row)
		}
		run(t)
	})
}
