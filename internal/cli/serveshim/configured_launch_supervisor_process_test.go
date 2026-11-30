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
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// launchChoiceTHold is how long a row holds the version command's answer: well inside its bound, and long enough that
// a report deadline armed before the preparation expires that much earlier than one armed after it.
const launchChoiceTHold = 2 * time.Second

// launchChoiceTPrepRow is one row of TestSupervisorPreparesConfiguredLaunch; an isolated row runs in its own row
// process, whose children the row observes.
type launchChoiceTPrepRow struct {
	isolated bool
	run      func(t *testing.T)
}

// launchChoiceTTrials runs trial up to three times, each as its own subtest whose cleanup ends its supervisor and its
// fixture before the next begins. A trial reports whether it counted; three that do not are a fixture error, never a
// result.
func launchChoiceTTrials(t *testing.T, trial func(t *testing.T) bool) {
	t.Helper()
	for attempt := range 3 {
		counted := false
		t.Run(fmt.Sprintf("trial %d", attempt+1), func(t *testing.T) { counted = trial(t) })
		if counted || t.Failed() {
			return
		}
	}
	t.Fatal("fixture error: no trial counted; the row decided nothing")
}

// launchChoiceTConfigured is a supervisor whose configured executable is a launcher that execs a native fixture role
// for its version command and the statement worker for every other invocation, with the version command admitted.
// Without a worker statement the launcher only execs the role: a worker launch then runs the role again, whose
// one-use capability is consumed, so that it ends within its handshake bound without a child or this test binary.
type launchChoiceTConfigured struct {
	h    launchChoiceTHome
	exe  workerproc.Executable
	run  *launchChoiceTRun
	prep *launchChoiceTPrep
	peer *gatewaytest.NativePeer
}

// launchChoiceTStartConfigured starts that supervisor under hooks and admits its version command; a worker launch
// that begins first fails the row at once.
func launchChoiceTStartConfigured(t *testing.T, role gatewaytest.NativeRole, worker string, hooks serveshim.Hooks) *launchChoiceTConfigured {
	t.Helper()
	c := &launchChoiceTConfigured{h: launchChoiceTNewHome(t)}
	trial, staged := launchChoiceTTrial(t, c.h, role)
	if worker == "" {
		c.exe = c.h.work.wrapper(t, "worker", staged)
	} else {
		c.exe = c.h.work.launcher(t, "worker", launchChoiceTExec(t, staged), worker)
	}
	c.prep = launchChoiceTNewPrep(t)
	c.run = launchChoiceTStart(t, c.h, c.exe.Image.Path, fixtureVersion, nil, c.prep.hooks(hooks))
	c.peer = c.prep.admit(t, trial, role)
	return c
}

// awaitEnd waits for Run's return with no worker launch before it.
func (c *launchChoiceTConfigured) awaitEnd(t *testing.T) {
	t.Helper()
	select {
	case <-c.run.done:
	case <-c.prep.first:
		t.Fatal("a worker launch began; want the named start failure before any launch")
	case <-time.After(launchChoiceTVersionBound + launchChoiceTWait):
		t.Fatal("Run did not return")
	}
	if n := c.prep.count(); n != 0 {
		t.Errorf("%d worker launches began during Run; want none", n)
	}
}

// launchChoiceTFailedExit is the row of a configured version command that printed a valid version and then failed:
// the version role writes its line and reports PRINTED, and the row then closes its connection instead of
// acknowledging, on which the role exits nonzero. The supervisor is not stopped. The decisive act is the close, whose
// moment is taken immediately before it; a trial counts only when it came at least launchChoiceTMargin before the
// command's earliest expiry and Run returned before that expiry, so that the command's own bound cannot have decided.
func launchChoiceTFailedExit(t *testing.T) {
	launchChoiceTTrials(t, func(t *testing.T) bool {
		c := launchChoiceTStartConfigured(t, gatewaytest.NativeVersion, "", serveshim.Hooks{})
		c.prep.release(t, c.peer)
		closed := time.Now()
		if err := c.peer.Close(); err != nil {
			t.Fatalf("fixture error: close the version role's connection: %v", err)
		}
		c.awaitEnd(t)
		if c.run.doneAt.Before(closed) {
			t.Fatal("fixture error: Run's return is dated before the close it followed")
		}
		earliest := c.run.startedAt.Add(launchChoiceTVersionBound)
		if closed.After(earliest.Add(-launchChoiceTMargin)) || !c.run.doneAt.Before(earliest) {
			t.Logf("does not count: the close came %v and the return %v before the version command's earliest expiry", earliest.Sub(closed), earliest.Sub(c.run.doneAt))
			return false
		}
		launchChoiceTVersionFailed(t, c.run.result, c.exe.Image.Path)
		if c.run.result != nil {
			launchChoiceTFailed(t, c.h.state, c.run.result.Error())
		}
		return true
	})
}

// launchChoiceTStopDuringRead stops a supervisor while its configured version command (the hang role) is admitted
// and pending, and lets check judge the result. The decisive act is the stop; its moment is taken immediately before
// it. The command cannot have started before Run did, so its own bound cannot end it before Run's start plus that
// bound: a trial counts only when the stop came at least launchChoiceTMargin before that earliest expiry. The
// connection to the hang role stays open until Run returned, so that only the supervisor can end the command.
func launchChoiceTStopDuringRead(check func(t *testing.T, c *launchChoiceTConfigured, stopped, earliest time.Time) bool) launchChoiceTPrepRow {
	return launchChoiceTPrepRow{isolated: true, run: func(t *testing.T) {
		launchChoiceTTrials(t, func(t *testing.T) bool {
			c := launchChoiceTStartConfigured(t, gatewaytest.NativeVersionHang, "", serveshim.Hooks{})
			launchChoiceTCheckChildren(t, launchChoiceTLiveChild, "while the version command runs")
			select {
			case <-c.run.done:
				t.Fatalf("Run returned %v before the stop; want it pending in the version command", c.run.result)
			default:
			}
			earliest := c.run.startedAt.Add(launchChoiceTVersionBound)
			stopped := time.Now()
			c.run.cancel()
			if stopped.After(earliest.Add(-launchChoiceTMargin)) {
				t.Logf("does not count: the stop came %v before the version command's earliest expiry; want at least %v", earliest.Sub(stopped), launchChoiceTMargin)
				return false
			}
			return check(t, c, stopped, earliest)
		})
	}}
}

// TestSupervisorPreparesConfiguredLaunch checks the supervisor's one preparation of its configured launch: an
// independent configured executable reports its version through a bounded command before the first report deadline
// is armed; the executable is inspected again after the command; a failure is a named start failure before any
// worker launch; a stop during the command ends and reaps it without a failure; and the version the command reported
// is the one both pid publications of the worker record, with the resolved file. Every version command here is the
// native fixture's version or hang role, observed on its control channel.
func TestSupervisorPreparesConfiguredLaunch(t *testing.T) {
	const name = "TestSupervisorPreparesConfiguredLaunch"
	tests := map[string]launchChoiceTPrepRow{
		// Catches a supervisor that ignores the exit status of the version command, or starts the worker anyway: the
		// command printed a valid version and then exited nonzero.
		"error: a version command that fails is a named start failure before any worker launch": {run: launchChoiceTFailedExit},
		// Catches a version command without a bound: only the bound, before the hang role's own alarm, can end it while
		// the row holds its connection open. The bound's exact moment is credited to the landed adapter rows.
		"error: a version command that never ends is a named start failure before any worker launch": {isolated: true, run: func(t *testing.T) {
			launchChoiceTTrials(t, func(t *testing.T) bool {
				c := launchChoiceTStartConfigured(t, gatewaytest.NativeVersionHang, "", serveshim.Hooks{})
				launchChoiceTCheckChildren(t, launchChoiceTLiveChild, "while the version command runs")
				switch launchChoiceTAwaitNoChild(t, "the end of the hanging version command", c.run.startedAt.Add(launchChoiceTAlarm)) {
				case launchChoiceTMissed:
					t.Errorf("the hanging version command was still there at the earliest moment its own alarm could end it; want its bound to end it first")
				case launchChoiceTUndecided:
					t.Log("does not count: the census saw the command's end only after the earliest moment of its own alarm")
					return false
				}
				c.awaitEnd(t)
				launchChoiceTVersionFailed(t, c.run.result, c.exe.Image.Path)
				if c.run.result != nil {
					launchChoiceTFailed(t, c.h.state, c.run.result.Error())
				}
				return true
			})
		}},
		// Catches a record that keeps the configured spelling of the path, the configured file's identity or the
		// supervisor's own version (1.2.3) instead of the resolved launch and the version its command reported (1.2.4).
		// Its worker is the package's owned fixture worker, which must report a listener.
		"success: both pid publications of the worker record the resolved file and the reported version": {run: func(t *testing.T) {
			h := launchChoiceTNewHome(t)
			trial, staged := launchChoiceTTrial(t, h, gatewaytest.NativeVersion)
			resolved := h.work.launcher(t, "worker", launchChoiceTExec(t, staged), launchChoiceTOwnedWorker(t))
			if err := h.work.root.Symlink("worker", "worker-link"); err != nil {
				t.Fatal(err)
			}
			var records launchChoiceTRecords
			published, sawPublished := launchChoiceTSignal()
			recording, publishedHook := records.hooks(h.state, sawPublished)
			prep := launchChoiceTNewPrep(t)
			launchChoiceTStart(t, h, filepath.Join(h.work.path, "worker-link"), fixtureVersion, nil, prep.hooks(serveshim.Hooks{Recording: recording, Published: publishedHook}))
			prep.answer(t, prep.admit(t, trial, gatewaytest.NativeVersion))
			if _, ok := stopTAwait(t, (<-chan struct{})(published), launchChoiceTWait, "the worker's eligible pid record"); !ok {
				t.FailNow()
			}
			prep.failUnprepared(t)
			records.check(t, resolved.Image, launchChoiceTAnswer)
		}},
		// Catches a report deadline whose expiry is observed before the preparation could have ended. Whether the
		// timer was actually armed after the preparation, rather than observed late, is decided by reading.
		"success: the report deadline expires only after the version was read": {isolated: true, run: func(t *testing.T) {
			expiry := make(chan time.Time, 1)
			c := launchChoiceTStartConfigured(t, gatewaytest.NativeVersion, launchChoiceTSleep, serveshim.Hooks{ReportExpiring: func() {
				select {
				case expiry <- time.Now():
				default:
				}
			}})
			launchChoiceTCheckChildren(t, launchChoiceTLiveChild, "while the version command is held")
			<-time.After(launchChoiceTHold)
			// The preparation ends only after the answer released here was printed, so a deadline armed after it
			// cannot expire before released plus the report timeout.
			released := time.Now()
			c.prep.answer(t, c.peer)
			got, ok := stopTAwait(t, (<-chan time.Time)(expiry), launchChoiceTReportTimeout+launchChoiceTWait, "the report deadline")
			if !ok {
				t.FailNow()
			}
			c.prep.failUnprepared(t)
			if took := got.Sub(released); took < launchChoiceTReportTimeout {
				t.Errorf("the report deadline expired %v after the version answer was released; want at least %v", took, launchChoiceTReportTimeout)
			}
		}},
		// Catches a preparation that does not inspect the configured executable again after its version command: the
		// command printed a valid version and was acknowledged, so only the second inspection can refuse it. The
		// replacement's version role is unconsumed and exists only after its watch started, so a first run of it
		// during Run would connect on its own trial; the watch covers Run until it returned.
		"error: a configured executable replaced during its version command is a named start failure": {isolated: true, run: func(t *testing.T) {
			launchChoiceTTrials(t, func(t *testing.T) bool {
				c := launchChoiceTStartConfigured(t, gatewaytest.NativeVersion, "", serveshim.Hooks{})
				second, staged := launchChoiceTTrial(t, c.h, gatewaytest.NativeVersion)
				c.h.work.wrapper(t, "worker-new", staged)
				again := launchChoiceTWatchUnrun(t, second, gatewaytest.NativeVersion)
				if err := c.h.work.replace("worker-new", "worker"); err != nil {
					t.Fatal(err)
				}
				c.prep.release(t, c.peer)
				acknowledged := time.Now()
				if err := c.peer.Acknowledge(c.prep.ctx); err != nil {
					t.Fatalf("fixture error: Acknowledge: %v", err)
				}
				c.awaitEnd(t)
				again.check(t, "the replaced launch path")
				if c.run.doneAt.Before(acknowledged) {
					t.Fatal("fixture error: Run's return is dated before the acknowledgment it followed")
				}
				earliest := c.run.startedAt.Add(launchChoiceTVersionBound)
				if acknowledged.After(earliest.Add(-launchChoiceTMargin)) || !c.run.doneAt.Before(earliest) {
					t.Logf("does not count: the acknowledgment came %v and the return %v before the version command's earliest expiry", earliest.Sub(acknowledged), earliest.Sub(c.run.doneAt))
					return false
				}
				launchChoiceTVersionFailed(t, c.run.result, c.exe.Image.Path)
				if c.run.result != nil {
					launchChoiceTFailed(t, c.h.state, c.run.result.Error())
				}
				return true
			})
		}},
		// Catches a stop that leaves the version command running until its bound, or kills it without reaping it.
		"success: a stop during the version command ends and reaps it": launchChoiceTStopDuringRead(func(t *testing.T, c *launchChoiceTConfigured, _, earliest time.Time) bool {
			switch launchChoiceTAwaitNoChild(t, "the end of the version command after the stop", earliest) {
			case launchChoiceTMissed:
				t.Errorf("the version command was still there, live or unreaped, at its earliest expiry; want the stop to end and reap it before")
			case launchChoiceTUndecided:
				t.Log("does not count: the census saw the command's end only after its earliest expiry")
				return false
			}
			c.awaitEnd(t)
			launchChoiceTCheckChildren(t, launchChoiceTNoChild, "after Run returned")
			return true
		}),
		// Catches a stop during the version command reported as a start failure.
		"success: a stop during the version command ends Run without a start failure": launchChoiceTStopDuringRead(func(t *testing.T, c *launchChoiceTConfigured, stopped, _ time.Time) bool {
			c.awaitEnd(t)
			if c.run.doneAt.Before(stopped) {
				t.Fatal("fixture error: Run's return is dated before the stop it followed")
			}
			if c.run.result != nil {
				t.Errorf("Run's result after a stop during the version command = %v; want nil", c.run.result)
			}
			if strings.Contains(c.run.stderr.String(), launchChoiceTVersionFailure) {
				t.Errorf("the supervisor reported a start failure after a stop: %q", c.run.stderr.String())
			}
			launchChoiceTNoFailure(t, c.h.state)
			return true
		}),
	}
	maps.Copy(tests, launchChoiceTPlatformRows)
	if launchChoiceTInRow(name) {
		launchChoiceTRunRow(t, name, func(row string) func(*testing.T) { return tests[row].run })
		return
	}
	for row, tt := range tests {
		t.Run(row, func(t *testing.T) {
			if tt.isolated {
				launchChoiceTInRowProcess(t, name, row)
				return
			}
			tt.run(t)
		})
	}
}
