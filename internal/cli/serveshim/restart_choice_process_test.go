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
	"maps"
	"path/filepath"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// launchChoiceTChooser is a supervisor held at the launch of its first worker, with the restart decision it
// published and the held directory of its stable binary, created and opened before the supervisor started.
type launchChoiceTChooser struct {
	h          launchChoiceTHome
	bin        *launchChoiceTDir
	configured workerproc.Executable
	run        *launchChoiceTRun
	chooser    chan func(context.Context, []byte) (workerproc.Launch, error)
	choose     func(ctx context.Context, body []byte) (workerproc.Launch, error)
	stopped    chan struct{}
}

// launchChoiceTHeld starts the row's supervisor with a configured launcher that only execs the native version role,
// answers it, waits until the supervisor began the launch of its first worker after the answer, holds that launch,
// so that the supervisor stays prepared and starts no worker, and waits for its decision.
func launchChoiceTHeld(t *testing.T) *launchChoiceTChooser {
	t.Helper()
	h := launchChoiceTNewHome(t)
	trial, staged := launchChoiceTTrial(t, h, gatewaytest.NativeVersion)
	configured := h.work.wrapper(t, "configured", staged)
	prep := launchChoiceTNewPrep(t)
	c := launchChoiceTStartHeld(t, h, configured, fixtureVersion, prep.hooks)
	prep.answer(t, prep.admit(t, trial, gatewaytest.NativeVersion))
	c.awaitDecision(t, prep.first, prep.failUnprepared)
	return c
}

// launchChoiceTStartHeld creates and opens the stable binary's directory, then starts a supervisor of configured
// and version whose first launch is held; wrap adds the row's own hooks. Cleanup stops it, and releases the launch
// only once the stop inhibited starts.
func launchChoiceTStartHeld(t *testing.T, h launchChoiceTHome, configured workerproc.Executable, version string, wrap func(serveshim.Hooks) serveshim.Hooks) *launchChoiceTChooser {
	t.Helper()
	c := &launchChoiceTChooser{h: h, configured: configured, chooser: make(chan func(context.Context, []byte) (workerproc.Launch, error), 1)}
	c.bin = launchChoiceTNewDir(t, filepath.Dir(h.stable()))
	// The stop's mark is a latch: a row and the cleanup may both wait for it.
	c.stopped = make(chan struct{})
	var stopOnce sync.Once
	gate := make(chan struct{})
	var release sync.Once
	c.run = launchChoiceTStart(t, h, configured.Image.Path, version, nil, wrap(serveshim.Hooks{
		RestartChooser: func(choose func(context.Context, []byte) (workerproc.Launch, error)) {
			select {
			case c.chooser <- choose:
			default:
			}
		},
		Launching:     func() { <-gate },
		StopInhibited: func() { stopOnce.Do(func() { close(c.stopped) }) },
	}))
	t.Cleanup(func() {
		c.run.cancel()
		_, _ = stopTAwait(t, (<-chan struct{})(c.stopped), launchChoiceTWait, "the stop's inhibition of further starts")
		release.Do(func() { close(gate) })
	})
	return c
}

// awaitDecision waits until the first launch began, runs check, and waits for the published decision.
func (c *launchChoiceTChooser) awaitDecision(t *testing.T, first <-chan struct{}, check func(t *testing.T)) {
	t.Helper()
	select {
	case <-first:
		check(t)
	case <-c.run.done:
		t.Fatalf("Run returned %v before its first launch", c.run.result)
	case <-time.After(launchChoiceTWait):
		t.Fatal("the first launch did not begin")
	}
	// The decision is published before or independently of the held launch, so it is awaited for as long as any
	// other supervisor event.
	var ok bool
	if c.choose, ok = stopTAwait(t, (<-chan func(context.Context, []byte) (workerproc.Launch, error))(c.chooser), launchChoiceTWait, "the supervisor's restart decision"); !ok {
		t.FailNow()
	}
}

// candidate stages role in a new trial and creates, in the held directory d, the launcher name that execs it.
func (c *launchChoiceTChooser) candidate(t *testing.T, d *launchChoiceTDir, name string, role gatewaytest.NativeRole) (*gatewaytest.NativeTrial, workerproc.Executable) {
	t.Helper()
	trial, staged := launchChoiceTTrial(t, c.h, role)
	return trial, d.wrapper(t, name, staged)
}

// stable stages role as the stable binary under the gateway home.
func (c *launchChoiceTChooser) stable(t *testing.T, role gatewaytest.NativeRole) (*gatewaytest.NativeTrial, workerproc.Executable) {
	t.Helper()
	return c.candidate(t, c.bin, filepath.Base(c.h.stable()), role)
}

// launchChoiceTCall is one decision made on its own goroutine; at is the moment it returned. Its result fields are
// read only after done was observed.
type launchChoiceTCall struct {
	done   chan struct{}
	launch workerproc.Launch
	err    error
	at     time.Time
}

// call starts the decision on body under a context derived from ctx. The call is owned by the row: its cleanup,
// registered after the trials and the supervisor it uses and so run before theirs, stops the supervisor, which is what
// ends a pending decision, cancels that context, and joins the call within launchChoiceTWait before any of them is
// dismantled.
func (c *launchChoiceTChooser) call(ctx context.Context, t *testing.T, body []byte) *launchChoiceTCall {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	call := &launchChoiceTCall{done: make(chan struct{})}
	go func() {
		defer close(call.done)
		call.launch, call.err = c.choose(ctx, body)
		call.at = time.Now()
	}()
	t.Cleanup(func() {
		c.run.cancel()
		cancel()
		if _, ok := stopTAwait(t, (<-chan struct{})(call.done), launchChoiceTWait, "the return of chooseRestart at cleanup"); !ok {
			t.Error("fixture error: chooseRestart did not return at cleanup; its trial and supervisor are dismantled under it")
		}
	})
	return call
}

func (call *launchChoiceTCall) await(t *testing.T) {
	t.Helper()
	if _, ok := stopTAwait(t, (<-chan struct{})(call.done), launchChoiceTWait, "the return of chooseRestart"); !ok {
		t.FailNow()
	}
}

// admitDuring admits the candidate's version command of role while call runs; it returns nil and fails the row when
// the call returned before any command of the role connected.
func (call *launchChoiceTCall) admitDuring(t *testing.T, trial *gatewaytest.NativeTrial, role gatewaytest.NativeRole) *gatewaytest.NativePeer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), launchChoiceTWait)
	defer cancel()
	go func() {
		select {
		case <-call.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	peer := launchChoiceTAdmit(ctx, t, trial, role)
	if peer == nil {
		select {
		case <-call.done:
			t.Errorf("chooseRestart returned (%v) before the candidate's version command connected; want the command run first", call.err)
		default:
			t.Errorf("fixture error: the candidate's version command did not connect within %v while chooseRestart was pending", launchChoiceTWait)
		}
		return nil
	}
	t.Cleanup(func() { _ = peer.Close() })
	return peer
}

// launchChoiceTGot is what a row compares of a decided launch.
type launchChoiceTGot struct {
	Image   procinfo.Image
	Version string
}

func launchChoiceTOf(l workerproc.Launch) launchChoiceTGot {
	return launchChoiceTGot{Image: l.Image(), Version: l.Version()}
}

// launchChoiceTBody returns a restart body whose member names path.
func launchChoiceTBody(member, path string) []byte {
	return []byte("{\"" + member + "\":\"" + path + "\"}")
}

// launchChoiceTAccepted checks that the decision on body is want. When trial is not nil, the candidate is its
// version role, which must connect during the call and is answered; the call must still be pending when the answer was
// printed, and its return must not be dated before the acknowledgment.
func launchChoiceTAccepted(ctx context.Context, t *testing.T, c *launchChoiceTChooser, body []byte, trial *gatewaytest.NativeTrial, want launchChoiceTGot) workerproc.Launch {
	t.Helper()
	call := c.call(ctx, t, body)
	var acknowledged time.Time
	if trial != nil {
		if peer := call.admitDuring(t, trial, gatewaytest.NativeVersion); peer != nil {
			if err := peer.RequestVersion(t.Context()); err != nil {
				t.Fatalf("fixture error: RequestVersion: %v", err)
			}
			select {
			case <-call.done:
				t.Fatalf("chooseRestart returned %v before its version command's answer was acknowledged; want it pending in the command", call.err)
			default:
			}
			acknowledged = time.Now()
			if err := peer.Acknowledge(t.Context()); err != nil {
				t.Fatalf("fixture error: Acknowledge: %v", err)
			}
		}
	}
	call.await(t)
	if call.at.Before(acknowledged) {
		t.Fatal("fixture error: the return of chooseRestart is dated before the acknowledgment it followed")
	}
	if call.err != nil {
		t.Fatalf("chooseRestart(%s) = %v; want %+v", body, call.err, want)
	}
	if diff := gocmp.Diff(want, launchChoiceTOf(call.launch)); diff != "" {
		t.Errorf("chooseRestart(%s) (-want +got):\n%s", body, diff)
	}
	return call.launch
}

// launchChoiceTRefusedUnrun checks that the decision on body is a candidate refusal and that no staged command of
// trials connected during it: each watch covers the whole call and is checked after it returned.
func launchChoiceTRefusedUnrun(t *testing.T, c *launchChoiceTChooser, body []byte, trials ...*gatewaytest.NativeTrial) {
	t.Helper()
	watches := make([]*launchChoiceTUnrun, 0, len(trials))
	for _, trial := range trials {
		watches = append(watches, launchChoiceTWatchUnrun(t, trial, gatewaytest.NativeVersion))
	}
	got, err := c.choose(t.Context(), body)
	if !launchChoiceTIsCandidate(err) {
		t.Errorf("chooseRestart(%s) = %+v, %v; want a refusal matching workerproc.ErrCandidate", body, launchChoiceTOf(got), err)
	}
	for _, w := range watches {
		w.check(t, "a candidate of chooseRestart("+string(body)+")")
	}
}

// launchChoiceTInteractive runs one trial of a stable candidate whose version command is the native fixture's role,
// driven by drive once the command announced itself and the call is pending; chooseRestart runs on its own goroutine
// with a context that never ends. drive returns the moment taken immediately before its decisive act. The command's
// own bound cannot end it before the call's entry plus that bound (its earliest expiry): a trial counts only when the
// decisive act came at least launchChoiceTMargin before that moment. A call that returns at or after it either fails
// the row, when late is true because only the decisive act may end it so early, or does not count, as the bound may
// have refused it. Three trials that do not count are a fixture error, never a result.
func launchChoiceTInteractive(t *testing.T, role gatewaytest.NativeRole, late bool, drive func(t *testing.T, c *launchChoiceTChooser, peer *gatewaytest.NativePeer) time.Time) {
	t.Helper()
	launchChoiceTTrials(t, func(t *testing.T) bool {
		c := launchChoiceTHeld(t)
		trial, stable := c.stable(t, role)
		entered := time.Now()
		call := c.call(t.Context(), t, launchChoiceTBody("script", stable.Image.Path))
		peer := call.admitDuring(t, trial, role)
		if peer == nil {
			t.FailNow()
		}
		launchChoiceTCheckChildren(t, launchChoiceTLiveChild, "while the version command runs")
		select {
		case <-call.done:
			t.Fatalf("chooseRestart returned %v before the decisive act; want it pending in the version command", call.err)
		default:
		}
		decisive := drive(t, c, peer)
		call.await(t)
		if call.at.Before(decisive) {
			t.Fatal("fixture error: the return of chooseRestart is dated before the decisive act it followed")
		}
		earliest := entered.Add(launchChoiceTVersionBound)
		if decisive.After(earliest.Add(-launchChoiceTMargin)) {
			t.Logf("does not count: the decisive act came %v before the version command's earliest expiry; want at least %v", earliest.Sub(decisive), launchChoiceTMargin)
			return false
		}
		if !call.at.Before(earliest) {
			if !late {
				t.Logf("does not count: chooseRestart returned %v after the version command's earliest expiry", call.at.Sub(earliest))
				return false
			}
			t.Errorf("chooseRestart returned %v after the version command's earliest expiry, though the decisive act came %v before it; want it to end the call", call.at.Sub(earliest), earliest.Sub(decisive))
		}
		if !launchChoiceTIsCandidate(call.err) {
			t.Errorf("chooseRestart = %v; want a refusal matching workerproc.ErrCandidate", call.err)
		}
		launchChoiceTCheckChildren(t, launchChoiceTNoChild, "once chooseRestart returned")
		return true
	})
}

// launchChoiceTChoiceRow is a row of TestRestartChoice; an isolated row runs in its own process.
type launchChoiceTChoiceRow struct {
	isolated bool
	run      func(t *testing.T)
}

// TestRestartChoice checks the supervisor's restart decision over real files, called through the decision a real
// supervisor published while it is prepared and holds its first launch: which candidates keep, take or refuse a
// launch, which version commands connect during the decision, the bound of a stable candidate's version command, the
// second inspection after it, the end of the decision with the supervisor's stop, and that the decision commits
// nothing. Every version command here is the native fixture's version role, which answers 1.2.4, or its hang role. The
// configured launcher's answers 1.2.4 too, except in the Linux rows, where the current version is the one given.
func TestRestartChoice(t *testing.T) {
	const name = "TestRestartChoice"
	configured := func(c *launchChoiceTChooser) launchChoiceTGot {
		return launchChoiceTGot{Image: c.configured.Image, Version: launchChoiceTAnswer}
	}
	accepted := func(e workerproc.Executable) launchChoiceTGot {
		return launchChoiceTGot{Image: e.Image, Version: launchChoiceTAnswer}
	}
	tests := map[string]launchChoiceTChoiceRow{
		// Catches a decision that judges the configured file again for a body that names no candidate: the file at
		// that path was replaced after the preparation, so such a decision refuses it or returns another launch. An
		// inspection whose result is discarded is not observable here, and the row claims none.
		"success: a body naming no candidate keeps the current choice after the configured file was replaced": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			c.h.work.decoy(t, "configured-new")
			if err := c.h.work.replace("configured-new", "configured"); err != nil {
				t.Fatal(err)
			}
			launchChoiceTAccepted(t.Context(), t, c, []byte("{}"), nil, configured(c))
		}},
		// Catches a decision that refuses the current choice's own file, wants a stable binary for it, or takes the
		// version of a second run of its version command: that command's one-use role was consumed by the preparation,
		// so a second run cannot answer. A second run whose failure the decision discards is not observable here: a
		// consumed capability prevents a second admission, not a second execution, and the row claims no count.
		"success: the current choice's own file is the current choice and needs no stable binary": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("script", c.configured.Image.Path), nil, configured(c))
		}},
		// Catches a candidate inspected without resolving its links, which is then no regular file, and a launch
		// built from the candidate's spelling instead of the recorded path.
		"success: a link to the current choice's file returns the current choice with its recorded path": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			if err := c.h.work.root.Symlink("configured", "configured-link"); err != nil {
				t.Fatal(err)
			}
			launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("script", filepath.Join(c.h.work.path, "configured-link")), nil, configured(c))
		}},
		// Catches a stable binary accepted without its version command having run.
		"success: a stable binary of the current version is accepted once its version command ran": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			trial, stable := c.stable(t, gatewaytest.NativeVersion)
			launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("script", stable.Image.Path), trial, accepted(stable))
		}},
		// Catches an accepted stable launch that does not hold its file's identity or the stable binary's
		// authorisation, which refuses a file other users may write.
		"success: an accepted stable launch matches its file and not a group-writable one": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			trial, stable := c.stable(t, gatewaytest.NativeVersion)
			got := launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("script", stable.Image.Path), trial, accepted(stable))
			writable := stable
			writable.Mode |= 0o020
			if !got.Matches(stable) || got.Matches(writable) {
				t.Errorf("the accepted launch matches its file: %v, and the group-writable file: %v; want true and false", got.Matches(stable), got.Matches(writable))
			}
		}},
		// Catches a decision that commits the launch it accepted.
		"success: an accepted stable binary does not become the current choice": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			trial, stable := c.stable(t, gatewaytest.NativeVersion)
			launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("script", stable.Image.Path), trial, accepted(stable))
			launchChoiceTAccepted(t.Context(), t, c, []byte("{}"), nil, configured(c))
		}},
		// Catches a decision that reads only the script member.
		"success: a stable binary named through the binary member is accepted": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			trial, stable := c.stable(t, gatewaytest.NativeVersion)
			launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("binary", stable.Image.Path), trial, accepted(stable))
		}},
		// Catches a stable path inspected without resolving its link, which then matches no resolved candidate.
		"success: a stable path that is a link is judged by the file it names": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			real := launchChoiceTNewDir(t, filepath.Join(c.h.home, "stable-real"))
			trial, target := c.candidate(t, real, "model-gateway", gatewaytest.NativeVersion)
			if err := c.bin.root.Symlink(target.Image.Path, filepath.Base(c.h.stable())); err != nil {
				t.Fatal(err)
			}
			launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("script", c.h.stable()), trial, accepted(target))
		}},
		// Catches a candidate judged by its spelling instead of the file it resolves to.
		"success: a link to the stable binary is accepted as the stable binary": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			trial, stable := c.stable(t, gatewaytest.NativeVersion)
			if err := c.h.work.root.Symlink(stable.Image.Path, "stable-link"); err != nil {
				t.Fatal(err)
			}
			launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("script", filepath.Join(c.h.work.path, "stable-link")), trial, accepted(stable))
		}},
		// Catches an inspection failure returned without matching workerproc.ErrCandidate.
		"error: a candidate that names nothing is refused as a candidate": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			launchChoiceTRefusedUnrun(t, c, launchChoiceTBody("script", filepath.Join(c.h.home, "missing")))
		}},
		// Catches a body that is not parsed as the restart request it must be.
		"error: a malformed body is refused as a candidate": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			launchChoiceTRefusedUnrun(t, c, []byte(`{"script":`))
		}},
		// Catches a candidate judged by a directory it names instead of the file it resolves to: the candidate's
		// directory is a link, beside the stable binary, to a foreign directory.
		"error: a candidate through a linked foreign directory is refused and its version command never connects": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			stableTrial, _ := c.stable(t, gatewaytest.NativeVersion)
			foreign := launchChoiceTNewDir(t, filepath.Join(c.h.home, "foreign"))
			foreignTrial, _ := c.candidate(t, foreign, "model-gateway", gatewaytest.NativeVersion)
			if err := c.bin.root.Symlink(foreign.path, "linked"); err != nil {
				t.Fatal(err)
			}
			launchChoiceTRefusedUnrun(t, c, launchChoiceTBody("script", filepath.Join(c.bin.path, "linked", "model-gateway")), stableTrial, foreignTrial)
		}},
		// Catches a decision bound to the requester's context: a requester that is gone does not end a decision the
		// live supervisor makes.
		"success: a cancelled requester does not end the decision of a live supervisor": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			trial, stable := c.stable(t, gatewaytest.NativeVersion)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			launchChoiceTAccepted(ctx, t, c, launchChoiceTBody("script", stable.Image.Path), trial, accepted(stable))
		}},
		// Catches a decision that runs, or accepts, a file that is neither the current choice, the configured
		// executable nor the stable binary.
		"error: a foreign file is refused and its version command never connects": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			foreign := launchChoiceTNewDir(t, filepath.Join(c.h.home, "foreign"))
			trial, file := c.candidate(t, foreign, "model-gateway", gatewaytest.NativeVersion)
			launchChoiceTRefusedUnrun(t, c, launchChoiceTBody("script", file.Image.Path), trial)
		}},
		// Catches a candidate judged by its directory or its name instead of the file it resolves to.
		"error: a link beside the stable binary to a foreign file is refused and its version command never connects": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			stableTrial, _ := c.stable(t, gatewaytest.NativeVersion)
			foreign := launchChoiceTNewDir(t, filepath.Join(c.h.home, "foreign"))
			foreignTrial, file := c.candidate(t, foreign, "model-gateway", gatewaytest.NativeVersion)
			if err := c.bin.root.Symlink(file.Image.Path, "model-gateway-next"); err != nil {
				t.Fatal(err)
			}
			launchChoiceTRefusedUnrun(t, c, launchChoiceTBody("script", filepath.Join(c.bin.path, "model-gateway-next")), stableTrial, foreignTrial)
		}},
		// Catches a version command without a bound, or one killed without being reaped: while the row holds the
		// hang role's connection open, only the bound, before the role's own alarm, can end it. The bound's exact
		// moment is credited to the landed adapter rows.
		"error: a stable binary whose version command never ends is refused before the command's own alarm": {isolated: true, run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			trial, stable := c.stable(t, gatewaytest.NativeVersionHang)
			entered := time.Now()
			call := c.call(t.Context(), t, launchChoiceTBody("script", stable.Image.Path))
			if call.admitDuring(t, trial, gatewaytest.NativeVersionHang) == nil {
				t.FailNow()
			}
			launchChoiceTCheckChildren(t, launchChoiceTLiveChild, "while the version command runs")
			call.await(t)
			if alarm := entered.Add(launchChoiceTAlarm); !call.at.Before(alarm) {
				t.Errorf("chooseRestart returned %v after the earliest moment the hang role's own alarm could end its command; want the bound to end it first", call.at.Sub(alarm))
			}
			if !launchChoiceTIsCandidate(call.err) {
				t.Errorf("chooseRestart = %v; want a refusal matching workerproc.ErrCandidate", call.err)
			}
			launchChoiceTCheckChildren(t, launchChoiceTNoChild, "once chooseRestart returned")
		}},
		// Catches a decision that does not inspect the candidate again after its version command: the command printed
		// a valid version, equal to the current one, and was acknowledged, so only the second inspection can refuse it.
		// The decisive act is the acknowledgment, whose moment is taken immediately before it is sent.
		"error: a stable binary replaced while its version command ran is refused": {isolated: true, run: func(t *testing.T) {
			launchChoiceTInteractive(t, gatewaytest.NativeVersion, false, func(t *testing.T, c *launchChoiceTChooser, peer *gatewaytest.NativePeer) time.Time {
				c.bin.decoy(t, "replacement")
				if err := c.bin.replace("replacement", filepath.Base(c.h.stable())); err != nil {
					t.Fatal(err)
				}
				if err := peer.RequestVersion(t.Context()); err != nil {
					t.Fatalf("fixture error: RequestVersion: %v", err)
				}
				acknowledged := time.Now()
				if err := peer.Acknowledge(t.Context()); err != nil {
					t.Fatalf("fixture error: Acknowledge: %v", err)
				}
				return acknowledged
			})
		}},
		// Catches a decision that ignores the exit status of a stable binary's version command: the command printed a
		// valid version, equal to the current one, and then failed, as the row closed its connection instead of
		// acknowledging. The supervisor is not stopped; the decisive act is the close, whose moment is taken
		// immediately before it, and a return after the command's earliest expiry does not count.
		"error: a stable binary whose version command fails is refused": {isolated: true, run: func(t *testing.T) {
			launchChoiceTInteractive(t, gatewaytest.NativeVersion, false, func(t *testing.T, _ *launchChoiceTChooser, peer *gatewaytest.NativePeer) time.Time {
				if err := peer.RequestVersion(t.Context()); err != nil {
					t.Fatalf("fixture error: RequestVersion: %v", err)
				}
				closed := time.Now()
				if err := peer.Close(); err != nil {
					t.Fatalf("fixture error: close the version role's connection: %v", err)
				}
				return closed
			})
		}},
		// Catches a decision bound to the requester's context instead of the supervisor's stop: the call's own context
		// never ends. The hang role is never acknowledged; the decisive act is the stop, whose moment is taken
		// immediately before it.
		"error: a stop while the version command runs refuses the candidate at once": {isolated: true, run: func(t *testing.T) {
			launchChoiceTInteractive(t, gatewaytest.NativeVersionHang, true, func(t *testing.T, c *launchChoiceTChooser, _ *gatewaytest.NativePeer) time.Time {
				stopped := time.Now()
				c.run.cancel()
				return stopped
			})
		}},
		// Catches a decision that runs a candidate's version command after the supervisor's stop.
		"error: a stop before the call refuses the candidate and its version command never connects": {run: func(t *testing.T) {
			c := launchChoiceTHeld(t)
			trial, stable := c.stable(t, gatewaytest.NativeVersion)
			c.run.cancel()
			if _, ok := stopTAwait(t, (<-chan struct{})(c.stopped), launchChoiceTWait, "the stop's inhibition of further starts"); !ok {
				t.FailNow()
			}
			launchChoiceTRefusedUnrun(t, c, launchChoiceTBody("script", stable.Image.Path), trial)
		}},
	}
	maps.Copy(tests, launchChoiceTChoicePlatformRows)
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
