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

package serveshim_test

import (
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// launchChoiceTSameImageVersion is a version no fixture's version command prints, so that a record carrying it was
// taken verbatim from the supervisor's own.
const launchChoiceTSameImageVersion = "7.7.7"

// launchChoiceTPlatformRows are the rows of TestSupervisorPreparesConfiguredLaunch that need Linux's direct evidence
// of the supervisor's own executable.
var launchChoiceTPlatformRows = map[string]launchChoiceTPrepRow{
	// Catches a supervisor that runs a version command for its own image, or records another version than its own.
	"success: the test binary as the executable is the supervisor's own image and keeps the given version": {run: func(t *testing.T) {
		exe, err := os.Executable()
		if err == nil {
			exe, err = filepath.EvalSymlinks(exe)
		}
		if err != nil {
			t.Fatal(err)
		}
		want := launchChoiceTImage(t, exe)
		h := launchChoiceTNewHome(t)
		var records launchChoiceTRecords
		published, sawPublished := launchChoiceTSignal()
		recording, publishedHook := records.hooks(h.state, sawPublished)
		launchChoiceTStart(t, h, exe, launchChoiceTSameImageVersion, nil, serveshim.Hooks{Recording: recording, Published: publishedHook})
		if _, ok := stopTAwait(t, (<-chan struct{})(published), launchChoiceTWait, "the worker's eligible pid record"); !ok {
			t.FailNow()
		}
		records.check(t, want, launchChoiceTSameImageVersion)
	}},
}

// launchChoiceTChoicePlatformRows are the rows of TestRestartChoice that need a current version other than the one
// the version role prints. Only Linux's direct evidence of the supervisor's own executable gives one without a
// version read: the configured executable is the test binary itself, and the current version is the one given.
var launchChoiceTChoicePlatformRows = map[string]launchChoiceTChoiceRow{
	// Catches a stable binary accepted without comparing its version with the current one.
	"error: a stable binary older than the current version is refused": {run: func(t *testing.T) {
		launchChoiceTOlderRefused(t, "script")
	}},
	// Catches a decision that compares versions for the script member only.
	"error: an older stable binary named through the binary member is refused": {run: func(t *testing.T) {
		launchChoiceTOlderRefused(t, "binary")
	}},
	// Catches an accepted stable launch that carries the current version instead of the one its command reported.
	"success: a stable binary newer than the current version is accepted with the version it reports": {run: func(t *testing.T) {
		c := launchChoiceTHeldSameImage(t, fixtureVersion)
		trial, stable := c.stable(t, gatewaytest.NativeVersion)
		launchChoiceTAccepted(t.Context(), t, c, launchChoiceTBody("script", stable.Image.Path), trial, launchChoiceTGot{Image: stable.Image, Version: launchChoiceTAnswer})
	}},
}

// launchChoiceTHeldSameImage starts a held supervisor whose configured executable is the test binary itself with the
// current version, and waits for its decision.
func launchChoiceTHeldSameImage(t *testing.T, version string) *launchChoiceTChooser {
	t.Helper()
	exe, err := os.Executable()
	if err == nil {
		exe, err = filepath.EvalSymlinks(exe)
	}
	if err != nil {
		t.Fatal(err)
	}
	first := make(chan struct{})
	var once sync.Once
	wrap := func(hooks serveshim.Hooks) serveshim.Hooks {
		launching := hooks.Launching
		hooks.Launching = func() {
			once.Do(func() { close(first) })
			launching()
		}
		return hooks
	}
	c := launchChoiceTStartHeld(t, launchChoiceTNewHome(t), workerproc.Executable{Image: launchChoiceTImage(t, exe)}, version, wrap)
	c.awaitDecision(t, first, func(*testing.T) {})
	return c
}

// launchChoiceTOlderRefused checks that a stable binary named through member, whose version command answers 1.2.4
// below the current 7.7.7, is refused once its command ran and was acknowledged: the call must still be pending when
// the answer was printed, and its return must not be dated before the acknowledgment. The acknowledgment's moment is
// taken immediately before it; a trial counts only when it came at least launchChoiceTMargin before the command's
// earliest expiry and the call returned before that expiry, so that the command's bound cannot have refused it.
func launchChoiceTOlderRefused(t *testing.T, member string) {
	t.Helper()
	launchChoiceTTrials(t, func(t *testing.T) bool {
		c := launchChoiceTHeldSameImage(t, launchChoiceTSameImageVersion)
		trial, stable := c.stable(t, gatewaytest.NativeVersion)
		entered := time.Now()
		call := c.call(t.Context(), t, launchChoiceTBody(member, stable.Image.Path))
		peer := call.admitDuring(t, trial, gatewaytest.NativeVersion)
		if peer == nil {
			t.FailNow()
		}
		if err := peer.RequestVersion(t.Context()); err != nil {
			t.Fatalf("fixture error: RequestVersion: %v", err)
		}
		select {
		case <-call.done:
			t.Fatalf("chooseRestart returned %v before its version command's answer was acknowledged; want it pending in the command", call.err)
		default:
		}
		acknowledged := time.Now()
		if err := peer.Acknowledge(t.Context()); err != nil {
			t.Fatalf("fixture error: Acknowledge: %v", err)
		}
		call.await(t)
		if call.at.Before(acknowledged) {
			t.Fatal("fixture error: the return of chooseRestart is dated before the acknowledgment it followed")
		}
		earliest := entered.Add(launchChoiceTVersionBound)
		if acknowledged.After(earliest.Add(-launchChoiceTMargin)) || !call.at.Before(earliest) {
			t.Logf("does not count: the acknowledgment came %v and the return %v before the version command's earliest expiry", earliest.Sub(acknowledged), earliest.Sub(call.at))
			return false
		}
		if !launchChoiceTIsCandidate(call.err) {
			t.Errorf("chooseRestart = %+v, %v; want a refusal matching workerproc.ErrCandidate", launchChoiceTOf(call.launch), call.err)
		}
		return true
	})
}

// launchChoiceTImage is the test's own inspection of the regular file at path, as a record's image. A row takes it
// before it starts its supervisor.
func launchChoiceTImage(t *testing.T, path string) procinfo.Image {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		t.Fatalf("fixture error: %s is not a regular file", path)
	}
	return procinfo.Image{Path: path, Device: uint64(st.Dev), Inode: st.Ino} //nolint:unconvert // Dev is signed on some platforms.
}
