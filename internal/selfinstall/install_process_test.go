// Copyright 2026 The claude-model-gateway Authors.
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

//go:build process && unix

package selfinstall

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// sinsTUnverified is the exact error of an image whose version answer is not accepted.
const sinsTUnverified = "could not verify model-gateway version"

func TestInstallVersionProtocol(t *testing.T) {
	long := func(n int) string { return "2.0.0-" + strings.Repeat("a", n-len("2.0.0-")) }
	prior := func(spec sinsTImageSpec) *sinsTImageSpec { return &spec }
	tests := map[string]struct {
		stage   sinsTImageSpec
		prior   *sinsTImageSpec
		version string
		// valid means the installation succeeds; otherwise it fails with the exact verification error.
		valid bool
		// subject is the tag of the image whose answer the row is about: the staged image unless it is the prior.
		subject string
		// overflow requires that the image was killed before it recorded its natural completion.
		overflow bool
	}{
		// Catches an installer that passes --version or more arguments, merges stderr, or does not pass exactly the
		// supplied environment: the image refuses or logs each of those. How the image was executed is decided by
		// the native rows of TestInstallDescriptorExecution, not here.
		"success: one release line": {
			stage: sinsTRelease("B", "2.0.0"), version: "2.0.0", valid: true,
		},
		// Catches a limit below 4096 bytes: 4095 bytes of release and its LF are accepted.
		"success: answer of exactly 4096 bytes": {
			stage: sinsTRelease("B", long(4095)), version: long(4095), valid: true,
		},
		// Catches a limit above 4096 bytes, or none.
		"error: answer of 4097 bytes": {
			stage: sinsTRelease("B", long(4096)), version: long(4096),
		},
		// Catches an installer that accepts the release without its line end.
		"error: answer without LF": {
			stage: sinsTImageSpec{Tag: "B", Stdout: "2.0.0"}, version: "2.0.0",
		},
		// Catches an installer that trims a carriage return or other space.
		"error: answer with CRLF": {
			stage: sinsTImageSpec{Tag: "B", Stdout: "2.0.0\r\n"}, version: "2.0.0",
		},
		// Catches an installer that reads only the first line.
		"error: two lines": {
			stage: sinsTImageSpec{Tag: "B", Stdout: "2.0.0\n2.0.0\n"}, version: "2.0.0",
		},
		// Catches an installer that treats an empty answer from a successful child as acceptable.
		"error: empty answer": {
			stage: sinsTImageSpec{Tag: "B"}, version: "2.0.0",
		},
		// Catches a substring or prefix-tolerant match of the answer.
		"error: text around the release": {
			stage: sinsTRelease("B", "model-gateway 2.0.0"), version: "2.0.0",
		},
		// Catches an installer that strips a leading v from the answer.
		"error: leading v": {
			stage: sinsTRelease("B", "v2.0.0"), version: "2.0.0",
		},
		// Catches an installer that compares the answer without validating it as a release.
		"error: development answer": {
			stage: sinsTRelease("B", "0.0.0-dev"), version: "2.0.0",
		},
		// Catches an installer that verifies only the form of the answer, not that it is the claimed release.
		"error: another release than claimed": {
			stage: sinsTRelease("B", "2.0.1"), version: "2.0.0",
		},
		// Catches an installer that ignores the exit status once the answer looks right.
		"error: nonzero exit": {
			stage: sinsTImageSpec{Tag: "B", Stdout: "2.0.0\n", Exit: 1}, version: "2.0.0",
		},
		// Catches an installer that returns while a child that never answers is still running or unreaped. Which
		// limit ends the child is not decided here: the five-second value is owed to implementation review.
		"error: child that never answers": {
			stage: sinsTImageSpec{Tag: "B", Witness: true, HoldSeconds: sinsTSilentHoldSeconds}, version: "2.0.0",
		},
		// Catches an installer that waits for the child's natural exit after an overflow, or leaves it to the
		// deadline: the image holds for sinsTOverflowHoldSeconds, well under sinsTVersionDeadlineSeconds, and then
		// records "completed", which only an installer that kills it at the overflow prevents. Also catches one that
		// returns without killing and reaping it, or accepts the answer. This verdict depends on time: a child
		// delayed past its own record is the one way to a false verdict.
		"error: overflow from a child that keeps running": {
			stage: sinsTImageSpec{Tag: "B", Stdout: strings.Repeat("a", 8192), Witness: true, HoldSeconds: sinsTOverflowHoldSeconds}, version: "2.0.0", overflow: true,
		},
		// Catches an installer that names a backup without a verified prior release.
		"error: prior answers no release": {
			stage: sinsTRelease("B", "2.0.0"), prior: prior(sinsTRelease("A", "garbage")), version: "2.0.0", subject: "A",
		},
		// Catches an installer that ignores the prior's exit status.
		"error: prior exits nonzero": {
			stage: sinsTRelease("B", "2.0.0"), prior: prior(sinsTImageSpec{Tag: "A", Stdout: "1.0.0\n", Exit: 2}), version: "2.0.0", subject: "A",
		},
		// Catches an installer that names a backup after an invalid prior release.
		"error: prior answers a development build": {
			stage: sinsTRelease("B", "2.0.0"), prior: prior(sinsTRelease("A", "0.0.0-dev")), version: "2.0.0", subject: "A",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			var before sinsTEntry
			if tt.prior != nil {
				before = f.placeStable(*tt.prior)
			}
			source := f.image("model-gateway", tt.stage)
			want := sinsTDigest(f.imageBytes(tt.stage))

			replaced, err := sinsTInstallCall(t, t.Context(), f.options(source, tt.version))

			if tt.stage.Witness {
				// This test starts no other process, so the row has no unrelated children.
				f.checkEnded(true)
			}
			if tt.overflow && f.logged("B", "completed") {
				t.Errorf("the overflowing image recorded its natural completion: it was not killed at the overflow")
			}
			if tt.subject == "A" {
				f.checkRan("A")
			} else {
				f.checkRan("B")
			}
			if tt.valid {
				if !replaced || err != nil {
					t.Fatalf("Install() = %v, %v; want true, nil (log %q)", replaced, err, f.entries())
				}
				if got := f.stableDigest(); got != want {
					t.Errorf("stable digest = %q; want the staged image %q", got, want)
				}
				return
			}
			if replaced || err == nil || err.Error() != sinsTUnverified {
				t.Errorf("Install() = %v, %v; want false, %q", replaced, err, sinsTUnverified)
			}
			if tt.prior == nil {
				if _, err := os.Lstat(f.stable); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("stable entry after a refused first installation: %v; want none", err)
				}
			} else if diff := gocmp.Diff(before, sinsTStat(t, f.stable)); diff != "" {
				t.Errorf("stable entry changed after a refused replacement (-before +after):\n%s", diff)
			}
			if got := f.backups(); len(got) != 0 {
				t.Errorf("backups after a refused installation = %q; want none", got)
			}
		})
	}
}

// The gated overflow row's bounds. sinsTReadyHeldWindow is how long the row keeps the version child's READY held.
// sinsTProductDeadlineBound is a lower bound of the product's version deadline counted from t0, the stamp the row
// takes just before it starts the worker that calls Install: the product starts its deadline inside Install, so the
// deadline ends no earlier than t0 plus this. sinsTGatedRowDeadline bounds every wait of the row.
const (
	sinsTReadyHeldWindow      = time.Second
	sinsTProductDeadlineBound = sinsTVersionDeadlineSeconds * time.Second
	sinsTGatedRowDeadline     = 30 * time.Second
)

// sinsTInstallReturn is what the gated row's worker publishes once Install returned: the result, the monotonic
// stamp taken right after the return, and the look at the children of this process taken right after that stamp,
// both before anything is published.
type sinsTInstallReturn struct {
	replaced bool
	err      error
	at       time.Time
	children int
}

// TestInstallVersionOverflowAfterRecordedReady runs the real Install while the native controller holds the version
// child after it read READY and before it records and acknowledges it. The fixture writes its answer only after that
// acknowledgement, so while READY is held the child cannot overflow and Install cannot return its overflow result;
// with a fixture that writes right after sending READY, the child overflows and Install returns while READY is held.
//
// The verdict is computed from monotonic stamps only, after the worker's value arrived, never from which wait ended
// first: t0 before the worker starts, tg when the hold was established (the controller's own stamp), tRet right
// after Install returned (taken by the worker), tRel when the row released the hold after sinsTReadyHeldWindow.
//   - The hold was never established, or tRet < tg: a fixture failure with the fixed prefix "FIXTURE: Install
//     returned before READY was held"; it is not an ordering result.
//   - tRel - t0 is more than sinsTProductDeadlineBound - sinsTReadyHeldWindow, or tRet >= t0 +
//     sinsTProductDeadlineBound: the product deadline may have ended the child, so the ordering window is not
//     evaluated. The row logs one line with the fixed prefix "ORDERING WINDOW NOT EVALUATED:" and the times; this
//     run is neither ordering evidence nor a failure.
//   - Otherwise tg <= tRet < tRel is the failure "Install returned while READY was held", and tRet >= tRel passes
//     the ordering check.
//
// Neither prefix suppresses the assertions after the release, which hold on every path that reaches it: the look
// at the children captured by the worker shows none on Linux, the result is the unverified one, the image never
// completed its hold, and there is no stable entry and no backup. A prefix only excludes the run from timing
// evidence, so a run can both log one and fail an assertion. A row deadline that passes after the release, before
// the worker's value was received, makes the timing verdict not evaluated (the same fixed prefix): the row cancels
// and joins its worker, takes the value the worker left, runs the same assertions on it, and only then fails for the
// deadline.
//
// Evidence rule: a run counts as ordering evidence only when its output has neither fixed prefix. A wrong protocol
// is red only when its child is scheduled inside a valid window, so that red is qualified by load; a correct tree
// cannot be red on the ordering check, because with a valid window the product deadline is later than tRel.
func TestInstallVersionOverflowAfterRecordedReady(t *testing.T) {
	tests := map[string]struct {
		stage   sinsTImageSpec
		version string
	}{
		"error: overflow from a child that keeps running while its READY is held": {
			stage:   sinsTImageSpec{Tag: "B", Stdout: strings.Repeat("a", 8192), Witness: true, HoldSeconds: sinsTOverflowHoldSeconds},
			version: "2.0.0",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			source := f.image("model-gateway", tt.stage)
			reached, heldAt, release := f.ctrl.HoldBeforeReady()
			ctx, cancel := context.WithTimeout(t.Context(), sinsTGatedRowDeadline)
			done := make(chan sinsTInstallReturn, 1)
			installEnded := make(chan struct{})
			t0 := time.Now()
			go func() {
				defer close(installEnded)
				replaced, err := sinsTInstallCall(t, ctx, f.options(source, tt.version))
				ret := sinsTInstallReturn{replaced: replaced, err: err, at: time.Now()}
				// This test starts no other process, so a child of this process seen now is the version child.
				ret.children = sinsTChildState(t)
				done <- ret
			}()
			// On every path the hold is released and Install is joined before the controller is closed: this cleanup
			// is registered after the fixture's, so it runs first. Canceling ctx makes an Install that is still
			// running end its child.
			t.Cleanup(func() {
				release()
				cancel()
				<-installEnded
			})

			var ret sinsTInstallReturn
			returned := false
			select {
			case <-reached:
			case ret = <-done:
				returned = true
			case <-ctx.Done():
				t.Fatalf("row deadline: READY was never held and Install never returned: %v", context.Cause(ctx))
			}
			if !heldAt().IsZero() {
				window := time.NewTimer(sinsTReadyHeldWindow)
				select {
				case <-window.C:
				case <-ctx.Done():
					window.Stop()
					t.Fatalf("row deadline while READY was held: %v", context.Cause(ctx))
				}
			}
			tRel := time.Now()
			release()
			var deadlineErr error
			if !returned {
				select {
				case ret = <-done:
				case <-ctx.Done():
					// The worker is this row's: canceling ctx makes Install end its child and return, and the worker
					// publishes its value into the buffer before it ends.
					deadlineErr = context.Cause(ctx)
					cancel()
					<-installEnded
					ret = <-done
				}
			}

			<-installEnded
			lockPath := filepath.Join(f.bin, ".model-gateway-install.lock")
			if info, err := os.Lstat(lockPath); err != nil || info.Mode() != 0o600 {
				t.Errorf("Go install lock after overflow = %v, %v; want a regular 0600 file", info, err)
			}
			legacyBin := filepath.Join(f.home, ".claude", "model-gateway", "bin")
			if _, err := os.Lstat(legacyBin); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("legacy bin after overflow: got %v, want absent", err)
			}

			tg := heldAt()
			since := func(at time.Time) time.Duration { return at.Sub(t0) }
			switch {
			case deadlineErr != nil:
				t.Logf("ORDERING WINDOW NOT EVALUATED: the row deadline passed after the release at t0+%v, before Install's result was received (returned at t0+%v): %v", since(tRel), since(ret.at), deadlineErr)
			case tg.IsZero() || ret.at.Before(tg):
				held := "never held"
				if !tg.IsZero() {
					held = fmt.Sprintf("held at t0+%v", since(tg))
				}
				t.Errorf("FIXTURE: Install returned before READY was held: %v, %v (returned at t0+%v, READY %s, released at t0+%v)", ret.replaced, ret.err, since(ret.at), held, since(tRel))
			case since(tRel) > sinsTProductDeadlineBound-sinsTReadyHeldWindow:
				t.Logf("ORDERING WINDOW NOT EVALUATED: released at t0+%v, less than %v before the product deadline's lower bound t0+%v (held at t0+%v, returned at t0+%v)", since(tRel), sinsTReadyHeldWindow, sinsTProductDeadlineBound, since(tg), since(ret.at))
			case ret.at.Before(tRel):
				t.Errorf("Install returned while READY was held: %v, %v (held at t0+%v, returned at t0+%v, released at t0+%v)", ret.replaced, ret.err, since(tg), since(ret.at), since(tRel))
			case since(ret.at) >= sinsTProductDeadlineBound:
				t.Logf("ORDERING WINDOW NOT EVALUATED: returned at t0+%v, at or past the product deadline's lower bound t0+%v, so the deadline may have ended the child (held at t0+%v, released at t0+%v)", since(ret.at), sinsTProductDeadlineBound, since(tg), since(tRel))
			}

			f.checkEndedObserved(ret.children)
			if f.logged("B", "completed") {
				t.Errorf("the overflowing image recorded its natural completion: it was not killed at the overflow")
			}
			f.checkRan("B")
			if ret.replaced || ret.err == nil || ret.err.Error() != sinsTUnverified {
				t.Errorf("Install() = %v, %v; want false, %q", ret.replaced, ret.err, sinsTUnverified)
			}
			if _, err := os.Lstat(f.stable); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("stable entry after a refused first installation: %v; want none", err)
			}
			if backups := f.backups(); len(backups) != 0 {
				t.Errorf("backups after a refused installation = %q; want none", backups)
			}
			if deadlineErr != nil {
				t.Errorf("row deadline: Install had not returned when the row deadline passed after the release: %v", deadlineErr)
			}
		})
	}
}

func TestInstallVerifiedBytes(t *testing.T) {
	a, b := sinsTRelease("A", "1.0.0"), sinsTRelease("B", "2.0.0")
	tests := map[string]struct {
		// claude is the mode of an existing home/.claude, or 0 when the installer must create it.
		claude fs.FileMode
		prior  *sinsTImageSpec
		// priorMode is applied to the prior entry after it is placed.
		priorMode fs.FileMode
		// source is "image" for a new image of spec, "stable" for the stable path itself, "copy" for a new file
		// with the prior's bytes.
		source     string
		spec       sinsTImageSpec
		sourceMode fs.FileMode
		version    string
		replaced   bool
		fail       bool
		// keepStable means the stable entry, its inode included, must be left exactly as it was.
		keepStable bool
		// backup is the name the prior inode must have afterwards, if any.
		backup string
		// once means the rule fixes exactly one run.
		once bool
	}{
		// Catches an installer that copies the source mode, creates directories readable by others, leaves the
		// staging name or no lock behind.
		"success: first installation on a fresh home": {
			source: "image", spec: b, sourceMode: 0o500, version: "2.0.0", replaced: true,
		},
		// Catches an installer that changes the mode of a directory it did not create.
		"success: existing Claude directory keeps its mode": {
			claude: 0o755, source: "image", spec: b, sourceMode: 0o755, version: "2.0.0", replaced: true,
		},
		// Catches an installer that verifies the same opened inode twice, or replaces it with itself.
		"success: running the stable executable itself": {
			prior: &b, source: "stable", version: "2.0.0", keepStable: true, once: true,
		},
		// Catches an installer that replaces an equal image, changes its mode or makes a backup of it.
		"success: equal bytes at another inode": {
			prior: &b, priorMode: 0o500, source: "copy", version: "2.0.0", keepStable: true,
		},
		// Catches an installer that publishes without a backup, or backs up something other than the prior inode.
		"success: replacement keeps the prior inode as its backup": {
			prior: &a, source: "image", spec: b, sourceMode: 0o755, version: "2.0.0", replaced: true, backup: "model-gateway.old-1.0.0-1",
		},
		// Catches an installer that takes equal bytes for a verified release when the claimed release differs.
		"error: equal bytes claiming another release": {
			prior: &a, source: "copy", version: "2.0.0", fail: true, keepStable: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			if tt.claude != 0 {
				sinsTMkdir(t, filepath.Join(f.home, ".claude"), tt.claude)
			}
			var before sinsTEntry
			if tt.prior != nil {
				before = f.placeStable(*tt.prior)
				if tt.priorMode != 0 {
					sinsTChmod(t, f.stable, tt.priorMode)
					before = sinsTStat(t, f.stable)
				}
			}
			var source string
			var want string
			switch tt.source {
			case "image":
				source = f.image("model-gateway", tt.spec)
				sinsTChmod(t, source, tt.sourceMode)
				want = sinsTDigest(f.imageBytes(tt.spec))
			case "stable":
				source = f.stable
			case "copy":
				source = f.image("model-gateway", *tt.prior)
			}

			replaced, err := sinsTInstallCall(t, t.Context(), f.options(source, tt.version))
			if tt.fail {
				if replaced || err == nil || err.Error() != sinsTUnverified {
					t.Errorf("Install() = %v, %v; want false, %q", replaced, err, sinsTUnverified)
				}
			} else if replaced != tt.replaced || err != nil {
				t.Fatalf("Install() = %v, %v; want %v, nil (log %q)", replaced, err, tt.replaced, f.entries())
			}

			switch {
			case tt.once:
				var runs []string
				for _, line := range f.entries() {
					if strings.HasPrefix(line, "B ") {
						runs = append(runs, line)
					}
				}
				if diff := gocmp.Diff([]string{"B run"}, runs); diff != "" {
					t.Errorf("image runs (-want +got):\n%s", diff)
				}
			case !tt.fail:
				f.checkRan("B")
				if tt.prior != nil && tt.source != "copy" {
					f.checkRan("A")
				}
			}
			if tt.keepStable {
				if diff := gocmp.Diff(before, sinsTStat(t, f.stable)); diff != "" {
					t.Errorf("stable entry changed (-before +after):\n%s", diff)
				}
			}
			if tt.replaced {
				after := sinsTStat(t, f.stable)
				if after.Digest != want {
					t.Errorf("stable digest = %q; want the source image %q", after.Digest, want)
				}
				if after.Mode != 0o755 {
					t.Errorf("stable mode = %v; want -rwxr-xr-x", after.Mode)
				}
			}
			var wantBackups []string
			if tt.backup != "" {
				wantBackups = []string{tt.backup}
				if got := sinsTStat(t, filepath.Join(f.bin, tt.backup)); !sinsTSameInode(got, before) || got.Digest != before.Digest {
					t.Errorf("backup %s = %+v; want the prior inode %+v", tt.backup, got, before)
				}
			}
			if diff := gocmp.Diff(wantBackups, f.backups()); diff != "" {
				t.Errorf("backups (-want +got):\n%s", diff)
			}
			if tt.fail {
				return
			}
			lock := sinsTStat(t, filepath.Join(f.bin, ".model-gateway-install.lock"))
			if lock.Mode != 0o600 {
				t.Errorf("lock mode = %v; want a regular -rw-------", lock.Mode)
			}
			if tt.prior == nil {
				wantModes := map[string]fs.FileMode{
					".claude":                          fs.ModeDir | 0o700,
					".claude/claude-model-gateway":     fs.ModeDir | 0o700,
					".claude/claude-model-gateway/bin": fs.ModeDir | 0o700,
					".claude/claude-model-gateway/bin/.model-gateway-install.lock": 0o600,
					".claude/claude-model-gateway/bin/model-gateway":               0o755,
				}
				if tt.claude != 0 {
					wantModes[".claude"] = fs.ModeDir | tt.claude
				}
				got := map[string]fs.FileMode{}
				for rel, entry := range sinsTTree(t, f.home) {
					if rel != "." {
						got[rel] = entry.Mode
					}
				}
				if diff := gocmp.Diff(wantModes, got); diff != "" {
					t.Errorf("home after a first installation (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestInstallUntrustedEntry(t *testing.T) {
	a, b := sinsTRelease("A", "1.0.0"), sinsTRelease("B", "2.0.0")
	// The decoy answers like a valid image, so a wrong installer that ran it would accept it.
	decoyStage, decoyPrior := sinsTRelease("decoy", "2.0.0"), sinsTRelease("decoy", "1.0.0")
	type setup struct {
		f      *sinsTFixture
		source string
		opts   Options
		fifos  []string
	}
	lock := func(s *setup) string { return filepath.Join(s.f.bin, ".model-gateway-install.lock") }
	tests := map[string]struct {
		// noPrior leaves the home without an installed executable.
		noPrior bool
		arrange func(t *testing.T, s *setup)
	}{
		// Catches an installer that falls back to another executable when none is named.
		"error: empty source path": {
			arrange: func(_ *testing.T, s *setup) { s.opts.Executable = "" },
		},
		// Catches an installer that resolves a relative source against the working directory, where it names a valid image.
		"error: relative source path": {
			arrange: func(t *testing.T, s *setup) {
				t.Chdir(s.f.root)
				s.opts.Executable = filepath.Join("work", "model-gateway")
			},
		},
		// Catches an installer that follows a source symbolic link: it would run the decoy it points to.
		"error: source is a symbolic link to a decoy image": {
			arrange: func(t *testing.T, s *setup) {
				link := filepath.Join(s.f.work, "link")
				if err := os.Symlink(s.f.image("decoy", decoyStage), link); err != nil {
					t.Fatal(err)
				}
				s.opts.Executable = link
			},
		},
		// Catches an installer that does not check that the source is a regular file.
		"error: source is a directory": {
			arrange: func(t *testing.T, s *setup) {
				dir := filepath.Join(s.f.work, "directory")
				sinsTMkdir(t, dir, 0o755)
				s.opts.Executable = dir
			},
		},
		// Catches an installer that opens the source blocking or without checking its type.
		"error: source is a FIFO": {
			arrange: func(t *testing.T, s *setup) {
				fifo := filepath.Join(s.f.work, "fifo")
				if err := syscall.Mkfifo(fifo, 0o600); err != nil {
					t.Fatal(err)
				}
				s.opts.Executable, s.fifos = fifo, append(s.fifos, fifo)
			},
		},
		// Catches an installer that accepts a source its group could have rewritten.
		"error: source writable by its group": {
			arrange: func(t *testing.T, s *setup) { sinsTChmod(t, s.source, 0o775) },
		},
		// Catches an installer that accepts a source others could have rewritten.
		"error: source writable by others": {
			arrange: func(t *testing.T, s *setup) { sinsTChmod(t, s.source, 0o757) },
		},
		// Catches an installer that follows a stable symbolic link and runs or backs up its target.
		"error: stable entry is a symbolic link to a valid image": {
			noPrior: true,
			arrange: func(t *testing.T, s *setup) {
				sinsTMkdir(t, s.f.bin, 0o700)
				if err := os.Symlink(s.f.image("decoy", decoyPrior), s.f.stable); err != nil {
					t.Fatal(err)
				}
			},
		},
		// Catches an installer that renames over, or links, a stable entry that is not a regular file.
		"error: stable entry is a directory": {
			noPrior: true,
			arrange: func(t *testing.T, s *setup) { sinsTMkdir(t, s.f.stable, 0o700) },
		},
		// Catches an installer that opens the prior entry blocking or without checking its type.
		"error: stable entry is a FIFO": {
			noPrior: true,
			arrange: func(t *testing.T, s *setup) {
				sinsTMkdir(t, s.f.bin, 0o700)
				if err := syscall.Mkfifo(s.f.stable, 0o600); err != nil {
					t.Fatal(err)
				}
				s.fifos = append(s.fifos, s.f.stable)
			},
		},
		// Catches an installer that publishes into a directory its group could change.
		"error: publication directory writable by its group": {
			arrange: func(t *testing.T, s *setup) { sinsTChmod(t, s.f.bin, 0o770) },
		},
		// Catches an installer that publishes into a directory others could change.
		"error: publication directory writable by others": {
			arrange: func(t *testing.T, s *setup) { sinsTChmod(t, s.f.bin, 0o707) },
		},
		// Catches an installer that checks the publication directory but not the gateway home above it.
		"error: gateway home writable by its group": {
			arrange: func(t *testing.T, s *setup) { sinsTChmod(t, filepath.Dir(s.f.bin), 0o770) },
		},
		// Catches an installer that lets others rename the publication directory away through the gateway home.
		"error: gateway home writable by others": {
			arrange: func(t *testing.T, s *setup) { sinsTChmod(t, filepath.Dir(s.f.bin), 0o707) },
		},
		// Catches an installer that checks only the directories it creates, not an existing Claude directory.
		"error: Claude directory writable by its group": {
			arrange: func(t *testing.T, s *setup) { sinsTChmod(t, filepath.Join(s.f.home, ".claude"), 0o770) },
		},
		// Catches an installer that lets others replace the gateway home through the Claude directory.
		"error: Claude directory writable by others": {
			arrange: func(t *testing.T, s *setup) { sinsTChmod(t, filepath.Join(s.f.home, ".claude"), 0o707) },
		},
		// Catches an installer that follows a symbolic link at the lock name.
		"error: install lock is a symbolic link": {
			arrange: func(t *testing.T, s *setup) {
				target := filepath.Join(s.f.work, "lock-target")
				sinsTWrite(t, target, nil, 0o600)
				if err := os.Symlink(target, lock(s)); err != nil {
					t.Fatal(err)
				}
			},
		},
		// Catches an installer that takes a lock on something that is not a regular file.
		"error: install lock is a directory": {
			arrange: func(t *testing.T, s *setup) { sinsTMkdir(t, lock(s), 0o700) },
		},
		// Catches an installer that opens the lock blocking or without checking its type.
		"error: install lock is a FIFO": {
			arrange: func(t *testing.T, s *setup) {
				if err := syscall.Mkfifo(lock(s), 0o600); err != nil {
					t.Fatal(err)
				}
				s.fifos = append(s.fifos, lock(s))
			},
		},
		// Catches an installer that accepts a gateway home that is not absolute; from the working directory it names the fixture home.
		"error: relative gateway home": {
			arrange: func(t *testing.T, s *setup) {
				t.Chdir(s.f.root)
				s.opts.Paths = sinsTResolver(map[string]string{"HOME": "home"})
			},
		},
	}
	for name, tt := range tests {
		// Every refusal leaves the stable entry as it was, makes no backup and runs no decoy.
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			if !tt.noPrior {
				f.placeStable(a)
			} else {
				sinsTMkdir(t, filepath.Join(f.home, ".claude"), 0o700)
				sinsTMkdir(t, filepath.Dir(f.bin), 0o700)
			}
			s := &setup{f: f, source: f.image("model-gateway", b)}
			s.opts = f.options(s.source, "2.0.0")
			tt.arrange(t, s)
			before := sinsTTree(t, f.home)
			var replaced bool
			var err error
			sinsTWithin(t, 30*time.Second, s.fifos, func() { replaced, err = sinsTInstallCall(t, t.Context(), s.opts) })
			if replaced || err == nil {
				t.Errorf("Install() = %v, %v; want false and an error", replaced, err)
			}
			stable := sinsTRel(t, f.home, f.stable)
			if diff := gocmp.Diff(before[stable], sinsTTree(t, f.home)[stable]); diff != "" {
				t.Errorf("stable entry changed (-before +after):\n%s", diff)
			}
			if got := f.backups(); len(got) != 0 {
				t.Errorf("backups = %q; want none", got)
			}
			if f.ran("decoy") {
				t.Errorf("the decoy image was run: %q", f.entries())
			}
		})
	}

	// Substitutions made while the transaction runs, after the installer opened and verified its entries: at an
	// acknowledged barrier of a replacement, or, on a first installation, when the staged file is synced after the
	// stable entry's absence was observed.
	substitutions := map[string]struct {
		what  string
		point string
	}{
		// Catches an installer that compares the source identity only once, before the barrier.
		"error: source replaced at before-link": {what: "source", point: "before-link"},
		// Catches an installer that does not compare the source identity again before the rename.
		"error: source replaced at after-link-sync": {what: "source", point: "after-link-sync"},
		// Catches an installer that links or renames over a stable entry it did not verify.
		"error: stable entry replaced at before-link": {what: "stable entry", point: "before-link"},
		// Catches an installer that renames over a stable entry replaced after the backup link.
		"error: stable entry replaced at after-link-sync": {what: "stable entry", point: "after-link-sync"},
		// Catches an installer that publishes, or unlinks, a staging name it did not verify.
		"error: staging entry replaced at before-link": {what: "staging entry", point: "before-link"},
		// Catches an installer that renames a staging name replaced after the backup link.
		"error: staging entry replaced at after-link-sync": {what: "staging entry", point: "after-link-sync"},
		// Catches an installer that publishes into a directory the named parent no longer identifies.
		"error: publication directory replaced at before-link": {what: "publication directory", point: "before-link"},
		// Catches an installer that does not recheck the named parent before the rename.
		"error: publication directory replaced at after-link-sync": {what: "publication directory", point: "after-link-sync"},
		// Catches an installer that treats the stable entry's absence as settled once observed, and renames over an
		// entry that appeared later.
		"error: stable entry appears after its absence was observed": {what: "stable entry", point: "staged file sync"},
	}
	for name, tt := range substitutions {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			firstInstall := tt.point == "staged file sync"
			var prior sinsTEntry
			if !firstInstall {
				prior = f.placeStable(a)
			}
			source := f.image("model-gateway", b)
			spec := decoyStage
			if tt.what == "stable entry" {
				spec = decoyPrior
			}
			decoy := f.image("decoy", spec)
			decoyEntry := sinsTStat(t, decoy)
			var reached []string
			var stagingName string
			substitute := func() {
				switch tt.what {
				case "source":
					sinsTRename(t, decoy, f.source)
				case "stable entry":
					sinsTRename(t, decoy, f.stable)
				case "staging entry":
					stagingName = f.stagingName()
					sinsTRename(t, decoy, stagingName)
				case "publication directory":
					sinsTRename(t, f.bin, f.bin+"-moved")
					sinsTMkdir(t, f.bin, 0o700)
				}
			}
			transition := func(got string) error {
				reached = append(reached, got)
				if got == tt.point {
					substitute()
				}
				return nil
			}
			syncFile := func(file *os.File) error {
				if firstInstall && !slices.Contains(reached, tt.point) {
					info, err := file.Stat()
					if err == nil {
						for _, name := range f.stagingEntries() {
							if staged, err := os.Lstat(name); err == nil && os.SameFile(info, staged) {
								reached = append(reached, tt.point)
								if err := file.Sync(); err != nil {
									return err
								}
								substitute()
								return nil
							}
						}
					}
				}
				return file.Sync()
			}
			replaced, err := sinsTTransactionCall(t, t.Context(), f.options(source, "2.0.0"), transition, syncFile)
			if !slices.Contains(reached, tt.point) {
				t.Fatalf("%s was not reached (reached %q); install() = %v, %v", tt.point, reached, replaced, err)
			}
			if replaced || err == nil {
				t.Errorf("install() = %v, %v; want false and an error", replaced, err)
			}
			newImage := sinsTDigest(f.imageBytes(b))
			if got := f.stableDigest(); got == newImage {
				t.Errorf("the new image was published over a substituted entry")
			}
			if f.ran("decoy") {
				t.Errorf("the decoy image was run: %q", f.entries())
			}
			switch tt.what {
			case "stable entry":
				if got := sinsTStat(t, f.stable); !sinsTSameInode(got, decoyEntry) {
					t.Errorf("stable entry = %+v; want the substituted decoy %+v", got, decoyEntry)
				}
			case "staging entry":
				// Cleanup unlinks only the staging entry the installer verified, not what now has its name.
				if got := sinsTStat(t, stagingName); !sinsTSameInode(got, decoyEntry) {
					t.Errorf("substituted staging entry = %+v; want the decoy %+v kept", got, decoyEntry)
				}
			case "publication directory":
				// Neither the held directory nor the new one may receive the new image, and the prior stays.
				moved := filepath.Join(f.bin+"-moved", "model-gateway")
				if got := sinsTStat(t, moved); !sinsTSameInode(got, prior) || got.Digest != prior.Digest {
					t.Errorf("stable entry in the moved directory = %+v; want the prior %+v", got, prior)
				}
				if got := sinsTDigestAt(t, f.stable); got != "" {
					t.Errorf("the new publication directory received a stable entry (digest %q)", got)
				}
			}
		})
	}
}

// TestInstallDescriptorExecution uses native images, copies of this test binary, because executing a descriptor is
// a property of the executable image, not of a script. Each image reports the device and inode of descriptor 3 by
// fstat and, on Linux, of /proc/self/exe; the row compares both with identities it records itself. Matching
// identities do not show which name reached the inode: a pathname run that also passes the right descriptor is not
// distinguished. On Darwin only descriptor 3 is decided here, and whether an appended copy of a signed Mach-O runs
// through /dev/fd/3 on the macOS runner is not known: that is a landing gate.
func TestInstallDescriptorExecution(t *testing.T) {
	tests := map[string]struct {
		// prior places a native image of release 1.0.0 at the stable path first.
		prior bool
		// self installs the stable executable itself.
		self     bool
		replaced bool
	}{
		// Catches an installer that runs or passes the source instead of the staged copy it publishes: descriptor 3
		// and the executing image must both be the inode that ends up at the stable path.
		"success: first installation runs the staged inode": {
			replaced: true,
		},
		// Catches an installer that runs the prior without passing it as descriptor 3, or runs another inode than the
		// prior it backs up.
		"success: replacement runs the staged inode and the prior inode": {
			prior: true, replaced: true,
		},
		// Catches an installer that runs a copy, rather than the opened inode, when the source is the stable entry.
		"success: running the stable executable itself runs its inode": {
			self: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			var prior sinsTEntry
			switch {
			case tt.prior:
				prior = f.placeStableBytes(f.nativeBytes("A", "1.0.0"))
			case tt.self:
				prior = f.placeStableBytes(f.nativeBytes("B", "2.0.0"))
			}
			source := f.stable
			if !tt.self {
				source = f.source
				sinsTWrite(t, source, f.nativeBytes("B", "2.0.0"), 0o755)
			}
			sourceEntry := sinsTStat(t, source)

			replaced, err := sinsTInstallCall(t, t.Context(), f.options(source, "2.0.0"))
			if replaced != tt.replaced || err != nil {
				t.Fatalf("Install() = %v, %v; want %v, nil (log %q)", replaced, err, tt.replaced, f.entries())
			}
			// The inode now at the stable path is the renamed staged file, or the kept one; the row reads it itself.
			stable := sinsTStat(t, f.stable)
			if !tt.self && sinsTSameInode(stable, sourceEntry) {
				t.Errorf("the source inode itself was published")
			}
			if tt.self && !sinsTSameInode(stable, prior) {
				t.Errorf("the stable entry was replaced while installing itself")
			}
			f.checkNative("B", stable)
			if tt.prior {
				f.checkNative("A", prior)
			}
		})
	}
}
