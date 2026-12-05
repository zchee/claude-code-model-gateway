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

package setup_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/release"
)

// TestSetupInstallLockUnlockFailureReported covers a failed unlock of the installer's install lock where the operator
// sees it: the setup command in a private home with no installed binary and no legacy installation, installing a
// signed native image that answers the claimed release. At the installer's first consultation of its context under
// the install lock, while it copies the image, the row puts a path-only descriptor of the lock file at the number of
// the lock's descriptor. Replacing the number closes the lock's only open file description, so the lock itself is
// gone, and Linux refuses flock on a path-only descriptor with EBADF, so the release's unlock fails. The copy either
// goes on, so the image is verified and published, or stops with the fixture's copy error. Either way setup fails at
// the installation: it exits 1, writes nothing to stdout and prints the installation's error once with the command's
// prefix, the release line first and, when the copy failed too, one newline and the copy's error. Setup never goes on
// to stage the proxy, which here is a tripwire.
//
// The copy-failure row first runs its control in a fresh home: the same command without the swap, which must reach
// the copy under the lock and report only the copy's error.
func TestSetupInstallLockUnlockFailureReported(t *testing.T) {
	tests := map[string]struct {
		// copyFails makes the installer's copy under the lock fail with errSinlTCopy.
		copyFails bool
	}{
		// Catches a failed release that setup drops (it would go on to stage the proxy), writes elsewhere than
		// stderr or reports with exit status 0, and a release that never unlocks.
		"error: setup reports a failed unlock after installation": {},
		// Catches the same beside the copy's error, a release joined after that error or replacing it, and setup
		// keeping only the first line of the error or prefixing its second line again.
		"error: setup reports a failed unlock before the copy error": {
			copyFails: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.copyFails {
				control := sinlTRunSetup(t, false, true)
				control.requireObserved(t, false)
				want := sinlTOutcome{Status: 1, Stderr: "model-gateway: " + errSinlTCopy.Error() + "\n"}
				if diff := gocmp.Diff(want, control.outcome); diff != "" {
					t.Fatalf("the same setup without the swap (-want +got):\n%s", diff)
				}
				control.requireNotInstalled(t)
			}

			run := sinlTRunSetup(t, true, tt.copyFails)
			run.requireObserved(t, true)
			reason := sinlTReleasePrefix + run.lockPath + ": " + unix.EBADF.Error()
			if tt.copyFails {
				reason += "\n" + errSinlTCopy.Error()
			}
			want := sinlTOutcome{Status: 1, Stderr: "model-gateway: " + reason + "\n"}
			if diff := gocmp.Diff(want, run.outcome); diff != "" {
				t.Errorf("setup with a failed unlock of the install lock (-want +got):\n%s", diff)
			}
			if tt.copyFails {
				run.requireNotInstalled(t)
			} else {
				run.requireInstalled(t)
			}
			if err := sinlTProbe(run.lockPath); err != nil {
				t.Errorf("fresh flock of the install lock after setup returned = %v; want it granted", err)
			}
			if left, err := sinlTDescriptorsOf(run.lockPath); err != nil || len(left) != 0 {
				t.Errorf("this process's descriptors of the install lock after setup returned = %v, %v; want none", left, err)
			}
		})
	}
}

// sinlTReleasePrefix starts the text of a failed release of the install lock, which goes on with the lock's path, ": "
// and the cause.
const sinlTReleasePrefix = "cannot release model-gateway install lock at "

// sinlTVersion is the release the call claims and the native image answers.
const sinlTVersion = "2.0.0"

// sinlTEndWait bounds the wait for the version child to close its control socket after setup returned.
const sinlTEndWait = 5 * time.Second

// sinlTRunLimit bounds one setup run: its context ends then, so a wait that consults that context ends instead of
// blocking the row; a wait that does not consult it is bounded only by the package's test timeout.
const sinlTRunLimit = 30 * time.Second

// errSinlTCopy is what the installer's copy under the lock fails with in the copy-failure rows.
var errSinlTCopy = errors.New("setup install copy stopped by fixture")

// sinlTOutcome is what one command run returned and wrote.
type sinlTOutcome struct {
	Status         int
	Stdout, Stderr string
}

// sinlTSetup is one run of setup and what its observation under the install lock saw.
type sinlTSetup struct {
	ctrl         *gatewaytest.NativeInstallerController
	stable       string
	bin          string
	lockPath     string
	sourceDigest string
	outcome      sinlTOutcome
	// ran and swapped tell whether the observation under the install lock ran and whether the swap succeeded;
	// swapErr and observeErr are the fixture's own failures, apart from anything setup returned. staged records a
	// call that setup should never make here. runsAtHook is the number of image runs the controller had seen when the
	// hook ran, which must be none: the hook is at the copy, before the installer runs its version child.
	ran, swapped        bool
	swapErr, observeErr error
	staged              bool
	runsAtHook          int
}

// sinlTRunSetup runs setup once in a fresh private home, with its own native installer controller, which is closed
// when the row ends. The context setup gets observes the install lock: at the first consultation made while this
// process holds it, it swaps the lock's descriptor when swap is set and fails the copy when copyFails is set.
func sinlTRunSetup(t *testing.T, swap, copyFails bool) *sinlTSetup {
	t.Helper()
	env := gatewaytest.Environment{
		gatewaytest.NativeImageKey:           os.Getenv(gatewaytest.NativeImageKey),
		gatewaytest.NativeInstallerImagesKey: os.Getenv(gatewaytest.NativeInstallerImagesKey),
	}
	ctrl, err := gatewaytest.PrepareNativeInstaller(env)
	if err != nil {
		t.Fatalf("fixture: prepare the native installer controller: %v", err)
	}
	t.Cleanup(func() {
		if err := ctrl.Close(); err != nil {
			t.Errorf("close the native installer controller: %v", err)
		}
	})
	ctrl.SetPlan(gatewaytest.NativeVariantB, gatewaytest.NativeInstallerPlan{Stdout: []byte(sinlTVersion + "\n")})
	image, err := gatewaytest.NativeInstallerBytes(env, gatewaytest.NativeVariantB)
	if err != nil {
		t.Fatalf("fixture: read the native installer image: %v", err)
	}

	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture: resolve the root: %v", err)
	}
	home := filepath.Join(root, "home")
	project := filepath.Join(root, "project")
	source := filepath.Join(root, "source", "model-gateway")
	for _, dir := range []string{home, project, filepath.Dir(source)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("fixture: create %s: %v", dir, err)
		}
	}
	if err := os.WriteFile(source, image, 0o755); err != nil {
		t.Fatalf("fixture: write the source image: %v", err)
	}
	bin := filepath.Join(home, ".claude", "model-gateway", "bin")
	r := &sinlTSetup{
		ctrl:         ctrl,
		stable:       filepath.Join(bin, "model-gateway"),
		bin:          bin,
		lockPath:     filepath.Join(bin, ".model-gateway-install.lock"),
		sourceDigest: sinlTSum(image),
	}

	lookupEnv := map[string]string{"HOME": home}
	lookup := func(key string) (string, bool) {
		value, ok := lookupEnv[key]
		return value, ok
	}
	cwd := func() (string, error) { return project, nil }
	environ := []string{gatewaytest.NativeInstallerTokenKey + "=" + ctrl.Token()}
	var stdout, stderr bytes.Buffer
	call := cmdctx.Call{
		Paths:      paths.New(lookup, func() (string, error) { return home, nil }, cwd),
		Lookup:     lookup,
		Environ:    func() []string { return slices.Clone(environ) },
		Executable: func() (string, error) { return source, nil },
		Version:    func() string { return sinlTVersion },
		Cwd:        cwd,
		Streams:    argscan.Streams{Log: &stdout, Output: &stdout, Error: &stderr},
	}
	lc := setup.Lifecycle{
		StageProxy: func(context.Context, release.Client, string, string, string) (string, error) {
			r.staged = true
			return "", errors.New("the fixture does not stage the proxy")
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), sinlTRunLimit)
	defer cancel()
	observed := sinlTUnderLock(setup.WithLifecycle(ctx, lc), r.lockPath, func() error {
		r.runsAtHook = len(ctrl.Events())
		if swap {
			if r.swapErr = sinlTSwapForPathOnly(r.lockPath); r.swapErr != nil {
				return r.swapErr
			}
			r.swapped = true
		}
		if copyFails {
			return errSinlTCopy
		}
		return nil
	})
	status := setup.Run(observed, call, false)
	r.ran, r.observeErr = observed.state()
	r.outcome = sinlTOutcome{Status: status, Stdout: stdout.String(), Stderr: stderr.String()}
	return r
}

// requireObserved fails the row when the fixture itself failed, the observation under the install lock did not run as
// planned, or setup went on to stage the proxy. It runs before any result of setup is read.
func (r *sinlTSetup) requireObserved(t *testing.T, swap bool) {
	t.Helper()
	if r.observeErr != nil || r.swapErr != nil {
		t.Fatalf("UNDETERMINED: fixture: observing the install lock = %v, swapping its descriptor = %v; outcome %+v", r.observeErr, r.swapErr, r.outcome)
	}
	if !r.ran || r.swapped != swap || r.runsAtHook != 0 {
		t.Fatalf("UNDETERMINED: the observation under the install lock ran = %t, swapped = %t, after %d image runs; want true, %t, after none (outcome %+v)", r.ran, r.swapped, r.runsAtHook, swap, r.outcome)
	}
	if r.staged {
		t.Errorf("setup went on to stage the proxy after its installation failed (outcome %+v)", r.outcome)
	}
}

// requireInstalled requires the source image published at the stable name with mode 0755, no staging entry left, and
// exactly one run of the image as the installer's version child, which has ended.
func (r *sinlTSetup) requireInstalled(t *testing.T) {
	t.Helper()
	info, err := os.Lstat(r.stable)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o755 {
		t.Errorf("stable binary after the installation = %v, %v; want a regular file with mode 0755", info, err)
	} else if data, err := os.ReadFile(r.stable); err != nil || sinlTSum(data) != r.sourceDigest {
		t.Errorf("stable binary digest = %s (%v); want the source image's %s", sinlTSum(data), err, r.sourceDigest)
	}
	r.requireNoStage(t)
	events := r.ctrl.Events()
	if len(events) != 1 || events[0].Variant != gatewaytest.NativeVariantB || events[0].Refusal != "" {
		t.Errorf("native image runs = %+v; want exactly one accepted run of the source image", events)
		return
	}
	if ready, ended := r.ctrl.CheckEnded(sinlTEndWait); ready != 1 || !ended {
		t.Errorf("version child after setup returned: ready %d, ended %t; want 1 ready run that has ended", ready, ended)
	}
}

// requireNotInstalled requires no stable binary, no staging entry, and no run of the image.
func (r *sinlTSetup) requireNotInstalled(t *testing.T) {
	t.Helper()
	if _, err := os.Lstat(r.stable); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("stable binary after an installation whose copy failed: %v; want none", err)
	}
	r.requireNoStage(t)
	if events := r.ctrl.Events(); len(events) != 0 {
		t.Errorf("native image runs = %+v; want none after the copy failed", events)
	}
}

// requireNoStage requires the bin directory to hold nothing but the stable binary, if any, and the install lock.
func (r *sinlTSetup) requireNoStage(t *testing.T) {
	t.Helper()
	entries, err := os.ReadDir(r.bin)
	if err != nil {
		t.Fatalf("list %s: %v", r.bin, err)
	}
	for _, entry := range entries {
		if name := entry.Name(); name != filepath.Base(r.stable) && name != filepath.Base(r.lockPath) {
			t.Errorf("entry %s left in %s after setup; want only the stable binary and the install lock", name, r.bin)
		}
	}
}

// sinlTSum returns the hexadecimal SHA-256 of data.
func sinlTSum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// sinlTLockCtx is a context whose Err runs hook once, at the first call made while this process holds the flock of
// path. The installer calls Err on its own goroutine while it copies under the lock, so the hook runs synchronously
// inside the installation, while the lock's owner cannot unwind. A non-nil result of the hook is what that Err call
// returns.
//
// A lock file or directory that does not exist yet means the lock is not held. Any other failure of the observation
// itself is recorded in observeErr, returned by that Err call and ends the observation; state reports it, so that the
// row tells it apart from what setup returned. ran records that the hook ran.
type sinlTLockCtx struct {
	context.Context
	path       string
	hook       func() error
	mu         sync.Mutex
	fired      bool
	ran        bool
	observeErr error
}

// sinlTUnderLock returns parent with hook attached as sinlTLockCtx describes.
func sinlTUnderLock(parent context.Context, path string, hook func() error) *sinlTLockCtx {
	return &sinlTLockCtx{Context: parent, path: path, hook: hook}
}

func (c *sinlTLockCtx) Err() error {
	c.mu.Lock()
	fire := false
	if !c.fired {
		held, err := sinlTHeldHere(c.path)
		switch {
		case err != nil:
			c.fired, c.observeErr = true, err
			c.mu.Unlock()
			return err
		case held:
			c.fired, c.ran, fire = true, true, true
		}
	}
	c.mu.Unlock()
	if fire {
		if err := c.hook(); err != nil {
			return err
		}
	}
	return c.Context.Err()
}

// state reports whether the hook ran and the failure of the observation, if it had one.
func (c *sinlTLockCtx) state() (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ran, c.observeErr
}

// sinlTHeldHere reports whether a fresh flock of the lock file at path is refused while one of this process's
// descriptors of it holds the flock. A lock file or directory that does not exist, or a free lock, is not held; any
// other failure to probe the lock or to list this process's descriptors is returned.
func sinlTHeldHere(path string) (bool, error) {
	switch err := sinlTProbe(path); {
	case err == nil, errors.Is(err, unix.ENOENT):
		return false, nil
	case !errors.Is(err, unix.EWOULDBLOCK):
		return false, fmt.Errorf("probe the install lock %s: %w", path, err)
	}
	holders, err := sinlTHolders(path)
	if err != nil {
		return false, fmt.Errorf("list this process's descriptors of %s: %w", path, err)
	}
	return len(holders) > 0, nil
}

// sinlTProbe tries a nonblocking exclusive flock of the lock file at path on a fresh descriptor, as the next
// installation would. A flock it is granted is unlocked before the descriptor is closed.
func sinlTProbe(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := sinlTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return sinlTFlock(fd, unix.LOCK_UN)
}

// sinlTFlock calls flock, repeating the call only while it is interrupted.
func sinlTFlock(fd, how int) error {
	for {
		if err := unix.Flock(fd, how); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// sinlTDescriptorsOf returns the numbers of this process's descriptors that refer to the file at path.
func sinlTDescriptorsOf(path string) ([]int, error) {
	var want unix.Stat_t
	if err := unix.Stat(path, &want); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return nil, err
	}
	var numbers []int
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		// The listing's own descriptor is closed by now and fails here with EBADF, as does any other number closed
		// meanwhile; any other failure is the observation's own.
		var st unix.Stat_t
		switch err := unix.Fstat(fd, &st); {
		case errors.Is(err, unix.EBADF):
			continue
		case err != nil:
			return nil, fmt.Errorf("fstat descriptor %d: %w", fd, err)
		}
		if st.Dev == want.Dev && st.Ino == want.Ino {
			numbers = append(numbers, fd)
		}
	}
	return numbers, nil
}

// sinlTHolders returns the numbers of this process's descriptors that refer to path and hold its flock. It is called
// only while a fresh flock of path is refused: a duplicate of the holder's open file description is then granted the
// flock that description already holds, without waiting and without any change, and a duplicate of any other
// description is refused, so the probe takes nothing. A failed duplication, or a flock of a duplicate that is neither
// granted nor refused as contended, is returned after the duplicate is closed.
func sinlTHolders(path string) ([]int, error) {
	numbers, err := sinlTDescriptorsOf(path)
	if err != nil {
		return nil, err
	}
	var holders []int
	for _, fd := range numbers {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			return nil, fmt.Errorf("duplicate descriptor %d of %s for inspection: %w", fd, path, err)
		}
		err = sinlTFlock(dup, unix.LOCK_EX|unix.LOCK_NB)
		// Another descriptor of the same description remains, so closing this one releases nothing.
		_ = unix.Close(dup)
		switch {
		case err == nil:
			holders = append(holders, fd)
		case !errors.Is(err, unix.EWOULDBLOCK):
			return nil, fmt.Errorf("flock a duplicate of descriptor %d of %s: %w", fd, path, err)
		}
	}
	return holders, nil
}

// sinlTSwapForPathOnly puts a path-only descriptor of the lock file at path at the number of the one descriptor of
// this process that holds its flock, which closes the lock's open file description. It runs on the lock owner's
// goroutine, inside the installation, so the descriptor it replaces cannot be closed meanwhile. It returns its own
// failures instead of failing the row, so that setup unwinds before the row reports them; the path-only descriptor it
// opened is closed on every path, and the lock's descriptor number is left for the installer to close.
func sinlTSwapForPathOnly(path string) error {
	switch err := sinlTProbe(path); {
	case err == nil:
		return fmt.Errorf("fresh flock of %s inside the installation was granted; want it refused", path)
	case !errors.Is(err, unix.EWOULDBLOCK):
		return fmt.Errorf("fresh flock of %s inside the installation: %w; want it refused", path, err)
	}
	holders, err := sinlTHolders(path)
	if err != nil {
		return fmt.Errorf("list this process's descriptors of %s: %w", path, err)
	}
	if len(holders) != 1 {
		return fmt.Errorf("%d descriptors of this process hold the install lock inside the installation (%v); want exactly the lock's own", len(holders), holders)
	}
	pathOnly, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open the install lock path-only: %w", err)
	}
	defer func() { _ = unix.Close(pathOnly) }()
	if err := unix.Dup3(pathOnly, holders[0], unix.O_CLOEXEC); err != nil {
		return fmt.Errorf("put the path-only descriptor at %d: %w", holders[0], err)
	}
	return nil
}
