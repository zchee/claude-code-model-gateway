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

package cli

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// mclTInheritorHelper names the inheriting child that the package's dispatcher already registers for the publication
// lock rows: its arguments are a path and a count, and it keeps the duplicates of that path it was started with until
// its input ends.
const mclTInheritorHelper = "publication-lock-inheritor"

// MigrateInstallLockTakerHelper names the taker child of TestMigrateInstallLockPendingTakerAcquiresAfterRelease. The
// package's dispatcher, in package cli_test, registers it with MigrateInstallLockTakerChild, because the child calls
// the unexported installBinary.
const MigrateInstallLockTakerHelper = "migrate-install-lock-taker"

// MigrateInstallLockTakerChild is the taker child, exported only to the package's dispatcher in package cli_test.
var MigrateInstallLockTakerChild = mclTTakerChild

// mclTLockName and mclTLockMode are the permanent name and the creation mode of the install lock, written out here
// instead of taken from the product's constants.
const (
	mclTLockName              = ".model-gateway-install.lock"
	mclTLockMode  fs.FileMode = 0o600
	mclTStagePref             = ".model-gateway-stage-"
)

// mclTHolderLimit is the runner's limit for the inheriting child: a row that never ends its input ends it then.
const mclTHolderLimit = 28 * time.Second

// mclTWaitLimit bounds an installation that may wait for the install lock: its context ends then.
const mclTWaitLimit = 2 * time.Second

// mclTTakeLimit bounds the next installation after a release: a lock left held makes it end on its context then
// instead of blocking the row.
const mclTTakeLimit = 10 * time.Second

// mclTTakerWait bounds the taker child's installation; mclTTakerLimit is the taker's runner limit, at which the runner
// kills and reaps it whatever the installation does.
const (
	mclTTakerWait  = 8 * time.Second
	mclTTakerLimit = 14 * time.Second
)

// mclTVersion is the version every installation of these rows claims. It is not a release, so no image is run.
const mclTVersion = "0.0.0-dev"

// mclTSource is the content of the source image.
const mclTSource = "migrate install source image\n"

var (
	errMclTOperation = errors.New("a step of the migrate installation failed while a child kept a duplicate of the install lock")
	errMclTStop      = errors.New("the next migrate installation stops after witnessing its lock")
	errMclTStageOpen = errors.New("the staged copy was still open at the step after its close")
)

// mclTPanicValue is what the panicking step panics with.
const mclTPanicValue = "a step of the migrate installation panicked while a child kept a duplicate of the install lock"

// mclTExit is how a release row leaves the installation.
type mclTExit int

const (
	// mclTReturn: the installation publishes the source.
	mclTReturn mclTExit = iota
	// mclTFail: the first step under the lock that consults the context fails with errMclTOperation.
	mclTFail
	// mclTPanic: the same step panics with mclTPanicValue.
	mclTPanic
	// mclTCancelInside: the same step finds the call's context cancelled.
	mclTCancelInside
)

// TestMigrateInstallLockReleasedDespiteInheritedDescriptor covers the release of the install lock taken by the migrate
// command's installation of the stable binary. A child forked while the lock is held shares the open file description
// of the lock's descriptor; a release that only closes the descriptor leaves the flock in place for as long as that
// child keeps its copy, and the next installation waits for that child to exit although nobody is installing.
//
// The installation consults its context under the lock. The row's context runs its hook synchronously, on the
// installation's own goroutine, at the first consultation made while this process holds the lock: the hook duplicates
// the descriptors that hold the lock, the way a child forked at that moment inherits them, and then lets the step
// succeed, fail, panic or find the context cancelled. After the call has returned, whichever way it left, a child
// started through gatewaytest keeps those duplicates while the row observes: a fresh flock of the lock must be granted
// at once, this process must have no descriptor of the lock left, and the next installation must reach a step under a
// lock it holds itself without waiting.
func TestMigrateInstallLockReleasedDespiteInheritedDescriptor(t *testing.T) {
	tests := map[string]struct {
		exit mclTExit
	}{
		// Catches a release that closes the descriptor without unlocking it first, and a lock file created under
		// another name or mode.
		"success: the install lock is free at once after the migrate installation publishes while a child forked under the lock keeps its duplicate": {
			exit: mclTReturn,
		},
		// Catches an unlock skipped when a step under the lock fails.
		"error: the install lock is free at once after a step of the migrate installation under the lock fails while a child forked under the lock keeps its duplicate": {
			exit: mclTFail,
		},
		// Catches an unlock that only an orderly return reaches; the panic itself must pass through unchanged. The
		// source is empty, so the copy consults no context and the step that panics is the one after the staged
		// copy's descriptor is closed and before the rename.
		"error: the install lock is free at once after a step of the migrate installation under the lock panics while a child forked under the lock keeps its duplicate": {
			exit: mclTPanic,
		},
		// Catches an unlock skipped when the installation ends on its cancelled context.
		"error: the install lock is free at once after the migrate installation ends on its cancelled context while a child forked under the lock keeps its duplicate": {
			exit: mclTCancelInside,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := mclTNewFixture(t)
			if tt.exit == mclTPanic {
				if err := os.WriteFile(f.source, nil, 0o755); err != nil {
					t.Fatalf("fixture: empty the source image: %v", err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var dups []*os.File
			defer func() { mclTCloseAll(dups) }()
			// The panicking step observes the staged copy inside the installation, before it panics: the step comes
			// after the copy's descriptor is closed, and while the installation is paused in this call any
			// descriptor it still has of the copy is reachable and open, so none may refer to the copy's inode now.
			// A failed observation or an open copy is recorded and returned as the step's error instead of a panic,
			// so the installation unwinds in order and the row reports the observation after the call.
			var stageScanned bool
			var stageOpen []int
			var stageErr error
			lockCtx := mclTUnderLock(ctx, f.lock, func() error {
				if tt.exit == mclTPanic {
					stageScanned = true
					stage, err := mclTStageIdentity(f)
					if err != nil {
						stageErr = fmt.Errorf("find the staging entry: %w", err)
						return stageErr
					}
					if stageOpen, err = mclTDescriptorsOfIdentity(stage); err != nil {
						stageErr = fmt.Errorf("list this process's descriptors of the staged copy: %w", err)
						return stageErr
					}
					if len(stageOpen) != 0 {
						return errMclTStageOpen
					}
				}
				dups = mclTDuplicateHolders(t, f.lock)
				switch tt.exit {
				case mclTFail:
					return errMclTOperation
				case mclTPanic:
					panic(mclTPanicValue)
				case mclTCancelInside:
					cancel()
				}
				return nil
			})

			var err error
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				err = installBinary(lockCtx, f.source, f.stable, f.journal, nil, mclTVersion)
			}()
			if observeErr := mclTObservation(lockCtx); observeErr != nil || stageErr != nil {
				t.Fatalf("UNDETERMINED: fixture: observing the install lock = %v, observing the staged copy = %v; installBinary() = %v, panic %v", observeErr, stageErr, err, panicked)
			}
			if tt.exit == mclTPanic {
				if !stageScanned {
					t.Fatalf("UNDETERMINED: installBinary() consulted its context under the lock nowhere (err=%v, panic=%v); the staged copy is unobserved", err, panicked)
				}
				if len(stageOpen) != 0 {
					t.Fatalf("this process had descriptors %v of the staged copy at the step after the copy's close, where the step panics; want it closed before that step (installBinary() = %v, panic %v)", stageOpen, err, panicked)
				}
			}
			if dups == nil {
				t.Fatalf("UNDETERMINED: installBinary() consulted its context under the lock nowhere (err=%v, panic=%v); the release is unobserved", err, panicked)
			}

			if tt.exit != mclTPanic && panicked != nil {
				t.Errorf("installBinary() panicked with %v; want it to return", panicked)
			}
			switch tt.exit {
			case mclTReturn:
				if err != nil {
					t.Errorf("installBinary() = %v; want nil", err)
				}
				if got := mclTDigest(t, f.stable); got != f.sourceDigest {
					t.Errorf("stable binary digest = %s; want the source's %s", got, f.sourceDigest)
				}
				mclTCheckLockFile(t, f)
			case mclTFail:
				if !errors.Is(err, errMclTOperation) {
					t.Errorf("installBinary() = %v; want the step's error %v in its chain", err, errMclTOperation)
				}
				mclTNoStable(t, f)
			case mclTPanic:
				if panicked != any(mclTPanicValue) {
					t.Errorf("installBinary() panicked with %v and returned %v; want the step's panic %q passed on", panicked, err, mclTPanicValue)
				}
				mclTNoStable(t, f)
			case mclTCancelInside:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("installBinary() after its context was cancelled under the lock = %v; want %v in its chain", err, context.Canceled)
				}
				mclTNoStable(t, f)
			}
			mclTNoStage(t, f)

			// The call has returned; from here a child keeps the duplicates until it is joined below.
			child := mclTHandOver(t, f.root, f.lock, dups)
			dups = nil
			if err := mclTProbe(f.lock); err != nil {
				t.Errorf("fresh flock of the install lock after installBinary() returned, while a child forked under the lock keeps a duplicate of its descriptor = %v; want it granted at once", err)
			}
			mclTNoDescriptors(t, f.lock)
			mclTTakeAgain(t, f)
			child.check(t)
		})
	}
}

// TestMigrateInstallLockWaitsForLiveHolder covers the wait that the release must keep. While a child started through
// gatewaytest really holds the install lock, the migrate command's installation waits for it until its context ends,
// changes nothing and reports only the context's end; the holder still excludes a fresh flock afterwards. Once the
// holder has gone, an installation publishes.
func TestMigrateInstallLockWaitsForLiveHolder(t *testing.T) {
	tests := map[string]struct {
		// prior places a stable binary before the holder takes the lock.
		prior bool
	}{
		// Catches an installation that is refused at once instead of waiting, or changes anything while another
		// process holds the lock.
		"error: a first migrate installation waits for a live holder until its deadline and changes nothing": {},
		// Catches the same for the replacement of an installed binary.
		"error: a migrate installation over an installed binary waits for a live holder until its deadline and changes nothing": {
			prior: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := mclTNewFixture(t)
			if tt.prior {
				if err := os.WriteFile(f.stable, []byte("installed binary\n"), 0o755); err != nil {
					t.Fatalf("fixture: place the installed binary: %v", err)
				}
			}
			holder := mclTHold(t, f.root, f.lock)
			before := mclTInventory(t, f.root)

			ctx, cancel := context.WithTimeout(t.Context(), mclTWaitLimit)
			defer cancel()
			err := installBinary(ctx, f.source, f.stable, f.journal, nil, mclTVersion)
			if !errors.Is(err, context.DeadlineExceeded) || err.Error() != context.DeadlineExceeded.Error() {
				t.Errorf("installBinary() while another process holds the install lock = %v; want exactly %v", err, context.DeadlineExceeded)
			}
			if err := mclTProbe(f.lock); !errors.Is(err, unix.EWOULDBLOCK) {
				t.Errorf("fresh flock of the install lock after the waiting call returned, while the holder has not left = %v; want it refused", err)
			}
			if diff := gocmp.Diff(before, mclTInventory(t, f.root)); diff != "" {
				t.Errorf("an installation that waited for a live holder changed the fixture (-before +after):\n%s", diff)
			}

			holder.check(t)
			if err := mclTProbe(f.lock); err != nil {
				t.Errorf("fresh flock of the install lock after the holder left = %v; want it granted", err)
			}
			takeCtx, takeCancel := context.WithTimeout(t.Context(), mclTTakeLimit)
			defer takeCancel()
			if err := installBinary(takeCtx, f.source, f.stable, f.journal, nil, mclTVersion); err != nil {
				t.Errorf("installBinary() after the holder left = %v; want nil", err)
			}
			if got := mclTDigest(t, f.stable); got != f.sourceDigest {
				t.Errorf("stable binary digest after the holder left = %s; want the source's %s", got, f.sourceDigest)
			}
		})
	}
}

// TestMigrateInstallLockPendingTakerAcquiresAfterRelease covers the other half of the wait: a waiting installation
// takes the lock once its holder releases it. While a child started through gatewaytest really holds the install lock,
// a taker child runs the installation. The taker reports "contended" at the first consultation of its context made
// while it has the lock file open, holds no flock of it and a fresh flock is refused: it has met the holder. Only then
// does the row release the holder. The taker must then take the lock, report a step under a lock it holds itself and
// publish. Its own context ends at mclTTakerWait, and its runner kills and reaps it at mclTTakerLimit.
func TestMigrateInstallLockPendingTakerAcquiresAfterRelease(t *testing.T) {
	tests := map[string]struct{}{
		// Catches a waiting installation that never tries the lock again after its first refusal.
		"success: a migrate installation that met a live holder takes the install lock and publishes once the holder releases it": {},
	}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			f := mclTNewFixture(t)
			holder := mclTHold(t, f.root, f.lock)
			taker := mclTStart(t, f.root, MigrateInstallLockTakerHelper, nil, mclTTakerLimit, f.source, f.stable, f.journal)
			if !taker.await(func(line string) bool { return line == "contended" }) {
				err := taker.join()
				t.Fatalf("the taker did not report meeting the holder (lines=%q, run=%v, stderr=%s); want it waiting for the install lock", taker.lines, err, taker.stderr.String())
			}
			holder.check(t)
			runErr := taker.join()
			want := []string{"contended", "witness held", "returned <nil>"}
			if diff := gocmp.Diff(want, mclTReports(taker.lines)); diff != "" || runErr != nil {
				t.Errorf("the taker after the holder released the install lock (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, taker.lines, runErr, taker.stderr.String())
			}
			if got := mclTDigest(t, f.stable); got != f.sourceDigest {
				t.Errorf("stable binary digest after the taker = %s; want the source's %s", got, f.sourceDigest)
			}
			mclTNoStage(t, f)
		})
	}
}

// mclTFixture is one private root with a home, a journal directory and the source image.
type mclTFixture struct {
	root         string
	stable       string
	bin          string
	lock         string
	journal      string
	source       string
	sourceDigest string
}

// mclTNewFixture creates the fixture: the bin directory of the home at 0700 without a lock file, a journal that
// requires no backup and the source image.
func mclTNewFixture(t *testing.T) *mclTFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture: resolve the root: %v", err)
	}
	f := &mclTFixture{root: root}
	f.bin = filepath.Join(root, "home", ".claude", "model-gateway", "bin")
	f.stable = filepath.Join(f.bin, "model-gateway")
	f.lock = filepath.Join(f.bin, mclTLockName)
	f.journal = filepath.Join(root, "journal")
	work := filepath.Join(root, "work")
	f.source = filepath.Join(work, "model-gateway")
	for _, dir := range []string{f.bin, f.journal, work} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("fixture: create %s: %v", dir, err)
		}
	}
	if err := os.WriteFile(filepath.Join(f.journal, "install-backup.json"), []byte("null\n"), 0o600); err != nil {
		t.Fatalf("fixture: write the backup record: %v", err)
	}
	if err := os.WriteFile(f.source, []byte(mclTSource), 0o755); err != nil {
		t.Fatalf("fixture: write the source image: %v", err)
	}
	f.sourceDigest = mclTDigest(t, f.source)
	return f
}

// mclTLockCtx is a context whose Err runs hook once, at the first call made while this process holds the flock of
// path. The installation calls Err on its own goroutine, so the hook runs synchronously inside the installation, while
// the lock's owner cannot unwind. A non-nil result of the hook is what that Err call returns.
//
// A lock file that does not exist yet means the lock is not held. Any other failure of the observation itself is
// recorded in observeErr, returned by that Err call and ends the observation; mclTObservation reports it, so that the
// row tells it apart from what the installation returned.
type mclTLockCtx struct {
	context.Context
	path       string
	hook       func() error
	mu         sync.Mutex
	fired      bool
	observeErr error
}

// mclTUnderLock returns parent with hook attached as mclTLockCtx describes.
func mclTUnderLock(parent context.Context, path string, hook func() error) context.Context {
	return &mclTLockCtx{Context: parent, path: path, hook: hook}
}

func (c *mclTLockCtx) Err() error {
	c.mu.Lock()
	fire := false
	if !c.fired {
		held, err := mclTHeldHereErr(c.path)
		switch {
		case err != nil:
			c.fired, c.observeErr = true, err
			c.mu.Unlock()
			return err
		case held:
			c.fired, fire = true, true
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

// mclTObservation returns the failure of the observation of ctx, a context made by mclTUnderLock, if it had one.
func mclTObservation(ctx context.Context) error {
	c, ok := ctx.(*mclTLockCtx)
	if !ok {
		return fmt.Errorf("context %T was not made by mclTUnderLock", ctx)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.observeErr
}

// mclTHeldHereErr reports whether a fresh flock of the lock file at path is refused while one of this process's
// descriptors of it holds the flock. A lock file that does not exist, or a free lock, is not held; any other failure
// to probe the lock or to list this process's descriptors is returned.
func mclTHeldHereErr(path string) (bool, error) {
	switch err := mclTProbe(path); {
	case err == nil, errors.Is(err, unix.ENOENT):
		return false, nil
	case !errors.Is(err, unix.EWOULDBLOCK):
		return false, fmt.Errorf("probe the install lock %s: %w", path, err)
	}
	holders, err := mclTHolders(path)
	if err != nil {
		return false, fmt.Errorf("list this process's descriptors of %s: %w", path, err)
	}
	return len(holders) > 0, nil
}

// mclTHeldHere is mclTHeldHereErr for the taker child, which reports only what it witnessed: a failed observation is
// no witness.
func mclTHeldHere(path string) bool {
	held, err := mclTHeldHereErr(path)
	return err == nil && held
}

// mclTContendedHere reports whether this process has the lock file at path open, none of its descriptors of it holds
// the flock, and a fresh flock is refused: a call of this process has met another holder of the lock. It takes nothing
// as long as that other holder keeps the lock.
func mclTContendedHere(path string) bool {
	numbers, err := mclTDescriptorsOf(path)
	if err != nil || len(numbers) == 0 {
		return false
	}
	if err := mclTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		return false
	}
	holders, err := mclTHolders(path)
	return err == nil && len(holders) == 0
}

// mclTCheckLockFile requires the lock file the installation created to carry its permanent name and mode.
func mclTCheckLockFile(t *testing.T, f *mclTFixture) {
	t.Helper()
	info, err := os.Lstat(filepath.Join(f.bin, mclTLockName))
	if err != nil {
		t.Errorf("install lock %s after the first installation: %v; want a regular file", mclTLockName, err)
		return
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != mclTLockMode {
		t.Errorf("install lock %s = %v; want a regular file with mode %v", mclTLockName, info.Mode(), mclTLockMode)
	}
}

// mclTTakeAgain makes the next installation of the fixture in this process and requires it to reach a step under a
// lock this process holds, which stops it with errMclTStop, so nothing is published. A lock left held makes the call
// end on its context at mclTTakeLimit before any step under the lock.
func mclTTakeAgain(t *testing.T, f *mclTFixture) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), mclTTakeLimit)
	defer cancel()
	stable := mclTStat(f.stable)
	reached := false
	lockCtx := mclTUnderLock(ctx, f.lock, func() error {
		reached = true
		return errMclTStop
	})
	err := installBinary(lockCtx, f.source, f.stable, f.journal, nil, mclTVersion)
	if !reached || !errors.Is(err, errMclTStop) {
		t.Errorf("the next installBinary(), made while a child forked under the earlier lock keeps its duplicate = %v (a step under a lock it holds reached: %v); want %v from that step", err, reached, errMclTStop)
	}
	if got := mclTStat(f.stable); got != stable {
		t.Errorf("stable binary after the stopped next installation = %s; want %s", got, stable)
	}
	mclTNoStage(t, f)
}

// mclTProbe tries a nonblocking exclusive flock of the lock file at path on a fresh descriptor, as the next
// installation would. A flock it is granted is unlocked before the descriptor is closed.
func mclTProbe(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := mclTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return mclTFlock(fd, unix.LOCK_UN)
}

// mclTFlock calls flock, repeating the call only while it is interrupted.
func mclTFlock(fd, how int) error {
	for {
		if err := unix.Flock(fd, how); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// mclTIdentity is the device and inode of a file.
type mclTIdentity struct {
	dev, ino uint64
}

// mclTStageIdentity returns the identity of the one staging entry in the fixture's bin directory.
func mclTStageIdentity(f *mclTFixture) (mclTIdentity, error) {
	entries, err := os.ReadDir(f.bin)
	if err != nil {
		return mclTIdentity{}, err
	}
	var staged []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), mclTStagePref) {
			staged = append(staged, entry.Name())
		}
	}
	if len(staged) != 1 {
		return mclTIdentity{}, fmt.Errorf("staging entries %q in %s; want exactly one", staged, f.bin)
	}
	var st unix.Stat_t
	if err := unix.Lstat(filepath.Join(f.bin, staged[0]), &st); err != nil {
		return mclTIdentity{}, err
	}
	return mclTIdentity{dev: uint64(st.Dev), ino: st.Ino}, nil
}

// mclTDescriptorsOf returns the numbers of this process's descriptors that refer to the file at path.
func mclTDescriptorsOf(path string) ([]int, error) {
	var want unix.Stat_t
	if err := unix.Stat(path, &want); err != nil {
		return nil, err
	}
	return mclTDescriptorsOfIdentity(mclTIdentity{dev: uint64(want.Dev), ino: want.Ino})
}

// mclTDescriptorsOfIdentity returns the numbers of this process's descriptors that refer to the file of identity id,
// whether or not a name still refers to it.
func mclTDescriptorsOfIdentity(id mclTIdentity) ([]int, error) {
	entries, err := os.ReadDir("/dev/fd")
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
		if uint64(st.Dev) == id.dev && st.Ino == id.ino {
			numbers = append(numbers, fd)
		}
	}
	return numbers, nil
}

// mclTHolders returns the numbers of this process's descriptors that refer to path and hold its flock. It is called
// only while a fresh flock of path is refused: a duplicate of the holder's open file description is then granted the
// flock that description already holds, without waiting and without any change, and a duplicate of any other
// description is refused, so the probe takes nothing. A failed duplication, or a flock of a duplicate that is neither
// granted nor refused as contended, is returned after the duplicate is closed.
func mclTHolders(path string) ([]int, error) {
	numbers, err := mclTDescriptorsOf(path)
	if err != nil {
		return nil, err
	}
	var holders []int
	for _, fd := range numbers {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			return nil, fmt.Errorf("duplicate descriptor %d of %s for inspection: %w", fd, path, err)
		}
		err = mclTFlock(dup, unix.LOCK_EX|unix.LOCK_NB)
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

// mclTLockHolders is mclTHolders for a row, which fails when the descriptors cannot be listed.
func mclTLockHolders(t *testing.T, path string) []int {
	t.Helper()
	holders, err := mclTHolders(path)
	if err != nil {
		t.Fatalf("fixture: list this process's descriptors of %s: %v", path, err)
	}
	return holders
}

// mclTDuplicateHolders returns a duplicate of every descriptor of this process that holds the flock of path: what a
// child forked at this moment inherits of the lock. It requires the lock to be held.
func mclTDuplicateHolders(t *testing.T, path string) []*os.File {
	t.Helper()
	if err := mclTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of %s where the install lock should be held = %v; want it refused", path, err)
	}
	var dups []*os.File
	for _, fd := range mclTLockHolders(t, path) {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			mclTCloseAll(dups)
			t.Fatalf("fixture: duplicate descriptor %d: %v", fd, err)
		}
		dups = append(dups, os.NewFile(uintptr(dup), fmt.Sprintf("duplicate of descriptor %d", fd)))
	}
	if len(dups) == 0 {
		t.Fatalf("UNDETERMINED: no descriptor of this process holds the flock of %s while it is held", path)
	}
	return dups
}

// mclTCloseAll closes every file of files.
func mclTCloseAll(files []*os.File) {
	for _, file := range files {
		_ = file.Close()
	}
}

// mclTNoDescriptors requires this process to have no descriptor of the lock file at path left.
func mclTNoDescriptors(t *testing.T, path string) {
	t.Helper()
	left, err := mclTDescriptorsOf(path)
	if err != nil {
		t.Fatalf("fixture: list this process's descriptors of %s: %v", path, err)
	}
	if len(left) != 0 {
		t.Errorf("this process still has descriptors %v of the install lock after installBinary() returned; want the lock's descriptor closed", left)
	}
}

// mclTNoStable requires the fixture to have no stable binary.
func mclTNoStable(t *testing.T, f *mclTFixture) {
	t.Helper()
	if _, err := os.Lstat(f.stable); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("stable binary after an installation that did not publish: %v; want none", err)
	}
}

// mclTNoStage requires the bin directory to hold no staging entry.
func mclTNoStage(t *testing.T, f *mclTFixture) {
	t.Helper()
	entries, err := os.ReadDir(f.bin)
	if err != nil {
		t.Fatalf("fixture: list %s: %v", f.bin, err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), mclTStagePref) {
			t.Errorf("staging entry %s left in %s; want none", entry.Name(), f.bin)
		}
	}
}

// mclTDigest returns the SHA-256 of the regular file at path.
func mclTDigest(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// mclTStat describes the entry at path by its kind, size and inode, or by its absence.
func mclTStat(path string) string {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return err.Error()
	}
	return fmt.Sprintf("mode %#o size %d inode %d", st.Mode, st.Size, st.Ino)
}

// mclTInventory describes every entry below root by its kind, mode, size and, for a regular file, digest, leaving out
// the scratch directories gatewaytest creates there for helper children. The fixture holds no links.
func mclTInventory(t *testing.T, root string) map[string]string {
	t.Helper()
	inventory := map[string]string{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "gatewaytest-helper-") {
			return filepath.SkipDir
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		desc := fmt.Sprintf("%v size %d", info.Mode(), info.Size())
		if info.Mode().IsRegular() {
			desc += " sha256 " + mclTDigest(t, path)
		}
		inventory[path] = desc
		return nil
	})
	if err != nil {
		t.Fatalf("fixture: inventory %s: %v", root, err)
	}
	return inventory
}

// mclTChild is a helper child started through gatewaytest; the row ends its input and reads its output lines.
type mclTChild struct {
	cmd     *exec.Cmd
	input   *os.File
	feed    *os.File
	recv    *io.PipeReader
	scanner *bufio.Scanner
	stderr  bytes.Buffer
	done    chan error
	lines   []string
	joined  bool
	runErr  error
	count   int
}

// mclTStart starts helper with its scratch directory in sandbox, with args, the extra descriptors after the fixture's
// working directory and the runner's limit, at which the runner kills and reaps the child, and registers its join as
// a cleanup at once.
func mclTStart(t *testing.T, sandbox, helper string, extra []*os.File, limit time.Duration, args ...string) *mclTChild {
	t.Helper()
	env := gatewaytest.NewEnv(sandbox, nil, nil, nil)
	cmd, err := env.HelperCommand(t, helper, args...)
	if err != nil {
		t.Fatal(err)
	}
	input, feed, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	recv, out := io.Pipe()
	c := &mclTChild{cmd: cmd, input: input, feed: feed, recv: recv, scanner: bufio.NewScanner(recv), done: make(chan error, 1), count: len(extra)}
	cmd.Stdin, cmd.Stdout, cmd.Stderr, cmd.ExtraFiles = input, out, &c.stderr, extra
	go func() {
		err := env.RunFixtureWithin(cmd, limit)
		_ = out.Close()
		c.done <- err
	}()
	t.Cleanup(func() { _ = c.join() })
	return c
}

// await reads output lines until match accepts one and reports whether it came. A child that never sends it ends at
// its runner's limit, which ends the output.
func (c *mclTChild) await(match func(string) bool) bool {
	for c.scanner.Scan() {
		got := c.scanner.Text()
		c.lines = append(c.lines, got)
		if match(got) {
			return true
		}
	}
	return false
}

// mclTHandOver starts the inheriting child in sandbox with dups, waits until it reports holding all of them and then
// closes this process's own copies, so that from then on the child alone keeps them. Its join is registered at once.
func mclTHandOver(t *testing.T, sandbox, path string, dups []*os.File) *mclTChild {
	t.Helper()
	defer mclTCloseAll(dups)
	c := mclTStart(t, sandbox, mclTInheritorHelper, dups, mclTHolderLimit, path, strconv.Itoa(len(dups)))
	holding := func(line string) bool {
		// The output arrives only after the runner started the child, so its process is known by now.
		return c.cmd.Process != nil && line == fmt.Sprintf("holding %d %d", c.cmd.Process.Pid, len(dups))
	}
	if !c.await(holding) {
		err := c.join()
		t.Fatalf("UNDETERMINED: the child did not report holding %d duplicates of %s (lines=%q, run=%v, stderr=%s)", len(dups), path, c.lines, err, c.stderr.String())
	}
	return c
}

// join ends the child's input, reads the rest of its output and waits for its runner. Later calls return the result
// of the first.
func (c *mclTChild) join() error {
	if !c.joined {
		c.joined = true
		_ = c.feed.Close()
		for c.scanner.Scan() {
			c.lines = append(c.lines, c.scanner.Text())
		}
		_, _ = io.Copy(io.Discard, c.recv)
		c.runErr = <-c.done
		_ = c.recv.Close()
		_ = c.input.Close()
	}
	return c.runErr
}

// check joins the inheriting child and requires it to have kept every duplicate until its input ended.
func (c *mclTChild) check(t *testing.T) {
	t.Helper()
	pid := c.cmd.Process.Pid
	err := c.join()
	var reports []string
	for _, line := range c.lines {
		if strings.HasPrefix(line, "holding ") || strings.HasPrefix(line, "kept ") || strings.HasPrefix(line, "inherited ") {
			reports = append(reports, line)
		}
	}
	want := []string{fmt.Sprintf("holding %d %d", pid, c.count), fmt.Sprintf("kept %d", c.count)}
	if diff := gocmp.Diff(want, reports); diff != "" || err != nil {
		t.Errorf("UNDETERMINED: the child did not keep its duplicates until the row ended its input (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, c.lines, err, c.stderr.String())
	}
}

// mclTHold makes a child started through gatewaytest the live holder of the install lock at path: this process takes
// the flock on a fresh descriptor of a lock file it creates at the lock's mode, hands the descriptor to the child and
// closes its own copy.
func mclTHold(t *testing.T, sandbox, path string) *mclTChild {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, uint32(mclTLockMode))
	if err != nil {
		t.Fatalf("fixture: create the install lock %s: %v", path, err)
	}
	lock := os.NewFile(uintptr(fd), path)
	if err := mclTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		t.Fatalf("fixture: lock the install lock %s: %v", path, err)
	}
	holder := mclTHandOver(t, sandbox, path, []*os.File{lock})
	if err := mclTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of the install lock while the child holds it = %v; want it refused", err)
	}
	return holder
}

// mclTReports keeps the lines the taker child reports, dropping what the test binary itself prints after the helper
// returns, such as its PASS line.
func mclTReports(lines []string) []string {
	var reports []string
	for _, line := range lines {
		for _, prefix := range []string{"contended", "witness ", "returned "} {
			if strings.HasPrefix(line, prefix) {
				reports = append(reports, line)
				break
			}
		}
	}
	return reports
}

// mclTTakerCtx is the taker child's context. Every Done and Err call first reports "contended" once, when the
// installation has met another holder of the lock (mclTContendedHere); that test stops once it has fired, because
// after it the row releases the holder. Err alone reports "witness held" once, at the first call made while this
// process holds the lock. The installation calls both on its own goroutine.
type mclTTakerCtx struct {
	context.Context
	path      string
	report    func(string)
	mu        sync.Mutex
	contended bool
	witnessed bool
}

func (c *mclTTakerCtx) Done() <-chan struct{} {
	c.observe(false)
	return c.Context.Done()
}

func (c *mclTTakerCtx) Err() error {
	c.observe(true)
	return c.Context.Err()
}

func (c *mclTTakerCtx) observe(witness bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.contended && mclTContendedHere(c.path) {
		c.contended = true
		c.report("contended")
		return
	}
	if witness && c.contended && !c.witnessed && mclTHeldHere(c.path) {
		c.witnessed = true
		c.report("witness held")
	}
}

// mclTTakerChild is the taker child. Its arguments are the source image, the stable binary and the journal directory,
// all inside its sandbox. It makes one installation of the source, without a version that runs an image, through
// mclTTakerCtx, and reports "returned <error>".
func mclTTakerChild(t testing.TB, args []string) {
	if len(args) != 3 {
		t.Fatalf("%s arguments = %q", MigrateInstallLockTakerHelper, args)
	}
	source, stable, journal := args[0], args[1], args[2]
	sandbox := os.Getenv("MODEL_GATEWAY_TEST_SANDBOX")
	for _, path := range args {
		if rel, err := filepath.Rel(sandbox, path); !filepath.IsAbs(sandbox) || !filepath.IsAbs(path) || filepath.Clean(path) != path || err != nil || !filepath.IsLocal(rel) {
			t.Fatalf("%s: path %q lies outside the sandbox %q", MigrateInstallLockTakerHelper, path, sandbox)
		}
	}
	var mu sync.Mutex
	report := func(line string) {
		mu.Lock()
		defer mu.Unlock()
		if _, err := fmt.Fprintln(os.Stdout, line); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), mclTTakerWait)
	defer cancel()
	takerCtx := &mclTTakerCtx{Context: ctx, path: filepath.Join(filepath.Dir(stable), mclTLockName), report: report}
	err := installBinary(takerCtx, source, stable, journal, nil, mclTVersion)
	report(fmt.Sprintf("returned %v", err))
}
