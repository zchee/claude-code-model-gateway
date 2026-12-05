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

//go:build process && unix

package selfinstall

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// ilrTVersion is the release every image of these rows answers and every installation claims.
const ilrTVersion = "2.0.0"

// ilrTLockName is the permanent name of the install lock in the bin directory, written out here instead of taken from
// the product's constant. Its creation mode, 0600, is pinned by TestInstallVerifiedBytes in install_process_test.go,
// which compares the literal name and mode of the lock a first installation creates.
const ilrTLockName = ".model-gateway-install.lock"

// ilrTTakerHelper names the child that makes one installation while another process may hold the install lock, so
// that an installation that waits is ended by the child's runner instead of blocking the row.
const ilrTTakerHelper = "install-lock-taker"

// ilrTTakerWait bounds the taker child's installation; ilrTTakerLimit is the taker's runner limit, at which the runner
// kills and reaps it whatever the installation does.
const (
	ilrTTakerWait  = 8 * time.Second
	ilrTTakerLimit = 14 * time.Second
)

// ilrTWaitLimit bounds a call that may wait for the install lock: its context ends then.
const ilrTWaitLimit = 2 * time.Second

// ilrTTakeLimit bounds the next installation after a release: a lock left held makes it end on its context then
// instead of blocking the row.
const ilrTTakeLimit = 10 * time.Second

var (
	errIlrTOperation = errors.New("installation step failed while a child kept a duplicate of the install lock")
	errIlrTStop      = errors.New("the next installation stops after witnessing its lock")
)

// ilrTPanicValue is what the panicking installation step panics with.
const ilrTPanicValue = "installation step panicked while a child kept a duplicate of the install lock"

// ilrTExit is how a release row leaves the installation.
type ilrTExit int

const (
	// ilrTReturn: the installation publishes the image and returns nil.
	ilrTReturn ilrTExit = iota
	// ilrTFail: the sync of the staged copy fails with errIlrTOperation.
	ilrTFail
	// ilrTPanic: the sync of the staged copy panics with ilrTPanicValue.
	ilrTPanic
	// ilrTCancelInside: the sync of the staged copy cancels the call's context and returns the context's error.
	ilrTCancelInside
	// ilrTFailAfterPublication: the image is published and the barrier after the rename fails with errIlrTOperation.
	ilrTFailAfterPublication
)

// TestInstallLockReleasedDespiteInheritedDescriptor covers the release of the install lock. A child forked while the
// lock is held shares the open file description of the lock's descriptor; a release that only closes the descriptor
// leaves the flock in place for as long as that child keeps its copy, and the next installation waits for that
// child to exit although nobody is installing. Inside the installation, at the sync of the staged copy, every row
// duplicates the descriptors that hold the lock, the way a child forked at that moment inherits them. After the call
// has returned, whichever way it left, a child started through gatewaytest keeps those duplicates while the row
// observes: a fresh flock of the lock must be granted at once, this process must have no descriptor of the lock left,
// and the next installation must run under a held lock without waiting.
func TestInstallLockReleasedDespiteInheritedDescriptor(t *testing.T) {
	tests := map[string]struct {
		exit ilrTExit
	}{
		// Catches a release that closes the descriptor without unlocking it first.
		"success: the install lock is free at once after a published installation while a child forked under the lock keeps its duplicate": {
			exit: ilrTReturn,
		},
		// Catches an unlock skipped when a step under the lock fails.
		"error: the install lock is free at once after a step under the lock fails while a child forked under the lock keeps its duplicate": {
			exit: ilrTFail,
		},
		// Catches an unlock that only an orderly return reaches; the panic itself must pass through unchanged.
		"error: the install lock is free at once after a step under the lock panics while a child forked under the lock keeps its duplicate": {
			exit: ilrTPanic,
		},
		// Catches an unlock skipped when the installation ends on its cancelled context.
		"error: the install lock is free at once after the installation ends on its cancelled context while a child forked under the lock keeps its duplicate": {
			exit: ilrTCancelInside,
		},
		// Catches an unlock skipped on a failure after the publication, which still reports the replacement.
		"error: the install lock is free at once after a failure following the publication while a child forked under the lock keeps its duplicate": {
			exit: ilrTFailAfterPublication,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			sandbox := ilrTSandbox(t)
			source := f.image("model-gateway", sinsTRelease("B", ilrTVersion))
			want := sinsTDigest(f.imageBytes(sinsTRelease("B", ilrTVersion)))
			lockPath := filepath.Join(f.bin, ilrTLockName)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var dups []*os.File
			defer func() { ilrTCloseAll(dups) }()
			syncs := 0
			syncFile := func(file *os.File) error {
				syncs++
				if syncs > 1 {
					return file.Sync()
				}
				dups = ilrTDuplicateHolders(t, lockPath)
				switch tt.exit {
				case ilrTFail:
					return errIlrTOperation
				case ilrTPanic:
					panic(ilrTPanicValue)
				case ilrTCancelInside:
					cancel()
					return ctx.Err()
				default:
					return file.Sync()
				}
			}
			transition := func(point string) error {
				if tt.exit == ilrTFailAfterPublication && point == "after-rename" {
					return errIlrTOperation
				}
				return nil
			}

			var replaced bool
			var err error
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				replaced, err = install(ctx, f.options(source, ilrTVersion), transition, syncFile)
			}()
			if dups == nil {
				t.Fatalf("UNDETERMINED: the installation never synced its staged copy under the lock (replaced=%v, err=%v, panic=%v); the release is unobserved", replaced, err, panicked)
			}

			if tt.exit != ilrTPanic && panicked != nil {
				t.Errorf("install() panicked with %v; want it to return", panicked)
			}
			switch tt.exit {
			case ilrTReturn:
				if err != nil || !replaced {
					t.Errorf("install() = %v, %v; want true, nil", replaced, err)
				}
				if got := f.stableDigest(); got != want {
					t.Errorf("stable digest = %q; want the staged image %q", got, want)
				}
			case ilrTFail:
				if replaced || !errors.Is(err, errIlrTOperation) {
					t.Errorf("install() = %v, %v; want false and the step's error %v", replaced, err, errIlrTOperation)
				}
				ilrTNoStable(t, f)
			case ilrTPanic:
				if panicked != any(ilrTPanicValue) {
					t.Errorf("install() panicked with %v and returned %v, %v; want the step's panic %q passed on", panicked, replaced, err, ilrTPanicValue)
				}
				ilrTNoStable(t, f)
			case ilrTCancelInside:
				if replaced || !errors.Is(err, context.Canceled) {
					t.Errorf("install() = %v, %v; want false and the cancellation %v", replaced, err, context.Canceled)
				}
				ilrTNoStable(t, f)
			case ilrTFailAfterPublication:
				if !replaced || !errors.Is(err, errIlrTOperation) {
					t.Errorf("install() = %v, %v; want true and the barrier's error %v", replaced, err, errIlrTOperation)
				}
				if got := f.stableDigest(); got != want {
					t.Errorf("stable digest = %q; want the staged image %q", got, want)
				}
			}
			ilrTNoStage(t, f)

			// The call has returned; from here a child keeps the duplicates until it is joined below.
			child := ilrTHandOver(t, sandbox, lockPath, dups)
			dups = nil
			if err := ilrTProbe(lockPath); err != nil {
				t.Errorf("fresh flock of the install lock after install() returned, while a child forked under the lock keeps a duplicate of its descriptor = %v; want it granted at once", err)
			}
			ilrTNoDescriptors(t, lockPath)
			ilrTTakeAgain(t, f, lockPath)
			child.check(t)
		})
	}
}

// TestInstallLockWaitsForLiveHolder covers the wait that the release must keep. While a child started through
// gatewaytest really holds the install lock, an installation waits for it until its context ends, runs nothing under
// the lock, changes nothing in the home and reports the wait with today's message; the holder still excludes a fresh
// flock afterwards. Once the holder has gone, an installation publishes.
func TestInstallLockWaitsForLiveHolder(t *testing.T) {
	tests := map[string]struct {
		// prior places a stable image before the holder takes the lock, so that the waiting call has a replacement to
		// make.
		prior bool
	}{
		// Catches an installation that is refused at once instead of waiting, and one that runs or changes anything
		// while another process holds the lock.
		"error: a first installation waits for a live holder until its context ends and changes nothing": {},
		// Catches the same for a replacement of an installed image.
		"error: a replacement waits for a live holder until its context ends and changes nothing": {
			prior: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			sandbox := ilrTSandbox(t)
			if tt.prior {
				f.placeStable(sinsTRelease("A", "1.0.0"))
			} else {
				sinsTMkdir(t, filepath.Join(f.home, ".claude"), 0o700)
				sinsTMkdir(t, filepath.Dir(f.bin), 0o700)
				sinsTMkdir(t, f.bin, 0o700)
			}
			source := f.image("model-gateway", sinsTRelease("B", ilrTVersion))
			lockPath := filepath.Join(f.bin, ilrTLockName)
			holder := ilrTHold(t, sandbox, lockPath)
			before := sinsTTree(t, f.home)

			ran := false
			syncFile := func(file *os.File) error {
				ran = true
				return file.Sync()
			}
			ctx, cancel := context.WithTimeout(t.Context(), ilrTWaitLimit)
			defer cancel()
			replaced, err := sinsTTransactionCall(t, ctx, f.options(source, ilrTVersion), nil, syncFile)
			wantMessage := fmt.Sprintf("install: wait for the install lock %s: %v", lockPath, context.DeadlineExceeded)
			if replaced || !errors.Is(err, context.DeadlineExceeded) || err.Error() != wantMessage {
				t.Errorf("install() while another process holds the install lock = %v, %v; want false and %q", replaced, err, wantMessage)
			}
			if ran {
				t.Errorf("install() synced a staged copy while another process held the install lock")
			}
			if err := ilrTProbe(lockPath); !errors.Is(err, unix.EWOULDBLOCK) {
				t.Errorf("fresh flock of the install lock after the waiting call returned, while the holder has not left = %v; want it refused", err)
			}
			if diff := gocmp.Diff(before, sinsTTree(t, f.home)); diff != "" {
				t.Errorf("home changed by an installation that waited for a live holder (-before +after):\n%s", diff)
			}

			holder.check(t)
			if err := ilrTProbe(lockPath); err != nil {
				t.Errorf("fresh flock of the install lock after the holder left = %v; want it granted", err)
			}
			takeCtx, takeCancel := context.WithTimeout(t.Context(), ilrTTakeLimit)
			defer takeCancel()
			if replaced, err := sinsTTransactionCall(t, takeCtx, f.options(source, ilrTVersion), nil, nil); err != nil || !replaced {
				t.Errorf("install() after the holder left = %v, %v; want true, nil", replaced, err)
			}
		})
	}
}

// TestInstallLockPendingTakerAcquiresAfterRelease covers the other half of the wait: a waiting installation takes the
// lock once its holder releases it. While a child started through gatewaytest really holds the install lock, a taker
// child runs an installation. The taker reports "contended" at the first consultation of its context made while it
// has the lock file open, holds no flock of it and a fresh flock is refused: it has met the holder. Only then does the
// row release the holder. The taker must then take the lock, report the sync of its staged copy under a lock it holds
// itself and publish. Its own context ends at ilrTTakerWait, and its runner kills and reaps it at ilrTTakerLimit.
func TestInstallLockPendingTakerAcquiresAfterRelease(t *testing.T) {
	tests := map[string]struct{}{
		// Catches a waiting installation that never tries the lock again after its first refusal.
		"success: an installation that met a live holder takes the install lock and publishes once the holder releases it": {},
	}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			sandbox := ilrTSandbox(t)
			sinsTMkdir(t, filepath.Join(f.home, ".claude"), 0o700)
			sinsTMkdir(t, filepath.Dir(f.bin), 0o700)
			sinsTMkdir(t, f.bin, 0o700)
			source := f.image("model-gateway", sinsTRelease("B", ilrTVersion))
			want := sinsTDigest(f.imageBytes(sinsTRelease("B", ilrTVersion)))
			lockPath := filepath.Join(f.bin, ilrTLockName)
			holder := ilrTHold(t, sandbox, lockPath)

			// The taker runs the row's images as grandchildren of this process, as the interrupted installation does.
			f.ctrl.SetAllowHelperGrandchildren(true)
			taker := hlrTStart(t, f.root, ilrTTakerHelper, nil, ilrTTakerLimit, f.home, source, ilrTVersion, f.token, lockPath)
			if !taker.await(func(_ int, line string) bool { return line == "contended" }) {
				err := taker.join()
				t.Fatalf("the taker did not report meeting the holder (lines=%q, run=%v, stderr=%s); want it waiting for the install lock", taker.lines, err, taker.stderr.String())
			}
			holder.check(t)
			runErr := taker.join()
			wantReports := []string{"contended", "witness held", "returned true <nil>"}
			if diff := gocmp.Diff(wantReports, ilrTReports(taker.lines)); diff != "" || runErr != nil {
				t.Errorf("the taker after the holder released the install lock (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, taker.lines, runErr, taker.stderr.String())
			}
			if got := f.stableDigest(); got != want {
				t.Errorf("stable digest after the taker = %q; want the staged image %q", got, want)
			}
			ilrTNoStage(t, f)
		})
	}
}

// ilrTSandbox returns a private directory, with its ancestors' links resolved, in which the helper children of a row
// get their scratch directories.
func ilrTSandbox(t *testing.T) string {
	t.Helper()
	sandbox, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture: resolve the sandbox: %v", err)
	}
	return sandbox
}

// ilrTProbe tries a nonblocking exclusive flock of the lock file at path on a fresh descriptor, as the next
// installation would. A flock it is granted is unlocked before the descriptor is closed.
func ilrTProbe(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := hlrTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return hlrTFlock(fd, unix.LOCK_UN)
}

// ilrTDuplicateHolders returns a duplicate of every descriptor of this process that holds the flock of path: what a
// child forked at this moment inherits of the lock. It requires the lock to be held.
func ilrTDuplicateHolders(t *testing.T, path string) []*os.File {
	t.Helper()
	if err := ilrTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of %s where the install lock should be held = %v; want it refused", path, err)
	}
	var dups []*os.File
	for _, fd := range hlrTLockHolders(t, path) {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			ilrTCloseAll(dups)
			t.Fatalf("fixture: duplicate descriptor %d: %v", fd, err)
		}
		dups = append(dups, os.NewFile(uintptr(dup), fmt.Sprintf("duplicate of descriptor %d", fd)))
	}
	if len(dups) == 0 {
		t.Fatalf("UNDETERMINED: no descriptor of this process holds the flock of %s while it is held", path)
	}
	return dups
}

// ilrTCloseAll closes every file of files.
func ilrTCloseAll(files []*os.File) {
	for _, file := range files {
		_ = file.Close()
	}
}

// ilrTHandOver starts the inheriting child with dups, waits until it reports holding all of them and then closes this
// process's own copies, so that from then on the child alone keeps them. Its join is registered at once.
func ilrTHandOver(t *testing.T, sandbox, path string, dups []*os.File) *hlrTInheritor {
	t.Helper()
	defer ilrTCloseAll(dups)
	c := hlrTStart(t, sandbox, hlrTInheritorHelper, dups, cpeTHolderLimit, path, strconv.Itoa(len(dups)))
	if !c.await(func(pid int, line string) bool { return line == fmt.Sprintf("holding %d %d", pid, len(dups)) }) {
		err := c.join()
		t.Fatalf("UNDETERMINED: the child did not report holding %d duplicates of %s (lines=%q, run=%v, stderr=%s)", len(dups), path, c.lines, err, c.stderr.String())
	}
	return &hlrTInheritor{hlrTChild: c, count: len(dups)}
}

// ilrTHold makes a child started through gatewaytest the live holder of the install lock at path: this process takes
// the flock on a fresh descriptor, hands the descriptor to the child and closes its own copy.
func ilrTHold(t *testing.T, sandbox, path string) *hlrTInheritor {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		t.Fatalf("fixture: open the install lock %s: %v", path, err)
	}
	lock := os.NewFile(uintptr(fd), path)
	if err := lock.Chmod(0o600); err != nil {
		_ = lock.Close()
		t.Fatalf("fixture: chmod the install lock %s: %v", path, err)
	}
	if err := hlrTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		t.Fatalf("fixture: lock the install lock %s: %v", path, err)
	}
	holder := ilrTHandOver(t, sandbox, path, []*os.File{lock})
	if err := ilrTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of the install lock while the child holds it = %v; want it refused", err)
	}
	return holder
}

// ilrTNoDescriptors requires this process to have no descriptor of the lock file at path left.
func ilrTNoDescriptors(t *testing.T, path string) {
	t.Helper()
	left, err := hlrTDescriptorsOf(path)
	if err != nil {
		t.Fatalf("fixture: list this process's descriptors of %s: %v", path, err)
	}
	if len(left) != 0 {
		t.Errorf("this process still has descriptors %v of the install lock after install() returned; want the lock's descriptor closed", left)
	}
}

// ilrTNoStable requires the home of f to have no stable entry.
func ilrTNoStable(t *testing.T, f *sinsTFixture) {
	t.Helper()
	if _, err := os.Lstat(f.stable); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("stable entry after an installation that did not publish: %v; want none", err)
	}
}

// ilrTNoStage requires the bin directory of f to hold no staging entry.
func ilrTNoStage(t *testing.T, f *sinsTFixture) {
	t.Helper()
	entries, err := os.ReadDir(f.bin)
	if err != nil {
		t.Fatalf("fixture: list %s: %v", f.bin, err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), stagePrefix) {
			t.Errorf("staging entry %s left in %s; want none", entry.Name(), f.bin)
		}
	}
}

// ilrTTakeAgain makes the next installation in this process, of an image whose bytes differ from any the row
// published, so that it stages a copy instead of keeping the installed image, and requires it to reach the sync of
// that copy under a held lock without waiting. That step stops it, so nothing is published. A lock left held makes the
// call end on its context at ilrTTakeLimit instead.
func ilrTTakeAgain(t *testing.T, f *sinsTFixture, lockPath string) {
	t.Helper()
	source := f.image("model-gateway-next", sinsTRelease("C", ilrTVersion))
	ctx, cancel := context.WithTimeout(t.Context(), ilrTTakeLimit)
	defer cancel()
	witness := "not reached"
	syncFile := func(*os.File) error {
		switch err := ilrTProbe(lockPath); {
		case errors.Is(err, unix.EWOULDBLOCK):
			witness = "refused"
		case err == nil:
			witness = "granted"
		default:
			witness = err.Error()
		}
		return errIlrTStop
	}
	stable := ilrTStat(f.stable)
	_, err := sinsTTransactionCall(t, ctx, f.options(source, ilrTVersion), nil, syncFile)
	if !errors.Is(err, errIlrTStop) || witness != "refused" {
		t.Errorf("the next install(), made while a child forked under the earlier lock keeps its duplicate = %v with the fresh flock inside it %s; want %v after a refused fresh flock", err, witness, errIlrTStop)
	}
	if got := ilrTStat(f.stable); got != stable {
		t.Errorf("stable entry after the stopped next installation = %s; want %s", got, stable)
	}
	ilrTNoStage(t, f)
}

// ilrTStat describes the entry at path by its kind, size and inode, or by its absence.
func ilrTStat(path string) string {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return err.Error()
	}
	return fmt.Sprintf("mode %#o size %d inode %d", st.Mode, st.Size, st.Ino)
}

// ilrTHolders returns the numbers of this process's descriptors that refer to path and hold its flock. It is called
// only while a fresh flock of path is refused, when the probe it makes takes nothing (see hlrTLockHolders).
func ilrTHolders(path string) ([]int, error) {
	numbers, err := hlrTDescriptorsOf(path)
	if err != nil {
		return nil, err
	}
	var holders []int
	for _, fd := range numbers {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			continue
		}
		if hlrTFlock(dup, unix.LOCK_EX|unix.LOCK_NB) == nil {
			holders = append(holders, fd)
		}
		// Another descriptor of the same description remains, so closing this one releases nothing.
		_ = unix.Close(dup)
	}
	return holders, nil
}

// ilrTHeldHere reports whether a fresh flock of the lock file at path is refused while one of this process's
// descriptors of it holds the flock. It is quiet when the lock file does not exist or is free.
func ilrTHeldHere(path string) bool {
	if err := ilrTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		return false
	}
	holders, err := ilrTHolders(path)
	return err == nil && len(holders) > 0
}

// ilrTContendedHere reports whether this process has the lock file at path open, none of its descriptors of it holds
// the flock, and a fresh flock is refused: a call of this process has met another holder of the lock. It takes nothing
// as long as that other holder keeps the lock.
func ilrTContendedHere(path string) bool {
	numbers, err := hlrTDescriptorsOf(path)
	if err != nil || len(numbers) == 0 {
		return false
	}
	if err := ilrTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		return false
	}
	holders, err := ilrTHolders(path)
	return err == nil && len(holders) == 0
}

// ilrTReports keeps the lines the taker child reports, dropping what the test binary itself prints after the helper
// returns, such as its PASS line.
func ilrTReports(lines []string) []string {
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

// ilrTTakerCtx is the taker child's context. Every Done and Err call reports "contended" once, at the first call made
// after the installation met another holder of the lock (ilrTContendedHere); the test stops once it has fired,
// because after it the row releases the holder.
type ilrTTakerCtx struct {
	context.Context
	path      string
	report    func(string)
	mu        sync.Mutex
	contended bool
}

func (c *ilrTTakerCtx) Done() <-chan struct{} {
	c.observe()
	return c.Context.Done()
}

func (c *ilrTTakerCtx) Err() error {
	c.observe()
	return c.Context.Err()
}

func (c *ilrTTakerCtx) observe() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.contended && ilrTContendedHere(c.path) {
		c.contended = true
		c.report("contended")
	}
}

// ilrTTakerChild is the taker child. Its arguments are the home, the source image, the version, the token the row's
// images expect and the install lock's path, all paths inside its sandbox. It makes one installation through
// ilrTTakerCtx whose first sync of a staged copy reports "witness held" when this process holds the lock then, and
// reports "returned <replaced> <error>".
func ilrTTakerChild(t testing.TB, args []string) {
	if len(args) != 5 {
		t.Fatalf("%s arguments = %q", ilrTTakerHelper, args)
	}
	home, source, version, token, lockPath := args[0], args[1], args[2], args[3], args[4]
	for _, path := range []string{home, source, lockPath} {
		if err := hlrTInside(os.Getenv(hlrTSandboxKey), path); err != nil {
			t.Fatalf("%s: %v", ilrTTakerHelper, err)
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
	opts := Options{
		Paths:      sinsTResolver(map[string]string{"HOME": home}),
		Executable: source,
		Version:    version,
		Environ:    []string{sinsTTokenKey + "=" + token},
	}
	ctx, cancel := context.WithTimeout(t.Context(), ilrTTakerWait)
	defer cancel()
	takerCtx := &ilrTTakerCtx{Context: ctx, path: lockPath, report: report}
	witnessed := false
	syncFile := func(file *os.File) error {
		if !witnessed {
			witnessed = true
			if ilrTHeldHere(lockPath) {
				report("witness held")
			}
		}
		return file.Sync()
	}
	replaced, err := install(takerCtx, opts, nil, syncFile)
	report(fmt.Sprintf("returned %v %v", replaced, err))
}
