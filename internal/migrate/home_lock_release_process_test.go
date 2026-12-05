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

package migrate_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// TestGatewayFixtureHelper is this package's only dispatcher of gatewaytest helper children.
func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{elrTInheritorHelper: elrTInheritorChild, elrTTakerHelper: elrTTakerChild})
}

// elrTInheritorHelper names the child that keeps the duplicates of the home lock's descriptors it was started with.
const elrTInheritorHelper = "migration-lock-inheritor"

// elrTTakerHelper names the child that makes one migration call against a home, so that a call that would wait for
// the lock is ended by the child's runner instead of blocking the row.
const elrTTakerHelper = "migration-lock-taker"

// Modes of the taker child.
const (
	elrTModeForward  = "forward"
	elrTModeRollback = "rollback"
)

// elrTHolderLimit is the runner's limit for the inheriting child: a row that never ends its input ends it then.
const elrTHolderLimit = 28 * time.Second

// elrTTakerLimit is the runner's limit for the taker child.
const elrTTakerLimit = 10 * time.Second

var (
	errElrTOperation = errors.New("migration check failed while a child kept a duplicate of the lock")
	// errElrTStop is the check error of the taker child, which stops its migration after the witness.
	errElrTStop = errors.New("the taker stops after witnessing its lock")
)

// elrTPanicValue is what the panicking check panics with.
const elrTPanicValue = "migration check panicked while a child kept a duplicate of the lock"

// elrTBusy is the complete diagnostic of a call refused because another call holds the home lock.
const elrTBusy = "model-gateway: migration refused: migration root is busy.\n"

// elrTExit is how a release row leaves the migration.
type elrTExit int

const (
	// elrTForwardCommits: a fresh forward migration to keep-stopped commits.
	elrTForwardCommits elrTExit = iota
	// elrTCheckFails: the check of a fresh forward migration fails with errElrTOperation.
	elrTCheckFails
	// elrTCheckPanics: the check of a fresh forward migration panics with elrTPanicValue.
	elrTCheckPanics
	// elrTCheckCancels: the check cancels the call's context and returns the context's error.
	elrTCheckCancels
	// elrTRollbackCompletes: after a committed forward migration, a rollback completes.
	elrTRollbackCompletes
	// elrTRollbackObserveFails: after a committed forward migration, the rollback's observation of the gateway port,
	// its first effect under the lock, fails with errElrTOperation.
	elrTRollbackObserveFails
	// elrTRollbackObserveCancels: the same observation cancels the call's context and returns the context's error.
	elrTRollbackObserveCancels
)

// elrTPortOccupied is today's complete diagnostic of a rollback of a keep-stopped migration whose observation of the
// gateway port fails (internal/migrate/engine_unix.go, the keep-stopped branch of the rollback's stop step).
const elrTPortOccupied = "model-gateway: migration refused: gateway port is occupied.\n"

// TestMigrationHomeLockReleasedDespiteInheritedDescriptor covers the release of the migration's home lock. A child
// forked while the lock is held shares the open file description of the lock's descriptor; a release that only closes
// the descriptor leaves the flock in place for as long as that child keeps its copy, and the next migration is refused
// as busy although nobody is migrating. At the first effect the migration calls under the lock, every row duplicates
// the descriptors that hold the lock, the way a child forked at that moment inherits them. After the call has
// returned, whichever way it left, a child started through gatewaytest keeps those duplicates while the row observes:
// a fresh flock of the home must be granted at once, this process must have no descriptor of the home left, and the
// next migration, made in a process of its own, must not be refused as busy.
func TestMigrationHomeLockReleasedDespiteInheritedDescriptor(t *testing.T) {
	tests := map[string]struct {
		exit elrTExit
	}{
		// Catches a release that closes the descriptor without unlocking it first.
		"success: the home lock is free at once after a forward migration commits while a child forked under the lock keeps its duplicate": {
			exit: elrTForwardCommits,
		},
		// Catches an unlock skipped when the migration is refused under the lock.
		"error: the home lock is free at once after the check under the lock fails while a child forked under the lock keeps its duplicate": {
			exit: elrTCheckFails,
		},
		// Catches an unlock that only an orderly return reaches; the panic itself must pass through unchanged.
		"error: the home lock is free at once after the check under the lock panics while a child forked under the lock keeps its duplicate": {
			exit: elrTCheckPanics,
		},
		// Catches an unlock skipped when the migration ends on its cancelled context.
		"error: the home lock is free at once after the migration ends on its cancelled context while a child forked under the lock keeps its duplicate": {
			exit: elrTCheckCancels,
		},
		// Catches an unlock that only the forward migration reaches.
		"success: the home lock is free at once after a rollback completes while a child forked under the lock keeps its duplicate": {
			exit: elrTRollbackCompletes,
		},
		// Catches an unlock that a rollback skips when it is refused under the lock.
		"error: the home lock is free at once after the rollback's first effect under the lock fails while a child forked under the lock keeps its duplicate": {
			exit: elrTRollbackObserveFails,
		},
		// Catches an unlock that a rollback skips when it ends on its cancelled context.
		"error: the home lock is free at once after the rollback ends on its cancelled context while a child forked under the lock keeps its duplicate": {
			exit: elrTRollbackObserveCancels,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := engTNewFixture(t, "keep-stopped")
			home := f.opts.Home
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			rollback := tt.exit == elrTRollbackCompletes || tt.exit == elrTRollbackObserveFails || tt.exit == elrTRollbackObserveCancels
			if rollback {
				var out, errOut bytes.Buffer
				if code := migrate.Forward(t.Context(), f.opts, f.effects(), &out, &errOut); code != 0 {
					t.Fatalf("fixture: Forward() before the rollback = %d (stdout %q, stderr %q); want 0", code, out.String(), errOut.String())
				}
			}

			fx := f.effects()
			switch tt.exit {
			case elrTCheckFails:
				fx.Check = func(context.Context, migrate.Options, string) (migrate.Snapshot, error) {
					return migrate.Snapshot{}, errElrTOperation
				}
			case elrTCheckPanics:
				fx.Check = func(context.Context, migrate.Options, string) (migrate.Snapshot, error) {
					panic(elrTPanicValue)
				}
			case elrTCheckCancels:
				fx.Check = func(ctx context.Context, _ migrate.Options, _ string) (migrate.Snapshot, error) {
					cancel()
					return migrate.Snapshot{}, ctx.Err()
				}
			case elrTRollbackObserveFails:
				fx.Observe = func(context.Context, string, string) (string, procinfo.Record, error) {
					return "", procinfo.Record{}, errElrTOperation
				}
			case elrTRollbackObserveCancels:
				fx.Observe = func(ctx context.Context, _, _ string) (string, procinfo.Record, error) {
					cancel()
					return "", procinfo.Record{}, ctx.Err()
				}
			}
			var dups []*os.File
			defer func() { elrTCloseAll(dups) }()
			fx = elrTAtFirstEffect(fx, func() { dups = elrTDuplicateHolders(t, home) })

			var out, errOut bytes.Buffer
			code := -1
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				if rollback {
					code = migrate.Rollback(ctx, f.opts, fx, &out, &errOut)
				} else {
					code = migrate.Forward(ctx, f.opts, fx, &out, &errOut)
				}
			}()
			if dups == nil {
				t.Fatalf("UNDETERMINED: the migration called no effect under the lock (code=%d, stdout=%q, stderr=%q, panic=%v); the release is unobserved", code, out.String(), errOut.String(), panicked)
			}

			if tt.exit != elrTCheckPanics && panicked != nil {
				t.Errorf("the migration panicked with %v; want it to return", panicked)
			}
			type outcome struct {
				Code           int
				Stdout, Stderr string
			}
			got := outcome{Code: code, Stdout: out.String(), Stderr: errOut.String()}
			var want outcome
			switch tt.exit {
			case elrTForwardCommits:
				want = outcome{Code: 0, Stdout: "migration committed: keep-stopped\n"}
			case elrTCheckFails:
				want = outcome{Code: 1, Stderr: "model-gateway: migration refused: " + errElrTOperation.Error() + ".\n"}
			case elrTCheckPanics:
				want = outcome{Code: -1}
				if panicked != any(elrTPanicValue) {
					t.Errorf("Forward() panicked with %v; want the check's panic %q passed on", panicked, elrTPanicValue)
				}
			case elrTCheckCancels:
				want = outcome{Code: 1, Stderr: "model-gateway: migration refused: " + context.Canceled.Error() + ".\n"}
			case elrTRollbackCompletes:
				want = outcome{Code: 0, Stdout: engTWantRollbackStdout("migration rolled back; no gateway was started.", f.opts.ProjectDir, f.oldCLI)}
			case elrTRollbackObserveFails, elrTRollbackObserveCancels:
				want = outcome{Code: 1, Stderr: elrTPortOccupied}
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("the migration's outcome (-want +got):\n%s", diff)
			}

			// The call has returned; from here a child keeps the duplicates until it is joined below.
			child := elrTHandOver(t, f.root, home, dups)
			dups = nil
			if err := elrTProbe(home); err != nil {
				t.Errorf("fresh flock of the home after the migration returned, while a child forked under the lock keeps a duplicate of its descriptor = %v; want it granted at once", err)
			}
			elrTNoDescriptors(t, home)
			switch tt.exit {
			case elrTRollbackObserveFails, elrTRollbackObserveCancels:
				// The interrupted rollback is taken up again by the next rollback, which must not be refused as busy and
				// must reach an effect under a lock it holds itself.
				elrTTakeNotBusy(t, f, elrTModeRollback)
			case elrTForwardCommits:
				// A committed migration to the same end state is reported again without any effect.
				elrTTake(t, f, elrTModeForward, []string{"code 0", "stdout " + strconv.Quote("migration committed: keep-stopped\n"), "stderr " + strconv.Quote("")})
			default:
				elrTTake(t, f, elrTModeForward, []string{"check ran", "witness refused", "code 1", "stdout " + strconv.Quote(""), "stderr " + strconv.Quote("model-gateway: migration refused: "+errElrTStop.Error()+".\n")})
			}
			child.check(t)
		})
	}
}

// TestMigrationHomeLockRefusesLiveHolder covers the refusal that the release must keep. While a child started through
// gatewaytest really holds the home lock, a migration made in a process of its own is refused as busy at once, calls
// no effect and changes nothing; the holder still excludes a fresh flock afterwards. Once the holder has gone, the
// next migration runs its check under a held lock. Every migration call runs in a taker child whose runner ends and
// reaps it at its limit, so that a call that waits instead of refusing fails the row instead of blocking it.
func TestMigrationHomeLockRefusesLiveHolder(t *testing.T) {
	tests := map[string]struct {
		mode string
	}{
		// Catches a forward migration that waits for the holder, or runs or changes anything while it holds the lock.
		"error: a forward migration is refused as busy at once and changes nothing while another process holds the home lock": {
			mode: elrTModeForward,
		},
		// Catches the same for a rollback.
		"error: a rollback is refused as busy at once and changes nothing while another process holds the home lock": {
			mode: elrTModeRollback,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := engTNewFixture(t, "keep-stopped")
			home := f.opts.Home
			holder := elrTHold(t, f.root, home)
			before := elrTInventory(t, f)

			elrTTake(t, f, tt.mode, []string{"code 1", "stdout " + strconv.Quote(""), "stderr " + strconv.Quote(elrTBusy)})
			if err := elrTProbe(home); !errors.Is(err, unix.EWOULDBLOCK) {
				t.Errorf("fresh flock of the home after the refusal, while the holder has not left = %v; want it refused", err)
			}
			if diff := gocmp.Diff(before, elrTInventory(t, f)); diff != "" {
				t.Errorf("a migration refused while another process held the home lock changed the fixture (-before +after):\n%s", diff)
			}

			holder.check(t)
			if err := elrTProbe(home); err != nil {
				t.Errorf("fresh flock of the home after the holder left = %v; want it granted", err)
			}
			elrTTake(t, f, elrTModeForward, []string{"check ran", "witness refused", "code 1", "stdout " + strconv.Quote(""), "stderr " + strconv.Quote("model-gateway: migration refused: "+errElrTStop.Error()+".\n")})
		})
	}
}

// elrTInventory records every entry of the fixture's home and work trees.
func elrTInventory(t *testing.T, f *engTFixture) map[string]map[string]engTEntry {
	t.Helper()
	return map[string]map[string]engTEntry{
		"home": engTTree(t, f.opts.Home),
		"work": engTTree(t, filepath.Dir(f.opts.ProjectDir)),
	}
}

// elrTAtFirstEffect returns fx with every effect first calling capture, once, before it does its own work.
func elrTAtFirstEffect(fx migrate.Effects, capture func()) migrate.Effects {
	done := false
	once := func() {
		if !done {
			done = true
			capture()
		}
	}
	check, hookImage, restoreHooks, install, start, observe, stop := fx.Check, fx.HookImage, fx.RestoreHooks, fx.Install, fx.Start, fx.Observe, fx.Stop
	return migrate.Effects{
		Check: func(ctx context.Context, o migrate.Options, generation string) (migrate.Snapshot, error) {
			once()
			return check(ctx, o, generation)
		},
		HookImage: func(path string, data []byte) ([]byte, error) {
			once()
			return hookImage(path, data)
		},
		RestoreHooks: func(path string, cur, before, after []byte) ([]byte, bool, error) {
			once()
			return restoreHooks(path, cur, before, after)
		},
		Install: func(ctx context.Context, src, dst, journalDir string) error {
			once()
			return install(ctx, src, dst, journalDir)
		},
		Start: func(ctx context.Context, generation, journalDir string) error {
			once()
			return start(ctx, generation, journalDir)
		},
		Observe: func(ctx context.Context, generation, journalDir string) (string, procinfo.Record, error) {
			once()
			return observe(ctx, generation, journalDir)
		},
		Stop: func(ctx context.Context, expected procinfo.Record) error {
			once()
			return stop(ctx, expected)
		},
	}
}

// elrTProbe tries a nonblocking exclusive flock of the directory dir on a fresh descriptor, as the next migration
// would. A flock it is granted is unlocked before the descriptor is closed.
func elrTProbe(dir string) error {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := elrTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return elrTFlock(fd, unix.LOCK_UN)
}

// elrTFlock calls flock, repeating the call only while it is interrupted.
func elrTFlock(fd, how int) error {
	for {
		if err := unix.Flock(fd, how); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// elrTDescriptorsOf returns the numbers of this process's descriptors that refer to the file at path.
func elrTDescriptorsOf(path string) ([]int, error) {
	var want unix.Stat_t
	if err := unix.Stat(path, &want); err != nil {
		return nil, err
	}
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
		// The listing's own descriptor is closed by now and fails here, as does any other number closed meanwhile.
		var st unix.Stat_t
		if unix.Fstat(fd, &st) == nil && st.Dev == want.Dev && st.Ino == want.Ino {
			numbers = append(numbers, fd)
		}
	}
	return numbers, nil
}

// elrTLockHolders returns the numbers of this process's descriptors that refer to path and hold its flock. It is
// called only while a fresh flock of path is refused: a duplicate of the holder's open file description is then
// granted the flock that description already holds, without waiting and without any change, and a duplicate of any
// other description is refused, so the probe takes nothing.
func elrTLockHolders(t *testing.T, path string) []int {
	t.Helper()
	numbers, err := elrTDescriptorsOf(path)
	if err != nil {
		t.Fatalf("fixture: list this process's descriptors of %s: %v", path, err)
	}
	var holders []int
	for _, fd := range numbers {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			continue
		}
		if elrTFlock(dup, unix.LOCK_EX|unix.LOCK_NB) == nil {
			holders = append(holders, fd)
		}
		// Another descriptor of the same description remains, so closing this one releases nothing.
		_ = unix.Close(dup)
	}
	return holders
}

// elrTDuplicateHolders returns a duplicate of every descriptor of this process that holds the flock of the directory
// dir: what a child forked at this moment inherits of the lock. It requires the lock to be held.
func elrTDuplicateHolders(t *testing.T, dir string) []*os.File {
	t.Helper()
	if err := elrTProbe(dir); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of %s where the home lock should be held = %v; want it refused", dir, err)
	}
	var dups []*os.File
	for _, fd := range elrTLockHolders(t, dir) {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			elrTCloseAll(dups)
			t.Fatalf("fixture: duplicate descriptor %d: %v", fd, err)
		}
		dups = append(dups, os.NewFile(uintptr(dup), fmt.Sprintf("duplicate of descriptor %d", fd)))
	}
	if len(dups) == 0 {
		t.Fatalf("UNDETERMINED: no descriptor of this process holds the flock of %s while it is held", dir)
	}
	return dups
}

// elrTCloseAll closes every file of files.
func elrTCloseAll(files []*os.File) {
	for _, file := range files {
		_ = file.Close()
	}
}

// elrTNoDescriptors requires this process to have no descriptor of the home left.
func elrTNoDescriptors(t *testing.T, home string) {
	t.Helper()
	left, err := elrTDescriptorsOf(home)
	if err != nil {
		t.Fatalf("fixture: list this process's descriptors of the home: %v", err)
	}
	if len(left) != 0 {
		t.Errorf("this process still has descriptors %v of the home after the migration returned; want the lock's descriptor closed", left)
	}
}

// elrTChild is a helper child started through gatewaytest whose input the row ends and whose output lines it reads.
type elrTChild struct {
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
}

// elrTStart starts the helper with its scratch directory in sandbox, with args, the extra descriptors after the
// fixture's working directory and the runner's limit, at which the runner kills and reaps the child, and registers
// its join as a cleanup at once.
func elrTStart(t *testing.T, sandbox, helper string, extra []*os.File, limit time.Duration, args ...string) *elrTChild {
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
	c := &elrTChild{cmd: cmd, input: input, feed: feed, recv: recv, scanner: bufio.NewScanner(recv), done: make(chan error, 1)}
	cmd.Stdin, cmd.Stdout, cmd.Stderr, cmd.ExtraFiles = input, out, &c.stderr, extra
	go func() {
		err := env.RunFixtureWithin(cmd, limit)
		_ = out.Close()
		c.done <- err
	}()
	t.Cleanup(func() { _ = c.join() })
	return c
}

// await reads output lines until "holding <pid> <count>" arrives for the started process and reports whether it came.
// A child that never sends it ends at its runner's limit, which ends the output.
func (c *elrTChild) await(count int) bool {
	for c.scanner.Scan() {
		line := c.scanner.Text()
		c.lines = append(c.lines, line)
		// The output arrives only after the runner started the child, so its process is known by now.
		if c.cmd.Process != nil && line == fmt.Sprintf("holding %d %d", c.cmd.Process.Pid, count) {
			return true
		}
	}
	return false
}

// join ends the child's input, reads the rest of its output and waits for its runner. Later calls return the result
// of the first.
func (c *elrTChild) join() error {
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

// elrTReports keeps the lines a helper of these rows reports, dropping what the test binary itself prints after the
// helper returns, such as its PASS line.
func elrTReports(lines []string) []string {
	var reports []string
	for _, line := range lines {
		for _, prefix := range []string{"holding ", "kept ", "inherited ", "check ran", "witness ", "called ", "code ", "stdout ", "stderr "} {
			if strings.HasPrefix(line, prefix) {
				reports = append(reports, line)
				break
			}
		}
	}
	return reports
}

// elrTInheritor is a child that keeps duplicates of the lock's descriptors.
type elrTInheritor struct {
	*elrTChild
	count int
}

// elrTHandOver starts the inheriting child with dups, waits until it reports holding all of them and then closes
// this process's own copies, so that from then on the child alone keeps them.
func elrTHandOver(t *testing.T, sandbox, path string, dups []*os.File) *elrTInheritor {
	t.Helper()
	defer elrTCloseAll(dups)
	c := elrTStart(t, sandbox, elrTInheritorHelper, dups, elrTHolderLimit, path, strconv.Itoa(len(dups)))
	if !c.await(len(dups)) {
		err := c.join()
		t.Fatalf("UNDETERMINED: the child did not report holding %d duplicates of %s (lines=%q, run=%v, stderr=%s)", len(dups), path, c.lines, err, c.stderr.String())
	}
	return &elrTInheritor{elrTChild: c, count: len(dups)}
}

// check joins the child and requires it to have kept every duplicate until its input ended.
func (in *elrTInheritor) check(t *testing.T) {
	t.Helper()
	pid := in.cmd.Process.Pid
	err := in.join()
	want := []string{fmt.Sprintf("holding %d %d", pid, in.count), fmt.Sprintf("kept %d", in.count)}
	if diff := gocmp.Diff(want, elrTReports(in.lines)); diff != "" || err != nil {
		t.Errorf("UNDETERMINED: the child did not keep its duplicates until the row ended its input (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, in.lines, err, in.stderr.String())
	}
}

// elrTHold makes a child started through gatewaytest the live holder of the home lock: this process takes the flock
// of the home on a fresh descriptor, hands the descriptor to the child and closes its own copy.
func elrTHold(t *testing.T, sandbox, home string) *elrTInheritor {
	t.Helper()
	fd, err := unix.Open(home, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("fixture: open the home %s: %v", home, err)
	}
	lock := os.NewFile(uintptr(fd), home)
	if err := elrTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		t.Fatalf("fixture: lock the home %s: %v", home, err)
	}
	holder := elrTHandOver(t, sandbox, home, []*os.File{lock})
	if err := elrTProbe(home); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of the home while the child holds it = %v; want it refused", err)
	}
	return holder
}

// elrTTake makes one migration call of mode against the fixture in a taker child and compares its reports with want.
func elrTTake(t *testing.T, f *engTFixture, mode string, want []string) {
	t.Helper()
	taker := elrTStart(t, f.root, elrTTakerHelper, nil, elrTTakerLimit, mode, f.opts.Home, f.opts.ProjectDir)
	runErr := taker.join()
	if diff := gocmp.Diff(want, elrTReports(taker.lines)); diff != "" || runErr != nil {
		t.Errorf("the %s migration made in a process of its own (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", mode, diff, taker.lines, runErr, taker.stderr.String())
	}
}

// elrTTakeNotBusy makes one migration call of mode against the fixture in a taker child and requires it to report a
// witness made inside an effect under a lock it holds itself and no busy refusal. It pins nothing else of the outcome.
func elrTTakeNotBusy(t *testing.T, f *engTFixture, mode string) {
	t.Helper()
	taker := elrTStart(t, f.root, elrTTakerHelper, nil, elrTTakerLimit, mode, f.opts.Home, f.opts.ProjectDir)
	runErr := taker.join()
	reports := elrTReports(taker.lines)
	if !slices.Contains(reports, "witness refused") || slices.Contains(reports, "stderr "+strconv.Quote(elrTBusy)) || runErr != nil {
		t.Errorf("the %s migration made in a process of its own reported %q; want a witness refused under its own lock and no busy refusal\nall lines: %q\nrun: %v\nstderr: %s", mode, reports, taker.lines, runErr, taker.stderr.String())
	}
}

// elrTInheritorChild is the inheriting child. Its arguments are a path and a count. It finds the descriptors it was
// started with that refer to the path and, only if there are count of them, reports "holding <pid> <count>" and reads
// its input until it ends. It then reports "kept <count>" if the same descriptors still refer to the path, and closes
// them. It takes no lock and starts no process.
func elrTInheritorChild(t testing.TB, args []string) {
	if len(args) != 2 {
		t.Fatalf("%s arguments = %q", elrTInheritorHelper, args)
	}
	count, err := strconv.Atoi(args[1])
	if err != nil {
		t.Fatal(err)
	}
	held, err := elrTDescriptorsOf(args[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(held) != count {
		if _, err := fmt.Fprintf(os.Stdout, "inherited %d descriptors of %s; want %d\n", len(held), args[0], count); err != nil {
			t.Fatal(err)
		}
		return
	}
	if _, err := fmt.Fprintf(os.Stdout, "holding %d %d\n", os.Getpid(), count); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
	still, err := elrTDescriptorsOf(args[0])
	if err != nil {
		t.Fatal(err)
	}
	if slices.Equal(still, held) {
		if _, err := fmt.Fprintf(os.Stdout, "kept %d\n", count); err != nil {
			t.Fatal(err)
		}
	}
	for _, fd := range held {
		_ = unix.Close(fd)
	}
}

// elrTTakerChild is the taker child. Its arguments are a mode, the home and the project directory, all inside its
// sandbox. It makes one Forward to keep-stopped or one Rollback of that home. The check reports "check ran" and
// "witness <result>" of a fresh flock of the home, which the call's own lock must refuse, and fails with errElrTStop;
// the observation reports "called observe" and the same witness and fails; every other effect reports "called <name>"
// and fails. After the call it reports "code <exit code>" and its stdout and stderr, quoted.
func elrTTakerChild(t testing.TB, args []string) {
	if len(args) != 3 {
		t.Fatalf("%s arguments = %q", elrTTakerHelper, args)
	}
	mode, home, project := args[0], args[1], args[2]
	sandbox := os.Getenv("MODEL_GATEWAY_TEST_SANDBOX")
	for _, path := range []string{home, project} {
		if rel, err := filepath.Rel(sandbox, path); !filepath.IsAbs(sandbox) || !filepath.IsAbs(path) || filepath.Clean(path) != path || err != nil || !filepath.IsLocal(rel) {
			t.Fatalf("%s: path %q lies outside the sandbox %q", elrTTakerHelper, path, sandbox)
		}
	}
	report := func(line string) {
		if _, err := fmt.Fprintln(os.Stdout, line); err != nil {
			t.Fatal(err)
		}
	}
	refuse := func(name string) error {
		report("called " + name)
		return fmt.Errorf("the taker does not %s", name)
	}
	witness := func() {
		switch err := elrTProbe(home); {
		case errors.Is(err, unix.EWOULDBLOCK):
			report("witness refused")
		case err == nil:
			report("witness granted")
		default:
			report("witness " + err.Error())
		}
	}
	fx := migrate.Effects{
		Check: func(context.Context, migrate.Options, string) (migrate.Snapshot, error) {
			report("check ran")
			witness()
			return migrate.Snapshot{}, errElrTStop
		},
		HookImage:    func(string, []byte) ([]byte, error) { return nil, refuse("edit hooks") },
		RestoreHooks: func(string, []byte, []byte, []byte) ([]byte, bool, error) { return nil, false, refuse("restore hooks") },
		Install:      func(context.Context, string, string, string) error { return refuse("install") },
		Start:        func(context.Context, string, string) error { return refuse("start") },
		Observe: func(context.Context, string, string) (string, procinfo.Record, error) {
			err := refuse("observe")
			witness()
			return "", procinfo.Record{}, err
		},
		Stop: func(context.Context, procinfo.Record) error { return refuse("stop") },
	}
	opts := migrate.Options{
		Home:       home,
		ProjectDir: project,
		StateDir:   filepath.Join(home, ".claude", "model-gateway"),
		Version:    "0.57.0",
		EndState:   "keep-stopped",
	}
	var out, errOut bytes.Buffer
	var code int
	switch mode {
	case elrTModeForward:
		code = migrate.Forward(t.Context(), opts, fx, &out, &errOut)
	case elrTModeRollback:
		code = migrate.Rollback(t.Context(), opts, fx, &out, &errOut)
	default:
		t.Fatalf("%s mode = %q", elrTTakerHelper, mode)
	}
	report(fmt.Sprintf("code %d", code))
	report("stdout " + strconv.Quote(out.String()))
	report("stderr " + strconv.Quote(errOut.String()))
}
