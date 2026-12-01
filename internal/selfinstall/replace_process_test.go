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
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

func TestInstallBackupCollision(t *testing.T) {
	tests := map[string]struct {
		prior sinsTImageSpec
		// existing entries of the publication directory: a key ending in / is a directory, "-> target" a symbolic
		// link, "=stable" a second name for the installed inode, anything else a regular file.
		existing []string
		backup   string
	}{
		// Catches an installer that overwrites an occupied backup name.
		"success: first free counter after a regular file": {
			prior: sinsTRelease("A", "1.0.0"), existing: []string{"model-gateway.old-1.0.0-1"}, backup: "model-gateway.old-1.0.0-2",
		},
		// Catches an installer that tests occupancy by following a link.
		"success: dangling symbolic link occupies its counter": {
			prior: sinsTRelease("A", "1.0.0"), existing: []string{"model-gateway.old-1.0.0-1", "model-gateway.old-1.0.0-2 -> absent-target"}, backup: "model-gateway.old-1.0.0-3",
		},
		// Catches an installer that counts from the highest existing counter.
		"success: gap is filled": {
			prior: sinsTRelease("A", "1.0.0"), existing: []string{"model-gateway.old-1.0.0-1/", "model-gateway.old-1.0.0-3"}, backup: "model-gateway.old-1.0.0-2",
		},
		// Catches an installer that starts at zero or treats a padded counter as occupying its value.
		"success: noncanonical counters do not occupy": {
			prior: sinsTRelease("A", "1.0.0"), existing: []string{"model-gateway.old-1.0.0-0", "model-gateway.old-1.0.0-01"}, backup: "model-gateway.old-1.0.0-1",
		},
		// Catches an installer that counts backups of every release rather than of the prior's own.
		"success: another release's backups do not occupy": {
			prior: sinsTRelease("A", "1.0.0"), existing: []string{"model-gateway.old-0.9.0-1", "model-gateway.old-2.0.0-1"}, backup: "model-gateway.old-1.0.0-1",
		},
		// Catches an installer that names the backup after the new release, or drops prerelease or metadata.
		"success: backup named by the prior's own release": {
			prior: sinsTRelease("A", "1.0.0-rc.1+build.7"), backup: "model-gateway.old-1.0.0-rc.1+build.7-1",
		},
		// Catches an installer that unlinks a backup because it still names the installed image.
		"success: backup that names the installed inode is kept": {
			prior: sinsTRelease("A", "1.0.0"), existing: []string{"model-gateway.old-1.0.0-1=stable"}, backup: "model-gateway.old-1.0.0-2",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			prior := f.placeStable(tt.prior)
			var wantBackups []string
			for _, entry := range tt.existing {
				switch {
				case strings.HasSuffix(entry, "/"):
					sinsTMkdir(t, filepath.Join(f.bin, entry), 0o700)
				case strings.Contains(entry, " -> "):
					name, target, _ := strings.Cut(entry, " -> ")
					if err := os.Symlink(target, filepath.Join(f.bin, name)); err != nil {
						t.Fatal(err)
					}
				case strings.HasSuffix(entry, "=stable"):
					if err := os.Link(f.stable, filepath.Join(f.bin, strings.TrimSuffix(entry, "=stable"))); err != nil {
						t.Fatal(err)
					}
				default:
					sinsTWrite(t, filepath.Join(f.bin, entry), []byte("occupied "+entry+"\n"), 0o600)
				}
				if name := strings.TrimSuffix(strings.TrimSuffix(strings.Fields(entry)[0], "/"), "=stable"); strings.HasPrefix(name, "model-gateway.old-") {
					wantBackups = append(wantBackups, name)
				}
			}
			wantBackups = append(wantBackups, tt.backup)
			slices.Sort(wantBackups)
			before := sinsTTree(t, f.bin)
			source := f.image("model-gateway", sinsTRelease("B", "2.0.0"))

			replaced, err := sinsTInstallCall(t, t.Context(), f.options(source, "2.0.0"))
			if !replaced || err != nil {
				t.Fatalf("Install() = %v, %v; want true, nil (runs %q)", replaced, err, f.entries())
			}
			if got := f.stableDigest(); got != sinsTDigest(f.imageBytes(sinsTRelease("B", "2.0.0"))) {
				t.Errorf("stable digest = %q; want the new image", got)
			}
			if got := sinsTStat(t, filepath.Join(f.bin, tt.backup)); !sinsTSameInode(got, prior) {
				t.Errorf("backup %s = %+v; want the prior inode %+v", tt.backup, got, prior)
			}
			if diff := gocmp.Diff(wantBackups, f.backups()); diff != "" {
				t.Errorf("backups (-want +got):\n%s", diff)
			}
			after := sinsTTree(t, f.bin)
			for _, entry := range tt.existing {
				name := strings.TrimSuffix(strings.TrimSuffix(strings.Fields(entry)[0], "/"), "=stable")
				if diff := gocmp.Diff(before[name], after[name], cmpopts.IgnoreFields(sinsTEntry{}, "Links")); diff != "" {
					t.Errorf("existing entry %s changed (-before +after):\n%s", name, diff)
				}
			}
		})
	}
}

// sinsTHold runs install for f and stops it at the before-link barrier until release is closed. result delivers the
// installation's error once and is then closed.
func sinsTHold(t *testing.T, f *sinsTFixture, opts Options, release <-chan struct{}) (entered <-chan struct{}, result <-chan error) {
	t.Helper()
	enteredC, resultC := make(chan struct{}), make(chan error, 1)
	go func() {
		transition := func(point string) error {
			if point == "before-link" {
				close(enteredC)
				<-release
			}
			return nil
		}
		replaced, err := sinsTTransactionCall(t, t.Context(), opts, transition, (*os.File).Sync)
		if err == nil && !replaced {
			err = errors.New("the held installation replaced nothing")
		}
		// Closing after the one result lets every later receive, such as the cleanup's, return at once.
		resultC <- err
		close(resultC)
	}()
	return enteredC, resultC
}

func TestInstallConcurrentRoots(t *testing.T) {
	a, b, c := sinsTRelease("A", "1.0.0"), sinsTRelease("B", "2.0.0"), sinsTRelease("C", "3.0.0")
	tests := map[string]struct {
		// otherHome runs the contender in a second home rather than the holder's.
		otherHome bool
		// env is added to the contender's environment; {root} is the fixture root.
		env map[string]string
		// wait is the contender's context deadline.
		wait time.Duration
	}{
		// Catches a lock kept in the state root or the Claude configuration directory instead of the gateway home.
		"success: same gateway home with other state and configuration roots waits": {
			env:  map[string]string{"MODEL_GATEWAY_STATE_DIR": "{root}/state-2", "CLAUDE_CONFIG_DIR": "{root}/config-2"},
			wait: 1500 * time.Millisecond,
		},
		// Catches a lock shared by every home, such as one in a temporary directory or a process-wide mutex.
		"success: another gateway home does not wait": {
			otherHome: true, wait: 20 * time.Second,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := sinsTNewFixture(t)
			f.placeStable(a)
			holderOpts := f.options(f.image("holder", b), "2.0.0")
			release := make(chan struct{})
			released := false
			entered, result := sinsTHold(t, f, holderOpts, release)
			defer func() {
				if !released {
					close(release)
				}
				<-result
			}()
			select {
			case <-entered:
			case err := <-result:
				t.Fatalf("the holder never reached its barrier: %v", err)
			case <-time.After(15 * time.Second):
				select {
				case <-entered:
				default:
					t.Fatal("the holder did not reach its barrier within 15s")
				}
			}
			lockPath := filepath.Join(f.bin, ".model-gateway-install.lock")
			lock := sinsTStat(t, lockPath)
			// The holder's exclusion is a kernel lock on the lock file itself, not an in-process mutex or an inert
			// file: a fresh descriptor cannot take it while the holder sits at its barrier.
			for how, label := range map[int]string{syscall.LOCK_EX: "exclusive", syscall.LOCK_SH: "shared"} {
				if err := sinsTTryLock(t, lockPath, how); !errors.Is(err, syscall.EWOULDBLOCK) {
					t.Errorf("nonblocking %s flock while the holder is at its barrier = %v; want EWOULDBLOCK", label, err)
				}
			}

			contender := sinsTNewFixture(t)
			if !tt.otherHome {
				contender = f
			} else {
				contender.placeStable(a)
			}
			env := map[string]string{"HOME": contender.home}
			for key, value := range tt.env {
				env[key] = strings.ReplaceAll(value, "{root}", f.root)
			}
			opts := contender.options(contender.image("contender", c), "3.0.0")
			opts.Paths = sinsTResolver(env)

			// The contender runs beside a watchdog, so that an installer whose lock wait ignores its context fails
			// this row instead of blocking it: the watchdog releases the holder and the contender can then finish.
			ctx, cancel := context.WithTimeout(t.Context(), tt.wait)
			var replaced bool
			var err, expired error
			contended := make(chan struct{})
			go func() {
				defer close(contended)
				replaced, err = sinsTInstallCall(t, ctx, opts)
				// Sampled the moment Install returns: only the deadline itself may have ended the wait.
				expired = ctx.Err()
			}()
			select {
			case <-contended:
			case <-time.After(10 * time.Second):
				select {
				case <-contended:
				default:
					t.Errorf("Install() did not return within 10s while the holder was held")
					close(release)
					released = true
					<-contended
				}
			}
			cancel()
			if tt.otherHome {
				if !replaced || err != nil {
					t.Errorf("Install() in another home while the first is held = %v, %v; want true, nil", replaced, err)
				}
			} else {
				if replaced || err == nil {
					t.Errorf("Install() while the same gateway home is held = %v, %v; want false and an error", replaced, err)
				}
				if !errors.Is(expired, context.DeadlineExceeded) {
					t.Errorf("Install() returned before its context expired (context error %v); want it to wait for the lock", expired)
				}
				if got := f.stableDigest(); got != sinsTDigest(f.imageBytes(a)) {
					t.Errorf("stable entry changed while the holder still held the lock")
				}
			}

			if !released {
				close(release)
				released = true
			}
			if err := <-result; err != nil {
				t.Fatalf("held installation: %v", err)
			}
			if got := f.stableDigest(); got != sinsTDigest(f.imageBytes(b)) {
				t.Errorf("stable digest after the holder finished = %q; want the holder's image", got)
			}
			if !tt.otherHome {
				replaced, err := sinsTInstallCall(t, t.Context(), opts)
				if !replaced || err != nil {
					t.Fatalf("Install() after the holder finished = %v, %v; want true, nil", replaced, err)
				}
				if diff := gocmp.Diff([]string{"model-gateway.old-1.0.0-1", "model-gateway.old-2.0.0-1"}, f.backups()); diff != "" {
					t.Errorf("backups after both installations (-want +got):\n%s", diff)
				}
			}
			// Once every holder has returned, the kernel lock is free again.
			if err := sinsTTryLock(t, lockPath, syscall.LOCK_EX); err != nil {
				t.Errorf("nonblocking exclusive flock after the installations = %v; want it free", err)
			}
			// The lock file is permanent: never unlinked, so both installations used one inode.
			if got := sinsTStat(t, filepath.Join(f.bin, ".model-gateway-install.lock")); !sinsTSameInode(got, lock) || got.Mode != 0o600 {
				t.Errorf("lock entry = %+v; want the same regular 0600 inode %+v", got, lock)
			}
		})
	}
}

// sinsTTryLock tries a nonblocking flock of kind how on a fresh descriptor of path; closing the descriptor
// releases it at once.
func sinsTTryLock(t *testing.T, path string, how int) error {
	t.Helper()
	fd, err := syscall.Open(path, syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = syscall.Close(fd) }()
	return syscall.Flock(fd, how|syscall.LOCK_NB)
}

// sinsTInterrupt runs the transaction in a child process and kills it once it reports reaching barrier.
func sinsTInterrupt(t *testing.T, f *sinsTFixture, source, version, barrier string) {
	t.Helper()
	f.ctrl.SetAllowHelperGrandchildren(true)
	// The sentinel is ambient in the child, so that an installer there which merges its environment is caught.
	env := gatewaytest.NewEnv(f.root, nil, map[string]string{sinsTAmbient: "set"}, nil)
	cmd, err := env.HelperCommand(t, "interrupted-install", f.home, source, version, barrier, f.token)
	if err != nil {
		t.Fatal(err)
	}
	recv, out := io.Pipe()
	var stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = out, &stderr
	done := make(chan error, 1)
	go func() {
		err := env.RunFixtureWithin(cmd, 28*time.Second)
		_ = out.Close()
		done <- err
	}()
	var lines []string
	killed := false
	scanner := bufio.NewScanner(recv)
	for scanner.Scan() {
		line := scanner.Text()
		lines = append(lines, line)
		if strings.HasPrefix(line, "reached "+barrier+" ") && !killed {
			// The child waits at the barrier; this test, not the child, ends it.
			if err := cmd.Process.Kill(); err != nil {
				t.Errorf("kill the interrupted installation: %v", err)
			}
			killed = true
		}
	}
	_ = recv.Close()
	runErr := <-done
	if !killed {
		t.Fatalf("the child never reached %s: %v\nstdout: %q\nstderr: %s", barrier, runErr, lines, stderr.String())
	}
	exit, ok := errors.AsType[*exec.ExitError](runErr)
	if !ok {
		t.Fatalf("the interrupted installation was not killed: %v", runErr)
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("the interrupted installation ended with %v; want SIGKILL", exit)
	}
}

func TestInstallSurvivesInterruption(t *testing.T) {
	a, b := sinsTRelease("A", "1.0.0"), sinsTRelease("B", "2.0.0")
	t.Run("kill", func(t *testing.T) {
		tests := map[string]struct {
			barrier string
			// newStable says whether the stable entry holds the new image after the kill.
			newStable bool
			killed    []string
			// repeat is the result of installing the same image again, and backups what is left after it.
			repeat  bool
			backups []string
		}{
			// Catches an installer that unlinks or renames the stable entry before it links the backup.
			"success: killed before the link": {
				barrier: "before-link", repeat: true,
				backups: []string{"model-gateway.old-1.0.0-1"},
			},
			// Catches an installer that does not keep the prior image recoverable between link and rename, or whose
			// repeat overwrites or rolls back the left-over backup.
			"success: killed after the link and its sync": {
				barrier: "after-link-sync", killed: []string{"model-gateway.old-1.0.0-1"}, repeat: true,
				backups: []string{"model-gateway.old-1.0.0-1", "model-gateway.old-1.0.0-2"},
			},
			// Catches a repeat that trusts staging names or rolls back instead of checking the installed bytes.
			"success: killed immediately after the rename": {
				barrier: "after-rename", newStable: true, killed: []string{"model-gateway.old-1.0.0-1"},
				backups: []string{"model-gateway.old-1.0.0-1"},
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				f := sinsTNewFixture(t)
				prior := f.placeStable(a)
				source := f.image("model-gateway", b)
				sinsTInterrupt(t, f, source, "2.0.0", tt.barrier)

				want := sinsTDigest(f.imageBytes(a))
				if tt.newStable {
					want = sinsTDigest(f.imageBytes(b))
				}
				if got := f.stableDigest(); got != want {
					t.Errorf("stable digest after the kill = %q; want %q", got, want)
				}
				if !tt.newStable && !sinsTSameInode(sinsTStat(t, f.stable), prior) {
					t.Errorf("stable inode changed before the rename")
				}
				if diff := gocmp.Diff(tt.killed, f.backups()); diff != "" {
					t.Errorf("backups after the kill (-want +got):\n%s", diff)
				}

				replaced, err := sinsTInstallCall(t, t.Context(), f.options(source, "2.0.0"))
				if replaced != tt.repeat || err != nil {
					t.Fatalf("repeated Install() = %v, %v; want %v, nil", replaced, err, tt.repeat)
				}
				if got := f.stableDigest(); got != sinsTDigest(f.imageBytes(b)) {
					t.Errorf("stable digest after the repeat = %q; want the new image", got)
				}
				if diff := gocmp.Diff(tt.backups, f.backups()); diff != "" {
					t.Errorf("backups after the repeat (-want +got):\n%s", diff)
				}
				for _, backup := range tt.backups {
					if !sinsTSameInode(sinsTStat(t, filepath.Join(f.bin, backup)), prior) {
						t.Errorf("backup %s is not the prior inode", backup)
					}
				}
			})
		}
	})

	t.Run("sync", func(t *testing.T) {
		const (
			staged     = "sync staged file"
			afterLink  = "sync parent after the backup link"
			afterMove  = "sync parent after the rename"
			backupName = "model-gateway.old-1.0.0-1"
		)
		// The order the rules fix for a replacement: the staged file is synced while staging, before the link; the
		// parent is synced after the link and before the barrier named for it; the rename barrier comes right after
		// the rename, before the final parent sync.
		order := []string{staged, "transition before-link", afterLink, "transition after-link-sync", "transition after-rename", afterMove}
		tests := map[string]struct {
			// fail names the role of the one sync call that fails; empty for none.
			fail     string
			replaced bool
			ok       bool
			// newStable and backup describe what the call leaves.
			newStable bool
			backup    bool
		}{
			// Catches an installer that skips a sync, syncs the parent before linking or before renaming, or moves a
			// barrier across the sync it is named after.
			"success: syncs and barriers in order": {
				replaced: true, ok: true, newStable: true, backup: true,
			},
			// Catches an installer that ignores a failed file sync and publishes an unsynced image.
			"error: staged file sync fails": {
				fail: staged,
			},
			// Catches an installer that renames after a failed parent sync, or unlinks the backup it made.
			"error: parent sync after the backup link fails": {
				fail: afterLink, backup: true,
			},
			// Catches an installer that reports false once the entry was replaced, or hides the failed sync.
			"error: parent sync after the rename fails": {
				fail: afterMove, replaced: true, newStable: true, backup: true,
			},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				f := sinsTNewFixture(t)
				prior := f.placeStable(a)
				newImage := sinsTDigest(f.imageBytes(b))
				source := f.image("model-gateway", b)
				bin, err := os.Stat(f.bin)
				if err != nil {
					t.Fatal(err)
				}
				var trace []string
				failed := false
				role := func(file *os.File) string {
					info, err := file.Stat()
					if err != nil {
						return "sync unknown"
					}
					stableNew := f.stableDigest() == newImage
					_, linkErr := os.Lstat(filepath.Join(f.bin, backupName))
					switch {
					case info.IsDir() && os.SameFile(info, bin) && stableNew:
						return afterMove
					case info.IsDir() && os.SameFile(info, bin) && linkErr == nil:
						return afterLink
					case info.Mode().IsRegular():
						// The staged file is the inode named by the staging entry, not any file of that size.
						for _, name := range f.stagingEntries() {
							if entry, err := os.Lstat(name); err == nil && os.SameFile(info, entry) {
								return staged
							}
						}
					}
					return "sync other"
				}
				syncFile := func(file *os.File) error {
					r := role(file)
					if r == tt.fail && !failed {
						failed = true
						trace = append(trace, "failed "+r)
						return errors.New("injected sync failure")
					}
					if err := file.Sync(); err != nil {
						return err
					}
					trace = append(trace, r)
					return nil
				}
				transition := func(point string) error {
					trace = append(trace, "transition "+point)
					return nil
				}
				replaced, err := sinsTTransactionCall(t, t.Context(), f.options(source, "2.0.0"), transition, syncFile)
				if replaced != tt.replaced || (err == nil) != tt.ok {
					t.Errorf("install() = %v, %v; want %v with error %v (trace %q)", replaced, err, tt.replaced, !tt.ok, trace)
				}
				if tt.fail != "" && !failed {
					t.Errorf("no sync call had the role %q (trace %q)", tt.fail, trace)
				}
				if tt.fail == "" {
					// Each required event must occur after the one before it; other syncs may come anywhere.
					next := 0
					for _, event := range trace {
						if next < len(order) && event == order[next] {
							next++
						}
					}
					if next != len(order) {
						t.Errorf("trace %q lacks %q in the required order %q", trace, order[next], order)
					}
					// The rename barrier comes before the first parent sync after the rename: a parent sync before
					// the barrier fails even when another follows it.
					barrier, firstAfterMove := slices.Index(trace, "transition after-rename"), slices.Index(trace, afterMove)
					if barrier < 0 || firstAfterMove < barrier {
						t.Errorf("trace %q: the first parent sync after the rename precedes the after-rename barrier", trace)
					}
				}
				want := sinsTDigest(f.imageBytes(a))
				if tt.newStable {
					want = newImage
				}
				if got := f.stableDigest(); got != want {
					t.Errorf("stable digest = %q; want %q", got, want)
				}
				if tt.backup {
					if got := sinsTStat(t, filepath.Join(f.bin, backupName)); !sinsTSameInode(got, prior) {
						t.Errorf("backup %s = %+v; want the prior inode", backupName, got)
					}
				}
			})
		}
	})
}
