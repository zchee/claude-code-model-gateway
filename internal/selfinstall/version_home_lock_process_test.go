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

//go:build process && darwin

package selfinstall

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

func TestVersionVerificationRetainsHomeLock(t *testing.T) {
	probeBin := func(path string) error {
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		return errors.Join(hlrTFlock(fd, unix.LOCK_EX|unix.LOCK_NB), unix.Close(fd))
	}
	tests := map[string]struct {
		current    bool
		wantStages int
	}{
		"error: publisher is busy while the staged version is held":  {wantStages: 1},
		"error: publisher is busy while the current version is held": {current: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// WithEligibleHome observes the home through the configuration anchor, which refuses a symbolic link
			// on any component of the route; the temporary directory on macOS sits below one (/tmp or /var).
			f := sinsTNewFixtureAt(t, func() string {
				root, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				return root
			})
			spec := sinsTImageSpec{Tag: "B", Stdout: "2.0.0\n", Witness: true, HoldSeconds: sinsTSilentHoldSeconds}
			source := f.image("model-gateway", spec)
			if tt.current {
				f.placeStable(spec)
			}
			opts := f.options(source, "2.0.0")
			reached, _, release := f.ctrl.HoldBeforeReady()
			// Abort a broken harness before the fixture's own 20-second lifetime can
			// end its wait for READY acknowledgement. This bound cannot make a row pass.
			guard, stopGuard := context.WithTimeout(t.Context(), 10*time.Second)
			defer stopGuard()
			ctx, cancel := context.WithCancel(t.Context())
			var timeoutCalls atomic.Int32
			var timeoutBound time.Duration
			// The inherited cancellation stays live, but there is no autonomous version deadline
			// that could kill the held child and be mistaken for responding to the caller.
			ctx = withVersionTimeout(ctx, func(parent context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
				timeoutCalls.Add(1)
				timeoutBound = bound
				return context.WithCancel(parent)
			})
			type result struct {
				err, childProbe error
				replaced        bool
				pid             int
				held            bool
			}
			done := make(chan result, 1)
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				var got result
				got.err = WithEligibleHome(ctx, opts.Paths, func(lockCtx context.Context) error {
					replaced, err := Install(lockCtx, opts)
					got.replaced = replaced
					// The installer has just returned, and WithEligibleHome has not released H.
					// Test only the authenticated local version child's PID and send no signal.
					if events := f.ctrl.Events(); len(events) == 1 && events[0].PID > 1 {
						got.pid = events[0].PID
						got.childProbe = unix.Kill(got.pid, 0)
						got.held = !events[0].Ready && !events[0].Printed && !events[0].Completed
					}
					return err
				})
				done <- got
			}()
			t.Cleanup(func() {
				cancel()
				release()
				<-ended
			})

			// The child has sent READY but has not received its acknowledgement. It cannot
			// print or finish while held, so both lock probes run at the version boundary.
			select {
			case <-reached:
			case got := <-done:
				t.Fatalf("install returned before the version rendezvous with error %v: %+v", got.err, got)
			case <-guard.Done():
				t.Fatal("version child never reached its rendezvous")
			}
			if calls := timeoutCalls.Load(); calls != 1 {
				t.Fatalf("controlled version timeout calls at rendezvous = %d, want 1", calls)
			}
			events := f.ctrl.Events()
			if len(events) != 1 || events[0].PID <= 1 || !events[0].ArgsOK || events[0].Ready {
				t.Fatalf("version rendezvous did not identify one held version child: %+v", events)
			}
			if err := hlrTProbe(f.home); !errors.Is(err, unix.EWOULDBLOCK) {
				t.Errorf("nonblocking home lock = %v; want busy", err)
			}
			lockPath := filepath.Join(f.bin, ".model-gateway-install.lock")
			if err := probeBin(lockPath); !errors.Is(err, unix.EWOULDBLOCK) {
				t.Errorf("nonblocking Go bin lock = %v; want busy", err)
			}
			entries, err := os.ReadDir(f.bin)
			if err != nil {
				t.Errorf("read Go bin while version is held: %v", err)
			}
			stages := 0
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), ".model-gateway-stage-") {
					stages++
				}
			}
			if diff := gocmp.Diff(tt.wantStages, stages); diff != "" {
				t.Errorf("staged Go images while version is held (-want +got):\n%s", diff)
			}
			legacyHome := filepath.Join(f.home, ".claude", "model-gateway")
			if _, err := os.Lstat(filepath.Join(legacyHome, "bin")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("legacy bin lstat = %v; want absent during Go verification", err)
			}
			// Compare names and metadata across the whole fixture without reading binary contents during the hold.
			type entryMetadata struct {
				Inode uint64
				Mode  fs.FileMode
				Size  int64
				Mtime time.Time
			}
			snapshot := func() map[string]entryMetadata {
				tree := make(map[string]entryMetadata)
				err := fs.WalkDir(os.DirFS(f.root), ".", func(name string, entry fs.DirEntry, err error) error {
					if err != nil {
						return err
					}
					info, err := entry.Info()
					if err != nil {
						return err
					}
					stat, ok := info.Sys().(*syscall.Stat_t)
					if !ok {
						t.Fatalf("fixture entry %s has no inode metadata", name)
					}
					tree[name] = entryMetadata{Inode: stat.Ino, Mode: info.Mode(), Size: info.Size(), Mtime: info.ModTime()}
					return nil
				})
				if err != nil {
					t.Fatalf("record fixture metadata: %v", err)
				}
				return tree
			}
			config := filepath.Join(f.home, ".claude")
			publicationTargets := []string{filepath.Join(legacyHome, "model-gateway.js"), filepath.Join(legacyHome, "update.js"), filepath.Join(config, "toolshed")}
			checkAbsent := func() {
				for _, path := range publicationTargets {
					if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("publication target should be absent: %s: %v", path, err)
					}
				}
			}
			checkAbsent()
			before := snapshot()
			busyErr := WithEligibleHome(guard, opts.Paths, func(lockCtx context.Context) error {
				return PublishCommand(lockCtx, opts.Paths, Publication{Home: f.home, Version: "2.0.0"})
			})
			if !errors.Is(busyErr, unix.EWOULDBLOCK) {
				t.Errorf("competing publisher = %v; want busy while version is held", busyErr)
			}
			cpeTCheckDiagnostic(t, "competing publisher", busyErr, cpeTBusy, f.home)
			checkAbsent()
			if diff := gocmp.Diff(before, snapshot()); diff != "" {
				t.Errorf("competing publisher changed fixture metadata (-before +after):\n%s", diff)
			}

			// Keep the barrier closed until Install has returned and its goroutine has witnessed reaping.
			select {
			case got := <-done:
				t.Fatalf("version verifier finished before caller cancellation: %+v", got)
			default:
			}
			cancel()
			select {
			case got := <-done:
				if got.replaced || !errors.Is(got.err, errUnverified) {
					t.Errorf("canceled install = %v, %v; want no replacement and an unverified version error", got.replaced, got.err)
				}
				if !got.held || got.pid != events[0].PID || !errors.Is(got.childProbe, unix.ESRCH) {
					t.Errorf("installer returned without reaping the held child %d: %+v", events[0].PID, got)
				}
			case <-guard.Done():
				t.Fatal("install did not return after cancellation")
			}
			<-ended
			if calls := timeoutCalls.Load(); calls != 1 {
				t.Errorf("controlled version timeout calls after install = %d, want 1", calls)
			}
			if diff := gocmp.Diff(5*time.Second, timeoutBound); diff != "" {
				t.Errorf("recorded version verification bound (-want +got):\n%s", diff)
			}
			if err := guard.Err(); err != nil {
				t.Fatalf("version rendezvous exceeded its harness bound: %v", err)
			}
			release()
			if err := probeBin(lockPath); err != nil {
				t.Errorf("Go bin lock not released after reaping: %v", err)
			}
			if err := WithEligibleHome(t.Context(), opts.Paths, func(lockCtx context.Context) error {
				return PublishCommand(lockCtx, opts.Paths, Publication{Home: f.home, Version: "2.0.0"})
			}); err != nil {
				t.Fatalf("publisher could not reacquire home lock after reaping: %v", err)
			}
			if info, err := os.Lstat(publicationTargets[0]); err != nil || !info.Mode().IsRegular() {
				t.Errorf("command launcher after reacquiring home lock = %v, %v; want a regular file", info, err)
			}
		})
	}
}
