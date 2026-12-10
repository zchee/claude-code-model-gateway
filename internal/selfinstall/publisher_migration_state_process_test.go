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
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
)

// cpeTCheckDiagnostic checks the typed path and requires the diagnostic prefix followed by the full path.
func cpeTCheckDiagnostic(t *testing.T, call string, err error, phrase, want string, competitors ...string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s = nil; want %q followed by %s", call, phrase, want)
		return
	}
	cpeTCheckPath(t, call, err, want, competitors...)
	text, found := err.Error(), false
	for rest := text; ; {
		_, after, ok := strings.Cut(rest, phrase+want)
		if !ok {
			break
		}
		if after == "" || strings.HasPrefix(after, ": ") {
			found = true
			break
		}
		rest = after
	}
	if !found {
		t.Errorf("%s error %q; want %q followed by exactly %s, then the end or \": \"", call, text, phrase, want)
	}
}

// pmsTOutcome is what a migration-state row expects from Eligible, WithEligibleHome and PublishCommand.
type pmsTOutcome int

const (
	pmsTRefused pmsTOutcome = iota
	pmsTError
	pmsTPublishes
)

// pmsTActiveReverseEvents is a forward migration that entered rollback without reaching a terminal rolled-back record.
func pmsTActiveReverseEvents() string {
	return cpeTEvents(slices.Concat(cpeTKeepForward, cpeTKeepRollback[:2])...)
}

// pmsTTornAppendEvents is a committed log followed by an incomplete appended line with no trailing newline.
func pmsTTornAppendEvents() string {
	return cpeTEvents(cpeTKeepForward...) + `{"seq":13,"action":"intent"`
}

func TestPublisherMigrationState(t *testing.T) {
	tests := map[string]struct {
		setup   func(t *testing.T, h *cpeTHome)
		outcome pmsTOutcome
	}{
		"success: legacy command launcher without history refuses before creating gateway directories": {
			setup: func(t *testing.T, h *cpeTHome) {
				h.place(t, h.launcher, cpeTNodeCommand)
			},
			outcome: pmsTRefused,
		},
		"success: legacy registry entry without history refuses before creating gateway directories": {
			setup: func(t *testing.T, h *cpeTHome) {
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
			},
			outcome: pmsTRefused,
		},
		"success: latest active forward journal after an older commit refuses before writing": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTPlaceHistory(t, h.gatewayHome, cpeTPending)
			},
			outcome: pmsTRefused,
		},
		"success: active reverse journal alone refuses before writing": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTJournal(t, h.gatewayHome, cpeTLatest, cpeTKeepManifest, pmsTActiveReverseEvents())
			},
			outcome: pmsTRefused,
		},
		"success: latest active reverse journal after an older commit refuses before writing": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
				cpeTJournal(t, h.gatewayHome, cpeTLatest, cpeTKeepManifest, pmsTActiveReverseEvents())
			},
			outcome: pmsTRefused,
		},
		"success: latest incomplete-append journal after an older commit refuses before writing": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
				cpeTJournal(t, h.gatewayHome, cpeTLatest, cpeTKeepManifest, pmsTTornAppendEvents())
			},
			outcome: pmsTRefused,
		},
		"success: latest rolled-back journal after an older commit refuses before writing": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
				cpeTJournal(t, h.gatewayHome, cpeTLatest, cpeTKeepManifest, cpeTRolledBackEvents())
			},
			outcome: pmsTRefused,
		},
		"error: invalid history names gateway home before checking malformed registry or Node launcher": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTPlaceHistory(t, h.gatewayHome, cpeTInvalid)
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryTruncated})
				h.place(t, h.launcher, cpeTNodeCommand)
			},
			outcome: pmsTError,
		},
		"error: ambiguous older unfinished history reports gateway home before checking legacy registry": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTJournal(t, h.gatewayHome, cpeTOlder, cpeTKeepManifest, cpeTEvents(cpeTKeepForward[0]))
				cpeTJournal(t, h.gatewayHome, cpeTLatest, cpeTKeepManifest, cpeTEvents(cpeTKeepForward...))
				h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
			},
			outcome: pmsTError,
		},
		"error: unreadable non-directory migration root reports gateway home before checking malformed registry": {
			setup: func(t *testing.T, h *cpeTHome) {
				sinsTWrite(t, filepath.Join(h.gatewayHome, "migration"), []byte("not a directory\n"), 0o600)
				h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: cpeTRegistryTruncated})
				h.place(t, h.launcher, cpeTNodeCommand)
			},
			outcome: pmsTError,
		},
		"success: fresh home with uninstalled Go plugin renders two launchers and publishes without breadcrumb": {
			setup:   func(*testing.T, *cpeTHome) {},
			outcome: pmsTPublishes,
		},
		"error: latest committed journal after older rollback does not override Node evidence": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTJournal(t, h.gatewayHome, cpeTOlder, cpeTKeepManifest, cpeTRolledBackEvents())
				cpeTJournal(t, h.gatewayHome, cpeTLatest, cpeTKeepManifest, cpeTEvents(cpeTKeepForward...))
				h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: cpeTRegistryLegacy})
				h.place(t, h.launcher, cpeTNodeCommand)
			},
			outcome: pmsTRefused,
		},
		"success: uninstalled Go plugin publication beside an existing breadcrumb leaves the breadcrumb untouched": {
			setup: func(t *testing.T, h *cpeTHome) {
				cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
				sinsTWrite(t, h.breadcrumb, []byte(`{"schemaVersion":1,"name":"model-gateway"}`+"\n"), 0o600)
			},
			outcome: pmsTPublishes,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			tt.setup(t, h)
			cpeTAge(t, h.root)
			before := cpeTTree(t, h.root)
			resolver := h.resolver()
			p := h.publication()

			allowed, err := cpeTEligibleCall(t, resolver)
			switch tt.outcome {
			case pmsTRefused:
				if allowed || err != nil {
					t.Errorf("Eligible() = %v, %v; want false, nil", allowed, err)
				}
				cpeTUnchanged(t, "Eligible() refusal", h.root, before)

				ran := false
				werr := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
					ran = true
					return cpeTPublishCommandCall(t, ctx, resolver, p)
				})
				if ran {
					t.Errorf("WithEligibleHome() ran publication on an ineligible home")
				}
				cpeTCheckRefusal(t, "WithEligibleHome()", werr)
				cpeTUnchanged(t, "WithEligibleHome() refusal", h.root, before)
			case pmsTError:
				if allowed || err == nil {
					t.Errorf("Eligible() = %v, %v; want false and an invalid-history error", allowed, err)
				}
				h.checkInput(t, "Eligible()", err, cpeTInputHistory)
				if err != nil && !strings.Contains(err.Error(), "migration") {
					t.Errorf("Eligible() = %v; want diagnostic naming invalid migration history", err)
				}
				cpeTUnchanged(t, "Eligible() error", h.root, before)

				ran := false
				werr := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
					ran = true
					return cpeTPublishCommandCall(t, ctx, resolver, p)
				})
				if ran || werr == nil {
					t.Errorf("WithEligibleHome() ran=%v err=%v; want no run and an error", ran, werr)
				}
				h.checkInput(t, "WithEligibleHome()", werr, cpeTInputHistory)
				cpeTUnchanged(t, "WithEligibleHome() error", h.root, before)
			case pmsTPublishes:
				if !allowed || err != nil {
					t.Fatalf("Eligible() = %v, %v; want true, nil", allowed, err)
				}
				cpeTUnchanged(t, "Eligible() allowed", h.root, before)

				images, rerr := PublisherFiles(p)
				if rerr != nil {
					t.Fatalf("PublisherFiles() = %v; want nil", rerr)
				}
				wantPaths := []string{h.launcher, h.updater}
				var gotPaths []string
				for _, img := range images {
					gotPaths = append(gotPaths, img.Path)
					if img.Mode != 0o600 {
						t.Errorf("PublisherFiles() image %s mode = %v; want 0600", img.Path, img.Mode)
					}
				}
				if diff := gocmp.Diff(wantPaths, gotPaths); diff != "" {
					t.Errorf("PublisherFiles() paths with uninstalled Go plugin (-want +got):\n%s", diff)
				}

				if werr := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
					return cpeTPublishCommandCall(t, ctx, resolver, p)
				}); werr != nil {
					t.Fatalf("WithEligibleHome(PublishCommand) = %v; want nil", werr)
				}
				after := cpeTTree(t, h.root)
				rel := func(path string) string {
					r, rerr := filepath.Rel(h.root, path)
					if rerr != nil {
						t.Fatal(rerr)
					}
					return r
				}
				gotLauncher, ok := after[rel(h.launcher)]
				if !ok {
					t.Fatalf("command launcher %s was not published", h.launcher)
				}
				if gotLauncher.Mode != images[0].Mode || gotLauncher.Digest != sinsTDigest(images[0].Data) {
					t.Errorf("published launcher = mode %v digest %s; want mode %v digest %s",
						gotLauncher.Mode, gotLauncher.Digest, images[0].Mode, sinsTDigest(images[0].Data))
				}
				if prevBC, hadBC := before[rel(h.breadcrumb)]; hadBC {
					if diff := gocmp.Diff(prevBC, after[rel(h.breadcrumb)]); diff != "" {
						t.Errorf("breadcrumb changed during uninstalled-plugin publication (-before +after):\n%s", diff)
					}
				} else {
					if _, created := after[rel(h.breadcrumb)]; created {
						t.Errorf("uninstalled-plugin publication created breadcrumb %s; want none", h.breadcrumb)
					}
					if _, created := after[rel(filepath.Dir(h.breadcrumb))]; created {
						t.Errorf("uninstalled-plugin publication created breadcrumb directory %s; want none", filepath.Dir(h.breadcrumb))
					}
				}
			}
		})
	}

	t.Run("success: concurrent contenders contend for the same home fd without partial writes and release on exit", func(t *testing.T) {
		pmsTRunConcurrentContenders(t)
	})
}

// pmsTRunConcurrentContenders spawns a real helper child holding the home directory flock via WithEligibleHome,
// contends against it with both a second real helper child and PublishCommand, verifies mutual exclusion and an
// untouched fixture tree, then closes the holder's stdin so it exits cleanly and verifies publication succeeds.
func pmsTRunConcurrentContenders(t *testing.T) {
	t.Helper()
	h := cpeTNewHome(t)
	cpeTPlaceHistory(t, h.gatewayHome, cpeTCommitted)
	cpeTAge(t, h.root)
	before := cpeTTree(t, h.root)

	sandbox, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	env := gatewaytest.NewEnv(sandbox, nil, nil, nil)

	cmd1, err := env.HelperCommand(t, "home-lock-holder", h.home)
	if err != nil {
		t.Fatal(err)
	}
	stdin1, feed1, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	recv1, out1 := io.Pipe()
	var stderr1 bytes.Buffer
	cmd1.Stdin, cmd1.Stdout, cmd1.Stderr = stdin1, out1, &stderr1

	done1 := make(chan error, 1)
	go func() {
		rerr := env.RunFixtureWithin(cmd1, cpeTHolderLimit)
		_ = out1.Close()
		done1 <- rerr
	}()
	joined1 := false
	join1 := func() error {
		if !joined1 {
			joined1 = true
			_ = feed1.Close()
			_, _ = io.Copy(io.Discard, recv1)
			err := <-done1
			_ = recv1.Close()
			_ = stdin1.Close()
			return err
		}
		return nil
	}
	defer func() { _ = join1() }()

	var lines1 []string
	held := false
	scanner := bufio.NewScanner(recv1)
	for scanner.Scan() {
		line := scanner.Text()
		lines1 = append(lines1, line)
		if cmd1.Process != nil && line == fmt.Sprintf("holding %d", cmd1.Process.Pid) {
			held = true
			break
		}
	}
	if !held {
		rerr := join1()
		t.Fatalf("holder child did not report holding the home lock (lines=%q, run=%v, stderr=%s)", lines1, rerr, stderr1.String())
	}

	// Second real child contends for the exact same home directory fd while child 1 holds it.
	cmd2, err := env.HelperCommand(t, "home-lock-holder", h.home)
	if err != nil {
		t.Fatal(err)
	}
	var out2, stderr2 bytes.Buffer
	cmd2.Stdin, cmd2.Stdout, cmd2.Stderr = strings.NewReader(""), &out2, &stderr2
	if err := env.RunFixtureWithin(cmd2, cpeTContenderLimit); err != nil {
		t.Errorf("second contender child failed: %v\nstdout: %s\nstderr: %s", err, out2.String(), stderr2.String())
	}
	wantBusy := cpeTBusy + h.home
	if gotOut := out2.String(); !strings.Contains(gotOut, "returned "+wantBusy) || strings.Contains(gotOut, "holding ") {
		t.Errorf("second contender stdout = %q; want nonblocking refusal %q without acquiring lock", gotOut, "returned "+wantBusy)
	}

	// Parent publisher contention while child 1 still holds the lock must refuse nonblockingly with zero writes.
	parentDone := make(chan error, 1)
	var pubRan atomic.Bool
	go func() {
		parentDone <- cpeTWithEligibleHomeCall(t, t.Context(), h.resolver(), func(ctx context.Context) error {
			pubRan.Store(true)
			return cpeTPublishCommandCall(t, ctx, h.resolver(), h.publication())
		})
	}()
	timer := time.NewTimer(cpeTContenderLimit)
	var parentErr error
	select {
	case parentErr = <-parentDone:
		timer.Stop()
	case <-timer.C:
		_ = feed1.Close()
		parentErr = <-parentDone
		t.Errorf("WithEligibleHome() blocked while holder held the home lock")
	}
	if pubRan.Load() {
		t.Errorf("WithEligibleHome() ran PublishCommand while holder held the home lock")
	}
	cpeTCheckDiagnostic(t, "WithEligibleHome() under contention", parentErr, cpeTBusy, h.home, h.competitors()...)
	cpeTUnchanged(t, "contention while holder holds lock", h.root, before)

	// Release child 1 cleanly and verify it exits without error, then publish and verify clean acquisition.
	if err := join1(); err != nil {
		t.Fatalf("holder child exited with %v (stderr=%s)", err, stderr1.String())
	}
	if err := cpeTTryLock(h.home, syscall.LOCK_EX); err != nil {
		t.Errorf("home directory lock still held after holder exited: %v", err)
	}

	if err := cpeTWithEligibleHomeCall(t, t.Context(), h.resolver(), func(ctx context.Context) error {
		return cpeTPublishCommandCall(t, ctx, h.resolver(), h.publication())
	}); err != nil {
		t.Fatalf("WithEligibleHome(PublishCommand) after holder exited = %v; want nil", err)
	}
	images, err := PublisherFiles(h.publication())
	if err != nil {
		t.Fatalf("PublisherFiles() = %v", err)
	}
	after := cpeTTree(t, h.root)
	rel, err := filepath.Rel(h.root, h.launcher)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := after[rel]
	if !ok {
		t.Fatalf("published launcher %s missing after holder release", h.launcher)
	}
	if got.Mode != images[0].Mode || got.Digest != sinsTDigest(images[0].Data) {
		t.Errorf("published launcher after release = mode %v digest %s; want mode %v digest %s",
			got.Mode, got.Digest, images[0].Mode, sinsTDigest(images[0].Data))
	}
	// Verify no stray staging or lock files remain under h.home.
	for entry := range after {
		if strings.Contains(entry, ".tmp") || strings.Contains(entry, ".lock") {
			t.Errorf("unexpected staging or lock entry %q left in tree", entry)
		}
	}
}
