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

//go:build process && (linux || darwin)

package setup_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/release"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
)

// indepGoHomeEntry is one entry of a directory snapshot: its mode and its bytes when regular.
type indepGoHomeEntry struct {
	Mode fs.FileMode
	Data string
}

// TestSetupIndependentStateCreatesGoHomeBeforeLifecycleLock runs setup with an independent state directory on a fresh
// home. setup always installs the stable executable into the Go home, so the Go home must already exist when setup
// is about to open the lifecycle lock's parent directory: a Go home created later, while another setup waits for the
// same lifecycle lock, would change the home observation that waiter keeps. With Node evidence in a pre-existing legacy
// directory, setup must refuse with the legacy installation diagnostic before the lifecycle lock, create neither the Go
// home nor the state directory, and leave the legacy directory as it was.
func TestSetupIndependentStateCreatesGoHomeBeforeLifecycleLock(t *testing.T) {
	tests := map[string]struct {
		launcher, image string
		alsoUpdater     bool
	}{
		"success: fresh home, the Go home exists when the lifecycle lock opens its parent": {},
		"error: Node command launcher in the legacy directory refuses before the lifecycle lock and creates nothing": {
			launcher: "model-gateway.js", image: "node-command-launcher.js",
		},
		"error: Node update launcher in the legacy directory refuses before the lifecycle lock and creates nothing": {
			launcher: "update.js", image: "node-update-launcher.js",
		},
		"error: command launcher wins when both Node launchers are observed": {
			launcher: "model-gateway.js", image: "node-command-launcher.js", alsoUpdater: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := setupCliTNewFixture(t)
			f.stateDir = filepath.Join(f.root, "independent")
			f.env["MODEL_GATEWAY_STATE_DIR"] = f.stateDir
			f.env["CODEX_GATEWAY_PORT"] = strconv.Itoa(int(setupMatTFreePort(t)))
			f.env["CODEX_GATEWAY_PROXY_PORT"] = strconv.Itoa(int(setupMatTFreePort(t)))
			legacy := filepath.Join(f.home, ".claude", "model-gateway")
			launcher := filepath.Join(legacy, tt.launcher)
			if tt.launcher != "" {
				image, err := os.ReadFile(filepath.Join("..", "..", "selfinstall", "testdata", tt.image))
				if err != nil {
					t.Fatalf("fixture: read the Node launcher image: %v", err)
				}
				setupCliTMkdir(t, legacy, 0o700)
				setupCliTWriteFile(t, launcher, string(image), 0o600)
				if kind, err := selfinstall.RecognizeLauncher(launcher); err != nil || kind != "node" {
					t.Fatalf("fixture: %s is recognized as %q (%v), want the Node command launcher", launcher, kind, err)
				}
				if tt.alsoUpdater {
					updater, err := os.ReadFile(filepath.Join("..", "..", "selfinstall", "testdata", "node-update-launcher.js"))
					if err != nil {
						t.Fatal(err)
					}
					setupCliTWriteFile(t, filepath.Join(legacy, "update.js"), string(updater), 0o600)
				}
			} else if _, err := os.Lstat(filepath.Join(f.home, ".claude")); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("fixture: the home must be fresh, %s stat = %v", filepath.Join(f.home, ".claude"), err)
			}
			for _, dir := range []string{f.gatewayHome, f.stateDir} {
				if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("fixture: %s must be absent before setup: %v", dir, err)
				}
			}
			var (
				legacyBefore    map[string]indepGoHomeEntry
				legacyBeforeIDs map[string]os.FileInfo
			)
			if tt.launcher != "" {
				legacyBefore, legacyBeforeIDs = indepGoHomeSnapshot(t, legacy)
			}

			stageSrc := filepath.Join(f.root, "staged-proxy")
			f.writeProxy(t, stageSrc, "claude-code-proxy 0.9.0")
			lc := setupCliTDefaultLifecycle(func() string { return stageSrc })
			// A zero snapshot ends the active route at its sign-in hint, before any pin or catalog work.
			lc.ReadStatus = func(context.Context, cmdctx.Call) (statuscore.Snapshot, error) { return statuscore.Snapshot{}, nil }
			stage := lc.StageProxy
			var stageCalls, starts int
			lc.StageProxy = func(ctx context.Context, client release.Client, stageDir, goos, goarch string) (string, error) {
				stageCalls++
				return stage(ctx, client, stageDir, goos, goarch)
			}
			lc.Start = func(context.Context, cmdctx.Call, launch.StartRequest, func(string)) (launch.Outcome, error) {
				starts++
				return launch.Outcome{OK: true}, nil
			}
			var (
				opens        int
				goHomeAtOpen os.FileInfo
				goHomeErr    error
			)
			ctx := lifecycle.WithLockObservation(setup.WithLifecycle(t.Context(), lc), func() {
				opens++
				if opens == 1 {
					goHomeAtOpen, goHomeErr = os.Lstat(f.gatewayHome)
				}
			}, nil)

			code, ok := setupCliTRun(t, ctx, f.call(), false)
			if !ok {
				return
			}

			if tt.launcher != "" {
				if opens != 0 || stageCalls != 0 || starts != 0 {
					t.Errorf("refusal reached the lifecycle lock or later work: lock opens=%d stage calls=%d starts=%d", opens, stageCalls, starts)
				}
				if code != 1 {
					t.Errorf("setup.Run() = %d; want 1", code)
				}
				clause := fmt.Sprintf("%q is the Node plugin's launcher", launcher)
				if tt.alsoUpdater {
					clause += ` (more causes exist; "model-gateway doctor" lists every cause)`
				}
				want := migrate.LegacyInstallationMessage + "\nmodel-gateway: cause: " + clause + ".\n"
				if diff := gocmp.Diff(want, f.errs.String()); diff != "" {
					t.Errorf("stderr (-want +got):\n%s", diff)
				}
				for _, dir := range []string{f.gatewayHome, f.stateDir} {
					if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("%s was created by a refused setup: %v", dir, err)
					}
				}
				legacyAfter, legacyAfterIDs := indepGoHomeSnapshot(t, legacy)
				if diff := gocmp.Diff(legacyBefore, legacyAfter); diff != "" {
					t.Errorf("legacy directory %s changed (-before +after):\n%s", legacy, diff)
				}
				for rel, before := range legacyBeforeIDs {
					if after, ok := legacyAfterIDs[rel]; ok && !os.SameFile(before, after) {
						t.Errorf("legacy entry %q is no longer the same file", rel)
					}
				}
				return
			}

			if opens == 0 {
				t.Fatalf("fixture: the lifecycle lock never opened its parent directory; exit=%d stderr=%q", code, f.errs.String())
			}
			if goHomeErr != nil || !goHomeAtOpen.IsDir() {
				t.Errorf("Go home %s when the lifecycle lock opened its parent: info=%v err=%v; want an existing directory", f.gatewayHome, goHomeAtOpen, goHomeErr)
			}
			// The row decides only the Go home at the lifecycle lock; the outcome of the rest of the run is logged.
			t.Logf("setup result: exit=%d stage calls=%d starts=%d stderr=%q", code, stageCalls, starts, f.errs.String())
		})
	}
}

// indepGoHomeSnapshot records every entry below dir, keyed by its path relative to dir, and the file information
// that identifies each entry.
func indepGoHomeSnapshot(t *testing.T, dir string) (map[string]indepGoHomeEntry, map[string]os.FileInfo) {
	t.Helper()
	out := map[string]indepGoHomeEntry{}
	ids := map[string]os.FileInfo{}
	err := filepath.WalkDir(dir, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		entry := indepGoHomeEntry{Mode: info.Mode()}
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			entry.Data = string(data)
		}
		out[rel] = entry
		ids[rel] = info
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return out, ids
}
