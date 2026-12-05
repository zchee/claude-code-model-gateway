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

package catalog_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/cli/catalog"
)

// TestCatalogCommandLockUnlockFailureReported covers a failed unlock of the catalog lock where the operator sees it:
// catalog --refresh --json with no stored catalog, against a healthy listing of one gateway id on a loopback port the
// row owns. At the grant of the catalog lock, the first consultation of the context made under the lock and on the
// publication's own goroutine, the row puts a path-only descriptor of the lock file at the number of the lock's
// descriptor, as TestCatalogLockUnlockFailureReported does, so the release's unlock fails with EBADF. The publication
// either goes on and writes the catalog, or fails to read the directory that stands at the stored catalog's name.
// Either way the refresh fails, so the command has no catalog to print: it exits 1, writes nothing to stdout, and its
// whole stderr is one refusal whose reason is the release line, then, when the read failed too, one newline and the
// read's error.
//
// The read row first runs its control in a fresh home: the same command without the swap, which must reach the grant
// and refuse with the read's error alone.
func TestCatalogCommandLockUnlockFailureReported(t *testing.T) {
	tests := map[string]struct {
		// unreadable puts a directory at the stored catalog's name before the command runs.
		unreadable bool
	}{
		// Catches a failed release that the refresh drops (the published catalog would then be printed), that is
		// written elsewhere than stderr, or that leaves the exit status at 0, and a release that never unlocks.
		"error: refresh reports a failed unlock after publication": {},
		// Catches the same beside the read's error, a release joined after that error or replacing it, a refusal
		// that keeps only the first line of its reason, and a refresh that replaces the directory at the stored
		// catalog's name or changes its mode.
		"error: refresh reports a failed unlock before the catalog read error": {
			unreadable: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.unreadable {
				control := cclTRunRefresh(t, false, true)
				control.requireObserved(t, false)
				want := cclTOutcome{Status: 1, Stderr: "model-gateway: no catalog available yet (" + control.read + ")\n"}
				if diff := gocmp.Diff(want, control.outcome); diff != "" {
					t.Fatalf("the same refresh without the swap (-want +got):\n%s", diff)
				}
			}

			run := cclTRunRefresh(t, true, tt.unreadable)
			run.requireObserved(t, true)
			reason := cclTReleasePrefix + run.lockPath + ": " + unix.EBADF.Error()
			if tt.unreadable {
				reason += "\n" + run.read
			}
			want := cclTOutcome{Status: 1, Stderr: "model-gateway: no catalog available yet (" + reason + ")\n"}
			if diff := gocmp.Diff(want, run.outcome); diff != "" {
				t.Errorf("catalog --refresh --json with a failed unlock of the catalog lock (-want +got):\n%s", diff)
			}
			if tt.unreadable {
				info, err := run.h.root.Lstat(filepath.Join("state", "catalog.json"))
				switch {
				case err != nil || !info.IsDir():
					t.Errorf("the directory at the stored catalog's name after the refresh = %v, %v; want it unchanged", info, err)
				case !os.SameFile(run.dirBefore, info):
					t.Errorf("the entry at the stored catalog's name after the refresh is another directory than the one the fixture made; want the fixture's own, unchanged")
				case info.Mode() != run.dirBefore.Mode():
					t.Errorf("the directory at the stored catalog's name has mode %v after the refresh; want %v, unchanged", info.Mode(), run.dirBefore.Mode())
				}
				if names, err := cclTDirNames(run.h, filepath.Join("state", "catalog.json")); err != nil || len(names) != 0 {
					t.Errorf("the directory at the stored catalog's name holds %q (%v) after the refresh; want it empty", names, err)
				}
			} else {
				// The publication happened before the release failed, although the command reports no catalog.
				data, _, exists := run.h.read(t, filepath.Join("state", "catalog.json"))
				var doc struct {
					Models []cclTModel `json:"models"`
				}
				if !exists {
					t.Errorf("no catalog was published before the failed release")
				} else if err := json.Unmarshal(data, &doc); err != nil {
					t.Errorf("decode the published catalog %s: %v", data, err)
				} else if !slices.Contains(doc.Models, cclTModel{ID: cclTAdvertised}) {
					t.Errorf("published catalog %s; want the advertised id %s among its models", data, cclTAdvertised)
				}
			}
			if err := catalog.CatalogLockProbe(run.lockPath); err != nil {
				t.Errorf("fresh flock of the catalog lock after the command returned = %v; want it granted", err)
			}
			if left, err := catalog.CatalogLockDescriptorsOf(run.lockPath); err != nil || len(left) != 0 {
				t.Errorf("this process's descriptors of the catalog lock after the command returned = %v, %v; want none", left, err)
			}
		})
	}
}

// cclTReleasePrefix starts the text of a failed release of the catalog lock, which goes on with the lock's path, ": "
// and the cause.
const cclTReleasePrefix = "cannot release model-gateway catalog lock at "

// cclTAdvertised is the one gateway id the listing advertises.
const cclTAdvertised = "claude-grok-build"

// cclTModel is the identity of one model of a published catalog.
type cclTModel struct {
	ID string `json:"id"`
}

// cclTOutcome is what one command run returned and wrote.
type cclTOutcome struct {
	Status         int
	Stdout, Stderr string
}

// cclTRefresh is one run of the command and what its observation at the grant saw.
type cclTRefresh struct {
	h        *catCLITHome
	lockPath string
	// read is the error a locked read of the directory at the stored catalog's name reports, built from the
	// state directory the command is given.
	read string
	// dirBefore is the fixture's directory at the stored catalog's name as it stood right before the command ran,
	// when unreadable is set.
	dirBefore fs.FileInfo
	outcome   cclTOutcome
	// ran and swapped tell whether the observation at the grant ran and whether the swap succeeded; swapErr and
	// observeErr are the fixture's own failures, apart from anything the command returned.
	ran, swapped        bool
	swapErr, observeErr error
}

// cclTRunRefresh runs catalog --refresh --json once in a fresh home with its own listeners. The context the command
// gets observes the catalog lock: at the grant it swaps the lock's descriptor when swap is set. unreadable puts a
// directory at the stored catalog's name first.
func cclTRunRefresh(t *testing.T, swap, unreadable bool) *cclTRefresh {
	t.Helper()
	h := catCLITNewHome(t)
	listing := catCLITHealthy(catCLITListing(cclTAdvertised), catCLITReply{status: http.StatusOK, body: `{"catalog":"proxy"}`})
	catCLITServe(t, h, listing)
	stateDir := h.path("state")
	r := &cclTRefresh{h: h, lockPath: filepath.Join(stateDir, ".catalog.lock"), read: filepath.Join(stateDir, "catalog.json") + ": not a regular file"}
	if unreadable {
		if err := h.root.MkdirAll(filepath.Join("state", "catalog.json"), 0o700); err != nil {
			t.Fatalf("fixture: put a directory at the stored catalog's name: %v", err)
		}
		if err := h.root.Chmod("state", 0o700); err != nil {
			t.Fatalf("fixture: make the state directory private: %v", err)
		}
		info, err := h.root.Lstat(filepath.Join("state", "catalog.json"))
		if err != nil || !info.IsDir() {
			t.Fatalf("fixture: the directory at the stored catalog's name before the command = %v, %v; want a directory", info, err)
		}
		r.dirBefore = info
	}
	var stdout, stderr bytes.Buffer
	call := catCLITCallFor(h, true, true, &stdout, &stderr)
	var report func() (bool, error)
	catCLITBounded(t, "Run", func(ctx context.Context) {
		var observed context.Context
		observed, report = catalog.CatalogLockGrantObserver(ctx, r.lockPath, func() error {
			if swap {
				if r.swapErr = catalog.CatalogLockSwapForPathOnly(r.lockPath); r.swapErr != nil {
					return r.swapErr
				}
				r.swapped = true
			}
			return nil
		})
		r.outcome.Status = catalog.Run(observed, call, true, true)
	})
	r.ran, r.observeErr = report()
	r.outcome.Stdout, r.outcome.Stderr = stdout.String(), stderr.String()
	return r
}

// requireObserved fails the row when the fixture itself failed or the observation at the grant did not run as
// planned. It runs before any result of the command is read.
func (r *cclTRefresh) requireObserved(t *testing.T, swap bool) {
	t.Helper()
	if r.observeErr != nil || r.swapErr != nil {
		t.Fatalf("UNDETERMINED: fixture: observing the catalog lock = %v, swapping its descriptor = %v; outcome %+v", r.observeErr, r.swapErr, r.outcome)
	}
	if !r.ran || r.swapped != swap {
		t.Fatalf("UNDETERMINED: the observation at the grant of the catalog lock ran = %t, swapped = %t; want true, %t (outcome %+v)", r.ran, r.swapped, swap, r.outcome)
	}
}

// cclTDirNames lists the names in the fixture directory rel.
func cclTDirNames(h *catCLITHome, rel string) ([]string, error) {
	dir, err := h.root.Open(rel)
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	return dir.Readdirnames(-1)
}
