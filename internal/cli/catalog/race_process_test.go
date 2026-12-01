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

//go:build process && (darwin || linux)

package catalog_test

import (
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// catCLITLockCeiling bounds how long the competing publisher waits for the publisher lock. The command does
// not publish during its health read, so a correct command never holds the lock while the competitor waits.
const catCLITLockCeiling = 10 * time.Second

// catCLITPublishAs is a competing publisher: it takes the exclusive lock of the permanent lock file in the
// state directory, renames a replacement it staged beside the catalog into place while it holds the lock,
// and releases the lock. Every file it touches is below the row's own directory.
func catCLITPublishAs(h *catCLITHome, data string) (err error) {
	lock, err := h.root.OpenFile(filepath.Join("state", ".catalog.lock"), os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return fmt.Errorf("open the publisher lock: %w", err)
	}
	defer func() { _ = lock.Close() }()
	deadline := time.Now().Add(catCLITLockCeiling)
	for {
		err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			return fmt.Errorf("lock the publisher lock: %w", err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the publisher lock stayed held for %v during the health read", catCLITLockCeiling)
		}
		time.Sleep(10 * time.Millisecond)
	}
	defer func() {
		if unlockErr := unix.Flock(int(lock.Fd()), unix.LOCK_UN); err == nil && unlockErr != nil {
			err = fmt.Errorf("unlock the publisher lock: %w", unlockErr)
		}
	}()
	staged := filepath.Join("state", ".catalog-competitor.tmp")
	if err := h.write(staged, data, 0o600); err != nil {
		return fmt.Errorf("stage the competing catalog: %w", err)
	}
	if err := h.root.Rename(staged, filepath.Join("state", "catalog.json")); err != nil {
		return fmt.Errorf("rename the competing catalog: %w", err)
	}
	return nil
}

// TestCatalogPublicationRace checks what a refresh does when another publisher commits a newer schema under
// the publisher lock while the command is still refreshing: the newer document is refused and kept, and the
// command prints the document it read before the refresh. A stored catalog that cannot be read is not
// replaced. Whether the command itself holds the lock around its reread is decided by reading.
func TestCatalogPublicationRace(t *testing.T) {
	const (
		grok      = `{"grok":{"ready":false,"state":"auth-missing","message":"stored"}}`
		readFirst = "2026-01-01T00:00:00.000Z"
	)
	original := catCLITDoc("4", readFirst, grok, "null", "["+catCLITBuildRow+"]")
	newer := catCLITDoc("5", "2026-01-02T03:04:05.678Z", grok, "null", "["+catCLITBuildRow+"]")
	rel := filepath.Join("state", "catalog.json")

	tests := map[string]struct {
		stored     string
		race       bool // a competing publisher commits the newer schema while the second health read waits
		selfLink   bool // the stored catalog is a symbolic link to itself, so every read of it fails
		wantStatus int
		wantStdout string
		wantStderr string // {catalog} is the catalog path
		wantDisk   string // "" checks only the lock file of a successful publication
	}{
		// Catches checking the schema only before the refresh (the newer document is overwritten) and printing
		// the document reread for publication instead of the one read first.
		"error: a newer schema committed during the refresh is refused and kept": {
			stored: original, race: true,
			wantStatus: 1, wantStdout: original + "\n",
			wantStderr: "model-gateway: catalog refresh did not write (refusing to overwrite catalog schema 5 at {catalog}; this gateway supports schema 4, upgrade required); kept the stored catalog from " + readFirst + "\n",
			wantDisk:   newer,
		},
		// Catches a lock file that is removed after publication or is not a private regular file.
		"success: publication leaves a private lock file in the state directory": {},
		// Catches treating a read error other than "no such file" as an absent catalog: the link is replaced.
		"error: a stored catalog that cannot be read is not overwritten": {
			selfLink: true, wantStatus: 1,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := catCLITNewHome(t)
			listing := catCLITHealthy(catCLITListing("claude-grok-build"), catCLITReply{status: http.StatusOK, body: `{"catalog":"proxy"}`})
			if tc.stored != "" {
				h.mustWrite(t, rel, tc.stored, 0o600)
			}
			if tc.selfLink {
				if err := h.root.MkdirAll("state", 0o700); err != nil {
					t.Fatalf("create the state directory: %v", err)
				}
				if err := h.root.Symlink("catalog.json", rel); err != nil {
					t.Fatalf("create the looping catalog link: %v", err)
				}
			}
			if tc.race {
				seeded, err := h.root.Lstat(rel)
				if err != nil {
					t.Fatalf("look up the stored catalog: %v", err)
				}
				// The competing publisher runs on the listener's goroutine while the command waits for the
				// second health answer, after checking that the name still holds the file this row created,
				// so it reports instead of failing.
				listing.onLaterHealth = func() error {
					now, err := h.root.Lstat(rel)
					if err != nil {
						return err
					}
					if !os.SameFile(seeded, now) {
						return errors.New("the stored catalog was replaced before the second health read")
					}
					return catCLITPublishAs(h, newer)
				}
			}
			catCLITServe(t, h, listing)

			var got catCLITOutcome
			if !tc.race && !tc.selfLink {
				// This row checks the mode of the lock file the command creates.
				catCLITUnmasked(func() { got = catCLITRun(t, h, true, true) })
			} else {
				got = catCLITRun(t, h, true, true)
			}

			if got.status != tc.wantStatus {
				t.Errorf("status = %d, want %d; stderr %q", got.status, tc.wantStatus, got.stderr)
			}
			if tc.selfLink {
				if got.stdout != "" {
					t.Errorf("stdout = %q, want nothing under --json without a readable catalog", got.stdout)
				}
				info, err := h.root.Lstat(rel)
				if err != nil || info.Mode().Type() != fs.ModeSymlink {
					t.Fatalf("the stored catalog link was replaced: %v, %v", info, err)
				}
				if target, err := h.root.Readlink(rel); err != nil || target != "catalog.json" {
					t.Errorf("the stored catalog link now points to %q (%v), want catalog.json", target, err)
				}
				return
			}
			if tc.race {
				listing.mu.Lock()
				ran, hookErr := listing.hookRan, listing.hookErr
				listing.mu.Unlock()
				if !ran || hookErr != nil {
					t.Fatalf("the newer schema was not committed during the second health read (reached %t, error %v)", ran, hookErr)
				}
				if diff := gocmp.Diff(tc.wantStdout, got.stdout); diff != "" {
					t.Errorf("stdout (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(catCLITExpand(tc.wantStderr, 0, "", h.path(rel)), got.stderr); diff != "" {
					t.Errorf("stderr (-want +got):\n%s", diff)
				}
				data, _, exists := h.read(t, rel)
				if diff := gocmp.Diff(tc.wantDisk, string(data)); !exists || diff != "" {
					t.Errorf("the newer document was not kept (exists %t) (-want +got):\n%s", exists, diff)
				}
				return
			}
			lock, err := h.root.Lstat(filepath.Join("state", ".catalog.lock"))
			if err != nil {
				t.Fatalf("look up the publisher lock: %v", err)
			}
			if !lock.Mode().IsRegular() || lock.Mode().Perm() != 0o600 {
				t.Errorf("publisher lock is %v, want a regular file with mode 0600", lock.Mode())
			}
		})
	}
}
