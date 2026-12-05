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

package catalog

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	gwcatalog "github.com/zchee/claude-code-model-gateway/internal/catalog"
	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
)

// TestGatewayFixtureHelper is this package's only dispatcher of gatewaytest helper children.
func TestGatewayFixtureHelper(t *testing.T) {
	gatewaytest.DispatchHelper(t, map[string]gatewaytest.HelperFunc{clrTInheritorHelper: clrTInheritorChild, clrTTakerHelper: clrTTakerChild})
}

// clrTInheritorHelper names the child that keeps the duplicates of the catalog lock's descriptors it was started with.
const clrTInheritorHelper = "catalog-lock-inheritor"

// clrTTakerHelper names the child that makes one subset publication while another process may hold the lock, so that
// a publication that waits is ended by the child's runner instead of blocking the row.
const clrTTakerHelper = "catalog-lock-taker"

// clrTLockName and clrTLockMode are the permanent name and the creation mode of the catalog lock in the state
// directory, written out here instead of taken from the product's constants.
const (
	clrTLockName             = ".catalog.lock"
	clrTLockMode fs.FileMode = 0o600
)

// clrTTakerWait bounds the taker child's publication; clrTTakerLimit is the taker's runner limit, at which the runner
// kills and reaps it whatever the publication does.
const (
	clrTTakerWait  = 8 * time.Second
	clrTTakerLimit = 14 * time.Second
)

// clrTHolderLimit is the runner's limit for the inheriting child: a row that never ends its input ends it then.
const clrTHolderLimit = 28 * time.Second

// clrTWaitLimit bounds a publication that may wait for the catalog lock: its context ends then.
const clrTWaitLimit = 2 * time.Second

// clrTTakeLimit bounds the next publication after a release: a lock left held makes it end on its context then
// instead of blocking the row.
const clrTTakeLimit = 10 * time.Second

// clrTPanicValue is what the panicking log write panics with.
const clrTPanicValue = "catalog log write panicked while a child kept a duplicate of the lock"

// clrTOversizedLabel is the length of the label that makes the fixture's merged catalog too large: 16 MiB of ASCII,
// written out here instead of taken from the product's bound.
const clrTOversizedLabel = 1 << 24

// clrTOversizedRefusal is the whole error of a publication of the fixture's subset with that label. The merged
// document is the label's bytes plus 449 bytes of the fixture's other fields, indented by two spaces and ended by a
// newline: 16777665 bytes against the bound of 16777216.
const clrTOversizedRefusal = "catalog exceeds 16777216-byte limit (16777665 bytes)"

// clrTPreserved is the log line of a subset publication of the fixture's catalog.
const clrTPreserved = "catalog: preserved model-b from a subset write\n"

// clrTExit is how a release row leaves the publication.
type clrTExit int

const (
	// clrTReturn: the subset publication merges and writes the catalog.
	clrTReturn clrTExit = iota
	// clrTFail: the merged catalog exceeds the size bound, which fails the publication after the merge.
	clrTFail
	// clrTPanic: the log write of the merge panics with clrTPanicValue.
	clrTPanic
	// clrTCancelInside: the log write of the merge cancels the call's context; the publication goes on.
	clrTCancelInside
	// clrTCancelAtGrant: the context's first consultation under the lock, at the grant of the flock, finds it
	// cancelled; the publication ends before it reads the stored catalog.
	clrTCancelAtGrant
)

// TestCatalogLockReleasedDespiteInheritedDescriptor covers the release of the catalog publication lock. A child
// forked while the lock is held shares the open file description of the lock's descriptor; a release that only closes
// the descriptor leaves the flock in place for as long as that child keeps its copy, and the next publication waits
// for that child to exit although nobody is publishing. Every row publishes a strict subset of a stored catalog, so
// that the merge logs under the lock; at that log write it duplicates the descriptors that hold the lock, the way a
// child forked at that moment inherits them. After the call has returned, whichever way it left, a child started
// through gatewaytest keeps those duplicates while the row observes: a fresh flock of the lock file must be granted at
// once, this process must have no descriptor of the lock file left, and the next publication must run under a held
// lock without waiting.
func TestCatalogLockReleasedDespiteInheritedDescriptor(t *testing.T) {
	tests := map[string]struct {
		exit clrTExit
	}{
		// Catches a release that closes the descriptor without unlocking it first, and a lock file created under another
		// name or mode.
		"success: the catalog lock is free at once after a subset publication while a child forked under the lock keeps its duplicate": {
			exit: clrTReturn,
		},
		// Catches an unlock skipped when the publication fails under the lock.
		"error: the catalog lock is free at once after an oversized publication fails while a child forked under the lock keeps its duplicate": {
			exit: clrTFail,
		},
		// Catches an unlock that only an orderly return reaches; the panic itself must pass through unchanged.
		"error: the catalog lock is free at once after a log write under the lock panics while a child forked under the lock keeps its duplicate": {
			exit: clrTPanic,
		},
		// Catches an unlock skipped when the context ends while the lock is held.
		"success: the catalog lock is free at once after the context is cancelled under the lock while a child forked under the lock keeps its duplicate": {
			exit: clrTCancelInside,
		},
		// Catches a lock that is only closed when the context is found ended right after the flock was granted.
		"error: the catalog lock is free at once after the context ends at the grant of the lock while a child forked under the lock keeps its duplicate": {
			exit: clrTCancelAtGrant,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sandbox, stateDir := clrTNewState(t)
			lockPath := filepath.Join(stateDir, clrTLockName)
			if tt.exit == clrTReturn {
				// The publication creates the lock file itself, so that its name and mode are its own.
				if err := os.Remove(lockPath); err != nil {
					t.Fatalf("fixture: remove the seeded lock file: %v", err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var dups []*os.File
			defer func() { clrTCloseAll(dups) }()
			log := &clrTLog{}
			callCtx := ctx
			// dupErr is a failure to duplicate the lock's descriptors at the grant. The observation there returns it
			// instead of failing the row, so that the publication unwinds its lock first; the row reports it after.
			var dupErr error
			if tt.exit == clrTCancelAtGrant {
				callCtx = clrTUnderLock(ctx, lockPath, func() error {
					if dups, dupErr = clrTDuplicate(lockPath); dupErr != nil {
						return dupErr
					}
					cancel()
					return nil
				})
			} else {
				log.at = func() {
					dups = clrTDuplicateHolders(t, lockPath)
					switch tt.exit {
					case clrTPanic:
						panic(clrTPanicValue)
					case clrTCancelInside:
						cancel()
					}
				}
			}
			built := clrTSubset("")
			if tt.exit == clrTFail {
				built = clrTSubset(strings.Repeat("x", clrTOversizedLabel))
				// The same oversized publication in a state of its own, without any child, is refused with exactly
				// the expected error.
				_, cleanState := clrTNewState(t)
				if _, cleanErr := publishCatalog(t.Context(), cleanState, built, &clrTLog{}); cleanErr == nil || cleanErr.Error() != clrTOversizedRefusal {
					t.Errorf("publishCatalog() of the oversized catalog in a state of its own = %v; want exactly %q", cleanErr, clrTOversizedRefusal)
				}
			}
			before := clrTInventory(t, stateDir)

			var err error
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				_, err = publishCatalog(callCtx, stateDir, built, log)
			}()
			if observeErr := clrTObservation(callCtx); observeErr != nil || dupErr != nil {
				t.Fatalf("UNDETERMINED: fixture: observing the catalog lock = %v, duplicating its descriptors = %v; publishCatalog() = %v, panic %v", observeErr, dupErr, err, panicked)
			}
			if dups == nil {
				t.Fatalf("UNDETERMINED: the publication reached no observation point under the lock (err=%v, panic=%v, log=%q); the release is unobserved", err, panicked, log.String())
			}

			if tt.exit != clrTPanic && panicked != nil {
				t.Errorf("publishCatalog() panicked with %v; want it to return", panicked)
			}
			switch tt.exit {
			case clrTReturn, clrTCancelInside:
				if err != nil {
					t.Errorf("publishCatalog() = %v; want nil", err)
				}
				if diff := gocmp.Diff(clrTPreserved, log.String()); diff != "" {
					t.Errorf("publishCatalog() log (-want +got):\n%s", diff)
				}
				clrTCheckMerged(t, stateDir)
				if tt.exit == clrTReturn {
					clrTCheckLockFile(t, lockPath)
				}
			case clrTCancelAtGrant:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("publishCatalog() whose context ended at the grant = %v; want %v in its chain", err, context.Canceled)
				}
				if log.String() != "" {
					t.Errorf("publishCatalog() whose context ended at the grant logged %q; want nothing", log.String())
				}
				if diff := gocmp.Diff(before, clrTInventory(t, stateDir)); diff != "" {
					t.Errorf("state changed by a publication whose context ended at the grant (-before +after):\n%s", diff)
				}
			case clrTFail:
				if err == nil || err.Error() != clrTOversizedRefusal {
					t.Errorf("publishCatalog() of an oversized catalog = %v; want exactly %q", err, clrTOversizedRefusal)
				}
				if diff := gocmp.Diff(before, clrTInventory(t, stateDir)); diff != "" {
					t.Errorf("state changed by a failed publication (-before +after):\n%s", diff)
				}
			case clrTPanic:
				if panicked != any(clrTPanicValue) {
					t.Errorf("publishCatalog() panicked with %v and returned %v; want the log write's panic %q passed on", panicked, err, clrTPanicValue)
				}
				if diff := gocmp.Diff(before, clrTInventory(t, stateDir)); diff != "" {
					t.Errorf("state changed by a panicked publication (-before +after):\n%s", diff)
				}
			}

			// The call has returned; from here a child keeps the duplicates until it is joined below.
			child := clrTHandOver(t, sandbox, lockPath, dups)
			dups = nil
			if err := clrTProbe(lockPath); err != nil {
				t.Errorf("fresh flock of the catalog lock after publishCatalog() returned, while a child forked under the lock keeps a duplicate of its descriptor = %v; want it granted at once", err)
			}
			clrTNoDescriptors(t, lockPath)
			clrTTakeAgain(t, stateDir, lockPath)
			child.check(t)
		})
	}
}

// TestCatalogLockWaitsForLiveHolder covers the wait that the release must keep. While a child started through
// gatewaytest really holds the catalog lock, a publication waits for it until its context ends, merges and writes
// nothing and reports only the context's end; the holder still excludes a fresh flock afterwards. Once the holder has
// gone, a publication succeeds.
func TestCatalogLockWaitsForLiveHolder(t *testing.T) {
	tests := map[string]struct {
		// cancelled ends the publication's context by cancellation instead of a deadline.
		cancelled bool
	}{
		// Catches a publication that is refused at once instead of waiting, or writes anything while another process
		// holds the lock.
		"error: a publication waits for a live holder until its deadline and changes nothing": {},
		// Catches the same for a publication whose context is cancelled while it waits.
		"error: a publication waits for a live holder until its context is cancelled and changes nothing": {
			cancelled: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sandbox, stateDir := clrTNewState(t)
			lockPath := filepath.Join(stateDir, clrTLockName)
			holder := clrTHold(t, sandbox, lockPath)
			before := clrTInventory(t, stateDir)

			ctx, cancel := context.WithTimeout(t.Context(), clrTWaitLimit)
			defer cancel()
			want := context.DeadlineExceeded
			callCtx := ctx
			if tt.cancelled {
				// The handshake: the publication's context is cancelled at its first consultation made after it met the
				// holder, so the cancellation lands while it waits, whatever the scheduling.
				want = context.Canceled
				inner, innerCancel := context.WithCancel(ctx)
				defer innerCancel()
				contended := &clrTContendCtx{Context: inner, path: lockPath, onContended: innerCancel}
				callCtx = contended
				defer func() {
					if !contended.fired {
						t.Errorf("the publication never consulted its context after meeting the holder; want it waiting for the lock")
					}
				}()
			}
			log := &clrTLog{}
			_, err := publishCatalog(callCtx, stateDir, clrTSubset(""), log)
			if !errors.Is(err, want) || err.Error() != want.Error() {
				t.Errorf("publishCatalog() while another process holds the catalog lock = %v; want exactly %v", err, want)
			}
			if log.String() != "" {
				t.Errorf("publishCatalog() logged %q while another process held the catalog lock; want nothing", log.String())
			}
			if err := clrTProbe(lockPath); !errors.Is(err, unix.EWOULDBLOCK) {
				t.Errorf("fresh flock of the catalog lock after the waiting call returned, while the holder has not left = %v; want it refused", err)
			}
			if diff := gocmp.Diff(before, clrTInventory(t, stateDir)); diff != "" {
				t.Errorf("state changed by a publication that waited for a live holder (-before +after):\n%s", diff)
			}

			holder.check(t)
			if err := clrTProbe(lockPath); err != nil {
				t.Errorf("fresh flock of the catalog lock after the holder left = %v; want it granted", err)
			}
			takeCtx, takeCancel := context.WithTimeout(t.Context(), clrTTakeLimit)
			defer takeCancel()
			if _, err := publishCatalog(takeCtx, stateDir, clrTSubset(""), &clrTLog{}); err != nil {
				t.Errorf("publishCatalog() after the holder left = %v; want nil", err)
			}
			clrTCheckMerged(t, stateDir)
		})
	}
}

// TestCatalogLockPendingTakerAcquiresAfterRelease covers the other half of the wait: a waiting publication takes the
// lock once its holder releases it. While a child started through gatewaytest really holds the catalog lock, a taker
// child runs a subset publication. The taker reports "contended" at the first consultation of its context made while
// it has the lock file open, holds no flock of it and a fresh flock is refused: it has met the holder. Only then does
// the row release the holder. The taker must then take the lock, report the merge's log write under a lock it holds
// itself and publish. Its own context ends at clrTTakerWait, and its runner kills and reaps it at clrTTakerLimit.
func TestCatalogLockPendingTakerAcquiresAfterRelease(t *testing.T) {
	tests := map[string]struct{}{
		// Catches a waiting publication that never tries the lock again after its first refusal.
		"success: a publication that met a live holder takes the catalog lock and publishes once the holder releases it": {},
	}
	for name := range tests {
		t.Run(name, func(t *testing.T) {
			sandbox, stateDir := clrTNewState(t)
			lockPath := filepath.Join(stateDir, clrTLockName)
			holder := clrTHold(t, sandbox, lockPath)
			taker := clrTStart(t, sandbox, clrTTakerHelper, nil, clrTTakerLimit, stateDir)
			if !taker.await(func(line string) bool { return line == "contended" }) {
				err := taker.join()
				t.Fatalf("the taker did not report meeting the holder (lines=%q, run=%v, stderr=%s); want it waiting for the catalog lock", taker.lines, err, taker.stderr.String())
			}
			holder.check(t)
			runErr := taker.join()
			want := []string{"contended", "witness held", "returned <nil>"}
			if diff := gocmp.Diff(want, clrTReports(taker.lines)); diff != "" || runErr != nil {
				t.Errorf("the taker after the holder released the catalog lock (-want +got reports):\n%s\nall lines: %q\nrun: %v\nstderr: %s", diff, taker.lines, runErr, taker.stderr.String())
			}
			clrTCheckMerged(t, stateDir)
		})
	}
}

// clrTStored is the stored catalog of every row: two rows of one provider.
const clrTStored = `{"schemaVersion":4,"source":"stored","updatedAt":"2026-01-01T00:00:00.000Z","writtenBy":"0.57.0","providers":{"lockprov":{"ready":true}},"codexReadiness":null,"models":[{"slug":"model-a","id":"model-a","label":"Model A","provider":"lockprov"},{"slug":"model-b","id":"model-b","label":"Model B","provider":"lockprov"}]}` + "\n"

// clrTNewState returns a private sandbox, with its ancestors' links resolved, and the state directory inside it, which
// holds the stored catalog and the permanent lock file.
func clrTNewState(t *testing.T) (sandbox, stateDir string) {
	t.Helper()
	sandbox, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture: resolve the sandbox: %v", err)
	}
	stateDir = filepath.Join(sandbox, "state")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatalf("fixture: create the state directory: %v", err)
	}
	for name, data := range map[string]string{catalogFileName: clrTStored, clrTLockName: ""} {
		if err := os.WriteFile(filepath.Join(stateDir, name), []byte(data), 0o600); err != nil {
			t.Fatalf("fixture: write %s: %v", name, err)
		}
	}
	return sandbox, stateDir
}

// clrTSubset returns a built catalog that holds only model-a of the stored catalog, labelled with label when it is
// not empty.
func clrTSubset(label string) gwcatalog.Catalog {
	if label == "" {
		label = "Model A"
	}
	return gwcatalog.Catalog{
		SchemaVersion: 4,
		Source:        "built",
		UpdatedAt:     "2026-01-02T00:00:00.000Z",
		WrittenBy:     "0.57.0",
		Providers:     map[string]gwcatalog.Readiness{},
		Models:        []gwcatalog.Model{{Slug: "model-a", ID: "model-a", Label: label, Provider: "lockprov"}},
	}
}

// clrTCheckMerged requires the stored catalog to be the built subset with the stored model-b preserved after it: its
// source is the built catalog's and its model ids are model-a and model-b, in that order.
func clrTCheckMerged(t *testing.T, stateDir string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(stateDir, catalogFileName))
	if err != nil {
		t.Fatalf("read the published catalog: %v", err)
	}
	var doc struct {
		Source string `json:"source"`
		Models []struct {
			ID string `json:"id"`
		} `json:"models"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decode the published catalog %s: %v", data, err)
	}
	var ids []string
	for _, model := range doc.Models {
		ids = append(ids, model.ID)
	}
	type merged struct {
		Source string
		IDs    []string
	}
	if diff := gocmp.Diff(merged{Source: "built", IDs: []string{"model-a", "model-b"}}, merged{Source: doc.Source, IDs: ids}); diff != "" {
		t.Errorf("published catalog (-want +got):\n%s\ncatalog: %s", diff, data)
	}
}

// clrTCheckLockFile requires the lock file a publication created to carry its permanent name and mode.
func clrTCheckLockFile(t *testing.T, lockPath string) {
	t.Helper()
	info, err := os.Lstat(lockPath)
	if err != nil {
		t.Errorf("catalog lock %s after the first publication: %v; want a regular file", clrTLockName, err)
		return
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != clrTLockMode {
		t.Errorf("catalog lock %s = %v; want a regular file with mode %v", clrTLockName, info.Mode(), clrTLockMode)
	}
}

// clrTLog is the publication's log. Its first write calls at, if set, under the lock.
type clrTLog struct {
	at     func()
	called bool
	buf    bytes.Buffer
}

func (l *clrTLog) Write(p []byte) (int, error) {
	l.buf.Write(p)
	if !l.called && l.at != nil {
		l.called = true
		l.at()
	}
	return len(p), nil
}

func (l *clrTLog) String() string { return l.buf.String() }

// clrTInventory describes every entry of dir by its kind, mode, size and digest.
func clrTInventory(t *testing.T, dir string) map[string]string {
	t.Helper()
	inventory := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		desc := fmt.Sprintf("%v size %d", info.Mode(), info.Size())
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			desc += " sha256 " + hex.EncodeToString(sum[:])
		}
		inventory[path] = desc
		return nil
	})
	if err != nil {
		t.Fatalf("fixture: inventory %s: %v", dir, err)
	}
	return inventory
}

// clrTProbe tries a nonblocking exclusive flock of the lock file at path on a fresh descriptor, as the next
// publication would. A flock it is granted is unlocked before the descriptor is closed.
func clrTProbe(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := clrTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return clrTFlock(fd, unix.LOCK_UN)
}

// clrTFlock calls flock, repeating the call only while it is interrupted.
func clrTFlock(fd, how int) error {
	for {
		if err := unix.Flock(fd, how); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// clrTDescriptorsOf returns the numbers of this process's descriptors that refer to the file at path.
func clrTDescriptorsOf(path string) ([]int, error) {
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

// clrTHolders returns the numbers of this process's descriptors that refer to path and hold its flock. It is called
// only while a fresh flock of path is refused: a duplicate of the holder's open file description is then granted the
// flock that description already holds, without waiting and without any change, and a duplicate of any other
// description is refused, so the probe takes nothing. A failed duplication, or a flock of a duplicate that is neither
// granted nor refused as contended, is returned after the duplicate is closed.
func clrTHolders(path string) ([]int, error) {
	numbers, err := clrTDescriptorsOf(path)
	if err != nil {
		return nil, err
	}
	var holders []int
	for _, fd := range numbers {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			return nil, fmt.Errorf("duplicate descriptor %d of %s for inspection: %w", fd, path, err)
		}
		err = clrTFlock(dup, unix.LOCK_EX|unix.LOCK_NB)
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

// clrTDuplicate returns a duplicate of every descriptor of this process that holds the flock of path: what a child
// forked at this moment inherits of the lock. It requires the lock to be held. It returns its failures instead of
// failing the row, because it runs inside the publication; on a failure it closes the duplicates it made and nothing
// else.
func clrTDuplicate(path string) ([]*os.File, error) {
	switch err := clrTProbe(path); {
	case err == nil:
		return nil, fmt.Errorf("fresh flock of %s where the catalog lock should be held was granted; want it refused", path)
	case !errors.Is(err, unix.EWOULDBLOCK):
		return nil, fmt.Errorf("fresh flock of %s where the catalog lock should be held: %w; want it refused", path, err)
	}
	holders, err := clrTHolders(path)
	if err != nil {
		return nil, fmt.Errorf("list this process's descriptors of %s: %w", path, err)
	}
	var dups []*os.File
	for _, fd := range holders {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			clrTCloseAll(dups)
			return nil, fmt.Errorf("duplicate descriptor %d: %w", fd, err)
		}
		dups = append(dups, os.NewFile(uintptr(dup), fmt.Sprintf("duplicate of descriptor %d", fd)))
	}
	if len(dups) == 0 {
		return nil, fmt.Errorf("no descriptor of this process holds the flock of %s while it is held", path)
	}
	return dups, nil
}

// clrTDuplicateHolders is clrTDuplicate for the merge's log write, where failing the row at once leaves the lock to the
// publication's own deferred release.
func clrTDuplicateHolders(t *testing.T, path string) []*os.File {
	t.Helper()
	dups, err := clrTDuplicate(path)
	if err != nil {
		t.Fatalf("UNDETERMINED: fixture: %v", err)
	}
	return dups
}

// clrTCloseAll closes every file of files.
func clrTCloseAll(files []*os.File) {
	for _, file := range files {
		_ = file.Close()
	}
}

// clrTNoDescriptors requires this process to have no descriptor of the lock file at path left.
func clrTNoDescriptors(t *testing.T, path string) {
	t.Helper()
	left, err := clrTDescriptorsOf(path)
	if err != nil {
		t.Fatalf("fixture: list this process's descriptors of %s: %v", path, err)
	}
	if len(left) != 0 {
		t.Errorf("this process still has descriptors %v of the catalog lock after publishCatalog() returned; want the lock's descriptor closed", left)
	}
}

// clrTTakeAgain makes the next subset publication in this process and requires it to log its merge under a held lock
// without waiting and to succeed. A lock left held makes it end on its context at clrTTakeLimit instead.
func clrTTakeAgain(t *testing.T, stateDir, lockPath string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), clrTTakeLimit)
	defer cancel()
	witness := "not reached"
	log := &clrTLog{at: func() {
		switch err := clrTProbe(lockPath); {
		case errors.Is(err, unix.EWOULDBLOCK):
			witness = "refused"
		case err == nil:
			witness = "granted"
		default:
			witness = err.Error()
		}
	}}
	if _, err := publishCatalog(ctx, stateDir, clrTSubset(""), log); err != nil || witness != "refused" {
		t.Errorf("the next publishCatalog(), made while a child forked under the earlier lock keeps its duplicate = %v with the fresh flock inside it %s; want nil after a refused fresh flock", err, witness)
	}
	clrTCheckMerged(t, stateDir)
}

// clrTChild is a helper child started through gatewaytest whose input the row ends and whose output lines it reads.
type clrTChild struct {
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

// clrTHandOver starts the inheriting child in sandbox with dups, waits until it reports holding all of them and then
// closes this process's own copies, so that from then on the child alone keeps them. Its join is registered at once.
func clrTHandOver(t *testing.T, sandbox, path string, dups []*os.File) *clrTChild {
	t.Helper()
	defer clrTCloseAll(dups)
	c := clrTStart(t, sandbox, clrTInheritorHelper, dups, clrTHolderLimit, path, strconv.Itoa(len(dups)))
	holding := func(line string) bool {
		// The output arrives only after the runner started the child, so its process is known by now.
		return c.cmd.Process != nil && line == fmt.Sprintf("holding %d %d", c.cmd.Process.Pid, len(dups))
	}
	if c.await(holding) {
		return c
	}
	err := c.join()
	t.Fatalf("UNDETERMINED: the child did not report holding %d duplicates of %s (lines=%q, run=%v, stderr=%s)", len(dups), path, c.lines, err, c.stderr.String())
	return nil
}

// clrTStart starts helper with its scratch directory in sandbox, with args, the extra descriptors after the fixture's
// working directory and the runner's limit, at which the runner kills and reaps the child, and registers its join as
// a cleanup at once.
func clrTStart(t *testing.T, sandbox, helper string, extra []*os.File, limit time.Duration, args ...string) *clrTChild {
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
	c := &clrTChild{cmd: cmd, input: input, feed: feed, recv: recv, scanner: bufio.NewScanner(recv), done: make(chan error, 1), count: len(extra)}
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
func (c *clrTChild) await(match func(string) bool) bool {
	for c.scanner.Scan() {
		line := c.scanner.Text()
		c.lines = append(c.lines, line)
		if match(line) {
			return true
		}
	}
	return false
}

// join ends the child's input, reads the rest of its output and waits for its runner. Later calls return the result
// of the first.
func (c *clrTChild) join() error {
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

// check joins the child and requires it to have kept every duplicate until its input ended.
func (c *clrTChild) check(t *testing.T) {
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

// clrTHold makes a child started through gatewaytest the live holder of the catalog lock at path: this process takes
// the flock on a fresh descriptor of the lock file, which the fixture seeded, hands the descriptor to the child and
// closes its own copy.
func clrTHold(t *testing.T, sandbox, path string) *clrTChild {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("fixture: open the catalog lock %s: %v", path, err)
	}
	lock := os.NewFile(uintptr(fd), path)
	if err := clrTFlock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		t.Fatalf("fixture: lock the catalog lock %s: %v", path, err)
	}
	holder := clrTHandOver(t, sandbox, path, []*os.File{lock})
	if err := clrTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("UNDETERMINED: fresh flock of the catalog lock while the child holds it = %v; want it refused", err)
	}
	return holder
}

// clrTInheritorChild is the inheriting child. Its arguments are a path and a count. It finds the descriptors it was
// started with that refer to the path and, only if there are count of them, reports "holding <pid> <count>" and reads
// its input until it ends. It then reports "kept <count>" if the same descriptors still refer to the path, and closes
// them. It takes no lock and starts no process.
func clrTInheritorChild(t testing.TB, args []string) {
	if len(args) != 2 {
		t.Fatalf("%s arguments = %q", clrTInheritorHelper, args)
	}
	count, err := strconv.Atoi(args[1])
	if err != nil {
		t.Fatal(err)
	}
	held, err := clrTDescriptorsOf(args[0])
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
	still, err := clrTDescriptorsOf(args[0])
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

// clrTLockCtx is a context whose Err runs hook once, at the first call made while this process holds the flock of
// path. The publication calls Err on its own goroutine, right after the flock is granted, so the hook runs
// synchronously inside the publication, while the lock's owner cannot unwind. A non-nil result of the hook is what
// that Err call returns.
//
// A lock file or state directory that does not exist yet means the lock is not held. Any other failure of the
// observation itself is recorded in observeErr, returned by that Err call and ends the observation; clrTObservation
// reports it, so that the row tells it apart from a cancellation or from the publication's own error. ran records
// that the hook ran.
type clrTLockCtx struct {
	context.Context
	path       string
	hook       func() error
	mu         sync.Mutex
	fired      bool
	ran        bool
	observeErr error
}

// clrTUnderLock returns parent with hook attached as clrTLockCtx describes.
func clrTUnderLock(parent context.Context, path string, hook func() error) context.Context {
	return &clrTLockCtx{Context: parent, path: path, hook: hook}
}

func (c *clrTLockCtx) Err() error {
	c.mu.Lock()
	fire := false
	if !c.fired {
		held, err := clrTHeldHereErr(c.path)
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
func (c *clrTLockCtx) state() (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ran, c.observeErr
}

// clrTObservation returns the failure of the observation of ctx, a context made by clrTUnderLock, if it had one; ctx
// may be any other context, which observes nothing.
func clrTObservation(ctx context.Context) error {
	c, ok := ctx.(*clrTLockCtx)
	if !ok {
		return nil
	}
	_, err := c.state()
	return err
}

// clrTContendCtx is a context whose Err and Done call onContended once, at the first call made after the publication
// met another holder of the lock (clrTContendedHere). The publication calls both on its own goroutine.
type clrTContendCtx struct {
	context.Context
	path        string
	onContended func()
	mu          sync.Mutex
	fired       bool
}

func (c *clrTContendCtx) Done() <-chan struct{} {
	c.observe()
	return c.Context.Done()
}

func (c *clrTContendCtx) Err() error {
	c.observe()
	return c.Context.Err()
}

func (c *clrTContendCtx) observe() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.fired && clrTContendedHere(c.path) {
		c.fired = true
		c.onContended()
	}
}

// clrTHeldHereErr reports whether a fresh flock of the lock file at path is refused while one of this process's
// descriptors of it holds the flock. A lock file or state directory that does not exist, or a free lock, is not held;
// any other failure to probe the lock or to list this process's descriptors is returned.
func clrTHeldHereErr(path string) (bool, error) {
	switch err := clrTProbe(path); {
	case err == nil, errors.Is(err, unix.ENOENT):
		return false, nil
	case !errors.Is(err, unix.EWOULDBLOCK):
		return false, fmt.Errorf("probe the catalog lock %s: %w", path, err)
	}
	holders, err := clrTHolders(path)
	if err != nil {
		return false, fmt.Errorf("list this process's descriptors of %s: %w", path, err)
	}
	return len(holders) > 0, nil
}

// clrTHeldHere is clrTHeldHereErr for the witnesses of the next publication and of the taker child: a failed
// observation is no witness.
func clrTHeldHere(path string) bool {
	held, err := clrTHeldHereErr(path)
	return err == nil && held
}

// clrTContendedHere reports whether this process has the lock file at path open, none of its descriptors of it holds
// the flock, and a fresh flock is refused: a call of this process has met another holder of the lock. It takes nothing
// as long as that other holder keeps the lock.
func clrTContendedHere(path string) bool {
	numbers, err := clrTDescriptorsOf(path)
	if err != nil || len(numbers) == 0 {
		return false
	}
	if err := clrTProbe(path); !errors.Is(err, unix.EWOULDBLOCK) {
		return false
	}
	holders, err := clrTHolders(path)
	return err == nil && len(holders) == 0
}

// clrTReports keeps the lines the taker child reports, dropping what the test binary itself prints after the helper
// returns, such as its PASS line.
func clrTReports(lines []string) []string {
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

// clrTTakerChild is the taker child. Its one argument is the state directory, inside its sandbox. It makes one subset
// publication whose context reports "contended" once, as clrTContendCtx detects it, and whose merge's log write
// reports "witness held" when this process holds the lock then. It then reports "returned <error>".
func clrTTakerChild(t testing.TB, args []string) {
	if len(args) != 1 {
		t.Fatalf("%s arguments = %q", clrTTakerHelper, args)
	}
	stateDir := args[0]
	sandbox := os.Getenv("MODEL_GATEWAY_TEST_SANDBOX")
	if rel, err := filepath.Rel(sandbox, stateDir); !filepath.IsAbs(sandbox) || !filepath.IsAbs(stateDir) || filepath.Clean(stateDir) != stateDir || err != nil || !filepath.IsLocal(rel) {
		t.Fatalf("%s: path %q lies outside the sandbox %q", clrTTakerHelper, stateDir, sandbox)
	}
	lockPath := filepath.Join(stateDir, clrTLockName)
	var mu sync.Mutex
	report := func(line string) {
		mu.Lock()
		defer mu.Unlock()
		if _, err := fmt.Fprintln(os.Stdout, line); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), clrTTakerWait)
	defer cancel()
	takerCtx := &clrTContendCtx{Context: ctx, path: lockPath, onContended: func() { report("contended") }}
	log := &clrTLog{at: func() {
		if clrTHeldHere(lockPath) {
			report("witness held")
		}
	}}
	_, err := publishCatalog(takerCtx, stateDir, clrTSubset(""), log)
	report(fmt.Sprintf("returned %v", err))
}
