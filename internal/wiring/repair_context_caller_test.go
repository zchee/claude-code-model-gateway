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

package wiring

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

// repairCallerTRefused is what a row's settings replacement returns for file, a path it did not expect, without
// touching that path.
func repairCallerTRefused(file string) error {
	return fmt.Errorf("the test refused a settings replacement of %s, a path the row did not expect", file)
}

// repairCallerTLookup marks a call of the store's home lookup in a repairCallerTLog.
const repairCallerTLookup = "<home lookup>"

// repairCallerTLog records, in order, the home lookups and the settings replacements one repair makes.
type repairCallerTLog struct {
	mu sync.Mutex
	// events holds repairCallerTLookup for each home lookup and the path given to each settings replacement.
	events []string
	// ended reports that a home lookup canceled the caller.
	ended bool
}

func (l *repairCallerTLog) snapshot() (events []string, ended bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events), l.ended
}

// repairCallerTSplit returns how many home lookups came before the first settings replacement, and the path of every
// settings replacement in order.
func repairCallerTSplit(events []string) (lookups int, replaced []string) {
	for _, e := range events {
		switch {
		case e != repairCallerTLookup:
			replaced = append(replaced, e)
		case len(replaced) == 0:
			lookups++
		}
	}
	return lookups, replaced
}

// repairCallerTArm gives the fixture's store a home lookup and a settings replacement that record into rec. The home
// lookup returns the fixture's home on every call; on call endAt (never when endAt is 0) it cancels the caller first.
// The replacement records the path it is given, delegates the local settings to the real settings replacement, and
// refuses any other path before anything opens it. Both are installed after the fixture is built, so the lookups the
// fixture itself makes are not recorded.
func repairCallerTArm(f *repairCtxTFixture, rec *repairCallerTLog, endAt int, cancel context.CancelFunc) {
	home, project, local := f.home, f.project, f.local
	f.store.Paths = paths.New(repairCtxTLookup, func() (string, error) {
		rec.mu.Lock()
		rec.events = append(rec.events, repairCallerTLookup)
		lookups, _ := repairCallerTSplit(rec.events)
		end := endAt > 0 && !rec.ended && len(rec.events) == lookups && lookups == endAt
		rec.ended = rec.ended || end
		rec.mu.Unlock()
		if end {
			cancel()
		}
		return home, nil
	}, func() (string, error) { return project, nil })
	f.store.Replace = func(file string, edit func([]byte) ([]byte, error)) error {
		rec.mu.Lock()
		rec.events = append(rec.events, file)
		rec.mu.Unlock()
		if file != local {
			return repairCallerTRefused(file)
		}
		return atomicfile.ReplaceSettings(file, edit)
	}
}

// repairCallerTCalibrate runs the repair with a live caller on a fresh fixture seeded like the home lookup rows, and
// returns how many home lookups it made before its first settings replacement: the last of them is the one the
// ending row cancels in. ok is false, with the reason reported, when that point cannot be found.
func repairCallerTCalibrate(t *testing.T) (lookups int, ok bool) {
	t.Helper()
	f := repairCtxTNew(t, repairCtxTOrphan, repairCtxTCleaned)
	rec := &repairCallerTLog{}
	repairCallerTArm(&f, rec, 0, func() {})
	result := repairCtxTCall(func() error { return f.store.RepairContext(t.Context(), func(string) {}) })
	events, _ := rec.snapshot()
	lookups, replaced := repairCallerTSplit(events)
	switch {
	case result.panicked != nil:
		t.Errorf("the live run that finds the home lookup to end the caller in panicked: %v", result.panicked)
	case result.err != nil:
		t.Errorf("the live run that finds the home lookup to end the caller in returned %v", result.err)
	case len(replaced) == 0:
		t.Errorf("fixture assumption unmet: the live run started no settings replacement; events %q", events)
	case lookups == 0:
		t.Errorf("fixture assumption unmet: no home lookup preceded the live run's settings replacement; events %q", events)
	default:
		return lookups, true
	}
	return 0, false
}

// repairCallerTNames lists, sorted, the names in each directory the home lookup rows watch, through handles opened
// before the call, so that a row can tell whether the call created or left anything there.
func repairCallerTNames(f repairCtxTFixture, home *os.Root) map[string][]string {
	dirs := []struct {
		label string
		root  *os.Root
		name  string
	}{
		{"project", f.projectDir, "."},
		{"project/.claude", f.projectDir, ".claude"},
		{"home/.claude", home, ".claude"},
		{"state", f.stateDir, "."},
	}
	names := make(map[string][]string, len(dirs))
	for _, d := range dirs {
		names[d.label] = repairCallerTList(d.root, d.name)
	}
	return names
}

// repairCallerTList is the sorted names in the directory name of root, or a description of the failed listing.
func repairCallerTList(root *os.Root, name string) []string {
	dir, err := root.Open(name)
	if err != nil {
		return []string{fmt.Sprintf("<listing failed: %v>", err)}
	}
	defer func() { _ = dir.Close() }()
	info, err := dir.Stat()
	if err != nil || !info.IsDir() {
		return []string{fmt.Sprintf("<listing failed: %s is not a directory: %v>", name, err)}
	}
	entries, err := dir.Readdirnames(-1)
	if err != nil {
		return []string{fmt.Sprintf("<listing failed: %v>", err)}
	}
	slices.Sort(entries)
	return entries
}

func TestRepairContextHomeLookupEndsCaller(t *testing.T) {
	tests := map[string]struct {
		// end cancels the caller inside the home lookup that a live run of the same fixture made last before its
		// settings replacement; that lookup resolves the forms of the repair's readiness hook.
		end bool
	}{
		// The control: with the caller live, the same fixture reaches the settings replacement after that lookup and
		// cleans the orphan, so the other row ends the caller at a point the repair really passes.
		"success: a live caller gets the leftover local orphan cleaned": {},
		// Catches a repair that does not look at its caller again after resolving its hook's forms through the home
		// lookup, and so starts the settings replacement for a caller that has ended.
		"error: a caller ended by the home lookup gets the cancellation and no settings replacement": {end: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			endAt := 0
			if tt.end {
				var ok bool
				if endAt, ok = repairCallerTCalibrate(t); !ok {
					return
				}
			}
			f := repairCtxTNew(t, repairCtxTOrphan, repairCtxTCleaned)
			home, err := os.OpenRoot(f.home)
			if err != nil {
				t.Fatalf("fixture setup: %v", err)
			}
			t.Cleanup(func() { _ = home.Close() })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rec := &repairCallerTLog{}
			repairCallerTArm(&f, rec, endAt, cancel)
			before := repairCallerTNames(f, home)
			reports := &repairCtxTReports{observe: func(int) string {
				return repairCtxTObserve(f.projectDir, repairCtxTLocalName, repairCtxTCleaned)
			}}
			result := repairCtxTCall(func() error { return f.store.RepairContext(ctx, reports.report) })
			events, ended := rec.snapshot()
			lookups, replaced := repairCallerTSplit(events)
			lines, observed := reports.snapshot()
			if tt.end {
				if result.panicked == nil && !ended {
					t.Errorf("fixture assumption unmet: the repair made fewer than the %d home lookups of its live run before a settings replacement; events %q", endAt, events)
				}
				repairCtxTCheckErr(t, result, context.Canceled)
				repairCtxTCheck(t, "settings replacements started", []string(nil), replaced)
				repairCtxTCheck(t, "receipts", []string(nil), lines)
				repairCtxTCheck(t, "local settings", repairCtxTOrphan, repairCtxTObserve(f.projectDir, repairCtxTLocalName, repairCtxTOrphan))
				repairCtxTCheck(t, "names in the watched directories", before, repairCallerTNames(f, home))
			} else {
				if result.panicked == nil && len(replaced) > 0 && lookups == 0 {
					t.Errorf("fixture assumption unmet: no home lookup preceded the settings replacement; events %q", events)
				}
				repairCtxTCheckErr(t, result, nil)
				repairCtxTCheck(t, "settings replacements started", []string{f.local}, replaced)
				repairCtxTCheck(t, "receipts", []string{f.repaired()}, lines)
				repairCtxTCheck(t, "local settings seen by each receipt", []string{repairCtxTCleaned}, observed)
				repairCtxTCheck(t, "local settings", repairCtxTCleaned, repairCtxTObserve(f.projectDir, repairCtxTLocalName, repairCtxTCleaned))
			}
			repairCtxTCheck(t, "shared settings", repairCtxTCleaned, repairCtxTObserve(f.projectDir, repairCtxTSharedName, repairCtxTCleaned))
			repairCtxTCheck(t, "registry", f.stale, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.stale))
		})
	}
}

func TestRepairContextRetriedEditAfterCallerEnded(t *testing.T) {
	tests := map[string]struct {
		// end cancels the caller in the retried edit's callback, immediately before the repair's edit runs on the
		// malformed intervening bytes.
		end bool
	}{
		// The control: with the caller live, the retried edit is handed the malformed intervening bytes and the
		// repair reports their parse failure, so the other row ends the caller where that parse would happen.
		"error: a live caller gets the parse failure of malformed intervening local settings": {},
		// Catches a repair whose validated edit parses the bytes it is handed before it looks at the caller, so a
		// retried edit after the caller ended reports the parse failure of the intervening bytes instead of the
		// cancellation.
		"error: a caller ended before the retried edit gets the cancellation, not the parse failure": {end: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := repairCtxTNew(t, repairCtxTOrphan, repairCtxTOrphan)
			// Wrapping either error is allowed, even with the file's path; only this prefix of the parse diagnostic,
			// without its byte offset, is fixed.
			diagnostic := "Could not read " + f.local + ": invalid JSON"
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reports := &repairCtxTReports{}
			var (
				attempts       []repairCtxTAttempt
				otherFiles     []string
				liveChanged    bool
				overwriteError error
			)
			f.store.Replace = func(file string, edit func([]byte) ([]byte, error)) error {
				if file != f.local {
					// A path the row does not expect is recorded and refused before anything opens, creates or changes it.
					otherFiles = append(otherFiles, file)
					return repairCallerTRefused(file)
				}
				return atomicfile.ReplaceSettings(file, func(old []byte) ([]byte, error) {
					lines, _ := reports.snapshot()
					seen := repairCtxTAttempt{
						Old:      string(old),
						Registry: repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.stale),
						Shared:   repairCtxTObserve(f.projectDir, repairCtxTSharedName, repairCtxTOrphan),
						Receipts: lines,
						Live:     ctx.Err() == nil,
					}
					if len(attempts) == 0 {
						// Another writer leaves malformed bytes after the first edit and before its candidate goes
						// back to the replacement, which then finds the file changed and calls the edit again.
						data, err := edit(old)
						liveChanged = err == nil && !bytes.Equal(data, old)
						overwriteError = repairCtxTOverwrite(f.projectDir, repairCtxTLocalName, repairCtxTMalformed)
						attempts = append(attempts, seen)
						return data, err
					}
					if tt.end && len(attempts) == 1 {
						cancel()
					}
					data, err := edit(old)
					seen.Authorized = err == nil && !bytes.Equal(data, old)
					attempts = append(attempts, seen)
					return data, err
				})
			}
			result := repairCtxTCall(func() error { return f.store.RepairContext(ctx, reports.report) })
			if result.panicked == nil {
				switch {
				case len(attempts) == 0:
					t.Errorf("the repair returned %v without running the local settings edit with a live caller", result.err)
				case overwriteError != nil:
					t.Errorf("fixture assumption unmet: overwriting the local settings during the first edit failed: %v", overwriteError)
				case !liveChanged:
					t.Errorf("the live first edit authorized no change to an eligible orphan")
				case len(attempts) < 2:
					t.Errorf("fixture assumption unmet: the settings replacement did not call the edit again after the local file changed under it")
				}
			}
			if len(attempts) >= 2 {
				want := repairCtxTAttempt{Old: repairCtxTMalformed, Registry: f.stale, Shared: repairCtxTOrphan, Live: true}
				repairCtxTCheck(t, "the retried edit attempt", want, attempts[1])
			}
			if tt.end {
				repairCtxTCheckErr(t, result, context.Canceled)
				if result.err != nil && strings.Contains(result.err.Error(), diagnostic) {
					t.Errorf("the repair returned %q, which reports the parse failure (%q) of bytes it should not have parsed", result.err, diagnostic)
				}
			} else {
				switch {
				case result.panicked != nil:
					t.Errorf("the repair panicked: %v", result.panicked)
				case result.err == nil || errors.Is(result.err, context.Canceled) || !strings.Contains(result.err.Error(), diagnostic):
					t.Errorf("the repair returned %v; want the parse failure of the malformed local settings, containing %q", result.err, diagnostic)
				}
			}
			lines, _ := reports.snapshot()
			repairCtxTCheck(t, "receipts", []string(nil), lines)
			repairCtxTCheck(t, "settings replacements started for other files", []string(nil), otherFiles)
			repairCtxTCheck(t, "registry", f.stale, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.stale))
			repairCtxTCheck(t, "local settings", repairCtxTMalformed, repairCtxTObserve(f.projectDir, repairCtxTLocalName, repairCtxTMalformed))
			repairCtxTCheck(t, "shared settings", repairCtxTOrphan, repairCtxTObserve(f.projectDir, repairCtxTSharedName, repairCtxTOrphan))
		})
	}
}
