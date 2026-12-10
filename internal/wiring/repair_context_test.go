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

package wiring

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// The settings and registry bytes the cancellable repair rows seed and expect. Every value is compared with the raw
// file, never with decoded JSON.
const (
	// repairCtxTWiredLocal is local settings routed to the gateway's default endpoint for port 49123.
	repairCtxTWiredLocal = `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123"}}`
	// repairCtxTOrphan is settings left with the gateway's discovery switch and no endpoint.
	repairCtxTOrphan = `{"env":{"CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}`
	// repairCtxTKeptOrphan is a still-eligible orphan with a member the user owns.
	repairCtxTKeptOrphan = `{"keep":true,"env":{"CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}`
	// repairCtxTCleaned is repairCtxTOrphan after its only owned entries are removed.
	repairCtxTCleaned = `{}`
	// repairCtxTMalformed is local settings that do not parse.
	repairCtxTMalformed = `{`
	// repairCtxTAbsent stands for a file that does not exist in an observation.
	repairCtxTAbsent = "<absent>"
	// repairCtxTPort is the public port the fixture's environment selects.
	repairCtxTPort = "49123"
)

// repairCtxTFixture is one temporary home and project. Every file the rows read or write is one the fixture created,
// and every observation goes through a directory handle opened before the repair runs.
type repairCtxTFixture struct {
	store Store
	// home is the temporary home; project is the project directory; missing is a child of it that does not exist.
	home, project, missing string
	// local is the absolute local settings path the repair reports.
	local string
	// stale is the seeded registry, whose one entry is missing; appended is the registry after the project is
	// recorded behind the pruned entry. Both are fixed before any call, so no callback has to build them.
	stale, appended string
	// projectDir holds the project directory and stateDir the gateway state directory, both opened before any call.
	projectDir, stateDir *os.Root
}

// The names of the observed files, relative to the directory handle that holds them.
const (
	repairCtxTLocalName    = ".claude/settings.local.json"
	repairCtxTSharedName   = ".claude/settings.json"
	repairCtxTRegistryName = "wired-projects.json"
)

// repairCtxTQuote quotes a path as a JSON string without the production encoder. It accepts only bytes that need no
// escape in any JSON encoder, so that the quoted form is the only possible one.
func repairCtxTQuote(t testing.TB, p string) string {
	t.Helper()
	for i := range len(p) {
		c := p[i]
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		for _, allowed := range []byte("/._-+,=@~!#$%()^{}[] ") {
			ok = ok || c == allowed
		}
		if !ok {
			t.Fatalf("fixture assumption unmet: temporary path %q holds byte %q, which a JSON encoder may escape", p, c)
		}
	}
	return `"` + p + `"`
}

// repairCtxTNew creates the fixture with the given local and shared settings bytes (repairCtxTAbsent leaves a file
// missing) and the stale registry.
func repairCtxTNew(t *testing.T, local, shared string) repairCtxTFixture {
	t.Helper()
	home, project := t.TempDir(), t.TempDir()
	for _, dir := range []string{filepath.Join(project, ".claude"), filepath.Join(home, ".claude", "claude-model-gateway")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("fixture setup: %v", err)
		}
	}
	f := repairCtxTOpen(t, home, project, repairCtxTLookup)
	seeds := []struct {
		dir  *os.Root
		name string
		data string
	}{
		{f.projectDir, repairCtxTLocalName, local},
		{f.projectDir, repairCtxTSharedName, shared},
		{f.stateDir, repairCtxTRegistryName, f.stale},
	}
	for _, s := range seeds {
		if s.data == repairCtxTAbsent {
			continue
		}
		if err := s.dir.WriteFile(s.name, []byte(s.data), 0o600); err != nil {
			t.Fatalf("fixture setup: %v", err)
		}
	}
	return f
}

// repairCtxTLookup is the store's whole environment in every row: the gateway port the wired
// local settings point at, and nothing else.
func repairCtxTLookup(key string) (string, bool) {
	if key == "CODEX_GATEWAY_PORT" {
		return repairCtxTPort, true
	}
	return "", false
}

// repairCtxTOpen describes a fixture whose directories already exist: the store, the literals and the directory
// handles. lookup supplies the store's environment; the gateway state directory must be home/.claude/claude-model-gateway.
func repairCtxTOpen(t testing.TB, home, project string, lookup func(string) (string, bool)) repairCtxTFixture {
	t.Helper()
	state := filepath.Join(home, ".claude", "claude-model-gateway")
	f := repairCtxTFixture{
		store: Store{
			Paths:   paths.New(lookup, func() (string, error) { return home, nil }, func() (string, error) { return project, nil }),
			Project: project,
			Lookup:  lookup,
		},
		home:    home,
		project: project,
		missing: filepath.Join(project, "moved-away"),
		local:   filepath.Join(project, ".claude", "settings.local.json"),
	}
	f.stale = `{"projects":[` + repairCtxTQuote(t, f.missing) + "]}\n"
	f.appended = "{\n  \"projects\": [\n    " + repairCtxTQuote(t, project) + "\n  ]\n}\n"
	if got, err := f.store.Paths.StateDir(); err != nil || got != state {
		t.Fatalf("fixture assumption unmet: state directory = %q, %v; want %q", got, err, state)
	}
	var err error
	if f.projectDir, err = os.OpenRoot(project); err != nil {
		t.Fatalf("fixture setup: %v", err)
	}
	t.Cleanup(func() { _ = f.projectDir.Close() })
	if f.stateDir, err = os.OpenRoot(state); err != nil {
		t.Fatalf("fixture setup: %v", err)
	}
	t.Cleanup(func() { _ = f.stateDir.Close() })
	if _, err := f.projectDir.Lstat("moved-away"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("fixture assumption unmet: %s must not exist; lookup gave %v", f.missing, err)
	}
	return f
}

// registered is the registration receipt for the project.
func (f repairCtxTFixture) registered() string {
	return "model-gateway: registered wired project " + f.project + " for pin sync"
}

// repaired is the receipt for the cleaned local orphan.
func (f repairCtxTFixture) repaired() string {
	return "model-gateway: repaired leftover gateway settings: aliases pinned to none, no gateway routing in " + f.local + "; preserved user pins: none"
}

// repairCtxTRead reads one file the fixture created, through dir, bounded by the expected length plus one. Only "no such
// file" at the lookup counts as absence (present is false); a name that is not a regular file, or that names another file
// when opened than when looked up, is an error.
func repairCtxTRead(dir *os.Root, name, want string) (data string, present bool, err error) {
	looked, err := dir.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("lookup: %w", err)
	}
	if !looked.Mode().IsRegular() {
		return "", false, fmt.Errorf("%s is not a regular file: %v", name, looked.Mode())
	}
	file, err := dir.Open(name)
	if err != nil {
		return "", false, fmt.Errorf("open: %w", err)
	}
	defer func() { _ = file.Close() }()
	opened, err := file.Stat()
	if err != nil {
		return "", false, fmt.Errorf("stat: %w", err)
	}
	if !opened.Mode().IsRegular() || !os.SameFile(looked, opened) {
		return "", false, fmt.Errorf("%s was replaced between lookup and open", name)
	}
	raw, err := io.ReadAll(io.LimitReader(file, int64(len(want))+1))
	if err != nil {
		return "", false, fmt.Errorf("read: %w", err)
	}
	return string(raw), true, nil
}

// repairCtxTObserve is repairCtxTRead as one comparable value: the bytes, repairCtxTAbsent, or a description of the
// failed observation.
func repairCtxTObserve(dir *os.Root, name, want string) string {
	data, present, err := repairCtxTRead(dir, name, want)
	switch {
	case err != nil:
		return fmt.Sprintf("<observation failed: %v>", err)
	case !present:
		return repairCtxTAbsent
	}
	return data
}

// repairCtxTOverwrite writes data over the existing regular file name in dir, keeping its identity, after checking that
// the name still holds the file the fixture created there.
func repairCtxTOverwrite(dir *os.Root, name, data string) error {
	looked, err := dir.Lstat(name)
	if err != nil {
		return err
	}
	if !looked.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file: %v", name, looked.Mode())
	}
	file, err := dir.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	opened, err := file.Stat()
	if err == nil && !os.SameFile(looked, opened) {
		err = fmt.Errorf("%s was replaced between lookup and open", name)
	}
	if err == nil {
		err = file.Truncate(0)
	}
	if err == nil {
		_, err = file.WriteAt([]byte(data), 0)
	}
	return errors.Join(err, file.Close())
}

// repairCtxTReports collects receipts and, for each, what the reporter observed when it was called.
type repairCtxTReports struct {
	mu       sync.Mutex
	lines    []string
	observed []string
	// observe runs inside the reporter, before it returns to the repair; nil observes nothing.
	observe func(index int) string
}

func (r *repairCtxTReports) report(line string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = append(r.lines, line)
	if r.observe != nil {
		r.observed = append(r.observed, r.observe(len(r.lines)-1))
	}
}

func (r *repairCtxTReports) snapshot() (lines, observed []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.lines...), append([]string(nil), r.observed...)
}

// repairCtxTResult is how one call of the unit ended.
type repairCtxTResult struct {
	err      error
	panicked any
}

// repairCtxTCall runs the unit and turns a panic, including the one of an unimplemented declaration, into a result, so
// that the row fails by itself.
func repairCtxTCall(run func() error) (result repairCtxTResult) {
	defer func() {
		if p := recover(); p != nil {
			result.panicked = p
		}
	}()
	result.err = run()
	return result
}

// repairCtxTPair labels a registry and a shared settings observation made at the same moment.
func repairCtxTPair(registry, shared string) string {
	return fmt.Sprintf("registry %q, shared settings %q", registry, shared)
}

// repairCtxTCheck compares one observation and reports a difference without stopping the row.
func repairCtxTCheck(t *testing.T, what string, want, got any) {
	t.Helper()
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("%s (-want +got):\n%s", what, diff)
	}
}

// repairCtxTCheckErr requires the call to have returned target without panicking.
func repairCtxTCheckErr(t *testing.T, result repairCtxTResult, target error) {
	t.Helper()
	if result.panicked != nil {
		t.Errorf("the repair panicked: %v", result.panicked)
		return
	}
	if !errors.Is(result.err, target) {
		t.Errorf("the repair returned %v; want an error matching %v", result.err, target)
	}
}

func TestRepairContextStopsAfterReceipt(t *testing.T) {
	tests := map[string]struct {
		local string
		// canceledAtEntry cancels before the call; otherwise the first receipt cancels before returning to the repair.
		canceledAtEntry bool
		// wantRegistered expects the appended registry and the registration receipt; otherwise the stale registry
		// and no receipt.
		wantRegistered bool
	}{
		// Catches a repair that checks the context only on entry and goes on to clean the leftover shared settings
		// after the registration receipt canceled it.
		"success: a cancellation made by the registration receipt ends the repair before the next file": {
			local:          repairCtxTWiredLocal,
			wantRegistered: true,
		},
		// Catches a repair that reads and parses the first settings snapshot before it honours a context canceled
		// before the call, and so returns the parse error.
		"error: an already canceled call with malformed local settings returns the cancellation": {
			local:           repairCtxTMalformed,
			canceledAtEntry: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := repairCtxTNew(t, tt.local, repairCtxTOrphan)
			wantRegistry := f.stale
			var wantReports, wantAtReceipt []string
			if tt.wantRegistered {
				wantRegistry = f.appended
				wantReports = []string{f.registered()}
				wantAtReceipt = []string{repairCtxTPair(f.appended, repairCtxTOrphan)}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reports := &repairCtxTReports{observe: func(index int) string {
				seen := repairCtxTPair(repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.appended), repairCtxTObserve(f.projectDir, repairCtxTSharedName, repairCtxTOrphan))
				if index == 0 {
					cancel()
				}
				return seen
			}}
			if tt.canceledAtEntry {
				cancel()
				if ctx.Err() == nil {
					t.Fatal("fixture assumption unmet: the context is live after cancel")
				}
			}
			repairCtxTCheck(t, "registry before the call", f.stale, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.stale))
			repairCtxTCheck(t, "local settings before the call", tt.local, repairCtxTObserve(f.projectDir, repairCtxTLocalName, tt.local))
			result := repairCtxTCall(func() error { return f.store.RepairContext(ctx, reports.report) })
			repairCtxTCheckErr(t, result, context.Canceled)
			// Wrapping the cancellation is allowed, even with the file's path; carrying the malformed file's parse
			// diagnostic (with or without its byte offset) is not, since it shows the file was parsed after the cancellation.
			if diagnostic := "Could not read " + f.local + ": invalid JSON"; tt.canceledAtEntry && result.err != nil && strings.Contains(result.err.Error(), diagnostic) {
				t.Errorf("the repair returned %q, which reports the local settings (%q) it should not have read", result.err, diagnostic)
			}
			lines, observed := reports.snapshot()
			repairCtxTCheck(t, "receipts", wantReports, lines)
			repairCtxTCheck(t, "registry and shared settings seen by each receipt", wantAtReceipt, observed)
			repairCtxTCheck(t, "registry", wantRegistry, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, wantRegistry))
			repairCtxTCheck(t, "local settings", tt.local, repairCtxTObserve(f.projectDir, repairCtxTLocalName, tt.local))
			repairCtxTCheck(t, "shared settings", repairCtxTOrphan, repairCtxTObserve(f.projectDir, repairCtxTSharedName, repairCtxTOrphan))
		})
	}
}

// repairCtxTAttempt is what the test saw inside one run of the local settings edit callback.
type repairCtxTAttempt struct {
	// Old is the local bytes the replacement handed the callback; Registry and Shared were read inside it.
	Old, Registry, Shared string
	// Receipts were made before the callback ran.
	Receipts []string
	// Live reports that the context was not done when the callback was entered.
	Live bool
	// Authorized reports that the edit, run after the cancellation, returned changed bytes and no error.
	Authorized bool
}

func TestRepairContextValidatedCallback(t *testing.T) {
	// refused is what the replacement seam returns for a path the row did not expect, without touching that path.
	refused := errors.New("the test refused a settings replacement of a path the row did not expect")
	tests := map[string]struct {
		// retry makes the first, live edit's candidate stale by overwriting the local file before the replacement
		// checks it, so the replacement calls the edit again; the cancellation happens in that second call.
		retry     bool
		wantLocal string
	}{
		// Catches a repair that checks the context only outside the validated edit, so the local edit it already
		// started publishes after the cancellation.
		"success: a cancellation inside the first validated edit authorizes no replacement": {
			wantLocal: repairCtxTOrphan,
		},
		// Catches a repair that guards only the first attempt of the validated edit, so the retried attempt after a
		// conflict publishes the edited intervening bytes.
		"success: a cancellation inside the retried validated edit authorizes no replacement": {
			retry:     true,
			wantLocal: repairCtxTKeptOrphan,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := repairCtxTNew(t, repairCtxTOrphan, repairCtxTOrphan)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reports := &repairCtxTReports{}
			var (
				attempts       []repairCtxTAttempt
				otherFiles     []string
				liveChanged    bool
				overwriteError error
			)
			cancelAt := 1
			if tt.retry {
				cancelAt = 2
			}
			f.store.Replace = func(file string, edit func([]byte) ([]byte, error)) error {
				if file != f.local {
					// A path the row does not expect is recorded and refused before anything opens, creates or changes it.
					otherFiles = append(otherFiles, file)
					return refused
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
					if len(attempts)+1 < cancelAt {
						data, err := edit(old)
						liveChanged = err == nil && !bytes.Equal(data, old)
						overwriteError = repairCtxTOverwrite(f.projectDir, repairCtxTLocalName, repairCtxTKeptOrphan)
						attempts = append(attempts, seen)
						return data, err
					}
					if len(attempts)+1 == cancelAt {
						cancel()
					}
					data, err := edit(old)
					seen.Authorized = err == nil && !bytes.Equal(data, old)
					attempts = append(attempts, seen)
					return data, err
				})
			}
			result := repairCtxTCall(func() error { return f.store.RepairContext(ctx, reports.report) })
			if tt.retry && len(attempts) > 0 {
				switch {
				case overwriteError != nil:
					t.Errorf("fixture assumption unmet: overwriting the local settings during the first edit failed: %v", overwriteError)
				case !liveChanged:
					t.Errorf("the live first edit authorized no change to an eligible orphan")
				}
			}
			if result.panicked == nil && len(attempts) < cancelAt {
				switch {
				case len(attempts) == 0:
					t.Errorf("the repair returned %v without running the local settings edit with a live context", result.err)
				case overwriteError == nil && liveChanged:
					t.Errorf("fixture assumption unmet: the settings replacement did not call the edit again after the local file changed under it")
				}
			}
			if len(attempts) >= cancelAt {
				want := repairCtxTAttempt{Old: repairCtxTOrphan, Registry: f.stale, Shared: repairCtxTOrphan, Live: true}
				if tt.retry {
					want.Old = repairCtxTKeptOrphan
				}
				repairCtxTCheck(t, "the edit attempt that was canceled", want, attempts[cancelAt-1])
			}
			repairCtxTCheckErr(t, result, context.Canceled)
			lines, _ := reports.snapshot()
			repairCtxTCheck(t, "receipts", []string(nil), lines)
			repairCtxTCheck(t, "settings replacements started for other files", []string(nil), otherFiles)
			repairCtxTCheck(t, "registry", f.stale, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.stale))
			repairCtxTCheck(t, "local settings", tt.wantLocal, repairCtxTObserve(f.projectDir, repairCtxTLocalName, tt.wantLocal))
			repairCtxTCheck(t, "shared settings", repairCtxTOrphan, repairCtxTObserve(f.projectDir, repairCtxTSharedName, repairCtxTOrphan))
		})
	}
}

func TestRepairContextParity(t *testing.T) {
	calls := map[string]func(repairCtxTFixture, context.Context, func(string)) error{
		"Repair": func(f repairCtxTFixture, _ context.Context, report func(string)) error { return f.store.Repair(report) },
		"RepairContext": func(f repairCtxTFixture, ctx context.Context, report func(string)) error {
			return f.store.RepairContext(ctx, report)
		},
	}
	tests := map[string]struct {
		api string
		// orphan seeds a leftover local orphan; otherwise the local settings are wired and unregistered.
		orphan bool
	}{
		// Each registration row catches a repair that registers the wired project differently from the other entry
		// point, registers it twice, or reports the registration again when the registry already lists it.
		"success: Repair registers a wired project once":        {api: "Repair"},
		"success: RepairContext registers a wired project once": {api: "RepairContext"},
		// Each orphan row catches a repair that cleans a leftover local orphan differently from the other entry
		// point or reports the cleanup before it is published.
		"success: Repair cleans a leftover local orphan":        {api: "Repair", orphan: true},
		"success: RepairContext cleans a leftover local orphan": {api: "RepairContext", orphan: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			local := repairCtxTWiredLocal
			if tt.orphan {
				local = repairCtxTOrphan
			}
			f := repairCtxTNew(t, local, repairCtxTAbsent)
			call := calls[tt.api]
			repairCtxTCheck(t, "registry before the call", f.stale, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.stale))
			if tt.orphan {
				reports := &repairCtxTReports{observe: func(int) string {
					return repairCtxTObserve(f.projectDir, repairCtxTLocalName, repairCtxTCleaned)
				}}
				result := repairCtxTCall(func() error { return call(f, t.Context(), reports.report) })
				repairCtxTCheckErr(t, result, nil)
				lines, observed := reports.snapshot()
				repairCtxTCheck(t, "receipts", []string{f.repaired()}, lines)
				repairCtxTCheck(t, "local settings seen by each receipt", []string{repairCtxTCleaned}, observed)
				repairCtxTCheck(t, "local settings", repairCtxTCleaned, repairCtxTObserve(f.projectDir, repairCtxTLocalName, repairCtxTCleaned))
				repairCtxTCheck(t, "registry", f.stale, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.stale))
				return
			}
			first := &repairCtxTReports{observe: func(int) string {
				return repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.appended)
			}}
			result := repairCtxTCall(func() error { return call(f, t.Context(), first.report) })
			repairCtxTCheckErr(t, result, nil)
			lines, observed := first.snapshot()
			repairCtxTCheck(t, "receipts of the first call", []string{f.registered()}, lines)
			repairCtxTCheck(t, "registry seen by each receipt of the first call", []string{f.appended}, observed)
			repairCtxTCheck(t, "registry after the first call", f.appended, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.appended))
			if result.panicked != nil {
				return
			}
			repeat := &repairCtxTReports{}
			result = repairCtxTCall(func() error { return call(f, t.Context(), repeat.report) })
			repairCtxTCheckErr(t, result, nil)
			lines, _ = repeat.snapshot()
			repairCtxTCheck(t, "receipts of the repeated call", []string(nil), lines)
			repairCtxTCheck(t, "registry after the repeated call", f.appended, repairCtxTObserve(f.stateDir, repairCtxTRegistryName, f.appended))
			repairCtxTCheck(t, "local settings", repairCtxTWiredLocal, repairCtxTObserve(f.projectDir, repairCtxTLocalName, repairCtxTWiredLocal))
		})
	}
}
