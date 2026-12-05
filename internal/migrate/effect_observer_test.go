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

//go:build unix

package migrate_test

import (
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
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
)

const (
	seamTLegacyHook = "node legacy-hook"
	seamTGoHook     = "go-readiness-gate"
	seamTVersion    = "0.57.0"
	// seamTDeadline bounds every wait of a row: a run's result, a hold being reached and the join at cleanup.
	seamTDeadline = 60 * time.Second
	// seamTHoldWindow bounds how long a synchronous row waits for an engine that ignores a blocked observer to
	// show itself by returning, by a frame from another goroutine or by changing the home. A correct engine shows
	// nothing in that window, so the window only bounds the negative check; channels order everything else.
	seamTHoldWindow = 500 * time.Millisecond
)

// Fixture shapes. They differ in the number of settings items, so the item ids and sequence numbers differ.
const (
	// seamTRegistered holds the user settings, the current project's local settings (its shared file is absent) and
	// a registered project whose shared and local settings are one hard-linked file.
	seamTRegistered = "registered"
	// seamTProject holds the user settings and the current project's shared and local settings.
	seamTProject = "project"
)

// seamTRoleOp is the journal operation that applies an item of each role.
var seamTRoleOp = map[string]string{
	"stable":     "install",
	"launcher":   "publish",
	"updater":    "publish",
	"breadcrumb": "publish",
	"settings":   "settings",
	"marker":     "marker",
}

// seamTMarkerPattern matches a stop marker the migration creates; its timestamp is not known to the fixture.
var seamTMarkerPattern = regexp.MustCompile(`^\{"stoppedAt":"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z"\}$`)

// seamTPhaseNames are the words a frame would put into the output if a run revealed its observer.
var seamTPhaseNames = []string{
	string(migrate.PhasePrepared), string(migrate.PhaseIntentDurable),
	string(migrate.PhaseEffectDone), string(migrate.PhaseResultDurable),
}

// seamTLayout selects the shape of a fixture home.
type seamTLayout struct {
	shape            string // seamTRegistered or seamTProject
	endState         string // "start" or "keep-stopped": the forward flag the fixture runs
	stableCurrent    bool   // the stable binary already holds the source bytes with mode 0755
	futureBreadcrumb bool   // a breadcrumb with a newer schema is present, so its publication is a protected no-op
	marker           bool   // the stop marker is present before the run
	failStart        bool   // starting the supervisor fails, which reverses the migration automatically
}

// seamTWant is the image the fixture expects at a destination: absent, or a regular file with exact bytes, or
// with bytes matching Pattern where the fixture cannot know them.
type seamTWant struct {
	Kind    string
	Mode    fs.FileMode
	Data    string
	Pattern *regexp.Regexp
}

func seamTRegular(data string, mode fs.FileMode) seamTWant {
	return seamTWant{Kind: "regular", Mode: mode, Data: data}
}

var seamTAbsent = seamTWant{Kind: "absent"}

// seamTImage is the state of a destination on disk.
type seamTImage struct {
	Kind     string
	Mode     fs.FileMode
	Data     string
	Dev, Ino uint64
}

// mismatch describes how got differs from w, or returns "".
func (w seamTWant) mismatch(got seamTImage) string {
	switch {
	case got.Kind != w.Kind:
		return fmt.Sprintf("kind %q, want %q", got.Kind, w.Kind)
	case w.Kind != "regular":
		return ""
	case got.Mode != w.Mode:
		return fmt.Sprintf("mode %v, want %v", got.Mode, w.Mode)
	case w.Pattern != nil && !w.Pattern.MatchString(got.Data):
		return fmt.Sprintf("bytes %q do not match %s", got.Data, w.Pattern)
	case w.Pattern == nil && got.Data != w.Data:
		return fmt.Sprintf("bytes %q, want %q", got.Data, w.Data)
	}
	return ""
}

// recorded describes how a journal image (kind, mode, digest) differs from w, or returns "". A digest is compared
// only where the fixture knows the bytes.
func (w seamTWant) recorded(kind string, mode uint32, digest *string) string {
	switch {
	case kind != w.Kind:
		return fmt.Sprintf("kind %q, want %q", kind, w.Kind)
	case w.Kind != "regular":
		if digest != nil || mode != 0 {
			return fmt.Sprintf("absent image with mode %o and digest %v", mode, digest)
		}
		return ""
	case fs.FileMode(mode) != w.Mode:
		return fmt.Sprintf("mode %o, want %o", mode, w.Mode)
	case w.Pattern != nil:
		return ""
	case digest == nil || *digest != seamTDigest(w.Data):
		return fmt.Sprintf("digest %v, want %s", digest, seamTDigest(w.Data))
	}
	return ""
}

func seamTDigest(data string) string {
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

// seamTItem is one destination of the fixture with the images the contract implies before and after a migration.
type seamTItem struct {
	ID            uint64
	Role, Path    string
	Before, After seamTWant
}

// seamTFixture is an isolated home with injected effects that simulate the supervisor in memory.
type seamTFixture struct {
	dir                                           string
	layout                                        seamTLayout
	opts                                          migrate.Options
	oldCLI                                        string
	stable, launcher, updater, breadcrumb, marker string
	userSettings, projShared, projLocal           string
	regShared, regLocal                           string
	// items are the expected manifest items in effect order.
	items []seamTItem
	// leader and follower are the ids of a hard-linked settings pair, or 0.
	leader, follower uint64

	mu          sync.Mutex
	state       string
	record      procinfo.Record
	generations []string // the generation of every Start call
	stops       int
	observes    int
}

// seamTTempDir returns a temporary directory with every ancestor symlink resolved.
func seamTTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("EvalSymlinks(TempDir): %v", err)
	}
	return dir
}

func seamTWrite(t *testing.T, path, data string, perm fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("MkdirAll(%s): %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(data), perm); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
	if err := os.Chmod(path, perm); err != nil {
		t.Fatalf("Chmod(%s): %v", path, err)
	}
}

// seamTHooked is a settings document whose only readiness hook is hook.
func seamTHooked(members, hook string) string {
	return `{` + members + `"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"` + hook + `"}]}]}}` + "\n"
}

// seamTNewFixture builds a legacy home below dir and the images the migration must leave at every destination.
func seamTNewFixture(t *testing.T, dir string, l seamTLayout) *seamTFixture {
	t.Helper()
	home := filepath.Join(dir, "home")
	stateDir := filepath.Join(home, ".claude", "model-gateway")
	project := filepath.Join(dir, "work", "proj")
	registered := filepath.Join(dir, "reg")
	pluginRoot := filepath.Join(dir, "plugin")
	f := &seamTFixture{
		dir:    dir,
		layout: l,
		opts: migrate.Options{
			Home:         home,
			ProjectDir:   project,
			StateDir:     stateDir,
			StableBinary: filepath.Join(stateDir, "bin", "model-gateway"),
			SourceBinary: filepath.Join(dir, "build", "model-gateway"),
			PluginRoot:   pluginRoot,
			Version:      seamTVersion,
			EndState:     l.endState,
		},
		oldCLI:       filepath.Join(dir, "node", "lib", "cli.js"),
		launcher:     filepath.Join(stateDir, "model-gateway.js"),
		updater:      filepath.Join(stateDir, "update.js"),
		breadcrumb:   filepath.Join(home, ".claude", "toolshed", "registry", "model-gateway.json"),
		marker:       filepath.Join(stateDir, "intentionally-stopped.json"),
		userSettings: filepath.Join(home, ".claude", "settings.json"),
		projShared:   filepath.Join(project, ".claude", "settings.json"),
		projLocal:    filepath.Join(project, ".claude", "settings.local.json"),
		regShared:    filepath.Join(registered, ".claude", "settings.json"),
		regLocal:     filepath.Join(registered, ".claude", "settings.local.json"),
		state:        "absent",
	}
	f.stable = f.opts.StableBinary

	const (
		newBinary = "new go binary\n"
		oldBinary = "old go binary\n"
		legacy    = "// legacy node launcher\n"
		future    = `{"schemaVersion":2,"name":"model-gateway"}` + "\n"
		stopped   = `{"stoppedAt":"2026-11-30T00:00:00.000Z"}`
	)
	manifest := `{"name":"model-gateway","version":"` + seamTVersion + `"}` + "\n"
	seamTWrite(t, f.opts.SourceBinary, newBinary, 0o755)
	stable := oldBinary
	if l.stableCurrent {
		stable = newBinary
	}
	seamTWrite(t, f.stable, stable, 0o755)
	seamTWrite(t, f.oldCLI, "#!/usr/bin/env node\n", 0o755)
	seamTWrite(t, filepath.Join(pluginRoot, ".claude-plugin", "plugin.json"), manifest, 0o600)
	seamTWrite(t, f.launcher, legacy, 0o600)
	if l.futureBreadcrumb {
		seamTWrite(t, f.breadcrumb, future, 0o600)
	}
	if l.marker {
		seamTWrite(t, f.marker, stopped, 0o600)
	}

	type settingsFile struct {
		path, members string
		mode          fs.FileMode
	}
	var settings []settingsFile
	switch l.shape {
	case seamTRegistered:
		settings = []settingsFile{
			{path: f.userSettings, members: `"theme":"dark",`, mode: 0o644},
			{path: f.projLocal, members: `"keep":1,`, mode: 0o640},
			{path: f.regShared, mode: 0o600},
			{path: f.regLocal, mode: 0o600},
		}
	case seamTProject:
		settings = []settingsFile{
			{path: f.userSettings, members: `"theme":"dark",`, mode: 0o644},
			{path: f.projShared, members: `"shared":true,`, mode: 0o600},
			{path: f.projLocal, members: `"keep":1,`, mode: 0o640},
		}
	default:
		t.Fatalf("unknown fixture shape %q", l.shape)
	}
	for _, s := range settings {
		if s.path == f.regLocal {
			if err := os.Link(f.regShared, f.regLocal); err != nil {
				t.Fatalf("Link(%s, %s): %v", f.regShared, f.regLocal, err)
			}
			continue
		}
		seamTWrite(t, s.path, seamTHooked(s.members, seamTLegacyHook), s.mode)
	}

	// The launcher, the updater and the breadcrumb must be what the setup publisher writes for this home.
	published, err := selfinstall.PublisherFiles(selfinstall.Publication{Home: home, PluginRoot: pluginRoot, Version: seamTVersion, Manifest: []byte(manifest)})
	if err != nil || len(published) != 3 {
		t.Fatalf("selfinstall.PublisherFiles: %d images, %v", len(published), err)
	}
	pub := make(map[string]seamTWant, len(published))
	for _, im := range published {
		pub[im.Path] = seamTRegular(string(im.Data), im.Mode)
	}
	breadcrumbBefore, breadcrumbAfter := seamTAbsent, pub[f.breadcrumb]
	if l.futureBreadcrumb {
		breadcrumbBefore, breadcrumbAfter = seamTRegular(future, 0o600), seamTRegular(future, 0o600)
	}
	f.items = []seamTItem{
		{Role: "stable", Path: f.stable, Before: seamTRegular(stable, 0o755), After: seamTRegular(newBinary, 0o755)},
		{Role: "launcher", Path: f.launcher, Before: seamTRegular(legacy, 0o600), After: pub[f.launcher]},
		{Role: "updater", Path: f.updater, Before: seamTAbsent, After: pub[f.updater]},
		{Role: "breadcrumb", Path: f.breadcrumb, Before: breadcrumbBefore, After: breadcrumbAfter},
	}
	// Fixture assumption, not an engine rule restated: the settings items follow in lexical path order.
	slices.SortFunc(settings, func(a, b settingsFile) int { return strings.Compare(a.path, b.path) })
	for _, s := range settings {
		members := s.members
		if s.path == f.regLocal {
			members = ""
		}
		f.items = append(f.items, seamTItem{
			Role:   "settings",
			Path:   s.path,
			Before: seamTRegular(seamTHooked(members, seamTLegacyHook), s.mode),
			After:  seamTRegular(seamTHooked(members, seamTGoHook), s.mode),
		})
	}
	marker := seamTItem{Role: "marker", Path: f.marker, Before: seamTAbsent, After: seamTAbsent}
	if l.marker {
		marker.Before = seamTRegular(stopped, 0o600)
	}
	if l.endState == "keep-stopped" {
		marker.After = marker.Before
		if !l.marker {
			marker.After = seamTWant{Kind: "regular", Mode: 0o600, Pattern: seamTMarkerPattern}
		}
	}
	f.items = append(f.items, marker)
	for i := range f.items {
		f.items[i].ID = uint64(i + 1)
		switch f.items[i].Path {
		case f.regShared:
			f.leader = f.items[i].ID
		case f.regLocal:
			f.follower = f.items[i].ID
		}
	}
	return f
}

func (f *seamTFixture) effects() migrate.Effects {
	return migrate.Effects{
		Check: func(context.Context, migrate.Options, string) (migrate.Snapshot, error) {
			return migrate.Snapshot{
				Settings: []string{f.projLocal, f.userSettings, f.projShared, f.regLocal, f.regShared},
				NodeCLI:  f.oldCLI,
			}, nil
		},
		HookImage: func(_ string, data []byte) ([]byte, error) {
			return bytes.ReplaceAll(data, []byte(seamTLegacyHook), []byte(seamTGoHook)), nil
		},
		RestoreHooks: func(string, []byte, []byte, []byte) ([]byte, bool, error) {
			return nil, false, errors.New("the fixture restores exact images only")
		},
		Install: func(_ context.Context, src, dst, _ string) error {
			data, err := os.ReadFile(src)
			if err != nil {
				return err
			}
			tmp := filepath.Join(filepath.Dir(dst), ".fixture-install")
			if err := os.WriteFile(tmp, data, 0o755); err != nil {
				return err
			}
			if err := os.Chmod(tmp, 0o755); err != nil {
				return err
			}
			return os.Rename(tmp, dst)
		},
		Start: func(_ context.Context, generation, _ string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.generations = append(f.generations, generation)
			if f.layout.failStart {
				return errors.New("fixture supervisor did not start")
			}
			f.state = "serving"
			f.record = procinfo.Record{
				PID:        4242,
				Command:    "guardian",
				StartedAt:  "2026-12-01T00:00:00Z",
				Role:       "supervisor",
				StateRoot:  f.opts.StateDir,
				Generation: generation,
				Port:       18764,
				Version:    seamTVersion,
				StartToken: procinfo.StartToken("tok-" + generation),
			}
			return nil
		},
		Observe: func(context.Context, string, string) (string, procinfo.Record, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.observes++
			return f.state, f.record, nil
		},
		Stop: func(_ context.Context, expected procinfo.Record) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.stops++
			if expected != f.record {
				return fmt.Errorf("stop of %+v, the fixture runs %+v", expected, f.record)
			}
			f.state = "absent"
			f.record = procinfo.Record{}
			return nil
		},
	}
}

// seamTAllowedNames is the literal list of environment names an admitted command run may ask for, with the answers
// that keep the fixture admitted: the public port disabled ("0", the direct unowned answer that reaches no listener
// probe and no child process) and every other name unset, so nothing redirects the home, the state directory, the
// plugin root or the plugin registries. Any other name is answered with seamTMarker and fails the row that checks
// the list, until the list is deliberately edited.
var seamTAllowedNames = map[string]struct {
	value string
	set   bool
}{
	"CODEX_GATEWAY_PORT":           {value: "0", set: true},
	"CODEX_GATEWAY_WORKER_PORT":    {},
	"MODEL_GATEWAY_SHADOW":         {},
	"MODEL_GATEWAY_STATE_DIR":      {},
	"HOME":                         {},
	"CLAUDE_CONFIG_DIR":            {},
	"CLAUDE_CODE_PLUGIN_CACHE_DIR": {},
	"CLAUDE_PLUGIN_ROOT":           {},
}

// seamTMarker answers every environment name outside seamTAllowedNames.
const seamTMarker = "seam-synthetic-marker"

// seamTInput is the synthetic process input of a command run: it answers from seamTAllowedNames and records every
// name asked.
type seamTInput struct {
	mu    sync.Mutex
	asked []string
}

func (in *seamTInput) lookup(name string) (string, bool) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.asked = append(in.asked, name)
	if answer, ok := seamTAllowedNames[name]; ok {
		return answer.value, answer.set
	}
	return seamTMarker, true
}

// outside lists, sorted and once each, the names asked that seamTAllowedNames does not hold.
func (in *seamTInput) outside() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	var names []string
	for _, name := range in.asked {
		if _, ok := seamTAllowedNames[name]; !ok && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// process is the command's view of the fixture with a non-empty synthetic environment.
func (f *seamTFixture) process(in *seamTInput) cli.Process {
	return cli.Process{
		Lookup:     in.lookup,
		Environ:    func() []string { return []string{"SEAM_SYNTHETIC_INPUT=" + seamTMarker} },
		Home:       func() (string, error) { return f.opts.Home, nil },
		Cwd:        func() (string, error) { return f.opts.ProjectDir, nil },
		Executable: func() (string, error) { return f.opts.SourceBinary, nil },
	}
}

// seamTOutcome is the observable result of one engine or command run. Panic holds the value and stack of a product
// panic recovered on the run's goroutine, and is empty otherwise; when it is set, Code is not an exit status.
type seamTOutcome struct {
	Code           int
	Stdout, Stderr string
	Panic          string
}

// seamTFailOnPanic fails the row when an outcome is a recovered product panic, with the panic value in the
// message. Every read of a run's outcome goes through it, on the row's goroutine.
func seamTFailOnPanic(t *testing.T, what string, o seamTOutcome) {
	t.Helper()
	if o.Panic != "" {
		t.Fatalf("%s panicked (recovered on the run's goroutine): %s\nstdout %q\nstderr %q", what, o.Panic, o.Stdout, o.Stderr)
	}
}

// seamTGoroutineID names the calling goroutine by the number runtime.Stack prints first, or returns "" when that
// text does not start with a goroutine number; the collector then fails the row clearly.
func seamTGoroutineID() string {
	buf := make([]byte, 64)
	buf = buf[:runtime.Stack(buf, false)]
	id, _, _ := bytes.Cut(bytes.TrimPrefix(buf, []byte("goroutine ")), []byte(" "))
	if _, err := strconv.ParseUint(string(id), 10, 64); err != nil {
		return ""
	}
	return string(id)
}

// seamTRun is one engine or command run on its own goroutine, under a context whose deadline derives from the
// row's. Every timeout and the row's cleanup go through one protocol, stop.
type seamTRun struct {
	ctx    context.Context
	cancel context.CancelFunc
	hold   *seamTHold
	done   chan seamTOutcome
	exited chan struct{}
	once   sync.Once
}

// seamTStart runs run on a new goroutine whose calls the collector accepts, if there is one, and registers stop as
// the row's cleanup. A panic of the product is recovered on that goroutine and reported in the outcome's Panic
// field, so that it fails the row through seamTFailOnPanic instead of aborting the test binary.
func seamTStart(t *testing.T, col *seamTCollector, run func(ctx context.Context, out, errOut io.Writer) int) *seamTRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), seamTDeadline)
	r := &seamTRun{ctx: ctx, cancel: cancel, done: make(chan seamTOutcome, 1), exited: make(chan struct{})}
	if col != nil && col.hold != nil {
		r.hold = col.hold
		r.hold.ctx = ctx
	}
	go func() {
		defer close(r.exited)
		var out, errOut bytes.Buffer
		outcome := func() (o seamTOutcome) {
			defer func() {
				if p := recover(); p != nil {
					o = seamTOutcome{Stdout: out.String(), Stderr: errOut.String(), Panic: fmt.Sprintf("%v\n%s", p, debug.Stack())}
				}
			}()
			col.begin()
			code := run(ctx, &out, &errOut)
			return seamTOutcome{Code: code, Stdout: out.String(), Stderr: errOut.String()}
		}()
		col.end()
		r.done <- outcome
	}()
	t.Cleanup(func() { r.stop(t) })
	return r
}

// deadline fires at the deadline of the run's context, also when the row cancelled that context earlier.
func (r *seamTRun) deadline() (expired <-chan time.Time, stopTimer func() bool) {
	d, _ := r.ctx.Deadline()
	timer := time.NewTimer(time.Until(d))
	return timer.C, timer.Stop
}

// stop is the one release-and-join protocol: it cancels the run's context, releases its hold and waits until the
// run has ended, then fails the row if the hold expired by itself. The rows do not claim to contain a body that
// ignores cancellation: such a run is reported once per deadline here and only the test binary's timeout ends it.
func (r *seamTRun) stop(t *testing.T) {
	t.Helper()
	r.once.Do(func() {
		r.cancel()
		if r.hold != nil {
			r.hold.unblock()
		}
		for joined := false; !joined; {
			select {
			case <-r.exited:
				joined = true
			case <-time.After(seamTDeadline):
				t.Errorf("the run has not ended %v after its context was cancelled and its hold released", seamTDeadline)
			}
		}
		if r.hold != nil && r.hold.expired.Load() {
			t.Errorf("the hold at %s %s expired by itself before the row released it", r.hold.op, r.hold.phase)
		}
	})
}

// wait returns the run's outcome once its goroutine has ended, and fails the row on a recovered product panic. At
// the run's deadline it stops the run and fails the row.
func (r *seamTRun) wait(t *testing.T, what string) seamTOutcome {
	t.Helper()
	expired, stopTimer := r.deadline()
	defer stopTimer()
	var o seamTOutcome
	select {
	case o = <-r.done:
	case <-expired:
		r.stop(t)
		t.Fatalf("%s did not return before its deadline", what)
	}
	select {
	case <-r.exited:
	case <-expired:
		r.stop(t)
		t.Fatalf("%s returned but its goroutine did not end before the deadline", what)
	}
	seamTFailOnPanic(t, what, o)
	return o
}

// seamTRunToEnd runs run to its end under the protocol.
func seamTRunToEnd(t *testing.T, col *seamTCollector, what string, run func(ctx context.Context, out, errOut io.Writer) int) seamTOutcome {
	t.Helper()
	return seamTStart(t, col, run).wait(t, what)
}

func seamTForward(t *testing.T, f *seamTFixture, col *seamTCollector, fx migrate.Effects) seamTOutcome {
	t.Helper()
	return seamTRunToEnd(t, col, "Forward", func(ctx context.Context, out, errOut io.Writer) int {
		return migrate.Forward(ctx, f.opts, fx, out, errOut)
	})
}

func seamTRollback(t *testing.T, f *seamTFixture, col *seamTCollector, fx migrate.Effects) seamTOutcome {
	t.Helper()
	return seamTRunToEnd(t, col, "Rollback", func(ctx context.Context, out, errOut io.Writer) int {
		return migrate.Rollback(ctx, f.opts, fx, out, errOut)
	})
}

// seamTHold makes the collector park the engine at the first frame with op and phase.
type seamTHold struct {
	op      string
	phase   migrate.EffectPhase
	ctx     context.Context // the run's context, set when the run starts
	hit     bool            // guarded by the collector's mutex
	atEntry seamTHeld       // written before reached is closed
	reached chan struct{}   // closed when the hold begins
	release chan struct{}   // closed to end the hold
	once    sync.Once
	expired atomic.Bool
}

func (h *seamTHold) unblock() { h.once.Do(func() { close(h.release) }) }

// block parks the engine until the row or the protocol releases it. A cancellation keeps it parked until the
// release that follows; only the run's deadline ends it without a release, which stop reports as a failure.
func (h *seamTHold) block() {
	select {
	case <-h.release:
		return
	case <-h.ctx.Done():
	}
	if errors.Is(h.ctx.Err(), context.DeadlineExceeded) {
		h.expired.Store(true)
		return
	}
	<-h.release
}

// seamTCollector records the frames a run delivers on the run's goroutine while the run is live, with a snapshot
// taken inside each callback when f is set. A call from another goroutine, or outside the run, is recorded as stray
// and touches nothing else.
type seamTCollector struct {
	f    *seamTFixture
	hold *seamTHold

	mu      sync.Mutex
	owner   string
	running bool
	frames  []migrate.EffectFrame
	moments []seamTMoment
	strays  []string
}

func (c *seamTCollector) begin() {
	if c == nil {
		return
	}
	id := seamTGoroutineID()
	c.mu.Lock()
	defer c.mu.Unlock()
	if id == "" {
		c.strays = append(c.strays, "runtime.Stack does not name the run's goroutine; the owner check cannot work")
		return
	}
	c.owner, c.running = id, true
}

func (c *seamTCollector) end() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running = false
}

func (c *seamTCollector) observe(fr migrate.EffectFrame) {
	id := seamTGoroutineID()
	c.mu.Lock()
	if !c.running || id == "" || id != c.owner {
		c.strays = append(c.strays, fmt.Sprintf("%+v on goroutine %q (run on goroutine %q, live %t)", fr, id, c.owner, c.running))
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	var mo seamTMoment
	if c.f != nil {
		mo = c.f.moment(fr)
	}
	c.mu.Lock()
	c.frames = append(c.frames, fr)
	c.moments = append(c.moments, mo)
	h := c.hold
	holdNow := h != nil && !h.hit && fr.Op == h.op && fr.Phase == h.phase
	if holdNow {
		h.hit = true
	}
	c.mu.Unlock()
	if !holdNow {
		return
	}
	if c.f != nil {
		h.atEntry = c.f.held()
	}
	close(h.reached)
	h.block()
}

func (c *seamTCollector) snapshot() (frames []migrate.EffectFrame, moments []seamTMoment, strays []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.frames), slices.Clone(c.moments), slices.Clone(c.strays)
}

// checkStrays fails the row for every frame delivered off the engine's goroutine or after the run returned.
func (c *seamTCollector) checkStrays(t *testing.T) {
	t.Helper()
	if _, _, strays := c.snapshot(); len(strays) != 0 {
		t.Errorf("observer called off the engine's goroutine or after the run returned:\n%s", strings.Join(strays, "\n"))
	}
}

// seamTQuote is POSIX single quoting.
func seamTQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// seamTRollbackText is what a clean rollback prints: the commands that remain for the operator.
func seamTRollbackText(f *seamTFixture) string {
	project := seamTQuote(f.opts.ProjectDir)
	return strings.Join([]string{
		"migration rolled back; no gateway was started.",
		"claude plugin enable model-gateway@eigenwise-toolshed --scope user",
		"cd -- " + project + " && claude plugin enable model-gateway@eigenwise-toolshed --scope project",
		"cd -- " + project + " && claude plugin enable model-gateway@eigenwise-toolshed --scope local",
		"# If the Node gateway should serve:",
		"node " + seamTQuote(f.oldCLI) + " start",
	}, "\n") + "\n"
}

// seamTScenario is one observed run: a forward run of the layout, or a rollback after an unobserved forward run
// of the layout that committed.
type seamTScenario struct {
	layout   seamTLayout
	rollback bool
}

func (sc seamTScenario) mode() string {
	if sc.rollback {
		return "rollback"
	}
	return sc.layout.endState
}

// endPhase is the journal phase the run must leave.
func (sc seamTScenario) endPhase() string {
	if sc.rollback || sc.layout.failStart {
		return "rolled-back"
	}
	return "committed"
}

// seamTCheckOutcome checks a run's exit code and output. The message of an automatic reversal is not frozen here:
// another unit adds its cause.
func seamTCheckOutcome(t *testing.T, what string, sc seamTScenario, f *seamTFixture, got seamTOutcome) {
	t.Helper()
	switch {
	case sc.rollback:
		if diff := gocmp.Diff(seamTOutcome{Code: 0, Stdout: seamTRollbackText(f)}, got); diff != "" {
			t.Errorf("%s outcome (-want +got):\n%s", what, diff)
		}
	case sc.layout.failStart:
		if got.Code != 1 || got.Stdout != "" || got.Stderr == "" {
			t.Errorf("%s outcome %+v, want exit 1, no stdout and a failure on stderr", what, got)
		}
	default:
		want := seamTOutcome{Code: 0, Stdout: "migration committed: " + sc.layout.endState + "\n"}
		if diff := gocmp.Diff(want, got); diff != "" {
			t.Errorf("%s outcome (-want +got):\n%s", what, diff)
		}
	}
	for _, word := range seamTPhaseNames {
		if strings.Contains(got.Stdout+got.Stderr, word) {
			t.Errorf("%s output names the checkpoint %q:\nstdout %q\nstderr %q", what, word, got.Stdout, got.Stderr)
		}
	}
}

// seamTScenarios covers both forward flags in both shapes, a rollback after each flag and an automatic reversal in
// both shapes, with the no-op effects of the contract: a protected breadcrumb, an unchanged stable binary, a marker
// already removed and a marker kept.
func seamTScenarios() map[string]seamTScenario {
	return map[string]seamTScenario{
		"success: start, registered shape, installs, keeps a newer breadcrumb and removes the marker": {
			layout: seamTLayout{shape: seamTRegistered, endState: "start", futureBreadcrumb: true, marker: true},
		},
		"success: start, project shape, writes the breadcrumb with no marker to remove": {
			layout: seamTLayout{shape: seamTProject, endState: "start"},
		},
		"success: keep-stopped, registered shape, keeps a current binary and the existing marker": {
			layout: seamTLayout{shape: seamTRegistered, endState: "keep-stopped", stableCurrent: true, marker: true},
		},
		"success: keep-stopped, project shape, writes the breadcrumb and creates the marker": {
			layout: seamTLayout{shape: seamTProject, endState: "keep-stopped"},
		},
		"success: rollback after start, registered shape": {
			layout:   seamTLayout{shape: seamTRegistered, endState: "start", futureBreadcrumb: true, marker: true},
			rollback: true,
		},
		"success: rollback after keep-stopped, project shape": {
			layout:   seamTLayout{shape: seamTProject, endState: "keep-stopped", marker: true},
			rollback: true,
		},
		"error: automatic reversal after a failed start, registered shape": {
			layout: seamTLayout{shape: seamTRegistered, endState: "start", marker: true, failStart: true},
		},
		"error: automatic reversal after a failed start, project shape": {
			layout: seamTLayout{shape: seamTProject, endState: "start", failStart: true},
		},
	}
}

// seamTJournalDir is the newest published journal of the fixture.
func seamTJournalDir(f *seamTFixture) (string, error) {
	root := filepath.Join(f.opts.StateDir, "migration")
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", err
	}
	var latest string
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), ".preparing-") && e.Name() > latest {
			latest = e.Name()
		}
	}
	if latest == "" {
		return "", fmt.Errorf("no published journal in %s", root)
	}
	return filepath.Join(root, latest), nil
}

// seamTEvent is the part of an events.jsonl line the rows compare.
type seamTEvent struct {
	Seq        uint64  `json:"seq"`
	Action     string  `json:"action"`
	Op         string  `json:"op"`
	Item       uint64  `json:"item"`
	Generation *string `json:"generation"`
}

// seamTEvents parses the complete lines of the newest journal's events.jsonl.
func seamTEvents(f *seamTFixture) ([]seamTEvent, error) {
	dir, err := seamTJournalDir(f)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		return nil, err
	}
	var events []seamTEvent
	complete := data[:bytes.LastIndexByte(data, '\n')+1]
	for line := range bytes.Lines(complete) {
		var e seamTEvent
		if err := json.Unmarshal(bytes.TrimSuffix(line, []byte{'\n'}), &e); err != nil {
			return nil, fmt.Errorf("events line %q: %w", line, err)
		}
		events = append(events, e)
	}
	return events, nil
}

// seamTJournalPhase is the replayed phase of the fixture's newest journal.
func seamTJournalPhase(t *testing.T, f *seamTFixture) string {
	t.Helper()
	dir, err := seamTJournalDir(f)
	if err != nil {
		t.Fatalf("journal: %v", err)
	}
	manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("ReadFile(manifest.json): %v", err)
	}
	events, err := os.ReadFile(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		t.Fatalf("ReadFile(events.jsonl): %v", err)
	}
	st, err := migrate.InspectJournal(manifest, events)
	if err != nil {
		t.Fatalf("InspectJournal: %v", err)
	}
	return st.Phase
}

// seamTOpen replays the intent and result lines and returns the unresolved intents, oldest first, and the intent
// that the newest line resolves, or 0 when the newest line is an intent.
func seamTOpen(events []seamTEvent) (open []uint64, resolvedByLast uint64) {
	for _, e := range events {
		resolvedByLast = 0
		if e.Action == "intent" {
			open = append(open, e.Seq)
			continue
		}
		if n := len(open); n > 0 {
			resolvedByLast = open[n-1]
			open = open[:n-1]
		}
	}
	return open, resolvedByLast
}

func seamTImageOf(path string) (seamTImage, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return seamTImage{Kind: "absent"}, nil
	}
	if err != nil {
		return seamTImage{}, err
	}
	im := seamTImage{Kind: info.Mode().Type().String(), Mode: info.Mode().Perm()}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		im.Dev, im.Ino = uint64(st.Dev), uint64(st.Ino)
	}
	if !info.Mode().IsRegular() {
		return im, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return seamTImage{}, err
	}
	im.Kind, im.Data = "regular", string(data)
	return im, nil
}

type seamTJournalImage struct {
	Kind   string  `json:"kind"`
	Mode   uint32  `json:"mode"`
	SHA256 *string `json:"sha256"`
}

type seamTManifestItem struct {
	ID     uint64            `json:"id"`
	Role   string            `json:"role"`
	Path   string            `json:"path"`
	Target string            `json:"target"`
	Before seamTJournalImage `json:"before"`
	After  seamTJournalImage `json:"after"`
}

type seamTManifest struct {
	Items []seamTManifestItem `json:"items"`
}

// seamTCheckManifest requires the manifest the product wrote to describe the fixture's items: the same ids, roles,
// paths, targets and images. Every fixture destination is a regular file or absent at a clean path with no symlink
// on the way, so its expected target is its own path.
func seamTCheckManifest(t *testing.T, f *seamTFixture) {
	t.Helper()
	dir, err := seamTJournalDir(f)
	if err != nil {
		t.Fatalf("journal: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("ReadFile(manifest.json): %v", err)
	}
	var m seamTManifest
	if err := json.Unmarshal(bytes.TrimSuffix(data, []byte{'\n'}), &m); err != nil {
		t.Fatalf("decode manifest.json: %v", err)
	}
	type key struct {
		ID                 uint64
		Role, Path, Target string
	}
	var want, got []key
	for _, it := range f.items {
		want = append(want, key{ID: it.ID, Role: it.Role, Path: it.Path, Target: it.Path})
	}
	for _, it := range m.Items {
		got = append(got, key{ID: it.ID, Role: it.Role, Path: it.Path, Target: it.Target})
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Fatalf("manifest items do not describe the fixture (-want +got):\n%s", diff)
	}
	for i, it := range m.Items {
		if msg := f.items[i].Before.recorded(it.Before.Kind, it.Before.Mode, it.Before.SHA256); msg != "" {
			t.Errorf("manifest item %d pre-image: %s", it.ID, msg)
		}
		if msg := f.items[i].After.recorded(it.After.Kind, it.After.Mode, it.After.SHA256); msg != "" {
			t.Errorf("manifest item %d post-image: %s", it.ID, msg)
		}
	}
}

// seamTPlan builds the expected frames of a run from the fixture's items and the journal length before the run.
type seamTPlan struct {
	mode   string
	seq    uint64
	frames []migrate.EffectFrame
}

func (p *seamTPlan) frame(op string, item, seq uint64, phase migrate.EffectPhase) {
	p.frames = append(p.frames, migrate.EffectFrame{Mode: p.mode, Op: op, Item: item, Seq: seq, Phase: phase})
}

// effect is an intent and its result written by this run.
func (p *seamTPlan) effect(op string, item uint64) {
	for _, phase := range []migrate.EffectPhase{migrate.PhasePrepared, migrate.PhaseIntentDurable, migrate.PhaseEffectDone, migrate.PhaseResultDurable} {
		p.frame(op, item, p.seq, phase)
	}
	p.seq += 2
}

// failed is an intent written by this run whose effect fails; it stays open.
func (p *seamTPlan) failed(op string, item uint64) uint64 {
	seq := p.seq
	p.frame(op, item, seq, migrate.PhasePrepared)
	p.frame(op, item, seq, migrate.PhaseIntentDurable)
	p.seq++
	return seq
}

// resolve is the result line this run writes for the open intent at seq.
func (p *seamTPlan) resolve(op string, item, seq uint64) {
	p.frame(op, item, seq, migrate.PhaseEffectDone)
	p.frame(op, item, seq, migrate.PhaseResultDurable)
	p.seq++
}

// seamTWantFrames is the complete ordered inventory of a scenario's observed run. Each journaled effect has its
// four checkpoints; the restores undo every applied item from the last to the first.
func seamTWantFrames(sc seamTScenario, items []seamTItem, linesBefore uint64) []migrate.EffectFrame {
	p := &seamTPlan{mode: sc.mode(), seq: linesBefore + 1}
	reverseAll := func() {
		for _, it := range slices.Backward(items) {
			p.effect("restore", it.ID)
		}
		p.effect("rolled-back", 0)
	}
	if sc.rollback {
		p.effect("reverse", 0)
		if sc.layout.endState == "start" {
			p.effect("stop", 0)
		}
		reverseAll()
		return p.frames
	}
	for _, it := range items {
		p.effect(seamTRoleOp[it.Role], it.ID)
	}
	if sc.layout.endState == "start" {
		if sc.layout.failStart {
			seq := p.failed("start", 0)
			p.effect("reverse-auto", 0)
			p.resolve("start", 0, seq)
			reverseAll()
			return p.frames
		}
		p.effect("start", 0)
	}
	p.effect("commit", 0)
	return p.frames
}

// seamTMoment is what a callback saw at one frame.
type seamTMoment struct {
	Frame       migrate.EffectFrame
	Events      []seamTEvent
	Staging     []string          // unpublished journal preparations in the migration root
	Sidecars    map[string][]byte // the restore directory of the newest journal, by file name
	Images      map[string]seamTImage
	State       string
	Generations []string
	Stops       int
	Observes    int
	Err         string
}

func (f *seamTFixture) moment(fr migrate.EffectFrame) seamTMoment {
	mo := seamTMoment{Frame: fr, Images: make(map[string]seamTImage), Sidecars: make(map[string][]byte)}
	var errs []error
	events, err := seamTEvents(f)
	errs = append(errs, err)
	mo.Events = events
	roots, err := os.ReadDir(filepath.Join(f.opts.StateDir, "migration"))
	errs = append(errs, err)
	for _, e := range roots {
		if strings.HasPrefix(e.Name(), ".preparing-") {
			mo.Staging = append(mo.Staging, e.Name())
		}
	}
	if dir, err := seamTJournalDir(f); err == nil {
		restore := filepath.Join(dir, "restore")
		entries, err := os.ReadDir(restore)
		errs = append(errs, err)
		for _, e := range entries {
			data, err := os.ReadFile(filepath.Join(restore, e.Name()))
			errs = append(errs, err)
			mo.Sidecars[e.Name()] = data
		}
	}
	for _, it := range f.items {
		im, err := seamTImageOf(it.Path)
		errs = append(errs, err)
		mo.Images[it.Path] = im
	}
	f.mu.Lock()
	mo.State, mo.Generations, mo.Stops, mo.Observes = f.state, slices.Clone(f.generations), f.stops, f.observes
	f.mu.Unlock()
	if err := errors.Join(errs...); err != nil {
		mo.Err = err.Error()
	}
	return mo
}

// seamTObservedRun runs a scenario with the collector's observer; for a rollback scenario it first commits the
// layout without an observer. It returns the observed run's outcome and the number of journal lines before it.
func seamTObservedRun(t *testing.T, f *seamTFixture, sc seamTScenario, col *seamTCollector) (seamTOutcome, uint64) {
	t.Helper()
	fx := f.effects().WithEffectObserver(col.observe)
	if !sc.rollback {
		return seamTForward(t, f, col, fx), 0
	}
	if out := seamTForward(t, f, nil, f.effects()); out.Code != 0 {
		t.Fatalf("forward run before the rollback: %+v", out)
	}
	events, err := seamTEvents(f)
	if err != nil {
		t.Fatalf("events before the rollback: %v", err)
	}
	return seamTRollback(t, f, col, fx), uint64(len(events))
}

func TestEffectObserverInventory(t *testing.T) {
	for name, sc := range seamTScenarios() {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), sc.layout)
			col := &seamTCollector{f: f}
			got, linesBefore := seamTObservedRun(t, f, sc, col)
			seamTCheckOutcome(t, "observed run", sc, f, got)
			col.checkStrays(t)
			seamTCheckManifest(t, f)
			if phase := seamTJournalPhase(t, f); phase != sc.endPhase() {
				t.Errorf("journal ends %q, want %q", phase, sc.endPhase())
			}
			frames, _, _ := col.snapshot()
			if diff := gocmp.Diff(seamTWantFrames(sc, f.items, linesBefore), frames); diff != "" {
				t.Errorf("frames of the run (-want +got), stderr %q:\n%s", got.Stderr, diff)
			}
		})
	}
}

func TestEffectObserverPosition(t *testing.T) {
	for name, sc := range seamTScenarios() {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), sc.layout)
			col := &seamTCollector{f: f}
			got, linesBefore := seamTObservedRun(t, f, sc, col)
			seamTCheckOutcome(t, "observed run", sc, f, got)
			col.checkStrays(t)
			_, moments, _ := col.snapshot()
			for _, fr := range seamTWantFrames(sc, f.items, linesBefore) {
				i := slices.IndexFunc(moments, func(mo seamTMoment) bool { return mo.Frame == fr })
				if i < 0 {
					t.Errorf("%+v: the observer was never called there; stderr %q", fr, got.Stderr)
					continue
				}
				seamTCheckPosition(t, f, moments[i])
			}
		})
	}
}

// seamTCheckPosition checks what the snapshot taken inside the callback shows on disk: before the intent, every
// earlier line and not the intent; at the intent, the intent newest and the effect absent; after the effect, the
// effect visible and no result; after the result, the result of that operation and item newest. The rows see only
// what is visible on disk, never whether it was synced.
func seamTCheckPosition(t *testing.T, f *seamTFixture, mo seamTMoment) {
	t.Helper()
	fr := mo.Frame
	if mo.Err != "" {
		t.Errorf("%+v: snapshot failed: %s", fr, mo.Err)
		return
	}
	var intent seamTEvent
	if fr.Phase == migrate.PhasePrepared {
		seamTCheckPrepared(t, f, mo)
	} else if !seamTCheckJournaled(t, f, mo, &intent) {
		return
	}
	seamTCheckEffect(t, f, mo, intent)
}

// itemByID returns the fixture's item with id.
func (f *seamTFixture) itemByID(id uint64) (seamTItem, bool) {
	i := slices.IndexFunc(f.items, func(it seamTItem) bool { return it.ID == id })
	if i < 0 {
		return seamTItem{}, false
	}
	return f.items[i], true
}

// seamTSidecar is the restore plan the engine writes before a restore intent.
type seamTSidecar struct {
	Result string             `json:"result"`
	Input  *seamTJournalImage `json:"input"`
	Output *seamTJournalImage `json:"output"`
	Target string             `json:"target"`
}

// seamTCheckPrepared checks a prepared frame: lines 1..Seq-1 on disk and the coming intent not, the newest line the
// previous step's result (the failed effect's open intent before an automatic reversal), and before a restore
// intent a sidecar plan that names the item and the images the fixture expects, with the pre-image bytes as its
// payload when the pre-image is a regular file. Fixture assumption, not an engine rule: a run of this fixture leaves
// no unpublished journal preparation.
func seamTCheckPrepared(t *testing.T, f *seamTFixture, mo seamTMoment) {
	t.Helper()
	fr := mo.Frame
	if fr.Seq == 0 {
		t.Errorf("%+v: a prepared frame must name the sequence number of the coming intent", fr)
		return
	}
	want := make([]uint64, 0, fr.Seq-1)
	for seq := uint64(1); seq < fr.Seq; seq++ {
		want = append(want, seq)
	}
	var got []uint64
	for _, e := range mo.Events {
		got = append(got, e.Seq)
	}
	if !slices.Equal(want, got) {
		t.Errorf("%+v: lines on disk %v, want exactly %v: every earlier line and not the coming intent", fr, got, want)
	}
	if n := len(mo.Events); n > 0 && fr.Op != "reverse-auto" && mo.Events[n-1].Action != "done" {
		t.Errorf("%+v: newest line %+v, want the previous step's result", fr, mo.Events[n-1])
	}
	if len(mo.Staging) != 0 {
		t.Errorf("%+v: unpublished journal preparation %v remains", fr, mo.Staging)
	}
	if fr.Op != "restore" {
		return
	}
	name := fmt.Sprintf("%d.json", fr.Seq)
	raw, ok := mo.Sidecars[name]
	if !ok {
		t.Errorf("%+v: restore sidecar %s is not on disk; the restore directory holds %d files", fr, name, len(mo.Sidecars))
		return
	}
	var plan seamTSidecar
	if err := json.Unmarshal(bytes.TrimSuffix(raw, []byte{'\n'}), &plan); err != nil {
		t.Errorf("%+v: restore sidecar %s: %v", fr, name, err)
		return
	}
	it, ok := f.itemByID(fr.Item)
	if !ok {
		t.Errorf("%+v: the fixture has no item %d", fr, fr.Item)
		return
	}
	if plan.Result != "exact" || plan.Target != it.Path || plan.Input == nil || plan.Output == nil {
		t.Errorf("%+v: sidecar %+v, want an exact restore of %s", fr, plan, it.Path)
		return
	}
	if msg := it.After.recorded(plan.Input.Kind, plan.Input.Mode, plan.Input.SHA256); msg != "" {
		t.Errorf("%+v: sidecar input is not the post-image: %s", fr, msg)
	}
	if msg := it.Before.recorded(plan.Output.Kind, plan.Output.Mode, plan.Output.SHA256); msg != "" {
		t.Errorf("%+v: sidecar output is not the pre-image: %s", fr, msg)
	}
	if it.Before.Kind != "regular" {
		return
	}
	// A restore to a regular pre-image also writes that pre-image as its payload before the intent.
	payload := fmt.Sprintf("%d.bin", fr.Seq)
	data, ok := mo.Sidecars[payload]
	switch {
	case !ok:
		t.Errorf("%+v: restore payload %s is not on disk before the intent", fr, payload)
	case string(data) != it.Before.Data:
		t.Errorf("%+v: restore payload %s holds %q, want the pre-image %q", fr, payload, data, it.Before.Data)
	}
}

// seamTCheckJournaled checks the journal position of an intent-durable, effect-done or result-durable frame and
// returns the intent line it names.
func seamTCheckJournaled(t *testing.T, f *seamTFixture, mo seamTMoment, intent *seamTEvent) bool {
	t.Helper()
	fr := mo.Frame
	i := slices.IndexFunc(mo.Events, func(e seamTEvent) bool { return e.Seq == fr.Seq })
	if i < 0 {
		t.Errorf("%+v: no line with seq %d on disk; events %+v", fr, fr.Seq, mo.Events)
		return false
	}
	*intent = mo.Events[i]
	if intent.Action != "intent" || intent.Op != fr.Op || intent.Item != fr.Item {
		t.Errorf("%+v: line %d is %+v, want the %s intent of item %d", fr, fr.Seq, *intent, fr.Op, fr.Item)
	}
	newest := mo.Events[len(mo.Events)-1]
	open, resolved := seamTOpen(mo.Events)
	switch fr.Phase {
	case migrate.PhaseIntentDurable:
		if newest.Seq != fr.Seq {
			t.Errorf("%+v: newest line on disk is %+v, want the intent itself", fr, newest)
		}
	case migrate.PhaseEffectDone:
		if len(open) == 0 || open[len(open)-1] != fr.Seq {
			t.Errorf("%+v: unresolved intents %v, want %d newest and its result not on disk", fr, open, fr.Seq)
		}
	case migrate.PhaseResultDurable:
		result := fr.Op
		if fr.Op == "start" && f.layout.failStart {
			result = "skip"
		}
		if newest.Action != "done" || newest.Op != result || newest.Item != fr.Item || resolved != fr.Seq {
			t.Errorf("%+v: newest line on disk %+v resolves intent %d, want the %s result of item %d resolving %d", fr, newest, resolved, result, fr.Item, fr.Seq)
		}
	default:
		t.Errorf("%+v: unknown phase", fr)
	}
	return true
}

// seamTCheckEffect checks the effect named by a frame against the fixture's expected images: not applied at
// prepared and intent-durable, visible on disk afterwards; global operations show the actual state.
func seamTCheckEffect(t *testing.T, f *seamTFixture, mo seamTMoment, intent seamTEvent) {
	t.Helper()
	fr := mo.Frame
	image := func(path string, want seamTWant, what string) {
		t.Helper()
		if msg := want.mismatch(mo.Images[path]); msg != "" {
			t.Errorf("%+v: %s at %s: %s", fr, what, path, msg)
		}
	}
	allItems := func(after bool) {
		t.Helper()
		for _, it := range f.items {
			want := it.Before
			if after {
				want = it.After
			}
			image(it.Path, want, "item image")
		}
	}
	state := func(want string) {
		t.Helper()
		if mo.State != want {
			t.Errorf("%+v: supervisor %q, want %q", fr, mo.State, want)
		}
	}
	applied := fr.Phase == migrate.PhaseEffectDone || fr.Phase == migrate.PhaseResultDurable
	seamTCheckLinked(t, f, mo, applied)
	switch fr.Op {
	case "install", "publish", "settings", "marker":
		it, _ := f.itemByID(fr.Item)
		want, what := it.Before, "pre-image before the effect"
		if applied {
			want, what = it.After, "post-image after the effect"
		}
		image(it.Path, want, what)
	case "restore":
		it, _ := f.itemByID(fr.Item)
		want, what := it.After, "post-image before the restore"
		if applied {
			want, what = it.Before, "pre-image after the restore"
		}
		image(it.Path, want, what)
	case "start":
		switch {
		case !applied:
			if len(mo.Generations) != 0 {
				t.Errorf("%+v: Start already called for %v", fr, mo.Generations)
			}
			state("absent")
		case f.layout.failStart:
			state("absent")
		default:
			state("serving")
			if intent.Generation == nil || !slices.Equal(mo.Generations, []string{*intent.Generation}) {
				t.Errorf("%+v: Start calls %v, want one with the journaled generation %v", fr, mo.Generations, intent.Generation)
			}
		}
	case "stop":
		if applied {
			state("absent")
			if mo.Stops != 1 {
				t.Errorf("%+v: %d Stop calls, want 1", fr, mo.Stops)
			}
		} else {
			state("serving")
			if mo.Stops != 0 {
				t.Errorf("%+v: %d Stop calls before the effect, want 0", fr, mo.Stops)
			}
		}
	case "commit":
		allItems(true)
		if f.layout.endState == "start" {
			state("serving")
		} else {
			state("absent")
		}
	case "rolled-back":
		allItems(false)
		state("absent")
	case "reverse", "reverse-auto":
		// The intent on disk is the whole effect; the journal checks cover it.
	default:
		t.Errorf("%+v: unexpected operation", fr)
	}
}

// seamTCheckLinked requires the hard-linked settings pair to be one file wherever both names hold the same image:
// everywhere except between the two members' effects, forward (leader first) and backward (follower first).
func seamTCheckLinked(t *testing.T, f *seamTFixture, mo seamTMoment, applied bool) {
	t.Helper()
	fr := mo.Frame
	if f.leader == 0 {
		return
	}
	switch {
	case fr.Op == "settings" && ((fr.Item == f.leader && applied) || (fr.Item == f.follower && !applied)):
		return
	case fr.Op == "restore" && ((fr.Item == f.follower && applied) || (fr.Item == f.leader && !applied)):
		return
	}
	a, b := mo.Images[f.regShared], mo.Images[f.regLocal]
	if a.Kind != "regular" || b.Kind != "regular" || a.Dev != b.Dev || a.Ino != b.Ino {
		t.Errorf("%+v: %s and %s are not one file (%s %d:%d, %s %d:%d)", fr, f.regShared, f.regLocal, a.Kind, a.Dev, a.Ino, b.Kind, b.Dev, b.Ino)
	}
}

// seamTEntry is one inventory entry: kind, permission bits, size, digest, link target, and the other names of the
// same file in the inventory.
type seamTEntry struct {
	Kind   string
	Mode   fs.FileMode
	Size   int64
	SHA256 string
	Link   string
	Names  []string
}

// seamTInventory lists every entry below root by its slash-separated relative path. normalize, when non-nil, maps
// a regular file's bytes before they are measured.
func seamTInventory(root string, normalize func(rel string, data []byte) []byte) (map[string]seamTEntry, error) {
	inv := make(map[string]seamTEntry)
	type fileID struct{ dev, ino uint64 }
	names := make(map[fileID][]string)
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		e := seamTEntry{Kind: info.Mode().Type().String(), Mode: info.Mode().Perm()}
		switch {
		case info.Mode().IsRegular():
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if normalize != nil {
				data = normalize(rel, data)
			}
			sum := sha256.Sum256(data)
			e.Kind, e.Size, e.SHA256 = "regular", int64(len(data)), hex.EncodeToString(sum[:])
			if st, ok := info.Sys().(*syscall.Stat_t); ok {
				id := fileID{dev: uint64(st.Dev), ino: uint64(st.Ino)}
				names[id] = append(names[id], rel)
			}
		case info.Mode()&fs.ModeSymlink != 0:
			if e.Link, err = os.Readlink(path); err != nil {
				return err
			}
		}
		inv[rel] = e
		return nil
	})
	for _, group := range names {
		for _, rel := range group {
			e := inv[rel]
			e.Names = slices.DeleteFunc(slices.Clone(group), func(n string) bool { return n == rel })
			slices.Sort(e.Names)
			inv[rel] = e
		}
	}
	return inv, err
}

// seamTHeld is what a holding callback and the test compare: the home and journal, and the effect calls made.
type seamTHeld struct {
	Inventory   map[string]seamTEntry
	Generations []string
	Stops       int
	Observes    int
	Err         string
}

func (f *seamTFixture) held() seamTHeld {
	inv, err := seamTInventory(f.dir, nil)
	h := seamTHeld{Inventory: inv}
	if err != nil {
		h.Err = err.Error()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	h.Generations, h.Stops, h.Observes = slices.Clone(f.generations), f.stops, f.observes
	return h
}

func TestEffectObserverSynchronous(t *testing.T) {
	start := seamTScenario{layout: seamTLayout{shape: seamTRegistered, endState: "start", futureBreadcrumb: true, marker: true}}
	keepStopped := seamTScenario{layout: seamTLayout{shape: seamTProject, endState: "keep-stopped", marker: true}}
	rollback := seamTScenario{layout: seamTLayout{shape: seamTRegistered, endState: "start", marker: true}, rollback: true}
	tests := map[string]struct {
		sc    seamTScenario
		op    string
		phase migrate.EffectPhase
	}{
		"success: start held before the first intent":           {sc: start, op: "install", phase: migrate.PhasePrepared},
		"success: start held at the install intent":             {sc: start, op: "install", phase: migrate.PhaseIntentDurable},
		"success: start held after a settings effect":           {sc: start, op: "settings", phase: migrate.PhaseEffectDone},
		"success: start held after the marker result":           {sc: start, op: "marker", phase: migrate.PhaseResultDurable},
		"success: start held before the supervisor starts":      {sc: start, op: "start", phase: migrate.PhaseIntentDurable},
		"success: start held after the commit effect":           {sc: start, op: "commit", phase: migrate.PhaseEffectDone},
		"success: keep-stopped held at the kept marker":         {sc: keepStopped, op: "marker", phase: migrate.PhaseEffectDone},
		"success: rollback held after the reversal is recorded": {sc: rollback, op: "reverse", phase: migrate.PhaseResultDurable},
		"success: rollback held before the stop":                {sc: rollback, op: "stop", phase: migrate.PhaseIntentDurable},
		"success: rollback held with a restore sidecar on disk": {sc: rollback, op: "restore", phase: migrate.PhasePrepared},
		"success: rollback held after a restore":                {sc: rollback, op: "restore", phase: migrate.PhaseEffectDone},
		"success: rollback held at the rolled-back intent":      {sc: rollback, op: "rolled-back", phase: migrate.PhaseIntentDurable},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), tt.sc.layout)
			linesBefore := uint64(0)
			if tt.sc.rollback {
				if out := seamTForward(t, f, nil, f.effects()); out.Code != 0 {
					t.Fatalf("forward run before the rollback: %+v", out)
				}
				events, err := seamTEvents(f)
				if err != nil {
					t.Fatalf("events before the rollback: %v", err)
				}
				linesBefore = uint64(len(events))
			}

			h := &seamTHold{op: tt.op, phase: tt.phase, reached: make(chan struct{}), release: make(chan struct{})}
			col := &seamTCollector{f: f, hold: h}
			fx := f.effects().WithEffectObserver(col.observe)
			r := seamTStart(t, col, func(ctx context.Context, out, errOut io.Writer) int {
				if tt.sc.rollback {
					return migrate.Rollback(ctx, f.opts, fx, out, errOut)
				}
				return migrate.Forward(ctx, f.opts, fx, out, errOut)
			})
			expired, stopTimer := r.deadline()
			defer stopTimer()
			select {
			case <-h.reached:
			case o := <-r.done:
				seamTFailOnPanic(t, "the held run", o)
				t.Fatalf("engine returned (%+v) without reaching %s %s", o, tt.op, tt.phase)
			case <-expired:
				r.stop(t)
				t.Fatalf("%s %s not reached before the run's deadline", tt.op, tt.phase)
			}
			var outcome seamTOutcome
			returned := false
			select {
			case outcome = <-r.done:
				returned = true
				seamTFailOnPanic(t, "the held run", outcome)
				t.Errorf("engine returned (%+v) while the observer held %s %s", outcome, tt.op, tt.phase)
			case <-time.After(seamTHoldWindow):
			}
			during := f.held()
			if diff := gocmp.Diff(h.atEntry, during); diff != "" {
				t.Errorf("home, journal or effect calls changed while the observer held %s %s (-at entry +after the window):\n%s", tt.op, tt.phase, diff)
			}
			col.checkStrays(t)
			h.unblock()
			if !returned {
				outcome = r.wait(t, "the held run after its release")
			}
			seamTCheckOutcome(t, "held run", tt.sc, f, outcome)
			frames, _, _ := col.snapshot()
			if diff := gocmp.Diff(seamTWantFrames(tt.sc, f.items, linesBefore), frames); diff != "" {
				t.Errorf("frames of the held run (-want +got):\n%s", diff)
			}
			col.checkStrays(t)
		})
	}
}

// seamTBackupIdentity matches the device and inode recorded for the prior stable binary, which differ between two
// otherwise identical homes.
var seamTBackupIdentity = regexp.MustCompile(`"dev":[0-9]+,"ino":[0-9]+`)

// seamTComparable is a run's outcome, journal end and home inventory with the values that differ between identical
// runs replaced: the journal's timestamp name, the random start generation and the prior binary's file identity.
type seamTComparable struct {
	Outcomes  []seamTOutcome
	Phase     string
	Inventory map[string]seamTEntry
}

func seamTComparableRun(t *testing.T, dir string, sc seamTScenario, withObserver func(migrate.Effects) migrate.Effects) seamTComparable {
	t.Helper()
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("RemoveAll(%s): %v", dir, err)
	}
	f := seamTNewFixture(t, dir, sc.layout)
	fx := withObserver(f.effects())
	var c seamTComparable
	c.Outcomes = append(c.Outcomes, seamTForward(t, f, nil, fx))
	if sc.rollback {
		c.Outcomes = append(c.Outcomes, seamTRollback(t, f, nil, fx))
	}
	c.Phase = seamTJournalPhase(t, f)
	f.mu.Lock()
	generations := slices.Clone(f.generations)
	f.mu.Unlock()
	inv, err := seamTInventory(dir, func(rel string, data []byte) []byte {
		for _, g := range generations {
			data = bytes.ReplaceAll(data, []byte(g), []byte("<generation>"))
		}
		if strings.HasSuffix(rel, "/install-backup.json") {
			data = seamTBackupIdentity.ReplaceAll(data, []byte(`"dev":0,"ino":0`))
		}
		return data
	})
	if err != nil {
		t.Fatalf("inventory of %s: %v", dir, err)
	}
	journals := make(map[string]bool)
	normal := func(rel string) string {
		parts := strings.Split(rel, "/")
		for i := 1; i < len(parts); i++ {
			if parts[i-1] == "migration" && !strings.HasPrefix(parts[i], ".preparing-") {
				journals[parts[i]] = true
				parts[i] = "<journal>"
			}
		}
		return strings.Join(parts, "/")
	}
	c.Inventory = make(map[string]seamTEntry, len(inv))
	for rel, e := range inv {
		for i, n := range e.Names {
			e.Names[i] = normal(n)
		}
		c.Inventory[normal(rel)] = e
	}
	if len(journals) > 1 {
		t.Fatalf("journals %v would collapse into one key of the normalised inventory", journals)
	}
	return c
}

func TestEffectObserverNilDefault(t *testing.T) {
	tests := map[string]struct {
		sc       seamTScenario
		wantCode []int
	}{
		"success: start, registered shape": {
			sc:       seamTScenario{layout: seamTLayout{shape: seamTRegistered, endState: "start", futureBreadcrumb: true, marker: true}},
			wantCode: []int{0},
		},
		"success: keep-stopped with the existing marker, project shape": {
			sc:       seamTScenario{layout: seamTLayout{shape: seamTProject, endState: "keep-stopped", marker: true}},
			wantCode: []int{0},
		},
		"success: start and rollback, registered shape": {
			sc:       seamTScenario{layout: seamTLayout{shape: seamTRegistered, endState: "start", marker: true}, rollback: true},
			wantCode: []int{0, 0},
		},
		"error: automatic reversal after a failed start, project shape": {
			sc:       seamTScenario{layout: seamTLayout{shape: seamTProject, endState: "start", marker: true, failStart: true}},
			wantCode: []int{1},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(seamTTempDir(t), "case")
			base := seamTComparableRun(t, dir, tt.sc, func(fx migrate.Effects) migrate.Effects { return fx })
			var codes []int
			for _, o := range base.Outcomes {
				codes = append(codes, o.Code)
			}
			if !slices.Equal(codes, tt.wantCode) || base.Phase != tt.sc.endPhase() {
				t.Errorf("run without an observer: exit codes %v and journal %q, want %v and %q; outcomes %+v", codes, base.Phase, tt.wantCode, tt.sc.endPhase(), base.Outcomes)
			}
			for label, with := range map[string]func(migrate.Effects) migrate.Effects{
				"nil observer":               func(fx migrate.Effects) migrate.Effects { return fx.WithEffectObserver(nil) },
				"observer that does nothing": func(fx migrate.Effects) migrate.Effects { return fx.WithEffectObserver(func(migrate.EffectFrame) {}) },
			} {
				got := seamTComparableRun(t, dir, tt.sc, with)
				if diff := gocmp.Diff(base, got); diff != "" {
					t.Errorf("run with a %s differs from a run without an observer (-without +with):\n%s", label, diff)
				}
			}
		})
	}
}

// seamTSetObserver sets cli.Process.ObserveMigration, reached by name so that the rows compile before it exists.
func seamTSetObserver(t *testing.T, p *cli.Process, observe migrate.EffectObserver) {
	t.Helper()
	field := reflect.ValueOf(p).Elem().FieldByName("ObserveMigration")
	if !field.IsValid() {
		t.Fatalf("cli.Process has no field ObserveMigration")
	}
	if field.Type() != reflect.TypeFor[migrate.EffectObserver]() {
		t.Fatalf("cli.Process.ObserveMigration has type %v, want migrate.EffectObserver", field.Type())
	}
	if !field.IsNil() {
		t.Fatalf("cli.Process.ObserveMigration is not nil by default")
	}
	field.Set(reflect.ValueOf(observe))
}

// seamTRollbackArgv is the admitted command of the routing rows.
var seamTRollbackArgv = []string{"model-gateway", "migrate", "--rollback"}

// seamTCommitted commits the layout with the engine and returns the number of journal lines it wrote.
func seamTCommitted(t *testing.T, f *seamTFixture) uint64 {
	t.Helper()
	if out := seamTForward(t, f, nil, f.effects()); out.Code != 0 {
		t.Fatalf("forward run before the rollback: %+v", out)
	}
	events, err := seamTEvents(f)
	if err != nil {
		t.Fatalf("events before the rollback: %v", err)
	}
	return uint64(len(events))
}

// seamTCommandRollback commits the layout with the engine, then runs migrate --rollback through the command with
// its real dependencies, the synthetic input in and the row's cancellable context. The public port is disabled and
// no guardian record exists, so the command answers its own observation directly: no listener probe, no child
// process and no network. observe, when non-nil, is set as the command's observer.
func seamTCommandRollback(t *testing.T, f *seamTFixture, col *seamTCollector, observe migrate.EffectObserver, in *seamTInput) (seamTOutcome, uint64) {
	t.Helper()
	linesBefore := seamTCommitted(t, f)
	p := f.process(in)
	if observe != nil {
		seamTSetObserver(t, &p, observe)
	}
	got := seamTRunToEnd(t, col, "migrate --rollback", func(ctx context.Context, out, errOut io.Writer) int {
		return cli.RunProcessContext(ctx, seamTRollbackArgv, strings.NewReader(""), out, errOut, p)
	})
	return got, linesBefore
}

func TestEffectObserverRoutedFromProcess(t *testing.T) {
	tests := map[string]seamTLayout{
		"success: migrate --rollback after keep-stopped reports every checkpoint, registered shape": {shape: seamTRegistered, endState: "keep-stopped", marker: true},
		"success: migrate --rollback after keep-stopped reports every checkpoint, project shape":    {shape: seamTProject, endState: "keep-stopped"},
	}
	for name, l := range tests {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), l)
			col := &seamTCollector{}
			sc := seamTScenario{layout: l, rollback: true}
			got, linesBefore := seamTCommandRollback(t, f, col, col.observe, &seamTInput{})
			seamTCheckOutcome(t, "migrate --rollback", sc, f, got)
			col.checkStrays(t)
			frames, _, _ := col.snapshot()
			if diff := gocmp.Diff(seamTWantFrames(sc, f.items, linesBefore), frames); diff != "" {
				t.Errorf("frames delivered to Process.ObserveMigration (-want +got):\n%s", diff)
			}
			if phase := seamTJournalPhase(t, f); phase != "rolled-back" {
				t.Errorf("journal ends %q, want rolled-back", phase)
			}
			seamTCheckRestored(t, f)
		})
	}
}

// seamTCheckRestored requires every destination of the fixture to be back at its pre-image.
func seamTCheckRestored(t *testing.T, f *seamTFixture) {
	t.Helper()
	for _, it := range f.items {
		im, err := seamTImageOf(it.Path)
		if err != nil {
			t.Fatalf("image of %s: %v", it.Path, err)
		}
		if msg := it.Before.mismatch(im); msg != "" {
			t.Errorf("%s after the rollback: %s", it.Path, msg)
		}
	}
}

// TestEffectObserverCancellation pins that the command's context reaches the migration: a rollback parked at a
// checkpoint, whose context is then cancelled and whose observer is then released, ends at its next cancellation
// point, refused, with nothing done after the checkpoint, and its goroutine is joined before the row returns.
func TestEffectObserverCancellation(t *testing.T) {
	tests := map[string]struct {
		layout seamTLayout
		op     string
		phase  migrate.EffectPhase
	}{
		"error: cancelling the command's context ends a rollback parked after its reversal": {
			layout: seamTLayout{shape: seamTRegistered, endState: "keep-stopped", marker: true},
			op:     "reverse",
			phase:  migrate.PhaseResultDurable,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), tt.layout)
			linesBefore := seamTCommitted(t, f)
			h := &seamTHold{op: tt.op, phase: tt.phase, reached: make(chan struct{}), release: make(chan struct{})}
			col := &seamTCollector{hold: h}
			p := f.process(&seamTInput{})
			seamTSetObserver(t, &p, col.observe)
			r := seamTStart(t, col, func(ctx context.Context, out, errOut io.Writer) int {
				return cli.RunProcessContext(ctx, seamTRollbackArgv, strings.NewReader(""), out, errOut, p)
			})
			expired, stopTimer := r.deadline()
			defer stopTimer()
			select {
			case <-h.reached:
			case o := <-r.done:
				seamTFailOnPanic(t, "the rollback before its checkpoint", o)
				t.Fatalf("the rollback ended (%+v) without reaching %s %s", o, tt.op, tt.phase)
			case <-expired:
				r.stop(t)
				t.Fatalf("%s %s not reached before the run's deadline", tt.op, tt.phase)
			}
			r.cancel()
			h.unblock()
			got := r.wait(t, "the cancelled rollback")
			if got.Code != 1 || got.Stdout != "" {
				t.Errorf("cancelled rollback %+v, want exit status 1 (a refusal) with no stdout", got)
			}
			col.checkStrays(t)
			frames, _, _ := col.snapshot()
			want := &seamTPlan{mode: "rollback", seq: linesBefore + 1}
			want.effect(tt.op, 0)
			if diff := gocmp.Diff(want.frames, frames); diff != "" {
				t.Errorf("frames of the cancelled rollback, want none after the checkpoint (-want +got):\n%s", diff)
			}
			if phase := seamTJournalPhase(t, f); phase != "rollback" {
				t.Errorf("journal is %q after the cancelled rollback, want the reversal recorded and nothing restored (rollback)", phase)
			}
			for _, it := range f.items {
				im, err := seamTImageOf(it.Path)
				if err != nil {
					t.Fatalf("image of %s: %v", it.Path, err)
				}
				if msg := it.After.mismatch(im); msg != "" {
					t.Errorf("%s after the cancelled rollback, want its post-image: %s", it.Path, msg)
				}
			}
		})
	}
}

func TestEffectObserverHasNoProductTrigger(t *testing.T) {
	catalog := make(map[string]bool)
	for _, v := range config.Variables() {
		catalog[v.Name] = true
	}

	t.Run("command line and environment", func(t *testing.T) {
		// Each rejected command line must fail exactly like one the command-line contract tests already reject.
		baseline := []string{"--rollback", "--dry-run"}
		tests := map[string]struct {
			args    []string
			refused bool
		}{
			"error: rollback without a journal is refused":    {args: []string{"--rollback"}, refused: true},
			"error: --observe is not an option":               {args: []string{"--rollback", "--observe"}},
			"error: --observer is not an option":              {args: []string{"--observer", "--rollback"}},
			"error: --effect-observer is not an option":       {args: []string{"--rollback", "--effect-observer"}},
			"error: --observe-effects is not an option":       {args: []string{"--start", "--observe-effects"}},
			"error: --checkpoint is not an option":            {args: []string{"--keep-stopped", "--checkpoint"}},
			"error: --checkpoints is not an option":           {args: []string{"--rollback", "--checkpoints"}},
			"error: --frames is not an option":                {args: []string{"--rollback", "--frames"}},
			"error: --frame-fd is not an option":              {args: []string{"--rollback", "--frame-fd=3"}},
			"error: --hold is not an option":                  {args: []string{"--rollback", "--hold"}},
			"error: --crash-at is not an option":              {args: []string{"--rollback", "--crash-at=marker"}},
			"error: --trace is not an option":                 {args: []string{"--rollback", "--trace"}},
			"error: --debug is not an option":                 {args: []string{"--rollback", "--debug"}},
			"error: --test-observer is not an option":         {args: []string{"--rollback", "--test-observer"}},
			"error: positional observe word is not an option": {args: []string{"--rollback", "observe"}},
		}
		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), seamTLayout{shape: seamTRegistered, endState: "start", marker: true})
				before, err := seamTInventory(f.dir, nil)
				if err != nil {
					t.Fatalf("inventory before: %v", err)
				}
				var mu sync.Mutex
				var looked []string
				p := f.process(&seamTInput{})
				p.Lookup = func(key string) (string, bool) {
					mu.Lock()
					defer mu.Unlock()
					looked = append(looked, key)
					return "", false
				}
				run := func(args []string) seamTOutcome {
					return seamTRunToEnd(t, nil, fmt.Sprintf("migrate %v", args), func(ctx context.Context, out, errOut io.Writer) int {
						return cli.RunProcessContext(ctx, append([]string{"model-gateway", "migrate"}, args...), strings.NewReader(""), out, errOut, p)
					})
				}
				got := run(tt.args)
				want := seamTOutcome{Code: 1, Stderr: "model-gateway: migration refused: no migration journal.\n"}
				if !tt.refused {
					want = run(baseline)
					if want.Code != 2 || want.Stderr == "" {
						t.Fatalf("baseline migrate %v: %+v, want a usage error", baseline, want)
					}
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("migrate %v (-want +got):\n%s", tt.args, diff)
				}
				after, err := seamTInventory(f.dir, nil)
				if err != nil {
					t.Fatalf("inventory after: %v", err)
				}
				if diff := gocmp.Diff(before, after); diff != "" {
					t.Errorf("migrate %v changed the home (-before +after):\n%s", tt.args, diff)
				}
				mu.Lock()
				defer mu.Unlock()
				var unregistered []string
				for _, key := range looked {
					if !catalog[key] && !slices.Contains(unregistered, key) {
						unregistered = append(unregistered, key)
					}
				}
				if len(unregistered) != 0 {
					t.Errorf("migrate %v read environment variables outside the catalog: %v", tt.args, unregistered)
				}
			})
		}
	})

	t.Run("admitted rollback with and without the observer", func(t *testing.T) {
		tests := map[string]seamTLayout{
			"success: same output with Process.ObserveMigration set and nil, registered shape": {shape: seamTRegistered, endState: "keep-stopped", marker: true},
			"success: same output with Process.ObserveMigration set and nil, project shape":    {shape: seamTProject, endState: "keep-stopped", marker: true},
		}
		for name, l := range tests {
			t.Run(name, func(t *testing.T) {
				dir := filepath.Join(seamTTempDir(t), "case")
				sc := seamTScenario{layout: l, rollback: true}
				type result struct {
					Outcome seamTOutcome
					Phase   string
				}
				runOnce := func(observe bool) (result, []migrate.EffectFrame, uint64, *seamTFixture) {
					t.Helper()
					if err := os.RemoveAll(dir); err != nil {
						t.Fatalf("RemoveAll(%s): %v", dir, err)
					}
					f := seamTNewFixture(t, dir, l)
					col := &seamTCollector{}
					var obs migrate.EffectObserver
					if observe {
						obs = col.observe
					}
					in := &seamTInput{}
					got, linesBefore := seamTCommandRollback(t, f, col, obs, in)
					seamTCheckOutcome(t, fmt.Sprintf("migrate --rollback (observer set %t)", observe), sc, f, got)
					col.checkStrays(t)
					if names := in.outside(); len(names) != 0 {
						t.Errorf("migrate --rollback (observer set %t) asked for environment names outside the literal allowlist: %v", observe, names)
					}
					phase := seamTJournalPhase(t, f)
					if phase != "rolled-back" {
						t.Errorf("migrate --rollback (observer set %t): journal ends %q, want rolled-back", observe, phase)
					}
					seamTCheckRestored(t, f)
					frames, _, _ := col.snapshot()
					return result{Outcome: got, Phase: phase}, frames, linesBefore, f
				}
				without, _, _, _ := runOnce(false)
				with, frames, linesBefore, f := runOnce(true)
				if diff := gocmp.Diff(without, with); diff != "" {
					t.Errorf("run with Process.ObserveMigration set differs from one with it nil (-nil +set):\n%s", diff)
				}
				if diff := gocmp.Diff(seamTWantFrames(sc, f.items, linesBefore), frames); diff != "" {
					t.Errorf("frames delivered to Process.ObserveMigration (-want +got):\n%s", diff)
				}
			})
		}
	})
}
