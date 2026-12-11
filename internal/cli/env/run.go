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

// Package env implements the env command: it prints the Claude Code settings env block or applies or removes
// gateway wiring for project or user settings.
package env

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/jsonx"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/pins"
	"github.com/zchee/claude-model-gateway/internal/policy"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

const restartNotice = "new Claude Code sessions now use this wiring. Restart Claude Code, then open /model to see the Codex rows."

// aliases matches the pin alias display and notice order.
var aliases = [...]string{"opus", "sonnet", "fable"}

// Run prints or changes wiring according to the exact presence flags in flags.
func Run(ctx context.Context, call cmdctx.Call, flags map[string]bool) int {
	streams := call.Streams
	fail := func(status int, cause any) int {
		const prefix = "model-gateway: "
		msg := strings.TrimRight(fmt.Sprint(cause), "\n")
		msg = strings.ReplaceAll(msg, "\n", "; ")
		for strings.HasPrefix(msg, prefix) {
			msg = msg[len(prefix):]
		}
		_, _ = fmt.Fprintf(streams.Error, "%s%s\n", prefix, msg)
		return status
	}

	if code, blocked := checkFlags(flags, fail); blocked {
		return code
	}

	// Bind the admitted state directory after flag validation, before preview or mutation can read it.
	if err := call.BindStateDir(call.Cwd, nil); err != nil {
		return fail(1, err)
	}
	writeProject := flags["--write-project"]
	writeUser := flags["--write-user"]
	remove := flags["--remove"]
	reconcile := flags["--reconcile"]

	if !writeProject && !writeUser && !remove {
		return runPrint(call, fail)
	}

	scope := "project"
	if writeUser {
		scope = "user"
	}

	var projDir string
	if scope == "project" || !remove {
		var err error
		if projDir, err = resolveCwd(call); err != nil {
			return fail(1, err)
		}
	}

	home, err := call.Paths.HomeDir()
	if err != nil {
		return fail(1, err)
	}
	anchor, err := configanchor.Observe(home)
	if err != nil {
		gatewayHome, _ := call.Paths.GatewayHome()
		return fail(1, formatInstallError(&fs.PathError{Op: "verify", Path: gatewayHome, Err: err}))
	}
	defer func() { _ = anchor.Close() }()
	ctx = configanchor.With(ctx, anchor)

	stateDir, err := call.Paths.StateDir()
	if err != nil {
		return fail(1, err)
	}
	// Verify installation eligibility before inspecting settings, and publish before any wiring mutation.
	if err := ensureCommandPublished(ctx, call, remove, scope, projDir, stateDir); err != nil {
		if cmdctx.WriteLegacyRefusal(streams.Error, err) {
			return 1
		}
		return fail(1, formatInstallError(err))
	}

	if err := anchor.Check(); err != nil {
		return fail(1, err)
	}
	settingsProject := projDir
	if remove && scope == "user" {
		settingsProject = ""
	}
	bindings, err := observeSettings(call, settingsProject, anchor, !remove)
	if err != nil {
		return fail(1, err)
	}
	defer func() { _ = bindings.Close() }()
	var code int
	if remove {
		code = runRemove(ctx, call, scope, projDir, stateDir, fail, anchor, bindings)
	} else {
		code = runWrite(ctx, call, scope, projDir, stateDir, reconcile, fail, anchor, bindings)
	}
	if code == 0 {
		if err := bindings.Check(); err != nil {
			return fail(1, err)
		}
	}
	if code == 0 {
		if err := anchor.Check(); err != nil {
			return fail(1, err)
		}
	}
	return code
}

func checkFlags(flags map[string]bool, fail func(int, any) int) (int, bool) {
	for _, retired := range [...]string{"--mode", "--show-mode"} {
		if flags[retired] {
			return fail(2, fmt.Sprintf("env %s was removed. Use env --write-project for this project, env --write-user for a shared fallback, or env --remove to unwire this project.", retired)), true
		}
	}
	writeProject := flags["--write-project"]
	writeUser := flags["--write-user"]
	remove := flags["--remove"]
	reconcile := flags["--reconcile"]
	if writeProject && writeUser {
		return fail(2, "env accepts either --write-project or --write-user, not both"), true
	}
	if !remove && reconcile && !writeUser {
		return fail(2, "env --reconcile only applies to --write-user"), true
	}
	return 0, false
}

func runPrint(call cmdctx.Call, fail func(int, any) int) int {
	stateDir, err := call.Paths.StateDir()
	if err != nil {
		return fail(1, err)
	}
	in, err := pins.ReadInputs(stateDir)
	if err != nil {
		return fail(1, err)
	}
	store := wiring.Store{
		Paths:  call.Paths,
		Lookup: call.Lookup,
		Pins:   wiringPins(in.PinEnv(), in.Owned()),
	}
	encoded, err := encodeEnvBlock(store.EnvBlock("default"))
	if err != nil {
		return fail(1, err)
	}
	_, _ = fmt.Fprintf(
		call.Streams.Log,
		"add this to the \"env\" block of this project's .claude/settings.local.json:\n%s\nor use /model-gateway:model-gateway to run its env --write-project command\n\nProject wiring is the default: this local block keeps this project and its executor worktrees routed after restart.\nUse env --write-user only when you deliberately want the same fallback URL in every project.\n",
		string(encoded),
	)
	return 0
}

func observeSettings(call cmdctx.Call, project string, anchor *configanchor.Anchor, includeRegistered bool) (result *atomicfile.SettingsBindings, err error) {
	b := atomicfile.NewSettingsBindings(anchor.Refuse)
	defer func() {
		if result == nil {
			_ = b.Close()
		}
	}()
	var projects []string
	if includeRegistered {
		store := wiring.Store{Paths: call.Paths, Project: project, Lookup: call.Lookup}
		projects, err = store.RecordedProjectsForWrite()
		if err != nil {
			return nil, err
		}
	}
	paths := make([]string, 0, 1+2*(len(projects)+1))
	user, err := call.Paths.UserSettingsPath()
	if err != nil {
		return nil, err
	}
	paths = append(paths, user)
	for _, dir := range append(projects, project) {
		if !filepath.IsAbs(dir) {
			continue
		}
		if filepath.Clean(dir) != filepath.Clean(project) {
			// A stale registration has no settings to edit. If it later
			// appears, the replacement still refuses its unobserved path.
			if info, err := os.Stat(filepath.Clean(dir)); errors.Is(err, fs.ErrNotExist) || err == nil && !info.IsDir() {
				continue
			}
		}
		paths = append(paths, filepath.Join(dir, ".claude", "settings.json"), filepath.Join(dir, ".claude", "settings.local.json"))
	}
	if err := anchor.Check(); err != nil {
		return nil, err
	}
	for _, path := range paths {
		var configDir *os.File
		if filepath.Dir(path) == filepath.Dir(anchor.GatewayPath()) {
			configDir = anchor.Config()
		}
		if err := b.Observe(path, configDir); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func runRemove(ctx context.Context, call cmdctx.Call, scope, projDir, stateDir string, fail func(int, any) int, anchor *configanchor.Anchor, bindings *atomicfile.SettingsBindings) int {
	in, err := pins.ReadInputs(stateDir)
	if err != nil {
		return fail(1, err)
	}
	store := wiring.Store{
		Paths:   call.Paths,
		Project: projDir,
		Lookup:  call.Lookup,
		Pins:    wiringPins(in.PinEnv(), in.Owned()),
	}
	store = store.WithConfigAnchor(anchor).WithSettingsBindings(bindings)
	results, editErr := store.RemoveEnvContext(ctx, scope)
	for _, r := range results {
		reportPreservedPins(call.Streams.Log, r)
		if r.Changed {
			_, _ = fmt.Fprintf(call.Streams.Log, "removed from %s\n", r.File)
		}
	}
	if editErr != nil {
		return fail(1, editErr)
	}
	if scope == "project" {
		if err := store.RecordProjectContext(ctx); err != nil {
			return fail(1, err)
		}
	}
	// The obsolete mode file is a separate best-effort effect: an ended ctx does not start it.
	if err := ctx.Err(); err != nil {
		return fail(1, err)
	}
	_ = store.RetireModeConfig()
	return 0
}

func runWrite(ctx context.Context, call cmdctx.Call, scope, projDir, stateDir string, reconcile bool, fail func(int, any) int, anchor *configanchor.Anchor, bindings *atomicfile.SettingsBindings) int {
	if projDir != "" {
		preStore := (wiring.Store{
			Paths:   call.Paths,
			Project: projDir,
			Lookup:  call.Lookup,
		}).WithConfigAnchor(anchor).WithSettingsBindings(bindings)
		if err := preStore.RecordProjectContext(ctx); err != nil {
			return fail(1, err)
		}
	}

	before, err := pins.ReadInputs(stateDir)
	if err != nil {
		return fail(1, err)
	}

	var environ []string
	if call.Environ != nil {
		environ = call.Environ()
		if anchor != nil {
			if err := anchor.Check(); err != nil {
				return fail(1, err)
			}
		}
	}
	opts := pins.ProbeOptions{
		Executable: config.ClaudeBin.Get(call.Lookup),
		Environ:    environ,
		StateDir:   stateDir,
	}
	if anchor != nil {
		if err := anchor.Check(); err != nil {
			return fail(1, err)
		}
	}
	if err := bindings.Check(); err != nil {
		return fail(1, err)
	}
	if _, err := pins.RefreshDetected(ctx, opts, true); err != nil {
		return fail(1, err)
	}
	if anchor != nil {
		if err := anchor.Check(); err != nil {
			return fail(1, err)
		}
	}
	if err := bindings.Check(); err != nil {
		return fail(1, err)
	}
	if _, err := pins.RefreshCatalogPinsIn(ctx, stateDir); err != nil {
		return fail(1, err)
	}
	after, err := pins.ReadInputs(stateDir)
	if err != nil {
		return fail(1, err)
	}

	logPinUpdates(call.Streams.Log, before.Effective(), after.Effective())

	store := (wiring.Store{
		Paths:   call.Paths,
		Project: projDir,
		Lookup:  call.Lookup,
		Pins:    wiringPins(after.PinEnv(), mergeOwned(before.Owned(), after.Owned())),
	}).WithConfigAnchor(anchor).WithSettingsBindings(bindings)
	changes, err := store.SyncPins()
	if err != nil {
		return fail(1, err)
	}
	reportSyncPins(call.Streams.Log, changes)
	if err := refreshRegisteredClaudeWindow(call, store, stateDir); err != nil {
		return fail(1, err)
	}

	results, err := store.EditEnv(scope, false)
	if err != nil {
		return fail(1, err)
	}
	for _, r := range results {
		_, _ = fmt.Fprintf(call.Streams.Log, "written to %s\n", r.File)
	}
	_, _ = fmt.Fprintln(call.Streams.Log, restartNotice)

	if scope == "project" {
		if err := store.RecordProjectContext(ctx); err != nil {
			return fail(1, err)
		}
	}
	_ = store.RetireModeConfig()

	if scope == "user" {
		target := store.EnvBlock("default")[0].Value
		if err := bindings.Check(); err != nil {
			return fail(1, err)
		}
		conflicting, reconciled, err := store.ReconcileResults(target, reconcile)
		reportConflictHeader(call.Streams.Log, conflicting)
		if reconcile {
			for _, r := range reconciled {
				reportPreservedPins(call.Streams.Log, r)
			}
			reportReconciled(call.Streams.Log, len(reconciled))
		} else if len(conflicting) > 0 && err == nil {
			_, _ = fmt.Fprintln(call.Streams.Log, "project files were not changed. To confirm cleanup, invoke env --write-user --reconcile for the model-gateway-owned entries shown above.")
		}
		if err != nil {
			return fail(1, err)
		}
	}
	return 0
}

func resolveCwd(call cmdctx.Call) (string, error) {
	if call.Cwd == nil {
		return "", errors.New("working directory is not available")
	}
	dir, err := call.Cwd()
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(dir) {
		return "", fmt.Errorf("project directory %q is not absolute", dir)
	}
	return filepath.Clean(dir), nil
}

// hasRemovalTarget reports whether a removal could touch any file without creating one; a project removal sees a
// target when local settings exist or a non-user-aliasing shared project file exists.
func hasRemovalTarget(resolver paths.Resolver, scope, projDir string) (bool, error) {
	userFile, err := resolver.UserSettingsPath()
	if err != nil {
		return false, err
	}
	if scope == "user" {
		_, err := os.Lstat(userFile)
		return !errors.Is(err, fs.ErrNotExist), nil
	}
	localFile := filepath.Join(filepath.Clean(projDir), ".claude", "settings.local.json")
	if _, err := os.Lstat(localFile); !errors.Is(err, fs.ErrNotExist) {
		return true, nil
	}
	sharedFile := filepath.Join(filepath.Clean(projDir), ".claude", "settings.json")
	if filepath.Clean(sharedFile) == filepath.Clean(userFile) {
		return false, nil
	}
	sharedLInfo, err := os.Lstat(sharedFile)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err == nil {
		sharedInfo := sharedLInfo
		if sharedLInfo.Mode()&fs.ModeSymlink != 0 {
			if resolved, rerr := os.Stat(sharedFile); rerr == nil {
				sharedInfo = resolved
			}
		}
		if userInfo, userErr := os.Stat(userFile); userErr == nil && os.SameFile(sharedInfo, userInfo) {
			return false, nil
		}
	}
	return true, nil
}

func ensureCommandPublished(ctx context.Context, call cmdctx.Call, remove bool, scope, projDir, stateDir string) error {
	return selfinstall.WithEligibleHome(ctx, call.Paths, func(ctx context.Context) error {
		if remove {
			if hasTarget, err := hasRemovalTarget(call.Paths, scope, projDir); err != nil || !hasTarget {
				return err
			}
		}
		home, err := call.Paths.HomeDir()
		if err != nil {
			return err
		}
		var ver string
		if call.Version != nil {
			ver = call.Version()
		}
		if err := selfinstall.PublishCommand(ctx, call.Paths, selfinstall.Publication{Home: home, Version: ver}); err != nil {
			return err
		}
		if remove {
			return nil
		}
		// A write records the project through the anchor's descriptor of the default state directory, and a pin
		// refresh that created that directory by pathname would contradict the anchor's observation. So an absent
		// default directory is created here, through the same anchor, while the home lock is held and after the
		// legacy evidence is checked again. A removal rewrites only a registry that already exists, and an
		// independent state directory is not the anchored default, so neither creates it. The lexically clean
		// spelling only selects the anchor; the admitted spelling stays the state directory every consumer uses.
		anchor := configanchor.From(ctx, filepath.Clean(stateDir))
		if anchor == nil {
			return nil
		}
		if err := selfinstall.CheckLegacy(ctx, call.Paths); err != nil {
			return err
		}
		return anchor.InitializeGoGateway()
	})
}

func formatInstallError(err error) error {
	if msg := err.Error(); strings.HasPrefix(msg, "cannot ") || strings.HasPrefix(msg, "model-gateway") {
		return err
	}
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
		if pathErr.Err != nil {
			return fmt.Errorf("cannot verify model-gateway installation at %s: %w", pathErr.Path, pathErr.Err)
		}
		return fmt.Errorf("cannot verify model-gateway installation at %s", pathErr.Path)
	}
	return err
}

func encodeEnvBlock(block []wiring.Entry) ([]byte, error) {
	members := make([]jsonx.Member, len(block))
	for i, e := range block {
		members[i] = jsonx.Member{
			Name:  utf16.Encode([]rune(e.Key)),
			Value: jsonx.WireValue{Kind: '"', Text: utf16.Encode([]rune(e.Value))},
		}
	}
	doc := jsonx.WireValue{
		Kind: '{',
		Members: []jsonx.Member{{
			Name:  utf16.Encode([]rune("env")),
			Value: jsonx.WireValue{Kind: '{', Members: members},
		}},
	}
	return jsonx.EncodeState(doc)
}

func refreshRegisteredClaudeWindow(call cmdctx.Call, store wiring.Store, stateDir string) error {
	windows, err := policy.ReadWindows(filepath.Clean(filepath.Join(stateDir, "context-window.json")), call.Lookup)
	if err != nil {
		return nil
	}
	capVal := windows.Cap("claude")
	if capVal <= 0 {
		return nil
	}
	regs, _, err := store.Projects(false)
	if err != nil {
		return err
	}
	files := make([]string, 0, len(regs))
	for _, r := range regs {
		if r.File != "" {
			files = append(files, r.File)
		}
	}
	if len(files) == 0 {
		return nil
	}
	v := int(capVal)
	changes, err := store.SyncWindow(files, &v, &v)
	if err != nil {
		return err
	}
	for _, changed := range changes.Changed {
		_, _ = fmt.Fprintf(call.Streams.Log, "updated autoCompactWindow in %s\n", changed)
	}
	return nil
}

func wiringPins(entries []pins.Entry, owned map[string]map[string]bool) wiring.Pins {
	current := make([]wiring.Entry, len(entries))
	for i, e := range entries {
		current[i] = wiring.Entry{Key: e.Key, Value: e.Value}
	}
	ownedLists := make(map[string][]string, len(owned))
	for key, values := range owned {
		ownedLists[key] = slices.Sorted(maps.Keys(values))
	}
	return wiring.Pins{Current: current, Owned: ownedLists}
}

func mergeOwned(base, next map[string]map[string]bool) map[string]map[string]bool {
	merged := make(map[string]map[string]bool, len(base)+len(next))
	for _, m := range [...]map[string]map[string]bool{base, next} {
		for key, values := range m {
			dst := merged[key]
			if dst == nil {
				dst = make(map[string]bool, len(values))
				merged[key] = dst
			}
			maps.Copy(dst, values)
		}
	}
	return merged
}

func logPinUpdates(w io.Writer, before, after map[string]pins.Pin) {
	for _, alias := range aliases {
		prev, next := before[alias], after[alias]
		if prev.Value != "" && next.Value != "" && prev.Value != next.Value {
			_, _ = fmt.Fprintf(w, "model-gateway: %s pin moved %s -> %s\n", alias, prev.Value, next.Value)
		}
		if sign, _ := pins.Compare(next.Newest, next.Value); next.Source == "override" && sign == 1 {
			_, _ = fmt.Fprintf(w, "%s pinned by override to %s; catalog has %s; pin --%s default follows the catalog\n", alias, next.Value, next.Newest, alias)
		}
	}
}

func reportConflictHeader(w io.Writer, conflicting []wiring.Registration) {
	n := len(conflicting)
	if n == 0 {
		return
	}
	noun := "entries override"
	if n == 1 {
		noun = "entry overrides"
	}
	_, _ = fmt.Fprintf(w, "%d recorded project-local wiring %s the user-scoped URL:\n", n, noun)
	for _, c := range conflicting {
		_, _ = fmt.Fprintf(w, "  %s\n", c.File)
	}
}

func reportReconciled(w io.Writer, n int) {
	if n == 0 {
		return
	}
	noun := "projects"
	if n == 1 {
		noun = "project"
	}
	_, _ = fmt.Fprintf(w, "removed model-gateway-owned wiring from %d %s\n", n, noun)
}

func reportPreservedPins(w io.Writer, r wiring.EditResult) {
	if len(r.PreservedPins) == 0 {
		return
	}
	_, _ = fmt.Fprintf(w, "model-gateway: preserved user pins in %s: %s\n", r.File, strings.Join(r.PreservedPins, ", "))
}

func reportSyncPins(w io.Writer, changes wiring.Changes) {
	for _, changed := range changes.Changed {
		_, _ = fmt.Fprintf(w, "updated gateway pins in %s\n", changed)
	}
	for _, skipped := range changes.Skipped {
		detail := skipped.Reason
		if skipped.Key != "" {
			detail = skipped.Key + "=" + displaySkippedValue(skipped.Value)
		}
		_, _ = fmt.Fprintf(w, "skipped %s: %s (%s)\n", skipped.File, detail, skipped.Reason)
	}
	for _, pruned := range changes.Pruned {
		_, _ = fmt.Fprintf(w, "pruned registered project %s: %s\n", pruned.Project, pruned.Reason)
	}
}

// displaySkippedValue formats a skipped JSON env value using JavaScript's String conversion.
func displaySkippedValue(value any) string {
	switch v := value.(type) {
	case nil:
		return "null"
	case string:
		return v
	case float64:
		return formatJSNumber(v)
	case bool:
		return strconv.FormatBool(v)
	case jsonx.WireValue:
		return wireDisplay(v)
	}
	return fmt.Sprint(value)
}

func wireDisplay(v jsonx.WireValue) string {
	switch v.Kind {
	case '"':
		return string(utf16.Decode(v.Text))
	case '0':
		return formatJSNumber(v.Number)
	case 't':
		return "true"
	case 'f':
		return "false"
	case 'n':
		return "null"
	case '[':
		parts := make([]string, len(v.Elements))
		for i, e := range v.Elements {
			if e.Kind != 'n' {
				parts[i] = wireDisplay(e)
			}
		}
		return strings.Join(parts, ",")
	}
	return "[object Object]"
}

func formatJSNumber(n float64) string {
	switch {
	case math.IsInf(n, 1):
		return "Infinity"
	case math.IsInf(n, -1):
		return "-Infinity"
	case math.IsNaN(n):
		return "NaN"
	}
	data, err := jsonx.EncodeWire(jsonx.WireValue{Kind: '0', Number: n})
	if err != nil {
		return "NaN"
	}
	return string(data)
}
