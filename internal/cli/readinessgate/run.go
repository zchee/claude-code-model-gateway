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

// Package readinessgate implements the model-gateway readiness-gate hook command.
package readinessgate

import (
	"cmp"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/jsonx"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/pins"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/readiness"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

const (
	gatewayPluginID  = "model-gateway@claude-model-gateway"
	defaultInputWait = 2 * time.Second
	defaultGateWait  = 25 * time.Second
	fastHealthWait   = 750 * time.Millisecond
	maxSettingsBytes = 1 << 20

	disabledNotice = "Model Gateway recovery is explicitly disabled; re-enable model-gateway@claude-model-gateway in enabledPlugins or unwire with env --remove.\n"
	legacyURLMsg   = "Model Gateway cannot serve the legacy endpoint http://api.anthropic.com. Use an explicit env write to switch it, or env --remove to unwire.\n"
)

// Lifecycle supplies injectable collaborators for tests; nil fields use production implementations.
type Lifecycle struct {
	Recover     func(ctx context.Context, call cmdctx.Call) (launch.Outcome, error)
	Repair      func(ctx context.Context, store wiring.Store, report func(string)) error
	ReadHealth  func(ctx context.Context, publicPort int) (*shimstate.Health, error)
	Now         func() time.Time
	InputBudget *time.Duration
	Budget      *time.Duration
}

type lifecycleKey struct{}

// WithLifecycle attaches test lifecycle collaborators to ctx.
func WithLifecycle(ctx context.Context, lc Lifecycle) context.Context {
	return context.WithValue(ctx, lifecycleKey{}, lc)
}

// Run checks hook readiness within a single post-input budget and returns the event-specific status.
func Run(ctx context.Context, call cmdctx.Call) int {
	if ctx == nil {
		return 1
	}
	lc, _ := ctx.Value(lifecycleKey{}).(Lifecycle)
	errOut := cmp.Or(call.Streams.Error, io.Discard)
	nowFn := lc.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	inputLimit := defaultInputWait
	if lc.InputBudget != nil {
		inputLimit = *lc.InputBudget
	}
	gateLimit := defaultGateWait
	if lc.Budget != nil {
		gateLimit = *lc.Budget
	}

	raw, inputErr := readHookPayload(ctx, call, inputLimit)
	if inputErr != nil {
		if strings.Contains(inputErr.Error(), "readiness input cannot be interrupted") {
			_, _ = io.WriteString(errOut, "model-gateway: readiness input cannot be interrupted\n")
			return 1
		}
		raw = nil
	}

	inheritedCwd := resolveInheritedCwd(call)
	event, projectCwd := parseHookPayload(raw, inheritedCwd)
	cwd := func() (string, error) { return projectCwd, nil }
	postCtx, cancelPost := context.WithDeadline(ctx, nowFn().Add(gateLimit))
	defer cancelPost()

	// Bind the state directory against the hook's working directory before reading settings.
	call.Cwd = cwd
	call.Paths = paths.New(call.Lookup, homeLookup(call.Paths), cwd)
	if err := call.BindStateDir(cwd, filepath.Clean); err != nil {
		_, _ = fmt.Fprintf(errOut, "model-gateway: %v\n", err)
		return eventExitCode(event)
	}
	stateDir, err := call.Paths.StateDir()
	if err != nil {
		writeGuidance(errOut, "model-gateway", err.Error())
		return eventExitCode(event)
	}
	effPaths := call.Paths.WithStateDir(stateDir).WithContext(postCtx)
	stableCmd, err := selfinstall.StableCommandPath(effPaths)
	if err != nil || stableCmd == "" {
		stableCmd = "model-gateway"
	}

	settings, _ := readSettingsSnapshot(postCtx, effPaths, projectCwd)
	if postCtx.Err() != nil {
		writeGuidance(errOut, stableCmd, "readiness deadline exceeded during policy")
		return eventExitCode(event)
	}

	pol := readiness.Policy(call.Lookup, settings, gatewayPluginID)
	switch pol {
	case "disabled":
		_, _ = io.WriteString(errOut, disabledNotice)
		return 0
	case "legacy":
		_, _ = io.WriteString(errOut, legacyURLMsg)
		return eventExitCode(event)
	}

	// The admission retains the observed home: the stop marker, the health authority, the wiring repair and the
	// recovery all address the directory it holds, and every later check compares against it.
	postCtx, release, err := selfinstall.AdmitLifecycleHome(postCtx, effPaths)
	if err != nil {
		writeReadinessError(errOut, stableCmd, err)
		return eventExitCode(event)
	}
	defer release()
	anchor := configanchor.From(postCtx, stateDir)

	if pol != "unwired" {
		stopped, stopErr := (lifecycle.Files{StateDir: stateDir}).WithConfigAnchor(anchor).StopMarkerPresent()
		if stopErr == nil && !stopped {
			if fastPathHealthy(postCtx, lc, call, effPaths, stateDir) {
				if err := selfinstall.CheckAdmittedEvidence(postCtx); err != nil {
					writeReadinessError(errOut, stableCmd, err)
					return eventExitCode(event)
				}
				return 0
			}
		}
		if postCtx.Err() != nil {
			writeGuidance(errOut, stableCmd, "readiness deadline exceeded during health")
			return eventExitCode(event)
		}
	}

	var pinData pins.Inputs
	if pIn, pErr := pins.ReadInputs(stateDir); pErr == nil {
		pinData = pIn
	}
	goHome, err := effPaths.GatewayHome()
	if err != nil {
		writeReadinessError(errOut, stableCmd, err)
		return eventExitCode(event)
	}
	store := (wiring.Store{
		Paths:   effPaths,
		Project: projectCwd,
		Lookup:  call.Lookup,
		Pins:    toWiringPins(pinData),
	}).WithConfigAnchor(configanchor.From(postCtx, goHome))
	reportFn := func(line string) {
		_, _ = io.WriteString(errOut, line+"\n")
	}

	if err := selfinstall.CheckLegacy(postCtx, effPaths); err != nil {
		writeReadinessError(errOut, stableCmd, err)
		return eventExitCode(event)
	}
	if pol != "unwired" {
		// Repair records the project and recovery takes the lifecycle lock in the default state directory; an
		// absent one is created through the admitted observation under a short home lock before either.
		if err := selfinstall.InitializeAdmittedState(postCtx, effPaths); err != nil {
			writeReadinessError(errOut, stableCmd, err)
			return eventExitCode(event)
		}
	}
	var repairErr error
	if lc.Repair != nil {
		repairErr = lc.Repair(postCtx, store, reportFn)
	} else {
		repairErr = store.RepairContext(postCtx, reportFn)
	}
	if repairErr != nil {
		if pol == "unwired" {
			_, _ = fmt.Fprintf(errOut, "model-gateway: wiring repair failed: %v\n", repairErr)
			return 0
		}
		if postCtx.Err() != nil {
			writeGuidance(errOut, stableCmd, "readiness deadline exceeded during repair")
		} else {
			writeReadinessError(errOut, stableCmd, repairErr)
		}
		return eventExitCode(event)
	}
	if pol == "unwired" {
		if err := selfinstall.CheckAdmittedEvidence(postCtx); err != nil {
			writeReadinessError(errOut, stableCmd, err)
			return eventExitCode(event)
		}
		return 0
	}

	effCall := call
	effCall.Paths = effPaths
	effCall.Cwd = cwd

	if err := selfinstall.CheckLegacy(postCtx, effPaths); err != nil {
		writeReadinessError(errOut, stableCmd, err)
		return eventExitCode(event)
	}
	var outcome launch.Outcome
	var recErr error
	if lc.Recover != nil {
		outcome, recErr = lc.Recover(postCtx, effCall)
	} else {
		outcome = launch.Outcome{OK: false, Reason: "gateway start unavailable"}
	}
	if postCtx.Err() != nil {
		writeGuidance(errOut, stableCmd, "readiness deadline exceeded during recovery")
		return eventExitCode(event)
	}
	if recErr != nil {
		writeReadinessError(errOut, stableCmd, recErr)
		return eventExitCode(event)
	}
	if !outcome.OK {
		writeGuidance(errOut, stableCmd, cmp.Or(outcome.Reason, "gateway unavailable"))
		return eventExitCode(event)
	}
	if err := selfinstall.CheckAdmittedEvidence(postCtx); err != nil {
		writeReadinessError(errOut, stableCmd, err)
		return eventExitCode(event)
	}
	return 0
}

func readHookPayload(ctx context.Context, call cmdctx.Call, limit time.Duration) ([]byte, error) {
	if call.ReadInput == nil {
		return nil, errors.New("readiness input cannot be interrupted")
	}
	inputCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	return call.ReadInput(inputCtx)
}

func resolveInheritedCwd(call cmdctx.Call) string {
	if call.Cwd == nil {
		return ""
	}
	dir, err := call.Cwd()
	if err != nil || dir == "" {
		return ""
	}
	return filepath.Clean(dir)
}

func homeLookup(resolver paths.Resolver) func() (string, error) {
	return func() (string, error) {
		return resolver.HomeDir()
	}
}

func parseHookPayload(raw []byte, inheritedCwd string) (event, effectiveCwd string) {
	effectiveCwd = inheritedCwd
	if len(raw) == 0 {
		return "", effectiveCwd
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return "", effectiveCwd
	}
	if ev, ok := obj["hook_event_name"].(string); ok {
		event = ev
	}
	if rawCwd, ok := obj["cwd"].(string); ok && rawCwd != "" {
		candidate := rawCwd
		if !filepath.IsAbs(candidate) && inheritedCwd != "" {
			candidate = filepath.Join(inheritedCwd, candidate)
		}
		candidate = filepath.Clean(candidate)
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			effectiveCwd = candidate
		}
	}
	return event, effectiveCwd
}

func readSettingsSnapshot(ctx context.Context, resolver paths.Resolver, project string) ([]readiness.Settings, error) {
	var files []string
	if project != "" && filepath.IsAbs(project) {
		cleanProj := filepath.Clean(project)
		files = append(files,
			filepath.Join(cleanProj, ".claude", "settings.local.json"),
			filepath.Join(cleanProj, ".claude", "settings.json"),
		)
	}
	if userPath, err := resolver.UserSettingsPath(); err == nil && userPath != "" {
		files = append(files, userPath)
	}

	out := make([]readiness.Settings, 0, len(files))
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s, ok := readSingleSettings(file)
		if ok {
			out = append(out, s)
		}
	}
	return out, nil
}

func readSingleSettings(file string) (readiness.Settings, bool) {
	f, err := os.OpenFile(file, os.O_RDONLY, 0)
	if err != nil {
		return readiness.Settings{}, false
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return readiness.Settings{}, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSettingsBytes+1))
	if err != nil || len(data) > maxSettingsBytes {
		return readiness.Settings{}, false
	}
	doc, err := jsonx.DecodeWire(data)
	if err != nil || doc.Kind != '{' {
		return readiness.Settings{}, false
	}
	var out readiness.Settings
	if envObj, ok := objectMember(doc, "env"); ok && envObj.Kind == '{' {
		if baseVal, ok := objectMember(envObj, "ANTHROPIC_BASE_URL"); ok && baseVal.Kind == '"' {
			val := string(utf16.Decode(baseVal.Text))
			out.BaseURL = &val
		}
	}
	if pluginsObj, ok := objectMember(doc, "enabledPlugins"); ok && pluginsObj.Kind == '{' {
		m := make(map[string]any, len(pluginsObj.Members))
		for _, mem := range pluginsObj.Members {
			name := string(utf16.Decode(mem.Name))
			switch mem.Value.Kind {
			case 't':
				m[name] = true
			case 'f':
				m[name] = false
			}
		}
		out.EnabledPlugins = m
	}
	return out, true
}

func objectMember(obj jsonx.WireValue, key string) (jsonx.WireValue, bool) {
	for _, m := range obj.Members {
		if string(utf16.Decode(m.Name)) == key {
			return m.Value, true
		}
	}
	return jsonx.WireValue{}, false
}

func fastPathHealthy(postCtx context.Context, lc Lifecycle, call cmdctx.Call, effPaths paths.Resolver, stateDir string) bool {
	port := config.PublicPort.Get(call.Lookup)
	if math.IsNaN(port) || port < 1 || port > math.MaxUint16 || port != math.Trunc(port) {
		return false
	}
	publicPort := uint16(port)

	healthCtx, cancel := context.WithTimeout(postCtx, fastHealthWait)
	defer cancel()

	var installed string
	if call.Version != nil {
		installed = call.Version()
	}

	if lc.ReadHealth != nil {
		h, err := lc.ReadHealth(healthCtx, int(publicPort))
		if err != nil || h == nil || !h.OK || h.ServingVersion != installed || shimstate.NeedsRestart(installed, h) {
			return false
		}
		return postCtx.Err() == nil
	}

	legacyPred, err := legacyPredicate(effPaths)
	if err != nil {
		return false
	}
	authority := ownership.Authority{
		Records: (ownership.Store{Root: stateDir}).WithConfigAnchor(configanchor.From(postCtx, stateDir)),
		Probe:   new(procinfo.New(call.Lookup)),
		Legacy:  legacyPred,
	}
	owner, err := authority.ResolveReadOnly(healthCtx, "guardian", publicPort)
	if err != nil || owner.Class != ownership.Ours || owner.Record.PID <= 0 {
		return false
	}
	h := shimstate.FetchHealth(healthCtx, publicPort)
	if h == nil || !h.OK || h.ServingVersion != installed || shimstate.NeedsRestart(installed, h) {
		return false
	}
	pidVal, ok := objectMember(h.Document, "supervisorPid")
	if !ok || pidVal.Kind != '0' || math.IsNaN(pidVal.Number) || pidVal.Number != float64(owner.Record.PID) {
		return false
	}
	return postCtx.Err() == nil
}

func legacyPredicate(resolver paths.Resolver) (func(argv []string) (root, current string, ours bool), error) {
	home, err := resolver.LegacyGatewayHome()
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(home) {
		return nil, fmt.Errorf("gateway home %s is not absolute", home)
	}
	root, err := resolver.PluginRoot(filepath.Clean(home))
	if err != nil {
		return nil, err
	}
	var dirs []string
	if registries, err := resolver.PluginRegistryPaths(); err == nil {
		for _, reg := range registries {
			dirs = append(dirs, filepath.Dir(reg))
		}
	}
	return ownership.NodeGateway(root, dirs), nil
}

func toWiringPins(in pins.Inputs) wiring.Pins {
	entries := in.PinEnv()
	current := make([]wiring.Entry, len(entries))
	for i, e := range entries {
		current[i] = wiring.Entry{Key: e.Key, Value: e.Value}
	}
	owned := in.Owned()
	ownedLists := make(map[string][]string, len(owned))
	for key, values := range owned {
		ownedLists[key] = slices.Sorted(maps.Keys(values))
	}
	return wiring.Pins{Current: current, Owned: ownedLists}
}

// writeReadinessError prints the bare legacy installation refusal alone, without start, recover or unwiring advice
// that the refusal rules out. Any other failure, including a refusal joined with another cause such as a failed
// release of the home lock, gets the ordinary readiness guidance, which keeps every cause.
func writeReadinessError(w io.Writer, stableCmd string, err error) {
	if errors.Is(err, migrate.ErrLegacy) && err.Error() == migrate.LegacyInstallationMessage {
		_, _ = fmt.Fprintln(w, migrate.LegacyInstallationMessage)
		return
	}
	writeGuidance(w, stableCmd, err.Error())
}

func writeGuidance(w io.Writer, stableCmd, reason string) {
	clean := strings.TrimSpace(strings.ReplaceAll(reason, "\n", "; "))
	clean = strings.TrimPrefix(clean, "model-gateway: ")
	clean = strings.TrimRight(clean, ".")
	if clean == "" {
		clean = "gateway unavailable"
	}
	_, _ = fmt.Fprintf(
		w,
		"Model Gateway isn't ready: %s. Run %q start (resumes an intentional stop), %q recover, or %q doctor. To remove project wiring, run %q env --remove. Then resubmit your prompt. Hooks disabled by the host and failures inside an active turn aren't covered by the prompt gate.\n",
		clean, stableCmd, stableCmd, stableCmd, stableCmd,
	)
}

func eventExitCode(event string) int {
	if event == "UserPromptSubmit" {
		return 2
	}
	return 1
}
