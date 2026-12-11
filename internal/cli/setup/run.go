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

// Package setup implements the model-gateway setup command.
package setup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/zchee/claude-model-gateway/internal/cli/catalog"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/pins"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/readiness"
	"github.com/zchee/claude-model-gateway/internal/release"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
	"github.com/zchee/claude-model-gateway/internal/upstreamstate"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

// Lifecycle supplies injectable collaborators for tests; nil fields use production implementations.
type Lifecycle struct {
	StageProxy  func(ctx context.Context, client release.Client, stageDir, goos, goarch string) (string, error)
	Start       func(ctx context.Context, call cmdctx.Call, req launch.StartRequest, notice func(string)) (launch.Outcome, error)
	HTTPClient  *http.Client
	ReadStatus  func(ctx context.Context, call cmdctx.Call) (statuscore.Snapshot, error)
	PrintStatus func(call cmdctx.Call, snapshot statuscore.Snapshot) error
}

type lifecycleKey struct{}

// WithLifecycle attaches test lifecycle collaborators to ctx.
func WithLifecycle(ctx context.Context, lc Lifecycle) context.Context {
	return context.WithValue(ctx, lifecycleKey{}, lc)
}

type setupConfig struct {
	home       string
	stateDir   string
	publicPort uint16
	proxyPort  uint16
	drainMS    float64
	project    string
	legacyPred func([]string) (string, string, bool)
}

// Run installs the gateway and proxy and optionally preserves the recorded wiring.
func Run(ctx context.Context, call cmdctx.Call, preserveWiring bool) int {
	errOut := cmp.Or(call.Streams.Error, io.Discard)
	logOut := cmp.Or(call.Streams.Log, io.Discard)
	lc, _ := ctx.Value(lifecycleKey{}).(Lifecycle)

	cfg, err := resolveSetupConfig(call)
	if err != nil {
		writePrefixedError(errOut, err)
		return 1
	}

	call.Paths = call.Paths.WithStateDir(cfg.stateDir)
	// The observation kept across the lifecycle wait is established, and the directories this command publishes
	// into or keeps its default state in are created, under the short home lock before the wait.
	// setup installs the stable binary into the Go gateway directory whatever the state directory is, so the
	// bootstrap creates that directory too.
	ctx, releaseHome, err := selfinstall.BootstrapInstallHome(ctx, call.Paths)
	if err != nil {
		// A failed release of the short home lock leads a joined error; print it with its other cause on one line.
		if !cmdctx.WriteLegacyRefusal(errOut, err) {
			writePrefixedText(errOut, strings.ReplaceAll(formatInstallError(err), "\n", "; "))
		}
		return 1
	}
	defer releaseHome()

	lock := lifecycle.Lock{StateDir: cfg.stateDir, PID: os.Getpid()}
	if err := lock.With(ctx, func(lockCtx context.Context) error {
		return runLocked(lockCtx, call, lc, cfg, preserveWiring, logOut, errOut)
	}); err != nil {
		writePrefixedError(errOut, err)
		return 1
	}
	return 0
}

func runLocked(
	ctx context.Context,
	call cmdctx.Call,
	lc Lifecycle,
	cfg setupConfig,
	preserveWiring bool,
	logOut io.Writer,
	errOut io.Writer,
) error {
	// The evidence admitted here, under the lifecycle lock, is what the staging, handoff and installation checks
	// compare against.
	ctx, err := selfinstall.AdmitEvidence(ctx, call.Paths)
	if err != nil {
		return err
	}
	environ := callEnviron(call)
	version := callVersion(call)

	if err := installAndPublish(ctx, call, cfg.home, version, environ); err != nil {
		return err
	}

	gatewayHome, err := call.Paths.GatewayHome()
	if err != nil {
		return err
	}
	anchor := configanchor.From(ctx, gatewayHome)
	beforeInputs, _ := pins.ReadInputs(cfg.stateDir)
	store := newWiringStore(call, cfg.project, beforeInputs).WithConfigAnchor(anchor)
	shadowedLegacy, err := hasShadowedLegacyUser(store)
	if err != nil {
		return err
	}
	if !shadowedLegacy {
		if err := store.MigrateReadinessHooks(); err != nil {
			return err
		}
	}
	if err := store.CleanLegacyEnv(); err != nil {
		return err
	}
	if cachePath, cacheErr := call.Paths.DiscoveryCachePath(); cacheErr == nil && cachePath != "" {
		if _, err := store.CleanModelCache(cachePath, nil); err != nil {
			return err
		}
	}

	stopped, err := (lifecycle.Files{StateDir: cfg.stateDir}).WithConfigAnchor(configanchor.From(ctx, cfg.stateDir)).StopMarkerPresent()
	if err != nil {
		return err
	}

	if err := selfinstall.CheckLegacy(ctx, call.Paths); err != nil {
		return err
	}
	swap, err := stageAndInstallProxy(ctx, lc, cfg.stateDir, environ, stopped, logOut)
	if err != nil {
		return err
	}
	if swap.close != nil {
		defer swap.close()
	}
	// The admitted evidence is checked again before old proxy backups are removed and before a preserved stop
	// reports success: staging and its version probes can outlast the admission.
	sweep := func() error {
		if err := selfinstall.CheckAdmittedEvidence(ctx); err != nil {
			return err
		}
		if swap.linked {
			return nil
		}
		if swap.sweep != nil {
			return swap.sweep()
		}
		sweepOldProxyBackups(filepath.Join(cfg.stateDir, "bin"), swap.backupPath)
		return nil
	}

	if preserveWiring && stopped {
		if err := sweep(); err != nil {
			return err
		}
		if err := selfinstall.CheckAdmittedEvidence(ctx); err != nil {
			return err
		}
		_, _ = fmt.Fprintln(logOut, "Model Gateway updated; intentional stop preserved. Run start to resume.")
		return nil
	}

	authority := ownership.Authority{
		Records: (ownership.Store{Root: cfg.stateDir}).WithConfigAnchor(configanchor.From(ctx, cfg.stateDir)),
		Probe:   new(procinfo.New(call.Lookup)),
		Legacy:  cfg.legacyPred,
	}

	cmdPath, _ := selfinstall.StableCommandPath(call.Paths)
	stableCmd := cmp.Or(cmdPath, "model-gateway")

	var preserveRunning bool
	if swap.needHandoff {
		if err := selfinstall.CheckLegacy(ctx, call.Paths); err != nil {
			return err
		}
		if err := launch.CheckProxyOwner(ctx, authority, cfg.proxyPort); err != nil {
			return err
		}
		preserveRunning, err = handoffGuardianRestart(ctx, lc, authority, cfg.stateDir, stableCmd, cfg.publicPort, cfg.drainMS, logOut)
		if err != nil {
			return err
		}
		if !preserveRunning && (swap.priorExisted || swap.servingMarker != "") {
			newVer := cmp.Or(swap.stagedTriple, "unknown")
			oldVer := cmp.Or(semverTripleRe.FindString(swap.servingMarker), "unknown")
			if swap.swapped {
				oldVer = cmp.Or(swap.diskTriple, "unknown")
			}
			_, _ = fmt.Fprintf(logOut, "model-gateway: proxy on disk: %s   serving: %s   restarts on next `ensure`\n", newVer, oldVer)
		}
	}

	if err := sweep(); err != nil {
		return err
	}
	if swap.stagedRaw != "" {
		_, _ = fmt.Fprintf(logOut, "model-gateway: installed: %s\n", swap.stagedRaw)
	}

	if lc.Start == nil {
		return errors.New("gateway start is not configured")
	}
	req := launch.StartRequest{
		Operation:       "setup",
		Quiet:           false,
		ResumeIntent:    !preserveWiring,
		PreserveRunning: preserveRunning,
	}
	if anchor != nil {
		if err := anchor.Check(); err != nil {
			return err
		}
	}
	if err := configanchor.From(ctx, cfg.stateDir).CheckWorkerBirths(); err != nil {
		return err
	}
	if err := selfinstall.CheckLegacy(ctx, call.Paths); err != nil {
		return err
	}
	outcome, startErr := lc.Start(ctx, call, req, func(msg string) {
		writePrefixedText(errOut, msg)
	})
	if anchor != nil {
		startErr = errors.Join(startErr, anchor.Check())
	}
	if startErr != nil {
		return startErr
	}
	if !outcome.OK {
		if outcome.StillStarting {
			reason := strings.TrimPrefix(cmp.Or(outcome.Reason, "is still starting"), "model-gateway: ")
			_, _ = fmt.Fprintf(errOut, "model-gateway: warning: shim supervisor %s; check `\"%s\" status` in a minute.\n", reason, stableCmd)
			return nil
		}
		return errors.New(cmp.Or(outcome.Reason, "gateway failed to start"))
	}

	upStore := upstreamstate.Store{Dir: cfg.stateDir}
	if err := upStore.ClearAfterSetup(anchor); err != nil {
		return err
	}

	snap, err := readSetupStatus(ctx, lc, call)
	if anchor != nil {
		err = errors.Join(err, anchor.Check())
	}
	if err != nil {
		return err
	}
	if !isCodexAuthed(snap.Codex) {
		_, _ = fmt.Fprintf(logOut, "next: %q login   (ChatGPT browser sign-in), then setup again to wire Claude Code\n", stableCmd)
		return nil
	}

	_, _ = fmt.Fprintln(logOut, "model-gateway: ChatGPT auth: valid")
	store = refreshAndLogPins(ctx, call, cfg, store, beforeInputs, environ, logOut)
	if anchor != nil {
		if err := anchor.Check(); err != nil {
			return err
		}
	}

	if preserveWiring {
		_, _ = fmt.Fprintf(logOut, "model-gateway: update leaves wiring as recorded and never wires the directory it runs from. To wire a project, run %q env --write-project inside it.\n", stableCmd)
	} else if err := applyAutomaticWiring(store, stableCmd, logOut); err != nil {
		return err
	}

	if snap.Shim.State == shimstate.RunningOurs {
		if anchor != nil {
			if err := anchor.Check(); err != nil {
				return err
			}
		}
		_, _ = catalog.Refresh(ctx, call)
		if anchor != nil {
			if err := anchor.Check(); err != nil {
				return err
			}
		}
	}
	err = printSetupStatus(lc, call, snap)
	if anchor != nil {
		err = errors.Join(err, anchor.Check())
	}
	return err
}

func resolveSetupConfig(call cmdctx.Call) (setupConfig, error) {
	home, err := call.Paths.HomeDir()
	if err != nil {
		return setupConfig{}, err
	}
	stateDir, err := call.Paths.StateDir()
	if err != nil {
		return setupConfig{}, err
	}
	if !filepath.IsAbs(stateDir) {
		return setupConfig{}, fmt.Errorf("the state directory %s is not absolute", stateDir)
	}
	stateDir = filepath.Clean(stateDir)

	publicPort, err := portSetting(config.PublicPort.Get(call.Lookup), "CODEX_GATEWAY_PORT")
	if err != nil {
		return setupConfig{}, err
	}
	proxyPort, err := serveshim.ProxyPort(call.Lookup)
	if err != nil {
		return setupConfig{}, err
	}
	drainMS := config.DrainTimeout.Get(call.Lookup)
	if math.IsNaN(drainMS) || drainMS <= 0 {
		drainMS = 30000
	}

	var project string
	if call.Cwd != nil {
		project, err = call.Cwd()
		if err != nil {
			return setupConfig{}, err
		}
	}

	legacyPred, err := legacyPredicate(call)
	if err != nil {
		return setupConfig{}, err
	}
	return setupConfig{
		home:       home,
		stateDir:   stateDir,
		publicPort: publicPort,
		proxyPort:  proxyPort,
		drainMS:    drainMS,
		project:    project,
		legacyPred: legacyPred,
	}, nil
}

func installAndPublish(ctx context.Context, call cmdctx.Call, home, version string, environ []string) error {
	return selfinstall.WithEligibleHome(ctx, call.Paths, func(pubCtx context.Context) error {
		if call.Executable != nil {
			execPath, err := call.Executable()
			if err != nil {
				return err
			}
			if err := selfinstall.CheckAdmittedEvidence(pubCtx); err != nil {
				return err
			}
			if execPath != "" {
				if _, err := selfinstall.Install(pubCtx, selfinstall.Options{
					Paths:      call.Paths,
					Executable: execPath,
					Version:    version,
					Environ:    environ,
				}); err != nil {
					return err
				}
			}
		}
		return selfinstall.PublishCommand(pubCtx, call.Paths, selfinstall.Publication{
			Home:    home,
			Version: version,
		})
	})
}

func hasShadowedLegacyUser(store wiring.Store) (bool, error) {
	res, err := store.EffectiveBaseURL()
	if err != nil {
		return false, err
	}
	if res.Winner == nil || res.Winner.Source == "user" {
		return false, nil
	}
	for _, d := range res.Shadowed {
		if d.Source == "user" && d.Value == "http://api.anthropic.com" {
			return true, nil
		}
	}
	return false, nil
}

func refreshAndLogPins(
	ctx context.Context,
	call cmdctx.Call,
	cfg setupConfig,
	store wiring.Store,
	beforeInputs pins.Inputs,
	environ []string,
	logOut io.Writer,
) wiring.Store {
	probeTimeout := msDuration(config.PinProbeTimeout.Get(call.Lookup), 5*time.Second)
	pinTTL := msDuration(config.PinCacheTTL.Get(call.Lookup), 24*time.Hour)
	_, _ = pins.RefreshDetected(ctx, pins.ProbeOptions{
		Executable: config.ClaudeBin.Get(call.Lookup),
		Environ:    environ,
		StateDir:   cfg.stateDir,
		Timeout:    probeTimeout,
		TTL:        pinTTL,
	}, true)
	_, _ = pins.RefreshCatalogPinsIn(ctx, cfg.stateDir)

	afterInputs, err := pins.ReadInputs(cfg.stateDir)
	if err != nil {
		return store
	}
	logPinChanges(logOut, beforeInputs, afterInputs)
	store.Pins = toWiringPins(afterInputs)
	return store
}

func logPinChanges(logOut io.Writer, before, after pins.Inputs) {
	beforeEff := before.Effective()
	afterEff := after.Effective()
	for _, alias := range []string{"opus", "sonnet", "fable"} {
		prev := beforeEff[alias]
		curr := afterEff[alias]
		if prev.Value != "" && curr.Value != "" && prev.Value != curr.Value {
			_, _ = fmt.Fprintf(logOut, "model-gateway: %s pin moved %s -> %s\n", alias, prev.Value, curr.Value)
		}
		if curr.Override != "" && curr.Newest != "" {
			if sign, ok := pins.Compare(curr.Newest, curr.Override); ok && sign > 0 {
				_, _ = fmt.Fprintf(logOut, "model-gateway: %s pinned by override to %s; catalog has %s; pin --%s default follows the catalog\n", alias, curr.Override, curr.Newest, alias)
			}
		}
	}
}

func applyAutomaticWiring(store wiring.Store, stableCmd string, logOut io.Writer) error {
	wiredBefore, err := store.WiredMode()
	if err != nil {
		return err
	}
	res, err := store.EffectiveBaseURL()
	if err != nil {
		return err
	}
	editRes, err := store.SetupWiring()
	if err != nil {
		return err
	}
	wiredAfter, err := store.WiredMode()
	if err != nil {
		return err
	}
	switch {
	case res.Winner != nil && res.Winner.Value == "http://api.anthropic.com":
		_, _ = fmt.Fprintln(logOut, "model-gateway: legacy endpoint left unchanged; use an explicit env write to switch it.")
	case wiredAfter == nil && res.Winner != nil:
		_, _ = fmt.Fprintln(logOut, "model-gateway: existing endpoint left unchanged; use an explicit env write to switch it.")
	case wiredAfter != nil && wiredAfter.Source == "env":
		_, _ = fmt.Fprintf(logOut, "model-gateway: already wired through %s, which has no settings file this command can write, so nothing here is permanent: any session started outside that environment is unwired. Run `\"%s\" env --write-project` to write this project's .claude/settings.local.json. Claude alias pins were left alone; they belong wherever that base URL is defined.\n", wiredAfter.Source, stableCmd)
	case wiredBefore != nil && wiredBefore.File != "":
		_, _ = fmt.Fprintln(logOut, "model-gateway: already wired; refreshed Claude alias pins. Restart Claude Code and open /model")
		if len(editRes.PreservedPins) > 0 {
			_, _ = fmt.Fprintf(logOut, "model-gateway: preserved user pin settings: %s\n", strings.Join(editRes.PreservedPins, ", "))
		}
	case editRes.Changed:
		_, _ = fmt.Fprintf(logOut, "model-gateway: written to %s\n", editRes.File)
		if len(editRes.PreservedPins) > 0 {
			_, _ = fmt.Fprintf(logOut, "model-gateway: preserved user pin settings: %s\n", strings.Join(editRes.PreservedPins, ", "))
		}
		_, _ = fmt.Fprintln(logOut, "model-gateway: Restart Claude Code and open /model to use the gateway models.")
	}
	if wiredAfter != nil && wiredAfter.Scope == "project" {
		if err := store.RecordProject(); err != nil {
			return err
		}
	}
	_, err = store.SyncPins()
	return err
}

func formatInstallError(err error) string {
	msg := err.Error()
	if strings.HasPrefix(msg, "cannot ") || strings.HasPrefix(msg, "model-gateway") {
		return msg
	}
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
		if pathErr.Err != nil {
			return fmt.Sprintf("cannot verify model-gateway installation at %s: %v", pathErr.Path, pathErr.Err)
		}
		return fmt.Sprintf("cannot verify model-gateway installation at %s", pathErr.Path)
	}
	return msg
}

func readSetupStatus(ctx context.Context, lc Lifecycle, call cmdctx.Call) (statuscore.Snapshot, error) {
	if lc.ReadStatus != nil {
		return lc.ReadStatus(ctx, call)
	}
	return statuscore.Read(ctx, call)
}

func printSetupStatus(lc Lifecycle, call cmdctx.Call, snap statuscore.Snapshot) error {
	if lc.PrintStatus != nil {
		return lc.PrintStatus(call, snap)
	}
	return statuscore.Report(call, snap)
}

func isCodexAuthed(c readiness.CodexReadiness) bool {
	if c.Checks != nil {
		return c.Checks.CodexAuth
	}
	return c.Ready || c.State == "ready"
}

func newWiringStore(call cmdctx.Call, project string, inputs pins.Inputs) wiring.Store {
	return wiring.Store{
		Paths:   call.Paths,
		Project: project,
		Lookup:  call.Lookup,
		Pins:    toWiringPins(inputs),
	}
}

func toWiringPins(in pins.Inputs) wiring.Pins {
	pinEnv := in.PinEnv()
	current := make([]wiring.Entry, len(pinEnv))
	for i, e := range pinEnv {
		current[i] = wiring.Entry{Key: e.Key, Value: e.Value}
	}
	ownedMap := in.Owned()
	owned := make(map[string][]string, len(ownedMap))
	for k, set := range ownedMap {
		vals := make([]string, 0, len(set))
		for v := range set {
			vals = append(vals, v)
		}
		owned[k] = vals
	}
	return wiring.Pins{Current: current, Owned: owned}
}

func legacyPredicate(call cmdctx.Call) (func([]string) (string, string, bool), error) {
	home, err := call.Paths.LegacyGatewayHome()
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(home) {
		return nil, fmt.Errorf("the gateway home %s is not absolute", home)
	}
	root, err := call.Paths.PluginRoot(filepath.Clean(home))
	if err != nil {
		return nil, err
	}
	var dirs []string
	if registries, err := call.Paths.PluginRegistryPaths(); err == nil {
		for _, registry := range registries {
			dirs = append(dirs, filepath.Dir(registry))
		}
	}
	return ownership.NodeGateway(root, dirs), nil
}

func portSetting(value float64, name string) (uint16, error) {
	if math.IsNaN(value) || value < 1 || value > 65535 || value != math.Trunc(value) {
		return 0, fmt.Errorf("%s is not a valid port (%s)", name, strconv.FormatFloat(value, 'f', -1, 64))
	}
	return uint16(value), nil
}

func msDuration(ms float64, fallback time.Duration) time.Duration {
	if math.IsNaN(ms) || ms <= 0 {
		return fallback
	}
	if ms >= float64(math.MaxInt64)/float64(time.Millisecond) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(ms) * time.Millisecond
}

func callEnviron(call cmdctx.Call) []string {
	if call.Environ == nil {
		return []string{}
	}
	env := call.Environ()
	out := make([]string, len(env))
	copy(out, env)
	return out
}

func callVersion(call cmdctx.Call) string {
	if call.Version == nil {
		return ""
	}
	return call.Version()
}

func writePrefixedError(w io.Writer, err error) {
	if err == nil {
		return
	}
	if !cmdctx.WriteLegacyRefusal(w, err) {
		writePrefixedText(w, err.Error())
	}
}

func writePrefixedText(w io.Writer, msg string) {
	if msg == "" {
		return
	}
	if strings.HasPrefix(msg, "model-gateway: ") {
		_, _ = fmt.Fprintln(w, msg)
		return
	}
	_, _ = fmt.Fprintf(w, "model-gateway: %s\n", msg)
}
