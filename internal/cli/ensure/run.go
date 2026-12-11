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

// Package ensure implements the model-gateway ensure command.
package ensure

import (
	"bytes"
	"cmp"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/cli/catalog"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/install"
	"github.com/zchee/claude-model-gateway/internal/jsonx"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/pickerguard"
	"github.com/zchee/claude-model-gateway/internal/pins"
	"github.com/zchee/claude-model-gateway/internal/policy"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/proxyentry"
	"github.com/zchee/claude-model-gateway/internal/readiness"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
	statuscore "github.com/zchee/claude-model-gateway/internal/status"
	"github.com/zchee/claude-model-gateway/internal/wiring"
	"github.com/zchee/claude-model-gateway/internal/worker/route"
)

const (
	gatewayPluginID      = "model-gateway@claude-model-gateway"
	minProxyVersion      = "0.1.14"
	proxyProbeTimeout    = 10 * time.Second
	proxyProbeByteLimit  = 4096
	proxyPortDialTimeout = 700 * time.Millisecond
	proxyExitPollChecks  = 7
	proxyExitPollDelay   = 100 * time.Millisecond
	maxSettingsBytes     = 1 << 20

	disabledMsg  = "Model Gateway recovery is explicitly disabled; re-enable model-gateway@claude-model-gateway in enabledPlugins or unwire with env --remove.\n"
	stoppedMsg   = "model-gateway is intentionally stopped; run start to resume.\n"
	legacyURLMsg = "Model Gateway cannot serve the legacy endpoint http://api.anthropic.com. Use an explicit env write to switch it, or env --remove to unwire."
	unwiredMsg   = "model-gateway is installed but not set up. Offer to run its setup (one command; needs a ChatGPT browser sign-in) to put the user's ChatGPT/Codex models in the /model picker. See the model-gateway skill."
)

var semverTriplePattern = regexp.MustCompile(`\d+\.\d+\.\d+`)

// Lifecycle supplies injectable collaborators for tests; nil fields use production implementations.
type Lifecycle struct {
	Start          func(ctx context.Context, call cmdctx.Call, req launch.StartRequest, notice func(string)) (launch.Outcome, error)
	AppendCutShort func(ctx context.Context, stateDir string, pid int) error
	ProbeVersion   func(ctx context.Context, proxyBin string, environ []string) (string, error)
	RestartProxy   func(ctx context.Context, call cmdctx.Call, previousVersion string) (bool, error)
	RunPickerGuard func(ctx context.Context, call cmdctx.Call) error
	ReadStatus     func(ctx context.Context, call cmdctx.Call) (statuscore.Snapshot, error)
	PrintStatus    func(call cmdctx.Call, snapshot statuscore.Snapshot) error
	LockTimeout    *time.Duration
}

type lifecycleKey struct{}

// WithLifecycle attaches test lifecycle collaborators to ctx.
func WithLifecycle(ctx context.Context, lc Lifecycle) context.Context {
	return context.WithValue(ctx, lifecycleKey{}, lc)
}

type quietHookOutput struct {
	HookEventName     string `json:"hookEventName"`
	AdditionalContext string `json:"additionalContext"`
}

type quietPayload struct {
	HookSpecificOutput *quietHookOutput `json:"hookSpecificOutput,omitempty"`
	SystemMessage      string           `json:"systemMessage,omitempty"`
}

type quietBuffer struct {
	mu        sync.Mutex
	stableCmd string
	lines     []string
	notices   []string
	partial   string
}

func (b *quietBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.partial += string(p)
	for {
		line, rest, found := strings.Cut(b.partial, "\n")
		if !found {
			break
		}
		if line != "" {
			b.lines = append(b.lines, line)
		}
		b.partial = rest
	}
	return len(p), nil
}

func (b *quietBuffer) addLine(line string) {
	trimmed := strings.TrimRight(line, "\n")
	if trimmed == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lines = append(b.lines, trimmed)
}

func (b *quietBuffer) addNotice(msg string) {
	trimmed := strings.TrimRight(msg, "\n")
	if trimmed == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lines = append(b.lines, trimmed)
	b.notices = append(b.notices, trimmed)
}

func (b *quietBuffer) flush(w io.Writer) {
	b.mu.Lock()
	if b.partial != "" {
		b.lines = append(b.lines, b.partial)
		b.partial = ""
	}
	lines := slices.Clone(b.lines)
	notices := slices.Clone(b.notices)
	b.mu.Unlock()

	if len(lines) == 0 && len(notices) == 0 {
		return
	}
	var doc quietPayload
	if len(lines) > 0 {
		doc.HookSpecificOutput = &quietHookOutput{
			HookEventName:     "SessionStart",
			AdditionalContext: strings.Join(lines, "\n"),
		}
	}
	if len(notices) == 1 {
		doc.SystemMessage = notices[0]
	} else if len(notices) > 1 {
		doc.SystemMessage = fmt.Sprintf("%s (+%d more: run `\"%s\" doctor`)", notices[0], len(notices)-1, b.stableCmd)
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		return
	}
	_, _ = w.Write(encoded)
}

// Run maintains owned state and, unless disabled or intentionally stopped, ensures the wired gateway is started.
func Run(ctx context.Context, call cmdctx.Call, quiet bool) int {
	if ctx == nil {
		return 1
	}
	lc, _ := ctx.Value(lifecycleKey{}).(Lifecycle)
	outStream := cmp.Or(call.Streams.Output, io.Discard)
	errStream := cmp.Or(call.Streams.Error, io.Discard)
	logStream := cmp.Or(call.Streams.Log, io.Discard)

	project := resolveCwd(call)
	settings := readSettingsSnapshot(call.Paths, project)
	if isPluginDisabled(settings, gatewayPluginID) {
		_, _ = io.WriteString(errStream, disabledMsg)
		return 0
	}

	stateDir, err := call.Paths.StateDir()
	if err != nil {
		_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", err)
		return 1
	}
	if !filepath.IsAbs(stateDir) {
		_, _ = fmt.Fprintf(errStream, "model-gateway: state directory %s is not absolute\n", stateDir)
		return 1
	}
	stateDir = filepath.Clean(stateDir)
	call.Paths = call.Paths.WithStateDir(stateDir)

	if _, err := call.Paths.HomeDir(); err != nil {
		_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", err)
		return 1
	}
	// The observation kept across the lifecycle wait is established, and the directories this command publishes
	// into or keeps its default state in are created, under the short home lock before the wait.
	ctx, releaseHome, err := selfinstall.BootstrapHome(ctx, call.Paths)
	if err != nil {
		if !cmdctx.WriteLegacyRefusal(errStream, err) {
			writeSingleError(errStream, formatInstallError(err))
		}
		return 1
	}
	defer releaseHome()

	lock := lifecycle.Lock{StateDir: stateDir, PID: os.Getpid(), Timeout: lc.LockTimeout}
	exitCode := 0
	if err := lock.With(ctx, func(lockCtx context.Context) error {
		// Keep all ordinary diagnostics in their old order, but do not probe a legacy install path under the lock.
		var refusal error
		report := func(raw string, err error) {
			if cmdctx.IsCanonicalLegacyRefusal(err) {
				refusal = err
				return
			}
			writeSingleError(errStream, raw)
		}
		exitCode = runLocked(lockCtx, call, lc, project, stateDir, quiet, logStream, outStream, errStream, report)
		return refusal
	}); err != nil {
		if !cmdctx.WriteLegacyRefusal(errStream, err) {
			_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", err)
		}
		return 1
	}
	return exitCode
}

func runLocked(
	ctx context.Context,
	call cmdctx.Call,
	lc Lifecycle,
	project string,
	stateDir string,
	quiet bool,
	logStream io.Writer,
	outStream io.Writer,
	errStream io.Writer,
	report func(string, error),
) int {
	if err := selfinstall.CheckLegacy(ctx, call.Paths); err != nil {
		report(formatInstallError(err), err)
		return 1
	}
	stopped, stopErr := (lifecycle.Files{StateDir: stateDir}).WithConfigAnchor(configanchor.From(ctx, stateDir)).StopMarkerPresent()
	if stopErr != nil {
		_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", stopErr)
		return 1
	}
	if stopped {
		_, _ = io.WriteString(errStream, stoppedMsg)
		return 0
	}

	pinData, _ := pins.ReadInputs(stateDir)
	store := wiring.Store{
		Paths:   call.Paths,
		Project: project,
		Lookup:  call.Lookup,
		Pins:    toWiringPins(pinData),
	}
	gatewayHome, _ := call.Paths.GatewayHome()
	anchor := configanchor.From(ctx, gatewayHome)
	store = store.WithConfigAnchor(anchor)
	effRes, effErr := store.EffectiveBaseURL()
	if effErr == nil && effRes.Winner != nil && effRes.Winner.Value == "http://api.anthropic.com" {
		if !quiet {
			_, _ = io.WriteString(errStream, legacyURLMsg+"\n")
			return 1
		}
		encoded, err := json.Marshal(quietPayload{
			HookSpecificOutput: &quietHookOutput{
				HookEventName:     "SessionStart",
				AdditionalContext: legacyURLMsg,
			},
			SystemMessage: legacyURLMsg,
		})
		if err != nil {
			_, _ = fmt.Fprintf(errStream, "model-gateway: %v\n", err)
			return 1
		}
		_, _ = outStream.Write(encoded)
		return 0
	}

	stableCmd, err := selfinstall.StableCommandPath(call.Paths)
	if err != nil || stableCmd == "" {
		stableCmd = "model-gateway"
	}

	var (
		qbuf    *quietBuffer
		flushed bool
	)
	effCall := call
	if quiet {
		qbuf = &quietBuffer{stableCmd: stableCmd}
		effCall.Streams.Log = qbuf
	}
	flushQuiet := func() {
		if quiet && !flushed {
			flushed = true
			qbuf.flush(outStream)
		}
	}
	defer flushQuiet()

	logMsg := func(msg string) {
		if quiet {
			qbuf.addLine(msg)
			return
		}
		_, _ = io.WriteString(logStream, strings.TrimRight(msg, "\n")+"\n")
	}
	emitNotice := func(msg string, plainWriter io.Writer) {
		if quiet {
			qbuf.addNotice(msg)
			return
		}
		_, _ = io.WriteString(plainWriter, strings.TrimRight(msg, "\n")+"\n")
	}
	abortAfterBuffer := func(cause error) int {
		flushQuiet()
		report(cause.Error(), cause)
		return 1
	}

	if err := publishCommandLauncher(ctx, call); err != nil {
		flushQuiet()
		report(formatInstallError(err), err)
		return 1
	}
	if err := store.MigrateReadinessHooks(); err != nil {
		return abortAfterBuffer(err)
	}
	if err := store.CleanLegacyEnv(); err != nil {
		return abortAfterBuffer(err)
	}
	if cachePath, err := call.Paths.DiscoveryCachePath(); err == nil {
		if _, err := store.CleanModelCache(cachePath, nil); errors.Is(err, configanchor.ErrChanged) {
			return abortAfterBuffer(err)
		}
	}
	stateAnchor := configanchor.From(ctx, stateDir)
	proxyPath := proxyBinaryPath(stateDir)
	var proxy *linkedProxy
	var entry proxyentry.Entry
	if stateAnchor != nil && stateAnchor.Linked() {
		proxy, err = bindLinkedProxy(stateAnchor, proxyPath)
		if err != nil {
			return abortAfterBuffer(err)
		}
		defer proxy.close()
		entry = proxy.entry
		if proxy.bin != nil && !entry.IsLink() {
			if err := sweepProxyBackupsAt(proxy.bin, proxy.check); errors.Is(err, configanchor.ErrChanged) {
				return abortAfterBuffer(err)
			}
		}
	} else {
		entry, _ = proxyentry.Inspect(proxyPath, stateDir, nil)
		// Do not sweep files for a user-managed proxy. A bin directory reached
		// through an alias can contain an out-of-state target with a backup name.
		switch {
		case entry.IsLink():
		case stateAnchor != nil:
			if err := sweepScopedProxyBackups(stateAnchor); errors.Is(err, configanchor.ErrChanged) {
				return abortAfterBuffer(err)
			}
		default:
			sweepOldProxyBackups(filepath.Join(stateDir, "bin"))
		}
	}
	check := func() error {
		if proxy != nil {
			return proxy.check()
		}
		if anchor != nil {
			return anchor.Check()
		}
		return nil
	}
	if err := check(); err != nil {
		return abortAfterBuffer(err)
	}
	if entry.Kind == proxyentry.Refused {
		return abortAfterBuffer(fmt.Errorf("unsafe proxy binary %s", proxyPath))
	}

	if err := store.Repair(func(msg string) {
		emitNotice(msg, logStream)
	}); err != nil {
		return abortAfterBuffer(err)
	}

	if proxy != nil {
		if err := proxy.check(); err != nil {
			return abortAfterBuffer(err)
		}
	}
	store, err = refreshCatalogPinsAndWiring(store, stateDir, logMsg, ctx)
	if err != nil {
		return abortAfterBuffer(err)
	}
	if err := check(); err != nil {
		return abortAfterBuffer(err)
	}

	wired, wiredErr := store.WiredMode()
	effRes, effErr = store.EffectiveBaseURL()
	isDefaultWired := wiredErr == nil && effErr == nil && wired != nil && wired.Mode == "default" && store.BypassedWiring(effRes) == nil

	if proxy != nil {
		if err := proxy.check(); err != nil {
			return abortAfterBuffer(err)
		}
	}
	var proxyInfo fs.FileInfo
	var proxyStatErr error
	switch {
	case entry.Kind == proxyentry.Accepted:
		proxyInfo = entry.Info
	case entry.Kind == proxyentry.Dangling:
		proxyStatErr = fs.ErrNotExist
	case proxy == nil:
		proxyInfo, proxyStatErr = os.Lstat(proxyPath)
	default:
		proxyInfo = proxy.imageInfo
		if proxyInfo == nil {
			proxyStatErr = fs.ErrNotExist
		}
	}
	proxyMissing := errors.Is(proxyStatErr, fs.ErrNotExist)

	if !isDefaultWired {
		msg, notice := unwiredMsg, false
		if bypass := store.BypassedWiring(effRes); bypass != nil {
			msg = fmt.Sprintf(
				"Model Gateway is bypassed: process env ANTHROPIC_BASE_URL (<redacted>) shadows wired %s. A user-controlled Claude Code CLI launch can correct or unset ANTHROPIC_BASE_URL, then restart. If a host replaces it, use the supported Claude Code CLI on this wired project; Desktop routing is unsupported under forced overrides on Windows and macOS. Settings, parent, and User-scope edits cannot be promised to win.",
				bypass.File,
			)
		} else if proxyMissing {
			notice = true
		} else if siblingFile := findSiblingWiring(store, project); siblingFile != "" {
			msg = fmt.Sprintf(
				"Claude Code is not wired to model-gateway, so your ChatGPT/Codex models are missing from /model. A recorded project-local wiring exists at %s; run `\"%s\" env --write-project` to wire this project's .claude/settings.local.json, then restart Claude Code.",
				siblingFile, stableCmd,
			)
		}
		if proxy != nil {
			if err := proxy.check(); err != nil {
				return abortAfterBuffer(err)
			}
		}
		if notice {
			emitNotice(msg, logStream)
		} else {
			logMsg(msg)
		}
		flushQuiet()
		return 0
	}

	if proxyMissing {
		msg := fmt.Sprintf("Codex dispatch refused: claude-code-proxy is missing. Run `\"%s\" setup`, then retry. No Anthropic fallback was used.", stableCmd)
		if quiet {
			if proxy != nil {
				if err := proxy.check(); err != nil {
					return abortAfterBuffer(err)
				}
			}
			emitNotice(msg, errStream)
			flushQuiet()
			return 0
		}
		_, _ = io.WriteString(errStream, msg+"\n")
		return 1
	}
	if proxyStatErr != nil {
		return abortAfterBuffer(proxyStatErr)
	}
	if !proxyInfo.Mode().IsRegular() || !ownedByCaller(proxyInfo) || proxyInfo.Mode().Perm()&0o022 != 0 {
		return abortAfterBuffer(fmt.Errorf("unsafe proxy binary %s", proxyPath))
	}

	var environ []string
	if call.Environ != nil {
		environ = call.Environ()
	}
	probePath := proxyPath
	if entry.Kind == proxyentry.Accepted {
		probePath = entry.Target
	} else if proxy != nil && lc.ProbeVersion == nil {
		probePath = proxyBinaryPath(stateAnchor.PhysicalGateway())
	}
	if err := check(); err != nil {
		return abortAfterBuffer(err)
	}
	onDiskVer, verErr := probeProxyVersion(ctx, lc, probePath, environ)
	if err := check(); err != nil {
		return abortAfterBuffer(err)
	}
	if verErr == nil && onDiskVer != "" {
		warnIfOldProxy(errStream, onDiskVer)
	}

	preserveRunning := false
	if servingVer, hasMarker := readServingMarker(stateDir); hasMarker && onDiskVer != "" && servingVer != onDiskVer {
		if proxy != nil {
			if err := proxy.check(); err != nil {
				return abortAfterBuffer(err)
			}
		}
		var (
			restarted  bool
			restartErr error
		)
		if err := selfinstall.CheckLegacy(ctx, call.Paths); err != nil {
			return abortAfterBuffer(err)
		}
		if lc.RestartProxy != nil {
			restarted, restartErr = lc.RestartProxy(ctx, effCall, servingVer)
		} else {
			restarted, restartErr = restartProxyForVersionChange(ctx, effCall, stateDir)
		}
		restartErr = errors.Join(restartErr, check())
		if restartErr != nil {
			return abortAfterBuffer(restartErr)
		}
		if !restarted && !quiet {
			logMsg(fmt.Sprintf("proxy on disk: %s   serving: %s   restarts on next `ensure`", onDiskVer, servingVer))
		}
		preserveRunning = restarted
	}

	req := launch.StartRequest{
		Operation:       "ensure",
		Quiet:           quiet,
		ResumeIntent:    false,
		PreserveRunning: preserveRunning,
		ForceRestart:    false,
	}
	staleNoticeFn := func(msg string) {
		emitNotice(msg, errStream)
	}
	if err := check(); err != nil {
		return abortAfterBuffer(err)
	}
	var outcome launch.Outcome
	var startErr error
	if lc.Start != nil {
		if err := stateAnchor.CheckWorkerBirths(); err != nil {
			return abortAfterBuffer(err)
		}
		if err := selfinstall.CheckLegacy(ctx, call.Paths); err != nil {
			return abortAfterBuffer(err)
		}
		outcome, startErr = lc.Start(ctx, effCall, req, staleNoticeFn)
	} else {
		startErr = errors.New("gateway start unavailable")
	}
	startErr = errors.Join(startErr, check())
	if startErr != nil {
		return abortAfterBuffer(startErr)
	}

	if outcome.StillStarting {
		if quiet {
			if outcome.WaitCutShort && slices.Contains(outcome.Started, "shim") {
				if lc.AppendCutShort != nil {
					_ = lc.AppendCutShort(ctx, stateDir, os.Getpid())
				} else {
					(lifecycle.Files{StateDir: stateDir}).WithConfigAnchor(configanchor.From(ctx, stateDir)).Record("ensure-hook-wait-cut-short", map[string]any{
						"component": "SessionStart",
						"pid":       os.Getpid(),
						"outcome":   "supervisor-started",
					})
				}
			}
			if err := check(); err != nil {
				return abortAfterBuffer(err)
			}
			emitNotice("model-gateway is still starting; retry the Codex model in a few seconds", errStream)
			flushQuiet()
			return 0
		}
		_, _ = fmt.Fprintf(errStream, "model-gateway: warning: shim supervisor %s; check `\"%s\" status` in a minute.\n", outcome.Reason, stableCmd)
		return 0
	}
	if !outcome.OK {
		msg := fmt.Sprintf("model-gateway could not start: %s. Run `\"%s\" doctor` to see which part is down.", cleanReason(outcome.Reason), stableCmd)
		if quiet {
			emitNotice(msg, errStream)
			flushQuiet()
			return 0
		}
		_, _ = io.WriteString(errStream, msg+"\n")
		return 1
	}

	if effRes.Winner != nil && effRes.Winner.Source == "env" && wired.File == "" {
		logMsg(fmt.Sprintf("model-gateway wiring is shell-only: ANTHROPIC_BASE_URL comes from this terminal's environment and no settings file sets it, so sessions started anywhere else are not routed through the gateway. Run `\"%s\" env --write-project` to persist it in this project's .claude/settings.local.json.", stableCmd))
	}

	refreshRegisteredClaudeWindow(call, store, stateDir, logMsg)

	if err := runPickerGuardCheck(ctx, lc, effCall, stateDir, environ, store); err != nil {
		emitNotice(err.Error(), logStream)
	}
	if err := check(); err != nil {
		return abortAfterBuffer(err)
	}

	if anchor != nil {
		if err := anchor.Check(); err != nil {
			return abortAfterBuffer(err)
		}
	}
	_, _ = catalog.Refresh(ctx, effCall)
	if anchor != nil {
		if err := anchor.Check(); err != nil {
			return abortAfterBuffer(err)
		}
	}

	snap, snapErr := readSnapshot(ctx, lc, effCall)
	if err := check(); err != nil {
		return abortAfterBuffer(err)
	}
	if snapErr == nil {
		if quiet && !snap.Codex.Ready && snap.Codex.Message != "" {
			emitNotice(snap.Codex.Message, logStream)
		}
		if !quiet {
			if lc.PrintStatus != nil {
				_ = lc.PrintStatus(effCall, snap)
			} else {
				_ = statuscore.Report(effCall, snap)
			}
		}
	}

	if err := check(); err != nil {
		return abortAfterBuffer(err)
	}
	flushQuiet()
	return 0
}

func findSiblingWiring(store wiring.Store, project string) string {
	regs, _, err := store.Projects(true)
	if err != nil {
		return ""
	}
	cleanProj := ""
	if project != "" {
		cleanProj = filepath.Clean(project)
	}
	for _, r := range regs {
		if r.File == "" {
			continue
		}
		if cleanProj != "" && filepath.Clean(r.Project) == cleanProj {
			continue
		}
		return r.File
	}
	return ""
}

func resolveCwd(call cmdctx.Call) string {
	if call.Cwd == nil {
		return ""
	}
	dir, err := call.Cwd()
	if err != nil || dir == "" {
		return ""
	}
	return filepath.Clean(dir)
}

func readSettingsSnapshot(resolver paths.Resolver, project string) []readiness.Settings {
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
		if s, ok := readSingleSettings(file); ok {
			out = append(out, s)
		}
	}
	return out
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

func isPluginDisabled(settings []readiness.Settings, pluginID string) bool {
	for _, s := range settings {
		if v, ok := s.EnabledPlugins[pluginID].(bool); ok {
			return !v
		}
	}
	return false
}

func publishCommandLauncher(ctx context.Context, call cmdctx.Call) error {
	return selfinstall.WithEligibleHome(ctx, call.Paths, func(ctx context.Context) error {
		home, err := call.Paths.HomeDir()
		if err != nil {
			return err
		}
		var ver string
		if call.Version != nil {
			ver = call.Version()
		}
		return selfinstall.PublishCommand(ctx, call.Paths, selfinstall.Publication{
			Home:    home,
			Version: ver,
		})
	})
}

func proxyBinaryPath(stateDir string) string {
	name := "claude-code-proxy"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return filepath.Join(stateDir, "bin", name)
}

func probeProxyVersion(ctx context.Context, lc Lifecycle, proxyPath string, environ []string) (string, error) {
	if lc.ProbeVersion != nil {
		raw, err := lc.ProbeVersion(ctx, proxyPath, environ)
		if err != nil {
			return "", err
		}
		return extractSemverTriple(raw), nil
	}
	raw, err := readProxyVersionOutput(ctx, proxyPath, environ)
	if err != nil {
		return "", err
	}
	return extractSemverTriple(raw), nil
}

func readProxyVersionOutput(ctx context.Context, proxyPath string, environ []string) (string, error) {
	probeCtx, cancel := context.WithTimeout(ctx, proxyProbeTimeout)
	defer cancel()

	var stdoutBuf bytes.Buffer
	outCap := &boundedWriter{limit: proxyProbeByteLimit, buf: &stdoutBuf, cancel: cancel}
	envSlice := []string{}
	if environ != nil {
		envSlice = append(envSlice, environ...)
	}
	cmd := &exec.Cmd{
		Path:   proxyPath,
		Args:   []string{proxyPath, "--version"},
		Env:    envSlice,
		Stdout: outCap,
		Stderr: io.Discard,
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	var mu sync.Mutex
	waited := false
	callbackDone := make(chan struct{})
	stop := context.AfterFunc(probeCtx, func() {
		defer close(callbackDone)
		mu.Lock()
		defer mu.Unlock()
		if !waited && cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	waitErr := cmd.Wait()
	mu.Lock()
	waited = true
	mu.Unlock()
	if !stop() {
		<-callbackDone
	}
	if outCap.exceeded || probeCtx.Err() != nil || waitErr != nil {
		return "", cmp.Or(waitErr, probeCtx.Err(), errors.New("proxy version probe failed"))
	}
	return stdoutBuf.String(), nil
}

type boundedWriter struct {
	limit    int
	buf      *bytes.Buffer
	cancel   context.CancelFunc
	exceeded bool
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if w.exceeded || w.buf.Len()+len(p) > w.limit {
		if !w.exceeded {
			w.exceeded = true
			w.cancel()
		}
		return 0, errors.New("proxy version output exceeded limit")
	}
	return w.buf.Write(p)
}

func extractSemverTriple(raw string) string {
	return semverTriplePattern.FindString(raw)
}

func warnIfOldProxy(errOut io.Writer, ver string) {
	parsed, ok := install.ParseVersion(ver)
	minVer, minOK := install.ParseVersion(minProxyVersion)
	if !ok || !minOK {
		return
	}
	if install.Older(parsed, minVer) {
		_, _ = fmt.Fprintf(
			errOut,
			"model-gateway: claude-code-proxy %s is older than %s; Codex context-overflow recovery needs the newer proxy. Run the model-gateway skill setup to update (it downloads the latest).\n",
			ver, minProxyVersion,
		)
	}
}

func readServingMarker(stateDir string) (string, bool) {
	data, err := os.ReadFile(filepath.Join(stateDir, "proxy-serving-version.txt"))
	if err != nil {
		return "", false
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "unknown" {
		return "", false
	}
	return extractSemverTriple(trimmed), extractSemverTriple(trimmed) != ""
}

// restartProxyAuthorityKey carries a func(ownership.Authority) ownership.Authority that the version-change handoff
// applies once to the authority it builds, before it classifies either endpoint.
type restartProxyAuthorityKey struct{}

// restartProxyForVersionChange retires an outdated managed proxy so the running supervisor restarts it. Both endpoints
// are classified read-only before the first effect: an occupied public or proxy port whose holder is not proven to
// belong to this state root, or an observation that fails, refuses without signalling anything. The legacy evidence
// is checked again immediately before the proxy is signalled, and the stop acts only on the record the
// classification approved.
func restartProxyForVersionChange(ctx context.Context, call cmdctx.Call, stateDir string) (bool, error) {
	// Do not overwrite proxy-serving-version.txt here; concurrent supervisor writes own that marker.
	proxyPort, ok := parseValidPort(config.ProxyPort.Get(call.Lookup))
	if !ok {
		return false, nil
	}
	authority := ownership.Authority{
		Records: (ownership.Store{Root: stateDir}).WithConfigAnchor(configanchor.From(ctx, stateDir)),
		Probe:   new(procinfo.New(call.Lookup)),
		Legacy:  legacyPredicateFromPaths(call.Paths),
	}
	if adjust, _ := ctx.Value(restartProxyAuthorityKey{}).(func(ownership.Authority) ownership.Authority); adjust != nil {
		authority = adjust(authority)
	}
	classify := func(name string, port uint16) (ownership.Owner, error) {
		owner, err := authority.ResolveReadOnly(ctx, name, port)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return owner, ctxErr
		}
		if err != nil {
			return owner, fmt.Errorf("could not confirm the owner of :%d: %w", port, err)
		}
		if owner.Class != ownership.Ours && owner.Class != ownership.Unowned {
			return owner, fmt.Errorf("could not confirm the owner of :%d: %s", port, owner.Reason)
		}
		return owner, nil
	}
	publicPort, publicValid := parseValidPort(config.PublicPort.Get(call.Lookup))
	if publicValid {
		if _, err := classify("guardian", publicPort); err != nil {
			return false, err
		}
	}
	if tcpPortListening(ctx, proxyPort) {
		owner, err := classify("proxy", proxyPort)
		if err != nil {
			return false, err
		}
		if owner.Class == ownership.Ours {
			if err := selfinstall.CheckLegacy(ctx, call.Paths); err != nil {
				return false, err
			}
			if stopErr := authority.Stop(ctx, "proxy", owner.Record); stopErr != nil {
				if ctx.Err() != nil {
					return false, ctx.Err()
				}
				return false, nil
			}
		}
	} else if ctx.Err() != nil {
		return false, ctx.Err()
	}
	exited, err := waitForProxyPortExit(ctx, proxyPort)
	if err != nil || !exited {
		return false, err
	}
	if !publicValid {
		return false, nil
	}
	supOwner, err := authority.Resolve(ctx, "guardian", publicPort)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	return err == nil && supOwner.Class == ownership.Ours, nil
}

func waitForProxyPortExit(ctx context.Context, proxyPort uint16) (bool, error) {
	for range proxyExitPollChecks {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if !tcpPortListening(ctx, proxyPort) {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return true, nil
		}
		timer := time.NewTimer(proxyExitPollDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, ctx.Err()
		case <-timer.C:
		}
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	return false, nil
}

func tcpPortListening(ctx context.Context, port uint16) bool {
	dialCtx, cancel := context.WithTimeout(ctx, proxyPortDialTimeout)
	defer cancel()
	conn, err := (&net.Dialer{Timeout: proxyPortDialTimeout}).DialContext(
		dialCtx,
		"tcp4",
		net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))),
	)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func parseValidPort(value float64) (uint16, bool) {
	if math.IsNaN(value) || value < 1 || value > 65535 || value != math.Trunc(value) {
		return 0, false
	}
	return uint16(value), true
}

func legacyPredicateFromPaths(resolver paths.Resolver) func([]string) (string, string, bool) {
	home, err := resolver.LegacyGatewayHome()
	if err != nil || !filepath.IsAbs(home) {
		return nil
	}
	root, err := resolver.PluginRoot(filepath.Clean(home))
	if err != nil {
		return nil
	}
	var dirs []string
	if registries, err := resolver.PluginRegistryPaths(); err == nil {
		for _, registry := range registries {
			dirs = append(dirs, filepath.Dir(registry))
		}
	}
	return ownership.NodeGateway(root, dirs)
}

func sweepOldProxyBackups(binDir string) {
	entries, err := os.ReadDir(binDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !isOldProxyBackupName(name) {
			continue
		}
		path := filepath.Join(binDir, name)
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || !ownedByCaller(info) {
			continue
		}
		_ = os.Remove(path)
	}
}

type linkedProxy struct {
	anchor             *configanchor.Anchor
	parent, bin        *atomicfile.Dir
	binFile, image     *os.File
	binInfo, imageInfo fs.FileInfo
	entry              proxyentry.Entry
	path               string
}

func bindLinkedProxy(anchor *configanchor.Anchor, path string) (bound *linkedProxy, err error) {
	if err := anchor.Check(); err != nil {
		return nil, err
	}
	parent, err := atomicfile.DupDir(anchor.Gateway())
	if err != nil {
		return nil, err
	}
	p := &linkedProxy{anchor: anchor, parent: parent, path: path}
	defer func() {
		if bound == nil {
			p.close()
		}
	}()
	p.binFile, err = proxyentry.OpenBin(anchor.Gateway())
	if errors.Is(err, fs.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return nil, anchor.Refuse(filepath.Dir(path), err)
	}
	p.bin, err = atomicfile.DupDir(p.binFile)
	if err != nil {
		return nil, anchor.Refuse(filepath.Dir(path), err)
	}
	p.binInfo, err = p.bin.Stat()
	if err != nil {
		return nil, anchor.Refuse(filepath.Dir(path), err)
	}
	p.entry, _ = proxyentry.Inspect(path, anchor.GoGatewayPath(), p.binFile)
	if p.entry.IsLink() {
		return p, nil
	}
	_ = p.binFile.Close()
	p.binFile = nil
	p.image, err = p.bin.OpenRegular(filepath.Base(path))
	if errors.Is(err, fs.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return nil, anchor.Refuse(path, err)
	}
	p.imageInfo, err = p.image.Stat()
	if err != nil {
		return nil, anchor.Refuse(path, err)
	}
	return p, nil
}

func (p *linkedProxy) close() {
	if p.image != nil {
		_ = p.image.Close()
	}
	if p.bin != nil {
		_ = p.bin.Close()
	}
	if p.binFile != nil {
		_ = p.binFile.Close()
	}
	_ = p.parent.Close()
}

func (p *linkedProxy) check() error {
	if err := p.anchor.Check(); err != nil {
		return err
	}
	bin, err := p.parent.OpenChildDirNoFollow("bin", false, 0)
	if p.bin == nil && errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return p.anchor.Refuse(filepath.Dir(p.path), err)
	}
	defer func() { _ = bin.Close() }()
	info, err := bin.Stat()
	if err != nil || p.bin == nil || !os.SameFile(p.binInfo, info) {
		return p.anchor.Refuse(filepath.Dir(p.path), err)
	}
	if p.entry.IsLink() {
		entry, err := proxyentry.Inspect(p.path, p.anchor.GoGatewayPath(), p.binFile)
		if !p.entry.SameLink(entry) {
			return p.anchor.Refuse(p.path, err)
		}
		return nil
	}
	image, err := p.bin.OpenRegular(filepath.Base(p.path))
	if p.image == nil && errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return p.anchor.Refuse(p.path, err)
	}
	defer func() { _ = image.Close() }()
	info, err = image.Stat()
	if err != nil || p.image == nil || !os.SameFile(p.imageInfo, info) || info.Mode() != p.imageInfo.Mode() || ownedByCaller(info) != ownedByCaller(p.imageInfo) {
		return p.anchor.Refuse(p.path, err)
	}
	return nil
}

func sweepScopedProxyBackups(anchor *configanchor.Anchor) error {
	if err := anchor.Check(); err != nil {
		return err
	}
	parent, err := atomicfile.DupDir(anchor.Gateway())
	if err != nil {
		return err
	}
	defer func() { _ = parent.Close() }()
	open := parent.OpenChildDir
	bin, err := open("bin", false, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = bin.Close() }()
	binInfo, err := bin.Stat()
	if err != nil {
		return err
	}
	check := func() error {
		if err := anchor.Check(); err != nil {
			return err
		}
		current, err := open("bin", false, 0)
		if err != nil {
			return anchor.Refuse(filepath.Join(anchor.GatewayPath(), "bin"), err)
		}
		defer func() { _ = current.Close() }()
		info, err := current.Stat()
		if err != nil || !os.SameFile(binInfo, info) {
			return anchor.Refuse(filepath.Join(anchor.GatewayPath(), "bin"), err)
		}
		return nil
	}
	if err := sweepProxyBackupsAt(bin, check); err != nil {
		return err
	}
	return anchor.Check()
}

func sweepProxyBackupsAt(bin *atomicfile.Dir, check func() error) error {
	names, err := bin.Names()
	if err != nil {
		return err
	}
	for _, name := range names {
		if !isOldProxyBackupName(name) {
			continue
		}
		if err := check(); err != nil {
			return err
		}
		f, err := bin.OpenRegular(name)
		if err != nil {
			continue
		}
		info, err := f.Stat()
		if err == nil && ownedByCaller(info) {
			_ = bin.Remove(name)
		}
		_ = f.Close()
	}
	return nil
}

func isOldProxyBackupName(name string) bool {
	rest, ok := strings.CutPrefix(name, "claude-code-proxy.old-")
	if !ok {
		return false
	}
	ver, ts, ok := strings.CutLast(rest, "-")
	if !ok || ts == "" {
		return false
	}
	if _, err := strconv.ParseInt(ts, 10, 64); err != nil {
		return false
	}
	return ver == "unknown" || semverTriplePattern.MatchString(ver)
}

func runPickerGuardCheck(ctx context.Context, lc Lifecycle, call cmdctx.Call, stateDir string, environ []string, store wiring.Store) error {
	if lc.RunPickerGuard != nil {
		return lc.RunPickerGuard(ctx, call)
	}
	pinInputs, err := pins.ReadInputs(stateDir)
	if err != nil {
		return nil
	}
	block := store.EnvBlock("default")
	gwEnv := make([]pins.Entry, len(block))
	for i, e := range block {
		gwEnv[i] = pins.Entry{Key: e.Key, Value: e.Value}
	}
	_ = pinInputs
	res, err := pickerguard.ForCLI(ctx, pickerguard.Options{
		Executable: config.ClaudeBin.Get(call.Lookup),
		Environ:    environ,
		GatewayEnv: gwEnv,
		Routes:     route.Snapshot{},
		TempDir:    call.Paths.TempDir(),
		Timeout:    8 * time.Second,
	}, filepath.Join(stateDir, "picker-guard.json"), "")
	if err != nil || res == nil || len(res.Failures) == 0 {
		return nil
	}
	stableCmd, sErr := selfinstall.StableCommandPath(call.Paths)
	if sErr != nil || stableCmd == "" {
		stableCmd = "model-gateway"
	}
	lines := pickerguard.Lines(*res, true)
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("%s. Run `\"%s\" doctor` for both row lists.", strings.Join(lines, "; "), stableCmd) //nolint:staticcheck // User-facing notice retains its trailing period.
}

func readSnapshot(ctx context.Context, lc Lifecycle, call cmdctx.Call) (statuscore.Snapshot, error) {
	if lc.ReadStatus != nil {
		return lc.ReadStatus(ctx, call)
	}
	return statuscore.Read(ctx, call)
}

func toWiringPins(in pins.Inputs) wiring.Pins {
	return wiringPins(in.PinEnv(), in.Owned())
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

func refreshCatalogPinsAndWiring(store wiring.Store, stateDir string, logMsg func(string), ctx context.Context) (wiring.Store, error) {
	beforeIn, _ := pins.ReadInputs(stateDir)
	beforeOwned := beforeIn.Owned()
	beforeEff := beforeIn.Effective()

	gateway, err := store.Paths.GatewayHome()
	if err != nil {
		return store, err
	}
	anchor := configanchor.From(ctx, gateway)
	check := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if anchor != nil {
			return anchor.Check()
		}
		return nil
	}
	terminal := func(err error) bool {
		return errors.Is(err, configanchor.ErrChanged) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	}
	if err := check(); err != nil {
		return store, err
	}
	if _, err := pins.RefreshCatalogPinsIn(ctx, stateDir); terminal(err) {
		return store, err
	}
	if err := check(); err != nil {
		return store, err
	}

	afterIn, err := pins.ReadInputs(stateDir)
	if err != nil {
		return store, check()
	}
	afterEff := afterIn.Effective()
	for _, alias := range []string{"opus", "sonnet", "fable"} {
		prev, next := beforeEff[alias], afterEff[alias]
		if prev.Value != "" && next.Value != "" && prev.Value != next.Value {
			logMsg(fmt.Sprintf("model-gateway: %s pin moved %s -> %s", alias, prev.Value, next.Value))
		}
		if sign, _ := pins.Compare(next.Newest, next.Value); next.Source == "override" && sign == 1 {
			logMsg(fmt.Sprintf("%s pinned by override to %s; catalog has %s; pin --%s default follows the catalog", alias, next.Value, next.Newest, alias))
		}
	}

	if err := check(); err != nil {
		return store, err
	}
	store.Pins = wiringPins(afterIn.PinEnv(), mergeOwned(beforeOwned, afterIn.Owned()))
	if changes, err := store.SyncPinsContext(ctx); err == nil {
		for _, changed := range changes.Changed {
			logMsg(fmt.Sprintf("updated gateway pins in %s", changed))
		}
		for _, skipped := range changes.Skipped {
			detail := skipped.Reason
			if skipped.Key != "" {
				detail = skipped.Key + "=" + displaySkippedValue(skipped.Value)
			}
			logMsg(fmt.Sprintf("skipped %s: %s (%s)", skipped.File, detail, skipped.Reason))
		}
		for _, pruned := range changes.Pruned {
			logMsg(fmt.Sprintf("pruned registered project %s: %s", pruned.Project, pruned.Reason))
		}
	} else if terminal(err) {
		return store, err
	}
	return store, check()
}

func refreshRegisteredClaudeWindow(call cmdctx.Call, store wiring.Store, stateDir string, logMsg func(string)) {
	windows, err := policy.ReadWindows(filepath.Join(stateDir, "context-window.json"), call.Lookup)
	if err != nil {
		return
	}
	capVal := windows.Cap("claude")
	if capVal <= 0 {
		return
	}
	regs, _, err := store.Projects(false)
	if err != nil {
		return
	}
	files := make([]string, 0, len(regs))
	for _, r := range regs {
		if r.File != "" {
			files = append(files, r.File)
		}
	}
	if len(files) == 0 {
		return
	}
	v := int(capVal)
	changes, err := store.SyncWindow(files, &v, &v)
	if err != nil {
		return
	}
	for _, changed := range changes.Changed {
		logMsg(fmt.Sprintf("updated autoCompactWindow in %s", changed))
	}
}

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
		return wireDisplaySkippedValue(v)
	}
	return fmt.Sprint(value)
}

func wireDisplaySkippedValue(v jsonx.WireValue) string {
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
				parts[i] = wireDisplaySkippedValue(e)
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

func cleanReason(reason string) string {
	s := strings.TrimSpace(strings.ReplaceAll(reason, "\n", "; "))
	s = strings.TrimPrefix(s, "model-gateway: ")
	s = strings.TrimRight(s, ".")
	return cmp.Or(s, "unknown error")
}

func writeSingleError(w io.Writer, raw string) {
	msg := strings.TrimRight(strings.ReplaceAll(raw, "\n", "; "), "\n")
	for strings.HasPrefix(msg, "model-gateway: ") {
		msg = strings.TrimPrefix(msg, "model-gateway: ")
	}
	_, _ = fmt.Fprintf(w, "model-gateway: %s\n", msg)
}
