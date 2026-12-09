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

package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/spf13/cobra"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	climigrate "github.com/zchee/claude-code-model-gateway/internal/cli/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/cli/version"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
	doctordomain "github.com/zchee/claude-code-model-gateway/internal/doctor"
	"github.com/zchee/claude-code-model-gateway/internal/install"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/launch"
	engmigrate "github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

const (
	legacyPluginKey      = "model-gateway@eigenwise-toolshed"
	migrateGuardianName  = "guardian"
	maxMigrateFileBytes  = 16 << 20
	maxPluginManifestLen = 1 << 20
	portProbeTimeout     = 250 * time.Millisecond
)

func newMigrateCommand(p Process) *cobra.Command {
	return &cobra.Command{
		Use:                "migrate",
		Short:              "Migrate a legacy Node installation to the native Go gateway",
		Hidden:             true,
		DisableFlagParsing: true,
		SilenceUsage:       true,
		SilenceErrors:      true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}
			opts := buildMigrateOptions(p)
			fx := buildMigrateEffects(p, opts)
			if status := climigrate.Run(ctx, args, opts, fx, cmd.OutOrStdout(), cmd.ErrOrStderr()); status != 0 {
				return statusError(status)
			}
			return nil
		},
	}
}

func buildMigrateOptions(p Process) engmigrate.Options {
	resolver := paths.New(p.Lookup, p.Home, p.Cwd)
	var home string
	if h, err := resolver.HomeDir(); err == nil {
		home = cleanAbsIfSet(h)
	}
	var stateDir string
	if s, err := resolver.StateDir(); err == nil {
		stateDir = cleanAbsIfSet(s)
	}
	var projectDir string
	if p.Cwd != nil {
		if cwd, err := p.Cwd(); err == nil && cwd != "" {
			projectDir = cleanAbsIfSet(cwd)
		}
	}
	var stableBinary string
	if gatewayHome, err := resolver.GatewayHome(); err == nil && filepath.IsAbs(gatewayHome) {
		stableBinary = filepath.Join(filepath.Clean(gatewayHome), "bin", installedName)
	}
	var sourceBinary string
	if p.Executable != nil {
		if exe, err := p.Executable(); err == nil && exe != "" {
			sourceBinary = cleanAbsIfSet(exe)
		}
	}
	ver := cmp.Or(version.String(), "0.0.0-dev")
	return engmigrate.Options{
		Home:         home,
		ProjectDir:   projectDir,
		StateDir:     stateDir,
		StableBinary: stableBinary,
		SourceBinary: sourceBinary,
		PluginRoot:   validatedPluginRoot(p.Lookup, home, ver),
		Version:      ver,
	}
}

func cleanAbsIfSet(path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return path
}

func validatedPluginRoot(lookup func(string) (string, bool), home, ver string) string {
	if lookup == nil || home == "" || !filepath.IsAbs(home) {
		return ""
	}
	raw := config.PluginRoot.Get(lookup)
	if raw == "" || !filepath.IsAbs(raw) || filepath.Clean(raw) != raw {
		return ""
	}
	manifestPath := filepath.Join(raw, ".claude-plugin", "plugin.json")
	data, err := readBoundedRegularNoFollow(manifestPath, maxPluginManifestLen)
	if err != nil {
		return ""
	}
	if _, err := selfinstall.PublisherFiles(selfinstall.Publication{
		Home:       home,
		PluginRoot: raw,
		Version:    ver,
		Manifest:   data,
	}); err != nil {
		return ""
	}
	return raw
}

func buildMigrateEffects(p Process, opts engmigrate.Options) engmigrate.Effects {
	var gatewayHome string
	if opts.Home != "" {
		gatewayHome = filepath.Join(opts.Home, ".claude", installedName)
	}
	return engmigrate.Effects{
		Check: func(ctx context.Context, o engmigrate.Options, stage string) (engmigrate.Snapshot, error) {
			return runMigrateCheck(ctx, p, o, stage)
		},
		HookImage: func(_ string, oldData []byte) ([]byte, error) {
			return wiring.RewriteReadinessHooks(gatewayHome, oldData)
		},
		RestoreHooks: func(_ string, cur, before, after []byte) ([]byte, bool, error) {
			return wiring.RestoreReadinessHooks(gatewayHome, cur, before, after)
		},
		Install: func(ctx context.Context, sourceBinary, stableBinary, journalDir string) error {
			var environ []string
			if p.Environ != nil {
				environ = p.Environ()
			}
			return installBinary(ctx, sourceBinary, stableBinary, journalDir, environ, opts.Version)
		},
		Start: func(ctx context.Context, generation, _ string) error {
			return startMigratedGateway(ctx, p, opts, generation)
		},
		Observe: func(ctx context.Context, generation, _ string) (string, procinfo.Record, error) {
			return observeMigratedGateway(ctx, p, opts, generation)
		},
		Stop: func(ctx context.Context, expected procinfo.Record) error {
			return stopMigratedGateway(ctx, p, opts, expected)
		},
	}.WithEffectObserver(p.ObserveMigration)
}

func resolverForMigrateOptions(lookup func(string) (string, bool), o engmigrate.Options) paths.Resolver {
	return paths.New(
		lookup,
		func() (string, error) {
			if o.Home == "" {
				return "", errNoHome
			}
			return o.Home, nil
		},
		func() (string, error) {
			if o.ProjectDir == "" {
				return "", errNoCwd
			}
			return o.ProjectDir, nil
		},
	)
}

func runMigrateCheck(ctx context.Context, p Process, o engmigrate.Options, stage string) (engmigrate.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return engmigrate.Snapshot{}, err
	}
	resolver := resolverForMigrateOptions(p.Lookup, o)
	store := wiring.Store{Paths: resolver, Project: o.ProjectDir, Lookup: p.Lookup}

	oldCLI, regEntries := locateLegacyNodeCLI(resolver)
	docFindings, inspectErr := doctordomain.Inspect(resolver, store)

	var findings []string
	if docFindings.HasBlock {
		findings = append(findings, formatHostsBlockFinding(docFindings.HostsFile, oldCLI))
	}
	for _, u := range docFindings.URLs {
		findings = append(findings, formatLegacyURLFindings(u, oldCLI)...)
	}

	settingsList := collectMigrateSettings(resolver, store, o.ProjectDir)
	snap := engmigrate.Snapshot{
		Settings: settingsList,
		NodeCLI:  oldCLI,
		Findings: findings,
	}

	if inspectErr != nil {
		return snap, inspectErr
	}
	if docFindings.HasBlock {
		return snap, fmt.Errorf("managed hosts block is present in %s", docFindings.HostsFile)
	}
	if err := checkLegacyPluginDisabled(resolver, o.ProjectDir, regEntries); err != nil {
		return snap, err
	}
	if err := checkMigrateRuntimeClear(ctx, p, o, stage); err != nil {
		return snap, err
	}
	return snap, nil
}

func locateLegacyNodeCLI(resolver paths.Resolver) (string, []map[string]any) {
	regPaths, err := resolver.PluginRegistryPaths()
	if err != nil {
		return "", nil
	}
	entries := install.ReadEntries(regPaths, legacyPluginKey)
	if len(entries) > 1 {
		slices.SortFunc(entries, install.CompareEntries)
	}
	for _, entry := range entries {
		root, _ := entry["installPath"].(string)
		if root == "" || !filepath.IsAbs(root) {
			continue
		}
		cand := filepath.Join(filepath.Clean(root), "bin", "model-gateway.js")
		if info, statErr := os.Stat(cand); statErr == nil && info.Mode().IsRegular() {
			return cand, entries
		}
	}
	return "", entries
}

func formatHostsBlockFinding(hostsFile, oldCLI string) string {
	if oldCLI != "" {
		return fmt.Sprintf(
			"model-gateway: managed hosts block: %s; run node %s remote-control disable --confirm or remove the marked block by hand before the final Node stop.",
			hostsFile, posixQuote(oldCLI),
		)
	}
	return fmt.Sprintf("model-gateway: managed hosts block: %s; remove the marked block by hand before the final Node stop.", hostsFile)
}

func formatLegacyURLFindings(u doctordomain.URLFinding, oldCLI string) []string {
	if u.Source == "env" {
		return []string{"model-gateway: legacy ANTHROPIC_BASE_URL (process environment); unset ANTHROPIC_BASE_URL or correct it before relaunch."}
	}
	state := "precedence unknown"
	if u.PrecedenceKnown {
		if u.Effective {
			state = "effective"
		} else {
			state = "shadowed"
		}
	}
	if oldCLI == "" || !u.PrecedenceKnown {
		return []string{fmt.Sprintf(
			"model-gateway: legacy ANTHROPIC_BASE_URL (%s, %s); correct ANTHROPIC_BASE_URL there by hand before relaunch.",
			state, u.File,
		)}
	}
	qCLI := posixQuote(oldCLI)
	if u.Source == "user" {
		return []string{fmt.Sprintf(
			"model-gateway: legacy ANTHROPIC_BASE_URL (%s, %s); run node %s env --write-user or node %s env --remove --write-user.",
			state, u.File, qCLI, qCLI,
		)}
	}
	cdPrefix := ""
	if u.Project != "" {
		cdPrefix = "cd -- " + posixQuote(u.Project) + " && "
	}
	out := []string{fmt.Sprintf(
		"model-gateway: legacy ANTHROPIC_BASE_URL (%s, %s); run %snode %s env --write-project or %snode %s env --remove.",
		state, u.File, cdPrefix, qCLI, cdPrefix, qCLI,
	)}
	if u.Source == "project-shared" {
		out = append(out, fmt.Sprintf("model-gateway: verify %s; if the legacy value remains, correct ANTHROPIC_BASE_URL there by hand.", u.File))
	}
	return out
}

func posixQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

func collectMigrateSettings(resolver paths.Resolver, store wiring.Store, projectDir string) []string {
	var out []string
	addProject := func(dir string) {
		if dir == "" || !filepath.IsAbs(dir) {
			return
		}
		clean := filepath.Clean(dir)
		out = append(out,
			filepath.Join(clean, ".claude", "settings.local.json"),
			filepath.Join(clean, ".claude", "settings.json"),
		)
	}
	if userPath, err := resolver.UserSettingsPath(); err == nil && filepath.IsAbs(userPath) {
		out = append(out, filepath.Clean(userPath))
	}
	addProject(projectDir)
	if projects, err := store.RecordedProjects(); err == nil {
		for _, proj := range projects {
			addProject(proj)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func checkLegacyPluginDisabled(resolver paths.Resolver, projectDir string, regEntries []map[string]any) error {
	userSettings, err := resolver.UserSettingsPath()
	if err != nil {
		return err
	}
	userDisabled, err := inspectPluginDisableSetting(userSettings, false)
	if err != nil {
		return fmt.Errorf("legacy plugin is not explicitly disabled in %s", userSettings)
	}
	if !userDisabled {
		return fmt.Errorf("legacy plugin is not explicitly disabled in %s", userSettings)
	}

	if projectDir == "" || !filepath.IsAbs(projectDir) {
		return nil
	}
	cleanProj := filepath.Clean(projectDir)
	requireShared := hasScopedLegacyEntry(regEntries, "project", cleanProj)
	requireLocal := hasScopedLegacyEntry(regEntries, "local", cleanProj)

	for _, check := range []struct {
		path    string
		require bool
	}{
		{filepath.Join(cleanProj, ".claude", "settings.json"), requireShared},
		{filepath.Join(cleanProj, ".claude", "settings.local.json"), requireLocal},
	} {
		disabled, err := inspectPluginDisableSetting(check.path, !check.require)
		if err != nil || !disabled {
			return fmt.Errorf("legacy plugin is not explicitly disabled in %s", check.path)
		}
	}
	return nil
}

func hasScopedLegacyEntry(entries []map[string]any, scope, projectDir string) bool {
	wantKey := canonicalMigratePath(projectDir)
	for _, entry := range entries {
		entryScope, _ := entry["scope"].(string)
		if entryScope != scope {
			continue
		}
		projPath, _ := entry["projectPath"].(string)
		if projPath != "" && canonicalMigratePath(projPath) == wantKey {
			return true
		}
	}
	return false
}

func canonicalMigratePath(path string) string {
	clean := filepath.Clean(path)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return resolved
	}
	return clean
}

// inspectPluginDisableSetting verifies legacyPluginKey inside enabledPlugins:
//   - When allowMissingOrUnset is false, the file must exist and explicitly set it to JSON false.
//   - When allowMissingOrUnset is true, an absent file or omitted entry returns true, while any
//     present entry other than JSON false (or unreadable/malformed file) returns false.
func inspectPluginDisableSetting(file string, allowMissingOrUnset bool) (bool, error) {
	data, err := readBoundedRegularNoFollow(file, maxMigrateFileBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return allowMissingOrUnset, nil
	}
	if err != nil {
		return false, err
	}
	root, err := jsonx.DecodeWire(data)
	if err != nil || root.Kind != '{' {
		return false, errors.New("settings file is not a JSON object")
	}
	pluginsObj, hasPlugins := effectiveWireMember(root, "enabledPlugins")
	if !hasPlugins || pluginsObj.Kind != '{' {
		return allowMissingOrUnset, nil
	}
	val, hasEntry := effectiveWireMember(pluginsObj, legacyPluginKey)
	if !hasEntry {
		return allowMissingOrUnset, nil
	}
	return val.Kind == 'f', nil
}

func checkMigrateRuntimeClear(ctx context.Context, p Process, o engmigrate.Options, stage string) error {
	publicPort, _, err := migratePorts(p.Lookup)
	if err != nil {
		return err
	}
	probe := procinfo.New(p.Lookup)

	for _, name := range [...]string{"guardian", "shim"} {
		recGen, alive := pidRecordAliveReadOnly(ctx, probe, o.StateDir, name)
		if !alive {
			continue
		}
		if stage != "" && recGen == stage {
			continue
		}
		return errors.New("legacy guardian or worker is alive")
	}

	if stage != "" {
		obsState, obsRec, obsErr := observeMigratedGateway(ctx, p, o, stage)
		if obsErr != nil || obsState != "serving" || obsRec.Generation != stage {
			return errors.New("gateway port is occupied")
		}
	} else if publicPort > 0 {
		l := probe.Listener(ctx, publicPort)
		if l.State != procinfo.ListenerAbsent || tcpPortAccepts(ctx, publicPort) {
			return errors.New("gateway port is occupied")
		}
	}

	if o.SessionsClosed {
		return nil
	}
	table, err := probe.Table(ctx)
	if err != nil {
		return errors.New("attest closed sessions with --sessions-closed")
	}
	selfPID := os.Getpid()
	for pid, row := range table {
		if pid == selfPID {
			continue
		}
		if isClaudeProcessArgv(row.Argv) {
			return errors.New("Claude sessions are visible") //nolint:staticcheck // Proper noun matches migration refusal wording.
		}
	}
	return nil
}

// pidRecordAliveReadOnly checks <stateDir>/<name>.pid.json (or <name>.pid when .pid.json is absent)
// strictly read-only without creating locks or repairing decimal mirrors.
func pidRecordAliveReadOnly(ctx context.Context, probe procinfo.Probe, stateDir, name string) (generation string, alive bool) {
	jsonPath := filepath.Join(stateDir, name+".pid.json")
	if data, err := readBoundedRegularNoFollow(jsonPath, maxMigrateFileBytes); err == nil {
		doc, decErr := jsonx.DecodeWire(data)
		if decErr != nil || doc.Kind != '{' {
			return "", false
		}
		pidVal, ok := effectiveWireMember(doc, "pid")
		if !ok || pidVal.Kind != '0' || math.IsNaN(pidVal.Number) || math.IsInf(pidVal.Number, 0) ||
			pidVal.Number <= 0 || pidVal.Number > math.MaxInt32 || pidVal.Number != math.Trunc(pidVal.Number) {
			return "", false
		}
		pid := int(pidVal.Number)
		var startToken string
		if tokVal, ok := effectiveWireMember(doc, "startToken"); ok && tokVal.Kind == '"' {
			startToken = string(utf16.Decode(tokVal.Text))
		}
		var gen string
		if genVal, ok := effectiveWireMember(doc, "generation"); ok && genVal.Kind == '"' {
			gen = string(utf16.Decode(genVal.Text))
		}
		if startToken != "" {
			id, idErr := probe.Identity(ctx, pid)
			if errors.Is(idErr, os.ErrNotExist) {
				return "", false
			}
			if idErr == nil && string(id.StartToken) != startToken {
				return "", false
			}
			if ok, aliveErr := probe.Alive(ctx, pid); aliveErr == nil {
				return gen, ok
			}
			return gen, true
		}
		ok, aliveErr := probe.Alive(ctx, pid)
		return gen, aliveErr != nil || ok
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", true
	}

	mirrorPath := filepath.Join(stateDir, name+".pid")
	data, err := readBoundedRegularNoFollow(mirrorPath, 64)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", false
		}
		return "", true
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pid <= 0 || pid > math.MaxInt32 {
		return "", false
	}
	ok, aliveErr := probe.Alive(ctx, pid)
	return "", aliveErr != nil || ok
}

func isClaudeProcessArgv(argv []string) bool {
	if len(argv) == 0 || argv[0] == "" {
		return false
	}
	base0 := strings.ToLower(filepath.Base(argv[0]))
	if base0 == "claude" || base0 == "claude.exe" {
		return true
	}
	if base0 != "node" && base0 != "node.exe" && base0 != "nodejs" {
		return false
	}
	for _, arg := range argv[1:] {
		if arg == "--" {
			break
		}
		if strings.HasPrefix(arg, "-") {
			continue
		}
		argBase := strings.ToLower(filepath.Base(arg))
		if argBase == "claude" || strings.Contains(filepath.ToSlash(arg), "/@anthropic-ai/claude-code/") {
			return true
		}
		break
	}
	return false
}

func migratePorts(lookup func(string) (string, bool)) (publicPort, healthPort uint16, err error) {
	port := config.PublicPort.Get(lookup)
	if math.IsNaN(port) || port < 0 || port > math.MaxUint16 || port != math.Trunc(port) {
		return 0, 0, errors.New("CODEX_GATEWAY_PORT is not a valid port")
	}
	publicPort = uint16(port)
	healthPort = publicPort
	if worker := config.WorkerPort(lookup); !math.IsNaN(worker) && worker >= 1 && worker <= math.MaxUint16 && worker == math.Trunc(worker) {
		healthPort = uint16(worker)
	}
	return publicPort, healthPort, nil
}

func tcpPortAccepts(ctx context.Context, port uint16) bool {
	dialCtx, cancel := context.WithTimeout(ctx, portProbeTimeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(dialCtx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))))
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func startMigratedGateway(ctx context.Context, p Process, opts engmigrate.Options, generation string) error {
	if opts.StableBinary == "" {
		return errors.New("stable binary path is empty")
	}
	resolver := resolverForMigrateOptions(p.Lookup, opts)
	gateway, err := launchGatewayWithCwd(
		p.Lookup,
		resolver,
		argscan.Streams{Log: io.Discard, Output: io.Discard, Error: io.Discard},
		func() (string, error) { return opts.StableBinary, nil },
		p.Environ,
		opts.Version,
		nil,
		true,
		p.Cwd,
	)
	if err != nil {
		return err
	}
	gateway.NewGeneration = func() string { return generation }
	outcome, err := gateway.Start(ctx, launch.StartRequest{
		Operation:    "migrate",
		Quiet:        false,
		ResumeIntent: false,
		ForceRestart: true,
	})
	if err != nil {
		return err
	}
	if !outcome.OK {
		return errors.New(cmp.Or(outcome.Reason, "gateway failed to start"))
	}
	return nil
}

func migrateAuthority(p Process, resolver paths.Resolver, stateDir string, contexts ...context.Context) (ownership.Authority, procinfo.Probe, error) {
	probe := procinfo.New(p.Lookup)
	current, err := installationRoot(p.Lookup, resolver)
	if err != nil {
		return ownership.Authority{}, procinfo.Probe{}, err
	}
	if !filepath.IsAbs(current) {
		return ownership.Authority{}, procinfo.Probe{}, fmt.Errorf("this installation's root %q must be an absolute path", current)
	}
	files, err := resolver.PluginRegistryPaths()
	if err != nil {
		return ownership.Authority{}, procinfo.Probe{}, fmt.Errorf("could not resolve the plugin registries: %w", err)
	}
	records := ownership.Store{Root: stateDir}
	if len(contexts) != 0 {
		records = records.WithConfigAnchor(configanchor.From(contexts[0], stateDir))
	}
	return ownership.Authority{
		Records:   records,
		Processes: probe,
		Probe:     &probe,
		Legacy:    ownership.NodeGateway(current, install.RegistryDirectories(files)),
	}, probe, nil
}

func observeMigratedGateway(ctx context.Context, p Process, opts engmigrate.Options, generation string) (string, procinfo.Record, error) {
	publicPort, healthPort, err := migratePorts(p.Lookup)
	if err != nil {
		return "", procinfo.Record{}, err
	}
	resolver := resolverForMigrateOptions(p.Lookup, opts)
	auth, probe, err := migrateAuthority(p, resolver, opts.StateDir, ctx)
	if err != nil {
		return "", procinfo.Record{}, err
	}

	var owner ownership.Owner
	if publicPort == 0 {
		owner = ownership.Owner{Class: ownership.Unowned}
	} else {
		var resolveErr error
		owner, resolveErr = auth.Resolve(ctx, migrateGuardianName, publicPort)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", procinfo.Record{}, ctxErr
		}
		if resolveErr != nil {
			return "unknown", procinfo.Record{}, nil
		}
	}

	switch owner.Class {
	case ownership.Foreign, ownership.LegacyNode:
		return "foreign", procinfo.Record{}, nil
	case ownership.PortOwned, ownership.Unknown:
		return "unknown", procinfo.Record{}, nil
	case ownership.Ours:
		rec := owner.Record
		if generation != "" && rec.Generation != generation {
			return "foreign", procinfo.Record{}, nil
		}
		if healthPort > 0 {
			if h := shimstate.FetchHealth(ctx, healthPort); h != nil && h.OK {
				if generation == "" || healthGeneration(h.Document) == generation {
					return "serving", rec, nil
				}
			}
		}
		return "pending", rec, nil
	case ownership.Unowned:
		rec, err := auth.Records.ReadAuthoritativeContext(ctx, migrateGuardianName)
		if errors.Is(err, fs.ErrNotExist) {
			return "absent", procinfo.Record{}, nil
		}
		if err != nil {
			return "unknown", procinfo.Record{}, err
		}
		id, idErr := probe.Identity(ctx, rec.PID)
		if errors.Is(idErr, os.ErrNotExist) {
			return "absent", procinfo.Record{}, nil
		}
		if idErr == nil && id.StartToken != "" && rec.StartToken != "" && id.StartToken != rec.StartToken {
			return "absent", procinfo.Record{}, nil
		}
		if alive, aliveErr := probe.Alive(ctx, rec.PID); aliveErr == nil && !alive {
			return "absent", procinfo.Record{}, nil
		}
		if generation != "" && rec.Generation != generation {
			return "foreign", procinfo.Record{}, nil
		}
		return "pending", rec, nil
	default:
		return "unknown", procinfo.Record{}, nil
	}
}

func stopMigratedGateway(ctx context.Context, p Process, opts engmigrate.Options, expected procinfo.Record) error {
	resolver := resolverForMigrateOptions(p.Lookup, opts)
	auth, _, err := migrateAuthority(p, resolver, opts.StateDir, ctx)
	if err != nil {
		return err
	}
	if err := auth.StopExact(ctx, migrateGuardianName, expected); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	for _, name := range [...]string{"shim", "proxy"} {
		rec, err := auth.Records.ReadAuthoritativeContext(ctx, name)
		if err != nil {
			continue
		}
		if name == "shim" || (expected.Generation != "" && rec.Generation == expected.Generation) {
			_ = auth.StopExact(ctx, name, rec)
		}
	}
	return nil
}

func healthGeneration(doc jsonx.WireValue) string {
	val, ok := effectiveWireMember(doc, "supervisorGeneration")
	if !ok || val.Kind != '"' {
		return ""
	}
	return string(utf16.Decode(val.Text))
}

func effectiveWireMember(obj jsonx.WireValue, name string) (jsonx.WireValue, bool) {
	if obj.Kind != '{' {
		return jsonx.WireValue{}, false
	}
	units := utf16.Encode([]rune(name))
	for _, m := range slices.Backward(obj.Members) {
		if slices.Equal(m.Name, units) {
			return m.Value, true
		}
	}
	return jsonx.WireValue{}, false
}
