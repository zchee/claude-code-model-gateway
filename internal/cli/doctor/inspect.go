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

package doctor

import (
	"bytes"
	"cmp"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	doctordomain "github.com/zchee/claude-model-gateway/internal/doctor"
	"github.com/zchee/claude-model-gateway/internal/install"
	"github.com/zchee/claude-model-gateway/internal/jsonx"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/pins"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
	"github.com/zchee/claude-model-gateway/internal/wiring"
)

const (
	maxSettingsBytes = 16 << 20
	maxStateBytes    = 16 << 20
	legacyBaseURL    = "http://api.anthropic.com"
	baseURLKey       = "ANTHROPIC_BASE_URL"
	pluginKey        = "model-gateway@eigenwise-toolshed"
)

// readRegularSnapshot reads a regular file of at most limit bytes without blocking on special files.
func readRegularSnapshot(file string, limit int64) ([]byte, error) {
	if file == "" || !filepath.IsAbs(file) {
		return nil, &fs.PathError{Op: "open", Path: file, Err: fs.ErrInvalid}
	}
	f, err := os.OpenFile(file, snapshotOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, &fs.PathError{Op: "read", Path: file, Err: fs.ErrInvalid}
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, &fs.PathError{Op: "read", Path: file, Err: fs.ErrInvalid}
	}
	return data, nil
}

// readWireJSON reads a JSON document (stripping at most one leading UTF-8 BOM) with JS duplicate-key semantics.
func readWireJSON(file string, limit int64) ([]byte, jsonx.WireValue, bool) {
	data, err := readRegularSnapshot(file, limit)
	if err != nil {
		return nil, jsonx.WireValue{}, false
	}
	doc, err := jsonx.DecodeWire(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")))
	if err != nil {
		return nil, jsonx.WireValue{}, false
	}
	return data, doc, true
}

func wireMember(v jsonx.WireValue, name string) (jsonx.WireValue, bool) {
	if v.Kind != '{' {
		return jsonx.WireValue{}, false
	}
	for _, m := range v.Members {
		if string(utf16.Decode(m.Name)) == name {
			return m.Value, true
		}
	}
	return jsonx.WireValue{}, false
}

func wireString(v jsonx.WireValue) (string, bool) {
	if v.Kind != '"' {
		return "", false
	}
	return string(utf16.Decode(v.Text)), true
}

type settingsDoc struct {
	source string
	file   string
	raw    []byte
	root   jsonx.WireValue
	valid  bool
}

func loadSettingsDocs(cwd string, resolver paths.Resolver) []settingsDoc {
	var specs []struct {
		source string
		path   string
	}
	if cwd != "" && filepath.IsAbs(cwd) {
		cleanCwd := filepath.Clean(cwd)
		specs = append(specs,
			struct{ source, path string }{"project-local", filepath.Join(cleanCwd, ".claude", "settings.local.json")},
			struct{ source, path string }{"project-shared", filepath.Join(cleanCwd, ".claude", "settings.json")},
		)
	}
	if userPath, err := resolver.UserSettingsPath(); err == nil && filepath.IsAbs(userPath) {
		specs = append(specs, struct{ source, path string }{"user", filepath.Clean(userPath)})
	} else {
		specs = append(specs, struct{ source, path string }{"user", ""})
	}
	docs := make([]settingsDoc, 0, len(specs))
	for _, sp := range specs {
		d := settingsDoc{source: sp.source, file: sp.path}
		if sp.path != "" {
			d.raw, d.root, d.valid = readWireJSON(sp.path, maxSettingsBytes)
		}
		docs = append(docs, d)
	}
	return docs
}

// classifyHookForm classifies installed gateway-owned readiness hooks in local, shared, and user settings.
func classifyHookForm(goHome, legacyHome string, docs []settingsDoc) string {
	var sawExec, sawLegacy bool
	for _, d := range docs {
		if !d.valid {
			continue
		}
		hooksObj, ok := wireMember(d.root, "hooks")
		if !ok || hooksObj.Kind != '{' {
			continue
		}
		for _, event := range [...]string{"SessionStart", "UserPromptSubmit"} {
			groups, ok := wireMember(hooksObj, event)
			if !ok || groups.Kind != '[' {
				continue
			}
			for _, group := range groups.Elements {
				innerHooks, ok := wireMember(group, "hooks")
				if !ok || innerHooks.Kind != '[' {
					continue
				}
				for _, hook := range innerHooks.Elements {
					switch wiring.ClassifyReadinessHook(hook, goHome, legacyHome) {
					case "exec":
						sawExec = true
					case "legacy":
						sawLegacy = true
					}
				}
			}
		}
	}
	switch {
	case sawExec && sawLegacy:
		return "mixed"
	case sawExec:
		return "exec"
	case sawLegacy:
		return "legacy shell"
	default:
		return "absent"
	}
}

func effectivePluginDisabled(docs []settingsDoc) bool {
	for _, d := range docs {
		if !d.valid {
			continue
		}
		enabledPlugins, ok := wireMember(d.root, "enabledPlugins")
		if !ok || enabledPlugins.Kind != '{' {
			continue
		}
		val, ok := wireMember(enabledPlugins, pluginKey)
		if !ok {
			continue
		}
		if val.Kind == 't' {
			return false
		}
		if val.Kind == 'f' {
			return true
		}
	}
	return false
}

type baseURLDef struct {
	source string
	file   string
	value  string
}

func collectBaseURLDefs(lookup config.LookupEnv, docs []settingsDoc) []baseURLDef {
	var defs []baseURLDef
	if v := config.AnthropicBaseURL.Get(lookup); v != nil {
		defs = append(defs, baseURLDef{source: "env", value: *v})
	}
	for _, d := range docs {
		if !d.valid {
			continue
		}
		envObj, ok := wireMember(d.root, "env")
		if !ok {
			continue
		}
		val, ok := wireMember(envObj, baseURLKey)
		if !ok {
			continue
		}
		if s, ok := wireString(val); ok {
			defs = append(defs, baseURLDef{source: d.source, file: d.file, value: s})
		}
	}
	return defs
}

func findDoc(docs []settingsDoc, source string) (settingsDoc, bool) {
	for _, d := range docs {
		if d.source == source {
			return d, true
		}
	}
	return settingsDoc{}, false
}

func reportReadinessGate(logf func(string, ...any), store wiring.Store, stateDir string, docs []settingsDoc, defs []baseURLDef) {
	var file string
	var doc settingsDoc
	for _, def := range defs {
		if def.file != "" {
			file = def.file
			if found, ok := findDoc(docs, def.source); ok {
				doc = found
			}
			break
		}
	}
	present := false
	hooksDisabled := false
	if file != "" && doc.valid {
		present = store.ReadinessHookPresent(doc.raw)
		if disabled, ok := wireMember(doc.root, "disableAllHooks"); ok && disabled.Kind == 't' {
			hooksDisabled = true
		}
	}
	logf("readiness gate installed: %t; hooks disabled: %t; settings: %s", present, hooksDisabled, cmp.Or(file, "none"))
	stopPath := filepath.Join(stateDir, "intentionally-stopped.json")
	if stateDir == "" {
		stopPath = "intentionally-stopped.json"
	}
	logf("intentional stop: %t; state: %s", fileExistsRegular(stopPath), stopPath)
	logf("explicit plugin disable: %t", effectivePluginDisabled(docs))
	logsDir := filepath.Join(stateDir, "logs")
	failurePath := filepath.Join(stateDir, "shim-supervisor-failure.txt")
	if stateDir == "" {
		logsDir = "logs"
		failurePath = "shim-supervisor-failure.txt"
	}
	logf("recovery diagnostics: %s; startup failures: %s", logsDir, failurePath)
}

func fileExistsRegular(path string) bool {
	if path == "" || !filepath.IsAbs(path) {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

// reportProjectWiringIssues reports wired-but-unregistered and leftover settings. On this install's Node gateway each
// record quotes its data and omits the Go gateway's ensure command.
func reportProjectWiringIssues(logf func(string, ...any), store wiring.Store, cwd string, docs []settingsDoc, defaultURL string, pinInputs pins.Inputs, node bool) {
	ownedMap := pinInputs.Owned()
	isOwnedPin := func(key, val string) bool {
		return ownedMap[key][val]
	}
	staticOwned := map[string]string{
		"CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY": "1",
		"CLAUDE_CODE_DISABLE_NONSTREAMING_FALLBACK":  "1",
		"ENABLE_TOOL_SEARCH":                         "true",
		"CLAUDE_CODE_MAX_OUTPUT_TOKENS":              "64000",
	}
	aliasKeys := map[string]bool{
		"ANTHROPIC_DEFAULT_OPUS_MODEL":   true,
		"ANTHROPIC_DEFAULT_SONNET_MODEL": true,
		"ANTHROPIC_DEFAULT_FABLE_MODEL":  true,
	}

	var recorded []string
	var recordedLoaded bool
	isRegistered := func() bool {
		if !recordedLoaded {
			recorded, _ = store.RecordedProjects()
			recordedLoaded = true
		}
		if cwd == "" {
			return false
		}
		targetKey := canonicalProjectKey(cwd)
		for _, p := range recorded {
			if canonicalProjectKey(p) == targetKey {
				return true
			}
		}
		return false
	}

	for _, d := range docs {
		if !d.valid {
			continue
		}
		envObj, ok := wireMember(d.root, "env")
		if !ok || envObj.Kind != '{' {
			continue
		}
		if baseVal, hasBase := wireMember(envObj, baseURLKey); hasBase {
			if d.source == "project-local" {
				if baseStr, ok := wireString(baseVal); ok && (baseStr == defaultURL || baseStr == legacyBaseURL) {
					switch {
					case isRegistered():
					case node:
						logf("model-gateway: wired-but-unregistered project in %s%s", strconv.Quote(d.file), nodeRemedy)
					default:
						logf("model-gateway: wired-but-unregistered project in %s; run ensure to repair.", d.file)
					}
				}
			}
			continue
		}
		var aliases []string
		found := false
		for _, m := range envObj.Members {
			k := string(utf16.Decode(m.Name))
			if k == "CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY" {
				if s, ok := wireString(m.Value); ok && s == staticOwned[k] {
					found = true
				}
				continue
			}
			if aliasKeys[k] {
				if s, ok := wireString(m.Value); ok && isOwnedPin(k, s) {
					found = true
					aliases = append(aliases, s)
				}
			}
		}
		switch aliasesCSV := cmp.Or(strings.Join(aliases, ", "), "none"); {
		case !found:
		case node:
			logf("model-gateway: leftover gateway settings: aliases pinned to %s, no gateway routing in %s%s", strconv.Quote(aliasesCSV), strconv.Quote(d.file), nodeRemedy)
		default:
			logf("model-gateway: leftover gateway settings: aliases pinned to %s, no gateway routing in %s; run ensure to repair.", aliasesCSV, d.file)
		}
	}
}

func canonicalProjectKey(path string) string {
	clean := filepath.Clean(path)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return resolved
	}
	return clean
}

func wiringLocationLabel(source string) string {
	switch source {
	case "env":
		return "process env ANTHROPIC_BASE_URL"
	case "project-local":
		return "project settings.local.json"
	case "project-shared":
		return "project settings.json"
	case "user":
		return "user settings.json"
	default:
		return source
	}
}

func wiringSourceLabel(source string) string {
	switch source {
	case "env":
		return "process env"
	case "project-local":
		return "project settings.local.json"
	case "project-shared":
		return "project settings.json"
	case "user":
		return "user settings.json"
	default:
		return source
	}
}

func modeForBaseURL(base, defaultURL string) string {
	switch base {
	case defaultURL:
		return "default"
	case legacyBaseURL:
		return "legacy"
	default:
		return ""
	}
}

// historyUnresolved reports whether doctor must avoid recommending direct settings edits.
func (v legacyView) historyUnresolved() bool {
	return v.historyErr != nil || v.history.State == migrate.HistoryUnfinished
}

func reportWiringAndLegacy(
	logf func(string, ...any),
	errf func(string, ...any),
	resolver paths.Resolver,
	store wiring.Store,
	lookup config.LookupEnv,
	docs []settingsDoc,
	defs []baseURLDef,
	defaultURL string,
	legacy legacyView,
) bool {
	failed := false
	var winner *baseURLDef
	if len(defs) > 0 {
		winner = &defs[0]
	}
	effectiveWired := winner != nil && (winner.value == defaultURL || winner.value == legacyBaseURL)
	effectiveLoc := "none"
	if winner != nil {
		effectiveLoc = wiringSourceLabel(winner.source)
		if winner.file != "" {
			effectiveLoc += " (" + winner.file + ")"
		}
	}
	wiredSuffix := ""
	if effectiveWired {
		wiredSuffix = " [model-gateway]"
	}
	logf("wiring: effective %s%s", effectiveLoc, wiredSuffix)
	logf("default wiring target: this project's .claude/settings.local.json")

	scopeFor := map[string]string{"project-local": "project", "project-shared": "project", "user": "user"}
	for _, source := range [...]string{"env", "project-local", "project-shared", "user"} {
		var file string
		var base string
		var hasBase bool
		if source == "env" {
			if v := config.AnthropicBaseURL.Get(lookup); v != nil {
				base = *v
				hasBase = true
			}
		} else if d, ok := findDoc(docs, source); ok {
			file = d.file
			if d.valid {
				if envObj, ok := wireMember(d.root, "env"); ok {
					if v, ok := wireMember(envObj, baseURLKey); ok {
						if s, ok := wireString(v); ok {
							base = s
							hasBase = true
						}
					}
				}
			}
		}
		mode := ""
		if hasBase {
			mode = modeForBaseURL(base, defaultURL)
		}
		statusLabel := "not wired"
		switch mode {
		case "default":
			statusLabel = "wired [default mode]"
		case "legacy":
			statusLabel = "legacy endpoint"
		}
		var tags strings.Builder
		if winner != nil && winner.source == source {
			tags.WriteString(" [effective]")
		}
		if scopeFor[source] == "project" {
			tags.WriteString(" [default write target]")
		}
		filePart := ""
		if file != "" {
			filePart = " (" + file + ")"
		}
		logf("%s: %s%s%s", wiringSourceLabel(source), statusLabel, filePart, tags.String())
	}

	if winner != nil && winner.source == "project-local" && slices.ContainsFunc(defs[1:], func(d baseURLDef) bool { return d.source == "user" }) {
		logf("wiring precedence: project settings.local.json wins over user settings.json.")
	}

	// Process env bypass (foreign env URL shadowing a gateway file definition).
	var shadowedFileWiring *baseURLDef
	if winner != nil && winner.source == "env" && !effectiveWired {
		for i := range defs[1:] {
			d := &defs[1+i]
			if d.file != "" && (d.value == defaultURL || d.value == legacyBaseURL) {
				shadowedFileWiring = d
				break
			}
		}
	}
	if shadowedFileWiring != nil {
		errf("model-gateway: ERROR: process env ANTHROPIC_BASE_URL (<redacted>) bypasses model-gateway and shadows wired %s. A user-controlled Claude Code CLI launch can correct or unset ANTHROPIC_BASE_URL, then restart. If a host replaces it, use the supported Claude Code CLI on this wired project; Desktop routing is unsupported under forced overrides on Windows and macOS. Settings, parent, and User-scope edits cannot be promised to win.", shadowedFileWiring.file)
		failed = true
	}
	if !effectiveWired {
		switch {
		case shadowedFileWiring != nil:
		case legacy.node:
			errf("model-gateway: ERROR: wiring is not configured%s", nodeRemedy)
		case legacy.historyUnresolved():
			errf("model-gateway: ERROR: wiring is not configured%s", historyRemedy)
		default:
			errf("model-gateway: ERROR: wiring is not configured. Run /model-gateway:model-gateway, then use its env --write-project command and restart Claude Code.")
		}
		failed = true
	}
	if winner != nil {
		effectiveMode := modeForBaseURL(winner.value, defaultURL)
		if effectiveMode != "" {
			for _, d := range defs[1:] {
				shadowedMode := modeForBaseURL(d.value, defaultURL)
				if shadowedMode == "" || shadowedMode == effectiveMode {
					continue
				}
				effLoc := wiringLocationLabel(winner.source)
				shadLoc := wiringLocationLabel(d.source)
				failed = true
				if legacy.node && winner.source != "env" {
					// Do not prescribe a Go settings write for a Node installation.
					errf("model-gateway: ERROR: effective %s uses %s mode, but shadowed %s uses %s mode%s", strconv.Quote(effLoc), effectiveMode, strconv.Quote(shadLoc), shadowedMode, nodeRemedy)
					break
				}
				if winner.source != "env" && legacy.historyUnresolved() {
					errf("model-gateway: ERROR: effective %s uses %s mode, but shadowed %s uses %s mode%s", effLoc, effectiveMode, shadLoc, shadowedMode, historyRemedy)
					break
				}
				var resolution string
				switch winner.source {
				case "project-local":
					resolution = fmt.Sprintf("Project settings.local.json wins. Make the modes agree with env --write-project or remove ANTHROPIC_BASE_URL from %s.", shadLoc)
				case "env":
					resolution = "Process env wins. Update or remove its ANTHROPIC_BASE_URL before changing settings."
				default:
					resolution = fmt.Sprintf("The highest-precedence setting wins. Make the modes agree with env --write-project or remove ANTHROPIC_BASE_URL from %s.", shadLoc)
				}
				errf("model-gateway: ERROR: effective %s uses %s mode, but shadowed %s uses %s mode. %s Restart Claude Code.", effLoc, effectiveMode, shadLoc, shadowedMode, resolution)
				break
			}
		}
	}

	if emitLegacyDiagnostics(errf, resolver, store, legacy) {
		failed = true
	}

	scope := "unknown"
	if registries, err := resolver.PluginRegistryPaths(); err == nil {
		scope = install.Scope(registries)
	}
	switch scope {
	case "project-only":
		logf("install scope: project (expected for project-local wiring)")
	case "user":
		logf("install scope: user (shared installation)")
	default:
		logf("install scope: unknown")
	}
	return failed
}

// emitLegacyDiagnostics reports the hosts block and each legacy URL with its visibility. Unfinished or unreadable
// history rules out settings changes regardless of the listener. The process environment's record keeps its shell
// remedy for every holder.
func emitLegacyDiagnostics(errf func(string, ...any), resolver paths.Resolver, store wiring.Store, legacy legacyView) bool {
	findings, inspectErr := doctordomain.Inspect(resolver, store)
	var hostsErr *fs.PathError
	var wiringErrs []*fs.PathError
	var otherErrs []error
	for _, err := range flattenErrors(inspectErr) {
		if pe, ok := errors.AsType[*fs.PathError](err); ok {
			switch pe.Op {
			case "read hosts file":
				if hostsErr == nil {
					hostsErr = pe
				}
			case "inspect gateway wiring":
				wiringErrs = append(wiringErrs, pe)
			default:
				otherErrs = append(otherErrs, pe)
			}
			continue
		}
		otherErrs = append(otherErrs, err)
	}

	failed := false
	switch {
	case hostsErr != nil:
		errf("model-gateway: ERROR: cannot read hosts file %s.", hostsErr.Path)
		failed = true
	case findings.HasBlock && legacy.node:
		errf("model-gateway: ERROR: Node-managed hosts block in %s%s", strconv.Quote(findings.HostsFile), nodeRemedy)
		failed = true
	case findings.HasBlock:
		errf("model-gateway: ERROR: Node-managed hosts block in %s; remove the marked block by hand.", findings.HostsFile)
		failed = true
	}
	for _, pe := range wiringErrs {
		errf("model-gateway: ERROR: cannot inspect gateway wiring in %s.", pe.Path)
		failed = true
	}
	for _, err := range otherErrs {
		errf("model-gateway: ERROR: %v.", err)
		failed = true
	}
	for _, u := range findings.URLs {
		if u.Source == "env" {
			errf("model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in process env; unset or correct it in your shell before relaunching.")
			failed = true
			continue
		}
		state := "precedence unknown"
		if u.PrecedenceKnown {
			if u.Effective {
				state = "effective"
			} else {
				state = "shadowed"
			}
		}
		scope := "project"
		if u.Source == "user" {
			scope = "user"
		}
		failed = true
		action := migrationUnavailable
		switch {
		case legacy.historyUnresolved(), legacy.node && legacy.history.State == migrate.HistoryCommitted:
			action = keepFilesAdvice
		case !legacy.node:
			errf("model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in %s [%s]; use env --write-%s to replace it with the default URL, or env --remove to clear owned wiring. Before migration use the Node CLI after removing the hosts block.", u.File, state, scope)
			continue
		case legacy.beforeMigration() && legacy.script != "":
			action = "Remove the hosts block first, then run node " + legacy.script + " env --write-" + scope + "."
		}
		errf("model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in %s [%s]; remedy: %s", strconv.Quote(u.File), state, action)
	}
	return failed
}

func flattenErrors(err error) []error {
	if err == nil {
		return nil
	}
	type multi interface{ Unwrap() []error }
	if m, ok := err.(multi); ok {
		var out []error
		for _, sub := range m.Unwrap() {
			out = append(out, flattenErrors(sub)...)
		}
		return out
	}
	return []error{err}
}

func reportRetiredFile(logf func(string, ...any), path string) {
	logf("%q is a retired compatibility file; you can delete it once no settings file names it.", path)
}

func reportRetiredBreadcrumb(logf func(string, ...any), home, goHome, stateDir, legacyHome string) {
	if home == "" {
		return
	}
	anchor, err := configanchor.Observe(filepath.Clean(home))
	if err != nil {
		return
	}
	defer func() { _ = anchor.Close() }()
	if anchor.Config() == nil {
		return
	}
	configDir, err := atomicfile.DupDir(anchor.Config())
	if err != nil {
		return
	}
	defer func() { _ = configDir.Close() }()
	toolshed, err := configDir.OpenChildDirNoFollow("toolshed", false, 0)
	if err != nil {
		return
	}
	defer func() { _ = toolshed.Close() }()
	registry, err := toolshed.OpenChildDirNoFollow("registry", false, 0)
	if err != nil {
		return
	}
	defer func() { _ = registry.Close() }()
	const name = "model-gateway.json"
	f, err := registry.OpenRegular(name)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	const limit = 64 << 10
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(data) > limit {
		return
	}
	var breadcrumb struct {
		SchemaVersion int      `json:"schemaVersion"`
		Name          string   `json:"name"`
		Capabilities  []string `json:"capabilities"`
		Catalog       struct {
			Path          string `json:"path"`
			SchemaVersion int    `json:"schemaVersion"`
		} `json:"catalog"`
	}
	if err := json.Unmarshal(data, &breadcrumb); err != nil || breadcrumb.SchemaVersion != 1 ||
		breadcrumb.Name != "model-gateway" || !slices.Contains(breadcrumb.Capabilities, "model-catalog") ||
		breadcrumb.Catalog.SchemaVersion != 4 {
		return
	}
	path := breadcrumb.Catalog.Path
	if legacyHome != "" {
		if rel, err := filepath.Rel(legacyHome, path); err == nil && filepath.IsLocal(rel) {
			return
		}
	}
	if (goHome != "" && path == filepath.Join(goHome, "catalog.json") ||
		stateDir != "" && path == filepath.Join(stateDir, "catalog.json")) && anchor.Check() == nil {
		current, err := registry.OpenRegular(name)
		if err != nil {
			return
		}
		defer func() { _ = current.Close() }()
		readInfo, readErr := f.Stat()
		currentInfo, currentErr := current.Stat()
		if readErr != nil || currentErr != nil || !os.SameFile(readInfo, currentInfo) {
			return
		}
		reportRetiredFile(logf, filepath.Join(home, ".claude", "toolshed", "registry", name))
	}
}

// reportResidue reports what a Node installation left behind; no finding is a failure, because a launcher or a hook
// can outlast the Node process and proves neither who holds the port nor that anything is failing. A command or update
// launcher in the gateway home is recognized without following a link: the pinned Node image is reported as a legacy
// launcher, any other content, or an entry that cannot be read as a regular file, as an unrecognized launcher; the
// retired Go image is reported separately, and an absent launcher is not reported. Every hook of the user settings, of the current
// project's and of each registered project's two settings files whose shell command is this install's legacy
// readiness gate is reported with its file and complete command, once per file; the scan cannot reach projects that
// are not registered, which is said once beside any finding. A registry, active or legacy, that exists but cannot be
// read is reported once by role and path as an incomplete scan, without its contents or cause, and the other registry
// is still scanned; an absent registry is not reported, and neither registry is repaired.
func reportResidue(ctx context.Context, logf func(string, ...any), store wiring.Store, docs []settingsDoc, goHome, legacyHome string) {
	if legacyHome == "" {
		return
	}
	for _, name := range [...]string{"model-gateway.js", "update.js"} {
		launcher := filepath.Join(legacyHome, name)
		switch kind, err := selfinstall.RecognizeLauncher(launcher); {
		case err != nil:
			logf("unrecognized launcher %s: %s", strconv.Quote(launcher), strconv.Quote(cmp.Or(err.Error(), "unreadable")))
		case kind == "retired":
			reportRetiredFile(logf, launcher)
		case kind == "node":
			logf("legacy launcher %s is not the trampoline", strconv.Quote(launcher))
		case kind == "unknown":
			logf("unrecognized launcher %s: neither the trampoline nor a pinned Node launcher", strconv.Quote(launcher))
		}
	}

	var files []string
	for _, d := range docs {
		if d.file != "" {
			files = append(files, d.file)
		}
	}
	activeProjects, err := store.RecordedProjects()
	if err != nil {
		// Doctor continues with an unknown state directory; name the registry's path only when it is known.
		registry := "active project registry"
		if state, stateErr := store.Paths.StateDir(); stateErr == nil && state != "" {
			registry += " " + strconv.Quote(filepath.Join(state, "wired-projects.json"))
		}
		logf("legacy hook scan incomplete: cannot read %s", registry)
	}
	legacyProjects, err := wiring.ReadLegacyProjects(ctx, legacyHome)
	if err != nil {
		logf("legacy hook scan incomplete: cannot read legacy project registry %q", filepath.Join(legacyHome, "wired-projects.json"))
	}
	for _, project := range append(activeProjects, legacyProjects...) {
		files = append(files, filepath.Join(project, ".claude", "settings.local.json"), filepath.Join(project, ".claude", "settings.json"))
	}
	found := false
	seen := map[string]bool{}
	for _, file := range files {
		key := canonicalProjectKey(file)
		if seen[key] {
			continue
		}
		seen[key] = true
		_, root, ok := readWireJSON(file, maxSettingsBytes)
		if !ok {
			continue
		}
		if command := legacyHookCommand(root, goHome, legacyHome); command != "" {
			logf("legacy hook string in %s: %s", strconv.Quote(file), strconv.Quote(command))
			found = true
		}
	}
	if found {
		logf("legacy hook strings: unregistered projects cannot be checked")
	}
}

// legacyHookCommand returns the legacy readiness command, if any event still references it.
func legacyHookCommand(root jsonx.WireValue, goHome, legacyHome string) string {
	hooks, ok := wireMember(root, "hooks")
	if !ok || hooks.Kind != '{' {
		return ""
	}
	for _, event := range hooks.Members {
		if event.Value.Kind != '[' {
			continue
		}
		for _, group := range event.Value.Elements {
			inner, ok := wireMember(group, "hooks")
			if !ok || inner.Kind != '[' {
				continue
			}
			for _, hook := range inner.Elements {
				if wiring.ClassifyReadinessHook(hook, goHome, legacyHome) == "legacy" {
					value, _ := wireMember(hook, "command")
					command, _ := wireString(value)
					return command
				}
			}
		}
	}
	return ""
}
