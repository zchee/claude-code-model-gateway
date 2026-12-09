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

// Package doctor implements the model-gateway doctor command.
package doctor

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/pickerguard"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
	statuscore "github.com/zchee/claude-code-model-gateway/internal/status"
	"github.com/zchee/claude-code-model-gateway/internal/upstreamstate"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

// Run reports gateway health and independent wiring findings without repairing endpoints. It changes nothing it
// observes: the shim, ownership and readiness facts come from one read-only status sample, and the migration history is
// read without a lock.
func Run(ctx context.Context, call cmdctx.Call) int {
	logW := cmp.Or(call.Streams.Log, io.Discard)
	errW := cmp.Or(call.Streams.Error, io.Discard)
	// Every record is one physical line: a line break or other control character inside a value is escaped.
	logf := func(format string, args ...any) {
		_, _ = io.WriteString(logW, statuscore.OneLine(fmt.Sprintf(format, args...))+"\n")
	}
	errf := func(format string, args ...any) {
		_, _ = io.WriteString(errW, statuscore.OneLine(fmt.Sprintf(format, args...))+"\n")
	}

	lookup := call.Lookup
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	environ := cloneEnviron(call)
	resolver := call.Paths
	gatewayHome := cleanAbsOrEmpty(resolver.GatewayHome)
	stateDir := cleanAbsOrEmpty(resolver.StateDir)
	var cwd string
	if call.Cwd != nil {
		cwd = cleanAbsOrEmpty(call.Cwd)
	}
	buildVer := "0.0.0-dev"
	if call.Version != nil {
		buildVer = cmp.Or(call.Version(), buildVer)
	}
	stateTag := "default"
	if config.StateDirectory.Get(lookup) != "" {
		stateTag = "override"
	}

	docs := loadSettingsDocs(cwd, resolver)
	installRoot := resolveInstallRoot(call, gatewayHome)

	// The sample is taken before the first line, because the wiring findings printed first are rendered for the holder
	// it shows; its error is still reported where the status report would have been.
	// The sample's proxy check makes the one request of the proxy's /v1/models, within the routes' bounds and without
	// following a redirect; its answer is the routes' listing as well, and the listing's when both share that endpoint.
	snapshot, proxyAnswer, snapshotErr := statuscore.ReadOnly(ctx, call, readiness.ListingBudget{Timeout: 3 * time.Second, MaxBody: maxHTTPBody})
	publicPort := portString(config.PublicPort.Get(lookup), "18764")
	listingPort := portString(config.WorkerPort(lookup), publicPort)
	home, _ := resolver.HomeDir()
	legacy := judgeLegacy(ctx, snapshot, snapshotErr, gatewayHome, publicPort, listingPort, home)

	logf("gateway build: %s", buildVer)
	logf("state directory: %s (%s)", cmp.Or(stateDir, "unknown"), stateTag)
	logf("readiness hook form: %s", classifyHookForm(installRoot, docs))
	if installedClaudeIsOld(ctx, lookup, environ) {
		errf("model-gateway: installed Claude Code predates verified exec-form hook support; upgrade Claude Code.")
	}

	pinInputs, _ := pins.ReadInputs(stateDir)
	store := buildWiringStore(resolver, cwd, lookup, pinInputs)
	defaultURL := defaultGatewayURL(lookup)
	defs := collectBaseURLDefs(lookup, docs)

	reportReadinessGate(logf, store, stateDir, docs, defs)
	reportProjectWiringIssues(logf, store, cwd, docs, defaultURL, pinInputs, legacy.node)

	failed := false
	if snapshotErr != nil {
		errf("model-gateway: %v", snapshotErr)
		failed = true
	}

	checks := snapshot.Codex.Checks
	proxyBinaryOK := checks != nil && checks.ProxyBinary
	proxyBin := proxyBinaryPath(stateDir)
	switch {
	case proxyBinaryOK:
		logf("binary: %s", proxyBin)
		logf("version: %s", readProxyVersion(ctx, proxyBin, environ))
		codexAuth := "MISSING"
		if checks.CodexAuth {
			codexAuth = "authenticated"
		}
		logf("codex auth: %s", codexAuth)
	case legacy.node:
		// The setup advice belongs to the installed Go gateway, which does not serve here.
		logf("binary: MISSING")
	default:
		logf("binary: MISSING (run setup)")
	}
	reportGrokAuth(logf, resolver)

	proxyURL := "http://127.0.0.1:" + portString(config.ProxyPort.Get(lookup), "18765") + "/v1/models"
	listingURL := "http://127.0.0.1:" + listingPort + "/v1/models"
	// sampled reports whether the sample's proxy check asked url: its one answer, a failed one included, then serves
	// that role and url is not asked again.
	sampled := func(url string) bool { return proxyAnswer.Attempted && proxyAnswer.URL == url }
	var (
		proxyRoutes      []proxymodels.Route
		routesOK, listed bool
		shimRows         []rawModelRow
		shimIDs          []string
		shimRaw          jsontext.Value
		shimErr          error
		proxyRaw         jsontext.Value
		proxyErr         error
	)
	if proxyBinaryOK {
		switch {
		case sampled(proxyURL) && proxyURL == listingURL:
			// The sampled endpoint serves both roles: its one answer is parsed once and the result is used for both.
			shimRows, shimIDs, shimRaw, shimErr = parseModelsAnswer(proxyAnswer.StatusCode, proxyAnswer.Body, proxyAnswer.Err)
			proxyRaw, proxyErr, listed = shimRaw, shimErr, true
		case sampled(proxyURL):
			_, _, proxyRaw, proxyErr = parseModelsAnswer(proxyAnswer.StatusCode, proxyAnswer.Body, proxyAnswer.Err)
		case proxyURL == listingURL:
			// One endpoint serves both roles: it is read once and the one answer is used for both.
			shimRows, shimIDs, shimRaw, shimErr = fetchModelsEndpoint(ctx, listingURL, 2*time.Second)
			proxyRaw, proxyErr, listed = shimRaw, shimErr, true
		default:
			_, _, proxyRaw, proxyErr = fetchModelsEndpoint(ctx, proxyURL, 3*time.Second)
		}
		if proxyErr == nil {
			proxyRoutes = proxymodels.ParseListing(proxyRaw)
			routesOK = true
		}
	}

	modelInputs, authStates, llamaState, studioState := probeProvidersAndPolicyInputs(
		ctx, resolver, lookup, environ, proxyBin, proxyBinaryOK, proxyRoutes, routesOK,
	)
	policyResolver := policy.NewResolver(modelInputs)
	switch {
	case listed:
	case sampled(listingURL):
		shimRows, shimIDs, shimRaw, shimErr = parseModelsAnswer(proxyAnswer.StatusCode, proxyAnswer.Body, proxyAnswer.Err)
	default:
		shimRows, shimIDs, shimRaw, shimErr = fetchModelsEndpoint(ctx, listingURL, 2*time.Second)
	}

	stableCmd, stableErr := selfinstall.StableCommandPath(resolver)
	if stableErr != nil {
		stableCmd = filepath.Join(cmp.Or(gatewayHome, stateDir), "bin", "model-gateway")
	}
	if proxyBinaryOK && routesOK {
		reportProxyProviders(logf, lookup, resolver, proxyBin, stableCmd, proxyRoutes, authStates, llamaState, studioState, shimRows, policyResolver, legacy.node)
	}

	var owner ownership.Owner
	if snapshotErr == nil {
		owner = snapshot.Shim.Owner
		// The holder's notes are rendered here, once, whatever happens to the optional facts of the report.
		opts := statuscore.ReportOptions{NoOwnership: true, OneLine: true}
		if legacy.node {
			// Each failing check gets its own record with its own action below, instead of the selected sentence, and
			// no line names a command of the Go gateway.
			opts.NoRecovery, opts.NoPinCommand = true, true
		}
		if err := statuscore.ReportWith(call, snapshot, opts); err != nil {
			errf("model-gateway: %v", err)
			failed = true
		}
		for _, line := range statuscore.OwnershipLines(owner, publicPort) {
			logf("%s", line)
		}
		reportHolder(logf, owner, snapshot.Shim.OwnerAffirmative, legacy, publicPort, listingPort)
	}
	// The history is read on its own, so it is reported also when no usable status sample exists.
	if reportHistory(logf, errf, owner, legacy, publicPort) {
		failed = true
	}
	if snapshotErr == nil {
		if legacy.node {
			if reportNodeReadiness(errf, snapshot.Codex) {
				failed = true
			}
		} else {
			reportOtherReadiness(logf, snapshot.Codex, stableCmd)
			if !snapshot.Codex.Ready {
				failed = true
			}
		}
	}

	servingVersion := "unavailable"
	if checks != nil && checks.ServingVersion != nil && *checks.ServingVersion != "" {
		servingVersion = *checks.ServingVersion
	}
	logf("serving shim version: %s", servingVersion)

	// The picker probe creates its own scratch directory under the process temporary directory and removes it before it
	// returns, keeping no cache. That directory is the only transient write doctor makes; nothing else is created,
	// written, renamed or removed, on any path. The Claude Code executable the probe runs is not itself confined.
	pickerResult := pickerguard.Run(ctx, pickerguard.Options{
		Executable: config.ClaudeBin.Get(lookup),
		Environ:    environ,
		GatewayEnv: wiringToPinsEntries(store.EnvBlock("default")),
		Routes:     route.NewSnapshot(policyResolver, "", nil, nil),
		TempDir:    resolver.TempDir(),
		Timeout:    8000 * time.Millisecond,
	})
	for _, line := range pickerguard.Lines(pickerResult, false) {
		logf("%s", line)
	}

	reportLifecycleEvidence(logf, stateDir)
	logf("model fallback diagnostic: if dispatch and served models appear different, reproduce in a throwaway session with CLAUDE_CODE_NO_MODEL_FALLBACK=true; unset it afterwards. It turns silent fallback into a thrown error identifying the call site, while normal operation should keep graceful fallback for transient 5xx errors.")
	switch {
	case legacy.waived:
		logf("installed Go serving-version comparison: not applicable to legacy-node")
	case checks != nil && checks.ShimRunning && !checks.ServingVersionMatches && legacy.node:
		logf("model-gateway: VERSION MISMATCH: CLI %s, serving shim %s%s", strconv.Quote(buildVer), strconv.Quote(servingVersion), runbookRemedy)
		// The Node readiness records leave the version to this comparison, so an applicable mismatch fails here.
		failed = true
	case checks != nil && checks.ShimRunning && !checks.ServingVersionMatches:
		logf("model-gateway: VERSION MISMATCH: CLI %s, serving shim %s. Run %q ensure to replace the stale supervisor.", buildVer, servingVersion, stableCmd)
	}

	reportCatalogAndDiscoveryCache(logf, resolver, stateDir, defs, defaultURL, shimRaw, shimErr, policyResolver, legacy.node)
	if reportPins(logf, errf, store, pinInputs, filepath.Join(stateDir, "wired-projects.json"), legacy.node) {
		failed = true
	}
	if reportLiveShimModelPolicy(logf, errf, call, lookup, stateDir, pinInputs, policyResolver, modelInputs.Windows, shimIDs, shimErr, legacy) {
		failed = true
	}
	reportResidue(logf, store, docs, gatewayHome)
	if reportWiringAndLegacy(logf, errf, resolver, store, lookup, docs, defs, defaultURL, legacy) {
		failed = true
	}
	if failed {
		return 1
	}
	return 0
}

// runbook is the one action of a diagnostic about this install's Node gateway, and runbookRemedy its remedy field.
const (
	runbook       = "Follow the offline migration runbook."
	runbookRemedy = "; remedy: " + runbook
)

// legacyView is what one sample and the install home's migration history show about this install's Node gateway.
type legacyView struct {
	// node is set when the public port's holder was identified, from its socket, its process and its command line, as
	// the Node gateway of this install.
	node bool
	// script is the Node gateway's bin/model-gateway.js as one shell word, or "" when it cannot be shown on one line.
	script string
	// split is set when the listing and the health document are read on another port than the public one: nothing
	// shows that the same Node process serves both.
	split bool
	// history is the install home's migration history; historyErr is set instead when it cannot be used, and
	// historyUnsupported when this platform has no migration journal at all, which says nothing about a history.
	history            migrate.History
	historyErr         *migrate.HistoryError
	historyUnsupported bool
	// waived is set when the installed Go gateway's version and policy comparisons do not apply: the Node gateway
	// holds the very listener sampled and no migration was started, or one was rolled back completely.
	waived bool
}

// beforeMigration reports whether the history was read and shows no migration, or one rolled back completely.
func (v legacyView) beforeMigration() bool {
	return v.historyErr == nil && !v.historyUnsupported && (v.history.State == migrate.HistoryAbsent || v.history.State == migrate.HistoryRolledBack)
}

// judgeLegacy decides the holder's identity and the history independently, and then whether the comparisons apply.
func judgeLegacy(ctx context.Context, snapshot statuscore.Snapshot, snapshotErr error, gatewayHome, publicPort, listingPort string, home ...string) legacyView {
	var v legacyView
	var h migrate.History
	var err error
	if len(home) == 1 && home[0] != "" {
		h, err = migrate.ReadNormalHistory(ctx, home[0], gatewayHome)
	} else {
		h, err = migrate.ReadHistory(ctx, gatewayHome)
	}
	switch herr, ok := errors.AsType[*migrate.HistoryError](err); {
	case err == nil:
		v.history = h
	case ok && errors.Is(err, errors.ErrUnsupported):
		// Without descriptor-relative reads that refuse links the journal is not supported here at all.
		v.historyUnsupported = true
	case ok:
		v.historyErr = herr
	default:
		v.historyErr = &migrate.HistoryError{Problem: migrate.HistoryUnreadable, Path: filepath.Join(gatewayHome, "migration"), Err: err}
	}
	if snapshotErr != nil || snapshot.Shim.Owner.Class != ownership.LegacyNode {
		return v
	}
	v.node = true
	v.script = nodeScriptWord(snapshot.Shim.Owner.Root)
	v.split = listingPort != publicPort
	v.waived = !v.split && v.beforeMigration()
	return v
}

// nodeScriptWord returns root's bin/model-gateway.js as one shell double-quoted word, with backslash, double quote,
// dollar sign and backquote escaped, or "" when the path is not valid UTF-8 or holds a character that would end or
// hide a physical line.
func nodeScriptWord(root string) string {
	if root == "" {
		return ""
	}
	script := filepath.Join(root, "bin", "model-gateway.js")
	if !utf8.ValidString(script) || statuscore.OneLine(script) != script {
		return ""
	}
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, `$`, `\$`, "`", "\\`").Replace(script) + `"`
}

// reportHolder names the public port's holder when the sample identified it: this install's Node gateway, with the
// split note when the listing is read elsewhere, or a holder that nothing identifies, only when affirmative says that
// the final inspection itself read that holder's process. A failed identity, a vanished process, a timed-out or
// cancelled sample and a holder kept from an earlier inspection are not named.
func reportHolder(logf func(string, ...any), owner ownership.Owner, affirmative bool, v legacyView, publicPort, listingPort string) {
	switch {
	case v.node:
		logf("public listener on :%s: legacy-node (PID %d)", publicPort, owner.PID)
		if v.split {
			logf("listing on :%s is not attributable to the legacy-node listener on :%s", listingPort, publicPort)
		}
	case affirmative && owner.Class == ownership.Unknown && owner.Cause == "unidentified" && owner.PID > 0:
		logf("public listener on :%s: unidentified (PID %d)", publicPort, owner.PID)
	}
}

// reportHistory reports the migration history, the Node gateway's incompatibility with it and the waiver, and
// whether the history or the incompatibility failed. owner is the zero Owner when no sample exists.
func reportHistory(logf, errf func(string, ...any), owner ownership.Owner, v legacyView, publicPort string) bool {
	if v.historyUnsupported {
		return false
	}
	failed := false
	if he := v.historyErr; he != nil {
		errf("model-gateway: ERROR: cannot read migration history in %s: %s. Inspect the history before retrying.", strconv.Quote(he.Path), strconv.Quote(historyCause(he)))
		failed = true
		if v.node && he.Problem == migrate.HistoryUnreadable {
			errf("model-gateway: ERROR: legacy-node on :%s while the migration history cannot be read; remedy: Stop the Node gateway by following the offline migration runbook. Inspect the history.", publicPort)
		}
	} else {
		switch {
		case v.history.State == migrate.HistoryUnfinished && v.history.Torn:
			// A torn tail is never shown as a terminal phase: the phase is only that of the complete prefix.
			logf("migration journal: torn tail after a %s prefix, pending %s; resume/rollback before normal writes", v.history.Phase, cmp.Or(v.history.PendingOp, "none"))
		case v.history.State == migrate.HistoryUnfinished:
			logf("migration journal: %s, pending %s; resume/rollback before normal writes", v.history.Phase, cmp.Or(v.history.PendingOp, "none"))
		case v.history.State == migrate.HistoryRolledBack && owner.Class == ownership.Ours:
			// On the Node gateway the rollback is part of its allowance; elsewhere only this install's supervisor runs
			// the Go side of the completed rollback.
			logf("migration journal: rolled back")
		}
	}

	if v.node && v.historyErr == nil {
		stop, splitStop := "Run node "+v.script+" stop.", "run node "+v.script+" stop"
		if v.script == "" {
			stop, splitStop = "Stop the Node gateway by following the offline migration runbook.", "stop the Node gateway by following the offline migration runbook"
		}
		direction := "forward"
		if v.history.Phase == "rollback" || v.history.Phase == "rolled-back" {
			direction = "reverse"
		}
		unfinished, committed := v.history.State == migrate.HistoryUnfinished, v.history.State == migrate.HistoryCommitted
		switch {
		case unfinished && !v.split:
			errf("model-gateway: ERROR: legacy-node blocks unfinished migration; stop with Node CLI, then resume or roll back; remedy: %s", stop)
		case committed && !v.split:
			errf("model-gateway: ERROR: legacy-node unexpected after Go commit; stop with Node CLI and inspect cutover; remedy: %s", stop)
		case unfinished:
			errf("model-gateway: ERROR: legacy-node is incompatible with the unfinished migration (%s); %s, then resume or roll back", direction, splitStop)
		case committed:
			errf("model-gateway: ERROR: legacy-node conflicts with the Go commit; %s and inspect cutover", splitStop)
		}
		if unfinished || committed {
			failed = true
		}
	}

	if v.waived {
		if v.history.State == migrate.HistoryRolledBack {
			logf("legacy-node; rollback complete; use offline runbook to migrate again")
		} else {
			logf("legacy-node; use the offline migration runbook")
		}
	}
	return failed
}

// historyCause is the nonempty text of why the history cannot be used, without repeating the path the record names.
func historyCause(he *migrate.HistoryError) string {
	err := he.Err
	if pe, ok := errors.AsType[*fs.PathError](err); ok && pe.Path == he.Path {
		err = pe.Err
	}
	if err == nil {
		return "unknown error"
	}
	return cmp.Or(err.Error(), "unknown error")
}

// reportNodeReadiness reports each failing Codex check and each active upstream hold of a sample of this install's
// Node gateway with the runbook as its action, and whether any failed. A missing proxy binary is the one category
// record then: the models endpoint and the sign-in were not probed, and the shim is not judged beside it. The serving
// version is judged with the comparisons, not here.
func reportNodeReadiness(errf func(string, ...any), codex readiness.CodexReadiness) bool {
	c := codex.Checks
	if c == nil {
		// Nothing was checked: the readiness itself is the only evidence.
		return !codex.Ready
	}
	failed := false
	for _, check := range [...]struct {
		category string
		failing  bool
	}{
		{"binary-missing", !c.ProxyBinary},
		{"proxy-down", c.ProxyBinary && !c.ProxyModels},
		{"auth-missing", c.ProxyBinary && !c.CodexAuth},
		{"shim-down", c.ProxyBinary && !c.ShimRunning},
	} {
		if check.failing {
			errf("model-gateway: ERROR: Codex %s on this legacy-node listener%s", check.category, runbookRemedy)
			failed = true
		}
	}
	if b := codex.UpstreamBlocked; b != nil {
		errf("model-gateway: ERROR: Codex upstream-blocked (HTTP %d since %s): %s%s", b.StatusCode, strconv.Quote(b.ObservedAt), strconv.Quote(b.Evidence), runbookRemedy)
		failed = true
	}
	if u := codex.UpstreamUnavailable; u != nil {
		errf("model-gateway: ERROR: Codex upstream-unavailable (HTTP %d since %s); dispatch holds until %s%s", u.StatusCode, strconv.Quote(u.ObservedAt), strconv.Quote(u.ExpiresAt), runbookRemedy)
		failed = true
	}
	return failed
}

// reportOtherReadiness prints, beside the sentence the readiness state selected, the shim-down sentence when the shim
// is not running and the recovery sentence of each active upstream hold: each failure is reported whatever check
// precedes it, and a sentence the status report already printed is not printed again.
func reportOtherReadiness(logf func(string, ...any), codex readiness.CodexReadiness, stableCmd string) {
	if c := codex.Checks; c != nil && !c.ShimRunning && codex.State != "shim-down" {
		logf("Codex dispatch refused: the model-gateway shim is down. Run `\"%s\" ensure`, then retry. No Anthropic fallback was used.", stableCmd)
	}
	if b := codex.UpstreamBlocked; b != nil && codex.State != "upstream-blocked" {
		logf("%s", upstreamstate.Store{CommandPath: stableCmd}.BlockedReadinessMessage(*b))
	}
	if u := codex.UpstreamUnavailable; u != nil && codex.State != "upstream-unavailable" {
		logf("%s", u.ReadinessMessage())
	}
}

func buildWiringStore(resolver paths.Resolver, cwd string, lookup config.LookupEnv, in pins.Inputs) wiring.Store {
	owned := map[string][]string{}
	for k, vals := range in.Owned() {
		list := make([]string, 0, len(vals))
		for val := range vals {
			list = append(list, val)
		}
		slices.Sort(list)
		owned[k] = list
	}
	return wiring.Store{
		Paths:   resolver,
		Project: cwd,
		Lookup:  lookup,
		Pins: wiring.Pins{
			Current: pinsToWiringEntries(in.PinEnv()),
			Owned:   owned,
		},
	}
}

func pinsToWiringEntries(in []pins.Entry) []wiring.Entry {
	out := make([]wiring.Entry, len(in))
	for i, e := range in {
		out[i] = wiring.Entry{Key: e.Key, Value: e.Value}
	}
	return out
}

func wiringToPinsEntries(in []wiring.Entry) []pins.Entry {
	out := make([]pins.Entry, len(in))
	for i, e := range in {
		out[i] = pins.Entry{Key: e.Key, Value: e.Value}
	}
	return out
}

func defaultGatewayURL(lookup config.LookupEnv) string {
	n := config.PublicPort.Get(lookup)
	switch {
	case math.IsInf(n, 1):
		return "http://127.0.0.1:Infinity"
	case math.IsInf(n, -1):
		return "http://127.0.0.1:-Infinity"
	case math.IsNaN(n):
		return "http://127.0.0.1:NaN"
	default:
		return "http://127.0.0.1:" + strconv.FormatFloat(n, 'f', -1, 64)
	}
}
