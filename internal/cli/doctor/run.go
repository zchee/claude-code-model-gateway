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
	"fmt"
	"io"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/pickerguard"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
	"github.com/zchee/claude-code-model-gateway/internal/selfinstall"
	statuscore "github.com/zchee/claude-code-model-gateway/internal/status"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

// Run reports gateway health and independent wiring findings without repairing endpoints.
func Run(ctx context.Context, call cmdctx.Call) int {
	logW := cmp.Or(call.Streams.Log, io.Discard)
	errW := cmp.Or(call.Streams.Error, io.Discard)
	logf := func(format string, args ...any) { _, _ = fmt.Fprintf(logW, format+"\n", args...) }
	errf := func(format string, args ...any) { _, _ = fmt.Fprintf(errW, format+"\n", args...) }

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
	reportProjectWiringIssues(logf, store, cwd, docs, defaultURL, pinInputs)

	failed := false
	snapshot, snapshotErr := statuscore.Read(ctx, call)
	if snapshotErr != nil {
		errf("model-gateway: %v", snapshotErr)
		failed = true
	}

	checks := snapshot.Codex.Checks
	proxyBinaryOK := checks != nil && checks.ProxyBinary
	proxyBin := proxyBinaryPath(stateDir)
	if proxyBinaryOK {
		logf("binary: %s", proxyBin)
		logf("version: %s", readProxyVersion(ctx, proxyBin, environ))
		codexAuth := "MISSING"
		if checks.CodexAuth {
			codexAuth = "authenticated"
		}
		logf("codex auth: %s", codexAuth)
	} else {
		logf("binary: MISSING (run setup)")
	}
	reportGrokAuth(logf, resolver)

	proxyPort := portString(config.ProxyPort.Get(lookup), "18765")
	listingPort := portString(config.WorkerPort(lookup), portString(config.PublicPort.Get(lookup), "18764"))
	var proxyRoutes []proxymodels.Route
	var routesOK bool
	if proxyBinaryOK {
		if _, _, rawData, err := fetchModelsEndpoint(ctx, "http://127.0.0.1:"+proxyPort+"/v1/models", 3*time.Second); err == nil {
			proxyRoutes = proxymodels.ParseListing(rawData)
			routesOK = true
		}
	}

	modelInputs, authStates, llamaState, studioState := probeProvidersAndPolicyInputs(
		ctx, resolver, lookup, environ, proxyBin, proxyBinaryOK, proxyRoutes, routesOK,
	)
	policyResolver := policy.NewResolver(modelInputs)
	shimRows, shimIDs, _, shimErr := fetchModelsEndpoint(ctx, "http://127.0.0.1:"+listingPort+"/v1/models", 2*time.Second)

	stableCmd, stableErr := selfinstall.StableCommandPath(resolver)
	if stableErr != nil {
		stableCmd = filepath.Join(cmp.Or(gatewayHome, stateDir), "bin", "model-gateway")
	}
	if proxyBinaryOK && routesOK {
		reportProxyProviders(logf, lookup, resolver, proxyBin, stableCmd, proxyRoutes, authStates, llamaState, studioState, shimRows, policyResolver)
	}

	legacyPreMigration := false
	if checks != nil && checks.ShimRunning && !checks.ServingVersionMatches {
		if eligible, eligErr := selfinstall.Eligible(resolver); eligErr == nil && !eligible {
			legacyPreMigration = true
		}
	}

	if snapshotErr == nil {
		if err := statuscore.Report(call, snapshot); err != nil {
			errf("model-gateway: %v", err)
			failed = true
		}
		if !snapshot.Codex.Ready && (!legacyPreMigration || snapshot.Codex.State != "serving-version-mismatch") {
			failed = true
		}
	}

	servingVersion := "unavailable"
	if checks != nil && checks.ServingVersion != nil && *checks.ServingVersion != "" {
		servingVersion = *checks.ServingVersion
	}
	logf("serving shim version: %s", servingVersion)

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
	if checks != nil && checks.ShimRunning && !checks.ServingVersionMatches {
		logf("model-gateway: VERSION MISMATCH: CLI %s, serving shim %s. Run %q ensure to replace the stale supervisor.", buildVer, servingVersion, stableCmd)
	}

	reportCatalogAndDiscoveryCache(logf, resolver, stateDir, defs, defaultURL, shimRows, shimErr, policyResolver)
	if reportPins(logf, errf, store, pinInputs) {
		failed = true
	}
	if reportLiveShimModelPolicy(logf, errf, call, lookup, stateDir, pinInputs, policyResolver, modelInputs.Windows, shimIDs, shimErr, legacyPreMigration) {
		failed = true
	}
	if reportWiringAndLegacy(logf, errf, resolver, store, lookup, docs, defs, defaultURL) {
		failed = true
	}
	if failed {
		return 1
	}
	return 0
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
