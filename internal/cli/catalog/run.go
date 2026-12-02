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

// Package catalog implements the model-gateway catalog command and refresh pipeline.
package catalog

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/anthropiccatalog"
	gwcatalog "github.com/zchee/claude-code-model-gateway/internal/catalog"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/grok"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/localprov"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/upstreamstate"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
	"github.com/zchee/claude-code-model-gateway/internal/worker/modelcache"
)

const (
	shimRetryDelay  = 300 * time.Millisecond
	statusWaitDelay = 500 * time.Millisecond
	maxStatusOutput = 1 << 20
	maxSmallState   = 16 << 20
)

var errBadListingPort = errors.New("the shim listing port is not a TCP port")

var errStatusOutput = errors.New("model-gateway: auth status output exceeded its limit")

type shimHealth struct {
	CatalogSource string
	Info          readiness.HealthInfo
}

// Run prints the stored or refreshed catalog and returns the source command's exit status.
func Run(ctx context.Context, call cmdctx.Call, jsonOut, refresh bool) int {
	logOut := cmp.Or(call.Streams.Log, io.Discard)
	out := cmp.Or(call.Streams.Output, io.Discard)
	errOut := cmp.Or(call.Streams.Error, io.Discard)

	now := time.Now()
	stateDir, stateErr := call.Paths.StateDir()
	var catalogPath string
	if stateErr == nil {
		catalogPath = filepath.Join(stateDir, catalogFileName)
	}
	stored := readStoredCatalog(catalogPath, now)

	var refusal string
	if refresh || stored == nil || stored.stale {
		if err := requireShimHealth(ctx, call.Lookup); err != nil {
			refusal = err.Error()
		} else if refreshedRaw, err := Refresh(ctx, call); err != nil {
			refusal = err.Error()
		} else {
			wire, err := jsonx.DecodeWire(refreshedRaw)
			if err != nil {
				refusal = err.Error()
			} else {
				stored = &storedCatalog{wire: wire}
			}
		}
	}

	if stored == nil {
		reason := cmp.Or(refusal, "run setup or start first")
		_, _ = fmt.Fprintf(errOut, "model-gateway: no catalog available yet (%s)\n", reason)
		return 1
	}

	exitCode := 0
	if refusal != "" {
		updated := cmp.Or(stored.updatedAt, "an unknown time")
		_, _ = fmt.Fprintf(errOut, "model-gateway: catalog refresh did not write (%s); kept the stored catalog from %s\n", refusal, updated)
		if refresh {
			exitCode = 1
		}
	}

	formatted, err := formatCatalogBytes(stored.wire, jsonOut)
	if err != nil {
		_, _ = fmt.Fprintf(errOut, "model-gateway: %s\n", err)
		return 1
	}
	if jsonOut {
		_, _ = out.Write(formatted)
	} else {
		_, _ = logOut.Write(formatted)
	}
	return exitCode
}

// Refresh fetches live rows, updates discovery and persists the Sidequest document.
func Refresh(ctx context.Context, call cmdctx.Call) (jsontext.Value, error) {
	logOut := cmp.Or(call.Streams.Log, io.Discard)

	listingAddr, err := loopbackAddress(config.WorkerPort(call.Lookup), errBadListingPort)
	if err != nil {
		return nil, err
	}
	stateDir, err := call.Paths.StateDir()
	if err != nil {
		return nil, err
	}
	proxyConfigDir, _ := call.Paths.ProxyConfigDir()

	modelInputs, llamaState, studioState, err := loadProxyRouteInputs(ctx, call.Lookup, stateDir, proxyConfigDir)
	if err != nil {
		return nil, err
	}

	shimRows, rowCount, err := fetchShimModels(ctx, listingAddr)
	if err != nil {
		return nil, err
	}
	health := fetchShimHealth(ctx, listingAddr)

	resolver := policy.NewResolver(modelInputs)
	if err := syncDiscovery(call, stateDir, resolver, shimRows, health.CatalogSource, logOut); err != nil {
		return nil, err
	}

	ids, err := gwcatalog.ParseIDs(shimRows)
	if err != nil {
		return nil, err
	}
	if !hasGatewayCandidate(ids, resolver) {
		return nil, fmt.Errorf("shim advertised %d model(s), none of them a gateway id", rowCount)
	}

	built, err := buildCatalogDocument(ctx, call, catalogBuildConfig{
		stateDir:       stateDir,
		proxyConfigDir: proxyConfigDir,
		ids:            ids,
		modelInputs:    modelInputs,
		llamaState:     llamaState,
		studioState:    studioState,
		health:         health.Info,
	})
	if err != nil {
		return nil, err
	}
	if len(built.Models) == 0 {
		return nil, fmt.Errorf("shim advertised %d model(s), none of them a gateway id", rowCount)
	}
	return publishCatalog(ctx, stateDir, built, logOut)
}

func requireShimHealth(ctx context.Context, lookup config.LookupEnv) error {
	addr, err := loopbackAddress(config.WorkerPort(lookup), errBadListingPort)
	if err != nil {
		return err
	}
	where := "/healthz on " + addr
	reply, err := fetchLoopback(ctx, addr, "/healthz", shimModelsTimeout)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) {
			return fmt.Errorf("shim is not answering %s (socket hang up)", where)
		}
		return fmt.Errorf("shim is not answering %s (%w)", where, err)
	}
	if reply.status != http.StatusOK {
		return fmt.Errorf("shim %s returned %d", where, reply.status)
	}
	return nil
}

func fetchShimModels(ctx context.Context, addr string) (jsontext.Value, int, error) {
	for attempt := range 2 {
		reply, err := fetchLoopback(ctx, addr, "/v1/models", shimModelsTimeout)
		if err != nil {
			return nil, 0, err
		}
		if reply.status != http.StatusOK {
			return nil, 0, fmt.Errorf("shim /v1/models returned %d", reply.status)
		}
		rows, count, err := parseStringIDModelRows(reply.body)
		if err != nil {
			return nil, 0, err
		}
		if count > 0 || attempt == 1 {
			return rows, count, nil
		}
		timer := time.NewTimer(shimRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, 0, ctx.Err()
		case <-timer.C:
		}
	}
	return jsontext.Value("[]"), 0, nil
}

func parseStringIDModelRows(body []byte) (jsontext.Value, int, error) {
	root, err := jsonx.DecodeWire(body)
	if err != nil {
		return nil, 0, err
	}
	if root.Kind != '{' {
		return nil, 0, errors.New("shim /v1/models response is not a JSON object")
	}
	data := wireField(root, "data")
	if data.Kind == 0 || data.Kind == 'n' {
		return jsontext.Value("[]"), 0, nil
	}
	if data.Kind != '[' {
		return nil, 0, errors.New("shim /v1/models data field is not an array")
	}
	filtered := make([]jsonx.WireValue, 0, len(data.Elements))
	for _, row := range data.Elements {
		if row.Kind != '{' {
			continue
		}
		if _, ok := wireString(wireField(row, "id")); ok {
			filtered = append(filtered, row)
		}
	}
	encoded, err := jsonx.EncodeWire(jsonx.WireValue{Kind: '[', Elements: filtered})
	if err != nil {
		return nil, 0, err
	}
	return jsontext.Value(encoded), len(filtered), nil
}

func fetchShimHealth(ctx context.Context, addr string) shimHealth {
	reply, err := fetchLoopback(ctx, addr, "/healthz", shimHealthTimeout)
	if err != nil {
		return shimHealth{}
	}
	wire, err := jsonx.DecodeWire(reply.body)
	if err != nil || wire.Kind != '{' {
		return shimHealth{}
	}
	var out shimHealth
	if src, ok := wireString(wireField(wire, "catalog")); ok {
		out.CatalogSource = src
	}
	out.Info.OK = wireField(wire, "ok").Kind == 't'
	out.Info.Version, _ = wireString(wireField(wire, "version"))
	out.Info.SupervisorVersion, _ = wireString(wireField(wire, "supervisorVersion"))
	return out
}

func loadProxyRouteInputs(ctx context.Context, lookup config.LookupEnv, stateDir, proxyConfigDir string) (policy.ResolverInputs, *localprov.LlamaState, *localprov.StudioState, error) {
	windows, err := policy.ReadWindows(filepath.Join(stateDir, "context-window.json"), lookup)
	if err != nil {
		windows = nil
	}
	inputs := policy.ResolverInputs{Windows: windows}
	routes := fetchProxyRoutes(ctx, lookup)
	if len(routes) == 0 {
		return inputs, nil, nil, nil
	}
	inputs.Routes = proxymodels.NewTable(routes)

	probeOpts := localprov.ProbeOptions{Client: boundedProbeClient(proxyModelsTimeout)}
	var llama *localprov.LlamaState
	var studio *localprov.StudioState
	var wg sync.WaitGroup
	if slices.ContainsFunc(routes, func(r proxymodels.Route) bool { return r.Provider == "local" }) {
		wg.Go(func() {
			s := localprov.ProbeLlama(ctx, lookup, probeOpts)
			llama = &s
		})
	}
	if slices.ContainsFunc(routes, func(r proxymodels.Route) bool { return r.Provider == "lmstudio" }) {
		wg.Go(func() {
			s := localprov.ProbeStudio(ctx, lookup, proxyConfigDir, probeOpts)
			studio = &s
		})
	}
	wg.Wait()

	if llama != nil {
		inputs.LocalWindow = llama.ContextWindow
		inputs.LocalPort = int(llama.Port)
	}
	if studio != nil {
		inputs.LMStudioURL = studio.BaseURL
		inputs.LMStudioWindows = studio.Windows()
	}
	return inputs, llama, studio, nil
}

func fetchProxyRoutes(ctx context.Context, lookup config.LookupEnv) []proxymodels.Route {
	addr, err := loopbackAddress(config.ProxyPort.Get(lookup), errors.New("invalid proxy port"))
	if err != nil {
		return nil
	}
	reply, err := fetchLoopback(ctx, addr, "/v1/models", proxyModelsTimeout)
	if err != nil || reply.status != http.StatusOK {
		return nil
	}
	wire, err := jsonx.DecodeWire(reply.body)
	if err != nil || wire.Kind != '{' {
		return nil
	}
	data := wireField(wire, "data")
	if data.Kind != '[' {
		return nil
	}
	encoded, err := jsonx.EncodeWire(data)
	if err != nil {
		return nil
	}
	return proxymodels.ParseListing(jsontext.Value(encoded))
}

func syncDiscovery(call cmdctx.Call, stateDir string, resolver policy.Resolver, shimRows jsontext.Value, catalogSource string, logOut io.Writer) error {
	if shadow, ok := call.Lookup("MODEL_GATEWAY_SHADOW"); ok && shadow == "1" {
		return nil
	}
	if note := standInCatalogNote(catalogSource); note != "" {
		_, _ = fmt.Fprintf(logOut, "discovery cache: kept; the shim is serving its %s\n", note)
		return nil
	}

	var cwd string
	if call.Cwd != nil {
		var err error
		cwd, err = call.Cwd()
		if err != nil {
			return err
		}
	}
	eff, err := wiring.Store{Paths: call.Paths, Project: cwd, Lookup: call.Lookup}.EffectiveBaseURL()
	if err != nil {
		return err
	}
	defaultBase := defaultGatewayBaseURL(call.Lookup)
	if eff.Winner == nil || defaultBase == "" || eff.Winner.Value != defaultBase {
		return nil
	}

	discoveryPath, err := call.Paths.DiscoveryCachePath()
	if err != nil {
		return err
	}
	globalConfigPath, _ := call.Paths.GlobalConfigPath()
	cached := readCachedAnthropicRows(filepath.Join(stateDir, "anthropic-models.json"))
	server := readGlobalServerRows(globalConfigPath)
	curPins := readCurrentPins(stateDir)
	combined := anthropiccatalog.WithPrevious(anthropiccatalog.WithCached(shimRows, cached, resolver), server, curPins)

	result, err := modelcache.WriteDiscoveryRows(discoveryPath, defaultBase, combined, resolver, time.Now().UnixMilli(), false)
	if err != nil {
		return err
	}
	switch result.State {
	case "wrote":
		_, _ = fmt.Fprintf(logOut, "discovery cache: wrote %d models\n", result.ModelCount)
	case "unchanged":
		_, _ = fmt.Fprintln(logOut, "discovery cache: unchanged")
	}
	return nil
}

func standInCatalogNote(source string) string {
	switch source {
	case "fallback":
		return "fallback catalog (proxy unreachable)"
	case "models.json":
		return "models.json catalog (proxy unreachable)"
	default:
		return ""
	}
}

func defaultGatewayBaseURL(lookup config.LookupEnv) string {
	addr, err := loopbackAddress(config.PublicPort.Get(lookup), errors.New("invalid public port"))
	if err != nil {
		return ""
	}
	return "http://" + addr
}

func readCachedAnthropicRows(path string) jsontext.Value {
	snap := anthropiccatalog.Read(path)
	if len(snap.Object) == 0 {
		return jsontext.Value("[]")
	}
	wire, err := jsonx.DecodeWire(snap.Object)
	if err != nil || wire.Kind != '{' {
		return jsontext.Value("[]")
	}
	data := wireField(wire, "data")
	if data.Kind != '[' {
		return jsontext.Value("[]")
	}
	encoded, err := jsonx.EncodeWire(data)
	if err != nil {
		return jsontext.Value("[]")
	}
	return jsontext.Value(encoded)
}

func readGlobalServerRows(path string) jsontext.Value {
	if path == "" {
		return jsontext.Value("[]")
	}
	data, err := readRegularBounded(path, maxSmallState)
	if err != nil {
		return jsontext.Value("[]")
	}
	wire, err := jsonx.DecodeWire(data)
	if err != nil || wire.Kind != '{' {
		return jsontext.Value("[]")
	}
	rows := wireField(wire, "additionalModelOptionsCache")
	if rows.Kind != '[' {
		return jsontext.Value("[]")
	}
	encoded, err := jsonx.EncodeWire(rows)
	if err != nil {
		return jsontext.Value("[]")
	}
	return jsontext.Value(encoded)
}

func readCurrentPins(stateDir string) map[string]string {
	in, err := pins.ReadInputs(stateDir)
	if err != nil {
		return nil
	}
	eff := in.Effective()
	out := make(map[string]string, len(eff))
	for alias, p := range eff {
		out[alias] = p.Value
	}
	return out
}

type catalogBuildConfig struct {
	stateDir       string
	proxyConfigDir string
	ids            []string
	modelInputs    policy.ResolverInputs
	llamaState     *localprov.LlamaState
	studioState    *localprov.StudioState
	health         readiness.HealthInfo
}

func hasGatewayCandidate(ids []string, resolver policy.Resolver) bool {
	for _, id := range ids {
		if !strings.HasPrefix(id, "claude-") || !utf8.ValidString(id) {
			continue
		}
		bare := strings.TrimSuffix(id, "[1m]")
		if bare == "claude-codex-auto" {
			continue
		}
		if strings.HasPrefix(bare, "claude-codex-gpt-") || strings.HasPrefix(id, "claude-grok-") {
			return true
		}
		if m := resolver.Resolve(bare); m != nil && m.Transport != "" && m.Transport != "anthropic" {
			return true
		}
	}
	return false
}

func buildCatalogDocument(ctx context.Context, call cmdctx.Call, cfg catalogBuildConfig) (gwcatalog.Catalog, error) {
	now := time.Now()
	var version string
	if call.Version != nil {
		version = call.Version()
	}
	version = cmp.Or(version, "0.0.0-dev")

	var commandPath string
	if call.Executable != nil {
		commandPath, _ = call.Executable()
	}
	proxyBin := installedProxyBinary(cfg.stateDir)
	proxyModelsURL := "http://127.0.0.1:" + strconv.Itoa(int(config.ProxyPort.Get(call.Lookup))) + "/v1/models"

	probe := readiness.ProxyAuthProbe{
		ProxyBinary:    proxyBin,
		ProxyModelsURL: proxyModelsURL,
		Client:         boundedProbeClient(proxyModelsTimeout),
		RunAuthStatus: func(ctx context.Context, binary string, args []string) ([]byte, []byte, error) {
			return runAuthStatus(ctx, call.Environ, binary, args)
		},
	}
	authRes := readiness.ProbeProxyAndAuth(ctx, probe)
	codexRes := readiness.HealthzCodexReadiness(&authRes, cfg.health, now, readiness.CodexReadinessOptions{
		InstalledVersion: version,
		CommandPath:      commandPath,
		LogsDir:          filepath.Join(cfg.stateDir, "logs"),
		UpstreamStore:    upstreamstate.Store{Dir: cfg.stateDir, Now: func() time.Time { return now }, CommandPath: commandPath},
	})

	grokHome, grokErr := call.Paths.GrokHome()
	fallback := gwcatalog.NewLiveReadinessSource(gwcatalog.LiveReadinessOptions{
		Lookup:      call.Lookup,
		ConfigDir:   cfg.proxyConfigDir,
		ProxyBinary: proxyBin,
		CommandPath: commandPath,
		RunStatus: func(ctx context.Context, binary string, args []string) (int, error) {
			return runStatusCode(ctx, call.Environ, binary, args)
		},
		ReadGrok: func(context.Context) gwcatalog.Readiness {
			if grokErr != nil {
				return gwcatalog.Readiness(grok.Readiness(nil))
			}
			return gwcatalog.Readiness(grok.Readiness(func() error { return grok.CheckAuth(filepath.Join(grokHome, "auth.json")) }))
		},
		LlamaState:  cfg.llamaState,
		StudioState: cfg.studioState,
	})

	var sharedChecks *gwcatalog.Checks
	if codexRes.Checks != nil {
		sharedChecks = &gwcatalog.Checks{
			ProxyBinary:           codexRes.Checks.ProxyBinary,
			ProxyModels:           codexRes.Checks.ProxyModels,
			ShimRunning:           codexRes.Checks.ShimRunning,
			ServingVersionMatches: codexRes.Checks.ServingVersionMatches,
		}
	}

	prep, err := gwcatalog.Prepare(cfg.ids, gwcatalog.Inputs{
		Codex:        &gwcatalog.Readiness{Ready: codexRes.Ready, State: codexRes.State, Message: codexRes.Message},
		SharedChecks: sharedChecks,
		Fallback:     fallback,
		UpdatedAt:    now,
		Version:      version,
	}, cfg.modelInputs, call.Lookup)
	if err != nil {
		return gwcatalog.Catalog{}, err
	}
	return prep.Build(ctx), nil
}

func installedProxyBinary(stateDir string) string {
	if stateDir == "" {
		return ""
	}
	name := "claude-code-proxy"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return filepath.Join(stateDir, "bin", name)
}

func runStatusCode(ctx context.Context, environ func() []string, binary string, args []string) (int, error) {
	cmd := exec.CommandContext(ctx, binary, args...)
	if environ != nil {
		cmd.Env = environ()
	}
	cmd.WaitDelay = statusWaitDelay
	err := cmd.Run()
	if err == nil {
		return 0, nil
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return exitErr.ExitCode(), nil
	}
	return 0, err
}

func runAuthStatus(ctx context.Context, environ func() []string, binary string, args []string) (stdout, stderr []byte, err error) {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	cmd := exec.CommandContext(ctx, binary, args...)
	if environ != nil {
		cmd.Env = environ()
	}
	out, errOut := &cappedOutput{overflow: stop}, &cappedOutput{overflow: stop}
	cmd.Stdout, cmd.Stderr = out, errOut
	cmd.WaitDelay = statusWaitDelay
	err = cmd.Run()
	if out.exceeded || errOut.exceeded {
		return nil, nil, errStatusOutput
	}
	return out.buf.Bytes(), errOut.buf.Bytes(), err
}

type cappedOutput struct {
	buf      bytes.Buffer
	overflow func()
	exceeded bool
}

func (c *cappedOutput) Write(p []byte) (int, error) {
	if c.exceeded || c.buf.Len()+len(p) > maxStatusOutput {
		if !c.exceeded {
			c.exceeded = true
			c.overflow()
		}
		return 0, errStatusOutput
	}
	return c.buf.Write(p)
}
