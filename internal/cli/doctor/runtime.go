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

package doctor

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/grok"
	"github.com/zchee/claude-code-model-gateway/internal/install"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/localprov"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

const (
	maxCommandOutput        = 1 << 20
	maxHTTPBody             = 4 << 20
	maxSessionWindow        = 1 << 53
	clientExtendedWindow    = 1000000
	clientUnknownWindow     = 200000
	grokVersionFallback     = "1.0.60"
	quietStartupWaitSeconds = 12
)

var (
	minVerifiedExecHookVersion = [3]float64{2, 1, 139}
	grokVersionPattern         = regexp.MustCompile(`^\d+\.\d+\.\d+`)
	evidenceDatePattern        = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}\b`)
	checkTransport             = &http.Transport{
		Proxy:              nil,
		DialContext:        (&net.Dialer{}).DialContext,
		DisableKeepAlives:  true,
		DisableCompression: true,
	}
)

type cappedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	rem := c.limit - c.buf.Len()
	if rem > 0 {
		if len(p) <= rem {
			_, _ = c.buf.Write(p)
		} else {
			_, _ = c.buf.Write(p[:rem])
		}
	}
	return len(p), nil
}

func cloneEnviron(call cmdctx.Call) []string {
	if call.Environ == nil {
		return []string{}
	}
	env := call.Environ()
	if env == nil {
		return []string{}
	}
	return slices.Clone(env)
}

// resolveExecutable finds name in PATH from environ without consulting process env.
func resolveExecutable(name string, environ []string) string {
	if name == "" {
		return ""
	}
	if strings.ContainsRune(name, '/') || (runtime.GOOS == "windows" && strings.ContainsRune(name, '\\')) {
		return name
	}
	var pathVar string
	for _, kv := range environ {
		if v, ok := strings.CutPrefix(kv, "PATH="); ok {
			pathVar = v
		} else if runtime.GOOS == "windows" && len(kv) > 5 && strings.EqualFold(kv[:5], "PATH=") {
			pathVar = kv[5:]
		}
	}
	for dir := range strings.SplitSeq(pathVar, string(os.PathListSeparator)) {
		if !filepath.IsAbs(dir) {
			continue
		}
		candidate := filepath.Join(dir, name)
		info, err := os.Stat(candidate)
		if err == nil && info.Mode().IsRegular() && (runtime.GOOS == "windows" || info.Mode().Perm()&0o111 != 0) {
			return candidate
		}
	}
	return ""
}

func runSubprocess(ctx context.Context, timeout time.Duration, binary string, args, environ []string) (stdout, stderr string, exitCode int, err error) {
	if binary == "" {
		return "", "", -1, errors.New("missing binary")
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(runCtx, binary, args...)
	cmd.Env = environ
	cmd.WaitDelay = time.Second
	var outBuf, errBuf cappedBuffer
	outBuf.limit = maxCommandOutput
	errBuf.limit = maxCommandOutput
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	runErr := cmd.Run()
	exitCode = 0
	if runErr != nil {
		if ee, ok := errors.AsType[*exec.ExitError](runErr); ok {
			exitCode = ee.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return outBuf.buf.String(), errBuf.buf.String(), exitCode, runErr
}

func installedClaudeIsOld(ctx context.Context, lookup config.LookupEnv, environ []string) bool {
	bin := resolveExecutable(config.ClaudeBin.Get(lookup), environ)
	if bin == "" {
		return false
	}
	stdout, _, _, err := runSubprocess(ctx, 5*time.Second, bin, []string{"--version"}, environ)
	if err != nil {
		return false
	}
	parsed, ok := install.ParseVersion(config.JSTrim(stdout))
	if !ok {
		return false
	}
	return install.Older(parsed, minVerifiedExecHookVersion)
}

func proxyBinaryPath(stateDir string) string {
	if stateDir == "" {
		return ""
	}
	name := "claude-code-proxy"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return filepath.Join(stateDir, "bin", name)
}

func readProxyVersion(ctx context.Context, proxyBin string, environ []string) string {
	stdout, stderr, _, _ := runSubprocess(ctx, 10*time.Second, proxyBin, []string{"--version"}, environ)
	if out := config.JSTrim(stdout); out != "" {
		return out
	}
	return config.JSTrim(stderr)
}

func reportGrokAuth(logf func(string, ...any), resolver paths.Resolver) {
	grokHome, err := resolver.GrokHome()
	if err != nil {
		logf("grok auth: %s", grok.ErrAuthMissing.Error())
		return
	}
	if err := grok.CheckAuth(filepath.Join(grokHome, "auth.json")); err != nil {
		logf("grok auth: %s", err.Error())
		return
	}
	ver := grokVersionFallback
	if _, doc, ok := readWireJSON(filepath.Join(grokHome, "version.json"), maxStateBytes); ok {
		for _, k := range [...]string{"version", "client_version"} {
			if v, ok := wireMember(doc, k); ok {
				if s, ok := wireString(v); ok && grokVersionPattern.MatchString(s) {
					ver = s
					break
				}
			}
		}
	}
	logf("grok auth: present (%s)", ver)
}

type rawModelRow struct {
	ID              string `json:"id"`
	DisplayName     string `json:"display_name"`
	MaxInputTokens  *int64 `json:"max_input_tokens"`
	maxInputNumeric bool
}

// fetchModelsEndpoint reads one /v1/models listing. A redirect is never followed: its answer is a listing that is not
// available, never evidence of where the listing came from.
func fetchModelsEndpoint(ctx context.Context, endpoint string, timeout time.Duration) (rows []rawModelRow, ids []string, rawData jsontext.Value, err error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	client := &http.Client{Transport: checkTransport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, http.NoBody)
	if err != nil {
		return nil, nil, nil, err
	}
	req.Header.Set("User-Agent", "model-gateway")
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxHTTPBody+1))
	return parseModelsAnswer(resp.StatusCode, body, err)
}

// parseModelsAnswer projects one completed /v1/models exchange, its status, the body bytes read (at most maxHTTPBody
// plus one) and the error that ended the read, onto a listing. It reads nothing itself, so an answer that another read
// already took is used as it is.
func parseModelsAnswer(status int, body []byte, err error) (rows []rawModelRow, ids []string, rawData jsontext.Value, _ error) {
	if err != nil {
		return nil, nil, nil, err
	}
	if len(body) > maxHTTPBody {
		return nil, nil, nil, errors.New("response too large")
	}
	if status != http.StatusOK {
		return nil, nil, nil, fmt.Errorf("HTTP %d", status)
	}
	var payload struct {
		Data jsontext.Value `json:"data"`
	}
	if err := json.Unmarshal(body, &payload, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)); err != nil {
		return nil, nil, nil, err
	}
	var entries []jsontext.Value
	if err := json.Unmarshal(payload.Data, &entries, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)); err != nil {
		return nil, nil, nil, err
	}
	for _, entry := range entries {
		var item struct {
			ID             jsontext.Value `json:"id"`
			DisplayName    jsontext.Value `json:"display_name"`
			MaxInputTokens jsontext.Value `json:"max_input_tokens"`
		}
		if err := json.Unmarshal(entry, &item, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)); err != nil {
			continue
		}
		var id string
		if item.ID.Kind() != '"' || json.Unmarshal(item.ID, &id) != nil {
			continue
		}
		ids = append(ids, id)
		row := rawModelRow{ID: id}
		if item.DisplayName.Kind() == '"' {
			_ = json.Unmarshal(item.DisplayName, &row.DisplayName)
		}
		if len(item.MaxInputTokens) > 0 && item.MaxInputTokens.Kind() == '0' {
			var n float64
			if json.Unmarshal(item.MaxInputTokens, &n) == nil && !math.IsNaN(n) && !math.IsInf(n, 0) && n == math.Trunc(n) {
				v := int64(n)
				row.MaxInputTokens = &v
				row.maxInputNumeric = true
			}
		}
		rows = append(rows, row)
	}
	return rows, ids, payload.Data, nil
}

func portString(value float64, fallback string) string {
	if math.IsNaN(value) || value < 0 || value > 65535 || value != math.Trunc(value) {
		return fallback
	}
	return strconv.FormatInt(int64(value), 10)
}

func probeProvidersAndPolicyInputs(
	ctx context.Context,
	resolver paths.Resolver,
	lookup config.LookupEnv,
	environ []string,
	proxyBin string,
	proxyBinaryOK bool,
	routes []proxymodels.Route,
	routesOK bool,
) (policy.ResolverInputs, map[string]string, *localprov.LlamaState, *localprov.StudioState) {
	proxyCfgDir, _ := resolver.ProxyConfigDir()
	windows, _ := policy.ReadWindows(filepath.Join(cleanAbsOrEmpty(resolver.StateDir), "context-window.json"), lookup)

	var llamaState *localprov.LlamaState
	var studioState *localprov.StudioState
	authStates := map[string]string{}

	if proxyBinaryOK && routesOK {
		var providers []string
		for _, r := range routes {
			if r.Provider != "" && r.Provider != "codex" && !slices.Contains(providers, r.Provider) {
				providers = append(providers, r.Provider)
			}
		}
		authRunner := func(runCtx context.Context, binary string, args []string) (int, error) {
			_, _, code, err := runSubprocess(runCtx, 15*time.Second, binary, args, environ)
			if err != nil && code < 0 {
				return -1, err
			}
			return code, nil
		}
		for _, p := range providers {
			if p == "local" && llamaState == nil {
				st := localprov.ProbeLlama(ctx, lookup, localprov.ProbeOptions{})
				llamaState = &st
			}
			if p == "lmstudio" && studioState == nil {
				st := localprov.ProbeStudio(ctx, lookup, proxyCfgDir, localprov.ProbeOptions{})
				studioState = &st
			}
			authStates[p] = readiness.ProviderAuthState(ctx, p, readiness.ProviderAuthOptions{
				Lookup:      lookup,
				ConfigDir:   proxyCfgDir,
				ProxyBinary: proxyBin,
				RunStatus:   authRunner,
				LlamaState:  llamaState,
				StudioState: studioState,
			})
		}
	}

	var localPort uint16
	var localWindow int64
	if llamaState != nil {
		localPort = llamaState.Port
		localWindow = llamaState.ContextWindow
	}
	var studioURL string
	var studioWindows map[string]int64
	if studioState != nil {
		studioURL = studioState.BaseURL
		studioWindows = studioState.Windows()
	}

	modelInputs := policy.ResolverInputs{
		Routes:          proxymodels.NewTable(routes),
		Windows:         windows,
		LocalPort:       int(localPort),
		LocalWindow:     localWindow,
		LMStudioURL:     studioURL,
		LMStudioWindows: studioWindows,
	}
	return modelInputs, authStates, llamaState, studioState
}

func cleanAbsOrEmpty(fn func() (string, error)) string {
	p, err := fn()
	if err != nil || !filepath.IsAbs(p) {
		return ""
	}
	return filepath.Clean(p)
}

func reportProxyProviders(
	logf func(string, ...any),
	lookup config.LookupEnv,
	resolver paths.Resolver,
	proxyBin string,
	stableCmd string,
	routes []proxymodels.Route,
	authStates map[string]string,
	llamaState *localprov.LlamaState,
	studioState *localprov.StudioState,
	shimRows []rawModelRow,
	policyResolver policy.Resolver,
	node bool,
) {
	proxyCfgDir, _ := resolver.ProxyConfigDir()
	msgOpts := readiness.ProviderMessageOptions{
		Lookup:      lookup,
		ConfigDir:   proxyCfgDir,
		ProxyBinary: proxyBin,
		CommandPath: stableCmd,
		LlamaState:  llamaState,
		StudioState: studioState,
	}
	var seen []string
	for _, r := range routes {
		p := r.Provider
		if p == "" || p == "codex" || slices.Contains(seen, p) {
			continue
		}
		seen = append(seen, p)
		subject := "auth"
		if p == "local" || p == "lmstudio" {
			subject = "server"
		}
		description := readiness.DescribeProviderAuth(p, authStates[p], msgOpts)
		if node {
			description = withoutGoCommands(description, stableCmd)
		}
		logf("proxy %s %s: %s", p, subject, description)
		if p == "local" {
			if mismatch := localWindowMismatch(shimRows, llamaState, policyResolver, lookup); mismatch != "" {
				logf("proxy local window: %s", mismatch)
			}
		}
	}
}

// withoutGoCommands replaces, in a provider description, the stable Go binary's restart and setup sentences with the
// offline migration runbook: on this install's Node gateway the provider's own sign-in and server help stays, but no
// line tells the operator to change the Go installation or to restart a gateway that is not the one serving.
func withoutGoCommands(description, stableCmd string) string {
	command := "`\"" + stableCmd + "\""
	restart := "restart the gateway: " + command + " stop`, then " + command + " start`."
	return strings.NewReplacer(
		", then "+restart, ". "+runbook,
		" Then "+restart, " "+runbook,
		"Run "+command+" setup`.", runbook,
	).Replace(description)
}

func localWindowMismatch(shimRows []rawModelRow, state *localprov.LlamaState, policyResolver policy.Resolver, lookup config.LookupEnv) string {
	for _, r := range shimRows {
		if !strings.HasPrefix(r.ID, "claude-local/gguf") || !r.maxInputNumeric || r.MaxInputTokens == nil {
			continue
		}
		here := policyResolver.AdvertisedWindow("claude-local/gguf")
		if *r.MaxInputTokens == here {
			return ""
		}
		measured := "no window"
		if state != nil && state.ContextWindow > 0 {
			measured = strconv.FormatInt(state.ContextWindow, 10) + " tokens"
		}
		portText := "unset or not a port"
		if lp := config.LlamaServerPort.Get(lookup); lp.Port != 0 {
			portText = strconv.Itoa(int(lp.Port))
		}
		return fmt.Sprintf("MISMATCH: the running gateway advertises %d tokens but this process measured %s; CCP_LLAMA_PORT is %s here, so it likely differs from the gateway's environment. Run doctor where the gateway starts, or set the same CCP_LLAMA_PORT in both.", *r.MaxInputTokens, measured, portText)
	}
	return ""
}

func reportLifecycleEvidence(logf func(string, ...any), stateDir string) {
	logPath := filepath.Join(stateDir, "logs", "lifecycle.jsonl")
	if stateDir == "" {
		logPath = filepath.Join("logs", "lifecycle.jsonl")
	}
	logf("lifecycle evidence: %s", logPath)

	records := lifecycle.Files{StateDir: stateDir}.Records()
	var lastExit jsonx.WireValue
	var hasExit bool
	var lastCutShort jsonx.WireValue
	var hasCutShort bool
	for _, raw := range records {
		v, err := jsonx.DecodeWire(raw)
		if err != nil {
			continue
		}
		ev, ok := wireMember(v, "event")
		if !ok {
			continue
		}
		evStr, ok := wireString(ev)
		if !ok {
			continue
		}
		switch evStr {
		case "supervisor-exit", "worker-exit", "proxy-exit":
			lastExit = v
			hasExit = true
		case "ensure-hook-wait-cut-short":
			lastCutShort = v
			hasCutShort = true
		}
	}
	if hasExit {
		target := lastExit
		if child, ok := wireMember(lastExit, "child"); ok && child.Kind == '{' {
			target = child
		}
		comp := wireDisplayValue(target, "component")
		pid := wireDisplayValue(target, "pid")
		exitCode := "unavailable"
		if ec, ok := wireMember(lastExit, "exitCode"); ok {
			exitCode = wireScalarText(ec)
		}
		signal := "none"
		if sig, ok := wireMember(lastExit, "signal"); ok {
			if s := wireScalarText(sig); s != "" && s != "null" {
				signal = s
			}
		}
		logf("lifecycle exit evidence: observed %s PID %s; exit code %s; signal %s", comp, pid, exitCode, signal)
	} else {
		logf("lifecycle exit evidence: no observed exit record. A force-killed supervisor or OS termination may leave no final record.")
	}
	if hasCutShort {
		at := wireDisplayValue(lastCutShort, "at")
		logf("lifecycle startup evidence: SessionStart started the supervisor and stopped waiting after %ds; it kept starting in the background (%s).", quietStartupWaitSeconds, at)
	}
}

func wireDisplayValue(obj jsonx.WireValue, key string) string {
	v, ok := wireMember(obj, key)
	if !ok {
		return ""
	}
	return wireScalarText(v)
}

func wireScalarText(v jsonx.WireValue) string {
	switch v.Kind {
	case '"':
		return string(utf16.Decode(v.Text))
	case '0':
		return string(jsontext.AppendFloat(nil, v.Number, 64))
	case 't':
		return "true"
	case 'f':
		return "false"
	case 'n':
		return "null"
	default:
		return ""
	}
}

func reportCatalogAndDiscoveryCache(
	logf func(string, ...any),
	resolver paths.Resolver,
	stateDir string,
	defs []baseURLDef,
	defaultURL string,
	shimRows []rawModelRow,
	shimErr error,
	policyResolver policy.Resolver,
	node bool,
) {
	catalogPath := filepath.Join(stateDir, "catalog.json")
	if _, doc, ok := readWireJSON(catalogPath, maxStateBytes); ok {
		if modelsVal, ok := wireMember(doc, "models"); ok && modelsVal.Kind == '[' {
			writtenBy := "unknown"
			if wb, ok := wireMember(doc, "writtenBy"); ok {
				if s, ok := wireString(wb); ok && s != "" {
					writtenBy = s
				}
			}
			logf("catalog: %d models at %s (writtenBy: %s)", len(modelsVal.Elements), catalogPath, writtenBy)
		} else {
			logf("catalog: not written yet")
		}
	} else {
		logf("catalog: not written yet")
	}

	cachePath, err := resolver.DiscoveryCachePath()
	if err != nil {
		cachePath = "gateway-models.json"
	}
	type discoveryEntry struct {
		id          string
		displayName string
		hasDisplay  bool
	}
	toDiscovery := func(rows []rawModelRow) []discoveryEntry {
		out := make([]discoveryEntry, 0, len(rows))
		for _, r := range rows {
			lower := strings.ToLower(r.ID)
			if !strings.Contains(lower, "claude") && !strings.Contains(lower, "anthropic") {
				continue
			}
			out = append(out, discoveryEntry{
				id:          policyResolver.ClientID(r.ID),
				displayName: r.DisplayName,
				hasDisplay:  r.DisplayName != "",
			})
		}
		return out
	}

	var hasCache bool
	var cacheFetchedAt float64
	var cacheBaseURL string
	var cachedModels []discoveryEntry
	if _, doc, ok := readWireJSON(cachePath, maxStateBytes); ok && doc.Kind == '{' {
		hasCache = true
		cacheFetchedAt = math.NaN()
		if fa, ok := wireMember(doc, "fetchedAt"); ok && fa.Kind == '0' {
			cacheFetchedAt = fa.Number
		}
		if bu, ok := wireMember(doc, "baseUrl"); ok {
			if s, ok := wireString(bu); ok {
				cacheBaseURL = s
			}
		}
		if models, ok := wireMember(doc, "models"); ok && models.Kind == '[' {
			for _, el := range models.Elements {
				idVal, _ := wireMember(el, "id")
				idStr, _ := wireString(idVal)
				dnVal, hasDN := wireMember(el, "display_name")
				dnStr, dnIsStr := wireString(dnVal)
				lower := strings.ToLower(idStr)
				if idVal.Kind != '"' || (!strings.Contains(lower, "claude") && !strings.Contains(lower, "anthropic")) {
					continue
				}
				cachedModels = append(cachedModels, discoveryEntry{
					id:          idStr,
					displayName: dnStr,
					hasDisplay:  hasDN && dnIsStr,
				})
			}
		}
	}

	expectedBaseURL := ""
	if len(defs) > 0 {
		switch defs[0].value {
		case legacyBaseURL:
			expectedBaseURL = legacyBaseURL
		case defaultURL:
			expectedBaseURL = defaultURL
		}
	}

	state := "live list unavailable"
	if shimErr == nil {
		liveDiscovery := toDiscovery(shimRows)
		same := hasCache && expectedBaseURL != "" && cacheBaseURL == expectedBaseURL && len(cachedModels) == len(liveDiscovery)
		if same {
			for i := range cachedModels {
				if cachedModels[i] != liveDiscovery[i] {
					same = false
					break
				}
			}
		}
		if same {
			state = "matches live list"
		} else {
			state = "stale"
		}
	}

	summary := "not written, 0 models"
	if hasCache {
		age := "unknown age"
		if !math.IsNaN(cacheFetchedAt) && !math.IsInf(cacheFetchedAt, 0) {
			secs := max(0, math.Floor((float64(time.Now().UnixMilli())-cacheFetchedAt)/1000))
			age = strconv.FormatInt(int64(secs), 10) + "s old"
		}
		summary = fmt.Sprintf("%s, %d models", age, len(cachedModels))
	}
	logf("discovery cache: %s; %s; %s", cachePath, summary, state)
	switch {
	case state != "stale" || expectedBaseURL == legacyBaseURL:
	case node:
		logf("discovery cache: Claude Code cannot refresh this cache under OAuth login%s", runbookRemedy)
	default:
		logf("discovery cache: Claude Code cannot refresh this cache under OAuth login; run ensure or restart after the gateway updates it.")
	}
}

// reportPins reports the effective pins and the registered projects' pin disagreements, and whether a disagreement or
// an unusable pin inventory fails. The inventory is read strictly and without rewriting the registry: a registry that
// cannot be read is reported with its path and cause, never taken for an empty one.
func reportPins(logf, errf func(string, ...any), store wiring.Store, in pins.Inputs, registry string, node bool) bool {
	effective := in.Effective()
	for _, alias := range [...]string{"opus", "sonnet", "fable"} {
		pin := effective[alias]
		newest := cmp.Or(pin.Newest, "unavailable")
		logf("Claude %s pin: %s (%s); newest catalog: %s", alias, pin.Value, pinProvenance(pin), newest)
		if sign, ok := pins.Compare(pin.Newest, pin.Value); pin.Source == "override" && ok && sign == 1 {
			if node {
				// The notice stays a fact: the pin command writes through the Go gateway.
				logf("%s pinned by override to %s; catalog has %s", alias, pin.Value, pin.Newest)
			} else {
				logf("%s pinned by override to %s; catalog has %s; pin --%s default follows the catalog", alias, pin.Value, pin.Newest, alias)
			}
		}
	}
	disagreements, pruned, err := store.StrictPinDisagreements()
	for _, p := range pruned {
		logf("pruned registered project %s: %s", p.Project, p.Reason)
	}
	if err != nil {
		cause := err
		if pe, ok := errors.AsType[*fs.PathError](err); ok && pe.Err != nil {
			registry, cause = pe.Path, pe.Err
		}
		errf("model-gateway: ERROR: cannot read registered project pin inventory in %s: %s.", strconv.Quote(registry), strconv.Quote(cmp.Or(cause.Error(), "unknown error")))
		return true
	}
	for _, d := range disagreements {
		stale := "missing"
		if d.Present {
			stale = formatDisagreementValue(d.Stale)
		}
		errf("model-gateway: ERROR: registered project pin disagrees in %s: %s=%s (expected %s).", d.File, d.Key, stale, d.Expected)
	}
	return len(disagreements) > 0
}

func pinProvenance(pin pins.Pin) string {
	switch {
	case pin.Source == "override":
		return "overridden; without it " + pin.Default
	case pin.Source == "catalog":
		return "catalog default"
	case pin.Source == "detected":
		return "detected for this CLI"
	case pin.Detected != "":
		return "shipped default; this CLI resolves " + pin.Detected + ", which it replaces"
	default:
		return "shipped fallback, not detected for this CLI"
	}
}

func formatDisagreementValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case float64:
		return string(jsontext.AppendFloat(nil, x, 64))
	default:
		return fmt.Sprint(x)
	}
}

type policyRow struct {
	backend            string
	backendID          string
	pickerID           string
	backendWindow      string
	advertisedWindow   string
	clientWindow       int64
	clientCompactPoint string
	sentry             string
	sentryTrigger      string
	evidenceDate       string
}

func reportLiveShimModelPolicy(
	logf func(string, ...any),
	errf func(string, ...any),
	call cmdctx.Call,
	lookup config.LookupEnv,
	stateDir string,
	pinInputs pins.Inputs,
	policyResolver policy.Resolver,
	windows policy.Windows,
	shimIDs []string,
	shimErr error,
	legacy legacyView,
) bool {
	if shimErr != nil {
		logf("live shim model ids: unavailable (%s)", shimErr.Error())
		reportModelWindowPolicy(logf, call, lookup, stateDir, pinInputs, policyResolver, windows, nil)
		return false
	}
	rows := reportModelWindowPolicy(logf, call, lookup, stateDir, pinInputs, policyResolver, windows, shimIDs)
	if legacy.waived {
		logf("live shim model ids: not applicable to legacy-node")
		return false
	}
	expectedSet := map[string]bool{}
	var expectedOrder []string
	for _, r := range rows {
		if r.backend != "anthropic" && !expectedSet[r.pickerID] {
			expectedSet[r.pickerID] = true
			expectedOrder = append(expectedOrder, r.pickerID)
		}
	}
	liveSet := map[string]bool{}
	var liveOrder []string
	for _, id := range shimIDs {
		if !liveSet[id] {
			liveSet[id] = true
			liveOrder = append(liveOrder, id)
		}
	}
	var missing, extra []string
	for _, id := range expectedOrder {
		if !liveSet[id] {
			missing = append(missing, id)
		}
	}
	for _, id := range liveOrder {
		if !expectedSet[id] {
			extra = append(extra, id)
		}
	}
	if len(missing) == 0 && len(extra) == 0 {
		logf("live shim model ids: PASS (match the installed policy)")
		return false
	}
	missingCSV, extraCSV := cmp.Or(strings.Join(missing, ", "), "none"), cmp.Or(strings.Join(extra, ", "), "none")
	if legacy.node {
		errf("model-gateway: FAIL: live shim model ids differ from policy; missing: %s; extra: %s%s", strconv.Quote(missingCSV), strconv.Quote(extraCSV), runbookRemedy)
		return true
	}
	errf("model-gateway: FAIL: live shim model ids differ from policy; missing: %s; extra: %s. Restart the shim through the normal ensure/setup path, then restart Claude Code sessions so the picker re-discovers.", missingCSV, extraCSV)
	return true
}

func reportModelWindowPolicy(
	logf func(string, ...any),
	call cmdctx.Call,
	lookup config.LookupEnv,
	_ string,
	pinInputs pins.Inputs,
	policyResolver policy.Resolver,
	windows policy.Windows,
	liveIDs []string,
) []policyRow {
	auto := doctorSessionWindow(call)
	if auto != nil {
		logf("model window policy: auto-compact cap %d (%s)", auto.Window, auto.Source)
	} else {
		logf("model window policy: no auto-compact cap configured")
	}
	logf("backend id | picker/client id | backend window | advertised window | client window | client compact point | sentry | effective trigger | evidence date")

	rows := buildPolicyRows(lookup, pinInputs, policyResolver, windows, liveIDs)
	for _, r := range rows {
		logf("%s | %s | %s | %s | %d | %s | %s | %s | %s",
			r.backendID, r.pickerID, r.backendWindow, r.advertisedWindow,
			r.clientWindow, r.clientCompactPoint, r.sentry, r.sentryTrigger, r.evidenceDate)
	}
	return rows
}

func buildPolicyRows(lookup config.LookupEnv, pinInputs pins.Inputs, policyResolver policy.Resolver, windows policy.Windows, liveIDs []string) []policyRow {
	var gatewayIDs []string
	if len(liveIDs) > 0 {
		seen := map[string]bool{}
		for _, id := range liveIDs {
			if seen[id] {
				continue
			}
			if m := policyResolver.Resolve(id); m != nil && m.Backend != "anthropic" {
				seen[id] = true
				gatewayIDs = append(gatewayIDs, id)
			}
		}
	} else {
		for _, m := range policy.Rows() {
			if m.BackendID != "default" && m.Backend != "anthropic" && m.Transport != "proxy" {
				gatewayIDs = append(gatewayIDs, m.BackendID)
			}
		}
	}

	effective := pinInputs.Effective()
	var nativeIDs []string
	nativeSeen := map[string]bool{}
	for _, id := range [...]string{effective["opus"].Value, effective["sonnet"].Value, effective["fable"].Value, "claude-haiku-4-5"} {
		if id != "" && !nativeSeen[id] {
			nativeSeen[id] = true
			nativeIDs = append(nativeIDs, id)
		}
	}

	compactTrigger := config.CompactTrigger.Get(lookup)
	makeRow := func(id, pickerID string) (policyRow, bool) {
		m := policyResolver.Resolve(id)
		if m == nil {
			return policyRow{}, false
		}
		backendID := m.BackendID
		if m.Backend == "anthropic" {
			backendID = strings.TrimSuffix(id, "[1m]")
		}
		backendWindow := "unmeasured"
		if m.BackendWindow > 0 {
			backendWindow = strconv.FormatInt(m.BackendWindow, 10)
		} else if m.Backend == "anthropic" {
			backendWindow = "upstream-managed"
		}
		advertisedWindow := "upstream-managed"
		if aw := policyResolver.AdvertisedWindow(id); aw > 0 {
			advertisedWindow = strconv.FormatInt(aw, 10)
		}
		clientWindow := int64(clientUnknownWindow)
		if strings.HasSuffix(pickerID, "[1m]") {
			clientWindow = clientExtendedWindow
		}
		sentryTrigger := "none"
		if sp, err := policy.EffectiveSentry(m, compactTrigger, windows.Cap(m.Backend), windows[m.Backend].CompactAt); err == nil && sp != nil {
			sentryTrigger = fmt.Sprintf("%s (%s)", strconv.FormatInt(int64(sp.CompactTrigger), 10), sp.Source)
		}
		return policyRow{
			backend:            m.Backend,
			backendID:          backendID,
			pickerID:           pickerID,
			backendWindow:      backendWindow,
			advertisedWindow:   advertisedWindow,
			clientWindow:       clientWindow,
			clientCompactPoint: "unverified (native engine headroom)",
			sentry:             m.Sentry,
			sentryTrigger:      sentryTrigger,
			evidenceDate:       formatEvidenceDate(m.Measurement),
		}, true
	}

	out := make([]policyRow, 0, len(gatewayIDs)+len(nativeIDs))
	for _, id := range gatewayIDs {
		if row, ok := makeRow(id, policyResolver.ClientID(id)); ok {
			out = append(out, row)
		}
	}
	for _, id := range nativeIDs {
		if row, ok := makeRow(id, id); ok {
			out = append(out, row)
		}
	}
	return out
}

func formatEvidenceDate(measurement string) string {
	if match := evidenceDatePattern.FindString(measurement); match != "" {
		return match
	}
	if strings.HasSuffix(measurement, "read live") {
		return "live"
	}
	if strings.HasPrefix(measurement, "unmeasured") {
		return "unmeasured"
	}
	return "upstream-managed"
}

func doctorSessionWindow(call cmdctx.Call) *policy.AutoCompact {
	if n := config.ClaudeAutoCompactWindow.Get(call.Lookup); n != nil {
		return &policy.AutoCompact{Window: int64(min(*n, maxSessionWindow)), Source: "CLAUDE_CODE_AUTO_COMPACT_WINDOW"}
	}
	var files []struct{ source, path string }
	if call.Cwd != nil {
		if dir, err := call.Cwd(); err == nil && filepath.IsAbs(dir) {
			clean := filepath.Clean(dir)
			files = append(files,
				struct{ source, path string }{"settings project-local", filepath.Join(clean, ".claude", "settings.local.json")},
				struct{ source, path string }{"settings project-shared", filepath.Join(clean, ".claude", "settings.json")},
			)
		}
	}
	if user, err := call.Paths.UserSettingsPath(); err == nil && filepath.IsAbs(user) {
		files = append(files, struct{ source, path string }{"settings user", filepath.Clean(user)})
	}
	for _, f := range files {
		_, doc, ok := readWireJSON(f.path, maxSettingsBytes)
		if !ok {
			continue
		}
		v, ok := wireMember(doc, "autoCompactWindow")
		if !ok {
			continue
		}
		if n := config.JSNumber(wireNumberInput(v)); n > 0 && n == math.Trunc(n) && !math.IsInf(n, 0) {
			return &policy.AutoCompact{Window: int64(min(n, maxSessionWindow)), Source: f.source}
		}
	}
	return nil
}

func wireNumberInput(v jsonx.WireValue) any {
	switch v.Kind {
	case 'n':
		return nil
	case 't':
		return true
	case 'f':
		return false
	case '0':
		return v.Number
	case '"':
		return string(utf16.Decode(v.Text))
	case '[':
		elements := make([]any, len(v.Elements))
		for i, e := range v.Elements {
			elements[i] = wireNumberInput(e)
		}
		return elements
	default:
		return map[string]any{}
	}
}
