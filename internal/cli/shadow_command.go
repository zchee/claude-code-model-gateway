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

package cli

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"github.com/zchee/claude-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-model-gateway/internal/cli/serveworker"
	clishadow "github.com/zchee/claude-model-gateway/internal/cli/shadow"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/shadow"
)

const (
	shadowUsageLine        = "usage: model-gateway shadow (preflight | report)\n"
	maxShadowHealthzBytes  = 1 << 20
	shadowUnavailableError = "model-gateway: command unavailable in shadow mode.\n"
	shadowDisabledError    = "model-gateway: shadow mode is not enabled.\n"
	shadowWindowsError     = "model-gateway: shadow mode is not supported on Windows.\n"
	shadowServingError     = "model-gateway: shadow serving is not available in this version.\n"
)

// runShadowGate enforces shadow-mode command eligibility and dispatches shadow subcommands before ordinary root setup.
func runShadowGate(args []string, _ io.Reader, stdout, stderr io.Writer, p Process) (handled bool, status int) {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if !shadow.Enabled(p.Lookup) {
		if len(args) == 0 || args[0] != "shadow" {
			return false, 0
		}
		if len(args) == 2 && (args[1] == "preflight" || args[1] == "report") {
			_, _ = io.WriteString(stderr, shadowDisabledError)
			return true, 1
		}
		_, _ = io.WriteString(stderr, shadowUsageLine)
		return true, 2
	}
	if len(args) > 0 {
		switch args[0] {
		case "serve-shim", "serve-worker", "stop", "status", "doctor":
			_, _ = io.WriteString(stderr, shadowServingError)
			return true, 1
		}
	}
	if !shadow.Allowed(args) {
		_, _ = io.WriteString(stderr, shadowUnavailableError)
		return true, 1
	}
	if runtime.GOOS == "windows" {
		_, _ = io.WriteString(stderr, shadowWindowsError)
		return true, 1
	}
	return true, runShadowSubcommand(args[1], stdout, stderr, p)
}

func runShadowSubcommand(sub string, stdout, stderr io.Writer, p Process) int {
	processPaths := paths.New(p.Lookup, p.Home, p.Cwd)
	resolver := paths.New(nil, sync.OnceValues(processPaths.HomeDir), p.Cwd)
	stateRoot, explicit, err := admitStateDir(p, resolver, nil)
	if err != nil {
		switch {
		case errors.Is(err, errLegacyState), errors.Is(err, errUnconfirmedState):
			_, _ = fmt.Fprintf(stderr, "model-gateway: %v.\n", err)
		case explicit:
			_, _ = fmt.Fprintf(stderr, "model-gateway: %v\n", err)
		case sub == "report":
			_, _ = fmt.Fprintf(stderr, "model-gateway: could not resolve the gateway state directory: %v\n", err)
		default:
			_, _ = io.WriteString(stderr, "model-gateway: shadow preflight refused: state <invalid>.\n")
		}
		return 1
	}
	if sub == "report" {
		return clishadow.Run([]string{sub}, shadow.Resources{StateRoot: stateRoot}, stdout, stderr, p.OpenShadowEvidence)
	}

	legacyHome, _ := resolver.LegacyGatewayHome()
	goHome, _ := resolver.GoGatewayHome()
	base := shadow.Resources{
		StateRoot:    stateRoot,
		DefaultRoot:  legacyHome,
		DefaultRoots: []string{goHome},
		ProxyDial:    shadowProxyDial(p.Lookup),
		DefaultBinds: []string{
			"unix:" + filepath.Join(legacyHome, "gateway.sock"),
			"unix:" + filepath.Join(goHome, "gateway.sock"),
		},
	}
	// Supply the admitted state to both contributors without enumerating the process environment.
	// Other callers still describe the paths their own options would actually use.
	const stateKey = "MODEL_GATEWAY_STATE_DIR"
	shimOpts := serveshim.Options{Environment: []string{stateKey + "=" + stateRoot}}
	if value, set := p.Lookup("CODEX_GATEWAY_PORT"); set {
		shimOpts.Environment = append(shimOpts.Environment, "CODEX_GATEWAY_PORT="+value)
	}
	workerOpts := serveworker.Options{Lookup: func(key string) (string, bool) {
		if key == stateKey {
			return stateRoot, true
		}
		return p.Lookup(key)
	}}
	assembled, err := shadow.Assemble(
		base,
		func(r *shadow.Resources) error { return serveshim.ShadowResources(shimOpts, r) },
		func(r *shadow.Resources) error { return serveworker.ShadowResources(workerOpts, r) },
	)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err.Error())
		return 1
	}
	return clishadow.Run([]string{sub}, assembled, stdout, stderr)
}

func shadowProxyDial(lookup config.LookupEnv) string {
	raw := config.ProxyPort.Get(lookup)
	if math.IsNaN(raw) || raw <= 0 || raw > 65535 || raw != math.Trunc(raw) {
		return ""
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(int(raw)))
}

// ShadowHealth queries /healthz once for a shadow status or doctor invocation and writes the formatted status line.
func ShadowHealth(ctx context.Context, verb string, jsonOutput bool, baseURL string, client *http.Client, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	state := fetchShadowHealthState(ctx, baseURL, client)
	line := fmt.Sprintf("shadow %s: %s; auth=unknown; proxyRecovery=false\n", verb, state)
	target := stdout
	if jsonOutput {
		target = stderr
	}
	_, _ = io.WriteString(target, line)
	if state == "ready" {
		return 0
	}
	return 1
}

func fetchShadowHealthState(ctx context.Context, baseURL string, client *http.Client) string {
	if ctx == nil {
		ctx = context.Background()
	}
	var c http.Client
	if client != nil {
		c = *client
	}
	// Never follow redirects from /healthz; a 3xx response must fail closed on this single request.
	c.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/healthz", nil)
	if err != nil {
		return "proxy-down"
	}
	resp, err := c.Do(req)
	if err != nil {
		return "proxy-down"
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "proxy-down"
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxShadowHealthzBytes+1))
	if err != nil || len(body) > maxShadowHealthzBytes {
		return "proxy-down"
	}
	return classifyShadowHealth(body)
}

type shadowHealthPayload struct {
	OK             *bool                `json:"ok"`
	ProxyRecovery  *bool                `json:"proxyRecovery"`
	CodexReadiness *shadowHealthSection `json:"codexReadiness"`
}

type shadowHealthSection struct {
	Ready  *bool              `json:"ready"`
	State  string             `json:"state"`
	Checks *shadowHealthCheck `json:"checks"`
}

type shadowHealthCheck struct {
	ProxyModels jsontext.Value `json:"proxyModels"`
	CodexAuth   *string        `json:"codexAuth"`
}

func classifyShadowHealth(body []byte) string {
	var payload shadowHealthPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return "proxy-down"
	}
	if payload.OK == nil || !*payload.OK || payload.ProxyRecovery == nil || *payload.ProxyRecovery {
		return "proxy-down"
	}
	cr := payload.CodexReadiness
	if cr == nil || cr.Ready == nil || cr.Checks == nil {
		return "proxy-down"
	}
	if cr.Checks.CodexAuth == nil || *cr.Checks.CodexAuth != "unknown" {
		return "proxy-down"
	}
	proxyModels := string(bytes.TrimSpace(cr.Checks.ProxyModels))
	switch cr.State {
	case "ready":
		if *cr.Ready && proxyModels == "true" {
			return "ready"
		}
	case "checking":
		if !*cr.Ready && proxyModels == "null" {
			return "checking"
		}
	case "proxy-down":
		if !*cr.Ready && proxyModels == "false" {
			return "proxy-down"
		}
	}
	return "proxy-down"
}
