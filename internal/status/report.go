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

package status

import (
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/anthropiccatalog"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

// File names below the state root, as the source names them (lib/context-window.js, lib/anthropic-catalog.js:10).
const (
	windowsFile = "context-window.json"
	catalogFile = "anthropic-models.json"
)

// pinAliases are the picker aliases in the order the source reports them (lib/pins.js PIN_ALIASES).
var pinAliases = [...]string{"opus", "sonnet", "fable"}

// standInCatalogNotes are the notes of the catalogs a shim serves while its proxy is unreachable; it never persists
// them as the discovery cache (lib/commands.js:921-925).
var standInCatalogNotes = map[string]string{
	"fallback":    "fallback catalog (proxy unreachable)",
	"models.json": "models.json catalog (proxy unreachable)",
}

// reportLines returns the status report in the source's order (lib/commands.js:955-968): the proxy, the advertised
// models and proxy recovery of a running shim, the shim line on the listing port and its ownership notes, the Codex
// readiness, the context windows, the Anthropic catalog and the effective pins. The first part is formatted from
// the snapshot alone; the rest reads only the state files. Nothing is asked of any port and no command is run.
// opts leaves out the parts a caller renders itself; every other line is kept.
//
// When a state file cannot be read, the lines formatted before it are returned with the error.
func reportLines(call cmdctx.Call, snapshot Snapshot, opts ReportOptions) ([]string, error) {
	listing, err := portSetting(config.WorkerPort(call.Lookup), "CODEX_GATEWAY_WORKER_PORT")
	if err != nil {
		return nil, err
	}
	codex, shim := snapshot.Codex, snapshot.Shim
	checks := codex.Checks

	proxy := "DOWN"
	if checks != nil && checks.ProxyModels {
		proxy = "answering /v1/models"
	}
	lines := []string{"proxy (claude-code-proxy) on :" + numberText(config.ProxyPort.Get(call.Lookup)) + ": " + proxy}
	// The model and recovery lines follow the readiness's own shim check, which the same health document decided,
	// not whether the public port's holder was established as this install's.
	if checks != nil && checks.ShimRunning {
		models, err := advertisedModels(shim.Health)
		if err != nil {
			return lines, err
		}
		lines = append(lines, models...)
	}
	lines = append(lines, shimstate.Describe(shim, listing))
	if !opts.NoOwnership {
		lines = append(lines, OwnershipLines(shim.Owner, numberText(config.PublicPort.Get(call.Lookup)))...)
	}
	// The retired remote-control listener section is not reported, whatever the health document still carries.
	lines = append(lines, "Codex readiness: "+codex.State)
	if !opts.NoRecovery && !codex.Ready {
		lines = append(lines, codex.Message)
	}

	state, err := stateRoot(call)
	if err != nil {
		return lines, err
	}
	windows, err := policy.ReadWindows(filepath.Join(state, windowsFile), call.Lookup)
	if err != nil {
		return lines, err
	}
	for _, line := range windows.Report(sessionWindow(call), call.Lookup) {
		lines = append(lines, "context window "+line)
	}
	catalog, err := catalogReport(anthropiccatalog.Read(filepath.Join(state, catalogFile)), time.Now())
	if err != nil {
		return lines, err
	}
	lines = append(lines, catalog)
	in, err := pins.ReadInputs(state)
	if err != nil {
		return lines, err
	}
	return append(lines, pinLines(in.Effective(), !opts.NoPinCommand)...), nil
}

// advertisedModels returns the model count and proxy recovery lines of a health document, or of none
// (lib/commands.js:927-934). The count is JavaScript's String of the member models, and "unavailable" when it is
// missing or null; the recovery line follows proxyRecovery as JavaScript truthiness judges it. A member JavaScript
// cannot convert to text is an error, as the source's conversion throws there.
func advertisedModels(health *shimstate.Health) ([]string, error) {
	var doc jsonx.WireValue
	if health != nil {
		doc = health.Document
	}
	count := "unavailable"
	if models := member(doc, "models"); models.Kind != 0 && models.Kind != 'n' {
		text, err := jsString(models)
		if err != nil {
			return nil, fmt.Errorf("model-gateway: the shim health member models: %w", err)
		}
		count = text
	}
	// The note is looked up by the property key the member converts to, as the source's object lookup does.
	if catalog := member(doc, "catalog"); catalog.Kind != 0 {
		key, err := jsString(catalog)
		if err != nil {
			return nil, fmt.Errorf("model-gateway: the shim health member catalog: %w", err)
		}
		if note, ok := standInCatalogNotes[key]; ok {
			count += "; " + note
		}
	}
	recovery := "proxy recovery: unavailable until the shim supervisor is refreshed"
	if truthy(member(doc, "proxyRecovery")) {
		recovery = "proxy recovery: shim supervisor probes /healthz and restarts a proxy that stops answering it, with bounded backoff"
	}
	return []string{"models advertised to Claude Code: " + count, recovery}, nil
}

// OwnershipLines returns the notes on the public port's holder. Another install's supervisor gets the conflict line;
// a holder whose command line could not be read gets its refusal reason. Every other holder, an unidentified one and
// this install's Node gateway included, gets none, and no line claims a match with a recorded process number: a
// holder whose command line is hidden is unknown even when a record names its number.
func OwnershipLines(owner ownership.Owner, publicPort string) []string {
	var lines []string
	if owner.Class == ownership.Foreign {
		root := owner.Root
		if root == "" {
			root = "unknown"
		}
		lines = append(lines, "shim supervisor conflict: PID "+strconv.Itoa(owner.PID)+" owns :"+publicPort+" from a different install root ("+root+").")
	}
	if owner.Cause == "unreadable-command" {
		lines = append(lines, "shim supervisor ownership: "+owner.Reason+".")
	}
	return lines
}

// catalogReport is the Anthropic catalog sentence (lib/anthropic-catalog.js:117-123). The age is
// floor((now - updatedAt) / 1000) seconds clamped at zero, computed in float64 milliseconds because the saved update
// time may be infinite. An error member JavaScript cannot convert to text is an error, as the source's conversion
// throws there.
func catalogReport(snapshot anthropiccatalog.Snapshot, now time.Time) (string, error) {
	doc, _ := jsonx.DecodeWire(snapshot.Object)
	rows := len(member(doc, "data").Elements)
	cached := snapshot.UpdatedAt != 0 && !math.IsNaN(snapshot.UpdatedAt)
	age := "not cached"
	if cached {
		age = numberText(max(0, math.Floor((float64(now.UnixMilli())-snapshot.UpdatedAt)/1000))) + "s old"
	}
	line := "Anthropic catalog: " + age + "; " + strconv.Itoa(rows) + " models"
	if failure := member(doc, "error"); truthy(failure) {
		serving := "Codex/Grok only"
		if rows != 0 {
			serving = "cached Anthropic rows"
		}
		text, err := jsString(failure)
		if err != nil {
			return "", fmt.Errorf("model-gateway: the Anthropic catalog member error: %w", err)
		}
		line += "; " + text + "; serving " + serving
	}
	if !cached {
		line += "; populates on the next Anthropic request through the gateway; serving Codex/Grok only"
	}
	return line, nil
}

// pinLines returns each alias's effective pin line, followed directly by its outdated-override notice when the
// catalog has a newer model than the override (lib/commands.js:1063-1072); without command the notice is a fact only.
func pinLines(effective map[string]pins.Pin, command bool) []string {
	var lines []string
	for _, alias := range pinAliases {
		pin := effective[alias]
		newest := pin.Newest
		if newest == "" {
			newest = "unavailable"
		}
		lines = append(lines, alias+": "+pin.Value+" ("+pinProvenance(pin)+"); newest catalog: "+newest)
		if sign, ok := pins.Compare(pin.Newest, pin.Value); pin.Source == "override" && ok && sign == 1 {
			notice := alias + " pinned by override to " + pin.Value + "; catalog has " + pin.Newest
			if command {
				notice += "; pin --" + alias + " default follows the catalog"
			}
			lines = append(lines, notice)
		}
	}
	return lines
}

// pinProvenance says where a pin's value comes from (lib/pins.js:383-389).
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
	}
	return "shipped fallback, not detected for this CLI"
}

// OneLine returns s with every line break and other control character, and every Unicode line or paragraph
// separator, written as its Go escape, so that s prints as one physical line; every other byte, an invalid UTF-8 byte
// included, is kept, so a value without such characters is returned unchanged.
func OneLine(s string) string {
	if !strings.ContainsFunc(s, breaksLine) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r != utf8.RuneError && breaksLine(r) {
			q := strconv.QuoteRune(r)
			b.WriteString(q[1 : len(q)-1])
		} else {
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

func breaksLine(r rune) bool { return unicode.IsControl(r) || r == ' ' || r == ' ' }
