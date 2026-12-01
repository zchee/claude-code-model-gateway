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

// Package pin implements the pin command: it reports the model each Claude alias resolves to, or saves a batch of
// alias overrides and carries the change into the registered wired projects.
package pin

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/wiring"
)

// aliases are the pinned Claude aliases in the order the command reports them (lib/runtime.js:528-532).
var aliases = [...]string{"opus", "sonnet", "fable"}

const (
	// overridesFile is the saved overrides below the state directory, which the saved line names (lib/runtime.js:545).
	overridesFile = "pins.json"

	// usage refuses an option that names no alias and an option without a value (lib/commands.js:1078).
	usage = "pin expects --opus, --sonnet, or --fable followed by a model id or default"

	// appliedNotice ends every successful change; the command restarts no session itself (lib/commands.js:1102).
	appliedNotice = "Applied the pin change to registered wired projects. Restart open Claude Code sessions to pick it up."
)

// Run reports pins or applies validated overrides from the ordered option/value pairs.
//
// With no pairs Run prints, on the log stream, one line per alias in opus, sonnet, fable order with its value, its
// provenance and the newest usable catalog model, each followed by the notice for an override the catalog has
// overtaken. Reporting reads the state documents and writes nothing.
//
// With pairs Run checks every pair in order before it resolves any path or reads any file: the first option that is
// not --opus, --sonnet or --fable, or that has no value, and the first value that is neither default nor a usable
// model ID, writes one diagnostic, never naming the rejected value, and returns 2. It then takes the gateway's
// ownership of project pins from the state as it was, publishes the whole batch in one atomic replacement of
// pins.json, and synchronizes the registered projects against that earlier ownership: changed files, skipped files
// and pruned projects are reported in that order, then the saved lines.
//
// An unreadable state document, a failed publication or a failed synchronization writes one diagnostic and returns 1.
// An update checks the context before the publication and again before the synchronization, and an ended context
// there is reported the same way; a report does not check the context. A failed publication leaves pins.json as it
// was and synchronizes nothing; a failure after the publication keeps the published overrides and prints neither the
// synchronization report nor the saved lines.
//
// Run starts no process and no goroutine, opens no listener, never probes the Claude CLI and never refreshes the
// detection or catalog records; it takes paths and environment only from the call.
func Run(ctx context.Context, call cmdctx.Call, pairs []argscan.Pair) int {
	streams := call.Streams
	// fail writes one diagnostic line, the cause after the command's prefix, and returns the exit status. A cause
	// that joins several errors is kept on that one line.
	fail := func(status int, cause any) int {
		_, _ = fmt.Fprintf(streams.Error, "model-gateway: %s\n", strings.ReplaceAll(fmt.Sprint(cause), "\n", "; "))
		return status
	}

	// The whole batch is checked before any path is resolved, so a refused pair leaves every file as it was, even
	// after earlier valid pairs. A repeated alias stays in the batch: the writer keeps its first position and its
	// last value.
	edits := make([]pins.Entry, 0, len(pairs))
	for _, pair := range pairs {
		alias, dashed := strings.CutPrefix(pair.Option, "--")
		if !dashed || !slices.Contains(aliases[:], alias) || !pair.HasValue {
			return fail(2, usage)
		}
		if pair.Value != "default" && !pins.ValidOverride(pair.Value) {
			return fail(2, "invalid "+alias+" pin: use a non-empty model id without whitespace or shell characters")
		}
		edits = append(edits, pins.Entry{Key: alias, Value: pair.Value})
	}

	dir, err := call.Paths.StateDir()
	if err != nil {
		return fail(1, err)
	}
	// An overrides file that exists but cannot be read is an error here, never an empty set of overrides: it is
	// neither reported past nor replaced.
	previous, err := pins.ReadInputs(dir)
	if err != nil {
		return fail(1, err)
	}
	if len(edits) == 0 {
		report(streams.Log, previous)
		return 0
	}

	// Ownership is taken before the change: a value the gateway wrote stays replaceable after its override is reset
	// or replaced, and a value the user typed stays theirs even when it equals the new override.
	//
	// The update is not a transaction. Ownership is read here, before the writer reads pins.json again as the base of
	// the edit, so a concurrent change between the two reads is not merged: the last writer of the overrides file
	// wins. A synchronization that fails after the publication is not rolled back, neither in pins.json nor in the
	// project settings files it already replaced.
	owned := previous.Owned()
	if err := ctx.Err(); err != nil {
		return fail(1, err)
	}
	if err := pins.WriteOverrides(dir, edits); err != nil {
		return fail(1, err)
	}
	// The pins the projects receive are computed from the state as published.
	next, err := pins.ReadInputs(dir)
	if err != nil {
		return fail(1, err)
	}
	if err := ctx.Err(); err != nil {
		return fail(1, err)
	}
	store := wiring.Store{
		Paths:  call.Paths,
		Lookup: call.Lookup,
		Pins:   wiring.Pins{Current: settingsEntries(next.PinEnv()), Owned: ownedValues(owned)},
	}
	changes, err := store.SyncPins()
	if err != nil {
		return fail(1, err)
	}
	for _, changed := range changes.Changed {
		_, _ = fmt.Fprintf(streams.Log, "updated gateway pins in %s\n", changed)
	}
	for _, skipped := range changes.Skipped {
		// A file skipped without a key, because it could not be read, is described by its reason alone.
		detail := skipped.Reason
		if skipped.Key != "" {
			detail = skipped.Key + "=" + display(skipped.Value)
		}
		_, _ = fmt.Fprintf(streams.Log, "skipped %s: %s (%s)\n", skipped.File, detail, skipped.Reason)
	}
	for _, pruned := range changes.Pruned {
		_, _ = fmt.Fprintf(streams.Log, "pruned registered project %s: %s\n", pruned.Project, pruned.Reason)
	}
	_, _ = fmt.Fprintf(streams.Log, "saved Claude alias pins to %s\n", filepath.Join(dir, overridesFile))
	_, _ = fmt.Fprintln(streams.Log, appliedNotice)
	return 0
}

// report prints each alias with its value, provenance and newest catalog model, and right after it the notice for
// an override older than the newest catalog model of the same family (lib/commands.js:1063-1072).
func report(w io.Writer, in pins.Inputs) {
	effective := in.Effective()
	for _, alias := range aliases {
		p := effective[alias]
		_, _ = fmt.Fprintf(w, "%s: %s (%s); newest catalog: %s\n", alias, p.Value, provenance(p), cmp.Or(p.Newest, "unavailable"))
		if sign, _ := pins.Compare(p.Newest, p.Value); p.Source == "override" && sign == 1 {
			_, _ = fmt.Fprintf(w, "%s pinned by override to %s; catalog has %s; pin --%s default follows the catalog\n", alias, p.Value, p.Newest, alias)
		}
	}
}

// provenance names where an alias's value comes from (lib/pins.js:383-388).
func provenance(p pins.Pin) string {
	switch {
	case p.Source == "override":
		return "overridden; without it " + p.Default
	case p.Source == "catalog":
		return "catalog default"
	case p.Source == "detected":
		return "detected for this CLI"
	case p.Detected != "":
		return "shipped default; this CLI resolves " + p.Detected + ", which it replaces"
	}
	return "shipped fallback, not detected for this CLI"
}

// settingsEntries returns the pin settings in settings order, as the settings writer takes them.
func settingsEntries(entries []pins.Entry) []wiring.Entry {
	out := make([]wiring.Entry, len(entries))
	for i, e := range entries {
		out[i] = wiring.Entry{Key: e.Key, Value: e.Value}
	}
	return out
}

// ownedValues returns each pin setting's owned values as the settings writer looks them up.
func ownedValues(owned map[string]map[string]bool) map[string][]string {
	out := make(map[string][]string, len(owned))
	for key, values := range owned {
		out[key] = slices.Sorted(maps.Keys(values))
	}
	return out
}

// display spells a skipped setting's value as JavaScript's String does in the source's report line: a string as
// itself, null as "null", an array as its elements joined by commas and an object as "[object Object]". A string
// holding an unpaired UTF-16 surrogate shows U+FFFD in its place, the bytes the source's UTF-8 output carries.
func display(value any) string {
	switch v := value.(type) {
	case nil:
		return "null"
	case string:
		return v
	case float64:
		return number(v)
	case bool:
		return strconv.FormatBool(v)
	case jsonx.WireValue:
		return wireDisplay(v)
	}
	return fmt.Sprint(value)
}

// wireDisplay is display for a parsed JSON value.
func wireDisplay(v jsonx.WireValue) string {
	switch v.Kind {
	case '"':
		return string(utf16.Decode(v.Text))
	case '0':
		return number(v.Number)
	case 't':
		return "true"
	case 'f':
		return "false"
	case 'n':
		return "null"
	case '[':
		parts := make([]string, len(v.Elements))
		for i, e := range v.Elements {
			// Array.prototype.join writes nothing for a null element.
			if e.Kind != 'n' {
				parts[i] = wireDisplay(e)
			}
		}
		return strings.Join(parts, ",")
	}
	return "[object Object]"
}

// number spells a JSON number as JavaScript's Number.prototype.toString does. A literal beyond the float range parses
// as an infinity, which JavaScript spells Infinity or -Infinity and the JSON encoder would spell null; JSON's own
// spelling of a finite number is the same text as JavaScript's.
func number(n float64) string {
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
