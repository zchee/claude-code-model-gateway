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

package pin_test

import (
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// The report line of an alias that only has its shipped pin and no catalog candidate (lib/runtime.js:533-537,
// lib/commands.js:1070-1071, lib/pins.js:383-388).
const (
	pinCLITOpusShipped   = "opus: claude-opus-5-5[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable\n"
	pinCLITSonnetShipped = "sonnet: claude-sonnet-5-5[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable\n"
	pinCLITFableShipped  = "fable: claude-fable-5-1[1m] (shipped fallback, not detected for this CLI); newest catalog: unavailable\n"
)

// pinCLITRow is one Run call and everything it must leave behind.
type pinCLITRow struct {
	nodes map[string]pinCLITNode
	args  []string
	code  int
	// stdout is the complete expected standard output.
	stdout string
	// stderr is the complete expected standard error; diagnostic instead requires exactly one
	// operational diagnostic line, whose reason text is not fixed.
	stderr     string
	diagnostic bool
	// echo, when set, is a rejected value that neither stream may contain.
	echo string
	// after lists paths below the base directory and what each must be after Run.
	after map[string]pinCLITNode
	// env lists settings files and the env members each must hold after Run.
	env map[string]map[string]string
	// registry, when not nil, is the list of projects the project registry must record after Run.
	registry []string
	// mask runs the row with the file-creation mask 0022, proved in effect by a control directory.
	mask bool
}

// check runs one row and compares the status, both streams, the listed paths and the listed settings.
func (row pinCLITRow) check(t *testing.T) {
	t.Helper()
	f := pinCLITNewFixture(t, row.nodes)
	if row.mask {
		f.useMask(t)
	}
	got, ok := f.run(t, row.args)
	if !ok {
		return
	}
	want := pinCLITResult{Code: row.code, Stdout: f.expand(row.stdout), Stderr: f.expand(row.stderr)}
	if row.diagnostic {
		pinCLITCheckDiagnostic(t, got.Stderr)
		want.Stderr = got.Stderr
	}
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("Run(%q) (-want +got):\n%s", row.args, diff)
	}
	if row.echo != "" && (strings.Contains(got.Stdout, row.echo) || strings.Contains(got.Stderr, row.echo)) {
		t.Errorf("Run(%q) echoed the rejected value %q:\nstdout: %q\nstderr: %q", row.args, row.echo, got.Stdout, got.Stderr)
	}
	f.checkNodes(t, row.after)
	f.checkEnv(t, row.env)
	f.checkRegistry(t, row.registry)
}

// TestPinOrderedPairs decides how pin reads its option/value pairs: every pair is checked, in order,
// before anything is written; a rejected model ID is reported without being echoed; a repeated alias
// keeps its last value; default removes only its own alias; and with no pairs each alias is reported
// with its provenance and the newest catalog model.
func TestPinOrderedPairs(t *testing.T) {
	tests := map[string]pinCLITRow{
		// Wrong: saves each pair as it is read, so the valid pair before the rejected one is written
		// (or the state directory is created) before the error.
		"error: a valid pair before an invalid model ID writes nothing": {
			args:   []string{"--opus", "claude-opus-6-1", "--sonnet", "claude sonnet 6"},
			code:   2,
			stderr: pinCLITInvalidSonnet,
			after:  map[string]pinCLITNode{"state": {kind: pinCLITAbsent}},
		},
		// Wrong: names the rejected model ID in the diagnostic.
		"error: a rejected model ID is not echoed": {
			args:   []string{"--fable", "claude-fable-6;leak-marker"},
			code:   2,
			stderr: pinCLITInvalidFable,
			echo:   "leak-marker",
			after:  map[string]pinCLITNode{"state": {kind: pinCLITAbsent}},
		},
		// Wrong: applies the complete pairs and ignores the trailing option that has no value.
		"error: a valid pair before an option without a value writes nothing": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
			},
			args:   []string{"--sonnet", "claude-sonnet-6-0", "--opus"},
			code:   2,
			stderr: pinCLITUsage,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
			},
		},
		// Wrong: skips an option that names no pinned alias.
		"error: an option that names no alias is rejected": {
			args:   []string{"--haiku", "claude-haiku-6-0"},
			code:   2,
			stderr: pinCLITUsage,
			after:  map[string]pinCLITNode{"state": {kind: pinCLITAbsent}},
		},
		// Wrong: accepts an alias name without its two leading dashes.
		"error: an alias without its leading dashes is rejected": {
			args:   []string{"opus", "claude-opus-6-1"},
			code:   2,
			stderr: pinCLITUsage,
			after:  map[string]pinCLITNode{"state": {kind: pinCLITAbsent}},
		},
		// Wrong: treats an empty value as a missing one and prints the usage instead of the pin error.
		"error: an empty value is an invalid pin, not a missing value": {
			args:   []string{"--opus", ""},
			code:   2,
			stderr: pinCLITInvalidOpus,
			after:  map[string]pinCLITNode{"state": {kind: pinCLITAbsent}},
		},
		// Wrong: reports the last rejected pair, or reports the usage before an earlier invalid model ID.
		"error: an invalid model ID before an unknown option reports only the invalid model ID": {
			args:   []string{"--opus", "claude opus 6", "--haiku", "claude-haiku-6-0"},
			code:   2,
			stderr: pinCLITInvalidOpus,
			after:  map[string]pinCLITNode{"state": {kind: pinCLITAbsent}},
		},
		// Wrong: reports the last rejected pair, or reports an invalid model ID before an earlier unknown
		// option.
		"error: an unknown option before an invalid model ID reports only the usage": {
			args:   []string{"--haiku", "claude-haiku-6-0", "--opus", "claude opus 6"},
			code:   2,
			stderr: pinCLITUsage,
			after:  map[string]pinCLITNode{"state": {kind: pinCLITAbsent}},
		},
		// Wrong: keeps the first value given for a repeated alias.
		"success: a repeated alias keeps its last value": {
			args:   []string{"--opus", "claude-opus-6-0", "--opus", "claude-opus-6-1"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: stores the literal default as a model ID, or clears every saved alias.
		"success: default removes only its own alias": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0","sonnet":"claude-sonnet-6-0"}` + "\n", mode: 0o600},
			},
			args:   []string{"--sonnet", "default"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-0\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: creates the state directory or an overrides file merely to report.
		"success: no pairs reports the shipped fallback for every alias without writing": {
			stdout: pinCLITOpusShipped + pinCLITSonnetShipped + pinCLITFableShipped,
			after:  map[string]pinCLITNode{"state": {kind: pinCLITAbsent}},
		},
		// Wrong: reports the override without the default it hides, or as another provenance.
		"success: no pairs reports an override with the default it hides": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
			},
			stdout: "opus: claude-opus-6-0 (overridden; without it claude-opus-5-5[1m]); newest catalog: unavailable\n" +
				pinCLITSonnetShipped + pinCLITFableShipped,
		},
		// Wrong: names the shipped pin as the default an override hides, when a saved catalog default is higher.
		"success: no pairs reports an override hiding a saved catalog default": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":          {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
				"state/detected-pins.json": {kind: pinCLITRegular, data: `{"catalogPins":{"opus":"claude-opus-5-6[1m]"}}` + "\n", mode: 0o600},
			},
			stdout: "opus: claude-opus-6-0 (overridden; without it claude-opus-5-6[1m]); newest catalog: unavailable\n" +
				pinCLITSonnetShipped + pinCLITFableShipped,
		},
		// Wrong: reports a saved catalog default as the shipped fallback.
		"success: no pairs reports a saved catalog default": {
			nodes: map[string]pinCLITNode{
				"state/detected-pins.json": {kind: pinCLITRegular, data: `{"catalogPins":{"sonnet":"claude-sonnet-5-6[1m]"}}` + "\n", mode: 0o600},
			},
			stdout: pinCLITOpusShipped +
				"sonnet: claude-sonnet-5-6[1m] (catalog default); newest catalog: unavailable\n" +
				pinCLITFableShipped,
		},
		// Wrong: reports a pin detected for the saved CLI version as the shipped fallback.
		"success: no pairs reports a pin detected for this CLI": {
			nodes: map[string]pinCLITNode{
				"state/detected-pins.json": {kind: pinCLITRegular, data: `{"cliVersion":"2.1.0","updatedAt":1,"pins":{"fable":"claude-fable-5-2"},"detectedFor":{"fable":"2.1.0"}}` + "\n", mode: 0o600},
			},
			stdout: pinCLITOpusShipped + pinCLITSonnetShipped +
				"fable: claude-fable-5-2[1m] (detected for this CLI); newest catalog: unavailable\n",
		},
		// Wrong: hides a detected pin that the shipped pin replaces, or lets the retired detection win.
		"success: no pairs reports a detected pin the shipped default replaces": {
			nodes: map[string]pinCLITNode{
				"state/detected-pins.json": {kind: pinCLITRegular, data: `{"cliVersion":"2.1.0","updatedAt":1,"pins":{"opus":"claude-opus-4-8"},"detectedFor":{"opus":"2.1.0"}}` + "\n", mode: 0o600},
			},
			stdout: "opus: claude-opus-5-5[1m] (shipped default; this CLI resolves claude-opus-4-8[1m], which it replaces); newest catalog: unavailable\n" +
				pinCLITSonnetShipped + pinCLITFableShipped,
		},
		// Wrong: reports the newest catalog model as unavailable, or refreshes the saved catalog pins
		// while reporting.
		"success: no pairs reports the newest catalog model without saving it": {
			nodes: map[string]pinCLITNode{
				"state/anthropic-models.json": {kind: pinCLITRegular, data: `{"data":[{"id":"claude-opus-5-6","display_name":"Claude Opus 5.6"}],"updatedAt":1}` + "\n", mode: 0o600},
			},
			stdout: "opus: claude-opus-5-5[1m] (shipped fallback, not detected for this CLI); newest catalog: claude-opus-5-6[1m]\n" +
				pinCLITSonnetShipped + pinCLITFableShipped,
			after: map[string]pinCLITNode{"state/detected-pins.json": {kind: pinCLITAbsent}},
		},
	}
	for name, row := range tests {
		t.Run(name, row.check)
	}
}

// TestPinWireOrder decides the overrides file pin writes and the order of what it reports: the members
// in alias order with replacement in place, deletion and appending at the operand's position; the
// source's two-space UTF-8 JSON with one LF; a private file in a private state directory; a malformed
// file read as empty but an unreadable one reported and left alone; the stale override notice right
// after its own alias; the sync lines before the saved lines; and a commit kept when the sync fails.
func TestPinWireOrder(t *testing.T) {
	tests := map[string]pinCLITRow{
		// Wrong: moves a repeated alias to its last position.
		"success: a repeated alias keeps its first position and its last value": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{}\n", mode: 0o600},
			},
			args:   []string{"--sonnet", "A", "--opus", "B", "--sonnet", "C"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"sonnet\": \"C\",\n  \"opus\": \"B\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: deletes and appends a saved alias that is only replaced.
		"success: replacing a saved alias keeps its position": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0","sonnet":"claude-sonnet-6-0"}` + "\n", mode: 0o600},
			},
			args:   []string{"--opus", "claude-opus-6-1"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-1\",\n  \"sonnet\": \"claude-sonnet-6-0\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: gives an alias that was reset and then set again its old position back.
		"success: an alias reset and set again moves to its new position": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0","sonnet":"claude-sonnet-6-0"}` + "\n", mode: 0o600},
			},
			args:   []string{"--opus", "default", "--opus", "claude-opus-6-1"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"sonnet\": \"claude-sonnet-6-0\",\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: keeps the member order the saved file happens to have.
		"success: saved overrides are taken in alias order, not file order": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"fable":"claude-fable-6-0","opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
			},
			args:   []string{"--sonnet", "claude-sonnet-6-0"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-0\",\n  \"fable\": \"claude-fable-6-0\",\n  \"sonnet\": \"claude-sonnet-6-0\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: refuses to replace a malformed overrides file.
		"success: a malformed overrides file is replaced as if empty": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":`, mode: 0o600},
			},
			args:   []string{"--opus", "claude-opus-6-1"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: takes the elements of an array document as overrides.
		"success: an array overrides file is replaced as if empty": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `["claude-opus-6-0"]` + "\n", mode: 0o600},
			},
			args:   []string{"--fable", "claude-fable-6-0"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"fable\": \"claude-fable-6-0\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: carries an invalid saved value or an unknown member forward.
		"success: invalid saved values and unknown members are dropped": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":"has space","haiku":"claude-haiku-6-0","sonnet":"claude-sonnet-6-0"}` + "\n", mode: 0o600},
			},
			args:   []string{"--fable", "claude-fable-6-0"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"sonnet\": \"claude-sonnet-6-0\",\n  \"fable\": \"claude-fable-6-0\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: deletes the file, or writes null or no final LF, once the last alias is reset.
		"success: resetting the last saved alias writes an empty object": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
			},
			args:   []string{"--opus", "default"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{}\n", mode: 0o600},
			},
		},
		// Wrong: escapes non-ASCII text as \u sequences.
		"success: a non-ASCII model ID is written as UTF-8": {
			args:   []string{"--opus", "claude-opus-\u00e9"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-\u00e9\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: creates the state directory or the file with the process's default permissions. The row
		// runs with the creation mask 0022, so a directory requested as 0755 would show it.
		"success: a created state directory and overrides file are private": {
			mask:   true,
			args:   []string{"--opus", "claude-opus-6-1"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state":           {kind: pinCLITDirectory, mode: 0o700},
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: rewrites the existing file in place, with or without changing its mode afterwards: the
		// second name the row holds for the old file then shows the new bytes or mode.
		"success: an overrides file readable by others is replaced by a new private one": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":    {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o644},
				"held-old-pins-json": {kind: pinCLITHardLink, data: "state/pins.json"},
			},
			args:   []string{"--sonnet", "claude-sonnet-6-0"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json":    {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-0\",\n  \"sonnet\": \"claude-sonnet-6-0\"\n}\n", mode: 0o600},
				"held-old-pins-json": {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o644},
			},
		},
		// Wrong: treats an overrides file that cannot be read like a missing one and replaces it.
		"error: an unreadable overrides file is reported and left in place": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITSymlink, data: "pins.json"},
			},
			args:       []string{"--opus", "claude-opus-6-1"},
			code:       1,
			diagnostic: true,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITSymlink, data: "pins.json"},
			},
		},
		// Wrong: reports the shipped pins when the overrides file cannot be read.
		"error: an unreadable overrides file fails the report": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITSymlink, data: "pins.json"},
			},
			code:       1,
			diagnostic: true,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITSymlink, data: "pins.json"},
			},
		},
		// Wrong: fails the report on a malformed overrides file instead of reading it as empty.
		"success: a malformed overrides file reports no override": {
			nodes: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":`, mode: 0o600},
			},
			stdout: pinCLITOpusShipped + pinCLITSonnetShipped + pinCLITFableShipped,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: `{"opus":`, mode: 0o600},
			},
		},
		// Wrong: prints the stale override notices after the last alias, or before their own alias.
		"success: a stale override notice follows its own alias line": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":             {kind: pinCLITRegular, data: `{"sonnet":"claude-sonnet-5-5"}` + "\n", mode: 0o600},
				"state/anthropic-models.json": {kind: pinCLITRegular, data: `{"data":[{"id":"claude-sonnet-5-6","display_name":"Claude Sonnet 5.6"}],"updatedAt":1}` + "\n", mode: 0o600},
			},
			stdout: pinCLITOpusShipped +
				"sonnet: claude-sonnet-5-5 (overridden; without it claude-sonnet-5-5[1m]); newest catalog: claude-sonnet-5-6[1m]\n" +
				"sonnet pinned by override to claude-sonnet-5-5; catalog has claude-sonnet-5-6[1m]; pin --sonnet default follows the catalog\n" +
				pinCLITFableShipped,
		},
		// Wrong: prints the notice for an override that the newest catalog model does not exceed.
		"success: an override equal to the newest catalog model has no notice": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":             {kind: pinCLITRegular, data: `{"sonnet":"claude-sonnet-5-6[1m]"}` + "\n", mode: 0o600},
				"state/anthropic-models.json": {kind: pinCLITRegular, data: `{"data":[{"id":"claude-sonnet-5-6","display_name":"Claude Sonnet 5.6"}],"updatedAt":1}` + "\n", mode: 0o600},
			},
			stdout: pinCLITOpusShipped +
				"sonnet: claude-sonnet-5-6[1m] (overridden; without it claude-sonnet-5-5[1m]); newest catalog: claude-sonnet-5-6[1m]\n" +
				pinCLITFableShipped,
		},
		// Wrong: prints the notice whenever the override and the newest catalog model differ.
		"success: an override newer than the newest catalog model has no notice": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":             {kind: pinCLITRegular, data: `{"sonnet":"claude-sonnet-5-7"}` + "\n", mode: 0o600},
				"state/anthropic-models.json": {kind: pinCLITRegular, data: `{"data":[{"id":"claude-sonnet-5-6","display_name":"Claude Sonnet 5.6"}],"updatedAt":1}` + "\n", mode: 0o600},
			},
			stdout: pinCLITOpusShipped +
				"sonnet: claude-sonnet-5-7 (overridden; without it claude-sonnet-5-5[1m]); newest catalog: claude-sonnet-5-6[1m]\n" +
				pinCLITFableShipped,
		},
		// Wrong: prints the notice for an override of another family, which the catalog model cannot be
		// compared with.
		"success: an override of another family has no notice": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":             {kind: pinCLITRegular, data: `{"sonnet":"claude-opus-5-5"}` + "\n", mode: 0o600},
				"state/anthropic-models.json": {kind: pinCLITRegular, data: `{"data":[{"id":"claude-sonnet-5-6","display_name":"Claude Sonnet 5.6"}],"updatedAt":1}` + "\n", mode: 0o600},
			},
			stdout: pinCLITOpusShipped +
				"sonnet: claude-opus-5-5 (overridden; without it claude-sonnet-5-5[1m]); newest catalog: claude-sonnet-5-6[1m]\n" +
				pinCLITFableShipped,
		},
		// Wrong: prints the report's stale override notice after an update.
		"success: an update with a stale override prints no notice": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":             {kind: pinCLITRegular, data: `{"sonnet":"claude-sonnet-5-5"}` + "\n", mode: 0o600},
				"state/anthropic-models.json": {kind: pinCLITRegular, data: `{"data":[{"id":"claude-sonnet-5-6","display_name":"Claude Sonnet 5.6"}],"updatedAt":1}` + "\n", mode: 0o600},
			},
			args:   []string{"--opus", "claude-opus-6-1"},
			stdout: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"sonnet\": \"claude-sonnet-5-5\",\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: writes the saved lines as direct output. The literal --json is a valid override value,
		// and its presence routes log lines to stderr while direct output stays on stdout.
		"success: the saved lines are log lines": {
			args:   []string{"--opus", "--json"},
			stderr: pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"--json\"\n}\n", mode: 0o600},
			},
		},
		// Wrong: reports the projects in registry order, or the saved lines before the sync lines, or
		// reports a pruned project that the registry still records.
		"success: sync reports changed, then skipped, then pruned, then the saved lines": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":                    {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
				"state/wired-projects.json":          {kind: pinCLITRegular, data: `{"projects":["{base}/proj-a","{base}/gone","{base}/proj-b"]}` + "\n", mode: 0o600},
				"proj-a/.claude/settings.local.json": {kind: pinCLITRegular, data: pinCLITWiredSettings("my-opus-build"), mode: 0o600},
				"proj-b/.claude/settings.local.json": {kind: pinCLITRegular, data: pinCLITWiredSettings("claude-opus-6-0"), mode: 0o600},
			},
			args: []string{"--opus", "claude-opus-6-1"},
			stdout: "updated gateway pins in {base}/proj-b/.claude/settings.local.json\n" +
				"skipped {base}/proj-a/.claude/settings.local.json: ANTHROPIC_DEFAULT_OPUS_MODEL=my-opus-build (pin value is not gateway-owned)\n" +
				"pruned registered project {base}/gone: directory is missing\n" +
				pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json":                    {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
				"proj-a/.claude/settings.local.json": {kind: pinCLITRegular, data: pinCLITWiredSettings("my-opus-build"), mode: 0o600},
				"gone":                               {kind: pinCLITAbsent},
			},
			registry: []string{"{base}/proj-a", "{base}/proj-b"},
			env: map[string]map[string]string{
				"proj-b/.claude/settings.local.json": {
					"ANTHROPIC_BASE_URL":           "http://127.0.0.1:18764",
					"ANTHROPIC_DEFAULT_OPUS_MODEL": "claude-opus-6-1",
				},
			},
		},
		// Wrong: restores the previous overrides file, syncs before saving, returns 0 when the sync fails
		// after the overrides were committed, or prints the saved lines although the sync failed.
		"error: a failed sync keeps the committed overrides": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":                {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
				"state/wired-projects.json/keep": {kind: pinCLITRegular, data: "kept\n", mode: 0o600},
			},
			args:       []string{"--opus", "claude-opus-6-1"},
			code:       1,
			diagnostic: true,
			after: map[string]pinCLITNode{
				"state/pins.json":                {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
				"state/wired-projects.json":      {kind: pinCLITDirectory},
				"state/wired-projects.json/keep": {kind: pinCLITRegular, data: "kept\n", mode: 0o600},
			},
		},
	}
	for name, row := range tests {
		t.Run(name, row.check)
	}
}
