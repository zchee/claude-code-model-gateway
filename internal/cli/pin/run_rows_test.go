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

import "testing"

// pinRowsTRegistry registers the one project whose skipped pin the rows read.
const pinRowsTRegistry = `{"projects":["{base}/proj"]}` + "\n"

// pinRowsTSettingsFile is the settings file of the registered project.
const pinRowsTSettingsFile = "proj/.claude/settings.local.json"

// pinRowsTSettings is a project settings file that selects the gateway on its default public port and holds
// one opus pin whose JSON text is given verbatim, so that the pin can be a number or an array.
func pinRowsTSettings(opusJSON string) string {
	return `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764","ANTHROPIC_DEFAULT_OPUS_MODEL":` + opusJSON + `}}` + "\n"
}

// pinRowsTSkippedRow is an update of the opus override while the registered project holds an opus pin the
// gateway does not own. The sync skips the project and names the pin's value as shown; the project file
// keeps its bytes and mode and the new override is saved.
func pinRowsTSkippedRow(opusJSON, shown string) pinCLITRow {
	settings := pinRowsTSettings(opusJSON)
	return pinCLITRow{
		nodes: map[string]pinCLITNode{
			"state/wired-projects.json": {kind: pinCLITRegular, data: pinRowsTRegistry, mode: 0o600},
			pinRowsTSettingsFile:        {kind: pinCLITRegular, data: settings, mode: 0o600},
		},
		args: []string{"--opus", "claude-opus-6-1"},
		stdout: "skipped {base}/" + pinRowsTSettingsFile + ": ANTHROPIC_DEFAULT_OPUS_MODEL=" + shown + " (pin value is not gateway-owned)\n" +
			pinCLITSaved + pinCLITApplied,
		after: map[string]pinCLITNode{
			"state/pins.json":    {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
			pinRowsTSettingsFile: {kind: pinCLITRegular, data: settings, mode: 0o600},
		},
	}
}

// TestPinSkippedValueSpelling decides how a skipped line spells a pin value the gateway does not own: as
// JavaScript's String() spells the parsed value. A JSON number beyond the float range is Infinity or
// -Infinity, never null and never its digits as written, also as an element of an array; an array is its
// elements joined by commas; a large finite number takes the exponent form; a string is its own text.
func TestPinSkippedValueSpelling(t *testing.T) {
	tests := map[string]pinCLITRow{
		// Wrong: spells the overflowed number as Go's +Inf, as null, or as its digits as written.
		"success: a skipped number beyond the float range is spelled Infinity": pinRowsTSkippedRow(`1e400`, "Infinity"),
		// Wrong: drops the sign of an overflowed negative number and spells it Infinity.
		"success: a skipped negative number beyond the float range is spelled -Infinity": pinRowsTSkippedRow(`-1e400`, "-Infinity"),
		// Wrong: spells an array as its JSON text, or spells an overflowed element as null or as Go's +Inf
		// although the same number on its own is spelled Infinity.
		"success: a skipped array is spelled as its elements joined by commas": pinRowsTSkippedRow(`[1e400,5]`, "Infinity,5"),
		// Wrong: spells a finite number in plain decimal digits; from 1e21 on JavaScript uses the
		// exponent form, so the line differs from the digits the file holds.
		"success: a skipped large finite number is spelled in exponent form": pinRowsTSkippedRow(`1000000000000000000000`, "1e+21"),
		// Wrong: spells a string value as JSON, with its quotes.
		"success: a skipped string is spelled as its text": pinRowsTSkippedRow(`"my-opus-build"`, "my-opus-build"),
	}
	for name, row := range tests {
		t.Run(name, row.check)
	}
}
