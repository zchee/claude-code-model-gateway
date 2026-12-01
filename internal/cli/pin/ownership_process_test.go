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

//go:build process

package pin_test

import "testing"

// pinCLITRegistry registers the one project the ownership rows wire.
const pinCLITRegistry = `{"projects":["{base}/proj"]}` + "\n"

// pinCLITHistory is a detection document whose only opus history is one retired value.
const pinCLITHistory = `{"cliVersion":"2.1.0","updatedAt":1,"pins":{},"detectedFor":{},"retired":{"opus":["claude-opus-5-2[1m]"]},"catalogPins":{}}` + "\n"

// pinCLITProjectSettings is the settings file of the registered project.
const pinCLITProjectSettings = "proj/.claude/settings.local.json"

// TestPinAppliesPreviousOwnership decides which project pins a pin change may replace: those the
// gateway owned before the change, through an override that the change removes or replaces, or through
// the detection history; never a value the user typed, even when it equals the new override. It starts
// no process and touches only files below its own directory.
func TestPinAppliesPreviousOwnership(t *testing.T) {
	tests := map[string]pinCLITRow{
		// Wrong: takes ownership after the change, when the reset override no longer makes the old
		// value the gateway's, and so skips the project.
		"success: a reset alias replaces the old override the project holds": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":           {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
				"state/wired-projects.json": {kind: pinCLITRegular, data: pinCLITRegistry, mode: 0o600},
				pinCLITProjectSettings:      {kind: pinCLITRegular, data: pinCLITWiredSettings("claude-opus-6-0"), mode: 0o600},
			},
			args:   []string{"--opus", "default"},
			stdout: "updated gateway pins in {base}/" + pinCLITProjectSettings + "\n" + pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{}\n", mode: 0o600},
			},
			env: map[string]map[string]string{
				pinCLITProjectSettings: {
					"ANTHROPIC_BASE_URL":           "http://127.0.0.1:18764",
					"ANTHROPIC_DEFAULT_OPUS_MODEL": "claude-opus-5-5[1m]",
				},
			},
		},
		// Wrong: takes ownership after the change, when the replaced override no longer makes the old
		// value the gateway's, and so skips the project.
		"success: a new override replaces the old override the project holds": {
			nodes: map[string]pinCLITNode{
				"state/pins.json":           {kind: pinCLITRegular, data: `{"opus":"claude-opus-6-0"}` + "\n", mode: 0o600},
				"state/wired-projects.json": {kind: pinCLITRegular, data: pinCLITRegistry, mode: 0o600},
				pinCLITProjectSettings:      {kind: pinCLITRegular, data: pinCLITWiredSettings("claude-opus-6-0"), mode: 0o600},
			},
			args:   []string{"--opus", "claude-opus-6-1"},
			stdout: "updated gateway pins in {base}/" + pinCLITProjectSettings + "\n" + pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/pins.json": {kind: pinCLITRegular, data: "{\n  \"opus\": \"claude-opus-6-1\"\n}\n", mode: 0o600},
			},
			env: map[string]map[string]string{
				pinCLITProjectSettings: {
					"ANTHROPIC_BASE_URL":           "http://127.0.0.1:18764",
					"ANTHROPIC_DEFAULT_OPUS_MODEL": "claude-opus-6-1",
				},
			},
		},
		// Wrong: takes ownership from the overrides and shipped pins alone, ignoring the detection
		// history, and so skips a project holding a pin an earlier detection wrote; or rewrites or
		// erases the detection document, which the update must leave byte for byte.
		"success: a value owned through the detection history is replaced": {
			nodes: map[string]pinCLITNode{
				"state/detected-pins.json":  {kind: pinCLITRegular, data: pinCLITHistory, mode: 0o600},
				"state/wired-projects.json": {kind: pinCLITRegular, data: pinCLITRegistry, mode: 0o600},
				pinCLITProjectSettings:      {kind: pinCLITRegular, data: pinCLITWiredSettings("claude-opus-5-2[1m]"), mode: 0o600},
			},
			args:   []string{"--opus", "claude-opus-6-1"},
			stdout: "updated gateway pins in {base}/" + pinCLITProjectSettings + "\n" + pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				"state/detected-pins.json": {kind: pinCLITRegular, data: pinCLITHistory, mode: 0o600},
			},
			env: map[string]map[string]string{
				pinCLITProjectSettings: {
					"ANTHROPIC_BASE_URL":           "http://127.0.0.1:18764",
					"ANTHROPIC_DEFAULT_OPUS_MODEL": "claude-opus-6-1",
				},
			},
		},
		// Wrong: replaces registered project pins without checking that the gateway owns them.
		"success: a personal pin is skipped and its file left unchanged": {
			nodes: map[string]pinCLITNode{
				"state/wired-projects.json": {kind: pinCLITRegular, data: pinCLITRegistry, mode: 0o600},
				pinCLITProjectSettings:      {kind: pinCLITRegular, data: pinCLITWiredSettings("my-opus-build"), mode: 0o600},
			},
			args: []string{"--opus", "claude-opus-6-1"},
			stdout: "skipped {base}/" + pinCLITProjectSettings + ": ANTHROPIC_DEFAULT_OPUS_MODEL=my-opus-build (pin value is not gateway-owned)\n" +
				pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				pinCLITProjectSettings: {kind: pinCLITRegular, data: pinCLITWiredSettings("my-opus-build"), mode: 0o600},
			},
		},
		// Wrong: takes ownership after the change, when the new override makes the user's own value
		// look like the gateway's, and so rewrites the project's other pins.
		"success: a personal pin equal to the new override still keeps the project unchanged": {
			nodes: map[string]pinCLITNode{
				"state/wired-projects.json": {kind: pinCLITRegular, data: pinCLITRegistry, mode: 0o600},
				pinCLITProjectSettings: {
					kind: pinCLITRegular,
					data: `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764","ANTHROPIC_DEFAULT_OPUS_MODEL":"claude-opus-6-1","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5[1m]"}}` + "\n",
					mode: 0o600,
				},
			},
			args: []string{"--opus", "claude-opus-6-1"},
			stdout: "skipped {base}/" + pinCLITProjectSettings + ": ANTHROPIC_DEFAULT_OPUS_MODEL=claude-opus-6-1 (pin value is not gateway-owned)\n" +
				pinCLITSaved + pinCLITApplied,
			after: map[string]pinCLITNode{
				pinCLITProjectSettings: {
					kind: pinCLITRegular,
					data: `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764","ANTHROPIC_DEFAULT_OPUS_MODEL":"claude-opus-6-1","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5[1m]"}}` + "\n",
					mode: 0o600,
				},
			},
		},
	}
	for name, row := range tests {
		t.Run(name, row.check)
	}
}
