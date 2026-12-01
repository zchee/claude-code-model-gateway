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

package readiness_test

import (
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/readiness"
)

// TestPluginEnablement decides the plugin-enablement part of the readiness policy for the plugin ID the caller
// passes. The settings slice is given in precedence order: local project file, shared project file, user file.
func TestPluginEnablement(t *testing.T) {
	const (
		newID     = "model-gateway@claude-code-model-gateway"
		retiredID = "model-gateway@eigenwise-toolshed"
		unrelated = "formatter@example-marketplace"
		loopback  = "http://127.0.0.1:18764"
		legacy    = "http://api.anthropic.com"
		foreign   = "https://example.invalid"
	)
	tests := map[string]struct {
		env      map[string]string
		settings []readiness.Settings
		pluginID string
		want     string
	}{
		// Rejects a policy that reads the retired marketplace ID, or the entry of an unrelated plugin, instead of
		// the caller's ID: either false entry would disable the gateway.
		"success: a false entry under the retired marketplace ID or an unrelated plugin does not disable": {
			settings: []readiness.Settings{{BaseURL: new(loopback), EnabledPlugins: map[string]any{retiredID: false, unrelated: false}}},
			pluginID: newID,
			want:     "recover",
		},
		// Rejects a policy that lets a true entry under the retired marketplace ID re-enable the gateway, as if
		// the old ID were an alias of the new one.
		"success: a true entry under another ID does not override the caller's false": {
			settings: []readiness.Settings{
				{BaseURL: new(loopback), EnabledPlugins: map[string]any{retiredID: true, unrelated: true}},
				{EnabledPlugins: map[string]any{newID: false}},
			},
			pluginID: newID,
			want:     "disabled",
		},
		// Rejects a policy where any true entry for the plugin enables it wherever it appears, so that a later
		// file's true overrides an earlier file's false.
		"success: an earlier false wins over a later true": {
			settings: []readiness.Settings{
				{BaseURL: new(loopback), EnabledPlugins: map[string]any{newID: false}},
				{},
				{EnabledPlugins: map[string]any{newID: true}},
			},
			pluginID: newID,
			want:     "disabled",
		},
		// Rejects a policy that scans the files in another order (local, then user, then shared), so that the
		// user file's false is found before the shared file's true.
		"success: a shared true wins over a user false": {
			settings: []readiness.Settings{
				{BaseURL: new(loopback)},
				{EnabledPlugins: map[string]any{newID: true}},
				{EnabledPlugins: map[string]any{newID: false}},
			},
			pluginID: newID,
			want:     "recover",
		},
		// Rejects a policy that consults only the project files and ignores a boolean that first appears in
		// the user file.
		"success: a false that first appears in the user file disables": {
			settings: []readiness.Settings{
				{BaseURL: new(loopback)},
				{},
				{EnabledPlugins: map[string]any{newID: false}},
			},
			pluginID: newID,
			want:     "disabled",
		},
		// Rejects a policy that reads a non-boolean entry (a string, a number or null) as false instead of
		// skipping it; with no boolean anywhere the plugin counts as enabled.
		"success: non-boolean entries are skipped and do not disable": {
			settings: []readiness.Settings{
				{BaseURL: new(loopback), EnabledPlugins: map[string]any{newID: "false"}},
				{EnabledPlugins: map[string]any{newID: float64(0)}},
				{EnabledPlugins: map[string]any{newID: nil}},
			},
			pluginID: newID,
			want:     "recover",
		},
		// Rejects a policy that stops at a number or null entry and treats it as enabled instead of skipping it
		// on to the user file's false.
		"success: number and null entries are skipped on to a later false": {
			settings: []readiness.Settings{
				{BaseURL: new(loopback), EnabledPlugins: map[string]any{newID: float64(0)}},
				{EnabledPlugins: map[string]any{newID: nil}},
				{EnabledPlugins: map[string]any{newID: false}},
			},
			pluginID: newID,
			want:     "disabled",
		},
		// Rejects a policy that checks the legacy endpoint before enablement, so that an explicit disable on
		// the legacy endpoint reports legacy.
		"success: an explicit false on the legacy endpoint disables": {
			settings: []readiness.Settings{{BaseURL: new(legacy), EnabledPlugins: map[string]any{newID: false}}},
			pluginID: newID,
			want:     "disabled",
		},
		// Rejects a policy that applies an explicit false to any configured endpoint and reports unwired only
		// when no base URL is set at all.
		"success: a foreign endpoint stays unwired when the entry is false": {
			settings: []readiness.Settings{{BaseURL: new(foreign), EnabledPlugins: map[string]any{newID: false}}},
			pluginID: newID,
			want:     "unwired",
		},
		// Rejects a policy that normalizes the URL (dropping a trailing slash) before comparing it with the
		// loopback endpoint; only the raw spelling is recognized.
		"success: a loopback spelling with a trailing slash stays unwired when the entry is false": {
			settings: []readiness.Settings{{BaseURL: new(loopback + "/"), EnabledPlugins: map[string]any{newID: false}}},
			pluginID: newID,
			want:     "unwired",
		},
		// Rejects a policy that recognizes the legacy host under another scheme; only the exact legacy URL is
		// recognized.
		"success: the legacy host over https stays unwired when the entry is false": {
			settings: []readiness.Settings{{BaseURL: new("https://api.anthropic.com"), EnabledPlugins: map[string]any{newID: false}}},
			pluginID: newID,
			want:     "unwired",
		},
		// Rejects a policy where a base URL in a settings file wins over a non-empty process base URL.
		"success: a process base URL wins over a foreign settings URL": {
			env:      map[string]string{"ANTHROPIC_BASE_URL": loopback},
			settings: []readiness.Settings{{BaseURL: new(foreign), EnabledPlugins: map[string]any{newID: false}}},
			pluginID: newID,
			want:     "disabled",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			lookup := func(key string) (string, bool) { v, ok := tt.env[key]; return v, ok }
			got, recovered := plugPolicyTCall(lookup, tt.settings, tt.pluginID)
			if recovered != nil {
				t.Fatalf("policy panicked: %v", recovered)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("policy for %q (-want +got): %s", tt.pluginID, diff)
			}
		})
	}
}

// plugPolicyTCall runs the policy and returns a panic instead of propagating it, so that a panicking
// implementation fails only the row that triggered it.
func plugPolicyTCall(lookup func(string) (string, bool), settings []readiness.Settings, pluginID string) (got string, recovered any) {
	defer func() { recovered = recover() }()
	return readiness.Policy(lookup, settings, pluginID), nil
}
