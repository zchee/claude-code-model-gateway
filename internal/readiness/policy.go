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

// Package readiness decides whether recovery applies to the effective Claude settings.
package readiness

import (
	json "encoding/json/v2"
	"os"
	"path/filepath"

	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

// compatBaseURL is the remote-control compatibility endpoint (lib/runtime.js:44,50).
const compatBaseURL = "http://api.anthropic.com"

// PluginID is the Go plugin identifier consulted in Claude settings for recovery enablement.
const PluginID = "model-gateway@claude-code-model-gateway"

// Settings contains the settings members consulted by the recovery policy. Non-boolean plugin entries do not participate.
type Settings struct {
	BaseURL        *string
	EnabledPlugins map[string]any
}

// PluginEnabled returns the first boolean entry for pluginID across settings, skipping non-boolean values.
func PluginEnabled(settings []Settings, pluginID string) (enabled, ok bool) {
	return pluginEnabled(settings, pluginID)
}

// ReadSettings reads the three Claude settings locations in precedence order (project local, project shared, user) into
// Settings values; missing, unreadable, or malformed files yield an empty Settings entry, and an empty cwd or home
// skips those locations.
func ReadSettings(cwd, home string) []Settings {
	var paths []string
	if cwd != "" {
		paths = append(paths,
			filepath.Join(cwd, ".claude", "settings.local.json"),
			filepath.Join(cwd, ".claude", "settings.json"),
		)
	}
	if home != "" {
		paths = append(paths, filepath.Join(home, ".claude", "settings.json"))
	}
	out := make([]Settings, 0, len(paths))
	for _, path := range paths {
		out = append(out, readSettingsFile(path))
	}
	return out
}

func readSettingsFile(path string) Settings {
	data, err := os.ReadFile(path)
	if err != nil {
		return Settings{}
	}
	wire, err := jsonx.DecodeWire(data)
	if err != nil || wire.Kind != '{' {
		return Settings{}
	}
	encoded, err := jsonx.EncodeWire(wire)
	if err != nil {
		return Settings{}
	}
	var doc map[string]any
	if err := json.Unmarshal(encoded, &doc); err != nil {
		return Settings{}
	}
	var out Settings
	if env, ok := doc["env"].(map[string]any); ok {
		if baseURL, ok := env["ANTHROPIC_BASE_URL"].(string); ok {
			out.BaseURL = &baseURL
		}
	}
	if plugins, ok := doc["enabledPlugins"].(map[string]any); ok {
		out.EnabledPlugins = plugins
	}
	return out
}

// Policy returns unwired, disabled, legacy or recover using settings in decreasing precedence order.
// Legacy means the effective base URL is the retired remote-control compatibility URL: the gateway owns it, but
// the port has no listener that serves it, so a healthy gateway is no evidence that such a session can reach
// it, and recovery does not apply.
func Policy(lookup config.LookupEnv, settings []Settings, pluginID string) string {
	// The launcher compares the raw port spelling, with no numeric conversion (lib/recovery-policy.js:29).
	endpoint, ok := recoveryEndpoint(lookup, settings)
	if !ok || (endpoint != "http://127.0.0.1:"+config.RecoveryPublicPort(lookup) && endpoint != compatBaseURL) {
		return "unwired"
	}
	if enabled, ok := pluginEnabled(settings, pluginID); ok && !enabled {
		return "disabled"
	}
	if endpoint == compatBaseURL {
		return "legacy"
	}
	return "recover"
}

// recoveryEndpoint prefers a process value, even an empty one, over the first settings file that defines one
// (lib/recovery-policy.js:22-25).
func recoveryEndpoint(lookup config.LookupEnv, settings []Settings) (string, bool) {
	if value := config.AnthropicBaseURL.Get(lookup); value != nil {
		return *value, true
	}
	for _, s := range settings {
		if s.BaseURL != nil {
			return *s.BaseURL, true
		}
	}
	return "", false
}

// pluginEnabled returns the first boolean entry for the plugin; other value types are skipped
// (lib/recovery-policy.js:17-20).
func pluginEnabled(settings []Settings, pluginID string) (enabled, ok bool) {
	for _, s := range settings {
		if v, isBool := s.EnabledPlugins[pluginID].(bool); isBool {
			return v, true
		}
	}
	return false, false
}
