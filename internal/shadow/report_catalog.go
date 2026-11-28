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

package shadow

import (
	"sync"

	"github.com/zchee/claude-code-model-gateway/internal/policy"
)

// Model recognition for the report. The reader has no live listing: it reads only the evidence file, so it
// judges identifiers against the gateway's own model table through the routing policy with its default
// windows and no listed proxy routes. A model that only a live listing would name is therefore not recognized.

// reportResolver is the routing policy without listed routes or measured windows.
var reportResolver policy.Resolver

// reportCodexRows holds the backend IDs of the Codex rows of the model table, without the default row that
// stands for every Codex model the table does not list.
var reportCodexRows = sync.OnceValue(func() map[string]bool {
	rows := make(map[string]bool)
	for _, m := range policy.Rows() {
		if m.Backend == "codex" && m.BackendID != "default" {
			rows[m.BackendID] = true
		}
	}
	return rows
})

// reportCodexModel reports whether a submitted model is a Codex model of the table. The model must be written
// as a backend ID, not as a picker spelling, and a service-tier spelling counts for the row it shares its
// window with; a gpt- identifier that only the default row would cover is not recognized.
func reportCodexModel(model *string) bool {
	if model == nil || reportResolver.BackendID(*model) != *model {
		return false
	}
	return reportCodexRows()[reportResolver.WindowModelID(*model)]
}

// reportNativeRow is the backend ID of the table's native passthrough row, which selects the native backend and
// names no model.
var reportNativeRow = sync.OnceValue(func() string {
	for _, m := range policy.Rows() {
		if m.Backend == "anthropic" {
			return m.BackendID
		}
	}
	return ""
})

// reportAnthropicModel reports whether a submitted model is a native Anthropic model. The table holds one native
// passthrough row that lists no model IDs, and the gateway treats a claude- model that no gateway row claims as
// native; exactly those models are recognized here. For the native backend the reader can only check the name's
// form against the gateway's table: it reads the evidence file alone and cannot check the upstream catalog,
// which the recorder consults when it writes a name and records an unrecognized one as null. The passthrough
// row's own backend ID and its picker alias select the backend and name no model, so they are not recognized,
// and neither is a picker spelling of a proxy or Grok model or any identifier without the claude- prefix.
func reportAnthropicModel(model *string) bool {
	if model == nil {
		return false
	}
	m := reportResolver.Resolve(*model)
	return m != nil && m.Backend == "anthropic" && m.BackendID != reportNativeRow()
}

// reportModelKey reports whether a model-state identifier is the canonical key the worker derives through the
// window model ID (so a service-tier spelling, which shares its base model's latch, is not one) and names a model
// for which the sentry keeps state: a table row, or a Codex model under the default row, whose policy has a
// compaction trigger.
func reportModelKey(key string) bool {
	if reportResolver.WindowModelID(key) != key {
		return false
	}
	s, err := policy.EffectiveSentry(reportResolver.ResolveBackend(key), 0, 0, 0)
	return err == nil && s != nil
}

// reportRoute is a stated route: a backend and its provider, empty when the provider is null.
type reportRoute struct{ backend, provider string }

// reportStatedRoute returns the route that routing fields state.
func reportStatedRoute(backend string, provider *string) reportRoute {
	if provider == nil {
		return reportRoute{backend: backend}
	}
	return reportRoute{backend: backend, provider: *provider}
}

// reportValidRoute reports whether a route is one the gateway has: a native backend without a provider, or the
// proxy with its Codex or other provider. It does not depend on the model.
func reportValidRoute(route reportRoute) bool {
	switch route {
	case reportRoute{"anthropic", ""}, reportRoute{"grok", ""}, reportRoute{"local", ""},
		reportRoute{"proxy", "codex"}, reportRoute{"proxy", "other"}:
		return true
	}
	return false
}

// reportRowRoutes maps each spelling that identifies a specific model row of the table, its backend ID and its
// explicit picker alias, to the route that serves the row: a Codex row through the proxy's Codex provider, a row
// the policy serves natively on the Grok backend (a Grok row without a transport) there without a provider, and
// every other row through the proxy's other provider. The Codex default row and the native passthrough row are
// generic fallbacks, not specific model rows.
var reportRowRoutes = sync.OnceValue(func() map[string]reportRoute {
	rows := make(map[string]reportRoute)
	for _, m := range policy.Rows() {
		var route reportRoute
		switch {
		case m.BackendID == "default" || m.Backend == "anthropic":
			continue
		case m.Backend == "codex":
			route = reportRoute{"proxy", "codex"}
		case m.Backend == "grok" && m.Transport == "":
			route = reportRoute{"grok", ""}
		default:
			route = reportRoute{"proxy", "other"}
		}
		rows[m.BackendID] = route
		if m.PickerAlias != "" {
			rows[m.PickerAlias] = route
		}
	}
	return rows
})

// reportSelector reports whether a model names the native passthrough row itself, through its backend ID or its
// picker alias: a selector of the backend, not a model.
func reportSelector(model string) bool {
	m := reportResolver.Resolve(model)
	return m != nil && m.Backend == "anthropic" && m.BackendID == reportNativeRow()
}

// reportUsable reports whether routing fields can be session evidence: the stated route is valid, the model is not
// a native passthrough selector, and a model that identifies a specific row of the table (by its backend ID, its
// explicit picker alias, or a recognized Codex tier counting for its row) names a row served on the stated route. A null model, or a model in no specific row, such
// as one only a live listing names, creates no contradiction by itself and never excuses an invalid route.
func reportUsable(backend string, provider, model *string) bool {
	route := reportStatedRoute(backend, provider)
	if !reportValidRoute(route) {
		return false
	}
	if model == nil {
		return true
	}
	if reportSelector(*model) {
		return false
	}
	if reportCodexModel(model) {
		return route == reportRoute{"proxy", "codex"}
	}
	if row, ok := reportRowRoutes()[*model]; ok {
		return row == route
	}
	return true
}
