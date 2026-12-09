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

// Package wiring manages the gateway's entries in Claude settings and project registrations.
package wiring

import (
	"io/fs"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/config"
	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

// Entry is one environment entry in gateway settings order.
type Entry struct{ Key, Value string }

// Pins supplies alias and picker entries in source order, with their historical owned values.
// Current determines traversal order; Owned is only used for per-key lookup.
type Pins struct {
	Current []Entry
	Owned   map[string][]string
}

// Store resolves project and user settings without consulting the process environment.
// Replace is a byte-only test seam: when non-nil, it wraps the settings replacement operation and
// derives existence and file identity on its own. Production writes leave Replace nil and call
// atomicfile.ReplaceSettingsInfo, or atomicfile.ReplaceSettingsInfoChecked when a write vetoes at the final check,
// directly on the opened target. observeSettingsWrite, nil in production, is told that a write of file reached a
// point; it returns nothing and receives no bytes, so it cannot approve, replace or suppress a check.
type Store struct {
	Paths                paths.Resolver
	Project              string
	Lookup               config.LookupEnv
	Pins                 Pins
	Replace              func(string, func([]byte) ([]byte, error)) error
	replaceSettingsInfo  func(string, func([]byte, fs.FileInfo) ([]byte, error)) error
	observeSettingsWrite func(file string, point settingsWritePoint)
	// registryWriter, when non-nil, replaces writeRegistry for this store's registry replacements, so that the
	// package's tests can observe and hold one; nil selects writeRegistry.
	registryWriter func(file string, projects []string) error
	anchor         *configanchor.Anchor
	bindings       *atomicfile.SettingsBindings
}

// WithSettingsBindings retains the same settings authority across copies of the store.
func (s Store) WithSettingsBindings(b *atomicfile.SettingsBindings) Store {
	s.bindings = b
	return s
}

// WithConfigAnchor scopes writes to the current operation's configuration observation.
func (s Store) WithConfigAnchor(anchor *configanchor.Anchor) Store {
	s.anchor = anchor
	return s
}

// Definition identifies a base URL and the file or environment that supplied it.
type Definition struct{ Source, File, Value string }

// Resolution lists the winning definition and those it shadows, highest precedence first.
type Resolution struct {
	Winner   *Definition
	Shadowed []Definition
}

// Wiring names the writable scope and the source of an observed gateway mode.
type Wiring struct{ Scope, Mode, Source, File string }

// Health describes the compatibility observations supplied by the gateway health check.
type Health struct {
	HostsDetected, Port80Bound bool
	HostsLine, Reason          string
}

// ModeResult records the verified mode, health observations and whether settings changed.
type ModeResult struct {
	Mode    string
	Compat  Health
	Changed bool
}

// Registration identifies a locally wired project and its settings.
type Registration struct{ Project, File, Value string }

// Pruned describes a registry directory that no longer exists.
type Pruned struct{ Project, Reason string }

// Disagreement describes a registered pin. Present differentiates JSON null from an absent key.
// Composite values (objects and arrays) and strings containing unpaired UTF-16 surrogates are retained
// as jsonx.WireValue until serialization so wire member order and UTF-16 code units survive intact.
type Disagreement struct {
	Registration
	Key, Expected string
	Stale         any
	Present       bool
}

// Skipped identifies a settings file or key a synchronization could not update.
// Composite values (objects and arrays) and strings containing unpaired UTF-16 surrogates are retained
// as jsonx.WireValue until serialization so wire member order and UTF-16 code units survive intact.
type Skipped struct {
	File, Key, Reason string
	Value             any
}

// Changes lists updated settings files, skipped files and missing registered projects in input order.
type Changes struct {
	Changed []string
	Skipped []Skipped
	Pruned  []Pruned
}
