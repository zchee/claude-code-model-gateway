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

package pins

import (
	"context"
	"time"
)

// ProbeOptions identifies the executable, isolated environment and state file for alias detection.
type ProbeOptions struct {
	Executable string
	Environ    []string
	StateDir   string
	Timeout    time.Duration
	TTL        time.Duration
}

// ReadInputs loads complete normalized CLI pin state, including retirement history and native catalog candidates.
func ReadInputs(stateDir string) (Inputs, error) { panic("not implemented") }

// WriteOverrides applies ordered alias assignments or the literal default reset in one atomic replacement.
func WriteOverrides(stateDir string, edits []Entry) error { panic("not implemented") }

// RefreshCatalogPins persists usable native catalog defaults without advancing the CLI detection timestamp.
func RefreshCatalogPins(stateDir string) (Cache, error) { panic("not implemented") }

// RefreshDetected refreshes eligible aliases, retaining the previous cache on an advisory probe failure.
func RefreshDetected(ctx context.Context, opts ProbeOptions, force bool) (Cache, error) {
	panic("not implemented")
}
