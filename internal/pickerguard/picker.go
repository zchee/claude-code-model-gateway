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

package pickerguard

import (
	"context"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/pins"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

// Options describes the running CLI, its environment and the isolated picker probe budget.
type Options struct {
	Executable string
	Environ    []string
	GatewayEnv []pins.Entry
	Routes     route.Snapshot
	TempDir    string
	Timeout    time.Duration
}

// Failure identifies one family whose effective picker target differs from the native listing.
type Failure struct {
	Family   string  `json:"family"`
	Expected string  `json:"expected"`
	Actual   *string `json:"actual"`
}

// Result represents either a verified comparison or an unverified probe.
type Result struct {
	Unverified  string    `json:"unverified,omitzero"`
	Failures    []Failure `json:"failures,omitzero"`
	Previous    []string  `json:"previous,omitzero"`
	GatewayRows int       `json:"gatewayRows,omitzero"`
}

// Compare compares two verified listings without spawning a CLI.
func Compare(native, gateway []Row, routes route.Snapshot) Result { panic("not implemented") }

// Row supplies the three distinct fields consulted by the picker comparison.
type Row struct {
	Value         string
	DisplayName   string
	ResolvedModel *string
}

// Run compares both picker listings without sending an inference request.
func Run(ctx context.Context, opts Options) Result { panic("not implemented") }

// ForCLI reuses or replaces the recorded verdict for a known CLI version.
func ForCLI(ctx context.Context, opts Options, file, cliVersion string) (*Result, error) {
	panic("not implemented")
}

// Lines formats failure-only or full report lines without trailing line endings.
func Lines(result Result, failuresOnly bool) []string { panic("not implemented") }
