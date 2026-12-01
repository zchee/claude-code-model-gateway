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

package migrate

import (
	"context"
	"errors"
	"io"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// ErrLegacy indicates that ordinary publication must wait for an offline migration.
var ErrLegacy = errors.New("legacy installation; run migrate")

// Options contains injected absolute paths and the selected end state.
type Options struct {
	Home, ProjectDir, StateDir, StableBinary, SourceBinary, PluginRoot, Version, EndState string
	SessionsClosed                                                                        bool
}

// Snapshot names the settings, installed legacy CLI and ordered read-only findings.
type Snapshot struct {
	Settings []string
	NodeCLI  string
	Findings []string
}

// Effects supplies generation-bound operations and owned settings edits.
type Effects struct {
	Check        func(context.Context, Options, string) (Snapshot, error)
	HookImage    func(string, []byte) ([]byte, error)
	RestoreHooks func(string, []byte, []byte, []byte) ([]byte, bool, error)
	Install      func(ctx context.Context, sourceBinary, stableBinary, journalDir string) error
	Start        func(ctx context.Context, generation, journalDir string) error
	Observe      func(ctx context.Context, generation, journalDir string) (string, procinfo.Record, error)
	Stop         func(ctx context.Context, expected procinfo.Record) error
}

// Forward applies or resumes a selected end state.
func Forward(ctx context.Context, o Options, fx Effects, out, errOut io.Writer) int {
	panic("not implemented")
}

// Rollback reverses the latest migration without starting either runtime.
func Rollback(ctx context.Context, o Options, fx Effects, out, errOut io.Writer) int {
	panic("not implemented")
}
