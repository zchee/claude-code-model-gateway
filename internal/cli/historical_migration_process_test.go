// Copyright 2026 The claude-model-gateway Authors.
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

//go:build process && (darwin || linux)

package cli

import (
	"context"
	"io"

	climigrate "github.com/zchee/claude-model-gateway/internal/cli/migrate"
)

// RunHistoricalMigrationForTest exercises the historical engine wiring without entering public command dispatch.
func RunHistoricalMigrationForTest(ctx context.Context, args []string, stdout, stderr io.Writer, p Process) int {
	opts := buildMigrateOptions(p)
	return climigrate.Run(ctx, args, opts, buildMigrateEffects(p, opts), stdout, stderr)
}
