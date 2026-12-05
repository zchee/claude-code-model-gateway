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

package cli

import (
	"context"
	"io"
)

// RunProcessContext dispatches argv like RunProcess, with ctx as the command's context: cancelling ctx ends a
// migration at its next cancellation point.
func RunProcessContext(ctx context.Context, argv []string, stdin io.Reader, stdout, stderr io.Writer, p Process) int {
	return runProcessContext(ctx, argv, stdin, stdout, stderr, p, sourceCommands())
}
