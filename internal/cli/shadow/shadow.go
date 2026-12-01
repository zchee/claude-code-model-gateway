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

// Package shadow dispatches the isolated shadow subcommands.
package shadow

import (
	"fmt"
	"io"

	policy "github.com/zchee/claude-code-model-gateway/internal/shadow"
)

const usageLine = "usage: model-gateway shadow (preflight | report)\n"

// Run handles exactly one shadow subcommand after the root has enforced shadow mode.
func Run(args []string, resources policy.Resources, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if len(args) != 1 {
		_, _ = fmt.Fprint(stderr, usageLine)
		return 2
	}
	switch args[0] {
	case "preflight":
		return policy.Preflight(resources, stdout, stderr)
	case "report":
		return policy.ReportFile(resources.StateRoot, stdout, stderr)
	default:
		_, _ = fmt.Fprint(stderr, usageLine)
		return 2
	}
}
