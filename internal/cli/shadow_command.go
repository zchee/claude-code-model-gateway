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
	"net/http"

	"github.com/zchee/claude-code-model-gateway/internal/shadow"
)

// runShadowGate enforces shadow-mode command eligibility and dispatches shadow subcommands before ordinary root setup.
func runShadowGate(args []string, _ io.Reader, _, _ io.Writer, p Process) (handled bool, status int) {
	if !shadow.Enabled(p.Lookup) && (len(args) == 0 || args[0] != "shadow") {
		return false, 0
	}
	panic("not implemented")
}

// ShadowHealth queries /healthz once for a shadow status or doctor invocation and writes the formatted status line.
func ShadowHealth(ctx context.Context, verb string, jsonOutput bool, baseURL string, client *http.Client, stdout, stderr io.Writer) int {
	panic("not implemented")
}
