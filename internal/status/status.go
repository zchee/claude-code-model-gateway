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

package status

import (
	"context"
	"io"
	"strings"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/readiness"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

// Snapshot records the jointly observed shim state and Codex readiness for one report.
type Snapshot struct {
	Shim  shimstate.Shim
	Codex readiness.CodexReadiness
}

// Read samples shim state and the local proxy/auth checks for the status report.
func Read(ctx context.Context, call cmdctx.Call) (Snapshot, error) {
	in, err := sampleInputs(call)
	if err != nil {
		return Snapshot{}, err
	}
	return in.sample(ctx)
}

// Report formats a previously sampled status and does not repeat health or auth probes.
func Report(call cmdctx.Call, snapshot Snapshot) error {
	lines, err := reportLines(call, snapshot)
	if len(lines) != 0 {
		if _, werr := io.WriteString(call.Streams.Log, strings.Join(lines, "\n")+"\n"); werr != nil && err == nil {
			err = werr
		}
	}
	return err
}
