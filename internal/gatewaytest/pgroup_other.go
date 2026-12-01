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

//go:build !unix

package gatewaytest

import (
	"context"
	"os/exec"
)

type pgroupRunResult struct {
	started       bool
	canceledByCmd bool
	err           error
}

func runCommandWithProcessGroup(ctx context.Context, cmd *exec.Cmd) pgroupRunResult {
	if err := cmd.Start(); err != nil {
		return pgroupRunResult{err: err}
	}
	process := cmd.Process
	stop := context.AfterFunc(ctx, func() { _ = process.Kill() })
	err := cmd.Wait()
	_ = stop()
	return pgroupRunResult{started: true, err: err}
}
