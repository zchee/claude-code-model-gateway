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

package serveshim

import (
	"context"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// chooseRestart decides the launch a restart request body asks for; it only decides and commits nothing.
//
// A body that names no candidate keeps the current choice and inspects nothing. A named candidate is inspected and
// judged against the configured launch, the current choice, the stable binary under the gateway home as inspected for
// this request (or none) and the effective user. A stable candidate is accepted only once its version command, run
// with the same bounds as the configured executable's, reported its version and a second inspection found the same
// file. ctx is derived from the stop context, never from the requester's. Every failure of an adapter is wrapped to
// match workerproc.ErrCandidate.
func (s *shim) chooseRestart(ctx context.Context, body []byte) (workerproc.Launch, error) {
	panic("not implemented")
}
