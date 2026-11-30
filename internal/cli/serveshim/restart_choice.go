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
	"fmt"
	"os"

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
	path, err := workerproc.ParseRestart(body)
	if err != nil {
		return workerproc.Launch{}, err
	}
	s.mu.Lock()
	rule := workerproc.RestartRule{Configured: s.configured, Current: s.choice, UID: os.Geteuid()}
	s.mu.Unlock()
	if path == "" {
		return rule.Current, nil
	}
	before, err := inspect(path)
	if err != nil {
		return workerproc.Launch{}, refuseAdapter("inspect the candidate", err)
	}
	if s.stable != "" {
		// A stable binary that is missing or cannot be inspected is no stable binary for this request.
		if stable, err := inspect(s.stable); err == nil {
			rule.Stable = stable
		}
	}
	launch, needVersion, err := rule.Judge(before)
	if err != nil || !needVersion {
		return launch, err
	}
	// A stop that came first runs no version command.
	if err := ctx.Err(); err != nil {
		return workerproc.Launch{}, refuseAdapter("run the stable binary's version command", err)
	}
	output, err := readVersion(ctx, before.Image.Path, s.env.entries)
	if err != nil {
		return workerproc.Launch{}, refuseAdapter("run the stable binary's version command", err)
	}
	after, err := inspect(path)
	if err != nil {
		return workerproc.Launch{}, refuseAdapter("inspect the candidate again", err)
	}
	return rule.AcceptVersion(before, output, after)
}

// refuseAdapter is the refusal of a restart candidate whose evidence could not be gathered: it matches
// workerproc.ErrCandidate and wraps the adapter's failure.
func refuseAdapter(what string, err error) error {
	return fmt.Errorf("%w: could not %s: %w", workerproc.ErrCandidate, what, err)
}
