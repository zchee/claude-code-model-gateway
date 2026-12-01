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

// Package migrate implements the offline model-gateway migrate command.
package migrate

import (
	"context"
	"io"

	engine "github.com/zchee/claude-code-model-gateway/internal/migrate"
)

const usageLine = "usage: model-gateway migrate (--start | --keep-stopped | --rollback) [--sessions-closed]\n"

// Run parses one offline migration request and dispatches it to the selected engine operation.
func Run(ctx context.Context, args []string, opts engine.Options, fx engine.Effects, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}

	var mode string
	sessionsClosed := false
	for _, arg := range args {
		switch arg {
		case "--start", "--keep-stopped", "--rollback":
			if mode != "" {
				_, _ = io.WriteString(stderr, usageLine)
				return 2
			}
			mode = arg
		case "--sessions-closed":
			if sessionsClosed {
				_, _ = io.WriteString(stderr, usageLine)
				return 2
			}
			sessionsClosed = true
		default:
			_, _ = io.WriteString(stderr, usageLine)
			return 2
		}
	}
	if mode == "" {
		_, _ = io.WriteString(stderr, usageLine)
		return 2
	}

	callOpts := opts
	callOpts.SessionsClosed = sessionsClosed
	if mode == "--rollback" {
		return engine.Rollback(ctx, callOpts, fx, stdout, stderr)
	}
	if mode == "--start" {
		callOpts.EndState = "start"
	} else {
		callOpts.EndState = "keep-stopped"
	}
	return engine.Forward(ctx, callOpts, fx, stdout, stderr)
}
