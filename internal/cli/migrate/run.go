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

// Package migrate handles public migration refusal and retains the historical offline engine adapter.
package migrate

import (
	"context"
	"io"

	engine "github.com/zchee/claude-model-gateway/internal/migrate"
)

const usageLine = "usage: model-gateway migrate (--start | --keep-stopped | --rollback) [--sessions-closed]\n"

// Refuse validates public migration arguments without consulting the installation.
func Refuse(args []string, stderr io.Writer) int {
	if stderr == nil {
		stderr = io.Discard
	}
	if _, _, ok := parseArgs(args); !ok {
		_, _ = io.WriteString(stderr, usageLine)
		return 2
	}
	_, _ = io.WriteString(stderr, "model-gateway: migration is unavailable; keep using the Node plugin.\n")
	return 1
}

func parseArgs(args []string) (mode string, sessionsClosed, ok bool) {
	for _, arg := range args {
		switch arg {
		case "--start", "--keep-stopped", "--rollback":
			if mode != "" {
				return "", false, false
			}
			mode = arg
		case "--sessions-closed":
			if sessionsClosed {
				return "", false, false
			}
			sessionsClosed = true
		default:
			return "", false, false
		}
	}
	return mode, sessionsClosed, mode != ""
}

// Run parses and dispatches a historical offline migration request. The public command does not call it.
func Run(ctx context.Context, args []string, opts engine.Options, fx engine.Effects, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}

	mode, sessionsClosed, ok := parseArgs(args)
	if !ok {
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
