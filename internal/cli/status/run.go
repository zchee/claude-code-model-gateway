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

// Package status implements the model-gateway status command.
package status

import (
	"context"
	"io"
	"strings"

	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	statuscore "github.com/zchee/claude-code-model-gateway/internal/status"
)

// sampleFunc takes the one sample a status report is formatted from. It has the signature of internal/status.Read,
// the approved reader.
type sampleFunc func(ctx context.Context, call cmdctx.Call) (statuscore.Snapshot, error)

// sampleKey is the private context key under which only a test supplies a sampleFunc; no production caller sets it.
//
// Run reads the key once, from the context it was given. Without a sampleFunc under the key, Run takes its sample with
// internal/status.Read, passing its own context and call unchanged. The sample, injected or read, is passed unchanged
// and once to internal/status.Report with the same call, and everything after the sample is one code path whichever
// source supplied it. Run makes no probe, request or connection of its own, promotes or reads no record, writes no file
// and leaves no goroutine running when it returns.
type sampleKey struct{}

// Run reports the gateway's status and returns one when Codex is not ready.
func Run(ctx context.Context, call cmdctx.Call) int {
	// fail writes one diagnostic line, the command's prefix and the cause, and returns the exit status. Some causes
	// already carry the prefix; it is printed once. A line break inside a cause would split the diagnostic, so each one
	// becomes a space. Whatever the report already wrote to the log stays there.
	fail := func(err error) int {
		cause := strings.TrimPrefix(err.Error(), "model-gateway: ")
		cause = strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ").Replace(cause)
		_, _ = io.WriteString(call.Streams.Error, "model-gateway: "+cause+"\n")
		return 1
	}

	sample, injected := ctx.Value(sampleKey{}).(sampleFunc)
	if !injected || sample == nil {
		sample = statuscore.Read
	}
	snapshot, err := sample(ctx, call)
	if err != nil {
		return fail(err)
	}
	if err := statuscore.Report(call, snapshot); err != nil {
		return fail(err)
	}
	if !snapshot.Codex.Ready {
		return 1
	}
	return 0
}
