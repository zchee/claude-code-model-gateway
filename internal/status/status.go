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

// ReadOnly samples as Read does but changes nothing it observes, for a diagnostic: the public port's holder is
// classified without the record store's exclusion and without repairing its decimal mirror, an unowned port's guardian
// record is read without the exclusion, and a record whose process is gone is neither retired nor reported.
//
// The proxy check's one /v1/models request is also the caller's listing of that endpoint: it is made within listing's
// bounds without following a redirect, and its answer is returned beside the snapshot, so the caller never asks the
// endpoint again (readiness.ProbeProxyAndAuthAnswer). The answer is the zero answer when no request was attempted.
func ReadOnly(ctx context.Context, call cmdctx.Call, listing readiness.ListingBudget) (Snapshot, readiness.ProxyModelsAnswer, error) {
	in, err := sampleInputs(call)
	if err != nil {
		return Snapshot{}, readiness.ProxyModelsAnswer{}, err
	}
	in.shim.ReadOnly, in.shim.Warn = true, nil
	in.listing = &listing
	return in.sampleAnswer(ctx)
}

// Report formats a previously sampled status and does not repeat health or auth probes.
func Report(call cmdctx.Call, snapshot Snapshot) error {
	return ReportWith(call, snapshot, ReportOptions{})
}

// ReportOptions selects what a caller that renders some of the facts itself leaves out of the status report. The
// zero value is Report.
type ReportOptions struct {
	// NoRecovery leaves out the recovery sentence that the Codex readiness state selects.
	NoRecovery bool
	// NoOwnership leaves out the notes on the public port's holder (OwnershipLines).
	NoOwnership bool
	// NoPinCommand keeps an outdated override's notice as a fact and leaves out the pin command it names.
	NoPinCommand bool
	// OneLine escapes every line break and other control character inside a line (OneLine), so that each line of
	// the report stays one physical line.
	OneLine bool
}

// ReportWith formats a previously sampled status as Report does, leaving out what opts names.
func ReportWith(call cmdctx.Call, snapshot Snapshot, opts ReportOptions) error {
	lines, err := reportLines(call, snapshot, opts)
	if opts.OneLine {
		for i, line := range lines {
			lines[i] = OneLine(line)
		}
	}
	if len(lines) != 0 {
		if _, werr := io.WriteString(call.Streams.Log, strings.Join(lines, "\n")+"\n"); werr != nil && err == nil {
			err = werr
		}
	}
	return err
}
