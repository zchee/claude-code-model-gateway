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

package supervisor

import (
	"context"
	"net/http"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor/relay"
	"github.com/zchee/claude-code-model-gateway/internal/workerlink"
)

// NewLeaseHandler is newLeaseHandler for the package's external tests.
var NewLeaseHandler = newLeaseHandler

// newLeaseHandler is NewLeaseRelay without a drain pre-step.
func newLeaseHandler(publicPort int, workers workerlink.Source, token, version string, pid int, lost func(workerlink.Generation)) (http.Handler, error) {
	return NewLeaseRelay(publicPort, workers, token, version, pid, lost, nil)
}

// NewLeaseRelay is NewPublic for the package's tests: lost, when not nil, receives the generation of each lost request,
// beforeDrain is the drain's pre-step, and the pause between delivery attempts is waitAttempt, which never reports a
// stop of its own.
func NewLeaseRelay(publicPort int, workers workerlink.Source, token, version string, pid int, lost func(workerlink.Generation), beforeDrain func(workerlink.Lease) error) (http.Handler, error) {
	o := PublicOptions{PublicPort: publicPort, Workers: workers, Token: token, Version: version, SupervisorPID: pid, Wait: waitAttempt, BeforeDrain: beforeDrain}
	if lost != nil {
		o.Lost = func(l relay.Lost) { lost(l.Generation) }
	}
	return NewPublic(o)
}

// waitAttempt is a pause of d that ends early, with the context's error, when the request ends.
func waitAttempt(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
