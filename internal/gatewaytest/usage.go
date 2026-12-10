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

package gatewaytest

import (
	"context"
	"errors"
	"os/exec"
	"slices"
	"sync"
	"time"
)

const (
	fixtureTimeout    = 5 * time.Second
	maxFixtureTimeout = 30 * time.Second
	fixtureWaitDelay  = time.Second
)

var (
	// ErrInvalidFixtureLimit identifies a fixture launch limit outside (0, 30s].
	ErrInvalidFixtureLimit = errors.New("fixture limit must be positive and at most 30 seconds")
	// ErrFixtureNotValidated identifies a prepared helper started without the fixture launcher.
	ErrFixtureNotValidated = errors.New("prepared helper must be started through a fixture launcher")
)

// UsageRequest records the parts of a request observed by a fixture collector.
type UsageRequest struct {
	Method, RequestURI, ContentType, Body string
}

// UsageCollector records requests sent to its private loopback URL without forwarding them.
// A copy refers to the same live collector and observes the same requests.
type UsageCollector struct {
	URL   string
	state *usageCollectorState
}

// RunFixture authorizes a fixture to send usage to this collector with a five-second limit.
func (c *UsageCollector) RunFixture(env Environment, cmd *exec.Cmd) error {
	return c.RunFixtureWithin(env, cmd, fixtureTimeout)
}

// RunFixtureWithin authorizes a fixture with a positive limit of at most 30 seconds.
// The caller must set the collector URL in env. Earlier caller deadlines and collector cancellation still apply.
func (c *UsageCollector) RunFixtureWithin(env Environment, cmd *exec.Cmd, limit time.Duration) error {
	return env.runFixture(cmd, c.state, limit)
}

// Requests returns a snapshot of the requests recorded by the collector.
func (c *UsageCollector) Requests() []UsageRequest {
	if c.state == nil {
		return nil
	}
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	return slices.Clone(c.state.requests)
}

type usageCollectorState struct {
	endpoint string
	stopped  <-chan struct{}
	ctx      context.Context

	mu       sync.Mutex
	active   int
	idle     chan struct{}
	requests []UsageRequest
}

func (s *usageCollectorState) run(cmd *exec.Cmd, limit time.Duration) error {
	s.mu.Lock()
	if s.ctx.Err() != nil {
		s.mu.Unlock()
		return ErrUsageEndpoint
	}
	select {
	case <-s.stopped:
		s.mu.Unlock()
		return ErrUsageEndpoint
	default:
	}
	if s.active == 0 {
		s.idle = make(chan struct{})
	}
	s.active++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.active--
		if s.active == 0 {
			close(s.idle)
		}
		s.mu.Unlock()
	}()
	return runBoundedFixture(s.ctx, cmd, limit)
}

// runBoundedFixture runs cmd in its own process group within limit; it calls each non-nil started once Start returned
// without error, before the wait.
func runBoundedFixture(parent context.Context, cmd *exec.Cmd, limit time.Duration, started ...func()) error {
	// Cmd retains its original, private context. Enforce the fixture deadline separately.
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if cmd.WaitDelay <= 0 || cmd.WaitDelay > fixtureWaitDelay {
		cmd.WaitDelay = fixtureWaitDelay
	}
	// The launcher has validated this command. Clear only the preparation sentinel, not a lookup error.
	prepared := cmd.Err == ErrFixtureNotValidated //nolint:errorlint // A wrapped error is not the launcher-owned sentinel.
	if prepared {
		cmd.Err = nil
	}
	res := runCommandWithProcessGroup(ctx, cmd, started...)
	if !res.started {
		if prepared {
			cmd.Err = ErrFixtureNotValidated
		}
		return res.err
	}
	return fixtureWaitError(ctx, res)
}

func fixtureWaitError(ctx context.Context, res pgroupRunResult) error {
	err := res.err
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = errors.Join(ctxErr, err)
	}
	if res.canceledByCmd && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		err = errors.Join(context.Canceled, err)
	}
	// The low-level result keeps the observation diagnostic; error-only fixture methods do not expose it for a passing run.
	if err != nil && res.observationErr != nil {
		err = errors.Join(err, res.observationErr)
	}
	return err
}
