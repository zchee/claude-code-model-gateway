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

package readiness

import (
	"context"
	"sync"
	"time"
)

// ShadowSampler deduplicates passive shadow proxy readiness probes and enforces the freshness TTL.
type ShadowSampler struct {
	ctx   context.Context
	probe func(context.Context) string
	clock func() time.Time

	mu          sync.Mutex
	hasSample   bool
	state       string
	completedAt time.Time
	running     chan struct{}
}

// NewShadowSampler builds a single-flight passive proxy readiness sampler using workerCtx, probe, and clock.
func NewShadowSampler(workerCtx context.Context, probe func(context.Context) string, clock func() time.Time) *ShadowSampler {
	if workerCtx == nil {
		workerCtx = context.Background()
	}
	if clock == nil {
		clock = time.Now
	}
	return &ShadowSampler{ctx: workerCtx, probe: probe, clock: clock}
}

// Latest returns the current passive shadow state ("checking", "ready", or "proxy-down"), starting at most one
// background refresh when no sample has completed or the latest sample is at least FreshnessTTL old.
func (s *ShadowSampler) Latest() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.hasSample {
		if s.probe == nil || s.ctx.Err() != nil {
			return "proxy-down"
		}
		if s.running == nil {
			s.startLocked()
		}
		return "checking"
	}

	if s.clock().Sub(s.completedAt) < FreshnessTTL {
		return s.state
	}
	if s.running == nil && s.probe != nil && s.ctx.Err() == nil {
		s.startLocked()
	}
	// Stale samples fail closed while waiting for the single shared refresh to finish.
	return "proxy-down"
}

func (s *ShadowSampler) startLocked() {
	done := make(chan struct{})
	s.running = done
	go s.refresh(done)
}

func (s *ShadowSampler) refresh(done chan struct{}) {
	defer close(done)
	state := normalizeShadowState(s.probe(s.ctx))
	s.mu.Lock()
	defer s.mu.Unlock()
	s.running = nil
	if s.ctx.Err() == nil {
		s.state = state
		s.completedAt = s.clock()
		s.hasSample = true
	}
}

func normalizeShadowState(state string) string {
	if state == "ready" {
		return "ready"
	}
	return "proxy-down"
}
