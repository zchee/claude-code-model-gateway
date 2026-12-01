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
	"time"
)

// ShadowSampler deduplicates passive shadow proxy readiness probes and enforces the freshness TTL.
type ShadowSampler struct{}

// NewShadowSampler builds a single-flight passive proxy readiness sampler using workerCtx, probe, and clock.
func NewShadowSampler(workerCtx context.Context, probe func(context.Context) string, clock func() time.Time) *ShadowSampler {
	panic("not implemented")
}

// Latest returns the current passive shadow state ("checking", "ready", or "proxy-down"), starting at most one
// background refresh when no sample has completed or the latest sample is at least FreshnessTTL old.
func (s *ShadowSampler) Latest() string {
	panic("not implemented")
}
