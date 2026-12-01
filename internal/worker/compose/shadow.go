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

package compose

import (
	"errors"

	"github.com/zchee/claude-code-model-gateway/internal/worker"
)

// NewShadow builds the validated passive graph without the ordinary readiness collaborators.
func NewShadow(opts Options, latest func() string) (worker.Options, error) {
	if latest == nil {
		return worker.Options{}, errors.New("compose: shadow mode requires a non-nil latest state reader")
	}
	if opts.ReadinessCheck != nil {
		return worker.Options{}, errors.New("compose: shadow mode does not accept ReadinessCheck")
	}
	if err := validate(opts); err != nil {
		return worker.Options{}, err
	}
	return worker.WithShadowReadiness(baseOptions(opts, newComposer(opts)), latest), nil
}
