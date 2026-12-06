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

//go:build unix && !(process && (linux || darwin))

package migrate_test

import "testing"

// TestEffectObserverHasNoProductTrigger is the ordinary build's wrapper: it runs the command-line rows alone. The
// process build's wrapper, in effect_observer_port_process_test.go, adds the rows that take a reserved port.
func TestEffectObserverHasNoProductTrigger(t *testing.T) {
	seamTNoTriggerCommandLine(t)
}
