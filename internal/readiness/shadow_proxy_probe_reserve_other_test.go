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

//go:build !linux

package readiness_test

import "testing"

// sprTReservedAddress reports that the test reserves a bound, non-listening loopback port only on
// Linux, where no other socket can take it; elsewhere the refused connection is not decided.
func sprTReservedAddress(t *testing.T) (authority string, ok bool) {
	t.Helper()
	return "", false
}
