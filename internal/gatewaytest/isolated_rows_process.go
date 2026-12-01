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

//go:build process

package gatewaytest

import "testing"

// RunIsolatedRows runs each named row in a separate invocation of the current top-level test and requires the selected row to finish and pass.
func RunIsolatedRows(t *testing.T, rows []string, run func(t *testing.T, row string)) {
	panic("not implemented")
}

// DirectChildPIDs returns the sorted process IDs of the caller's direct children, including unreaped children, from a complete non-consuming observation or returns an error.
func DirectChildPIDs() ([]int, error) {
	panic("not implemented")
}
