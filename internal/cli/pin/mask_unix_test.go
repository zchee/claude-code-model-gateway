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

//go:build unix

package pin_test

import (
	"testing"

	"golang.org/x/sys/unix"
)

// useMask gives the process the file-creation mask 0022 until the row ends, then restores the previous
// mask, and proves the mask is in effect with a control directory requested as 0755 below the row's own
// directory. The mask is process-wide: no test in this package runs in parallel, so no other row creates
// files while it differs, and the mask of the environment the tests were started in is left alone.
func (f pinCLITFixture) useMask(t *testing.T) {
	t.Helper()
	previous := unix.Umask(0o022)
	t.Cleanup(func() { unix.Umask(previous) })
	if err := f.root.Mkdir("mask-control", 0o755); err != nil {
		t.Fatalf("create the mask control directory: %v", err)
	}
	got, ok := f.observe(t, "mask-control", 0)
	if !ok || got.kind != pinCLITDirectory || got.mode != 0o755 {
		t.Fatalf("the control directory requested as 0755 is a %v with mode %v: the creation mask 0022 is not in effect", got.kind, got.mode)
	}
}
