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

//go:build unix && !linux

package lifecycle_test

import (
	"path/filepath"

	"golang.org/x/sys/unix"
)

// jrbTMkfifo makes the FIFO name in the held directory by its path: golang.org/x/sys/unix offers neither mkfifoat
// nor mknodat on this system. The directory is the row's own, nothing else runs in it before the call, and the FIFO's
// identity is pinned by the descriptor the row opens right after this.
func jrbTMkfifo(h jrbTHeld, name string) error {
	return unix.Mkfifo(filepath.Join(h.path, name), 0o600)
}
