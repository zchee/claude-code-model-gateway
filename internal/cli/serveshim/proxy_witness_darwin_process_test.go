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

//go:build process && darwin

package serveshim_test

import (
	"path/filepath"

	"golang.org/x/sys/unix"
)

// hprTMkfifoAt creates the FIFO name in the row's private set-up directory, before the supervisor starts. macOS has
// no mkfifoat, so the FIFO is created through the directory's path, not relative to dirfd; the caller then checks,
// relative to dirfd, that the entry is the FIFO it opened.
func hprTMkfifoAt(_ int, dirPath, name string) error {
	return unix.Mkfifo(filepath.Join(dirPath, name), 0o600)
}
