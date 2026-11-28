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

package serveshim

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// inspectExecutable is inspect on Unix; inspect documents it.
func inspectExecutable(path string) (workerproc.Executable, error) {
	if !filepath.IsAbs(path) {
		return workerproc.Executable{}, fmt.Errorf("executable path %q is not absolute", path)
	}
	// EvalSymlinks resolves the links of every element with lstat and readlink, opens nothing, and returns its
	// result clean; the result of an absolute path is absolute.
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return workerproc.Executable{}, fmt.Errorf("resolve the executable path %q: %w", path, err)
	}
	info, err := os.Lstat(resolved)
	if err != nil {
		return workerproc.Executable{}, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return workerproc.Executable{}, errors.New("executable has no device and inode")
	}
	return workerproc.Executable{
		Image: procinfo.Image{Path: resolved, Device: uint64(st.Dev), Inode: st.Ino}, //nolint:gosec,unconvert // Stat_t.Dev is signed on some platforms.
		Mode:  info.Mode(),
		UID:   int(st.Uid),
	}, nil
}
