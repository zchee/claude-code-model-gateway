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

//go:build !unix

package serveshim

import (
	"errors"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// inspectExecutable refuses before it looks the path up: this system gives a file no device, inode and owner that the
// launch rules could compare.
func inspectExecutable(string) (workerproc.Executable, error) {
	return workerproc.Executable{}, errors.New("executable identity is not supported on this platform")
}
