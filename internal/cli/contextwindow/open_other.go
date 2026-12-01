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

package contextwindow

import (
	"errors"
	"os"
)

// openForRead opens path following symlinks, after refusing a path that is not a regular file when it is checked. The
// check is best effort: it keeps an existing device or pipe from being opened, but the entry can change between the
// check and the open, so it does not guarantee that the open cannot wait.
func openForRead(path string) (*os.File, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("contextwindow: not a regular file")
	}
	return os.Open(path)
}
