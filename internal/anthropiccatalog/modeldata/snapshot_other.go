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

package modeldata

import (
	"errors"
	"os"
)

// openSnapshot opens path following symlinks for ReadSnapshot, after checking that it names a regular
// file: the open here has no O_NONBLOCK to keep it from waiting on a path that is not one. The caller
// checks the opened handle again before reading it.
func openSnapshot(path string) (*os.File, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("modeldata: not a regular file")
	}
	return openInput(path, os.O_RDONLY, 0)
}
