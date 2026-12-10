// Copyright 2026 The claude-model-gateway Authors.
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

package paths

import (
	"os"
	"path/filepath"
)

// StateChildPath names the fixed entry name directly below the state directory dir, keeping every
// component of dir as supplied. name is a single file name without a separator.
//
// filepath.Join is not equivalent: it cleans the result, and cleaning removes a ".." that follows a
// symbolic link lexically, while the kernel and the descriptor-relative writers walk the components in
// order. With Join, a reader and a writer of the same state file could address two different directories.
func StateChildPath(dir, name string) string {
	if dir == "" || os.IsPathSeparator(dir[len(dir)-1]) {
		return dir + name
	}
	return dir + string(filepath.Separator) + name
}
