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

//go:build darwin

package ownership_test

import "golang.org/x/sys/unix"

// authROpenLinkPin opens the symbolic link name in dirfd itself, without following it, as a descriptor that keeps its
// inode alive.
func authROpenLinkPin(dirfd int, name string) (int, error) {
	return unix.Openat(dirfd, name, unix.O_SYMLINK|unix.O_RDONLY|unix.O_CLOEXEC, 0)
}
