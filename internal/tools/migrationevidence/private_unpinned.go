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

//go:build !linux || android

package main

import "errors"

// privateReadOwnedAt refuses on every system that cannot pin a directory entry without opening it. Inspecting the
// entry and then opening it by name would leave a window in which another object, a device included, could be put in
// its place and opened before the check. It returns errors.ErrUnsupported at once, without reading any field of source
// or examining name: no lookup, stat or open of any kind.
func privateReadOwnedAt(source observationSource, name string) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
