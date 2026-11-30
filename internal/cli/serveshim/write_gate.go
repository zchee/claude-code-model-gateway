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

package serveshim

// beginTaskWrite is the write gate's one entry for a write made from a task, a timer or a watcher: ok reports whether
// the write is admitted, and a caller that was admitted calls leave once, after its write returned.
func (s *shim) beginTaskWrite() (leave func(), ok bool) {
	return func() {}, true
}
