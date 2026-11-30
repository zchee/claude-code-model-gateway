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

import "time"

// The write gate's entry and a worker's deadline are read by the process tier's rows on darwin and linux only; these
// references keep both used in every other build of the package's tests.
var (
	_ = (*shim).beginTaskWrite
	_ = func(w *workerProc) time.Time { return w.deadline }
)
