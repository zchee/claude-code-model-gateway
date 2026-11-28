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

//go:build unix && !linux

package ownership

import (
	"fmt"
	"io/fs"
	"math"
)

// openProcess returns the numeric handle: macOS offers no process handle that an unrelated process can open and
// signal through. A process that exits after the second sample of a decision can have its number reused before the
// signal arrives, and the signal then reaches the new process; the two samples taken immediately before the signal
// only narrow that window.
//
// A pid above math.MaxInt32 is refused before a handle is made: the system's process number is 32 bits, and kill would
// narrow it to a different process number or to a process group.
func openProcess(pid int) (processHandle, error) {
	if pid > math.MaxInt32 {
		return nil, fmt.Errorf("open a handle on process %d: the system's process number is 32 bits: %w", pid, fs.ErrInvalid)
	}
	return numericProcess(pid), nil
}
