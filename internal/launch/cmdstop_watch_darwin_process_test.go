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

//go:build process && darwin

package launch_test

import "testing"

// cmdStopTOpenWatch stands for the Linux open observation; Darwin offers no per-open notification an unprivileged
// test can arm, so every answer is undecided.
type cmdStopTOpenWatch struct{}

// cmdStopTWatchOpens arms nothing on Darwin.
func cmdStopTWatchOpens(*testing.T, string) *cmdStopTOpenWatch { return &cmdStopTOpenWatch{} }

// opened never decides on Darwin: decided is false, and the row logs that the point is not decided here.
func (*cmdStopTOpenWatch) opened(string) (seen, decided bool, err error) { return false, false, nil }

// drain has nothing to discard on Darwin.
func (*cmdStopTOpenWatch) drain() error { return nil }
