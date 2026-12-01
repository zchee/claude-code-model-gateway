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

package wiring

// settingsWritePoint names a moment of one settings write at which a test may be told that the write reached it.
type settingsWritePoint uint8

const (
	// beforeSettingsSnapshot is reported immediately before the writer takes the target's snapshot.
	beforeSettingsSnapshot settingsWritePoint = iota
	// afterSettingsEdit is reported after the edit produced changed bytes without an error and before those bytes
	// are handed to the replacement, whose final check runs afterwards.
	afterSettingsEdit
)
