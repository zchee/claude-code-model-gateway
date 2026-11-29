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

import "fmt"

// EditResult describes a settings target inspected by an explicit wiring operation.
type EditResult struct {
	File          string
	Changed       bool
	PreservedPins []string
}

// EditEnv applies explicit default wiring or removal and returns the results in target order.
//
// The scope is "project" or "user". A project operation lists the project's local settings file and, for a
// removal, then the shared project settings file when that file is present and is not the user settings file; a
// user operation lists the user settings file alone. An absent direct removal target is listed unchanged and is not
// created. Each result's Changed and PreservedPins come from the edit and the committed result of the settings
// writer for that target, and a changed target is listed only after its readback verified. A write's result
// describes the direct assignment, never the preparatory migration of the shared project file into the local one.
//
// When a later target fails, EditEnv returns the results of the targets already verified together with the error
// and does not roll those targets back. It edits settings files only through the same path as [Store.WriteEnv]; it
// registers no project, publishes no launcher, prints nothing and retires no mode file.
func (s Store) EditEnv(scope string, remove bool) ([]EditResult, error) {
	if scope != "project" && scope != "user" {
		return nil, fmt.Errorf("wiring scope %q is neither project nor user", scope)
	}
	return s.writeEnv(scope, remove)
}
