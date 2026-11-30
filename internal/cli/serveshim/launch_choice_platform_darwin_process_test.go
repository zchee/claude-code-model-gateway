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

package serveshim_test

import "testing"

// launchChoiceTPlatformRows holds, on Darwin, only the explicit record that the Linux-only behaviour is not decided:
// without direct evidence of the supervisor's own executable, every configured executable is independent and reports
// its version.
var launchChoiceTPlatformRows = map[string]launchChoiceTPrepRow{
	"success: the supervisor's own image as the executable is not decided on this system": {run: func(t *testing.T) {
		t.Log("not decided on this system: the same-image launch needs Linux's direct evidence of the running executable")
	}},
}

// launchChoiceTChoicePlatformRows holds, on Darwin, only the record that the rows needing a current version other than
// the version role's answer are not decided: they need the supervisor's own image as the configured executable, and
// a version read of the test binary is not sent through it here.
var launchChoiceTChoicePlatformRows = map[string]launchChoiceTChoiceRow{
	"success: a current version other than the version role's answer is not decided on this system": {run: func(t *testing.T) {
		t.Log("not decided on this system: the older and differing-version rows need Linux's direct evidence of the running executable")
	}},
}
