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

//go:build !unix

package pickerguard

import (
	"errors"
	"os"
	"os/exec"
	"time"
)

// processGroups reports that this platform offers no process group that stopping a listing could end as a whole,
// so [Run] starts nothing and reports the check unverified.
const processGroups = false

// startGroup refuses to start cmd; [Run] does not call it on this platform.
func startGroup(*exec.Cmd) error { return errors.ErrUnsupported }

// killGroup is never reached on this platform, because no listing starts.
func killGroup(*os.Process) error { return errors.ErrUnsupported }

// signalGroup is never reached on this platform, because no listing starts.
func signalGroup(*os.Process, time.Time) (pending bool, err error) {
	return false, errors.ErrUnsupported
}

// recheckGroup is never reached on this platform, because no listing starts.
func recheckGroup(signalErr error, _ int, _ time.Time) (pending bool, err error) {
	return false, signalErr
}
