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

package launch

import "errors"

type unsupportedLaunchError struct{}

func (unsupportedLaunchError) Error() string {
	return "detached launch is not supported on Windows yet"
}

func (unsupportedLaunchError) Unwrap() error {
	return errors.ErrUnsupported
}

// SpawnDetached starts exe with the single argument serve-shim in a new session, with standard input from the null
// device and both outputs appended to logPath, and returns its process number without waiting for it.
func SpawnDetached(exe string, env []string, logPath string) (int, error) {
	return 0, unsupportedLaunchError{}
}

func (Gateway) spawnAnchored(string, []string, string) (int, error) {
	return 0, unsupportedLaunchError{}
}
