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

//go:build process && linux

package pins_test

import (
	"errors"

	"golang.org/x/sys/unix"
)

// pinsTReapVerdict decides, right after RefreshDetected returned in the row process, whether the code
// under test left a child of this process behind: a look-only wait for any child (it reaps nothing)
// that answers ECHILD means none is left. A child that is still running answers with an empty result
// and an exited child that was not reaped answers with that child; both are reported, never taken as
// success.
func pinsTReapVerdict() string {
	var info unix.Siginfo
	err := unix.Waitid(unix.P_ALL, 0, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil)
	switch {
	case errors.Is(err, unix.ECHILD):
		return "reaped"
	case err == nil:
		return "a child of the row process is still running or was not reaped"
	default:
		return "look-only wait failed: " + err.Error()
	}
}
