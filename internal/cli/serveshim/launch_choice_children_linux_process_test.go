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

package serveshim_test

import (
	"errors"

	"golang.org/x/sys/unix"
)

// launchChoiceTChildState observes, without consuming a status, whether this process has no child, only live ones, or
// one that ended and was not reaped. It names no process.
func launchChoiceTChildState() (launchChoiceTChildren, error) {
	var info unix.Siginfo
	err := unix.Waitid(unix.P_ALL, 0, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil)
	switch {
	case errors.Is(err, unix.ECHILD):
		return launchChoiceTNoChild, nil
	case err != nil:
		return "", err
	case info.Signo == int32(unix.SIGCHLD):
		return launchChoiceTUnreapedChild, nil
	}
	return launchChoiceTLiveChild, nil
}
