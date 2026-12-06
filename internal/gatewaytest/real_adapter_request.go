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

//go:build process

package gatewaytest

import (
	"fmt"
	"os/exec"
	"slices"
)

// realMigrateFlags are the migrate modes the adapter admits, each with --sessions-closed.
var realMigrateFlags = []string{"start", "keep-stopped", "rollback"}

// GoMigrateRequest builds the request for one admitted migrate invocation of the pinned Go CLI, so that a caller
// never constructs the command itself: the program is the pinned Go CLI, the arguments are exactly
// "migrate --<mode> --sessions-closed", the working directory is dir and the timeout is the lifecycle bound. A mode
// outside start, keep-stopped and rollback, or a pin without the Go CLI, is refused before any command exists. Run
// still checks every part of the request against the pin and the environment.
func (a RealAdapter) GoMigrateRequest(mode, dir string) (RealRequest, error) {
	if !slices.Contains(realMigrateFlags, mode) {
		return RealRequest{}, fmt.Errorf("%w: migrate mode %q is not admitted", ErrRealAdapterVector, mode)
	}
	cli, ok := a.Pin.Roles[RealRoleGoCLI]
	if !ok {
		return RealRequest{}, fmt.Errorf("%w: required executable role %q missing from pin", ErrRealAdapterPolicy, RealRoleGoCLI)
	}
	cmd := &exec.Cmd{
		Path: cli.Path,
		Args: []string{cli.Path, "migrate", "--" + mode, "--sessions-closed"},
		Dir:  dir,
	}
	return RealRequest{Kind: RealInvokeGoMigrate, Cmd: cmd, Timeout: LifecycleRealFixtureTimeout}, nil
}

// GoVersionRequest builds the request for the pinned Go CLI's version command in dir, with the short bound: the probe
// that reports the shipped binary's version. A pin without the Go CLI is refused before any command exists.
func (a RealAdapter) GoVersionRequest(dir string) (RealRequest, error) {
	cli, ok := a.Pin.Roles[RealRoleGoCLI]
	if !ok {
		return RealRequest{}, fmt.Errorf("%w: required executable role %q missing from pin", ErrRealAdapterPolicy, RealRoleGoCLI)
	}
	cmd := &exec.Cmd{Path: cli.Path, Args: []string{cli.Path, "version"}, Dir: dir}
	return RealRequest{Kind: RealInvokeGoVersion, Cmd: cmd, Timeout: ShortRealFixtureTimeout}, nil
}
