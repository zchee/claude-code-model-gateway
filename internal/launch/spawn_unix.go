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

//go:build unix

package launch

import (
	"fmt"
	"os"
	"os/exec"
	"syscall"
)

// SpawnDetached starts exe with the single argument serve-shim in a new session, with standard input from the null
// device and both outputs appended to logPath, and returns its process number without waiting for it.
func SpawnDetached(exe string, env []string, logPath string) (int, error) {
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o666)
	if err != nil {
		return 0, fmt.Errorf("guardian launch produced no process id for %s; see %s: %w", exe, logPath, err)
	}
	cmd := &exec.Cmd{
		Path:        exe,
		Args:        []string{exe, "serve-shim"},
		Env:         env,
		Stdin:       nil,
		Stdout:      logFile,
		Stderr:      logFile,
		SysProcAttr: &syscall.SysProcAttr{Setsid: true},
	}
	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(logFile, "launch error: %s\n", err.Error())
		_ = logFile.Close()
		return 0, fmt.Errorf("guardian launch produced no process id for %s; see %s", exe, logPath)
	}
	pid := cmd.Process.Pid
	_ = cmd.Process.Release()
	_ = logFile.Close()
	return pid, nil
}
