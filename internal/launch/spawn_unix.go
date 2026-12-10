// Copyright 2026 The claude-model-gateway Authors.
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
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
)

// SpawnDetached starts exe with the single argument serve-shim in a new session, with standard input from the null
// device and both outputs appended to logPath, and returns its process number without waiting for it.
func SpawnDetached(exe string, env []string, logPath string) (int, error) {
	logFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o666)
	if err != nil {
		return 0, fmt.Errorf("guardian launch produced no process id for %s; see %s: %w", exe, logPath, err)
	}
	defer func() { _ = logFile.Close() }()
	return startDetached(exe, exe, "", env, logPath, logFile)
}

func (g Gateway) spawnAnchored(exe string, env []string, logPath string) (int, error) {
	if err := g.checkScope(); err != nil {
		return 0, err
	}
	parent, err := atomicfile.DupDir(g.anchor.Gateway())
	if err != nil {
		return 0, err
	}
	defer func() { _ = parent.Close() }()
	open := parent.OpenChildDir
	if g.anchor.Linked() {
		open = parent.OpenChildDirNoFollow
	}
	logs, err := open("logs", false, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = logs.Close() }()
	info, err := logs.Stat()
	if err != nil {
		return 0, err
	}
	var physical, workDir string
	var executable, working *os.File
	if g.anchor.Linked() {
		if g.Cwd == nil {
			return 0, errors.New("resolve working directory: no lookup")
		}
		workDir, err = g.Cwd()
		if err != nil {
			return 0, fmt.Errorf("resolve working directory: %w", err)
		}
		if !filepath.IsAbs(workDir) {
			return 0, fmt.Errorf("resolve working directory: %q is not absolute", workDir)
		}
		workDir, err = filepath.EvalSymlinks(workDir)
		if err != nil {
			return 0, fmt.Errorf("resolve working directory: %w", err)
		}
		physical, err = filepath.EvalSymlinks(exe)
		if err != nil {
			return 0, err
		}
		executable, err = configanchor.PinLaunchPath(physical, false)
		if err != nil {
			return 0, err
		}
		defer func() { _ = executable.Close() }()
		working, err = configanchor.PinLaunchPath(workDir, true)
		if err != nil {
			return 0, fmt.Errorf("pin working directory: %w", err)
		}
		defer func() { _ = working.Close() }()
		env = anchoredSpawnEnv(env, g.anchor.Home().Name(), workDir)
	} else {
		physical = exe
	}
	check := func() error {
		if err := g.checkScope(); err != nil {
			return err
		}
		current, err := open("logs", false, 0)
		if err != nil {
			return g.anchor.Refuse(filepath.Dir(logPath), err)
		}
		defer func() { _ = current.Close() }()
		st, err := current.Stat()
		if err != nil || !os.SameFile(info, st) {
			return g.anchor.Refuse(filepath.Dir(logPath), err)
		}
		if g.anchor.Linked() {
			for _, binding := range []struct {
				path string
				file *os.File
				dir  bool
			}{{exe, executable, false}, {physical, executable, false}, {workDir, working, true}} {
				held, heldErr := binding.file.Stat()
				named, nameErr := os.Stat(binding.path)
				if heldErr != nil || nameErr != nil || !os.SameFile(held, named) || (binding.dir && !held.IsDir()) || (!binding.dir && !held.Mode().IsRegular()) {
					return g.anchor.Refuse(binding.path, errors.Join(heldErr, nameErr))
				}
			}
		}
		return nil
	}
	if err := g.beforeSpawn(); err != nil {
		return 0, err
	}
	if err := check(); err != nil {
		return 0, err
	}
	base := filepath.Base(logPath)
	flags := os.O_WRONLY | os.O_CREATE | os.O_APPEND
	var logFile *os.File
	if g.anchor.Linked() {
		logFile, err = logs.OpenFile(base, flags|syscall.O_NONBLOCK, 0o666)
	} else {
		logFile, err = logs.OpenFileFollowing(base, flags, 0o666)
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = logFile.Close() }()
	if g.anchor.Linked() {
		st, err := logFile.Stat()
		if err != nil || !st.Mode().IsRegular() {
			return 0, &fs.PathError{Op: "verify log", Path: logPath, Err: errors.Join(fs.ErrInvalid, err)}
		}
	}
	if err := g.beforeSpawn(); err != nil {
		return 0, err
	}
	if err := check(); err != nil {
		return 0, err
	}
	pid, err := startDetached(physical, exe, workDir, env, logPath, logFile)
	return pid, errors.Join(err, check())
}

func anchoredSpawnEnv(env []string, home, workDir string) []string {
	out := make([]string, 0, len(env)+2)
	for _, item := range env {
		name, _, _ := strings.Cut(item, "=")
		switch name {
		case "HOME", "PWD":
			continue
		}
		out = append(out, item)
	}
	// The supervisor's record key is derived from HOME and must match
	// independent commands. The executable and working directory are separate.
	return append(out, "HOME="+home, "PWD="+workDir)
}

func startDetached(exe, display, workDir string, env []string, logPath string, logFile *os.File) (int, error) {
	cmd := &exec.Cmd{
		Path:        exe,
		Args:        []string{display, "serve-shim"},
		Dir:         workDir,
		Env:         env,
		Stdin:       nil,
		Stdout:      logFile,
		Stderr:      logFile,
		SysProcAttr: &syscall.SysProcAttr{Setsid: true},
	}
	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(logFile, "launch error: %s\n", err.Error())
		return 0, fmt.Errorf("guardian launch produced no process id for %s; see %s", display, logPath)
	}
	pid := cmd.Process.Pid
	_ = cmd.Process.Release()
	return pid, nil
}
