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

//go:build process && unix

package hook

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/gatewaytest"
)

// hookaTColdLine is the one SessionStart object the wrapper prints without a stable binary.
const hookaTColdLine = `{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"Model Gateway binary is missing. Build claude-model-gateway from a local checkout as the README section Installation and Quick Start shows, then run its setup command through the full path of the binary you built."}}` + "\n"

// hookaTSandboxDir names every row's sandbox root below its temporary directory. A
// space and an apostrophe in every fixture path break unquoted or re-quoted paths.
const hookaTSandboxDir = "sandbox with space and 'apostrophe'"

// hookaTPluginDir names the copied plugin root. Its quotes, command substitutions and
// separators would split, evaluate or break an unquoted or re-evaluated path; an
// evaluated substitution creates a file through a shell builtin, which the snapshot sees.
const hookaTPluginDir = "plugin root 'single' \"double\" $(: > evaluated-root) `: > evaluated-tick` ;&|"

// hookaTStdin is the SessionStart event the host writes to the hook. The wrapper never
// evaluates it; an evaluated substitution would leave a file in the working directory.
const hookaTStdin = `{"session_id":"s","hook_event_name":"SessionStart","source":"startup","cwd":"$(: > evaluated-stdin)"}` + "\n"

// hookaTLogVar is the environment variable that carries the fixtures' call log path.
const hookaTLogVar = "HOOK_FIXTURE_LOG"

// hookaTCatVar is the environment variable that carries the path of the sandbox copy
// of cat, which only the fixtures run; it is not on PATH.
const hookaTCatVar = "HOOK_FIXTURE_CAT"

// hookaTFixture is every recording fixture. Its interpreter does not depend on the
// sandbox path: /usr/bin/env finds the sandbox sh on the child's PATH. It records its
// program path, its argument count and each argument, then streams its stdin through
// end of file straight into the record with the sandbox copy of cat, so every byte,
// a NUL included, is kept; then it exits 7.
const hookaTFixture = `#!/usr/bin/env sh
{
  printf 'program=%s\n' "$0"
  printf 'argc=%s\n' "$#"
  for argument in "$@"; do printf 'argument=%s\n' "$argument"; done
  printf 'stdin='
  "$HOOK_FIXTURE_CAT"
  printf '\nend of stdin\n'
} >> "$HOOK_FIXTURE_LOG"
printf 'stable binary ran\n'
printf 'stable binary stderr\n' >&2
exit 7
`

// hookaTSandbox is one row's fixture tree; see hookaTPrepare for its layout.
type hookaTSandbox struct {
	root, shell, cat, shellDir, recorderDir, pluginRoot, cwd, calls string
}

// hookaTEntry is what a row may not change about one path of its sandbox.
type hookaTEntry struct {
	Mode    fs.FileMode
	Size    int64
	ModTime int64
	Data    string
}

// hookaTOutcome is what the caller of the hook command observes.
type hookaTOutcome struct {
	Status         int
	Stdout, Stderr string
	Calls          string
}

func TestMissingBinaryHook(t *testing.T) {
	cold := hookaTOutcome{Stdout: hookaTColdLine}
	tests := map[string]struct {
		// home returns the HOME value for the sandbox root, and whether HOME is set.
		home func(root string) (string, bool)
		// shellOnly leaves the recording node and model-gateway fixtures off PATH.
		shellOnly bool
		// want returns the expected outcome for the sandbox root.
		want func(root string) hookaTOutcome
	}{
		// Catches a wrapper that fails or prints nothing when HOME is unset.
		"success: unset HOME takes the cold branch": {
			home: func(string) (string, bool) { return "", false },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that treats an empty HOME as the working directory, where an
		// executable .claude/claude-model-gateway/bin/model-gateway is waiting.
		"success: empty HOME takes the cold branch": {
			home: func(string) (string, bool) { return "", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that accepts a relative HOME and runs the executable that the
		// relative path names from the working directory.
		"success: relative HOME never runs the binary below the working directory": {
			home: func(string) (string, bool) { return "home", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that accepts a repeated separator although the kernel would
		// resolve the path to an executable stable binary.
		"success: repeated separator in HOME takes the cold branch": {
			home: func(root string) (string, bool) { return root + "//home", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that accepts a dot component.
		"success: dot component in HOME takes the cold branch": {
			home: func(root string) (string, bool) { return root + "/./home", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that accepts a dot-dot component.
		"success: dot-dot component in HOME takes the cold branch": {
			home: func(root string) (string, bool) { return root + "/cwd/../home", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that accepts a trailing slash on a home other than the root.
		"success: trailing slash in HOME takes the cold branch": {
			home: func(root string) (string, bool) { return root + "/home/", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that accepts a final dot component.
		"success: trailing dot in HOME takes the cold branch": {
			home: func(root string) (string, bool) { return root + "/home/.", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that accepts a final dot-dot component.
		"success: trailing dot-dot in HOME takes the cold branch": {
			home: func(root string) (string, bool) { return root + "/home/.claude/..", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// The recording row: catches a wrapper that prints nothing, writes to stderr,
		// exits non-zero, runs a model-gateway or node found on PATH, or creates the
		// missing directories.
		"success: clean HOME without a stable binary takes the cold branch": {
			home: func(root string) (string, bool) { return root + "/missing", true },
			want: func(string) hookaTOutcome { return cold },
		},
		"success: old Go binary alone does not satisfy the hook": {
			home: func(root string) (string, bool) { return root + "/legacy-only", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// The genuine cold install: no Node and no model-gateway on PATH, only the shell.
		// Catches a wrapper whose cold branch needs Node or another command to exist.
		"success: only the shell on PATH takes the cold branch": {
			home:      func(root string) (string, bool) { return root + "/missing", true },
			shellOnly: true,
			want:      func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that tries to run a stable binary without execute permission.
		"success: non-executable stable binary takes the cold branch": {
			home: func(root string) (string, bool) { return root + "/plain", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// Catches a wrapper that checks execute permission alone and tries to run a directory.
		"success: directory at the stable binary path takes the cold branch": {
			home: func(root string) (string, bool) { return root + "/directory", true },
			want: func(string) hookaTOutcome { return cold },
		},
		// The control that proves the fixture binaries would be seen: with a clean home
		// and an executable stable binary, the binary runs with exactly the two arguments
		// hook and session-start and the hook's stdin byte for byte, and its stdout, stderr
		// and status 7 reach the caller. Catches a wrapper that passes other or joined
		// arguments, withholds stdin, drops its final LF or adds to it, or also prints the
		// cold line. Whether the wrapper replaces itself by exec
		// is decided by the wrapper's byte golden, not here.
		"success: clean HOME with an executable stable binary runs it": {
			home: func(root string) (string, bool) { return root + "/stable", true },
			want: func(root string) hookaTOutcome {
				return hookaTOutcome{
					Status: 7,
					Stdout: "stable binary ran\n",
					Stderr: "stable binary stderr\n",
					Calls: "program=" + root + "/stable/.claude/claude-model-gateway/bin/model-gateway\n" +
						"argc=2\nargument=hook\nargument=session-start\n" +
						"stdin=" + hookaTStdin + "\nend of stdin\n",
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			command := hookaTHookCommand(t, hookaTRoot)
			sb := hookaTPrepare(t)
			path := sb.recorderDir + string(os.PathListSeparator) + sb.shellDir
			if tt.shellOnly {
				path = sb.shellDir
			}
			env := gatewaytest.NewEnv(sb.root, nil, map[string]string{
				"PATH":               path,
				"CLAUDE_PLUGIN_ROOT": sb.pluginRoot,
				hookaTLogVar:         sb.calls,
				hookaTCatVar:         sb.cat,
			}, nil)
			if home, set := tt.home(sb.root); set {
				env["HOME"] = home
			} else {
				delete(env, "HOME")
			}
			want := tt.want(sb.root)
			before := hookaTSnapshot(t, sb.root)

			got := hookaTRun(t, sb.shell, sb.cwd, env, command)
			if data, err := os.ReadFile(sb.calls); err == nil {
				got.Calls = string(data)
			} else if !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("hook outcome (-want +got):\n%s", diff)
			}

			after := hookaTSnapshot(t, sb.root)
			if want.Calls != "" {
				// The control may add only its call record, and with it change the size and
				// modification time of the record's directory.
				delete(after, sb.calls)
				logDir := filepath.Dir(sb.calls)
				if entry, ok := after[logDir]; ok {
					entry.Size, entry.ModTime = before[logDir].Size, before[logDir].ModTime
					after[logDir] = entry
				}
			}
			if diff := gocmp.Diff(before, after); diff != "" {
				t.Errorf("sandbox changed (-before +after):\n%s", diff)
			}
		})
	}
}

// hookaTRun runs command with the sandbox shell as the leader of a new session, with
// exactly env, in dir, and the SessionStart event on stdin. The shell and every
// descendant inherit one end of a private pipe; when the last holder closes it, the
// read end reaches end of file. The launcher waits for that, at most five seconds, and
// reports a holder still open then. Every exit after a successful Start then runs one
// cleanup, stop: it kills the session's process group and only afterwards reaps the
// shell. A refused group signal passes only as described at stop.
func hookaTRun(t *testing.T, shell, dir string, env gatewaytest.Environment, command string) hookaTOutcome {
	t.Helper()
	entries := make([]string, 0, len(env))
	for name, value := range env {
		entries = append(entries, name+"="+value)
	}
	slices.Sort(entries)
	released, held, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	// Only stop signals the group and reaps its leader. Without a cancelable context
	// os/exec never signals the process; WaitDelay then only closes the output pipes.
	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), shell, "-c", command)
	cmd.Dir, cmd.Env = dir, entries
	cmd.Stdin = strings.NewReader(hookaTStdin)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.ExtraFiles = []*os.File{held}
	// A new session makes the shell the leader of a new process group in it. setpgid
	// moves a process only into a group of its own session, so only the shell's
	// descendants can ever be members: the group is exclusively this row's.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.WaitDelay = time.Second
	// The drain starts before Start. Until the shell holds the write end it waits on
	// the parent's copy, which stop or the failed-Start path below closes.
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		_, _ = io.Copy(io.Discard, released)
	}()
	// stop is the only place that signals or reaps, and it runs exactly once: on the
	// normal path below and, through the defer that is the first statement after a
	// successful Start, on t.Fatal, runtime.Goexit or a panic anywhere after Start. It
	// kills the group first and reaps second. Until the shell is reaped its zombie keeps
	// its process ID, which is the group ID, from being reused, so the signal reaches
	// only this row's processes. After Wait returns nothing is signalled, and the group
	// ID is not probed again, because by then it may name another group.
	//
	// A refused group signal (EPERM) means the kernel found no member it would signal.
	// It is accepted only where hookaTLoneZombieLeader confirms a harmless state: on
	// macOS, whose group signal skips zombies, a census taken before Wait, while the
	// leader still pins the ID, lists exactly this row's shell as the group's only
	// member, a zombie child of this process; Wait must then reap it. That confirms
	// the group held nothing alive at the census, and nothing more. Any other census,
	// and a refusal on any other system, fails the row.
	var waitErr error
	stop := sync.OnceFunc(func() {
		group := cmd.Process.Pid
		var census string
		if err := syscall.Kill(-group, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			if census, err = hookaTLoneZombieLeader(err, group); err != nil {
				t.Errorf("kill process group %d: %v", group, err)
			}
		}
		waitErr = cmd.Wait()
		if census != "" {
			if cmd.ProcessState == nil {
				t.Errorf("kill process group %d refused with a lone zombie leader (%s), but Wait did not reap it: %v", group, census, waitErr)
			} else {
				t.Logf("kill process group %d refused; census before the reap: %s; Wait reaped the leader", group, census)
			}
		}
		if err := held.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(err)
		}
		if err := released.Close(); err != nil {
			t.Error(err)
		}
		<-drained
	})
	if err := cmd.Start(); err != nil {
		closeErr := errors.Join(held.Close(), released.Close())
		<-drained
		t.Fatal(errors.Join(err, closeErr))
	}
	defer stop()
	if err := held.Close(); err != nil {
		t.Error(err)
	}

	timer := time.NewTimer(5 * time.Second)
	select {
	case <-drained:
	case <-timer.C:
		// A result that is ready is used: the timer is hang protection, not evidence.
		select {
		case <-drained:
		default:
			t.Error("the hook or a descendant still held its descriptors after 5s")
		}
	}
	timer.Stop()
	stop()
	var exit *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exit) {
		t.Errorf("wait for the hook command: %v", waitErr)
	}
	return hookaTOutcome{Status: cmd.ProcessState.ExitCode(), Stdout: stdout.String(), Stderr: stderr.String()}
}

// hookaTPrepare builds a private sandbox below a directory whose name holds a space and
// an apostrophe:
//
//	shell/sh                      verified copy of the host shell
//	tools/cat                     verified copy of the host cat, run only by fixtures
//	recorders/node, recorders/model-gateway   recording fixtures a PATH lookup would run
//	<hookaTPluginDir>/hooks/session-start.sh  the plugin's wrapper, copied
//	cwd/                          working directory; holds executable fixtures at
//	                              .claude/model-gateway/bin/model-gateway and below home/
//	home/, stable/                homes whose stable binary is an executable fixture
//	missing/                      home whose stable binary directory exists but is empty
//	plain/                        home whose stable binary is not executable
//	directory/                    home whose stable binary path is a directory
//	log/                          directory of the fixtures' call log, created empty
func hookaTPrepare(t *testing.T) hookaTSandbox {
	t.Helper()
	root := filepath.Join(t.TempDir(), hookaTSandboxDir)
	sb := hookaTSandbox{
		root:        root,
		shellDir:    filepath.Join(root, "shell"),
		recorderDir: filepath.Join(root, "recorders"),
		pluginRoot:  filepath.Join(root, hookaTPluginDir),
		cwd:         filepath.Join(root, "cwd"),
		calls:       filepath.Join(root, "log", "calls"),
	}
	sb.shell = filepath.Join(sb.shellDir, "sh")
	sb.cat = filepath.Join(root, "tools", "cat")
	for dest, original := range map[string]string{sb.shell: "/bin/sh", sb.cat: "/bin/cat"} {
		host, err := filepath.EvalSymlinks(original)
		if err != nil {
			t.Fatal(err)
		}
		program, err := os.ReadFile(host)
		if err != nil {
			t.Fatal(err)
		}
		hookaTWrite(t, dest, program, 0o700)
		if copied, err := os.ReadFile(dest); err != nil || !bytes.Equal(copied, program) {
			t.Fatalf("sandbox copy %s differs from %s: %v", dest, host, err)
		}
	}
	wrapper := hookaTAsset(t, hookaTRoot, "plugin/hooks/session-start.sh")
	hookaTWrite(t, filepath.Join(sb.pluginRoot, "hooks", "session-start.sh"), []byte(wrapper), 0o644)

	stableBinary := filepath.Join(".claude", "claude-model-gateway", "bin", "model-gateway")
	for _, path := range []string{
		filepath.Join(sb.recorderDir, "node"),
		filepath.Join(sb.recorderDir, "model-gateway"),
		filepath.Join(sb.cwd, stableBinary),
		filepath.Join(sb.cwd, "home", stableBinary),
		filepath.Join(root, "home", stableBinary),
		filepath.Join(root, "stable", stableBinary),
		filepath.Join(root, "legacy-only", ".claude", "model-gateway", "bin", "model-gateway"),
	} {
		hookaTWrite(t, path, []byte(hookaTFixture), 0o700)
	}
	hookaTWrite(t, filepath.Join(root, "plain", stableBinary), []byte(hookaTFixture), 0o600)
	for _, dir := range []string{
		filepath.Join(root, "missing", filepath.Dir(stableBinary)),
		filepath.Join(root, "directory", stableBinary),
		filepath.Dir(sb.calls),
	} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return sb
}

// hookaTWrite creates path and its missing parents with the given file mode.
func hookaTWrite(t *testing.T, path string, data []byte, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// hookaTSnapshot records every path below root, the call log directory included.
func hookaTSnapshot(t *testing.T, root string) map[string]hookaTEntry {
	t.Helper()
	entries := map[string]hookaTEntry{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		entry := hookaTEntry{Mode: info.Mode(), Size: info.Size(), ModTime: info.ModTime().UnixNano()}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			entry.Data, err = os.Readlink(path)
		case info.Mode().IsRegular():
			var data []byte
			data, err = os.ReadFile(path)
			entry.Data = string(data)
		}
		entries[path] = entry
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

// hookaTHookCommand returns the command of the plugin's first SessionStart hook, as a host reads it.
func hookaTHookCommand(t *testing.T, root string) string {
	t.Helper()
	var manifest struct {
		Hooks struct {
			SessionStart []struct {
				Hooks []struct {
					Command string `json:"command"`
				} `json:"hooks"`
			} `json:"SessionStart"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal([]byte(hookaTAsset(t, root, "plugin/hooks/hooks.json")), &manifest); err != nil {
		t.Fatalf("decode plugin/hooks/hooks.json: %v", err)
	}
	if len(manifest.Hooks.SessionStart) == 0 || len(manifest.Hooks.SessionStart[0].Hooks) == 0 {
		t.Fatal("plugin/hooks/hooks.json has no SessionStart command")
	}
	return manifest.Hooks.SessionStart[0].Hooks[0].Command
}
