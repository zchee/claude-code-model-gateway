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
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
)

const (
	// lifecycleTimeout is the fixed ceiling of a lifecycle command. Node and Go starts can take
	// longer than the 30-second short-budget ceiling, which stays unchanged for every other fixture.
	lifecycleTimeout = 90 * time.Second
	// lifecycleHelperName is the one registered helper the lifecycle launcher runs: it waits for a
	// release from its parent and takes no arguments.
	lifecycleHelperName = "lifecycle-release"
	// linuxRunningImage is the procfs link through which Linux names the image of the calling process.
	// The kernel resolves it to that image even after its path was renamed, removed or replaced.
	linuxRunningImage = "/proc/self/exe"
)

var (
	// lifecycleHelperDispatch is the complete argument vector, after the program, of the designated helper.
	lifecycleHelperDispatch = []string{helperSelector, "--", helperDispatchPrefix + lifecycleHelperName}
	// errLifecycleCommand refuses a command whose launch would carry caller state across the boundary.
	errLifecycleCommand = fmt.Errorf("%w: a lifecycle command must be unstarted, without a construction error, process attributes or extra descriptors, and with nil or file streams", ErrRealClaude)
)

// RunLifecycleFixture runs a validated sandbox lifecycle command with a fixed ninety-second ceiling.
//
// It is the long-running counterpart of RunFixtureWithin, whose public ceiling stays 30 seconds,
// and it changes no deadline of the command-line interface. It uses the same sandbox validation and
// the same bounded runner, and it never starts cmd any other way. Every check below runs before cmd
// is changed. A refused command is left unchanged, and the launcher starts no new process for it; a
// command that was already started stays started:
//
//  1. cmd has an absolute program path that is also its first argument.
//  2. cmd is unstarted (no Process or ProcessState) and carries no error from its construction
//     other than the preparation marker of HelperCommand.
//  3. The whole argument vector after the program equals the dispatch of the no-argument
//     lifecycle-release helper prepared by HelperCommand; a prefix match, an extra argument or any
//     other registered helper is refused.
//  4. The program path is exactly the path os.Executable reports for the running test binary; an
//     alias, a copy, a host program or another executable inside the sandbox is refused.
//  5. cmd sets no SysProcAttr and no ExtraFiles, and each of its standard input, output and error
//     is nil or an *os.File, which the child inherits directly; any other reader or writer is
//     refused, because os/exec would copy it in a goroutine that Wait cannot bound.
//  6. env names its sandbox root explicitly, as NewEnv does with the caller's private home; the
//     guard's fallback to the shared temporary directory is refused.
//  7. env passes the exact child environment validation of the short-budget runner: no OTLP
//     exporter override and no entry os/exec cannot represent exactly. Usage reporting must be
//     disabled with the usage endpoint set to 0, and every PATH element, an empty one included,
//     must be a fixture-owned absolute path strictly inside the sandbox root.
//  8. The working directory opens as a directory strictly inside the sandbox root; the child starts
//     in the sandbox root and enters it through the checked handle.
//
// The caller's program path is compared, never executed. On Linux the child is started from
// /proc/self/exe, which relies on procfs being mounted at /proc: the kernel resolves that link to
// the running image itself. On other systems it is started from the path os.Executable reports,
// which relies on the test binary's file not being replaced while it runs.
//
// The child gets exactly env, which replaces any environment set on cmd, so it inherits no ambient
// variable or secret; standard input, output and error are those of cmd. Its limit is ninety
// seconds, and an earlier cancellation or deadline of the context cmd was created with ends it
// sooner. The launcher replaces a Cancel function on cmd with its own, which kills only
// cmd.Process, so the caller's Cancel function is never called. For a command created with a
// context but without a Cancel function, os/exec kills cmd.Process after the wait delay of at most
// one second; a command created without a context is ended only by the ceiling. The launcher
// returns only after the child has been reaped and the runner's ceiling callback has finished; it
// ends the child only through the Cmd's own process handle, its own code never signals or probes a
// process by number, and it leaves no goroutine, timer or child behind.
//
// The launcher is bounded by the shared fixture runner and inherits its limits. On the hosted Linux
// venue the Go runtime signals a child through its process descriptor or, without one, waits for
// the child's exit without reaping it and lets every active signaller finish before it reaps, so a
// cancellation cannot reach another process. On a platform where the runtime signals a child by its
// process number, the runner's cancellation can coincide with the reap, exactly as for the
// 30-second launcher, and a signal could then reach a process that reused that number. The launcher
// is therefore meant for the Linux rehearsal venue until the shared runner orders its signals before
// the reap on every platform.
//
// A direct policy refusal returns one of the package's sentinels (ErrRealClaude, ErrUsageEndpoint,
// ErrInvalidEnvironment or ErrOutsideSandbox) or ErrRealClaude wrapped with fixed text, and quotes
// no input. A working-directory refusal returns ErrOutsideSandbox, alone or joined with the error of
// the lookup or open that failed; the directory is resolved before its containment is checked, so
// that error can name a failing path component or a symlink's target that was not established to
// be inside the sandbox. Opening the resolved sandbox root or the checked directory can instead
// fail with the operating system's error alone, which names that path. Locating the running test
// binary can fail with the operating system's error, passed through unchanged. A failed Start
// returns the error of os/exec, which can name the program the child was started from; it is not a
// validation refusal, the command is consumed, and its WaitDelay may have been adjusted. Closing
// the working directory's handles can fail with an error that names a path; that error is joined to
// the launch's own result, which can be a failed Start or an exit, cancellation or timeout result.
// The launcher formats no environment entry's value into an error and never returns an arbitrary
// cmd.Err: a construction error other than the preparation marker is refused, and the runner
// clears that marker before Start. The launcher itself logs nothing, so no shell authentication
// value is recorded.
//
// The vectors of the migration rehearsal need identities that the Environment does not record yet,
// so each is refused before process creation until the rehearsal fixture records it: the copied
// Node with the old CLI and start, stop, or remote-control disable --confirm; the verified Go
// executable with setup, setup --preserve-wiring, or migrate with one of --start, --keep-stopped or
// --rollback followed by --sessions-closed; the settings readiness gate of the stable launcher and
// the copied sandbox shell with -c and the pinned readiness string, whose earlier deadline is 35
// seconds; and the copied sandbox shell with -c and either verified manifest string, whose limit is
// 10 seconds.
func (env Environment) RunLifecycleFixture(cmd *exec.Cmd) error {
	if cmd == nil || len(cmd.Args) == 0 || !filepath.IsAbs(cmd.Path) || cmd.Args[0] != cmd.Path {
		return ErrRealClaude
	}
	// The preparation marker is compared by identity, as the bounded runner does.
	if cmd.Process != nil || cmd.ProcessState != nil || (cmd.Err != nil && cmd.Err != ErrFixtureNotValidated) { //nolint:errorlint // A wrapped error is not the launcher-owned marker.
		return errLifecycleCommand
	}
	if !slices.Equal(cmd.Args[1:], lifecycleHelperDispatch) {
		return ErrRealClaude
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if cmd.Path != self {
		return ErrRealClaude
	}
	if cmd.SysProcAttr != nil || len(cmd.ExtraFiles) != 0 {
		return errLifecycleCommand
	}
	for _, stream := range []any{cmd.Stdin, cmd.Stdout, cmd.Stderr} {
		if stream == nil {
			continue
		}
		if file, ok := stream.(*os.File); !ok || file == nil {
			return errLifecycleCommand
		}
	}

	if root, explicit := env[sandboxKey]; !explicit || !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return ErrOutsideSandbox
	}
	// The same entry checks as the short-budget runner, which fuses them with its 30-second limit.
	entries := make([]string, 0, len(env)) // A nil slice inherits the ambient environment.
	for name, value := range env {
		hasNUL := strings.IndexByte(value, 0) >= 0
		if otlpExporterKey(name) || (name == usageEndpointKey && hasNUL) {
			return ErrUsageEndpoint
		}
		if name == "" || strings.ContainsAny(name, "=\x00") || hasNUL {
			return ErrInvalidEnvironment
		}
		entries = append(entries, name+"="+value)
	}
	if endpoint, ok := env[usageEndpointKey]; !ok || endpoint != "0" {
		return ErrUsageEndpoint
	}
	if path, ok := env["PATH"]; ok {
		// An empty element, which a shell reads as the current directory, is not absolute and is refused.
		for dir := range strings.SplitSeq(path, string(filepath.ListSeparator)) {
			if !env.contains(dir) {
				return ErrRealClaude
			}
		}
	}

	root, err := env.openSandboxDir(cmd.Dir, false)
	if err != nil {
		return err
	}
	dir, err := root.Open(".")
	if err != nil {
		return errors.Join(err, root.Close())
	}
	launch := self
	if runtime.GOOS == "linux" {
		launch = linuxRunningImage
	}
	// Bootstrap in the trusted sandbox root, not a second lookup of the requested directory.
	// DispatchHelper enters the checked handle before doing fixture work.
	originalPath, originalDir, originalEnv, originalFiles, originalCancel := cmd.Path, cmd.Dir, cmd.Env, cmd.ExtraFiles, cmd.Cancel
	cmd.Path, cmd.Dir, cmd.Env, cmd.ExtraFiles = launch, env.sandboxRoot(), entries, []*os.File{dir}
	if cmd.Cancel != nil {
		// os/exec starts a command with a Cancel function only if it was created with a context; keep
		// that context, and when it ends kill only the started child instead of running caller code.
		cmd.Cancel = func() error { return cmd.Process.Kill() }
	}
	err = runBoundedFixture(context.Background(), cmd, lifecycleTimeout)
	if cmd.Process == nil {
		// Start failed and consumed cmd; restore its fields so that no closed descriptor or launcher path stays on it.
		cmd.Path, cmd.Dir, cmd.Env, cmd.ExtraFiles, cmd.Cancel = originalPath, originalDir, originalEnv, originalFiles, originalCancel
	}
	return errors.Join(err, dir.Close(), root.Close())
}
