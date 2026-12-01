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

package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-code-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-code-model-gateway/internal/cli/version"
)

// Synthetic command names. None of them is a source command, so the rows depend on no real handler.
const (
	adpTOrdinary = "fixture-ordinary" // Presence scan, like setup or catalog.
	adpTPairs    = "fixture-pairs"    // Pair scan, like pin or context-window.
	adpTStdin    = "fixture-stdin"    // Early stdin dispatch, like readiness-gate.
	adpTNone     = "fixture-none"     // No scanned flags, like start or status.
	adpTGate     = "readiness-gate"   // The gate's own name: only it is promised the gate's read.
	adpTPlain    = "fixture-plain"    // Not adapted: returns an ordinary Go error.
	adpTReported = "fixture-reported" // Not adapted: returns the already-reported error.
)

const (
	adpTInputText  = `{"hook_event_name":"UserPromptSubmit"}`
	adpTHome       = "fixture-home-dir"
	adpTCwd        = "/fixture/cwd"
	adpTExecutable = "/fixture/bin/model-gateway"
	adpTEnviron    = "FIXTURE_ENVIRON=listed"
)

// adpTKey carries the sentinel that a caller puts into the context it executes the root with.
type adpTKey struct{}

// adpTCounts records which process facts were resolved and whether the process input was read. HomeLookup counts
// lookups of the home variable, which resolve the home as surely as the home callback does.
type adpTCounts struct {
	Home, HomeLookup, Cwd, Executable, Environ int
	StdinRead                                  bool
}

// adpTInput is the process input; it records every read.
type adpTInput struct {
	r     *strings.Reader
	reads int
}

func (in *adpTInput) Read(p []byte) (int, error) {
	in.reads++
	return in.r.Read(p)
}

// adpTFixture is a process whose every fact callback is counted.
type adpTFixture struct {
	counts adpTCounts
	input  *adpTInput
	env    map[string]string
	// homeErr, when set, makes the home callback fail with it.
	homeErr error
	// bare leaves out the working-directory and executable callbacks, as a caller that cannot supply them does.
	bare bool
}

func (f *adpTFixture) process() Process {
	p := Process{
		Lookup: func(key string) (string, bool) {
			if key == "HOME" || key == "USERPROFILE" {
				f.counts.HomeLookup++
			}
			value, ok := f.env[key]
			return value, ok
		},
		Environ: func() []string {
			f.counts.Environ++
			return []string{adpTEnviron}
		},
		Home: func() (string, error) {
			f.counts.Home++
			if f.homeErr != nil {
				return "", f.homeErr
			}
			return adpTHome, nil
		},
	}
	if !f.bare {
		p.Cwd = func() (string, error) {
			f.counts.Cwd++
			return adpTCwd, nil
		}
		p.Executable = func() (string, error) {
			f.counts.Executable++
			return adpTExecutable, nil
		}
	}
	return p
}

func (f *adpTFixture) observed() adpTCounts {
	got := f.counts
	got.StdinRead = f.input.reads > 0
	return got
}

func adpTNewFixture(env map[string]string) *adpTFixture {
	return &adpTFixture{input: &adpTInput{r: strings.NewReader(adpTInputText)}, env: env}
}

// adpTCommands builds the synthetic command table. Every adapted command goes through adaptStatus with the same
// handler; the two unadapted commands show that other handler results keep their existing treatment.
func adpTCommands(handler func(context.Context, cmdctx.Call, *commandScan) int) []sourceCommand {
	return []sourceCommand{
		{name: adpTOrdinary, short: "Synthetic presence command", mode: scanPresence, flags: []string{"--fixture-flag"}, handle: adaptStatus(handler)},
		{name: adpTPairs, short: "Synthetic pair command", mode: scanPairs, flags: []string{"--fixture-option"}, handle: adaptStatus(handler)},
		{name: adpTStdin, short: "Synthetic stdin command", hidden: true, mode: scanStdin, handle: adaptStatus(handler)},
		{name: adpTNone, short: "Synthetic command without flags", mode: scanNone, handle: adaptStatus(handler)},
		{name: adpTGate, short: "Synthetic readiness gate", hidden: true, mode: scanStdin, handle: adaptStatus(handler)},
		{name: adpTPlain, short: "Synthetic failing command", mode: scanNone, handle: func(invocation) error { return errors.New("fixture failure") }},
		{name: adpTReported, short: "Synthetic reported command", mode: scanNone, handle: func(invocation) error { return errReported }},
	}
}

// adpTGuard runs one row and turns a panic into a failure of that row only, so that each row fails on its own while
// the adapter is a declaration and the package's other tests still run.
func adpTGuard(t *testing.T, row func(t *testing.T)) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("panic: %v", r)
		}
	}()
	row(t)
}

// adpTUsage is the usage text the landed root prints for the given state directory and the default request log.
func adpTUsage(stateDir string) string {
	return strings.NewReplacer(
		"<program>", installedName,
		"<bin>", filepath.Join(stateDir, "bin"),
		"<logs>", filepath.Join(stateDir, "logs"),
		"<catalog>", filepath.Join(stateDir, "catalog.json"),
		"<pins>", filepath.Join(stateDir, "pins.json"),
		"<context>", filepath.Join(stateDir, "context-window.json"),
		"<request-log>", filepath.Join(stateDir, "logs", "request-routes.jsonl"),
	).Replace(sourceUsage)
}

// TestCommandStatusAdapter checks the adapter between a command that returns its exit status and the root's handler
// slot: the status reaches the process exit through the argument-scanning and the early stdin dispatch without a
// second diagnostic, the call resolves each process fact only when the command asks for it, the caller's context
// reaches the command, and unknown and empty commands keep the existing usage behaviour.
func TestCommandStatusAdapter(t *testing.T) {
	t.Run("status", adpTStatusRows)
	t.Run("scan", adpTScanRows)
	t.Run("facts", adpTFactRows)
	t.Run("context", adpTContextRows)
	t.Run("usage", adpTUsageRows)
}

// adpTStatusRows: the command's own status is the exit status, and nothing is written beside what the command wrote.
func adpTStatusRows(t *testing.T) {
	tests := map[string]struct {
		args       []string
		status     int
		bare       bool
		wantStatus int
		wantCalls  int
		wantStdout string
		wantStderr string
	}{
		// Catches an adapter or exit path that turns every failure into status 1, and one that lets Cobra print the
		// status error after the command's own diagnostic. The process supplies no executable and no working
		// directory, so an adapter that resolves either before the command runs fails here too.
		"error: usage status 2 through the scanned dispatch without executable or working directory": {
			args: []string{adpTOrdinary, "--fixture-flag", "--unexpected"}, status: 2, bare: true,
			wantStatus: 2, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
			wantStderr: "model-gateway: fixture diagnostic\n",
		},
		// Catches a stdin dispatch that bypasses the status handling the scanned dispatch has.
		"error: usage status 2 through the stdin dispatch without executable or working directory": {
			args: []string{adpTStdin}, status: 2, bare: true,
			wantStatus: 2, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
			wantStderr: "model-gateway: fixture diagnostic\n",
		},
		// Catches an exit path that keeps only 0, 1 and 2, or maps any other status to a fixed value.
		"error: child status 42 through the scanned dispatch": {
			args: []string{adpTOrdinary}, status: 42,
			wantStatus: 42, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
			wantStderr: "model-gateway: fixture diagnostic\n",
		},
		"error: child status 42 through the pair dispatch": {
			args: []string{adpTPairs, "--fixture-option", "value"}, status: 42,
			wantStatus: 42, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
			wantStderr: "model-gateway: fixture diagnostic\n",
		},
		"error: child status 255 through the stdin dispatch": {
			args: []string{adpTStdin}, status: 255,
			wantStatus: 255, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
			wantStderr: "model-gateway: fixture diagnostic\n",
		},
		// Catches an adapter that renders status 1 as an ordinary Go error, which Cobra would print a second time.
		"error: status 1 through the scanned dispatch prints only the command's diagnostic": {
			args: []string{adpTOrdinary}, status: 1,
			wantStatus: 1, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
			wantStderr: "model-gateway: fixture diagnostic\n",
		},
		"error: status 1 through the stdin dispatch prints only the command's diagnostic": {
			args: []string{adpTStdin}, status: 1,
			wantStatus: 1, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
			wantStderr: "model-gateway: fixture diagnostic\n",
		},
		// Catches an adapter that returns an error, or prints anything, for status 0.
		"success: status 0 through the scanned dispatch": {
			args: []string{adpTOrdinary}, status: 0,
			wantStatus: 0, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
		},
		"success: status 0 through the stdin dispatch": {
			args: []string{adpTStdin}, status: 0,
			wantStatus: 0, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
		},
		// Catches an adapter that builds the command's streams from the raw writers instead of the scan's, so that
		// --json no longer moves the log line, or that moves direct output with it.
		"error: --json moves only the log line to stderr on a failing command": {
			args: []string{adpTOrdinary, "--json"}, status: 2,
			wantStatus: 2, wantCalls: 1,
			wantStdout: "fixture output\n",
			wantStderr: "fixture log\nmodel-gateway: fixture diagnostic\n",
		},
		"success: --json moves only the log line to stderr": {
			args: []string{adpTOrdinary, "--unknown", "--json"}, status: 0,
			wantStatus: 0, wantCalls: 1,
			wantStdout: "fixture output\n",
			wantStderr: "fixture log\n",
		},
		// Catches a stdin dispatch that scans its arguments for --json, which the early dispatch never does.
		"success: the stdin dispatch keeps the log line on stdout under --json": {
			args: []string{adpTStdin, "--json"}, status: 0,
			wantStatus: 0, wantCalls: 1,
			wantStdout: "fixture log\nfixture output\n",
		},
		// Catches an exit path or an adapter that silences every error, so that an unreported Go error of another
		// command is lost or exits 0.
		"error: an unreported error of an unadapted command is printed once with status 1": {
			args:       []string{adpTPlain},
			wantStatus: 1,
			wantStderr: "model-gateway: fixture failure\n",
		},
		// Catches an exit path that gives the already-reported error a status other than 1 or prints it.
		"error: an already-reported error of an unadapted command exits 1 silently": {
			args:       []string{adpTReported},
			wantStatus: 1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			adpTGuard(t, func(t *testing.T) {
				fixture := adpTNewFixture(nil)
				fixture.bare = tt.bare
				var calls int
				commands := adpTCommands(func(_ context.Context, call cmdctx.Call, _ *commandScan) int {
					calls++
					_, _ = io.WriteString(call.Streams.Log, "fixture log\n")
					_, _ = io.WriteString(call.Streams.Output, "fixture output\n")
					if tt.status != 0 {
						_, _ = io.WriteString(call.Streams.Error, "model-gateway: fixture diagnostic\n")
					}
					return tt.status
				})
				var stdout, stderr bytes.Buffer
				argv := slices.Concat([]string{installedName}, tt.args)
				status := runProcess(argv, fixture.input, &stdout, &stderr, fixture.process(), commands)
				if diff := gocmp.Diff(tt.wantStatus, status); diff != "" {
					t.Errorf("exit status of %q (-want +got):\n%s", argv, diff)
				}
				if diff := gocmp.Diff(tt.wantCalls, calls); diff != "" {
					t.Errorf("command calls (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantStdout, stdout.String()); diff != "" {
					t.Errorf("stdout (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantStderr, stderr.String()); diff != "" {
					t.Errorf("stderr (-want +got):\n%s", diff)
				}
				// The command asked for no fact, so none may be resolved at any time, including after a
				// nonzero status: catches an adapter that resolves the home or lists the environment on its
				// failure path.
				if diff := gocmp.Diff(adpTCounts{}, fixture.observed()); diff != "" {
					t.Errorf("facts resolved for a command that asked for none (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// adpTScanRows: the command receives the root's scan unchanged, and none on the stdin dispatch.
func adpTScanRows(t *testing.T) {
	tests := map[string]struct {
		args     []string
		wantScan *commandScan
	}{
		// Catches an adapter that drops the scan, or rescans the arguments so that an unknown token consumes the
		// presence flag that follows it.
		"success: presence flag found beside unknown tokens": {
			args:     []string{adpTOrdinary, "--unknown", "--fixture-flag", "--json"},
			wantScan: &commandScan{present: map[string]bool{"--fixture-flag": true}},
		},
		"success: presence flag absent": {
			args:     []string{adpTOrdinary, "--unknown", "value"},
			wantScan: &commandScan{present: map[string]bool{"--fixture-flag": false}},
		},
		// Catches an adapter that filters the pairs to known options or drops a missing value or a repeat.
		"success: pairs keep unknown options, repeats and a missing value": {
			args: []string{adpTPairs, "--unknown", "first", "--fixture-option", "second", "--fixture-option"},
			wantScan: &commandScan{
				pairOptions: []string{"--fixture-option"},
				pairs: []argscan.Pair{
					{Option: "--unknown", Value: "first", HasValue: true},
					{Option: "--fixture-option", Value: "second", HasValue: true},
					{Option: "--fixture-option"},
				},
			},
		},
		// Catches an adapter that hands the stdin command an empty scan instead of none.
		"success: the stdin dispatch passes no scan": {
			args: []string{adpTStdin, "--fixture-flag"},
		},
		// Catches an adapter that turns an empty scan into none, which makes a command without flags look like
		// the stdin dispatch.
		"success: a command without flags gets an empty scan": {
			args:     []string{adpTNone, "--fixture-flag"},
			wantScan: &commandScan{},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			adpTGuard(t, func(t *testing.T) {
				fixture := adpTNewFixture(nil)
				var calls int
				var got *commandScan
				commands := adpTCommands(func(_ context.Context, _ cmdctx.Call, scan *commandScan) int {
					calls++
					got = scan
					return 0
				})
				var stdout, stderr bytes.Buffer
				argv := slices.Concat([]string{installedName}, tt.args)
				if status := runProcess(argv, fixture.input, &stdout, &stderr, fixture.process(), commands); status != 0 || calls != 1 {
					t.Fatalf("dispatch %q: status %d, %d calls; want status 0 and one call; stderr %q", argv, status, calls, stderr.String())
				}
				if diff := gocmp.Diff(tt.wantScan, got, gocmp.AllowUnexported(commandScan{})); diff != "" {
					t.Errorf("scan (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// adpTFactRows: a process fact is resolved only when the command asks for it, and then only that fact.
func adpTFactRows(t *testing.T) {
	tests := map[string]struct {
		args []string
		// ask uses the call the way a command would; nil asks for nothing.
		ask       func(ctx context.Context, call cmdctx.Call) (string, error)
		wantValue string
		// wantBuildVersion compares the value with the running build's version instead of wantValue.
		wantBuildVersion bool
		// gate gives the process a plain *strings.Reader, a finite in-memory reader that the gate's read can
		// serve, instead of the counting reader.
		gate       bool
		wantCounts adpTCounts
	}{
		// Catches an adapter that resolves the home, the working directory, the executable or the environment
		// list, or reads the input, before the command asks; the callbacks are counted, not only typed.
		"success: no fact asked through the scanned dispatch": {
			args: []string{adpTOrdinary, "--fixture-flag"},
		},
		"success: no fact asked through the stdin dispatch": {
			args: []string{adpTStdin},
		},
		"success: no fact asked through the pair dispatch": {
			args: []string{adpTPairs, "--fixture-option", "value"},
		},
		// Catches a call whose executable lookup is not the process's, or is resolved twice.
		"success: executable asked through the scanned dispatch": {
			args:       []string{adpTOrdinary},
			ask:        func(_ context.Context, call cmdctx.Call) (string, error) { return call.Executable() },
			wantValue:  adpTExecutable,
			wantCounts: adpTCounts{Executable: 1},
		},
		"success: executable asked through the stdin dispatch": {
			args:       []string{adpTStdin},
			ask:        func(_ context.Context, call cmdctx.Call) (string, error) { return call.Executable() },
			wantValue:  adpTExecutable,
			wantCounts: adpTCounts{Executable: 1},
		},
		// Catches a call whose working-directory lookup is not the process's.
		"success: working directory asked through the scanned dispatch": {
			args:       []string{adpTOrdinary},
			ask:        func(_ context.Context, call cmdctx.Call) (string, error) { return call.Cwd() },
			wantValue:  adpTCwd,
			wantCounts: adpTCounts{Cwd: 1},
		},
		"success: working directory asked through the stdin dispatch": {
			args:       []string{adpTStdin},
			ask:        func(_ context.Context, call cmdctx.Call) (string, error) { return call.Cwd() },
			wantValue:  adpTCwd,
			wantCounts: adpTCounts{Cwd: 1},
		},
		// Catches a call whose environment list is enumerated in advance or comes from elsewhere.
		"success: environment list asked through the scanned dispatch": {
			args: []string{adpTOrdinary},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				return strings.Join(call.Environ(), ","), nil
			},
			wantValue:  adpTEnviron,
			wantCounts: adpTCounts{Environ: 1},
		},
		"success: environment list asked through the stdin dispatch": {
			args: []string{adpTStdin},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				return strings.Join(call.Environ(), ","), nil
			},
			wantValue:  adpTEnviron,
			wantCounts: adpTCounts{Environ: 1},
		},
		// Catches a path resolver built from a home other than the process's home callback, or from a home
		// resolved in advance.
		"success: home asked through the path resolver of the scanned dispatch": {
			args:       []string{adpTOrdinary},
			ask:        func(_ context.Context, call cmdctx.Call) (string, error) { return call.Paths.HomeDir() },
			wantValue:  adpTHome,
			wantCounts: adpTCounts{Home: 1, HomeLookup: 1},
		},
		"success: home asked through the path resolver of the stdin dispatch": {
			args:       []string{adpTStdin},
			ask:        func(_ context.Context, call cmdctx.Call) (string, error) { return call.Paths.HomeDir() },
			wantValue:  adpTHome,
			wantCounts: adpTCounts{Home: 1, HomeLookup: 1},
		},
		// Catches a path resolver built without the process's lookup or working directory: the relative plugin
		// root comes from the lookup and is made absolute against the working directory.
		"success: plugin root asked through the path resolver of the scanned dispatch": {
			args: []string{adpTOrdinary},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				return call.Paths.PluginRoot("fixture-fallback")
			},
			wantValue:  filepath.Join(adpTCwd, "fixture-plugin"),
			wantCounts: adpTCounts{Cwd: 1},
		},
		"success: plugin root asked through the path resolver of the stdin dispatch": {
			args: []string{adpTStdin},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				return call.Paths.PluginRoot("fixture-fallback")
			},
			wantValue:  filepath.Join(adpTCwd, "fixture-plugin"),
			wantCounts: adpTCounts{Cwd: 1},
		},
		// Catches a call whose lookup is not the process's, or reports presence from the value instead of from
		// the process's lookup.
		"success: environment value asked through the scanned dispatch": {
			args: []string{adpTOrdinary},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				value, ok := call.Lookup("FIXTURE_KEY")
				return fmt.Sprintf("%q %t", value, ok), nil
			},
			wantValue: `"fixture-value" true`,
		},
		"success: an environment variable set to empty is present": {
			args: []string{adpTOrdinary},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				value, ok := call.Lookup("FIXTURE_EMPTY")
				return fmt.Sprintf("%q %t", value, ok), nil
			},
			wantValue: `"" true`,
		},
		"success: an unset environment variable is absent": {
			args: []string{adpTStdin},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				value, ok := call.Lookup("FIXTURE_UNSET")
				return fmt.Sprintf("%q %t", value, ok), nil
			},
			wantValue: `"" false`,
		},
		// Catches a missing version function, one that returns something other than the running build's
		// version, and one that resolves another fact or reads the input.
		"success: version asked through the scanned dispatch": {
			args:             []string{adpTOrdinary},
			ask:              func(_ context.Context, call cmdctx.Call) (string, error) { return call.Version(), nil },
			wantBuildVersion: true,
		},
		"success: version asked through the stdin dispatch": {
			args:             []string{adpTStdin},
			ask:              func(_ context.Context, call cmdctx.Call) (string, error) { return call.Version(), nil },
			wantBuildVersion: true,
		},
		// Catches a call whose input is not the process input, or was drained before the command read it.
		"success: input read directly through the scanned dispatch": {
			args: []string{adpTOrdinary},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				data, err := io.ReadAll(call.Stdin)
				return string(data), err
			},
			wantValue:  adpTInputText,
			wantCounts: adpTCounts{StdinRead: true},
		},
		"success: input read directly through the stdin dispatch": {
			args: []string{adpTStdin},
			ask: func(_ context.Context, call cmdctx.Call) (string, error) {
				data, err := io.ReadAll(call.Stdin)
				return string(data), err
			},
			wantValue:  adpTInputText,
			wantCounts: adpTCounts{StdinRead: true},
		},
		// Catches a gate read that is missing, reads another source, or was performed before the command asked
		// (the reader's unread length is checked when the command starts). The process input is a finite
		// in-memory reader, which the gate's read serves.
		"success: input read through the readiness gate's read": {
			args: []string{adpTGate},
			ask: func(ctx context.Context, call cmdctx.Call) (string, error) {
				data, err := call.ReadInput(ctx)
				return string(data), err
			},
			gate:      true,
			wantValue: adpTInputText,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			adpTGuard(t, func(t *testing.T) {
				fixture := adpTNewFixture(map[string]string{
					"FIXTURE_KEY": "fixture-value", "FIXTURE_EMPTY": "", "CLAUDE_PLUGIN_ROOT": "fixture-plugin",
				})
				var stdin io.Reader = fixture.input
				gateInput := strings.NewReader(adpTInputText)
				if tt.gate {
					stdin = gateInput
				}
				var calls int
				var got string
				commands := adpTCommands(func(ctx context.Context, call cmdctx.Call, _ *commandScan) int {
					calls++
					// The counts before the command asks show what the dispatch resolved by itself.
					if diff := gocmp.Diff(adpTCounts{}, fixture.observed()); diff != "" {
						t.Errorf("facts resolved before the command asked (-want +got):\n%s", diff)
					}
					if unread := gateInput.Len(); tt.gate && unread != len(adpTInputText) {
						t.Errorf("gate input already consumed when the command started: %d of %d bytes unread", unread, len(adpTInputText))
					}
					if tt.ask == nil {
						return 0
					}
					value, err := tt.ask(ctx, call)
					if err != nil {
						t.Errorf("asking for the fact: %v", err)
					}
					got = value
					return 0
				})
				var stdout, stderr bytes.Buffer
				argv := slices.Concat([]string{installedName}, tt.args)
				if status := runProcess(argv, stdin, &stdout, &stderr, fixture.process(), commands); status != 0 || calls != 1 {
					t.Fatalf("dispatch %q: status %d, %d calls; want status 0 and one call; stderr %q", argv, status, calls, stderr.String())
				}
				want := tt.wantValue
				if tt.wantBuildVersion {
					want = version.String()
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("fact value (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantCounts, fixture.observed()); diff != "" {
					t.Errorf("facts resolved by the end of the command (-want +got):\n%s", diff)
				}
			})
		})
	}
}

// adpTContextRows: the context the root is executed with reaches the command on both dispatches, still connected to
// its caller, and the root reports success exactly when the command's status is 0.
func adpTContextRows(t *testing.T) {
	tests := map[string]struct {
		args   []string
		status int
		// wantErr says whether the root's execution must report a failure to its caller.
		wantErr bool
	}{
		// Catches an adapter that passes context.Background, a context of its own, a context detached from the
		// caller's cancellation, or the caller's context on only one of the dispatches; and one that returns an
		// error for status 0, which the exit path would hide but the root's caller sees.
		"success: the scanned dispatch passes the caller's context": {
			args: []string{adpTOrdinary, "--fixture-flag"},
		},
		"success: the pair dispatch passes the caller's context": {
			args: []string{adpTPairs, "--fixture-option", "value"},
		},
		"success: the stdin dispatch passes the caller's context": {
			args: []string{adpTStdin},
		},
		// Catches an adapter that reports a nonzero status as success to the root's caller.
		"error: the scanned dispatch reports a nonzero status as a failure": {
			args: []string{adpTOrdinary}, status: 2, wantErr: true,
		},
		"error: the stdin dispatch reports a nonzero status as a failure": {
			args: []string{adpTStdin}, status: 2, wantErr: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			adpTGuard(t, func(t *testing.T) {
				fixture := adpTNewFixture(nil)
				var calls int
				var gotValue any
				var gotErr error
				commands := adpTCommands(func(ctx context.Context, _ cmdctx.Call, _ *commandScan) int {
					calls++
					if ctx != nil {
						gotValue, gotErr = ctx.Value(adpTKey{}), ctx.Err()
					}
					return tt.status
				})
				root := newRoot(installedName, commands, fixture.process())
				var stdout, stderr bytes.Buffer
				root.SetArgs(tt.args)
				root.SetIn(fixture.input)
				root.SetOut(&stdout)
				root.SetErr(&stderr)
				// The caller's context carries a value and is already cancelled, so a command that sees both is
				// connected to its caller.
				ctx, cancel := context.WithCancel(context.WithValue(t.Context(), adpTKey{}, "fixture-sentinel"))
				cancel()
				err := root.ExecuteContext(ctx)
				if calls != 1 {
					t.Fatalf("execute %q: %d calls, want one; stderr %q", tt.args, calls, stderr.String())
				}
				if diff := gocmp.Diff(any("fixture-sentinel"), gotValue); diff != "" {
					t.Errorf("context value seen by the command (-want +got):\n%s", diff)
				}
				if !errors.Is(gotErr, context.Canceled) {
					t.Errorf("context seen by the command has error %v; want the caller's cancellation", gotErr)
				}
				if got := err != nil; got != tt.wantErr {
					t.Errorf("ExecuteContext for status %d returned %v; want an error: %t", tt.status, err, tt.wantErr)
				}
			})
		})
	}
}

// adpTUsageRows: a root holding adapted commands keeps the existing behaviour for unknown and empty commands.
func adpTUsageRows(t *testing.T) {
	tests := map[string]struct {
		args       []string
		env        map[string]string
		homeErr    error
		wantStatus int
		wantStdout string
		wantStderr string
	}{
		// Catches a root that dispatches an unknown command to an adapted command or changes its status or text.
		"error: unknown command prints the usage with status 1": {
			args: []string{"not-a-fixture", "--json"}, env: map[string]string{"MODEL_GATEWAY_STATE_DIR": "fixture-state"},
			wantStatus: 1, wantStdout: adpTUsage("fixture-state"),
		},
		// Catches a root that gives the empty command a failing status once adapted commands are registered.
		"success: no command prints the usage with status 0": {
			env:        map[string]string{"MODEL_GATEWAY_STATE_DIR": "fixture-state"},
			wantStatus: 0, wantStdout: adpTUsage("fixture-state"),
		},
		"success: an empty command prints the usage with status 0": {
			args: []string{""}, env: map[string]string{"MODEL_GATEWAY_STATE_DIR": "fixture-state"},
			wantStatus: 0, wantStdout: adpTUsage("fixture-state"),
		},
		// Catches a usage path that prints the usage with a guessed state directory, or exits 0, when the home
		// directory that the default state directory needs cannot be resolved.
		"error: unknown command without a resolvable state directory": {
			args: []string{"not-a-fixture"}, homeErr: errors.New("fixture-home"),
			wantStatus: 1, wantStderr: "model-gateway: cannot determine the home directory: fixture-home\n",
		},
		"error: no command without a resolvable state directory": {
			homeErr:    errors.New("fixture-home"),
			wantStatus: 1, wantStderr: "model-gateway: cannot determine the home directory: fixture-home\n",
		},
		"error: an empty command without a resolvable state directory": {
			args: []string{""}, homeErr: errors.New("fixture-home"),
			wantStatus: 1, wantStderr: "model-gateway: cannot determine the home directory: fixture-home\n",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			adpTGuard(t, func(t *testing.T) {
				fixture := adpTNewFixture(tt.env)
				fixture.homeErr = tt.homeErr
				var calls int
				commands := adpTCommands(func(context.Context, cmdctx.Call, *commandScan) int {
					calls++
					return 0
				})
				var stdout, stderr bytes.Buffer
				argv := slices.Concat([]string{installedName}, tt.args)
				status := runProcess(argv, fixture.input, &stdout, &stderr, fixture.process(), commands)
				if diff := gocmp.Diff(tt.wantStatus, status); diff != "" {
					t.Errorf("exit status of %q (-want +got):\n%s", argv, diff)
				}
				if calls != 0 {
					t.Errorf("an adapted command ran %d times for %q; want none", calls, argv)
				}
				if diff := gocmp.Diff(tt.wantStdout, stdout.String()); diff != "" {
					t.Errorf("stdout (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(tt.wantStderr, stderr.String()); diff != "" {
					t.Errorf("stderr (-want +got):\n%s", diff)
				}
			})
		})
	}
}
