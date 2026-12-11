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

// Package cli registers and runs the model-gateway commands.
// Its Go-only __complete and __completeNoDesc commands are Cobra's shell
// completion protocol. Other unknown commands print the source usage text.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/catalog"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/completions"
	"github.com/zchee/claude-model-gateway/internal/cli/contextwindow"
	"github.com/zchee/claude-model-gateway/internal/cli/doctor"
	"github.com/zchee/claude-model-gateway/internal/cli/ensure"
	envcmd "github.com/zchee/claude-model-gateway/internal/cli/env"
	"github.com/zchee/claude-model-gateway/internal/cli/login"
	"github.com/zchee/claude-model-gateway/internal/cli/models"
	"github.com/zchee/claude-model-gateway/internal/cli/pin"
	"github.com/zchee/claude-model-gateway/internal/cli/readinessgate"
	"github.com/zchee/claude-model-gateway/internal/cli/serveshim"
	"github.com/zchee/claude-model-gateway/internal/cli/serveworker"
	"github.com/zchee/claude-model-gateway/internal/cli/setup"
	"github.com/zchee/claude-model-gateway/internal/cli/status"
	"github.com/zchee/claude-model-gateway/internal/cli/version"
	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/install"
	"github.com/zchee/claude-model-gateway/internal/launch"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	engmigrate "github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
	"github.com/zchee/claude-model-gateway/internal/readiness"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
	"github.com/zchee/claude-model-gateway/internal/shadow"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
)

// Process holds the facts about the running process that the commands may need. A nil function stands for a fact
// the caller cannot supply: the environment list is then empty, and a command that needs a missing home directory,
// working directory or executable fails with an ordinary error.
type Process struct {
	Lookup     func(string) (string, bool)
	Environ    func() []string
	Home, Cwd  func() (string, error)
	Executable func() (string, error)
	// Exit ends the process at once with a status; nil means a command never ends the process itself. Only the
	// request worker uses it, when its supervisor goes away before it serves.
	Exit func(int)
	// ObserveWorkerStartFence, when non-nil, observes worker start-fence phases for serve-shim.
	ObserveWorkerStartFence func(serveshim.WorkerStartFencePhase, int)
	// ObserveMigration receives checkpoints from the historical migration engine when set by code.
	// The public migrate command does not use it.
	ObserveMigration engmigrate.EffectObserver
	// OpenShadowEvidence replaces the report's evidence opener when non-nil.
	// The report owns and closes any file the opener returns.
	OpenShadowEvidence func(stateDir string) (*os.File, int64, error)
	admitStateDir      func(func() (string, error), func(string) string) (string, bool, error)
	relativeStateError func(string) error
}

// Run dispatches argv, including the executable name, and returns an exit status.
// It uses lookup and home without reading the process environment. Child commands receive registered
// variables as NAME=value entries, with the admitted state directory appended. Run supplies no working
// directory or executable.
func Run(argv []string, stdin io.Reader, stdout, stderr io.Writer, lookup func(string) (string, bool), home func() (string, error)) int {
	return run(argv, stdin, stdout, stderr, lookup, home, sourceCommands())
}

// RunProcess dispatches argv like Run, taking every fact about the running process from p.
func RunProcess(argv []string, stdin io.Reader, stdout, stderr io.Writer, p Process) int {
	return RunProcessContext(context.Background(), argv, stdin, stdout, stderr, p)
}

func run(argv []string, stdin io.Reader, stdout, stderr io.Writer, lookup func(string) (string, bool), home func() (string, error), commands []sourceCommand) int {
	p := Process{Lookup: lookup, Home: home}
	// Without a lookup there are no registered variables to list; a nil Environ supplies the empty list.
	if lookup != nil {
		p.Environ = func() []string {
			var entries []string
			for _, variable := range config.Variables() {
				if variable.Name == "MODEL_GATEWAY_STATE_DIR" {
					// State is supplied from admission, not by enumerating the raw override again.
					continue
				}
				if value, ok := lookup(variable.Name); ok {
					entries = append(entries, variable.Name+"="+value)
				}
			}
			return entries
		}
	}
	return runProcess(argv, stdin, stdout, stderr, p, commands)
}

var (
	errNoHome = errors.New("home directory is not available")
	errNoCwd  = errors.New("working directory is not available")
)

func runProcess(argv []string, stdin io.Reader, stdout, stderr io.Writer, p Process, commands []sourceCommand) int {
	return runProcessContext(context.Background(), argv, stdin, stdout, stderr, p, commands)
}

// runProcessContext dispatches argv with ctx as the context of the command it runs.
func runProcessContext(ctx context.Context, argv []string, stdin io.Reader, stdout, stderr io.Writer, p Process, commands []sourceCommand) int {
	if p.Lookup == nil {
		p.Lookup = func(string) (string, bool) { return "", false }
	}
	if p.Home == nil {
		p.Home = func() (string, error) { return "", errNoHome }
	}
	if p.Cwd == nil {
		p.Cwd = func() (string, error) { return "", errNoCwd }
	}
	var args []string
	if len(argv) > 1 {
		args = argv[1:]
		p.relativeStateError = relativeStatePolicy(args)
	}
	if handled, status := runShadowGate(args, stdin, stdout, stderr, p); handled {
		return status
	}
	lookup, home := p.Lookup, p.Home
	name := commandName(argv)
	root := newRoot(name, commands, p)
	var command string
	if len(args) > 0 {
		command = args[0]
	}
	// The first token is the command even when it looks like a flag. Cobra's
	// command finder can skip flags, so check the exact token before delegating.
	// Go-only exceptions: Cobra's generated scripts use __complete and
	// __completeNoDesc. Cobra's completion code reads the live environment and
	// may write to the process's stderr, outside the injected lookups and writers.
	if command != cobra.ShellCompRequestCmd && command != cobra.ShellCompNoDescRequestCmd &&
		!slices.ContainsFunc(root.Commands(), func(cmd *cobra.Command) bool { return cmd.Name() == command }) {
		state, err := paths.New(lookup, home, p.Cwd).StateDir()
		if err != nil {
			// HomeDir wraps fallback lookup failures; usage already supplies its own context.
			if cause := errors.Unwrap(err); cause != nil {
				err = cause
			}
			_, _ = fmt.Fprintf(stderr, "model-gateway: cannot determine the home directory: %v\n", err)
			return 1
		}
		requestLog, ok := lookup("CODEX_GATEWAY_REQUEST_LOG_PATH")
		if !ok {
			requestLog = ""
		}
		_, _ = fmt.Fprintln(stdout, argscan.Usage(name, state, requestLog))
		if command != "" {
			return 1
		}
		return 0
	}
	root.SetArgs(args)
	root.SetIn(stdin)
	root.SetOut(stdout)
	root.SetErr(stderr)
	if err := root.ExecuteContext(ctx); err != nil {
		// A command that returned its own nonzero status has already reported it; that status is the exit status.
		if status, ok := errors.AsType[statusError](err); ok {
			return int(status)
		}
		return 1
	}
	return 0
}

const installedName = "model-gateway"

// commandName keeps help and shell completions aligned with either installed binary name.
func commandName(argv []string) string {
	if len(argv) > 0 {
		name := strings.TrimSuffix(filepath.Base(argv[0]), ".exe")
		if name == "claude-model-gateway" {
			return name
		}
	}
	return installedName
}

type scanMode uint8

const (
	scanNone scanMode = iota
	scanPresence
	scanPairs
	scanStdin
)

type sourceCommand struct {
	name, short string
	hidden      bool
	mode        scanMode
	flags       []string // Exact presence tokens, or option names in pair mode.
	handle      func(invocation) error
}

type invocation struct {
	paths                   paths.Resolver
	admit                   func(func() (string, error), func(string) string) (string, bool, error)
	ctx                     context.Context // The context the root was executed with.
	name                    string
	scan                    *commandScan // Nil for the early stdin-only dispatch.
	streams                 argscan.Streams
	stdin                   io.Reader
	lookup                  func(string) (string, bool)
	environ                 func() []string
	home, cwd               func() (string, error)
	executable              func() (string, error)
	exit                    func(int)
	observeWorkerStartFence func(serveshim.WorkerStartFencePhase, int)
}

type commandScan struct {
	present     map[string]bool
	pairOptions []string
	pairs       []argscan.Pair
}

func sourceCommands() []sourceCommand {
	commands := []sourceCommand{
		// lib/commands.js:2936.
		{
			name: "setup", short: "Install the proxy binary", mode: scanPresence, flags: []string{"--preserve-wiring"},
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, scan *commandScan) int {
				return setup.Run(setup.WithLifecycle(ctx, setup.Lifecycle{Start: startFromCall}), call, scanFlag(scan, "--preserve-wiring"))
			}),
		},
		// lib/commands.js:2937-2943.
		{
			name: "login", short: "Run the ChatGPT OAuth flow", mode: scanPresence, flags: []string{"--device"},
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, scan *commandScan) int {
				return login.Run(ctx, call, scanFlag(scan, "--device"))
			}),
		},
		// lib/commands.js:2944-2948.
		{name: "start", short: "Start the proxy and shim", mode: scanNone, handle: startCommand},
		// lib/commands.js:2951-2960.
		{name: "stop", short: "Stop the proxy and shim", mode: scanNone, handle: stopCommand},
		// lib/commands.js:2961-2964.
		{
			name: "ensure", short: "Maintain installed wiring and start unless intentionally stopped", mode: scanPresence, flags: []string{"--quiet"},
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, scan *commandScan) int {
				return ensure.Run(ensure.WithLifecycle(ctx, ensure.Lifecycle{Start: startFromCall}), call, scanFlag(scan, "--quiet"))
			}),
		},
		// lib/commands.js:633-638,2949.
		{name: "recover", short: "Restore readiness without settings, pin, or cache maintenance", mode: scanNone, handle: recoverCommand},
		// bin/model-gateway.js:4-6 and lib/readiness-gate.js:52-63.
		{
			name: "readiness-gate", short: "Check readiness for a hook event", hidden: true, mode: scanStdin,
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, _ *commandScan) int {
				return readinessgate.Run(readinessgate.WithLifecycle(ctx, readinessgate.Lifecycle{Recover: recoverFromCall}), call)
			}),
		},
		// lib/commands.js:955-968,3027.
		{
			name: "status", short: "Show what is running", mode: scanNone,
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, _ *commandScan) int {
				return status.Run(ctx, call)
			}),
		},
		// lib/commands.js:3028-3032.
		{
			name: "models", short: "Show the models advertised to Claude Code", mode: scanNone,
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, _ *commandScan) int {
				return models.Run(ctx, call)
			}),
		},
		// lib/commands.js:2078-2080,2097-2100.
		{
			name: "catalog", short: "Print the sidequest-readable model catalog", mode: scanPresence, flags: []string{"--json", "--refresh"},
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, scan *commandScan) int {
				return catalog.Run(ctx, call, scanFlag(scan, "--json"), scanFlag(scan, "--refresh"))
			}),
		},
		// lib/commands.js:1075-1103.
		{
			name: "pin", short: "Show or persist model pin overrides", mode: scanPairs, flags: []string{"--opus", "--sonnet", "--fable"},
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, scan *commandScan) int {
				return pin.Run(ctx, call, scanPairsList(scan))
			}),
		},
		// lib/commands.js:1001-1012 and lib/context-window.js:20-29.
		{
			name: "context-window", short: "Show or persist context windows per backend", mode: scanPairs,
			flags: []string{"--claude", "--codex", "--grok", "--codex-compact-at", "--grok-compact-at"},
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, scan *commandScan) int {
				return contextwindow.Run(ctx, call, scanPairsList(scan))
			}),
		},
		// lib/commands.js:1134-1146.
		{
			name: "env", short: "Print the Claude Code environment block or change wiring", mode: scanPresence,
			flags: []string{"--reconcile", "--remove", "--write-project", "--write-user", "--mode", "--show-mode"},
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, scan *commandScan) int {
				return envcmd.Run(ctx, call, scanFlagsMap(scan))
			}),
		},
		// bin/model-gateway.js:7 and lib/commands.js:1397,3037.
		{
			name: "doctor", short: "Run a full gateway health check", mode: scanNone,
			handle: adaptStatus(func(ctx context.Context, call cmdctx.Call, _ *commandScan) int {
				return doctor.Run(ctx, call)
			}),
		},
		// lib/commands.js:2456-2905,3039.
		{name: "serve-shim", short: "Run the router in the foreground (internal)", mode: scanNone, handle: serveShim},
		// lib/commands.js:3040 and lib/request-worker.js:1208 onward.
		{name: "serve-worker", short: "Run the worker in the foreground", hidden: true, mode: scanNone, handle: serveWorker},
	}
	for i, cmd := range commands {
		var normalize func(string) string
		switch cmd.name {
		case "models": // Endpoint only.
			continue
		case readinessGateName, "env", "pin": // These handlers validate input before admission.
			continue
		case "setup", "ensure":
			normalize = filepath.Clean
		}
		commands[i].handle = func(inv invocation) error {
			call := cmdctx.Call{Paths: inv.paths, Lookup: inv.lookup, Environ: inv.environ, AdmitStateDir: inv.admit}
			if err := call.BindStateDir(inv.cwd, normalize); err != nil {
				return reportFatal(inv.streams.Error, err)
			}
			inv.paths, inv.lookup, inv.environ, inv.admit = call.Paths, call.Lookup, call.Environ, nil
			return cmd.handle(inv)
		}
	}
	return commands
}

func scanFlag(scan *commandScan, flag string) bool {
	return scan != nil && scan.present[flag]
}

func scanFlagsMap(scan *commandScan) map[string]bool {
	if scan == nil {
		return nil
	}
	return scan.present
}

func scanPairsList(scan *commandScan) []argscan.Pair {
	if scan == nil {
		return nil
	}
	return scan.pairs
}

func newRoot(name string, commands []sourceCommand, p Process) *cobra.Command {
	root := &cobra.Command{
		Use:               name,
		Short:             "Manage the Claude Code model gateway",
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
	}
	root.SetErrPrefix(installedName + ":")
	resolver := paths.New(p.Lookup, p.Home, p.Cwd)
	p.admitStateDir = func(cwd func() (string, error), normalize func(string) string) (string, bool, error) {
		state, explicit, err := admitStateDir(Process{Lookup: p.Lookup, Cwd: cwd, relativeStateError: p.relativeStateError}, resolver, normalize)
		if errors.Is(err, errLegacyState) || errors.Is(err, errUnconfirmedState) {
			err = fmt.Errorf("%w.", err) //nolint:staticcheck // Command handlers print this operator diagnostic verbatim.
		}
		return state, explicit, err
	}
	for _, spec := range commands {
		cmd := &cobra.Command{
			Use:                spec.name,
			Short:              spec.short,
			Hidden:             spec.hidden,
			DisableFlagParsing: true,
			SilenceUsage:       true,
			RunE: func(cmd *cobra.Command, args []string) error {
				ctx := cmd.Context()
				if ctx == nil {
					ctx = context.Background()
				}
				stdout, stderr := cmd.OutOrStdout(), cmd.ErrOrStderr()
				call := invocation{
					paths: resolver,
					admit: p.admitStateDir,
					ctx:   ctx,
					name:  spec.name, stdin: cmd.InOrStdin(),
					lookup: p.Lookup, environ: p.Environ, home: p.Home, cwd: p.Cwd, executable: p.Executable, exit: p.Exit,
					observeWorkerStartFence: p.ObserveWorkerStartFence,
				}
				if spec.mode == scanStdin {
					call.streams = argscan.Streams{Log: stdout, Output: stdout, Error: stderr}
					return handled(cmd, spec.handle(call))
				}
				scan := argscan.Scan(args)
				call.streams = scan.Streams(stdout, stderr)
				call.scan = &commandScan{}
				if spec.mode == scanPresence {
					call.scan.present = make(map[string]bool, len(spec.flags))
					for _, flag := range spec.flags {
						call.scan.present[flag] = scan.Has(flag)
					}
				}
				if spec.mode == scanPairs {
					// Keep unrecognized option tokens so that handlers can reject them.
					call.scan.pairOptions = spec.flags
					call.scan.pairs = slices.Collect(scan.Pairs())
				}
				return handled(cmd, spec.handle(call))
			},
		}
		root.AddCommand(cmd)
	}
	root.AddCommand(version.NewCommand(), completions.NewCommand(), newHookCommand(p), newMigrateCommand())
	return root
}

// errReported is returned by a command that already wrote its failure to stderr; it only sets the exit status.
var errReported = errors.New("model-gateway: failure already reported")

// handled passes a command's result to cobra, which prints every error except errReported and statusError.
func handled(cmd *cobra.Command, err error) error {
	if _, ok := errors.AsType[statusError](err); ok || errors.Is(err, errReported) {
		cmd.SilenceErrors = true
	}
	return err
}

// serveShim runs the supervisor in the foreground (lib/commands.js:3039). Its worker is this executable. Without an
// executable lookup the supervisor gets an empty path, which it refuses only after resolving its state directory.
//
// The proxy's legacy authority is judged against this installation's root, the plugin root the environment names or
// else the gateway home, and against the directories of the plugin registry files. Neither the root nor a registry
// file is resolved against the working directory, and the root must be a clean absolute path; the state directory,
// the executable and a registry entry never decide it. A failure to resolve any of them is handed to the supervisor,
// which refuses only a managed proxy over it, and grants no root it could not resolve.
func serveShim(call invocation) error {
	if err := selfinstall.CheckLegacy(call.ctx, call.paths); err != nil {
		return reportFatal(call.streams.Error, err)
	}
	var executable string
	if call.executable != nil {
		path, err := call.executable()
		if err != nil {
			return reportFatal(call.streams.Error, fmt.Errorf("could not locate the worker executable: %w", err))
		}
		executable = path
	}
	var environ []string
	if call.environ != nil {
		environ = call.environ()
	}
	resolver := paths.New(call.lookup, call.home, func() (string, error) {
		return "", errors.New("the supervisor does not resolve paths against a working directory")
	})
	root, rootErr := installationRoot(call.lookup, resolver)
	if rootErr == nil && (!filepath.IsAbs(root) || filepath.Clean(root) != root) {
		rootErr = fmt.Errorf("this installation's root %q must be a clean absolute path", root)
	}
	if rootErr != nil {
		root = ""
	}
	files, registryErr := resolver.PluginRegistryPaths()
	if registryErr != nil {
		registryErr = fmt.Errorf("could not resolve the plugin registries: %w", registryErr)
	}
	if err := selfinstall.CheckLegacy(call.ctx, call.paths); err != nil {
		return reportFatal(call.streams.Error, err)
	}
	return reportFatal(call.streams.Error, serveshim.Run(call.ctx, serveshim.Options{
		Environment: environ, Home: call.home, Executable: executable,
		Version: version.String(), Stdout: call.streams.Output, Stderr: call.streams.Error,
		PluginRoot: root, RegistryDirs: install.RegistryDirectories(files), ProxyPathsErr: errors.Join(rootErr, registryErr),
		ObserveWorkerStartFence: call.observeWorkerStartFence,
	}))
}

// serveWorker runs the request worker in the foreground (lib/commands.js:3040).
func serveWorker(call invocation) error {
	if err := selfinstall.CheckLegacy(call.ctx, call.paths); err != nil {
		return reportFatal(call.streams.Error, err)
	}
	return reportFatal(call.streams.Error, serveworker.Run(call.ctx, serveworker.Options{
		Paths: &call.paths, Lookup: call.lookup, Home: call.home, Cwd: call.cwd,
		Version: version.String(), Stdout: call.streams.Output, Stderr: call.streams.Error, Exit: call.exit,
	}))
}

// startCommand starts or replaces the shim supervisor under the lifecycle lock (lib/commands.js:2944-2948).
func startCommand(call invocation) error {
	ctx, release, err := selfinstall.AdmitLifecycleHome(call.ctx, call.paths)
	if err != nil {
		return reportFatal(call.streams.Error, err)
	}
	defer release()
	call.ctx = ctx
	gateway, err := launchGateway(call)
	if err != nil {
		return reportFatal(call.streams.Error, err)
	}
	if err := selfinstall.InitializeAdmittedState(call.ctx, call.paths); err != nil {
		return reportFatal(call.streams.Error, err)
	}
	outcome, err := gateway.Start(call.ctx, launch.StartRequest{Operation: "start", ResumeIntent: true})
	return reportStartOutcome(call.streams.Error, outcome, err)
}

// recoverCommand restores a stopped-down or stale supervisor quietly unless recovery is disabled in settings
// (lib/commands.js:633-638,2949).
func recoverCommand(call invocation) error {
	resolver := call.paths
	cwd, err := call.cwd()
	if err != nil {
		cwd = ""
	}
	home, err := resolver.HomeDir()
	if err != nil {
		home = ""
		if h, homeErr := call.home(); homeErr == nil {
			home = h
		}
	}
	settings := readiness.ReadSettings(cwd, home)
	if enabled, ok := readiness.PluginEnabled(settings, readiness.PluginID); ok && !enabled {
		_, _ = fmt.Fprintf(call.streams.Error, "Model Gateway recovery is explicitly disabled; re-enable %s in enabledPlugins or unwire with env --remove.\n", readiness.PluginID)
		return nil
	}
	ctx, release, err := selfinstall.AdmitLifecycleHome(call.ctx, call.paths)
	if err != nil {
		return reportFatal(call.streams.Error, err)
	}
	defer release()
	call.ctx = ctx
	gateway, err := launchGateway(call)
	if err != nil {
		return reportFatal(call.streams.Error, err)
	}
	if err := selfinstall.InitializeAdmittedState(call.ctx, call.paths); err != nil {
		return reportFatal(call.streams.Error, err)
	}
	outcome, err := gateway.Start(call.ctx, launch.StartRequest{Operation: "recover", Quiet: true})
	return reportStartOutcome(call.streams.Error, outcome, err)
}

func reportStartOutcome(stderr io.Writer, outcome launch.Outcome, err error) error {
	if err != nil {
		return reportFatal(stderr, err)
	}
	if !outcome.OK {
		return reportFatal(stderr, errors.New(outcome.Reason))
	}
	return nil
}

// stopCommand records the intentional stop and stops this state root's supervisor, its remaining worker and its
// proxy (lib/commands.js:2951-2960). A refusal or a stop that did not complete is printed on stderr with one prefix
// and a final period; a refusal of a holder that may not be stopped has also been printed on stdout. After a proven
// self-stop only the fixed unconfirmed line is printed, also when the command's context ended beside it. `stopped`
// goes to the Log stream only after a complete stop. Any other error is printed as a serve command's error.
func stopCommand(call invocation) error {
	ctx, release, err := selfinstall.AdmitLifecycleHome(call.ctx, call.paths)
	if err != nil {
		return reportFatal(call.streams.Error, err)
	}
	defer release()
	call.ctx = ctx
	gateway, err := stopGateway(call)
	if err != nil {
		return reportFatal(call.streams.Error, err)
	}
	if err := selfinstall.InitializeAdmittedState(call.ctx, call.paths); err != nil {
		return reportFatal(call.streams.Error, err)
	}
	text, err := gateway.Stop(call.ctx)
	switch {
	case text != "":
		_, _ = fmt.Fprintf(call.streams.Error, "%s: %s.\n", installedName, strings.ReplaceAll(text, "\n", "; "))
		return errReported
	case err != nil:
		return reportFatal(call.streams.Error, err)
	}
	_, _ = fmt.Fprintln(call.streams.Log, "stopped")
	return nil
}

// stopGateway returns the Gateway a stop runs with: the state root and the public port resolved as serve-shim
// resolves them, the root's record store and the native probe, the lifecycle lock owned by this process on this host,
// and the invocation's streams. The Node-gateway predicate is always set, so that a Node gateway on the public port is
// refused and never asked to stop itself. It is given this installation's root and the directories of the plugin
// registries, which tell this installation's Node gateway from another one's. The root is CLAUDE_PLUGIN_ROOT when the
// environment names one, and the gateway home otherwise; it is never derived from the executable, the state directory
// or the working directory, and no registry entry is selected for it. A root that cannot be resolved or is not
// absolute, a registry list or a host name that cannot be resolved fails the stop before the lock is taken or anything
// is published: the lock's owner record must name this host, since a lock whose host is empty would match another
// owner's empty host.
func stopGateway(call invocation) (launch.Gateway, error) {
	gateway, _, err := newGatewayBase(call)
	return gateway, err
}

func startFromCall(ctx context.Context, call cmdctx.Call, req launch.StartRequest, notice func(string)) (launch.Outcome, error) {
	// setup and ensure already hold StateDir's lifecycle lock with an empty Host; omit Host here so Start joins that lock cleanly.
	gateway, err := launchGatewayFromCall(call, notice, false)
	if err != nil {
		return launch.Outcome{}, err
	}
	return gateway.Start(ctx, req)
}

func recoverFromCall(ctx context.Context, call cmdctx.Call) (launch.Outcome, error) {
	gateway, err := launchGatewayFromCall(call, nil, true)
	if err != nil {
		return launch.Outcome{}, err
	}
	return gateway.Start(ctx, launch.StartRequest{Operation: "recover", Quiet: true})
}

func launchGatewayFromCall(call cmdctx.Call, notice func(string), requireLockHost bool) (launch.Gateway, error) {
	ver := version.String()
	if call.Version != nil {
		if v := call.Version(); v != "" {
			ver = v
		}
	}
	return launchGatewayWithCwd(call.Lookup, call.Paths, call.Streams, call.Executable, call.Environ, ver, notice, requireLockHost, call.Cwd)
}

func launchGateway(call invocation) (launch.Gateway, error) {
	if err := selfinstall.CheckLegacy(call.ctx, call.paths); err != nil {
		return launch.Gateway{}, err
	}
	resolver := call.paths
	return launchGatewayWithCwd(call.lookup, resolver, call.streams, call.executable, call.environ, version.String(), nil, true, call.cwd)
}

func launchGatewayWithCwd(lookup func(string) (string, bool), resolver paths.Resolver, streams argscan.Streams, executableFn func() (string, error), environFn func() []string, ver string, notice func(string), requireLockHost bool, cwd func() (string, error)) (launch.Gateway, error) {
	gateway, err := launchGatewayWith(lookup, resolver, streams, executableFn, environFn, ver, notice, requireLockHost)
	if err == nil {
		gateway.Cwd = cwd
	}
	return gateway, err
}

func launchGatewayWith(
	lookup func(string) (string, bool),
	resolver paths.Resolver,
	streams argscan.Streams,
	executableFn func() (string, error),
	environFn func() []string,
	ver string,
	notice func(string),
	requireLockHost bool,
) (launch.Gateway, error) {
	if executableFn == nil {
		return launch.Gateway{}, errors.New("could not locate the gateway executable: no executable lookup")
	}
	exe, err := executableFn()
	if err != nil {
		return launch.Gateway{}, fmt.Errorf("could not locate the gateway executable: %w", err)
	}
	if !filepath.IsAbs(exe) {
		return launch.Gateway{}, fmt.Errorf("the gateway executable %q must be an absolute path", exe)
	}
	exe = filepath.Clean(exe)
	gateway, probe, err := newGatewayBaseFromResolver(lookup, resolver, streams, requireLockHost)
	if err != nil {
		return launch.Gateway{}, err
	}
	var environ []string
	if environFn != nil {
		environ = environFn()
	}
	if notice != nil {
		gateway.Error = noticeWriter{fn: notice}
	}
	if !shadow.Enabled(lookup) {
		gateway.ProxyPort, err = serveshim.ProxyPort(lookup)
		if err != nil {
			return launch.Gateway{}, err
		}
	}
	gateway.ProxyBinary = paths.ProxyBinary(gateway.StateDir)
	gateway.Executable = exe
	stable, err := selfinstall.StableCommandPath(resolver)
	if err != nil {
		return launch.Gateway{}, err
	}
	gateway.StableCommand = stable
	gateway.Version = ver
	gateway.Environ = environ
	gateway.DrainTimeoutMS = config.DrainTimeout.Get(lookup)
	healthPort := gateway.PublicPort
	if worker := config.WorkerPort(lookup); !math.IsNaN(worker) && worker >= 1 && worker <= math.MaxUint16 && worker == math.Trunc(worker) {
		healthPort = uint16(worker)
	}
	gateway.Readiness = launch.Readiness{
		Files: lifecycle.Files{StateDir: gateway.StateDir},
		Probe: func(ctx context.Context) bool {
			h := shimstate.FetchHealth(ctx, healthPort)
			return h != nil && h.OK
		},
		Alive: probe.Alive,
		Now:   time.Now,
		Wait:  pauseFor,
	}
	gateway.Shim = shimstate.Reader{
		Authority:  gateway.Authority,
		Processes:  probe,
		PublicPort: gateway.PublicPort,
		HealthPort: healthPort,
		Warn:       streams.Error,
	}
	execs := sweepExecutables(stable, exe)
	gateway.Sweep = func(ctx context.Context, supervisor ownership.Owner) {
		sweeper := launch.OrphanSweeper{
			StateDir:    gateway.StateDir,
			Version:     gateway.Version,
			Executables: execs,
			Processes:   probe,
		}
		if observe, _ := ctx.Value(observeOrphanSweeperKey{}).(func(launch.OrphanSweeper)); observe != nil {
			observe(sweeper)
		}
		sweeper.Sweep(ctx, supervisor)
	}
	return gateway, nil
}

// observeOrphanSweeperKey carries a func(launch.OrphanSweeper) that receives, read-only, the sweeper a
// gateway sweep is about to run. No production caller sets it; a missing or nil value changes nothing.
type observeOrphanSweeperKey struct{}

func newGatewayBase(call invocation) (launch.Gateway, procinfo.Probe, error) {
	return newGatewayBaseFromResolver(call.lookup, call.paths, call.streams, true)
}

func newGatewayBaseFromResolver(
	lookup func(string) (string, bool),
	resolver paths.Resolver,
	streams argscan.Streams,
	requireLockHost bool,
) (launch.Gateway, procinfo.Probe, error) {
	state, err := resolver.StateDir()
	if err != nil {
		return launch.Gateway{}, procinfo.Probe{}, fmt.Errorf("could not resolve the gateway state directory: %w", err)
	}
	if !filepath.IsAbs(state) || filepath.Clean(state) != state {
		return launch.Gateway{}, procinfo.Probe{}, fmt.Errorf("the gateway state directory %q must be a clean absolute path", state)
	}
	port := config.PublicPort.Get(lookup)
	if math.IsNaN(port) || port < 0 || port > math.MaxUint16 || port != math.Trunc(port) {
		return launch.Gateway{}, procinfo.Probe{}, errors.New("CODEX_GATEWAY_PORT is not a valid port")
	}
	current, err := installationRoot(lookup, resolver)
	if err != nil {
		return launch.Gateway{}, procinfo.Probe{}, err
	}
	// A relative home gives a relative gateway home, which can name no installation.
	if !filepath.IsAbs(current) {
		return launch.Gateway{}, procinfo.Probe{}, fmt.Errorf("this installation's root %q must be an absolute path", current)
	}
	files, err := resolver.PluginRegistryPaths()
	if err != nil {
		return launch.Gateway{}, procinfo.Probe{}, fmt.Errorf("could not resolve the plugin registries: %w", err)
	}
	var host string
	if requireLockHost {
		host, err = lockHost(os.Hostname)
		if err != nil {
			return launch.Gateway{}, procinfo.Probe{}, err
		}
	}
	probe := procinfo.New(lookup)
	return launch.Gateway{
		CheckLegacy: func(ctx context.Context) error { return selfinstall.CheckLegacy(ctx, resolver) },
		StateDir:    state,
		PublicPort:  uint16(port),
		Authority: ownership.Authority{
			Records:   ownership.Store{Root: state},
			Processes: probe,
			Probe:     &probe,
			Legacy:    ownership.NodeGateway(current, install.RegistryDirectories(files)),
		},
		Lock: lifecycle.Lock{StateDir: state, PID: os.Getpid(), Host: host},
		Log:  streams.Log, Output: streams.Output, Error: streams.Error,
	}, probe, nil
}

type noticeWriter struct {
	fn func(string)
}

func (w noticeWriter) Write(p []byte) (int, error) {
	if w.fn != nil {
		for line := range strings.SplitSeq(strings.TrimRight(string(p), "\r\n"), "\n") {
			if trimmed := strings.TrimSpace(line); trimmed != "" {
				w.fn(trimmed)
			}
		}
	}
	return len(p), nil
}

func sweepExecutables(stable, exe string) []string {
	var execs []string
	add := func(p string) {
		if p != "" && filepath.IsAbs(p) && filepath.Clean(p) == p && !slices.Contains(execs, p) {
			execs = append(execs, p)
		}
	}
	add(exe)
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		add(resolved)
	}
	add(stable)
	// Only the configuration route may be linked. A link below it must not authorize an unrelated image.
	goHome := filepath.Dir(filepath.Dir(stable))
	if physicalConfig, err := filepath.EvalSymlinks(filepath.Dir(goHome)); err == nil {
		physical := filepath.Join(physicalConfig, filepath.Base(goHome), "bin", installedName)
		if resolved, err := filepath.EvalSymlinks(stable); err == nil && resolved == physical {
			add(resolved)
		}
	}
	return execs
}

func pauseFor(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// lockHost returns the host name that the lifecycle lock's owner record carries. A lookup that fails, or that
// returns an empty name, is an error: a lock whose host is empty would match another owner's empty host.
func lockHost(hostname func() (string, error)) (string, error) {
	host, err := hostname()
	if err != nil {
		return "", fmt.Errorf("could not determine this host's name for the lifecycle lock: %w", err)
	}
	if host == "" {
		return "", errors.New("could not determine this host's name for the lifecycle lock: the name is empty")
	}
	return host, nil
}

// installationRoot returns the root that tells this installation's Node gateway from another installation's: the
// plugin root when the environment names one, and the gateway home otherwise. The executable, the state directory and
// the working directory never decide it.
func installationRoot(lookup func(string) (string, bool), resolver paths.Resolver) (string, error) {
	var root string
	var err error
	if config.PluginRoot.Get(lookup) != "" {
		root, err = resolver.PluginRoot("")
	} else {
		root, err = resolver.LegacyGatewayHome()
	}
	if err != nil {
		return "", fmt.Errorf("could not resolve this installation's root: %w", err)
	}
	return root, nil
}

// reportFatal writes the command's fatal error with one "model-gateway: " prefix, followed by any evaluated legacy
// cause. It returns errReported so that the exit status is set without a second copy. The serve commands print only
// non-fatal diagnostics themselves. A nil err stays nil.
func reportFatal(stderr io.Writer, err error) error {
	if err == nil {
		return nil
	}
	if cmdctx.WriteLegacyRefusal(stderr, err) {
		return errReported
	}
	if errors.Is(err, engmigrate.ErrLegacy) && err.Error() == engmigrate.ErrLegacy.Error() {
		_, _ = fmt.Fprintln(stderr, engmigrate.LegacyInstallationMessage)
		return errReported
	}
	const prefix = installedName + ": "
	line := strings.ReplaceAll(strings.TrimRight(causeText(err, prefix), "\n"), "\n", "; ")
	for strings.HasPrefix(line, prefix) {
		line = line[len(prefix):]
	}
	_, _ = fmt.Fprintln(stderr, prefix+line)
	return errReported
}

// causeText returns err's message with prefix dropped from the start of each wrapped cause's own message, which an
// error that wraps or joins causes would otherwise repeat. A cause is recognised only where its wrapper puts it: at the
// end of a wrapping message, or as one whole line of a joined one. Any other text, including data such as a path that
// contains prefix, is kept as it is.
func causeText(err error, prefix string) string {
	msg := err.Error()
	own := func(cause error) string {
		text := causeText(cause, prefix)
		for strings.HasPrefix(text, prefix) {
			text = text[len(prefix):]
		}
		return text
	}
	switch e := err.(type) { //nolint:errorlint // Each level of the chain is visited in turn; only err's own causes are matched here.
	case interface{ Unwrap() error }:
		if cause := e.Unwrap(); cause != nil {
			if head, ok := strings.CutSuffix(msg, cause.Error()); ok {
				return head + own(cause)
			}
		}
	case interface{ Unwrap() []error }:
		causes := e.Unwrap()
		lines := make([]string, len(causes))
		for i, cause := range causes {
			if cause == nil {
				return msg
			}
			lines[i] = cause.Error()
		}
		if msg == strings.Join(lines, "\n") {
			for i, cause := range causes {
				lines[i] = own(cause)
			}
			return strings.Join(lines, "\n")
		}
	}
	return msg
}
