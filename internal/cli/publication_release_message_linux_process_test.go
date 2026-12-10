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

//go:build process && linux

package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/cli/argscan"
	"github.com/zchee/claude-model-gateway/internal/cli/cmdctx"
	"github.com/zchee/claude-model-gateway/internal/cli/ensure"
	envcmd "github.com/zchee/claude-model-gateway/internal/cli/env"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

const (
	// plmTReleasePrefix starts the report of a failed release of the publication lock; the home follows it.
	plmTReleasePrefix = "cannot release model-gateway publication at "
	// plmTVerifyPrefix starts the diagnostic the commands print for an installation they cannot verify.
	plmTVerifyPrefix = "cannot verify model-gateway installation at "
	// plmTPublishPrefix starts the report of a failed publication of the command launcher; the launcher follows it.
	plmTPublishPrefix = "cannot publish model-gateway command launcher at "
	// plmTVerifyOp is the operation the eligibility check's own path error names before the gateway home.
	plmTVerifyOp = "verify"
	// plmTDiagPrefix starts every diagnostic line the commands print.
	plmTDiagPrefix = "model-gateway: "

	// plmTBogusEntry names an entry of the migration root that is not a journal. The eligibility check lists the root
	// and refuses such a name before it reads anything else, so the check fails with plmTBogusCause.
	plmTBogusEntry = "not-a-journal"
	// plmTBogusCause is the cause the eligibility check reports for plmTBogusEntry.
	plmTBogusCause = `migration root entry "not-a-journal" is not a journal named by a valid UTC timestamp`

	// plmTEmptyVersionCause is the cause of the publication's failure when the command reports an empty release
	// version.
	plmTEmptyVersionCause = "publish: the release version is empty"
	// plmTVersion is the release version the command reports when the publication is to succeed.
	plmTVersion = "1.2.3"

	// plmTLauncherName is the name of the command launcher a successful publication puts in the gateway home.
	plmTLauncherName = "model-gateway.js"
	// plmTPinStateName names the pin overrides document in the state directory. The env rows make it a directory, so
	// that a run which goes on past the publication stops at its first read of the pin state, before any probe of
	// Claude Code.
	plmTPinStateName = "pins.json"
)

// plmTExit is the way the command's locked publication leaves.
type plmTExit int

const (
	// plmTReturn: the publication succeeds.
	plmTReturn plmTExit = iota
	// plmTFail: the publication fails, because the command reports an empty release version.
	plmTFail
	// plmTCancelUnderLock: the command's context is cancelled under the lock, before the publication.
	plmTCancelUnderLock
	// plmTCheckErrorUnderLock: the eligibility check repeated under the lock fails with an error.
	plmTCheckErrorUnderLock
)

// plmTOutcome is what a command run printed and the status it returned.
type plmTOutcome struct {
	Code   int
	Stdout string
	Stderr string
}

// TestPublicationReleaseFailureDiagnostics covers what ensure and env print when the unlock of the publication lock
// fails after their locked publication. Both commands turn an install error into one diagnostic line, and a path error
// in it into "cannot verify model-gateway installation at <path>". A failed release must not be lost that way, so the
// whole outcome is compared: the command exits 1, prints nothing on stdout, and prints on stderr exactly one line,
// "model-gateway: cannot release model-gateway publication at <home>: <the unlock's errno>", followed, when something
// else failed on the way out, by "; " and that failure's complete error, and ended by one LF. An eligibility error
// found under the lock keeps its own "verify <gateway home>: <cause>" there. Without an unlock failure the output stays
// byte for byte what it is.
//
// The unlock is made to fail from the first lookup the command makes while a fresh flock of the home is refused, which
// is the first lookup of the eligibility check repeated under the lock: a path-only descriptor of the home replaces the
// lock's descriptor at the same number, and Linux refuses flock on a path-only descriptor with EBADF. The commands are
// entered where the CLI hands them their call, with the streams the CLI would pass, so that the context can be
// cancelled under the lock.
func TestPublicationReleaseFailureDiagnostics(t *testing.T) {
	tests := map[string]struct {
		command string
		exit    plmTExit
		// unlockFails makes the release of the lock fail.
		unlockFails bool
	}{
		// Catches a failed release printed as an installation that cannot be verified, a release message that drops
		// the unlock's cause, and a release that names another path than the home.
		"error: ensure names the failed release of the publication with the unlock's cause after a publication that succeeded": {
			command:     "ensure",
			exit:        plmTReturn,
			unlockFails: true,
		},
		// Catches a failed release dropped, or not named, when the publication's own error is printed, and the two
		// printed in the other order.
		"error: ensure names the failed release with the unlock's cause beside the publication's own error": {
			command:     "ensure",
			exit:        plmTFail,
			unlockFails: true,
		},
		// Catches a cancellation and a failed release both lost behind a "cannot verify" line made from the unlock's
		// path error, and a failed release dropped beside the cancellation.
		"error: ensure names the failed release with the unlock's cause beside the cancellation found under the lock": {
			command:     "ensure",
			exit:        plmTCancelUnderLock,
			unlockFails: true,
		},
		// Catches a failed release that vanishes behind the eligibility check's own path error, and an eligibility
		// error that loses its operation or its path.
		"error: ensure names the failed release with the unlock's cause beside the eligibility error found under the lock": {
			command:     "ensure",
			exit:        plmTCheckErrorUnderLock,
			unlockFails: true,
		},
		// Catches a change to the diagnostic of an eligibility error when the release succeeds.
		"error: ensure prints today's diagnostic for an eligibility error found under the lock when the release succeeds": {
			command: "ensure",
			exit:    plmTCheckErrorUnderLock,
		},
		// Catches a failed release printed as an installation that cannot be verified, a release message that drops
		// the unlock's cause, and a release that names another path than the home.
		"error: env --write-project names the failed release of the publication with the unlock's cause after a publication that succeeded": {
			command:     "env",
			exit:        plmTReturn,
			unlockFails: true,
		},
		// Catches a failed release dropped, or not named, when the publication's own error is printed, and the two
		// printed in the other order.
		"error: env --write-project names the failed release with the unlock's cause beside the publication's own error": {
			command:     "env",
			exit:        plmTFail,
			unlockFails: true,
		},
		// Catches a cancellation and a failed release both lost behind a "cannot verify" line made from the unlock's
		// path error, and a failed release dropped beside the cancellation.
		"error: env --write-project names the failed release with the unlock's cause beside the cancellation found under the lock": {
			command:     "env",
			exit:        plmTCancelUnderLock,
			unlockFails: true,
		},
		// Catches a failed release that vanishes behind the eligibility check's own path error, and an eligibility
		// error that loses its operation or its path.
		"error: env --write-project names the failed release with the unlock's cause beside the eligibility error found under the lock": {
			command:     "env",
			exit:        plmTCheckErrorUnderLock,
			unlockFails: true,
		},
		// Catches a change to the diagnostic of an eligibility error when the release succeeds.
		"error: env --write-project prints today's diagnostic for an eligibility error found under the lock when the release succeeds": {
			command: "env",
			exit:    plmTCheckErrorUnderLock,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := plmTNewFixture(t)
			if tt.command == "env" {
				f.blockPinState(t)
			}
			if tt.command == "ensure" && tt.unlockFails {
				// ensure's bootstrap creates an absent configuration, compatibility or default state directory under a
				// short hold of the home lock, and the gate would fire there. With all three present it takes no home
				// lock, so the gate fires at the publication's hold.
				for _, dir := range []string{filepath.Join(f.home, ".claude"), f.gatewayHome, filepath.Join(f.home, ".claude", "claude-model-gateway")} {
					if err := os.Mkdir(dir, 0o700); err != nil {
						t.Fatalf("fixture: create %s: %v", dir, err)
					}
				}
			}
			migrationRoot := filepath.Join(f.gatewayHome, "migration")
			if tt.exit == plmTCheckErrorUnderLock {
				// Keep the configuration mapping fixed; only the malformed history may appear under lock.
				if err := os.MkdirAll(migrationRoot, 0o700); err != nil {
					t.Fatalf("fixture: create the empty migration root: %v", err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var fixtureErr error
			swapped := false
			gate := &plmTGate{home: f.home, action: func() {
				if tt.unlockFails {
					if fixtureErr = plmTSwapLock(f.home); fixtureErr != nil {
						return
					}
					swapped = true
				}
				switch tt.exit {
				case plmTCancelUnderLock:
					cancel()
				case plmTCheckErrorUnderLock:
					fixtureErr = os.Mkdir(filepath.Join(migrationRoot, plmTBogusEntry), 0o700)
				}
			}}
			versionReached := false
			version := func() string {
				versionReached = true
				if tt.exit == plmTFail {
					return ""
				}
				return plmTVersion
			}

			got := f.run(t, ctx, tt.command, gate.lookup(f.env), version)

			// Reading the gate under its lock orders the action's writes before the reads below.
			fired := gate.fired()
			if fixtureErr != nil {
				t.Fatalf("UNDETERMINED: the gate under the lock did not set up the row: %v; %s printed %+v", fixtureErr, tt.command, got)
			}
			if !fired {
				t.Fatalf("UNDETERMINED: %s made no lookup while the home lock was held, so the row's condition was not set up; it printed %+v", tt.command, got)
			}
			if tt.unlockFails != swapped {
				t.Fatalf("UNDETERMINED: the lock's descriptor was replaced = %v; want %v; %s printed %+v", swapped, tt.unlockFails, tt.command, got)
			}
			if tt.exit == plmTFail && !versionReached {
				t.Fatalf("UNDETERMINED: %s did not ask for the release version, so its publication did not fail as set up; it printed %+v", tt.command, got)
			}
			if tt.exit == plmTReturn {
				launcher := filepath.Join(f.gatewayHome, plmTLauncherName)
				if info, err := os.Lstat(launcher); err != nil || !info.Mode().IsRegular() {
					t.Fatalf("UNDETERMINED: %s did not publish the command launcher %s (lstat: %v), so the release did not follow a publication that succeeded; it printed %+v", tt.command, launcher, err, got)
				}
			}

			if !tt.unlockFails {
				want := plmTOutcome{
					Code:   1,
					Stderr: plmTDiagPrefix + plmTVerifyPrefix + f.gatewayHome + ": " + plmTBogusCause + "\n",
				}
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("%s with an eligibility error under the lock and a release that succeeds (-want +got):\n%s", tt.command, diff)
				}
				return
			}

			stderr := plmTDiagPrefix + plmTReleasePrefix + f.home + ": " + unix.EBADF.Error()
			switch tt.exit {
			case plmTFail:
				stderr += "; " + plmTPublishPrefix + filepath.Join(f.gatewayHome, plmTLauncherName) + ": " + plmTEmptyVersionCause
			case plmTCancelUnderLock:
				stderr += "; " + context.Canceled.Error()
			case plmTCheckErrorUnderLock:
				stderr += "; " + plmTVerifyOp + " " + f.gatewayHome + ": " + plmTBogusCause
			}
			want := plmTOutcome{Code: 1, Stderr: stderr + "\n"}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("%s with a failing unlock (-want +got):\n%s", tt.command, diff)
			}
		})
	}
}

// plmTFixture is a private home and project for one command run, with a closed environment: nothing is looked up in
// the test process's own environment.
type plmTFixture struct {
	root, home, gatewayHome, proj string
	env                           map[string]string
}

func plmTNewFixture(t *testing.T) *plmTFixture {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture: resolve the temporary directory: %v", err)
	}
	f := &plmTFixture{
		root:        root,
		home:        filepath.Join(root, "home"),
		gatewayHome: filepath.Join(root, "home", ".claude", "model-gateway"),
		proj:        filepath.Join(root, "proj"),
	}
	f.env = map[string]string{
		"HOME":                         f.home,
		"CLAUDE_CONFIG_DIR":            filepath.Join(f.home, ".claude"),
		"CLAUDE_CODE_PLUGIN_CACHE_DIR": filepath.Join(root, "plugin-cache"),
		"CODEX_GATEWAY_CLAUDE_BIN":     filepath.Join(root, "bin", "missing-claude"),
		"CODEX_GATEWAY_HOSTS_FILE":     filepath.Join(root, "hosts"),
	}
	for _, dir := range []string{f.home, f.proj} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatalf("fixture: create %s: %v", dir, err)
		}
	}
	return f
}

// blockPinState gives the run a private state directory whose pin overrides document is a directory. env reads the
// pin state right after its publication, in the fixture's state directory and before it probes Claude Code, and a
// state document that is not a regular file fails that read whoever runs the test. A tree that loses the release's
// failure therefore stops there with exit 1 and never reaches the probe's own child launch or its loopback listener.
// The publication, the eligibility check and the release do not read the state directory.
func (f *plmTFixture) blockPinState(t *testing.T) {
	t.Helper()
	stateDir := filepath.Join(f.root, "state")
	if err := os.MkdirAll(filepath.Join(stateDir, plmTPinStateName), 0o700); err != nil {
		t.Fatalf("fixture: create the pin state directory: %v", err)
	}
	f.env["MODEL_GATEWAY_STATE_DIR"] = stateDir
}

// run runs command once as the CLI would, with lookup as its environment and version as its release version, and
// returns what it printed. Its log and its output both go to stdout.
//
// ensure gets no lifecycle collaborators. In these rows it stops at the publication; a tree that loses the release's
// failure lets it go on in a home that is not wired, where it reports that and returns before anything is started.
// env stops at the publication too; a tree that loses the release's failure lets it go on to the pin state, whose
// read blockPinState makes fail.
func (f *plmTFixture) run(t *testing.T, ctx context.Context, command string, lookup func(string) (string, bool), version func() string) plmTOutcome {
	t.Helper()
	var stdout, stderr bytes.Buffer
	call := cmdctx.Call{
		Paths:  paths.New(lookup, func() (string, error) { return f.home, nil }, func() (string, error) { return f.proj, nil }),
		Lookup: lookup,
		Environ: func() []string {
			entries := make([]string, 0, len(f.env))
			for _, key := range slices.Sorted(maps.Keys(f.env)) {
				entries = append(entries, key+"="+f.env[key])
			}
			return entries
		},
		Executable: func() (string, error) { return filepath.Join(f.root, "bin", "model-gateway"), nil },
		Version:    version,
		Cwd:        func() (string, error) { return f.proj, nil },
		Stdin:      strings.NewReader(""),
		ReadInput:  func(context.Context) ([]byte, error) { return nil, nil },
		Streams:    argscan.Streams{Log: &stdout, Output: &stdout, Error: &stderr},
	}
	code := -1
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("%s panicked: %v", command, r)
			}
		}()
		switch command {
		case "ensure":
			code = ensure.Run(ctx, call, false)
		case "env":
			code = envcmd.Run(ctx, call, map[string]bool{"--write-project": true})
		default:
			t.Fatalf("fixture: unknown command %q", command)
		}
	}()
	return plmTOutcome{Code: code, Stdout: stdout.String(), Stderr: stderr.String()}
}

// plmTGate runs action once, at the first lookup made while a fresh flock of home is refused.
type plmTGate struct {
	home   string
	action func()

	mu   sync.Mutex
	done bool
}

// lookup answers from env and runs the gate before it answers.
func (g *plmTGate) lookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		g.mu.Lock()
		if !g.done && errors.Is(cliPLProbe(g.home), unix.EWOULDBLOCK) {
			g.done = true
			g.action()
		}
		g.mu.Unlock()
		value, ok := env[key]
		return value, ok
	}
}

// fired reports whether the gate's action ran.
func (g *plmTGate) fired() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.done
}

// plmTSwapLock puts a path-only descriptor of home at the number of the one descriptor of this process that holds
// home's flock. Replacing the number closes the lock's only open file description, and every later flock on that
// number fails with EBADF. It is called only while a fresh flock of home is refused: a duplicate of the holder's open
// file description is then granted the flock that description already holds, without waiting and without any change,
// and a duplicate of any other description of home is refused, so finding the holder takes nothing.
func plmTSwapLock(home string) error {
	numbers, err := cliPLDescriptorsOf(home)
	if err != nil {
		return fmt.Errorf("list this process's descriptors of the home: %w", err)
	}
	var holders []int
	for _, fd := range numbers {
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			continue
		}
		if cliPLFlock(dup, unix.LOCK_EX|unix.LOCK_NB) == nil {
			holders = append(holders, fd)
		}
		// Another descriptor of the same description remains, so closing this one releases nothing.
		_ = unix.Close(dup)
	}
	if len(holders) != 1 {
		return fmt.Errorf("%d descriptors of this process hold the home lock (%v); want exactly the lock's own", len(holders), holders)
	}
	path, err := unix.Open(home, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open the home path-only: %w", err)
	}
	defer func() { _ = unix.Close(path) }()
	if err := unix.Dup3(path, holders[0], unix.O_CLOEXEC); err != nil {
		return fmt.Errorf("put the path-only descriptor at %d: %w", holders[0], err)
	}
	return nil
}
