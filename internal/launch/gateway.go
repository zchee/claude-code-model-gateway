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

package launch

import (
	"context"
	"fmt"
	"io"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-model-gateway/internal/ownership"
	"github.com/zchee/claude-model-gateway/internal/shimstate"
)

// Gateway drives one state root's lifecycle for the commands start, stop and recover.
type Gateway struct {
	// StateDir is the clean absolute state root.
	StateDir string
	// PublicPort is the supervisor's public port; the reading, the readiness probe and the status line all use it.
	PublicPort uint16
	// ProxyPort is the managed proxy listener; zero means no proxy ownership check.
	ProxyPort uint16
	// ProxyBinary is the proxy executable whose presence a start requires.
	ProxyBinary string
	// Executable is the absolute path a launch starts with the single argument serve-shim.
	Executable string
	// Cwd supplies the absolute working directory for a detached launch through a linked configuration.
	Cwd func() (string, error)
	// StableCommand is the executable path a remedy names.
	StableCommand string
	// Version is this CLI's version.
	Version string
	// Environ is the environment the launched supervisor inherits, as NAME=value entries.
	Environ []string
	// DrainTimeoutMS is CODEX_GATEWAY_DRAIN_TIMEOUT_MS as config reads it.
	DrainTimeoutMS float64
	// CheckLegacy checks for a conflicting legacy installation before lifecycle effects; nil means no check.
	CheckLegacy func(context.Context) error
	// Authority classifies holders and stops recorded processes of StateDir.
	Authority ownership.Authority
	// Lock is StateDir's lifecycle lock.
	Lock lifecycle.Lock
	// Readiness waits for a supervisor; its Files names StateDir and all four of its functions are set.
	Readiness Readiness
	// Shim takes readings of StateDir; its HealthPort is PublicPort.
	Shim shimstate.Reader
	// Spawn starts the detached supervisor and returns its process number; nil means SpawnDetached.
	Spawn func(exe string, env []string, logPath string) (int, error)
	// StopSelf asks a supervisor that has no usable record to stop itself; nil means ownership.StopSelf.
	StopSelf func(ctx context.Context, port uint16, token string) (int, error)
	// Sweep reaps orphaned workers beside a kept supervisor; nil reaps nothing.
	Sweep func(ctx context.Context, supervisor ownership.Owner)
	// NewGeneration returns a fresh startup generation; nil means a random version 4 UUID.
	NewGeneration func() string
	// Log, Output and Error are the command's streams, as argscan routes them.
	Log, Output, Error io.Writer
	anchor             *configanchor.Anchor
	// beforeSpawn is the admission check a native anchored launch repeats after its working directory and executable
	// are prepared and again after the log is opened, immediately before the process starts.
	beforeSpawn func() error
}

type spawnPreparationKey struct{}

// WithSpawnPreparation returns a context under which a start that launches through an injected Spawn calls prepare
// after the recovery journal, the startup-failure clearing, the generation and (for a resumed start) the start fence,
// immediately before its final admission check and the Spawn call. A non-nil error from prepare ends the start
// without a launch. A nil prepare does nothing.
func WithSpawnPreparation(ctx context.Context, prepare func() error) context.Context {
	return context.WithValue(ctx, spawnPreparationKey{}, prepare)
}

func (g Gateway) files() lifecycle.Files {
	return (lifecycle.Files{StateDir: g.StateDir}).WithConfigAnchor(g.anchor)
}

func (g Gateway) checkLegacy(ctx context.Context) error {
	if err := ctx.Err(); err != nil || g.CheckLegacy == nil {
		return err
	}
	return g.CheckLegacy(ctx)
}

// CheckProxyOwner refuses a managed proxy listener unless it is vacant or proven to belong to the active state.
func CheckProxyOwner(ctx context.Context, authority ownership.Authority, port uint16) error {
	if port == 0 {
		return ctx.Err()
	}
	owner, err := authority.ResolveReadOnly(ctx, "proxy", port)
	if err != nil {
		return fmt.Errorf("could not confirm the owner of :%d: %w", port, err)
	}
	if owner.Class != ownership.Unowned && owner.Class != ownership.Ours {
		return fmt.Errorf("could not confirm the owner of :%d: %s", port, owner.Reason)
	}
	return ctx.Err()
}

// checkLaunch rechecks both endpoints after retirement and asynchronous waits. A public
// listener, even our own, rules out spawning a second supervisor on that port.
func (g Gateway) checkLaunch(ctx context.Context) error {
	if g.CheckLegacy != nil && g.PublicPort != 0 {
		owner, err := g.Authority.ResolveReadOnly(ctx, guardianRecord, g.PublicPort)
		if err != nil {
			return fmt.Errorf("could not confirm the owner of :%d: %w", g.PublicPort, err)
		}
		if owner.Class != ownership.Unowned {
			return fmt.Errorf("refusing to launch on occupied port :%d: %s", g.PublicPort, owner.Reason)
		}
	}
	if err := CheckProxyOwner(ctx, g.Authority, g.ProxyPort); err != nil {
		return err
	}
	if err := g.checkLegacy(ctx); err != nil {
		return err
	}
	return g.checkScope()
}

func (g Gateway) checkScope() error {
	if g.anchor != nil {
		return g.anchor.Check()
	}
	return nil
}

// Start runs one start under the lifecycle lock, which it takes, or joins when ctx already holds it.
func (g Gateway) Start(ctx context.Context, req StartRequest) (Outcome, error) {
	g.anchor = configanchor.From(ctx, g.StateDir)
	g.Readiness.Files = g.Readiness.Files.WithConfigAnchor(g.anchor)
	if g.anchor != nil {
		g.Authority.Records = g.Authority.Records.WithConfigAnchor(g.anchor)
		g.Shim.Authority = g.Authority
	}
	if err := g.checkLegacy(ctx); err != nil {
		return Outcome{}, err
	}
	var outcome Outcome
	err := g.Lock.With(ctx, func(ctx context.Context) error {
		if err := g.checkScope(); err != nil {
			return err
		}
		var err error
		outcome, err = g.start(ctx, req)
		if checkErr := g.checkScope(); checkErr != nil {
			return checkErr
		}
		return err
	})
	return outcome, err
}

// resumeStart runs the resumed-start fence sequence: acquiring the fence before spawning, keeping the stop marker on
// any failure, removing the marker before releasing the fence once on success, and reporting release errors.
func (g Gateway) resumeStart(
	ctx context.Context,
	acquire func(context.Context) (release func() error, err error),
	exe string,
	env []string,
	logPath string,
) (int, error) {
	return g.resumeStartWithFence(ctx, acquire, exe, env, logPath)
}

// Stop records the intentional stop and then stops the supervisor, any remaining recorded worker and the proxy, in
// that order, under the lifecycle lock. It returns the refusal or failure text without its prefix and final period,
// or the empty string after a complete stop.
func (g Gateway) Stop(ctx context.Context) (string, error) {
	// The lock is held from before the marker's publication until the result is known, and With releases it on every
	// return, a panic included, before the caller sees the result.
	if err := g.checkLegacy(ctx); err != nil {
		return "", err
	}
	g.anchor = configanchor.From(ctx, g.StateDir)
	g.Authority.Records = g.Authority.Records.WithConfigAnchor(g.anchor)
	var result string
	err := g.Lock.With(ctx, func(ctx context.Context) error {
		if err := g.checkLegacy(ctx); err != nil {
			return err
		}
		var err error
		result, err = g.stop(ctx)
		if checkErr := g.checkScope(); checkErr != nil {
			result = ""
			return checkErr
		}
		return err
	})
	return result, err
}
