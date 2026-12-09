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

package launch

import (
	"context"
	"io"

	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

// Gateway drives one state root's lifecycle for the commands start, stop and recover.
type Gateway struct {
	// StateDir is the clean absolute state root.
	StateDir string
	// PublicPort is the supervisor's public port; the reading, the readiness probe and the status line all use it.
	PublicPort uint16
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
}

func (g Gateway) files() lifecycle.Files {
	return (lifecycle.Files{StateDir: g.StateDir}).WithConfigAnchor(g.anchor)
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
	var result string
	err := g.Lock.With(ctx, func(ctx context.Context) error {
		var err error
		result, err = g.stop(ctx)
		return err
	})
	return result, err
}
