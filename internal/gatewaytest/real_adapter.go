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
	"io/fs"
	"os/exec"
	"time"
)

const (
	// ManifestHookTimeout bounds host plugin SessionStart manifest hooks.
	ManifestHookTimeout = 10 * time.Second
	// SettingsHookTimeout bounds host settings readiness hooks (shell and exec forms).
	SettingsHookTimeout = 35 * time.Second
	// ShortRealFixtureTimeout bounds short operator and compatibility invocations.
	ShortRealFixtureTimeout = 30 * time.Second
	// LifecycleRealFixtureTimeout bounds long real-executable lifecycle invocations.
	LifecycleRealFixtureTimeout = 90 * time.Second
)

var (
	// ErrRealAdapterPolicy identifies a pre-start policy, capability, or suppression refusal.
	ErrRealAdapterPolicy = errors.New("real fixture invocation refused by adapter policy")
	// ErrRealAdapterDigest identifies an executable or loaded script digest/identity mismatch.
	ErrRealAdapterDigest = errors.New("real fixture file digest or identity mismatch")
	// ErrRealAdapterVector identifies an executable-and-argv vector outside the allowlist.
	ErrRealAdapterVector = errors.New("real fixture vector not in allowlist")
	// ErrRealAdapterContext identifies an invalid sandbox path, cwd, environment, or stream setup.
	ErrRealAdapterContext = errors.New("real fixture invocation context invalid")
	// ErrRealAdapterUnsupported identifies a platform without bounded real-executable observation.
	ErrRealAdapterUnsupported = errors.New("real fixture adapter is not supported on this platform")
)

// RealRole names one canonical executable or script role inside an isolated fixture sandbox.
type RealRole string

const (
	RealRoleNode          RealRole = "node"
	RealRoleOldCLI        RealRole = "old"
	RealRoleGoCLI         RealRole = "go"
	RealRoleStableGo      RealRole = "stable-go"
	RealRoleShell         RealRole = "sh"
	RealRoleCompatJS      RealRole = "compat-js"
	RealRoleOldHookScript RealRole = "old-hook-script"
	RealRoleNewHookScript RealRole = "new-hook-script"
)

// PinnedFile records the independently trusted identity of one sandbox-staged executable or script.
type PinnedFile struct {
	Path   string
	SHA256 [32]byte
	Mode   fs.FileMode
}

// RealFixturePin holds the independently verified source/candidate metadata and file identities for one fixture.
type RealFixturePin struct {
	CandidateRevision  string
	SourceCommit       string
	OS                 string
	Arch               string
	SandboxRoot        string
	Roles              map[RealRole]PinnedFile
	OldRegistryPath    string
	OldRegistryVersion string
	OldPluginEnabled   *bool
	OldManifestRoot    string
	OldManifestHookCmd string
	NewManifestRoot    string
	NewManifestHookCmd string
	SettingsReadyCmd   string
	AllowAbsentStable  bool
}

// RealInvocationKind selects one bounded, explicitly allowlisted invocation class.
type RealInvocationKind int

const (
	RealInvokeNodeLifecycle RealInvocationKind = iota + 1
	RealInvokeGoSetup
	RealInvokeGoMigrate
	RealInvokeSettingsExec
	RealInvokeSettingsShell
	RealInvokeManifestOld
	RealInvokeManifestNew
	RealInvokeCompatProbe
	RealInvokeGoDoctor
)

// RealRequest describes one real-executable fixture invocation against an independently pinned sandbox.
type RealRequest struct {
	Kind        RealInvocationKind
	Cmd         *exec.Cmd
	Timeout     time.Duration
	Stdin       []byte
	HookEvent   string
	HookMatcher string
	HookTrigger string
}

// RealObservation records the independently observed process identity, cwd binding, streams, and reap outcome.
type RealObservation struct {
	Admitted        bool
	Suppressed      bool
	PreStartRefusal bool
	PID             int
	StartToken      string
	ExeDev          uint64
	ExeInode        uint64
	ExeSHA256       [32]byte
	CwdDev          uint64
	CwdInode        uint64
	Stdout          []byte
	Stderr          []byte
	StdoutSHA256    [32]byte
	StderrSHA256    [32]byte
	Exited          bool
	ExitCode        *int
	Signal          int
	Reaped          bool
	TimedOut        bool
	Canceled        bool
}

// RealAdapter validates and executes allowlisted real-executable fixture commands against Pin.
type RealAdapter struct {
	Pin RealFixturePin
}

// Run validates req against Pin and env before creating any child process, runs it under the boundary timeout with
// separate streams and stdin delivery, observes process identity/cwd/reap on supported platforms, and returns
// PreStartRefusal with zero PID or side effects on any policy or validation refusal.
func (a RealAdapter) Run(ctx context.Context, env Environment, req RealRequest) (RealObservation, error) {
	panic("not implemented")
}
