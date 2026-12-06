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
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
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
	// RealInvokeGoVersion is the pinned Go CLI's version command, a probe that writes nothing.
	RealInvokeGoVersion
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

const maxPinnedFileBytes = 256 << 20

// Run validates req against Pin and env before creating any child process, runs it under the boundary timeout with
// separate streams and stdin delivery, observes process identity/cwd/reap on supported platforms, and returns
// PreStartRefusal with zero PID or side effects on any policy or validation refusal.
func (a RealAdapter) Run(ctx context.Context, env Environment, req RealRequest) (RealObservation, error) {
	emptySHA := sha256.Sum256(nil)
	refused := func(err error) (RealObservation, error) {
		return RealObservation{
			PreStartRefusal: true,
			StdoutSHA256:    emptySHA,
			StderrSHA256:    emptySHA,
		}, err
	}

	if ctx == nil {
		return refused(fmt.Errorf("%w: nil context", ErrRealAdapterContext))
	}
	if err := ctx.Err(); err != nil {
		return refused(err)
	}
	if err := a.validatePin(); err != nil {
		return refused(err)
	}
	resolvedSandbox, entries, err := a.validateEnv(env, req.Kind)
	if err != nil {
		return refused(err)
	}
	if err := a.validateTimeout(req); err != nil {
		return refused(err)
	}
	if err := validateRawCmd(req.Cmd); err != nil {
		return refused(err)
	}
	cwdRoot, cwdDir, resolvedCwd, err := openCheckedCwd(env, req.Cmd.Dir)
	if err != nil {
		return refused(err)
	}
	defer func() {
		if cwdDir != nil {
			_ = cwdDir.Close()
		}
		if cwdRoot != nil {
			_ = cwdRoot.Close()
		}
	}()

	exeRole, assetRoles, err := a.validateExecutableAndVector(req)
	if err != nil {
		return refused(err)
	}
	retained, exePinned, exeSHA, err := a.retainVerifiedAssets(resolvedSandbox, exeRole, assetRoles)
	if err != nil {
		return refused(err)
	}
	defer closeRetainedFiles(retained)

	if suppressed, err := a.checkSuppression(req); err != nil {
		return refused(err)
	} else if suppressed {
		return RealObservation{
			Suppressed:   true,
			StdoutSHA256: emptySHA,
			StderrSHA256: emptySHA,
		}, nil
	}

	if err := ctx.Err(); err != nil {
		return refused(err)
	}
	return runAdmittedRealCommand(ctx, req, resolvedCwd, entries, retained[0], exePinned, exeSHA, cwdDir)
}

func isLowerHexLen(s string, want int) bool {
	if len(s) != want {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func (a RealAdapter) validatePin() error {
	if !isLowerHexLen(a.Pin.CandidateRevision, 40) {
		return fmt.Errorf("%w: unpinned candidate revision", ErrRealAdapterPolicy)
	}
	if !isLowerHexLen(a.Pin.SourceCommit, 40) {
		return fmt.Errorf("%w: unpinned source commit", ErrRealAdapterPolicy)
	}
	if a.Pin.OS != runtime.GOOS || a.Pin.Arch != runtime.GOARCH {
		return fmt.Errorf("%w: pinned platform %s/%s mismatches host %s/%s", ErrRealAdapterPolicy, a.Pin.OS, a.Pin.Arch, runtime.GOOS, runtime.GOARCH)
	}
	if !filepath.IsAbs(a.Pin.SandboxRoot) || filepath.Clean(a.Pin.SandboxRoot) != a.Pin.SandboxRoot {
		return fmt.Errorf("%w: invalid sandbox root", ErrRealAdapterPolicy)
	}
	if len(a.Pin.Roles) == 0 {
		return fmt.Errorf("%w: missing role pins", ErrRealAdapterPolicy)
	}
	if !a.Pin.AllowAbsentStable {
		if _, ok := a.Pin.Roles[RealRoleStableGo]; !ok {
			return fmt.Errorf("%w: missing stable Go executable pin", ErrRealAdapterPolicy)
		}
	}
	return nil
}

func (a RealAdapter) validateEnv(env Environment, kind RealInvocationKind) (string, []string, error) {
	if env == nil {
		return "", nil, fmt.Errorf("%w: nil environment", ErrRealAdapterContext)
	}
	root, explicit := env[sandboxKey]
	if !explicit || !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return "", nil, ErrOutsideSandbox
	}
	resolvedPinRoot, err := filepath.EvalSymlinks(a.Pin.SandboxRoot)
	if err != nil || resolvedPinRoot == filepath.Dir(resolvedPinRoot) {
		return "", nil, fmt.Errorf("%w: invalid pinned sandbox root", ErrOutsideSandbox)
	}
	resolvedEnvRoot, err := filepath.EvalSymlinks(root)
	if err != nil || resolvedEnvRoot != resolvedPinRoot {
		return "", nil, fmt.Errorf("%w: environment sandbox root differs from pin", ErrOutsideSandbox)
	}

	entries := make([]string, 0, len(env))
	for name, value := range env {
		hasNUL := strings.IndexByte(value, 0) >= 0
		if otlpExporterKey(name) || (name == usageEndpointKey && hasNUL) {
			return "", nil, ErrUsageEndpoint
		}
		if name == "" || strings.ContainsAny(name, "=\x00") || hasNUL {
			return "", nil, ErrInvalidEnvironment
		}
		entries = append(entries, name+"="+value)
	}
	if endpoint, ok := env[usageEndpointKey]; !ok || endpoint != "0" {
		return "", nil, ErrUsageEndpoint
	}
	home, ok := env["HOME"]
	if !ok || !env.contains(home) {
		return "", nil, fmt.Errorf("%w: HOME missing or outside sandbox", ErrRealAdapterContext)
	}
	if up, ok := env["USERPROFILE"]; ok && up != home {
		return "", nil, fmt.Errorf("%w: USERPROFILE mismatches HOME", ErrRealAdapterContext)
	}
	if hosts, ok := env["CODEX_GATEWAY_HOSTS_FILE"]; ok && !env.contains(hosts) {
		return "", nil, fmt.Errorf("%w: hosts override outside sandbox", ErrRealAdapterContext)
	}
	switch kind {
	case RealInvokeManifestOld:
		if pluginRoot, ok := env["CLAUDE_PLUGIN_ROOT"]; !ok || pluginRoot != a.Pin.OldManifestRoot || !env.contains(pluginRoot) {
			return "", nil, fmt.Errorf("%w: CLAUDE_PLUGIN_ROOT mismatches pinned old manifest root", ErrRealAdapterContext)
		}
	case RealInvokeManifestNew:
		if pluginRoot, ok := env["CLAUDE_PLUGIN_ROOT"]; !ok || pluginRoot != a.Pin.NewManifestRoot || !env.contains(pluginRoot) {
			return "", nil, fmt.Errorf("%w: CLAUDE_PLUGIN_ROOT mismatches pinned new manifest root", ErrRealAdapterContext)
		}
	}
	if pathVal, ok := env["PATH"]; ok {
		if err := a.validatePATH(env, pathVal); err != nil {
			return "", nil, err
		}
	}
	slices.Sort(entries)
	return resolvedPinRoot, entries, nil
}

func (a RealAdapter) validatePATH(env Environment, pathVal string) error {
	dirs := strings.Split(pathVal, string(filepath.ListSeparator))
	if len(dirs) == 0 {
		return fmt.Errorf("%w: empty PATH", ErrRealAdapterContext)
	}
	for _, dir := range dirs {
		if dir == "" || !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || !env.contains(dir) {
			return fmt.Errorf("%w: uncontained or non-canonical PATH directory", ErrRealAdapterContext)
		}
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() {
			return fmt.Errorf("%w: invalid PATH directory", ErrRealAdapterContext)
		}
	}
	// Reject any PATH element that resolves a pinned command name to an unpinned or decoy path before the pinned entry.
	toolRoles := []struct {
		name string
		role RealRole
	}{
		{name: "node", role: RealRoleNode},
		{name: "sh", role: RealRoleShell},
		{name: "model-gateway", role: RealRoleGoCLI},
	}
	for _, tool := range toolRoles {
		pinned, ok := a.Pin.Roles[tool.role]
		if !ok {
			continue
		}
		for _, dir := range dirs {
			candidate := filepath.Join(dir, tool.name)
			if _, err := os.Lstat(candidate); err == nil {
				if candidate != pinned.Path {
					return fmt.Errorf("%w: PATH resolves %s to unpinned binary before %s", ErrRealAdapterContext, tool.name, pinned.Path)
				}
				break
			}
		}
	}
	return nil
}

func (a RealAdapter) validateTimeout(req RealRequest) error {
	var limit time.Duration
	switch req.Kind {
	case RealInvokeManifestOld, RealInvokeManifestNew:
		limit = ManifestHookTimeout
	case RealInvokeSettingsExec, RealInvokeSettingsShell:
		limit = SettingsHookTimeout
	case RealInvokeCompatProbe, RealInvokeGoDoctor, RealInvokeGoVersion:
		limit = ShortRealFixtureTimeout
	case RealInvokeNodeLifecycle, RealInvokeGoSetup, RealInvokeGoMigrate:
		limit = LifecycleRealFixtureTimeout
	default:
		return fmt.Errorf("%w: unknown invocation kind %d", ErrRealAdapterVector, req.Kind)
	}
	if req.Timeout <= 0 || req.Timeout > limit {
		return fmt.Errorf("%w: timeout %s exceeds boundary %s", ErrRealAdapterPolicy, req.Timeout, limit)
	}
	return nil
}

func validateRawCmd(cmd *exec.Cmd) error {
	if cmd == nil || len(cmd.Args) == 0 || !filepath.IsAbs(cmd.Path) || filepath.Clean(cmd.Path) != cmd.Path || cmd.Args[0] != cmd.Path {
		return fmt.Errorf("%w: invalid executable command header", ErrRealAdapterPolicy)
	}
	if cmd.Process != nil || cmd.ProcessState != nil || cmd.Err != nil || cmd.Env != nil ||
		cmd.Stdin != nil || cmd.Stdout != nil || cmd.Stderr != nil ||
		cmd.SysProcAttr != nil || len(cmd.ExtraFiles) != 0 || cmd.Cancel != nil {
		return fmt.Errorf("%w: caller command carries pre-existing state, streams, attrs, or extra descriptors", ErrRealAdapterContext)
	}
	return nil
}

func openCheckedCwd(env Environment, dirPath string) (*os.Root, *os.File, string, error) {
	if dirPath == "" || !filepath.IsAbs(dirPath) || filepath.Clean(dirPath) != dirPath {
		return nil, nil, "", ErrOutsideSandbox
	}
	root, err := env.openSandboxDir(dirPath, false)
	if err != nil {
		return nil, nil, "", err
	}
	dir, err := root.Open(".")
	if err != nil {
		return nil, nil, "", errors.Join(ErrOutsideSandbox, err, root.Close())
	}
	resolvedCwd, err := filepath.EvalSymlinks(dirPath)
	if err != nil {
		return nil, nil, "", errors.Join(ErrOutsideSandbox, err, dir.Close(), root.Close())
	}
	return root, dir, resolvedCwd, nil
}

func (a RealAdapter) validateExecutableAndVector(req RealRequest) (exeRole RealRole, assetRoles []RealRole, err error) {
	switch req.Kind {
	case RealInvokeNodeLifecycle:
		exeRole = RealRoleNode
	case RealInvokeGoSetup, RealInvokeGoMigrate, RealInvokeGoDoctor, RealInvokeGoVersion:
		exeRole = RealRoleGoCLI
	case RealInvokeSettingsExec:
		exeRole = RealRoleStableGo
	case RealInvokeSettingsShell, RealInvokeManifestOld, RealInvokeManifestNew:
		exeRole = RealRoleShell
	case RealInvokeCompatProbe:
		exeRole = RealRoleNode
	default:
		return "", nil, fmt.Errorf("%w: unknown invocation kind", ErrRealAdapterVector)
	}

	pinnedExe, ok := a.Pin.Roles[exeRole]
	if !ok {
		return "", nil, fmt.Errorf("%w: required executable role %q missing from pin", ErrRealAdapterPolicy, exeRole)
	}
	if req.Cmd.Path != pinnedExe.Path {
		return "", nil, fmt.Errorf("%w: program %q does not match pinned role %q", ErrRealAdapterPolicy, req.Cmd.Path, exeRole)
	}

	args := req.Cmd.Args[1:]
	switch req.Kind {
	case RealInvokeNodeLifecycle:
		oldCLI, ok := a.Pin.Roles[RealRoleOldCLI]
		if !ok {
			return "", nil, fmt.Errorf("%w: missing old CLI pin", ErrRealAdapterPolicy)
		}
		if len(args) < 2 || args[0] != oldCLI.Path {
			return "", nil, fmt.Errorf("%w: invalid Node lifecycle entrypoint", ErrRealAdapterVector)
		}
		rest := args[1:]
		if !isAdmittedNodeLifecycleVector(rest) {
			return "", nil, fmt.Errorf("%w: unallowlisted Node lifecycle vector", ErrRealAdapterVector)
		}
		assetRoles = []RealRole{RealRoleOldCLI}
	case RealInvokeGoSetup:
		if !slices.Equal(args, []string{"setup"}) && !slices.Equal(args, []string{"setup", "--preserve-wiring"}) {
			return "", nil, fmt.Errorf("%w: unallowlisted Go setup vector", ErrRealAdapterVector)
		}
	case RealInvokeGoMigrate:
		if !slices.Equal(args, []string{"migrate", "--start", "--sessions-closed"}) &&
			!slices.Equal(args, []string{"migrate", "--keep-stopped", "--sessions-closed"}) &&
			!slices.Equal(args, []string{"migrate", "--rollback", "--sessions-closed"}) {
			return "", nil, fmt.Errorf("%w: unallowlisted Go migrate vector", ErrRealAdapterVector)
		}
	case RealInvokeGoDoctor:
		if !slices.Equal(args, []string{"doctor"}) {
			return "", nil, fmt.Errorf("%w: unallowlisted Go doctor vector", ErrRealAdapterVector)
		}
	case RealInvokeGoVersion:
		if !slices.Equal(args, []string{"version"}) {
			return "", nil, fmt.Errorf("%w: unallowlisted Go version vector", ErrRealAdapterVector)
		}
	case RealInvokeSettingsExec:
		if !slices.Equal(args, []string{"readiness-gate"}) {
			return "", nil, fmt.Errorf("%w: unallowlisted settings exec vector", ErrRealAdapterVector)
		}
	case RealInvokeSettingsShell:
		if a.Pin.SettingsReadyCmd == "" {
			return "", nil, fmt.Errorf("%w: missing pinned settings command", ErrRealAdapterPolicy)
		}
		if !slices.Equal(args, []string{"-c", a.Pin.SettingsReadyCmd}) {
			return "", nil, fmt.Errorf("%w: settings shell command does not match pin", ErrRealAdapterVector)
		}
		assetRoles = []RealRole{RealRoleNode, RealRoleCompatJS}
	case RealInvokeManifestOld:
		if a.Pin.OldManifestHookCmd == "" {
			return "", nil, fmt.Errorf("%w: missing pinned old manifest command", ErrRealAdapterPolicy)
		}
		if !slices.Equal(args, []string{"-c", a.Pin.OldManifestHookCmd}) {
			return "", nil, fmt.Errorf("%w: old manifest command does not match pin", ErrRealAdapterVector)
		}
		assetRoles = []RealRole{RealRoleOldHookScript}
	case RealInvokeManifestNew:
		if a.Pin.NewManifestHookCmd == "" {
			return "", nil, fmt.Errorf("%w: missing pinned new manifest command", ErrRealAdapterPolicy)
		}
		if !slices.Equal(args, []string{"-c", a.Pin.NewManifestHookCmd}) {
			return "", nil, fmt.Errorf("%w: new manifest command does not match pin", ErrRealAdapterVector)
		}
		assetRoles = []RealRole{RealRoleNewHookScript}
	case RealInvokeCompatProbe:
		compat, ok := a.Pin.Roles[RealRoleCompatJS]
		if !ok {
			return "", nil, fmt.Errorf("%w: missing stable compatibility JS pin", ErrRealAdapterPolicy)
		}
		if !slices.Equal(args, []string{compat.Path, "readiness-gate"}) {
			return "", nil, fmt.Errorf("%w: unallowlisted compatibility probe vector", ErrRealAdapterVector)
		}
		assetRoles = []RealRole{RealRoleCompatJS}
	}
	return exeRole, assetRoles, nil
}

func (a RealAdapter) retainVerifiedAssets(resolvedSandbox string, exeRole RealRole, assetRoles []RealRole) (files []*os.File, exePinned PinnedFile, exeSHA [32]byte, err error) {
	roles := make([]RealRole, 0, 1+len(assetRoles))
	roles = append(roles, exeRole)
	roles = append(roles, assetRoles...)

	root, err := os.OpenRoot(resolvedSandbox)
	if err != nil {
		return nil, PinnedFile{}, [32]byte{}, fmt.Errorf("%w: open sandbox root: %w", ErrRealAdapterPolicy, err)
	}
	defer func() { _ = root.Close() }()

	files = make([]*os.File, 0, len(roles))
	for i, role := range roles {
		pinned, ok := a.Pin.Roles[role]
		if !ok {
			closeRetainedFiles(files)
			return nil, PinnedFile{}, [32]byte{}, fmt.Errorf("%w: missing pinned role %q", ErrRealAdapterPolicy, role)
		}
		f, sum, verr := openAndVerifyPinnedRole(root, resolvedSandbox, pinned)
		if verr != nil {
			closeRetainedFiles(files)
			return nil, PinnedFile{}, [32]byte{}, verr
		}
		files = append(files, f)
		if i == 0 {
			exePinned = pinned
			exeSHA = sum
		}
	}
	return files, exePinned, exeSHA, nil
}

func openAndVerifyPinnedRole(root *os.Root, resolvedSandbox string, pinned PinnedFile) (*os.File, [32]byte, error) {
	if !filepath.IsAbs(pinned.Path) || filepath.Clean(pinned.Path) != pinned.Path {
		return nil, [32]byte{}, fmt.Errorf("%w: uncontained pinned file path", ErrRealAdapterPolicy)
	}
	linfo, err := os.Lstat(pinned.Path)
	if err != nil {
		return nil, [32]byte{}, fmt.Errorf("%w: stat pinned file: %w", ErrRealAdapterPolicy, err)
	}
	if !linfo.Mode().IsRegular() {
		return nil, [32]byte{}, fmt.Errorf("%w: pinned file is not a regular file", ErrRealAdapterPolicy)
	}
	rel, err := filepath.Rel(resolvedSandbox, pinned.Path)
	if err != nil || !filepath.IsLocal(rel) || rel == "." {
		return nil, [32]byte{}, fmt.Errorf("%w: pinned file outside sandbox root", ErrRealAdapterPolicy)
	}
	f, err := root.Open(rel)
	if err != nil {
		return nil, [32]byte{}, fmt.Errorf("%w: open pinned file: %w", ErrRealAdapterPolicy, err)
	}
	finfo, err := f.Stat()
	if err != nil || !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, [32]byte{}, fmt.Errorf("%w: pinned file identity changed on open", ErrRealAdapterDigest)
	}
	if finfo.Mode().Perm() != pinned.Mode.Perm() {
		_ = f.Close()
		return nil, [32]byte{}, fmt.Errorf("%w: file mode 0%o != pinned 0%o", ErrRealAdapterDigest, finfo.Mode().Perm(), pinned.Mode.Perm())
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, maxPinnedFileBytes+1))
	if err != nil {
		_ = f.Close()
		return nil, [32]byte{}, fmt.Errorf("%w: read pinned file: %w", ErrRealAdapterDigest, err)
	}
	if n > maxPinnedFileBytes {
		_ = f.Close()
		return nil, [32]byte{}, fmt.Errorf("%w: pinned file exceeds size bound", ErrRealAdapterDigest)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	if sum != pinned.SHA256 {
		_ = f.Close()
		return nil, [32]byte{}, fmt.Errorf("%w: SHA-256 mismatch", ErrRealAdapterDigest)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, [32]byte{}, fmt.Errorf("%w: rewind pinned file: %w", ErrRealAdapterDigest, err)
	}
	return f, sum, nil
}

func closeRetainedFiles(files []*os.File) {
	for _, f := range files {
		if f != nil {
			_ = f.Close()
		}
	}
}

func (a RealAdapter) checkSuppression(req RealRequest) (bool, error) {
	switch req.Kind {
	case RealInvokeManifestOld:
		if a.Pin.OldPluginEnabled == nil {
			return false, fmt.Errorf("%w: old plugin enablement missing from pin", ErrRealAdapterPolicy)
		}
		if !*a.Pin.OldPluginEnabled {
			return true, nil
		}
	case RealInvokeSettingsExec, RealInvokeSettingsShell:
		if req.HookEvent == "SessionStart" && req.HookMatcher == "startup|resume" {
			switch req.HookTrigger {
			case "startup", "resume":
				return false, nil
			case "clear":
				return true, nil
			default:
				return false, fmt.Errorf("%w: unsupported SessionStart hook trigger %q", ErrRealAdapterContext, req.HookTrigger)
			}
		}
	}
	return false, nil
}

func isAdmittedNodeLifecycleVector(rest []string) bool {
	return slices.Equal(rest, []string{"start"}) ||
		slices.Equal(rest, []string{"stop"}) ||
		slices.Equal(rest, []string{"remote-control", "disable", "--confirm"}) ||
		slices.Equal(rest, []string{"env", "--remove"}) ||
		slices.Equal(rest, []string{"env", "--write-user"}) ||
		slices.Equal(rest, []string{"env", "--remove", "--write-user"}) ||
		slices.Equal(rest, []string{"env", "--write-project"}) ||
		slices.Equal(rest, []string{"env", "--remove", "--write-project"}) ||
		slices.Equal(rest, []string{"env", "--write-user", "--reconcile"})
}
