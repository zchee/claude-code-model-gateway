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

package selfinstall

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	_ "embed"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// Pinned Node and retired Go launcher images. Each is recognized only at its original name.
var (
	//go:embed testdata/node-command-launcher.js
	nodeCommandLauncherImage []byte
	//go:embed testdata/node-update-launcher.js
	nodeUpdateLauncherImage []byte
	//go:embed testdata/go-0.57.0-command-launcher.js
	retiredCommandLauncherImage []byte
	//go:embed testdata/go-0.57.0-update-launcher.js
	retiredUpdateLauncherImage []byte
)

type launcherRole struct {
	name          string
	node, retired []byte
}

// Observe the command launcher before the updater, as in the original admission check.
var launcherRoles = [...]launcherRole{
	{name: commandLauncherName, node: nodeCommandLauncherImage, retired: retiredCommandLauncherImage},
	{name: updateLauncherName, node: nodeUpdateLauncherImage, retired: retiredUpdateLauncherImage},
}

const (
	legacyPluginID      = "model-gateway@eigenwise-toolshed"
	commandLauncherName = "model-gateway.js"
	updateLauncherName  = "update.js"
	registryReadLimit   = 16 << 20
	launcherReadLimit   = 64 << 10

	diagBusyPrefix    = "model-gateway publication is busy at "
	diagLockPrefix    = "cannot lock model-gateway publication at "
	diagReleasePrefix = "cannot release model-gateway publication at "
)

// beforeInitializeHomeLockKey carries a func() error that a short home initialization calls immediately before it
// takes the home lock; a non-nil error ends the initialization without taking the lock.
type beforeInitializeHomeLockKey struct{}

// prefixedPathError formats a fixed diagnostic prefix followed directly by the failing path while preserving the
// underlying *fs.PathError in its unwrap chain.
type prefixedPathError struct {
	prefix string
	err    *fs.PathError
}

// Error returns the prefixed path diagnostic.
func (e *prefixedPathError) Error() string {
	if e.err.Err != nil {
		return fmt.Sprintf("%s%s: %v", e.prefix, e.err.Path, e.err.Err)
	}
	return e.prefix + e.err.Path
}

// Unwrap returns the wrapped *fs.PathError.
func (e *prefixedPathError) Unwrap() error { return e.err }

// Eligible checks legacy history, registries and launchers without writing anything.
func Eligible(resolver paths.Resolver) (bool, error) {
	anchor, err := observeHome(resolver)
	if err != nil {
		return false, err
	}
	defer func() { _ = anchor.Close() }()
	_, err = eligibleAt(context.Background(), resolver, anchor)
	return eligibilityResult(err)
}

// EligibleIn checks a scoped observation when the caller will continue using it.
func EligibleIn(ctx context.Context, resolver paths.Resolver) (bool, error) {
	return eligibilityResult(checkLegacyIn(ctx, resolver))
}

func eligibilityResult(err error) (bool, error) {
	if _, refused := err.(*legacyInstallationError); refused { //nolint:errorlint // A wrapped refusal is an observation error.
		return false, nil
	}
	return err == nil, err
}

func checkLegacyIn(ctx context.Context, resolver paths.Resolver) error {
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return err
	}
	anchor := configanchor.From(ctx, gatewayHome)
	if anchor == nil {
		anchor, err = observeHome(resolver)
		if err != nil {
			return err
		}
		defer func() { _ = anchor.Close() }()
	}
	_, err = eligibleAt(ctx, resolver, anchor)
	return err
}

func observeHome(resolver paths.Resolver) (*configanchor.Anchor, error) {
	home, err := resolver.HomeDir()
	if err != nil {
		return nil, err
	}
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return nil, err
	}
	anchor, err := configanchor.Observe(filepath.Clean(home))
	if err != nil {
		return nil, &fs.PathError{Op: "verify", Path: gatewayHome, Err: err}
	}
	return anchor, nil
}

// InitializeHome creates the missing default Go state directory under a temporary home lock. Eligibility is decided
// again under that lock, before anything is created: with the registries of the admission ctx carries, or from the
// observed legacy directory alone (history, both launchers and runtime residue) without one. It does not authorize
// installation and releases the lock before returning, so no lifecycle wait happens under it.
func InitializeHome(ctx context.Context, anchor *configanchor.Anchor) error {
	return initializeHome(ctx, anchor, nil)
}

// initializeHome creates the absent Go gateway directory through anchor under a short home lock, after
// deciding eligibility under that lock. A nil resolver uses the admission ctx carries, if any.
func initializeHome(ctx context.Context, anchor *configanchor.Anchor, resolver *paths.Resolver) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if hook, _ := ctx.Value(beforeInitializeHomeLockKey{}).(func() error); hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	if err := anchor.LockHome(true); err != nil {
		if pathErr, ok := errors.AsType[*fs.PathError](err); ok && homeLockBusy(err) {
			return &prefixedPathError{prefix: diagBusyPrefix, err: pathErr}
		}
		return err
	}
	// A failed release is reported with the home lock diagnostic and leads the join, so callers that print the
	// first message or the first path error keep it beside the operation's own error.
	defer func() {
		if unlockErr := anchor.UnlockHome(); unlockErr != nil {
			home := filepath.Dir(filepath.Dir(anchor.GatewayPath()))
			releaseErr := &prefixedPathError{prefix: diagReleasePrefix, err: &fs.PathError{Op: "unlock", Path: home, Err: unlockErr}}
			err = errors.Join(releaseErr, err)
		}
	}()
	if resolver == nil {
		if e, ok := ctx.Value(evidenceKey{}).(admittedEvidence); ok {
			resolver = &e.resolver
		}
	}
	if resolver != nil {
		if _, err := eligibleAt(ctx, *resolver, anchor); err != nil {
			return err
		}
	} else if err := eligibleLegacyAt(ctx, anchor); err != nil {
		return err
	}
	if anchor.GoGateway() == nil {
		if err := anchor.InitializeGoGateway(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// eligibleLegacyAt decides the part of eligibility that the observed legacy directory holds: the history veto, both
// launcher images and the runtime residue, followed by the home binding.
func eligibleLegacyAt(ctx context.Context, anchor *configanchor.Anchor) error {
	if cause, err := legacyHistoryVeto(ctx, anchor); err != nil {
		return err
	} else if cause.kind != 0 {
		return &legacyInstallationError{first: cause}
	}
	if causes, err := inspectLegacyLaunchers(anchor); err != nil {
		return err
	} else if causes.first.kind != 0 {
		return causes.refusal()
	}
	if path, err := inspectLegacyRuntime(ctx, anchor); err != nil {
		return err
	} else if path != "" {
		return &legacyInstallationError{first: legacyCause{kind: legacyRuntime, path: path}}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return anchor.Check()
}

func legacyHistoryVeto(ctx context.Context, anchor *configanchor.Anchor) (legacyCause, error) {
	state, allowed, err := migrate.PublicationHistoryState(ctx, anchor)
	if err != nil {
		return legacyCause{}, &fs.PathError{Op: "verify", Path: anchor.LegacyGatewayPath(), Err: err}
	}
	if allowed {
		return legacyCause{}, nil
	}
	return legacyCause{kind: legacyHistory, path: filepath.Join(anchor.LegacyGatewayPath(), "migration"), state: state}, nil
}

func eligibleAt(ctx context.Context, resolver paths.Resolver, anchor *configanchor.Anchor) ([]registryObservation, error) {
	if cause, err := legacyHistoryVeto(ctx, anchor); err != nil {
		return nil, err
	} else if cause.kind != 0 {
		return nil, &legacyInstallationError{first: cause}
	}
	registries, causes, registryErr := observeRegistries(ctx, resolver)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := anchor.Check(); err != nil {
		return nil, err
	}
	launchers, launcherErr := inspectLegacyLaunchers(anchor)
	causes.merge(launchers)
	// Resolving registries can invoke collaborators; decide on history again
	// before authorizing the operation, even when both directory bindings match.
	if cause, err := legacyHistoryVeto(ctx, anchor); err != nil {
		return nil, err
	} else if cause.kind != 0 {
		causes.add(cause)
		return nil, causes.refusal()
	}
	if err := anchor.Check(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	runtimePath, runtimeErr := inspectLegacyRuntime(ctx, anchor)
	if err := anchor.Check(); err != nil {
		return nil, err
	}
	if err := cmp.Or(registryErr, launcherErr, runtimeErr, ctx.Err()); err != nil {
		return nil, err
	}
	if runtimePath != "" {
		causes.add(legacyCause{kind: legacyRuntime, path: runtimePath})
	}
	if causes.first.kind != 0 {
		return nil, causes.refusal()
	}
	return registries, nil
}

// WithEligibleHome repeats eligibility under the home lock and holds it through the operation. The operation's
// work must not outlive the call: the release is attempted once the operation and its deferred work have returned, on
// every path that took the lock, a panic included. A release that fails on a returning path is reported first, joined
// with the call's own error.
func WithEligibleHome(ctx context.Context, resolver paths.Resolver, operation func(context.Context) error) (err error) {
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return err
	}
	anchor := configanchor.From(ctx, gatewayHome)
	if anchor == nil {
		anchor, err = observeHome(resolver)
		if err != nil {
			return err
		}
		defer func() { _ = anchor.Close() }()
	}
	if _, err := eligibleAt(ctx, resolver, anchor); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	home, err := resolver.HomeDir()
	if err != nil {
		return err
	}
	lock, err := acquireHomeLock(home, anchor)
	if err != nil {
		return err
	}
	defer func() {
		// The failed release leads the join: callers format the first message or the first *fs.PathError of the
		// chain, and the release's diagnostic must survive that formatting beside the call's own error.
		if releaseErr := releaseHomeLock(lock); releaseErr != nil {
			err = errors.Join(releaseErr, err)
		}
	}()

	registries, err := eligibleAt(ctx, resolver, anchor)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if operation == nil {
		return errors.New("model-gateway: missing operation")
	}
	ctx = configanchor.With(ctx, anchor)
	ctx = context.WithValue(ctx, evidenceKey{}, admittedEvidence{resolver: resolver, anchor: anchor, registries: registries, pinned: true})
	err = operation(ctx)
	if errors.Is(err, configanchor.ErrChanged) {
		return err
	}
	if checkErr := anchor.Check(); checkErr != nil {
		return errors.Join(err, checkErr)
	}
	return err
}

type registryObservation struct {
	path   string
	info   fs.FileInfo
	digest [sha256.Size]byte
}

func observeRegistries(ctx context.Context, resolver paths.Resolver) ([]registryObservation, legacyCauseSummary, error) {
	var causes legacyCauseSummary
	registries, err := resolver.WithContext(ctx).PluginRegistryPaths()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, causes, ctxErr
	}
	if err != nil {
		return nil, causes, err
	}
	observed := make([]registryObservation, 0, len(registries))
	for _, path := range registries {
		if err := ctx.Err(); err != nil {
			return nil, causes, err
		}
		data, info, err := loadRegistry(ctx, path)
		if err != nil {
			return nil, causes, ensurePathError("verify", path, err)
		}
		entry := registryObservation{path: path, info: info}
		if info != nil {
			found, err := summarizeRegistry(data, path)
			if err != nil {
				return nil, causes, &fs.PathError{Op: "verify", Path: path, Err: err}
			}
			causes.merge(found)
			entry.digest = sha256.Sum256(data)
		}
		observed = append(observed, entry)
	}
	return observed, causes, nil
}

// checkRegistries rereads each admitted registry. Its current contents are classified first, so a registry that now
// registers the Node plugin refuses as a legacy installation; any other difference from the admitted observation
// refuses as a changed binding.
func checkRegistries(ctx context.Context, observed []registryObservation) error {
	for _, entry := range observed {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, info, err := loadRegistry(ctx, entry.path)
		if err != nil {
			return ensurePathError("verify", entry.path, err)
		}
		if info != nil {
			causes, err := summarizeRegistry(data, entry.path)
			if err != nil {
				return &fs.PathError{Op: "verify", Path: entry.path, Err: err}
			}
			if causes.first.kind != 0 {
				return causes.refusal()
			}
		}
		if info == nil && entry.info == nil {
			continue
		}
		if info == nil || entry.info == nil || !os.SameFile(info, entry.info) ||
			info.Mode() != entry.info.Mode() || sha256.Sum256(data) != entry.digest {
			return &fs.PathError{Op: "verify", Path: entry.path, Err: configanchor.ErrChanged}
		}
	}
	return ctx.Err()
}

// registryReadObserverKey lets tests record attempted reads without replacing the reader.
type registryReadObserverKey struct{}

func loadRegistry(ctx context.Context, path string) ([]byte, fs.FileInfo, error) {
	if observe, ok := ctx.Value(registryReadObserverKey{}).(func(string)); ok {
		observe(path)
	}
	return readBoundedRegularAt(nil, path, registryReadLimit)
}

func summarizeRegistry(data []byte, path string) (legacyCauseSummary, error) {
	var causes legacyCauseSummary
	if err := inspectRegistryJSON(data, func(row legacyPluginEntry) {
		causes.add(legacyCause{kind: legacyRegistry, path: path, entry: row})
	}); err != nil {
		return legacyCauseSummary{}, err
	}
	return causes, nil
}

func inspectLegacyLaunchers(anchor *configanchor.Anchor) (legacyCauseSummary, error) {
	var causes legacyCauseSummary
	parent := anchor.LegacyGateway()
	if parent == nil {
		return causes, nil
	}
	for _, role := range launcherRoles {
		path := filepath.Join(anchor.LegacyGatewayPath(), role.name)
		kind, err := classifyLauncher(parent, path, role, "verify")
		if err != nil {
			return causes, err
		}
		switch kind {
		case "node":
			causes.add(legacyCause{kind: legacyLauncher, path: path})
		case "unknown":
			return causes, &fs.PathError{Op: "verify", Path: path, Err: errors.New("unrecognized launcher image")}
		}
	}
	return causes, nil
}

func classifyLauncher(parent *os.File, path string, role launcherRole, op string) (string, error) {
	data, info, err := readBoundedRegularAt(parent, path, launcherReadLimit)
	switch {
	case err != nil:
		return "", ensurePathError(op, path, err)
	case info == nil:
		return "", nil
	case bytes.Equal(data, role.node):
		return "node", nil
	case !bytes.Equal(data, role.retired):
		return "unknown", nil
	case info.Mode() != 0o600:
		return "", &fs.PathError{Op: op, Path: path, Err: fs.ErrPermission}
	default:
		return "retired", nil
	}
}

// RecognizeLauncher reads the old launcher without following its final entry. It returns "node" for the pinned
// Node image of its role, "retired" for the exact retired Go file of its role, "unknown" for any other bytes,
// and "" when absent. It changes nothing.
func RecognizeLauncher(path string) (string, error) {
	for _, role := range launcherRoles {
		if filepath.Base(path) == role.name {
			return classifyLauncher(nil, path, role, "recognize")
		}
	}
	return "", &fs.PathError{Op: "recognize", Path: path, Err: errors.New("not a launcher name")}
}

// inspectRegistryJSON validates an installed_plugins.json payload, visiting rows of the exact legacy plugin.
// Callers must discard visits if validation fails.
func inspectRegistryJSON(data []byte, visit func(legacyPluginEntry)) error {
	d := jsontext.NewDecoder(bytes.NewReader(data))
	if d.PeekKind() != '{' {
		return errors.New("plugin registry root is not a JSON object")
	}
	if _, err := d.ReadToken(); err != nil {
		return err
	}
	sawPlugins := false
	for d.PeekKind() != '}' {
		keyTok, err := d.ReadToken()
		if err != nil {
			return err
		}
		if keyTok.Kind() != '"' {
			return jsontext.ErrNonStringName
		}
		if keyTok.String() != "plugins" {
			if err := d.SkipValue(); err != nil {
				return err
			}
			continue
		}
		sawPlugins = true
		if err := inspectPluginsObject(d, visit); err != nil {
			return err
		}
	}
	if _, err := d.ReadToken(); err != nil {
		return err
	}
	if _, err := d.ReadToken(); !errors.Is(err, io.EOF) {
		return cmp.Or(err, errors.New("unexpected trailing JSON value"))
	}
	if !sawPlugins {
		return errors.New("plugin registry is missing plugins object")
	}
	return nil
}

// inspectPluginsObject validates the plugins object and checks the exact legacy plugin entry list.
func inspectPluginsObject(d *jsontext.Decoder, visit func(legacyPluginEntry)) error {
	if d.PeekKind() != '{' {
		return errors.New("plugins member is not a JSON object")
	}
	if _, err := d.ReadToken(); err != nil {
		return err
	}
	for d.PeekKind() != '}' {
		keyTok, err := d.ReadToken()
		if err != nil {
			return err
		}
		if keyTok.Kind() != '"' {
			return jsontext.ErrNonStringName
		}
		if keyTok.String() != legacyPluginID {
			if err := d.SkipValue(); err != nil {
				return err
			}
			continue
		}
		if err := inspectPluginEntries(d, visit); err != nil {
			return err
		}
	}
	_, err := d.ReadToken()
	return err
}

// inspectPluginEntries validates the array of installation entries for the legacy plugin key.
func inspectPluginEntries(d *jsontext.Decoder, visit func(legacyPluginEntry)) error {
	if d.PeekKind() != '[' {
		return errors.New("plugin registry entries value is not a JSON array")
	}
	if _, err := d.ReadToken(); err != nil {
		return err
	}
	for d.PeekKind() != ']' {
		entry, err := inspectPluginEntry(d)
		if err != nil {
			return err
		}
		visit(entry)
	}
	_, err := d.ReadToken()
	return err
}

// inspectPluginEntry validates one legacy plugin entry object and its clean absolute installPath string.
// Optional metadata is informational; fields of any other JSON type are still allowed.
func inspectPluginEntry(d *jsontext.Decoder) (entry legacyPluginEntry, err error) {
	if d.PeekKind() != '{' {
		return entry, errors.New("plugin registry entry is not a JSON object")
	}
	if _, err := d.ReadToken(); err != nil {
		return entry, err
	}
	for d.PeekKind() != '}' {
		keyTok, err := d.ReadToken()
		if err != nil {
			return entry, err
		}
		if keyTok.Kind() != '"' {
			return entry, jsontext.ErrNonStringName
		}
		key := keyTok.String()
		switch key {
		case "installPath":
			if d.PeekKind() != '"' {
				return entry, errors.New("plugin registry installPath is not a JSON string")
			}
		case "scope", "projectPath":
			if d.PeekKind() == '"' {
				break
			}
			fallthrough
		default:
			if err := d.SkipValue(); err != nil {
				return entry, err
			}
			continue
		}
		valTok, err := d.ReadToken()
		if err != nil {
			return entry, err
		}
		value := valTok.String()
		switch key {
		case "installPath":
			if value == "" || strings.ContainsRune(value, 0) || !filepath.IsAbs(value) || filepath.Clean(value) != value {
				return entry, errors.New("plugin registry installPath is not a clean absolute path")
			}
			entry.installPath = value
		case "scope":
			entry.scope = value
			entry.scopeRecorded = true
		case "projectPath":
			entry.projectPath = value
		}
	}
	if _, err := d.ReadToken(); err != nil {
		return entry, err
	}
	if entry.installPath == "" {
		return entry, errors.New("plugin registry entry is missing installPath")
	}
	return entry, nil
}

// ensurePathError returns err as a *fs.PathError reporting path when err is not already one for path.
func ensurePathError(op, path string, err error) error {
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok && pathErr.Path == path {
		return err
	}
	return &fs.PathError{Op: op, Path: path, Err: err}
}
