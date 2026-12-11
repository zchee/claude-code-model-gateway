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

// Pinned Node plugin images checked in under testdata.
var (
	//go:embed testdata/node-command-launcher.js
	nodeCommandLauncherImage []byte
	//go:embed testdata/node-update-launcher.js
	nodeUpdateLauncherImage []byte
)

const (
	legacyPluginID      = "model-gateway@eigenwise-toolshed"
	commandLauncherName = "model-gateway.js"
	updateLauncherName  = "update.js"
	registryReadLimit   = 16 << 20
	launcherReadLimit   = 64 << 10

	diagBusyPrefix    = "model-gateway publication is busy at "
	diagLockPrefix    = "cannot lock model-gateway publication at "
	diagReleasePrefix = "cannot release model-gateway publication at "
	diagPublishPrefix = "cannot publish model-gateway command launcher at "
)

var errPublicationLockNotHeld = errors.New("model-gateway publication lock is not held")

type homeLockKey struct{}

type beforeLauncherCreateKey struct{}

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
// publication or installation and releases the lock before returning, so no lifecycle wait happens under it.
func InitializeHome(ctx context.Context, anchor *configanchor.Anchor) error {
	return initializeHome(ctx, anchor, nil, true, false)
}

// initializeHome creates the requested absent gateway directories through anchor under a short home lock, after
// deciding eligibility under that lock. A nil resolver uses the admission ctx carries, if any.
func initializeHome(ctx context.Context, anchor *configanchor.Anchor, resolver *paths.Resolver, goGateway, legacyGateway bool) (err error) {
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
	// A failed release is reported as the publication lock reports it and leads the join, so callers that print the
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
	if goGateway && anchor.GoGateway() == nil {
		if err := anchor.InitializeGoGateway(); err != nil {
			return err
		}
	}
	if legacyGateway && anchor.LegacyGateway() == nil {
		if err := anchor.InitializeLegacyGateway(); err != nil {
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

// WithEligibleHome repeats eligibility under the publication lock and holds it through the operation. The operation's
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
	lock, err := acquireHomeLock(home, anchor.LegacyGatewayPath(), anchor)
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
	lock.registries = registries
	ctx = configanchor.With(ctx, anchor)
	ctx = context.WithValue(ctx, evidenceKey{}, admittedEvidence{resolver: resolver, anchor: anchor, registries: registries, pinned: true})
	err = operation(context.WithValue(ctx, homeLockKey{}, lock))
	if errors.Is(err, errPublicationLockNotHeld) || errors.Is(err, configanchor.ErrChanged) {
		return err
	}
	if checkErr := anchor.Check(); checkErr != nil {
		return errors.Join(err, checkErr)
	}
	return err
}

// validatePublicationLock confirms ctx holds an active home publication lock for the resolved home and gateway home.
func validatePublicationLock(ctx context.Context, resolver paths.Resolver, p Publication) (*homeLock, string, error) {
	lock, ok := ctx.Value(homeLockKey{}).(*homeLock)
	if !ok || lock == nil || lock.anchor == nil {
		return nil, "", errPublicationLockNotHeld
	}
	home, err := resolver.HomeDir()
	if err != nil {
		return nil, "", errPublicationLockNotHeld
	}
	gatewayHome := lock.anchor.LegacyGatewayPath()
	if p.Home != home || !revalidateHomeLock(lock, home, gatewayHome) {
		return nil, "", errPublicationLockNotHeld
	}
	if err := lock.anchor.Check(); err != nil {
		return nil, "", publishFailure(filepath.Join(gatewayHome, commandLauncherName), err)
	}
	return lock, gatewayHome, nil
}

// PublishCommand publishes only the shared renderer's command image while the matching home lock is held.
func PublishCommand(ctx context.Context, resolver paths.Resolver, p Publication) error {
	lock, gatewayHome, err := validatePublicationLock(ctx, resolver, p)
	if err != nil {
		return err
	}
	target := filepath.Join(gatewayHome, commandLauncherName)
	images, err := PublisherFiles(p)
	if err != nil {
		return publishFailure(target, err)
	}
	if len(images) < 2 || images[0].Path != target || images[1].Path != filepath.Join(gatewayHome, updateLauncherName) {
		return publishFailure(target, errors.New("unexpected launcher images"))
	}
	_, err = publishImagesAt(ctx, lock, resolver, images[:2], 1)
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
	if anchor.LegacyGateway() == nil {
		return causes, nil
	}
	home := filepath.Dir(filepath.Dir(anchor.LegacyGatewayPath()))
	images, err := PublisherFiles(Publication{Home: home, Version: "0.0.0"})
	if err != nil {
		return causes, &fs.PathError{Op: "verify", Path: anchor.LegacyGatewayPath(), Err: err}
	}
	for _, img := range images {
		if _, err := inspectLauncher(anchor.LegacyGateway(), img); err != nil {
			if !errors.Is(err, migrate.ErrLegacy) {
				return causes, err
			}
			causes.add(legacyCause{kind: legacyLauncher, path: img.Path})
		}
	}
	return causes, nil
}

// inspectLauncher accepts only absence or the exact trusted Go image for the requested role.
func inspectLauncher(parent *os.File, img Image) (bool, error) {
	data, info, err := readBoundedRegularAt(parent, img.Path, launcherReadLimit)
	if err != nil {
		return false, ensurePathError("verify", img.Path, err)
	}
	if info == nil {
		return false, nil
	}
	nodeImage := nodeCommandLauncherImage
	if filepath.Base(img.Path) == updateLauncherName {
		nodeImage = nodeUpdateLauncherImage
	}
	switch {
	case bytes.Equal(data, nodeImage):
		return false, &legacyInstallationError{first: legacyCause{kind: legacyLauncher, path: img.Path}}
	case !bytes.Equal(data, img.Data):
		return false, &fs.PathError{Op: "verify", Path: img.Path, Err: errors.New("unrecognized launcher image")}
	case info.Mode() != img.Mode:
		return false, &fs.PathError{Op: "verify", Path: img.Path, Err: fs.ErrPermission}
	default:
		return true, nil
	}
}

// RecognizeLauncher reads the launcher at path as inspectLauncher does, without following a link, and says what it
// holds: "node" for the pinned Node plugin image of its role, "trampoline" for the published Go launcher, "unknown" for
// any other bytes, and "" when nothing is there. The role is the file name, model-gateway.js or update.js; any other
// name is an error. It changes nothing, and eligibility does not use it.
func RecognizeLauncher(path string) (string, error) {
	role, nodeImage := 0, nodeCommandLauncherImage
	switch filepath.Base(path) {
	case commandLauncherName:
	case updateLauncherName:
		role, nodeImage = 1, nodeUpdateLauncherImage
	default:
		return "", &fs.PathError{Op: "recognize", Path: path, Err: errors.New("not a launcher name")}
	}
	goImages, err := PublisherFiles(Publication{Home: "/", Version: "0.0.0"})
	if err != nil || len(goImages) < 2 {
		return "", &fs.PathError{Op: "recognize", Path: path, Err: cmp.Or(err, errors.New("missing renderer images"))}
	}
	data, found, err := readBoundedRegular(path, launcherReadLimit)
	switch {
	case err != nil:
		return "", ensurePathError("recognize", path, err)
	case !found:
		return "", nil
	case bytes.Equal(data, goImages[role].Data):
		return "trampoline", nil
	case bytes.Equal(data, nodeImage):
		return "node", nil
	}
	return "unknown", nil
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

// publishFailure returns a diagnostic reporting failure to publish the command launcher at target.
func publishFailure(target string, err error) error {
	return &prefixedPathError{
		prefix: diagPublishPrefix,
		err:    &fs.PathError{Op: "publish", Path: target, Err: err},
	}
}
