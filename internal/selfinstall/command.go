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

type legacyInstallationError struct{}

func (legacyInstallationError) Error() string {
	return migrate.LegacyInstallationMessage
}

func (legacyInstallationError) Unwrap() error { return migrate.ErrLegacy }

var (
	errLegacyInstallation     error = legacyInstallationError{}
	errPublicationLockNotHeld       = errors.New("model-gateway publication lock is not held")
)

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
	allowed, _, err := eligibleAt(context.Background(), resolver, anchor)
	return allowed, err
}

// EligibleIn checks a scoped observation when the caller will continue using it.
func EligibleIn(ctx context.Context, resolver paths.Resolver) (bool, error) {
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return false, err
	}
	if anchor := configanchor.From(ctx, gatewayHome); anchor != nil {
		allowed, _, err := eligibleAt(ctx, resolver, anchor)
		return allowed, err
	}
	anchor, err := observeHome(resolver)
	if err != nil {
		return false, err
	}
	defer func() { _ = anchor.Close() }()
	allowed, _, err := eligibleAt(ctx, resolver, anchor)
	return allowed, err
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
		allowed, _, err := eligibleAt(ctx, *resolver, anchor)
		if err != nil {
			return err
		}
		if !allowed {
			return errLegacyInstallation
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
	if allowed, err := historyPermitsPublication(ctx, anchor); err != nil {
		return err
	} else if !allowed {
		return errLegacyInstallation
	}
	if legacy, err := inspectLegacyLaunchers(anchor); err != nil {
		return err
	} else if legacy {
		return errLegacyInstallation
	}
	if legacy, err := inspectLegacyRuntime(anchor); err != nil {
		return err
	} else if legacy {
		return errLegacyInstallation
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return anchor.Check()
}

func historyPermitsPublication(ctx context.Context, anchor *configanchor.Anchor) (bool, error) {
	allowed, err := migrate.HistoryPermitsPublication(ctx, anchor)
	if err != nil {
		return false, &fs.PathError{Op: "verify", Path: anchor.LegacyGatewayPath(), Err: err}
	}
	return allowed, nil
}

func eligibleAt(ctx context.Context, resolver paths.Resolver, anchor *configanchor.Anchor) (bool, []registryObservation, error) {
	if allowed, err := historyPermitsPublication(ctx, anchor); err != nil || !allowed {
		return false, nil, err
	}
	registries, registryLegacy, registryErr := observeRegistries(ctx, resolver)
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	if err := anchor.Check(); err != nil {
		return false, nil, err
	}
	launcherLegacy, launcherErr := inspectLegacyLaunchers(anchor)
	// Resolving registries can invoke collaborators; decide on history again
	// before authorizing the operation, even when both directory bindings match.
	if allowed, err := historyPermitsPublication(ctx, anchor); err != nil || !allowed {
		return false, nil, err
	}
	if err := anchor.Check(); err != nil {
		return false, nil, err
	}
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	runtimeLegacy, runtimeErr := inspectLegacyRuntime(anchor)
	if err := anchor.Check(); err != nil {
		return false, nil, err
	}
	err := cmp.Or(registryErr, launcherErr, runtimeErr, ctx.Err())
	return err == nil && !registryLegacy && !launcherLegacy && !runtimeLegacy, registries, err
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
	allowed, _, err := eligibleAt(ctx, resolver, anchor)
	if err != nil {
		return err
	}
	if !allowed {
		return errLegacyInstallation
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

	allowed, registries, err := eligibleAt(ctx, resolver, anchor)
	if err != nil {
		return err
	}
	if !allowed {
		return errLegacyInstallation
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

func observeRegistries(ctx context.Context, resolver paths.Resolver) ([]registryObservation, bool, error) {
	registries, err := resolver.WithContext(ctx).PluginRegistryPaths()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, false, ctxErr
	}
	if err != nil {
		return nil, false, err
	}
	observed := make([]registryObservation, 0, len(registries))
	hasLegacy := false
	for _, path := range registries {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		data, info, err := readBoundedRegularAt(nil, path, registryReadLimit)
		if err != nil {
			return nil, false, ensurePathError("verify", path, err)
		}
		entry := registryObservation{path: path, info: info}
		if info != nil {
			legacy, err := inspectRegistryJSON(data)
			if err != nil {
				return nil, false, &fs.PathError{Op: "verify", Path: path, Err: err}
			}
			hasLegacy = hasLegacy || legacy
			entry.digest = sha256.Sum256(data)
		}
		observed = append(observed, entry)
	}
	return observed, hasLegacy, nil
}

// checkRegistries rereads each admitted registry. Its current contents are classified first, so a registry that now
// registers the Node plugin refuses as a legacy installation; any other difference from the admitted observation
// refuses as a changed binding.
func checkRegistries(ctx context.Context, observed []registryObservation) error {
	for _, entry := range observed {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, info, err := readBoundedRegularAt(nil, entry.path, registryReadLimit)
		if err != nil {
			return ensurePathError("verify", entry.path, err)
		}
		if info != nil {
			legacy, err := inspectRegistryJSON(data)
			if err != nil {
				return &fs.PathError{Op: "verify", Path: entry.path, Err: err}
			}
			if legacy {
				return errLegacyInstallation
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

func inspectLegacyLaunchers(anchor *configanchor.Anchor) (bool, error) {
	if anchor.LegacyGateway() == nil {
		return false, nil
	}
	home := filepath.Dir(filepath.Dir(anchor.LegacyGatewayPath()))
	images, err := PublisherFiles(Publication{Home: home, Version: "0.0.0"})
	if err != nil {
		return false, &fs.PathError{Op: "verify", Path: anchor.LegacyGatewayPath(), Err: err}
	}
	hasLegacy := false
	for _, img := range images {
		if _, err := inspectLauncher(anchor.LegacyGateway(), img); err != nil {
			if !errors.Is(err, errLegacyInstallation) {
				return false, err
			}
			hasLegacy = true
		}
	}
	return hasLegacy, nil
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
		return false, errLegacyInstallation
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

// inspectRegistryJSON strictly validates an installed_plugins.json payload and reports whether the exact legacy
// plugin key holds at least one entry.
func inspectRegistryJSON(data []byte) (bool, error) {
	d := jsontext.NewDecoder(bytes.NewReader(data))
	if d.PeekKind() != '{' {
		return false, errors.New("plugin registry root is not a JSON object")
	}
	if _, err := d.ReadToken(); err != nil {
		return false, err
	}
	sawPlugins := false
	legacy := false
	for d.PeekKind() != '}' {
		keyTok, err := d.ReadToken()
		if err != nil {
			return false, err
		}
		if keyTok.Kind() != '"' {
			return false, jsontext.ErrNonStringName
		}
		if keyTok.String() != "plugins" {
			if err := d.SkipValue(); err != nil {
				return false, err
			}
			continue
		}
		sawPlugins = true
		found, err := inspectPluginsObject(d)
		if err != nil {
			return false, err
		}
		legacy = found
	}
	if _, err := d.ReadToken(); err != nil {
		return false, err
	}
	if _, err := d.ReadToken(); !errors.Is(err, io.EOF) {
		return false, cmp.Or(err, errors.New("unexpected trailing JSON value"))
	}
	if !sawPlugins {
		return false, errors.New("plugin registry is missing plugins object")
	}
	return legacy, nil
}

// inspectPluginsObject validates the plugins object and checks the exact legacy plugin entry list.
func inspectPluginsObject(d *jsontext.Decoder) (bool, error) {
	if d.PeekKind() != '{' {
		return false, errors.New("plugins member is not a JSON object")
	}
	if _, err := d.ReadToken(); err != nil {
		return false, err
	}
	legacy := false
	for d.PeekKind() != '}' {
		keyTok, err := d.ReadToken()
		if err != nil {
			return false, err
		}
		if keyTok.Kind() != '"' {
			return false, jsontext.ErrNonStringName
		}
		if keyTok.String() != legacyPluginID {
			if err := d.SkipValue(); err != nil {
				return false, err
			}
			continue
		}
		found, err := inspectPluginEntries(d)
		if err != nil {
			return false, err
		}
		legacy = found
	}
	if _, err := d.ReadToken(); err != nil {
		return false, err
	}
	return legacy, nil
}

// inspectPluginEntries validates the array of installation entries for the legacy plugin key.
func inspectPluginEntries(d *jsontext.Decoder) (bool, error) {
	if d.PeekKind() != '[' {
		return false, errors.New("plugin registry entries value is not a JSON array")
	}
	if _, err := d.ReadToken(); err != nil {
		return false, err
	}
	legacy := false
	for d.PeekKind() != ']' {
		if err := inspectPluginEntry(d); err != nil {
			return false, err
		}
		legacy = true
	}
	if _, err := d.ReadToken(); err != nil {
		return false, err
	}
	return legacy, nil
}

// inspectPluginEntry validates one legacy plugin entry object and its clean absolute installPath string.
func inspectPluginEntry(d *jsontext.Decoder) error {
	if d.PeekKind() != '{' {
		return errors.New("plugin registry entry is not a JSON object")
	}
	if _, err := d.ReadToken(); err != nil {
		return err
	}
	sawInstallPath := false
	for d.PeekKind() != '}' {
		keyTok, err := d.ReadToken()
		if err != nil {
			return err
		}
		if keyTok.Kind() != '"' {
			return jsontext.ErrNonStringName
		}
		if keyTok.String() != "installPath" {
			if err := d.SkipValue(); err != nil {
				return err
			}
			continue
		}
		sawInstallPath = true
		if d.PeekKind() != '"' {
			return errors.New("plugin registry installPath is not a JSON string")
		}
		valTok, err := d.ReadToken()
		if err != nil {
			return err
		}
		installPath := valTok.String()
		if installPath == "" || strings.ContainsRune(installPath, 0) || !filepath.IsAbs(installPath) || filepath.Clean(installPath) != installPath {
			return errors.New("plugin registry installPath is not a clean absolute path")
		}
	}
	if _, err := d.ReadToken(); err != nil {
		return err
	}
	if !sawInstallPath {
		return errors.New("plugin registry entry is missing installPath")
	}
	return nil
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
