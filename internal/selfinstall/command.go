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

package selfinstall

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"strings"

	_ "embed"

	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
	"github.com/zchee/claude-code-model-gateway/internal/migrate"
	"github.com/zchee/claude-code-model-gateway/internal/paths"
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
	return "model-gateway: legacy installation detected; run migrate"
}

func (legacyInstallationError) Unwrap() error { return migrate.ErrLegacy }

var (
	errLegacyInstallation     error = legacyInstallationError{}
	errPublicationLockNotHeld       = errors.New("model-gateway publication lock is not held")
)

type homeLockKey struct{}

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

// Eligible returns the validated journal predicate for the stable home without writing anything.
func Eligible(resolver paths.Resolver) (bool, error) {
	anchor, err := observeHome(resolver)
	if err != nil {
		return false, err
	}
	defer func() { _ = anchor.Close() }()
	return eligibleAt(context.Background(), resolver, anchor)
}

// EligibleIn checks a scoped observation when the caller will continue using it.
func EligibleIn(ctx context.Context, resolver paths.Resolver) (bool, error) {
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return false, err
	}
	if anchor := configanchor.From(ctx, gatewayHome); anchor != nil {
		return eligibleAt(ctx, resolver, anchor)
	}
	return Eligible(resolver)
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

// InitializeHome creates missing normal directories under a temporary home lock.
// It does not authorize publication or installation and returns before lifecycle waits.
func InitializeHome(ctx context.Context, anchor *configanchor.Anchor) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := anchor.LockHome(true); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, anchor.UnlockHome()) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	return anchor.Initialize()
}

func eligibleAt(ctx context.Context, resolver paths.Resolver, anchor *configanchor.Anchor) (bool, error) {
	gatewayHome := anchor.GatewayPath()
	allowedIfLegacy, err := migrate.AnchoredPublisherAllowed(ctx, anchor, true)
	if err != nil {
		return false, &fs.PathError{Op: "verify", Path: gatewayHome, Err: err}
	}
	if allowedIfLegacy {
		return true, nil
	}
	allowedIfFresh, err := migrate.AnchoredPublisherAllowed(ctx, anchor, false)
	if err != nil {
		return false, &fs.PathError{Op: "verify", Path: gatewayHome, Err: err}
	}
	if !allowedIfFresh {
		return false, nil
	}
	legacy, legacyErr := detectLegacyInstallation(resolver, gatewayHome)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// Resolving the legacy registries can invoke a collaborator. Decide on
	// history again before trusting the result, even if H, C and G did not move.
	allowed, err := migrate.AnchoredPublisherAllowed(ctx, anchor, legacy)
	if err != nil {
		return false, &fs.PathError{Op: "verify", Path: gatewayHome, Err: err}
	}
	return allowed && legacyErr == nil, legacyErr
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
	allowed, err := eligibleAt(ctx, resolver, anchor)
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
	lock, err := acquireHomeLock(home, gatewayHome, anchor)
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

	allowed, err = eligibleAt(ctx, resolver, anchor)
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
	ctx = configanchor.With(ctx, anchor)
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
	if !ok || lock == nil {
		return nil, "", errPublicationLockNotHeld
	}
	home, err := resolver.HomeDir()
	if err != nil {
		return nil, "", errPublicationLockNotHeld
	}
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return nil, "", errPublicationLockNotHeld
	}
	if p.Home != home || gatewayHome != filepath.Join(home, ".claude", "model-gateway") {
		return nil, "", errPublicationLockNotHeld
	}
	if !revalidateHomeLock(lock, home, gatewayHome) {
		return nil, "", errPublicationLockNotHeld
	}
	if anchor := configanchor.From(ctx, gatewayHome); anchor != nil {
		if err := anchor.Check(); err != nil {
			return nil, "", publishFailure(filepath.Join(gatewayHome, commandLauncherName), err)
		}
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
	if len(images) == 0 || images[0].Path != target {
		return publishFailure(target, errors.New("unexpected command launcher image"))
	}
	return publishImagesAt(lock, gatewayHome, images[:1])
}

// detectLegacyInstallation inspects every configured plugin registry and both launcher paths at gatewayHome after
// migration history is confirmed absent.
func detectLegacyInstallation(resolver paths.Resolver, gatewayHome string) (bool, error) {
	registries, err := resolver.PluginRegistryPaths()
	if err != nil {
		return false, err
	}
	hasLegacy := false
	for _, regPath := range registries {
		data, found, err := readBoundedRegular(regPath, registryReadLimit)
		if err != nil {
			return false, ensurePathError("verify", regPath, err)
		}
		if !found {
			continue
		}
		entryLegacy, err := inspectRegistryJSON(data)
		if err != nil {
			return false, &fs.PathError{Op: "verify", Path: regPath, Err: err}
		}
		if entryLegacy {
			hasLegacy = true
		}
	}

	home := filepath.Dir(filepath.Dir(gatewayHome))
	if !filepath.IsAbs(home) || filepath.Clean(home) != home {
		home = "/"
	}
	goImages, err := PublisherFiles(Publication{Home: home, Version: "0.0.0"})
	if err != nil || len(goImages) < 2 {
		return false, &fs.PathError{Op: "verify", Path: gatewayHome, Err: cmp.Or(err, errors.New("missing renderer images"))}
	}
	launcherLegacy, err := inspectLauncher(filepath.Join(gatewayHome, commandLauncherName), goImages[0].Data, nodeCommandLauncherImage)
	if err != nil {
		return false, err
	}
	if launcherLegacy {
		hasLegacy = true
	}
	updaterLegacy, err := inspectLauncher(filepath.Join(gatewayHome, updateLauncherName), goImages[1].Data, nodeUpdateLauncherImage)
	if err != nil {
		return false, err
	}
	if updaterLegacy {
		hasLegacy = true
	}
	return hasLegacy, nil
}

// inspectLauncher reads a present launcher image without following symlinks and classifies it against the Go and
// pinned Node images for its role.
func inspectLauncher(path string, goImage, nodeImage []byte) (bool, error) {
	data, found, err := readBoundedRegular(path, launcherReadLimit)
	if err != nil {
		return false, ensurePathError("verify", path, err)
	}
	if !found {
		return false, nil
	}
	switch {
	case bytes.Equal(data, goImage):
		return false, nil
	case bytes.Equal(data, nodeImage):
		return true, nil
	default:
		return false, &fs.PathError{Op: "verify", Path: path, Err: errors.New("unrecognized launcher image")}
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
