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
	"context"
	"errors"
	"io/fs"
	"os"
	"time"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// bootstrapWait bounds how long setup and ensure retry a busy home lock, or an observation another cooperating
// command changed only by creating a gateway directory, before they give up.
const bootstrapWait = 15 * time.Second

type evidenceKey struct{}

// admittedEvidence is what one operation admitted: the resolver its registry selection comes from, the retained home
// observation and, when pinned, the registries observed at admission. A pinned recheck compares the registries with
// that observation; an unpinned one decides them again. Neither adopts a newer home observation.
type admittedEvidence struct {
	resolver   paths.Resolver
	anchor     *configanchor.Anchor
	registries []registryObservation
	pinned     bool
}

// CheckAdmittedEvidence revalidates the admission the context carries, as AdmitLifecycleHome, AdmitEvidence or
// WithEligibleHome made it. For an admission with pinned registries (AdmitEvidence, WithEligibleHome) it checks, in
// order, cancellation, the selected registry path set, each registry's current contents (a registry that now
// registers the Node plugin is a legacy installation), each registry's identity against the admitted observation, the
// history veto, both launcher images, the legacy runtime residue and the home binding. For a lifecycle admission it
// decides the same evidence again on the retained observation. A context without an admission is checked only for
// cancellation.
func CheckAdmittedEvidence(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e, ok := ctx.Value(evidenceKey{}).(admittedEvidence)
	if !ok {
		return nil
	}
	return e.check(ctx)
}

// check repeats the admission decision against the admitted observations. The history decision is a permit or veto
// re-evaluated on the retained legacy directory: a veto or an observation error refuses, and a change between two
// permitting histories is not detected.
func (e admittedEvidence) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !e.pinned {
		allowed, _, err := eligibleAt(ctx, e.resolver, e.anchor)
		if err == nil && !allowed {
			err = errLegacyInstallation
		}
		return err
	}
	selected, err := e.resolver.WithContext(ctx).PluginRegistryPaths()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err != nil {
		return err
	}
	for i, entry := range e.registries {
		if i >= len(selected) || selected[i] != entry.path {
			return &fs.PathError{Op: "verify registry path", Path: entry.path, Err: configanchor.ErrChanged}
		}
	}
	if len(selected) > len(e.registries) {
		return &fs.PathError{Op: "verify registry path", Path: selected[len(e.registries)], Err: configanchor.ErrChanged}
	}
	if err := checkRegistries(ctx, e.registries); err != nil {
		return err
	}
	if allowed, err := historyPermitsPublication(ctx, e.anchor); err != nil {
		return err
	} else if !allowed {
		return errLegacyInstallation
	}
	if legacy, err := inspectLegacyLaunchers(e.anchor); err != nil {
		return err
	} else if legacy {
		return errLegacyInstallation
	}
	if legacy, err := inspectLegacyRuntime(e.anchor); err != nil {
		return err
	} else if legacy {
		return errLegacyInstallation
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.anchor.Check()
}

// AdmitLifecycleHome admits one lifecycle operation (start, recover, stop, readiness): it reuses the home observation
// ctx already scopes for the Go gateway directory, or observes the home, decides the legacy evidence read-only and
// returns a context that carries the observation. Lifecycle locks, state stores and launches then address the
// directory this observation holds, and every later check decides the evidence again on it rather than on a fresh
// observation. A context that already carries an admission keeps it and is only rechecked. No flock is held; the
// release closes only what this call opened.
func AdmitLifecycleHome(ctx context.Context, resolver paths.Resolver) (context.Context, func(), error) {
	release := func() {}
	if _, ok := ctx.Value(evidenceKey{}).(admittedEvidence); ok {
		return ctx, release, CheckAdmittedEvidence(ctx)
	}
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return ctx, release, err
	}
	scoped := ctx
	anchor := configanchor.From(ctx, gatewayHome)
	if anchor == nil {
		anchor, err = observeHome(resolver)
		if err != nil {
			return ctx, release, err
		}
		release = func() { _ = anchor.Close() }
		scoped = configanchor.With(ctx, anchor)
	}
	allowed, _, err := eligibleAt(scoped, resolver, anchor)
	if err == nil && !allowed {
		err = errLegacyInstallation
	}
	if err != nil {
		release()
		return ctx, func() {}, err
	}
	return context.WithValue(scoped, evidenceKey{}, admittedEvidence{resolver: resolver, anchor: anchor}), release, nil
}

// AdmitEvidence admits the legacy evidence of the home observation ctx scopes and pins the registries observed now:
// later checks of the operation compare against them and refuse a registry that changed. Callers make it under the
// lock that serializes the operation, so the evidence admitted under that lock is what the later checks compare
// against. A context without an observation of the home is refused; one that already carries an admission keeps it
// and is only rechecked.
func AdmitEvidence(ctx context.Context, resolver paths.Resolver) (context.Context, error) {
	if _, ok := ctx.Value(evidenceKey{}).(admittedEvidence); ok {
		return ctx, CheckAdmittedEvidence(ctx)
	}
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return ctx, err
	}
	anchor := configanchor.From(ctx, gatewayHome)
	if anchor == nil {
		return ctx, &fs.PathError{Op: "verify", Path: gatewayHome, Err: configanchor.ErrChanged}
	}
	allowed, registries, err := eligibleAt(ctx, resolver, anchor)
	if err == nil && !allowed {
		err = errLegacyInstallation
	}
	if err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, evidenceKey{}, admittedEvidence{resolver: resolver, anchor: anchor, registries: registries, pinned: true}), nil
}

// InitializeAdmittedState creates the default Go state directory through the admitted observation when it is the
// operation's state directory and is absent. It takes a short home lock, repeats eligibility under it and releases
// it before returning, so no lifecycle wait happens under the home lock. An independent state directory, or a
// context without an observation of the home, creates nothing.
func InitializeAdmittedState(ctx context.Context, resolver paths.Resolver) error {
	state, err := resolver.StateDir()
	if err != nil {
		return err
	}
	anchor := configanchor.From(ctx, state)
	if anchor == nil || anchor.Gateway() != nil {
		return ctx.Err()
	}
	return initializeHome(ctx, anchor, &resolver, true, false)
}

// BootstrapHome observes the home for ensure, which publishes the compatibility launchers, and establishes the
// observation it keeps across the state lifecycle wait. It decides the legacy evidence read-only and creates, under a
// short home lock with eligibility repeated under that lock, the compatibility directory when it is absent and the Go
// gateway directory when it is absent and is the operation's state directory. The lifecycle lock rechecks the
// retained observation while it waits, so a directory a cooperating command creates later would refuse the wait;
// creating them here, before the observation is retained, keeps cooperating commands from changing it.
//
// Until the observation is retained nothing has been done with it, so a busy home lock, or a changed-binding error
// from the observation, from the read-only eligibility decision or from the locked initialization, is retried with a
// fresh observation while the wait has not ended and ctx is live. The observation that failed stays open as the
// previous one until the fresh observation has been compared with it: the fresh one is accepted only when the home,
// the configuration directory, the link route and every directory the previous one held keep their identity, so
// only a directory that was absent may have appeared; any other change refuses with the changed-binding error. A
// legacy finding, a failed release of the home lock and every other error refuse at once. The returned context scopes
// the observation; the release closes it.
func BootstrapHome(ctx context.Context, resolver paths.Resolver) (context.Context, func(), error) {
	return bootstrapHome(ctx, resolver, false)
}

// BootstrapInstallHome is BootstrapHome for setup, which installs the stable binary into the Go gateway directory
// whatever the state directory is: it also creates that directory when it is absent and the state directory is
// independent.
func BootstrapInstallHome(ctx context.Context, resolver paths.Resolver) (context.Context, func(), error) {
	return bootstrapHome(ctx, resolver, true)
}

// bootstrapHome is the bootstrap of BootstrapHome and BootstrapInstallHome; installsGateway asks for the Go gateway
// directory whatever the state directory is.
func bootstrapHome(ctx context.Context, resolver paths.Resolver, installsGateway bool) (context.Context, func(), error) {
	state, err := resolver.StateDir()
	if err != nil {
		return ctx, func() {}, err
	}
	deadline := time.Now().Add(bootstrapWait)
	var previous *configanchor.Anchor
	defer func() {
		if previous != nil {
			_ = previous.Close()
		}
	}()
	// retry waits before the next observation when err may be retried, and reports false when it refuses with err.
	retry := func(err error) bool {
		retryable := homeLockBusy(err) || errors.Is(err, configanchor.ErrChanged)
		if !retryable || releaseFailed(err) || ctx.Err() != nil || !time.Now().Before(deadline) {
			return false
		}
		timer := time.NewTimer(50 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		}
	}
	for {
		anchor, err := observeHome(resolver)
		if err != nil {
			if retry(err) {
				continue
			}
			return ctx, func() {}, err
		}
		if previous != nil {
			kept := keepsObservedDirectories(previous, anchor)
			_ = previous.Close()
			previous = nil
			if !kept {
				_ = anchor.Close()
				return ctx, func() {}, &fs.PathError{Op: "verify", Path: anchor.GatewayPath(), Err: configanchor.ErrChanged}
			}
		}
		scoped := configanchor.With(ctx, anchor)
		allowed, _, err := eligibleAt(scoped, resolver, anchor)
		if err == nil && !allowed {
			err = errLegacyInstallation
		}
		if err == nil {
			needGo := (installsGateway || state == anchor.GatewayPath()) && anchor.Gateway() == nil
			needLegacy := anchor.LegacyGateway() == nil
			if needGo || needLegacy {
				err = initializeHome(scoped, anchor, &resolver, needGo, needLegacy)
			}
			if err == nil {
				return scoped, func() { _ = anchor.Close() }, nil
			}
		}
		previous = anchor
		if !retry(err) {
			return ctx, func() {}, err
		}
	}
}

// releaseFailed reports whether err carries a failed release of the home lock, after which the lock may still be held.
func releaseFailed(err error) bool {
	pathErr, ok := errors.AsType[*prefixedPathError](err)
	return ok && pathErr.prefix == diagReleasePrefix
}

// keepsObservedDirectories reports whether fresh names every directory previous held, with the same identity and the
// same configuration route; a directory previous observed absent may have been created since.
func keepsObservedDirectories(previous, fresh *configanchor.Anchor) bool {
	same := func(a, b *os.File) bool {
		if a == nil {
			return true
		}
		if b == nil {
			return false
		}
		ai, aerr := a.Stat()
		bi, berr := b.Stat()
		return aerr == nil && berr == nil && os.SameFile(ai, bi)
	}
	if previous.Config() != nil && (previous.Linked() != fresh.Linked() || previous.PhysicalGoGateway() != fresh.PhysicalGoGateway()) {
		return false
	}
	return same(previous.Home(), fresh.Home()) && same(previous.Config(), fresh.Config()) &&
		same(previous.GoGateway(), fresh.GoGateway()) && same(previous.LegacyGateway(), fresh.LegacyGateway())
}

// CheckLegacy is the read-only legacy installation check for lifecycle and publication callers. Inside an admitted
// operation it rechecks that admission; otherwise it observes the evidence on the home observation ctx scopes, or on
// a temporary one. A legacy installation or runtime residue returns an error matching migrate.ErrLegacy, and an
// observation error keeps its cause.
func CheckLegacy(ctx context.Context, resolver paths.Resolver) error {
	if _, ok := ctx.Value(evidenceKey{}).(admittedEvidence); ok {
		return CheckAdmittedEvidence(ctx)
	}
	allowed, err := EligibleIn(ctx, resolver.WithContext(ctx))
	if err == nil && !allowed {
		return errLegacyInstallation
	}
	return err
}
