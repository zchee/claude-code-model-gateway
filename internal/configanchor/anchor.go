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

// Package configanchor pins the normal home configuration for one operation.
package configanchor

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

const configName = ".claude"

var (
	// ErrChanged means the observed configuration no longer names the held objects.
	ErrChanged = errors.New("configuration anchor changed")
	errMissing = errors.New("configuration link target is missing")
	errNotDir  = errors.New("configuration link target is not a directory")
	errTrust   = errors.New("configuration path is not trusted")
	errLink    = errors.New("additional configuration path link is not allowed")
)

// Anchor owns the configuration descriptors and is used synchronously by one operation.
// The descriptors returned by its accessors are borrowed, not transferred.
type Anchor struct {
	homePath string
	current  observation
	locked   bool
	safeMode bool
	closed   bool
	lost     error
}

// Home returns the borrowed home directory, or nil when it was absent.
func (a *Anchor) Home() *os.File { return a.current.home }

// Config returns the borrowed configuration directory, or nil when it was absent.
func (a *Anchor) Config() *os.File { return a.current.config }

// Gateway returns the borrowed active-state directory, still in the shared layout.
func (a *Anchor) Gateway() *os.File { return a.LegacyGateway() }

// GoGateway returns the borrowed Go-only directory, or nil when it was absent.
func (a *Anchor) GoGateway() *os.File { return a.current.goGateway.file }

// LegacyGateway returns the borrowed compatibility directory, or nil when it was absent.
func (a *Anchor) LegacyGateway() *os.File { return a.current.legacyGateway.file }

// Linked reports whether configuration is reached through the permitted home link.
func (a *Anchor) Linked() bool { return a.current.link != nil }

// GatewayPath returns the public normal state path supplied by the home resolver.
func (a *Anchor) GatewayPath() string { return a.LegacyGatewayPath() }

// GoGatewayPath returns the public Go-only directory path.
func (a *Anchor) GoGatewayPath() string {
	return filepath.Join(a.homePath, configName, paths.GoGatewayDirName)
}

// LegacyGatewayPath returns the public compatibility directory path.
func (a *Anchor) LegacyGatewayPath() string {
	return filepath.Join(a.homePath, configName, paths.LegacyGatewayDirName)
}

// PhysicalGateway returns the name for pathname handoff, not for parent-owned writes.
// Callers must revalidate immediately before handoff and after synchronous return.
func (a *Anchor) PhysicalGateway() string { return a.PhysicalLegacyGateway() }

// PhysicalGoGateway returns the Go-only path through the observed physical configuration route.
func (a *Anchor) PhysicalGoGateway() string { return a.physicalChild(paths.GoGatewayDirName) }

// PhysicalLegacyGateway returns the compatibility path through the observed physical configuration route.
func (a *Anchor) PhysicalLegacyGateway() string { return a.physicalChild(paths.LegacyGatewayDirName) }

func (a *Anchor) physicalChild(name string) string {
	if a.current.target != "" {
		return filepath.Join(a.current.target, name)
	}
	return filepath.Join(a.homePath, configName, name)
}

// Refuse records the first observed loss of a protected descendant binding.
func (a *Anchor) Refuse(path string, cause error) error {
	if a.lost == nil {
		a.lost = &fs.PathError{Op: "verify", Path: path, Err: errors.Join(ErrChanged, cause)}
	}
	return a.lost
}

type anchorKey struct{}

// With makes a borrowed anchor available to synchronous callers within the operation.
func With(ctx context.Context, a *Anchor) context.Context {
	return context.WithValue(ctx, anchorKey{}, a)
}

// From retrieves the borrowed anchor only for this exact lexical active Go state path, if scoped.
// Historical callers use the explicit legacy accessors instead.
func From(ctx context.Context, stateDir string) *Anchor {
	a, _ := ctx.Value(anchorKey{}).(*Anchor)
	if a != nil && a.GatewayPath() == stateDir {
		return a
	}
	return nil
}
