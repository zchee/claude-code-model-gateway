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

package cli

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/zchee/claude-model-gateway/internal/config"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/paths"
	"github.com/zchee/claude-model-gateway/internal/shadow"
)

var (
	errLegacyState      = errors.New("MODEL_GATEWAY_STATE_DIR must not name the legacy model-gateway directory")
	errUnconfirmedState = errors.New("could not verify MODEL_GATEWAY_STATE_DIR is distinct from the legacy model-gateway directory")
)

// relativeStatePolicy preserves commands that require an absolute operator-supplied path.
func relativeStatePolicy(args []string) func(string) error {
	switch args[0] {
	case "start", "stop", "recover", "serve-shim", "serve-worker":
		return func(path string) error {
			return fmt.Errorf("the gateway state directory %q must be a clean absolute path", path)
		}
	case "setup":
		return func(path string) error { return fmt.Errorf("the state directory %s is not absolute", path) }
	case "ensure":
		return func(path string) error { return fmt.Errorf("state directory %s is not absolute", path) }
	case "shadow":
		if len(args) > 1 && args[1] == "report" {
			return func(string) error { return errors.New("invalid shadow evidence: framing") }
		}
		return func(string) error { return errors.New("shadow preflight refused: state <invalid>.") } //nolint:staticcheck // Preserve the public diagnostic.
	}
	return nil
}

// admitStateDir reads the override once and returns the command's effective state path and whether
// it was explicit. For explicit state, it rules out the public legacy path and aliases of the
// legacy directory under the trusted configuration route. A nil normalize preserves the raw
// components; accepted relative spellings are bound to the cwd used for comparison. An override is checked at
// admission, not pinned against changes after admission. An unset override needs no observation.
func admitStateDir(p Process, resolver paths.Resolver, normalize func(string) string) (state string, explicit bool, err error) {
	_, raw, _ := config.StateDirectory.Read(p.Lookup)
	if raw == "" {
		state, err := resolver.GatewayHome()
		return state, false, err
	}
	state = raw
	if normalize != nil {
		state = normalize(raw)
	}
	home, err := resolver.HomeDir()
	if err != nil {
		return "", true, err
	}
	legacy, err := paths.New(nil, func() (string, error) { return home, nil }, nil).LegacyGatewayHome()
	if err != nil {
		return "", true, err
	}

	// Join would change the meaning of a parent component after a symbolic link.
	absoluteState := state
	var spellingErr error
	if !filepath.IsAbs(raw) && p.relativeStateError != nil {
		spellingErr = p.relativeStateError(raw)
	}
	if !filepath.IsAbs(raw) || !filepath.IsAbs(state) || !filepath.IsAbs(legacy) {
		var cwd string
		if p.Cwd != nil {
			cwd, err = p.Cwd()
		}
		if err != nil || !filepath.IsAbs(cwd) {
			if spellingErr != nil {
				return "", true, spellingErr
			}
			return "", true, errUnconfirmedState
		}
		absolute := func(path string) string {
			if filepath.IsAbs(path) {
				return path
			}
			return strings.TrimRight(cwd, string(filepath.Separator)) + string(filepath.Separator) + path
		}
		raw, legacy, absoluteState = absolute(raw), absolute(legacy), absolute(state)
	}
	if raw == legacy || absoluteState == legacy {
		return "", true, errLegacyState
	}

	anchor, err := configanchor.Observe(home)
	if err != nil {
		return "", true, err
	}
	defer func() {
		if closeErr := anchor.Close(); closeErr != nil && err == nil {
			state, err = "", closeErr
		}
	}()
	spellings := []string{raw}
	if absoluteState != raw {
		spellings = append(spellings, absoluteState)
	}
	// Even a consumer that retains the operator's spelling cleans it when joining a state filename.
	if joined := filepath.Clean(absoluteState); joined != absoluteState && joined != raw {
		spellings = append(spellings, joined)
	}
	alias, err := shadow.MayNameSamePath(anchor.PhysicalLegacyGateway(), spellings...)
	if err != nil {
		return "", true, errUnconfirmedState
	}
	if alias {
		return "", true, errLegacyState
	}
	if err := anchor.Check(); err != nil {
		return "", true, err
	}
	if spellingErr != nil {
		return "", true, spellingErr
	}
	if !filepath.IsAbs(state) {
		// Descendants may use another cwd, including the inherited cwd rather than the hook cwd.
		return filepath.Clean(absoluteState), true, nil
	}
	return state, true, nil
}
