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

// The rows name POSIX paths and the HOME variable, so the file is built only on unix systems.

//go:build unix

package cli

import (
	"errors"
	"maps"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

const (
	// cmdStopCtorTHome, cmdStopCtorTState and cmdStopCtorTWork are three different places: none is the other or below
	// it.
	cmdStopCtorTHome  = "/cmdstop-ctor/home"
	cmdStopCtorTState = "/cmdstop-ctor/state"
	cmdStopCtorTWork  = "/cmdstop-ctor/work"
)

// cmdStopCtorTCall runs f and turns a panic into an error, so that one row's panic does not end the other rows.
func cmdStopCtorTCall(f func() (string, error)) (got string, panicked any, err error) {
	defer func() { panicked = recover() }()
	got, err = f()
	return got, nil, err
}

func TestCmdStopLockHost(t *testing.T) {
	// errLookup is the planted failure of the host name lookup.
	errLookup := errors.New("planted host name lookup failure")
	tests := map[string]struct {
		hostname func() (string, error)
		// want is the host the lock records; wantErr requires an error, and wantIs an error that errors.Is finds.
		want    string
		wantErr bool
		wantIs  error
	}{
		// Catches a lookup failure that is dropped, so that the lock would carry no host or a made-up one.
		"error: a host name lookup that fails is returned so that errors.Is finds it": {
			hostname: func() (string, error) { return "", errLookup },
			wantErr:  true,
			wantIs:   errLookup,
		},
		// Catches an empty host accepted, which would match another owner's empty host and let that owner's lock be
		// taken for stale.
		"error: an empty host name is an error": {
			hostname: func() (string, error) { return "", nil },
			wantErr:  true,
		},
		// Catches a usable name that is changed, trimmed or folded before the lock records it.
		"success: a usable host name is returned unchanged": {
			hostname: func() (string, error) { return "Build-Host.example", nil },
			want:     "Build-Host.example",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, panicked, err := cmdStopCtorTCall(func() (string, error) { return lockHost(tt.hostname) })
			if panicked != nil {
				t.Fatalf("lockHost panicked: %v", panicked)
			}
			switch {
			case tt.wantErr && err == nil:
				t.Fatalf("lockHost() = %q, nil, want an error", got)
			case !tt.wantErr && err != nil:
				t.Fatalf("lockHost() error = %v, want nil", err)
			case tt.wantIs != nil && !errors.Is(err, tt.wantIs):
				t.Fatalf("lockHost() error = %v, want one that errors.Is finds %v in", err, tt.wantIs)
			}
			if tt.wantErr {
				return
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("lockHost() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCmdStopInstallationRoot(t *testing.T) {
	// errLookup is the planted failure of a home or working directory lookup.
	errLookup := errors.New("planted lookup failure")
	// The environment of every row names a home and a state directory, and the working directory is a third place,
	// so that a root taken from the state directory or the working directory differs from the legacy gateway home.
	base := map[string]string{"HOME": cmdStopCtorTHome, "MODEL_GATEWAY_STATE_DIR": cmdStopCtorTState}
	tests := map[string]struct {
		// set and unset change the base environment.
		set   map[string]string
		unset []string
		// cwdErr makes the working directory lookup fail.
		cwdErr bool
		// want names what the resolver of the same environment returns for the root: "plugin" for PluginRoot("")
		// and "home" for LegacyGatewayHome. wantIs requires an error that errors.Is finds.
		want   string
		wantIs error
	}{
		// Catches a plugin root that the environment names and that is ignored for the legacy gateway home.
		"success: the plugin root the environment names decides": {
			set:  map[string]string{"CLAUDE_PLUGIN_ROOT": "/cmdstop-ctor/plugin"},
			want: "plugin",
		},
		// Catches a relative plugin root that is not resolved the way the resolver resolves it.
		"success: a relative plugin root is the resolver's plugin root": {
			set:  map[string]string{"CLAUDE_PLUGIN_ROOT": "plugin-root"},
			want: "plugin",
		},
		// Catches a root taken from the executable, the state directory or the working directory when no plugin root
		// is named.
		"success: without a plugin root the legacy gateway home decides": {
			want: "home",
		},
		// States what the helper returns for a relative home with no plugin root: the resolver's gateway home,
		// relative and unchanged. Catches a helper that rewrites, resolves or refuses that value itself.
		"success: a relative home with no plugin root gives the resolver's gateway home unchanged": {
			set:  map[string]string{"HOME": "relative-home"},
			want: "home",
		},
		// Catches an empty plugin root taken for a named one.
		"success: an empty plugin root is no plugin root": {
			set:  map[string]string{"CLAUDE_PLUGIN_ROOT": ""},
			want: "home",
		},
		// Catches a failing home lookup that is dropped or replaced by another place.
		"error: a gateway home that cannot be resolved is an error whose cause errors.Is finds": {
			unset:  []string{"HOME"},
			wantIs: errLookup,
		},
		// Catches a failing resolution of a named plugin root that is dropped or replaced by the legacy gateway home.
		"error: a plugin root that cannot be resolved is an error whose cause errors.Is finds": {
			set:    map[string]string{"CLAUDE_PLUGIN_ROOT": "plugin-root"},
			cwdErr: true,
			wantIs: errLookup,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			env := maps.Clone(base)
			maps.Copy(env, tt.set)
			for _, k := range tt.unset {
				delete(env, k)
			}
			lookup := func(key string) (string, bool) {
				v, ok := env[key]
				return v, ok
			}
			home := func() (string, error) { return "", errLookup }
			cwd := func() (string, error) { return cmdStopCtorTWork, nil }
			if tt.cwdErr {
				cwd = func() (string, error) { return "", errLookup }
			}
			resolver := paths.New(lookup, home, cwd)
			got, panicked, err := cmdStopCtorTCall(func() (string, error) { return installationRoot(lookup, resolver) })
			if panicked != nil {
				t.Fatalf("installationRoot panicked: %v", panicked)
			}
			if tt.wantIs != nil {
				if !errors.Is(err, tt.wantIs) {
					t.Fatalf("installationRoot() = %q, %v, want an error that errors.Is finds %v in", got, err, tt.wantIs)
				}
				return
			}
			if err != nil {
				t.Fatalf("installationRoot() error = %v, want nil", err)
			}
			var want string
			var werr error
			switch tt.want {
			case "plugin":
				want, werr = resolver.PluginRoot("")
			case "home":
				want, werr = resolver.LegacyGatewayHome()
			default:
				t.Fatalf("fixture error: the row names no expectation %q", tt.want)
			}
			if werr != nil {
				t.Fatalf("fixture error: the resolver itself failed: %v", werr)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("installationRoot() mismatch (-want +got):\n%s", diff)
			}
			if tt.want != "home" {
				return
			}
			for _, place := range []string{cmdStopCtorTState, cmdStopCtorTWork} {
				if rel, err := filepath.Rel(place, got); err == nil && (rel == "." || !strings.HasPrefix(rel, "..")) {
					t.Errorf("installationRoot() = %q, which is %s or below it, want the legacy gateway home", got, place)
				}
			}
		})
	}
}
