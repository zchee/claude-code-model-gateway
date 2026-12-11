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

//go:build unix

package selfinstall

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// ObserveLegacyInstallPathsForTest observes production status lookups without replacing them. Use only in serial tests.
func ObserveLegacyInstallPathsForTest(observe func(string)) func() {
	previous := legacyInstallPathObserver.Swap(new(observe))
	return func() { legacyInstallPathObserver.Store(previous) }
}

func TestLegacyRegistryScopeDisplay(t *testing.T) {
	tests := map[string]struct {
		field string
		want  string
	}{
		"success: an empty string is recorded and quoted": {field: `"scope":"",`, want: `""`},
		"success: a missing scope is not recorded":        {want: "not recorded"},
		"success: a non-string scope is not recorded":     {field: `"scope":false,`, want: "not recorded"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			install := filepath.Join(h.root, "missing")
			h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: fmt.Sprintf(`{"plugins":{"model-gateway@eigenwise-toolshed":[{%s"installPath":%q}]}}`, tc.field, install)})
			err := CheckLegacy(t.Context(), h.resolver())
			if !errors.Is(err, migrate.ErrLegacy) {
				t.Fatalf("CheckLegacy() = %v, want legacy refusal", err)
			}
			want := fmt.Sprintf("%q registers model-gateway@eigenwise-toolshed (scope %s, install path %q is missing)", h.cacheRegistry, tc.want, install)
			got, more := FormatLegacyCause(err)
			if diff := gocmp.Diff(want, got); diff != "" || more {
				t.Errorf("first cause (-want +got):\n%s\nmore = %t, want false", diff, more)
			}
		})
	}
}

func TestEligibilityPreservesWrappedResolverRefusal(t *testing.T) {
	eligible := func(_ context.Context, r paths.Resolver) (bool, error) { return Eligible(r) }
	tests := map[string]struct {
		check        func(context.Context, paths.Resolver) (bool, error)
		wrapInLookup bool
	}{
		"error: Eligible returns the wrapped lookup failure":   {check: eligible, wrapInLookup: true},
		"error: EligibleIn returns the wrapped lookup failure": {check: EligibleIn, wrapInLookup: true},
		"error: Eligible preserves a single resolver wrap":     {check: eligible},
		"error: EligibleIn preserves a single resolver wrap":   {check: EligibleIn},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: `{"plugins":{"model-gateway@eigenwise-toolshed":[{"installPath":"/unused"}]}}`})
			refusal := CheckLegacy(t.Context(), h.resolver())
			if _, ok := errors.AsType[*legacyInstallationError](refusal); !ok {
				t.Fatalf("fixture: CheckLegacy() = %v, want evaluated refusal", refusal)
			}
			lookupFailure := refusal
			if tc.wrapInLookup {
				lookupFailure = fmt.Errorf("lookup failed after another check: %w", refusal)
			}
			resolver := paths.New(func(key string) (string, bool) {
				if key == "CLAUDE_CODE_PLUGIN_CACHE_DIR" {
					return "relative-cache", true
				}
				v, ok := h.env[key]
				return v, ok
			}, nil, func() (string, error) { return "", lookupFailure })
			allowed, err := tc.check(t.Context(), resolver)
			if allowed || !errors.Is(err, lookupFailure) || err.Error() != "resolve working directory: "+lookupFailure.Error() {
				t.Errorf("eligibility = (%t, %v), want false and the wrapped lookup failure", allowed, err)
			}
		})
	}
}

func TestLegacyCauseDetails(t *testing.T) {
	tests := map[string]struct {
		wrap func(error) error
		want string
		more bool
	}{
		"success: an unobserved sentinel supplies no details": {
			wrap: func(error) error { return migrate.ErrLegacy },
		},
		"success: an evaluated refusal retains details through wrapping and joining": {
			wrap: func(err error) error { return errors.Join(errors.New("other failure"), fmt.Errorf("verify: %w", err)) },
			want: `"/legacy/guardian.pid" is a Node gateway runtime file`,
			more: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			refusal := &legacyInstallationError{first: legacyCause{kind: legacyRuntime, path: "/legacy/guardian.pid"}, more: true}
			if refusal.Error() != migrate.LegacyInstallationMessage {
				t.Errorf("refusal message = %q, want %q", refusal, migrate.LegacyInstallationMessage)
			}
			err := tc.wrap(refusal)
			if !errors.Is(err, migrate.ErrLegacy) {
				t.Errorf("%v does not match migrate.ErrLegacy", err)
			}
			got, more := FormatLegacyCause(err)
			if diff := gocmp.Diff(tc.want, got); diff != "" || more != tc.more {
				t.Errorf("first cause (-want +got):\n%s\nmore = %t, want %t", diff, more, tc.more)
			}
		})
	}
}

func TestCollectLegacyCauses(t *testing.T) {
	tests := map[string]struct {
		pinned  bool
		history cpeTHistory
		state   string
	}{
		"success: an initial history veto does not collect later evidence": {history: cpeTRolledBack, state: "rolled-back"},
		"success: a pinned registry veto stops before reading history":     {pinned: true, history: cpeTPending, state: "unfinished"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			ctx := t.Context()
			r := h.resolver()
			sinsTMkdir(t, h.gatewayHome, 0o700)
			if tc.pinned {
				anchor, err := configanchor.Observe(h.home)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = anchor.Close() }()
				ctx, err = AdmitEvidence(configanchor.With(ctx, anchor), r)
				if err != nil {
					t.Fatal(err)
				}
			}
			cpeTPlaceHistory(t, h.gatewayHome, tc.history)
			install := filepath.Join(h.root, "missing")
			row := fmt.Sprintf(`{"plugins":{"model-gateway@eigenwise-toolshed":[{"scope":"user","installPath":%q}]}}`, install)
			h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: row})
			h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: row})
			h.place(t, h.launcher, cpeTNodeCommand)
			h.place(t, h.updater, cpeTNodeUpdater)
			guardian := filepath.Join(h.gatewayHome, "guardian.pid")
			stop := filepath.Join(h.gatewayHome, "intentionally-stopped.json")
			proxy := filepath.Join(h.gatewayHome, "bin", "claude-code-proxy")
			for _, path := range []string{guardian, stop, proxy} {
				sinsTWrite(t, path, nil, 0o600)
			}
			want := []string{
				fmt.Sprintf("migration history at %q is %s", filepath.Join(h.gatewayHome, "migration"), tc.state),
				fmt.Sprintf("%q registers model-gateway@eigenwise-toolshed (scope user, install path %q is missing)", h.cacheRegistry, install),
				fmt.Sprintf("%q registers model-gateway@eigenwise-toolshed (scope user, install path %q is missing)", h.configRegistry, install),
				fmt.Sprintf("%q is the Node plugin's launcher", h.launcher),
				fmt.Sprintf("%q is the Node plugin's launcher", h.updater),
				fmt.Sprintf("%q is a Node gateway runtime file", guardian),
				fmt.Sprintf("%q is a Node gateway runtime file", stop),
				fmt.Sprintf("%q is a Node gateway runtime file", proxy),
			}
			first := want[0]
			if tc.pinned {
				first = want[1]
			}
			if err := CheckLegacy(ctx, r); !errors.Is(err, migrate.ErrLegacy) {
				t.Errorf("CheckLegacy() = %v, want legacy refusal", err)
			} else {
				got, more := FormatLegacyCause(err)
				if diff := gocmp.Diff(first, got); diff != "" || more {
					t.Errorf("first cause (-want +got):\n%s\nmore = %t, want false", diff, more)
				}
			}
			if diff := gocmp.Diff(want, CollectLegacyCauses(ctx, r)); diff != "" {
				t.Errorf("collected causes (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLegacyRuntimeObservationStopsAtFirstPresentEntry(t *testing.T) {
	tests := map[string]struct {
		present string
		want    []string
	}{
		"error: the guardian mirror vetoes without probing other names or bin": {
			present: "guardian.pid",
			want:    []string{"guardian.pid"},
		},
		"error: the guardian record is read only after the missing mirror": {
			present: "guardian.pid.json",
			want:    []string{"guardian.pid", "guardian.pid.json"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			path := filepath.Join(h.gatewayHome, tc.present)
			sinsTWrite(t, path, nil, 0o600)
			sinsTWrite(t, filepath.Join(h.gatewayHome, "bin"), nil, 0o600)
			var attempted []string
			ctx := context.WithValue(t.Context(), runtimeEntryObserverKey{}, func(name string) { attempted = append(attempted, name) })
			err := CheckLegacy(ctx, h.resolver())
			if !errors.Is(err, migrate.ErrLegacy) {
				t.Fatalf("CheckLegacy() = %v, want legacy refusal", err)
			}
			want := fmt.Sprintf("%q is a Node gateway runtime file", path)
			got, more := FormatLegacyCause(err)
			if diff := gocmp.Diff(want, got); diff != "" || more {
				t.Errorf("first cause (-want +got):\n%s\nmore = %t, want false", diff, more)
			}
			if diff := gocmp.Diff(tc.want, attempted); diff != "" {
				t.Errorf("runtime observations (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLegacyRegistryObservationStopsOnParseError(t *testing.T) {
	tests := map[string]struct {
		first    string
		wantBoth bool
	}{
		"error: malformed first registry stops before loading the second": {first: `[]`},
		"error: registration in the first registry does not skip the second": {
			first:    `{"plugins":{"model-gateway@eigenwise-toolshed":[{"installPath":"/unused"}]}}`,
			wantBoth: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: tc.first})
			h.placeRegistry(t, h.configRegistry, cpeTRegistry{data: `[]`})
			var attempted []string
			ctx := context.WithValue(t.Context(), registryReadObserverKey{}, func(path string) { attempted = append(attempted, path) })
			want := []string{h.cacheRegistry}
			bad := h.cacheRegistry
			if tc.wantBoth {
				bad = h.configRegistry
				want = append(want, bad)
			}
			err := CheckLegacy(ctx, h.resolver())
			if err == nil || err.Error() != "verify "+bad+": plugin registry root is not a JSON object" {
				t.Errorf("CheckLegacy() = %v, want parse error at %s", err, bad)
			}
			if diff := gocmp.Diff(want, attempted); diff != "" {
				t.Errorf("registry reads (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLegacyRegistryStatusIsObservedForDisplayedRows(t *testing.T) {
	tests := map[string]struct {
		doctor bool
	}{
		"success: refusal rendering checks exactly one row after admission": {},
		"success: doctor checks each of the listed rows":                    {doctor: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			first := filepath.Join(h.root, "first")
			second := filepath.Join(h.root, "second")
			h.placeRegistry(t, h.cacheRegistry, cpeTRegistry{data: fmt.Sprintf(`{"plugins":{"model-gateway@eigenwise-toolshed":[{"installPath":%q},{"installPath":%q}]}}`, first, second)})
			sinsTWrite(t, first, nil, 0o600)
			var checked []string
			t.Cleanup(ObserveLegacyInstallPathsForTest(func(path string) { checked = append(checked, path) }))
			wantFirst := fmt.Sprintf("%q registers model-gateway@eigenwise-toolshed (scope not recorded, install path %q is present)", h.cacheRegistry, first)
			wantPaths := []string{first}
			want := []string{wantFirst}
			var got []string
			if tc.doctor {
				wantPaths = append(wantPaths, second)
				want = append(want, fmt.Sprintf("%q registers model-gateway@eigenwise-toolshed (scope not recorded, install path %q is missing)", h.cacheRegistry, second))
				got = CollectLegacyCauses(t.Context(), h.resolver())
			} else {
				err := CheckLegacy(t.Context(), h.resolver())
				if !errors.Is(err, migrate.ErrLegacy) {
					t.Fatalf("CheckLegacy() = %v, want legacy refusal", err)
				}
				if len(checked) != 0 {
					t.Fatalf("admission probed install paths: %v", checked)
				}
				cause, more := FormatLegacyCause(err)
				if !more {
					t.Error("the second observed row was not indicated")
				}
				got = []string{cause}
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("formatted causes (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(wantPaths, checked); diff != "" {
				t.Errorf("status lookups (-want +got):\n%s", diff)
			}
		})
	}
}
