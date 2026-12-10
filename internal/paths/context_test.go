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

package paths

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
)

// The fixture's home and working directory are absolute spellings that no test touches on disk.
const (
	pathsCtxTHome       = "/fixture/home"
	pathsCtxTWorkDir    = "/fixture/work"
	pathsCtxTHomeLookup = "home"
	pathsCtxTCwdLookup  = "working directory"
	pathsCtxTOverride   = "override-from-environment"
)

// pathsCtxTEnvLookup names the environment lookup of one variable in a call record.
func pathsCtxTEnvLookup(key string) string { return "env " + key }

// pathsCtxTCall is one lookup the resolver entered and whether the observed context had already ended when it was entered.
type pathsCtxTCall struct {
	Lookup string
	Ended  bool
}

// pathsCtxTFixture answers the three lookups of a resolver from fixed values and records every call.
// When the lookup named endAt returns, end runs: a refusing row ends its context there, after the lookup took its value.
type pathsCtxTFixture struct {
	observed context.Context
	end      func()
	endAt    string
	env      map[string]string
	homeErr  error
	calls    []pathsCtxTCall
}

func pathsCtxTNewFixture(observed context.Context, env map[string]string) *pathsCtxTFixture {
	return &pathsCtxTFixture{observed: observed, env: env}
}

func (f *pathsCtxTFixture) enter(lookup string) {
	f.calls = append(f.calls, pathsCtxTCall{Lookup: lookup, Ended: f.observed.Err() != nil})
}

func (f *pathsCtxTFixture) leave(lookup string) {
	if f.end != nil && lookup == f.endAt {
		f.end()
	}
}

func (f *pathsCtxTFixture) lookupEnv(key string) (string, bool) {
	lookup := pathsCtxTEnvLookup(key)
	f.enter(lookup)
	defer f.leave(lookup)
	value, ok := f.env[key]
	return value, ok
}

func (f *pathsCtxTFixture) lookupHome() (string, error) {
	f.enter(pathsCtxTHomeLookup)
	defer f.leave(pathsCtxTHomeLookup)
	if f.homeErr != nil {
		return "", f.homeErr
	}
	return pathsCtxTHome, nil
}

func (f *pathsCtxTFixture) lookupCwd() (string, error) {
	f.enter(pathsCtxTCwdLookup)
	defer f.leave(pathsCtxTCwdLookup)
	return pathsCtxTWorkDir, nil
}

func (f *pathsCtxTFixture) resolver(platform string) Resolver {
	r := New(f.lookupEnv, f.lookupHome, f.lookupCwd)
	r.platform = platform
	return r
}

// pathsCtxTRead reads one exported path of a resolver as a list, so that single paths and registry lists compare alike.
type pathsCtxTRead func(Resolver) ([]string, error)

func pathsCtxTOne(read func(Resolver) (string, error)) pathsCtxTRead {
	return func(r Resolver) ([]string, error) {
		path, err := read(r)
		return []string{path}, err
	}
}

// pathsCtxTMethods lists every exported resolver method that returns a path.
// PluginRoot gets a relative fallback so that, without CLAUDE_PLUGIN_ROOT, it needs the working directory.
var pathsCtxTMethods = map[string]pathsCtxTRead{
	"HomeDir":               pathsCtxTOne(Resolver.HomeDir),
	"ClaudeConfigDir":       pathsCtxTOne(Resolver.ClaudeConfigDir),
	"GatewayHome":           pathsCtxTOne(Resolver.GatewayHome),
	"StateDir":              pathsCtxTOne(Resolver.StateDir),
	"UserSettingsPath":      pathsCtxTOne(Resolver.UserSettingsPath),
	"GlobalConfigPath":      pathsCtxTOne(Resolver.GlobalConfigPath),
	"TranscriptsDir":        pathsCtxTOne(Resolver.TranscriptsDir),
	"DiscoveryCachePath":    pathsCtxTOne(Resolver.DiscoveryCachePath),
	"PluginRegistryPaths":   Resolver.PluginRegistryPaths,
	"LauncherRegistryPaths": Resolver.LauncherRegistryPaths,
	"PluginRoot":            pathsCtxTOne(func(r Resolver) (string, error) { return r.PluginRoot("plugin") }),
	"ProxyConfigDir":        pathsCtxTOne(Resolver.ProxyConfigDir),
	"GrokHome":              pathsCtxTOne(Resolver.GrokHome),
	"RequestBodyDir":        pathsCtxTOne(Resolver.RequestBodyDir),
	"RequestLogPath":        pathsCtxTOne(Resolver.RequestLogPath),
	"DispatchCachePath":     pathsCtxTOne(Resolver.DispatchCachePath),
	"SocketPath":            pathsCtxTOne(Resolver.SocketPath),
	"HostsFile":             pathsCtxTOne(func(r Resolver) (string, error) { return r.HostsFile(), nil }),
	"TempDir":               pathsCtxTOne(func(r Resolver) (string, error) { return r.TempDir(), nil }),
}

// pathsCtxTEveryOverride sets every variable an exported method reads, so that no path needs a lookup other than the environment.
var pathsCtxTEveryOverride = map[string]string{
	"HOME": "/env/home", "USERPROFILE": "/env/profile", "CLAUDE_CONFIG_DIR": "config", "MODEL_GATEWAY_STATE_DIR": "state",
	"CLAUDE_CODE_PLUGIN_CACHE_DIR": "cache", "CLAUDE_PLUGIN_ROOT": "root", "MODEL_GATEWAY_CLAUDE_HOME": "launcher",
	"CCP_CONFIG_DIR": "proxy", "APPDATA": "appdata", "XDG_CONFIG_HOME": "xdg", "CODEX_GATEWAY_GROK_HOME": "grok",
	"MODEL_GATEWAY_REQUEST_BODY_DIR": "body", "CODEX_GATEWAY_REQUEST_LOG_PATH": "log", "CODEX_GATEWAY_DISPATCH_CACHE_PATH": "dispatch",
	"CODEX_GATEWAY_SOCKET_PATH": "socket", "CODEX_GATEWAY_HOSTS_FILE": "hosts", "SystemRoot": "system", "TMPDIR": "/tmpdir/", "TEMP": "/temp/",
}

// pathsCtxTHomeVariables sets only the home variables, so that the other paths take their fallbacks below the home.
var pathsCtxTHomeVariables = map[string]string{"HOME": "/env/home", "USERPROFILE": "/env/profile"}

// pathsCtxTOutcome is what one method call returned, whether it panicked, and the lookups it entered.
type pathsCtxTOutcome struct {
	Paths []string
	Error string
	Panic string
	Calls []pathsCtxTCall
}

// pathsCtxTObserve builds the resolver and reads one path, turning a panic of either step into a recorded outcome.
func pathsCtxTObserve(f *pathsCtxTFixture, build func() Resolver, read pathsCtxTRead) (out pathsCtxTOutcome, err error) {
	defer func() {
		if p := recover(); p != nil {
			out.Panic = fmt.Sprint(p)
		}
		out.Calls = slices.Clone(f.calls)
	}()
	out.Paths, err = read(build())
	if err != nil {
		out.Error = err.Error()
	}
	return out, err
}

// pathsCtxTOfResolver observes r itself on a fresh fixture with the same environment and a live context.
func pathsCtxTOfResolver(t *testing.T, platform string, env map[string]string, homeErr error, read pathsCtxTRead) (pathsCtxTOutcome, error) {
	t.Helper()
	f := pathsCtxTNewFixture(t.Context(), env)
	f.homeErr = homeErr
	return pathsCtxTObserve(f, func() Resolver { return f.resolver(platform) }, read)
}

func pathsCtxTLookups(calls []pathsCtxTCall) []string {
	lookups := make([]string, 0, len(calls))
	for _, call := range calls {
		lookups = append(lookups, call.Lookup)
	}
	return lookups
}

func TestWithContextResolvesLikeResolverWhileLive(t *testing.T) {
	homeFailure := errors.New("fixture home lookup failure")
	tests := map[string]struct {
		platform string
		env      map[string]string
		homeErr  error
	}{
		"success: linux, no variables":          {platform: "linux"},
		"success: linux, home variables only":   {platform: "linux", env: pathsCtxTHomeVariables},
		"success: linux, every override":        {platform: "linux", env: pathsCtxTEveryOverride},
		"error: linux, the home lookup fails":   {platform: "linux", homeErr: homeFailure},
		"success: darwin, no variables":         {platform: "darwin"},
		"success: darwin, home variables only":  {platform: "darwin", env: pathsCtxTHomeVariables},
		"success: darwin, every override":       {platform: "darwin", env: pathsCtxTEveryOverride},
		"error: darwin, the home lookup fails":  {platform: "darwin", homeErr: homeFailure},
		"success: windows, no variables":        {platform: "windows"},
		"success: windows, home variables only": {platform: "windows", env: pathsCtxTHomeVariables},
		"success: windows, every override":      {platform: "windows", env: pathsCtxTEveryOverride},
		"error: windows, the home lookup fails": {platform: "windows", homeErr: homeFailure},
	}
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			for method, read := range pathsCtxTMethods {
				want, wantErr := pathsCtxTOfResolver(t, tt.platform, tt.env, tt.homeErr, read)
				ctx, cancel := context.WithCancel(t.Context())
				f := pathsCtxTNewFixture(ctx, tt.env)
				f.homeErr = tt.homeErr
				got, gotErr := pathsCtxTObserve(f, func() Resolver { return f.resolver(tt.platform).WithContext(ctx) }, read)
				cancel()
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("%s: the copy with a live context resolves differently from r (-r +copy):\n%s", method, diff)
				}
				if errors.Is(gotErr, homeFailure) != errors.Is(wantErr, homeFailure) {
					t.Errorf("%s: copy error %v and r error %v differ in wrapping the home lookup failure", method, gotErr, wantErr)
				}
			}
		})
	}
}

// pathsCtxTEndedMode says how a row of the before-the-call test treats its context.
type pathsCtxTEndedMode int

const (
	pathsCtxTLive                 pathsCtxTEndedMode = iota // control: cancellable and never cancelled
	pathsCtxTCancelledAfterCopy                             // cancelled after the copy was made, before the method
	pathsCtxTDeadlinePassed                                 // deadline already passed before the copy was made
	pathsCtxTDeadlineLaterControl                           // control: a deadline far in the future
)

func TestWithContextEndedBeforeCallEntersNoLookup(t *testing.T) {
	tests := map[string]struct {
		platform string
		env      map[string]string
		mode     pathsCtxTEndedMode
		ended    error
		// reach lists the lookups that the live control must enter for some method, so that the zero calls of the ended row are not a property of the fixture.
		reach []string
	}{
		"error: linux, no variables, cancelled after the copy was made": {
			platform: "linux", mode: pathsCtxTCancelledAfterCopy, ended: context.Canceled,
		},
		"success: linux, no variables, live control": {
			platform: "linux", mode: pathsCtxTLive,
			reach: []string{pathsCtxTEnvLookup("HOME"), pathsCtxTHomeLookup, pathsCtxTCwdLookup},
		},
		"error: linux, every override, cancelled after the copy was made": {
			platform: "linux", env: pathsCtxTEveryOverride, mode: pathsCtxTCancelledAfterCopy, ended: context.Canceled,
		},
		"success: linux, every override, live control": {
			platform: "linux", env: pathsCtxTEveryOverride, mode: pathsCtxTLive,
			reach: []string{pathsCtxTEnvLookup("HOME"), pathsCtxTEnvLookup("MODEL_GATEWAY_STATE_DIR"), pathsCtxTCwdLookup},
		},
		"error: windows, no variables, cancelled after the copy was made": {
			platform: "windows", mode: pathsCtxTCancelledAfterCopy, ended: context.Canceled,
		},
		"success: windows, no variables, live control": {
			platform: "windows", mode: pathsCtxTLive,
			reach: []string{pathsCtxTEnvLookup("USERPROFILE"), pathsCtxTHomeLookup, pathsCtxTCwdLookup},
		},
		"error: darwin, no variables, deadline already passed before the copy was made": {
			platform: "darwin", mode: pathsCtxTDeadlinePassed, ended: context.DeadlineExceeded,
		},
		"success: darwin, no variables, deadline far in the future, live control": {
			platform: "darwin", mode: pathsCtxTDeadlineLaterControl,
			reach: []string{pathsCtxTEnvLookup("HOME"), pathsCtxTHomeLookup, pathsCtxTCwdLookup},
		},
	}
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			var reached []string
			for method, read := range pathsCtxTMethods {
				var (
					ctx    context.Context
					cancel context.CancelFunc
				)
				switch tt.mode {
				case pathsCtxTDeadlinePassed:
					ctx, cancel = context.WithDeadline(t.Context(), time.Unix(0, 0))
				case pathsCtxTDeadlineLaterControl:
					ctx, cancel = context.WithDeadline(t.Context(), time.Date(2999, time.January, 1, 0, 0, 0, 0, time.UTC))
				default:
					ctx, cancel = context.WithCancel(t.Context())
				}
				f := pathsCtxTNewFixture(ctx, tt.env)
				got, err := pathsCtxTObserve(f, func() Resolver {
					c := f.resolver(tt.platform).WithContext(ctx)
					if tt.mode == pathsCtxTCancelledAfterCopy {
						cancel()
					}
					return c
				}, read)
				cancel()
				if tt.ended == nil {
					want, _ := pathsCtxTOfResolver(t, tt.platform, tt.env, nil, read)
					if diff := gocmp.Diff(want, got); diff != "" {
						t.Errorf("%s: the copy with a live context resolves differently from r (-r +copy):\n%s", method, diff)
					}
					reached = append(reached, pathsCtxTLookups(want.Calls)...)
					continue
				}
				// The ended copy reads an empty environment, and its home and working directory lookups fail with the context's error.
				fail := func() (string, error) { return "", tt.ended }
				reference := New(nil, fail, fail)
				reference.platform = tt.platform
				wantPaths, wantErr := read(reference)
				if got.Panic != "" {
					t.Errorf("%s: panicked: %s", method, got.Panic)
					continue
				}
				if len(got.Calls) != 0 {
					t.Errorf("%s: lookups entered after the context ended: %+v", method, got.Calls)
				}
				if diff := gocmp.Diff(wantPaths, got.Paths); diff != "" {
					t.Errorf("%s: paths (-want +got):\n%s", method, diff)
				}
				switch {
				case wantErr == nil && err != nil:
					t.Errorf("%s: error %v; want none, the method needs neither the home nor the working directory", method, err)
				case wantErr != nil && !errors.Is(err, tt.ended):
					t.Errorf("%s: error %v; want an error matching %v", method, err, tt.ended)
				}
			}
			for _, lookup := range tt.reach {
				if !slices.Contains(reached, lookup) {
					t.Errorf("the live control never entered the %s lookup, so the ended rows prove nothing about it", lookup)
				}
			}
		})
	}
}

// pathsCtxTEndingRow is one row in which a lookup of the copy ends the context, or its control in which the context stays live.
type pathsCtxTEndingRow struct {
	platform string
	env      map[string]string
	read     pathsCtxTRead
	endAt    string
	live     bool
	// calls, paths and ended are the refusing row's expectation: the exact lookups entered, the result, and the error it matches.
	calls []pathsCtxTCall
	paths []string
	ended error
	// reach lists lookups the control must enter; built is text the live result contains and the ended result must not.
	reach []string
	built string
}

func pathsCtxTRunEnding(t *testing.T, tests map[string]pathsCtxTEndingRow) {
	t.Helper()
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := pathsCtxTNewFixture(ctx, tt.env)
			f.endAt = tt.endAt
			if !tt.live {
				f.end = cancel
			}
			got, err := pathsCtxTObserve(f, func() Resolver { return f.resolver(tt.platform).WithContext(ctx) }, tt.read)
			if tt.live {
				want, _ := pathsCtxTOfResolver(t, tt.platform, tt.env, nil, tt.read)
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("the copy with a live context resolves differently from r (-r +copy):\n%s", diff)
				}
				entered := pathsCtxTLookups(want.Calls)
				for _, lookup := range append([]string{tt.endAt}, tt.reach...) {
					if !slices.Contains(entered, lookup) {
						t.Errorf("r never entered the %s lookup %v, so the refusing row proves nothing about it", lookup, entered)
					}
				}
				if tt.built != "" && !strings.Contains(strings.Join(want.Paths, "\n"), tt.built) {
					t.Errorf("r's result %q is not built from %q, so the refusing row proves nothing about discarding it", want.Paths, tt.built)
				}
				return
			}
			if got.Panic != "" {
				t.Fatalf("panicked: %s", got.Panic)
			}
			if ctx.Err() == nil {
				t.Fatalf("the %s lookup was never entered, so the context never ended; lookups: %+v", tt.endAt, got.Calls)
			}
			if diff := gocmp.Diff(tt.calls, got.Calls); diff != "" {
				t.Errorf("lookups entered (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(tt.paths, got.Paths); diff != "" {
				t.Errorf("paths (-want +got):\n%s", diff)
			}
			if tt.ended == nil && err != nil {
				t.Errorf("error %v; want none", err)
			}
			if tt.ended != nil && !errors.Is(err, tt.ended) {
				t.Errorf("error %v; want an error matching %v", err, tt.ended)
			}
			if tt.built != "" && strings.Contains(strings.Join(got.Paths, "\n"), tt.built) {
				t.Errorf("paths %q are built from %q, which a lookup returned after the context ended", got.Paths, tt.built)
			}
		})
	}
}

// An environment lookup that ends the context and finds no value: the next lookups must not start.
// A check around the whole method cannot stop them, because the method has already begun.
func TestWithContextEnvironmentLookupEndsContext(t *testing.T) {
	stateVar, homeVar := pathsCtxTEnvLookup("MODEL_GATEWAY_STATE_DIR"), pathsCtxTEnvLookup("HOME")
	pathsCtxTRunEnding(t, map[string]pathsCtxTEndingRow{
		"error: state directory, the state variable lookup ends the context": {
			platform: "linux", read: pathsCtxTOne(Resolver.StateDir), endAt: stateVar,
			calls: []pathsCtxTCall{{Lookup: stateVar}}, paths: []string{""}, ended: context.Canceled,
		},
		"success: state directory, control with a live context": {
			platform: "linux", read: pathsCtxTOne(Resolver.StateDir), endAt: stateVar, live: true,
			reach: []string{homeVar, pathsCtxTHomeLookup},
		},
		"error: user settings path, the HOME lookup ends the context": {
			platform: "linux", read: pathsCtxTOne(Resolver.UserSettingsPath), endAt: homeVar,
			calls: []pathsCtxTCall{{Lookup: homeVar}}, paths: []string{""}, ended: context.Canceled,
		},
		"success: user settings path, control with a live context": {
			platform: "linux", read: pathsCtxTOne(Resolver.UserSettingsPath), endAt: homeVar, live: true,
			reach: []string{pathsCtxTHomeLookup},
		},
		"error: gateway home, the HOME lookup ends the context": {
			platform: "linux", read: pathsCtxTOne(Resolver.GatewayHome), endAt: homeVar,
			calls: []pathsCtxTCall{{Lookup: homeVar}}, paths: []string{""}, ended: context.Canceled,
		},
		"success: gateway home, control with a live context": {
			platform: "linux", read: pathsCtxTOne(Resolver.GatewayHome), endAt: homeVar, live: true,
			reach: []string{pathsCtxTHomeLookup},
		},
	})
}

// An environment lookup that ends the context but found an override: the override is discarded.
func TestWithContextDiscardsEnvironmentValueAfterEnd(t *testing.T) {
	stateVar, configVar, hostsVar := pathsCtxTEnvLookup("MODEL_GATEWAY_STATE_DIR"), pathsCtxTEnvLookup("CLAUDE_CONFIG_DIR"), pathsCtxTEnvLookup("CODEX_GATEWAY_HOSTS_FILE")
	stateEnv := map[string]string{"MODEL_GATEWAY_STATE_DIR": pathsCtxTOverride}
	configEnv := map[string]string{"CLAUDE_CONFIG_DIR": pathsCtxTOverride}
	hostsEnv := map[string]string{"CODEX_GATEWAY_HOSTS_FILE": pathsCtxTOverride}
	pathsCtxTRunEnding(t, map[string]pathsCtxTEndingRow{
		"error: state directory, the override is read as the context ends": {
			platform: "linux", env: stateEnv, read: pathsCtxTOne(Resolver.StateDir), endAt: stateVar,
			calls: []pathsCtxTCall{{Lookup: stateVar}}, paths: []string{""}, ended: context.Canceled, built: pathsCtxTOverride,
		},
		"success: state directory override, control with a live context": {
			platform: "linux", env: stateEnv, read: pathsCtxTOne(Resolver.StateDir), endAt: stateVar, live: true, built: pathsCtxTOverride,
		},
		"error: global config path, the override is read as the context ends": {
			platform: "linux", env: configEnv, read: pathsCtxTOne(Resolver.GlobalConfigPath), endAt: configVar,
			calls: []pathsCtxTCall{{Lookup: configVar}}, paths: []string{""}, ended: context.Canceled, built: pathsCtxTOverride,
		},
		"success: global config path override, control with a live context": {
			platform: "linux", env: configEnv, read: pathsCtxTOne(Resolver.GlobalConfigPath), endAt: configVar, live: true, built: pathsCtxTOverride,
		},
		"success: hosts file falls back when its override is read as the context ends": {
			platform: "linux", env: hostsEnv, read: pathsCtxTMethods["HostsFile"], endAt: hostsVar,
			calls: []pathsCtxTCall{{Lookup: hostsVar}}, paths: []string{"/etc/hosts"}, built: pathsCtxTOverride,
		},
		"success: hosts file override, control with a live context": {
			platform: "linux", env: hostsEnv, read: pathsCtxTMethods["HostsFile"], endAt: hostsVar, live: true, built: pathsCtxTOverride,
		},
	})
}

// A home lookup that ends the context but returned a usable home: the home is discarded.
func TestWithContextDiscardsHomeAfterEnd(t *testing.T) {
	homeVar, profileVar := pathsCtxTEnvLookup("HOME"), pathsCtxTEnvLookup("USERPROFILE")
	pathsCtxTRunEnding(t, map[string]pathsCtxTEndingRow{
		"error: home directory, the home lookup ends the context": {
			platform: "linux", read: pathsCtxTOne(Resolver.HomeDir), endAt: pathsCtxTHomeLookup,
			calls: []pathsCtxTCall{{Lookup: homeVar}, {Lookup: pathsCtxTHomeLookup}}, paths: []string{""}, ended: context.Canceled, built: pathsCtxTHome,
		},
		"success: home directory, control with a live context": {
			platform: "linux", read: pathsCtxTOne(Resolver.HomeDir), endAt: pathsCtxTHomeLookup, live: true, built: pathsCtxTHome,
		},
		"error: gateway home, the home lookup ends the context": {
			platform: "linux", read: pathsCtxTOne(Resolver.GatewayHome), endAt: pathsCtxTHomeLookup,
			calls: []pathsCtxTCall{{Lookup: homeVar}, {Lookup: pathsCtxTHomeLookup}}, paths: []string{""}, ended: context.Canceled, built: pathsCtxTHome,
		},
		"success: gateway home, control with a live context": {
			platform: "linux", read: pathsCtxTOne(Resolver.GatewayHome), endAt: pathsCtxTHomeLookup, live: true, built: pathsCtxTHome,
		},
		"error: windows home directory, the home lookup ends the context": {
			platform: "windows", read: pathsCtxTOne(Resolver.HomeDir), endAt: pathsCtxTHomeLookup,
			calls: []pathsCtxTCall{{Lookup: profileVar}, {Lookup: pathsCtxTHomeLookup}}, paths: []string{""}, ended: context.Canceled, built: pathsCtxTHome,
		},
		"success: windows home directory, control with a live context": {
			platform: "windows", read: pathsCtxTOne(Resolver.HomeDir), endAt: pathsCtxTHomeLookup, live: true, built: pathsCtxTHome,
		},
	})
}

// The plugin root resolves a relative fallback against the working directory; the context ended before the call is
// decided for it in the before-the-call test, and the two ways a lookup can end the context are decided here.
func TestWithContextWorkingDirectoryEndsWithContext(t *testing.T) {
	rootVar := pathsCtxTEnvLookup("CLAUDE_PLUGIN_ROOT")
	pluginRoot := pathsCtxTMethods["PluginRoot"]
	pathsCtxTRunEnding(t, map[string]pathsCtxTEndingRow{
		"error: plugin root, the plugin root variable lookup ends the context": {
			platform: "linux", read: pluginRoot, endAt: rootVar,
			calls: []pathsCtxTCall{{Lookup: rootVar}}, paths: []string{""}, ended: context.Canceled,
		},
		"success: plugin root variable, control with a live context": {
			platform: "linux", read: pluginRoot, endAt: rootVar, live: true, reach: []string{pathsCtxTCwdLookup},
		},
		"error: plugin root, the working directory lookup ends the context": {
			platform: "linux", read: pluginRoot, endAt: pathsCtxTCwdLookup,
			calls: []pathsCtxTCall{{Lookup: rootVar}, {Lookup: pathsCtxTCwdLookup}}, paths: []string{""}, ended: context.Canceled, built: pathsCtxTWorkDir,
		},
		"success: plugin root working directory, control with a live context": {
			platform: "linux", read: pluginRoot, endAt: pathsCtxTCwdLookup, live: true, built: pathsCtxTWorkDir,
		},
	})
}

func TestWithContextKeepsNilLookups(t *testing.T) {
	tests := map[string]struct {
		nilEnv, nilHome, nilCwd bool
		read                    pathsCtxTRead
	}{
		"error: home directory without a home lookup":           {nilHome: true, read: pathsCtxTMethods["HomeDir"]},
		"error: state directory without a home lookup":          {nilHome: true, read: pathsCtxTMethods["StateDir"]},
		"error: plugin root without a working directory lookup": {nilCwd: true, read: pathsCtxTMethods["PluginRoot"]},
		"success: home directory without an environment lookup": {nilEnv: true, read: pathsCtxTMethods["HomeDir"]},
		"success: plugin root without an environment lookup":    {nilEnv: true, read: pathsCtxTMethods["PluginRoot"]},
		"success: temp directory without an environment lookup": {nilEnv: true, read: pathsCtxTMethods["TempDir"]},
	}
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			build := func(f *pathsCtxTFixture) Resolver {
				r := f.resolver("linux")
				if tt.nilEnv {
					r.env = nil
				}
				if tt.nilHome {
					r.home = nil
				}
				if tt.nilCwd {
					r.cwd = nil
				}
				return r
			}
			fr := pathsCtxTNewFixture(t.Context(), nil)
			want, _ := pathsCtxTObserve(fr, func() Resolver { return build(fr) }, tt.read)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := pathsCtxTNewFixture(ctx, nil)
			got, _ := pathsCtxTObserve(f, func() Resolver { return build(f).WithContext(ctx) }, tt.read)
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("the copy of a resolver with a nil lookup resolves differently from r (-r +copy):\n%s", diff)
			}
		})
	}
}

// An ended copy keeps a nil home lookup nil, so it fails with the resolver's ordinary missing-home error and not with the
// context's error. The text is written out, so that a wrapper which imitates it with a live context is still caught.
func TestWithContextKeepsNilHomeLookupAfterEnd(t *testing.T) {
	const missingHome = "resolve home directory: no home lookup"
	tests := map[string]struct {
		read  pathsCtxTRead
		ended bool
	}{
		"error: home directory, ended copy without a home lookup":    {read: pathsCtxTMethods["HomeDir"], ended: true},
		"error: home directory, live control without a home lookup":  {read: pathsCtxTMethods["HomeDir"]},
		"error: state directory, ended copy without a home lookup":   {read: pathsCtxTMethods["StateDir"], ended: true},
		"error: state directory, live control without a home lookup": {read: pathsCtxTMethods["StateDir"]},
	}
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := pathsCtxTNewFixture(ctx, nil)
			got, err := pathsCtxTObserve(f, func() Resolver {
				r := f.resolver("linux")
				r.home = nil
				c := r.WithContext(ctx)
				if tt.ended {
					cancel()
				}
				return c
			}, tt.read)
			if got.Panic != "" {
				t.Fatalf("panicked: %s", got.Panic)
			}
			if tt.ended && len(got.Calls) != 0 {
				t.Errorf("lookups entered after the context ended: %+v", got.Calls)
			}
			if got.Error != missingHome {
				t.Errorf("error %q; want %q", got.Error, missingHome)
			}
			if errors.Is(err, context.Canceled) {
				t.Errorf("error %v matches the context's error; a nil home lookup must stay nil", err)
			}
		})
	}
}

// A context cancelled with a distinct cause: the refused lookups report the context's error, never the cause.
func TestWithContextReportsErrNotCause(t *testing.T) {
	cause := errors.New("fixture cancellation cause")
	tests := map[string]struct {
		read pathsCtxTRead
		// endAt names the lookup that ends the context; when empty the context ends after the copy is made.
		endAt string
		live  bool
		reach string
	}{
		"error: home directory, cancelled with a cause after the copy was made": {read: pathsCtxTMethods["HomeDir"]},
		"success: home directory, control with a live context": {
			read: pathsCtxTMethods["HomeDir"], live: true, reach: pathsCtxTHomeLookup,
		},
		"error: plugin root, cancelled with a cause after the copy was made": {read: pathsCtxTMethods["PluginRoot"]},
		"success: plugin root, control with a live context": {
			read: pathsCtxTMethods["PluginRoot"], live: true, reach: pathsCtxTCwdLookup,
		},
		"error: home directory, the home lookup ends the context with a cause": {
			read: pathsCtxTMethods["HomeDir"], endAt: pathsCtxTHomeLookup,
		},
		"success: home directory, the home lookup leaves the context live, control": {
			read: pathsCtxTMethods["HomeDir"], endAt: pathsCtxTHomeLookup, live: true, reach: pathsCtxTHomeLookup,
		},
	}
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			end := func() { cancel(cause) }
			f := pathsCtxTNewFixture(ctx, nil)
			f.endAt = tt.endAt
			if !tt.live && tt.endAt != "" {
				f.end = end
			}
			got, err := pathsCtxTObserve(f, func() Resolver {
				c := f.resolver("linux").WithContext(ctx)
				if !tt.live && tt.endAt == "" {
					end()
				}
				return c
			}, tt.read)
			if tt.live {
				want, _ := pathsCtxTOfResolver(t, "linux", nil, nil, tt.read)
				if diff := gocmp.Diff(want, got); diff != "" {
					t.Errorf("the copy with a live context resolves differently from r (-r +copy):\n%s", diff)
				}
				if entered := pathsCtxTLookups(want.Calls); !slices.Contains(entered, tt.reach) {
					t.Errorf("r never entered the %s lookup %v, so the refusing row proves nothing about it", tt.reach, entered)
				}
				return
			}
			if got.Panic != "" {
				t.Fatalf("panicked: %s", got.Panic)
			}
			if !errors.Is(context.Cause(ctx), cause) {
				t.Fatalf("the context did not end with the fixture's cause: %v; lookups: %+v", context.Cause(ctx), got.Calls)
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("error %v; want an error matching %v", err, context.Canceled)
			}
			if errors.Is(err, cause) {
				t.Errorf("error %v carries the cancellation cause; want the context's error only", err)
			}
			if diff := gocmp.Diff([]string{""}, got.Paths); diff != "" {
				t.Errorf("paths (-want +got):\n%s", diff)
			}
		})
	}
}

// A home lookup that fails while it ends the context: the context's error is returned and the lookup's own failure is
// dropped. The control shows the same failing lookup, with the context live, wrapped as the resolver wraps it.
func TestWithContextHomeFailureAfterEnd(t *testing.T) {
	failure := errors.New("fixture home lookup failure")
	const wrapped = "resolve home directory: fixture home lookup failure"
	tests := map[string]struct {
		read pathsCtxTRead
		live bool
	}{
		"error: home directory, the failing home lookup ends the context": {read: pathsCtxTMethods["HomeDir"]},
		"error: home directory, the failing home lookup, live control":    {read: pathsCtxTMethods["HomeDir"], live: true},
		"error: gateway home, the failing home lookup ends the context":   {read: pathsCtxTMethods["GatewayHome"]},
		"error: gateway home, the failing home lookup, live control":      {read: pathsCtxTMethods["GatewayHome"], live: true},
	}
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := pathsCtxTNewFixture(ctx, nil)
			f.homeErr = failure
			f.endAt = pathsCtxTHomeLookup
			if !tt.live {
				f.end = cancel
			}
			got, err := pathsCtxTObserve(f, func() Resolver { return f.resolver("linux").WithContext(ctx) }, tt.read)
			if got.Panic != "" {
				t.Fatalf("panicked: %s", got.Panic)
			}
			if entered := pathsCtxTLookups(got.Calls); !slices.Contains(entered, pathsCtxTHomeLookup) {
				t.Fatalf("the home lookup was never entered: %v", entered)
			}
			if tt.live {
				if got.Error != wrapped || !errors.Is(err, failure) {
					t.Errorf("error %v; want %q wrapping the lookup's failure", err, wrapped)
				}
				return
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("error %v; want an error matching %v", err, context.Canceled)
			}
			if errors.Is(err, failure) {
				t.Errorf("error %v carries the lookup's failure, which it returned after the context ended", err)
			}
			if diff := gocmp.Diff([]string{""}, got.Paths); diff != "" {
				t.Errorf("paths (-want +got):\n%s", diff)
			}
		})
	}
}

func TestWithContextKeepsPlatform(t *testing.T) {
	env := map[string]string{"USERPROFILE": "/env/profile", "HOME": "/env/home", "APPDATA": "appdata", "XDG_CONFIG_HOME": "xdg"}
	read := func(r Resolver) ([]string, error) {
		home, err := r.HomeDir()
		if err != nil {
			return nil, err
		}
		proxy, err := r.ProxyConfigDir()
		return []string{home, proxy}, err
	}
	tests := map[string]struct {
		platform string
		want     []string
	}{
		"success: windows reads USERPROFILE and APPDATA": {platform: "windows", want: []string{"/env/profile", filepath.Join("appdata", "claude-code-proxy")}},
		"success: darwin reads HOME and ignores XDG":     {platform: "darwin", want: []string{"/env/home", filepath.Join("/env/home", ".config", "claude-code-proxy")}},
		"success: linux reads HOME and XDG":              {platform: "linux", want: []string{"/env/home", filepath.Join("xdg", "claude-code-proxy")}},
	}
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := pathsCtxTNewFixture(ctx, env)
			got, err := pathsCtxTObserve(f, func() Resolver { return f.resolver(tt.platform).WithContext(ctx) }, read)
			if err != nil || got.Panic != "" {
				t.Fatalf("error %v, panic %q", err, got.Panic)
			}
			if diff := gocmp.Diff(tt.want, got.Paths); diff != "" {
				t.Errorf("home and proxy directory through the copy (-want +got):\n%s", diff)
			}
		})
	}
}

// The expectations are written out rather than taken from a fresh resolver, so that a copy which changed shared
// state cannot change the expectation along with r.
func TestWithContextLeavesResolverUnchanged(t *testing.T) {
	env := map[string]string{"CODEX_GATEWAY_HOSTS_FILE": pathsCtxTOverride}
	tests := map[string]struct {
		read    pathsCtxTRead
		paths   []string
		lookups []string
	}{
		"success: home directory": {
			read: pathsCtxTMethods["HomeDir"], paths: []string{pathsCtxTHome},
			lookups: []string{pathsCtxTEnvLookup("HOME"), pathsCtxTHomeLookup},
		},
		"success: state directory": {
			read: pathsCtxTMethods["StateDir"], paths: []string{filepath.Join(pathsCtxTHome, ".claude", "claude-model-gateway")},
			lookups: []string{pathsCtxTEnvLookup("MODEL_GATEWAY_STATE_DIR"), pathsCtxTEnvLookup("HOME"), pathsCtxTHomeLookup},
		},
		"success: plugin root from the working directory": {
			read: pathsCtxTMethods["PluginRoot"], paths: []string{filepath.Join(pathsCtxTWorkDir, "plugin")},
			lookups: []string{pathsCtxTEnvLookup("CLAUDE_PLUGIN_ROOT"), pathsCtxTCwdLookup},
		},
		"success: hosts file override": {
			read: pathsCtxTMethods["HostsFile"], paths: []string{pathsCtxTOverride},
			lookups: []string{pathsCtxTEnvLookup("CODEX_GATEWAY_HOSTS_FILE")},
		},
	}
	for label, tt := range tests {
		t.Run(label, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := pathsCtxTNewFixture(ctx, env)
			r := f.resolver("linux")
			copied, _ := pathsCtxTObserve(f, func() Resolver {
				c := r.WithContext(ctx)
				cancel()
				return c
			}, tt.read)
			if copied.Panic != "" || len(copied.Calls) != 0 {
				t.Fatalf("the copy did not end with its context: %+v", copied)
			}
			f.observed, f.calls = t.Context(), nil
			got, _ := pathsCtxTObserve(f, func() Resolver { return r }, tt.read)
			want := pathsCtxTOutcome{Paths: tt.paths}
			for _, lookup := range tt.lookups {
				want.Calls = append(want.Calls, pathsCtxTCall{Lookup: lookup})
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("r after its copy's context ended (-want +got):\n%s", diff)
			}
		})
	}
}
