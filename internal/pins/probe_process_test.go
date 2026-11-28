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

//go:build process && (linux || darwin)

package pins_test

import (
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/pins"
)

// pinsTRow is one RefreshDetected case, run in its own row process. prior is the detection record
// before the call with STAMP standing for the epoch milliseconds of priorAge ago ("" means none);
// files are other state files. A zero timeout or TTL gives pinsTDefaultTimeout or one hour unless
// zeroTimeout or zeroTTL asks for the zero value itself. want is the record after the call with NOW
// standing for the written timestamp ("" means the prior record, or its absence, is unchanged);
// ownRecord leaves the record and the cache to check. wantStarted lists every admitted fixture
// invocation (nil leaves it unchecked); wantErr is "", "error" or "canceled"; wantMoves is how often
// the record arrives by rename (nil decides nothing); wantMarked names fixture markers that must or
// must not exist.
type pinsTRow struct {
	prior       string
	priorAge    time.Duration
	files       map[string]string
	steps       map[string][]pinsTStep
	force       bool
	timeout     time.Duration
	zeroTimeout bool
	ttl         time.Duration
	zeroTTL     bool
	environ     func(home string, env map[string]string)
	cancelAfter []string
	delayMS     int
	breakAfter  string
	release     string
	wantStarted []string
	want        string
	ownRecord   bool
	wantCache   pins.Cache
	wantErr     string
	wantMoves   *int
	wantMarked  map[string]bool
	check       func(t *testing.T, rr *pinsTRowRun, before time.Time)
}

const pinsTDefaultTimeout = 15 * time.Second

// pinsTCheckCache compares a returned cache with want.
func pinsTCheckCache(t *testing.T, want, got pins.Cache) {
	t.Helper()
	if diff := gocmp.Diff(pinsTCanonCache(want), pinsTCanonCache(got), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("returned cache (-want +got):\n%s", diff)
	}
}

// pinsTRun runs one row in its own row process and checks what it observed once the row process
// was reaped and every fixture had left.
func pinsTRun(t *testing.T, row pinsTRow) *pinsTRowRun {
	t.Helper()
	spec := pinsTLaunchSpec{
		prior: row.prior, priorAge: row.priorAge, files: row.files, steps: row.steps, force: row.force,
		timeout: row.timeout, ttl: row.ttl, environ: row.environ, cancelAfter: row.cancelAfter, delayMS: row.delayMS,
		breakAfter: row.breakAfter, release: row.release, watch: row.breakAfter == "" && row.wantMoves != nil,
	}
	if spec.timeout == 0 && !row.zeroTimeout {
		spec.timeout = pinsTDefaultTimeout
	}
	if spec.ttl == 0 && !row.zeroTTL {
		spec.ttl = time.Hour
	}
	before := time.Now()
	rr, watch := pinsTLaunch(t, spec)
	if !rr.ran {
		return rr
	}
	o := rr.outcome
	if o.Panic != "" {
		t.Errorf("RefreshDetected panicked: %s", o.Panic)
		return rr
	}
	if o.Note != "" {
		t.Error(o.Note)
	}
	switch o.Reap {
	case "reaped":
	case "undecided":
		t.Logf("whether the code under test reaped its children is not decided on this platform")
	default:
		t.Errorf("right after RefreshDetected returned: %s", o.Reap)
	}
	switch {
	case row.wantErr == "" && o.HasErr:
		t.Errorf("RefreshDetected error = %s, want none", o.Err)
	case row.wantErr == "error" && !o.HasErr:
		t.Errorf("RefreshDetected error = nil, want an error")
	case row.wantErr == "canceled" && !o.Canceled:
		t.Errorf("RefreshDetected error = %q, want the context's cancellation", o.Err)
	}
	if row.wantStarted != nil {
		if diff := gocmp.Diff(row.wantStarted, rr.started()); diff != "" {
			t.Errorf("admitted fixture invocations (-want +got):\n%s", diff)
		}
	}
	if !row.ownRecord && row.breakAfter == "" {
		got, exists := pinsTReadAt(t, rr.staging, pinsTDetectedFile)
		switch {
		case row.want != "":
			if diff := gocmp.Diff(row.want, pinsTNormalizeStamp(t, got, before)); diff != "" {
				t.Errorf("detection record after the call (-want +got):\n%s", diff)
			}
			if e, err := pinsTLstatAt(t, rr.staging, pinsTDetectedFile); err == nil && e.mode.Perm() != 0o600 {
				t.Errorf("detection record mode = %v, want 0600", e.mode.Perm())
			}
		case row.prior == "":
			if exists {
				t.Errorf("RefreshDetected wrote a record although no alias was detected:\n%s", got)
			}
		default:
			if diff := gocmp.Diff(rr.prior, got); diff != "" {
				t.Errorf("RefreshDetected rewrote the record although nothing may be published (-prior +got):\n%s", diff)
			}
		}
	}
	if !row.ownRecord {
		pinsTCheckCache(t, row.wantCache, o.cache())
	}
	if watch != nil {
		pinsTCheckMoves(t, watch, row.wantMoves)
	} else if row.breakAfter == "" {
		// A first publication ran without the watch; a staging subdirectory the writer created
		// itself is allowed when empty and private.
		pinsTCheckStagingDir(t, rr.staging)
	}
	if rec, ok := rr.records["version-1"]; !ok {
		t.Errorf("the version probe left no record")
	} else {
		if !slices.Equal(rec.Args, []string{"--version"}) {
			t.Errorf("version probe arguments = %q, want exactly --version", rec.Args)
		}
		if rec.Stdin != "" || !rec.StdinEOF {
			t.Errorf("version probe standard input = %q (end reached %v), want an immediate end of input", rec.Stdin, rec.StdinEOF)
		}
	}
	for name, rec := range rr.records {
		alias, _, _ := strings.Cut(name, "-")
		if !slices.Contains([]string{"opus", "sonnet", "fable"}, alias) {
			continue
		}
		if want := "/model " + alias + "\n"; rec.Stdin != want || !rec.StdinEOF {
			t.Errorf("%s standard input = %q (end reached %v), want %q followed by end of input", name, rec.Stdin, rec.StdinEOF, want)
		}
		if rec.BaseURL != "loopback" {
			t.Errorf("%s base URL verdict = %q, want loopback", name, rec.BaseURL)
		}
	}
	for name, want := range row.wantMarked {
		if got := rr.marked(name); got != want {
			t.Errorf("fixture marker %s present = %v, want %v", name, got, want)
		}
	}
	if row.check != nil {
		row.check(t, rr, before)
	}
	return rr
}

// pinsTAll is the steps of a CLI that reports pinsTVersion and detects claude-<alias>-6 for every
// alias.
func pinsTAll() map[string][]pinsTStep {
	return map[string][]pinsTStep{
		"version": {pinsTSays(pinsTVersion + "\n")},
		"opus":    {pinsTDetects("claude-opus-6")},
		"sonnet":  {pinsTDetects("claude-sonnet-6")},
		"fable":   {pinsTDetects("claude-fable-6")},
	}
}

// pinsTWith returns pinsTAll with the given steps replaced.
func pinsTWith(replace map[string][]pinsTStep) map[string][]pinsTStep {
	steps := pinsTAll()
	maps.Copy(steps, replace)
	return steps
}

// Saved records shared by the rows. In pinsTFreshAll every alias was detected for pinsTVersion; in
// pinsTFreshSonnet only sonnet was detected for another version; in pinsTFreshTwo opus and sonnet
// were.
const (
	pinsTFreshAll    = `{"cliVersion":"fixture 2.0","updatedAt":STAMP,"pins":{"opus":"claude-opus-5-6","sonnet":"claude-sonnet-5-6","fable":"claude-fable-5-2"},"detectedFor":{"opus":"fixture 2.0","sonnet":"fixture 2.0","fable":"fixture 2.0"}}`
	pinsTFreshSonnet = `{"cliVersion":"fixture 2.0","updatedAt":STAMP,"pins":{"opus":"claude-opus-5-6","sonnet":"claude-sonnet-5-6","fable":"claude-fable-5-2"},"detectedFor":{"opus":"fixture 2.0","sonnet":"fixture 1.0","fable":"fixture 2.0"}}`
	pinsTFreshTwo    = `{"cliVersion":"fixture 2.0","updatedAt":STAMP,"pins":{"opus":"claude-opus-5-6","sonnet":"claude-sonnet-5-6","fable":"claude-fable-5-2"},"detectedFor":{"opus":"fixture 1.0","sonnet":"fixture 1.0","fable":"fixture 2.0"}}`
)

// pinsTSaved is the normalized cache of a saved record with the shared pins and these detection
// versions.
func pinsTSaved(opus, sonnet, fable string) pins.Cache {
	return pins.Cache{
		CLIVersion:  pinsTVersion,
		Detected:    map[string]string{"opus": "claude-opus-5-6[1m]", "sonnet": "claude-sonnet-5-6[1m]", "fable": "claude-fable-5-2[1m]"},
		DetectedFor: map[string]string{"opus": opus, "sonnet": sonnet, "fable": fable},
	}
}

// The record every alias's -6 detection over pinsTFreshAll writes, and its cache.
const pinsTAllMoved = `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "opus": "claude-opus-6[1m]",
    "sonnet": "claude-sonnet-6[1m]",
    "fable": "claude-fable-6[1m]"
  },
  "detectedFor": {
    "opus": "fixture 2.0",
    "sonnet": "fixture 2.0",
    "fable": "fixture 2.0"
  },
  "retired": {
    "opus": [
      "claude-opus-5-6[1m]"
    ],
    "sonnet": [
      "claude-sonnet-5-6[1m]"
    ],
    "fable": [
      "claude-fable-5-2[1m]"
    ]
  },
  "catalogPins": {}
}
`

// pinsTDetectedCache is a cache whose three aliases were detected as -6 for version.
func pinsTDetectedCache(version string) pins.Cache {
	return pins.Cache{
		CLIVersion:  version,
		Detected:    map[string]string{"opus": "claude-opus-6[1m]", "sonnet": "claude-sonnet-6[1m]", "fable": "claude-fable-6[1m]"},
		DetectedFor: map[string]string{"opus": version, "sonnet": version, "fable": version},
	}
}

// pinsTAllStarted is every invocation of a run that probes each alias once.
var pinsTAllStarted = []string{"fable-1", "opus-1", "sonnet-1", "version-1"}

// TestProbeAliasIsolation decides what an alias probe is given: the fixture executable named by the
// options, the exact arguments and standard input, an environment built from the options alone with
// the credentials, base URLs and default models removed in any letter case, the four traffic
// controls forced on, a base URL that is a loopback endpoint by its syntax, and both proxy-bypass
// spellings extended with the loopback hosts. The fixture records variable values only for names it
// expects and connects to nothing.
func TestProbeAliasIsolation(t *testing.T) {
	excluded := []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL", "ANTHROPIC_DEFAULT_FABLE_MODEL", "ANTHROPIC_DEFAULT_OPUS_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL", "CLAUDE_CODE_OAUTH_TOKEN"}
	controls := []string{"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "DISABLE_AUTOUPDATER", "DISABLE_TELEMETRY", "DISABLE_ERROR_REPORTING"}
	tests := map[string]struct {
		environ   func(home string, env map[string]string)
		wantProxy string
	}{
		// Wrong: matches the excluded names only in upper case, keeps a credential, keeps the
		// inherited base URL, leaves a control at its inherited value, drops a bypass entry, or
		// drops a variable the options gave.
		"success: credentials, base URLs and default models are removed in any letter case": {
			environ: func(home string, env map[string]string) {
				maps.Copy(env, map[string]string{
					"PINST_KEEP": "kept value", "ANTHROPIC_MODEL": "claude-kept",
					"ANTHROPIC_API_KEY_HELPER": filepath.Join(home, "bin", "api-key-helper"), "ANTHROPIC_API_KEY": "fixture-key",
					"anthropic_auth_token": "fixture-token", "Anthropic_Base_Url": "http://192.0.2.1:9",
					"ANTHROPIC_BASE_URL": "http://192.0.2.2:9", "ANTHROPIC_DEFAULT_OPUS_MODEL": "claude-opus-1",
					"anthropic_default_sonnet_model": "claude-sonnet-1", "ANTHROPIC_DEFAULT_FABLE_MODEL": "claude-fable-1",
					"Claude_Code_OAuth_Token": "fixture-oauth", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "0",
					"DISABLE_AUTOUPDATER": "0", "DISABLE_TELEMETRY": "false", "NO_PROXY": "corp.example", "no_proxy": "lower.example",
				})
			},
			wantProxy: "corp.example,lower.example,127.0.0.1,localhost",
		},
		// Wrong: leaves a bypass variable unset, or adds an empty entry, when there was none.
		"success: without a previous bypass both spellings name only the loopback hosts": {
			environ: func(_ string, env map[string]string) {
				delete(env, "NO_PROXY")
				delete(env, "no_proxy")
			},
			wantProxy: "127.0.0.1,localhost",
		},
		// Wrong: keeps an empty previous bypass as an empty entry.
		"success: an empty previous bypass contributes no entry": {
			environ:   func(_ string, env map[string]string) { env["NO_PROXY"], env["no_proxy"] = "", "inner.example" },
			wantProxy: "inner.example,127.0.0.1,localhost",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			pinsTRun(t, pinsTRow{
				steps:       pinsTAll(),
				environ:     tt.environ,
				wantStarted: pinsTAllStarted,
				want:        strings.ReplaceAll(pinsTFirstDetected, "VERSION", pinsTVersion),
				wantCache:   pinsTDetectedCache(pinsTVersion),
				check: func(t *testing.T, rr *pinsTRowRun, _ time.Time) {
					for _, alias := range []string{"opus", "sonnet", "fable"} {
						rec, ok := rr.records[alias+"-1"]
						if !ok {
							t.Errorf("the %s probe left no record", alias)
							continue
						}
						wantArgs := []string{"--bare", "--no-session-persistence", "--model", alias, "-p", "--output-format", "stream-json", "--verbose"}
						if diff := gocmp.Diff(wantArgs, rec.Args); diff != "" {
							t.Errorf("%s probe arguments (-want +got):\n%s", alias, diff)
						}
						for _, envName := range rec.EnvNames {
							if slices.Contains(excluded, strings.ToUpper(envName)) && envName != "ANTHROPIC_BASE_URL" {
								t.Errorf("%s probe environment keeps %s", alias, envName)
							}
							_, given := rr.environ[envName]
							added := slices.Contains(controls, envName) || slices.Contains([]string{"ANTHROPIC_BASE_URL", "NO_PROXY", "no_proxy", "PWD", "OLDPWD", "SHLVL", "_"}, envName)
							if !given && !added {
								t.Errorf("%s probe environment has %s, which the options did not give", alias, envName)
							}
						}
						for envName := range rr.environ {
							if !slices.Contains(excluded, strings.ToUpper(envName)) && !slices.Contains(rec.EnvNames, envName) {
								t.Errorf("%s probe environment lacks %s, which the options gave", alias, envName)
							}
						}
						for _, c := range controls {
							if v, ok := rec.EnvValues[c]; v != "1" {
								t.Errorf("%s probe %s = %q (set %v), want 1", alias, c, v, ok)
							}
						}
						for _, p := range []string{"NO_PROXY", "no_proxy"} {
							if v := rec.EnvValues[p]; v != tt.wantProxy {
								t.Errorf("%s probe %s = %q, want %q", alias, p, v, tt.wantProxy)
							}
						}
						for _, k := range []string{"HOME", "PATH", "TMPDIR", "PINST_KEEP", "ANTHROPIC_MODEL", "ANTHROPIC_API_KEY_HELPER"} {
							if given, ok := rr.environ[k]; ok && rec.EnvValues[k] != given {
								t.Errorf("%s probe %s = %q, want the given %q", alias, k, rec.EnvValues[k], given)
							}
						}
					}
				},
			})
		})
	}
}

// TestProbeRefreshSelection decides which aliases a refresh probes and what it keeps: a fresh record
// probes only aliases detected for another CLI version, an unknown version probes none, an expired
// record or force probes all, a zero TTL is the 24-hour default; the version is the trimmed output of
// --version on both streams with no standard input; failed aliases are retried once, together, at
// twice the timeout; successes are published by one rename after the retries and failures keep their
// saved values.
func TestProbeRefreshSelection(t *testing.T) {
	tests := map[string]pinsTRow{
		// Wrong: writes no retired object, or not the fields in order.
		"success: without a saved record every alias is probed and recorded for the CLI version": {
			steps:       pinsTAll(),
			wantStarted: pinsTAllStarted,
			want:        strings.ReplaceAll(pinsTFirstDetected, "VERSION", pinsTVersion),
			wantCache:   pinsTDetectedCache(pinsTVersion),
		},
		// Wrong: probes an alias whose fresh detection matches the CLI version.
		"success: a fresh record for the same CLI version probes nothing": {
			prior: pinsTFreshAll, priorAge: time.Minute,
			steps:       pinsTAll(),
			wantStarted: []string{"version-1"},
			wantCache:   pinsTSaved(pinsTVersion, pinsTVersion, pinsTVersion),
			wantMoves:   new(0),
		},
		// Wrong: probes every alias of a fresh record, or discards the siblings it did not probe.
		"success: a fresh record probes only the aliases detected for another CLI version": {
			prior: pinsTFreshSonnet, priorAge: time.Minute,
			steps:       pinsTAll(),
			wantStarted: []string{"sonnet-1", "version-1"},
			want:        pinsTSonnetMoved,
			wantCache:   pinsTSonnetMovedCache(),
			wantMoves:   new(1),
		},
		// Wrong: treats an unknown CLI version as differing from every saved one.
		"success: a fresh record and a CLI version that cannot be read probe nothing": {
			prior: pinsTFreshSonnet, priorAge: time.Minute,
			steps:       pinsTWith(map[string][]pinsTStep{"version": {{Chunks: []pinsTChunk{{Text: pinsTVersion + "\n"}}, Exit: 1}}}),
			wantStarted: []string{"version-1"},
			wantCache:   pinsTSaved(pinsTVersion, "fixture 1.0", pinsTVersion),
			wantMoves:   new(0),
		},
		// Wrong: conflates an expired record with a changed CLI, so a matching version probes nothing.
		"success: an expired record probes every alias for the same CLI version": {
			prior: pinsTFreshAll, priorAge: 2 * time.Hour,
			steps:       pinsTAll(),
			wantStarted: pinsTAllStarted,
			want:        pinsTAllMoved,
			wantCache:   pinsTAllMovedCache(),
			wantMoves:   new(1),
		},
		// Wrong: ignores force for a fresh record.
		"success: force probes every alias of a fresh record": {
			prior: pinsTFreshAll, priorAge: time.Minute,
			steps:       pinsTAll(),
			force:       true,
			wantStarted: pinsTAllStarted,
			want:        pinsTAllMoved,
			wantCache:   pinsTAllMovedCache(),
			wantMoves:   new(1),
		},
		// Wrong: treats a zero TTL as already expired. Saved an hour ago, the record is 23 hours
		// inside the 24-hour default.
		"success: a zero TTL is the 24-hour default, so a record saved an hour ago is fresh": {
			prior: pinsTFreshAll, priorAge: time.Hour, zeroTTL: true,
			steps:       pinsTAll(),
			wantStarted: []string{"version-1"},
			wantCache:   pinsTSaved(pinsTVersion, pinsTVersion, pinsTVersion),
			wantMoves:   new(0),
		},
		// Wrong: treats a zero TTL as never expiring. Saved two days ago, the record is a day past
		// the 24-hour default.
		"success: a zero TTL is the 24-hour default, so a record saved two days ago has expired": {
			prior: pinsTFreshAll, priorAge: 48 * time.Hour, zeroTTL: true,
			steps:       pinsTAll(),
			wantStarted: pinsTAllStarted,
			want:        pinsTAllMoved,
			wantCache:   pinsTAllMovedCache(),
			wantMoves:   new(1),
		},
		// Wrong: saves an alias whose probe printed a detection but exited nonzero, writes nothing
		// because one alias failed, or publishes more than once.
		"success: a successful alias is saved once while an alias that failed twice keeps its saved value": {
			prior: pinsTFreshTwo, priorAge: time.Minute,
			steps:       pinsTWith(map[string][]pinsTStep{"sonnet": {pinsTFails("claude-sonnet-6")}}),
			wantStarted: []string{"opus-1", "sonnet-1", "sonnet-2", "version-1"},
			want: `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "opus": "claude-opus-6[1m]",
    "sonnet": "claude-sonnet-5-6[1m]",
    "fable": "claude-fable-5-2[1m]"
  },
  "detectedFor": {
    "opus": "fixture 2.0",
    "sonnet": "fixture 1.0",
    "fable": "fixture 2.0"
  },
  "retired": {
    "opus": [
      "claude-opus-5-6[1m]"
    ],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {}
}
`,
			wantCache: pins.Cache{
				CLIVersion:  pinsTVersion,
				Detected:    map[string]string{"opus": "claude-opus-6[1m]", "sonnet": "claude-sonnet-5-6[1m]", "fable": "claude-fable-5-2[1m]"},
				DetectedFor: map[string]string{"opus": pinsTVersion, "sonnet": "fixture 1.0", "fable": pinsTVersion},
				Retired:     map[string][]string{"opus": {"claude-opus-5-6[1m]"}},
			},
			wantMoves: new(1),
		},
		// Wrong: publishes the first round's successes before the retry round, and again after it.
		"success: successes are published once, after the retry round": {
			prior: pinsTFreshTwo, priorAge: time.Minute,
			steps: pinsTWith(map[string][]pinsTStep{"sonnet": {
				{Exit: 1},
				{ReadState: true, Chunks: []pinsTChunk{{Text: pinsTInit("claude-sonnet-6")}}},
			}}),
			wantStarted: []string{"opus-1", "sonnet-1", "sonnet-2", "version-1"},
			want:        pinsTTwoMoved,
			wantCache:   pinsTTwoMovedCache(),
			wantMoves:   new(1),
			check: func(t *testing.T, rr *pinsTRowRun, _ time.Time) {
				rec := rr.records["sonnet-2"]
				if !rec.StateSeen || rec.State != rr.prior {
					t.Errorf("during the retry the record was %q (present %v), want the prior record %q", rec.State, rec.StateSeen, rr.prior)
				}
			},
		},
		// Wrong: retries with the first round's timeout. The retry's fixture answers 12 s after its
		// first statement: 4 s past the 8 s timeout itself, and 4 s inside twice the timeout, so a
		// stall under three seconds, startup included, cannot fail a correct retry.
		"success: a retry runs with twice the probe timeout": {
			prior: pinsTFreshSonnet, priorAge: time.Minute,
			timeout: 8 * time.Second,
			steps: pinsTWith(map[string][]pinsTStep{"sonnet": {
				{Exit: 1},
				{Hold: true, HoldMS: 12000, HoldText: pinsTInit("claude-sonnet-6")},
			}}),
			wantStarted: []string{"sonnet-1", "sonnet-2", "version-1"},
			want:        pinsTSonnetMoved,
			wantCache:   pinsTSonnetMovedCache(),
			wantMoves:   new(1),
		},
		// Wrong: retries the failed aliases one after another. Each retry succeeds only when the
		// other retry has started within five seconds, which is less than the retry timeout.
		"success: failed aliases are retried together": {
			prior: pinsTFreshTwo, priorAge: time.Minute,
			timeout: 4 * time.Second,
			steps: pinsTWith(map[string][]pinsTStep{
				"opus":   {{Exit: 1}, {Peer: "sonnet", PeerWaitMS: 5000, Chunks: []pinsTChunk{{Text: pinsTInit("claude-opus-6")}}}},
				"sonnet": {{Exit: 1}, {Peer: "opus", PeerWaitMS: 5000, Chunks: []pinsTChunk{{Text: pinsTInit("claude-sonnet-6")}}}},
			}),
			wantStarted: []string{"opus-1", "opus-2", "sonnet-1", "sonnet-2", "version-1"},
			want:        pinsTTwoMoved,
			wantCache:   pinsTTwoMovedCache(),
			wantMoves:   new(1),
		},
		// Wrong: waits for the version probe without a timeout; its late output names a new version,
		// which would make every alias stale. Its natural end, 10 s after its first statement, lies
		// 7 s past the 3 s deadline and well inside the row process's life.
		"success: a version probe that outlives the timeout counts as an unknown version": {
			prior: pinsTFreshAll, priorAge: time.Minute,
			timeout:     3 * time.Second,
			steps:       pinsTWith(map[string][]pinsTStep{"version": {{Hold: true, HoldMS: 10000, IgnoreTerm: true, HoldText: "fixture 3.0\n"}}}),
			wantStarted: []string{"version-1"},
			wantCache:   pinsTSaved(pinsTVersion, pinsTVersion, pinsTVersion),
			wantMoves:   new(0),
			wantMarked:  map[string]bool{"version-1.ready": true, "version-1.natural": false},
		},
		// Wrong: limits the version probe to a fixed 5 s instead of the given timeout. The version
		// arrives 8 s after the fixture's first statement: 3 s past a 5 s limit and at least 3 s inside
		// the 12 s timeout when startup takes under a second.
		"success: the version probe runs with the given timeout": {
			timeout:     12 * time.Second,
			steps:       pinsTWith(map[string][]pinsTStep{"version": {{Hold: true, HoldMS: 8000, HoldText: "fixture 7.0\n"}}}),
			wantStarted: pinsTAllStarted,
			want:        strings.ReplaceAll(pinsTFirstDetected, "VERSION", "fixture 7.0"),
			wantCache:   pinsTDetectedCache("fixture 7.0"),
			wantMarked:  map[string]bool{"version-1.natural": true},
		},
		// Wrong: reads standard output only, or does not trim the version.
		"success: a version printed on standard error alone is trimmed": {
			steps:       pinsTWith(map[string][]pinsTStep{"version": {{Chunks: []pinsTChunk{{Text: "  fixture 4.0 \n", Stderr: true}}}}}),
			wantStarted: pinsTAllStarted,
			want:        strings.ReplaceAll(pinsTFirstDetected, "VERSION", "fixture 4.0"),
			wantCache:   pinsTDetectedCache("fixture 4.0"),
		},
		// Wrong: reads one stream only. The two halves arrive on separate streams half a second
		// apart, with no line end, so either order of arrival trims to a single-line version; both
		// orders are accepted.
		"success: a version split across both streams is read whole": {
			steps:       pinsTWith(map[string][]pinsTStep{"version": {{Chunks: []pinsTChunk{{Text: "fixture"}, {PauseMS: 500, Stderr: true, Text: " 5.0"}}}}}),
			wantStarted: pinsTAllStarted,
			ownRecord:   true,
			check: func(t *testing.T, rr *pinsTRowRun, before time.Time) {
				got, _ := pinsTReadAt(t, rr.staging, pinsTDetectedFile)
				got = pinsTNormalizeStamp(t, got, before)
				for _, version := range []string{"fixture 5.0", "5.0fixture"} {
					if got == strings.ReplaceAll(pinsTFirstDetected, "VERSION", version) {
						pinsTCheckCache(t, pinsTDetectedCache(version), rr.outcome.cache())
						return
					}
				}
				t.Errorf("detection record names neither order of the split version:\n%s", got)
			},
		},
	}
	for name, row := range tests {
		t.Run(name, func(t *testing.T) { pinsTRun(t, row) })
	}
}

// The record and cache after sonnet alone moves to claude-sonnet-6 over pinsTFreshSonnet.
const pinsTSonnetMoved = `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "opus": "claude-opus-5-6[1m]",
    "sonnet": "claude-sonnet-6[1m]",
    "fable": "claude-fable-5-2[1m]"
  },
  "detectedFor": {
    "opus": "fixture 2.0",
    "sonnet": "fixture 2.0",
    "fable": "fixture 2.0"
  },
  "retired": {
    "opus": [],
    "sonnet": [
      "claude-sonnet-5-6[1m]"
    ],
    "fable": []
  },
  "catalogPins": {}
}
`

func pinsTSonnetMovedCache() pins.Cache {
	c := pinsTSaved(pinsTVersion, pinsTVersion, pinsTVersion)
	c.Detected["sonnet"] = "claude-sonnet-6[1m]"
	c.Retired = map[string][]string{"sonnet": {"claude-sonnet-5-6[1m]"}}
	return c
}

// The record and cache after opus and sonnet move to -6 over pinsTFreshTwo.
const pinsTTwoMoved = `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "opus": "claude-opus-6[1m]",
    "sonnet": "claude-sonnet-6[1m]",
    "fable": "claude-fable-5-2[1m]"
  },
  "detectedFor": {
    "opus": "fixture 2.0",
    "sonnet": "fixture 2.0",
    "fable": "fixture 2.0"
  },
  "retired": {
    "opus": [
      "claude-opus-5-6[1m]"
    ],
    "sonnet": [
      "claude-sonnet-5-6[1m]"
    ],
    "fable": []
  },
  "catalogPins": {}
}
`

func pinsTTwoMovedCache() pins.Cache {
	c := pinsTSaved(pinsTVersion, pinsTVersion, pinsTVersion)
	c.Detected["opus"], c.Detected["sonnet"] = "claude-opus-6[1m]", "claude-sonnet-6[1m]"
	c.Retired = map[string][]string{"opus": {"claude-opus-5-6[1m]"}, "sonnet": {"claude-sonnet-5-6[1m]"}}
	return c
}

func pinsTAllMovedCache() pins.Cache {
	c := pinsTDetectedCache(pinsTVersion)
	c.Retired = map[string][]string{"opus": {"claude-opus-5-6[1m]"}, "sonnet": {"claude-sonnet-5-6[1m]"}, "fable": {"claude-fable-5-2[1m]"}}
	return c
}

// TestProbeOutputAndCleanup decides how a probe's output is read: complete LF or CRLF lines from
// either stream count, the last valid init event wins and only after a clean exit, a pending line
// longer than 262144 UTF-16 code units ends the probe without a result while exactly 262144 does
// not, the probe deadline is the given timeout or the 5 s default for zero, and a probe past its
// deadline gives no result and ends. Only opus is probed: its saved detection is for another CLI
// version.
func TestProbeOutputAndCleanup(t *testing.T) {
	const prior = `{"cliVersion":"fixture 2.0","updatedAt":STAMP,"pins":{"opus":"claude-opus-5-6","sonnet":"claude-sonnet-5-6","fable":"claude-fable-5-2"},"detectedFor":{"opus":"fixture 1.0","sonnet":"fixture 2.0","fable":"fixture 2.0"}}`
	chunks := func(texts ...string) []pinsTStep {
		var cs []pinsTChunk
		for _, text := range texts {
			cs = append(cs, pinsTChunk{Text: text})
		}
		return []pinsTStep{{Chunks: cs}}
	}
	unterminated := strings.TrimSuffix(pinsTInit("claude-opus-7"), "\n")
	tests := map[string]struct {
		opus        []pinsTStep
		timeout     time.Duration
		zeroTimeout bool
		// wantOpus is the detected opus pin; "" means none, so the record is unchanged.
		wantOpus   string
		wantMarked map[string]bool
	}{
		// Wrong: keeps the first init event, or lets an event of another type or subtype, one that
		// names no opus model, or a line that is not JSON replace a valid one.
		"success: the last valid init event before a clean exit wins": {
			opus: chunks(pinsTInit("claude-opus-6"), `{"type":"assistant","message":{}}`+"\n", pinsTInit("claude-opus-7"),
				pinsTInit("claude-sonnet-9"), `{"type":"system","subtype":"status","model":"claude-opus-8"}`+"\n",
				`{"type":"assistant","subtype":"init","model":"claude-opus-9"}`+"\n", "not json\n"),
			wantOpus: "claude-opus-7[1m]",
		},
		// Wrong: reads standard output only.
		"success: an init event on standard error alone counts": {
			opus:     []pinsTStep{{Chunks: []pinsTChunk{{Text: pinsTInit("claude-opus-6"), Stderr: true}}}},
			wantOpus: "claude-opus-6[1m]",
		},
		// Wrong: does not accept a CRLF line ending.
		"success: a CRLF-terminated init event counts": {
			opus:     chunks(strings.TrimSuffix(pinsTInit("claude-opus-6"), "\n") + "\r\n"),
			wantOpus: "claude-opus-6[1m]",
		},
		// Wrong: treats a lone carriage return as the end of a line.
		"success: a line ended only by a carriage return is incomplete": {
			opus:     chunks(pinsTInit("claude-opus-6"), unterminated+"\r"),
			wantOpus: "claude-opus-6[1m]",
		},
		// Wrong: parses the unterminated text left at exit.
		"success: an unterminated final init event is not parsed": {
			opus:     chunks(pinsTInit("claude-opus-6"), unterminated),
			wantOpus: "claude-opus-6[1m]",
		},
		// Wrong: ends the probe at 262144 pending units instead of above them. The complete line is
		// read before the pending text arrives a second later, which then ends with the input.
		"success: exactly 262144 pending code units after a complete line do not end the probe": {
			opus:     []pinsTStep{{Chunks: []pinsTChunk{{Text: pinsTInit("claude-opus-6")}, {PauseMS: 1000, Text: "x", Repeat: 262144}}}},
			wantOpus: "claude-opus-6[1m]",
		},
		// Wrong: accepts a detection from a probe that exited nonzero.
		"error: an init event followed by a nonzero exit is no detection": {
			opus: []pinsTStep{pinsTFails("claude-opus-6")},
		},
		// Wrong: accepts the init event as soon as it is read, waits for the probe without a deadline
		// (its late output is a newer detection), or sends only SIGTERM, which the probe ignores, and
		// waits for the natural end. The first attempt ends naturally 8 s after its first statement,
		// 4 s past its 4 s deadline; the retry 12 s after, 4 s past its 8 s deadline. Even a product
		// that waits for both natural ends returns to the assertions within about 22 s, startups
		// included, inside the row process's 28 s.
		"error: a probe past its deadline gives no result and ends": {
			opus: []pinsTStep{
				{Chunks: []pinsTChunk{{Text: pinsTInit("claude-opus-6")}}, Hold: true, HoldMS: 8000, IgnoreTerm: true, HoldText: pinsTInit("claude-opus-7")},
				{Chunks: []pinsTChunk{{Text: pinsTInit("claude-opus-6")}}, Hold: true, HoldMS: 12000, IgnoreTerm: true, HoldText: pinsTInit("claude-opus-7")},
			},
			timeout: 4 * time.Second,
			wantMarked: map[string]bool{
				"opus-1.ready": true, "opus-1.natural": false,
				"opus-2.ready": true, "opus-2.natural": false,
			},
		},
		// Wrong: applies a fixed 5 s limit instead of the given timeout. The fixture ends naturally 8 s
		// after its first statement: at least 3 s inside the 12 s deadline when its startup takes
		// under a second, and 3 s past a 5 s limit. The retry fails at once.
		"success: the given timeout lets a probe end naturally after the 5 s default": {
			opus:       []pinsTStep{{Hold: true, HoldMS: 8000, HoldText: pinsTInit("claude-opus-7")}, {Exit: 1}},
			timeout:    12 * time.Second,
			wantOpus:   "claude-opus-7[1m]",
			wantMarked: map[string]bool{"opus-1.natural": true},
		},
		// Wrong: treats a zero timeout as no deadline. The 5 s default ends the fixture 3 s before its
		// natural end 8 s after its first statement; the retry fails at once.
		"error: a zero timeout is the 5 s default": {
			opus:        []pinsTStep{{Hold: true, HoldMS: 8000, HoldText: pinsTInit("claude-opus-7")}, {Exit: 1}},
			zeroTimeout: true,
			wantMarked:  map[string]bool{"opus-1.ready": true, "opus-1.natural": false},
		},
		// Wrong: has no limit on a pending line, so the valid event after the long line is read. The
		// pause lets the whole long line arrive before its end does.
		"error: a pending line longer than the limit ends the probe without a result": {
			opus: []pinsTStep{{Chunks: []pinsTChunk{{Text: "x", Repeat: 300000}, {PauseMS: 2000, Text: "\n" + pinsTInit("claude-opus-6")}}}},
		},
		// Wrong: has a limit far below 262144 code units.
		"success: a long line under the limit is read past": {
			opus:     []pinsTStep{{Chunks: []pinsTChunk{{Text: "x", Repeat: 150000}, {Text: "\n" + pinsTInit("claude-opus-6")}}}},
			wantOpus: "claude-opus-6[1m]",
		},
		// Wrong: counts bytes. The init event comes first; the 100000 euro signs after it have no line
		// end, so at the end of input they are all pending whatever the read boundaries: 300000 bytes
		// but 100000 UTF-16 code units, an incomplete line that is ignored.
		"success: the limit counts UTF-16 code units, not bytes": {
			opus:     []pinsTStep{{Chunks: []pinsTChunk{{Text: pinsTInit("claude-opus-6")}, {Text: "\u20ac", Repeat: 100000}}}},
			wantOpus: "claude-opus-6[1m]",
		},
		// Wrong: counts code points: this line is 140000 code points but 280000 UTF-16 code units.
		"error: the limit counts UTF-16 code units, not code points": {
			opus: []pinsTStep{{Chunks: []pinsTChunk{{Text: "\U0001F600", Repeat: 140000}, {PauseMS: 2000, Text: "\n" + pinsTInit("claude-opus-6")}}}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			row := pinsTRow{
				prior: prior, priorAge: time.Minute,
				steps:       pinsTWith(map[string][]pinsTStep{"opus": tt.opus}),
				timeout:     tt.timeout,
				zeroTimeout: tt.zeroTimeout,
				wantStarted: []string{"opus-1", "opus-2", "version-1"},
				wantCache: pins.Cache{
					CLIVersion:  pinsTVersion,
					Detected:    map[string]string{"opus": "claude-opus-5-6[1m]", "sonnet": "claude-sonnet-5-6[1m]", "fable": "claude-fable-5-2[1m]"},
					DetectedFor: map[string]string{"opus": "fixture 1.0", "sonnet": pinsTVersion, "fable": pinsTVersion},
				},
				wantMoves:  new(0),
				wantMarked: tt.wantMarked,
			}
			if tt.wantOpus != "" {
				row.wantStarted = []string{"opus-1", "version-1"}
				row.wantCache.Detected["opus"], row.wantCache.DetectedFor["opus"] = tt.wantOpus, pinsTVersion
				row.wantCache.Retired = map[string][]string{"opus": {"claude-opus-5-6[1m]"}}
				row.wantMoves = new(1)
				row.want = `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "opus": "` + tt.wantOpus + `",
    "sonnet": "claude-sonnet-5-6[1m]",
    "fable": "claude-fable-5-2[1m]"
  },
  "detectedFor": {
    "opus": "fixture 2.0",
    "sonnet": "fixture 2.0",
    "fable": "fixture 2.0"
  },
  "retired": {
    "opus": [
      "claude-opus-5-6[1m]"
    ],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {}
}
`
			}
			pinsTRun(t, row)
		})
	}
}

// TestDetectedCacheHistory decides the detection record's history: the version recorded when the CLI
// does not report one, the alias order of saved and new pins, displaced pins heading a retired list of
// at most sixteen distinct values, saved catalog pins carried (and only valid ones) without folding in
// any catalog document, and what a call whose probes all fail, a call cancelled while a probe holds
// (also after another alias already succeeded), and a call whose publication fails return.
func TestDetectedCacheHistory(t *testing.T) {
	versionless := func(s pinsTStep) map[string][]pinsTStep {
		return pinsTWith(map[string][]pinsTStep{"version": {s}})
	}
	tests := map[string]pinsTRow{
		// Wrong: records an empty or null version for a successful probe of a CLI without one.
		"success: a versionless first detection records unknown": {
			steps:       versionless(pinsTSays("\n")),
			wantStarted: pinsTAllStarted,
			want:        strings.ReplaceAll(pinsTFirstDetected, "VERSION", "unknown"),
			wantCache:   pinsTDetectedCache("unknown"),
		},
		// Wrong: records unknown although the saved record names a version.
		"success: a versionless detection keeps the saved CLI version": {
			wantMoves: new(1),
			prior:     `{"cliVersion":"fixture 1.0","updatedAt":STAMP,"pins":{"opus":"claude-opus-5-6"}}`, priorAge: 2 * time.Hour,
			steps:       versionless(pinsTStep{Exit: 1}),
			wantStarted: pinsTAllStarted,
			want:        strings.ReplaceAll(pinsTOverOpus, "VERSION", "fixture 1.0"),
			wantCache:   pinsTOverOpusCache("fixture 1.0"),
		},
		// Wrong: keeps an empty saved version instead of recording unknown.
		"success: a versionless detection over an empty saved version records unknown": {
			wantMoves: new(1),
			prior:     `{"cliVersion":"","updatedAt":STAMP,"pins":{"opus":"claude-opus-5-6"}}`, priorAge: 2 * time.Hour,
			steps:       versionless(pinsTStep{Exit: 1}),
			wantStarted: pinsTAllStarted,
			want:        strings.ReplaceAll(pinsTOverOpus, "VERSION", "unknown"),
			wantCache:   pinsTOverOpusCache("unknown"),
		},
		// Wrong: writes null for a missing saved version.
		"success: a versionless detection over a record without a version records unknown": {
			wantMoves:   new(1),
			prior:       `{"pins":{"opus":"claude-opus-5-6"}}`,
			steps:       versionless(pinsTStep{Exit: 1}),
			wantStarted: pinsTAllStarted,
			want:        strings.ReplaceAll(pinsTOverOpus, "VERSION", "unknown"),
			wantCache:   pinsTOverOpusCache("unknown"),
		},
		// Wrong: keeps the disk order of the saved pins, or puts a new alias first.
		"success: saved pins are taken in alias order and a new alias is appended": {
			wantMoves: new(1),
			prior:     `{"cliVersion":"fixture 2.0","updatedAt":STAMP,"pins":{"fable":"claude-fable-5-2","sonnet":"claude-sonnet-5-6"},"detectedFor":{"fable":"fixture 2.0","sonnet":"fixture 2.0"}}`, priorAge: time.Minute,
			steps:       pinsTAll(),
			wantStarted: []string{"opus-1", "version-1"},
			want: `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "sonnet": "claude-sonnet-5-6[1m]",
    "fable": "claude-fable-5-2[1m]",
    "opus": "claude-opus-6[1m]"
  },
  "detectedFor": {
    "sonnet": "fixture 2.0",
    "fable": "fixture 2.0",
    "opus": "fixture 2.0"
  },
  "retired": {
    "opus": [],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {}
}
`,
			wantCache: pins.Cache{
				CLIVersion:  pinsTVersion,
				Detected:    map[string]string{"opus": "claude-opus-6[1m]", "sonnet": "claude-sonnet-5-6[1m]", "fable": "claude-fable-5-2[1m]"},
				DetectedFor: map[string]string{"opus": pinsTVersion, "sonnet": pinsTVersion, "fable": pinsTVersion},
			},
		},
		// Wrong: reorders a saved fable before a newly detected opus.
		"success: a saved fable stays before a newly detected opus": {
			wantMoves: new(1),
			prior:     `{"cliVersion":"fixture 2.0","updatedAt":STAMP,"pins":{"fable":"claude-fable-5-2"}}`, priorAge: time.Minute,
			steps:       pinsTWith(map[string][]pinsTStep{"sonnet": {{Exit: 1}}}),
			wantStarted: []string{"opus-1", "sonnet-1", "sonnet-2", "version-1"},
			want: `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "fable": "claude-fable-5-2[1m]",
    "opus": "claude-opus-6[1m]"
  },
  "detectedFor": {
    "fable": "fixture 2.0",
    "opus": "fixture 2.0"
  },
  "retired": {
    "opus": [],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {}
}
`,
			wantCache: pins.Cache{
				CLIVersion:  pinsTVersion,
				Detected:    map[string]string{"opus": "claude-opus-6[1m]", "fable": "claude-fable-5-2[1m]"},
				DetectedFor: map[string]string{"opus": pinsTVersion, "fable": pinsTVersion},
			},
		},
		// Wrong: appends a displaced pin, keeps a duplicate of it, keeps more than sixteen values,
		// reorders the history, keeps a saved string history unnormalized, or retires a pin that was
		// detected again unchanged.
		"success: a displaced pin heads its retired list, which keeps sixteen distinct values": {
			wantMoves: new(1),
			prior: `{"cliVersion":"fixture 2.0","pins":{"opus":"claude-opus-6","sonnet":"claude-sonnet-6","fable":"claude-fable-6"},"retired":{` +
				`"opus":["claude-opus-4-1","claude-opus-4-2","claude-opus-4-3","claude-opus-4-4","claude-opus-4-5","claude-opus-4-6","claude-opus-4-7","claude-opus-6","claude-opus-4-8","claude-opus-4-9","claude-opus-4-10","claude-opus-4-11","claude-opus-4-12","claude-opus-4-13","claude-opus-4-14","claude-opus-4-15"],` +
				`"sonnet":["claude-sonnet-4-1","claude-sonnet-4-2","claude-sonnet-4-3","claude-sonnet-4-4","claude-sonnet-4-5","claude-sonnet-4-6","claude-sonnet-4-7","claude-sonnet-4-8","claude-sonnet-4-9","claude-sonnet-4-10","claude-sonnet-4-11","claude-sonnet-4-12","claude-sonnet-4-13","claude-sonnet-4-14","claude-sonnet-4-15","claude-sonnet-4-16"],` +
				`"fable":"claude-fable-4"}}`,
			steps: pinsTWith(map[string][]pinsTStep{
				"opus":   {pinsTDetects("claude-opus-7")},
				"sonnet": {pinsTDetects("claude-sonnet-7")},
			}),
			wantStarted: pinsTAllStarted,
			want:        pinsTRetiredHistory,
			wantCache: pins.Cache{
				CLIVersion:  pinsTVersion,
				Detected:    map[string]string{"opus": "claude-opus-7[1m]", "sonnet": "claude-sonnet-7[1m]", "fable": "claude-fable-6[1m]"},
				DetectedFor: map[string]string{"opus": pinsTVersion, "sonnet": pinsTVersion, "fable": pinsTVersion},
				Retired: map[string][]string{
					"opus":   {"claude-opus-6[1m]", "claude-opus-4-1[1m]", "claude-opus-4-2[1m]", "claude-opus-4-3[1m]", "claude-opus-4-4[1m]", "claude-opus-4-5[1m]", "claude-opus-4-6[1m]", "claude-opus-4-7[1m]", "claude-opus-4-8[1m]", "claude-opus-4-9[1m]", "claude-opus-4-10[1m]", "claude-opus-4-11[1m]", "claude-opus-4-12[1m]", "claude-opus-4-13[1m]", "claude-opus-4-14[1m]", "claude-opus-4-15[1m]"},
					"sonnet": {"claude-sonnet-6[1m]", "claude-sonnet-4-1[1m]", "claude-sonnet-4-2[1m]", "claude-sonnet-4-3[1m]", "claude-sonnet-4-4[1m]", "claude-sonnet-4-5[1m]", "claude-sonnet-4-6[1m]", "claude-sonnet-4-7[1m]", "claude-sonnet-4-8[1m]", "claude-sonnet-4-9[1m]", "claude-sonnet-4-10[1m]", "claude-sonnet-4-11[1m]", "claude-sonnet-4-12[1m]", "claude-sonnet-4-13[1m]", "claude-sonnet-4-14[1m]", "claude-sonnet-4-15[1m]"},
					"fable":  {"claude-fable-4[1m]"},
				},
			},
		},
		// Wrong: erases the saved catalog pins, keeps one that does not outrank the shipped pin, or
		// folds in the native catalog, the Sidequest catalog or any other catalog document.
		"success: valid saved catalog pins are carried and no catalog document is read": {
			wantMoves: new(1),
			prior:     `{"cliVersion":"fixture 2.0","pins":{},"catalogPins":{"opus":"claude-opus-9","sonnet":"claude-sonnet-5","fable":"claude-fable-5-2"}}`,
			files: map[string]string{
				pinsTCatalogFile: `{"data":[{"id":"claude-opus-10","display_name":"Opus 10"},{"id":"claude-sonnet-10","display_name":"Sonnet 10"}],"updatedAt":1}`,
				"catalog.json":   `{"data":[{"id":"claude-fable-10","display_name":"Fable 10"}],"pins":{"fable":"claude-fable-10"}}`,
			},
			steps:       pinsTAll(),
			wantStarted: pinsTAllStarted,
			want: `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "opus": "claude-opus-6[1m]",
    "sonnet": "claude-sonnet-6[1m]",
    "fable": "claude-fable-6[1m]"
  },
  "detectedFor": {
    "opus": "fixture 2.0",
    "sonnet": "fixture 2.0",
    "fable": "fixture 2.0"
  },
  "retired": {
    "opus": [],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {
    "opus": "claude-opus-9[1m]",
    "fable": "claude-fable-5-2[1m]"
  }
}
`,
			wantCache: func() pins.Cache {
				c := pinsTDetectedCache(pinsTVersion)
				c.CatalogPins = map[string]string{"opus": "claude-opus-9[1m]", "fable": "claude-fable-5-2[1m]"}
				return c
			}(),
		},
		// Wrong: reports probes that all failed as an error, or writes the unchanged record.
		"success: probes that all fail return the saved cache without an error or a write": {
			wantMoves: new(0),
			prior:     pinsTFreshTwo, priorAge: time.Minute,
			steps:       pinsTWith(map[string][]pinsTStep{"opus": {pinsTFails("claude-opus-6")}, "sonnet": {{Exit: 1}}}),
			wantStarted: []string{"opus-1", "opus-2", "sonnet-1", "sonnet-2", "version-1"},
			wantCache:   pinsTSaved("fixture 1.0", "fixture 1.0", pinsTVersion),
		},
		// Wrong: reports a cancellation as an advisory failure (no error), keeps waiting for the probe,
		// or publishes. A product that ignores the cancellation sees the probe succeed 10 s after its
		// first statement, inside the 15 s timeout, and returns to the assertions with a publication.
		"error: a cancellation while a probe holds returns the saved cache and the context's error": {
			prior: pinsTFreshSonnet, priorAge: time.Minute,
			steps:       pinsTWith(map[string][]pinsTStep{"sonnet": {{Hold: true, HoldMS: 10000, HoldText: pinsTInit("claude-sonnet-6")}}}),
			cancelAfter: []string{"sonnet-1.ready"},
			wantErr:     "canceled",
			wantCache:   pinsTSaved(pinsTVersion, "fixture 1.0", pinsTVersion),
			wantMoves:   new(0),
			wantMarked:  map[string]bool{"sonnet-1.natural": false},
		},
		// Wrong: publishes the alias that already succeeded although the call was cancelled. Opus
		// succeeds and sonnet fails in the first round; the cancellation comes once sonnet's retry,
		// which starts only after the whole first round has completed, holds after its ready marker.
		// A product that ignores the cancellation sees that retry succeed 10 s after its first
		// statement and returns to the assertions with a publication.
		"error: a cancellation after one alias succeeded publishes nothing": {
			prior: pinsTFreshTwo, priorAge: time.Minute,
			steps:       pinsTWith(map[string][]pinsTStep{"sonnet": {{Exit: 1}, {Hold: true, HoldMS: 10000, HoldText: pinsTInit("claude-sonnet-6")}}}),
			cancelAfter: []string{"sonnet-2.ready"},
			wantErr:     "canceled",
			wantCache:   pinsTSaved("fixture 1.0", "fixture 1.0", pinsTVersion),
			wantMoves:   new(0),
			wantMarked:  map[string]bool{"sonnet-1.natural": true, "sonnet-2.natural": false},
		},
		// Wrong: returns the new cache although it was not saved, or hides the failure. The prior
		// record has been read and the sonnet probe holds when the record is moved aside and a
		// non-empty directory takes its name; only then is the probe released to succeed.
		"error: a failed publication returns the saved cache and the error": {
			prior: pinsTFreshSonnet, priorAge: time.Minute,
			steps:       pinsTWith(map[string][]pinsTStep{"sonnet": {{Hold: true, Release: true, HoldText: pinsTInit("claude-sonnet-6")}}}),
			breakAfter:  "sonnet-1.ready",
			release:     "sonnet-1",
			wantStarted: []string{"sonnet-1", "version-1"},
			wantErr:     "error",
			wantCache:   pinsTSaved(pinsTVersion, "fixture 1.0", pinsTVersion),
			wantMarked:  map[string]bool{"sonnet-1.natural": true},
			check: func(t *testing.T, rr *pinsTRowRun, _ time.Time) {
				// Both are read through the held state directory, where the row process made them.
				dir, _ := rr.staging.open(t)
				e, err := dir.lstat(pinsTDetectedFile)
				if err != nil || !e.mode.IsDir() {
					t.Fatalf("the record's place holds %v (%v), want the obstruction directory", e.mode, err)
				}
				obstruction, err := dir.openDir(pinsTDetectedFile, &e.id)
				if err != nil {
					t.Fatalf("the obstruction directory changed while it was opened: %v", err)
				}
				defer func() { _ = obstruction.Close() }()
				if data, _, err := obstruction.readFile("obstruction"); err != nil || string(data) != "kept" {
					t.Errorf("the directory in the record's place lost its content: %q (%v)", data, err)
				}
				backup, present := pinsTReadAt(t, rr.staging, pinsTDetectedFile+".backup")
				if diff := gocmp.Diff(rr.prior, backup); !present || diff != "" {
					t.Errorf("the prior record moved aside changed although its publication failed (present %v, -prior +got):\n%s", present, diff)
				}
			},
		},
	}
	for name, row := range tests {
		t.Run(name, func(t *testing.T) { pinsTRun(t, row) })
	}
}

// The record of a first detection of every alias as -6, with VERSION standing for the recorded CLI
// version.
const pinsTFirstDetected = `{
  "cliVersion": "VERSION",
  "updatedAt": NOW,
  "pins": {
    "opus": "claude-opus-6[1m]",
    "sonnet": "claude-sonnet-6[1m]",
    "fable": "claude-fable-6[1m]"
  },
  "detectedFor": {
    "opus": "VERSION",
    "sonnet": "VERSION",
    "fable": "VERSION"
  },
  "retired": {},
  "catalogPins": {}
}
`

// The record of every alias detected as -6 over a saved opus claude-opus-5-6, with VERSION standing
// for the recorded CLI version, and its cache.
const pinsTOverOpus = `{
  "cliVersion": "VERSION",
  "updatedAt": NOW,
  "pins": {
    "opus": "claude-opus-6[1m]",
    "sonnet": "claude-sonnet-6[1m]",
    "fable": "claude-fable-6[1m]"
  },
  "detectedFor": {
    "opus": "VERSION",
    "sonnet": "VERSION",
    "fable": "VERSION"
  },
  "retired": {
    "opus": [
      "claude-opus-5-6[1m]"
    ],
    "sonnet": [],
    "fable": []
  },
  "catalogPins": {}
}
`

func pinsTOverOpusCache(version string) pins.Cache {
	c := pinsTDetectedCache(version)
	c.Retired = map[string][]string{"opus": {"claude-opus-5-6[1m]"}}
	return c
}

// The record after opus moves from claude-opus-6 to claude-opus-7 and sonnet from claude-sonnet-6 to
// claude-sonnet-7 over full retired lists, while fable is detected unchanged.
const pinsTRetiredHistory = `{
  "cliVersion": "fixture 2.0",
  "updatedAt": NOW,
  "pins": {
    "opus": "claude-opus-7[1m]",
    "sonnet": "claude-sonnet-7[1m]",
    "fable": "claude-fable-6[1m]"
  },
  "detectedFor": {
    "opus": "fixture 2.0",
    "sonnet": "fixture 2.0",
    "fable": "fixture 2.0"
  },
  "retired": {
    "opus": [
      "claude-opus-6[1m]",
      "claude-opus-4-1[1m]",
      "claude-opus-4-2[1m]",
      "claude-opus-4-3[1m]",
      "claude-opus-4-4[1m]",
      "claude-opus-4-5[1m]",
      "claude-opus-4-6[1m]",
      "claude-opus-4-7[1m]",
      "claude-opus-4-8[1m]",
      "claude-opus-4-9[1m]",
      "claude-opus-4-10[1m]",
      "claude-opus-4-11[1m]",
      "claude-opus-4-12[1m]",
      "claude-opus-4-13[1m]",
      "claude-opus-4-14[1m]",
      "claude-opus-4-15[1m]"
    ],
    "sonnet": [
      "claude-sonnet-6[1m]",
      "claude-sonnet-4-1[1m]",
      "claude-sonnet-4-2[1m]",
      "claude-sonnet-4-3[1m]",
      "claude-sonnet-4-4[1m]",
      "claude-sonnet-4-5[1m]",
      "claude-sonnet-4-6[1m]",
      "claude-sonnet-4-7[1m]",
      "claude-sonnet-4-8[1m]",
      "claude-sonnet-4-9[1m]",
      "claude-sonnet-4-10[1m]",
      "claude-sonnet-4-11[1m]",
      "claude-sonnet-4-12[1m]",
      "claude-sonnet-4-13[1m]",
      "claude-sonnet-4-14[1m]",
      "claude-sonnet-4-15[1m]"
    ],
    "fable": [
      "claude-fable-4[1m]"
    ]
  },
  "catalogPins": {}
}
`
