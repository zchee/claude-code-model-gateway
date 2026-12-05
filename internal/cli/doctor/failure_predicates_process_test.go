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

package doctor_test

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestDoctorFailurePredicates verifies that each of the six source failure predicates
// independently triggers exit status 1, while picker failures/unverified, grok auth info,
// unavailable live model list, and old-Claude warning alone leave exit status 0. Each
// diagnostic is compared as a whole line on its own stream. It also verifies the section
// headers in order of first appearance, single status.Read snapshot (one GET /healthz), and
// fresh uncached pickerguard execution without modifying picker-guard.json.
func TestDoctorFailurePredicates(t *testing.T) {
	const (
		grokSecret      = "xai-secret-token-sentinel"
		bypassSentinel1 = "bypass-user"
		bypassSentinel2 = "bypass-pass"
		bypassSentinel3 = "foreign.invalid"
		bypassSentinel4 = "bypass-query"
	)

	seedValidGrokAuth := func(t *testing.T, f *docCliTFixture) {
		t.Helper()
		authPath := filepath.Join(f.env["CODEX_GATEWAY_GROK_HOME"], "auth.json")
		docCliTWriteFile(t, authPath, fmt.Sprintf(`{"https://auth.x.ai::user":{"key":%q}}`+"\n", grokSecret), 0o600)
	}

	seedPickerCache := func(t *testing.T, f *docCliTFixture) string {
		t.Helper()
		p := filepath.Join(f.stateDir, "picker-guard.json")
		docCliTWriteFile(t, p, `{"cliVersion":"2.1.332","checkedAt":1700000000000,"failures":[],"previous":[],"gatewayRows":1}`+"\n", 0o600)
		return p
	}

	tests := map[string]struct {
		opts docCliTOptions
		// setup returns the files whose bytes must not change, the complete lines stderr and the log must hold, and
		// the fixture's secrets, which no stream may hold anywhere.
		setup          func(t *testing.T, f *docCliTFixture) (tracked, wantErrLines, wantLogLines, forbidAll []string)
		wantCode       int
		checkSection   bool
		checkOneHealth bool
		checkPickerRan bool
	}{
		"success: healthy fixture checks section order, single healthz request, and fresh uncached picker run": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				seedValidGrokAuth(t, f)
				cachePath := seedPickerCache(t, f)
				return []string{cachePath}, nil, []string{
					"grok auth: present (1.0.60)",
					"live shim model ids: unavailable (HTTP 503)",
					"model fallback diagnostic: if dispatch and served models appear different, reproduce in a throwaway session with CLAUDE_CODE_NO_MODEL_FALLBACK=true; unset it afterwards. It turns silent fallback into a thrown error identifying the call site, while normal operation should keep graceful fallback for transient 5xx errors.",
				}, []string{grokSecret}
			},
			wantCode:       0,
			checkSection:   true,
			checkOneHealth: true,
			checkPickerRan: true,
		},
		"error: live shim model IDs mismatch exits one": {
			opts: docCliTOptions{
				listingModelsStatus: http.StatusOK,
				listingModelsBody:   `{"object":"list","data":[{"id":"claude-codex-extra-unexpected[1m]"}]}`,
			},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, []string{
					"model-gateway: FAIL: live shim model ids differ from policy; missing: none; extra: claude-codex-extra-unexpected[1m]. Restart the shim through the normal ensure/setup path, then restart Claude Code sessions so the picker re-discovers.",
				}, nil, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: registered pin disagreement exits one and reports pruned projects before disagreements": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				missingProj := filepath.Join(f.root, "missing-project")
				otherProj := filepath.Join(f.root, "registered-project")
				otherLocal := filepath.Join(otherProj, ".claude", "settings.local.json")
				docCliTWriteFile(t, otherLocal, fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q,"ANTHROPIC_DEFAULT_OPUS_MODEL":"claude-opus-4-6[1m]","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5-5[1m]","ANTHROPIC_DEFAULT_FABLE_MODEL":"claude-fable-5-1[1m]"}}`+"\n", f.defaultURL()), 0o600)
				docCliTWriteFile(t, f.registryPath(), fmt.Sprintf(`{"projects":[%q,%q]}`+"\n", missingProj, otherProj), 0o600)
				return []string{f.registryPath(), otherLocal}, []string{
					"model-gateway: ERROR: registered project pin disagrees in " + otherLocal + ": ANTHROPIC_DEFAULT_OPUS_MODEL=claude-opus-4-6[1m] (expected claude-opus-5-5[1m]).",
				}, []string{
					"pruned registered project " + missingProj + ": directory is missing",
				}, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: foreign process env bypasses wiring with redacted URL and exits one": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				f.env["ANTHROPIC_BASE_URL"] = "https://" + bypassSentinel1 + ":" + bypassSentinel2 + "@" + bypassSentinel3 + "/v1?secret=" + bypassSentinel4
				return nil, []string{
					"model-gateway: ERROR: process env ANTHROPIC_BASE_URL (<redacted>) bypasses model-gateway and shadows wired " + f.localSettingsPath() + ". A user-controlled Claude Code CLI launch can correct or unset ANTHROPIC_BASE_URL, then restart. If a host replaces it, use the supported Claude Code CLI on this wired project; Desktop routing is unsupported under forced overrides on Windows and macOS. Settings, parent, and User-scope edits cannot be promised to win.",
				}, nil, []string{bypassSentinel1, bypassSentinel2, bypassSentinel3, bypassSentinel4}
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: unwired without bypass exits one": {
			setup: func(_ *testing.T, _ *docCliTFixture) ([]string, []string, []string, []string) {
				return nil, []string{
					"model-gateway: ERROR: wiring is not configured. Run /model-gateway:model-gateway, then use its env --write-project command and restart Claude Code.",
				}, nil, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: effective default shadowed by legacy mode exits one": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				docCliTWriteFile(t, f.userSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{
					"model-gateway: ERROR: effective project settings.local.json uses default mode, but shadowed user settings.json uses legacy mode. Project settings.local.json wins. Make the modes agree with env --write-project or remove ANTHROPIC_BASE_URL from user settings.json. Restart Claude Code.",
				}, nil, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"error: codex not ready exits one": {
			opts: docCliTOptions{codexUnauth: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{"Codex readiness: auth-missing"}, nil
			},
			wantCode:       1,
			checkOneHealth: true,
		},
		"success: picker mismatch and untouched picker cache do not force exit one": {
			opts: docCliTOptions{pickerMismatch: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				cachePath := seedPickerCache(t, f)
				return []string{cachePath}, nil, []string{`model-gateway: /model "Opus" row runs claude-opus-4-0[1m] behind the gateway, but Claude Code's own opus is claude-opus-5-5[1m]`}, nil
			},
			wantCode:       0,
			checkPickerRan: true,
		},
		"success: picker unverified does not force exit one": {
			opts: docCliTOptions{pickerUnverified: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{"model-gateway: /model check UNVERIFIED: claude did not list its /model rows within 8000ms"}, nil
			},
			wantCode:       0,
			checkPickerRan: true,
		},
		"success: grok auth missing info does not force exit one": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{"grok auth: Grok CLI auth is missing. Run `grok` and log in again."}, nil
			},
			wantCode:       0,
			checkOneHealth: true,
		},
	}

	sectionPrefixes := []string{
		"gateway build: ",
		"state directory: ",
		"readiness hook form: ",
		"readiness gate installed: ",
		"intentional stop: ",
		"explicit plugin disable: ",
		"recovery diagnostics: ",
		"binary: ",
		"version: ",
		"codex auth: ",
		"grok auth: ",
		"proxy (claude-code-proxy) on :",
		"Codex readiness: ",
		"Anthropic catalog: ",
		"serving shim version: ",
		"model-gateway: /model ",
		"lifecycle evidence: ",
		"lifecycle exit evidence: ",
		"model fallback diagnostic: ",
		"catalog: ",
		"discovery cache: ",
		"Claude opus pin: ",
		"model window policy: ",
		"backend id | picker/client id | backend window | advertised window | client window | client compact point | sentry | effective trigger | evidence date",
		"wiring: effective ",
		"default wiring target: ",
		"install scope: ",
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, tt.opts)
			tracked, wantErrLines, wantLogLines, forbidAll := tt.setup(t, f)
			before := docCliTTakeSnaps(t, tracked...)

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			docCliTAssertSnapsUnchanged(t, before)

			if got := f.output.String(); got != "" {
				t.Errorf("unexpected direct output %q, want empty", got)
			}
			if tt.checkOneHealth {
				if got := f.listing.count("GET /healthz"); got != 1 {
					t.Errorf("listing GET /healthz count = %d, want 1 (single status.Read snapshot); all requests=%v", got, f.listing.handled())
				}
			}
			if tt.checkPickerRan {
				data, err := os.ReadFile(f.witnessFile)
				if err != nil {
					t.Fatalf("read picker witness %s: %v", f.witnessFile, err)
				}
				// The picker witness is a file the fake Claude appends one "ran" line to per run, not doctor's output.
				if runs := strings.Count(string(data), "ran\n"); runs < 2 {
					t.Errorf("fresh pickerguard invocations = %d, want >= 2 (native and wired)", runs)
				}
			}

			logText := f.log.String()
			errText := f.errs.String()
			res := docLstTResult{code: code, log: logText, errs: errText}
			var present []docLstTLine
			for _, l := range wantErrLines {
				present = append(present, docLstTLine{docLstTErr, l})
			}
			for _, l := range wantLogLines {
				present = append(present, docLstTLine{docLstTLog, l})
			}
			// Every line that starts with the mode conflict head must be the row's own mode conflict record.
			modeFamily := docLstTWantedFamily("mode conflict", docLstTHeadMode, docLstTErr, wantErrLines)
			for _, p := range docLstTJudge(res, docLstTExpect{code: tt.wantCode, present: present, families: modeFamily}) {
				t.Errorf("%s\nlog:\n%s\nstderr:\n%s", p, logText, errText)
			}
			// The fixture's secrets are synthetic sentinels: no stream may hold one anywhere, opaque data included.
			for _, secret := range forbidAll {
				for streamName, text := range map[string]string{"log": logText, "output": f.output.String(), "stderr": errText} {
					if strings.Contains(text, secret) {
						t.Errorf("%s leaked credential/secret %q", streamName, secret)
					}
				}
			}
			if tt.checkSection {
				if diff := gocmp.Diff(sectionPrefixes, docLstTHeaderSequence(res, sectionPrefixes)); diff != "" {
					t.Errorf("section headers of the report in order of first appearance (-want +got):\n%s\nlog:\n%s", diff, logText)
				}
			}
		})
	}
}

// TestDoctorLegacyCompatibilityDoesNotHideUpstream checks that waiving the installed-Go version comparison for a
// proven legacy Node listener waives nothing else. An active upstream block or unavailability fails and is printed as
// its own record, even though the selected readiness state shows the version mismatch first, also beside another
// readiness failure; a missing proxy binary (one record: the checks it leaves unprobed are not failures), a proxy
// models endpoint that is down, missing Codex auth and a listener that does not answer ready each fail with their own
// record. On the Node listener each of those records carries the one runbook action in its remedy field, and today's
// readiness messages that advise the stable binary are not printed. On a stale owned supervisor the holds are reported
// beside its version mismatch with the recovery sentences today's readiness state gives them.
func TestDoctorLegacyCompatibilityDoesNotHideUpstream(t *testing.T) {
	nodeWaived := func(categories ...string) docLstTCell {
		return docLstTCell{code: 1, node: true, waived: true, categories: categories}
	}
	stale := docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired}
	tests := map[string]struct {
		scene docLstTScene
		// hold is the active upstream hold the row places ("blocked" or "unavailable").
		hold  string
		setup func(t *testing.T, w *docLstTWorld)
		want  docLstTCell
		// lines are further complete report lines the row requires.
		lines []string
	}{
		"error: legacy node with a version mismatch still fails on an active upstream block": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, legacyRegistry: true},
			hold:  "blocked",
			want:  nodeWaived(),
		},
		"error: legacy node with a version mismatch still fails on an active upstream unavailability": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, legacyRegistry: true},
			hold:  "unavailable",
			want:  nodeWaived(),
		},
		"error: legacy node with an upstream block and missing codex auth reports both": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, opts: docCliTOptions{codexUnauth: true}},
			hold:  "blocked",
			want:  nodeWaived("auth-missing"),
		},
		"error: legacy node with a missing proxy binary fails with a node remedy": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, opts: docCliTOptions{missingProxyBin: true}},
			// Without the binary neither the models endpoint nor the auth status is probed; those are not failed
			// checks, so the one record is the missing binary's.
			want: nodeWaived("binary-missing"),
		},
		"error: legacy node with its proxy models endpoint down fails with a node remedy": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal},
			setup: func(t *testing.T, w *docLstTWorld) { docLstTProxyDown(t, w.f) },
			want:  nodeWaived("proxy-down"),
		},
		"error: legacy node without codex auth fails with a node remedy": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, opts: docCliTOptions{codexUnauth: true}},
			want:  nodeWaived("auth-missing"),
		},
		"error: legacy node with its proxy models endpoint down and without codex auth reports both with node remedies": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, opts: docCliTOptions{codexUnauth: true}},
			setup: func(t *testing.T, w *docLstTWorld) { docLstTProxyDown(t, w.f) },
			want:  nodeWaived("proxy-down", "auth-missing"),
		},
		"error: legacy node that does not answer ready fails with a node remedy": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, health: docLstTStartingHealth},
			// The proven owner and its correlated listing decide that the comparisons do not apply, not the readiness
			// response, so the version waiver is printed although this listener does not answer ready.
			want: nodeWaived("shim-down"),
		},
		"error: stale owned supervisor reports an active upstream block beside its version mismatch": {
			scene: docLstTScene{kind: docLstTGoStale, journal: docLstTNoJournal},
			hold:  "blocked",
			want:  stale,
		},
		"error: stale owned supervisor reports an active upstream unavailability beside its version mismatch": {
			scene: docLstTScene{kind: docLstTGoStale, journal: docLstTNoJournal},
			hold:  "unavailable",
			want:  stale,
		},
		"error: stale owned supervisor reports an upstream unavailability beside a proxy models endpoint that is down": {
			scene: docLstTScene{kind: docLstTGoStale, journal: docLstTNoJournal},
			hold:  "unavailable",
			setup: func(t *testing.T, w *docLstTWorld) { docLstTProxyDown(t, w.f) },
			want:  stale,
			lines: []string{"Codex readiness: proxy-down"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// Every holder answers with a listing the installed policy does not have and, unless the row gives its
			// own health, with an older serving version.
			scene := tt.scene
			if scene.health == "" {
				scene.health = docLstTStaleHealth
			}
			scene.models = docLstTLegacyListing
			w := docLstTArrange(t, scene)
			if tt.hold != "" {
				w.placeHold(t, tt.hold)
			}
			if tt.setup != nil {
				tt.setup(t, w)
			}
			res, ok := w.run(t)
			if !ok {
				return
			}
			docLstTAssert(t, res, w.facts().expect(tt.want).with(docLstTLog, tt.lines...))
		})
	}
}

// TestDoctorGoPolicyFailureSurvivesMigrationDiagnostics checks that an unfinished journal is only a diagnostic: a
// live listing that differs from the installed-Go picker policy still fails with the complete policy failure record
// and its exact missing and extra ids, on an owned supervisor whether it serves the installed or an older version and
// whichever way the journal runs, on an unidentified occupant, and on a legacy Node listener whose cutover the journal
// leaves unfinished (there in its Node record). A proven legacy Node listener with no journal or after a completed
// rollback reports the comparison as not applicable and gives it no verdict, neither PASS nor FAIL; with its listing
// unavailable it keeps today's unavailable record and still fails nothing.
func TestDoctorGoPolicyFailureSurvivesMigrationDiagnostics(t *testing.T) {
	tests := map[string]struct {
		scene docLstTScene
		want  docLstTCell
	}{
		"error: stale owned supervisor with an unfinished forward journal keeps its policy failure": {
			scene: docLstTScene{kind: docLstTGoStale, journal: docLstTForward, health: docLstTStaleHealth, models: docLstTLegacyListing},
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, journal: docLstTForward, ensure: docLstTEnsureRequired},
		},
		"error: ready owned supervisor with an unfinished forward journal keeps its policy failure": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTForward, health: docLstTCurrentHealth, models: docLstTLegacyListing},
			want:  docLstTCell{code: 1, policyFail: true, journal: docLstTForward},
		},
		"error: ready owned supervisor with an unfinished reverse journal keeps its policy failure": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTReverse, health: docLstTCurrentHealth, models: docLstTLegacyListing},
			want:  docLstTCell{code: 1, policyFail: true, journal: docLstTReverse},
		},
		"error: unidentified occupant with an unfinished forward journal keeps its policy failure": {
			scene: docLstTScene{kind: docLstTUnknown, journal: docLstTForward, health: docLstTCurrentHealth, models: docLstTLegacyListing},
			want:  docLstTCell{code: 1, policyFail: true, journal: docLstTForward, holderNamed: true},
		},
		"error: legacy node with an unfinished forward journal keeps its policy failure with a node remedy": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTForward, health: docLstTStaleHealth, models: docLstTLegacyListing},
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, journal: docLstTForward},
		},
		"success: legacy node with no journal reports its differing listing as not applicable": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, health: docLstTStaleHealth, models: docLstTLegacyListing},
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"success: legacy node after a completed rollback reports its differing listing as not applicable": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTRolledBack, health: docLstTStaleHealth, models: docLstTLegacyListing},
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"success: legacy node with no journal and a listing matching the policy is not reported as pass": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, health: docLstTStaleHealth, models: docLstTMatchingListing},
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"success: legacy node with no journal and its listing unavailable keeps the informational line": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, health: docLstTStaleHealth},
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"success: ready owned supervisor with a listing matching the policy passes": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTNoJournal, health: docLstTCurrentHealth, models: docLstTMatchingListing},
			want:  docLstTCell{code: 0},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, tt.scene)
			res, ok := w.run(t)
			if !ok {
				return
			}
			w.checkCell(t, res, tt.want)
		})
	}
}

// docLstTGrokMissing is today's report line when no Grok CLI auth is seeded.
const docLstTGrokMissing = "grok auth: Grok CLI auth is missing. Run `grok` and log in again."

// TestDoctorKeepsIndependentFailuresAndLeavesStateUntouched checks that each independent predicate fails on its
// own under both applicability cases. On a ready owned supervisor, where every predicate is active, each fails with
// today's complete record. On a proven legacy Node listener with no journal, where only the two installed-Go
// comparisons are waived, each fails too: the hosts block, the legacy URL, the missing wiring and the mode conflict
// each with its Node record and one action in its remedy field, the pin disagreement with its path, key and expected
// value, and the process environment bypass with its shell remedy, which is the same for every holder. The healthy
// case passes only because every other predicate passes: no record of stderr's error family and no version record is
// printed, and the informational checks (picker mismatch or unverified, an old Claude Code, absent Grok auth and
// catalog) add no failure. A pin inventory error reports its own record with the registry path and an opaque cause, an
// unreadable hosts file and an invalid history each report theirs, and a guardian record whose process is no longer
// the recorded supervisor, beside a vacant public port, is left in place and no retirement is reported. Every row also
// requires the whole home and state directory to be unchanged.
func TestDoctorKeepsIndependentFailuresAndLeavesStateUntouched(t *testing.T) {
	hostsWithBlock := strings.Join([]string{"127.0.0.1 localhost", docCliTHostsStart, "127.0.0.1 api.anthropic.com", docCliTHostsEnd, ""}, "\n")
	pinSetup := func(t *testing.T, w *docLstTWorld) {
		other := filepath.Join(w.f.root, "registered-project")
		docCliTWriteFile(t, filepath.Join(other, ".claude", "settings.local.json"), fmt.Sprintf(`{"env":{"ANTHROPIC_BASE_URL":%q,"ANTHROPIC_DEFAULT_OPUS_MODEL":"claude-opus-4-6[1m]","ANTHROPIC_DEFAULT_SONNET_MODEL":"claude-sonnet-5-5[1m]","ANTHROPIC_DEFAULT_FABLE_MODEL":"claude-fable-5-1[1m]"}}`+"\n", w.publicURL()), 0o600)
		docCliTWriteFile(t, w.f.registryPath(), fmt.Sprintf(`{"projects":[%q]}`+"\n", other), 0o600)
	}
	pinLine := func(w *docLstTWorld) string {
		return "model-gateway: ERROR: registered project pin disagrees in " + filepath.Join(w.f.root, "registered-project", ".claude", "settings.local.json") + ": ANTHROPIC_DEFAULT_OPUS_MODEL=claude-opus-4-6[1m] (expected claude-opus-5-5[1m])."
	}
	bypassSetup := func(_ *testing.T, w *docLstTWorld) { w.f.env["ANTHROPIC_BASE_URL"] = "https://foreign.invalid/v1" }
	bypassLine := func(w *docLstTWorld) string {
		return "model-gateway: ERROR: process env ANTHROPIC_BASE_URL (<redacted>) bypasses model-gateway and shadows wired " + w.f.localSettingsPath() + ". A user-controlled Claude Code CLI launch can correct or unset ANTHROPIC_BASE_URL, then restart. If a host replaces it, use the supported Claude Code CLI on this wired project; Desktop routing is unsupported under forced overrides on Windows and macOS. Settings, parent, and User-scope edits cannot be promised to win."
	}
	legacyURLSetup := func(t *testing.T, w *docLstTWorld) {
		docCliTWriteFile(t, w.f.localSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
	}
	unwiredSetup := func(t *testing.T, w *docLstTWorld) {
		if err := os.Remove(w.f.localSettingsPath()); err != nil {
			t.Fatalf("fixture error: remove the wiring: %v", err)
		}
	}
	modeSetup := func(t *testing.T, w *docLstTWorld) {
		docCliTWriteFile(t, w.f.userSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
	}
	localURL := func(w *docLstTWorld) []docLstTURL {
		return []docLstTURL{{w.f.localSettingsPath(), "effective", "project"}}
	}
	userURL := func(w *docLstTWorld) []docLstTURL {
		return []docLstTURL{{w.f.userSettingsPath(), "shadowed", "user"}}
	}
	// noErrors forbids every record of stderr's error family on either stream.
	noErrors := []docLstTFamily{docLstTNone("error record", docLstTHeadAnyError, docLstTErr)}
	nodeScene := docLstTSceneOf(docLstTNodeSame, docLstTNoJournal)
	goScene := docLstTSceneOf(docLstTGoReady, docLstTNoJournal)
	node := docLstTCell{code: 1, node: true, waived: true}
	tests := map[string]struct {
		scene docLstTScene
		setup func(t *testing.T, w *docLstTWorld)
		want  docLstTCell
		// urls are the legacy URL findings the setup places.
		urls func(w *docLstTWorld) []docLstTURL
		// logLines and errLines are further complete lines the row requires on the report and on stderr.
		logLines func(w *docLstTWorld) []string
		errLines func(w *docLstTWorld) []string
		// families are further record families the row compares.
		families func(w *docLstTWorld) []docLstTFamily
	}{
		"success: ready owned supervisor with every check passing exits zero": {
			scene:    goScene,
			want:     docLstTCell{code: 0},
			logLines: func(*docLstTWorld) []string { return []string{docLstTGrokMissing, "catalog: not written yet"} },
			families: func(*docLstTWorld) []docLstTFamily { return noErrors },
		},
		"error: ready owned supervisor with a hosts block fails with the hosts remedy": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTNoJournal, health: docLstTCurrentHealth, opts: docCliTOptions{hostsContent: hostsWithBlock}},
			want:  docLstTCell{code: 1, hostsBlock: true},
		},
		"error: ready owned supervisor with a legacy URL fails with the legacy URL remedy": {
			scene: goScene,
			setup: legacyURLSetup,
			want:  docLstTCell{code: 1},
			urls:  localURL,
		},
		"error: ready owned supervisor with no wiring fails": {
			scene: goScene,
			setup: unwiredSetup,
			want:  docLstTCell{code: 1, unwired: true},
		},
		"error: ready owned supervisor with a registered project pin disagreement fails": {
			scene:    goScene,
			setup:    pinSetup,
			want:     docLstTCell{code: 1},
			errLines: func(w *docLstTWorld) []string { return []string{pinLine(w)} },
		},
		"error: ready owned supervisor bypassed by a foreign process URL fails": {
			scene:    goScene,
			setup:    bypassSetup,
			want:     docLstTCell{code: 1},
			errLines: func(w *docLstTWorld) []string { return []string{bypassLine(w)} },
		},
		"error: ready owned supervisor whose effective and shadowed definitions differ fails with both remedies": {
			scene: goScene,
			setup: modeSetup,
			want:  docLstTCell{code: 1, mode: docLstTFileWinsMode},
			urls:  userURL,
		},
		"error: ready owned supervisor without codex auth fails": {
			scene:    docLstTScene{kind: docLstTGoReady, journal: docLstTNoJournal, health: docLstTCurrentHealth, opts: docCliTOptions{codexUnauth: true}},
			want:     docLstTCell{code: 1},
			logLines: func(*docLstTWorld) []string { return []string{"codex auth: MISSING", "Codex readiness: auth-missing"} },
		},
		"error: ready owned supervisor with a missing proxy binary fails": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTNoJournal, health: docLstTCurrentHealth, opts: docCliTOptions{missingProxyBin: true}},
			want:  docLstTCell{code: 1},
			logLines: func(*docLstTWorld) []string {
				return []string{"binary: MISSING (run setup)", "Codex readiness: binary-missing"}
			},
		},
		"error: ready owned supervisor with its proxy models endpoint down fails": {
			scene:    goScene,
			setup:    func(t *testing.T, w *docLstTWorld) { docLstTProxyDown(t, w.f) },
			want:     docLstTCell{code: 1},
			logLines: func(*docLstTWorld) []string { return []string{"Codex readiness: proxy-down"} },
		},
		"success: ready owned supervisor with a picker mismatch still passes": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTNoJournal, health: docLstTCurrentHealth, opts: docCliTOptions{pickerMismatch: true}},
			want:  docLstTCell{code: 0},
			logLines: func(*docLstTWorld) []string {
				return []string{`model-gateway: /model "Opus" row runs claude-opus-4-0[1m] behind the gateway, but Claude Code's own opus is claude-opus-5-5[1m]`}
			},
		},
		"success: ready owned supervisor with an unverified picker still passes": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTNoJournal, health: docLstTCurrentHealth, opts: docCliTOptions{pickerUnverified: true}},
			want:  docLstTCell{code: 0},
			logLines: func(*docLstTWorld) []string {
				return []string{"model-gateway: /model check UNVERIFIED: claude did not list its /model rows within 8000ms"}
			},
		},
		"success: ready owned supervisor with an old Claude Code still passes with its warning": {
			scene:    docLstTScene{kind: docLstTGoReady, journal: docLstTNoJournal, health: docLstTCurrentHealth, opts: docCliTOptions{claudeVersion: "2.1.138 (Claude Code)"}},
			want:     docLstTCell{code: 0},
			errLines: func(*docLstTWorld) []string { return []string{docCliTOldClaudeWarn} },
		},
		"error: ready owned supervisor whose project registry cannot be read reports the pin inventory error": {
			scene: goScene,
			setup: func(t *testing.T, w *docLstTWorld) {
				if err := os.Mkdir(w.f.registryPath(), 0o700); err != nil {
					t.Fatalf("fixture error: make the registry unreadable: %v", err)
				}
			},
			want: docLstTCell{code: 1},
			families: func(w *docLstTWorld) []docLstTFamily {
				return []docLstTFamily{docLstTPinInventoryFamily(w.f.registryPath())}
			},
		},
		"error: ready owned supervisor with an unreadable hosts file and an invalid history reports both causes": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTInvalid, health: docLstTCurrentHealth, opts: docCliTOptions{hostsIsDir: true}},
			want:  docLstTCell{code: 1, journal: docLstTInvalid},
			errLines: func(w *docLstTWorld) []string {
				return []string{"model-gateway: ERROR: cannot read hosts file " + w.f.hostsFile + "."}
			},
		},
		"success: legacy node with no journal and every other check passing exits zero": {
			scene:    nodeScene,
			want:     docLstTCell{code: 0, node: true, waived: true},
			logLines: func(*docLstTWorld) []string { return []string{docLstTGrokMissing, "catalog: not written yet"} },
			families: func(*docLstTWorld) []docLstTFamily { return noErrors },
		},
		"error: legacy node with no journal and a hosts block fails with a node remedy": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, health: docLstTStaleHealth, models: docLstTLegacyListing, opts: docCliTOptions{hostsContent: hostsWithBlock}},
			want:  docLstTCell{code: 1, node: true, waived: true, hostsBlock: true},
		},
		"error: legacy node with no journal and a legacy URL fails with a node remedy": {
			scene: nodeScene,
			setup: legacyURLSetup,
			want:  node,
			urls:  localURL,
		},
		"error: legacy node with no journal and no wiring fails with a node remedy": {
			scene: nodeScene,
			setup: unwiredSetup,
			want:  docLstTCell{code: 1, node: true, waived: true, unwired: true},
		},
		"error: legacy node with no journal and a registered project pin disagreement fails": {
			scene:    nodeScene,
			setup:    pinSetup,
			want:     node,
			errLines: func(w *docLstTWorld) []string { return []string{pinLine(w)} },
		},
		"error: legacy node with no journal bypassed by a foreign process URL fails with the shell remedy": {
			scene:    nodeScene,
			setup:    bypassSetup,
			want:     node,
			errLines: func(w *docLstTWorld) []string { return []string{bypassLine(w)} },
		},
		"error: legacy node with no journal whose effective and shadowed definitions differ fails with node remedies": {
			scene: nodeScene,
			setup: modeSetup,
			want:  docLstTCell{code: 1, node: true, waived: true, mode: docLstTFileWinsMode},
			urls:  userURL,
		},
		"success: legacy node with no journal and an unverified picker still passes": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, health: docLstTStaleHealth, models: docLstTLegacyListing, opts: docCliTOptions{pickerUnverified: true}},
			want:  docLstTCell{code: 0, node: true, waived: true},
			logLines: func(*docLstTWorld) []string {
				return []string{"model-gateway: /model check UNVERIFIED: claude did not list its /model rows within 8000ms"}
			},
		},
		"error: stale guardian record beside a vacant public port is left in place": {
			scene: docLstTSceneOf(docLstTVacant, docLstTNoJournal),
			setup: func(t *testing.T, w *docLstTWorld) { docLstTPublishStaleGuardian(t, w) },
			want:  docLstTCell{code: 1},
			families: func(*docLstTWorld) []docLstTFamily {
				return []docLstTFamily{
					docLstTNone("stale pid warning", docLstTHeadStalePID, docLstTErr),
					docLstTNone("record retirement", docLstTHeadRetired, docLstTErr),
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, tt.scene)
			if tt.setup != nil {
				tt.setup(t, w)
			}
			res, ok := w.run(t)
			if !ok {
				return
			}
			c := tt.want
			if tt.urls != nil {
				c.urls = tt.urls(w)
			}
			e := w.facts().expect(c)
			if tt.logLines != nil {
				e = e.with(docLstTLog, tt.logLines(w)...)
			}
			if tt.errLines != nil {
				e = e.with(docLstTErr, tt.errLines(w)...)
			}
			if tt.families != nil {
				e = e.also(tt.families(w)...)
			}
			docLstTAssert(t, res, e)
		})
	}
}
