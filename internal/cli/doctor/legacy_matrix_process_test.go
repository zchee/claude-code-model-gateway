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

//go:build process && (linux || darwin)

package doctor_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func docCliTHostsBlockRemedy(hostsFile string) string {
	return "model-gateway: ERROR: Node-managed hosts block in " + hostsFile + "; remove the marked block by hand."
}

func docCliTLegacyFileRemedy(file, state, scope string) string {
	return "model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in " + file + " [" + state + "]; use env --write-" + scope + " to replace it with the default URL, or env --remove to clear owned wiring. Before migration use the Node CLI after removing the hosts block."
}

const docCliTLegacyProcessRemedy = "model-gateway: ERROR: legacy ANTHROPIC_BASE_URL in process env; unset or correct it in your shell before relaunching."

// docLstTHeadHostsUnreadable is the head of the record of a hosts file doctor cannot read.
const docLstTHeadHostsUnreadable = "model-gateway: ERROR: cannot read hosts file "

// TestDoctorLegacyMatrix verifies all four legacy combinations with otherwise healthy fixtures,
// unreadable hosts/settings precedence unknown reporting, shadowed and registered-project URLs,
// non-mistaking of legacy URL for readiness, exit status, and zero writes to hosts, settings,
// or registry files. Each expected stderr record is a whole line, in order; an absent finding
// is the absence of every record that starts with its head.
func TestDoctorLegacyMatrix(t *testing.T) {
	hostsWithBlock := strings.Join([]string{
		"127.0.0.1 localhost",
		docCliTHostsStart,
		"127.0.0.1 api.anthropic.com",
		docCliTHostsEnd,
		"",
	}, "\n")

	tests := map[string]struct {
		opts docCliTOptions
		// setup returns further tracked files, the complete stderr lines in their order, and the heads of the
		// stderr records that must not be printed at all.
		setup    func(t *testing.T, f *docCliTFixture) (extraTracked, wantErrLines, forbidErrHeads []string)
		wantCode int
		// wantLogLines are complete report lines.
		wantLogLines []string
		// forbidErrLines are complete stderr lines that must not be printed.
		forbidErrLines func(f *docCliTFixture) []string
	}{
		"success: neither hosts block nor legacy URL with healthy wiring exits zero": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{docLstTHeadHosts, docLstTHeadURL}
			},
			wantCode: 0,
		},
		"success: missing hosts override with healthy wiring exits zero without host fallback": {
			opts: docCliTOptions{omitHosts: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, nil, []string{docLstTHeadHosts, docLstTHeadHostsUnreadable}
			},
			wantCode: 0,
		},
		"error: hosts block only triggers independent remedy and exits one": {
			opts: docCliTOptions{hostsContent: hostsWithBlock},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, []string{docCliTHostsBlockRemedy(f.hostsFile)}, []string{docLstTHeadURL}
			},
			wantCode: 1,
		},
		"error: legacy URL only triggers independent remedy and exits one": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{docCliTLegacyFileRemedy(f.localSettingsPath(), "effective", "project")}, []string{docLstTHeadHosts}
			},
			wantCode: 1,
		},
		"error: hosts block and legacy URL together print both independent remedies in order": {
			opts: docCliTOptions{hostsContent: hostsWithBlock},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.userSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{
					docCliTHostsBlockRemedy(f.hostsFile),
					docCliTLegacyFileRemedy(f.userSettingsPath(), "effective", "user"),
				}, nil
			},
			wantCode: 1,
		},
		"error: unreadable hosts override keeps healthy wiring and reports hosts read error": {
			opts: docCliTOptions{hostsIsDir: true},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				return nil, []string{
					"model-gateway: ERROR: cannot read hosts file " + f.hostsFile + ".",
				}, []string{docLstTHeadHosts, docLstTHeadURL}
			},
			wantCode: 1,
		},
		"error: unreadable higher-precedence file above shared legacy URL uses precedence unknown": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				if err := os.MkdirAll(f.localSettingsPath(), 0o700); err != nil {
					t.Fatalf("mkdir unreadable local settings: %v", err)
				}
				docCliTWriteFile(t, f.sharedSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{
					"model-gateway: ERROR: cannot inspect gateway wiring in " + f.localSettingsPath() + ".",
					docCliTLegacyFileRemedy(f.sharedSettingsPath(), "precedence unknown", "project"),
				}, nil
			},
			wantCode: 1,
			// The shared file's URL must not be reported as the effective definition.
			forbidErrLines: func(f *docCliTFixture) []string {
				return []string{docCliTLegacyFileRemedy(f.sharedSettingsPath(), "effective", "project")}
			},
		},
		"error: shadowed current and registered-project legacy URLs report separate remedies": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				otherProject := filepath.Join(f.root, "other-project")
				otherShared := filepath.Join(otherProject, ".claude", "settings.json")
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(f.defaultURL()), 0o600)
				docCliTWriteFile(t, f.sharedSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				docCliTWriteFile(t, otherShared, docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				docCliTWriteFile(t, f.registryPath(), fmt.Sprintf(`{"projects":[%q]}`+"\n", otherProject), 0o600)
				return []string{otherShared}, []string{
					docCliTLegacyFileRemedy(f.sharedSettingsPath(), "shadowed", "project"),
					docCliTLegacyFileRemedy(otherShared, "effective", "project"),
				}, nil
			},
			wantCode: 1,
		},
		"error: process env legacy URL prints process remedy": {
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				f.env["ANTHROPIC_BASE_URL"] = docCliTLegacyURL
				return nil, []string{docCliTLegacyProcessRemedy}, nil
			},
			wantCode: 1,
		},
		"error: legacy URL with down shim reports both readiness and legacy error without mistaking legacy for ready": {
			opts: docCliTOptions{
				listingHealthBody: `{"ok":false,"version":"1.2.3","models":0,"proxyRecovery":true}`,
			},
			setup: func(t *testing.T, f *docCliTFixture) ([]string, []string, []string) {
				docCliTWriteFile(t, f.localSettingsPath(), docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				return nil, []string{docCliTLegacyFileRemedy(f.localSettingsPath(), "effective", "project")}, nil
			},
			wantCode:     1,
			wantLogLines: []string{"Codex readiness: shim-down"},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := docCliTNewFixture(t, tt.opts)
			extraTracked, wantErrLines, forbidErrHeads := tt.setup(t, f)

			tracked := append([]string{
				f.hostsFile,
				f.localSettingsPath(),
				f.sharedSettingsPath(),
				f.userSettingsPath(),
				f.registryPath(),
			}, extraTracked...)
			before := docCliTTakeSnaps(t, tracked...)

			code, ok := docCliTRun(t, t.Context(), f.call())
			if !ok {
				return
			}
			docCliTAssertSnapsUnchanged(t, before)

			if got := f.output.String(); got != "" {
				t.Errorf("unexpected direct output %q, want empty", got)
			}

			res := docLstTResult{code: code, log: f.log.String(), errs: f.errs.String()}
			e := docLstTExpect{code: tt.wantCode}.with(docLstTLog, tt.wantLogLines...)
			errLines := res.lines(docLstTErr)
			last := -1
			for _, want := range wantErrLines {
				i := slices.Index(errLines, want)
				switch {
				case i < 0:
					t.Errorf("stderr lacks the line %q\ngot stderr:\n%s", want, res.errs)
				case i <= last:
					t.Errorf("stderr line %q is out of the expected order (line %d, after line %d)\ngot stderr:\n%s", want, i, last, res.errs)
				default:
					last = i
				}
				if strings.HasPrefix(want, docLstTHeadHosts) {
					e = e.also(docLstTExact("managed hosts finding", docLstTHeadHosts, docLstTErr, 1, want))
				}
			}
			for _, head := range forbidErrHeads {
				e = e.also(docLstTNone("finding "+strconv.Quote(head), head, docLstTErr))
			}
			if tt.forbidErrLines != nil {
				for _, l := range tt.forbidErrLines(f) {
					e.absent = append(e.absent, docLstTLine{docLstTErr, l})
				}
			}
			docLstTAssert(t, res, e)
		})
	}
}

// TestDoctorListenerJournalApplicability walks the doctor's applicability table: each kind of public holder, put on
// the port as a real process, against each migration history. Only a proven legacy Node listener changes doctor's
// result: sampled on the very port it holds (the worker port unset or equal to the public port), with no journal or
// after a completed rollback, it waives the two installed-Go comparisons and only those two; in every other cell it
// keeps every predicate and adds its legacy diagnostic. Its remedies keep the Node plugin in use or direct the
// operator to inspect conflicting history without changing files; no line advises a Go-writing command. Where both
// comparisons are not applicable neither gives a verdict, PASS or FAIL. An owned supervisor, another install, an unidentified holder, an
// inconclusive sample and a vacant port are judged as today, with today's remedies: the source's failure conditions,
// the legacy findings and the journal diagnostics decide. An unfinished journal is reported with its phase whatever
// holds the port, an owned supervisor after a completed rollback is reported with that status, and an invalid
// history fails with its cause and inspect-before-retry advice. Doctor leaves the home unchanged in every cell.
//
// The rows with a current version and a listing matching the policy isolate the legacy diagnostics: there only the
// incompatible Node listener or the invalid history can fail the cell. The cell with an unidentified occupant and no
// journal is the stock fixture of the other doctor tables with healthy wiring: it passes as those tables expect.
func TestDoctorListenerJournalApplicability(t *testing.T) {
	nodeCurrent := func(journal docLstTJournal) docLstTScene {
		return docLstTScene{kind: docLstTNodeSame, journal: journal, health: docLstTCurrentHealth, models: docLstTMatchingListing}
	}
	tests := map[string]struct {
		scene docLstTScene
		want  docLstTCell
	}{
		"success: legacy node sampled on its own listener with no journal waives only the two go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTNoJournal),
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"error: legacy node sampled on its own listener with an unfinished forward journal is incompatible": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTForward),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, journal: docLstTForward},
		},
		"error: legacy node sampled on its own listener with an unfinished reverse journal is incompatible": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTReverse),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, journal: docLstTReverse},
		},
		"error: legacy node sampled on its own listener after a go commit is unexpected": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTCommitted),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true},
		},
		"success: legacy node sampled on its own listener after a completed rollback waives only the two go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTRolledBack),
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"error: legacy node sampled on its own listener with an invalid history fails": {
			scene: docLstTSceneOf(docLstTNodeSame, docLstTInvalid),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, journal: docLstTInvalid},
		},
		"success: current legacy node matching the policy with no journal passes": {
			scene: nodeCurrent(docLstTNoJournal),
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"error: current legacy node matching the policy with an unfinished forward journal fails only as incompatible": {
			scene: nodeCurrent(docLstTForward),
			want:  docLstTCell{code: 1, node: true, journal: docLstTForward},
		},
		"error: current legacy node matching the policy with an unfinished reverse journal fails only as incompatible": {
			scene: nodeCurrent(docLstTReverse),
			want:  docLstTCell{code: 1, node: true, journal: docLstTReverse},
		},
		"error: current legacy node matching the policy after a go commit fails only as unexpected": {
			scene: nodeCurrent(docLstTCommitted),
			want:  docLstTCell{code: 1, node: true},
		},
		"success: current legacy node matching the policy after a completed rollback passes": {
			scene: nodeCurrent(docLstTRolledBack),
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"error: current legacy node matching the policy with an invalid history fails only on the history": {
			scene: nodeCurrent(docLstTInvalid),
			want:  docLstTCell{code: 1, node: true, journal: docLstTInvalid},
		},
		"success: legacy node answering ready without a version waives the version comparison": {
			scene: docLstTScene{kind: docLstTNodeSame, journal: docLstTNoJournal, health: docLstTVersionlessHealth, models: docLstTMatchingListing},
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"success: legacy node whose worker port is its public port with no journal waives only the two go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSameWorker, docLstTNoJournal),
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"success: legacy node whose worker port is its public port after a completed rollback waives only the two go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSameWorker, docLstTRolledBack),
			want:  docLstTCell{code: 0, node: true, waived: true},
		},
		"error: legacy node whose worker port is its public port with an unfinished forward journal is incompatible": {
			scene: docLstTSceneOf(docLstTNodeSameWorker, docLstTForward),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, journal: docLstTForward},
		},
		"error: legacy node with an uncorrelated listing and no journal keeps the go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSplit, docLstTNoJournal),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, splitNote: true},
		},
		"error: legacy node with an uncorrelated listing and an unfinished forward journal keeps the go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSplit, docLstTForward),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, splitNote: true, journal: docLstTForward},
		},
		"error: legacy node with an uncorrelated listing after a go commit keeps the go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSplit, docLstTCommitted),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, splitNote: true},
		},
		"error: legacy node with an uncorrelated listing after a completed rollback keeps the go comparisons": {
			scene: docLstTSceneOf(docLstTNodeSplit, docLstTRolledBack),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, splitNote: true},
		},
		"error: legacy node with an uncorrelated listing and an invalid history fails": {
			scene: docLstTSceneOf(docLstTNodeSplit, docLstTInvalid),
			want:  docLstTCell{code: 1, node: true, versionFail: true, policyFail: true, splitNote: true, journal: docLstTInvalid},
		},
		"success: ready owned supervisor with no journal passes": {
			scene: docLstTSceneOf(docLstTGoReady, docLstTNoJournal),
			want:  docLstTCell{code: 0},
		},
		"success: ready owned supervisor with an unfinished forward journal reports it without failing": {
			scene: docLstTSceneOf(docLstTGoReady, docLstTForward),
			want:  docLstTCell{code: 0, journal: docLstTForward},
		},
		"success: ready owned supervisor after a go commit passes": {
			scene: docLstTSceneOf(docLstTGoReady, docLstTCommitted),
			want:  docLstTCell{code: 0},
		},
		"success: ready owned supervisor after a completed rollback reports the rollback and passes": {
			scene: docLstTSceneOf(docLstTGoReady, docLstTRolledBack),
			want:  docLstTCell{code: 0, rolledBackStatus: true},
		},
		"error: ready owned supervisor with an invalid history fails": {
			scene: docLstTSceneOf(docLstTGoReady, docLstTInvalid),
			want:  docLstTCell{code: 1, journal: docLstTInvalid},
		},
		"error: owned supervisor answering ready without a version fails with today's remedy": {
			scene: docLstTScene{kind: docLstTGoReady, journal: docLstTNoJournal, health: docLstTVersionlessHealth},
			want:  docLstTCell{code: 1, versionFail: true, ensure: docLstTEnsureRequired},
		},
		"error: stale owned supervisor with no journal fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStale, docLstTNoJournal),
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired},
		},
		"error: stale owned supervisor with an unfinished forward journal fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStale, docLstTForward),
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, journal: docLstTForward, ensure: docLstTEnsureRequired},
		},
		"error: stale owned supervisor after a go commit fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStale, docLstTCommitted),
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired},
		},
		"error: stale owned supervisor after a completed rollback reports the rollback and fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStale, docLstTRolledBack),
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, rolledBackStatus: true, ensure: docLstTEnsureRequired},
		},
		"error: stale owned supervisor with an invalid history fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStale, docLstTInvalid),
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, journal: docLstTInvalid, ensure: docLstTEnsureRequired},
		},
		"error: starting owned supervisor with no journal fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStarting, docLstTNoJournal),
			want:  docLstTCell{code: 1, ensure: docLstTEnsureRequired},
		},
		"error: starting owned supervisor with an unfinished forward journal fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStarting, docLstTForward),
			want:  docLstTCell{code: 1, journal: docLstTForward, ensure: docLstTEnsureRequired},
		},
		"error: starting owned supervisor after a go commit fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStarting, docLstTCommitted),
			want:  docLstTCell{code: 1, ensure: docLstTEnsureRequired},
		},
		"error: starting owned supervisor after a completed rollback reports the rollback and fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStarting, docLstTRolledBack),
			want:  docLstTCell{code: 1, rolledBackStatus: true, ensure: docLstTEnsureRequired},
		},
		"error: starting owned supervisor with an invalid history fails with today's remedy": {
			scene: docLstTSceneOf(docLstTGoStarting, docLstTInvalid),
			want:  docLstTCell{code: 1, journal: docLstTInvalid, ensure: docLstTEnsureRequired},
		},
		"success: another install on the public port with a ready listing passes as today": {
			scene: docLstTSceneOf(docLstTForeign, docLstTNoJournal),
			want:  docLstTCell{code: 0, holderNamed: true},
		},
		"success: another install on the public port with an unfinished forward journal reports it without failing": {
			scene: docLstTSceneOf(docLstTForeign, docLstTForward),
			want:  docLstTCell{code: 0, journal: docLstTForward, holderNamed: true},
		},
		"success: another install on the public port after a go commit passes as today": {
			scene: docLstTSceneOf(docLstTForeign, docLstTCommitted),
			want:  docLstTCell{code: 0, holderNamed: true},
		},
		"success: another install on the public port after a completed rollback passes and is not called node": {
			scene: docLstTSceneOf(docLstTForeign, docLstTRolledBack),
			want:  docLstTCell{code: 0, holderNamed: true},
		},
		"error: another install on the public port with an invalid history fails": {
			scene: docLstTSceneOf(docLstTForeign, docLstTInvalid),
			want:  docLstTCell{code: 1, journal: docLstTInvalid, holderNamed: true},
		},
		"success: unidentified occupant of the stock fixture's public port with healthy wiring passes as today": {
			scene: docLstTSceneOf(docLstTUnknown, docLstTNoJournal),
			want:  docLstTCell{code: 0, holderNamed: true},
		},
		"success: unidentified occupant with an unfinished forward journal reports it without failing": {
			scene: docLstTSceneOf(docLstTUnknown, docLstTForward),
			want:  docLstTCell{code: 0, journal: docLstTForward, holderNamed: true},
		},
		"success: unidentified occupant after a go commit passes as today": {
			scene: docLstTSceneOf(docLstTUnknown, docLstTCommitted),
			want:  docLstTCell{code: 0, holderNamed: true},
		},
		"success: unidentified occupant after a completed rollback passes and is not called node": {
			scene: docLstTSceneOf(docLstTUnknown, docLstTRolledBack),
			want:  docLstTCell{code: 0, holderNamed: true},
		},
		"error: unidentified occupant with an invalid history fails": {
			scene: docLstTSceneOf(docLstTUnknown, docLstTInvalid),
			want:  docLstTCell{code: 1, journal: docLstTInvalid, holderNamed: true},
		},
		"error: inconclusive sample of a node listener with no journal gets no exemption": {
			scene: docLstTSceneOf(docLstTInconclusive, docLstTNoJournal),
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired},
		},
		"error: inconclusive sample of a node listener after a completed rollback gets no exemption": {
			scene: docLstTSceneOf(docLstTInconclusive, docLstTRolledBack),
			want:  docLstTCell{code: 1, versionFail: true, policyFail: true, ensure: docLstTEnsureRequired},
		},
		"error: vacant public port with no journal fails with today's remedy": {
			scene: docLstTSceneOf(docLstTVacant, docLstTNoJournal),
			want:  docLstTCell{code: 1, ensure: docLstTEnsureRequired},
		},
		"error: vacant public port with an unfinished forward journal fails with today's remedy": {
			scene: docLstTSceneOf(docLstTVacant, docLstTForward),
			want:  docLstTCell{code: 1, journal: docLstTForward, ensure: docLstTEnsureRequired},
		},
		"error: vacant public port after a go commit fails with today's remedy": {
			scene: docLstTSceneOf(docLstTVacant, docLstTCommitted),
			want:  docLstTCell{code: 1, ensure: docLstTEnsureRequired},
		},
		"error: vacant public port after a completed rollback fails with today's remedy": {
			scene: docLstTSceneOf(docLstTVacant, docLstTRolledBack),
			want:  docLstTCell{code: 1, ensure: docLstTEnsureRequired},
		},
		"error: vacant public port with an invalid history fails with today's remedy": {
			scene: docLstTSceneOf(docLstTVacant, docLstTInvalid),
			want:  docLstTCell{code: 1, journal: docLstTInvalid, ensure: docLstTEnsureRequired},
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

func TestDoctorLegacyURLAdviceWithoutListener(t *testing.T) {
	tests := map[string]struct {
		journal           docLstTJournal
		source            string
		invalidWorkerPort bool
		keepFiles         bool
	}{
		"error: unfinished history protects project settings on a vacant port": {
			journal: docLstTForward, source: "project", keepFiles: true,
		},
		"error: unfinished history protects project settings when the status sample fails": {
			journal: docLstTForward, source: "project", invalidWorkerPort: true, keepFiles: true,
		},
		"error: unreadable history protects user settings on a vacant port": {
			journal: docLstTUnreadable, source: "user", keepFiles: true,
		},
		"error: absent history keeps the ordinary project settings remedy": {
			journal: docLstTNoJournal, source: "project",
		},
		"error: unfinished history keeps the shell remedy for a process URL": {
			journal: docLstTForward, source: "env",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, docLstTSceneOf(docLstTVacant, tt.journal))
			if tt.invalidWorkerPort {
				w.f.env["CODEX_GATEWAY_WORKER_PORT"] = "65536"
			}

			wantURL := docCliTLegacyProcessRemedy
			if tt.source == "env" {
				w.f.env["ANTHROPIC_BASE_URL"] = docCliTLegacyURL
			} else {
				settings := w.f.localSettingsPath()
				if tt.source == "user" {
					// Remove the fixture's higher-precedence URL so user settings are effective.
					docCliTWriteFile(t, settings, "{}\n", 0o600)
					settings = w.f.userSettingsPath()
				}
				docCliTWriteFile(t, settings, docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				if tt.keepFiles {
					wantURL = docLstTHeadURL + docLstTQ(settings) + " [effective]" + docLstTRemedy + docLstTKeepFilesAdvice
				} else {
					wantURL = docCliTLegacyFileRemedy(settings, "effective", tt.source)
				}
			}

			res, ok := w.run(t)
			if !ok {
				return
			}
			e := docLstTExpect{code: 1}.also(docLstTExact("legacy URL", docLstTHeadURL, docLstTErr, 1, wantURL))
			e = e.also(w.facts().historyFamilies()...)
			if tt.keepFiles && tt.journal == docLstTForward {
				e = e.with(docLstTLog, docLstTJournalForward)
			}
			if tt.invalidWorkerPort {
				e = e.with(docLstTErr, "model-gateway: model-gateway: CODEX_GATEWAY_WORKER_PORT is not a valid port")
			}
			docLstTAssert(t, res, e)

			if tt.journal != docLstTNoJournal {
				for _, stream := range [...]docLstTStream{docLstTLog, docLstTErr} {
					for _, line := range res.lines(stream) {
						if strings.Contains(line, "env --write-") || strings.Contains(line, "env --remove") {
							t.Errorf("%s advises a settings change while migration history is unresolved: %q", stream, line)
						}
					}
				}
			}
		})
	}
}

func TestDoctorWiringAdviceWithoutListener(t *testing.T) {
	tests := map[string]struct {
		journal  docLstTJournal
		conflict bool
	}{
		"error: unfinished history protects both files in a mode conflict": {
			journal: docLstTForward, conflict: true,
		},
		"error: unreadable history protects unconfigured wiring": {
			journal: docLstTUnreadable,
		},
		"error: absent history keeps the ordinary mode conflict remedy": {
			journal: docLstTNoJournal, conflict: true,
		},
		"error: absent history keeps the ordinary unconfigured wiring remedy": {
			journal: docLstTNoJournal,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			w := docLstTArrange(t, docLstTSceneOf(docLstTVacant, tt.journal))
			protect := tt.journal != docLstTNoJournal
			var wantMode, wantURL, wantUnwired string
			if tt.conflict {
				settings := w.f.userSettingsPath()
				docCliTWriteFile(t, settings, docCliTSettingsJSON(docCliTLegacyURL), 0o600)
				if protect {
					wantMode = docLstTHeadMode + "project settings.local.json uses default mode, but shadowed user settings.json uses legacy mode" + docLstTRemedy + docLstTKeepFilesAdvice
					wantURL = docLstTHeadURL + docLstTQ(settings) + " [shadowed]" + docLstTRemedy + docLstTKeepFilesAdvice
				} else {
					wantMode = w.facts().modeRecord(docLstTFileWinsMode)
					wantURL = docCliTLegacyFileRemedy(settings, "shadowed", "user")
				}
			} else {
				docCliTWriteFile(t, w.f.localSettingsPath(), "{}\n", 0o600)
				if protect {
					wantUnwired = docLstTHeadUnwired + docLstTRemedy + docLstTKeepFilesAdvice
				} else {
					wantUnwired = docLstTHeadUnwired + ". Run /model-gateway:model-gateway, then use its env --write-project command and restart Claude Code."
				}
			}

			res, ok := w.run(t)
			if !ok {
				return
			}
			e := docLstTExpect{code: 1}.also(w.facts().historyFamilies()...).also(
				docLstTOneIf(tt.conflict, "mode conflict", docLstTHeadMode, docLstTErr, wantMode),
				docLstTOneIf(tt.conflict, "legacy URL", docLstTHeadURL, docLstTErr, wantURL),
				docLstTOneIf(!tt.conflict, "unconfigured wiring", docLstTHeadUnwired, docLstTErr, wantUnwired),
			)
			docLstTAssert(t, res, e)

			if tt.conflict {
				lines := res.lines(docLstTErr)
				mode, legacyURL := slices.Index(lines, wantMode), slices.Index(lines, wantURL)
				if mode >= 0 && legacyURL >= 0 && mode >= legacyURL {
					t.Errorf("mode conflict must precede the legacy URL finding:\n%s", res.errs)
				}
			}
			if protect {
				for _, stream := range [...]docLstTStream{docLstTLog, docLstTErr} {
					for _, line := range res.lines(stream) {
						if strings.Contains(line, "env --write-") || strings.Contains(line, "env --remove") || strings.Contains(line, "remove ANTHROPIC_BASE_URL from ") {
							t.Errorf("%s advises a settings change while migration history is unresolved: %q", stream, line)
						}
					}
				}
			}
		})
	}
}
