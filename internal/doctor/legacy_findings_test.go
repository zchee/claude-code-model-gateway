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

package doctor_test

import "testing"

// TestLegacyCompatibilityFindings decides the two findings independently, over every state of the hosts
// fixture, and what an incomplete observation does: the error is returned with every finding that could
// still be proved, and a definition below a failed higher-precedence read is never called effective.
func TestLegacyCompatibilityFindings(t *testing.T) {
	const (
		local  = docITCurrent + docITLocal
		shared = docITCurrent + docITShared
	)
	block := docITHostsText("127.0.0.1 localhost", docITStart, "127.0.0.1 api.anthropic.com", docITEnd)
	clean := docITHostsText("127.0.0.1 localhost")
	unmarked := docITHostsText("127.0.0.1 localhost", "127.0.0.1 api.anthropic.com")
	shadowedHere := map[string]string{local: docITSettings(docITDefaultURL), shared: docITSettings(docITLegacyURL)}
	sharedOnly := map[string]string{"p1" + docITShared: docITSettings(docITLegacyURL)}

	tests := map[string]docITCase{
		"success: neither finding": {
			// Catches an inspection that reports a finding for default wiring and a clean hosts file.
			hosts: clean,
			files: map[string]string{local: docITSettings(docITDefaultURL)},
		},
		"success: hosts block only": {
			// Catches an inspection that derives a URL finding from the hosts block.
			hosts:     block,
			files:     map[string]string{local: docITSettings(docITDefaultURL)},
			wantBlock: true,
		},
		"success: shadowed current-project URL only": {
			// Catches an inspection that derives the hosts finding from a legacy URL.
			hosts:    clean,
			files:    shadowedHere,
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKShared, shared)},
		},
		"success: hosts block and registered shared-only URL together": {
			// Catches an inspection that stops at the first finding or folds both into one.
			hosts:     block,
			files:     sharedOnly,
			recorded:  []string{"p1"},
			wantBlock: true,
			wantURLs:  []docITWant{docITEffective("p1", docITKShared, "p1"+docITShared)},
		},
		"success: unmarked hosts mapping with a shadowed current-project URL": {
			// Catches an inspection that counts an unmarked mapping as the block when a URL finding exists.
			hosts:    unmarked,
			files:    shadowedHere,
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKShared, shared)},
		},
		"success: missing hosts override with a registered shared-only URL": {
			// Catches an inspection that turns a missing override into an error or drops the URL finding.
			hosts:    docITMissing,
			files:    sharedOnly,
			recorded: []string{"p1"},
			wantURLs: []docITWant{docITEffective("p1", docITKShared, "p1"+docITShared)},
		},
		"error: unreadable hosts override keeps the URL finding": {
			// Catches an inspection that abandons the wiring inventory after the hosts read fails.
			hosts:    docITDirectory,
			files:    sharedOnly,
			recorded: []string{"p1"},
			wantURLs: []docITWant{docITEffective("p1", docITKShared, "p1"+docITShared)},
			wantErr:  true,
		},
		"error: unreadable local file above a shared URL leaves its precedence unknown and keeps the hosts block": {
			// Catches an inspection that treats the failed higher read as absence and calls the shared URL effective,
			// or that drops a proven hosts block when a wiring read fails.
			hosts:     block,
			files:     map[string]string{local: docITDirectory, shared: docITSettings(docITLegacyURL)},
			wantBlock: true,
			wantURLs:  []docITWant{docITUnknown(docITCurrent, docITKShared, shared)},
			wantErr:   true,
		},
		"error: unreadable local file above a shared default URL keeps the user URL shadowed": {
			// Catches an inspection whose uncertainty stays once set: whatever the unreadable local file holds, the
			// shared definition below it wins over the user definition.
			hosts:    clean,
			files:    map[string]string{local: docITDirectory, shared: docITSettings(docITDefaultURL), docITUser: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKUser, docITUser)},
			wantErr:  true,
		},
		"error: undecodable local file above a shared URL leaves its precedence unknown": {
			// Catches an inspection that skips a settings file it cannot decode as if it held no definition.
			hosts:    clean,
			files:    map[string]string{local: "{\n", shared: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITUnknown(docITCurrent, docITKShared, shared)},
			wantErr:  true,
		},
		"error: unreadable shared file below a local default URL keeps the user URL shadowed": {
			// Catches an inspection that marks every definition below any failed read as unknown, although a
			// definite higher definition already wins.
			hosts:    clean,
			files:    map[string]string{local: docITSettings(docITDefaultURL), shared: docITDirectory, docITUser: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKUser, docITUser)},
			wantErr:  true,
		},
		"error: unreadable shared file below a local URL keeps it effective": {
			// Catches an inspection that lets a failed lower read cast doubt on the winner above it.
			hosts:    clean,
			files:    map[string]string{local: docITSettings(docITLegacyURL), shared: docITDirectory},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKLocal, local)},
			wantErr:  true,
		},
		"error: process value above an unreadable local file keeps the shared URL shadowed": {
			// Catches an inspection that does not count the process environment as a definite winner.
			hosts:    clean,
			env:      map[string]string{"ANTHROPIC_BASE_URL": docITDefaultURL},
			files:    map[string]string{local: docITDirectory, shared: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKShared, shared)},
			wantErr:  true,
		},
		"error: unreadable registry keeps the current project's findings": {
			// Catches an inspection that abandons the whole inventory when the registry cannot be read.
			hosts:    clean,
			files:    map[string]string{local: docITSettings(docITLegacyURL), docITRegistry: docITDirectory},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKLocal, local)},
			wantErr:  true,
		},
		"error: undecodable registry keeps the current project's findings": {
			// Catches an inspection that treats an undecodable registry as empty, or abandons the inventory.
			hosts:    clean,
			files:    map[string]string{local: docITSettings(docITLegacyURL), docITRegistry: "{\n"},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKLocal, local)},
			wantErr:  true,
		},
		"error: unreadable registered local file above its shared URL leaves its precedence unknown": {
			// Catches an inspection that applies the unknown state only to the current project, or that stops at
			// the first recorded project with a failed read and loses the later project's finding.
			hosts: clean,
			files: map[string]string{
				"p1" + docITLocal:  docITDirectory,
				"p1" + docITShared: docITSettings(docITLegacyURL),
				"p2" + docITLocal:  docITSettings(docITLegacyURL),
			},
			recorded: []string{"p1", "p2"},
			wantURLs: []docITWant{
				docITUnknown("p1", docITKShared, "p1"+docITShared),
				docITEffective("p2", docITKLocal, "p2"+docITLocal),
			},
			wantErr: true,
		},
		"error: one user URL is unknown, shadowed and effective in three chains": {
			// Catches deduplication that compares Effective alone and merges unknown with known-shadowed, and an
			// inspection that drops a missing recorded directory's whole chain: such a project has no project
			// files, but the user file still belongs to its chain.
			hosts:    clean,
			files:    map[string]string{local: docITDirectory, "p1" + docITLocal: docITSettings(docITDefaultURL), docITUser: docITSettings(docITLegacyURL)},
			recorded: []string{"p1", "gone"},
			wantURLs: []docITWant{
				docITUnknown(docITCurrent, docITKUser, docITUser),
				docITShadowed("p1", docITKUser, docITUser),
				docITEffective("gone", docITKUser, docITUser),
			},
			wantErr: true,
		},
		"error: user URL unknown here and effective in a registered project is reported in each state": {
			// Catches deduplication that hides a registered project's definite result behind an unknown one.
			hosts:    clean,
			files:    map[string]string{local: docITDirectory, docITUser: docITSettings(docITLegacyURL)},
			dirs:     []string{"p1"},
			recorded: []string{"p1"},
			wantURLs: []docITWant{
				docITUnknown(docITCurrent, docITKUser, docITUser),
				docITEffective("p1", docITKUser, docITUser),
			},
			wantErr: true,
		},
	}
	docITRun(t, tests)
}
