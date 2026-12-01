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

// TestLegacyDefinitionInventory decides which definitions of the retired endpoint are found and how each is
// placed in its project's chain: process environment, then the project's local and shared settings, then
// the user settings, for the current project first and then every recorded project. Every row has a clean
// hosts file and no read error.
func TestLegacyDefinitionInventory(t *testing.T) {
	const (
		local  = docITCurrent + docITLocal
		shared = docITCurrent + docITShared
	)
	tests := map[string]docITCase{
		"success: no registry and no definitions": {
			// Catches an inventory that invents findings or creates the registry while reading it.
		},
		"success: process definition is effective": {
			// Catches an inventory that reads settings files only.
			env:      map[string]string{"ANTHROPIC_BASE_URL": docITLegacyURL},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITProcess, "")},
		},
		"success: local definition is effective": {
			// Catches an inventory that skips the project's local settings.
			files:    map[string]string{local: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKLocal, local)},
		},
		"success: shared definition is effective when no local file exists": {
			// Catches an inventory that skips the project's shared settings.
			files:    map[string]string{shared: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKShared, shared)},
		},
		"success: user definition is effective when the project defines none": {
			// Catches an inventory that skips the user settings.
			files:    map[string]string{docITUser: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKUser, docITUser)},
		},
		"success: shared definition under a local default URL is shadowed": {
			// Catches an inventory that checks only the effective URL, or labels a shadowed definition effective.
			files:    map[string]string{local: docITSettings(docITDefaultURL), shared: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKShared, shared)},
		},
		"success: user definition under a local default URL is shadowed": {
			// Catches an inventory that stops at the first definition of the chain.
			files:    map[string]string{local: docITSettings(docITDefaultURL), docITUser: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKUser, docITUser)},
		},
		"success: local definition under a process value is shadowed": {
			// Catches an inventory that ranks settings files above the process environment.
			env:      map[string]string{"ANTHROPIC_BASE_URL": docITDefaultURL},
			files:    map[string]string{local: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKLocal, local)},
		},
		"success: process and local definitions are both reported in chain order": {
			// Catches an inventory that reports only the winner when the winner is itself legacy.
			env:   map[string]string{"ANTHROPIC_BASE_URL": docITLegacyURL},
			files: map[string]string{local: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{
				docITEffective(docITCurrent, docITProcess, ""),
				docITShadowed(docITCurrent, docITKLocal, local),
			},
		},
		"success: registered project local definition": {
			// Catches an inventory limited to the current project.
			files:    map[string]string{"p1" + docITLocal: docITSettings(docITLegacyURL)},
			recorded: []string{"p1"},
			wantURLs: []docITWant{docITEffective("p1", docITKLocal, "p1"+docITLocal)},
		},
		"success: registered project with only shared settings": {
			// Catches an inventory that lists registered projects through the locally wired registrations,
			// which leave out a project whose only definition is in its shared settings.
			files:    map[string]string{"p1" + docITShared: docITSettings(docITLegacyURL)},
			recorded: []string{"p1"},
			wantURLs: []docITWant{docITEffective("p1", docITKShared, "p1"+docITShared)},
		},
		"success: registered shared definition under its own local default URL is shadowed": {
			// Catches an inventory that ranks a registered project's files against the current project's.
			files:    map[string]string{"p1" + docITLocal: docITSettings(docITDefaultURL), "p1" + docITShared: docITSettings(docITLegacyURL)},
			recorded: []string{"p1"},
			wantURLs: []docITWant{docITShadowed("p1", docITKShared, "p1"+docITShared)},
		},
		"success: registered local definition under a process value is shadowed": {
			// Catches an inventory that leaves the process environment out of a registered project's chain.
			env:      map[string]string{"ANTHROPIC_BASE_URL": docITDefaultURL},
			files:    map[string]string{"p1" + docITLocal: docITSettings(docITLegacyURL)},
			recorded: []string{"p1"},
			wantURLs: []docITWant{docITShadowed("p1", docITKLocal, "p1"+docITLocal)},
		},
		"success: registered projects keep recorded order after the current project": {
			// Catches an inventory that sorts projects or examines the current project last.
			files: map[string]string{
				"p2" + docITLocal: docITSettings(docITLegacyURL),
				"p1" + docITLocal: docITSettings(docITLegacyURL),
				local:             docITSettings(docITLegacyURL),
			},
			recorded: []string{"p2", "p1"},
			wantURLs: []docITWant{
				docITEffective(docITCurrent, docITKLocal, local),
				docITEffective("p2", docITKLocal, "p2"+docITLocal),
				docITEffective("p1", docITKLocal, "p1"+docITLocal),
			},
		},
		"success: missing registered directory contributes nothing": {
			// Catches an inventory that fails or reports on a recorded project whose directory is gone.
			recorded: []string{"gone"},
		},
		"success: current project recorded again is reported once": {
			// Catches an inventory that does not deduplicate the same file and source.
			files:    map[string]string{local: docITSettings(docITLegacyURL)},
			recorded: []string{docITCurrent},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKLocal, local)},
		},
		"success: process definition is reported once with a registered project": {
			// Catches an inventory that repeats the process finding for every project.
			env:      map[string]string{"ANTHROPIC_BASE_URL": docITLegacyURL},
			dirs:     []string{"p1"},
			recorded: []string{"p1"},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITProcess, "")},
		},
		"success: user definition effective in both projects is reported once": {
			// Catches an inventory that repeats the shared user file once per project.
			files:    map[string]string{docITUser: docITSettings(docITLegacyURL)},
			dirs:     []string{"p1"},
			recorded: []string{"p1"},
			wantURLs: []docITWant{docITAnyProject(docITEffective(docITCurrent, docITKUser, docITUser))},
		},
		"success: user definition shadowed here and effective in a registered project is reported in each state": {
			// Catches deduplication by file alone, which hides the registered project's different result.
			files:    map[string]string{local: docITSettings(docITDefaultURL), docITUser: docITSettings(docITLegacyURL)},
			dirs:     []string{"p1"},
			recorded: []string{"p1"},
			wantURLs: []docITWant{
				docITShadowed(docITCurrent, docITKUser, docITUser),
				docITEffective("p1", docITKUser, docITUser),
			},
		},
		"success: settings below the Claude config override are not user settings": {
			// Catches an inventory that prefers settings.json below CLAUDE_CONFIG_DIR when that file exists and
			// falls back to the home settings otherwise; user settings live below the home whatever the override says.
			files: map[string]string{"claude-config/settings.json": docITSettings(docITLegacyURL)},
		},
		"success: shared definition above a user definition is effective and the user one shadowed": {
			// Catches an inventory that ranks user settings above the project's shared settings.
			files: map[string]string{shared: docITSettings(docITLegacyURL), docITUser: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{
				docITEffective(docITCurrent, docITKShared, shared),
				docITShadowed(docITCurrent, docITKUser, docITUser),
			},
		},
		"success: shared definition under a foreign local URL is shadowed": {
			// Catches an inventory that lets only gateway-owned values win over a lower definition.
			files:    map[string]string{local: docITSettings("https://proxy.example.invalid/v1"), shared: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKShared, shared)},
		},
		"success: shared definition under an empty local URL is shadowed": {
			// Catches an inventory that treats an explicitly empty string as no definition.
			files:    map[string]string{local: docITSettings(""), shared: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITShadowed(docITCurrent, docITKShared, shared)},
		},
		"success: shared definition under a local file without the key is effective": {
			// Catches an inventory that counts any existing settings file as a definition.
			files:    map[string]string{local: "{}\n", shared: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKShared, shared)},
		},
		"success: shared definition under local settings that are a list is effective": {
			// Catches an inventory that rejects a valid settings document whose root is not an object, instead of
			// finding no env member in it.
			files:    map[string]string{local: "[]\n", shared: docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKShared, shared)},
		},
		"success: local definition after a byte-order mark is effective": {
			// Catches an inventory that does not skip one leading byte-order mark, as the settings reader does.
			files:    map[string]string{local: "\ufeff" + docITSettings(docITLegacyURL)},
			wantURLs: []docITWant{docITEffective(docITCurrent, docITKLocal, local)},
		},
		"success: the URL under another env key is no definition": {
			// Catches an inventory that searches the document text instead of reading env.ANTHROPIC_BASE_URL.
			files: map[string]string{local: `{"env":{"NOTE":"http://api.anthropic.com"}}` + "\n"},
		},
		"success: the key outside env is no definition": {
			// Catches an inventory that reads ANTHROPIC_BASE_URL from the document root instead of from env.
			files: map[string]string{local: `{"ANTHROPIC_BASE_URL":"http://api.anthropic.com"}` + "\n"},
		},
		"success: process URL with a trailing slash is not legacy": {
			// Catches an inventory that normalizes the process value while comparing file values exactly.
			env: map[string]string{"ANTHROPIC_BASE_URL": docITLegacyURL + "/"},
		},
		"success: URL with a trailing slash is not legacy": {
			// Catches a comparison that normalizes the URL instead of comparing it exactly.
			files: map[string]string{local: docITSettings(docITLegacyURL + "/")},
		},
		"success: URL with an upper-case host is not legacy": {
			// Catches a case-insensitive comparison of the URL.
			files: map[string]string{local: docITSettings("http://API.ANTHROPIC.COM")},
		},
	}
	docITRun(t, tests)
}
