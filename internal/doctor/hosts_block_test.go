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

// TestHostsBlockFixtureOnly decides which hosts files prove the Node-managed block. Every row names only a
// fixture override and expects HostsFile to report that override; a reported path that changes is caught, a
// hidden read of another file is not. No row holds wiring, so every row also expects no URL finding.
func TestHostsBlockFixtureOnly(t *testing.T) {
	tests := map[string]docITCase{
		"success: loopback IPv4 mapping between ordered markers": {
			// Catches a detector that never recognizes the block it is meant to find.
			hosts:     docITHostsText(docITStart, "127.0.0.1 api.anthropic.com", docITEnd),
			wantBlock: true,
		},
		"success: loopback IPv6 mapping between ordered markers": {
			// Catches a detector that accepts only the IPv4 loopback address.
			hosts:     docITHostsText(docITStart, "::1 api.anthropic.com", docITEnd),
			wantBlock: true,
		},
		"success: host name in another case": {
			// Catches a case-sensitive comparison of the host name.
			hosts:     docITHostsText(docITStart, "127.0.0.1 API.Anthropic.COM", docITEnd),
			wantBlock: true,
		},
		"success: host name with one final dot": {
			// Catches a comparison that does not allow the optional final dot.
			hosts:     docITHostsText(docITStart, "127.0.0.1 api.anthropic.com.", docITEnd),
			wantBlock: true,
		},
		"success: host name after an alias, separated by tabs": {
			// Catches a detector that reads only the first name of a mapping line, or splits fields on spaces
			// alone although hosts fields are separated by any blanks.
			hosts:     docITHostsText(docITStart, "127.0.0.1\tlocalhost\tapi.anthropic.com", docITEnd),
			wantBlock: true,
		},
		"success: mapping with a trailing comment attached to the host name": {
			// Catches a detector that splits fields before dropping the text after '#', which leaves the host
			// name with the comment attached.
			hosts:     docITHostsText(docITStart, "127.0.0.1 api.anthropic.com# managed", docITEnd),
			wantBlock: true,
		},
		"success: block among other entries": {
			// Catches a detector that requires the block to be the whole file.
			hosts:     docITHostsText("127.0.0.1 localhost", "::1 localhost", docITStart, "127.0.0.1 api.anthropic.com", docITEnd, "10.0.0.5 build.internal"),
			wantBlock: true,
		},
		"success: clean file is no block and no error": {
			// Catches a detector that cannot tell a readable clean file from an unreadable one.
			hosts: docITHostsText("127.0.0.1 localhost", "::1 localhost"),
		},
		"success: unmarked mapping alone is no block": {
			// Catches a detector that counts any loopback mapping as the managed block.
			hosts: docITHostsText("127.0.0.1 localhost", "127.0.0.1 api.anthropic.com"),
		},
		"success: reversed markers around the mapping are no block": {
			// Catches a detector that accepts the markers in either order.
			hosts: docITHostsText(docITEnd, "127.0.0.1 api.anthropic.com", docITStart),
		},
		"success: start marker alone is no block": {
			// Catches a detector that does not require the end marker.
			hosts: docITHostsText(docITStart, "127.0.0.1 api.anthropic.com"),
		},
		"success: end marker alone is no block": {
			// Catches a detector that does not require the start marker.
			hosts: docITHostsText("127.0.0.1 api.anthropic.com", docITEnd),
		},
		"success: mapping before the start marker is no block": {
			// Catches a detector that scans from the start of the file up to the end marker.
			hosts: docITHostsText("127.0.0.1 api.anthropic.com", docITStart, docITEnd),
		},
		"success: truncated start marker is no block": {
			// Catches a detector that recognizes the start marker by a prefix.
			hosts: docITHostsText(docITStart[:len(docITStart)-1], "127.0.0.1 api.anthropic.com", docITEnd),
		},
		"success: truncated end marker is no block": {
			// Catches a detector that recognizes the end marker by a prefix.
			hosts: docITHostsText(docITStart, "127.0.0.1 api.anthropic.com", docITEnd[:len(docITEnd)-1]),
		},
		"success: another loopback address between markers is no block": {
			// Catches a detector that accepts the whole 127.0.0.0/8 range instead of 127.0.0.1.
			hosts: docITHostsText(docITStart, "127.0.0.2 api.anthropic.com", docITEnd),
		},
		"success: host name inside a trailing comment is no block": {
			// Catches a detector that turns '#' into a separator and reads the comment's words as aliases.
			hosts: docITHostsText(docITStart, "127.0.0.1 localhost # api.anthropic.com", docITEnd),
		},
		"success: mapping after the end marker is no block": {
			// Catches a detector that looks for the mapping anywhere once both markers exist.
			hosts: docITHostsText(docITStart, docITEnd, "127.0.0.1 api.anthropic.com"),
		},
		"success: non-loopback mapping between markers is no block": {
			// Catches a detector that accepts any address for the host.
			hosts: docITHostsText(docITStart, "10.1.2.3 api.anthropic.com", docITEnd),
		},
		"success: commented mapping between markers is no block": {
			// Catches a detector that matches the address and the host name anywhere in the line text.
			hosts: docITHostsText(docITStart, "# 127.0.0.1 api.anthropic.com", docITEnd),
		},
		"success: host name with two final dots is no block": {
			// Catches a comparison that strips every final dot instead of one.
			hosts: docITHostsText(docITStart, "127.0.0.1 api.anthropic.com..", docITEnd),
		},
		"success: another host name under the same domain is no block": {
			// Catches a suffix or substring match on the host name.
			hosts: docITHostsText(docITStart, "127.0.0.1 xapi.anthropic.com", docITEnd),
		},
		"success: missing override is no block and no error": {
			// Catches a detector that reports a missing override as unreadable, or that reports another hosts
			// path in HostsFile; a hidden read of another file that leaves HostsFile unchanged is not caught here.
			hosts: docITMissing,
		},
		"error: override that cannot be read is an error, not a clean file": {
			// Catches a detector that treats every read failure as absence.
			hosts:   docITDirectory,
			wantErr: true,
		},
	}
	docITRun(t, tests)
}
