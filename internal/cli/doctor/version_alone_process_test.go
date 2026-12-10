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
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestDoctorNodeServingVersionAlone keeps the Go comparisons applicable by
// reading the listing on a port the proven Node holder does not own. Only the
// serving version changes between the rows; the listing matches in both. A
// current version still does not make the installed Go gateway ready: the
// proven Node holder keeps the public listener, so readiness reads legacy-node.
func TestDoctorNodeServingVersionAlone(t *testing.T) {
	tests := map[string]struct {
		version         string
		readiness       string
		code            int
		versionMismatch bool
	}{
		"error: stale serving version alone fails": {
			version: docLstTStaleVersion, readiness: "serving-version-mismatch", code: 1, versionMismatch: true,
		},
		"success: current serving version passes": {
			version: docCliTVersion, readiness: "legacy-node", code: 0,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// Use the same health document in both rows except for its two version fields.
			world := docLstTArrange(t, docLstTScene{
				kind:    docLstTNodeSplit,
				journal: docLstTNoJournal,
				health:  strings.ReplaceAll(docLstTStaleHealth, docLstTQ(docLstTStaleVersion), docLstTQ(tt.version)),
				models:  docLstTMatchingListing,
			})
			listing := world.f.listing
			healthBefore := listing.count("GET /healthz")
			modelsBefore := listing.count("GET /v1/models")
			res, ok := world.run(t)
			if !ok {
				return
			}

			gotRequests := map[string]int{
				"GET /healthz":   listing.count("GET /healthz") - healthBefore,
				"GET /v1/models": listing.count("GET /v1/models") - modelsBefore,
			}
			if diff := gocmp.Diff(map[string]int{"GET /healthz": 1, "GET /v1/models": 1}, gotRequests); diff != "" {
				t.Errorf("requests to listing port :%s during doctor (-want +got):\n%s", world.listingPort, diff)
			}

			want := world.facts().expect(docLstTCell{code: tt.code, versionFail: tt.versionMismatch}).with(docLstTLog,
				"serving shim version: "+tt.version,
				"Codex readiness: "+tt.readiness,
				"wiring: effective project settings.local.json ("+world.f.localSettingsPath()+") [model-gateway]",
			)
			docLstTAssert(t, res, want)
		})
	}
}
