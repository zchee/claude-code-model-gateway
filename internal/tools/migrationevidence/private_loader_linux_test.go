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

//go:build linux && !android

package main

import (
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// TestPrivateEvidenceLoader requires, for every case of the source, the loader's outcome on a fresh tree: the
// unchanged source is admitted with the exact record first, and then the one change is refused, except the renamed
// held root, which is admitted through its descriptor with the original record. The loader is supported on Linux
// only; Android, which also carries the linux build tag, is not Linux here.
func TestPrivateEvidenceLoader(t *testing.T) {
	tests := rehEvPrivTRefusalCases()
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := rehEvPrivTNewSourced(t)

			// The admission control: the unchanged source is admitted with the exact record.
			got, ok, err := s.load(t, s.source)
			if !ok {
				return
			}
			if err != nil {
				t.Errorf("readPrivateOriginal refused the unchanged source: %v", err)
			}
			if diff := gocmp.Diff(s.want, got); diff != "" {
				t.Errorf("readPrivateOriginal on the unchanged source (-want +got):\n%s", diff)
			}
			// A failed control may have left something other than the fixture the test built (a link where the
			// record was, a changed mode); the row stops before it calls the unit again or touches a path.
			if t.Failed() {
				t.FailNow()
			}

			source := s.source
			tt.change(t, s, &source)
			got, ok, err = s.load(t, source)
			if !ok {
				return
			}
			switch {
			case !tt.admit && err == nil:
				t.Errorf("readPrivateOriginal admitted the changed source as %+v, want an error", got)
			case tt.admit && err != nil:
				t.Errorf("readPrivateOriginal refused the held root: %v", err)
			case tt.admit:
				if diff := gocmp.Diff(s.want, got); diff != "" {
					t.Errorf("readPrivateOriginal through the held root (-want +got):\n%s", diff)
				}
			}
			if tt.admit {
				s.listsOnlyOriginal(t)
			}
		})
	}
}
