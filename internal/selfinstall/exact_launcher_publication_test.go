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
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestPublishSessionStartPreservesExactLauncher(t *testing.T) {
	tests := map[string]struct{ updater bool }{
		"success: command exists before publication": {},
		"success: updater exists before publication": {updater: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := cpeTNewHome(t)
			p := legacyTestPluginPublication(h)
			resolver := h.resolver()
			existing, kind := h.launcher, cpeTGoCommand
			if tt.updater {
				existing, kind = h.updater, cpeTGoUpdater
			}
			h.place(t, existing, kind)
			before := cpeTStat(t, existing)

			var got SessionStartResult
			if err := cpeTWithEligibleHomeCall(t, t.Context(), resolver, func(ctx context.Context) error {
				var err error
				got, err = PublishSessionStart(ctx, resolver, p)
				return err
			}); err != nil {
				t.Fatalf("publish with an exact existing launcher: %v", err)
			}
			if diff := gocmp.Diff(before, cpeTStat(t, existing)); diff != "" {
				t.Errorf("existing launcher changed (-before +after):\n%s", diff)
			}
			want := SessionStartResult{BreadcrumbPath: h.breadcrumb, BreadcrumbWritten: true}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("publication result (-want +got):\n%s", diff)
			}
			images, err := PublisherFiles(p)
			if err != nil {
				t.Fatalf("render expected publication: %v", err)
			}
			for _, image := range images {
				entry := cpeTStat(t, image.Path)
				if entry.Mode != 0o600 || entry.Digest != sinsTDigest(image.Data) {
					t.Errorf("published %s does not match the expected private regular file", image.Path)
				}
			}
		})
	}
}
