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

package config

import (
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestShadowMode(t *testing.T) {
	tests := map[string]struct {
		env       map[string]string
		nilLookup bool
		want      bool
	}{
		"success: literal 1 enables shadow mode": {env: map[string]string{"MODEL_GATEWAY_SHADOW": "1"}, want: true},
		"success: nil lookup is ordinary mode":   {nilLookup: true, want: false},
		"success: unset is ordinary mode":        {env: map[string]string{}, want: false},
		"success: empty is ordinary mode":        {env: map[string]string{"MODEL_GATEWAY_SHADOW": ""}, want: false},
		"success: 0 is ordinary mode":            {env: map[string]string{"MODEL_GATEWAY_SHADOW": "0"}, want: false},
		"success: true is ordinary mode":         {env: map[string]string{"MODEL_GATEWAY_SHADOW": "true"}, want: false},
		"success: TRUE is ordinary mode":         {env: map[string]string{"MODEL_GATEWAY_SHADOW": "TRUE"}, want: false},
		"success: yes is ordinary mode":          {env: map[string]string{"MODEL_GATEWAY_SHADOW": "yes"}, want: false},
		"success: on is ordinary mode":           {env: map[string]string{"MODEL_GATEWAY_SHADOW": "on"}, want: false},
		"success: leading space is ordinary":     {env: map[string]string{"MODEL_GATEWAY_SHADOW": " 1"}, want: false},
		"success: trailing space is ordinary":    {env: map[string]string{"MODEL_GATEWAY_SHADOW": "1 "}, want: false},
		"success: newline is ordinary mode":      {env: map[string]string{"MODEL_GATEWAY_SHADOW": "1\n"}, want: false},
		"success: 01 is ordinary mode":           {env: map[string]string{"MODEL_GATEWAY_SHADOW": "01"}, want: false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var lookup LookupEnv
			if !tt.nilLookup {
				lookup = func(key string) (string, bool) {
					v, ok := tt.env[key]
					return v, ok
				}
			}
			got := ShadowMode.Get(lookup)
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("ShadowMode.Get mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
