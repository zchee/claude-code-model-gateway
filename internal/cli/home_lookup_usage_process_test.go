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

//go:build process && (darwin || linux)

package cli_test

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestUsageAndCommandsUseLookupHome(t *testing.T) {
	tests := map[string]struct {
		args []string
		code int
	}{
		"success: no command":    {},
		"error: unknown command": {args: []string{"unknown-fixture-command"}, code: 1},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newStateConsumerFixture(t)
			pinPath := filepath.Join(f.goHome, "pins.json")
			stateAdmissionWrite(t, pinPath, `{"opus":"fixture-lookup-home-opus"}`, 0o600)
			p := f.process()
			p.Home = func() (string, error) { return "", errors.New("no process home") }
			p.Lookup = func(key string) (string, bool) {
				if key == "HOME" {
					return f.home, true
				}
				return "", false
			}
			pin := runStateConsumer(t.Context(), []string{"pin"}, strings.NewReader(""), p)
			if pin.status != 0 || pin.stderr != "" || !strings.Contains(pin.stdout, "opus: fixture-lookup-home-opus ") {
				t.Fatalf("pin did not read the lookup HOME's defaults: %+v", pin)
			}
			usage := runStateConsumer(t.Context(), tc.args, strings.NewReader(""), p)
			if diff := gocmp.Diff(tc.code, usage.status); diff != "" || usage.stderr != "" {
				t.Errorf("usage exit code (-want +got): %s; stderr=%q", diff, usage.stderr)
			}
			for _, path := range []string{pinPath, filepath.Join(f.goHome, "catalog.json"), filepath.Join(f.goHome, "context-window.json")} {
				if !strings.Contains(usage.stdout, path) {
					t.Errorf("usage lacks %s: %q", path, usage.stdout)
				}
			}
		})
	}
}
