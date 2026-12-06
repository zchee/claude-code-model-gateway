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

//go:build unix

package migrate_test

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/cli"
)

// TestEffectObserverZeroPublicPort pins that migrate --rollback configured with public port zero is refused before it
// writes anything: exit status 1, nothing on stdout, the refusal on stderr, and the complete inventory of the fixture's
// directory (path, kind, mode, size, digest and link target of every entry) the same after the run as before it. The
// engine commits the journal first, so that the configured port is the only reason left to refuse the rollback.
func TestEffectObserverZeroPublicPort(t *testing.T) {
	tests := map[string]struct {
		layout seamTLayout
	}{
		"error: migrate --rollback with public port zero is refused and writes nothing": {
			layout: seamTLayout{shape: seamTRegistered, endState: "keep-stopped", marker: true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := seamTNewFixture(t, filepath.Join(seamTTempDir(t), "case"), tt.layout)
			if out := seamTForward(t, f, nil, f.effects()); out.Code != 0 {
				t.Fatalf("forward run before the rollback: %+v", out)
			}
			if _, err := seamTEvents(f); err != nil {
				t.Fatalf("events before the rollback: %v", err)
			}
			before, err := seamTInventory(f.dir, nil)
			if err != nil {
				t.Fatalf("inventory before: %v", err)
			}
			p := f.process(&seamTInput{port: "0"})
			got := seamTRunToEnd(t, nil, "migrate --rollback with public port zero", func(ctx context.Context, out, errOut io.Writer) int {
				return cli.RunProcessContext(ctx, []string{"model-gateway", "migrate", "--rollback"}, strings.NewReader(""), out, errOut, p)
			})
			if got.Code != 1 || got.Stdout != "" || got.Stderr == "" {
				t.Errorf("migrate --rollback with %s=0: %+v, want exit status 1 (a refusal), no stdout and the refusal on stderr", seamTPortName, got)
			}
			after, err := seamTInventory(f.dir, nil)
			if err != nil {
				t.Fatalf("inventory after: %v", err)
			}
			if diff := gocmp.Diff(before, after); diff != "" {
				t.Errorf("migrate --rollback with %s=0 changed the home (-before +after):\n%s", seamTPortName, diff)
			}
		})
	}
}
