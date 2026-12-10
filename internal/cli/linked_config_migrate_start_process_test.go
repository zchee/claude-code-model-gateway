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

package cli_test

import (
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zchee/claude-model-gateway/internal/cli"
	"github.com/zchee/claude-model-gateway/internal/migrate"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

func TestConfigLinkMigrationStart(t *testing.T) {
	tests := map[string]struct{ linked bool }{
		"success: direct configuration": {},
		"success: linked configuration": {linked: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			f := newConfigLinkHome(t, tc.linked)
			f.legacyInstall(t, true)
			configLinkRunMigrationStart(t, f, tc.linked)
		})
	}
}

func configLinkRunMigrationStart(t *testing.T, f configLinkHome, linked bool) {
	t.Helper()
	var out, stderr bytes.Buffer
	var generation string
	var launches int
	// Keep real historical journal and install effects, but report a synthetic
	// old-layout lifetime rather than invoking a current service with legacy state.
	effects := migrate.Effects{
		Start: func(_ context.Context, requested, _ string) error {
			launches++
			generation = requested
			return nil
		},
		Observe: func(_ context.Context, requested, _ string) (string, procinfo.Record, error) {
			switch {
			case generation == "":
				return "absent", procinfo.Record{}, nil
			case requested != generation:
				return "foreign", procinfo.Record{}, nil
			default:
				return "serving", procinfo.Record{Generation: generation}, nil
			}
		},
		Stop: func(context.Context, procinfo.Record) error {
			return errors.New("successful historical start must not stop its fixture")
		},
	}
	code := cli.RunHistoricalMigrationWithEffectsForTest(t.Context(), []string{"--start", "--sessions-closed"}, &out, &stderr, f.process(), effects)
	if code != 0 || !strings.Contains(out.String(), "migration committed: start\n") {
		t.Fatalf("historical start (linked=%t): exit=%d stdout=%q stderr=%q", linked, code, &out, &stderr)
	}
	if strings.Contains(stderr.String(), "migration failed; changes rolled back") {
		t.Errorf("historical start reported automatic rollback: %q", &stderr)
	}
	if committed := configLinkMigrationGeneration(t, f); launches != 1 || generation != committed {
		t.Errorf("historical starts=%d, generation=%q; want one start for journal generation %q", launches, generation, committed)
	}
	configLinkBytes(t, filepath.Join(f.gateway, "bin", "model-gateway"), configLinkFile(t, f.source, 0o700), 0o755)
	configLinkAbsent(t, filepath.Join(f.physical, "claude-model-gateway"))
	configLinkAbsent(t, f.serveInvocations())
}

func configLinkMigrationGeneration(t *testing.T, f configLinkHome) string {
	t.Helper()
	_, manifest, events := configLinkPublishedJournal(t, f)
	state, err := migrate.InspectJournal([]byte(manifest), []byte(events))
	if err != nil || state.Phase != "committed" || state.EndState != "start" || state.ProjectDir != f.project || state.Torn {
		t.Fatalf("migration journal state=%+v err=%v; want a complete start commit for %s", state, err, f.project)
	}
	for line := range strings.SplitSeq(strings.TrimSuffix(events, "\n"), "\n") {
		var event struct {
			Action     string  `json:"action"`
			Op         string  `json:"op"`
			Generation *string `json:"generation"`
		}
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("decode migration event: %v", err)
		}
		if event.Action == "done" && event.Op == "start" && event.Generation != nil && *event.Generation != "" {
			return *event.Generation
		}
	}
	t.Fatal("committed journal has no completed start generation")
	return ""
}
