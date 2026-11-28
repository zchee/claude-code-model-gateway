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

package contextwindow_test

import (
	"maps"
	"testing"

	"golang.org/x/sys/unix"
)

// TestWindowOrderingAndFailure checks the order of the batch: tokens are read as JavaScript numbers, a repeated
// option keeps its last value, the saved object keeps the saved order and appends new keys, and every pair is
// validated before any registered project is touched. Projects are enumerated only when the saved Claude window
// differs from the previously resolved one. A failure to read the saved windows, to enumerate or to synchronize
// projects, or to write the state exits 1 with one diagnostic and without the saved or restart lines; project changes
// made before it stay in place and are reported, and the same command then completes once the cause is gone.
func TestWindowOrderingAndFailure(t *testing.T) {
	failed := func(log ...string) ctxwTExpect { return ctxwTExpect{status: 1, oneDiagnostic: true, log: log} }
	tests := map[string]struct {
		files    map[string]string
		projects []string
		// oversize makes any enumeration of registered projects fail.
		oversize bool
		tokens   []string
		want     ctxwTExpect
	}{
		// Catches an exponent spelling refused or saved as text.
		"success: an exponent spelling is a whole count": {
			tokens: []string{"--codex", "2e5"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeDefault, ctxwTCodex200k, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"codex\": 200000\n}\n",
			},
		},
		// Catches a whole count with a zero fraction refused or saved as text.
		"success: a zero fraction is a whole count": {
			tokens: []string{"--codex", "200000.0"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeDefault, ctxwTCodex200k, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"codex\": 200000\n}\n",
			},
		},
		// Catches the first of two repeated options winning.
		"success: a repeated option keeps its last value": {
			tokens: []string{"--grok", "300000", "--grok", "200000"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeDefault, ctxwTCodexDefault, ctxwTGrok200k, ctxwTRestart},
				state: "{\n  \"grok\": 200000\n}\n",
			},
		},
		// Catches keys written in alphabetical order instead of saved order followed by new keys.
		"success: a new key follows the saved keys": {
			files:  map[string]string{ctxwTStateFile: `{"grok":200000}`},
			tokens: []string{"--codex", "full"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeDefault, ctxwTCodexFull, ctxwTGrok200k, ctxwTRestart},
				state: "{\n  \"grok\": 200000,\n  \"codex\": \"full\"\n}\n",
			},
		},
		// Catches the update applied to the file's own key order instead of the saved settings.
		"success: saved keys are rewritten in the gateway's order": {
			files:  map[string]string{ctxwTStateFile: `{"grok":300000,"codex":"full"}`},
			tokens: []string{"--grok", "200000"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeDefault, ctxwTCodexFull, ctxwTGrok200k, ctxwTRestart},
				state: "{\n  \"codex\": \"full\",\n  \"grok\": 200000\n}\n",
			},
		},
		// Catches the update applied to the file's bytes, which keeps a field the saved settings do not hold.
		"success: an unknown saved field is not carried over": {
			files:  map[string]string{ctxwTStateFile: `{"codex":200000,"note":"x"}`},
			tokens: []string{"--grok", "full"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeDefault, ctxwTCodex200k, ctxwTGrokFull, ctxwTRestart},
				state: "{\n  \"codex\": 200000,\n  \"grok\": \"full\"\n}\n",
			},
		},
		// Catches a project synchronized before a later pair is validated.
		"error: an unsupported compact-at after a Claude cap touches no project": {
			files:    map[string]string{ctxwTProjectLocal: ctxwTWired},
			projects: []string{ctxwTProject},
			tokens:   []string{"--claude", "500000", "--claude-compact-at", "300000"},
			want:     ctxwTExpect{status: 2, diagnostics: "model-gateway: unsupported compactAt.claude: direct compaction maxima are supported for Codex and Grok only; use --claude <tokens|full> for the native window\n"},
		},
		// Catches a project synchronized before a trailing option without its operand is validated.
		"error: a missing operand after a Claude cap touches no project": {
			files:    map[string]string{ctxwTProjectLocal: ctxwTWired},
			projects: []string{ctxwTProject},
			tokens:   []string{"--claude", "500000", "--grok"},
			want:     ctxwTExpect{status: 2, diagnostics: "model-gateway: invalid grok context window \"undefined\": use full or a whole number of tokens from 185000 to 1000000\n"},
		},
		// Catches projects enumerated when the batch returns Claude to the previously resolved window.
		"success: a repeated Claude option that returns to the resolved window never enumerates projects": {
			oversize: true,
			tokens:   []string{"--claude", "500000", "--claude", "full"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaudeFull, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": \"full\"\n}\n",
			},
		},
		// Catches projects synchronized when the saved Claude window does not change.
		"success: an unchanged Claude cap leaves a registered project alone": {
			files: map[string]string{
				ctxwTStateFile:    `{"claude":500000}`,
				ctxwTProjectLocal: ctxwTWired,
			},
			projects: []string{ctxwTProject},
			tokens:   []string{"--codex", "full"},
			want: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaude500k, ctxwTCodexFull, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": 500000,\n  \"codex\": \"full\"\n}\n",
			},
		},
		// Catches an invalid saved compactAt ignored, or answered with a usage status, before a batch.
		"error: an invalid saved compact-at fails the batch without a write": {
			files:  map[string]string{ctxwTStateFile: `{"compactAt":{"claude":1}}`},
			tokens: []string{"--grok", "full"},
			want:   failed(),
		},
		// Catches an invalid saved compactAt ignored when only reporting.
		"error: an invalid saved compact-at fails the report": {
			files: map[string]string{ctxwTStateFile: `{"compactAt":{"claude":1}}`},
			want:  failed(),
		},
		// Catches a failed enumeration taken as no registered project, or ignored, for a changed Claude cap.
		"error: a failed enumeration for a changed Claude cap saves nothing": {
			oversize: true,
			tokens:   []string{"--claude", "500000"},
			want:     failed(),
		},
		// Catches a synchronization failure that drops the report of the project already changed, saves the state,
		// or rolls the earlier project back.
		"error: a synchronization failure keeps and reports the earlier project change": {
			files: map[string]string{
				ctxwTProjectLocal: ctxwTWiredHook,
				ctxwTOtherLocal:   `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:18764"},"disableAllHooks":false,"disableAllHooks":false}`,
			},
			projects: []string{ctxwTProject, ctxwTOtherProject},
			tokens:   []string{"--claude", "500000"},
			want: ctxwTExpect{
				status:        1,
				oneDiagnostic: true,
				log:           []string{"updated autoCompactWindow in {project}"},
				caps:          map[string]any{ctxwTProjectLocal: float64(500000)},
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := ctxwTNew(t)
			for rel, data := range tt.files {
				f.write(t, rel, data)
			}
			if len(tt.projects) != 0 {
				f.register(t, tt.projects...)
			}
			if tt.oversize {
				f.oversizeRegistry(t)
			}
			pinned := f.enumerate(t)
			res, ok := f.run(t, tt.tokens...)
			if !ok {
				return
			}
			f.verify(t, pinned, res, tt.want)
			if tt.want.status == 2 && f.cwdCalls != 0 {
				t.Errorf("Run looked up the working directory %d times before refusing the arguments, want none", f.cwdCalls)
			}
		})
	}

	failures := map[string]struct {
		tokens []string
		first  ctxwTExpect
		replay ctxwTExpect
	}{
		// Catches the project change rolled back or left unreported, the saved or restart line printed after a failed
		// write, a zero status, an empty or doubled diagnostic, the blocking directory moved aside, and a replay that
		// fails or reports the already synchronized project again.
		"error: a state write failure after the project sync keeps the project cap, then the replay saves": {
			tokens: []string{"--claude", "500000"},
			first: ctxwTExpect{
				status:        1,
				oneDiagnostic: true,
				log:           []string{"updated autoCompactWindow in {project}"},
				caps:          map[string]any{ctxwTProjectLocal: float64(500000)},
			},
			replay: ctxwTExpect{
				log:   []string{ctxwTSavedLine, ctxwTClaude500k, ctxwTCodexDefault, ctxwTGrokDefault, ctxwTRestart},
				state: "{\n  \"claude\": 500000\n}\n",
			},
		},
	}
	for name, tt := range failures {
		t.Run(name, func(t *testing.T) {
			f := ctxwTNew(t)
			f.write(t, ctxwTProjectLocal, ctxwTWiredHook)
			f.register(t, ctxwTProject)
			// A directory with an entry where the state file belongs makes the atomic replacement of that file fail.
			f.write(t, ctxwTStateFile+"/occupant", "fixture")
			occupant := ctxwTHoldOccupant(t, f)
			pinned := f.enumerate(t)

			res, ok := f.run(t, tt.tokens...)
			if !ok {
				return
			}
			after, outs := f.verify(t, pinned, res, tt.first)
			if t.Failed() {
				t.Fatalf("the failed run left an unexpected tree or output; the replay is not attempted and the occupant stays")
			}
			f.data[ctxwTProjectLocal] = outs[ctxwTProjectLocal]
			occupant.remove(t)
			// The tree before the replay is the verified tree after the failed run without the two removed names; it
			// is derived, not scanned again without a permitted tree.
			mid := maps.Clone(after)
			delete(mid, ctxwTStateFile+"/occupant")
			delete(mid, ctxwTStateFile)
			delete(f.data, ctxwTStateFile+"/occupant")

			res, ok = f.run(t, tt.tokens...)
			if !ok {
				return
			}
			f.verify(t, mid, res, tt.replay)
		})
	}
}

// ctxwTOccupant holds descriptors, opened before the run and kept until cleanup, on the state directory, on the
// fixture's directory that occupies the state file's name and on that directory's single file, so that the fixture
// removes only the objects it created: an inode held open cannot be freed and reused under the same name.
type ctxwTOccupant struct {
	state, dir, entry int
	dirID             ctxwTID
}

func ctxwTHoldOccupant(t *testing.T, f *ctxwTFixture) *ctxwTOccupant {
	t.Helper()
	state, err := f.openDir(ctxwTStateDir, false, nil)
	if err != nil {
		t.Fatalf("open state directory: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(state) })
	dir, err := unix.Openat(state, "context-window.json", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open occupant directory: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(dir) })
	var st unix.Stat_t
	if err := unix.Fstat(dir, &st); err != nil {
		t.Fatalf("stat occupant directory: %v", err)
	}
	o := &ctxwTOccupant{state: state, dir: dir, dirID: ctxwTNodeOf(&st).ID}
	entry, err := unix.Openat(dir, "occupant", unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open occupant: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(entry) })
	if err := unix.Fstat(entry, &st); err != nil || ctxwTNodeOf(&st).Kind != "file" {
		t.Fatalf("occupant is not the fixture's regular file: %v", err)
	}
	o.entry = entry
	return o
}

// remove unlinks the occupant file and then its directory through the held parents, after checking immediately
// before each unlink that the name still refers to the object the fixture created; any mismatch ends the row.
func (o *ctxwTOccupant) remove(t *testing.T) {
	t.Helper()
	var held, named unix.Stat_t
	if err := unix.Fstat(o.entry, &held); err != nil {
		t.Fatalf("stat held occupant: %v", err)
	}
	if err := unix.Fstatat(o.dir, "occupant", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("stat occupant before removal: %v", err)
	}
	if h, n := ctxwTNodeOf(&held), ctxwTNodeOf(&named); n.Kind != "file" || n.Nlink != 1 || n.ID != h.ID {
		t.Fatalf("the occupant name no longer refers to the held file (%+v, held %+v); the replay is not attempted", n, h)
	}
	if err := unix.Unlinkat(o.dir, "occupant", 0); err != nil {
		t.Fatalf("remove occupant: %v", err)
	}
	if err := unix.Fstatat(o.state, "context-window.json", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatalf("stat occupant directory before removal: %v", err)
	}
	if n := ctxwTNodeOf(&named); n.Kind != "dir" || n.ID != o.dirID {
		t.Fatalf("the state file's name no longer refers to the fixture's directory (%+v); the replay is not attempted", n)
	}
	if err := unix.Unlinkat(o.state, "context-window.json", unix.AT_REMOVEDIR); err != nil {
		t.Fatalf("remove occupant directory: %v", err)
	}
}
