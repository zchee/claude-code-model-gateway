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

package wiring

import (
	json "encoding/json/v2"
	"testing"
)

// wgTHookOp is one exported operation that adds the readiness hook to a wired settings document that lacks it.
type wgTHookOp struct {
	// prepare plants the one document the operation would add the hook to.
	prepare func(t *testing.T, f *wgTFixture)
	// run calls the operation; it returns the document an operation that edits bytes rather than a file emits.
	run func(f *wgTFixture) ([]byte, error)
	// target is the directory and name of the settings file that would receive the hook; a nil directory means
	// the operation returns the document instead of writing a file.
	target func(f *wgTFixture) (*wgTDir, string)
}

// wgTHookOps lists every exported operation of the package that writes the readiness hook: each one either builds
// the hook itself or edits a file through the settings writer, which adds the hook to any document left wired to
// the gateway.
func wgTHookOps() map[string]wgTHookOp {
	local := func(f *wgTFixture) (*wgTDir, string) { return &f.projectClaude, wgTLocal }
	wiredShared := func(t *testing.T, f *wgTFixture) {
		f.projectClaude.create(t, wgTShared, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY":"1"}}`+"\n", 0o600)
	}
	return map[string]wgTHookOp{
		"WriteEnv": {
			prepare: func(*testing.T, *wgTFixture) {},
			run:     func(f *wgTFixture) ([]byte, error) { return nil, f.store.WriteEnv("project", "default", false) },
			target:  local,
		},
		"MigrateLegacy": {
			prepare: wiredShared,
			run: func(f *wgTFixture) ([]byte, error) {
				_, err := f.store.MigrateLegacy()
				return nil, err
			},
			target: local,
		},
		"SyncMode": {
			prepare: wiredShared,
			run: func(f *wgTFixture) ([]byte, error) {
				_, err := f.store.SyncMode(nil, "default")
				return nil, err
			},
			target: local,
		},
		"CleanLegacyEnv": {
			prepare: func(t *testing.T, f *wgTFixture) {
				f.projectClaude.create(t, wgTLocal, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","CLAUDE_CODE_AUTO_COMPACT_WINDOW":"950000"}}`+"\n", 0o600)
			},
			run:    func(f *wgTFixture) ([]byte, error) { return nil, f.store.CleanLegacyEnv() },
			target: local,
		},
		"MigrateReadinessHooks": {
			prepare: func(t *testing.T, f *wgTFixture) { f.homeClaude.create(t, wgTUser, wgTWiredBody, 0o600) },
			run:     func(f *wgTFixture) ([]byte, error) { return nil, f.store.MigrateReadinessHooks() },
			target:  func(f *wgTFixture) (*wgTDir, string) { return &f.homeClaude, wgTUser },
		},
		"SyncPins": {
			prepare: func(t *testing.T, f *wgTFixture) {
				const opus = "ANTHROPIC_DEFAULT_OPUS_MODEL"
				f.store.Pins = Pins{Current: []Entry{{opus, "claude-opus-next"}}, Owned: map[string][]string{opus: {"claude-opus-prior", "claude-opus-next"}}}
				f.projectClaude.create(t, wgTLocal, `{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:49123","`+opus+`":"claude-opus-prior"}}`+"\n", 0o600)
				project, err := json.Marshal(f.project.path)
				if err != nil {
					t.Fatal(err)
				}
				f.gatewayHome.create(t, "wired-projects.json", `{"projects":[`+string(project)+`]}`+"\n", 0o600)
			},
			run: func(f *wgTFixture) ([]byte, error) {
				_, err := f.store.SyncPins()
				return nil, err
			},
			target: local,
		},
		"SyncWindow": {
			prepare: func(t *testing.T, f *wgTFixture) { f.projectClaude.create(t, wgTLocal, wgTWiredBody, 0o600) },
			run: func(f *wgTFixture) ([]byte, error) {
				_, err := f.store.SyncWindow([]string{f.projectClaude.file(wgTLocal)}, nil, new(500000))
				return nil, err
			},
			target: local,
		},
		"SyncReadinessHooks": {
			prepare: func(*testing.T, *wgTFixture) {},
			run: func(f *wgTFixture) ([]byte, error) {
				return f.store.SyncReadinessHooks([]byte(wgTWiredBody), true)
			},
			target: func(*wgTFixture) (*wgTDir, string) { return nil, "" },
		},
	}
}

// TestReadinessHookWriteNeedsAbsoluteGatewayHome decides that an emitted readiness hook always names the absolute
// gateway binary with its single readiness-gate argument. With a relative gateway home an operation that would add
// the hook either refuses with an error and publishes nothing (every settings file keeps its bytes, and a returned
// document carries no readiness entry), or succeeds and emits only hooks naming an absolute spelling of this
// installation's binary; a relative command anywhere, or success without the hook, fails the row. With an absolute
// home the operation succeeds and emits only that form.
func TestReadinessHookWriteNeedsAbsoluteGatewayHome(t *testing.T) {
	tests := map[string]struct {
		op       string
		relative bool
	}{
		// Every relative row catches a writer that stores the relative command and one that succeeds without the
		// hook; a refusal and a correct absolute hook are both accepted.
		// Catches a guard placed only in the automatic paths, so the explicit write still stores the relative command.
		"error: relative home: WriteEnv never stores a relative command": {op: "WriteEnv", relative: true},
		// Catches a guard placed only in the explicit write, so automatic migration still copies the wiring with it.
		"error: relative home: MigrateLegacy never stores a relative command": {op: "MigrateLegacy", relative: true},
		// Catches a guard placed only in the explicit write, reached here through the mode check's migration.
		"error: relative home: SyncMode never stores a relative command": {op: "SyncMode", relative: true},
		// Catches a guard placed only in the explicit write, so the retired-key cleanup still writes it.
		"error: relative home: CleanLegacyEnv never stores a relative command": {op: "CleanLegacyEnv", relative: true},
		// Catches a guard placed only in the explicit write, so the hook migration still edits user settings.
		"error: relative home: MigrateReadinessHooks never stores a relative command": {op: "MigrateReadinessHooks", relative: true},
		// Catches a guard placed only in the explicit write, so a pin update still adds it.
		"error: relative home: SyncPins never stores a relative command": {op: "SyncPins", relative: true},
		// Catches a guard placed only in the explicit write, so a cap update still adds it.
		"error: relative home: SyncWindow never stores a relative command": {op: "SyncWindow", relative: true},
		// Catches a guard placed only in the settings file writer: this operation builds the hook into the
		// returned document without writing a file.
		"error: relative home: SyncReadinessHooks never emits a relative command": {op: "SyncReadinessHooks", relative: true},
		// Each absolute row catches a refusal that also rejects an absolute home, a changed hook form, and a writer
		// that emits a relative entry beside the correct one.
		"success: absolute home: WriteEnv writes the absolute binary":              {op: "WriteEnv"},
		"success: absolute home: MigrateLegacy writes the absolute binary":         {op: "MigrateLegacy"},
		"success: absolute home: SyncMode writes the absolute binary":              {op: "SyncMode"},
		"success: absolute home: CleanLegacyEnv writes the absolute binary":        {op: "CleanLegacyEnv"},
		"success: absolute home: MigrateReadinessHooks writes the absolute binary": {op: "MigrateReadinessHooks"},
		"success: absolute home: SyncPins writes the absolute binary":              {op: "SyncPins"},
		"success: absolute home: SyncWindow writes the absolute binary":            {op: "SyncWindow"},
		"success: absolute home: SyncReadinessHooks emits the absolute binary":     {op: "SyncReadinessHooks"},
	}
	ops := wgTHookOps()
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			op, ok := ops[tt.op]
			if !ok {
				t.Fatalf("no operation %q", tt.op)
			}
			f := wgTNewFixture(t, tt.relative)
			op.prepare(t, f)
			settings := []struct {
				dir  *wgTDir
				name string
			}{{&f.homeClaude, wgTUser}, {&f.projectClaude, wgTLocal}, {&f.projectClaude, wgTShared}}
			before := make([]wgTEntry, len(settings))
			for i, s := range settings {
				before[i] = s.dir.observe(t, s.name, wgTReadBound)
			}

			var emitted []byte
			err := wgTCall(t, func() (err error) {
				emitted, err = op.run(f)
				return err
			})
			if err != nil {
				if !tt.relative {
					t.Fatalf("%s with an absolute gateway home: %v", tt.op, err)
				}
				t.Logf("refused: %v", err)
				for i, s := range settings {
					s.dir.unchanged(t, s.name, before[i], false)
				}
				// A refusal publishes nothing: zero-length output, nil or not, is no document, and a returned document
				// carries no readiness entry at all, whatever its form.
				if len(emitted) != 0 {
					if entries := wgTReadinessEntries(emitted); len(entries["SessionStart"])+len(entries["UserPromptSubmit"]) != 0 {
						t.Errorf("a refused call returned readiness entries: %v\ndocument: %s", entries, emitted)
					}
				}
				return
			}
			// Success: the target carries only the required form, and no settings file or returned document holds a
			// readiness entry in any other form.
			targetDir, targetName := op.target(f)
			if targetDir == nil {
				if problems := f.readinessProblems(t, string(emitted), true); len(problems) != 0 {
					t.Errorf("returned document readiness entries: %v\ndocument: %s", problems, emitted)
				}
			}
			for _, s := range settings {
				if got, _ := s.dir.lookup(t, s.name); got.Absent {
					if s.dir == targetDir && s.name == targetName {
						t.Errorf("%s was not written", s.dir.file(s.name))
					}
					continue
				}
				raw := s.dir.written(t, s.name)
				required := s.dir == targetDir && s.name == targetName
				if problems := f.readinessProblems(t, raw, required); len(problems) != 0 {
					t.Errorf("%s readiness entries: %v\ndocument: %s", s.dir.file(s.name), problems, raw)
				}
			}
		})
	}
}
