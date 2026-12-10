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

package atomicfile

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

func TestGuardedRenameChecksStageAfterCommitCheck(t *testing.T) {
	tests := map[string]struct {
		replaceStage bool
	}{
		"success: the staged name stays bound":                   {},
		"error: the staged name changes during the commit check": {replaceStage: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := stateFile(t)
			original := exclusiveStat(t, path)
			var staged []StagedPath
			var replacedPath, retired string
			checks := 0
			// The synchronous pre-commit check runs after staging and before rename. It can
			// change the staged entry during that interval without a concurrent writer or a sleep.
			check := func() error {
				checks++
				if len(staged) != 1 || staged[0].Role != StageContent {
					t.Fatalf("fixture: commit check did not see one staged image: %+v", staged)
				}
				if !tt.replaceStage {
					return nil
				}
				replacedPath = staged[0].Path
				retired = replacedPath + ".retired"
				if err := os.Rename(replacedPath, retired); err != nil {
					t.Fatal(err)
				}
				writeFixture(t, replacedPath, "another staged image")
				return nil
			}
			w := newWriter(Guarded(t.Context().Err), BeforeCommit(check))
			w.staged = &staged

			err := w.writeFile(path, []byte(newState), 0o600)
			if checks != 1 {
				t.Fatalf("commit check calls = %d, want 1 (publish error: %v)", checks, err)
			}

			if !tt.replaceStage {
				if err != nil {
					t.Fatal(err)
				}
				checkContents(t, path, newState)
				checkOnlyTarget(t, path)
				return
			}
			if replacedPath == "" {
				t.Fatalf("publication did not reach the commit check: %v", err)
			}
			if err == nil {
				t.Error("guarded rename accepted a changed staged entry")
			}
			current := exclusiveStat(t, path)
			if current.Dev != original.Dev || current.Ino != original.Ino {
				t.Error("destination was replaced after the staged name changed")
			}
			checkContents(t, path, oldState)
			checkContents(t, retired, newState)
			checkContents(t, replacedPath, "another staged image")
		})
	}
}

func TestExclusiveCreatePreservesCleanupAndPostCommitErrors(t *testing.T) {
	tests := map[string]struct {
		cleanup, guard bool
	}{
		"error: cleanup alone fails":         {cleanup: true},
		"error: the post-commit guard fails": {guard: true},
		"error: cleanup and guard both fail": {cleanup: true, guard: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "file")
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			guardErr, unlinkErr := errors.New("post-commit guard failed"), errors.New("unlink failed")
			w := newWriter(Guarded(func() error { return context.Cause(ctx) }))
			var stagedPath string
			// The synchronous remove callback runs after a successful link and before the
			// post-commit guard. It can arrange both outcomes without timing or permissions.
			w.remove = func(stage preparedFile) error {
				stagedPath = stage.Name()
				if tt.guard {
					cancel(guardErr)
				}
				if tt.cleanup {
					return unlinkErr
				}
				return stage.remove()
			}

			err := w.createExclusive(path, []byte(newState), 0o600)

			if stagedPath == "" {
				t.Fatalf("publication did not reach stage cleanup: %v", err)
			}
			checkContents(t, path, newState)
			if errors.Is(err, guardErr) != tt.guard || errors.Is(err, unlinkErr) != tt.cleanup {
				t.Errorf("error = %v; want guard cause = %v, unlink cause = %v", err, tt.guard, tt.cleanup)
			}
			cleanup, hasCleanup := errors.AsType[*StageCleanupError](err)
			if hasCleanup != tt.cleanup {
				t.Errorf("error = %v; want StageCleanupError = %v", err, tt.cleanup)
			}
			if !tt.cleanup {
				checkOnlyTarget(t, path)
				return
			}
			if hasCleanup {
				if !cleanup.Published {
					t.Errorf("cleanup reported no publication: %v", cleanup)
				}
				if diff := gocmp.Diff(stagedPath, cleanup.Staged); diff != "" {
					t.Errorf("cleanup path (-want +got):\n%s", diff)
				}
			}
			checkContents(t, stagedPath, newState)
			stage, target := exclusiveStat(t, stagedPath), exclusiveStat(t, path)
			if stage.Dev != target.Dev || stage.Ino != target.Ino {
				t.Error("staged name does not identify the published inode")
			}
		})
	}
}
