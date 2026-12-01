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

package workerproc_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

func orphanGapTRecordBirth(t *testing.T, stateRoot string, in birthTInput) error {
	t.Helper()
	var b workerproc.Birth
	var err error
	l := birthTLaunch(t, in.version)
	birthTGuard(t, "NewBirth", func() {
		b, err = workerproc.NewBirth(in.worker, in.parent, stateRoot, in.generation, l)
	})
	if err != nil {
		return err
	}
	pub, recErr := (workerproc.Births{Root: stateRoot}).Record(t.Context(), b)
	if recErr != nil {
		return recErr
	}
	if !pub {
		return errors.New("birth record did not publish")
	}
	return nil
}

func TestBirthRecordLifecycle(t *testing.T) {
	tests := map[string]struct {
		mutate  func(*birthTInput)
		wantErr error
	}{
		"success: coherent worker and supervisor identities persist birth record": {},
		"error: missing worker process number refuses without creating birth directory": {
			mutate:  func(in *birthTInput) { in.worker.PID = 0 },
			wantErr: workerproc.ErrBirth,
		},
		"error: missing worker start time refuses without creating birth directory": {
			mutate:  func(in *birthTInput) { in.worker.Birth = time.Time{} },
			wantErr: workerproc.ErrBirth,
		},
		"error: missing worker command refuses without creating birth directory": {
			mutate:  func(in *birthTInput) { in.worker.Argv = nil },
			wantErr: workerproc.ErrBirth,
		},
		"error: non-gateway worker argv refuses without creating birth directory": {
			mutate:  func(in *birthTInput) { in.worker.Argv = []string{"node", "unrelated"} },
			wantErr: workerproc.ErrBirth,
		},
		"error: worker parented by another process refuses without creating birth directory": {
			mutate:  func(in *birthTInput) { in.worker.ParentPID = 799 },
			wantErr: workerproc.ErrBirth,
		},
		"error: missing supervisor parent start token refuses without creating birth directory": {
			mutate:  func(in *birthTInput) { in.parent.StartToken = "" },
			wantErr: workerproc.ErrBirth,
		},
		"error: worker executable device mismatch refuses without creating birth directory": {
			mutate:  func(in *birthTInput) { in.worker.Image.Device++ },
			wantErr: workerproc.ErrBirth,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			in := birthTValid()
			in.root = root
			if tt.mutate != nil {
				tt.mutate(&in)
			}
			err = orphanGapTRecordBirth(t, root, in)
			birthsDir := filepath.Join(root, "worker-births")
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want errors.Is(_, %v)", err, tt.wantErr)
				}
				if _, statErr := os.Stat(birthsDir); !os.IsNotExist(statErr) {
					t.Errorf("failed birth lifecycle created %s (statErr=%v)", birthsDir, statErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Record failed: %v", err)
			}
			entries, readErr := (workerproc.Births{Root: root}).Read(t.Context())
			if readErr != nil || len(entries) != 1 || entries[0].Err != nil {
				t.Fatalf("Read after Record = %+v, err=%v", entries, readErr)
			}
			if entries[0].Birth.PID != in.worker.PID || entries[0].Birth.Parent.PID != in.parent.PID {
				t.Errorf("stored birth mismatch: %+v", entries[0].Birth)
			}
		})
	}
}

func TestOrphanRuleAncestryCases(t *testing.T) {
	tests := map[string]struct {
		setup func(*testing.T, *orphanTFixture)
		want  workerproc.OrphanVerdict
	}{
		"error: birth parent PID reused as protected supervisor keeps live child": {
			setup: func(t *testing.T, f *orphanTFixture) {
				f.birth.Parent.PID = f.rule.Supervisor.PID
				f.worker(t, func(id *procinfo.Identity) { id.ParentPID = f.rule.Supervisor.PID })
				f.samples.Parent = workerproc.Sample{PID: f.rule.Supervisor.PID, Identity: orphanTSupIdentity()}
			},
			want: workerproc.OrphanKeep,
		},
		"error: reused parent PID missing from process table keeps unrooted worker": {
			setup: func(t *testing.T, f *orphanTFixture) {
				f.worker(t, func(id *procinfo.Identity) { id.ParentPID = f.birth.Parent.PID })
				reused := orphanTAncestor(f.birth.Parent.PID, 1)
				reused.StartToken = "boot-a:700:reused"
				f.samples.Parent = workerproc.Sample{PID: f.birth.Parent.PID, Identity: reused}
			},
			want: workerproc.OrphanKeep,
		},
		"error: unrooted worker still pointing at missing birth parent is kept": {
			setup: func(t *testing.T, f *orphanTFixture) {
				f.worker(t, func(id *procinfo.Identity) { id.ParentPID = f.birth.Parent.PID })
			},
			want: workerproc.OrphanKeep,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := orphanTBase()
			tt.setup(t, &f)
			got := f.rule.Decide(f.birth, f.samples)
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("Decide verdict (-want +got):\n%s", diff)
			}
		})
	}
}
