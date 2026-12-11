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

package ensure

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
)

func TestBindLinkedProxyBinOpenError(t *testing.T) {
	tests := map[string]struct{ wantErr syscall.Errno }{
		"error: bin is a regular file": {wantErr: syscall.ENOTDIR},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			home, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			state := filepath.Join(home, ".claude", "claude-model-gateway")
			if err := os.MkdirAll(state, 0o700); err != nil {
				t.Fatal(err)
			}
			logicalBin := filepath.Join(state, "bin")
			if err := os.WriteFile(logicalBin, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			anchor, err := configanchor.Observe(home)
			if err != nil {
				t.Fatalf("observe fixture home: %v", err)
			}
			t.Cleanup(func() { _ = anchor.Close() })
			if anchor.Gateway() == nil {
				t.Fatal("fixture: want a held gateway directory")
			}
			heldBin := filepath.Join(anchor.Gateway().Name(), "bin")

			bound, err := bindLinkedProxy(anchor, filepath.Join(logicalBin, "claude-code-proxy"))

			if bound != nil {
				bound.close()
				t.Fatal("bind unexpectedly returned a proxy")
			}
			if !errors.Is(err, configanchor.ErrChanged) || !errors.Is(err, tt.wantErr) {
				t.Fatalf("bind error = %v; want an anchor refusal wrapping %v", err, tt.wantErr)
			}
			want := fmt.Sprintf("verify %s: configuration anchor changed\nopen directory %s: open directory bin: %v", logicalBin, heldBin, tt.wantErr)
			if diff := gocmp.Diff(want, err.Error()); diff != "" {
				t.Errorf("bind error (-want +got):\n%s", diff)
			}
		})
	}
}
