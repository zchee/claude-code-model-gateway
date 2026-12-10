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
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// sinsTWithin runs call and fails the test if it has not returned within limit; it only bounds a wrong
// implementation and decides no rule. A call blocked opening one of fifos is then released by opening that FIFO from
// this side, so that a wrong implementation cannot hang the run. A call that is done when the timer fires wins.
func sinsTWithin(t *testing.T, limit time.Duration, fifos []string, call func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		call()
	}()
	select {
	case <-done:
		return
	case <-time.After(limit):
		select {
		case <-done:
			return
		default:
			t.Errorf("the call did not return within %v", limit)
		}
	}
	for _, fifo := range fifos {
		if f, err := os.OpenFile(fifo, os.O_RDWR, 0); err == nil {
			_ = f.Close()
		}
	}
	<-done
}

// sinsTBuild creates spec below root. A key ending in / is a directory, "-> target" a symbolic link, "|" a FIFO, and
// anything else a regular file of mode 0o755 holding the key itself. It returns the FIFOs it made.
func sinsTBuild(t *testing.T, root string, spec []string) []string {
	t.Helper()
	var fifos []string
	for _, entry := range spec {
		switch {
		case strings.HasSuffix(entry, "/"):
			sinsTMkdir(t, filepath.Join(root, entry), 0o700)
		case strings.Contains(entry, " -> "):
			name, target, _ := strings.Cut(entry, " -> ")
			sinsTMkdir(t, filepath.Dir(filepath.Join(root, name)), 0o700)
			if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
				t.Fatal(err)
			}
		case strings.HasSuffix(entry, " |"):
			name := filepath.Join(root, strings.TrimSuffix(entry, " |"))
			sinsTMkdir(t, filepath.Dir(name), 0o700)
			if err := syscall.Mkfifo(name, 0o600); err != nil {
				t.Fatal(err)
			}
			fifos = append(fifos, name)
		default:
			sinsTWrite(t, filepath.Join(root, entry), []byte(entry+"\n"), 0o755)
		}
	}
	return fifos
}

func TestSweepRetainsImages(t *testing.T) {
	const bin = "home/.claude/claude-model-gateway/bin/"
	// Entries that look like backups but are not eligible: a wrong grammar, a noncanonical counter, or an entry that
	// is not a regular file. A FIFO among them blocks an implementation that opens entries instead of inspecting them.
	ineligible := []string{
		bin + "model-gateway",
		bin + ".model-gateway-install.lock",
		bin + ".model-gateway-stage-leftover",
		bin + "model-gateway.old-1.0.0-0",
		bin + "model-gateway.old-1.0.0-01",
		bin + "model-gateway.old-1.0.0-1x",
		bin + "model-gateway.old-1.0.0-",
		bin + "model-gateway.old-1.0.0",
		bin + "model-gateway.old-v1.0.0-1",
		bin + "model-gateway.old-01.0.0-1",
		bin + "model-gateway.old-1.0-1",
		bin + "model-gateway.old--1",
		bin + "model-gateway.older-1.0.0-1",
		// Its counter is used by no expected backup, so that a case-insensitive volume cannot merge the two names.
		bin + "Model-gateway.old-1.0.0-8",
		bin + ".model-gateway.old-1.0.0-1",
		// Release names that the release grammar refuses: a development build, a dirty build and a pseudo-version.
		bin + "model-gateway.old-0.0.0-dev-1",
		bin + "model-gateway.old-0.0.0-dev+0123456789abcdef-1",
		bin + "model-gateway.old-1.0.0+dirty-1",
		bin + "model-gateway.old-0.0.0-20240101000000-abcdef123456-1",
		bin + "model-gateway.old-1.2.4-0.20240101000000-abcdef123456-1",
		bin + "model-gateway.old-1.0.0-3 -> model-gateway",
		bin + "model-gateway.old-1.0.0-6 -> absent-target",
		bin + "model-gateway.old-1.0.0-4/",
		bin + "model-gateway.old-1.0.0-5 |",
	}
	backups := []string{
		bin + "model-gateway.old-1.0.0-2",
		bin + "model-gateway.old-10.0.0-1",
		bin + "model-gateway.old-1.0.0-10",
		bin + "model-gateway.old-1.2.3-rc.1+build.5-1",
		bin + "model-gateway.old-0.9.0-1",
		bin + "model-gateway.old-1.2.3-rc-1-3",
		bin + "model-gateway.old-1.0.0-1",
	}
	// Records of a state root that a wrong sweep might consult or repair: two records naming PIDs above every
	// platform's PID limit, so that no row names a real process, and an unreadable one.
	records := []string{
		"supervisor.pid.json",
		"supervisor.pid",
		"worker.pid.json",
		"process-records.lock",
	}
	// Backup-shaped files below the override roots, which are not the publication directory.
	overrides := []string{
		"state/bin/model-gateway.old-3.0.0-1",
		"state/model-gateway.old-3.0.0-2",
		"claude-config/model-gateway/bin/model-gateway.old-3.0.0-3",
	}
	ordered := []string{
		"model-gateway.old-0.9.0-1",
		"model-gateway.old-1.0.0-1",
		"model-gateway.old-1.0.0-10",
		"model-gateway.old-1.0.0-2",
		"model-gateway.old-1.2.3-rc-1-3",
		"model-gateway.old-1.2.3-rc.1+build.5-1",
		"model-gateway.old-10.0.0-1",
	}
	withRecords := func(dir string) []string {
		var spec []string
		for _, record := range records {
			spec = append(spec, dir+record)
		}
		return spec
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	tests := map[string]struct {
		spec []string
		env  map[string]string
		ctx  context.Context
		want []string
		fail bool
	}{
		// Catches a sweep that creates the publication directory or fails when the gateway home is missing.
		"success: home without a gateway home": {
			spec: []string{"home/"},
			want: []string{},
		},
		// Catches a sweep that treats a missing publication directory as an error.
		"success: gateway home without a publication directory": {
			spec: []string{"home/.claude/claude-model-gateway/"},
			want: []string{},
		},
		// Catches a sweep that reports the stable executable, the lock, a staging leftover or a lookalike.
		"success: no eligible entry": {
			spec: ineligible,
			want: []string{},
		},
		// Catches a sweep that orders by release or counter instead of by bytes, follows a link, or deletes.
		"success: populated publication directory": {
			spec: append(append([]string{}, ineligible...), backups...),
			want: ordered,
		},
		// Catches a sweep that searches the state or Claude configuration override for backups.
		"success: override roots are not searched": {
			spec: append(append([]string{}, overrides...), bin+"model-gateway.old-1.0.0-1"),
			env:  map[string]string{"MODEL_GATEWAY_STATE_DIR": "{root}/state", "CLAUDE_CONFIG_DIR": "{root}/claude-config"},
			want: []string{"model-gateway.old-1.0.0-1"},
		},
		// Catches a sweep that lets stale or unknown process records, in the default or an overridden state root,
		// justify a deletion, change the report, or get repaired.
		"success: stale and unknown records in the default state root": {
			spec: append(append(withRecords("home/.claude/claude-model-gateway/"), ineligible...), backups...),
			want: ordered,
		},
		// Catches a sweep that consults or repairs the records of an overridden state root.
		"success: stale and unknown records in an overridden state root": {
			spec: append(append(withRecords("state/"), ineligible...), backups...),
			env:  map[string]string{"MODEL_GATEWAY_STATE_DIR": "{root}/state"},
			want: ordered,
		},
		// Catches a sweep that treats a publication directory it cannot list as empty.
		"error: publication directory is not a directory": {
			spec: []string{"home/.claude/claude-model-gateway/bin"},
			fail: true,
		},
		// Catches a sweep that ignores cancellation, or returns a partial report with it.
		"error: canceled context": {
			spec: append(append([]string{}, ineligible...), backups...),
			ctx:  canceled,
			fail: true,
		},
		// Catches a sweep that reports on some other directory when the home is unknown.
		"error: home cannot be resolved": {
			spec: append(append([]string{}, ineligible...), backups...),
			env:  map[string]string{"HOME": ""},
			fail: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			fifos := sinsTBuild(t, root, tt.spec)
			for _, dir := range []string{"home/.claude/claude-model-gateway/", "state/"} {
				if _, err := os.Lstat(filepath.Join(root, dir, "supervisor.pid.json")); err == nil {
					sinsTWrite(t, filepath.Join(root, dir, "supervisor.pid.json"), []byte(`{"pid":2147483646,"startedAt":"1970-01-01T00:00:00.000Z"}`+"\n"), 0o600)
					sinsTWrite(t, filepath.Join(root, dir, "supervisor.pid"), []byte("2147483646"), 0o600)
					sinsTWrite(t, filepath.Join(root, dir, "worker.pid.json"), []byte(`{"pid":2147483647`), 0o600)
				}
			}
			env := map[string]string{"HOME": root + "/home"}
			for key, value := range tt.env {
				env[key] = strings.ReplaceAll(value, "{root}", root)
			}
			ctx := tt.ctx
			if ctx == nil {
				ctx = t.Context()
			}
			before := sinsTTree(t, root)
			var got []string
			var err error
			sinsTWithin(t, 10*time.Second, fifos, func() { got, err = sinsTSweepCall(t, ctx, sinsTResolver(env)) })
			if tt.fail {
				if err == nil || got != nil {
					t.Errorf("Sweep() = %#v, %v; want nil and an error", got, err)
				}
			} else {
				if err != nil {
					t.Fatalf("Sweep() error = %v", err)
				}
				// An empty report may be nil or empty: the rule fixes its length and content, not its allocation.
				if diff := gocmp.Diff(tt.want, got, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("Sweep() report (-want +got):\n%s", diff)
				}
			}
			if diff := gocmp.Diff(before, sinsTTree(t, root)); diff != "" {
				t.Errorf("Sweep() changed the filesystem (-before +after):\n%s", diff)
			}
		})
	}
}
