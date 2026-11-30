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

package shadow

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// srepTEntry is what the side-effect snapshot keeps of one path under the temporary directory.
type srepTEntry struct {
	Mode   fs.FileMode
	Size   int64
	Data   string
	Target string
}

// srepTTree records every path under base without following links and without opening a FIFO. Comparing
// two snapshots shows that no path was created, removed, retyped, re-moded or rewritten with other bytes;
// it cannot see a read-only open of another file, such as a key or sidecar, or a rewrite with identical
// bytes.
func srepTTree(t *testing.T, base string) map[string]srepTEntry {
	t.Helper()
	tree := make(map[string]srepTEntry)
	err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		e := srepTEntry{Mode: info.Mode()}
		switch {
		case info.Mode().IsRegular():
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			e.Size, e.Data = info.Size(), string(data)
		case info.Mode()&fs.ModeSymlink != 0:
			if e.Target, err = os.Readlink(path); err != nil {
				return err
			}
		}
		tree[path] = e
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot of %s: %v", base, err)
	}
	return tree
}

// srepTPrivate creates a directory and sets its mode explicitly, independent of the umask.
func srepTPrivate(t *testing.T, path string, mode fs.FileMode) {
	t.Helper()
	if err := os.Mkdir(path, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// srepTWrite writes a file and sets its mode explicitly.
func srepTWrite(t *testing.T, path, data string, mode fs.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// srepTState builds a protected state root holding logs/soak.jsonl with the given evidence.
func srepTState(t *testing.T, root, evidence string) {
	t.Helper()
	srepTPrivate(t, root, 0o700)
	srepTPrivate(t, filepath.Join(root, "logs"), 0o700)
	srepTWrite(t, filepath.Join(root, "logs", "soak.jsonl"), evidence, 0o600)
}

func TestReportFile(t *testing.T) {
	refused := srepTInvalid("model-gateway: invalid shadow evidence: framing\n")
	// arrange builds the case under base and returns the state directory to pass and a release that
	// unblocks a reader stuck on something the case holds open; it runs after the reader returns, or when
	// the reader has not returned in time.
	type arrange func(t *testing.T, base, evidence string) (stateDir string, release func())
	none := func() {}
	normal := func(change func(t *testing.T, root string)) arrange {
		return func(t *testing.T, base, evidence string) (string, func()) {
			root := filepath.Join(base, "state")
			srepTState(t, root, evidence)
			change(t, root)
			return root, none
		}
	}
	chmod := func(rel string, mode fs.FileMode) arrange {
		return normal(func(t *testing.T, root string) {
			if err := os.Chmod(filepath.Join(root, rel), mode); err != nil {
				t.Fatal(err)
			}
		})
	}
	remove := func(rel string) arrange {
		return normal(func(t *testing.T, root string) {
			if err := os.RemoveAll(filepath.Join(root, rel)); err != nil {
				t.Fatal(err)
			}
		})
	}

	// fault is protected evidence that is well formed and fails one predicate; incomplete is evidence whose
	// final record is not a checkpoint.
	fault := srepTExpand(t, srepTBase(srepTSimple(srepTCodex, "ordinary", `"status":502,"outcome":"gateway-fault","stopReason":null,"inputTokens":null,"outputTokens":null`,
		srepTSub("<worker-a>", 14, "first", srepTCodex)), "<worker-a>", 15, 4, 14))
	incomplete := srepTExpand(t, srepTLog("<run>", slices.Concat(srepTHead("<sup>", "<session-01>", "<session-01>", "<session-01>"), srepTTail("<sup>", "<worker-a>", srepTDay3, srepTDay4, 12, 3, 12)[:3])...))

	// held marks the rows whose arrange keeps something open that a wrong reader could wait on; only those
	// run the reader with a timed release. evidence replaces the smallest passing evidence when set.
	tests := map[string]struct {
		arrange  arrange
		evidence string
		held     bool
		want     srepTOutcome
	}{
		// The protected file is read and evaluated by the byte reader. A rooted reader that refuses a valid
		// private tree, or that prints anything other than the byte reader's verdict, fails here.
		"success: protected regular file": {
			arrange: normal(func(*testing.T, string) {}),
			want:    srepTPassed("shadow report: PASS sessions=1 requests=3\n"),
		},
		// The reader never takes the writer lock: a recorder that holds the exclusive lock on the state root
		// does not stop a report. A reader that takes the lock without waiting refuses; one that waits for it
		// returns only after release drops the lock.
		"success: writer lock held on the state root": {
			arrange: func(t *testing.T, base, evidence string) (string, func()) {
				root := filepath.Join(base, "state")
				srepTState(t, root, evidence)
				fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
				if err != nil {
					t.Fatal(err)
				}
				if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
					t.Fatal(errors.Join(err, unix.Close(fd)))
				}
				closed := false
				release := func() {
					if !closed {
						closed = true
						if err := unix.Close(fd); err != nil {
							t.Errorf("closing the locked state root: %v", err)
						}
					}
				}
				t.Cleanup(release)
				return root, release
			},
			held: true,
			want: srepTPassed("shadow report: PASS sessions=1 requests=3\n"),
		},
		// Nonempty protected evidence that fails a predicate, and evidence that is incomplete: the byte
		// reader's verdict reaches the caller unchanged. A rooted reader that checks the metadata and then
		// prints a fixed PASS for any nonempty file fails both.
		"success: protected file with a failing predicate": {
			arrange:  normal(func(*testing.T, string) {}),
			evidence: fault,
			want:     srepTFailed("shadow report: FAIL fault\n"),
		},
		"error: protected file with incomplete evidence": {
			arrange:  normal(func(*testing.T, string) {}),
			evidence: incomplete,
			want:     srepTInvalid("model-gateway: invalid shadow evidence: incomplete\n"),
		},
		// An empty protected file reaches the byte reader, which reports empty. A rooted reader that treats
		// a zero size as a file problem prints framing instead.
		"error: empty protected file": {
			arrange: normal(func(t *testing.T, root string) {
				srepTWrite(t, filepath.Join(root, "logs", "soak.jsonl"), "", 0o600)
			}),
			want: srepTInvalid("model-gateway: invalid shadow evidence: empty\n"),
		},

		// A symbolic link at each component, each pointing at a valid protected target. A reader that opens
		// the path with an ordinary open follows the link and passes these.
		"error: state root is a symbolic link": {
			arrange: func(t *testing.T, base, evidence string) (string, func()) {
				real := filepath.Join(base, "real")
				srepTState(t, real, evidence)
				if err := os.Symlink(real, filepath.Join(base, "state")); err != nil {
					t.Fatal(err)
				}
				return filepath.Join(base, "state"), none
			},
			want: refused,
		},
		"error: logs directory is a symbolic link": {
			arrange: func(t *testing.T, base, evidence string) (string, func()) {
				root := filepath.Join(base, "state")
				srepTPrivate(t, root, 0o700)
				other := filepath.Join(base, "otherlogs")
				srepTPrivate(t, other, 0o700)
				srepTWrite(t, filepath.Join(other, "soak.jsonl"), evidence, 0o600)
				if err := os.Symlink(other, filepath.Join(root, "logs")); err != nil {
					t.Fatal(err)
				}
				return root, none
			},
			want: refused,
		},
		"error: evidence file is a symbolic link": {
			arrange: func(t *testing.T, base, evidence string) (string, func()) {
				root := filepath.Join(base, "state")
				srepTPrivate(t, root, 0o700)
				srepTPrivate(t, filepath.Join(root, "logs"), 0o700)
				elsewhere := filepath.Join(base, "elsewhere.jsonl")
				srepTWrite(t, elsewhere, evidence, 0o600)
				if err := os.Symlink(elsewhere, filepath.Join(root, "logs", "soak.jsonl")); err != nil {
					t.Fatal(err)
				}
				return root, none
			},
			want: refused,
		},

		// Other kinds at the leaf. A reader that does not check the opened file's type reads a directory
		// or waits on a FIFO.
		"error: evidence path is a directory": {
			arrange: normal(func(t *testing.T, root string) {
				leaf := filepath.Join(root, "logs", "soak.jsonl")
				if err := os.Remove(leaf); err != nil {
					t.Fatal(err)
				}
				srepTPrivate(t, leaf, 0o700)
			}),
			want: refused,
		},
		// The test holds both ends of the FIFO open without blocking, so no reader's open can wait for a
		// writer. A reader that reads the FIFO instead of refusing its type waits until release closes those
		// ends, then sees an empty stream and does not print framing.
		"error: evidence path is a FIFO": {
			arrange: func(t *testing.T, base, evidence string) (string, func()) {
				root := filepath.Join(base, "state")
				srepTPrivate(t, root, 0o700)
				srepTPrivate(t, filepath.Join(root, "logs"), 0o700)
				leaf := filepath.Join(root, "logs", "soak.jsonl")
				if err := unix.Mkfifo(leaf, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(leaf, 0o600); err != nil {
					t.Fatal(err)
				}
				rd, err := unix.Open(leaf, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
				if err != nil {
					t.Fatal(err)
				}
				wr, err := unix.Open(leaf, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
				if err != nil {
					t.Fatal(errors.Join(err, unix.Close(rd)))
				}
				closed := false
				release := func() {
					if !closed {
						closed = true
						if err := errors.Join(unix.Close(wr), unix.Close(rd)); err != nil {
							t.Errorf("closing the FIFO ends: %v", err)
						}
					}
				}
				t.Cleanup(release)
				return root, release
			},
			held: true,
			want: refused,
		},
		// A second hard link makes the evidence reachable under another name. A reader that does not check
		// the link count passes it.
		"error: evidence file has a second hard link": {
			arrange: normal(func(t *testing.T, root string) {
				if err := os.Link(filepath.Join(root, "logs", "soak.jsonl"), filepath.Join(root, "copy.jsonl")); err != nil {
					t.Fatal(err)
				}
			}),
			want: refused,
		},

		// Group or other permission bits on any component. A reader that checks only the type passes these.
		"error: evidence file readable by the group": {arrange: chmod("logs/soak.jsonl", 0o640), want: refused},
		"error: evidence file readable by others":    {arrange: chmod("logs/soak.jsonl", 0o604), want: refused},
		// The file mode is exactly 0600. A reader that checks only the group and other bits accepts an
		// owner-only read mode.
		"error: evidence file readable by the owner only": {arrange: chmod("logs/soak.jsonl", 0o400), want: refused},
		"error: evidence file writable by the group":      {arrange: chmod("logs/soak.jsonl", 0o620), want: refused},
		"error: logs directory open to the group":         {arrange: chmod("logs", 0o750), want: refused},
		"error: logs directory open to others":            {arrange: chmod("logs", 0o705), want: refused},
		"error: state root open to the group":             {arrange: chmod(".", 0o750), want: refused},
		"error: state root open to others":                {arrange: chmod(".", 0o705), want: refused},

		// Missing components and components of the wrong kind. A reader that creates what is missing, or
		// that reports something other than the fixed diagnostic, fails these.
		"error: evidence file missing":  {arrange: remove("logs/soak.jsonl"), want: refused},
		"error: logs directory missing": {arrange: remove("logs"), want: refused},
		"error: state root missing": {
			arrange: func(t *testing.T, base, evidence string) (string, func()) { return filepath.Join(base, "state"), none },
			want:    refused,
		},
		"error: state root is a regular file": {
			arrange: func(t *testing.T, base, evidence string) (string, func()) {
				root := filepath.Join(base, "state")
				srepTWrite(t, root, evidence, 0o600)
				return root, none
			},
			want: refused,
		},
		"error: logs path is a regular file": {
			arrange: func(t *testing.T, base, evidence string) (string, func()) {
				root := filepath.Join(base, "state")
				srepTPrivate(t, root, 0o700)
				srepTWrite(t, filepath.Join(root, "logs"), evidence, 0o600)
				return root, none
			},
			want: refused,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// Resolve the temporary directory first, so that no row depends on whether a reader follows a
			// link among the ancestors of the state root.
			base, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			evidence := tt.evidence
			if evidence == "" {
				evidence = srepTExpand(t, srepTValid())
			}
			stateDir, release := tt.arrange(t, base, evidence)
			before := srepTTree(t, base)

			type result struct {
				got srepTOutcome
				ok  bool
			}
			call := func() result {
				var stdout, stderr bytes.Buffer
				var r result
				r.ok = srepTRecover(t, func() { r.got.Code = ReportFile(stateDir, &stdout, &stderr) })
				r.got.Stdout, r.got.Stderr = stdout.String(), stderr.String()
				return r
			}
			var r result
			if !tt.held {
				r = call()
			} else {
				done := make(chan result, 1)
				go func() { done <- call() }()
				// After ten seconds the test closes what it holds open, which ends any wait on it; a result
				// that is ready when the timer fires is used. This is hang protection, not evidence, and the
				// receive after the release is not itself bounded.
				timer := time.NewTimer(10 * time.Second)
				defer timer.Stop()
				select {
				case r = <-done:
				case <-timer.C:
					select {
					case r = <-done:
					default:
						release()
						r = <-done
						t.Errorf("ReportFile did not return within 10 s; it returned only after the test closed what it held open")
					}
				}
			}
			release()

			if r.ok {
				if diff := gocmp.Diff(tt.want, r.got); diff != "" {
					t.Errorf("ReportFile(%q) mismatch (-want +got):\n%s", stateDir, diff)
				}
			}
			if diff := gocmp.Diff(before, srepTTree(t, base)); diff != "" {
				t.Errorf("ReportFile changed the tree under %s (-before +after):\n%s", base, diff)
			}
		})
	}
}
