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

package atomicfile

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// jrbTWait is how long one call may take before the row reports it as blocked.
const jrbTWait = 10 * time.Second

// jrbTMiB is the bound the lifecycle journal reads with: 1 MiB.
const jrbTMiB = 1048576

// jrbTReadMargin is what the read counter may grow by beyond the bound before a row calls the result inconclusive:
// the reads of the counter itself and any small read the runtime makes meanwhile.
const jrbTReadMargin = 64 << 10

// jrbTHeld is a test directory with a descriptor held from before the call under test; every fixture and every
// observation goes through that descriptor, never through a path the unit could have replaced.
type jrbTHeld struct {
	path string
	file *os.File
}

func jrbTHold(t *testing.T, path string) jrbTHeld {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return jrbTHeld{path: path, file: f}
}

func (h jrbTHeld) fd() int { return int(h.file.Fd()) }

// create makes name as a new regular file of size bytes, writes data at its end and leaves everything before it a
// hole, so that a far larger file costs no disk space. The file stays open until the row ends.
func (h jrbTHeld) create(t *testing.T, name string, size int64, data []byte) {
	t.Helper()
	fd, err := unix.Openat(h.fd(), name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	runtime.KeepAlive(h.file)
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(data, size-int64(len(data))); err != nil {
		t.Fatal(err)
	}
}

// mkdir makes the directory name beneath the held directory and holds it in turn.
func (h jrbTHeld) mkdir(t *testing.T, name string) jrbTHeld {
	t.Helper()
	err := unix.Mkdirat(h.fd(), name, 0o700)
	runtime.KeepAlive(h.file)
	if err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Openat(h.fd(), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	runtime.KeepAlive(h.file)
	if err != nil {
		t.Fatal(err)
	}
	f := os.NewFile(uintptr(fd), h.path+"/"+name)
	t.Cleanup(func() { _ = f.Close() })
	return jrbTHeld{path: f.Name(), file: f}
}

// identity returns the type, device and inode that name denotes now, without following a link. Any failed lookup,
// a missing name included, fails the row as a fixture error.
func (h jrbTHeld) identity(t *testing.T, name string) (kind uint32, dev, ino uint64) {
	t.Helper()
	var st unix.Stat_t
	err := unix.Fstatat(h.fd(), name, &st, unix.AT_SYMLINK_NOFOLLOW)
	runtime.KeepAlive(h.file)
	if err != nil {
		t.Fatalf("fixture error: lstat %s: %v", name, err)
	}
	return uint32(st.Mode) & unix.S_IFMT, uint64(st.Dev), uint64(st.Ino)
}

// absent requires that name does not exist beneath the held directory; only "no such file" proves that. Anything
// else, an existing entry or any other error, ends the row at once: before the call it is a failed precondition, and
// nothing is called or read after it.
func (h jrbTHeld) absent(t *testing.T, name string) {
	t.Helper()
	var st unix.Stat_t
	err := unix.Fstatat(h.fd(), name, &st, unix.AT_SYMLINK_NOFOLLOW)
	runtime.KeepAlive(h.file)
	if !errors.Is(err, unix.ENOENT) {
		t.Fatalf("%s exists or cannot be looked up (%v): it must be absent here", name, err)
	}
}

// jrbTFIFO is a FIFO the row created and holds open for reading and writing from its creation, so that the row never
// opens its name again. Closing the held descriptor is the release: a reader that waits on the FIFO then sees end of
// file, because no writer remains.
type jrbTFIFO struct {
	dir      jrbTHeld
	name     string
	file     *os.File
	dev, ino uint64
	once     *sync.Once
}

func (h jrbTHeld) mkfifo(t *testing.T, name string) jrbTFIFO {
	t.Helper()
	if err := jrbTMkfifo(h, name); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Openat(h.fd(), name, unix.O_RDWR|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	runtime.KeepAlive(h.file)
	if err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || uint32(st.Mode)&unix.S_IFMT != unix.S_IFIFO {
		_ = unix.Close(fd)
		t.Fatalf("fixture error: %s is not the FIFO just made (mode %o, %v)", name, st.Mode, err)
	}
	q := jrbTFIFO{dir: h, name: name, file: os.NewFile(uintptr(fd), name), dev: uint64(st.Dev), ino: uint64(st.Ino), once: new(sync.Once)}
	t.Cleanup(q.release)
	return q
}

func (q jrbTFIFO) release() { q.once.Do(func() { _ = q.file.Close() }) }

// check requires that name still denotes this FIFO.
func (q jrbTFIFO) check(t *testing.T) {
	t.Helper()
	if kind, dev, ino := q.dir.identity(t, q.name); kind != unix.S_IFIFO || dev != q.dev || ino != q.ino {
		t.Errorf("%s no longer denotes the FIFO this row made (type %o, device %d, inode %d; want device %d, inode %d)", q.name, kind, dev, ino, q.dev, q.ino)
	}
}

// jrbTTail is one call of ReadFileTail.
type jrbTTail struct {
	data []byte
	cut  bool
	err  error
}

// jrbTCall runs ReadFileTail in its own goroutine and waits for it. A panic fails this row only. A call still running
// after jrbTWait is reported as blocked; release, when not nil, then closes the descriptor the row holds on its FIFO,
// which gives a reader that waits on it end of file, and the call is joined. A call that stays blocked after that is
// bounded only by the timeout of the test binary.
func jrbTCall(t *testing.T, d *Dir, release func(), name string, limit int64) jrbTTail {
	t.Helper()
	type outcome struct {
		tail     jrbTTail
		panicked any
	}
	done := make(chan outcome, 1)
	go func() {
		var o outcome
		defer func() {
			o.panicked = recover()
			done <- o
		}()
		o.tail.data, o.tail.cut, o.tail.err = d.ReadFileTail(name, limit)
	}()
	timer := time.NewTimer(jrbTWait)
	defer timer.Stop()
	var o outcome
	select {
	case o = <-done:
	case <-timer.C:
		select {
		case o = <-done:
		default:
			t.Errorf("ReadFileTail(%q, %d) did not return within %v: it blocked", name, limit, jrbTWait)
			if release != nil {
				release()
			}
			o = <-done
		}
	}
	if o.panicked != nil {
		t.Fatalf("ReadFileTail(%q, %d) panicked: %v", name, limit, o.panicked)
	}
	return o.tail
}

// jrbTReadCounter returns how many bytes this process has taken in through read system calls so far, from the
// kernel's own accounting, and false on a system that keeps no such counter. On Linux a missing counter fails the
// row.
func jrbTReadCounter(t *testing.T) (int64, bool) {
	t.Helper()
	if runtime.GOOS != "linux" {
		return 0, false
	}
	f, err := os.Open("/proc/self/io")
	if err != nil {
		t.Fatalf("the read counter of this process is not available: %v", err)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(data) > 4096 {
		t.Fatalf("reading the read counter: %d bytes, %v", len(data), err)
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if value, ok := strings.CutPrefix(line, "rchar: "); ok {
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				t.Fatalf("read counter %q: %v", value, err)
			}
			return n, true
		}
	}
	t.Fatalf("the read counter holds no rchar line:\n%s", data)
	return 0, false
}

func TestDirReadFileTail(t *testing.T) {
	tests := map[string]struct {
		content string
		limit   int64
		want    string
		wantCut bool
	}{
		// Catches a version that reads or discards anything when the whole file fits.
		"success: a file shorter than the limit is returned whole": {
			content: "ab\ncd",
			limit:   8,
			want:    "ab\ncd",
		},
		// Catches a version that treats a file of exactly the limit as cut and drops its first line.
		"success: a file of exactly the limit is returned whole with its first line": {
			content: "1234567\n",
			limit:   8,
			want:    "1234567\n",
		},
		// Catches a version that reads one byte too many, and a version that keeps the split first line.
		"success: a file one byte over the limit loses the line the cut splits": {
			content: "0123\n5678",
			limit:   8,
			want:    "5678",
			wantCut: true,
		},
		// Catches a version that keeps the partial line the tail begins with.
		"success: a tail that begins inside a line starts after that line's line feed": {
			content: "aaaa\nbbbb\ncc\n",
			limit:   7,
			want:    "cc\n",
			wantCut: true,
		},
		// Catches a version that searches for the line feed after the tail's first byte, or drops the first non-empty
		// line, and so loses a complete line.
		"success: a tail that begins with a line feed keeps the next line whole": {
			content: "aaaa\nbbbb\n",
			limit:   6,
			want:    "bbbb\n",
			wantCut: true,
		},
		// Catches a version that keeps the whole tail when it finds no line feed in it.
		"success: a tail without a line feed is empty": {
			content: "0123456789",
			limit:   4,
			want:    "",
			wantCut: true,
		},
		// Catches a version that reads the byte before the tail and keeps a first line that begins there: the first
		// line is discarded even when the cut falls exactly at a line start.
		"success: a tail that begins at a line start still loses its first line": {
			content: "aaa\nbb\ncc\n",
			limit:   6,
			want:    "cc\n",
			wantCut: true,
		},
		// Catches a version that keeps the last line of a tail whose only line feed ends it.
		"success: a tail whose only line feed is its last byte is empty": {
			content: "012345678\n",
			limit:   4,
			want:    "",
			wantCut: true,
		},
		// Catches a version that discards through the first carriage return and line feed pair instead of the first
		// line feed, and so loses the line after a cut between the two.
		"success: a tail that begins between a carriage return and its line feed keeps the next line": {
			content: "aa\r\nbb\r\n",
			limit:   5,
			want:    "bb\r\n",
			wantCut: true,
		},
		// Catches a version that leaves a carriage return at the start of the result.
		"success: a tail that begins at a carriage return drops it with its line feed": {
			content: "aa\r\nbb\r\n",
			limit:   6,
			want:    "bb\r\n",
			wantCut: true,
		},
		// Catches a version that reports a cut, or invents bytes, for an empty file.
		"success: an empty file is returned empty": {
			content: "",
			limit:   4,
			want:    "",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			held := jrbTHold(t, path)
			held.create(t, "journal", int64(len(tc.content)), []byte(tc.content))
			d, err := OpenDir(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = d.Close() }()
			got := jrbTCall(t, d, nil, "journal", tc.limit)
			if got.err != nil {
				t.Fatalf("ReadFileTail: %v", got.err)
			}
			if diff := gocmp.Diff(tc.want, string(got.data)); diff != "" {
				t.Errorf("data (-want +got):\n%s", diff)
			}
			if got.cut != tc.wantCut {
				t.Errorf("cut = %v, want %v", got.cut, tc.wantCut)
			}
		})
	}
}

func TestDirReadFileTailRefusals(t *testing.T) {
	type fixture struct {
		dir  *Dir
		held jrbTHeld
	}
	tests := map[string]struct {
		// name is the name passed to ReadFileTail; empty means "journal".
		name string
		// setup makes the entry; it returns the release of a FIFO it made, or nil.
		setup func(t *testing.T, f fixture) (release func())
		// check reports whether err is the refusal the row expects.
		check func(err error) bool
		want  string
		// after runs the observations that follow the call.
		after func(t *testing.T, f fixture)
	}{
		// Catches a version that follows a symbolic link at the name to the sibling file it names.
		"error: a symbolic link at the name is refused without being followed": {
			setup: func(t *testing.T, f fixture) func() {
				f.held.create(t, "target", 6, []byte("{}\n{}\n"))
				err := unix.Symlinkat("target", f.held.fd(), "journal")
				runtime.KeepAlive(f.held.file)
				if err != nil {
					t.Fatal(err)
				}
				return nil
			},
			check: func(err error) bool { _, ok := errors.AsType[*NonRegularError](err); return ok },
			want:  "*NonRegularError",
		},
		// Catches a version that opens a FIFO for a blocking read, or reads it.
		"error: a FIFO at the name is refused without a blocking open": {
			setup: func(t *testing.T, f fixture) func() {
				q := f.held.mkfifo(t, "journal")
				// Registered after the release, so it runs before it: the name must still denote this FIFO.
				t.Cleanup(func() { q.check(t) })
				return q.release
			},
			check: func(err error) bool { _, ok := errors.AsType[*NonRegularError](err); return ok },
			want:  "*NonRegularError",
		},
		// Catches a version that reads a directory at the name as if it were a file.
		"error: a directory at the name is refused": {
			setup: func(t *testing.T, f fixture) func() {
				f.held.mkdir(t, "journal")
				return nil
			},
			check: func(err error) bool { _, ok := errors.AsType[*NonRegularError](err); return ok },
			want:  "*NonRegularError",
		},
		// Catches a version that reports a missing file as empty, or creates it while reading.
		"error: a missing name gives an error matching fs.ErrNotExist and is not created": {
			setup: func(t *testing.T, f fixture) func() {
				f.held.absent(t, "journal")
				return nil
			},
			check: func(err error) bool { return errors.Is(err, fs.ErrNotExist) },
			want:  "fs.ErrNotExist",
			after: func(t *testing.T, f fixture) { f.held.absent(t, "journal") },
		},
		// Catches a version that uses a closed directory.
		"error: a closed directory gives fs.ErrClosed": {
			setup: func(t *testing.T, f fixture) func() {
				f.held.create(t, "journal", 3, []byte("{}\n"))
				if err := f.dir.Close(); err != nil {
					t.Fatal(err)
				}
				return nil
			},
			check: func(err error) bool { return errors.Is(err, fs.ErrClosed) },
			want:  "fs.ErrClosed",
		},
		// Catches a version that resolves a name of more than one component, which Dir.ReadFile refuses with a
		// DestinationError naming it; the regular file child/journal exists, so a resolving version reads it.
		"error: a two-component name is refused as Dir.ReadFile refuses it": {
			name: "child/journal",
			setup: func(t *testing.T, f fixture) func() {
				f.held.mkdir(t, "child").create(t, "journal", 6, []byte("{}\n{}\n"))
				if _, err := f.dir.ReadFile("child/journal"); !jrbTDestination(err, "child/journal") {
					t.Fatalf("fixture error: Dir.ReadFile(%q) gave %v (%T), not the DestinationError this row compares with", "child/journal", err, err)
				}
				return nil
			},
			check: func(err error) bool { return jrbTDestination(err, "child/journal") },
			want:  `*DestinationError{"child/journal"}`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			d, err := OpenDir(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = d.Close() }()
			f := fixture{dir: d, held: jrbTHold(t, path)}
			release := tc.setup(t, f)
			entry := tc.name
			if entry == "" {
				entry = "journal"
			}
			got := jrbTCall(t, d, release, entry, 4)
			if !tc.check(got.err) {
				t.Errorf("error = %v (%T), want %s", got.err, got.err, tc.want)
			}
			if len(got.data) != 0 {
				t.Errorf("a refusal returned %q", got.data)
			}
			if tc.after != nil {
				tc.after(t, f)
			}
		})
	}
}

// jrbTDestination reports whether err is a DestinationError for name.
func jrbTDestination(err error, name string) bool {
	e, ok := errors.AsType[*DestinationError](err)
	return ok && e.Path == name
}

// TestDirReadFileTailReadBound detects a read of the whole file. The counter cannot see a memory mapping of the file,
// and one extra page read before the tail stays within the margin, so the exact read bound is decided by reading the
// implementation: growth of at least the size before the tail fails the row; growth above the bound plus the margin
// but below that is logged as inconclusive, because another reader in the process may account for it.
func TestDirReadFileTailReadBound(t *testing.T) {
	tests := map[string]struct {
		size int64
		end  string
		want string
	}{
		// Catches a version that reads the whole file and keeps only its end.
		"success: a 64 MiB file is not read whole": {
			size: 64 << 20,
			end:  "\n{\"z\":1}\n",
			want: "{\"z\":1}\n",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			held := jrbTHold(t, path)
			held.create(t, "journal", tc.size, []byte(tc.end))
			d, err := OpenDir(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = d.Close() }()
			before, counted := jrbTReadCounter(t)
			got := jrbTCall(t, d, nil, "journal", jrbTMiB)
			after, _ := jrbTReadCounter(t)
			if got.err != nil {
				t.Fatalf("ReadFileTail: %v", got.err)
			}
			if diff := gocmp.Diff(tc.want, string(got.data)); diff != "" {
				t.Errorf("data (-want +got):\n%s", diff)
			}
			if !got.cut {
				t.Error("cut = false, want true")
			}
			if !counted {
				t.Logf("a whole-file read is not detected on %s: it keeps no per-process read counter", runtime.GOOS)
				return
			}
			switch read := after - before; {
			case read >= tc.size-jrbTMiB:
				t.Errorf("the call read %d bytes, at least the %d bytes before the tail: it read the whole file", read, tc.size-jrbTMiB)
			case read > jrbTMiB+jrbTReadMargin:
				t.Logf("inconclusive: the call read %d bytes, above %d but below a read of the whole file", read, jrbTMiB+jrbTReadMargin)
			}
		})
	}
}

func TestDirReadFileTailLeavesReadFile(t *testing.T) {
	tests := map[string]struct{ size int }{
		// Catches a version that bounds ReadFile itself, which other callers read whole files through.
		"success: ReadFile still returns a file twice the journal bound whole": {size: 2*jrbTMiB + 1},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			held := jrbTHold(t, path)
			content := bytes.Repeat([]byte("0123456789abcde\n"), tc.size/16+1)[:tc.size]
			held.create(t, "journal", int64(tc.size), content)
			d, err := OpenDir(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = d.Close() }()
			got, err := d.ReadFile("journal")
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != tc.size || !bytes.Equal(got, content) {
				t.Errorf("ReadFile returned %d bytes, want the %d bytes written", len(got), tc.size)
			}
		})
	}
}
