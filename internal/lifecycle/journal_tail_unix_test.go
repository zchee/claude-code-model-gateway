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

package lifecycle_test

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/lifecycle"
)

// jrbTMiB is the most of the journal a record or a read may take into memory: 1 MiB.
const jrbTMiB = 1048576

// jrbTWait is how long one call may take before the row reports it as blocked.
const jrbTWait = 10 * time.Second

// jrbTReadMargin is what the read counter may grow by beyond the bound before a row calls the result inconclusive:
// the reads of the counter itself and any small read the runtime makes meanwhile.
const jrbTReadMargin = 64 << 10

// jrbTTick is the line Record("tick", nil) appends with the clock of filesFor.
const jrbTTick = `{"at":"1970-01-01T00:00:00.123Z","event":"tick"}`

const jrbTJournal = "lifecycle.jsonl"

// jrbTLinkTarget is the sibling a symbolic link at the journal's name points to, by its short relative name.
const jrbTLinkTarget = "target.jsonl"

// jrbTHeld is a directory the test created, with a descriptor held from before the call under test; every fixture
// and every observation goes through that descriptor, never through a path the unit could have replaced.
type jrbTHeld struct {
	path string
	file *os.File
}

func jrbTHold(t *testing.T, path string) jrbTHeld {
	t.Helper()
	f, err := os.Open(path)
	noError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	return jrbTHeld{path: path, file: f}
}

func (h jrbTHeld) fd() int { return int(h.file.Fd()) }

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

// jrbTFile is a regular file the row created, kept open from its creation so that every later read goes through
// the object the row made, never through whatever its name denotes by then.
type jrbTFile struct {
	dir      jrbTHeld
	name     string
	file     *os.File
	dev, ino uint64
}

// create makes name as a new regular file of size bytes, writes data at its end and leaves everything before it a
// hole, so that a far larger journal costs no disk space.
func (h jrbTHeld) create(t *testing.T, name string, size int64, data []byte) jrbTFile {
	t.Helper()
	fd, err := unix.Openat(h.fd(), name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	runtime.KeepAlive(h.file)
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	t.Cleanup(func() { _ = f.Close() })
	noError(t, f.Truncate(size))
	_, err = f.WriteAt(data, size-int64(len(data)))
	noError(t, err)
	var st unix.Stat_t
	noError(t, unix.Fstat(fd, &st))
	return jrbTFile{dir: h, name: name, file: f, dev: uint64(st.Dev), ino: uint64(st.Ino)}
}

// read returns the file's bytes through the descriptor the row holds, after checking that its name still denotes
// this file. A missing or replaced entry fails the row and is not read; more than limit bytes fail the row.
func (f jrbTFile) read(t *testing.T, limit int) []byte {
	t.Helper()
	kind, dev, ino := f.dir.identity(t, f.name)
	if kind != unix.S_IFREG || dev != f.dev || ino != f.ino {
		t.Fatalf("%s no longer denotes the file this row created (type %o, device %d, inode %d; want a regular file, device %d, inode %d): it was replaced, and it is not read", f.name, kind, dev, ino, f.dev, f.ino)
	}
	data, err := io.ReadAll(io.NewSectionReader(f.file, 0, int64(limit)+1))
	noError(t, err)
	if len(data) > limit {
		t.Fatalf("%s holds more than the %d bytes expected", f.name, limit)
	}
	return data
}

// readNew returns the bytes of a journal the call under test created at name. It opens name beneath the held
// directory without following a link and without blocking, requires a regular file with one link that the name still
// denotes, and reads through that descriptor; more than limit bytes fail the row.
func (h jrbTHeld) readNew(t *testing.T, name string, limit int) []byte {
	t.Helper()
	fd, err := unix.Openat(h.fd(), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	runtime.KeepAlive(h.file)
	if err != nil {
		t.Fatalf("open %s: %v", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() { _ = f.Close() }()
	var st unix.Stat_t
	noError(t, unix.Fstat(fd, &st))
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 {
		t.Fatalf("%s is not a new regular file with one link (mode %o, links %d)", name, st.Mode, st.Nlink)
	}
	if _, dev, ino := h.identity(t, name); dev != uint64(st.Dev) || ino != uint64(st.Ino) {
		t.Fatalf("fixture error: %s changed while it was opened", name)
	}
	data, err := io.ReadAll(io.NewSectionReader(f, 0, int64(limit)+1))
	noError(t, err)
	if len(data) > limit {
		t.Fatalf("%s holds more than the %d bytes expected", name, limit)
	}
	return data
}

// names lists the directory through a fresh open of the held descriptor.
func (h jrbTHeld) names(t *testing.T) []string {
	t.Helper()
	fd, err := unix.Openat(h.fd(), ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	runtime.KeepAlive(h.file)
	noError(t, err)
	f := os.NewFile(uintptr(fd), h.path)
	defer func() { _ = f.Close() }()
	names, err := f.Readdirnames(-1)
	noError(t, err)
	if len(names) == 0 {
		return nil
	}
	slices.Sort(names)
	return names
}

// jrbTLink is a symbolic link the row created, with the identity it had when it was made.
type jrbTLink struct {
	dir      jrbTHeld
	name     string
	dev, ino uint64
}

// symlink makes name a symbolic link to target, a short relative name.
func (h jrbTHeld) symlink(t *testing.T, target, name string) jrbTLink {
	t.Helper()
	err := unix.Symlinkat(target, h.fd(), name)
	runtime.KeepAlive(h.file)
	noError(t, err)
	kind, dev, ino := h.identity(t, name)
	if kind != unix.S_IFLNK {
		t.Fatalf("fixture error: %s is not the link just made (type %o)", name, kind)
	}
	return jrbTLink{dir: h, name: name, dev: dev, ino: ino}
}

// check requires that name still denotes this link and that it still points at target.
func (l jrbTLink) check(t *testing.T, target string) {
	t.Helper()
	if kind, dev, ino := l.dir.identity(t, l.name); kind != unix.S_IFLNK || dev != l.dev || ino != l.ino {
		t.Errorf("%s no longer denotes the link this row made (type %o, device %d, inode %d)", l.name, kind, dev, ino)
		return
	}
	buf := make([]byte, 256)
	n, err := unix.Readlinkat(l.dir.fd(), l.name, buf)
	runtime.KeepAlive(l.dir.file)
	noError(t, err)
	equal(t, target, string(buf[:n]))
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
	noError(t, jrbTMkfifo(h, name))
	fd, err := unix.Openat(h.fd(), name, unix.O_RDWR|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	runtime.KeepAlive(h.file)
	noError(t, err)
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

// jrbTFixture is a state root whose logs directory exists.
type jrbTFixture struct {
	base  string
	files lifecycle.Files
	logs  jrbTHeld
}

func jrbTNewFixture(t *testing.T) jrbTFixture {
	t.Helper()
	base := t.TempDir()
	state := base + "/state"
	logs := state + "/logs"
	for _, dir := range []string{state, logs} {
		noError(t, os.Mkdir(dir, 0o700))
	}
	return jrbTFixture{base: base, files: filesFor(state), logs: jrbTHold(t, logs)}
}

// jrbTRun runs call in its own goroutine and waits for it. A panic fails this row only. A call still running after
// jrbTWait is reported as blocked; release, when not nil, then closes the descriptor the row holds on its FIFO, which
// gives a reader that waits on it end of file, and the call is joined. A call that stays blocked after that is
// bounded only by the timeout of the test binary.
func jrbTRun(t *testing.T, what string, release, call func()) {
	t.Helper()
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		call()
	}()
	timer := time.NewTimer(jrbTWait)
	defer timer.Stop()
	var panicked any
	select {
	case panicked = <-done:
	case <-timer.C:
		select {
		case panicked = <-done:
		default:
			t.Errorf("%s did not return within %v: it blocked", what, jrbTWait)
			if release != nil {
				release()
			}
			panicked = <-done
		}
	}
	if panicked != nil {
		t.Fatalf("%s panicked: %v", what, panicked)
	}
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

// jrbTWholeFileRead judges how much the process read during a call on a file of size bytes. The counter detects only a
// read of the part before the tail: growth of at least size minus the bound fails the row; growth above the bound
// plus jrbTReadMargin but below that is logged as inconclusive, because another reader in the process may account
// for it. It cannot see a memory mapping of the file, and one extra page read before the tail stays within the
// margin: the exact read bound is decided by reading the implementation.
func jrbTWholeFileRead(t *testing.T, size, read int64) {
	t.Helper()
	switch {
	case read >= size-jrbTMiB:
		t.Errorf("the call read %d bytes, at least the %d bytes before the tail of a %d-byte file: it read the whole file", read, size-jrbTMiB, size)
	case read > jrbTMiB+jrbTReadMargin:
		t.Logf("inconclusive: the call read %d bytes, above %d but below a read of the whole file", read, jrbTMiB+jrbTReadMargin)
	}
}

// jrbTFiller returns count distinct lines that are not JSON and that, each followed by eol, take exactly n bytes.
func jrbTFiller(n, count int, eol string) []string {
	room := n - count*len(eol)
	lines := make([]string, count)
	for i := range lines {
		width := room / count
		if i < room%count {
			width++
		}
		label := "#" + strconv.Itoa(i) + "#"
		lines[i] = label + strings.Repeat("#", width-len(label))
	}
	return lines
}

// jrbTJoin writes every line followed by eol.
func jrbTJoin(lines []string, eol string) string {
	var b strings.Builder
	for _, line := range lines {
		b.WriteString(line)
		b.WriteString(eol)
	}
	return b.String()
}

// jrbTIndexLines returns the records {"index":0} to {"index":count-1}.
func jrbTIndexLines(count int) []string {
	lines := make([]string, count)
	for i := range lines {
		lines[i] = fmt.Sprintf(`{"index":%d}`, i)
	}
	return lines
}

// jrbTShort abbreviates a value for a failure message, so that a megabyte line never reaches the log.
func jrbTShort(s string) string {
	if len(s) <= 80 {
		return s
	}
	return fmt.Sprintf("%s...(%d bytes)", s[:60], len(s))
}

// jrbTSameRecords compares the records' bytes in full; only the failure message abbreviates them.
func jrbTSameRecords(t *testing.T, want []string, got []jsontext.Value) {
	t.Helper()
	gotText := make([]string, 0, len(got))
	for _, v := range got {
		gotText = append(gotText, string(v))
	}
	if slices.Equal(want, gotText) {
		return
	}
	short := func(values []string) []string {
		out := make([]string, 0, len(values))
		for _, v := range values {
			out = append(out, jrbTShort(v))
		}
		return out
	}
	t.Errorf("records differ (abbreviated; -want +got):\n%s", gocmp.Diff(short(want), short(gotText)))
}

// jrbTSameBytes compares a journal with the expected bytes and reports only the lengths and the first difference.
func jrbTSameBytes(t *testing.T, want, got []byte) {
	t.Helper()
	if string(want) == string(got) {
		return
	}
	at := 0
	for at < len(want) && at < len(got) && want[at] == got[at] {
		at++
	}
	window := func(b []byte) []byte { return b[at:min(len(b), at+48)] }
	t.Errorf("journal: got %d bytes, want %d; first difference at byte %d: got %q, want %q", len(got), len(want), at, window(got), window(want))
}

// The journals below are built when a test asks for them, never at package initialisation. Each is built so that
// the 1 MiB tail starts at a chosen byte.

// jrbTExact is exactly 1 MiB and begins with a record that is a bare JSON number.
func jrbTExact() string {
	return "1234567\n" + jrbTJoin(jrbTFiller(jrbTMiB-8-14, 100, "\n"), "\n") + `{"last":true}` + "\n"
}

// jrbTOneOverLines are the lines after the first line of jrbTOneOver.
func jrbTOneOverLines() []string { return jrbTFiller(jrbTMiB+1-8, 100, "\n") }

// jrbTOneOver is 1 MiB and one byte: its tail starts one byte into its first line, "1234567".
func jrbTOneOver() string { return "1234567\n" + jrbTJoin(jrbTOneOverLines(), "\n") }

// jrbTOneOverRecords is a journal of 1 MiB and one byte that ends with a record.
func jrbTOneOverRecords() string {
	return "1234567\n" + jrbTJoin(jrbTFiller(jrbTMiB+1-8-14, 100, "\n"), "\n") + `{"last":true}` + "\n"
}

// jrbTInsideLine has its tail start ten bytes into the line "12345678901234567890", whose rest is itself a JSON
// number.
func jrbTInsideLine() string {
	return jrbTJoin(jrbTFiller(4096, 4, "\n"), "\n") + "12345678901234567890\n" + `{"after":1}` + "\n" + jrbTJoin(jrbTFiller(jrbTMiB-37, 100, "\n"), "\n") + `{"last":true}` + "\n"
}

// jrbTAtLineFeed has its tail start at the line feed that ends the line "1234567".
func jrbTAtLineFeed() string {
	return jrbTJoin(jrbTFiller(4096, 4, "\n"), "\n") + "1234567\n" + `{"after":1}` + "\n" + jrbTJoin(jrbTFiller(jrbTMiB-27, 100, "\n"), "\n") + `{"last":true}` + "\n"
}

// jrbTAtLineStart has its tail start exactly at the complete record {"first":1}: the byte before the tail is a line
// feed.
func jrbTAtLineStart() string {
	return jrbTJoin(jrbTFiller(4096, 4, "\n"), "\n") + `{"first":1}` + "\n" + `{"after":1}` + "\n" + jrbTJoin(jrbTFiller(jrbTMiB-38, 100, "\n"), "\n") + `{"last":true}` + "\n"
}

// jrbTUnterminated has its tail start at the line "12345" and ends with the record {"final":1} without a line feed.
func jrbTUnterminated() string {
	return jrbTJoin(jrbTFiller(4096, 4, "\n"), "\n") + "12345\n" + jrbTJoin(jrbTFiller(jrbTMiB-17, 100, "\n"), "\n") + `{"final":1}`
}

// jrbTLongString is a JSON string of 70 KiB of letters and its two quotes, longer than a 64 KiB line scanner takes.
func jrbTLongString() string { return `"` + strings.Repeat("x", 70<<10) + `"` }

// jrbTWithLongString has its tail start at the line "12345", then holds jrbTLongString on its own line.
func jrbTWithLongString() string {
	long := jrbTLongString()
	return jrbTJoin(jrbTFiller(4096, 4, "\n"), "\n") + "12345\n" + long + "\n" + jrbTJoin(jrbTFiller(jrbTMiB-6-len(long)-1-14, 100, "\n"), "\n") + `{"last":true}` + "\n"
}

// jrbTOverlong is one line of digits, 4 KiB longer than the bound, without a line feed.
func jrbTOverlong() string { return strings.Repeat("1", jrbTMiB+4096) }

// jrbTCRLFLines are the filler lines after the records of jrbTCRLF.
func jrbTCRLFLines() []string { return jrbTFiller(jrbTMiB-21, 100, "\r\n") }

// jrbTCRLF ends its lines with a carriage return and a line feed and has its tail start between the two that end
// the line "1234567"; an empty line separates its two records.
func jrbTCRLF() string {
	return jrbTJoin(jrbTFiller(4096, 4, "\r\n"), "\r\n") + "1234567\r\n" + `{"a":1}` + "\r\n\r\n" + `{"b":2}` + "\r\n" + jrbTJoin(jrbTCRLFLines(), "\r\n")
}

// jrbTJournalRow is what a row's setup made at the journal's name, for the checks after the call.
type jrbTJournalRow struct {
	file *jrbTFile
	link *jrbTLink
	fifo *jrbTFIFO
}

func (r jrbTJournalRow) release() func() {
	if r.fifo == nil {
		return nil
	}
	return r.fifo.release
}

func jrbTWithJournal(content string) func(t *testing.T, fx jrbTFixture) jrbTJournalRow {
	return func(t *testing.T, fx jrbTFixture) jrbTJournalRow {
		f := fx.logs.create(t, jrbTJournal, int64(len(content)), []byte(content))
		return jrbTJournalRow{file: &f}
	}
}

// jrbTLinkJournal makes the journal's name a symbolic link to a sibling journal that holds a record.
func jrbTLinkJournal(t *testing.T, fx jrbTFixture) jrbTJournalRow {
	t.Helper()
	target := fx.logs.create(t, jrbTLinkTarget, 16, []byte(`{"linked":true}`+"\n"))
	link := fx.logs.symlink(t, jrbTLinkTarget, jrbTJournal)
	return jrbTJournalRow{file: &target, link: &link}
}

func jrbTFIFOJournal(t *testing.T, fx jrbTFixture) jrbTJournalRow {
	t.Helper()
	q := fx.logs.mkfifo(t, jrbTJournal)
	return jrbTJournalRow{fifo: &q}
}

// jrbTNoJournal makes nothing at the journal's name and requires that nothing is there before the call.
func jrbTNoJournal(t *testing.T, fx jrbTFixture) jrbTJournalRow {
	t.Helper()
	fx.logs.absent(t, jrbTJournal)
	return jrbTJournalRow{}
}

func TestJournalTailRecords(t *testing.T) {
	tests := map[string]struct {
		setup    func(t *testing.T, fx jrbTFixture) jrbTJournalRow
		relative bool
		want     []string
	}{
		// Catches a bound that treats a journal of exactly 1 MiB as cut and drops its first record.
		"success: a journal of exactly 1 MiB is read whole, its first record included": {
			setup: jrbTWithJournal(jrbTExact()),
			want:  []string{"1234567", `{"last":true}`},
		},
		// Catches a bound one byte too large, which reads the whole journal and returns "1234567", and a version
		// that keeps the split first line, which returns "234567".
		"success: a journal one byte over 1 MiB loses the line the cut splits": {
			setup: jrbTWithJournal(jrbTOneOverRecords()),
			want:  []string{`{"last":true}`},
		},
		// Catches a version that keeps the partial line a tail begins with: its rest, "1234567890", is a JSON number.
		"success: a tail that begins inside a line loses that line and keeps the next": {
			setup: jrbTWithJournal(jrbTInsideLine()),
			want:  []string{`{"after":1}`, `{"last":true}`},
		},
		// Catches a version that discards the first complete line when the tail begins with a line feed.
		"success: a tail that begins at a line feed loses no complete record": {
			setup: jrbTWithJournal(jrbTAtLineFeed()),
			want:  []string{`{"after":1}`, `{"last":true}`},
		},
		// Catches a version that reads the byte before the tail and keeps a first line that begins at a line start:
		// {"first":1} is complete, but it is the tail's first line and is discarded.
		"success: a tail that begins exactly at a record still loses that record": {
			setup: jrbTWithJournal(jrbTAtLineStart()),
			want:  []string{`{"after":1}`, `{"last":true}`},
		},
		// Catches a reader that drops a valid last record because no line feed ends it.
		"success: a valid last record without a line feed is returned": {
			setup: jrbTWithJournal(jrbTUnterminated()),
			want:  []string{`{"final":1}`},
		},
		// Catches a reader with a line limit below the record's length, such as a line scanner's default of 64 KiB:
		// a valid JSON string of 70 KiB survives in the tail and is returned byte for byte.
		"success: a valid record longer than 64 KiB is returned whole": {
			setup: jrbTWithJournal(jrbTWithLongString()),
			want:  []string{jrbTLongString(), `{"last":true}`},
		},
		// Catches a version that keeps a tail without a line feed: one megabyte of digits is a JSON number.
		"success: a tail made of one overlong line gives no records": {
			setup: jrbTWithJournal(jrbTOverlong()),
			want:  nil,
		},
		// Catches a version that discards through the first carriage return and line feed pair, which loses
		// {"a":1}, and one that leaves carriage returns on the records.
		"success: a tail that begins between a carriage return and its line feed keeps the next record": {
			setup: jrbTWithJournal(jrbTCRLF()),
			want:  []string{`{"a":1}`, `{"b":2}`},
		},
		// Catches a version that follows a symbolic link at the journal's name to the sibling journal it names.
		"error: a symbolic link at the journal's name gives no records": {
			setup: jrbTLinkJournal,
			want:  nil,
		},
		// Catches a version that opens a FIFO at the journal's name for a blocking read.
		"error: a FIFO at the journal's name gives no records without blocking": {
			setup: jrbTFIFOJournal,
			want:  nil,
		},
		// Catches a version that reports records for a journal that does not exist, or creates it while reading.
		"error: a missing journal gives no records and is not created": {
			setup: jrbTNoJournal,
			want:  nil,
		},
		// Catches a version that resolves a relative state root against the working directory.
		"error: a relative state root gives no records": {
			setup:    jrbTWithJournal(`{"relative":true}` + "\n"),
			relative: true,
			want:     nil,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fx := jrbTNewFixture(t)
			made := tc.setup(t, fx)
			files := fx.files
			if tc.relative {
				t.Chdir(fx.base)
				files.StateDir = "state"
			}
			var got []jsontext.Value
			jrbTRun(t, "Records", made.release(), func() { got = files.Records() })
			jrbTSameRecords(t, tc.want, got)
			switch {
			case made.fifo != nil:
				made.fifo.check(t)
			case made.link != nil:
				made.link.check(t, jrbTLinkTarget)
			case made.file == nil:
				fx.logs.absent(t, jrbTJournal)
			}
		})
	}
}

func TestJournalTailRecord(t *testing.T) {
	exactLines := jrbTFiller(jrbTMiB, 250, "\r\n\r\n")
	index := jrbTIndexLines(250)
	insideLine := strings.Repeat("1", jrbTMiB) + "\n" + jrbTJoin(index, "\n")
	exactShort := "1234567\r\n\r\n" + jrbTJoin(jrbTFiller(jrbTMiB-11-15, 100, "\r\n"), "\r\n") + `{"last":true}` + "\r\n"
	tests := map[string]struct {
		content string
		want    string
	}{
		// Catches a bound that treats a journal of exactly 1 MiB as cut and rewrites it; below 200 lines the journal
		// keeps every byte, carriage returns and empty lines included, and only gains the record.
		"success: a journal of exactly 1 MiB with fewer than 200 lines is appended to without a rewrite": {
			content: exactShort,
			want:    exactShort + jrbTTick + "\n",
		},
		// Catches a version that stops trimming a journal of exactly 1 MiB: 250 lines become the newest 199, with
		// line feeds only and no empty lines.
		"success: a journal of exactly 1 MiB with 250 lines keeps its newest 199": {
			content: jrbTJoin(exactLines, "\r\n\r\n"),
			want:    jrbTJoin(exactLines[51:], "\n") + jrbTTick + "\n",
		},
		// Catches a version that does not trim a journal over the bound, or trims more or fewer lines than the
		// newest 199 complete lines of its tail.
		"success: a tail that begins inside a line keeps the newest 199 complete lines": {
			content: insideLine,
			want:    jrbTJoin(index[51:], "\n") + jrbTTick + "\n",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fx := jrbTNewFixture(t)
			journal := fx.logs.create(t, jrbTJournal, int64(len(tc.content)), []byte(tc.content))
			jrbTRun(t, "Record", nil, func() { fx.files.Record("tick", nil) })
			// read fails the row if the journal was replaced rather than rewritten in place.
			jrbTSameBytes(t, []byte(tc.want), journal.read(t, len(tc.want)))
		})
	}
}

// TestJournalTailRecordShortTail holds the rows where a journal over the bound has fewer than 200 complete lines in
// its tail: one Record call rewrites it in place from that tail even so. After the rewrite the file holds that one
// tail's surviving lines, at most the newest 199, followed by the new record, so it may be larger than 1 MiB by that
// record; the bound is on what is read, and the next call again reads only the last 1 MiB.
func TestJournalTailRecordShortTail(t *testing.T) {
	tests := map[string]struct {
		content string
		// want lists the journals a correct Record may leave; a rewrite that keeps no line may leave it empty or
		// holding one line feed before the record is appended.
		want []string
	}{
		// Catches a bound one byte too large and a Record that leaves a journal over the bound as it is: the split
		// first line goes, the rest of the tail is rewritten whole, and the record follows it. The result is larger
		// than 1 MiB by about the record, and that is correct: the file holds one tail's surviving lines plus the
		// new record.
		"success: a journal one byte over 1 MiB is rewritten without its split first line": {
			content: jrbTOneOver(),
			want:    []string{jrbTJoin(jrbTOneOverLines(), "\n") + jrbTTick + "\n"},
		},
		// Catches a Record that keeps an overlong line, or leaves the journal as it is.
		"success: a journal of one overlong line is left with the new record alone": {
			content: jrbTOverlong(),
			want:    []string{jrbTTick + "\n", "\n" + jrbTTick + "\n"},
		},
		// Catches a rewrite that keeps carriage returns or empty lines, or loses {"a":1} after a cut between a
		// carriage return and its line feed.
		"success: a journal over the bound with carriage returns is rewritten with line feeds only": {
			content: jrbTCRLF(),
			want:    []string{`{"a":1}` + "\n" + `{"b":2}` + "\n" + jrbTJoin(jrbTCRLFLines(), "\n") + jrbTTick + "\n"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fx := jrbTNewFixture(t)
			journal := fx.logs.create(t, jrbTJournal, int64(len(tc.content)), []byte(tc.content))
			jrbTRun(t, "Record", nil, func() { fx.files.Record("tick", nil) })
			limit := 0
			for _, w := range tc.want {
				limit = max(limit, len(w))
			}
			// read fails the row if the journal was replaced rather than rewritten in place.
			got := journal.read(t, limit)
			if !slices.Contains(tc.want, string(got)) {
				jrbTSameBytes(t, []byte(tc.want[0]), got)
			}
		})
	}
}

func TestJournalTailRecordRefusals(t *testing.T) {
	tests := map[string]struct {
		setup    func(t *testing.T, fx jrbTFixture) jrbTJournalRow
		relative bool
		check    func(t *testing.T, fx jrbTFixture, made jrbTJournalRow)
	}{
		// Catches a version that follows a symbolic link at the journal's name, or replaces the link with a file.
		"error: a symbolic link at the journal's name is neither followed nor replaced": {
			setup: jrbTLinkJournal,
			check: func(t *testing.T, fx jrbTFixture, made jrbTJournalRow) {
				made.link.check(t, jrbTLinkTarget)
				equal(t, `{"linked":true}`+"\n", string(made.file.read(t, 16)))
				equal(t, []string{jrbTJournal, jrbTLinkTarget}, fx.logs.names(t))
			},
		},
		// Catches a version that opens a FIFO at the journal's name for a blocking read, or replaces it with a file.
		"error: a FIFO at the journal's name is neither read nor replaced": {
			setup: jrbTFIFOJournal,
			check: func(t *testing.T, fx jrbTFixture, made jrbTJournalRow) {
				made.fifo.check(t)
				equal(t, []string{jrbTJournal}, fx.logs.names(t))
			},
		},
		// Catches a version that no longer creates a missing journal with the append.
		"success: a missing journal is created by the append": {
			setup: jrbTNoJournal,
			check: func(t *testing.T, fx jrbTFixture, _ jrbTJournalRow) {
				jrbTSameBytes(t, []byte(jrbTTick+"\n"), fx.logs.readNew(t, jrbTJournal, len(jrbTTick)+1))
			},
		},
		// Catches a version that resolves a relative state root against the working directory and writes there.
		"error: a relative state root writes nothing": {
			setup:    jrbTNoJournal,
			relative: true,
			check: func(t *testing.T, fx jrbTFixture, _ jrbTJournalRow) {
				equal(t, []string(nil), fx.logs.names(t))
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fx := jrbTNewFixture(t)
			made := tc.setup(t, fx)
			files := fx.files
			if tc.relative {
				t.Chdir(fx.base)
				files.StateDir = "state"
			}
			jrbTRun(t, "Record", made.release(), func() { files.Record("tick", nil) })
			tc.check(t, fx, made)
		})
	}
}

// TestJournalTailReadBound detects a read of the whole journal. It does not decide the exact read bound: see
// jrbTWholeFileRead.
func TestJournalTailReadBound(t *testing.T) {
	const size = 64 << 20
	index := jrbTIndexLines(250)
	tests := map[string]struct {
		call func(f lifecycle.Files, got *[]jsontext.Value)
		// journal is the journal the call must leave; empty when the call only reads.
		journal string
		want    []string
	}{
		// Catches a Records that reads the whole journal and keeps only its end.
		"success: Records does not read a 64 MiB journal whole": {
			call: func(f lifecycle.Files, got *[]jsontext.Value) { *got = f.Records() },
			want: index,
		},
		// Catches a Record that reads the whole journal before it trims it.
		"success: Record does not read a 64 MiB journal whole and keeps its newest 199 lines": {
			call:    func(f lifecycle.Files, _ *[]jsontext.Value) { f.Record("tick", nil) },
			journal: jrbTJoin(index[51:], "\n") + jrbTTick + "\n",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fx := jrbTNewFixture(t)
			journal := fx.logs.create(t, jrbTJournal, size, []byte("\n"+jrbTJoin(index, "\n")))
			var got []jsontext.Value
			before, counted := jrbTReadCounter(t)
			jrbTRun(t, "the call", nil, func() { tc.call(fx.files, &got) })
			after, _ := jrbTReadCounter(t)
			if tc.journal != "" {
				jrbTSameBytes(t, []byte(tc.journal), journal.read(t, len(tc.journal)))
			} else {
				jrbTSameRecords(t, tc.want, got)
			}
			if !counted {
				t.Logf("a whole-file read is not detected on %s: it keeps no per-process read counter", runtime.GOOS)
				return
			}
			jrbTWholeFileRead(t, size, after-before)
		})
	}
}
