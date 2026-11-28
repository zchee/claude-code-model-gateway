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

//go:build linux

package pins_test

import (
	"encoding/binary"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

// pinsTWatcher counts the arrivals of one name in a directory by rename, through an inotify queue
// that is opened before the writer runs and drained after it has ended. The kernel merges unread
// events that are identical but for their rename cookie, so two arrivals with nothing between them
// would read as one; the watcher therefore also takes the departure of each rename, from the
// directory itself (a sibling staged beside the destination) or from the landed writer's private
// staging subdirectory, which it creates beforehand. Departure and arrival alternate in the queue,
// so arrivals are never adjacent, and every counted arrival must pair with a departure by cookie.
type pinsTWatcher struct {
	fd, dir int
	name    string
}

// pinsTWatch starts watching dir for name arriving by rename.
func pinsTWatch(t *testing.T, dir, name string) *pinsTWatcher {
	t.Helper()
	staging := filepath.Join(dir, atomicfile.StagingDirName)
	if err := os.Mkdir(staging, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		t.Fatal(err)
	}
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	wd, err := unix.InotifyAddWatch(fd, dir, unix.IN_MOVED_TO|unix.IN_MOVED_FROM)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unix.InotifyAddWatch(fd, staging, unix.IN_MOVED_FROM); err != nil {
		t.Fatal(err)
	}
	return &pinsTWatcher{fd: fd, dir: wd, name: name}
}

// arrivals drains the queue and returns how many times the name arrived in the directory by rename.
// decided is false, and the row fails, when the queue overflowed or an arrival has no departure in
// the watched directories, since then merged arrivals cannot be ruled out.
func (w *pinsTWatcher) arrivals(t *testing.T) (count int, decided bool) {
	t.Helper()
	buf := make([]byte, 64*1024)
	departed := map[uint32]bool{}
	var arrived []uint32
	for {
		n, err := unix.Read(w.fd, buf)
		if errors.Is(err, unix.EAGAIN) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		for off := 0; off+unix.SizeofInotifyEvent <= n; {
			wd := int(int32(binary.NativeEndian.Uint32(buf[off:])))
			mask := binary.NativeEndian.Uint32(buf[off+4:])
			cookie := binary.NativeEndian.Uint32(buf[off+8:])
			size := int(binary.NativeEndian.Uint32(buf[off+12:]))
			name := strings.TrimRight(string(buf[off+unix.SizeofInotifyEvent:off+unix.SizeofInotifyEvent+size]), "\x00")
			if mask&unix.IN_Q_OVERFLOW != 0 {
				t.Errorf("the rename watch on %s overflowed, so its count decides nothing", w.name)
				return 0, false
			}
			switch {
			case mask&unix.IN_MOVED_FROM != 0:
				departed[cookie] = true
			case mask&unix.IN_MOVED_TO != 0 && wd == w.dir && name == w.name:
				arrived = append(arrived, cookie)
			}
			off += unix.SizeofInotifyEvent + size
		}
	}
	for _, cookie := range arrived {
		if !departed[cookie] {
			t.Errorf("%s arrived by a rename from outside its directory and the staging subdirectory, so merged arrivals cannot be ruled out", w.name)
			return len(arrived), false
		}
	}
	return len(arrived), true
}
