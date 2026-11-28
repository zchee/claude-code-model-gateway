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

package ownership_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"testing"

	"golang.org/x/sys/unix"
)

// authRChangeMask is every event that changes an entry: a write, a metadata change, a creation, a removal or a rename.
// The close of a descriptor opened for writing is not one: Linux reports it whether or not anything was written.
const authRChangeMask = unix.IN_MODIFY | unix.IN_ATTRIB | unix.IN_CREATE | unix.IN_DELETE | unix.IN_MOVED_FROM |
	unix.IN_MOVED_TO | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF

// authRWatch is a non-blocking inotify instance that watches the fixture's directories during one call.
type authRWatch struct {
	fd   int
	dirs map[int32]string
}

// authRWatchStart watches every event in dirs from now on. Each watch names its directory through the descriptor the
// fixture holds, so it is the fixture's own directory whatever happened to its path.
func authRWatchStart(t *testing.T, dirs []authRDir) *authRWatch {
	t.Helper()
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		t.Fatalf("inotify_init1: %v", err)
	}
	w := &authRWatch{fd: fd, dirs: map[int32]string{}}
	t.Cleanup(w.close)
	for _, d := range dirs {
		wd, err := unix.InotifyAddWatch(fd, "/proc/self/fd/"+strconv.Itoa(d.fd), unix.IN_ALL_EVENTS|unix.IN_ONLYDIR)
		if err != nil {
			t.Fatalf("watch %s: %v", d.path, err)
		}
		w.dirs[int32(wd)] = d.path
	}
	return w
}

// authROpenLinkPin opens the symbolic link name in dirfd itself, without following it, as a descriptor that keeps its
// inode alive.
func authROpenLinkPin(dirfd int, name string) (int, error) {
	return unix.Openat(dirfd, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
}

func (w *authRWatch) close() {
	if w.fd >= 0 {
		_ = unix.Close(w.fd)
		w.fd = -1
	}
}

// stop returns every event queued since the start and closes the instance, so that the fixture's own observations
// after the call are not watched. The kernel queues an event before the system call that caused it returns, so once
// the call has returned, everything it did is in the queue.
func (w *authRWatch) stop(t *testing.T) ([]authREvent, bool) {
	t.Helper()
	defer w.close()
	var events []authREvent
	buf := make([]byte, 64<<10)
	for {
		n, err := unix.Read(w.fd, buf)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.EAGAIN) {
			return events, true
		}
		if err != nil {
			t.Fatalf("read the events of the call: %v", err)
		}
		for rest := buf[:n]; len(rest) > 0; {
			if len(rest) < unix.SizeofInotifyEvent {
				t.Fatalf("a truncated event of %d bytes", len(rest))
			}
			wd := int32(binary.NativeEndian.Uint32(rest[0:4]))
			mask := binary.NativeEndian.Uint32(rest[4:8])
			size := int(binary.NativeEndian.Uint32(rest[12:16]))
			if len(rest) < unix.SizeofInotifyEvent+size {
				t.Fatalf("an event whose name runs past the %d bytes read", n)
			}
			name := rest[unix.SizeofInotifyEvent : unix.SizeofInotifyEvent+size]
			if i := bytes.IndexByte(name, 0); i >= 0 {
				name = name[:i]
			}
			rest = rest[unix.SizeofInotifyEvent+size:]
			if mask&unix.IN_IGNORED != 0 {
				continue
			}
			events = append(events, authREvent{
				dir:      w.dirs[wd],
				name:     string(name),
				what:     fmt.Sprintf("inotify mask %#x", mask),
				changes:  mask&authRChangeMask != 0,
				overflow: mask&unix.IN_Q_OVERFLOW != 0,
			})
		}
	}
}
