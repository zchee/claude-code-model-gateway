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

//go:build process && linux

package launch_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// cmdStopTOpenWatch observes, through inotify, which entries of one directory any process opened after the watch was
// armed. The kernel queues the events; the row reads them only when it asks.
type cmdStopTOpenWatch struct {
	fd int
}

// cmdStopTWatchOpens arms a watch for opens of entries of dir. The watch is closed when the row ends.
func cmdStopTWatchOpens(t *testing.T, dir string) *cmdStopTOpenWatch {
	t.Helper()
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		t.Fatalf("fixture error: inotify_init1: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	if _, err := unix.InotifyAddWatch(fd, dir, unix.IN_OPEN|unix.IN_Q_OVERFLOW); err != nil {
		t.Fatalf("fixture error: inotify_add_watch: %v", err)
	}
	return &cmdStopTOpenWatch{fd: fd}
}

// opened reports whether an entry named name was opened since the watch was armed or last drained, and consumes the
// queued events. decided is false only where no such observation exists; on Linux it is always true. A queue
// overflow is an error: the observation is lost.
func (o *cmdStopTOpenWatch) opened(name string) (seen, decided bool, err error) {
	buf := make([]byte, 64<<10)
	// Every read, an interrupted one included, is made before one absolute deadline.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if !time.Now().Before(deadline) {
			return seen, true, errors.New("the inotify queue was still being read at its deadline; the open observation is lost")
		}
		n, err := unix.Read(o.fd, buf)
		if errors.Is(err, unix.EAGAIN) || (err == nil && n == 0) {
			return seen, true, nil
		}
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return seen, true, fmt.Errorf("read the inotify queue: %w", err)
		}
		for off := 0; off+unix.SizeofInotifyEvent <= n; {
			ev := (*unix.InotifyEvent)(unsafe.Pointer(&buf[off]))
			start := off + unix.SizeofInotifyEvent
			end := start + int(ev.Len)
			if end > n {
				return seen, true, errors.New("truncated inotify event")
			}
			if ev.Mask&unix.IN_Q_OVERFLOW != 0 {
				return seen, true, errors.New("the inotify queue overflowed; the open observation is lost")
			}
			if string(bytes.TrimRight(buf[start:end], "\x00")) == name {
				seen = true
			}
			off = end
		}
	}
}

// drain discards every queued event, so that a later opened answers only for opens after this call.
func (o *cmdStopTOpenWatch) drain() error {
	_, _, err := o.opened("")
	return err
}
