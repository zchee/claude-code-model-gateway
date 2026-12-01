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

package pickerguard

import (
	"encoding/binary"
	"errors"
	"strings"

	"golang.org/x/sys/unix"
)

// pickTWatchMask selects the changes that create, remove, rename or write a name in the watched directory.
const pickTWatchMask = unix.IN_CREATE | unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_MODIFY

// pickTWatch starts an inotify watch of dir. The returned function drains the events the kernel queued, in
// order, as "KIND name" strings, and ends the watch. The kernel queues each event when the change happens, so
// draining after the call under test returns sees every change it made.
func pickTWatch(dir string) (func() ([]string, error), error) {
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		return nil, err
	}
	if _, err := unix.InotifyAddWatch(fd, dir, pickTWatchMask); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return func() ([]string, error) {
		defer func() { _ = unix.Close(fd) }()
		var events []string
		buf := make([]byte, 64<<10)
		for {
			n, err := unix.Read(fd, buf)
			if errors.Is(err, unix.EAGAIN) {
				return events, nil
			}
			if err != nil {
				return events, err
			}
			for off := 0; off+unix.SizeofInotifyEvent <= n; {
				mask := binary.NativeEndian.Uint32(buf[off+4:])
				size := int(binary.NativeEndian.Uint32(buf[off+12:]))
				if mask&unix.IN_Q_OVERFLOW != 0 {
					return events, errors.New("inotify queue overflow")
				}
				name := strings.TrimRight(string(buf[off+unix.SizeofInotifyEvent:off+unix.SizeofInotifyEvent+size]), "\x00")
				events = append(events, pickTEventKind(mask)+" "+name)
				off += unix.SizeofInotifyEvent + size
			}
		}
	}, nil
}

// pickTEventKind names the change an inotify mask reports.
func pickTEventKind(mask uint32) string {
	switch {
	case mask&unix.IN_MOVED_TO != 0:
		return "MOVED_TO"
	case mask&unix.IN_MOVED_FROM != 0:
		return "MOVED_FROM"
	case mask&unix.IN_DELETE != 0:
		return "DELETE"
	case mask&unix.IN_CREATE != 0:
		return "CREATE"
	case mask&unix.IN_MODIFY != 0:
		return "MODIFY"
	default:
		return "OTHER"
	}
}
