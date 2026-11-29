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

package cli_test

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// cliWTImagePark is the lowest descriptor the row process moves the image socket's inherited end to; like the
// witness, it lies far above any descriptor a start in the row process hands over.
const cliWTImagePark = cliWTWitnessPark + 16

// cliWTImageWatch is the row process's side of the image observation: its own executable, opened before serve-shim
// starts, and a datagram socket pair whose receiving end asks the kernel for each sender's credentials.
type cliWTImageWatch struct {
	exe, recv, child int
}

// cliWTWatchImage opens the row process's executable and the socket pair. The sending end is moved, without
// close-on-exec, to cliWTImagePark or above, so the worker inherits it.
func cliWTWatchImage() (*cliWTImageWatch, error) {
	exe, err := unix.Open("/proc/self/exe", unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open /proc/self/exe: %w", err)
	}
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, errors.Join(err, unix.Close(exe))
	}
	child, err := unix.FcntlInt(uintptr(pair[1]), unix.F_DUPFD, cliWTImagePark)
	closeErr := unix.Close(pair[1])
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = unix.SetsockoptInt(pair[0], unix.SOL_SOCKET, unix.SO_PASSCRED, 1)
	}
	if err != nil {
		if child >= 0 {
			err = errors.Join(err, unix.Close(child))
		}
		return nil, errors.Join(err, unix.Close(pair[0]), unix.Close(exe))
	}
	return &cliWTImageWatch{exe: exe, recv: pair[0], child: child}, nil
}

// env holds the settings that tell the worker where its end of the socket is and which socket it must be.
func (w *cliWTImageWatch) env() (map[string]string, error) {
	var st unix.Stat_t
	if err := unix.Fstat(w.child, &st); err != nil {
		return nil, err
	}
	return map[string]string{
		cliWTImageKey:   strconv.Itoa(w.child),
		cliWTImageIDKey: fmt.Sprintf("%d:%d", st.Dev, st.Ino),
	}, nil
}

// collect reads every image message queued on the socket, waiting up to budget for one sent by child. For each it
// reports the sender the kernel names and whether the descriptor it carries is the row process's own executable.
func (w *cliWTImageWatch) collect(budget time.Duration, child int) ([]cliWTImageSender, bool, error) {
	var own unix.Stat_t
	if err := unix.Fstat(w.exe, &own); err != nil {
		return nil, true, err
	}
	deadline := time.Now().Add(budget)
	var senders []cliWTImageSender
	for {
		buf := make([]byte, 1)
		oob := make([]byte, unix.CmsgSpace(4)+unix.CmsgSpace(unix.SizeofUcred))
		_, oobn, _, _, err := unix.Recvmsg(w.recv, buf, oob, unix.MSG_DONTWAIT|unix.MSG_CMSG_CLOEXEC)
		switch {
		case errors.Is(err, unix.EAGAIN):
			for _, s := range senders {
				if s.PID == child {
					return senders, true, nil
				}
			}
			if !time.Now().Before(deadline) {
				return senders, true, nil
			}
			time.Sleep(20 * time.Millisecond)
			continue
		case err != nil:
			return senders, true, err
		}
		sender, err := cliWTImageMessage(oob[:oobn], own)
		if err != nil {
			return senders, true, err
		}
		senders = append(senders, sender)
	}
}

// cliWTImageMessage reads one message's control data: the sender's credentials and the one descriptor it carries,
// which is compared with own by device and inode and then closed.
func cliWTImageMessage(oob []byte, own unix.Stat_t) (cliWTImageSender, error) {
	messages, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return cliWTImageSender{}, err
	}
	var sender cliWTImageSender
	var fds []int
	credentials := false
	for i := range messages {
		if cred, err := unix.ParseUnixCredentials(&messages[i]); err == nil {
			sender.PID, credentials = int(cred.Pid), true
			continue
		}
		if rights, err := unix.ParseUnixRights(&messages[i]); err == nil {
			fds = append(fds, rights...)
		}
	}
	defer func() {
		for _, fd := range fds {
			_ = unix.Close(fd)
		}
	}()
	if !credentials || len(fds) != 1 {
		return cliWTImageSender{}, fmt.Errorf("an image message carried %d descriptors and credentials %v, want one descriptor with credentials", len(fds), credentials)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fds[0], &st); err != nil {
		return cliWTImageSender{}, err
	}
	sender.SameImage = st.Dev == own.Dev && st.Ino == own.Ino
	return sender, nil
}

// close releases the row process's descriptors of the observation.
func (w *cliWTImageWatch) close() {
	_, _, _ = unix.Close(w.child), unix.Close(w.recv), unix.Close(w.exe)
}
