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

//go:build process && (linux || darwin)

package gatewaytest

import (
	"errors"
	"io"
	"os"
	"slices"
	"syscall"
	"testing"
	"time"
)

// natFixScriptRowsTRewrite replaces the content of the scripted trial's tickets file with data in place, keeping
// the file itself. The file is first opened and verified through the retained staged directory, without following
// a link, as the staged one-version-ticket file (identity, owner, mode 0400, one link, length); that descriptor
// grants the owner write permission for the rewrite only and restores the original mode on every path. The
// descriptor that writes is opened beneath the same retained directory without following a link and must be the
// verified file before any byte changes. Afterwards the descriptor must still show the identity the basename names,
// the owner, the original mode, one link and exactly len(data) bytes holding data, and the entry must still name it.
// Any other state is a fixture failure, never a pass; no byte of the file is printed.
func natFixScriptRowsTRewrite(t *testing.T, s *natFixWorkerTTrial, data []byte) {
	t.Helper()
	held := s.openTickets(t)
	before, err := held.Stat()
	if err != nil {
		t.Fatalf("fixture error: state the verified tickets descriptor: %s", natFixWorkerTClass(err))
	}
	mode := before.Mode().Perm()
	if err := held.Chmod(mode | 0o200); err != nil {
		t.Fatalf("fixture error: grant the owner write permission through the tickets descriptor: %s", natFixWorkerTClass(err))
	}
	restored := false
	defer func() {
		if restored {
			return
		}
		if err := held.Chmod(mode); err != nil {
			t.Errorf("fixture error: restore the tickets file's mode: %s", natFixWorkerTClass(err))
		}
	}()
	w, err := s.dir.OpenFile("tickets", os.O_WRONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("fixture error: open the tickets file for writing: %s", natFixWorkerTClass(err))
	}
	natFixWorkerTCloseAtCleanup(t, w)
	if opened, err := w.Stat(); err != nil || !opened.Mode().IsRegular() || !os.SameFile(opened, before) {
		t.Fatalf("fixture error: the descriptor opened for writing is not the verified tickets file (%s)", natFixWorkerTClass(err))
	}
	err = w.Truncate(int64(len(data)))
	if err == nil {
		_, err = w.WriteAt(data, 0)
	}
	if err := errors.Join(err, w.Close()); err != nil {
		t.Fatalf("fixture error: rewrite the tickets file in place: %s", natFixWorkerTClass(err))
	}
	restored = true
	if err := held.Chmod(mode); err != nil {
		t.Fatalf("fixture error: restore the tickets file's mode: %s", natFixWorkerTClass(err))
	}
	after, err := held.Stat()
	if err != nil {
		t.Fatalf("fixture error: state the tickets descriptor after the rewrite: %s", natFixWorkerTClass(err))
	}
	id, ok := identityOf(after)
	st, _ := after.Sys().(*syscall.Stat_t)
	switch {
	case !ok || st == nil || !after.Mode().IsRegular():
		t.Fatalf("fixture error: the tickets file is no longer a regular file after the rewrite")
	case !os.SameFile(after, before) || id.dev != s.ticketsDev || id.ino != s.ticketsIno:
		t.Fatalf("fixture error: the tickets file's identity changed during the rewrite")
	case id.uid != uint32(os.Geteuid()):
		t.Fatalf("fixture error: the tickets file's owner changed during the rewrite")
	case after.Mode().Perm() != mode:
		t.Fatalf("fixture error: the tickets file's mode is %v after the rewrite, want %v", after.Mode().Perm(), mode)
	case uint64(st.Nlink) != 1:
		t.Fatalf("fixture error: the tickets file's link count is %d after the rewrite, want 1", st.Nlink)
	case id.size != int64(len(data)):
		t.Fatalf("fixture error: the tickets file holds %d bytes after the rewrite, want %d", id.size, len(data))
	}
	back, err := io.ReadAll(io.NewSectionReader(held, 0, int64(len(data))+1))
	if err != nil || len(back) != len(data) || string(back) != string(data) {
		t.Fatalf("fixture error: the tickets file reads back %d bytes (%s) that differ from the %d written", len(back), natFixWorkerTClass(err), len(data))
	}
	if named, err := s.dir.Lstat("tickets"); err != nil || !os.SameFile(named, after) {
		t.Fatalf("fixture error: the tickets entry no longer names the rewritten file: %s", natFixWorkerTClass(err))
	}
}

func TestNativeScriptedTicketsShape(t *testing.T) {
	// The scripted role's tickets file has exactly one valid shape: the two count bytes naming one version ticket and
	// no worker ticket, then that one 16-byte ticket. Each error row keeps the file itself (device and inode, owner,
	// mode 0400, one link, as staged) and changes only its content, in place, after a control launch on the unchanged
	// trial proved the listener watch and the image on this host. The launch that follows must exit 64 as an invalid
	// credential without ever connecting to the trial's listener, and write nothing to stdout or stderr. The success
	// row writes the original bytes back the same way and requires a complete exchange, so the rewrite procedure
	// itself cannot be what refuses the error rows. The counts are literals; the ticket bytes are the staged ones,
	// copied without being printed.
	tests := map[string]struct {
		// content builds the planted file from the staged one, header and ticket, and a fresh random ticket.
		content func(staged, other []byte) []byte
		valid   bool
	}{
		// A child that reads up to the expected length and accepts a short read, or checks only that the counts and
		// at least the header are present, presents a cut ticket and connects.
		"error: the tickets file cut short by one byte": {
			content: func(staged, _ []byte) []byte { return slices.Clone(staged[:len(staged)-1]) },
		},
		// A child that reads only the expected length and ignores what follows it connects with the staged ticket.
		"error: the tickets file extended by one byte": {
			content: func(staged, _ []byte) []byte { return slices.Concat(staged, []byte{0}) },
		},
		// A child that reuses the generic bank loader, which accepts any counts whose length matches, takes the
		// staged ticket as the first version ticket and connects.
		"error: a well-formed file of two version tickets and no worker ticket": {
			content: func(staged, other []byte) []byte { return slices.Concat([]byte{2, 0}, staged[2:], other) },
		},
		// A child that checks the version count alone, or reuses the generic bank loader, takes the staged ticket as
		// its version ticket and connects.
		"error: a well-formed file of one version ticket and one worker ticket": {
			content: func(staged, other []byte) []byte { return slices.Concat([]byte{1, 1}, staged[2:], other) },
		},
		// A child that accepts an empty bank presents a ticket that is not in the file (zero bytes or stale memory)
		// and connects, or ends with another status than an invalid credential.
		"error: the header alone with no ticket": {
			content: func(_, _ []byte) []byte { return []byte{0, 0} },
		},
		// The valid length with other counts: a child that checks only the file's length, never its counts, takes
		// the bytes after the header as its version ticket and connects.
		"error: a well-formed file of one worker ticket and no version ticket at the valid length": {
			content: func(staged, _ []byte) []byte { return slices.Concat([]byte{0, 1}, staged[2:]) },
		},
		// A child that refuses a tickets file whose content or times changed after staging, rather than one whose
		// identity, mode, length or counts are wrong, refuses this launch.
		"success: the staged bytes written back in place": {
			content: func(staged, _ []byte) []byte { return slices.Clone(staged) },
			valid:   true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newNativeHarness(t)
			s := natFixScriptTPrepare(t, h, 0, true)
			natFixScriptTWatchedControl(t, h, s)
			staged := s.tickets(t)
			if staged[0] != 1 || staged[1] != 0 {
				t.Fatalf("fixture error: the staged tickets header does not name one version ticket and no worker ticket; the planted shape is undefined")
			}
			other := natFixWorkerTMustHex(natFixWorkerTHex(t, nativeSecretLen))
			natFixScriptRowsTRewrite(t, s, tt.content(staged, other))
			if !tt.valid {
				l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
				natFixWorkerTNoConnection(t, s, l.child)
				natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTRowLimit), exitedWith(natFixScriptTRefusedLocator), "")
				return
			}
			// The one ticket was spent by the control launch's accept, so the row plays the controller itself: the
			// AUTH is verified field by field against the rewritten file's ticket and the staged image, then the
			// exchange of a valid version runs to RECEIVED and the selected status.
			script := NativeVersionScript{Output: 2, Version: [3]uint32{1, 2, 5}}
			deadline := time.Now().Add(natFixWorkerTRowLimit)
			l := natFixScriptTLaunchPiped(t, h, s, []string{"version"}, []string{})
			conn := natFixScriptTRawAnnounced(t, s, l, natFixScriptTAdmitPayload(0, script), deadline)
			if conn == nil {
				return
			}
			natFixWorkerTWriteRaw(t, conn, deadline, natFixScriptTFrame(natFixScriptTOpRelease, nil))
			const want = "1.2.5\n"
			if !natFixWorkerTSame(t, "stdout after RELEASE", natFixScriptTDrain(t, l.stdout, len(want), time.Now().Add(natFixWorkerTNoIO)), want) {
				return
			}
			if !natFixScriptTExpect(t, conn, natFixScriptTOpPrinted, nil, "PRINTED") {
				return
			}
			natFixWorkerTWriteRaw(t, conn, deadline, natFixScriptTFrame(natFixScriptTOpReceived, nil))
			natFixScriptTEnd(t, l, time.Now().Add(natFixWorkerTRowLimit), exitedWith(0), "")
		})
	}
}
