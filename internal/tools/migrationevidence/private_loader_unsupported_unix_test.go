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

//go:build unix && (!linux || android)

package main

import (
	"errors"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// rehEvPrivTShape describes the held observation root and the literal original.json beneath it through the row's
// own descriptor and without following a link: the identity, type, every mode bit and owner of both, and the
// record's link count and exact bytes, read no further than the record's length plus one.
func rehEvPrivTShape(t *testing.T, s *rehEvPrivTSourced) []rehEvTEntry {
	t.Helper()
	fd := int(s.source.root.Fd())
	st, id := rehEvPrivTFstat(t, "the held observation root", fd)
	root := rehEvTEntry{
		Name: "observation",
		Type: rehEvTType(uint32(st.Mode)),
		Perm: uint32(st.Mode) & 0o7777,
		Dev:  id.Dev,
		Ino:  id.Ino,
		UID:  st.Uid,
	}
	held := &rehEvTHeld{path: "the held observation root", fd: fd, known: map[string]int{"original.json": len(s.record)}}
	return []rehEvTEntry{root, held.entry(t, "original.json")}
}

// TestPrivateEvidenceLoaderUnsupported requires the loader to fail closed on the unix systems where it is not
// supported (every one but Linux; Android, which also carries the linux build tag, is not Linux here): it reports
// the system as unsupported and leaves the source as it found it.
func TestPrivateEvidenceLoaderUnsupported(t *testing.T) {
	tests := map[string]struct {
		want error
	}{
		// The tree is the one the Linux admission control admits: the same baseline root and record, built by the
		// same fixture. Catches a loader that, where it is not supported, still reads the source and admits it, or
		// refuses it with an error that does not report the system as unsupported.
		//
		// The observations before and after the call and the shape check below show only that nothing visible
		// changed: the root and the record keep their identity, every mode bit and their bytes, and the caller's
		// root descriptor still names the root and can be listed. They cannot show that the loader looked nothing
		// up, opened nothing and left no descriptor open, because a read-only open leaves no trace in them; that
		// the loader returns before it inspects its argument is checked by reading the body.
		"error: the admitted source where the loader is unsupported": {
			want: errors.ErrUnsupported,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s := rehEvPrivTNewSourced(t)
			// The admitted shape, fixed by the fixture: a root of exact mode 0700 and a single-link regular record
			// of exact mode 0600 holding the encoded record, both owned by the expected observer.
			want := []rehEvTEntry{
				{
					Name: "observation",
					Type: "directory",
					Perm: 0o700,
					Dev:  s.rootID.Dev,
					Ino:  s.rootID.Ino,
					UID:  s.source.observerUID,
				},
				{
					Name:  "original.json",
					Type:  "regular",
					Perm:  0o600,
					Nlink: 1,
					Dev:   s.recordID.Dev,
					Ino:   s.recordID.Ino,
					UID:   s.source.observerUID,
					Data:  string(s.record),
				},
			}
			if diff := gocmp.Diff(want, rehEvPrivTShape(t, s)); diff != "" {
				t.Fatalf("fixture fault: the observation source is not the admitted shape (-want +got):\n%s", diff)
			}

			_, ok, err := s.load(t, s.source)
			if !ok {
				return
			}
			if !errors.Is(err, tt.want) {
				t.Errorf("readPrivateOriginal returned %v, want an error matching %v", err, tt.want)
			}
			if diff := gocmp.Diff(want, rehEvPrivTShape(t, s)); diff != "" {
				t.Errorf("the observation source changed across the call (-want +got):\n%s", diff)
			}
		})
	}
}
