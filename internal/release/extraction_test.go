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

//go:build linux || darwin

package release

import (
	"archive/tar"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

func TestReleaseExtraction(t *testing.T) {
	t.Parallel()
	proxy := relTMember{Name: relTProxyName, Body: relTPayload, Mode: 0o755}
	// big spans many read buffers; its first and last bytes differ, so a copy cut short or shifted shows.
	big := relTBinary(3*32<<10 + 4099)
	readme := relTMember{Name: "README.md", Body: strings.Repeat("r", 1000)}
	tests := map[string]struct {
		members []relTMember
		// padding is the number of zero bytes after the end-of-archive blocks, inside the gzip stream.
		padding int
		// cut truncates the tar stream to this many bytes before compression when positive.
		cut int
		// raw serves the tar stream without gzip.
		raw bool
		// corrupt alters the compressed bytes after compression; the checksum is computed afterwards.
		corrupt func(gz []byte) []byte
		// notFound expects the no-candidate diagnostic instead of wantErr.
		notFound bool
		// payload is the staged content a success must publish; empty means the ordinary candidate.
		payload string
		wantErr string
	}{
		// Catches an implementation that cannot stage the plainest archive.
		"success: a root claude-code-proxy": {
			members: []relTMember{proxy},
		},
		// Catches an implementation that copies only one read buffer of the candidate, or drops or shifts bytes.
		"success: a candidate much larger than one read buffer is copied whole": {
			members: []relTMember{{Name: "./bin/claude-code-proxy", Body: big, Mode: 0o755}, {Name: "./README.md", Body: "readme\n"}}, payload: big,
		},
		// Catches an implementation that refuses the ordinary ./bin packaging, or that creates the other members'
		// paths (bin, README.md, docs) in the staging directory.
		"success: ordinary ./bin packaging with other safe members": {
			members: []relTMember{
				{Name: ".", Type: tar.TypeDir},
				{Name: "./bin/", Type: tar.TypeDir},
				{Name: "./bin/claude-code-proxy", Body: relTPayload, Mode: 0o755},
				{Name: "./README.md", Body: "readme\n"},
				{Name: "./docs/", Type: tar.TypeDir},
				{Name: "./docs/guide.md", Body: "guide\n"},
			},
		},
		// Catches an implementation that requires a trailing slash on a directory name.
		"success: a directory without a trailing slash": {
			members: []relTMember{{Name: "bin", Type: tar.TypeDir}, {Name: "bin/claude-code-proxy", Body: relTPayload}},
		},
		// Catches an implementation that copies the member's mode (here setuid, setgid and world-writable) instead
		// of setting exactly 0755.
		"success: the staged mode is 0755 whatever the member says": {
			members: []relTMember{{Name: relTProxyName, Body: relTPayload, Mode: 0o6777}},
		},
		// Catches an implementation that treats a PAX extended header as a member.
		"success: a PAX header on the candidate": {
			members: []relTMember{{Name: relTProxyName, Body: relTPayload, PAX: map[string]string{"comment": "fixture"}}},
		},
		// Catches an implementation that refuses zero padding after the end-of-archive blocks or that reads the
		// gzip trailer as tar data.
		"success: zero padding after the end of the archive and a valid trailer": {
			members: []relTMember{proxy}, padding: 9216,
		},
		// Catches an implementation that selects a candidate by basename before rejecting an absolute name.
		"error: an absolute candidate name": {
			members: []relTMember{{Name: "<outside>/claude-code-proxy", Body: relTPayload}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that checks only the first character of an absolute directory path.
		"error: an absolute nested candidate name": {
			members: []relTMember{{Name: "<outside>/bin/claude-code-proxy", Body: relTPayload}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that collapses an empty interior component.
		"error: an empty interior component": {
			members: []relTMember{{Name: "bin//claude-code-proxy", Body: relTPayload}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that accepts a leading parent component.
		"error: a parent component before the candidate": {
			members: []relTMember{{Name: "../claude-code-proxy", Body: relTPayload}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that cleans a name before checking it, so bin/.. disappears.
		"error: a parent component that cleaning would hide": {
			members: []relTMember{{Name: "bin/../claude-code-proxy", Body: relTPayload}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that checks names only of the candidate.
		"error: a parent component in another member": {
			members: []relTMember{proxy, {Name: "docs/../../escape.md", Body: "x"}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that accepts "." as something other than a directory.
		"error: a regular file named dot": {
			members: []relTMember{{Name: ".", Body: "x"}, proxy}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that stages a symbolic link named claude-code-proxy.
		"error: a symbolic link candidate": {
			members: []relTMember{{Name: relTProxyName, Type: tar.TypeSymlink, Link: "<outside>/sentinel"}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that ignores link members it does not select.
		"error: an unrelated symbolic link": {
			members: []relTMember{proxy, {Name: "docs-link", Type: tar.TypeSymlink, Link: "docs"}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that accepts hard links.
		"error: a hard link": {
			members: []relTMember{proxy, {Name: "bin/claude-code-proxy-copy", Type: tar.TypeLink, Link: relTProxyName}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that accepts a character device.
		"error: a character device": {
			members: []relTMember{proxy, {Name: "tty", Type: tar.TypeChar}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that accepts a block device.
		"error: a block device": {
			members: []relTMember{proxy, {Name: "disk", Type: tar.TypeBlock}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that accepts a named pipe.
		"error: a named pipe": {
			members: []relTMember{proxy, {Name: "pipe", Type: tar.TypeFifo}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that keeps the first or the last of two candidates.
		"error: two candidates": {
			members: []relTMember{proxy, {Name: "bin/claude-code-proxy", Body: "second\n"}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that publishes as soon as it has the candidate, before a later bad member.
		"error: a link after a complete candidate": {
			members: []relTMember{proxy, {Name: "late-link", Type: tar.TypeSymlink, Link: relTProxyName}}, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that publishes before reading a truncated later member to its end.
		"error: a truncated member after the candidate": {
			members: []relTMember{proxy, readme}, cut: 1024 + 512 + 100, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that treats a truncated header as the end of the archive.
		"error: a truncated header after the candidate": {
			members: []relTMember{proxy, readme}, cut: 1024 + 300, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that stops at the end-of-archive blocks without verifying the gzip checksum.
		"error: a corrupt gzip checksum after the end of the archive": {
			members: []relTMember{proxy}, padding: 4096, corrupt: func(gz []byte) []byte { gz[len(gz)-8] ^= 0xff; return gz }, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that ignores the gzip length field.
		"error: a corrupt gzip length": {
			members: []relTMember{proxy}, corrupt: func(gz []byte) []byte { gz[len(gz)-1] ^= 0x01; return gz }, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that accepts a gzip stream that ends before its trailer.
		"error: a gzip stream without its trailer": {
			members: []relTMember{proxy}, padding: 1024, corrupt: func(gz []byte) []byte { return gz[:len(gz)-8] }, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that accepts an uncompressed tar stream.
		"error: an uncompressed tar stream": {
			members: []relTMember{proxy}, raw: true, wantErr: relTInvalidArchive,
		},
		// Catches an implementation that reports a missing candidate as an invalid archive, or names the
		// temporary directory instead of the staging directory.
		"error: no candidate": {
			members: []relTMember{{Name: "bin/", Type: tar.TypeDir}, {Name: "bin/other-proxy", Body: relTPayload}}, notFound: true,
		},
		// Catches an implementation that selects a directory by its basename.
		"error: a directory named claude-code-proxy is no candidate": {
			members: []relTMember{{Name: "claude-code-proxy/", Type: tar.TypeDir}}, notFound: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Absolute names and link targets point into this test-owned directory, never at a system path; its
			// sentinel must stay as it is.
			outside := relTPrivateDir(t)
			sentinel := map[string]relTNode{"sentinel": relTWriteFile(t, filepath.Join(outside, "sentinel"), "sentinel\n", 0o600)}
			// The outside directory's parent is held from before the call, so the name the archive uses can be
			// compared with its binding then; the directory itself is held through that parent.
			outsideParent, err := os.Open(filepath.Dir(outside))
			if err != nil {
				t.Fatalf("fixture: hold the parent of the outside directory: %v", err)
			}
			t.Cleanup(func() { _ = outsideParent.Close() })
			outsideMade, err := relTFstatat(outsideParent, filepath.Base(outside))
			if err != nil {
				t.Fatalf("fixture: %v", err)
			}
			ofd, err := relTOpenAt(int(outsideParent.Fd()), filepath.Base(outside), unix.O_DIRECTORY, relTIDOfStat(&outsideMade))
			if err != nil {
				t.Fatalf("fixture: hold the outside directory: %v", err)
			}
			outsideDir := os.NewFile(uintptr(ofd), outside)
			t.Cleanup(func() { _ = outsideDir.Close() })
			members := make([]relTMember, len(tt.members))
			for i, m := range tt.members {
				m.Name = strings.ReplaceAll(m.Name, "<outside>", outside)
				m.Link = strings.ReplaceAll(m.Link, "<outside>", outside)
				members[i] = m
			}
			raw := relTTar(t, members, tt.padding)
			if tt.cut > 0 {
				if tt.cut >= len(raw) {
					t.Fatalf("fixture: cut %d is not inside the %d-byte tar stream", tt.cut, len(raw))
				}
				raw = raw[:tt.cut]
			}
			archive := raw
			if !tt.raw {
				archive = relTGzip(t, raw)
			}
			if tt.corrupt != nil {
				archive = tt.corrupt(archive)
			}
			w := relTNewWorld(t)
			w.serveRelease(t, archive)
			stage := relTStage(t)
			bystanders := relTBystanders(t, stage)
			log := &relTLog{}
			path, err := relTRun(t, relTCall{client: w.client(t, relTEnviron(t), log), stage: stage})
			wantErr := tt.wantErr
			if tt.notFound {
				wantErr = "extracted, but claude-code-proxy not found in " + stage
			}
			relTCheckResult(t, stage, path, err, wantErr)
			if diff := gocmp.Diff(relTStandardRequests, w.seen()); diff != "" {
				t.Errorf("requests (-want +got):\n%s", diff)
			}
			relTCheckLog(t, log.String(), relTLogSuccess)
			want := bystanders
			if wantErr == "" {
				payload := tt.payload
				if payload == "" {
					payload = relTPayload
				}
				want = relTWith(bystanders, map[string]relTNode{relTProxyName: relTStagedNode(payload)})
			}
			relTCheckStage(t, stage, want)
			if now, err := relTFstatat(outsideParent, filepath.Base(outside)); err != nil || !relTSameBinding(now, outsideMade) {
				t.Errorf("the outside directory's name no longer refers to the directory the row made (%v)", err)
			} else {
				relTCheckEntries(t, outsideDir, outside, sentinel)
			}
		})
	}
}
