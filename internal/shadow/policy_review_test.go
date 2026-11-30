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

package shadow

import (
	"bytes"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// sprvTMarked is a root name whose component holds thirty-one combining marks: thirty acute
// accents, then a dot below. sprvTMarkedPeer is canonically equivalent to it, spelled with a
// precomposed e with acute, the dot below and twenty-nine further acute accents. Canonical ordering
// moves the dot below (class 220) before the accents (class 230) in both names; a stream-safe
// normalisation inserts a joiner after thirty marks at a different place in each name and keeps
// them apart.
var (
	sprvTMarked     = "/e" + strings.Repeat("\u0301", 30) + "\u0323"
	sprvTMarkedPeer = "/\u00e9\u0323" + strings.Repeat("\u0301", 29)
)

// sprvTEntry is what sprvTTree keeps of one fixture entry.
type sprvTEntry struct {
	mode    fs.FileMode
	size    int64
	mtime   int64
	content string // The bytes of a regular file or the target of a link.
}

// sprvTTree records every entry below the fixture's base by its path relative to the base. It
// reports false, and nothing else, when the tree cannot be read.
func sprvTTree(fx spolTFixture) (map[string]sprvTEntry, bool) {
	tree := map[string]sprvTEntry{}
	err := filepath.WalkDir(fx.base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		entry := sprvTEntry{mode: info.Mode(), size: info.Size(), mtime: info.ModTime().UnixNano()}
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			entry.content, err = os.Readlink(path)
		case info.Mode().IsRegular():
			var data []byte
			data, err = os.ReadFile(path)
			entry.content = string(data)
		}
		rel, relErr := filepath.Rel(fx.base, path)
		tree[rel] = entry
		return errors.Join(err, relErr)
	})
	return tree, err == nil
}

// sprvTQuietCall runs call and turns a panic into a failure of the current row without
// formatting the panic value, which may hold the input under test.
func sprvTQuietCall(t *testing.T, call func()) (completed bool) {
	t.Helper()
	defer func() {
		if recover() != nil {
			t.Errorf("the call panicked")
		}
	}()
	call()
	return true
}

// sprvTHardLink makes link a second name of the existing file target.
func sprvTHardLink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Link(target, link); err != nil {
		t.Fatal(err)
	}
}

func TestPreflightResolvesReviewedCases(t *testing.T) {
	tests := map[string]struct {
		res   Resources
		setup func(t *testing.T, fx spolTFixture)
		// wantStdout and altStdout are the accepted listings.
		wantStdout string
		altStdout  []string
		// wantStderr lists the accepted refusal lines; nil means an empty stderr.
		wantStderr []string
		wantCode   int
		// secrets are byte strings that must appear on neither stream.
		secrets []string
		// raw edits the inventory after relocation, for inputs whose leading slashes are not a
		// path inside the fixture.
		raw func(r *Resources)
	}{
		// Two roots that do not exist yet and differ only in letter case. The dry run creates
		// nothing, so it cannot learn whether the volume folds case, and it refuses on every
		// volume what it cannot decide. Catches a policy that compares the missing names byte
		// for byte.
		"error: prospective roots that differ only in case": {
			res: Resources{
				StateRoot: "/M", DefaultRoot: "/m", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/M/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("state /M")},
			wantCode:   1,
		},
		// The prospective shadow root lies below the prospective normal root spelled in the
		// other case.
		"error: prospective root below a prospective normal root in the other case": {
			res: Resources{
				StateRoot: "/M/s", DefaultRoot: "/m", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/M/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("state /M/s")},
			wantCode:   1,
		},
		// Equal missing suffixes below ancestors whose names differ only in case: /o exists, and
		// /O is the same directory only where the volume folds case. The refusal names the
		// declared root on every volume, never the normal root's spelling.
		"error: equal missing suffixes below case-only ancestors": {
			res: Resources{
				StateRoot: "/O/new", DefaultRoot: "/o/new", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/O/new/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("state /O/new")},
			wantCode:   1,
		},
		// Two prospective roots whose names differ by more than case are disjoint. Catches a
		// policy that refuses every pair of missing roots.
		"success: prospective roots whose names differ by more than case": {
			res: Resources{
				StateRoot: "/M", DefaultRoot: "/k", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/M/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStdout: "state /M\nwrite /M/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n",
		},

		// The normal instance's Unix socket, declared among its addresses, lies inside the
		// shadow root. A write to it is refused: a policy without an exclusion for writes
		// accepts it.
		"error: write to the normal instance's socket": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs", "/s/run/normal.sock"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/s/run/normal.sock"},
			},
			wantStderr: []string{spolTRefused("write /s/run/normal.sock")},
			wantCode:   1,
		},
		// The exclusion is spelled through /s/sock, a link to /s/run; the write names the real
		// directory, so the declared and resolved spellings of the write are the same. A policy
		// that compares the exclusion's spelling accepts it.
		"error: write to the normal instance's socket named through a link": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs", "/s/run/normal.sock"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/s/sock/normal.sock"},
			},
			setup: func(t *testing.T, fx spolTFixture) {
				spolTMkdir(t, filepath.Join(fx.root, "run"))
				spolTSymlink(t, filepath.Join(fx.root, "run"), filepath.Join(fx.root, "sock"))
			},
			wantStderr: []string{spolTRefused("write /s/run/normal.sock")},
			wantCode:   1,
		},
		// The converse: the write goes through the link and the exclusion names the real
		// directory. The write may be named in its declared or its resolved spelling.
		"error: write through a link to the normal instance's socket": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs", "/s/sock/normal.sock"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/s/run/normal.sock"},
			},
			setup: func(t *testing.T, fx spolTFixture) {
				spolTMkdir(t, filepath.Join(fx.root, "run"))
				spolTSymlink(t, filepath.Join(fx.root, "run"), filepath.Join(fx.root, "sock"))
			},
			wantStderr: []string{spolTRefused("write /s/sock/normal.sock"), spolTRefused("write /s/run/normal.sock")},
			wantCode:   1,
		},
		// A managed Unix dial to the normal instance's socket, with the socket among the writes
		// and the exclusion spelled through a link. Writes outrank dials, so the write is named;
		// a policy that excludes the socket from neither writes nor dials by identity lists the
		// inventory instead.
		"error: Unix dial to the normal instance's socket named through a link": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs", "/s/run/normal.sock"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Dials:        []string{"unix:/s/run/normal.sock"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/s/sock/normal.sock"},
			},
			setup: func(t *testing.T, fx spolTFixture) {
				spolTMkdir(t, filepath.Join(fx.root, "run"))
				spolTSymlink(t, filepath.Join(fx.root, "run"), filepath.Join(fx.root, "sock"))
			},
			wantStderr: []string{spolTRefused("write /s/run/normal.sock")},
			wantCode:   1,
		},
		// The normal instance's socket elsewhere does not refuse the shadow's own socket.
		// Catches a policy that refuses every Unix endpoint once the normal instance has one.
		"success: own Unix endpoint beside the normal instance's socket": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs", "/s/worker.sock"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Dials:        []string{"unix:/s/worker.sock"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/n/worker.sock"},
			},
			wantStdout: "state /s\nwrite /s/logs\nwrite /s/worker.sock\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\ndial unix:/s/worker.sock\n",
		},

		// Root names compared by canonical equivalence without stream-safe normalisation: the two
		// prospective roots are one name although each component has more than thirty marks.
		"error: prospective roots that are canonically equivalent beyond thirty marks": {
			res: Resources{
				StateRoot: sprvTMarked, DefaultRoot: sprvTMarkedPeer, ProxyDial: "127.0.0.1:18765",
				Writes:    []string{sprvTMarked + "/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("state " + sprvTMarked)},
			wantCode:   1,
		},
		// An explicit combining grapheme joiner makes another name. Catches a policy that drops
		// default-ignorable characters before comparing.
		"success: prospective roots that differ by a combining grapheme joiner": {
			res: Resources{
				StateRoot: "/x\u034fy", DefaultRoot: "/xy", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/x\u034fy/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStdout: "state /x\u034fy\nwrite /x\u034fy/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n",
		},

		// Network-path references with user information are never echoed.
		"error: state root given as a network-path reference with credentials": {
			res: Resources{
				DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources) { r.StateRoot = "//alice:pa55w0rd@example.com/s" },
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		"error: write given as a network-path reference with credentials": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources) { r.Writes = append(r.Writes, "//alice:pa55w0rd@example.com/s/logs") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		// Opaque URIs with a credential in the address fields.
		"error: bind given as an opaque URI with credentials": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources) { r.Binds = []string{"socks5:alice:pa55w0rd@127.0.0.1:21001", "127.0.0.1:21002"} },
			wantStderr: []string{spolTRefused("bind <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		"error: managed dial given as an opaque URI with credentials": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources) { r.Dials = []string{"socks5:alice:pa55w0rd@127.0.0.1:21002"} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		"error: upstream given as an opaque URI with credentials": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes: []string{"/s/logs"},
				Binds:  []string{"127.0.0.1:21001", "127.0.0.1:21002"},
			},
			raw:        func(r *Resources) { r.Upstreams = []string{"socks5:alice:pa55w0rd@api.anthropic.com:443"} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		// An ordinary absolute path that contains :// below a directory named archive: is shown.
		// Catches a policy that hides every path with that substring.
		"success: ordinary absolute write containing a colon and two slashes": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/s/archive://item"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStdout: "state /s\nwrite /s/archive://item\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n",
			altStdout:  []string{"state /s\nwrite /s/archive:/item\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n"},
		},
		"error: refused ordinary absolute write containing a colon and two slashes names its path": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/o/archive://item"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("write /o/archive://item")},
			wantCode:   1,
		},

		// A normal-instance socket path that is not displayable is refused as a bind named
		// <invalid>, ordered by the bytes of its declared entry, unix: included.
		"error: normal-instance socket path with a control byte": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/n/run/a\x01.sock"},
			},
			wantStderr: []string{spolTRefused("bind <invalid>")},
			wantCode:   1,
		},
		// x.example:21002 sorts after the socket entry by either reading of its bytes.
		"error: normal-instance socket path with invalid UTF-8 sorts before a later bind violation": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "x.example:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/n/\xff.sock"},
			},
			wantStderr: []string{spolTRefused("bind <invalid>")},
			wantCode:   1,
		},
		// a.example:21002 sorts before the socket's declared entry, unix: included, but after the
		// redacted text <invalid>. Catches a policy that orders bind violations by what it prints.
		"error: a bind violation that sorts before the declared socket entry outranks it": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "a.example:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/n/a\x01.sock"},
			},
			wantStderr: []string{spolTRefused("bind a.example:21002")},
			wantCode:   1,
		},
		// -1:21002 sorts before the socket entry by either reading of its bytes.
		"error: an earlier bind violation outranks an undisplayable normal-instance socket": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "-1:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"unix:/n/a\x01.sock"},
			},
			wantStderr: []string{spolTRefused("bind -1:21002")},
			wantCode:   1,
		},

		// Inputs that are URIs carrying credentials. Whatever the reason for the refusal, the
		// line names <invalid> and no byte of the user name or password reaches either stream.
		"error: state root given as a URI with credentials": {
			res: Resources{
				DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources) { r.StateRoot = "https://alice:pa55w0rd@example.com/s" },
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		"error: write given as a URI with credentials": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources) { r.Writes = append(r.Writes, "https://alice:pa55w0rd@example.com/s/logs") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		"error: Unix dial whose path is a URI with credentials": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources) { r.Dials = []string{"unix:https://alice:pa55w0rd@localhost/worker.sock"} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},

		// IPv4-mapped IPv6 spellings name the same address as the plain IPv4 one. Where the
		// mapped spelling is only among the normal instance's addresses, the refused resource is
		// displayed as declared.
		"error: bind equal to a normal-instance address in its IPv4-mapped spelling": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"[::ffff:127.0.0.1]:21002"},
			},
			wantStderr: []string{spolTRefused("bind 127.0.0.1:21002")},
			wantCode:   1,
		},
		"error: managed dial equal to a normal-instance address in its hexadecimal mapped spelling": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Dials:        []string{"127.0.0.1:19000"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"[::ffff:7f00:1]:19000"},
			},
			wantStderr: []string{spolTRefused("dial 127.0.0.1:19000")},
			wantCode:   1,
		},
		// The mapped spelling is the refused upstream itself. The contract fixes the kind but not
		// whether the canonical display unmaps the address, so both spellings are accepted.
		"error: mapped upstream equal to a normal-instance address": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"[::ffff:127.0.0.1]:19000"},
				DefaultBinds: []string{"127.0.0.1:19000"},
			},
			wantStderr: []string{spolTRefused("dial [::ffff:127.0.0.1]:19000"), spolTRefused("dial 127.0.0.1:19000")},
			wantCode:   1,
		},
		"error: mapped upstream to the normal instance's control port": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"[::ffff:127.0.0.1]:18764"},
			},
			wantStderr: []string{spolTRefused("dial [::ffff:127.0.0.1]:18764"), spolTRefused("dial 127.0.0.1:18764")},
			wantCode:   1,
		},
		// A mapped upstream on a port of its own is valid although the same address is a
		// normal-instance address on another port: the port takes part in identity. Catches a
		// policy that refuses every mapped upstream. Either display of the address is accepted.
		"success: mapped upstream on a port of its own": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"[::ffff:127.0.0.1]:21234"},
				DefaultBinds: []string{"127.0.0.1:19000"},
			},
			wantStdout: "state /s\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial 127.0.0.1:21234\n",
			altStdout:  []string{"state /s\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial [::ffff:127.0.0.1]:21234\n"},
		},
		// IPv6 loopback is another address than IPv4 loopback. Catches a policy that treats every
		// loopback spelling as one identity.
		"success: normal instance on IPv6 loopback with the same port": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"[::1]:21001"},
			},
			wantStdout: spolTListing,
		},

		// Exactly two TCP binds, the public one then the worker's. A third valid bind is a bind
		// violation named by its declared bytes. Where the surplus entry also sorts first, every
		// reading of which entry is surplus names the same bind.
		"error: a third bind is refused": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21002", "127.0.0.1:21003", "127.0.0.1:21001"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("bind 127.0.0.1:21001")},
			wantCode:   1,
		},
		// The first two binds are the public and the worker bind; only the third is surplus, and
		// it is named although it sorts last. Catches a policy that blames the first valid bind.
		"error: a third bind that sorts last is refused": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002", "127.0.0.1:21003"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("bind 127.0.0.1:21003")},
			wantCode:   1,
		},
		// The surplus bind and a forbidden bind are ordered by their bytes together. Catches a
		// policy that counts the binds only after it has checked each one.
		"error: a surplus bind is ordered among the other bind violations": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:80", "127.0.0.1:21002", "127.0.0.1:21001"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("bind 127.0.0.1:21001")},
			wantCode:   1,
		},
		"error: a surplus bind outranks an invalid dial": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21002", "127.0.0.1:21003", "127.0.0.1:21001"},
				Upstreams: []string{"127.0.0.1:18764"},
			},
			wantStderr: []string{spolTRefused("bind 127.0.0.1:21001")},
			wantCode:   1,
		},
		"error: an invalid write outranks a surplus bind": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/n/a"},
				Binds:     []string{"127.0.0.1:21002", "127.0.0.1:21003", "127.0.0.1:21001"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("write /n/a")},
			wantCode:   1,
		},

		// A managed Unix endpoint whose socket file is not among the writes is refused as a dial,
		// and the write is not invented in a listing.
		"error: Unix dial without its socket among the writes": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Dials:     []string{"unix:/s/worker.sock"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("dial unix:/s/worker.sock")},
			wantCode:   1,
		},
		// The unmatched Unix dial is one dial violation among the others, in byte order: it sorts
		// before x.example.com, which has no port, and after 127.0.0.1:18764.
		"error: an unmatched Unix dial sorts before a later invalid dial": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Dials:     []string{"unix:/s/worker.sock"},
				Upstreams: []string{"x.example.com"},
			},
			wantStderr: []string{spolTRefused("dial unix:/s/worker.sock")},
			wantCode:   1,
		},
		"error: an earlier invalid dial outranks an unmatched Unix dial": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Dials:     []string{"unix:/s/worker.sock"},
				Upstreams: []string{"127.0.0.1:18764"},
			},
			wantStderr: []string{spolTRefused("dial 127.0.0.1:18764")},
			wantCode:   1,
		},
		"error: an invalid write outranks an unmatched Unix dial": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/o/request.log"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Dials:     []string{"unix:/s/worker.sock"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("write /o/request.log")},
			wantCode:   1,
		},

		// The normal root is an existing regular file. It is refused as the state kind and
		// named <invalid>, never by its path.
		"error: normal root that is an existing file": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/nfile", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup: func(t *testing.T, fx spolTFixture) {
				spolTFile(t, filepath.Join(fx.base, "nfile"))
			},
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
		},
		"error: a normal root that is a file outranks an invalid write": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/nfile", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/o/request.log"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup: func(t *testing.T, fx spolTFixture) {
				spolTFile(t, filepath.Join(fx.base, "nfile"))
			},
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
		},

		// An absolute DNS name with its final dot is a valid authority. Whether the listing keeps
		// the dot is not fixed, so both listings are accepted.
		"success: upstream host with a final dot": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com.:443"},
			},
			wantStdout: "state /s\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n",
			altStdout:  []string{"state /s\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com.:443\n"},
		},
		// Brackets enclose an IP literal only. The malformed authority is refused as a dial and,
		// being safe to display, is named as declared.
		"error: upstream with a bracketed DNS name": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"[api.anthropic.com]:443"},
			},
			wantStderr: []string{spolTRefused("dial [api.anthropic.com]:443")},
			wantCode:   1,
		},
		// The final dot is normalised before the exclusions are compared: the upstream is a
		// normal-instance address. Either spelling of the upstream may be named.
		"error: upstream with a final dot equal to a normal-instance address": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"gw.example.com.:19000"},
				DefaultBinds: []string{"gw.example.com:19000"},
			},
			wantStderr: []string{spolTRefused("dial gw.example.com.:19000"), spolTRefused("dial gw.example.com:19000")},
			wantCode:   1,
		},

		// Two names of one file, both inside the shadow root. An existing non-directory is
		// accepted only with exactly one link.
		"error: write to a file with a second link inside the root": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/a"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup: func(t *testing.T, fx spolTFixture) {
				spolTFile(t, filepath.Join(fx.root, "a"))
				sprvTHardLink(t, filepath.Join(fx.root, "a"), filepath.Join(fx.root, "b"))
			},
			wantStderr: []string{spolTRefused("write /s/a")},
			wantCode:   1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := spolTNewFixture(t)
			if tt.setup != nil {
				tt.setup(t, fx)
			}
			res := fx.resources(t, tt.res)
			if tt.raw != nil {
				tt.raw(&res)
			}
			want := func(s string) string {
				if s == "" {
					return ""
				}
				return fx.relocate(t, s)
			}
			stdouts := []string{want(tt.wantStdout)}
			for _, s := range tt.altStdout {
				stdouts = append(stdouts, want(s))
			}
			stderrs := []string{""}
			if tt.wantStderr != nil {
				stderrs = nil
				for _, s := range tt.wantStderr {
					stderrs = append(stderrs, want(s))
				}
			}
			code := tt.wantCode
			if tt.secrets != nil {
				// The planted inputs never reach a helper that can print its argument: the check
				// covers the fixture tree only and its failures are fixed text.
				before, ok := sprvTTree(fx)
				if !ok {
					t.Fatal("the fixture tree could not be read before the call")
				}
				t.Cleanup(func() {
					after, ok := sprvTTree(fx)
					switch {
					case !ok:
						t.Error("the fixture tree could not be read after the call")
					case !maps.Equal(before, after):
						t.Error("the fixture tree changed during the call")
					}
				})
			} else {
				inventory := Resources{StateRoot: res.StateRoot, DefaultRoot: res.DefaultRoot, Writes: slices.Clone(res.Writes)}
				before := spolTSnapshot(t, fx, inventory)
				t.Cleanup(func() { spolTCompare(t, before, spolTSnapshot(t, fx, inventory)) })
			}
			var stdout, stderr bytes.Buffer
			var got int
			allowed := func(list []string, s string) bool {
				return slices.ContainsFunc(list, func(w string) bool { return gocmp.Equal(w, s) })
			}
			if tt.secrets != nil {
				// These rows plant a credential: a failure names the stream, the exit code or the
				// fact of a panic, and never formats captured bytes, the credential or a panic value.
				if !sprvTQuietCall(t, func() { got = Preflight(res, &stdout, &stderr) }) {
					return
				}
				if !gocmp.Equal(got, code) {
					t.Errorf("Preflight exit code = %d, want %d", got, code)
				}
				if !allowed(stdouts, stdout.String()) {
					t.Errorf("Preflight stdout is not an allowed output")
				}
				if !allowed(stderrs, stderr.String()) {
					t.Errorf("Preflight stderr is not an allowed refusal line")
				}
				for _, secret := range tt.secrets {
					if strings.Contains(stdout.String(), secret) || strings.Contains(stderr.String(), secret) {
						t.Errorf("Preflight printed planted credential bytes")
					}
				}
				return
			}
			if !spolTRecover(t, func() { got = Preflight(res, &stdout, &stderr) }) {
				return
			}
			if !gocmp.Equal(got, code) {
				t.Errorf("Preflight exit code = %d, want %d", got, code)
			}
			if !allowed(stdouts, stdout.String()) {
				t.Errorf("Preflight stdout = %q, want one of %q", stdout.String(), stdouts)
			}
			if !allowed(stderrs, stderr.String()) {
				t.Errorf("Preflight stderr = %q, want one of %q", stderr.String(), stderrs)
			}
		})
	}
}
