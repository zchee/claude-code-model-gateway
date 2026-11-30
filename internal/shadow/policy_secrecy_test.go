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
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// sprvTSecLink makes link a symbolic link whose target is the exact text target. A failure is
// reported by the caller as fixed text: the target may hold a planted secret.
func sprvTSecLink(fx spolTFixture, target, link string) error {
	return os.Symlink(target, filepath.Join(fx.base, link))
}

// sprvTSecClone copies every slice of r, so that a call cannot change what a later call sees.
func sprvTSecClone(r Resources) Resources {
	r.Writes, r.Binds, r.Dials = slices.Clone(r.Writes), slices.Clone(r.Binds), slices.Clone(r.Dials)
	r.Upstreams, r.DefaultBinds = slices.Clone(r.Upstreams), slices.Clone(r.DefaultBinds)
	return r
}

// sprvTSecBase is a valid inventory that each row changes in one place.
func sprvTSecBase() Resources {
	return Resources{
		StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
		Writes:    []string{"/s/logs"},
		Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
		Upstreams: []string{"api.anthropic.com:443"},
	}
}

func TestPreflightKeepsUnsafeSpellingsSecret(t *testing.T) {
	tests := map[string]struct {
		// res is relocated below the fixture; it never holds a planted secret.
		res Resources
		// setup prepares links below the fixture's base, named relative to it.
		setup func(fx spolTFixture) error
		// raw sets, after relocation, the values whose leading slashes or contents must reach the
		// policy as written. Planted secrets are set only here.
		raw        func(r *Resources, fx spolTFixture)
		wantStdout []string
		wantStderr []string
		wantCode   int
		// secrets must appear neither on the two streams nor in the error Assemble returns.
		secrets []string
	}{
		// A path declaration that begins with two slashes is refused before any resolution,
		// even when it names a valid place.
		"error: state root spelled with two leading slashes": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, fx spolTFixture) { r.StateRoot = "/" + fx.root },
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
		},
		// A normal-root failure is a state refusal named <invalid>.
		"error: normal root spelled with two leading slashes": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, fx spolTFixture) { r.DefaultRoot = "/" + fx.def },
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
		},
		"error: write spelled with two leading slashes": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, fx spolTFixture) { r.Writes = append(r.Writes, "/"+fx.root+"/logs") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
		},
		"error: write spelled with three leading slashes": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, fx spolTFixture) { r.Writes = append(r.Writes, "//"+fx.root+"/logs") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
		},
		// The socket is among the writes in its ordinary spelling; the dial's path begins with
		// two slashes.
		"error: Unix dial whose path has two leading slashes": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/s/worker.sock"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources, fx spolTFixture) { r.Dials = []string{"unix:/" + fx.root + "/worker.sock"} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
		},
		// The only Unix binds are the normal instance's socket entries; such an entry is a bind.
		"error: normal-instance socket path with two leading slashes": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, fx spolTFixture) { r.DefaultBinds = []string{"unix:/" + fx.def + "/worker.sock"} },
			wantStderr: []string{spolTRefused("bind <invalid>")},
			wantCode:   1,
		},

		// A link whose target is a network-path reference makes the resolved path begin with two
		// slashes; the declaration that walks through it is refused as <invalid>.
		"error: state root through a link to a network-path target": {
			res: Resources{
				StateRoot: "/sl", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup:      func(fx spolTFixture) error { return sprvTSecLink(fx, "//example.com/s", "sl") },
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
		},
		"error: write through a link to a network-path target": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/s/wl/x"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup:      func(fx spolTFixture) error { return sprvTSecLink(fx, "//example.com/w", "s/wl") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
		},

		// Link targets that hold credentials or a relative URN; neither the target text nor any
		// part of it reaches a stream.
		"error: state root through a link whose target holds credentials": {
			res: Resources{
				StateRoot: "/sl", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup:      func(fx spolTFixture) error { return sprvTSecLink(fx, "//alice:pa55w0rd@example.com/s", "sl") },
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		"error: write through a link whose target holds credentials": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/s/wl/x"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup:      func(fx spolTFixture) error { return sprvTSecLink(fx, "//alice:pa55w0rd@example.com/s", "s/wl") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
			secrets:    []string{"alice", "pa55w0rd"},
		},
		// The relative target resolves inside the fixture; only its text shows the secret.
		"error: state root through a link to a relative URN target": {
			res: Resources{
				StateRoot: "/sl", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup:      func(fx spolTFixture) error { return sprvTSecLink(fx, "urn:pa55urn7", "sl") },
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55urn7"},
		},
		// The target resolves inside the shadow root, where a check of the resolved path alone
		// finds nothing wrong.
		"error: write through a link to a relative URN target": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/s/ul"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup:      func(fx spolTFixture) error { return sprvTSecLink(fx, "urn:pa55urn7", "s/ul") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55urn7"},
		},

		// Scheme-like text followed by digits that are not a valid port, and values holding a
		// fragment or a backslash.
		"error: bind that is a one-time code after a scheme-like word": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Binds = []string{"127.0.0.1:21001", "otp:k7q3x9z"} },
			wantStderr: []string{spolTRefused("bind <invalid>")},
			wantCode:   1,
			secrets:    []string{"k7q3x9z"},
		},
		"error: upstream that is a one-time code after a scheme-like word": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Upstreams = []string{"otp:k7q3x9z"} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
			secrets:    []string{"k7q3x9z"},
		},
		"error: bind with a fragment": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Binds = []string{"127.0.0.1:21001", "127.0.0.1:21002#pa55frag"} },
			wantStderr: []string{spolTRefused("bind <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55frag"},
		},
		"error: upstream with a backslash": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Upstreams = []string{`api.anthropic.com\pa55bs:443`} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55bs"},
		},

		// Free text is never echoed.
		"error: upstream that is an authorization header value": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Upstreams = []string{"Bearer pa55tok9"} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55tok9"},
		},
		"error: relative write that is an access-token query": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Writes = append(r.Writes, "?access_token=pa55tok9") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55tok9"},
		},
		"error: network-path write with an access-token query": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Writes = append(r.Writes, "//host/share?access_token=pa55tok9") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55tok9"},
		},

		// Order within a kind follows the declared bytes, not the printed text. Two leading
		// slashes sort before the outside path by declared bytes; "<invalid>" sorts after it as
		// printed.
		"error: an invalid write that sorts first by its declared bytes is named first": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/o/request.log"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			raw:        func(r *Resources, fx spolTFixture) { r.Writes = append(r.Writes, "/"+fx.root+"/logs") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
		},
		// localhost:21002 sorts before otp:k7q3x9z by declared bytes; "<invalid>" sorts before it
		// as printed.
		"error: a shown bind that sorts first by its declared bytes is named first": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Binds = []string{"localhost:21002", "otp:k7q3x9z"} },
			wantStderr: []string{spolTRefused("bind localhost:21002")},
			wantCode:   1,
			secrets:    []string{"k7q3x9z"},
		},

		// A relative link target is held to the rule for a relative declaration: one that is not
		// made of ordinary components and dot-dot refuses what goes through the link.
		"error: write through a link to a relative query target": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/s/ql"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup:      func(fx spolTFixture) error { return sprvTSecLink(fx, "?access_token=pa55w1tok", "s/ql") },
			wantStderr: []string{spolTRefused("write <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55w1tok"},
		},
		"error: state root through a link to a relative query target": {
			res: Resources{
				StateRoot: "/sq", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup:      func(fx spolTFixture) error { return sprvTSecLink(fx, "?access_token=pa55w1tok", "sq") },
			wantStderr: []string{spolTRefused("state <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55w1tok"},
		},
		// An ordinary relative target leads to the existing file /s/logs/x inside the root. The
		// write may be listed in its declared or its resolved spelling.
		"success: write through a link to an ordinary relative target": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/s/sub/lnk"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			setup: func(fx spolTFixture) error {
				if err := os.MkdirAll(filepath.Join(fx.root, "sub"), 0o700); err != nil {
					return err
				}
				if err := os.MkdirAll(filepath.Join(fx.root, "logs"), 0o700); err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(fx.root, "logs", "x"), []byte("x"), 0o600); err != nil {
					return err
				}
				return sprvTSecLink(fx, "../logs/x", "s/sub/lnk")
			},
			wantStdout: []string{
				"state /s\nwrite /s/logs\nwrite /s/sub/lnk\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n",
				"state /s\nwrite /s/logs\nwrite /s/logs/x\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n",
			},
		},

		// A rejected network value is shown only when its host is an IP literal, a valid DNS name
		// (bracketed or not) or a signed number, and its port is absent or a valid decimal; other
		// port spellings are shown only after an IP literal.
		"error: bind whose host has an underscore": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Binds = []string{"127.0.0.1:21001", "device_token:21002"} },
			wantStderr: []string{spolTRefused("bind <invalid>")},
			wantCode:   1,
			secrets:    []string{"device_token"},
		},
		"error: bind with a hexadecimal port after a host name": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Binds = []string{"127.0.0.1:21001", "gw.example.com:0x5209"} },
			wantStderr: []string{spolTRefused("bind <invalid>")},
			wantCode:   1,
		},
		"error: upstream bracketing a value with a colon that is no address": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Upstreams = []string{"[tok:pa55br]:443"} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
			secrets:    []string{"pa55br"},
		},
		"error: upstream whose host has an empty label": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Upstreams = []string{"api..example.com:443"} },
			wantStderr: []string{spolTRefused("dial <invalid>")},
			wantCode:   1,
		},
		// Controls the frozen rows already require: a bracketed DNS name and an IP literal with a
		// hexadecimal port stay shown.
		"error: upstream with a bracketed DNS name is shown": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Upstreams = []string{"[api.anthropic.com]:443"} },
			wantStderr: []string{spolTRefused("dial [api.anthropic.com]:443")},
			wantCode:   1,
		},
		"error: bind with a hexadecimal port after an IP literal is shown": {
			res:        sprvTSecBase(),
			raw:        func(r *Resources, _ spolTFixture) { r.Binds = []string{"127.0.0.1:0x5209", "127.0.0.1:21002"} },
			wantStderr: []string{spolTRefused("bind 127.0.0.1:0x5209")},
			wantCode:   1,
		},

		// A normal-instance listener on a wildcard address covers every local address at its port.
		"error: upstream on another loopback address under an IPv4 wildcard listener": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"127.0.0.2:19000"},
				DefaultBinds: []string{"0.0.0.0:19000"},
			},
			wantStderr: []string{spolTRefused("dial 127.0.0.2:19000")},
			wantCode:   1,
		},
		"error: loopback upstream under an IPv6 wildcard listener": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"[::1]:19000"},
				DefaultBinds: []string{"[::]:19000"},
			},
			wantStderr: []string{spolTRefused("dial [::1]:19000")},
			wantCode:   1,
		},
		"error: shadow bind under a wildcard listener": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"api.anthropic.com:443"},
				DefaultBinds: []string{"0.0.0.0:21002"},
			},
			wantStderr: []string{spolTRefused("bind 127.0.0.1:21002")},
			wantCode:   1,
		},
		// One concrete non-loopback listener does not cover another concrete address at its port.
		"success: concrete listener does not cover another concrete address": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"10.0.0.2:19000"},
				DefaultBinds: []string{"10.0.0.1:19000"},
			},
			wantStdout: []string{"state /s\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 10.0.0.2:19000\ndial 127.0.0.1:18765\n"},
		},

		// A normal listener on a wildcard address covers every IP literal at its port, decided
		// from spelling alone; names are not resolved. In each refused row, a policy whose
		// wildcard covers only loopback and unspecified addresses lets the upstream pass and so
		// fails the row.
		"error: documentation IPv4 upstream under an IPv4 wildcard listener": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"192.0.2.7:19000"},
				DefaultBinds: []string{"0.0.0.0:19000"},
			},
			wantStderr: []string{spolTRefused("dial 192.0.2.7:19000")},
			wantCode:   1,
		},
		"error: private IPv4 upstream under an IPv4 wildcard listener": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"10.1.2.3:19000"},
				DefaultBinds: []string{"0.0.0.0:19000"},
			},
			wantStderr: []string{spolTRefused("dial 10.1.2.3:19000")},
			wantCode:   1,
		},
		"error: documentation IPv6 upstream under an IPv4 wildcard listener": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"[2001:db8::7]:19000"},
				DefaultBinds: []string{"0.0.0.0:19000"},
			},
			wantStderr: []string{spolTRefused("dial [2001:db8::7]:19000")},
			wantCode:   1,
		},
		"success: IPv4 upstream on another port under an IPv4 wildcard listener": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"192.0.2.7:19001"},
				DefaultBinds: []string{"0.0.0.0:19000"},
			},
			wantStdout: []string{"state /s\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial 192.0.2.7:19001\n"},
		},
		"success: host-name upstream on the wildcard listener's port is not resolved": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"example.com:19000"},
				DefaultBinds: []string{"0.0.0.0:19000"},
			},
			wantStdout: []string{"state /s\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial example.com:19000\n"},
		},
		"error: documentation IPv4 upstream under an IPv6 wildcard listener": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"192.0.2.7:19000"},
				DefaultBinds: []string{"[::]:19000"},
			},
			wantStderr: []string{spolTRefused("dial 192.0.2.7:19000")},
			wantCode:   1,
		},
		"success: concrete documentation listener does not cover another documentation address": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:       []string{"/s/logs"},
				Binds:        []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams:    []string{"192.0.2.7:19000"},
				DefaultBinds: []string{"192.0.2.9:19000"},
			},
			wantStdout: []string{"state /s\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial 192.0.2.7:19000\n"},
		},

		// Controls that stay displayable.
		"error: refused ordinary absolute write outside the root is shown as declared": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/o/request.log"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("write /o/request.log")},
			wantCode:   1,
		},
		"error: refused host-name bind is shown": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs"},
				Binds:     []string{"127.0.0.1:21001", "localhost:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStderr: []string{spolTRefused("bind localhost:21002")},
			wantCode:   1,
		},
		"success: ordinary absolute write containing a colon and two slashes is listed": {
			res: Resources{
				StateRoot: "/s", DefaultRoot: "/n", ProxyDial: "127.0.0.1:18765",
				Writes:    []string{"/s/logs", "/s/archive://item"},
				Binds:     []string{"127.0.0.1:21001", "127.0.0.1:21002"},
				Upstreams: []string{"api.anthropic.com:443"},
			},
			wantStdout: []string{
				"state /s\nwrite /s/archive://item\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n",
				"state /s\nwrite /s/archive:/item\nwrite /s/logs\nbind 127.0.0.1:21001\nbind 127.0.0.1:21002\ndial 127.0.0.1:18765\ndial api.anthropic.com:443\n",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			fx := spolTNewFixture(t)
			if tt.setup != nil && tt.setup(fx) != nil {
				t.Fatal("the fixture setup failed")
			}
			res := fx.resources(t, tt.res)
			if tt.raw != nil {
				tt.raw(&res, fx)
			}
			want := func(list []string) []string {
				out := []string{}
				for _, s := range list {
					out = append(out, fx.relocate(t, s))
				}
				if len(out) == 0 {
					out = append(out, "")
				}
				return out
			}
			stdouts, stderrs := want(tt.wantStdout), want(tt.wantStderr)
			// Every row checks the fixture tree with fixed failure text: the planted inputs reach
			// no helper that can print its argument.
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
			allowed := func(list []string, s string) bool {
				return slices.ContainsFunc(list, func(w string) bool { return gocmp.Equal(w, s) })
			}
			var stdout, stderr bytes.Buffer
			var got int
			if !sprvTQuietCall(t, func() { got = Preflight(sprvTSecClone(res), &stdout, &stderr) }) {
				return
			}
			if !gocmp.Equal(got, tt.wantCode) {
				t.Errorf("Preflight exit code = %d, want %d", got, tt.wantCode)
			}
			if !allowed(stdouts, stdout.String()) {
				t.Error("Preflight stdout is not an allowed output")
			}
			if !allowed(stderrs, stderr.String()) {
				t.Error("Preflight stderr is not an allowed refusal line")
			}
			var err error
			if !sprvTQuietCall(t, func() { _, err = Assemble(sprvTSecClone(res)) }) {
				return
			}
			switch {
			case tt.wantCode == 0 && err != nil:
				t.Error("Assemble refused an inventory that Preflight must accept")
			case tt.wantCode != 0 && err == nil:
				t.Error("Assemble accepted an inventory that Preflight must refuse")
			case tt.wantCode != 0 && !allowed(stderrs, err.Error()+"\n"):
				t.Error("Assemble's error is not an allowed refusal line")
			}
			for _, secret := range tt.secrets {
				if strings.Contains(stdout.String(), secret) || strings.Contains(stderr.String(), secret) ||
					err != nil && strings.Contains(err.Error(), secret) {
					t.Error("a planted secret reached a stream or the error")
				}
			}
		})
	}
}
