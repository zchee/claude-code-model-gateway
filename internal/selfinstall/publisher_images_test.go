// Copyright 2026 The claude-model-gateway Authors.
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

//go:build unix

package selfinstall

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	gocmp "github.com/google/go-cmp/cmp"
)

// pubTLauncher is the exact model-gateway.js image: the common trampoline body, which passes the caller's own
// arguments to the stable binary in the Go sibling directory.
const pubTLauncher = `#!/usr/bin/env node
'use strict';
const { spawn } = require('node:child_process');
const { join } = require('node:path');
const file = join(__dirname, '..', 'claude-model-gateway', 'bin', 'model-gateway');
const args = process.argv.slice(2);
const child = spawn(file, args, { stdio: 'inherit', shell: false });
const handlers = new Map();
for (const signal of ['SIGHUP', 'SIGINT', 'SIGTERM', 'SIGQUIT']) {
  const forward = () => { child.kill(signal); };
  handlers.set(signal, forward);
  process.on(signal, forward);
}
function detach() {
  for (const [signal, forward] of handlers) process.removeListener(signal, forward);
}
child.once('error', () => {
  detach();
  process.stderr.write('model-gateway: could not run the stable binary; run claude-model-gateway setup.\n');
  process.exitCode = args[0] === 'readiness-gate' ? 2 : 1;
});
child.once('exit', (status, signal) => {
  detach();
  if (signal) process.kill(process.pid, signal);
  else process.exitCode = status;
});
`

// pubTUpdater is the exact update.js image: the same body, which always runs setup with preserved wiring and never
// forwards its own arguments.
const pubTUpdater = `#!/usr/bin/env node
'use strict';
const { spawn } = require('node:child_process');
const { join } = require('node:path');
const file = join(__dirname, '..', 'claude-model-gateway', 'bin', 'model-gateway');
const args = ['setup', '--preserve-wiring'];
const child = spawn(file, args, { stdio: 'inherit', shell: false });
const handlers = new Map();
for (const signal of ['SIGHUP', 'SIGINT', 'SIGTERM', 'SIGQUIT']) {
  const forward = () => { child.kill(signal); };
  handlers.set(signal, forward);
  process.on(signal, forward);
}
function detach() {
  for (const [signal, forward] of handlers) process.removeListener(signal, forward);
}
child.once('error', () => {
  detach();
  process.stderr.write('model-gateway: could not run the stable binary; run claude-model-gateway setup.\n');
  process.exitCode = args[0] === 'readiness-gate' ? 2 : 1;
});
child.once('exit', (status, signal) => {
  detach();
  if (signal) process.kill(process.pid, signal);
  else process.exitCode = status;
});
`

// pubTBreadcrumb is the exact breadcrumb image: two-space indentation, the contract's member order and one final LF.
// Its arguments are already spelled as JSON string contents, escapes included, so the image is assembled from
// literal text and never encoded by the code under test.
func pubTBreadcrumb(version, root, catalogPath string) string {
	return `{
  "schemaVersion": 1,
  "name": "model-gateway",
  "version": "` + version + `",
  "root": "` + root + `",
  "capabilities": [
    "model-catalog"
  ],
  "catalog": {
    "path": "` + catalogPath + `",
    "schemaVersion": 4
  }
}
`
}

// pubTTmp stands for the row's temporary directory in homes, plugin roots, environment values and expected images.
// It is replaced by the raw directory everywhere except in expected image contents, where every occurrence lies
// inside a JSON string and is replaced by the directory's pubTQuoteJSON spelling.
const pubTTmp = "@TMP@"

// pubTImage is an Image with its contents as text, so that a mismatch prints readably.
type pubTImage struct {
	Path string
	Data string
	Mode fs.FileMode
}

// pubTLaunchers lists the two launcher images below home, which may hold pubTTmp.
func pubTLaunchers(home string) []pubTImage {
	return []pubTImage{
		{Path: home + "/.claude/model-gateway/model-gateway.js", Data: pubTLauncher, Mode: 0o600},
		{Path: home + "/.claude/model-gateway/update.js", Data: pubTUpdater, Mode: 0o600},
	}
}

// pubTInstalled lists the launcher, the updater and the breadcrumb. home is the raw home; version, rootJSON and
// homeJSON are their spellings inside the breadcrumb's JSON strings.
func pubTInstalled(home, version, rootJSON, homeJSON string) []pubTImage {
	breadcrumb := pubTImage{
		Path: home + "/.claude/toolshed/registry/model-gateway.json",
		Data: pubTBreadcrumb(version, rootJSON, homeJSON+"/.claude/claude-model-gateway/catalog.json"),
		Mode: 0o600,
	}
	return append(pubTLaunchers(home), breadcrumb)
}

// pubTQuoteJSON spells s as the contents of a JSON string the way ECMAScript's JSON.stringify does (QuoteJSONString):
// a quote and a backslash are escaped, backspace, form feed, line feed, carriage return and tab get their short
// escapes, every other code point below U+0020 gets a lowercase six-character escape, and everything else stays as it
// is. It is the test's own oracle, written from the ECMAScript specification, so that an expected image never comes
// from the code under test.
func pubTQuoteJSON(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 {
				fmt.Fprintf(&b, "%cu%04x", '\\', r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	return b.String()
}

// pubTPrivateParent is the platform's default temporary parent on the unix systems this file builds for. The fixture
// uses it only when the ambient temporary parent is not valid UTF-8.
const pubTPrivateParent = "/tmp"

// pubTRowDir returns the row's absolute temporary directory and makes it the working directory, so that a relative
// home or plugin root also names a place inside it. Image paths splice the directory in raw and breadcrumb bytes
// splice in its pubTQuoteJSON spelling, so any valid UTF-8 name works. The contract does not fix how ill-formed bytes
// in a path are spelled in the breadcrumb, so when the ambient temporary parent is not valid UTF-8 the fixture does
// not use it: it creates a private directory of its own below pubTPrivateParent (mode 0700, removed in cleanup)
// instead of calling t.TempDir.
func pubTRowDir(t *testing.T) string {
	t.Helper()
	parent, err := filepath.Abs(os.TempDir())
	if err != nil {
		t.Fatalf("fixture error: make the temporary parent %q absolute: %v", os.TempDir(), err)
	}
	var tmp string
	if utf8.ValidString(parent) {
		if tmp, err = filepath.Abs(t.TempDir()); err != nil {
			t.Fatalf("fixture error: make the row directory absolute: %v", err)
		}
	} else {
		tmp = pubTPrivateDir(t, parent)
	}
	t.Chdir(tmp)
	return tmp
}

// pubTPrivateDir creates the row's private directory below pubTPrivateParent and removes it, with everything in it,
// when the row ends. A directory that cannot be created is a fixture error naming the cause, not a product failure.
func pubTPrivateDir(t *testing.T, ambient string) string {
	t.Helper()
	dir, err := os.MkdirTemp(pubTPrivateParent, "pubT-")
	if err != nil {
		t.Fatalf("fixture error: the temporary parent %q is not valid UTF-8, and a private row directory below %s could not be created: %v", ambient, pubTPrivateParent, err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("fixture error: remove the private row directory %s: %v", dir, err)
		}
	})
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("fixture error: set mode 0700 on the private row directory %s: %v", dir, err)
	}
	return dir
}

// pubTWatch opens dir before the call under test; pubTCheckNothingWritten lists it through that descriptor afterwards.
func pubTWatch(t *testing.T, dir string) *os.File {
	t.Helper()
	f, err := os.Open(dir)
	if err != nil {
		t.Fatalf("open the row directory: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// pubTCheckNothingWritten fails the row when the renderer left any entry in the row directory, which the fixture
// itself never writes to: the renderer takes bytes and returns images, it never creates a directory or a file. One
// name is enough to prove a write, so at most one is read; only io.EOF proves the directory empty, and any other
// error fails the observation.
func pubTCheckNothingWritten(t *testing.T, dir *os.File) {
	t.Helper()
	names, err := dir.Readdirnames(1)
	switch {
	case errors.Is(err, io.EOF):
	case err != nil:
		t.Errorf("list the row directory after the call: %v", err)
	default:
		t.Errorf("the renderer created %q in the row directory; it must not write anything", names[0])
	}
}

// pubTPublisherFilesCall turns a panic of PublisherFiles into a failure of the calling row.
func pubTPublisherFilesCall(t *testing.T, p Publication) (images []Image, err error) {
	t.Helper()
	defer func() {
		if value := recover(); value != nil {
			images, err = nil, fmt.Errorf("PublisherFiles panicked: %v", value)
			t.Errorf("PublisherFiles panicked: %v", value)
		}
	}()
	return PublisherFiles(p)
}

// pubTView converts images for comparison.
func pubTView(images []Image) []pubTImage {
	if images == nil {
		return nil
	}
	view := make([]pubTImage, len(images))
	for i, image := range images {
		view[i] = pubTImage{Path: image.Path, Data: string(image.Data), Mode: image.Mode}
	}
	return view
}

func TestPublisherFiles(t *testing.T) {
	const (
		home     = pubTTmp + "/home"
		root     = pubTTmp + "/plugin"
		release  = "0.57.0"
		manifest = `{"name":"model-gateway","version":"0.57.0","description":"Use a local model gateway with Claude Code."}`
	)
	installed := pubTInstalled(home, release, root, home)
	launchers := pubTLaunchers(home)

	tests := map[string]struct {
		home, root, version string
		manifest            []byte
		// env is set for the row; values may hold pubTTmp.
		env map[string]string
		// want is nil when the call must fail and return no images.
		want []pubTImage
	}{
		// Catches a renderer that drops the breadcrumb, reorders the three images, uses another mode than 0600,
		// places a file elsewhere than the source's paths below the home, or alters a byte of any image (for
		// example an updater that forwards its own arguments).
		"success: an installed plugin publishes the launcher, the updater and the breadcrumb in that order": {
			home: home, root: root, version: release, manifest: []byte(manifest),
			want: installed,
		},
		// Catches a renderer that writes a breadcrumb, or one with an empty root, when no Go plugin is installed.
		"success: without an installed plugin exactly the two launchers are published": {
			home: home, version: release,
			want: launchers,
		},
		// Catches a renderer that tests the manifest for nil instead of for emptiness and calls an empty one spurious.
		"success: an empty manifest without a plugin root counts as no manifest": {
			home: home, version: release, manifest: []byte{},
			want: launchers,
		},
		// Catches a renderer that writes a fixed version instead of the release it was given.
		"success: the breadcrumb carries the release of the installed plugin": {
			home: home, root: root, version: "1.2.3", manifest: []byte(`{"name":"model-gateway","version":"1.2.3"}`),
			want: pubTInstalled(home, "1.2.3", root, home),
		},
		// Catches a renderer that takes the first of duplicated names, or refuses duplicated names, instead of
		// JSON.parse's last-wins.
		"success: the last of duplicated manifest names is effective": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway-legacy","version":"0.57.0","name":"model-gateway"}`),
			want: installed,
		},
		// Catches a renderer that takes the first of duplicated versions, or refuses duplicated versions.
		"success: the last of duplicated manifest versions is effective": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway","version":"0.56.0","version":"0.57.0"}`),
			want: installed,
		},
		// Catches a renderer that compares the raw bytes of the manifest instead of the decoded name.
		"success: an escaped manifest name is compared after decoding": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model\u002dgateway","version":"0.57.0"}`),
			want: installed,
		},
		// Catches a breadcrumb encoder that leaves a quote or a backslash of the root unescaped.
		"success: a quote and a backslash in the plugin root are escaped in the breadcrumb": {
			home: home, root: pubTTmp + `/plug"in\dir`, version: release, manifest: []byte(manifest),
			want: pubTInstalled(home, release, pubTTmp+`/plug\"in\\dir`, home),
		},
		// Catches an encoder that escapes what JSON.stringify keeps as it is: HTML-significant characters (the
		// default of encoding/json), non-ASCII text, or the line separator U+2028.
		"success: non-ASCII, HTML-significant and line-separator characters in the plugin root stay unescaped": {
			home: home, root: pubTTmp + "/é東京<>&\u2028plugin", version: release, manifest: []byte(manifest),
			want: pubTInstalled(home, release, pubTTmp+"/é東京<>&\u2028plugin", home),
		},
		// Catches an encoder that writes a control character raw, or spells it otherwise than JSON.stringify does
		// (a short escape for tab, lowercase \u00XX for the rest).
		"success: control characters in the plugin root are escaped as JSON.stringify escapes them": {
			home: home, root: pubTTmp + "/tab\there\x1fend", version: release, manifest: []byte(manifest),
			want: pubTInstalled(home, release, pubTTmp+`/tab\there\u001fend`, home),
		},
		// Catches a renderer that splices the home into the catalog path without JSON escaping.
		"success: a quote in the home is escaped in the breadcrumb catalog path": {
			home: pubTTmp + `/ho"me`, root: root, version: release, manifest: []byte(manifest),
			want: pubTInstalled(pubTTmp+`/ho"me`, release, root, pubTTmp+`/ho\"me`),
		},
		// Catches a renderer that reads HOME instead of the home it was given.
		"success: HOME does not move the images": {
			home: home, root: root, version: release, manifest: []byte(manifest),
			env:  map[string]string{"HOME": pubTTmp + "/other-home"},
			want: installed,
		},
		// Catches a renderer that places the launchers or the breadcrumb below CLAUDE_CONFIG_DIR.
		"success: CLAUDE_CONFIG_DIR does not move the images": {
			home: home, root: root, version: release, manifest: []byte(manifest),
			env:  map[string]string{"CLAUDE_CONFIG_DIR": pubTTmp + "/claude-config"},
			want: installed,
		},
		// Catches a renderer that names the catalog below the state override instead of the stable path.
		"success: MODEL_GATEWAY_STATE_DIR does not move the catalog path": {
			home: home, root: root, version: release, manifest: []byte(manifest),
			env:  map[string]string{"MODEL_GATEWAY_STATE_DIR": pubTTmp + "/state"},
			want: installed,
		},
		// Catches a renderer that places the images below the launcher's registry override.
		"success: MODEL_GATEWAY_CLAUDE_HOME does not move the images": {
			home: home, root: root, version: release, manifest: []byte(manifest),
			env:  map[string]string{"MODEL_GATEWAY_CLAUDE_HOME": pubTTmp + "/claude-home"},
			want: installed,
		},
		// Catches a renderer that falls back to CLAUDE_PLUGIN_ROOT, as the source writer does, when no plugin root
		// was given.
		"success: CLAUDE_PLUGIN_ROOT does not stand in for an absent plugin root": {
			home: home, version: release,
			env:  map[string]string{"CLAUDE_PLUGIN_ROOT": pubTTmp + "/env-plugin"},
			want: launchers,
		},
		// Catches a renderer that requires a SemVer release, or writes the version into the breadcrumb without JSON
		// escaping: the effective manifest version only has to equal the given one.
		"success: a non-SemVer version with a quote is carried into the breadcrumb escaped": {
			home: home, root: root, version: `build "7"`, manifest: []byte(`{"name":"model-gateway","version":"build \"7\""}`),
			want: pubTInstalled(home, `build \"7\"`, root, home),
		},
		// Catches a decoder that refuses ill-formed UTF-8 anywhere in the manifest. jsonx.DecodeWire, which the
		// contract names for the manifest, reads bytes as Node's toString does and replaces the byte, so the document
		// stays valid and the unrelated description does not matter.
		"success: an ill-formed UTF-8 byte in an unrelated manifest string is accepted": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway","version":"0.57.0","description":"bad ` + "\xff" + ` byte"}`),
			want: installed,
		},
		// Catches a renderer that names the catalog below the plugin data directory, which the contract excludes.
		"success: CLAUDE_PLUGIN_DATA does not move the images": {
			home: home, root: root, version: release, manifest: []byte(manifest),
			env:  map[string]string{"CLAUDE_PLUGIN_DATA": pubTTmp + "/plugin-data"},
			want: installed,
		},
		// Catches a cleanliness check that refuses any home holding the substring "..", although a component name
		// such as home..backup is clean.
		"success: a home whose component name contains two dots is clean": {
			home: pubTTmp + "/home..backup", root: root, version: release, manifest: []byte(manifest),
			want: pubTInstalled(pubTTmp+"/home..backup", release, root, pubTTmp+"/home..backup"),
		},
		// Catches a cleanliness check that refuses any plugin root holding the substring "..".
		"success: a plugin root whose component name contains two dots is clean": {
			home: home, root: pubTTmp + "/plugin..backup", version: release, manifest: []byte(manifest),
			want: pubTInstalled(home, release, pubTTmp+"/plugin..backup", home),
		},

		// Catches a renderer that accepts an empty home and derives relative paths from it.
		"error: an empty home": {
			home: "", root: root, version: release, manifest: []byte(manifest),
		},
		// Catches a renderer that does not require an absolute home.
		"error: a relative home": {
			home: "home", root: root, version: release, manifest: []byte(manifest),
		},
		// Catches a cleanliness check that looks only for dot elements.
		"error: a home with a trailing separator": {
			home: home + "/", root: root, version: release, manifest: []byte(manifest),
		},
		// Catches a cleanliness check that looks only for dot elements.
		"error: a home with a repeated separator": {
			home: pubTTmp + "//home", root: root, version: release, manifest: []byte(manifest),
		},
		// Catches a cleanliness check that looks only for dot-dot elements.
		"error: a home with a dot element": {
			home: pubTTmp + "/./home", root: root, version: release, manifest: []byte(manifest),
		},
		// Catches a renderer that cleans the home instead of refusing it.
		"error: a home with a dot-dot element": {
			home: pubTTmp + "/x/../home", root: root, version: release, manifest: []byte(manifest),
		},
		// Catches a renderer that validates only the home and not the plugin root.
		"error: a relative plugin root": {
			home: home, root: "plugin", version: release, manifest: []byte(manifest),
		},
		// Catches a renderer that requires an absolute plugin root but not a clean one.
		"error: a plugin root with a trailing separator": {
			home: home, root: root + "/", version: release, manifest: []byte(manifest),
		},
		// Catches a renderer that cleans the plugin root instead of refusing it.
		"error: a plugin root with a dot-dot element": {
			home: home, root: pubTTmp + "/x/../plugin", version: release, manifest: []byte(manifest),
		},
		// Catches a renderer that renders only the launchers when a plugin root comes without its manifest.
		"error: a plugin root without a manifest": {
			home: home, root: root, version: release,
		},
		// Catches a renderer that reads an empty manifest as no installed plugin and renders only the launchers.
		"error: a plugin root with an empty manifest": {
			home: home, root: root, version: release, manifest: []byte{},
		},
		// Catches a renderer that ignores a manifest given without a plugin root.
		"error: a manifest without a plugin root": {
			home: home, version: release, manifest: []byte(manifest),
		},
		// Catches a renderer that does not decode the manifest, or treats malformed JSON as an absent name.
		"error: a malformed manifest": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway","version":"0.57.0"`),
		},
		// Catches a decoder that stops after the first JSON value instead of requiring exactly one document.
		"error: a manifest followed by a second JSON value": {
			home: home, root: root, version: release, manifest: []byte(manifest + ` {}`),
		},
		// Catches a renderer that looks for the name and version anywhere instead of in a top-level object.
		"error: a manifest that is not an object": {
			home: home, root: root, version: release, manifest: []byte(`["model-gateway","0.57.0"]`),
		},
		// Catches a renderer that accepts a manifest without a name.
		"error: a manifest without a name": {
			home: home, root: root, version: release, manifest: []byte(`{"version":"0.57.0"}`),
		},
		// Catches a renderer that does not check the name, or accepts the legacy plugin's.
		"error: a manifest with another plugin's name": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway-legacy","version":"0.57.0"}`),
		},
		// Catches a renderer that takes the first of duplicated names.
		"error: the last of duplicated manifest names is another plugin's": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway","version":"0.57.0","name":"model-gateway-legacy"}`),
		},
		// Catches a renderer that accepts a manifest without a version.
		"error: a manifest without a version": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway"}`),
		},
		// Catches a renderer that formats a non-string version as text before comparing it.
		"error: a manifest version that is a number": {
			home: home, root: root, version: "57", manifest: []byte(`{"name":"model-gateway","version":57}`),
		},
		// Catches a renderer that does not compare the manifest version with the release.
		"error: a manifest version that differs from the release": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway","version":"0.56.0"}`),
		},
		// Catches a renderer that takes the first of duplicated versions.
		"error: the last of duplicated manifest versions differs from the release": {
			home: home, root: root, version: release, manifest: []byte(`{"name":"model-gateway","version":"0.57.0","version":"0.56.0"}`),
		},
		// Catches a renderer that renders the two launchers for an empty release.
		"error: an empty release without a plugin": {
			home: home, version: "",
		},
		// Catches a renderer that only requires the manifest version to equal the release, so that two empty
		// versions pass.
		"error: an empty release and an empty manifest version": {
			home: home, root: root, version: "", manifest: []byte(`{"name":"model-gateway","version":""}`),
		},
		// Catches a renderer that accepts a plugin root with a dot element.
		"error: a plugin root with a dot element": {
			home: home, root: pubTTmp + "/./plugin", version: release, manifest: []byte(manifest),
		},
		// Catches a renderer that accepts a plugin root with a repeated separator.
		"error: a plugin root with a repeated separator": {
			home: home, root: pubTTmp + "//plugin", version: release, manifest: []byte(manifest),
		},
		// Catches a decoder that skips a leading byte-order mark, which JSON.parse rejects.
		"error: a manifest that starts with a byte-order mark": {
			home: home, root: root, version: release, manifest: []byte("\xef\xbb\xbf" + manifest),
		},
		// Catches a renderer that matches member names without regard to case.
		"error: a manifest whose name key differs in case": {
			home: home, root: root, version: release, manifest: []byte(`{"Name":"model-gateway","version":"0.57.0"}`),
		},
		// Catches a comparison that decodes the manifest version into a Go string, which turns an escaped lone
		// surrogate into U+FFFD; the strings differ as UTF-16 units and must not compare equal.
		"error: an escaped lone surrogate version does not equal a replacement-character release": {
			home: home, root: root, version: "\xef\xbf\xbd", manifest: []byte(`{"name":"model-gateway","version":"\ud800"}`),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tmp := pubTRowDir(t)
			watch := pubTWatch(t, tmp)
			expand := func(s string) string { return strings.ReplaceAll(s, pubTTmp, tmp) }
			expandJSON := func(s string) string { return strings.ReplaceAll(s, pubTTmp, pubTQuoteJSON(tmp)) }
			for key, value := range tt.env {
				t.Setenv(key, expand(value))
			}
			catalogPath := ""
			if tt.root != "" || len(tt.manifest) != 0 {
				catalogPath = filepath.Join(tmp, "home", ".claude", "claude-model-gateway", "catalog.json")
				if filepath.IsAbs(expand(tt.home)) {
					catalogPath = filepath.Join(expand(tt.home), ".claude", "claude-model-gateway", "catalog.json")
				}
			}
			p := Publication{Home: expand(tt.home), PluginRoot: expand(tt.root), Version: tt.version, Manifest: tt.manifest, CatalogPath: catalogPath}

			got, err := pubTPublisherFilesCall(t, p)
			pubTCheckNothingWritten(t, watch)

			if tt.want == nil {
				if err == nil {
					t.Errorf("PublisherFiles(home %q, plugin root %q, version %q, manifest %q) returned no error", p.Home, p.PluginRoot, p.Version, p.Manifest)
				}
				if got != nil {
					t.Errorf("PublisherFiles returned images beside its error, want nil:\n%v", pubTView(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("PublisherFiles(home %q, plugin root %q, version %q, manifest %q): %v", p.Home, p.PluginRoot, p.Version, p.Manifest, err)
			}
			want := make([]pubTImage, len(tt.want))
			for i, image := range tt.want {
				want[i] = pubTImage{Path: expand(image.Path), Data: expandJSON(image.Data), Mode: image.Mode}
			}
			if diff := gocmp.Diff(want, pubTView(got)); diff != "" {
				t.Errorf("PublisherFiles images mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
