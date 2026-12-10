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

package selfinstall

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"path/filepath"
	"slices"
	"unicode/utf16"

	"github.com/zchee/claude-model-gateway/internal/jsonx"
	"github.com/zchee/claude-model-gateway/internal/paths"
)

// Publication identifies the home, release and optional installed Go plugin manifest.
type Publication struct {
	Home, PluginRoot, Version string
	Manifest                  []byte
	// CatalogPath is the resolved catalog location advertised when a manifest is present.
	CatalogPath string
}

// Image describes one destination's exact contents and permissions.
type Image struct {
	Path string
	Data []byte
	Mode fs.FileMode
}

// publishedMode is the permission of every published file: the launchers are run by node, not executed directly
// (hooks/registry-writer.js:167-172 writes everything 0600).
const publishedMode fs.FileMode = 0o600

// pluginName is the manifest name of the Go plugin, which is also the breadcrumb's name.
const pluginName = "model-gateway"

// Breadcrumb schema versions this publisher writes (hooks/registry-writer.js:9-10).
const (
	breadcrumbSchema = 1
	catalogSchema    = 4
)

// launcherImage is model-gateway.js: it runs the stable binary from the sibling Go installation with the caller's arguments, forwards
// the four catchable signals and mirrors the child's exit status or signal.
const launcherImage = `#!/usr/bin/env node
'use strict';
const { spawn } = require('node:child_process');
const { join } = require('node:path');
const file = join(__dirname, '..', '` + paths.GoGatewayDirName + `', 'bin', 'model-gateway');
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

// updaterImage is update.js: the same body as launcherImage, except that it always runs setup with the wiring
// preserved and ignores its own arguments.
const updaterImage = `#!/usr/bin/env node
'use strict';
const { spawn } = require('node:child_process');
const { join } = require('node:path');
const file = join(__dirname, '..', '` + paths.GoGatewayDirName + `', 'bin', 'model-gateway');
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

// PublisherFiles returns the launcher, updater and, when installed, breadcrumb in order.
//
// It works on its argument alone: it never consults the environment or the working directory, resolves no path and
// touches no file. Home, and PluginRoot when it is not empty, must be absolute and already clean. A nonempty
// PluginRoot requires a clean absolute CatalogPath and a nonempty Manifest; an empty PluginRoot forbids the manifest. The manifest is read as JSON.parse reads it:
// the last of duplicated members is effective and strings compare as UTF-16 code units, so its effective name must
// be exactly "model-gateway" and its effective version a string equal to the nonempty Version. Any invalid input
// returns nil images and an error.
func PublisherFiles(p Publication) ([]Image, error) {
	if err := checkCleanPath("home", p.Home); err != nil {
		return nil, err
	}
	if p.Version == "" {
		return nil, errors.New("publish: the release version is empty")
	}
	if p.PluginRoot != "" {
		if err := checkCleanPath("plugin root", p.PluginRoot); err != nil {
			return nil, err
		}
	}
	switch {
	case p.PluginRoot != "" && len(p.Manifest) == 0:
		return nil, fmt.Errorf("publish: plugin root %q comes without its manifest", p.PluginRoot)
	case p.PluginRoot == "" && len(p.Manifest) != 0:
		return nil, errors.New("publish: a plugin manifest comes without a plugin root")
	}
	var version []uint16
	if p.PluginRoot != "" {
		var err error
		if version, err = manifestVersion(p.Manifest, p.Version); err != nil {
			return nil, fmt.Errorf("publish: plugin manifest of %q: %w", p.PluginRoot, err)
		}
	}

	dir := filepath.Join(p.Home, ".claude", paths.LegacyGatewayDirName)
	images := []Image{
		{Path: filepath.Join(dir, "model-gateway.js"), Data: []byte(launcherImage), Mode: publishedMode},
		{Path: filepath.Join(dir, "update.js"), Data: []byte(updaterImage), Mode: publishedMode},
	}
	if p.PluginRoot == "" {
		return images, nil
	}
	if err := checkCleanPath("catalog", p.CatalogPath); err != nil {
		return nil, err
	}
	data, err := jsonx.EncodeState(breadcrumb(p.PluginRoot, version, p.CatalogPath))
	if err != nil {
		return nil, fmt.Errorf("publish: encode the breadcrumb: %w", err)
	}
	return append(images, Image{
		Path: filepath.Join(p.Home, ".claude", "toolshed", "registry", "model-gateway.json"),
		Data: data,
		Mode: publishedMode,
	}), nil
}

// FutureBreadcrumb reports whether the effective schema is an integer newer than one.
//
// It mirrors futureSchema in hooks/registry-writer.js:158-165: the bytes are read as JSON.parse reads them (a
// leading byte-order mark, a second document or any syntax error yields false), the last top-level member named
// exactly "schemaVersion" is effective, and its value must be a JSON number that Number.isInteger accepts in binary64,
// so finite and without a fraction, and greater than one.
func FutureBreadcrumb(data []byte) bool {
	doc, err := jsonx.DecodeWire(data)
	if err != nil || doc.Kind != '{' {
		return false
	}
	schema, ok := effectiveMember(doc, "schemaVersion")
	if !ok || schema.Kind != '0' {
		return false
	}
	n := schema.Number
	return !math.IsInf(n, 0) && n == math.Trunc(n) && n > breadcrumbSchema
}

// checkCleanPath refuses a path that is not absolute or that cleaning would change: an empty or relative path, a
// trailing or repeated separator, or a dot or dot-dot element. A component that merely contains dots is clean.
func checkCleanPath(role, path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return fmt.Errorf("publish: %s %q is not a clean absolute path", role, path)
	}
	return nil
}

// manifestVersion decodes a plugin manifest and returns its effective version as UTF-16 code units once the
// effective name is the Go plugin's and the effective version is a string equal to release.
func manifestVersion(manifest []byte, release string) ([]uint16, error) {
	doc, err := jsonx.DecodeWire(manifest)
	if err != nil {
		return nil, err
	}
	if doc.Kind != '{' {
		return nil, errors.New("the manifest is not a JSON object")
	}
	name, ok := effectiveMember(doc, "name")
	if !ok || name.Kind != '"' || !slices.Equal(name.Text, utf16.Encode([]rune(pluginName))) {
		return nil, fmt.Errorf("the manifest does not name the %s plugin", pluginName)
	}
	version, ok := effectiveMember(doc, "version")
	if !ok || version.Kind != '"' || len(version.Text) == 0 {
		return nil, errors.New("the manifest has no version string")
	}
	if !slices.Equal(version.Text, utf16.Encode([]rune(release))) {
		return nil, fmt.Errorf("the manifest version is not the release %q", release)
	}
	return version.Text, nil
}

// effectiveMember returns the value of the last member of obj whose name equals name as UTF-16 code units, which is
// the value JSON.parse keeps for duplicated names.
func effectiveMember(obj jsonx.WireValue, name string) (jsonx.WireValue, bool) {
	units := utf16.Encode([]rune(name))
	for _, m := range slices.Backward(obj.Members) {
		if slices.Equal(m.Name, units) {
			return m.Value, true
		}
	}
	return jsonx.WireValue{}, false
}

// breadcrumb builds the registry breadcrumb in the member order of hooks/registry-writer.js:178-190.
func breadcrumb(root string, version []uint16, catalogPath string) jsonx.WireValue {
	text := func(units []uint16) jsonx.WireValue { return jsonx.WireValue{Kind: '"', Text: units} }
	str := func(s string) jsonx.WireValue { return text(utf16.Encode([]rune(s))) }
	num := func(n float64) jsonx.WireValue { return jsonx.WireValue{Kind: '0', Number: n} }
	member := func(name string, value jsonx.WireValue) jsonx.Member {
		return jsonx.Member{Name: utf16.Encode([]rune(name)), Value: value}
	}
	return jsonx.WireValue{Kind: '{', Members: []jsonx.Member{
		member("schemaVersion", num(breadcrumbSchema)),
		member("name", str(pluginName)),
		member("version", text(version)),
		member("root", str(root)),
		member("capabilities", jsonx.WireValue{Kind: '[', Elements: []jsonx.WireValue{str("model-catalog")}}),
		member("catalog", jsonx.WireValue{Kind: '{', Members: []jsonx.Member{
			member("path", str(catalogPath)),
			member("schemaVersion", num(catalogSchema)),
		}}),
	}}
}
