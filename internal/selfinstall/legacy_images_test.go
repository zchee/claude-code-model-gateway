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

//go:build unix

package selfinstall

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// The two images the Node plugin published into a user's home, checked in under testdata: the command launcher it
// wrote as model-gateway.js and the updater it wrote as update.js, byte for byte as hooks/registry-writer.js:11-123
// of the pinned source renders them. Neither template interpolates a path or any other value of the home, so each
// image is the same for every home; the only substitution is the verbatim text of lib/recovery-policy.js inside the
// command launcher. They are the legacy evidence a present launcher is compared with, and they are never derived
// from this package's own renderer.
const (
	legacyImgTCommandFile = "node-command-launcher.js"
	legacyImgTUpdaterFile = "node-update-launcher.js"
)

// legacyImgTReadLimit is the largest image legacyImgTRead accepts, in bytes: each image is a few kilobytes, so a
// longer file is refused rather than read whole.
const legacyImgTReadLimit = 64 << 10

// legacyImgTRead returns the bytes of the checked-in image name. It refuses anything but a regular file and rejects a
// replaced inode between the look and the open; it does not detect a change made to the same inode. It accepts at
// most legacyImgTReadLimit bytes and reads one extra byte to detect oversize.
func legacyImgTRead(t *testing.T, name string) []byte {
	t.Helper()
	path := filepath.Join("testdata", name)
	before, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("look at %s: %v", path, err)
	}
	if !before.Mode().IsRegular() {
		t.Fatalf("%s has type %v, want a regular file", path, before.Mode().Type())
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Errorf("close %s: %v", path, err)
		}
	}()
	after, err := f.Stat()
	if err != nil {
		t.Fatalf("stat open %s: %v", path, err)
	}
	if !os.SameFile(before, after) {
		t.Fatalf("%s was replaced between the look and the open", path)
	}
	data, err := io.ReadAll(io.LimitReader(f, legacyImgTReadLimit+1))
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if len(data) > legacyImgTReadLimit {
		t.Fatalf("%s is longer than %d bytes", path, legacyImgTReadLimit)
	}
	return data
}

// legacyImgTSegment returns the bytes strictly between the only occurrence of from and the first occurrence of to
// after it. An empty from starts at the first byte and an empty to runs to the last. A missing marker, or a from
// that occurs more than once, is an error: the segment it would select decides nothing.
func legacyImgTSegment(data []byte, from, to string) ([]byte, error) {
	start := 0
	if from != "" {
		if n := bytes.Count(data, []byte(from)); n != 1 {
			return nil, fmt.Errorf("start marker %q occurs %d times, want once", from, n)
		}
		start = bytes.Index(data, []byte(from)) + len(from)
	}
	rest := data[start:]
	if to == "" {
		return rest, nil
	}
	before, _, ok := bytes.Cut(rest, []byte(to))
	if !ok {
		return nil, fmt.Errorf("end marker %q does not follow the start marker", to)
	}
	return before, nil
}

// TestLegacyPublisherImages pins the two images of the pinned Node plugin that decide whether a home was published
// by the legacy plugin. A row observes one image whole, or the segment between two markers, or the absence of a byte
// sequence. The whole-image rows hold each image's length and SHA-256; every other row decides one step of the
// derivation from the source on its own, so an image that was derived wrongly and then pinned again with its own
// digest still fails the row of the step it got wrong.
func TestLegacyPublisherImages(t *testing.T) {
	tests := map[string]struct {
		file     string
		from, to string
		// want is the exact segment; it is used when sha256 is empty.
		want string
		// size and sha256 pin a segment too long to spell out.
		size   int
		sha256 string
		// absent, when not empty, must occur nowhere in the image; from, to and want are then unused.
		absent string
	}{
		// Catches any byte that differs from the pinned rendering, including a change no other row looks at, and
		// an image taken from this package's own renderer.
		"success: the command launcher is the pinned Node image": {
			file:   legacyImgTCommandFile,
			size:   6273,
			sha256: "1f07c92bc574524193c32c4618123cefe10f8143cc8bcc0383bcc025576ae5c3",
		},
		// Catches any byte of the updater that differs from the pinned rendering.
		"success: the updater is the pinned Node image": {
			file:   legacyImgTUpdaterFile,
			size:   378,
			sha256: "c9e300f6205032d4da0d0bacf76700591133a1c54ae574cb60ae583052398eb9",
		},
		// The template starts right after its opening backtick. Catches a byte-order mark, a leading empty line, or
		// the declaration text before the backtick kept in the image.
		"success: the command launcher opens with the shebang line": {
			file: legacyImgTCommandFile,
			to:   "\n",
			want: "#!/usr/bin/env node",
		},
		// Catches the same faults at the start of the updater.
		"success: the updater opens with the shebang line": {
			file: legacyImgTUpdaterFile,
			to:   "\n",
			want: "#!/usr/bin/env node",
		},
		// The template's last line ends with a newline and its closing backtick follows at once. Catches a dropped
		// final newline, an added empty line, or the closing backtick kept in the image.
		"success: the command launcher ends with one newline after its exit": {
			file: legacyImgTCommandFile,
			from: "process.exit(result.status == null ? 1 : result.status);",
			want: "\n",
		},
		// Catches the same faults at the end of the updater.
		"success: the updater ends with one newline after its exit": {
			file: legacyImgTUpdaterFile,
			from: "process.exit(result.status == null ? 1 : result.status);",
			want: "\n",
		},
		// The source and the spliced file use LF only and writeFileSync converts nothing. Catches CRLF line endings
		// anywhere, the spliced policy included.
		"success: the command launcher holds no carriage return": {
			file:   legacyImgTCommandFile,
			absent: "\r",
		},
		// Catches CRLF line endings in the updater.
		"success: the updater holds no carriage return": {
			file:   legacyImgTUpdaterFile,
			absent: "\r",
		},
		// The source spells the apostrophe in Claude Code's as backslash, backslash, apostrophe inside the template,
		// which the template turns into one backslash before the apostrophe. Catches the source spelling copied
		// uncooked (two backslashes) and an escape dropped altogether (none).
		"success: the apostrophe in the missing-registry message keeps exactly one backslash": {
			file: legacyImgTCommandFile,
			from: "was found in Claude Code",
			to:   "s plugin registry.",
			want: `\'`,
		},
		// The template's only placeholder is replaced by the policy's text. Catches the placeholder left as text.
		"success: the command launcher leaves no placeholder unsubstituted": {
			file:   legacyImgTCommandFile,
			absent: "${",
		},
		// The placeholder is replaced by the whole of lib/recovery-policy.js as readFileSync returns it: 1584 bytes
		// with this digest, its own final newline included. Catches another version of the policy, a policy whose
		// final newline was trimmed, and a policy re-indented, re-escaped or converted on the way in.
		"success: the spliced recovery policy is the pinned file whole": {
			file:   legacyImgTCommandFile,
			from:   "const module = { exports: {} };\n    ",
			to:     "\n    return module.exports;\n",
			size:   1584,
			sha256: "5139c6ea1b366a0f932605c4d91fb49467737fd57ca6f19e737276e18af85913",
		},
		// The placeholder stands after four spaces on its line, so the policy's first line carries them. Catches a
		// splice that drops or changes the template's indentation.
		"success: the first spliced line carries the template's four spaces": {
			file: legacyImgTCommandFile,
			from: "const module = { exports: {} };\n",
			to:   "'use strict';",
			want: "    ",
		},
		// Substitution inserts the text unchanged, so the policy's later lines keep their own indentation. Catches
		// a splice that indents every line of the policy.
		"success: later spliced lines keep the policy's own indentation": {
			file: legacyImgTCommandFile,
			from: "    'use strict';\n",
			to:   "function recoverySettings() {",
			want: "\n",
		},
		// The policy ends with a newline and the template's line ends with another, so an empty line precedes the
		// return. Catches a splice that trims the policy's final newline or adds one.
		"success: the policy's own final newline leaves an empty line before the return": {
			file: legacyImgTCommandFile,
			from: "recoveryPolicy };\n",
			to:   "    return module.exports;",
			want: "\n",
		},
		// The launcher looks for the plugin registry under the home of whoever runs it. Catches a derivation that
		// writes the publishing user's home into the image.
		"success: the command launcher finds the registry through os.homedir, not a resolved home": {
			file: legacyImgTCommandFile,
			from: "path.resolve(process.env.CLAUDE_CONFIG_DIR || ",
			to:   ");\n",
			want: "path.join(os.homedir(), '.claude')",
		},
		// The updater runs the command launcher beside itself. Catches a derivation that writes the publishing
		// user's directory into the image.
		"success: the updater names its sibling through __dirname, not a resolved home": {
			file: legacyImgTUpdaterFile,
			from: "spawnSync(process.execPath, [",
			to:   ", 'setup', '--preserve-wiring']",
			want: "path.join(__dirname, 'model-gateway.js')",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			data := legacyImgTRead(t, tt.file)
			if tt.absent != "" {
				if i := bytes.Index(data, []byte(tt.absent)); i >= 0 {
					t.Fatalf("%s holds %q at byte %d, want it nowhere", tt.file, tt.absent, i)
				}
				return
			}
			segment, err := legacyImgTSegment(data, tt.from, tt.to)
			if err != nil {
				t.Fatalf("%s: %v", tt.file, err)
			}
			if tt.sha256 == "" {
				if diff := gocmp.Diff(tt.want, string(segment)); diff != "" {
					t.Errorf("%s segment after %q mismatch (-want +got):\n%s", tt.file, tt.from, diff)
				}
				return
			}
			type pin struct {
				Size   int
				SHA256 string
			}
			sum := sha256.Sum256(segment)
			if diff := gocmp.Diff(pin{Size: tt.size, SHA256: tt.sha256}, pin{Size: len(segment), SHA256: hex.EncodeToString(sum[:])}); diff != "" {
				t.Errorf("%s segment after %q mismatch (-want +got):\n%s", tt.file, tt.from, diff)
			}
		})
	}
}
