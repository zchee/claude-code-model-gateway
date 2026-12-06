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

package main

import (
	"cmp"
	"go/build"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// rtgTMissing is the diagnostic every negative fixture of the tag-set rows
// expects: its unguarded file is always named sample_test.go.
const rtgTMissing = "sample_test.go: missing guarded TestMain"

// rtgTDiagnostic is one diagnostic of checkTree reduced to the target it
// names and the complete label of the tag set it reports.
type rtgTDiagnostic struct {
	Target, Label string
}

// rtgTTarget returns the amd64 build context for goos that the landed
// TestCheckTree uses, without asking the toolchain.
func rtgTTarget(goos string) build.Context {
	target := build.Default
	target.GOOS, target.GOARCH, target.ToolTags = goos, "amd64", []string{"amd64.v1"}
	return target
}

// rtgTScan runs checkTree on the fixture dir and splits its error into
// diagnostics of the form "<goos>/<goarch> cgo=<bool> <label>: <dir>/<message>".
// The label is everything between the cgo field and the path, so a label is
// compared whole and never by a suffix. A line of any other shape is kept with
// the target "unrecognized" and its whole text as the label, so that it shows
// in a diff. The result is sorted and holds each diagnostic once: a scanner may
// report a set once or once per failing target and cgo value.
func rtgTScan(dir string, targets []build.Context) (refused bool, diagnostics []rtgTDiagnostic, text string) {
	err := checkTree(dir, targets)
	if err == nil {
		return false, nil, ""
	}
	text = err.Error()
	line := regexp.MustCompile(`^(\S+/\S+) cgo=(?:true|false) (.+): ` + regexp.QuoteMeta(filepath.Join(dir, rtgTMissing)) + `$`)
	for l := range strings.SplitSeq(text, "\n") {
		if m := line.FindStringSubmatch(l); m != nil {
			diagnostics = append(diagnostics, rtgTDiagnostic{Target: m[1], Label: m[2]})
			continue
		}
		diagnostics = append(diagnostics, rtgTDiagnostic{Target: "unrecognized", Label: l})
	}
	slices.SortFunc(diagnostics, rtgTCompare)
	return true, slices.Compact(diagnostics), text
}

// rtgTCompare orders diagnostics by target and then by label.
func rtgTCompare(a, b rtgTDiagnostic) int {
	return cmp.Or(cmp.Compare(a.Target, b.Target), cmp.Compare(a.Label, b.Label))
}

func TestCheckTreeTagSets(t *testing.T) {
	root := filepath.Join("testdata", "tagsets")
	linux := []build.Context{rtgTTarget("linux")}

	// The contract asks for a distinct label for the set built with both the
	// process and the rehearsal tags and does not fix its spelling. The label
	// is learned from the fixture whose guard is missing only in that set, and
	// every other row must report that same label for that set.
	_, learned, _ := rtgTScan(filepath.Join(root, "rehearsal-missing"), linux)
	combined := "(one nonempty label other than default and process)"
	if len(learned) == 1 && learned[0].Target == "linux/amd64" && learned[0].Label != "" && learned[0].Label != "default" && learned[0].Label != "process" {
		combined = learned[0].Label
	}
	labels := map[string]string{"default": "default", "process": "process", "combined": combined, "containment": "process,containment"}

	// expect names a target and a set; the set "combined" stands for the
	// learned label of the process and rehearsal set, and "containment" for
	// the set built with the process and the containment tags.
	type expect struct{ target, set string }
	tests := map[string]struct {
		dir   string
		goos  []string
		wants []expect
	}{
		// The guard file builds everywhere except with process and rehearsal
		// together, and the only diagnostic must carry a label of its own.
		// Catches a scanner that keeps only the default and process sets, one
		// that labels the third set "process" or "default", one that sets the
		// rehearsal tag without process, and one that passes the two tags as
		// a single tag name.
		"error: guard missing only under process with rehearsal": {
			dir:   "rehearsal-missing",
			wants: []expect{{"linux/amd64", "combined"}},
		},
		// The guard file builds everywhere except with process alone and with
		// process and containment. Catches a scanner whose process and rehearsal
		// set replaces the process set instead of joining it.
		"error: guard missing only under process": {
			dir:   "process-missing",
			wants: []expect{{"linux/amd64", "process"}, {"linux/amd64", "containment"}},
		},
		// No TestMain at all: every set reports, the third with the same label
		// as above. Catches a scanner that stops at the first failing set and
		// one whose third label differs between packages.
		"error: guard missing under every set": {
			dir:   "all-missing",
			wants: []expect{{"linux/amd64", "default"}, {"linux/amd64", "process"}, {"linux/amd64", "combined"}, {"linux/amd64", "containment"}},
		},
		// The guard is missing only for Windows with process and rehearsal,
		// and Windows is the second target. Catches a scanner that checks the
		// third set for the first target only.
		"error: guard missing only for the second target under process with rehearsal": {
			dir:   "windows-missing",
			goos:  []string{"linux", "windows"},
			wants: []expect{{"windows/amd64", "combined"}},
		},
		// The guard is missing only with cgo enabled under process and
		// rehearsal. Catches a scanner that checks the third set with cgo
		// disabled only.
		"error: guard missing only with cgo under process with rehearsal": {
			dir:   "cgo-on-missing",
			wants: []expect{{"linux/amd64", "combined"}},
		},
		// The guard is missing only with cgo disabled under process and
		// rehearsal. Catches a scanner that checks the third set with cgo
		// enabled only.
		"error: guard missing only without cgo under process with rehearsal": {
			dir:   "cgo-off-missing",
			wants: []expect{{"linux/amd64", "combined"}},
		},
		// The only test file builds only with process and containment on Linux
		// and has no guarded TestMain. Catches a scanner without the process and
		// containment set, and one that sets the containment tag without process.
		"error: guard missing for a file built only under process with containment": {
			dir:   "containment-only-unguarded",
			wants: []expect{{"linux/amd64", "containment"}},
		},
		// An untagged guard covers a file built only with process and
		// rehearsal. Catches a scanner that reports the tagged file of the
		// third set although the shared guard is in the same build.
		"success: one guard shared by every set": {
			dir: "shared-guard",
		},
		// Each set builds exactly one guard: one file outside process with
		// rehearsal, one file only inside it. Catches a scanner that merges
		// the files of several sets into one package and then finds two
		// TestMain functions.
		"success: separate guards for process with rehearsal and the other sets": {
			dir: "split-guard",
		},
		// The guard builds in the three required sets and only the rehearsal
		// tag without process leaves it out. Catches a scanner that adds a
		// fourth set with the rehearsal tag alone.
		"success: guard missing only under rehearsal without process": {
			dir: "rehearsal-alone-unguarded",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			targets := linux
			if tc.goos != nil {
				targets = nil
				for _, goos := range tc.goos {
					targets = append(targets, rtgTTarget(goos))
				}
			}
			var want []rtgTDiagnostic
			for _, w := range tc.wants {
				want = append(want, rtgTDiagnostic{Target: w.target, Label: labels[w.set]})
			}
			// The learned label's spelling decides its place in the order.
			slices.SortFunc(want, rtgTCompare)
			refused, got, text := rtgTScan(filepath.Join(root, tc.dir), targets)
			if refused != (len(want) != 0) {
				t.Errorf("refused = %t, want %t\nerrors: %s", refused, len(want) != 0, text)
			}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Errorf("diagnostics naming %s (-want +got):\n%s\nerrors: %s", rtgTMissing, diff, text)
			}
		})
	}
}
