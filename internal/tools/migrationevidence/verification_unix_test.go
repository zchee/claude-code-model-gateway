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

package main

import (
	"bytes"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"maps"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// A valid version-4 UUID that no start of the specimen uses.
const rehEvTGenUnused = "b6513254-086f-42ea-aa11-46ae7d656b8b"

// caseRows returns the assembled case rows of a repeated step, failing unless there are exactly want of them.
func (r *rehEvTRows) caseRows(t *testing.T, name, branch, step string, want int) []*rehEvTCaseRow {
	t.Helper()
	var found []*rehEvTCaseRow
	for i := range r.cases {
		if c := &r.cases[i]; c.Case == name && c.Branch == branch && c.Step == step {
			found = append(found, c)
		}
	}
	if len(found) != want {
		t.Fatalf("%s/%s has %d %s steps, want %d", name, branch, len(found), step, want)
	}
	return found
}

// fileAt returns the one file row with the given role joined to the case row with the given sequence number.
func (r *rehEvTRows) fileAt(t *testing.T, name, branch string, seq uint64, role string) *rehEvTFileRow {
	t.Helper()
	var found *rehEvTFileRow
	for i := range r.files {
		if f := &r.files[i]; f.Case == name && f.Branch == branch && f.Seq == seq && f.Role == role {
			if found != nil {
				t.Fatalf("more than one %s file row at %s/%s seq %d", role, name, branch, seq)
			}
			found = f
		}
	}
	if found == nil {
		t.Fatalf("no %s file row at %s/%s seq %d", role, name, branch, seq)
	}
	return found
}

// shiftSeq adds delta to the sequence number of every case, file and hook row of one cycle whose number is at least
// from, keeping every join intact.
func (r *rehEvTRows) shiftSeq(name, branch string, from, delta uint64) {
	for i := range r.cases {
		if c := &r.cases[i]; c.Case == name && c.Branch == branch && c.Seq >= from {
			c.Seq += delta
		}
	}
	for i := range r.files {
		if f := &r.files[i]; f.Case == name && f.Branch == branch && f.Seq >= from {
			f.Seq += delta
		}
	}
	for i := range r.hooks {
		if h := &r.hooks[i]; h.Case == name && h.Branch == branch && h.Seq >= from {
			h.Seq += delta
		}
	}
}

// setGeneration replaces every occurrence of one generation in the case rows.
func (r *rehEvTRows) setGeneration(t *testing.T, from, to string) {
	t.Helper()
	n := 0
	for i := range r.cases {
		if g := r.cases[i].Generation; g != nil && *g == from {
			r.cases[i].Generation = new(to)
			n++
		}
	}
	if n == 0 {
		t.Fatalf("no case row carries generation %s", from)
	}
}

// hookAndCase sets the exit status and streams of a dispatched plugin hook and of its case row together, so the
// two stay in agreement and the row changes only what the hook reported.
func (r *rehEvTRows) hookAndCase(t *testing.T, name, branch, step string, exit uint64, stdout, stderr string) {
	t.Helper()
	h := r.hookRow(t, name, branch, step, "SessionStart", "startup")
	h.Exit, h.Stdout, h.Stderr = new(exit), stdout, stderr
	c := r.caseRow(t, name, branch, step)
	c.Exit, c.Stdout, c.Stderr = new(exit), stdout, stderr
}

// rehEvTEditLinks changes both links of the specimen's symlink row the same way, so before and after stay equal.
func rehEvTEditLinks(t *testing.T, files map[string][]byte, link string) {
	t.Helper()
	rehEvTEditLine(t, files, "files.jsonl", rehEvTLauncherLine, func(line string) string {
		old := `"link":"bin/model-gateway.js"`
		if n := strings.Count(line, old); n != 2 {
			t.Fatalf("files.jsonl: the symlink row has %d links, want 2", n)
		}
		return strings.ReplaceAll(line, old, `"link":"`+link+`"`)
	})
}

// setLinks sets both images of the specimen's symlink row to the same link.
func (r *rehEvTRows) setLinks(t *testing.T, link string) {
	t.Helper()
	f := r.fileRow(t, "hosts", "start", "doctor", "launcher")
	f.Before.Link, f.After.Link = new(link), new(link)
}

// dropFile removes the one file row with the given role joined to the case row with the given sequence number.
func (r *rehEvTRows) dropFile(t *testing.T, name, branch string, seq uint64, role string) {
	t.Helper()
	at := -1
	for i, f := range r.files {
		if f.Case == name && f.Branch == branch && f.Seq == seq && f.Role == role {
			if at >= 0 {
				t.Fatalf("more than one %s file row at %s/%s seq %d", role, name, branch, seq)
			}
			at = i
		}
	}
	if at < 0 {
		t.Fatalf("no %s file row at %s/%s seq %d", role, name, branch, seq)
	}
	r.files = slices.Delete(r.files, at, at+1)
}

// moveGoTest moves the go-test rows [from, from+n) so that they start where the row at index to stood.
func (r *rehEvTRows) moveGoTest(from, n, to int) {
	moved := slices.Clone(r.goTest[from : from+n])
	r.goTest = slices.Delete(r.goTest, from, from+n)
	if to > from {
		to -= n
	}
	r.goTest = slices.Insert(r.goTest, to, moved...)
}

// rehEvTSortMembers rewrites every line of every candidate with its top-level members in sorted key order and the
// same member values. Every record but a go-test row (whose keys are already sorted) changes order; a rewrite that
// changes a line's length fails the fixture.
func rehEvTSortMembers(t *testing.T, files map[string][]byte) {
	t.Helper()
	for _, name := range slices.Sorted(maps.Keys(files)) {
		var out []byte
		for line := range strings.SplitSeq(strings.TrimSuffix(string(files[name]), "\n"), "\n") {
			var members map[string]jsontext.Value
			if err := json.Unmarshal([]byte(line), &members); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			sorted := []byte{'{'}
			for i, key := range slices.Sorted(maps.Keys(members)) {
				if i > 0 {
					sorted = append(sorted, ',')
				}
				quoted, err := json.Marshal(key)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				sorted = append(append(append(sorted, quoted...), ':'), members[key]...)
			}
			sorted = append(sorted, '}')
			if len(sorted) != len(line) {
				t.Fatalf("%s: sorting changed the length of the line %q", name, line)
			}
			out = append(append(out, sorted...), '\n')
		}
		files[name] = out
	}
}

func TestEvidenceVerification(t *testing.T) {
	const (
		hostsStart    = "TestMigrationRehearsal/success:_hosts_only/start"
		hostsKeep     = "TestMigrationRehearsal/success:_hosts_only/keep-stopped"
		hostsParent   = "TestMigrationRehearsal/success:_hosts_only"
		neitherParent = "TestMigrationRehearsal/success:_neither_finding"
		neitherLeaf   = "TestMigrationRehearsal/success:_neither_finding/start"
	)
	doctorLine := []string{`"case":"hosts"`, `"branch":"start"`, `"step":"doctor"`}
	tests := map[string]struct {
		// plan changes the specimen's steps before numbering; rows changes numbered rows; bytes changes the
		// rendered candidates. Each row plants exactly one defect.
		plan  func(t *testing.T, p *rehEvTPlan)
		rows  func(t *testing.T, r *rehEvTRows, draw func() string)
		bytes func(t *testing.T, files map[string][]byte)
		ok    bool
		// sync runs the row's check synchronously under the fail-stop watchdog (evVerTCheckPublic) instead of the
		// releasing helper; only rows whose candidates are all regular files set it.
		sync bool
	}{
		// Catches a check that refuses a consistent public projection, for example by requiring an order, count or
		// value the public evidence does not fix.
		"success: publicly valid specimen": {
			ok: true,
		},
		// Catches a line reader whose buffer refuses a record at the bound itself.
		"success: a record of exactly 65,536 bytes": {
			bytes: func(t *testing.T, f map[string][]byte) { rehEvTSized(t, f, 65536) },
			ok:    true,
		},
		// Catches a decoder that requires the members of a record in the specimen's order.
		"success: members of every record in sorted order": {
			bytes: func(t *testing.T, f map[string][]byte) { rehEvTSortMembers(t, f) },
			ok:    true,
		},

		// Framing and schema.

		// Catches a check without the size bound, or one that counts the line feed or allows one byte more.
		"error: a record of 65,537 bytes": {
			bytes: func(t *testing.T, f map[string][]byte) { rehEvTSized(t, f, 65537) },
		},
		// Catches a decoder that accepts invalid UTF-8 inside a string.
		"error: invalid UTF-8 inside a string": {
			bytes: func(t *testing.T, f map[string][]byte) { rehEvTEditLinks(t, f, "bin/model-gateway\xff.js") },
		},
		// Catches a check that accepts an escaped control character in a string field.
		"error: control character inside a string": {
			bytes: func(t *testing.T, f map[string][]byte) { rehEvTEditLinks(t, f, `bin/model-gateway\u0001.js`) },
		},
		// Catches a check that tests a digest's length and case but not that every character is hexadecimal.
		"error: a stream digest with a letter outside hexadecimal": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "hosts", "start", "node-start")
				c.Stdout = "g" + c.Stdout[1:]
			},
		},
		// Catches a line reader that strips a carriage return before the line feed.
		"error: a line ends in CRLF": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEditLine(t, f, "hooks.jsonl", []string{`"case":"hosts","branch":"start","seq":1,`}, func(line string) string { return line + "\r" })
			},
		},
		// Catches a reader that accepts a final line without its line feed.
		"error: the last line has no line feed": {
			bytes: func(t *testing.T, f map[string][]byte) {
				data, ok := bytes.CutSuffix(f["cases.jsonl"], []byte("\n"))
				if !ok {
					t.Fatal("cases.jsonl does not end in a line feed")
				}
				f["cases.jsonl"] = data
			},
		},
		// Catches a decoder that keeps the last of two equal keys in a nested object.
		"error: a nested key repeated with an equal value": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEdit(t, f, "files.jsonl", rehEvTLauncherLine, `"before":{"kind":"symlink",`, `"before":{"kind":"symlink","kind":"symlink",`)
			},
		},
		// Catches a decoder that reads null as false.
		"error: null where a boolean is required": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEdit(t, f, "cases.jsonl", doctorLine, `"marker":false`, `"marker":null`)
			},
		},
		// Catches a decoder that defaults a missing key.
		"error: a required key is missing": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEdit(t, f, "cases.jsonl", doctorLine, `,"upstreamRequests":0}`, `}`)
			},
		},
		// Catches a decoder that ignores unknown keys.
		"error: an unknown key": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEdit(t, f, "containment.json", []string{`"schema":1`}, `"outsideChanges":0}`, `"outsideChanges":0,"note":"x"}`)
			},
		},
		// Catches a decoder that coerces a string to a boolean.
		"error: a boolean written as a string": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEdit(t, f, "cases.jsonl", doctorLine, `"marker":false`, `"marker":"false"`)
			},
		},
		// Catches a decoder that wraps or saturates an integer beyond uint64.
		"error: an integer beyond uint64": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEdit(t, f, "cases.jsonl", doctorLine, `"upstreamRequests":0`, `"upstreamRequests":18446744073709551616`)
			},
		},
		// Catches a decoder that accepts a negative count.
		"error: a negative integer": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEdit(t, f, "cases.jsonl", doctorLine, `"upstreamRequests":0`, `"upstreamRequests":-1`)
			},
		},
		// Catches a check that accepts non-compact JSON.
		"error: whitespace inside a record": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEdit(t, f, "runner.json", []string{`"schema":1`}, `"schema":1,`, `"schema": 1,`)
			},
		},
		// Catches a reader that decodes only the first object of a .json file.
		"error: runner.json holds two objects": {
			bytes: func(t *testing.T, f map[string][]byte) {
				f["runner.json"] = append(slices.Clone(f["runner.json"]), f["runner.json"]...)
			},
		},
		// Catches a line reader that skips empty lines.
		"error: an empty line": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEditLine(t, f, "cases.jsonl", []string{`"case":"hosts","branch":"start","step":"old-hook"`}, func(line string) string { return line + "\n" })
			},
		},
		// Catches a decoder that stops after the first value on a line.
		"error: a value after the object": {
			bytes: func(t *testing.T, f map[string][]byte) {
				rehEvTEditLine(t, f, "go-test.jsonl", []string{`"action":"run"`, `"test":"TestMigrationRehearsal"}`}, func(line string) string { return line + "null" })
			},
		},

		// Metadata projection.

		// Catches a check that does not compare the record with the positional revision.
		"error: revision differs from the positional revision": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.Revision = rehEvTOtherRevision },
		},
		// Catches a check that ignores the schema number.
		"error: runner schema is 2": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.Schema = 2 },
		},
		// Catches a check that does not compare the source commit with the pin.
		"error: source commit is not the pinned commit": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.SourceCommit = rehEvTOtherRevision },
		},
		// Catches a check that does not compare the source tree with the pin.
		"error: source tree is not the pinned tree": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.SourceTree = rehEvTOtherRevision },
		},
		// Catches a check that accepts the pinned IDs in any field order.
		"error: source tree and plugin tree are swapped": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.runner.SourceTree, r.runner.PluginTree = r.runner.PluginTree, r.runner.SourceTree
			},
		},
		// Catches a check that compares the source tree with the pin but not the plugin tree.
		"error: plugin tree is not the pinned tree": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.PluginTree = rehEvTOtherRevision },
		},
		// Catches a check that accepts another runner image.
		"error: runner image is not ubuntu-26.04": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.Runner = "ubuntu-24.04" },
		},
		// Catches a check that accepts an unpinned Node.
		"error: Node version is not v24.11.1": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.Node = "v24.11.0" },
		},
		// Catches a check that accepts an unpinned Ajv.
		"error: Ajv version is not 8.20.0": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.Ajv = "8.19.0" },
		},
		// Catches a check that accepts a Go field that is not a Go version.
		"error: Go version is not a Go version": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.Go = "gox" },
		},
		// Catches a check that accepts run id 0 (the unit name agrees, so only the id is wrong).
		"error: run id is zero": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.runner.RunID = 0
				r.containment.Unit = "mg-rehearsal-0-2.service"
			},
		},
		// Catches a check that accepts attempt 0 (the unit name agrees, so only the attempt is wrong).
		"error: attempt is zero": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.runner.Attempt = 0
				r.containment.Unit = "mg-rehearsal-12345678901-0.service"
			},
		},
		// Catches a check that accepts a timestamp with a zone offset.
		"error: measurement time is not UTC": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.runner.MeasuredAt = "2026-11-30T10:02:03+09:00"
			},
		},
		// Catches a check that matches the timestamp's shape without validating the date.
		"error: measurement time names month 13": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.runner.MeasuredAt = "2026-13-30T01:02:03Z" },
		},

		// Case identity and observations.

		// Catches a check that counts cycles without requiring each case with both branches.
		"error: a branch is missing": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				p.cycle(t, "url", "keep-stopped")
				p.cycles = slices.DeleteFunc(p.cycles, func(c rehEvTCycle) bool { return c.name == "url" && c.branch == "keep-stopped" })
			},
		},
		// Catches a check that requires contiguous numbers but not a start at 1.
		"error: a sequence starts at 2": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.shiftSeq("hosts", "start", 1, 1) },
		},
		// Catches a check that requires increasing numbers but not contiguous ones.
		"error: a sequence skips a number": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.shiftSeq("hosts", "start", 11, 1) },
		},
		// Catches a check that accepts any role name.
		"error: unknown case role": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "node-start").Role = "operator"
			},
		},
		// Catches a check that accepts both an exit status and a signal.
		"error: both exit status and signal": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "node-start").Signal = new(uint64(9))
			},
		},
		// Catches a check that accepts a step with no outcome.
		"error: neither exit status nor signal": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "node-start").Exit = nil
			},
		},
		// Catches a check that accepts an exit status above 255.
		"error: exit status 256": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "node-start").Exit = new(uint64(256))
			},
		},
		// Catches a check that accepts signal 0 as the outcome.
		"error: signal 0 as the outcome": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "hosts", "start", "node-start")
				c.Exit, c.Signal = nil, new(uint64(0))
			},
		},
		// Catches a check that requires every step to end with an exit status: a fixture step may end by a signal.
		"success: a fixture step ends by a signal": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "hosts", "start", "edit")
				c.Exit, c.Signal = nil, new(uint64(15))
			},
			ok: true,
		},
		// Catches a check that accepts any listener name.
		"error: unknown listener": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "node-start").Listener = "proxy"
			},
		},
		// Catches a check that does not require a generation for a Go listener.
		"error: Go listener without a generation": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "go-gate").Generation = nil
			},
		},
		// Catches a check that accepts a generation on a listener other than Go.
		"error: Node listener with a generation": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "node-start").Generation = new(rehEvTGenUnused)
			},
		},
		// Catches a check that folds the case of a generation.
		"error: uppercase generation": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.setGeneration(t, rehEvTGenHostsStart, strings.ToUpper(rehEvTGenHostsStart))
			},
		},
		// Catches a check that accepts any string as a generation.
		"error: generation is not a UUID": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.setGeneration(t, rehEvTGenHostsStart, rehEvTGenHostsStart[:35])
			},
		},
		// Catches a check that does not require a fresh generation for the second start.
		"error: the second start reuses the first start's generation": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "forward-again").Generation = new(rehEvTGenHostsStart)
			},
		},
		// Catches a check that accepts any lowercase UUID shape without its version.
		"error: generation of UUID version 1": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.setGeneration(t, rehEvTGenHostsStart, "ad2a0d4d-e6cb-1e3e-8595-e4f7268c6859")
			},
		},
		// Catches a check that accepts any lowercase UUID shape without its RFC 4122 variant.
		"error: generation with a variant other than RFC 4122": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.setGeneration(t, rehEvTGenHostsStart, "ad2a0d4d-e6cb-4e3e-c595-e4f7268c6859")
			},
		},
		// Catches a check that requires fresh generations within a cycle but not across branches.
		"error: a generation reused in another branch": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "keep-stopped", "forward-again").Generation = new(rehEvTGenHostsStart)
			},
		},

		// Diagnoses.

		// Catches a check that accepts an effectiveness on a hosts finding.
		"error: hosts finding with an effectiveness": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "doctor").Diagnoses[0].Effective = new(false)
			},
		},
		// Catches a check that accepts any remedy for a user finding.
		"error: user finding with the project remedy": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "doctor").Diagnoses[1]
				if d.Scope != "user" {
					t.Fatalf("second URL finding has scope %s, want user", d.Scope)
				}
				d.Remedy = "node-env-project"
			},
		},
		// Catches a check that accepts the manual remedy outside shared settings.
		"error: manual remedy on a local finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "doctor").Diagnoses[2]
				if d.Scope != "local" {
					t.Fatalf("third URL finding has scope %s, want local", d.Scope)
				}
				d.Remedy = "manual-shared"
			},
		},
		// Catches a check that does not hold the hosts case to the hosts finding alone.
		"error: URL finding in the hosts case": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "hosts", "start", "doctor")
				c.Diagnoses = append(c.Diagnoses, rehEvTURLFinding("user", false, "node-env-user"))
			},
		},
		// Catches a check that accepts a healthy doctor while a hosts block exists.
		"error: doctor exits 0 with a hosts block": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "doctor").Exit = new(uint64(0))
			},
		},
		// Catches a check that does not require the effective process finding in the URL case.
		"error: URL case without the process finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "url", "start", "doctor")
				c.Diagnoses = c.Diagnoses[1:]
			},
		},
		// Catches a check that ignores the order of findings.
		"error: a file finding before the process finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := r.caseRow(t, "url", "start", "doctor").Diagnoses
				d[0], d[1] = d[1], d[0]
			},
		},
		// Catches a check that does not require the hosts finding in the case with both.
		"error: both case without the hosts finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "both", "start", "doctor")
				c.Diagnoses = c.Diagnoses[1:]
			},
		},
		// Catches a check that inspects the findings at doctor only, not at the main refusal.
		"error: URL case refusal without the process finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "url", "start", "migrate-refusal")
				c.Diagnoses = c.Diagnoses[1:]
			},
		},
		// Catches a check that does not require the user definition to be shadowed in the URL case.
		"error: URL case doctor reports the user definition effective": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "doctor").Diagnoses[1]
				if d.Scope != "user" {
					t.Fatalf("second URL finding has scope %s, want user", d.Scope)
				}
				d.Effective = new(true)
			},
		},
		// Catches a check that inspects the shadowed definitions at doctor only, not at the main refusal.
		"error: URL case refusal reports the user definition effective": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "migrate-refusal").Diagnoses[1]
				if d.Scope != "user" {
					t.Fatalf("second URL finding has scope %s, want user", d.Scope)
				}
				d.Effective = new(true)
			},
		},
		// Catches a check that does not require a shadowed registered definition in the URL case.
		"error: URL case doctor without a registered finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "url", "start", "doctor")
				if c.Diagnoses[4].Scope != "registered-local" || c.Diagnoses[5].Scope != "registered-shared" {
					t.Fatalf("URL findings 5 and 6 are %s and %s, want the registered scopes", c.Diagnoses[4].Scope, c.Diagnoses[5].Scope)
				}
				c.Diagnoses = c.Diagnoses[:4]
			},
		},
		// Catches a check that does not require an effective file definition in the case with both findings.
		"error: both case doctor without an effective file finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "both", "start", "doctor").Diagnoses[1]
				if d.Scope != "local" {
					t.Fatalf("second finding has scope %s, want local", d.Scope)
				}
				d.Effective = new(false)
			},
		},
		// Catches a check that inspects the effective file definition at doctor only.
		"error: both case refusal without an effective file finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "both", "start", "migrate-refusal").Diagnoses[1]
				if d.Scope != "local" {
					t.Fatalf("second finding has scope %s, want local", d.Scope)
				}
				d.Effective = new(false)
			},
		},
		// Catches a check that inspects the hosts finding at doctor only.
		"error: both case refusal without the hosts finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "both", "start", "migrate-refusal")
				c.Diagnoses = c.Diagnoses[1:]
			},
		},
		// Catches a check that orders the process finding before file findings but not the hosts finding first.
		"error: both case lists the hosts finding after a URL finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := r.caseRow(t, "both", "start", "doctor").Diagnoses
				d[0], d[1] = d[1], d[0]
			},
		},
		// Catches a check that holds the neither case to its doctor status but not to an empty set of findings.
		"error: neither case doctor reports a finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "doctor").Diagnoses = rehEvTHostsDiagnoses()
			},
		},
		// Catches a check that inspects the neither case's findings at doctor only.
		"error: neither case refusal reports a finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "migrate-refusal").Diagnoses = []rehEvTDiagnosis{rehEvTURLFinding("user", false, "node-env-user")}
			},
		},
		// Catches a check that does not require the shadowed local definition in the URL case.
		"error: URL case doctor without the shadowed local finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "url", "start", "doctor")
				if c.Diagnoses[2].Scope != "local" {
					t.Fatalf("third URL finding has scope %s, want local", c.Diagnoses[2].Scope)
				}
				c.Diagnoses = slices.Delete(c.Diagnoses, 2, 3)
			},
		},
		// Catches a check that does not require the shared definition to be shadowed at the main refusal.
		"error: URL case refusal reports the shared definition effective": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "migrate-refusal").Diagnoses[3]
				if d.Scope != "shared" {
					t.Fatalf("fourth URL finding has scope %s, want shared", d.Scope)
				}
				d.Effective = new(true)
			},
		},
		// Catches a check that requires a registered finding in the URL case at doctor only.
		"error: URL case refusal without a registered finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "url", "start", "migrate-refusal")
				if c.Diagnoses[4].Scope != "registered-local" || c.Diagnoses[5].Scope != "registered-shared" {
					t.Fatalf("URL findings 5 and 6 are %s and %s, want the registered scopes", c.Diagnoses[4].Scope, c.Diagnoses[5].Scope)
				}
				c.Diagnoses = c.Diagnoses[:4]
			},
		},
		// Catches a check that does not require a shadowed registered definition in the case with both findings.
		"error: both case doctor without a registered finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "both", "start", "doctor")
				if len(c.Diagnoses) != 4 {
					t.Fatalf("both/start doctor has %d findings, want 4", len(c.Diagnoses))
				}
				c.Diagnoses = c.Diagnoses[:2]
			},
		},
		// Catches a check that requires a registered finding in the case with both findings at doctor only.
		"error: both case refusal without a registered finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "both", "start", "migrate-refusal")
				if len(c.Diagnoses) != 4 {
					t.Fatalf("both/start refusal has %d findings, want 4", len(c.Diagnoses))
				}
				c.Diagnoses = c.Diagnoses[:2]
			},
		},
		// Catches a check that requires a process finding in the URL case without requiring it to be effective.
		"error: URL case doctor reports the process definition not effective": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "doctor").Diagnoses[0]
				if d.Scope != "process" {
					t.Fatalf("URL finding 1 has scope %s, want process", d.Scope)
				}
				d.Effective = new(false)
			},
		},
		// Catches a check that requires the process finding to be effective at doctor only.
		"error: URL case refusal reports the process definition not effective": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "migrate-refusal").Diagnoses[0]
				if d.Scope != "process" {
					t.Fatalf("URL finding 1 has scope %s, want process", d.Scope)
				}
				d.Effective = new(false)
			},
		},
		// Catches a check that requires one shadowed registered finding but accepts another marked effective.
		"error: URL case doctor reports a registered definition effective": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "doctor").Diagnoses[4]
				if d.Scope != "registered-local" {
					t.Fatalf("URL finding 5 has scope %s, want registered-local", d.Scope)
				}
				d.Effective = new(true)
			},
		},
		// Catches a check that requires the registered findings to be shadowed at doctor only.
		"error: URL case refusal reports a registered definition effective": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "migrate-refusal").Diagnoses[4]
				if d.Scope != "registered-local" {
					t.Fatalf("URL finding 5 has scope %s, want registered-local", d.Scope)
				}
				d.Effective = new(true)
			},
		},
		// Catches a check that requires the shared definition to be shadowed at the refusal only.
		"error: URL case doctor reports the shared definition effective": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := &r.caseRow(t, "url", "start", "doctor").Diagnoses[3]
				if d.Scope != "shared" {
					t.Fatalf("URL finding 4 has scope %s, want shared", d.Scope)
				}
				d.Effective = new(true)
			},
		},
		// Catches a check that requires the shadowed local definition at doctor only.
		"error: URL case refusal without the shadowed local finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "url", "start", "migrate-refusal")
				if c.Diagnoses[2].Scope != "local" {
					t.Fatalf("third URL finding has scope %s, want local", c.Diagnoses[2].Scope)
				}
				c.Diagnoses = slices.Delete(c.Diagnoses, 2, 3)
			},
		},
		// Catches a check that orders the hosts finding first at doctor only.
		"error: both case refusal lists the hosts finding after a URL finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				d := r.caseRow(t, "both", "start", "migrate-refusal").Diagnoses
				if d[0].Kind != "hosts" || d[1].Kind != "url" {
					t.Fatalf("both/start refusal findings start with %s and %s, want hosts then url", d[0].Kind, d[1].Kind)
				}
				d[0], d[1] = d[1], d[0]
			},
		},
		// Catches a check that accepts output on standard output from a refusing migration.
		"error: migration refusal writes to stdout": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "migrate-refusal").Stdout = draw()
			},
		},
		// Catches a check that accepts a refusing migration reporting success.
		"error: migration refusal exits 0": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "migrate-refusal").Exit = new(uint64(0))
			},
		},
		// Catches a check that does not require Node to be listening at the main refusal.
		"error: migration refusal without a Node listener": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "migrate-refusal").Listener = "none"
			},
		},
		// Catches a check that does not require the process remedy in the URL case.
		"error: URL case without the process remedy": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "url", "start")
				c.remove(c.index(t, "process-remedy"))
			},
		},

		// Main order.

		// Catches a check that accepts a settings step anywhere.
		"error: legacy settings step after doctor": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "hosts", "start")
				s := c.remove(c.index(t, "legacy-settings"))
				c.insert(c.index(t, "doctor")+1, s)
			},
		},
		// Catches a check that accepts a hosts remedy without a hosts block.
		"error: hosts remedy in the URL case": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "url", "start")
				c.insert(c.index(t, "disable-old")+1, p.b.hostsRemedy())
			},
		},
		// Catches a check that accepts a process remedy without a process definition.
		"error: process remedy in the case with both findings": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "both", "start")
				c.insert(c.index(t, "node-stop"), p.b.processRemedy())
			},
		},
		// Catches a check that accepts a Go installation step on a branch that has one already.
		"error: install-go on a branch with an installed root": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "hosts", "start")
				c.insert(c.index(t, "forward")+1, p.b.installGo(rehEvTGenHostsStart))
			},
		},
		// Catches a check that accepts a readiness gate on a stopped branch.
		"error: go-gate on a keep-stopped branch": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "hosts", "keep-stopped")
				c.insert(c.index(t, "go-hook")+1, p.b.command("go-gate", "node", 0, p.b.draw(), p.b.draw(), rehEvTStopped))
			},
		},
		// Catches a check that does not require the Go settings step on a start branch.
		"error: go-settings missing from a start branch": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "both", "start")
				c.remove(c.index(t, "go-settings"))
			},
		},
		// Catches a check that does not require the final cleanup.
		"error: cleanup missing": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "hosts", "start")
				c.remove(c.index(t, "cleanup"))
			},
		},
		// Catches a check that does not require the second forward.
		"error: forward-again missing": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "hosts", "keep-stopped")
				c.remove(c.index(t, "forward-again"))
			},
		},
		// Catches a check that accepts a step name outside the vocabulary.
		"error: an invented step": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "hosts", "start")
				c.insert(c.index(t, "node-start")+1, p.b.command("warm-up", "fixture", 0, rehEvTEmpty, rehEvTEmpty, rehEvTNode))
			},
		},
		// Catches a check that does not require the hosts remedy before the URL remedies.
		"error: URL remedies before the hosts remedy": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "both", "start")
				s := c.remove(c.index(t, "hosts-remedy"))
				c.insert(c.index(t, "node-stop"), s)
			},
		},
		// Catches a check that fixes the number of URL remedies instead of permitting repeats in their slot.
		"success: other legal numbers of URL remedies": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				u := p.cycle(t, "url", "start")
				at := u.indexes("url-remedy")
				if len(at) != 3 {
					t.Fatalf("url/start has %d url-remedy steps, want 3", len(at))
				}
				u.remove(at[2])
				u.remove(at[1])
				b := p.cycle(t, "both", "keep-stopped")
				at = b.indexes("url-remedy")
				if len(at) != 2 {
					t.Fatalf("both/keep-stopped has %d url-remedy steps, want 2", len(at))
				}
				b.insert(at[1]+1, p.b.urlRemedy())
			},
			ok: true,
		},

		// File joins and images.

		// Catches a check that does not join file rows to case steps.
		"error: a file row joined to no step": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "doctor", "launcher").Seq = 999
			},
		},
		// Catches a check that does not require unique file keys.
		"error: a file row repeated": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				i := r.fileIndex(t, "hosts", "start", "doctor", "launcher")
				r.files = slices.Insert(r.files, i+1, r.files[i])
			},
		},
		// Catches a check that accepts any file role.
		"error: unknown file role": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "doctor", "launcher").Role = "settings"
			},
		},
		// Catches a check that accepts any result label.
		"error: unknown file result": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "doctor", "launcher").Result = "kept"
			},
		},
		// Catches a check that accepts a mode on an absent image.
		"error: absent image with a mode": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "doctor", "launcher")
				f.Before, f.After = rehEvTImage{Kind: "absent", Mode: 0o644}, rehEvTImage{Kind: "absent", Mode: 0o644}
			},
		},
		// Catches a check that accepts a regular image without a digest.
		"error: regular image without a digest": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "doctor", "launcher")
				f.Before, f.After = rehEvTImage{Kind: "regular", Mode: 0o644}, rehEvTImage{Kind: "regular", Mode: 0o644}
			},
		},
		// Catches a check that accepts a mode beyond the permission bits.
		"error: regular image with mode 512": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "doctor", "user")
				f.Before.Mode, f.After.Mode = 512, 512
			},
		},
		// Catches a check that accepts an absolute link target.
		"error: link target is absolute": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.setLinks(t, "/opt/model-gateway.js") },
		},
		// Catches a check that accepts a link target leaving the fixture.
		"error: link target escapes the fixture": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.setLinks(t, "../bin/model-gateway.js") },
		},
		// Catches a check that accepts a link target that is not clean.
		"error: link target is not clean": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.setLinks(t, "bin/./model-gateway.js") },
		},

		// Image and lifecycle relations.

		// Catches a check that trusts the result label at an immutable check.
		"error: changed process environment labelled replaced at doctor": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "doctor", "process-env")
				f.After = rehEvTRegular(draw())
				f.Result = "replaced"
			},
		},
		// Catches a check that does not require the process environment at an immutable check.
		"error: process environment missing at the migration refusal": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.files = slices.Delete(r.files, r.fileIndex(t, "hosts", "start", "migrate-refusal", "process-env"), r.fileIndex(t, "hosts", "start", "migrate-refusal", "process-env")+1)
			},
		},
		// Catches a check that compares only digests of images labelled unchanged.
		"error: unchanged label over different modes": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "doctor", "user").After.Mode = 0o644
			},
		},
		// Catches a check that does not compare a created label with an absent before image.
		"error: created label over a present file": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "rollback", "marker").Before = rehEvTRegular(draw())
			},
		},
		// Catches a check that does not compare a removed label with an absent after image.
		"error: removed label over a present file": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "forward", "marker").After = rehEvTRegular(draw())
			},
		},
		// Catches a check that accepts a forward settings edit beyond owned hooks.
		"error: forward settings edit not limited to owned hooks": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "forward", "user").OwnedOnly = false
			},
		},
		// Catches a check that does not require the stop marker after a keep-stopped forward.
		"error: keep-stopped forward without the stop marker": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "keep-stopped", "forward").Marker = false
			},
		},
		// Catches a check that does not require the preexisting marker to stay identical.
		"error: keep-stopped forward replaces the marker": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "keep-stopped", "forward", "marker")
				f.After = rehEvTRegular(draw())
				f.Result = "replaced"
			},
		},
		// Catches a check that accepts a started forward that keeps the stop marker.
		"error: start forward keeps the stop marker": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "forward").Marker = true
			},
		},
		// Catches a check that accepts the deferred branch's first forward publishing the breadcrumb.
		"error: deferred first forward replaces the breadcrumb": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "forward", "breadcrumb")
				f.After = rehEvTRegular(draw())
				f.Result = "replaced"
			},
		},
		// Catches a check that accepts a rollback overwriting the foreign edit.
		"error: rollback overwrites the foreign edit": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "rollback", "local").Result = "replaced"
			},
		},
		// Catches a check that accepts a listener after rollback.
		"error: rollback leaves a listener": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "rollback").Listener = "node"
			},
		},
		// Catches a check that does not require Node serving after the restart.
		"error: Node restart without a Node listener": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "node-restart").Listener = "none"
			},
		},
		// Catches a check that accepts Node still listening after the second stop.
		"error: Node listener after the second stop": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "node-stop-again").Listener = "node"
			},
		},
		// Catches a check that accepts a listener after cleanup.
		"error: a listener after cleanup": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "cleanup").Listener = "node"
			},
		},
		// Catches a check that accepts any image kind.
		"error: image of an unknown kind": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "forward", "user").Before.Kind = "directory"
			},
		},
		// Catches a check that accepts a link on a regular image.
		"error: regular image with a link": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "forward", "user").After.Link = new("bin/model-gateway.js")
			},
		},
		// Catches a check that accepts a digest on an absent image.
		"error: absent image with a digest": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "forward", "marker").After.SHA256 = new(draw())
			},
		},
		// Catches a check that accepts a link on an absent image.
		"error: absent image with a link": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "start", "forward", "marker").After.Link = new("bin/model-gateway.js")
			},
		},
		// Catches a check that accepts a symlink image without its link.
		"error: symlink image without a link": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "doctor", "launcher")
				f.Before.Link, f.After.Link = nil, nil
			},
		},
		// Catches a check that accepts a symlink image without the digest of its target.
		"error: symlink image without a digest": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "doctor", "launcher")
				f.Before.SHA256, f.After.SHA256 = nil, nil
			},
		},
		// Catches a check that bounds the mode of regular images only.
		"error: symlink image with mode 512": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "doctor", "launcher")
				f.Before.Mode, f.After.Mode = 0o1000, 0o1000
			},
		},
		// Catches a check that holds only the process environment immutable at a check.
		"error: changed user settings labelled replaced at doctor": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "doctor", "user")
				f.After = rehEvTRegular(draw())
				f.Result = "replaced"
			},
		},
		// Catches a check that holds scoped files immutable in the main cycle but not at a refusal control.
		"error: a refusal control changes a scoped settings file": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "hosts-block-only", "shared")
				f.After = rehEvTRegular(draw())
				f.Result = "replaced"
			},
		},
		// Catches a check that holds scoped files immutable at doctor and the clone refusals but not at the main
		// migration refusal.
		"error: changed shared settings labelled replaced at the migration refusal": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "hosts", "start", "migrate-refusal", "shared")
				f.After = rehEvTRegular(draw())
				f.Result = "replaced"
			},
		},
		// Catches a check that requires the process environment at the main refusal only.
		"error: process environment missing at doctor": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "url", "start", r.caseRow(t, "url", "start", "doctor").Seq, "process-env")
			},
		},
		// Catches a check that does not require the process environment at the listener-only control.
		"error: process environment missing at node-listener-only": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "neither", "start", r.caseRow(t, "neither", "start", "node-listener-only").Seq, "process-env")
			},
		},
		// Catches a check that does not require the process environment at the hosts-only control.
		"error: process environment missing at hosts-block-only": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "hosts", "start", r.caseRow(t, "hosts", "start", "hosts-block-only").Seq, "process-env")
			},
		},
		// Catches a check that does not require the process environment at the first pending generation control.
		"error: process environment missing at wrong-end-state": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "neither", "start", r.caseRow(t, "neither", "start", "wrong-end-state").Seq, "process-env")
			},
		},
		// Catches a check that requires the process environment at the first old-not-disabled invocation only.
		"error: process environment missing at an old-not-disabled invocation": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRows(t, "neither", "keep-stopped", "old-not-disabled", 6)[3]
				r.dropFile(t, "neither", "keep-stopped", c.Seq, "process-env")
			},
		},
		// Catches a check that does not require the process environment at a pending generation control.
		"error: process environment missing at foreign-generation": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "neither", "start", r.caseRow(t, "neither", "start", "foreign-generation").Seq, "process-env")
			},
		},
		// Catches a check that compares the images of an unchanged label only inside an immutable check.
		"error: unchanged label over different modes at rollback": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.fileRow(t, "hosts", "keep-stopped", "rollback", "marker").After.Mode = 0o644
			},
		},
		// Catches a check that requires success of the first forward only.
		"error: forward-again fails": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "url", "keep-stopped", "forward-again").Exit = new(uint64(1))
			},
		},
		// Catches a check that does not require the second forward to start Go.
		"error: forward-again without a Go listener": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "url", "keep-stopped", "forward-again")
				c.Listener, c.Generation = "none", nil
			},
		},
		// Catches a check that does not require the second forward to remove the stop marker.
		"error: forward-again keeps the stop marker": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "url", "keep-stopped", "forward-again").Marker = true
			},
		},
		// Catches a check that accepts the deferred branch's rollback undoing the later breadcrumb publication.
		"error: deferred rollback removes the published breadcrumb": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.files = append(r.files, rehEvTFileRow{
					Case:      "neither",
					Branch:    "start",
					Seq:       r.caseRow(t, "neither", "start", "rollback").Seq,
					Role:      "breadcrumb",
					Before:    rehEvTRegular(draw()),
					After:     rehEvTAbsent(),
					OwnedOnly: true,
					Result:    "removed",
				})
			},
		},

		// Hook joins and tuples.

		// Catches a check that accepts a hook row on the readiness gate.
		"error: a hook row on go-gate": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				s := p.cycle(t, "hosts", "start").step(t, "go-gate")
				s.hooks = append(s.hooks, rehEvTHookRow{Plugin: "go", Event: "SessionStart", Trigger: new("startup"), Dispatched: true, Form: "shell", Exit: new(uint64(0)), Stdout: rehEvTEmpty, Stderr: rehEvTEmpty})
			},
		},
		// Catches a check that does not require the clear row at a settings step.
		"error: settings step without the clear row": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				i := r.hookIndex(t, "hosts", "start", "legacy-settings", "SessionStart", "clear")
				r.hooks = slices.Delete(r.hooks, i, i+1)
			},
		},
		// Catches a check that accepts the forced old writer as a suppressed dispatch.
		"error: forced clone reported as suppressed": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				h := r.hookRow(t, "hosts", "start", "forced-clone", "SessionStart", "startup")
				h.Dispatched, h.Exit, h.Stdout, h.Stderr = false, nil, rehEvTEmpty, rehEvTEmpty
				c := r.caseRow(t, "hosts", "start", "forced-clone")
				c.Stdout, c.Stderr = rehEvTEmpty, rehEvTEmpty
			},
		},
		// Catches a check that accepts the disabled old hook being dispatched by the host.
		"error: suppressed old hook dispatched": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				h := r.hookRow(t, "hosts", "start", "old-suppressed", "SessionStart", "startup")
				out, errOut := draw(), draw()
				h.Dispatched, h.Exit, h.Stdout, h.Stderr = true, new(uint64(0)), out, errOut
				c := r.caseRow(t, "hosts", "start", "old-suppressed")
				c.Stdout, c.Stderr = out, errOut
			},
		},
		// Catches a check that counts plugin rows loosely.
		"error: two plugin rows at old-hook": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				s := p.cycle(t, "hosts", "start").step(t, "old-hook")
				s.hooks = append(s.hooks, s.hooks[0])
			},
		},
		// Catches a check that ignores the form of the settings hooks.
		"error: legacy settings hook in exec form": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "legacy-settings", "SessionStart", "startup").Form = "exec"
			},
		},
		// Catches a check that accepts the unmatched clear source being dispatched.
		"error: clear row dispatched": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				h := r.hookRow(t, "hosts", "start", "legacy-settings", "SessionStart", "clear")
				h.Dispatched, h.Exit = true, new(uint64(0))
			},
		},
		// Catches a check that ignores the configured matcher.
		"error: settings matcher is not startup|resume": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "legacy-settings", "SessionStart", "startup").Matcher = new("startup")
			},
		},
		// Catches a check that accepts a trigger on UserPromptSubmit.
		"error: UserPromptSubmit with a trigger": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "legacy-settings", "UserPromptSubmit", "").Trigger = new("startup")
			},
		},
		// Catches a check that does not require an empty stdout from a committed Go publication.
		"error: committed Go hook writes to stdout": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "hosts", "start", "go-hook", 0, draw(), rehEvTEmpty)
			},
		},
		// Catches a check that checks only one stream of a committed Go publication.
		"error: committed Go hook writes to stderr": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "hosts", "start", "go-hook", 0, rehEvTEmpty, draw())
			},
		},
		// Catches a check that accepts the Go hook publishing on a legacy home.
		"error: legacy Go hook succeeds": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "hosts", "start", "legacy-go-hook", 0, rehEvTEmpty, rehEvTEmpty)
			},
		},
		// Catches a check that does not distinguish the branch whose stable executable never existed.
		"error: rolled-back hook refuses where the executable never existed": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "neither", "start", "rolled-back-hook", 1, rehEvTEmpty, rehEvTLegacyRefusal)
			},
		},
		// Catches a check that accepts the cold answer where the executable was restored.
		"error: rolled-back hook cold where the executable was restored": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "hosts", "start", "rolled-back-hook", 0, rehEvTCold, rehEvTEmpty)
			},
		},
		// Catches a check that does not compare the cold hook output with its fixed digest.
		"error: cold hook writes other bytes": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "hosts", "start", "cold-hook", 0, draw(), rehEvTEmpty)
			},
		},
		// Catches a check that accepts an exit status on a suppressed dispatch.
		"error: suppressed dispatch with an exit status": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "old-suppressed", "SessionStart", "startup").Exit = new(uint64(0))
			},
		},
		// Catches a check that accepts a failed forward.
		"error: forward fails": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "forward").Exit = new(uint64(1))
			},
		},
		// Catches a check that accepts a failed readiness gate on a healthy gateway.
		"error: go-gate fails": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "go-gate").Exit = new(uint64(1))
			},
		},
		// Catches a check that does not compare a plugin hook row's plugin with its step.
		"error: old-hook reported for the Go plugin": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "old-hook", "SessionStart", "startup").Plugin = "go"
			},
		},
		// Catches a check that accepts a disabled plugin outside the suppression and forced-clone steps.
		"error: old hook disabled at old-hook": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "old-hook", "SessionStart", "startup").Disabled = true
			},
		},
		// Catches a check that accepts a disabled positive settings hook.
		"error: a positive settings hook disabled": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "legacy-settings", "UserPromptSubmit", "").Disabled = true
			},
		},
		// Catches a check that accepts output from a hook the host did not dispatch.
		"error: suppressed dispatch with a nonempty stream": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "old-suppressed", "SessionStart", "startup").Stdout = draw()
			},
		},
		// Catches a check that requires an empty stdout from an undispatched hook but not an empty stderr.
		"error: suppressed dispatch with a nonempty stderr": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "old-suppressed", "SessionStart", "startup").Stderr = draw()
			},
		},
		// Catches a check that accepts a dispatched hook without an exit status.
		"error: dispatched hook without an exit status": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "old-hook", "SessionStart", "startup").Exit = nil
			},
		},
		// Catches a check that accepts a hook exit status above 255.
		"error: dispatched hook exit 256": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookRow(t, "hosts", "start", "old-hook", "SessionStart", "startup").Exit = new(uint64(256))
			},
		},
		// Catches a check that compares the streams of a committed Go publication but not its exit status.
		"error: committed Go hook exits 1": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "hosts", "start", "go-hook", 1, rehEvTEmpty, rehEvTEmpty)
			},
		},
		// Catches a check that compares the legacy refusal's stderr but not its exit status.
		"error: legacy Go hook exits 0 with the refusal message": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "hosts", "start", "legacy-go-hook", 0, rehEvTEmpty, rehEvTLegacyRefusal)
			},
		},
		// Catches a check that compares the legacy refusal's exit status but not its stderr.
		"error: legacy Go hook exits 1 without the refusal message": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.hookAndCase(t, "hosts", "start", "legacy-go-hook", 1, rehEvTEmpty, rehEvTEmpty)
			},
		},
		// Catches a check that does not require the forced clone's replacement.
		"error: forced clone without the replaced breadcrumb": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "hosts", "start", r.caseRow(t, "hosts", "start", "forced-clone").Seq, "breadcrumb")
			},
		},

		// Control results.

		// Catches a check that does not require every control kind.
		"error: node-listener-only control missing": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "neither", "start")
				c.remove(c.index(t, "node-listener-only"))
			},
		},
		// Catches a check that does not count the old-not-disabled invocations.
		"error: a seventh old-not-disabled invocation": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "neither", "keep-stopped")
				at := c.indexes("old-not-disabled")
				if len(at) != 6 {
					t.Fatalf("neither/keep-stopped has %d old-not-disabled steps, want 6", len(at))
				}
				c.insert(at[5]+1, p.b.oldNotDisabled(p.b.content()))
			},
		},
		// Catches a check that accepts a control placed in another branch.
		"error: a control on the wrong branch": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				from := p.cycle(t, "neither", "start")
				s := from.remove(from.index(t, "node-listener-only"))
				to := p.cycle(t, "neither", "keep-stopped")
				to.insert(to.index(t, "disable-old")+1, s)
			},
		},
		// Catches a check that does not fix the order of the two generation controls.
		"error: generation controls in the other order": {
			plan: func(t *testing.T, p *rehEvTPlan) {
				c := p.cycle(t, "neither", "start")
				s := c.remove(c.index(t, "wrong-end-state"))
				c.insert(c.index(t, "foreign-generation")+1, s)
			},
		},
		// Catches a check that does not require the occupied listener at the listener-only control.
		"error: node-listener-only reports no listener": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "node-listener-only").Listener = "none"
			},
			sync: true,
		},
		// Catches a check that does not compare the occupied-port refusal with its fixed digest.
		"error: node-listener-only with another refusal message": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "node-listener-only").Stderr = draw()
			},
		},
		// Catches a check that accepts a compatibility finding at the listener-only control.
		"error: node-listener-only reports a finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "node-listener-only").Diagnoses = rehEvTHostsDiagnoses()
			},
		},
		// Catches a check that does not require an empty port at the hosts-block-only control.
		"error: hosts-block-only with a Node listener": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "hosts-block-only").Listener = "node"
			},
		},
		// Catches a check that does not require the hosts finding at the hosts-block-only control.
		"error: hosts-block-only without its hosts finding": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "hosts", "start", "hosts-block-only").Diagnoses = []rehEvTDiagnosis{}
			},
		},
		// Catches a check that treats a URL alone as a veto.
		"error: url-only-eligible refused": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "url", "keep-stopped", "url-only-eligible").Exit = new(uint64(1))
			},
		},
		// Catches a check that does not require the stop marker after the eligible keep-stopped clone.
		"error: url-only-eligible without the stop marker": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "url", "keep-stopped", "url-only-eligible").Marker = false
			},
		},
		// Catches a check that accepts the eligible clone rewriting a URL source.
		"error: url-only-eligible rewrites a URL source": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "url", "keep-stopped", "url-only-eligible", "user")
				f.After = rehEvTRegular(draw())
				f.Result = "replaced"
			},
		},
		// Catches a check that accepts an old-not-disabled invocation that migrates.
		"error: an old-not-disabled invocation succeeds": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRows(t, "neither", "keep-stopped", "old-not-disabled", 6)[0].Exit = new(uint64(0))
			},
		},
		// Catches a check that accepts standard output from a refusing control.
		"error: an old-not-disabled invocation writes to stdout": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRows(t, "neither", "keep-stopped", "old-not-disabled", 6)[2].Stdout = draw()
			},
		},
		// Catches a check that applies the immutable-image rule only to the main cycle.
		"error: a refusal control changes the process environment": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRows(t, "neither", "keep-stopped", "old-not-disabled", 6)[4]
				f := r.fileAt(t, "neither", "keep-stopped", c.Seq, "process-env")
				f.After = rehEvTRegular(draw())
				f.Result = "replaced"
			},
		},
		// Catches a check that does not require the events row on each pending control.
		"error: events row missing from a pending control": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				i := r.fileIndex(t, "neither", "start", "wrong-end-state", "events")
				r.files = slices.Delete(r.files, i, i+1)
			},
		},
		// Catches a check that still compares the manifest images across the pending controls: each control starts from
		// its own captured pending start, so the second control's manifest, regular and unchanged across the control,
		// holds other bytes than the first control's. Only the manifest pair changes.
		"success: pending controls report independently captured manifests": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "foreign-generation", "manifest")
				f.Before, f.After = rehEvTRegular(rehEvTOtherManifest), rehEvTRegular(rehEvTOtherManifest)
			},
			ok:   true,
			sync: true,
		},
		// Catches a check that does not require a pending control to leave the journal unchanged.
		"error: a pending control changes the events prefix": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "wrong-end-state", "events")
				f.After = rehEvTRegular(rehEvTOtherEvents)
				f.Result = "replaced"
			},
		},
		// Catches a check that accepts a pending control that migrates.
		"error: wrong-end-state succeeds": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "wrong-end-state").Exit = new(uint64(0))
			},
		},
		// Catches a check that accepts standard output from a pending control.
		"error: foreign-generation writes to stdout": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "foreign-generation").Stdout = draw()
			},
		},
		// Catches a check that requires the refusal of the first pending control only.
		"error: foreign-generation succeeds": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "foreign-generation").Exit = new(uint64(0))
			},
		},
		// Catches a check that requires an empty stdout from the second pending control only.
		"error: wrong-end-state writes to stdout": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.caseRow(t, "neither", "start", "wrong-end-state").Stdout = draw()
			},
		},
		// Catches a check that requires the journal rows on the first pending control only.
		"error: manifest row missing from the second pending control": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "neither", "start", r.caseRow(t, "neither", "start", "foreign-generation").Seq, "manifest")
			},
		},
		// Catches a check that requires the manifest row on the second pending control only.
		"error: manifest row missing from the first pending control": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "neither", "start", r.caseRow(t, "neither", "start", "wrong-end-state").Seq, "manifest")
			},
		},
		// Catches a check that requires the events row on the first pending control only.
		"error: events row missing from the second pending control": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.dropFile(t, "neither", "start", r.caseRow(t, "neither", "start", "foreign-generation").Seq, "events")
			},
		},
		// Catches a check that accepts a journal row that is not a regular image.
		"error: events image is not regular on a pending control": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "foreign-generation", "events")
				f.Before, f.After = rehEvTAbsent(), rehEvTAbsent()
			},
		},
		// Catches a check that still compares the events prefixes across the pending controls: the second control's
		// events image, regular and unchanged across the control, holds other bytes than the first control's. Only the
		// events pair changes.
		"success: pending controls report independently captured events prefixes": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "foreign-generation", "events")
				f.Before, f.After = rehEvTRegular(rehEvTOtherEvents), rehEvTRegular(rehEvTOtherEvents)
			},
			ok:   true,
			sync: true,
		},
		// Catches a check that accepts a journal image of the manifest that is not a regular file. The symlink keeps the
		// original digest before and after and a clean relative target, so only the regular-file requirement fails.
		"error: manifest image is a symlink on wrong-end-state": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "wrong-end-state", "manifest")
				img := rehEvTImage{Kind: "symlink", Mode: 0o600, SHA256: new(rehEvTManifest), Link: new("journal/manifest.json")}
				f.Before, f.After = img, img
			},
		},
		// Catches a check that accepts a journal image of the events that is not a regular file. The symlink keeps the
		// original digest before and after and a clean relative target, so only the regular-file requirement fails.
		"error: events image is a symlink on wrong-end-state": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "wrong-end-state", "events")
				img := rehEvTImage{Kind: "symlink", Mode: 0o600, SHA256: new(rehEvTEvents), Link: new("journal/events.jsonl")}
				f.Before, f.After = img, img
			},
		},
		// Catches a check that accepts a journal image of the manifest that is not a regular file. The symlink keeps the
		// original digest before and after and a clean relative target, so only the regular-file requirement fails.
		"error: manifest image is a symlink on foreign-generation": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "foreign-generation", "manifest")
				img := rehEvTImage{Kind: "symlink", Mode: 0o600, SHA256: new(rehEvTManifest), Link: new("journal/manifest.json")}
				f.Before, f.After = img, img
			},
		},
		// Catches a check that accepts a journal image of the events that is not a regular file. The symlink keeps the
		// original digest before and after and a clean relative target, so only the regular-file requirement fails.
		"error: events image is a symlink on foreign-generation": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				f := r.fileRow(t, "neither", "start", "foreign-generation", "events")
				img := rehEvTImage{Kind: "symlink", Mode: 0o600, SHA256: new(rehEvTEvents), Link: new("journal/events.jsonl")}
				f.Before, f.After = img, img
			},
		},
		// Catches a check that does not require an empty port after the eligible keep-stopped clone.
		"error: url-only-eligible with a Go listener": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				c := r.caseRow(t, "url", "keep-stopped", "url-only-eligible")
				c.Listener, c.Generation = "go", new(rehEvTGenUnused)
			},
		},

		// Containment projection.

		// Catches a check that ignores the containment schema.
		"error: containment schema is 2": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.Schema = 2 },
		},
		// Catches a check that does not join the unit name to the runner's run and attempt.
		"error: unit names another run": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.containment.Unit = "mg-rehearsal-12345678902-2.service"
			},
		},
		// Catches a check that accepts a root runner.
		"error: runner uid is 0": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.RunnerUID = 0 },
		},
		// Catches a check that accepts a service with network access.
		"error: network is not private": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.PrivateNetwork = false },
		},
		// Catches a check that does not require the detached descendant to have been observed.
		"error: detached member not seen": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.DetachedMemberSeen = false },
		},
		// Catches a check that accepts fixture processes before the suite.
		"error: fixture processes at the start": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.InitialFixturePids = 1 },
		},
		// Catches a check that accepts fixture processes left at the end.
		"error: fixture processes at the end": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.FinalFixturePids = 1 },
		},
		// Catches a check that accepts fixture listeners left at the end.
		"error: fixture listeners at the end": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.FinalListeners = 1 },
		},
		// Catches a check that accepts unexpected signals.
		"error: unexpected signals": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.UnexpectedSignals = 1 },
		},
		// Catches a check that accepts changes outside the fixture.
		"error: changes outside the fixture": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) { r.containment.OutsideChanges = 1 },
		},

		// Go-test projection.

		// Catches a check that counts leaf passes without requiring each parent to run.
		"error: a case parent never runs while every leaf passes": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				i := r.goTestIndex(t, "run", hostsParent)
				r.goTest = slices.Delete(r.goTest, i, i+1)
			},
		},
		// Catches a check that does not require each event exactly once.
		"error: a leaf passes twice": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				i := r.goTestIndex(t, "pass", hostsStart)
				r.goTest = slices.Insert(r.goTest, i+1, r.goTest[i])
			},
		},
		// Catches a check that ignores a failing test.
		"error: a leaf fails": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.goTest[r.goTestIndex(t, "pass", hostsStart)].Action = "fail"
			},
		},
		// Catches a check that accepts a skipped test.
		"error: a leaf is skipped": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.goTest[r.goTestIndex(t, "pass", hostsKeep)].Action = "skip"
			},
		},
		// Catches a check that accepts a package run event.
		"error: the package runs as a test": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.goTest = slices.Insert(r.goTest, 0, rehEvTGoTestRow{Action: "run", Package: rehEvTPackage})
			},
		},
		// Catches a check that takes an empty test name for the package summary.
		"error: package pass with an empty test name": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.goTest[r.goTestIndex(t, "pass", "")].Test = new("")
			},
		},
		// Catches a check that does not compare the package.
		"error: an event from another package": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.goTest[r.goTestIndex(t, "run", hostsStart)].Package = "github.com/zchee/claude-code-model-gateway/internal/cli"
			},
		},
		// Catches a check that accepts a control as a Go subtest.
		"error: a control runs as a subtest": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				i := r.goTestIndex(t, "run", neitherLeaf)
				control := neitherLeaf + "/node-listener-only"
				r.goTest = slices.Insert(r.goTest, i+1,
					rehEvTGoTestRow{Action: "run", Package: rehEvTPackage, Test: new(control)},
					rehEvTGoTestRow{Action: "pass", Package: rehEvTPackage, Test: new(control)},
				)
			},
		},
		// Catches a check that does not nest a child's events inside its parent's.
		"error: a leaf passes after its parent": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				i := r.goTestIndex(t, "pass", hostsStart)
				leaf := r.goTest[i]
				r.goTest = slices.Delete(r.goTest, i, i+1)
				r.goTest = slices.Insert(r.goTest, r.goTestIndex(t, "pass", hostsParent)+1, leaf)
			},
		},
		// Catches a check that does not require the package pass.
		"error: no package pass": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				i := r.goTestIndex(t, "pass", "")
				r.goTest = slices.Delete(r.goTest, i, i+1)
			},
		},
		// Catches a check that requires the specimen's order of siblings and of case parents.
		"success: sibling tests and case parents in another order": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				keep := r.goTestIndex(t, "run", hostsKeep)
				if r.goTestIndex(t, "pass", hostsKeep) != keep+1 {
					t.Fatal("the hosts keep-stopped leaf does not pass right after it runs")
				}
				r.moveGoTest(keep, 2, r.goTestIndex(t, "run", hostsStart))
				first := r.goTestIndex(t, "run", neitherParent)
				last := r.goTestIndex(t, "pass", neitherParent)
				r.moveGoTest(first, last-first+1, r.goTestIndex(t, "run", hostsParent))
			},
			ok: true,
		},
		// Catches a check that requires the package summary somewhere but not after every test event.
		"error: package summary before the last test event": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.moveGoTest(r.goTestIndex(t, "pass", ""), 1, r.goTestIndex(t, "pass", "TestMigrationRehearsal"))
			},
		},
		// Catches a check that nests a child's pass inside its parent's but not its run.
		"error: a child runs before its parent": {
			rows: func(t *testing.T, r *rehEvTRows, draw func() string) {
				r.moveGoTest(r.goTestIndex(t, "run", hostsStart), 1, r.goTestIndex(t, "run", hostsParent))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			base := rehEvTSpecimen(t)
			p := rehEvTBasePlan(t)
			if tt.plan != nil {
				tt.plan(t, p)
			}
			r := p.assemble()
			if tt.rows != nil {
				tt.rows(t, r, p.b.draw)
			}
			files := r.render(t)
			if tt.bytes != nil {
				tt.bytes(t, files)
			}
			if !tt.ok && gocmp.Equal(base, files) {
				t.Fatal("the row left the specimen unchanged")
			}
			var status int
			var ok bool
			if tt.sync {
				status, ok = evVerTCheckPublic(t, files)
			} else {
				status, ok = rehEvTCheck(t, rehEvTNewFixture(t, files), rehEvTRevision)
			}
			if !ok {
				return
			}
			if tt.ok && status != 0 {
				t.Errorf("checkPublic = %d, want 0", status)
			}
			if !tt.ok && status == 0 {
				t.Error("checkPublic = 0, want nonzero")
			}
		})
	}
}

// TestEvidenceNeitherDoctorStatus holds the doctor step of every case and branch to a normal exit of exactly 1 with the
// findings of its case. The runbook's doctor fails in the two branches without a compatibility finding as well: the
// public evidence carries its reported status and its findings, not the reason for the status. Every error row changes
// one requirement of one doctor row of the valid specimen and counts only while the unchanged specimen is accepted,
// because the refusal of a specimen that is refused anyway shows nothing about the row's own requirement.
func TestEvidenceNeitherDoctorStatus(t *testing.T) {
	findings := map[string][]rehEvTDiagnosis{
		"hosts":   rehEvTHostsDiagnoses(),
		"url":     rehEvTURLDiagnoses(),
		"both":    rehEvTBothDiagnoses(),
		"neither": {},
	}
	// The remedies each scope of a legacy URL finding takes; a finding of any scope is effective or shadowed.
	urlRemedies := map[string][]string{
		"process":           {"unset-process"},
		"user":              {"node-env-user"},
		"local":             {"node-env-project"},
		"registered-local":  {"node-env-project"},
		"shared":            {"node-env-project", "manual-shared"},
		"registered-shared": {"node-env-project", "manual-shared"},
	}
	type row struct {
		name, branch string
		// edit changes the doctor row of the cell; nil leaves the valid specimen as it is.
		edit func(c *rehEvTCaseRow)
		// sweep tries every normal exit status on the doctor row of the cell instead of one edit.
		sweep bool
		// accept marks an edit the check must still accept.
		accept bool
	}
	tests := map[string]row{}
	for name := range findings {
		for _, branch := range []string{"start", "keep-stopped"} {
			cell := name + "/" + branch
			// Catches a specimen whose doctor row no longer states the contract, and a check that refuses it.
			tests["success: "+cell+" doctor exits 1 with the findings of its case"] = row{name: name, branch: branch}
			// Catches a check that accepts a healthy doctor in this cell.
			tests["error: "+cell+" doctor exits 0"] = row{name: name, branch: branch, edit: func(c *rehEvTCaseRow) { c.Exit = new(uint64(0)) }}
			// Catches a check that accepts any failing status in this cell.
			tests["error: "+cell+" doctor exits 2"] = row{name: name, branch: branch, edit: func(c *rehEvTCaseRow) { c.Exit = new(uint64(2)) }}
			// Catches a check that accepts some other failing status in this cell, for example a status above 128
			// taken for a signal.
			tests["error: "+cell+" doctor exits with any normal status other than 1"] = row{name: name, branch: branch, sweep: true}
			// Catches a check that takes a doctor ended by a signal for a failing doctor.
			tests["error: "+cell+" doctor is ended by a signal"] = row{name: name, branch: branch, edit: func(c *rehEvTCaseRow) {
				c.Exit, c.Signal = nil, new(uint64(15))
			}}
			// Catches a check that compares the number of whichever outcome is present with 1.
			tests["error: "+cell+" doctor is ended by signal 1"] = row{name: name, branch: branch, edit: func(c *rehEvTCaseRow) {
				c.Exit, c.Signal = nil, new(uint64(1))
			}}
		}
	}
	for _, name := range []string{"hosts", "url", "both"} {
		for _, branch := range []string{"start", "keep-stopped"} {
			// Catches a check that lets the failing status of this cell stand in for the findings of its case: the
			// first finding is the hosts block of the hosts and both cases and the effective process definition of
			// the URL case.
			tests["error: "+name+"/"+branch+" doctor exits 1 without the first finding of its case"] = row{name: name, branch: branch, edit: func(c *rehEvTCaseRow) {
				c.Diagnoses = c.Diagnoses[1:]
			}}
		}
	}
	for _, branch := range []string{"start", "keep-stopped"} {
		cell := "neither/" + branch
		// Catches a check that refuses one finding in this cell but not several.
		tests["error: "+cell+" doctor exits 1 with a hosts finding and a URL finding"] = row{name: "neither", branch: branch, edit: func(c *rehEvTCaseRow) {
			c.Diagnoses = []rehEvTDiagnosis{rehEvTHostsFinding(), rehEvTURLFinding("process", true, "unset-process")}
		}}
		// Catches a check that takes a non-empty error stream for part of this cell's failing status: the version
		// mismatch is logged, so a doctor with an empty error stream is as valid.
		tests["success: "+cell+" doctor exits 1 with an empty error stream"] = row{name: "neither", branch: branch, accept: true, edit: func(c *rehEvTCaseRow) {
			c.Stderr = rehEvTEmpty
		}}
		// Catches a check that lets the failing status of this cell cover a hosts finding.
		tests["error: "+cell+" doctor exits 1 with a hosts finding"] = row{name: "neither", branch: branch, edit: func(c *rehEvTCaseRow) {
			c.Diagnoses = rehEvTHostsDiagnoses()
		}}
		for scope, remedies := range urlRemedies {
			for _, remedy := range remedies {
				for _, effective := range []bool{true, false} {
					state := "a shadowed"
					if effective {
						state = "an effective"
					}
					// Catches a check that lets the failing status of this cell cover a legacy URL of some scope,
					// effectiveness or remedy.
					tests["error: "+cell+" doctor exits 1 with "+state+" "+scope+" URL finding and the remedy "+remedy] = row{name: "neither", branch: branch, edit: func(c *rehEvTCaseRow) {
						c.Diagnoses = []rehEvTDiagnosis{rehEvTURLFinding(scope, effective, remedy)}
					}}
				}
			}
		}
	}

	baseStatus, baseReturned := evVerTCheckPublic(t, rehEvTBasePlan(t).assemble().render(t))
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if !baseReturned {
				t.Fatal("checkPublic did not return for the unchanged specimen")
			}
			if baseStatus != 0 {
				t.Fatalf("checkPublic = %d for the unchanged specimen, want 0; without it a refusal shows nothing about %s/%s", baseStatus, tt.name, tt.branch)
			}
			r := rehEvTBasePlan(t).assemble()
			c := r.caseRow(t, tt.name, tt.branch, "doctor")
			if c.Exit == nil || *c.Exit != 1 || c.Signal != nil {
				t.Fatalf("the specimen's %s/%s doctor row has exit %v and signal %v, want a normal exit of exactly 1", tt.name, tt.branch, c.Exit, c.Signal)
			}
			if diff := gocmp.Diff(findings[tt.name], c.Diagnoses); diff != "" {
				t.Fatalf("the specimen's %s/%s doctor findings are not the findings of the case (-want +got):\n%s", tt.name, tt.branch, diff)
			}
			if tt.sweep {
				// One decoded copy of the valid specimen is checked once per status; only this cell's exit differs.
				ev := &evidence{}
				if err := readCandidates(rehEvTNewFixture(t, r.render(t)).target, ev.add); err != nil {
					t.Fatalf("read the unchanged specimen: %v", err)
				}
				var doctor *caseRow
				for i := range ev.cases {
					if d := &ev.cases[i]; d.Case == tt.name && d.Branch == tt.branch && d.Step == "doctor" {
						doctor = d
					}
				}
				if doctor == nil {
					t.Fatalf("the decoded specimen has no %s/%s doctor row", tt.name, tt.branch)
				}
				if err := ev.check(rehEvTRevision); err != nil {
					t.Fatalf("the decoded unchanged specimen is refused: %v", err)
				}
				var accepted []uint64
				for status := range uint64(256) {
					if status == 1 {
						continue
					}
					doctor.Exit = new(status)
					if ev.check(rehEvTRevision) == nil {
						accepted = append(accepted, status)
					}
				}
				doctor.Exit = new(uint64(1))
				if err := ev.check(rehEvTRevision); err != nil {
					t.Fatalf("the decoded specimen is refused after its exit was restored to 1: %v", err)
				}
				if len(accepted) != 0 {
					t.Errorf("the check accepts a %s/%s doctor that exits %v, want only 1 accepted", tt.name, tt.branch, accepted)
				}
				return
			}
			if tt.edit == nil {
				return
			}
			tt.edit(c)
			status, ok := evVerTCheckPublic(t, r.render(t))
			if !ok {
				return
			}
			if tt.accept {
				if status != 0 {
					t.Errorf("checkPublic = %d for %s/%s with the changed doctor row (stderr %s), want 0", status, tt.name, tt.branch, c.Stderr)
				}
				return
			}
			if status == 0 {
				t.Errorf("checkPublic = 0 for %s/%s with the changed doctor row (exit %v, signal %v, findings %+v), want nonzero", tt.name, tt.branch, c.Exit, c.Signal, c.Diagnoses)
			}
		})
	}
}
