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

package shadow

import (
	"bufio"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
)

// reportMaxRecord is the largest record, without its line feed, that the reader buffers. The evidence format
// limits a record to one mebibyte, so a longer line is malformed evidence and is refused before more of it is
// held in memory. Records are checked one at a time and the file is never held in memory as a whole, so the
// memory a line takes is a few copies of at most this size (the line buffer, the copy used to check that it is
// compact, the decoder's buffer) plus the decoded record.
const reportMaxRecord = 1 << 20

// reportStructural ranks the structural diagnostics; a higher value takes priority over a lower one.
type reportStructural int

const (
	reportSound reportStructural = iota
	reportIncomplete
	reportSequence
	reportSchema
	reportFraming
	reportEmpty
)

// reportStructuralCodes are the diagnostic codes printed for each rank.
var reportStructuralCodes = [...]string{
	reportIncomplete: "incomplete",
	reportSequence:   "sequence",
	reportSchema:     "schema",
	reportFraming:    "framing",
	reportEmpty:      "empty",
}

// reportPredicate is a set of failed pass predicates, one bit per predicate.
type reportPredicate uint8

const (
	reportCoverage reportPredicate = 1 << iota
	reportDuration
	reportExits
	reportFault
	reportRelay
	reportSentry
	reportSubmissions
)

// reportPredicateCodes lists the predicate codes in bytewise order, which is also the order of their bits.
var reportPredicateCodes = [...]struct {
	bit  reportPredicate
	code string
}{
	{reportCoverage, "coverage"},
	{reportDuration, "duration-or-sessions"},
	{reportExits, "exits"},
	{reportFault, "fault"},
	{reportRelay, "relay"},
	{reportSentry, "sentry"},
	{reportSubmissions, "submissions"},
}

// reportVerdict is the result of reading one evidence snapshot.
type reportVerdict struct {
	structural         reportStructural
	failed             reportPredicate
	sessions, requests uint64
}

// Report validates an evidence snapshot and prints its verdict.
//
// It reads r one line-feed-terminated record at a time, until its end or the first framing defect, and holds
// at most one record of at most one mebibyte (without its line feed) in its line buffer; a longer line is
// refused as framing without reading the rest of it into memory. Any read error from r is also framing. The run
// whose record is physically last is the selected run: records of earlier runs are checked for framing and
// schema only and are never pooled with it, and a run that recurs after another run's records is refused. The
// selected run is checked in full, and its elapsed time is the difference between its earliest and latest
// recorded times; the wall clock is never read.
//
// A structural problem is reported, in the priority empty, framing, schema, sequence, incomplete, as the line
// "model-gateway: invalid shadow evidence: <code>" on stderr. Sound evidence is then judged by its pass
// predicates: when all hold it prints "shadow report: PASS sessions=<n> requests=<n>" on stdout and returns 0,
// otherwise "shadow report: FAIL <codes>" on stdout with the failed predicate codes sorted bytewise. The PASS
// line reports the number of completed requests and the number of distinct non-null session hashes among
// completions evidenced by a sentry observation, a confirmed model handoff, or a finish naming a model; a handoff
// or finish supplies no session evidence if its route is invalid, its model is a backend selector, or a known
// model row contradicts its route. For Anthropic and Codex coverage, a model is recognized by the gateway's own
// model table; for the native Anthropic backend that is a check of the name's form only, because the reader
// cannot check the upstream catalog offline and the recorder validates a name against it when it writes the
// record. Every result is exactly one line on one stream, the other stream stays empty, nothing of the evidence
// itself is printed, and every result other than PASS returns 1.
func Report(r io.Reader, stdout, stderr io.Writer) int {
	return reportPrint(reportRead(r), stdout, stderr)
}

// reportRead splits r into records and evaluates them. Only framing ends the read early, because no later line
// can yield a higher-ranked diagnostic once a nonempty input is malformed at that level.
func reportRead(r io.Reader) reportVerdict {
	br := bufio.NewReaderSize(r, 64<<10)
	var (
		line  []byte
		total int64
		e     reportEvaluator
	)
	for {
		chunk, err := br.ReadSlice('\n')
		total += int64(len(chunk))
		if len(line)+len(chunk) > reportMaxRecord+1 {
			return reportVerdict{structural: reportFraming}
		}
		line = append(line, chunk...)
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if total == 0 {
				return reportVerdict{structural: reportEmpty}
			}
			if len(line) != 0 {
				// A final line without its line feed is a partial record, whole or cut.
				return reportVerdict{structural: reportFraming}
			}
			return e.finish()
		case err != nil:
			return reportVerdict{structural: reportFraming}
		}
		if !e.line(line[:len(line)-1]) {
			return reportVerdict{structural: reportFraming}
		}
		line = line[:0]
	}
}

// reportPrint writes the single result line of v and returns the exit status.
func reportPrint(v reportVerdict, stdout, stderr io.Writer) int {
	if v.structural != reportSound {
		_, _ = io.WriteString(stderr, "model-gateway: invalid shadow evidence: "+reportStructuralCodes[v.structural]+"\n")
		return 1
	}
	if v.failed == 0 {
		_, _ = io.WriteString(stdout, "shadow report: PASS sessions="+strconv.FormatUint(v.sessions, 10)+" requests="+strconv.FormatUint(v.requests, 10)+"\n")
		return 0
	}
	codes := make([]string, 0, len(reportPredicateCodes))
	for _, p := range reportPredicateCodes {
		if v.failed&p.bit != 0 {
			codes = append(codes, p.code)
		}
	}
	_, _ = io.WriteString(stdout, "shadow report: FAIL "+strings.Join(codes, ",")+"\n")
	return 1
}

// ReportFile reads one rooted regular evidence file without opening recorder state.
//
// stateDir must be the absolute, clean path of the state root. The root itself, its logs directory and the
// logs/soak.jsonl leaf are each examined with lstat and then opened without following a symbolic link at that
// component, each child relative to the descriptor of the directory already verified; an opened component whose
// identity differs from the one examined is refused. The root and logs must be directories owned by the
// effective user with no group or other permission bits, and the leaf must be a regular file owned by the
// effective user, with exactly one link and mode 0600. The leaf is opened read-only and nonblocking, its size is
// taken from fstat before any byte is read, and exactly that many bytes are read: they are streamed through the
// reader of [Report], and when that reader stops at a framing defect the rest of them is read and discarded
// without being decoded; later growth is ignored, and a read that ends before that size is refused. Any
// refusal of the tree, a missing component or a short read prints "model-gateway: invalid shadow evidence:
// framing" on stderr and returns 1.
//
// It never takes the recorder's lock, never opens the key, order or any other sidecar file, and never creates,
// truncates, renames, changes the mode of or writes any file or directory. On a system without Unix
// descriptor-relative opens, ownership and mode bits, every state root is refused as framing.
// With one non-nil opener, only that opener is used, and ReportFile owns its returned file.
// With no opener or a nil opener, the production opener is used. More than one opener is invalid.
func ReportFile(stateDir string, stdout, stderr io.Writer, opener ...func(string) (*os.File, int64, error)) int {
	if len(opener) > 1 {
		return reportPrint(reportVerdict{structural: reportFraming}, stdout, stderr)
	}
	open := reportOpenEvidence
	if len(opener) != 0 && opener[0] != nil {
		open = opener[0]
	}
	f, size, err := open(stateDir)
	if f != nil {
		defer func() { _ = f.Close() }()
	}
	if err != nil || f == nil || size < 0 {
		return reportPrint(reportVerdict{structural: reportFraming}, stdout, stderr)
	}
	snapshot := &reportSnapshot{r: f, left: size}
	v := reportRead(snapshot)
	if v.structural == reportFraming {
		// The verdict is already the highest one a nonempty file can get, and a short read keeps it.
		_, _ = io.Copy(io.Discard, snapshot)
	}
	return reportPrint(v, stdout, stderr)
}

// errReportShortRead reports a file that ended before the size it had when it was opened.
var errReportShortRead = errors.New("evidence file is shorter than its size when opened")

// reportSnapshot reads exactly the first left bytes of r: it reports io.EOF once they are read, whatever follows
// them, and errReportShortRead when r ends before them.
type reportSnapshot struct {
	r    io.Reader
	left int64
}

// Read implements io.Reader.
func (s *reportSnapshot) Read(p []byte) (int, error) {
	if s.left == 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > s.left {
		p = p[:s.left]
	}
	n, err := s.r.Read(p)
	s.left -= int64(n)
	if errors.Is(err, io.EOF) {
		if s.left > 0 {
			return n, errReportShortRead
		}
		err = nil
	}
	return n, err
}
