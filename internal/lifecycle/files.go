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

package lifecycle

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"syscall"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

// Files locates lifecycle evidence under StateDir and optionally supplies the timestamp clock.
type Files struct {
	StateDir string
	Now      func() time.Time
	// AppendFile overrides the single append to the open logs directory.
	AppendFile func(path string, data []byte, mode fs.FileMode) error
}

const (
	stopMarker  = "intentionally-stopped.json"
	failureFile = "shim-supervisor-failure.txt"
	journal     = "lifecycle.jsonl"
	// journalReadLimit is the most of the journal that Record and Records take into memory: its last 1 MiB.
	journalReadLimit = 1048576
	// journalBound is the number of nonempty lines at which Record trims the journal to the newest journalBound-1.
	journalBound = 200
)

func validStateDir(path string) bool { return filepath.IsAbs(path) && path == filepath.Clean(path) }

func compactRecord(value any) (jsontext.Value, error) {
	b, err := jsonx.EncodeState(value)
	if err != nil {
		return nil, err
	}
	data := jsontext.Value(b)
	err = data.Compact()
	return data, err
}

func decodeRecord(data []byte, dst any) bool {
	// Read legacy JSON.parse values, including repeated names and integral exponents.
	v, err := jsonx.DecodeWire(data)
	if err != nil {
		return false
	}
	b, err := jsonx.EncodeWire(v)
	return err == nil && json.Unmarshal(b, dst) == nil
}

func (f Files) timestamp() string { return clock(f.Now)().UTC().Format("2006-01-02T15:04:05.000Z") }

// Stopped reports whether the intentional stop marker exists, without consuming it.
func (f Files) Stopped() bool {
	if !validStateDir(f.StateDir) {
		return false
	}
	_, err := os.Stat(filepath.Join(f.StateDir, stopMarker))
	return err == nil
}

// StopMarkerPresent distinguishes a missing stop marker from a failure to inspect the state root.
// It answers by the entry alone, without following a symbolic link and without opening or reading the marker: a
// regular file is present even when it cannot be read, a missing entry is absent, and any other kind of entry or a
// failed inspection is an error. With an error the result is also true, so that a caller which looks only at the
// result still does not start a worker.
func (f Files) StopMarkerPresent() (bool, error) {
	if !validStateDir(f.StateDir) {
		return true, &fs.PathError{Op: "inspect stop marker", Path: f.StateDir, Err: fs.ErrInvalid}
	}
	path := filepath.Join(f.StateDir, stopMarker)
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	case err != nil:
		return true, err
	case !info.Mode().IsRegular():
		return true, fmt.Errorf("stop marker %s is a %v, not a regular file", path, info.Mode().Type())
	}
	return true, nil
}

// Stop records an intentional stop.
func (f Files) Stop() error {
	if !validStateDir(f.StateDir) {
		return fs.ErrInvalid
	}
	dir, err := atomicfile.OpenDirCreate(f.StateDir, 0o777)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	data, err := compactRecord(struct {
		StoppedAt string `json:"stoppedAt"`
	}{f.timestamp()})
	if err != nil {
		return err
	}
	return dir.WriteFile(stopMarker, data, 0o600)
}

// Resume removes the marker if present.
func (f Files) Resume() error {
	if !validStateDir(f.StateDir) {
		return fs.ErrInvalid
	}
	err := syscall.Unlink(filepath.Join(f.StateDir, stopMarker))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

type failure struct {
	PID        *int    `json:"supervisorPid"`
	Generation any     `json:"generation,omitzero"`
	Message    *string `json:"message"`
}

// WriteStartupFailure records a supervisor failure, omitting an unspecified generation.
func (f Files) WriteStartupFailure(pid int, generation *string, message string) error {
	v := failure{PID: &pid, Message: &message}
	if generation != nil {
		v.Generation = *generation
	}
	if !validStateDir(f.StateDir) {
		return fs.ErrInvalid
	}
	data, err := compactRecord(v)
	if err != nil {
		return err
	}
	return atomicfile.WriteFile(filepath.Join(f.StateDir, failureFile), data, 0o666)
}

// StartupFailure returns the matching supervisor's message; an empty generation matches any.
func (f Files) StartupFailure(pid int, generation string) (string, bool) {
	if !validStateDir(f.StateDir) {
		return "", false
	}
	dir, err := atomicfile.OpenDir(f.StateDir)
	if err != nil {
		return "", false
	}
	defer func() { _ = dir.Close() }()
	data, err := dir.ReadFile(failureFile)
	var v failure
	if err != nil || !decodeRecord(data, &v) || v.PID == nil || *v.PID != pid || v.Message == nil || generation != "" && v.Generation != generation {
		return "", false
	}
	return *v.Message, true
}

// ErrNoStartupFailure means StartupFailureWithin answered in time without a usable matching cause: the record is
// absent, names another process or generation, has no or an empty generation, or is unreadable, not a regular file,
// malformed or larger than its bound. It establishes neither that the process nor that the file is absent.
var ErrNoStartupFailure = errors.New("no startup-failure record matches the process and its generation")

// ErrStartupFailureCutoff means StartupFailureWithin's deadline had been reached at one of its checks while the caller
// was still live. Every such error also matches context.DeadlineExceeded, and it establishes neither a match nor its
// absence.
var ErrStartupFailureCutoff = errors.New("the startup-failure lookup reached its deadline")

// startupFailureReadLimit is the size of the largest whole serialized record StartupFailureWithin decodes. The read
// takes one byte more, so that a longer record is seen to be longer without reading the rest of it.
const startupFailureReadLimit = 65536

// StartupFailureWithin returns the message of the startup-failure record of process pid in generation, with one
// bounded synchronous read, for a caller that has until the absolute deadline. Only a record naming that exact process
// number and that exact nonempty generation, with a message, matches; an empty asked generation matches nothing. The
// legacy StartupFailure keeps its own rules.
//
// The read takes at most 65537 bytes: a record of up to 65536 bytes, the whole serialized record, is decoded, and a
// longer one is not decoded at all, not even its first bytes, and is no match. This bound is a resource policy of this
// lookup, not a limit of the record's writer: a larger valid cause is unavailable here.
//
// The deadline is compared with readings of the Files clock (time.Now when Now is nil), in the same time domain, with
// no allowance of its own; a reading at or after the deadline is late. Before the read and after it, with no evidence
// handed back in between, a clock reading is taken and then the caller's context is checked: an ended caller wins and
// the error matches both the context's error and its cause; otherwise a late reading returns an error matching
// ErrStartupFailureCutoff and context.DeadlineExceeded. The second check follows every outcome of the read, an absent
// or unreadable record included, after the file is closed and the bytes are decoded, and nothing is handed back
// without it. A timely answer without a match matches ErrNoStartupFailure. A consumer honours the original caller's end
// before classifying a cutoff or no match by these sentinels, because the caller's cause may itself wrap them: ended
// original caller first, then the cutoff, then a timely no match, and a match is used only while the original caller
// is still live. A refusal returns no message. No reader outlives the call, and an in-flight read is not
// interrupted.
func (f Files) StartupFailureWithin(ctx context.Context, deadline time.Time, pid int, generation string) (string, error) {
	now := clock(f.Now)
	if err := startupFailureGate(ctx, now(), deadline); err != nil {
		return "", err
	}
	message, err := f.boundedStartupFailure(pid, generation)
	// Nothing read is handed back before this second check, which follows every outcome of the read, the file closed
	// and the bytes decoded.
	if err := startupFailureGate(ctx, now(), deadline); err != nil {
		return "", err
	}
	if err != nil {
		return "", err
	}
	return message, nil
}

// startupFailureGate checks the caller's context after a clock reading taken by its caller, then the reading against
// the deadline: an ended caller wins with its error and its cause, and a reading at or after the deadline is a cutoff.
func startupFailureGate(ctx context.Context, reading, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("startup-failure lookup: the caller ended: %w: %w", err, context.Cause(ctx))
	}
	if !reading.Before(deadline) {
		return fmt.Errorf("%w: %w", ErrStartupFailureCutoff, context.DeadlineExceeded)
	}
	return nil
}

// boundedStartupFailure is the one synchronous read of StartupFailureWithin. It reads at most startupFailureReadLimit+1
// bytes of a regular file opened without following a link, closes it before returning, and decodes only a record of
// at most startupFailureReadLimit bytes. A failure of any kind is ErrNoStartupFailure; the I/O error is kept as text
// only, so that it is not taken for evidence that the file or the process is absent.
func (f Files) boundedStartupFailure(pid int, generation string) (string, error) {
	if generation == "" {
		return "", fmt.Errorf("%w: an empty generation matches no record", ErrNoStartupFailure)
	}
	if !validStateDir(f.StateDir) {
		return "", fmt.Errorf("%w: the state directory %q is not an absolute clean path", ErrNoStartupFailure, f.StateDir)
	}
	data, err := readBounded(f.StateDir, failureFile, startupFailureReadLimit+1)
	if err != nil {
		return "", fmt.Errorf("%w: %s", ErrNoStartupFailure, err.Error())
	}
	if len(data) > startupFailureReadLimit {
		return "", fmt.Errorf("%w: the record is larger than %d bytes", ErrNoStartupFailure, startupFailureReadLimit)
	}
	var v failure
	if !decodeRecord(data, &v) {
		return "", fmt.Errorf("%w: the record is malformed", ErrNoStartupFailure)
	}
	if v.PID == nil || *v.PID != pid || v.Message == nil || v.Generation != generation {
		return "", fmt.Errorf("%w: the record names another process or generation, or has no message", ErrNoStartupFailure)
	}
	return *v.Message, nil
}

// readBounded reads at most limit bytes of the regular file name in the directory at dirPath, opened through the held
// directory without following a link, and closes the file and the directory before it returns.
func readBounded(dirPath, name string, limit int64) ([]byte, error) {
	dir, err := atomicfile.OpenDir(dirPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	file, err := dir.OpenRegular(name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	return io.ReadAll(io.LimitReader(file, limit))
}

// truthyChild applies the JavaScript test before JSON.stringify converts infinities to null.
func truthyChild(value any) bool {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Invalid:
		return false
	case reflect.Float32, reflect.Float64:
		return v.Float() != 0 && !math.IsNaN(v.Float())
	case reflect.Bool, reflect.String, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr, reflect.Pointer:
		return !v.IsZero()
	default:
		return true
	}
}

func (f Files) record(event string, fields map[string]any) ([]byte, error) {
	// A present null is significant for some fields; a missing key is never emitted.
	field := func(name string) *any {
		if v, ok := fields[name]; ok {
			return &v
		}
		return nil
	}
	var child any
	if v := fields["child"]; truthyChild(v) {
		child = v
	}
	return compactRecord(struct {
		At        string `json:"at"`
		Event     string `json:"event"`
		Component *any   `json:"component,omitzero"`
		PID       *any   `json:"pid,omitzero"`
		StartedAt any    `json:"startedAt,omitzero"`
		Outcome   any    `json:"outcome,omitzero"`
		ErrorType any    `json:"errorType,omitzero"`
		Signal    *any   `json:"signal,omitzero"`
		ExitCode  *any   `json:"exitCode,omitzero"`
		Child     any    `json:"child,omitzero"`
	}{f.timestamp(), event, field("component"), field("pid"), fields["startedAt"], fields["outcome"], fields["errorType"], field("signal"), field("exitCode"), child})
}

// journalLines returns the nonempty lines of data, a carriage return before a line feed removed with it.
func journalLines(data []byte) [][]byte {
	lines := bytes.Split(bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n")), []byte("\n"))
	return slices.DeleteFunc(lines, func(line []byte) bool { return len(line) == 0 })
}

// rewriteJournal rewrites the journal in place with the newest journalBound-1 of lines, or all of them when there
// are fewer, each followed by a line feed. No line is dropped to make the result smaller.
func rewriteJournal(dir *atomicfile.Dir, lines [][]byte) error {
	lines = lines[max(0, len(lines)-(journalBound-1)):]
	if len(lines) == 0 {
		return dir.RewriteFile(journal, nil)
	}
	return dir.RewriteFile(journal, append(bytes.Join(lines, []byte("\n")), '\n'))
}

// trimJournal rewrites a journal that was read whole when it holds journalBound or more nonempty lines, and leaves
// it untouched otherwise, even where a rewrite would write the same bytes.
func trimJournal(dir *atomicfile.Dir, data []byte) error {
	lines := journalLines(data)
	if len(lines) < journalBound {
		return nil
	}
	return rewriteJournal(dir, lines)
}

// Record appends an allowlisted lifecycle event on a best-effort basis.
// Trimming rewrites the existing regular file in place. If the journal disappears
// or becomes a symlink before the rewrite, Record neither recreates it nor follows
// the link, and skips this event. An interrupted trim can leave an empty or partial
// journal. The 200-line bound applies only to sequential writers: trimming and
// appending are not serialized. No ownership decision depends on the journal.
//
// Record reads only the last 1 MiB of the journal and never the bytes before it.
// A journal longer than that is always rewritten in place from those bytes before
// the append, its first line dropped because the cut may have split it, keeping its
// newest 199 lines or all of them when fewer remain; it may then exceed 1 MiB by
// the appended record.
func (f Files) Record(event string, fields map[string]any) {
	if !validStateDir(f.StateDir) {
		return
	}
	logs := filepath.Join(f.StateDir, "logs")
	dir, err := atomicfile.OpenDirCreate(logs, 0o777)
	if err != nil {
		return
	}
	defer func() { _ = dir.Close() }()
	// A journal that cannot be read, a missing one included, is left to the append, which creates a missing journal
	// and refuses a link or a special file at its name.
	if tail, cut, err := dir.ReadFileTail(journal, journalReadLimit); err == nil {
		if cut {
			// A cut journal is rewritten from its tail whatever its line count, so that its bytes before the tail go.
			err = rewriteJournal(dir, journalLines(tail))
		} else {
			err = trimJournal(dir, tail)
		}
		if err != nil {
			return
		}
	}
	data, err := f.record(event, fields)
	if err != nil {
		return
	}
	data = append(data, '\n')
	if f.AppendFile != nil {
		_ = f.AppendFile(filepath.Join(logs, journal), data, 0o666)
		return
	}
	_ = dir.AppendFile(journal, data, 0o666)
}

// Records returns parseable lifecycle records in file order. It reads only the last
// 1 MiB of the journal; of a longer journal, the first line of those bytes is
// dropped because the cut may have split it.
func (f Files) Records() []jsontext.Value {
	if !validStateDir(f.StateDir) {
		return nil
	}
	dir, err := atomicfile.OpenDir(filepath.Join(f.StateDir, "logs"))
	if err != nil {
		return nil
	}
	defer func() { _ = dir.Close() }()
	data, _, err := dir.ReadFileTail(journal, journalReadLimit)
	if err != nil {
		return nil
	}
	var records []jsontext.Value
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		v := jsontext.Value(bytes.TrimSuffix(line, []byte("\r")))
		if v.IsValid(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)) {
			records = append(records, v)
		}
	}
	return records
}
