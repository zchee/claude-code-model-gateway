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

package ownership

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// ReadOnlyLooks is the most looks at a record's authoritative entry that one ReadAuthoritativeReadOnly makes: its first
// read and every re-check together. It bounds the re-check rounds, independently of time and of how often the entry
// changes; a read whose every round within it was invalidated fails closed. ResolveReadOnly reads the record at most
// once per inspection and inspects at most twice, so it makes at most twice as many looks.
const ReadOnlyLooks = 6

// errUnsettled means that every re-check of a read without the store's exclusion saw the entry changed, so no record
// was established.
var errUnsettled = errors.New("the record entry changed at every re-check")

// ResolveReadOnly is Resolve that writes nothing. It classifies the holder of port against the record name of this
// state root with Resolve's rules: one deadline fixed on entry and covering both inspections, one retry of an
// inconclusive first inspection while budget is left, evidence that arrives at or after the deadline classifying
// nothing, and Resolve's classes, refusal texts and causes. It never signals the holder it observes; on Darwin the
// native probe may end a helper command it started itself. A request it cannot answer (an invalid state root or record
// name, a NUL byte in either included, or port zero) is an error before any observation. A ctx that has already ended
// gets no observation at all: a cancelled context's error is returned beside an Unknown owner, and a deadline that has
// already passed ends as a timeout refusal (an Unknown owner whose cause is "timeout", with no error), as for Resolve.
//
// It reads the record as ReadAuthoritativeReadOnly does, without the store's exclusion. It never creates the record
// lock file or the state root, never waits for or takes the record lock, never looks up, writes, repairs or removes the
// decimal mirror, never writes or removes the record, and creates no temporary file, also when it returns an error.
//
// On the same evidence it returns the Owner that Resolve returns. The Owner's Record is exactly the record the holder
// was judged against: never a value taken from the decimal mirror, and never a record read after the verdict, even one
// naming the same process. It is a snapshot of the state root that the classifying read opened, as of that read's last
// matching look; nothing is promised about its freshness when the call returns. A record that cannot be read, or whose
// every re-check round was invalidated, establishes nothing: the holder is Unknown with a zero Record, unless its
// command line independently identifies it as a Node gateway (LegacyNode or Foreign), as for an unreadable record under
// Resolve.
//
// The Owner grants no authority. Stop and StopExact still take the store's exclusion, read the stored record and
// sample the process themselves; a record returned here is only ever their expected record.
func (a Authority) ResolveReadOnly(ctx context.Context, name string, port uint16) (Owner, error) {
	return a.resolve(ctx, name, port, true)
}

// Observation is a read-only classification of a port's holder together with whether it rests on affirmative evidence
// of the current holder.
type Observation struct {
	// Owner is exactly the Owner ResolveReadOnly returns on the same evidence.
	Owner Owner
	// Affirmative is set when the final inspection itself read the holder's process, its command line included, before
	// the deadline, and Owner is that inspection's classification of it. It is false for a refusal whose holder was not
	// affirmatively read by the final inspection, a holder kept from an earlier inspection, a failed or hidden identity,
	// a vanished process, a timeout, a cancelled caller, a vacant port and a port whose holder could not be resolved. It
	// is evidence for a diagnostic only and grants no authority.
	Affirmative bool
}

// ObserveReadOnly is ResolveReadOnly that also reports whether the Owner rests on affirmative evidence of the current
// holder. It makes exactly the observations ResolveReadOnly makes, within the same budget and with the same retry,
// writes nothing, and returns the same Owner and error.
func (a Authority) ObserveReadOnly(ctx context.Context, name string, port uint16) (Observation, error) {
	owner, affirmative, err := a.observe(ctx, name, port, true)
	return Observation{Owner: owner, Affirmative: affirmative}, err
}

// ReadAuthoritativeReadOnly is ReadAuthoritativeContext without the store's exclusion, and it writes nothing: it never
// creates the record lock file or the state root, never waits for or takes the record lock, never looks up, writes or
// removes the decimal mirror, never writes or removes the record, and creates no temporary file, also when it returns
// an error. It refuses an invalid name (fs.ErrInvalid) or state root (procinfo.ErrStateRoot), a NUL byte in either
// included, before any look; with a valid request and a ctx that has already ended, cancelled or past its deadline, it
// returns an error matching ctx's error before any look. Otherwise it opens the existing state root once and reads
// <name>.pid.json through it, refusing an entry that is not a regular file and validating the record against the root;
// for the same entry its errors match those of ReadAuthoritativeContext (fs.ErrNotExist for a missing state root or
// entry, procinfo.ErrRecordEntry for an entry that is not a regular file, the decoder's error for bytes that are not a
// record, and the validator's error for a record that names another root or lacks a required field:
// procinfo.ErrStartedAt when its start time is missing or malformed, fs.ErrInvalid otherwise). When no validated record
// was obtained, the record returned is the zero record.
//
// Without the exclusion a publication can replace the entry while it is read, so every read is re-checked: a record is
// returned only when a later look shows the entry unchanged, which means that its bytes are equal. The identity of the
// directory entry is not part of the comparison, so a re-publication of the same bytes is no change. A change seen by a
// re-check starts another round, within ReadOnlyLooks looks in all; when every round was invalidated, the result is an
// error and the zero record, never a record, old or new. It never returns one record's content under another's check. A
// record returned is a snapshot of the state root opened on entry, as of the last look that matched: two equal looks do
// not show that nothing was published between them, and nothing is promised about its freshness when the call returns.
//
// A look is each real observation of the entry: a read of its bytes, and also a metadata-only re-check such as an lstat
// or an fstat. Each look is reported to the store's fault hook as a lookup of the entry before it is made, as every
// Store operation reports its lookups. A metadata-only re-check counts as a look but is no proof that the bytes are
// equal.
func (s Store) ReadAuthoritativeReadOnly(ctx context.Context, name string) (procinfo.Record, error) {
	if err := s.validateReadOnly(name); err != nil {
		return procinfo.Record{}, err
	}
	// An ended context wins before the state root is opened, so that a missing root does not hide it.
	if err := ctx.Err(); err != nil {
		return procinfo.Record{}, err
	}
	return s.settledEntry(name)
}

// validateReadOnly is validate for the reads made without the store's exclusion, which also refuse a NUL byte: in the
// state root as validate refuses a relative root, and in the name as it refuses an empty name. The lexical checks
// accept a NUL, and the system would refuse it only as EINVAL, at the open of the root or after a look at the entry.
// The root is judged before the name, as validate judges them. The ordinary operations keep validate alone.
func (s Store) validateReadOnly(name string) error {
	if strings.Contains(s.Root, "\x00") {
		return procinfo.ErrStateRoot
	}
	if err := s.validate(name); err != nil {
		return err
	}
	if strings.Contains(name, "\x00") {
		return fs.ErrInvalid
	}
	return nil
}

// settledEntry opens the state root once and reads the authoritative record name through it without the store's
// exclusion. Every look is reported to the fault hook and reads the entry's bytes; the bytes of the last look are
// decoded and validated only when they equal the bytes of the look before it. A look that fails ends the read with that
// look's error. After ReadOnlyLooks looks without two equal ones in a row, no record is established. The directory is
// closed by a deferred call, so a look that unwinds still closes it; the close's error is joined to the result, beside
// a record that was established, as ReadAuthoritativeContext returns it.
func (s Store) settledEntry(name string) (r procinfo.Record, err error) {
	dir, err := atomicfile.OpenDir(s.Root)
	if err != nil {
		return procinfo.Record{}, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	file := name + ".pid.json"
	seen, err := s.lookup(dir, file)
	if err != nil {
		return procinfo.Record{}, err
	}
	var data []byte
	for range ReadOnlyLooks - 1 {
		if data, err = s.lookup(dir, file); err != nil {
			return procinfo.Record{}, err
		}
		if bytes.Equal(data, seen) {
			return s.decode(data)
		}
		seen = data
	}
	return procinfo.Record{}, fmt.Errorf("%w: %d looks at %s", errUnsettled, ReadOnlyLooks, file)
}
