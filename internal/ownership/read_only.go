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
	"context"
	"errors"

	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// ReadOnlyLooks is the most looks at a record's authoritative entry that one ReadAuthoritativeReadOnly makes: its first
// read and every re-check together. It bounds the re-check rounds, independently of time and of how often the entry
// changes; a read whose every round within it was invalidated fails closed. ResolveReadOnly reads the record at most
// once per inspection and inspects at most twice, so it makes at most twice as many looks.
const ReadOnlyLooks = 6

// errReadOnlyNotBuilt is what the read-only owner reads return until they are built.
var errReadOnlyNotBuilt = errors.New("ownership: the read-only owner read is not implemented")

// ResolveReadOnly is Resolve that writes nothing. It classifies the holder of port against the record name of this
// state root with Resolve's rules: one deadline fixed when it starts and covering both inspections, one retry of an
// inconclusive first inspection while budget is left, evidence that arrives at or after the deadline classifying
// nothing, and Resolve's classes, refusal texts and causes. It never signals. A request it cannot answer (an invalid
// state root or record name, port zero) is an error before any observation. A ctx that has already ended gets no
// observation at all: a cancelled context's error is returned beside an Unknown owner, and a deadline that has already
// passed ends as a timeout refusal (an Unknown owner whose cause is "timeout", with no error), as for Resolve.
//
// It differs from Resolve only in how it reads the record, which it reads as ReadAuthoritativeReadOnly does, without
// the store's exclusion. It never creates the record lock file or the state root, never waits for or takes the record
// lock, never looks up, writes, repairs or removes the decimal mirror, never writes or removes the record, and creates
// no temporary file, also when it returns an error.
//
// On the same evidence it returns the Owner that Resolve returns. The Owner's Record is exactly the record the holder
// was judged against: never a value taken from the decimal mirror, and never a record read after the verdict, even one
// naming the same process. A record that cannot be read, or whose every re-check round was invalidated, establishes
// nothing: the holder is Unknown with a zero Record, unless its command line independently identifies it as a Node
// gateway (LegacyNode or Foreign), as for an unreadable record under Resolve.
//
// The Owner grants no authority. Stop and StopExact still take the store's exclusion, read the stored record and
// sample the process themselves; a record returned here is only ever their expected record.
func (a Authority) ResolveReadOnly(ctx context.Context, name string, port uint16) (Owner, error) {
	return Owner{}, errReadOnlyNotBuilt
}

// ReadAuthoritativeReadOnly is ReadAuthoritativeContext without the store's exclusion, and it writes nothing: it never
// creates the record lock file or the state root, never waits for or takes the record lock, never looks up, writes or
// removes the decimal mirror, never writes or removes the record, and creates no temporary file, also when it returns
// an error. It refuses an invalid name (fs.ErrInvalid) or state root (procinfo.ErrStateRoot) before any look; with a
// valid request and a ctx that has already ended, cancelled or past its deadline, it returns an error matching ctx's
// error before any look. Otherwise it opens the existing state root once and reads <name>.pid.json through it,
// refusing an entry that is not a regular file and validating the record against the root; for the same entry its
// errors match those of ReadAuthoritativeContext (fs.ErrNotExist for a missing state root or entry,
// procinfo.ErrRecordEntry for an entry that is not a regular file, the decoder's error for bytes that are not a
// record, fs.ErrInvalid for a record that names another root or lacks a required field). When no validated record was
// obtained, the record returned is the zero record.
//
// Without the exclusion a publication can replace the entry while it is read, so every read is re-checked: a record
// is returned only when a later look shows the entry unchanged, which means that its bytes are equal. The identity of
// the directory entry is not part of the comparison, so a re-publication of the same bytes is no change. A change seen
// by a re-check starts another round, within ReadOnlyLooks looks in all; when every round was invalidated, the result
// is an error and the zero record, never a record, old or new. It never returns one record's content under another's
// check.
//
// A look is each real observation of the entry: a read of its bytes, and also a metadata-only re-check such as an lstat
// or an fstat. Each look is reported to the store's fault hook as a lookup of the entry before it is made, as every
// Store operation reports its lookups. A metadata-only re-check counts as a look but is no proof that the bytes are
// equal.
func (s Store) ReadAuthoritativeReadOnly(ctx context.Context, name string) (procinfo.Record, error) {
	return procinfo.Record{}, errReadOnlyNotBuilt
}
