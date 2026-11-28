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

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
)

// ReadAuthoritativeContext reads and validates the named authoritative JSON record under the store lock. The lock
// wait ends with ctx. It does not modify the record or read or write its decimal mirror, so an unreadable mirror
// does not cause an error.
//
// It refuses an invalid name or root before any file is opened, as Read does. With a valid name and root and a ctx that
// has already ended, it returns an error matching ctx's error before it opens the state root or looks up an entry.
// Otherwise it opens the state root once and, through that one directory, waits for the same cross-process record lock
// as ReadContext until ctx ends; like ReadContext, it gives the lock up and returns ctx's error when ctx ended just as
// the lock was taken. After that ctx is not consulted: it does not interrupt the lookup, the decode or the validation.
// Under the lock it reads only <name>.pid.json, refusing an entry that is not a regular file and validating the record
// against the store's root, as Read does; it never looks up, opens, writes or unlinks <name>.pid, never writes or
// removes the authoritative record, and never returns an error matching procinfo.ErrMirrorRepair. When no validated
// record was obtained, the record returned is the zero record. When one was, it is returned exactly as stored, also
// beside an error of the lock's release or of the directory's close, which is joined to the result as ReadContext joins
// it.
func (s Store) ReadAuthoritativeContext(ctx context.Context, name string) (procinfo.Record, error) {
	if err := s.validate(name); err != nil {
		return procinfo.Record{}, err
	}
	var r procinfo.Record
	err := s.locked(ctx, true, func(dir *atomicfile.Dir) error {
		// readEntry looks up the authoritative entry alone; unlike read, nothing follows it, so the mirror is neither
		// looked up nor repaired.
		var err error
		if r, err = s.readEntry(dir, name); err != nil {
			r = procinfo.Record{}
			return err
		}
		return nil
	})
	return r, err
}
