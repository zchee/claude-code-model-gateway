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

package atomicfile

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
)

// ReadFileTail reads the end of the regular file named by one component and takes at most limit bytes of it into
// memory. It refuses what [Dir.ReadFile] refuses, in the same way: it does not follow a symbolic link and does not
// open a special file for a blocking read, and either yields a *NonRegularError; a missing name gives an error
// matching fs.ErrNotExist.
//
// A file of at most limit bytes is returned whole, and cut is false. For a longer file only its last limit bytes are
// read, the bytes before them are never read, and cut is true. The first line of those limit bytes, which the cut
// may have split, is then discarded through and including its first line feed, so the result begins just after that
// line feed; when those limit bytes hold no line feed, the result is empty. The file's size is taken when it is
// opened, and no more than limit bytes are read even if the file grows meanwhile. limit must be positive.
func (d *Dir) ReadFileTail(name string, limit int64) (data []byte, cut bool, err error) {
	if d.root.handle == nil {
		return nil, false, fs.ErrClosed
	}
	if limit <= 0 {
		return nil, false, &os.PathError{Op: "read tail", Path: d.root.path(name), Err: fs.ErrInvalid}
	}
	// The same lookup, refusals and descriptor check as ReadFile.
	f, err := d.openRegular(name, nil)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = f.Close() }()
	// The size comes from the opened descriptor, so it describes the file that is read and not whatever the name
	// denotes by now.
	info, err := f.Stat()
	if err != nil {
		return nil, false, err
	}
	size := info.Size()
	start := max(0, size-limit)
	// One buffer of the tail's length, at most limit bytes, and one positioned read into it that begins exactly at
	// start: nothing before start is read, and growth after the stat is never read because the buffer is full by then.
	buf := make([]byte, size-start)
	n, err := f.ReadAt(buf, start)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, false, err
	}
	// A short read means the file shrank after the stat; what was read is the whole result.
	data = buf[:n]
	if start == 0 {
		return data, false, nil
	}
	// The cut may have split the first line, so it is discarded through its line feed even when the cut happened to
	// fall at a line start: the byte before start is never looked at to tell.
	_, rest, found := bytes.Cut(data, []byte{'\n'})
	if !found {
		return nil, true, nil
	}
	return rest, true, nil
}
