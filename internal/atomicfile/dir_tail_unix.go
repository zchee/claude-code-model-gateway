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
	panic("not implemented")
}
