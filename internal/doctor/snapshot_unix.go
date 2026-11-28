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

package doctor

import (
	"os"

	"golang.org/x/sys/unix"
)

// snapshotOpenFlags opens an input for reading only. O_NONBLOCK makes the open of a FIFO return at once instead of
// waiting for a writer, and O_NOCTTY keeps a terminal device from becoming the controlling terminal; either is then
// refused by the regular-file check on the opened descriptor before any byte is read.
const snapshotOpenFlags = os.O_RDONLY | unix.O_NONBLOCK | unix.O_NOCTTY
