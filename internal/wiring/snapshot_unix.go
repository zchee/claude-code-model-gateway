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

package wiring

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/atomicfile"
)

const maxSnapshotBytes = 16 << 20

var errSnapshotTooLarge = errors.New("file exceeds snapshot size limit")

// readRegularFile opens path without blocking on non-regular files, verifies on the
// opened descriptor that the target is a regular file, and reads it within the size bound.
// Symlinks to regular files are followed; FIFOs, devices, directories and sockets are refused.
func readRegularFile(path string) ([]byte, fs.FileInfo, error) {
	return readRegularFileLimit(path, maxSnapshotBytes)
}

// readRegularFileContext is readRegularFile checking ctx before the open, the descriptor stat and each read, and
// after each of them returns; it returns ctx's error once ctx has ended. A file it opened is closed whether or not ctx has ended.
func readRegularFileContext(ctx context.Context, path string) ([]byte, fs.FileInfo, error) {
	return readRegularFileLimitContext(ctx, path, maxSnapshotBytes)
}

func readRegularFileLimit(path string, limit int64) ([]byte, fs.FileInfo, error) {
	return readRegularFileLimitContext(context.Background(), path, limit)
}

func readRegularFileLimitContext(ctx context.Context, path string, limit int64) ([]byte, fs.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, checked(ctx, err)
	}
	defer func() { _ = f.Close() }()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	info, err := f.Stat()
	if err := checked(ctx, err); err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, &atomicfile.NonRegularError{Path: path}
	}
	if info.Size() > limit {
		return nil, nil, fmt.Errorf("%s: %w (%d bytes)", path, errSnapshotTooLarge, limit)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	data, err := io.ReadAll(io.LimitReader(contextReader{ctx: ctx, r: f}, limit+1))
	if err := checked(ctx, err); err != nil {
		return nil, nil, err
	}
	if int64(len(data)) > limit {
		return nil, nil, fmt.Errorf("%s: %w (%d bytes)", path, errSnapshotTooLarge, limit)
	}
	return data, info, nil
}

// statRegularFile opens path without blocking on non-regular files, verifies on the opened
// descriptor that the target is a regular file, and returns its FileInfo without reading the
// file contents. Symlinks to regular files are followed; FIFOs, devices, directories and sockets
// are refused.
func statRegularFile(path string) (fs.FileInfo, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, &atomicfile.NonRegularError{Path: path}
	}
	return info, nil
}
