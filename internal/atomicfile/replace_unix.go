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

//go:build unix

package atomicfile

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// stagedFile is a staged file named name in root, published as target in dest, or in root when
// dest is nil.
type stagedFile struct {
	root         *directory
	name, target string
	dest         *directory
}

func (s stagedFile) Name() string { return s.root.path(s.name) }
func (s stagedFile) CloseAtomicallyReplace() error {
	if s.dest != nil {
		return s.root.renameInto(s.name, s.dest, s.target)
	}
	return s.root.Rename(s.name, s.target)
}
func (s stagedFile) remove() error { return s.root.removeIfPresent(s.name) }

func createSibling(root *directory, base string, mode fs.FileMode) (*os.File, string, error) {
	for {
		var random [6]byte
		_, _ = rand.Read(random[:])
		name := base + "." + strconv.Itoa(os.Getpid()) + "." + hex.EncodeToString(random[:]) + ".tmp"
		f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
		if !errors.Is(err, fs.ErrExist) {
			return f, name, err
		}
	}
}

func generatedName(name, base string) bool {
	rest, ok := strings.CutPrefix(name, base+".")
	if !ok {
		return false
	}
	rest, ok = strings.CutSuffix(rest, ".tmp")
	if !ok {
		return false
	}
	pid, nonce, ok := strings.Cut(rest, ".")
	if !ok || len(pid) == 0 || pid[0] == '0' || len(nonce) != 12 {
		return false
	}
	for _, c := range pid {
		if c < '0' || c > '9' {
			return false
		}
	}
	for _, c := range nonce {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return false
		}
	}
	return true
}

func sweep(root *directory, base, staged string, now time.Time) {
	names, _ := root.entryNames()
	for _, name := range names {
		if name == staged || !generatedName(name, base) {
			continue
		}
		info, err := root.Lstat(name)
		if err == nil && info.Mode&unix.S_IFMT == unix.S_IFREG && now.Sub(time.Unix(info.Mtim.Unix())) >= time.Hour {
			_ = root.Remove(name)
		}
	}
}

// creationMode observes the directory's actual creation policy without changing
// the process-wide umask or exposing data in an initially permissive file.
func (w writer) creationMode(root *directory, base string, mode fs.FileMode, stage fs.FileInfo) (fs.FileMode, error) {
	if mode.Perm()&^0o600 == 0 {
		return stage.Mode().Perm() & mode.Perm(), nil
	}
	if w.guard != nil {
		if err := w.guard(); err != nil {
			return 0, err
		}
	}
	probe, name, err := createSibling(root, base, mode.Perm())
	w.noteStaged(root.path(name), StageModeProbe)
	if err != nil {
		return 0, err
	}
	info, statErr := probe.Stat()
	var cleanupErr error
	if w.guard == nil {
		cleanupErr = root.removeIfPresent(name)
	} else if named, err := root.lstatRetry(name); statErr == nil && err == nil && sameLeaf(named, info) {
		cleanupErr = root.removeIfPresent(name)
	}
	if cleanupErr != nil {
		cleanupErr = &StageCleanupError{Staged: root.path(name), Err: cleanupErr}
	}
	if err := errors.Join(cleanupErr, probe.Close(), statErr); err != nil {
		return 0, err
	}
	return info.Mode().Perm(), nil
}

type ownership struct{ uid, gid uint32 }

func ownerOf(info fs.FileInfo) ownership {
	stat := info.Sys().(*syscall.Stat_t)
	return ownership{stat.Uid, stat.Gid}
}

func preserveOwner(f *os.File, path string, from, to ownership) error {
	if to.uid != uint32(os.Geteuid()) || from.uid != to.uid {
		return &OwnershipError{path, fmt.Errorf("file belongs to uid %d", to.uid)}
	}
	if from.gid != to.gid {
		if err := f.Chown(-1, int(to.gid)); err != nil {
			return &OwnershipError{path, err}
		}
	}
	return nil
}

func verifyMetadata(f *os.File, path string, mode fs.FileMode, owner ownership) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	got := ownerOf(info)
	if info.Mode() != mode || got != owner {
		return &OwnershipError{path, fmt.Errorf("staged mode %v uid:gid %d:%d, want %v %d:%d", info.Mode(), got.uid, got.gid, mode, owner.uid, owner.gid)}
	}
	return nil
}

func (w writer) replace(root *directory, base string, data []byte, mode fs.FileMode, oldOwner *ownership, retainMode bool, check func(preparedFile) error) (err error) {
	if w.guard != nil {
		if err := w.guard(); err != nil {
			return err
		}
	}
	staging := root
	var dest *directory
	if w.stage != nil {
		staging, dest = w.stage, root
	}
	file, name, err := createSibling(staging, base, 0o600)
	w.noteStaged(staging.path(name), StageContent)
	if err != nil {
		return err
	}
	stage := stagedFile{root: staging, name: name, target: base, dest: dest}
	info, err := file.Stat()
	if w.guard != nil {
		defer func() { err = errors.Join(err, file.Close()) }()
	}
	owned := func() bool {
		if info == nil {
			return false
		}
		named, err := staging.lstatRetry(name)
		return err == nil && named.Mode&unix.S_IFMT == unix.S_IFREG && sameLeaf(named, info)
	}
	published := false
	defer func() {
		if !published && (w.guard == nil || owned()) {
			if cleanupErr := w.remove(stage); cleanupErr != nil {
				err = errors.Join(err, &StageCleanupError{Staged: stage.Name(), Err: cleanupErr})
			}
		}
	}()
	if err == nil && oldOwner != nil {
		err = preserveOwner(file, root.path(base), ownerOf(info), *oldOwner)
	}
	if err == nil && !retainMode {
		mode, err = w.creationMode(staging, base, mode, info)
	}
	if err == nil {
		_, err = file.Write(data)
	}
	if err == nil {
		err = file.Chmod(mode)
	}
	if err == nil {
		want := ownerOf(info)
		if oldOwner != nil {
			want = *oldOwner
		}
		err = verifyMetadata(file, root.path(base), mode, want)
	}
	if err == nil && !w.skipSync {
		err = file.Sync()
	}
	if w.guard == nil {
		err = errors.Join(err, file.Close())
	}
	if err != nil {
		return err
	}
	delays := [...]time.Duration{20 * time.Millisecond, 60 * time.Millisecond, 140 * time.Millisecond, 300 * time.Millisecond}
	for attempt := 0; ; attempt++ {
		if check != nil {
			if err := check(stage); err != nil {
				return err
			}
		}
		if w.beforeCommit != nil {
			if err := w.beforeCommit(); err != nil {
				return err
			}
		}
		if w.guard != nil {
			if err := w.guard(); err != nil {
				return err
			}
			if !owned() {
				return &os.PathError{Op: "verify staged file", Path: stage.Name(), Err: fs.ErrInvalid}
			}
		}
		// A competing editor can still write between this final read and the rename.
		err = w.commit(stage, root.path(base))
		if err == nil {
			published = true
			if w.guard != nil {
				if err := w.guard(); err != nil {
					return err
				}
			}
			// A private staging directory is swept instead of the destination's, so the sweep
			// adds no event in the directory a reader watches.
			sweep(staging, base, name, w.now())
			return nil
		}
		retry := errors.Is(err, unix.EBUSY) || errors.Is(err, unix.EACCES) || errors.Is(err, unix.EPERM)
		if !retry || attempt == len(delays) {
			return err
		}
		time.Sleep(delays[attempt])
	}
}

func (w writer) writeFile(path string, data []byte, mode fs.FileMode) error {
	root, base, err := openWriteParent(path)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return w.writeFileAt(root, base, data, mode)
}

func (w writer) writeFileAt(root *directory, base string, data []byte, mode fs.FileMode) error {
	info, err := root.Lstat(base)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	var owner *ownership
	if info != nil {
		owner = &ownership{info.Uid, info.Gid}
	}
	if w.privateStaging {
		staging, err := root.openStaging()
		if err != nil {
			return err
		}
		defer func() { _ = staging.Close() }()
		w.stage = staging
	}
	return w.replace(root, base, data, mode, owner, false, nil)
}

type settingsConflict struct{ path string }

func (e *settingsConflict) Error() string { return e.path + ": settings changed before replacement" }

type snapshot struct {
	info fs.FileInfo
	data []byte
}

func sameLeaf(st *unix.Stat_t, info fs.FileInfo) bool {
	native := info.Sys().(*syscall.Stat_t)
	return st.Dev == native.Dev && st.Ino == native.Ino
}

const maxSettingsBytes = 16 << 20

var errSettingsTooLarge = errors.New("settings file exceeds size limit")

func readSettings(root *directory, base string, conflict error, duringRead func()) (snapshot, error) {
	return readSettingsLimit(root, base, base, 0, conflict, duringRead)
}

func readSettingsLimit(root *directory, base, path string, maxBytes int64, conflict error, duringRead func()) (snapshot, error) {
	info, err := root.Lstat(base)
	if duringRead != nil {
		duringRead()
	}
	if errors.Is(err, fs.ErrNotExist) {
		return snapshot{data: []byte("{}")}, nil
	}
	if err != nil {
		return snapshot{}, err
	}
	if info.Mode&unix.S_IFMT != unix.S_IFREG {
		return snapshot{}, fmt.Errorf("%s is not a regular file", base)
	}
	file, err := root.OpenFile(base, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return snapshot{}, conflict
	}
	if err != nil {
		return snapshot{}, err
	}
	defer func() { _ = file.Close() }()
	opened, err := file.Stat()
	if err != nil {
		return snapshot{}, err
	}
	if !opened.Mode().IsRegular() {
		return snapshot{}, fmt.Errorf("%s is not a regular file", base)
	}
	if !sameLeaf(info, opened) {
		return snapshot{}, conflict
	}
	if maxBytes > 0 && opened.Size() > maxBytes {
		return snapshot{}, fmt.Errorf("%s: %w (%d bytes)", path, errSettingsTooLarge, maxBytes)
	}
	var reader io.Reader = file
	if maxBytes > 0 {
		reader = io.LimitReader(file, maxBytes+1)
	}
	data, err := io.ReadAll(reader)
	if err == nil && maxBytes > 0 && int64(len(data)) > maxBytes {
		return snapshot{}, fmt.Errorf("%s: %w (%d bytes)", path, errSettingsTooLarge, maxBytes)
	}
	return snapshot{opened, data}, err
}

func (w writer) replaceSettings(path string, edit func([]byte) ([]byte, error), afterStage func(preparedFile, string)) error {
	return w.replaceSettingsLoop(path, 0, func(data []byte, _ fs.FileInfo) ([]byte, error) { return edit(data) }, afterStage)
}

func (w writer) replaceSettingsInfo(path string, edit func([]byte, fs.FileInfo) ([]byte, error), afterStage func(preparedFile, string)) error {
	return w.replaceSettingsLoop(path, maxSettingsBytes, edit, afterStage)
}

// ReplaceSettingsAt runs a settings replacement through a held logical parent.
// A supported final link is resolved from that parent and the target parent is
// retained from the initial read through the replacement.
func ReplaceSettingsAt(parent *Dir, path string, edit func([]byte, fs.FileInfo) ([]byte, error), guard func() error, veto func(fs.FileInfo, string, fs.FileInfo) error) error {
	w := newWriter(Guarded(guard))
	w.settingsVeto = veto
	return w.replaceSettingsAnchored(path, maxSettingsBytes, edit, nil, parent, guard)
}

func (w writer) replaceSettingsLoop(path string, maxBytes int64, edit func([]byte, fs.FileInfo) ([]byte, error), afterStage func(preparedFile, string)) error {
	return w.replaceSettingsAnchored(path, maxBytes, edit, afterStage, nil, nil)
}

func (w writer) replaceSettingsAnchored(path string, maxBytes int64, edit func([]byte, fs.FileInfo) ([]byte, error), afterStage func(preparedFile, string), scoped *Dir, guard func() error, bindings ...*settingsBinding) error {
	if guard != nil {
		if err := guard(); err != nil {
			return err
		}
	}
	open := openSettingsParent
	if scoped != nil {
		open = func(path string, create bool) (*directory, string, error) {
			return openSettingsParentAt(path, create, scoped)
		}
	}
	var root *directory
	var base string
	var err error
	if len(bindings) != 0 {
		b := bindings[0]
		var dup *Dir
		dup, err = DupDir(b.target.root.handle)
		if err == nil {
			root, base = &dup.root, b.base
		}
	} else {
		root, base, err = open(path, true)
	}
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	parent, err := root.handle.Stat()
	if err != nil {
		return err
	}
	target := root.path(base)
	conflict := &settingsConflict{path}
	for range 3 {
		if guard != nil {
			if err := guard(); err != nil {
				return err
			}
		}
		before, err := readSettingsLimit(root, base, path, maxBytes, conflict, nil)
		if errors.Is(err, conflict) {
			continue
		}
		if err != nil {
			return err
		}
		if before.info != nil && ownerOf(before.info).uid != uint32(os.Geteuid()) {
			return &OwnershipError{path, fmt.Errorf("file belongs to uid %d", ownerOf(before.info).uid)}
		}
		data, err := edit(bytes.Clone(before.data), before.info)
		if err != nil {
			return err
		}
		if guard != nil {
			if err := guard(); err != nil {
				return err
			}
		}
		check := func(f preparedFile) error {
			var duringRead func()
			if f != nil && afterStage != nil {
				duringRead = func() { afterStage(f, target) }
			}
			after, err := readSettingsLimit(root, base, path, maxBytes, conflict, duringRead)
			if err != nil {
				return err
			}
			if (before.info == nil) != (after.info == nil) || before.info != nil && (!os.SameFile(before.info, after.info) || before.info.Mode() != after.info.Mode() || ownerOf(before.info) != ownerOf(after.info)) || !bytes.Equal(before.data, after.data) {
				return conflict
			}
			current, name, err := open(path, false)
			if errors.Is(err, fs.ErrNotExist) {
				return conflict
			}
			if err != nil {
				return err
			}
			defer func() { _ = current.Close() }()
			leaf, err := current.Lstat(name)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			dir, err := current.handle.Stat()
			if err != nil {
				return err
			}
			if name != base || !os.SameFile(dir, parent) {
				return fmt.Errorf("%s: settings target directory or name changed", path)
			}
			if (leaf == nil) != (after.info == nil) || leaf != nil && !sameLeaf(leaf, after.info) {
				return conflict
			}
			if w.settingsVeto != nil {
				if err := w.settingsVeto(dir, name, after.info); err != nil {
					return err
				}
			}
			if guard != nil {
				return guard()
			}
			return nil
		}
		if before.info != nil && bytes.Equal(before.data, data) {
			err = check(nil)
		} else {
			mode := fs.FileMode(0o666)
			var owner *ownership
			if before.info != nil {
				mode = before.info.Mode()
				owner = new(ownerOf(before.info))
			}
			err = w.replace(root, base, data, mode, owner, before.info != nil, check)
		}
		if err != conflict { //nolint:errorlint // Retry the bare conflict, never a conflict joined with a cleanup failure.
			return err
		}
	}
	return conflict
}
