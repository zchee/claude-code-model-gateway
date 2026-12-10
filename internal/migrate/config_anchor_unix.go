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

package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/procinfo"
)

const migrationDirectoryFlags = readFlags | unix.O_DIRECTORY

func beginMigration(ctx context.Context, o Options, fx Effects) (context.Context, Effects, func(), string) {
	if err := ctx.Err(); err != nil {
		return ctx, fx, nil, err.Error()
	}
	a, err := configanchor.Observe(o.Home)
	if err != nil {
		var pathErr *fs.PathError
		if errors.As(err, &pathErr) && (pathErr.Path == o.Home || strings.HasPrefix(o.Home, strings.TrimRight(pathErr.Path, "/")+"/")) {
			return ctx, fx, nil, "cannot lock migration root"
		}
		return ctx, fx, nil, err.Error()
	}
	if a.Home() == nil {
		_ = a.Close()
		return ctx, fx, nil, "migration root is missing"
	}
	if err := a.LockHome(false); err != nil {
		_ = a.Close()
		switch {
		case errors.Is(err, unix.EWOULDBLOCK):
			return ctx, fx, nil, "migration root is busy"
		case errors.Is(err, configanchor.ErrChanged):
			return ctx, fx, nil, err.Error()
		default:
			return ctx, fx, nil, "cannot lock migration root"
		}
	}
	s := &migrationStorage{anchor: a, dirs: make(map[string]*migrationDirectory), files: make(map[string]*os.File), settings: make(map[string]migrationSetting)}
	fx.storage = s
	fx = s.guardEffects(fx)
	ctx = context.WithValue(configanchor.With(ctx, a), migrationStorageKey{}, s)
	return ctx, fx, s.close, ""
}

type migrationStorageKey struct{}

// HeldJournal returns the borrowed authoritative journal directory for a scoped migration effect.
// It does not open or authorize a directory based on the supplied string.
func HeldJournal(ctx context.Context, journal string) *os.File {
	s, _ := ctx.Value(migrationStorageKey{}).(*migrationStorage)
	if s != nil && filepath.Dir(journal) == filepath.Join(s.anchor.LegacyGatewayPath(), migrationDirName) {
		if b := s.dirs[journal]; b != nil {
			return b.file
		}
	}
	return nil
}

// CheckScope revalidates the current migration descriptor bindings, if scoped.
func CheckScope(ctx context.Context) error {
	s, _ := ctx.Value(migrationStorageKey{}).(*migrationStorage)
	return s.check()
}

// HeldInstallParents returns the verified source, bin and journal parents for an installation effect.
// The source must be the prepared image below the supplied journal and stable must be the normal executable.
func HeldInstallParents(ctx context.Context, source, stable, journal string) (after, bin, j *os.File, err error) {
	s, _ := ctx.Value(migrationStorageKey{}).(*migrationStorage)
	if s == nil {
		return nil, nil, nil, nil
	}
	if err := s.check(); err != nil {
		return nil, nil, nil, err
	}
	j = HeldJournal(ctx, journal)
	binDir := filepath.Join(s.anchor.LegacyGatewayPath(), "bin")
	afterDir := filepath.Join(journal, "after")
	if j == nil || stable != filepath.Join(binDir, "model-gateway") || filepath.Dir(source) != afterDir || filepath.Clean(source) != source {
		return nil, nil, nil, fs.ErrInvalid
	}
	after, err = s.directory(afterDir, false)
	if err != nil {
		return nil, nil, nil, err
	}
	bin, err = s.directory(binDir, true)
	if err != nil {
		return nil, nil, nil, err
	}
	return after, bin, j, nil
}

func (s *migrationStorage) close() {
	for _, f := range s.files {
		_ = f.Close()
	}
	for _, d := range s.dirs {
		_ = d.file.Close()
	}
	_ = s.anchor.Close()
}

func migrationRetry(f func() error) error {
	for {
		if err := f(); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func (s *migrationStorage) mappingLost(path string, cause error) error {
	if s.lost == nil {
		s.lost = &fs.PathError{Op: "verify", Path: path, Err: errors.Join(configanchor.ErrChanged, cause)}
	}
	return s.lost
}

func sameUnixObject(a, b *unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Mode&unix.S_IFMT == b.Mode&unix.S_IFMT && b.Nlink != 0
}

func statMigrationAt(parent *os.File, name string, st *unix.Stat_t) error {
	return migrationRetry(func() error { return unix.Fstatat(int(parent.Fd()), name, st, unix.AT_SYMLINK_NOFOLLOW) })
}

func namedMigrationObject(parent *os.File, name string, held *os.File) error {
	var want, got unix.Stat_t
	if err := migrationRetry(func() error { return unix.Fstat(int(held.Fd()), &want) }); err != nil {
		return err
	}
	if err := statMigrationAt(parent, name, &got); err != nil {
		return err
	}
	if !sameUnixObject(&want, &got) {
		return configanchor.ErrChanged
	}
	return nil
}

func (s *migrationStorage) check() error {
	if s == nil {
		return nil
	}
	if s.lost != nil {
		return s.lost
	}
	if err := s.anchor.Check(); err != nil {
		return s.mappingLost(s.anchor.LegacyGatewayPath(), err)
	}
	for path, d := range s.dirs {
		if d.parent != nil {
			if err := namedMigrationObject(d.parent, d.name, d.file); err != nil {
				return s.mappingLost(path, err)
			}
			var mask, want uint32 = 0o022, 0
			if d.private {
				mask, want = 0o777, 0o700
			}
			if err := checkOwned(int(d.file.Fd()), path, unix.S_IFDIR, mask, want); err != nil {
				return s.mappingLost(path, err)
			}
			continue
		}
		// External settings directories retain their old resolution rules. A name
		// lookup is only a comparison; the effect still uses the pinned file.
		name, err := os.Stat(path)
		if err != nil {
			return s.mappingLost(path, err)
		}
		held, err := d.file.Stat()
		if err != nil || !os.SameFile(name, held) {
			return s.mappingLost(path, err)
		}
	}
	for path, f := range s.files {
		if p := s.dirs[filepath.Dir(path)]; p == nil {
			return s.mappingLost(path, nil)
		} else if err := namedMigrationObject(p.file, filepath.Base(path), f); err != nil {
			return s.mappingLost(path, err)
		}
		if err := checkOwned(int(f.Fd()), path, unix.S_IFREG, 0o7777, 0o600); err != nil {
			return s.mappingLost(path, err)
		}
	}
	for entry, setting := range s.settings {
		if err := checkMigrationSetting(entry, setting); err != nil {
			return s.mappingLost(entry, err)
		}
	}
	return nil
}

func (s *migrationStorage) guardEffects(fx Effects) Effects {
	check, observe, start, stop, install, report := fx.Check, fx.Observe, fx.Start, fx.Stop, fx.Install, fx.observer
	after := func(err error) error {
		if errors.Is(err, configanchor.ErrChanged) {
			if s.lost == nil {
				s.lost = err
			}
			return s.lost
		}
		return errors.Join(s.check(), err)
	}
	if restore := fx.RestoreHooks; restore != nil {
		fx.RestoreHooks = func(path string, cur, before, afterImage []byte) ([]byte, bool, error) {
			if err := s.check(); err != nil {
				return nil, false, err
			}
			data, ok, err := restore(path, cur, before, afterImage)
			return data, ok, after(err)
		}
	}
	if report != nil {
		fx.observer = func(frame EffectFrame) {
			if s.check() == nil {
				report(frame)
				_ = s.check()
			}
		}
	}
	fx.Check = func(ctx context.Context, o Options, stage string) (Snapshot, error) {
		if err := s.check(); err != nil {
			return Snapshot{}, err
		}
		got, err := check(ctx, o, stage)
		return got, after(err)
	}
	fx.Observe = func(ctx context.Context, generation, journal string) (string, procinfo.Record, error) {
		if err := s.check(); err != nil {
			return "", procinfo.Record{}, err
		}
		state, rec, err := observe(ctx, generation, journal)
		return state, rec, after(err)
	}
	fx.Start = func(ctx context.Context, generation, journal string) error {
		if err := s.check(); err != nil {
			return err
		}
		return after(start(ctx, generation, journal))
	}
	fx.Stop = func(ctx context.Context, rec procinfo.Record) error {
		if err := s.check(); err != nil {
			return err
		}
		return after(stop(ctx, rec))
	}
	fx.Install = func(ctx context.Context, source, stable, journal string) error {
		if err := s.check(); err != nil {
			return err
		}
		if err := install(ctx, source, stable, journal); err != nil {
			if errors.Is(err, configanchor.ErrChanged) {
				return s.mappingLost(stable, err)
			}
			return errors.Join(err, s.check())
		}
		return s.check()
	}
	return fx
}

func (s *migrationStorage) protectedDirectory(path string) bool {
	config := filepath.Dir(s.anchor.LegacyGatewayPath())
	return path == config || strings.HasPrefix(path, config+"/")
}

func (s *migrationStorage) directory(path string, create bool) (*os.File, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	return s.walkDirectory(path, create)
}

func (s *migrationStorage) walkDirectory(path string, create bool) (*os.File, error) {
	if d := s.dirs[path]; d != nil {
		return d.file, nil
	}
	config := filepath.Dir(s.anchor.LegacyGatewayPath())
	if path == config || path == s.anchor.LegacyGatewayPath() {
		if s.anchor.LegacyGateway() == nil && create {
			if err := s.anchor.InitializeLegacyGateway(); err != nil {
				return nil, err
			}
		}
		var dir *os.File
		if path == config {
			dir = s.anchor.Config()
		} else {
			dir = s.anchor.LegacyGateway()
		}
		if dir == nil {
			return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
		}
		if path == s.anchor.LegacyGatewayPath() {
			if err := checkOwned(int(dir.Fd()), path, unix.S_IFDIR, 0, 0); err != nil {
				return nil, err
			}
		}
		return dir, nil
	}
	if filepath.Clean(path) != path || !s.protectedDirectory(path) {
		return nil, &fs.PathError{Op: "open unbound migration directory", Path: path, Err: fs.ErrPermission}
	}
	parent, err := s.walkDirectory(filepath.Dir(path), create)
	if err != nil {
		return nil, err
	}
	name := filepath.Base(path)
	fd, err := openAt(int(parent.Fd()), name, migrationDirectoryFlags)
	if errors.Is(err, unix.ENOENT) && create {
		if err := s.check(); err != nil {
			return nil, err
		}
		if err := migrationRetry(func() error { return unix.Mkdirat(int(parent.Fd()), name, 0o700) }); err != nil {
			return nil, &fs.PathError{Op: "mkdir", Path: path, Err: err}
		}
		fd, err = openAt(int(parent.Fd()), name, migrationDirectoryFlags)
	}
	if err != nil {
		return nil, &fs.PathError{Op: "open directory", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	if err := checkOwned(fd, path, unix.S_IFDIR, 0o022, 0); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if err := namedMigrationObject(parent, name, f); err != nil {
		return nil, errors.Join(s.mappingLost(path, err), f.Close())
	}
	s.dirs[path] = &migrationDirectory{file: f, parent: parent, name: name}
	return f, nil
}

// bindSettings retains the resolved target's parent only after resolving the
// enumerated settings entry itself. The manifest's strings grant no authority.
func checkMigrationSetting(entry string, setting migrationSetting) error {
	info, err := os.Lstat(entry)
	if err != nil {
		return err
	}
	if setting.link == nil {
		if !info.Mode().IsRegular() {
			return configanchor.ErrChanged
		}
	} else {
		if info.Mode()&fs.ModeSymlink == 0 {
			return configanchor.ErrChanged
		}
		raw, err := os.Readlink(entry)
		if err != nil {
			return err
		}
		if raw != *setting.link {
			return configanchor.ErrChanged
		}
	}
	path, err := filepath.EvalSymlinks(entry)
	if err != nil {
		return err
	}
	if path != setting.target {
		return configanchor.ErrChanged
	}
	return nil
}

func (s *migrationStorage) bindSettings(entry, target string, raw *string) error {
	if s == nil {
		return nil
	}
	if err := s.check(); err != nil {
		return err
	}
	setting := migrationSetting{target: target, link: raw}
	if err := checkMigrationSetting(entry, setting); err != nil {
		return err
	}
	parent := filepath.Dir(target)
	if s.dirs[parent] == nil && !s.protectedDirectory(parent) {
		fd, err := openAt(unix.AT_FDCWD, parent, migrationDirectoryFlags)
		if err != nil {
			return &fs.PathError{Op: "open settings parent", Path: parent, Err: err}
		}
		s.dirs[parent] = &migrationDirectory{file: os.NewFile(uintptr(fd), parent)}
	}
	d, err := s.directory(parent, false)
	if err != nil {
		return err
	}
	var held, named unix.Stat_t
	if err := statMigrationAt(d, filepath.Base(target), &held); err != nil {
		return err
	}
	if err := migrationRetry(func() error { return unix.Stat(entry, &named) }); err != nil {
		return err
	}
	if held.Mode&unix.S_IFMT != unix.S_IFREG || !sameUnixObject(&named, &held) {
		return &fs.PathError{Op: "verify settings target", Path: entry, Err: configanchor.ErrChanged}
	}
	if err := checkMigrationSetting(entry, setting); err != nil {
		return s.mappingLost(entry, err)
	}
	s.settings[entry] = setting
	return s.check()
}

func (s *migrationStorage) checkSettings(it *journalItem) error {
	if s == nil || it.Role != roleSettings {
		return nil
	}
	for _, entry := range append([]journalAlias{{Path: it.Path, Link: it.Link}}, it.Aliases...) {
		if err := s.bindSettings(entry.Path, it.Target, entry.Link); err != nil {
			return err
		}
	}
	return nil
}

func (s *migrationStorage) operands(path string, createParent bool) (*os.File, string, error) {
	parent, name := filepath.Dir(path), filepath.Base(path)
	if filepath.Clean(path) != path || !filepath.IsAbs(path) || name == "." || name == ".." || name == "/" {
		return nil, "", &fs.PathError{Op: "resolve migration operand", Path: path, Err: fs.ErrInvalid}
	}
	dir, err := s.directory(parent, createParent)
	return dir, name, err
}

func (s *migrationStorage) open(path string, flags int, mode fs.FileMode) (*os.File, error) {
	p, name, err := s.operands(path, false)
	if err != nil {
		return nil, err
	}
	return openMigrationFileAt(p, name, path, flags, mode)
}

func openMigrationFileAt(parent *os.File, name, path string, flags int, mode fs.FileMode) (*os.File, error) {
	var fd int
	err := migrationRetry(func() (err error) {
		fd, err = unix.Openat(int(parent.Fd()), name, flags|readFlags, uint32(mode.Perm()))
		return err
	})
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.Join(&fs.PathError{Op: "verify regular file", Path: path, Err: errors.Join(fs.ErrInvalid, err)}, f.Close())
	}
	return f, nil
}

func (s *migrationStorage) openEvent(path string, flags int) (*os.File, error) {
	if s == nil {
		return os.OpenFile(path, flags, 0o600)
	}
	f, err := s.open(path, flags, 0)
	if err != nil {
		return nil, err
	}
	if err := checkOwned(int(f.Fd()), path, unix.S_IFREG, 0o7777, 0o600); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if pin := s.files[path]; pin != nil {
		held, heldErr := pin.Stat()
		got, gotErr := f.Stat()
		if heldErr != nil || gotErr != nil || !os.SameFile(held, got) {
			return nil, errors.Join(s.mappingLost(path, errors.Join(heldErr, gotErr)), f.Close())
		}
	}
	return f, nil
}

func (s *migrationStorage) readFile(path string) ([]byte, error) {
	if s == nil {
		return os.ReadFile(path)
	}
	data, _, _, _, err := s.readRegular(path, maxJournalFile)
	return data, err
}

func (s *migrationStorage) readRegular(path string, limit int64) ([]byte, fs.FileMode, uint64, uint64, error) {
	if s == nil {
		return readBoundedRegularPath(path, limit)
	}
	f, err := s.open(path, unix.O_RDONLY, 0)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	defer func() { _ = f.Close() }()
	return readMigrationFile(f, limit)
}

func (s *migrationStorage) lstat(path string, st *unix.Stat_t) error {
	if s == nil {
		return unix.Lstat(path, st)
	}
	parent, name, err := s.operands(path, false)
	if err != nil {
		return err
	}
	return statMigrationAt(parent, name, st)
}

func (s *migrationStorage) remove(path string) error {
	if s == nil {
		return os.Remove(path)
	}
	parent, name, err := s.operands(path, false)
	if err != nil {
		return err
	}
	return migrationRetry(func() error { return unix.Unlinkat(int(parent.Fd()), name, 0) })
}

func (s *migrationStorage) syncDirectory(path string) error {
	if s == nil {
		return fsyncDir(path)
	}
	dir, err := s.directory(path, false)
	if err != nil {
		return err
	}
	return migrationRetry(dir.Sync)
}

func (s *migrationStorage) link(source, dest string) error {
	if s == nil {
		return os.Link(source, dest)
	}
	from, oldName, err := s.operands(source, false)
	if err != nil {
		return err
	}
	to, newName, err := s.operands(dest, false)
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err := statMigrationAt(from, oldName, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return &fs.PathError{Op: "link regular file", Path: source, Err: fs.ErrInvalid}
	}
	return migrationRetry(func() error { return unix.Linkat(int(from.Fd()), oldName, int(to.Fd()), newName, 0) })
}

func (s *migrationStorage) writePrivate(path string, data []byte, mode fs.FileMode) error {
	if s == nil {
		return writePrivateFile(path, data, mode)
	}
	f, err := s.open(path, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, mode)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return writeMigrationImage(f, data, mode)
}

func writeMigrationImage(f *os.File, data []byte, mode fs.FileMode) error {
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Chmod(mode); err != nil {
		return err
	}
	return migrationRetry(f.Sync)
}

func (s *migrationStorage) replaceRegular(target string, data []byte, mode fs.FileMode) error {
	if s == nil {
		return atomicReplaceRegular(target, data, mode)
	}
	return s.replace(target, func(parent *os.File, temp string) (*os.File, error) {
		f, err := openMigrationFileAt(parent, temp, filepath.Join(filepath.Dir(target), temp), unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, mode)
		if err != nil {
			return nil, err
		}
		return f, writeMigrationImage(f, data, mode)
	})
}

func (s *migrationStorage) replaceHardLink(source, target string) error {
	if s == nil {
		return atomicReplaceHardLink(source, target)
	}
	return s.replace(target, func(parent *os.File, temp string) (*os.File, error) {
		// Pin the source before linking, so an unverified leaf cannot be cleaned up as ours.
		from, leaf, err := s.operands(source, false)
		if err != nil {
			return nil, err
		}
		f, err := openMigrationFileAt(from, leaf, source, unix.O_RDONLY, 0)
		if err != nil {
			return nil, err
		}
		if err := namedMigrationObject(from, leaf, f); err != nil {
			return nil, errors.Join(s.mappingLost(source, err), f.Close())
		}
		if err := migrationRetry(func() error { return unix.Linkat(int(from.Fd()), leaf, int(parent.Fd()), temp, 0) }); err != nil {
			return nil, errors.Join(err, f.Close())
		}
		return f, nil
	})
}

func (s *migrationStorage) replace(target string, stage func(*os.File, string) (*os.File, error)) error {
	parent, base, err := s.operands(target, true)
	if err != nil {
		return err
	}
	suffix, err := randomHex(8)
	if err != nil {
		return err
	}
	temp := ".migrate-tmp-" + suffix
	pin, err := stage(parent, temp)
	if pin != nil {
		defer func() {
			if namedMigrationObject(parent, temp, pin) == nil {
				_ = migrationRetry(func() error { return unix.Unlinkat(int(parent.Fd()), temp, 0) })
			}
			_ = pin.Close()
		}()
	}
	if err != nil {
		return err
	}
	if err := s.check(); err != nil {
		return err
	}
	if err := namedMigrationObject(parent, temp, pin); err != nil {
		return s.mappingLost(target, err)
	}
	if err := migrationRetry(func() error { return unix.Renameat(int(parent.Fd()), temp, int(parent.Fd()), base) }); err != nil {
		return err
	}
	if err := s.check(); err != nil {
		return err
	}
	return migrationRetry(parent.Sync)
}

func (s *migrationStorage) forgetJournal(path string) {
	for _, name := range []string{manifestName, eventsName} {
		leaf := filepath.Join(path, name)
		if f := s.files[leaf]; f != nil {
			delete(s.files, leaf)
			_ = f.Close()
		}
	}
	if dir := s.dirs[path]; dir != nil {
		delete(s.dirs, path)
		_ = dir.file.Close()
	}
}

func (s *migrationStorage) readJournal(journal string) ([]byte, []byte, error) {
	dir, err := s.directory(journal, false)
	if err != nil {
		return nil, nil, err
	}
	if err := checkOwned(int(dir.Fd()), journal, unix.S_IFDIR, 0o777, 0o700); err != nil {
		return nil, nil, err
	}
	if err := s.guardJournal(journal); err != nil {
		return nil, nil, err
	}
	manifest, _, _, _, err := readMigrationFile(s.files[filepath.Join(journal, manifestName)], maxJournalFile)
	if err != nil {
		return nil, nil, err
	}
	events, _, _, _, err := readMigrationFile(s.files[filepath.Join(journal, eventsName)], maxJournalFile)
	return manifest, events, errors.Join(err, s.check())
}

func (s *migrationStorage) guardJournal(journal string) error {
	if s == nil {
		return nil
	}
	if err := s.check(); err != nil {
		return err
	}
	d := s.dirs[journal]
	if d == nil {
		return &fs.PathError{Op: "verify journal", Path: journal, Err: fs.ErrPermission}
	}
	d.private = true
	if err := s.check(); err != nil {
		return err
	}
	for _, leaf := range []string{manifestName, eventsName} {
		path := filepath.Join(journal, leaf)
		if s.files[path] != nil {
			continue
		}
		f, err := s.openEvent(path, unix.O_RDONLY)
		if err != nil {
			return err
		}
		s.files[path] = f
	}
	return s.check()
}

func (s *migrationStorage) prepareRoot(path string) error {
	if s == nil {
		if err := os.MkdirAll(path, 0o700); err != nil {
			return fmt.Errorf("create migration root: %w", err)
		}
		return os.Chmod(path, 0o700)
	}
	dir, err := s.directory(path, true)
	if err != nil {
		return fmt.Errorf("create migration root: %w", err)
	}
	if err := s.check(); err != nil {
		return err
	}
	if err := dir.Chmod(0o700); err != nil {
		return fmt.Errorf("chmod migration root: %w", err)
	}
	return nil
}

func (s *migrationStorage) makeDirectory(path string) error {
	if s == nil {
		return os.Mkdir(path, 0o700)
	}
	parent, name, err := s.operands(path, false)
	if err != nil {
		return err
	}
	if err := migrationRetry(func() error { return unix.Mkdirat(int(parent.Fd()), name, 0o700) }); err != nil {
		return &fs.PathError{Op: "mkdir", Path: path, Err: err}
	}
	d, err := s.directory(path, false)
	if err != nil {
		return err
	}
	return checkOwned(int(d.Fd()), path, unix.S_IFDIR, 0o777, 0o700)
}

func (s *migrationStorage) moveDirectory(oldPath, newPath string) error {
	if s == nil {
		return os.Rename(oldPath, newPath)
	}
	p, oldName, err := s.operands(oldPath, false)
	if err != nil {
		return err
	}
	to, newName, err := s.operands(newPath, false)
	if err != nil {
		return err
	}
	if err := migrationRetry(func() error { return unix.Renameat(int(p.Fd()), oldName, int(to.Fd()), newName) }); err != nil {
		return err
	}
	// The open descriptors survive publication. Move only their lookup labels.
	for path, d := range s.dirs {
		if path != oldPath && !strings.HasPrefix(path, oldPath+"/") {
			continue
		}
		if path == oldPath {
			d.parent, d.name = to, newName
		}
		delete(s.dirs, path)
		s.dirs[newPath+strings.TrimPrefix(path, oldPath)] = d
	}
	return s.check()
}

func (s *migrationStorage) cleanupPreparation(path string) {
	if s == nil {
		_ = os.RemoveAll(path)
		return
	}
	if s.check() != nil {
		return
	}
	d := s.dirs[path]
	if d == nil || d.parent == nil || namedMigrationObject(d.parent, d.name, d.file) != nil {
		return
	}
	if err := s.cleanDirectory(d.file); err != nil {
		return
	}
	if s.check() == nil && namedMigrationObject(d.parent, d.name, d.file) == nil {
		if migrationRetry(func() error { return unix.Unlinkat(int(d.parent.Fd()), d.name, unix.AT_REMOVEDIR) }) == nil {
			for p, child := range s.dirs {
				if p == path || strings.HasPrefix(p, path+"/") {
					delete(s.dirs, p)
					_ = child.file.Close()
				}
			}
		}
	}
}

func (s *migrationStorage) cleanupStalePreparation(path string, want unix.Stat_t) error {
	parent, name, err := s.operands(path, false)
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err := statMigrationAt(parent, name, &st); err != nil {
		return err
	}
	if !sameUnixObject(&want, &st) {
		return s.mappingLost(path, nil)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return migrationRetry(func() error { return unix.Unlinkat(int(parent.Fd()), name, 0) })
	}
	fd, err := openAt(int(parent.Fd()), name, migrationDirectoryFlags)
	if err != nil {
		var current unix.Stat_t
		if checkErr := statMigrationAt(parent, name, &current); checkErr != nil || !sameUnixObject(&want, &current) {
			return s.mappingLost(path, errors.Join(err, checkErr))
		}
		return err
	}
	dir := os.NewFile(uintptr(fd), path)
	defer func() { _ = dir.Close() }()
	var opened unix.Stat_t
	if err := migrationRetry(func() error { return unix.Fstat(fd, &opened) }); err != nil || !sameUnixObject(&want, &opened) {
		return s.mappingLost(path, err)
	}
	guard := func() error {
		if err := namedMigrationObject(parent, name, dir); err != nil {
			return s.mappingLost(path, err)
		}
		return nil
	}
	if err := s.cleanDirectory(dir, guard); err != nil {
		return err
	}
	if err := errors.Join(s.check(), guard()); err != nil {
		return err
	}
	return migrationRetry(func() error { return unix.Unlinkat(int(parent.Fd()), name, unix.AT_REMOVEDIR) })
}

func (s *migrationStorage) cleanDirectory(dir *os.File, checks ...func() error) error {
	check := func() error {
		if err := s.check(); err != nil {
			return err
		}
		if len(checks) != 0 {
			return checks[0]()
		}
		return nil
	}
	for {
		if err := check(); err != nil {
			return err
		}
		names, listErr := dir.Readdirnames(listBatch)
		for _, name := range names {
			if err := check(); err != nil {
				return err
			}
			var st unix.Stat_t
			if err := statMigrationAt(dir, name, &st); err != nil {
				return err
			}
			flags := 0
			if st.Mode&unix.S_IFMT == unix.S_IFDIR {
				childPath := filepath.Join(dir.Name(), name)
				fd, err := openAt(int(dir.Fd()), name, migrationDirectoryFlags)
				if err != nil {
					var current unix.Stat_t
					checkErr := statMigrationAt(dir, name, &current)
					if errors.Is(checkErr, fs.ErrNotExist) || checkErr == nil && !sameUnixObject(&st, &current) {
						return s.mappingLost(childPath, errors.Join(err, checkErr))
					}
					return err
				}
				child := os.NewFile(uintptr(fd), childPath)
				if err := func() error {
					defer func() { _ = child.Close() }()
					var held unix.Stat_t
					if err := migrationRetry(func() error { return unix.Fstat(fd, &held) }); err != nil || !sameUnixObject(&st, &held) {
						return s.mappingLost(childPath, err)
					}
					childCheck := func() error {
						if err := check(); err != nil {
							return err
						}
						if err := namedMigrationObject(dir, name, child); err != nil {
							return s.mappingLost(childPath, err)
						}
						return nil
					}
					if err := s.cleanDirectory(child, childCheck); err != nil {
						return err
					}
					if err := childCheck(); err != nil {
						return err
					}
					return migrationRetry(func() error { return unix.Unlinkat(int(dir.Fd()), name, unix.AT_REMOVEDIR) })
				}(); err != nil {
					return err
				}
				if seen := s.dirs[childPath]; seen != nil {
					delete(s.dirs, childPath)
					_ = seen.file.Close()
				}
				continue
			}
			if err := migrationRetry(func() error { return unix.Unlinkat(int(dir.Fd()), name, flags) }); err != nil {
				return err
			}
		}
		if errors.Is(listErr, io.EOF) {
			return nil
		}
		if listErr != nil {
			return listErr
		}
	}
}

func onlyStorage(scopes []*migrationStorage) *migrationStorage {
	if len(scopes) != 0 {
		return scopes[0]
	}
	return nil
}

func (s *migrationStorage) inspectImage(path string, limit int64) (journalImage, []byte, uint64, uint64, error) {
	if s == nil {
		return inspectRegularOrAbsent(path, limit)
	}
	var st unix.Stat_t
	err := s.lstat(path, &st)
	if errors.Is(err, fs.ErrNotExist) && !errors.Is(err, configanchor.ErrChanged) {
		return journalImage{Kind: kindAbsent}, nil, 0, 0, nil
	}
	if err != nil {
		return journalImage{}, nil, 0, 0, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return journalImage{}, nil, 0, 0, fmt.Errorf("%s is not a regular file", path)
	}
	data, mode, dev, ino, err := s.readRegular(path, limit)
	if err != nil {
		return journalImage{}, nil, 0, 0, err
	}
	if dev != uint64(st.Dev) || ino != st.Ino {
		return journalImage{}, nil, 0, 0, s.mappingLost(path, nil)
	}
	return journalImage{Kind: kindRegular, Mode: uint32(mode), SHA256: new(sha256Hex(data))}, data, dev, ino, nil
}

func (s *migrationStorage) matchesImage(path string, want journalImage) bool {
	if s == nil {
		return matchesItemImage(path, want)
	}
	got, _, _, _, err := s.inspectImage(path, maxBinaryFile)
	return err == nil && sameImage(got, want)
}

func (s *migrationStorage) readVerifiedBlob(path string, want *string, limit int64) ([]byte, error) {
	if s == nil {
		return readVerifiedBlob(path, want, limit)
	}
	data, _, _, _, err := s.readRegular(path, limit)
	if err != nil {
		return nil, err
	}
	if want == nil || sha256Hex(data) != *want {
		return nil, fmt.Errorf("blob %s digest mismatch", path)
	}
	return data, nil
}

func (s *migrationStorage) verifyBlobDigest(path string, want *string, limit int64) error {
	if s == nil {
		return verifyBlobDigest(path, want, limit)
	}
	_, err := s.readVerifiedBlob(path, want, limit)
	return err
}

func (s *migrationStorage) syncDirectoryIfExists(path string) error {
	if s == nil {
		return fsyncDirIfExists(path)
	}
	err := s.syncDirectory(path)
	if errors.Is(err, fs.ErrNotExist) && !errors.Is(err, configanchor.ErrChanged) {
		return nil
	}
	return err
}

func (s *migrationStorage) validateTargets(o Options, items []journalItem) error {
	if s == nil {
		return nil
	}
	for i := range items {
		it := &items[i]
		want := ""
		switch it.Role {
		case roleStable:
			want = o.StableBinary
		case roleLauncher:
			want = filepath.Join(o.StateDir, "model-gateway.js")
		case roleUpdater:
			want = filepath.Join(o.StateDir, "update.js")
		case roleBreadcrumb:
			want = filepath.Join(o.Home, ".claude", "toolshed", "registry", "model-gateway.json")
		case roleMarker:
			want = filepath.Join(o.StateDir, "intentionally-stopped.json")
		case roleSettings:
			continue
		}
		if want == "" || it.Path != want || it.Target != want {
			return fmt.Errorf("invalid migration destination for %s", it.Role)
		}
	}
	return nil
}
