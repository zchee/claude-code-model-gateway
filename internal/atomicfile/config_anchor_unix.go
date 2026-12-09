//go:build unix

package atomicfile

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/configanchor"
)

// Observe pins a settings parent, its final link if any, and its target parent.
func (s *SettingsBindings) Observe(path string, config *os.File) error {
	if s.files[path] != nil {
		return nil
	}
	parent, base := filepath.Dir(path), filepath.Base(path)
	p := s.parents[parent]
	if p == nil {
		var err error
		p = new(settingsParent)
		if config != nil {
			p.logical, err = DupDir(config)
		} else {
			p.logical, err = OpenDir(parent)
			for missing := parent; errors.Is(err, fs.ErrNotExist); missing = p.ancestorPath {
				p.ancestorPath = filepath.Dir(missing)
				p.missing = filepath.Base(missing)
				if p.ancestorPath == missing {
					break
				}
				p.ancestor, err = OpenDir(p.ancestorPath)
			}
		}
		if err != nil {
			return err
		}
		s.parents[parent] = p
	}
	f := &settingsBinding{parent: p, base: base}
	s.files[path] = f
	if p.logical == nil {
		return s.check(path, f)
	}
	info, err := p.logical.root.lstatRetry(base)
	if err == nil && info.Mode&unix.S_IFMT == unix.S_IFLNK {
		f.link, err = configanchor.PinLink(p.logical.root.handle, base)
		if err != nil {
			return err
		}
		f.raw, err = p.logical.root.Readlink(base)
		if err != nil {
			return err
		}
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	target, leaf, err := openSettingsParentAt(path, false, p.logical)
	if err != nil {
		return err
	}
	f.target, f.base = &Dir{root: *target}, leaf
	return s.check(path, f)
}

// Check verifies all prior settings observations without granting new authority.
func (s *SettingsBindings) Check() error {
	for path, f := range s.files {
		if err := s.check(path, f); err != nil {
			return err
		}
	}
	return nil
}

func (s *SettingsBindings) check(path string, f *settingsBinding) error {
	parent := filepath.Dir(path)
	p := f.parent
	if p.ancestor != nil {
		current, err := OpenDir(p.ancestorPath)
		if err != nil {
			return s.guard(p.ancestorPath, err)
		}
		defer func() { _ = current.Close() }()
		if err := sameSettingsDirectory(p.ancestor, current); err != nil {
			return s.guard(p.ancestorPath, err)
		}
		if p.logical == nil {
			if _, err := p.ancestor.root.lstatRetry(p.missing); !errors.Is(err, fs.ErrNotExist) {
				return s.guard(filepath.Join(p.ancestorPath, p.missing), err)
			}
			return nil
		}
	}
	current, err := OpenDir(parent)
	if err != nil {
		return s.guard(parent, err)
	}
	defer func() { _ = current.Close() }()
	if err := sameSettingsDirectory(p.logical, current); err != nil {
		return s.guard(parent, err)
	}
	base := filepath.Base(path)
	info, err := p.logical.root.lstatRetry(base)
	if f.link == nil {
		if err == nil && info.Mode&unix.S_IFMT == unix.S_IFLNK || err != nil && !errors.Is(err, fs.ErrNotExist) {
			return s.guard(path, err)
		}
	} else {
		held, statErr := f.link.Stat()
		if err != nil || statErr != nil || info.Mode&unix.S_IFMT != unix.S_IFLNK || !sameLeaf(info, held) {
			return s.guard(path, errors.Join(err, statErr))
		}
		text, err := p.logical.root.Readlink(base)
		if err != nil || text != f.raw {
			return s.guard(path, err)
		}
	}
	if f.target == nil {
		return nil
	}
	resolved, leaf, err := openSettingsParentAt(path, false, p.logical)
	if err != nil {
		return s.guard(path, err)
	}
	defer func() { _ = resolved.Close() }()
	if leaf != f.base {
		return s.guard(path, fs.ErrInvalid)
	}
	if err := sameSettingsDirectory(f.target, &Dir{root: *resolved}); err != nil {
		return s.guard(path, err)
	}
	return nil
}

// Replace edits a previously observed destination using its held target parent.
func (s *SettingsBindings) Replace(path string, edit func([]byte, fs.FileInfo) ([]byte, error), check func() error, veto func(fs.FileInfo, string, fs.FileInfo) error) error {
	f := s.files[path]
	if f == nil {
		return s.guard(path, fs.ErrInvalid)
	}
	if err := check(); err != nil {
		return err
	}
	p := f.parent
	if p.logical == nil {
		rel, err := filepath.Rel(p.ancestorPath, filepath.Dir(path))
		if err != nil || !filepath.IsLocal(rel) || rel == "." {
			return s.guard(path, errors.Join(fs.ErrInvalid, err))
		}
		for leaf := range strings.SplitSeq(rel, string(filepath.Separator)) {
			if err := check(); err != nil {
				return err
			}
			child := filepath.Join(p.ancestorPath, leaf)
			ancestorInfo, err := p.ancestor.Stat()
			if err != nil {
				return s.guard(p.ancestorPath, err)
			}
			if _, err := retryEINTR(func() (int, error) { return 0, unix.Mkdirat(int(p.ancestor.root.handle.Fd()), leaf, 0o777) }); err != nil {
				if errors.Is(err, fs.ErrExist) {
					return s.guard(child, err)
				}
				return &fs.PathError{Op: "mkdir", Path: child, Err: err}
			}
			dir, err := p.ancestor.OpenChildDirNoFollow(leaf, false, 0)
			if err != nil {
				return s.guard(child, err)
			}
			err = func() error {
				defer func() { _ = dir.Close() }()
				// Every observation of this same parent/name advances on our
				// exclusive creation, never on a later lookup of the child.
				for path, observed := range s.parents {
					if observed.logical != nil || observed.ancestor == nil || observed.missing != leaf {
						continue
					}
					held, err := observed.ancestor.Stat()
					if err != nil {
						return s.guard(observed.ancestorPath, err)
					}
					if !os.SameFile(ancestorInfo, held) {
						continue
					}
					advanced := filepath.Join(observed.ancestorPath, leaf)
					rest, err := filepath.Rel(advanced, path)
					if err != nil || !filepath.IsLocal(rest) {
						return s.guard(path, errors.Join(fs.ErrInvalid, err))
					}
					pin, err := DupDir(dir.root.handle)
					if err != nil {
						return s.guard(path, err)
					}
					if rest == "." {
						observed.logical = pin
						continue
					}
					first, _, _ := strings.Cut(rest, string(filepath.Separator))
					old := observed.ancestor
					observed.ancestor, observed.ancestorPath, observed.missing = pin, advanced, first
					_ = old.Close()
				}
				return nil
			}()
			if err != nil {
				return err
			}
		}
	}
	if f.target == nil {
		var err error
		f.target, err = DupDir(p.logical.root.handle)
		if err != nil {
			return err
		}
	}
	w := newWriter(Guarded(check))
	w.settingsVeto = veto
	return w.replaceSettingsAnchored(path, maxSettingsBytes, edit, nil, p.logical, check, f)
}
