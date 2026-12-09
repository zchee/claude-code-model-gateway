// Package-level settings bindings are scoped to a single synchronous operation.
package atomicfile

import (
	"errors"
	"io/fs"
	"os"
)

// SettingsBindings owns the logical and resolved parents of enumerated settings.
type SettingsBindings struct {
	parents map[string]*settingsParent
	files   map[string]*settingsBinding
	guard   func(string, error) error
}

type settingsParent struct {
	logical, ancestor *Dir
	ancestorPath      string
	missing           string
}

type settingsBinding struct {
	parent *settingsParent
	target *Dir
	base   string
	link   *os.File
	raw    string
}

// NewSettingsBindings starts a settings observation with an operation-level refusal function.
func NewSettingsBindings(refuse func(string, error) error) *SettingsBindings {
	return &SettingsBindings{parents: make(map[string]*settingsParent), files: make(map[string]*settingsBinding), guard: refuse}
}

// Close releases the observed operands.
func (s *SettingsBindings) Close() error {
	var err error
	for _, f := range s.files {
		if f.link != nil {
			err = errors.Join(err, f.link.Close())
		}
		if f.target != nil {
			err = errors.Join(err, f.target.Close())
		}
	}
	for _, p := range s.parents {
		if p.logical != nil {
			err = errors.Join(err, p.logical.Close())
		}
		if p.ancestor != nil {
			err = errors.Join(err, p.ancestor.Close())
		}
	}
	return err
}

func sameSettingsDirectory(a, b *Dir) error {
	want, err := a.Stat()
	if err != nil {
		return err
	}
	got, err := b.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(want, got) {
		return fs.ErrInvalid
	}
	return nil
}
