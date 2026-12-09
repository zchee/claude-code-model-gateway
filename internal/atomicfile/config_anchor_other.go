//go:build !unix

package atomicfile

import (
	"errors"
	"io/fs"
	"os"
)

// Observe returns errors.ErrUnsupported without descriptor-relative access.
func (*SettingsBindings) Observe(string, *os.File) error { return errors.ErrUnsupported }

// Check returns errors.ErrUnsupported without descriptor-relative access.
func (*SettingsBindings) Check() error { return errors.ErrUnsupported }

// Replace returns errors.ErrUnsupported without descriptor-relative access.
func (*SettingsBindings) Replace(string, func([]byte, fs.FileInfo) ([]byte, error), func() error, func(fs.FileInfo, string, fs.FileInfo) error) error {
	return errors.ErrUnsupported
}
