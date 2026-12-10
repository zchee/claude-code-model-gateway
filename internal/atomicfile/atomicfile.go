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

// Package atomicfile replaces state and settings files and appends journal records.
// Writers that stage a sibling accept destination names of at most 227 bytes, leaving room for the
// staging suffix within a 255-byte directory entry. Names of the form
// <destination>.<positive decimal pid>.<12 lowercase hex digits>.tmp are
// reserved by exact spelling and must not be used as destinations: a successful
// write to the same base name may sweep stale staged siblings. For settings
// these rules apply to the resolved destination, not intervening symlinks.
// Stale-file cleanup checks the entry with lstat before a separate file-only unlink.
// The package does not protect directories writable by other users.
package atomicfile

import (
	"fmt"
	"io/fs"
	"time"
)

// DestinationError reports a missing, invalid, reserved, or overlong destination name.
type DestinationError struct{ Path string }

func (e *DestinationError) Error() string {
	return fmt.Sprintf("invalid atomic file destination: %q", e.Path)
}

// StageCleanupError reports that unlinking a staged sibling failed. If Published
// is true, Staged is a second name for the published inode. Otherwise publication
// did not succeed and Staged is an orphan. Err is the unlink error. Staged
// records the sibling name using the spelling of the opened directory at the
// time of failure. It may no longer resolve if the directory was moved or the
// sibling was removed.
type StageCleanupError struct {
	Staged    string
	Published bool
	Err       error
}

func (e *StageCleanupError) Error() string {
	if e.Published {
		return fmt.Sprintf("file published; removing staged sibling %s: %v", e.Staged, e.Err)
	}
	return fmt.Sprintf("file not published; removing staged sibling %s: %v", e.Staged, e.Err)
}

func (e *StageCleanupError) Unwrap() error { return e.Err }

// OwnershipError reports that replacement would change the file's owner or group.
type OwnershipError struct {
	Path string
	Err  error
}

func (e *OwnershipError) Error() string {
	return fmt.Sprintf("cannot preserve ownership of %s: %v", e.Path, e.Err)
}

func (e *OwnershipError) Unwrap() error { return e.Err }

// StagedOperandError carries the failure of a [Dir.WriteFile] replacement that had named at least
// one staged sibling, so that a caller can tell those generated names from stable paths in Err.
// Its text and the errors it wraps are Err's own; it adds only Destination, the path of the
// destination, and Staged, every staged sibling the replacement named with its role, spelled as
// the paths in Err spell them. A sibling can be in Staged although no operation of Err concerns it.
type StagedOperandError struct {
	Destination string
	Staged      []StagedPath
	Err         error
}

// StagedPath is the path of one staged sibling of a replacement and the role it had.
type StagedPath struct {
	Path string
	Role StageRole
}

// StageRole is what a staged sibling of a replacement was for.
type StageRole int

const (
	// StageContent is the staged file that holds the new content and is renamed onto the destination.
	StageContent StageRole = iota + 1
	// StageModeProbe is the short-lived file created to observe the directory's creation mode policy.
	StageModeProbe
)

func (e *StagedOperandError) Error() string { return e.Err.Error() }

func (e *StagedOperandError) Unwrap() error { return e.Err }

// preparedFile names a closed sibling ready for publication, synced unless the write passed [SkipSync].
type preparedFile interface {
	Name() string
	CloseAtomicallyReplace() error
	remove() error
}

type writer struct {
	now                   func() time.Time
	commit                func(preparedFile, string) error
	remove                func(preparedFile) error
	afterOpen, beforeLink func()
	skipSync              bool
	privateStaging        bool
	// stage is the opened staging subdirectory of a [PrivateStaging] write; nil stages beside
	// the destination.
	stage *directory
	// staged, when set, collects every staged sibling a replacement names with its role, also one
	// whose creation failed.
	staged *[]StagedPath
	// settingsVeto, when set, ends the final check of a settings replacement; see
	// [ReplaceSettingsInfoChecked].
	settingsVeto func(parent fs.FileInfo, leaf string, current fs.FileInfo) error
	guard        func() error
	beforeCommit func() error
}

// Guarded checks an operation's retained bindings before staging, publication,
// and optional cleanup. Failed publication cleans up only a verified owned sibling.
func Guarded(check func() error) WriteOption {
	return func(w *writer) { w.guard = check }
}

// BeforeCommit checks an additional condition after staging, before the final
// binding and stage identity checks and each attempt to publish the staged file.
func BeforeCommit(check func() error) WriteOption {
	return func(w *writer) { w.beforeCommit = check }
}

// BeforeExclusiveLink runs immediately before linking a staged file in [Dir.CreateExclusive],
// after its final binding and stage identity checks. It does not run on the earlier existence check.
func BeforeExclusiveLink(run func()) WriteOption {
	return func(w *writer) { w.beforeLink = run }
}

// noteStaged records path as a staged sibling of role that the replacement named, when the writer
// collects them.
func (w writer) noteStaged(path string, role StageRole) {
	if w.staged != nil {
		*w.staged = append(*w.staged, StagedPath{Path: path, Role: role})
	}
}

// StagingDirName names the private subdirectory, inside a destination's directory, in which a
// [PrivateStaging] write stages its file.
const StagingDirName = ".model-gateway-staging"

// PrivateStaging stages the new file in the destination directory's [StagingDirName]
// subdirectory instead of beside the destination, then renames it into place. A nonrecursive
// watcher of the destination directory's change events, set up after that subdirectory exists,
// sees no staging name: the write makes no change in the destination directory before the rename
// that puts the finished file in place. A watcher that also sees opens or reads, or that watches
// recursively, can still see the staging work. The subdirectory must already exist and be a real
// directory owned by the effective user whose POSIX mode grants nothing to group or others; an
// extended ACL that grants access to others (as macOS allows) is not checked. It is not created
// here, and a missing or refused subdirectory fails the write. [CreateStagingDir] creates it.
func PrivateStaging() WriteOption {
	return func(w *writer) { w.privateStaging = true }
}

// PrivateStagingFrom stages in a borrowed, already verified staging directory.
// The caller must hold it through the write and supply a binding guard.
func PrivateStagingFrom(dir *Dir) WriteOption {
	return func(w *writer) { w.stage = &dir.root }
}

func newWriter(opts ...WriteOption) writer {
	w := writer{now: time.Now, commit: func(file preparedFile, _ string) error { return file.CloseAtomicallyReplace() }, remove: preparedFile.remove}
	for _, opt := range opts {
		opt(&w)
	}
	return w
}

// WriteOption changes how [WriteFile] and [Dir.WriteFile] stage a replacement.
type WriteOption func(*writer)

// SkipSync publishes the staged file without syncing it to storage first. By default the staged
// file is synced before rename; the containing directory is not synced, so persistence of the
// rename across power loss is not guaranteed. It is meant only for a cache that is fetched again
// when lost, such as the model catalog caches, which need no such durability; the source's writer
// never syncs them either.
func SkipSync() WriteOption {
	return func(w *writer) { w.skipSync = true }
}

// WriteFile replaces path with data using mode for the temporary sibling.
func WriteFile(path string, data []byte, mode fs.FileMode, opts ...WriteOption) error {
	return newWriter(opts...).writeFile(path, data, mode)
}

// ReplaceSettings follows a settings symlink and preserves the target's permissions.
// If another writer changes the file before commit, it calls edit on the new contents,
// failing with the filename after three conflicting attempts.
func ReplaceSettings(path string, edit func([]byte) ([]byte, error)) error {
	return newWriter().replaceSettings(path, edit, nil)
}

// ReplaceSettingsInfo behaves like [ReplaceSettings], bounds its target reads to 16 MiB,
// and passes the file's [fs.FileInfo] from the opened target, or nil when the file did not exist.
func ReplaceSettingsInfo(path string, edit func([]byte, fs.FileInfo) ([]byte, error)) error {
	return newWriter().replaceSettingsInfo(path, edit, nil)
}

// ReplaceSettingsInfoChecked behaves like [ReplaceSettingsInfo] and also calls veto at the end of the
// final check made before every commit attempt, including each retry of the same staged rename,
// and of the final verification made when an edit changes nothing, once that check has verified
// the target. veto receives the [fs.FileInfo] of the directory the
// replacement holds, the resolved leaf name in it, and the [fs.FileInfo] of the file now at that
// name, or nil when there is none. A non-nil result ends the replacement without publishing: any
// staged file is removed and the result is returned, joined with a [StageCleanupError] when that
// removal fails. A nil veto behaves exactly as [ReplaceSettingsInfo].
func ReplaceSettingsInfoChecked(path string, edit func([]byte, fs.FileInfo) ([]byte, error), veto func(parent fs.FileInfo, leaf string, current fs.FileInfo) error) error {
	w := newWriter()
	w.settingsVeto = veto
	return w.replaceSettingsInfo(path, edit, nil)
}
