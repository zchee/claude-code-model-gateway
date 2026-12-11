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

// Package proxyentry validates explicitly linked, user-managed proxy executables.
package proxyentry

import "io/fs"

// Kind describes the installed proxy directory entry.
type Kind uint8

const (
	NonLink  Kind = iota // Keep the caller's ordinary validation.
	Missing              // No entry exists.
	Accepted             // The link resolves to an admitted executable.
	Dangling             // The link's target is missing.
	Refused              // A link or its target failed admission.
)

// Entry contains the observation of the installed entry and, for Accepted,
// the resolved absolute target and its metadata.
type Entry struct {
	Kind   Kind
	Target string
	Info   fs.FileInfo

	link, target fileID
}

type fileID struct {
	dev, ino  uint64
	mode, uid uint32
}

// IsLink reports whether the installed directory entry is a symbolic link.
func (e Entry) IsLink() bool { return e.Kind >= Accepted }

// SameLink reports whether both observations identify the same link and target
// with unchanged admission state, mode, and owner.
func (e Entry) SameLink(other Entry) bool {
	return e.IsLink() && e.Kind == other.Kind && e.link == other.link && e.target == other.target && e.Target == other.Target
}
