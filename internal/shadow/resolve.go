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

package shadow

import (
	"cmp"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// maxLinks bounds the symbolic links one resolution follows, so that a cycle refuses.
const maxLinks = 255

var (
	// errUnsafe reports that resolution met a link target or produced a path that may carry a
	// secret, so the refused declaration is named <invalid>.
	errUnsafe = errors.New("the path may carry a secret")
	// errUnresolvable reports any other failure. Neither error holds a path or a link target.
	errUnresolvable = errors.New("the path cannot be resolved")
)

// MayNameSamePath reports whether any absolute candidate may designate an already resolved path
// by spelling or file identity, including when the leaf is absent. An uncertain comparison
// counts as true. If a candidate cannot be resolved, it returns true with an error unless
// another candidate matches. The caller is responsible for establishing trust in the resolved path.
func MayNameSamePath(path string, candidates ...string) (bool, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return true, errUnresolvable
	}
	if slices.Contains(candidates, path) {
		return true, nil
	}
	var unresolved error
	for _, candidate := range candidates {
		resolved, err := resolvePath(candidate, nil)
		if err != nil {
			unresolved = err
			continue
		}
		if mayBeSame(path, resolved) {
			return true, nil
		}
	}
	return unresolved != nil, unresolved
}

// resolve applies the shadow inventory's safe display policy to each link it follows.
func resolve(path string) (string, error) {
	return resolvePath(path, safeLinkTarget)
}

// resolvePath replaces every symbolic link of an absolute path by its target, one element at a time,
// and keeps the elements that do not exist. A .. element leaves the directory reached so far, which
// after a link is the link's target. If supplied, acceptLink checks each raw target before it is split
// or joined. A cycle, a component below a non-directory, or an error other than absence fails resolution.
func resolvePath(path string, acceptLink func(string) bool) (string, error) {
	if !filepath.IsAbs(path) {
		return "", errUnresolvable
	}
	volume := filepath.VolumeName(path)
	current := volume + string(filepath.Separator)
	pending := splitPath(path[len(volume):])
	links := 0
	for len(pending) > 0 {
		name := pending[0]
		pending = pending[1:]
		switch name {
		case ".":
			continue
		case "..":
			current = filepath.Dir(current)
			continue
		}
		next := filepath.Join(current, name)
		info, err := os.Lstat(next)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			current = next
		case err != nil:
			return "", errUnresolvable
		case info.Mode()&fs.ModeSymlink != 0:
			if links++; links > maxLinks {
				return "", errUnresolvable
			}
			target, err := os.Readlink(next)
			if err != nil {
				return "", errUnresolvable
			}
			if acceptLink != nil && !acceptLink(target) {
				return "", errUnsafe
			}
			if filepath.IsAbs(target) {
				volume = filepath.VolumeName(target)
				current = volume + string(filepath.Separator)
				target = target[len(volume):]
			}
			pending = append(splitPath(target), pending...)
		case !info.IsDir() && len(pending) > 0:
			return "", errUnresolvable
		default:
			current = next
		}
	}
	return current, nil
}

// resolveDirectory resolves an absolute path and returns the result when it is a safe absolute path
// and is a directory or does not exist yet. An unsafe result fails with errUnsafe.
func resolveDirectory(path string) (string, error) {
	resolved, err := resolve(path)
	if err != nil {
		return "", err
	}
	if !safeAbsolute(resolved) {
		return "", errUnsafe
	}
	info, err := os.Lstat(resolved)
	if err == nil && !info.IsDir() || err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", errUnresolvable
	}
	return resolved, nil
}

// safeAbsolute reports whether a path may be accepted and printed: displayable, absolute, and not
// starting with //, which URI syntax reads as a network-path reference that may carry user
// information.
func safeAbsolute(path string) bool {
	return displayable(path) && filepath.IsAbs(path) && !strings.HasPrefix(path, "//")
}

// safeLinkTarget applies the rules of a declared path to a raw link target: an absolute target must
// pass safeAbsolute, and a relative one must be a plain relative path, the same rule that decides
// whether a rejected relative declaration is shown.
func safeLinkTarget(target string) bool {
	return safeAbsolute(target) || plainRelative(target)
}

// pathCharacters are the characters of an ordinary path component; with them, . and .. are
// ordinary components too.
const pathCharacters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-"

// plainRelative reports whether path is relative and made only of ordinary components (letters,
// digits, ., _ and -) separated by single slashes. It is the one rule for showing a rejected relative
// declaration and for accepting a relative link target.
func plainRelative(path string) bool {
	return path != "" && !filepath.IsAbs(path) && !strings.Contains(path, "//") &&
		strings.Trim(path, pathCharacters+"/") == ""
}

// splitPath returns the nonempty elements of a path.
func splitPath(path string) []string {
	return strings.FieldsFunc(path, func(r rune) bool { return r < utf8.RuneSelf && os.IsPathSeparator(byte(r)) })
}

// relation is what the file system says about whether one resolved path is at or below another.
type relation int

const (
	outside relation = iota
	inside
	// undecided means that the answer depends on whether the volume folds case or Unicode
	// normalisation, which only creating the missing elements would show.
	undecided
)

// contains reports whether the resolved path child is the resolved path parent or lies below it.
//
// A lexical match is inside. Otherwise parent is split into its deepest existing ancestor and the
// elements below it that do not exist yet, and child is inside only when one of child's existing
// ancestors is that same directory by file identity and child continues with the missing elements.
// A missing element that equals its counterpart only under case folding or Unicode normalisation
// makes the answer undecided, whether or not child's element exists: only creating the missing
// element would show whether the volume folds the two names into one.
func contains(parent, child string) relation {
	if rel, err := filepath.Rel(parent, child); err == nil && filepath.IsLocal(rel) {
		return inside
	}
	anchor, missing := parent, []string(nil)
	anchorInfo, err := os.Lstat(anchor)
	for err != nil {
		if !errors.Is(err, fs.ErrNotExist) || filepath.Dir(anchor) == anchor {
			return undecided
		}
		missing = append([]string{filepath.Base(anchor)}, missing...)
		anchor = filepath.Dir(anchor)
		anchorInfo, err = os.Lstat(anchor)
	}
	elements := splitPath(child)
	for dir, depth := child, len(elements); ; dir, depth = filepath.Dir(dir), depth-1 {
		if info, err := os.Lstat(dir); err == nil && os.SameFile(info, anchorInfo) {
			return continues(elements[depth:], missing)
		}
		if filepath.Dir(dir) == dir {
			return outside
		}
	}
}

// continues compares the elements of a child below a directory with the missing elements of a parent
// that also starts at that directory.
func continues(child, missing []string) relation {
	if len(child) < len(missing) {
		return outside
	}
	result := inside
	for i, name := range missing {
		if name == child[i] {
			continue
		}
		if foldName(name) != foldName(child[i]) {
			return outside
		}
		// The parent's element does not exist, so only creating it would show whether the volume
		// folds the two names into one.
		result = undecided
	}
	return result
}

// overlap reports whether either resolved path is at or below the other, or the file system cannot tell.
func overlap(a, b string) bool {
	return contains(a, b) != outside || contains(b, a) != outside
}

// mayBeSame reports whether two resolved paths name the same destination or the file system cannot
// tell them apart.
func mayBeSame(a, b string) bool {
	return contains(a, b) != outside && contains(b, a) != outside
}

// sameDestination reports whether two resolved paths are known to name the same destination.
func sameDestination(a, b string) bool {
	return contains(a, b) == inside && contains(b, a) == inside
}

// foldName maps a file name to a form in which names that a case-insensitive or
// normalisation-insensitive volume treats as one are equal: the canonical decomposition of its case
// folding of its canonical decomposition. A name that is not valid UTF-8 is compared by its bytes.
func foldName(name string) string {
	if !utf8.ValidString(name) {
		return name
	}
	return canonicalDecomposition(cases.Fold().String(canonicalDecomposition(name)))
}

// canonicalDecomposition returns the canonical decomposition of the whole of s in canonical order.
// Each rune is decomposed on its own and every run of non-starters is then sorted by combining class,
// so that, unlike the stream-safe form of the norm package, no combining grapheme joiner is inserted
// after a long run of non-starters, and a joiner that s holds is kept.
func canonicalDecomposition(s string) string {
	var runes []rune
	for _, r := range s {
		runes = append(runes, []rune(norm.NFD.String(string(r)))...)
	}
	for start := 0; start < len(runes); start++ {
		if combiningClass(runes[start]) == 0 {
			continue
		}
		end := start
		for end < len(runes) && combiningClass(runes[end]) != 0 {
			end++
		}
		slices.SortStableFunc(runes[start:end], func(a, b rune) int { return cmp.Compare(combiningClass(a), combiningClass(b)) })
		start = end
	}
	return string(runes)
}

func combiningClass(r rune) uint8 {
	return norm.NFD.PropertiesString(string(r)).CCC()
}
