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

package selfinstall

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/zchee/claude-code-model-gateway/internal/paths"
)

// Entry names inside the publication directory, the bin directory under the resolved gateway home.
const (
	binDirName   = "bin"
	stableName   = "model-gateway"
	lockName     = ".model-gateway-install.lock"
	stagePrefix  = ".model-gateway-stage-"
	backupPrefix = "model-gateway.old-"
)

// errUnversioned is the refusal of a build that is not a release.
var errUnversioned = errors.New("cannot install an unversioned model-gateway build")

// pseudoVersion is the expression the version command uses to recognize a Go pseudo-version. That package keeps it
// unexported, so it is repeated here and must stay equal to it.
var pseudoVersion = regexp.MustCompile(`^v\d+\.(?:0\.0-|\d+\.\d+-(?:[^+]+\.)?0\.)\d{14}-[a-zA-Z0-9]+$`)

// StableCommandPath resolves the installed path even when the file does not exist.
func StableCommandPath(resolver paths.Resolver) (string, error) {
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return "", err
	}
	return filepath.Join(gatewayHome, binDirName, stableName), nil
}

// Options supplies the running executable, its claimed release version and child environment.
type Options struct {
	Paths      paths.Resolver
	Executable string
	Version    string
	Environ    []string
}

// CheckRelease rejects an unversioned or development build without filesystem access.
func CheckRelease(version string) error {
	if !isRelease(version) {
		return errUnversioned
	}
	return nil
}

// install uses the same transaction as Install with an optional acknowledged transition barrier.
func install(ctx context.Context, opts Options, transition func(point string) error, syncFile func(*os.File) error) (bool, error) {
	// The version is refused before the resolver, the filesystem or a barrier is reached.
	if err := CheckRelease(opts.Version); err != nil {
		return false, err
	}
	if transition == nil {
		transition = func(string) error { return nil }
	}
	if syncFile == nil {
		syncFile = (*os.File).Sync
	}
	return transact(ctx, opts, transition, syncFile)
}

// Install reports whether the stable directory entry was replaced, even on a subsequent sync error.
func Install(ctx context.Context, opts Options) (bool, error) {
	return install(ctx, opts, nil, (*os.File).Sync)
}

// Sweep reports retained prior image basenames in bytewise order; it never deletes an image.
func Sweep(ctx context.Context, resolver paths.Resolver) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	gatewayHome, err := resolver.GatewayHome()
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(gatewayHome) {
		return nil, &os.PathError{Op: "sweep", Path: gatewayHome, Err: errors.New("gateway home is not absolute")}
	}
	return sweep(ctx, filepath.Join(gatewayHome, binDirName))
}

// isRelease reports whether version is a full ASCII SemVer 2.0.0 release without a leading v that is not a
// development build: not the 0.0.0-dev prerelease, without a dirty metadata identifier, and not a Go pseudo-version.
func isRelease(version string) bool {
	rest, metadata, hasMetadata := strings.Cut(version, "+")
	if hasMetadata && !validIdentifiers(metadata, false) {
		return false
	}
	core, prerelease, hasPrerelease := strings.Cut(rest, "-")
	if hasPrerelease && !validIdentifiers(prerelease, true) {
		return false
	}
	components := 0
	for component := range strings.SplitSeq(core, ".") {
		components++
		if !isNumeric(component) || len(component) > 1 && component[0] == '0' {
			return false
		}
	}
	if components != 3 || rest == "0.0.0-dev" {
		return false
	}
	if hasMetadata {
		for identifier := range strings.SplitSeq(metadata, ".") {
			if identifier == "dirty" {
				return false
			}
		}
	}
	return !hasPrerelease || !pseudoVersion.MatchString("v"+rest)
}

// validIdentifiers reports whether list is a dot-separated list of nonempty [0-9A-Za-z-] identifiers. With
// numericRule, an identifier of digits alone has no leading zero.
func validIdentifiers(list string, numericRule bool) bool {
	for identifier := range strings.SplitSeq(list, ".") {
		if identifier == "" {
			return false
		}
		for i := range len(identifier) {
			if !isIdentifierByte(identifier[i]) {
				return false
			}
		}
		if numericRule && isNumeric(identifier) && len(identifier) > 1 && identifier[0] == '0' {
			return false
		}
	}
	return true
}

// isIdentifierByte reports whether c is one of [0-9A-Za-z-].
func isIdentifierByte(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || c == '-'
}

// isNumeric reports whether s is a nonempty run of ASCII digits.
func isNumeric(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// backupName returns the name of the backup of a prior image of release with counter n.
func backupName(release string, n int) string {
	return backupPrefix + release + "-" + strconv.Itoa(n)
}

// isBackupName reports whether name is model-gateway.old-<release>-<n> with a release that passes [CheckRelease]
// and a canonical positive decimal counter n. The counter is what follows the last hyphen.
func isBackupName(name string) bool {
	rest, ok := strings.CutPrefix(name, backupPrefix)
	if !ok {
		return false
	}
	before, after, ok := strings.CutLast(rest, "-")
	if !ok {
		return false
	}
	release, counter := before, after
	return isNumeric(counter) && counter[0] != '0' && isRelease(release)
}
