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

package setup

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/atomicfile"
	"github.com/zchee/claude-model-gateway/internal/configanchor"
	"github.com/zchee/claude-model-gateway/internal/release"
	"github.com/zchee/claude-model-gateway/internal/selfinstall"
)

// proxyStage keeps the state, bin and private staging parents available to the
// swap. Its names are for diagnostics and synchronous pathname-only probes.
type proxyStage struct {
	anchor     *configanchor.Anchor
	bin, stage *os.File
	staged     *os.File
	// admit rechecks the legacy evidence setup admitted; refused records that it failed, so that a rollback
	// still undoes this swap's own backup and marker after any refusal of the admitted evidence.
	admit   func() error
	refused bool
}

func retryProxyOp(op func() error) error {
	for {
		if err := op(); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func openProxyAt(parent *os.File, name string, flags int) (*os.File, error) {
	path := filepath.Join(parent.Name(), name)
	var fd int
	err := retryProxyOp(func() (err error) {
		fd, err = unix.Openat(int(parent.Fd()), name, flags|unix.O_CLOEXEC, 0)
		return err
	})
	runtime.KeepAlive(parent)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(fd), path), nil
}

func namedProxyEntry(parent *os.File, name string, held *os.File, flags int) error {
	var current, want unix.Stat_t
	if err := retryProxyOp(func() error { return unix.Fstat(int(held.Fd()), &want) }); err != nil {
		return errors.Join(configanchor.ErrChanged, err)
	}
	err := retryProxyOp(func() error { return unix.Fstatat(int(parent.Fd()), name, &current, flags) })
	runtime.KeepAlive(parent)
	runtime.KeepAlive(held)
	if err != nil || current.Dev != want.Dev || current.Ino != want.Ino || current.Mode&unix.S_IFMT != want.Mode&unix.S_IFMT || want.Nlink == 0 {
		return &fs.PathError{Op: "verify", Path: filepath.Join(parent.Name(), name), Err: errors.Join(configanchor.ErrChanged, err)}
	}
	return nil
}

func stageAndInstallProxyAnchored(ctx context.Context, lc Lifecycle, anchor *configanchor.Anchor, environ []string, stopped bool, logOut io.Writer) (swap proxySwapState, err error) {
	p, err := openProxyBin(anchor)
	if err != nil {
		return proxySwapState{}, err
	}
	defer func() {
		if err == nil && swap.proxyPath != "" {
			p.closeStaged()
			swap.sweep = func() error { return p.sweepBackups(filepath.Base(swap.backupPath)) }
			swap.close = p.close
		} else {
			p.close()
		}
	}()
	stateDir := anchor.GoGatewayPath()
	if linked, err := preserveLinkedProxy(proxyBinaryPath(stateDir), stateDir, p.bin, logOut); linked.linked || err != nil {
		return linked, err
	}
	if err := p.createStage(); err != nil {
		return proxySwapState{}, err
	}
	p.admit = func() error {
		err := selfinstall.CheckAdmittedEvidence(ctx)
		p.refused = p.refused || err != nil
		return err
	}
	var client *http.Client
	if lc.HTTPClient == nil {
		client = newLocalHTTPClient()
		defer client.CloseIdleConnections()
	} else {
		client = lc.HTTPClient
	}
	if _, err := p.fetch(ctx, lc, release.Client{HTTP: client, Environ: environ, Log: logOut}); err != nil {
		return proxySwapState{}, err
	}
	raw, triple, err := p.probe(ctx, p.stage, p.staged, environ)
	if err != nil {
		return proxySwapState{}, fmt.Errorf("could not verify staged proxy version: %w", err)
	}
	if triple == "" {
		return proxySwapState{}, errors.New("could not parse staged proxy version")
	}
	state := proxySwapState{proxyPath: proxyBinaryPath(stateDir), markerPath: filepath.Join(stateDir, servingMarkerFile), stagedRaw: raw, stagedTriple: triple}
	prior, err := openProxyAt(p.bin, proxyFileName(), unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK)
	switch {
	case err == nil:
		defer func() { _ = prior.Close() }()
		info, err := prior.Stat()
		if err != nil {
			return proxySwapState{}, err
		}
		if err := validateExecutableFile(state.proxyPath, info); err != nil {
			return proxySwapState{}, err
		}
		state.priorExisted = true
		_, state.diskTriple, err = p.probe(ctx, p.bin, prior, environ)
		if errors.Is(err, configanchor.ErrChanged) {
			return proxySwapState{}, err
		}
	case !errors.Is(err, fs.ErrNotExist):
		return proxySwapState{}, err
	}
	if err := p.checkCommit(); err != nil {
		return proxySwapState{}, err
	}
	state.servingMarker, err = p.readMarker()
	if err != nil {
		return proxySwapState{}, err
	}
	if state.priorExisted && state.diskTriple != "" && state.diskTriple == triple {
		if state.servingMarker != "" && state.servingMarker != triple {
			state.needHandoff = true
			return state, nil
		}
		if state.servingMarker == triple {
			// Checked apart from the removal, whose absent-file result is tolerated.
			if err := p.admit(); err != nil {
				return proxySwapState{}, err
			}
			if err := p.marker("", nil); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return proxySwapState{}, err
			}
		}
		_, _ = io.WriteString(logOut, "model-gateway: proxy unchanged; keeping its authenticated process running.\n")
		return state, nil
	}
	if prior != nil {
		if err := namedProxyEntry(p.bin, proxyFileName(), prior, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return proxySwapState{}, err
		}
		state.backupPath, err = p.backup(cmp.Or(state.diskTriple, "unknown"), time.Now().UnixMilli())
		if err != nil {
			return proxySwapState{}, err
		}
		if err := namedProxyEntry(p.bin, filepath.Base(state.backupPath), prior, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return proxySwapState{}, err
		}
		if state.diskTriple != "" && !stopped {
			if err := p.marker(state.diskTriple, p.admit); err != nil {
				return proxySwapState{}, p.rollbackError(state, prior, err)
			}
			state.wroteMarker = true
		}
	}
	if err := p.publish(); err != nil {
		return proxySwapState{}, p.rollbackError(state, prior, err)
	}
	if err := p.check(); err != nil {
		return proxySwapState{}, err
	}
	if err := p.bin.Sync(); err != nil {
		return proxySwapState{}, p.rollbackError(state, prior, err)
	}
	state.swapped, state.needHandoff = true, true
	return state, nil
}

// checkCommit rechecks the admitted evidence and then the bindings, so that the bindings are observed after any
// external code the evidence check runs.
func (p *proxyStage) checkCommit() error {
	if err := p.admit(); err != nil {
		return err
	}
	return p.check()
}

func (p *proxyStage) check() error {
	if err := p.anchor.Check(); err != nil {
		return err
	}
	flags := 0
	if p.anchor.Linked() {
		flags = unix.AT_SYMLINK_NOFOLLOW
	}
	if err := namedProxyEntry(p.anchor.GoGateway(), "bin", p.bin, flags); err != nil {
		return err
	}
	if p.stage != nil {
		return namedProxyEntry(p.bin, filepath.Base(p.stage.Name()), p.stage, unix.AT_SYMLINK_NOFOLLOW)
	}
	return nil
}

func openProxyBin(anchor *configanchor.Anchor) (*proxyStage, error) {
	if err := anchor.Check(); err != nil {
		return nil, err
	}
	gateway := anchor.GoGateway()
	if gateway == nil {
		return nil, fs.ErrNotExist
	}
	flags := unix.O_RDONLY | unix.O_DIRECTORY
	if anchor.Linked() {
		flags |= unix.O_NOFOLLOW
	}
	bin, err := openProxyAt(gateway, "bin", flags)
	if errors.Is(err, fs.ErrNotExist) {
		if err := anchor.Check(); err != nil {
			return nil, err
		}
		if err := retryProxyOp(func() error { return unix.Mkdirat(int(gateway.Fd()), "bin", 0o755) }); err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, err
		}
		bin, err = openProxyAt(gateway, "bin", flags|unix.O_NOFOLLOW)
	}
	if err != nil {
		return nil, err
	}
	p := &proxyStage{anchor: anchor, bin: bin}
	if err := p.check(); err != nil {
		p.close()
		return nil, err
	}
	return p, nil
}

func (p *proxyStage) createStage() error {
	if err := p.cleanStages(); err != nil {
		return err
	}
	name := "stage-" + rand.Text()
	if err := retryProxyOp(func() error { return unix.Mkdirat(int(p.bin.Fd()), name, 0o700) }); err != nil {
		return err
	}
	stage, err := openProxyAt(p.bin, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW)
	if err != nil {
		return err
	}
	p.stage = stage
	if err := p.check(); err != nil {
		return err
	}
	st, err := p.stage.Stat()
	if err != nil {
		return err
	}
	if !ownedByCaller(st) {
		return fs.ErrPermission
	}
	return p.stage.Chmod(0o700)
}

func (p *proxyStage) closeStaged() {
	if p.stage != nil {
		if p.staged != nil {
			name := filepath.Base(p.staged.Name())
			if namedProxyEntry(p.stage, name, p.staged, unix.AT_SYMLINK_NOFOLLOW) == nil {
				_ = retryProxyOp(func() error { return unix.Unlinkat(int(p.stage.Fd()), name, 0) })
			}
			_ = p.staged.Close()
		}
		name := filepath.Base(p.stage.Name())
		if namedProxyEntry(p.bin, name, p.stage, unix.AT_SYMLINK_NOFOLLOW) == nil {
			_ = retryProxyOp(func() error { return unix.Unlinkat(int(p.bin.Fd()), name, unix.AT_REMOVEDIR) })
		}
		_ = p.stage.Close()
		p.stage = nil
		p.staged = nil
	}
}

func (p *proxyStage) close() {
	p.closeStaged()
	_ = p.bin.Close()
}

func (p *proxyStage) cleanStages() error {
	dir, err := openProxyAt(p.bin, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, name := range names {
		if !strings.HasPrefix(name, "stage-") {
			continue
		}
		child, err := openProxyAt(p.bin, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW)
		if err != nil {
			continue
		}
		if err := p.cleanStageDir(p.bin, name, child, p.check); errors.Is(err, configanchor.ErrChanged) {
			return p.anchor.Refuse(filepath.Join(p.anchor.GoGatewayPath(), "bin", name), err)
		}
		if err := p.check(); err != nil {
			return err
		}
	}
	return nil
}

func (p *proxyStage) cleanStageDir(parent *os.File, name string, dir *os.File, guard func() error) error {
	defer func() { _ = dir.Close() }()
	check := func() error {
		if err := guard(); err != nil {
			return err
		}
		return namedProxyEntry(parent, name, dir, unix.AT_SYMLINK_NOFOLLOW)
	}
	if err := check(); err != nil {
		return err
	}
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	fd := int(dir.Fd())
	for _, childName := range names {
		if err := check(); err != nil {
			return err
		}
		var st unix.Stat_t
		if err := retryProxyOp(func() error { return unix.Fstatat(fd, childName, &st, unix.AT_SYMLINK_NOFOLLOW) }); err != nil {
			return err
		}
		if st.Mode&unix.S_IFMT == unix.S_IFDIR {
			child, err := openProxyAt(dir, childName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW)
			if err != nil {
				var current unix.Stat_t
				checkErr := retryProxyOp(func() error { return unix.Fstatat(fd, childName, &current, unix.AT_SYMLINK_NOFOLLOW) })
				if errors.Is(checkErr, fs.ErrNotExist) || checkErr == nil && (st.Dev != current.Dev || st.Ino != current.Ino || current.Mode&unix.S_IFMT != unix.S_IFDIR) {
					return p.anchor.Refuse(filepath.Join(dir.Name(), childName), errors.Join(err, checkErr))
				}
				return err
			}
			var held unix.Stat_t
			if err := unix.Fstat(int(child.Fd()), &held); err != nil || st.Dev != held.Dev || st.Ino != held.Ino {
				return errors.Join(configanchor.ErrChanged, err, child.Close())
			}
			if err := p.cleanStageDir(dir, childName, child, check); err != nil {
				return err
			}
		} else if err := retryProxyOp(func() error { return unix.Unlinkat(fd, childName, 0) }); err != nil {
			return err
		}
	}
	if err := check(); err != nil {
		return err
	}
	return retryProxyOp(func() error { return unix.Unlinkat(int(parent.Fd()), name, unix.AT_REMOVEDIR) })
}

func (p *proxyStage) sweepBackups(keep string) error {
	if err := p.check(); err != nil {
		return err
	}
	dir, err := openProxyAt(p.bin, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	type backup struct {
		name string
		stat unix.Stat_t
	}
	var found []backup
	for _, name := range names {
		if !strings.HasPrefix(name, proxyFileName()+".old-") {
			continue
		}
		var st unix.Stat_t
		if unix.Fstatat(int(p.bin.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW) == nil && st.Mode&unix.S_IFMT != unix.S_IFDIR {
			found = append(found, backup{name, st})
		}
	}
	slices.SortFunc(found, func(a, b backup) int {
		if sec := cmp.Compare(b.stat.Mtim.Sec, a.stat.Mtim.Sec); sec != 0 {
			return sec
		}
		if nsec := cmp.Compare(b.stat.Mtim.Nsec, a.stat.Mtim.Nsec); nsec != 0 {
			return nsec
		}
		return cmp.Compare(b.name, a.name)
	})
	kept := 0
	for _, b := range found {
		if b.name == keep || kept < maxRetainedBackups {
			kept++
			continue
		}
		if err := p.check(); err != nil {
			return err
		}
		var named unix.Stat_t
		if unix.Fstatat(int(p.bin.Fd()), b.name, &named, unix.AT_SYMLINK_NOFOLLOW) == nil && named.Dev == b.stat.Dev && named.Ino == b.stat.Ino && named.Mode&unix.S_IFMT == b.stat.Mode&unix.S_IFMT {
			_ = retryProxyOp(func() error { return unix.Unlinkat(int(p.bin.Fd()), b.name, 0) })
		}
	}
	return p.check()
}

func (p *proxyStage) fetch(ctx context.Context, lc Lifecycle, c release.Client) (string, error) {
	var path string
	var err error
	if lc.StageProxy != nil {
		path, err = lc.StageProxy(ctx, c, p.stage.Name(), runtime.GOOS, runtime.GOARCH)
	} else {
		path, err = c.StageProxyAt(ctx, p.stage, runtime.GOOS, runtime.GOARCH, p.check)
	}
	if checkErr := p.check(); checkErr != nil {
		return "", errors.Join(checkErr, err)
	}
	if err != nil {
		return "", err
	}
	name := filepath.Base(path)
	if path != filepath.Join(p.stage.Name(), name) || !filepath.IsLocal(name) || name == "." {
		return "", fs.ErrInvalid
	}
	p.staged, err = openProxyAt(p.stage, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK)
	if err != nil {
		return "", err
	}
	return path, nil
}

func (p *proxyStage) probe(ctx context.Context, parent, f *os.File, environ []string) (string, string, error) {
	base := filepath.Base(f.Name())
	info, err := f.Stat()
	if err != nil {
		return "", "", err
	}
	if err := validateExecutableFile(f.Name(), info); err != nil {
		return "", "", err
	}
	check := func() error {
		if err := p.check(); err != nil {
			return err
		}
		if err := namedProxyEntry(parent, base, f, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return p.anchor.Refuse(f.Name(), err)
		}
		return nil
	}
	if err := check(); err != nil {
		return "", "", err
	}
	bin := filepath.Join(p.anchor.PhysicalGoGateway(), "bin")
	if parent == p.stage {
		bin = filepath.Join(bin, filepath.Base(parent.Name()))
	}
	raw, version, err := probeProxyVersion(ctx, filepath.Join(bin, base), environ)
	return raw, version, errors.Join(check(), err)
}

func (p *proxyStage) readMarker() (string, error) {
	dir, err := atomicfile.DupDir(p.anchor.GoGateway())
	if err != nil {
		return "", err
	}
	defer func() { _ = dir.Close() }()
	data, err := dir.ReadFile(servingMarkerFile)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	return strings.TrimSpace(string(data)), err
}

// marker writes the serving marker, or removes it for an empty version. A forward write passes admit, which runs
// after staging and before the staged marker is renamed into place; a rollback passes nil.
func (p *proxyStage) marker(version string, admit func() error) error {
	if err := p.check(); err != nil {
		return err
	}
	dir, err := atomicfile.DupDir(p.anchor.GoGateway())
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	if version == "" {
		return dir.Remove(servingMarkerFile)
	}
	opts := []atomicfile.WriteOption{atomicfile.Guarded(p.check)}
	if admit != nil {
		opts = append(opts, atomicfile.BeforeCommit(admit))
	}
	return dir.WriteFile(servingMarkerFile, []byte(version+"\n"), 0o600, opts...)
}

func (p *proxyStage) backup(label string, startMS int64) (string, error) {
	prefix := proxyFileName() + ".old-" + label + "-"
	for offset := range int64(maxBackupAttempts) {
		if err := p.checkCommit(); err != nil {
			return "", err
		}
		name := prefix + strconv.FormatInt(startMS+offset, 10)
		fd := int(p.bin.Fd())
		err := retryProxyOp(func() error { return unix.Linkat(fd, proxyFileName(), fd, name, 0) })
		if !errors.Is(err, fs.ErrExist) {
			return filepath.Join(p.bin.Name(), name), err
		}
	}
	return "", fs.ErrExist
}

func (p *proxyStage) rollbackError(state proxySwapState, prior *os.File, cause error) error {
	if prior == nil || state.backupPath == "" || errors.Is(cause, configanchor.ErrChanged) && !p.refused {
		return cause
	}
	if err := p.restore(state, prior); err != nil {
		return fmt.Errorf("%w (restore also failed: %w)", cause, err)
	}
	if p.refused {
		// A refusal of the admitted evidence keeps its own diagnostic.
		return cause
	}
	return fmt.Errorf("proxy upgrade failed (%w); original proxy restored", cause)
}

func (p *proxyStage) restore(state proxySwapState, prior *os.File) error {
	if err := p.check(); err != nil {
		return err
	}
	if prior == nil || state.backupPath == "" {
		return nil
	}
	backup := filepath.Base(state.backupPath)
	if err := namedProxyEntry(p.bin, backup, prior, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	fd := int(p.bin.Fd())
	base := proxyFileName()
	if namedProxyEntry(p.bin, base, prior, unix.AT_SYMLINK_NOFOLLOW) == nil {
		if err := retryProxyOp(func() error { return unix.Unlinkat(fd, backup, 0) }); err != nil {
			return err
		}
	} else {
		if p.staged == nil {
			return configanchor.ErrChanged
		}
		if err := namedProxyEntry(p.bin, base, p.staged, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if err := retryProxyOp(func() error { return unix.Renameat(fd, backup, fd, base) }); err != nil {
			return err
		}
	}
	if err := p.check(); err != nil {
		return err
	}
	if err := p.bin.Sync(); err != nil {
		return err
	}
	if state.wroteMarker {
		// Put back the marker the swap replaced, so an abandoned swap leaves the serving record as it found it.
		return p.marker(state.servingMarker, nil)
	}
	return nil
}

func (p *proxyStage) publish() error {
	if err := p.check(); err != nil {
		return err
	}
	name := filepath.Base(p.staged.Name())
	if err := namedProxyEntry(p.stage, name, p.staged, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if err := p.staged.Chmod(0o755); err != nil {
		return err
	}
	if err := p.checkCommit(); err != nil {
		return err
	}
	if err := namedProxyEntry(p.stage, name, p.staged, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	return retryProxyOp(func() error {
		return unix.Renameat(int(p.stage.Fd()), name, int(p.bin.Fd()), proxyFileName())
	})
}
