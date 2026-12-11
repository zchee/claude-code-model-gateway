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

//go:build linux || darwin

package configanchor

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/zchee/claude-model-gateway/internal/paths"
)

const dirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC

type identity struct {
	dev, ino uint64
	kind     uint32
}

type hop struct {
	path string
	id   identity
}

type gatewayChild struct {
	file *os.File // nil records observed absence
	id   identity
}

func (c gatewayChild) matches(other gatewayChild) bool {
	return (c.file == nil) == (other.file == nil) && c.id == other.id
}

type observation struct {
	home, config, link       *os.File
	goGateway, legacyGateway gatewayChild
	homeRoute, targetRoute   []hop
	configID, linkID         identity
	missingHome, target, raw string
}

func (o *observation) close() error {
	var err error
	for _, f := range []*os.File{o.goGateway.file, o.legacyGateway.file, o.config, o.link, o.home} {
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}
	return err
}

func (o *observation) matches(expected *observation) bool {
	return slices.Equal(o.homeRoute, expected.homeRoute) && slices.Equal(o.targetRoute, expected.targetRoute) &&
		o.configID == expected.configID && o.linkID == expected.linkID &&
		o.goGateway.matches(expected.goGateway) && o.legacyGateway.matches(expected.legacyGateway) &&
		o.missingHome == expected.missingHome && o.target == expected.target && o.raw == expected.raw
}

func id(st unix.Stat_t) identity {
	return identity{uint64(st.Dev), st.Ino, uint32(st.Mode) & unix.S_IFMT}
}

func retry[T any](call func() (T, error)) (T, error) {
	for {
		value, err := call()
		if !errors.Is(err, unix.EINTR) {
			return value, err
		}
	}
}

func retryErr(call func() error) error {
	_, err := retry(func() (struct{}, error) { return struct{}{}, call() })
	return err
}

func stat(file *os.File) (unix.Stat_t, error) {
	var st unix.Stat_t
	err := retryErr(func() error { return unix.Fstat(int(file.Fd()), &st) })
	return st, err
}

func statAt(parent *os.File, name string) (unix.Stat_t, error) {
	var st unix.Stat_t
	err := retryErr(func() error {
		return unix.Fstatat(int(parent.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW)
	})
	return st, err
}

// CheckWorkerBirths rejects a non-directory worker-births entry before a linked start may sweep it.
func (a *Anchor) CheckWorkerBirths() error {
	if a == nil || !a.Linked() {
		return nil
	}
	if err := a.Check(); err != nil {
		return err
	}
	parent := a.Gateway()
	if parent == nil {
		return nil
	}
	const name = "worker-births"
	st, err := statAt(parent, name)
	if errors.Is(err, fs.ErrNotExist) || err == nil && id(st).kind == unix.S_IFDIR {
		return nil
	}
	if err == nil {
		err = unix.ENOTDIR
		if id(st).kind == unix.S_IFLNK {
			err = errLink
		}
	}
	return a.Refuse(filepath.Join(a.GatewayPath(), name), err)
}

// PinLaunchPath opens a pathname for identity checks without needing file or directory read access.
// The caller closes the returned file; it is never passed to the child.
func PinLaunchPath(path string, directory bool) (*os.File, error) {
	flags := execFlags | unix.O_NOFOLLOW | unix.O_CLOEXEC
	if directory {
		flags = routeFlags
	}
	fd, err := retry(func() (int, error) { return unix.Open(path, flags, 0) })
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(fd), path), nil
}

func trusted(st unix.Stat_t, callerOnly bool) bool {
	uid := uint32(os.Geteuid())
	return st.Nlink != 0 && (st.Uid == uid || (!callerOnly && st.Uid == 0)) && st.Mode&0o022 == 0
}

func failure(path string, err error) error {
	return &fs.PathError{Op: "verify", Path: path, Err: err}
}

func openDir(parent *os.File, name, path string, before unix.Stat_t) (*os.File, unix.Stat_t, error) {
	return openDirectory(parent, name, path, before, dirFlags)
}

func openDirectory(parent *os.File, name, path string, before unix.Stat_t, flags int) (*os.File, unix.Stat_t, error) {
	if id(before).kind == unix.S_IFLNK {
		return nil, unix.Stat_t{}, failure(path, errLink)
	}
	if id(before).kind != unix.S_IFDIR {
		return nil, unix.Stat_t{}, failure(path, unix.ENOTDIR)
	}
	fd, err := retry(func() (int, error) { return unix.Openat(int(parent.Fd()), name, flags, 0) })
	if err != nil {
		return nil, unix.Stat_t{}, failure(path, errors.Join(ErrChanged, err))
	}
	file := os.NewFile(uintptr(fd), path)
	held, statErr := stat(file)
	named, nameErr := statAt(parent, name)
	if statErr != nil || nameErr != nil || held.Nlink == 0 || id(held) != id(before) || id(named) != id(held) {
		return nil, unix.Stat_t{}, errors.Join(failure(path, errors.Join(ErrChanged, statErr, nameErr)), file.Close())
	}
	return file, held, nil
}

type openedHop struct {
	file *os.File
	stat unix.Stat_t
}

type route struct {
	stack []openedHop
	trace []hop
}

func (r *route) close() {
	for _, node := range r.stack {
		_ = node.file.Close()
	}
}

func (r *route) last() openedHop { return r.stack[len(r.stack)-1] }

func (r *route) takeLast() *os.File {
	f := r.last().file
	r.stack = r.stack[:len(r.stack)-1]
	return f
}

func rootRoute() (route, error) {
	fd, err := retry(func() (int, error) { return unix.Open("/", dirFlags, 0) })
	if err != nil {
		return route{}, failure("/", err)
	}
	f := os.NewFile(uintptr(fd), "/")
	st, err := stat(f)
	if err != nil || st.Nlink == 0 || id(st).kind != unix.S_IFDIR {
		return route{}, errors.Join(failure("/", errors.Join(errTrust, err)), f.Close())
	}
	return route{stack: []openedHop{{f, st}}, trace: []hop{{"/", id(st)}}}, nil
}

// walk resolves every raw hop, including hops discarded by a later '..'. A
// trailing slash requires no extra action because every hop opens as a directory.
func (r *route) walk(raw string, requireTrust bool) (missing string, err error) {
	for component := range strings.SplitSeq(raw, "/") {
		cur := r.last().file
		switch component {
		case "", ".":
			continue
		case "..":
			parent := r.stack[max(0, len(r.stack)-2)]
			named, err := statAt(cur, "..")
			if err != nil || id(named) != id(parent.stat) {
				return "", failure(cur.Name(), errors.Join(ErrChanged, err))
			}
			if len(r.stack) > 1 {
				_ = r.takeLast().Close()
			}
		default:
			path := filepath.Join(cur.Name(), component)
			named, err := statAt(cur, component)
			if errors.Is(err, unix.ENOENT) {
				return path, nil
			}
			if err != nil {
				return "", failure(path, err)
			}
			file, held, err := openDirectory(cur, component, path, named, routeFlags)
			if err != nil {
				return "", err
			}
			r.stack = append(r.stack, openedHop{file, held})
			r.trace = append(r.trace, hop{path, id(held)})
			if requireTrust && !trusted(held, false) {
				return "", failure(path, errTrust)
			}
		}
	}
	return "", nil
}

// PinLink keeps the named final symlink inode alive without following its target.
// The caller must close the returned file.
func PinLink(parent *os.File, name string) (*os.File, error) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
		return nil, fs.ErrInvalid
	}
	before, err := statAt(parent, name)
	if err != nil {
		return nil, err
	}
	if id(before).kind != unix.S_IFLNK {
		return nil, ErrChanged
	}
	fd, err := retry(func() (int, error) { return unix.Openat(int(parent.Fd()), name, linkFlags, 0) })
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), filepath.Join(parent.Name(), name))
	held, err := stat(f)
	named, nameErr := statAt(parent, name)
	if err != nil || nameErr != nil || held.Nlink == 0 || id(before) != id(held) || id(named) != id(held) {
		return nil, errors.Join(ErrChanged, err, nameErr, f.Close())
	}
	return f, nil
}

func readLink(parent *os.File, before unix.Stat_t, path string) (file *os.File, raw string, err error) {
	fd, err := retry(func() (int, error) { return unix.Openat(int(parent.Fd()), configName, linkFlags, 0) })
	if err != nil {
		return nil, "", failure(path, errors.Join(ErrChanged, err))
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() {
		if file == nil {
			_ = f.Close()
		}
	}()
	check := func() error {
		held, heldErr := stat(f)
		named, nameErr := statAt(parent, configName)
		if heldErr != nil || nameErr != nil || held.Nlink == 0 || id(held) != id(before) || id(named) != id(held) {
			return failure(path, errors.Join(ErrChanged, heldErr, nameErr))
		}
		if held.Uid != uint32(os.Geteuid()) || named.Uid != held.Uid {
			return failure(path, errTrust)
		}
		return nil
	}
	if err := check(); err != nil {
		return nil, "", err
	}
	// Grow until readlinkat reports a complete result, never use truncated text.
	for n := 256; n <= 1<<20; n *= 2 {
		buf := make([]byte, n)
		count, err := retry(func() (int, error) { return unix.Readlinkat(int(parent.Fd()), configName, buf) })
		if err != nil {
			return nil, "", failure(path, errors.Join(ErrChanged, err))
		}
		if count < n {
			if err := check(); err != nil {
				return nil, "", err
			}
			return f, string(buf[:count]), nil
		}
	}
	return nil, "", failure(path, unix.ENAMETOOLONG)
}

func (o *observation) openTarget(home *route, before unix.Stat_t, path string) error {
	for i, node := range home.stack {
		if !trusted(node.stat, i == len(home.stack)-1) {
			return failure(node.file.Name(), errTrust)
		}
	}
	var err error
	o.link, o.raw, err = readLink(o.home, before, path)
	if err != nil {
		return err
	}
	o.linkID = id(before)
	target, err := rootRoute()
	if err != nil {
		return err
	}
	defer target.close()
	if !trusted(target.last().stat, false) {
		return failure("/", errTrust)
	}
	if !filepath.IsAbs(o.raw) {
		missing, err := target.walk(o.home.Name(), true)
		if err != nil {
			return err
		}
		if missing != "" || !slices.Equal(target.trace, home.trace) {
			return failure(o.home.Name(), ErrChanged)
		}
	}
	return o.finishTarget(&target, path)
}

func (o *observation) finishTarget(target *route, path string) error {
	missing, err := target.walk(o.raw, true)
	if errors.Is(err, unix.ENOTDIR) && !errors.Is(err, ErrChanged) {
		return failure(path, errors.Join(errNotDir, err))
	}
	if err != nil {
		return failure(path, err)
	}
	if missing != "" {
		return failure(path, &fs.PathError{Op: "verify", Path: missing, Err: errMissing})
	}
	last := target.last()
	if !trusted(last.stat, true) {
		return failure(path, failure(last.file.Name(), errTrust))
	}
	o.targetRoute, o.target, o.configID = target.trace, last.file.Name(), id(last.stat)
	o.config, _, err = openDir(last.file, ".", last.file.Name(), last.stat)
	return err
}

func observe(homePath string) (o observation, err error) {
	complete := false
	defer func() {
		if !complete {
			_ = o.close()
		}
	}()
	home, err := rootRoute()
	if err != nil {
		return o, err
	}
	defer home.close()
	o.missingHome, err = home.walk(homePath, false)
	if err != nil {
		return o, err
	}
	o.homeRoute = home.trace
	if o.missingHome != "" {
		complete = true
		return o, nil
	}
	// Keep the full home route available to apply the linked-only trust rule.
	last := home.last()
	o.home, _, err = openDir(last.file, ".", homePath, last.stat)
	if err != nil {
		return o, err
	}
	configPath := filepath.Join(homePath, configName)
	before, err := statAt(o.home, configName)
	if errors.Is(err, unix.ENOENT) {
		complete = true
		return o, nil
	}
	if err != nil {
		return o, failure(configPath, err)
	}
	if id(before).kind == unix.S_IFLNK {
		if err := o.openTarget(&home, before, configPath); err != nil {
			return o, err
		}
	} else {
		var held unix.Stat_t
		o.config, held, err = openDir(o.home, configName, configPath, before)
		if err != nil {
			return o, err
		}
		o.configID = id(held)
	}
	for _, child := range [...]struct {
		name string
		dest *gatewayChild
	}{
		{paths.GoGatewayDirName, &o.goGateway},
		{paths.LegacyGatewayDirName, &o.legacyGateway},
	} {
		if err := o.observeChild(configPath, child.name, child.dest); err != nil {
			return o, err
		}
	}
	complete = true
	return o, nil
}

func (o *observation) observeChild(configPath, name string, dest *gatewayChild) error {
	path := filepath.Join(configPath, name)
	before, err := statAt(o.config, name)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return failure(path, err)
	}
	file, held, err := openDir(o.config, name, path, before)
	if err != nil {
		return err
	}
	if o.link != nil && !trusted(held, true) {
		return errors.Join(failure(path, errTrust), file.Close())
	}
	*dest = gatewayChild{file: file, id: id(held)}
	return nil
}

// Observe records the topology below an explicit home without creating or locking anything.
func Observe(home string) (*Anchor, error) {
	if !filepath.IsAbs(home) || filepath.Clean(home) != home {
		return nil, failure(home, errTrust)
	}
	o, err := observe(home)
	if err != nil {
		return nil, err
	}
	a := &Anchor{homePath: home, current: o}
	if err := a.Check(); err != nil {
		return nil, errors.Join(err, a.Close())
	}
	return a, nil
}

// Check rewalks the original routes and refuses changes rather than adopting them.
func (a *Anchor) Check() (err error) {
	if a.closed {
		return failure(a.GatewayPath(), ErrChanged)
	}
	if a.lost != nil {
		return a.lost
	}
	defer func() {
		if err != nil {
			a.lost = err
		}
	}()
	fresh, err := observe(a.homePath)
	if err != nil {
		return failure(a.GatewayPath(), errors.Join(ErrChanged, err))
	}
	defer func() { _ = fresh.close() }()
	if !fresh.matches(&a.current) {
		return failure(a.GatewayPath(), ErrChanged)
	}
	if a.locked {
		st, err := stat(a.Home())
		if err != nil || st.Nlink == 0 || st.Uid != uint32(os.Geteuid()) || (a.safeMode && !trusted(st, true)) {
			return failure(a.homePath, errors.Join(ErrChanged, errTrust, err))
		}
	}
	return nil
}

// CheckHomeTrust verifies the observed home as LockHome does, without taking a flock.
func (a *Anchor) CheckHomeTrust(safeMode bool) error {
	if err := a.Check(); err != nil {
		return err
	}
	if a.Home() == nil {
		return failure(a.homePath, fs.ErrNotExist)
	}
	st, err := stat(a.Home())
	if err != nil || st.Nlink == 0 || st.Uid != uint32(os.Geteuid()) || (safeMode && !trusted(st, true)) {
		return failure(a.homePath, errors.Join(errTrust, err))
	}
	return nil
}

// LockHome takes a nonblocking flock on the already-observed home; safeMode
// keeps the publisher's stricter direct-home rule separate from migration's.
func (a *Anchor) LockHome(safeMode bool) (err error) {
	if a.locked {
		return failure(a.homePath, unix.EBUSY)
	}
	if err := a.CheckHomeTrust(safeMode); err != nil {
		return err
	}
	if err := retryErr(func() error { return unix.Flock(int(a.Home().Fd()), unix.LOCK_EX|unix.LOCK_NB) }); err != nil {
		return failure(a.homePath, err)
	}
	a.locked, a.safeMode = true, safeMode
	valid := false
	defer func() {
		if !valid {
			err = errors.Join(err, a.UnlockHome())
		}
	}()
	err = a.Check()
	valid = err == nil
	return err
}

// HomeMatches reports whether the observed real home is still named by its original route.
// It does not inspect configuration, so callers can distinguish lock loss from mapping loss.
func (a *Anchor) HomeMatches() bool {
	if a.closed || a.Home() == nil {
		return false
	}
	r, err := rootRoute()
	if err != nil {
		return false
	}
	defer r.close()
	missing, err := r.walk(a.homePath, false)
	return err == nil && missing == "" && slices.Equal(r.trace, a.current.homeRoute)
}

// UnlockHome explicitly releases the flock without discarding the observation.
func (a *Anchor) UnlockHome() error {
	if !a.locked {
		return nil
	}
	if err := retryErr(func() error { return unix.Flock(int(a.Home().Fd()), unix.LOCK_UN) }); err != nil {
		return err
	}
	a.locked = false
	return nil
}

// Initialize creates the default Go state directory under the held home flock.
func (a *Anchor) Initialize() error { return a.InitializeGoGateway() }

// InitializeGoGateway creates the Go-only directory when absent, under the held home flock.
func (a *Anchor) InitializeGoGateway() error {
	return a.initializeChild(paths.GoGatewayDirName, &a.current.goGateway)
}

// InitializeLegacyGateway creates the compatibility directory when absent, under the held home flock.
func (a *Anchor) InitializeLegacyGateway() error {
	return a.initializeChild(paths.LegacyGatewayDirName, &a.current.legacyGateway)
}

func (a *Anchor) initializeChild(name string, dest *gatewayChild) error {
	if !a.locked {
		return failure(a.homePath, errTrust)
	}
	if err := a.Check(); err != nil {
		return err
	}
	configPath := filepath.Join(a.homePath, configName)
	if a.Config() == nil {
		f, id, err := a.create(a.Home(), configName, configPath)
		if err != nil {
			return err
		}
		a.current.config, a.current.configID = f, id
	}
	if dest.file == nil {
		if a.safeMode {
			st, err := stat(a.Config())
			if err != nil || !trusted(st, true) {
				return a.Refuse(configPath, errors.Join(errTrust, err))
			}
		}
		f, id, err := a.create(a.Config(), name, filepath.Join(configPath, name))
		if err != nil {
			return err
		}
		*dest = gatewayChild{file: f, id: id}
	}
	return a.Check()
}

func (a *Anchor) create(parent *os.File, name, path string) (*os.File, identity, error) {
	if err := a.Check(); err != nil {
		return nil, identity{}, err
	}
	if err := retryErr(func() error { return unix.Mkdirat(int(parent.Fd()), name, 0o700) }); err != nil {
		if errors.Is(err, unix.EEXIST) {
			return nil, identity{}, a.Refuse(path, err)
		}
		return nil, identity{}, failure(path, err)
	}
	before, err := statAt(parent, name)
	if err != nil {
		return nil, identity{}, a.Refuse(path, err)
	}
	f, held, err := openDir(parent, name, path, before)
	if err != nil {
		return nil, identity{}, a.Refuse(path, err)
	}
	if !trusted(held, true) || held.Mode&0o7777 != 0o700 {
		return nil, identity{}, a.Refuse(path, errors.Join(errTrust, f.Close()))
	}
	return f, id(held), nil
}

// Close releases any home flock and closes the retained descriptors.
func (a *Anchor) Close() error {
	if a.closed {
		return nil
	}
	a.closed = true
	return errors.Join(a.UnlockHome(), a.current.close())
}
