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

//go:build linux && !android

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// observerHealthDial opens the observer's health connection to 127.0.0.1:port inside the network namespace netnsFD
// names, for the inherited host probe (fetchHealthInNetns); probeStepHealth takes its dial as an argument. The
// observer uses dialInNetns; rows that cannot enter a namespace replace it for their own duration.
var observerHealthDial func(ctx context.Context, netnsFD int, port uint16) (net.Conn, error) = dialInNetns

// observerCgroupRoot is the mount point of the unified cgroup hierarchy the observer reads a unit's cgroup directory
// and cgroup.procs below. Rows replace it with a directory they own for their own duration.
var observerCgroupRoot = "/sys/fs/cgroup"

// healthDialer opens one TCP connection to 127.0.0.1:port inside the unit's network namespace.
type healthDialer func(ctx context.Context, port uint16) (net.Conn, error)

// healthProbe is one strict /healthz sample: the prescribed port, the exact body bytes received and the
// supervisorGeneration parseHealthGeneration read from them.
type healthProbe struct {
	Port       uint16
	Body       []byte
	Generation string
}

// probeStepHealth opens exactly one connection through dial to the step's prescribed port and sends exactly one
// "GET /healthz" on it, bounded by ctx. ports are the four ports of the probed slot and hint is the step_end frame's
// healthPort, which must be one of them; no other port is ever dialed. A status other than 200, a body over 1 MiB, or
// a body parseHealthGeneration refuses is a health refusal, as is a hint outside ports or zero.
func probeStepHealth(ctx context.Context, dial healthDialer, ports []uint64, hint uint16) (healthProbe, error) {
	refuse := func(err error) (healthProbe, error) {
		return healthProbe{}, asObserveRefusal("health", err)
	}
	if hint == 0 || !slices.Contains(ports, uint64(hint)) {
		return refuse(errors.New("the step names no health port of its slot"))
	}
	// The probe has its own finite bound whatever the caller's context carries.
	pctx, cancel := context.WithTimeout(ctx, observeHealthProbeTimeout)
	defer cancel()
	conn, err := dial(pctx, hint)
	if err != nil {
		return refuse(fmt.Errorf("dial the prescribed health port: %w", err))
	}
	// The connection has one closer. The end of pctx closes it, which ends a blocked read or write; every return
	// closes it too, and that closer is stopped or joined before the return. The request is never sent again on
	// another connection.
	closeConn := sync.OnceFunc(func() { _ = conn.Close() })
	closed := make(chan struct{})
	stop := context.AfterFunc(pctx, func() {
		defer close(closed)
		closeConn()
	})
	defer func() {
		if !stop() {
			<-closed
		}
	}()
	defer closeConn()
	req, err := http.NewRequestWithContext(pctx, http.MethodGet, "http://"+net.JoinHostPort("127.0.0.1", strconv.Itoa(int(hint)))+"/healthz", nil)
	if err != nil {
		return refuse(err)
	}
	req.Close = true
	if err := req.Write(conn); err != nil {
		return refuse(fmt.Errorf("send the health request: %w", err))
	}
	// The status line and the headers are parsed from at most observeMaxHealthHeader bytes of the wire, bytes the
	// reader took ahead of the body included. Only then is the same reader given the body phase's own allowance, which
	// replaces what is left of the header allowance: the body's bound, one byte to see past it and its framing
	// allowance, less the body bytes the reader already took ahead. Reaching an allowance is an overflow, never an
	// end of input.
	capped := &cappedReader{r: conn, n: observeMaxHealthHeader}
	wire := bufio.NewReader(capped)
	resp, err := http.ReadResponse(wire, req)
	if err != nil {
		return refuse(fmt.Errorf("read the health answer: %w", err))
	}
	// On every return the owned connection is closed before the body is released, so no cleanup drains more input.
	defer func() {
		closeConn()
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return refuse(fmt.Errorf("health status %d", resp.StatusCode))
	}
	capped.n = max(observeMaxHealthBody+1+observeMaxHealthFraming-int64(wire.Buffered()), 0)
	body, err := io.ReadAll(io.LimitReader(resp.Body, observeMaxHealthBody+1))
	if err != nil {
		return refuse(fmt.Errorf("read the health body: %w", err))
	}
	if len(body) > observeMaxHealthBody {
		return refuse(errors.New("the health body is over its limit"))
	}
	gen, err := parseHealthGeneration(body)
	if err != nil {
		return refuse(err)
	}
	return healthProbe{Port: hint, Body: body, Generation: gen}, nil
}

// The health probe's own bounds: the whole exchange within observeHealthProbeTimeout; at most observeMaxHealthHeader
// bytes of the wire for the status line and the headers; then, as a separate allowance that no unused header bytes
// add to, the body's 1 MiB, one byte to see past it, and observeMaxHealthFraming bytes for its chunk framing and
// trailers, counted from the first body byte, read ahead or not. The wire never carries more than the two allowances.
const (
	observeHealthProbeTimeout = 10 * time.Second
	observeMaxHealthHeader    = 64 << 10
	observeMaxHealthFraming   = 64 << 10
)

// errHealthWireLimit is the read past an allowance of the health wire: an overflow, not an end of input.
var errHealthWireLimit = errors.New("the health answer is over its wire limit")

// cappedReader reads at most n bytes from r and then fails with errHealthWireLimit.
type cappedReader struct {
	r io.Reader
	n int64
}

func (c *cappedReader) Read(p []byte) (int, error) {
	if c.n <= 0 {
		return 0, errHealthWireLimit
	}
	if int64(len(p)) > c.n {
		p = p[:c.n]
	}
	n, err := c.r.Read(p)
	c.n -= int64(n)
	return n, err
}

// rootedDirOps are the descriptor and stat operations of a rooted traversal. Every descriptor a traversal opens, the
// final regular file's included, is opened with Openat and closed with Close, and every stat of an entry without
// following it is made with Fstatat. The observer uses the unix system calls; rows wrap them to count descriptors and
// to change the tree at a chosen call.
type rootedDirOps struct {
	Openat  func(dirfd int, name string, flags int, mode uint32) (int, error)
	Fstatat func(dirfd int, name string, st *unix.Stat_t, flags int) error
	Close   func(fd int) error
}

// rootedSample is one stable rooted sample of a stage entry.
type rootedSample struct {
	// Image is the entry's kind, permission bits and, for a regular file, digest; a symlink's Link is its raw text.
	Image privateImageRef
	// Entry is the no-follow stat of the entry, nil when it is absent.
	Entry *privateStat
	// Data is a regular file's content when it is at most 1 MiB, and nil otherwise.
	Data []byte
}

// sampleRooted samples the entry rel below the borrowed directory dirfd. rel must be a clean relative path without a
// "." or ".." component. Every directory component is opened with ops relative to the previous one without following
// a link. Only ENOENT of a component or of the entry is absence; ENOTDIR, a link or non-directory component, an access
// error or any other failure is a path refusal. The entry is examined with a no-follow Fstatat: a regular file is
// opened without following, and its device, inode, size, modification and change times must equal that stat both when
// it is opened and after its bytes are read; a symlink is recorded by its raw text and never followed. After the
// sample, a second no-follow Fstatat of the entry must still find the same device, inode, size and times. Any other
// type, and any change, is a path refusal. dirfd stays open and is never closed; every descriptor ops opens is closed
// exactly once, on success and on every error.
func sampleRooted(ops rootedDirOps, dirfd int, rel string) (rootedSample, error) {
	refuse := func(err error) (rootedSample, error) {
		return rootedSample{}, asObserveRefusal("path", err)
	}
	if !rootedRelative(rel) {
		return refuse(errors.New("not a clean relative path"))
	}
	components := strings.Split(rel, "/")
	cur, owned := dirfd, false
	closeCur := func() {
		if owned {
			_ = ops.Close(cur)
			owned = false
		}
	}
	defer closeCur()
	for _, component := range components[:len(components)-1] {
		next, err := ops.Openat(cur, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if errors.Is(err, unix.ENOENT) {
			return rootedSample{Image: privateImageRef{Kind: "absent"}}, nil
		}
		if err != nil {
			return refuse(fmt.Errorf("open a directory component: %w", err))
		}
		closeCur()
		cur, owned = next, true
	}
	name := components[len(components)-1]
	var st unix.Stat_t
	if err := ops.Fstatat(cur, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return rootedSample{Image: privateImageRef{Kind: "absent"}}, nil
		}
		return refuse(fmt.Errorf("stat the entry: %w", err))
	}
	sample := rootedSample{Entry: toPrivateStat(&st)}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFREG:
		digest, data, err := readRootedRegular(ops, cur, name, &st)
		if err != nil {
			return refuse(err)
		}
		sample.Image = privateImageRef{Kind: "regular", Mode: uint64(st.Mode) & 0o777, SHA256: &digest}
		sample.Data = data
	case unix.S_IFLNK:
		buf := make([]byte, unix.PathMax)
		n, err := unix.Readlinkat(cur, name, buf)
		if err != nil || n <= 0 || n >= len(buf) {
			return refuse(errors.New("the symlink text cannot be read"))
		}
		link := string(buf[:n])
		sample.Image = privateImageRef{Kind: "symlink", Mode: uint64(st.Mode) & 0o777, Link: &link}
	default:
		return refuse(fmt.Errorf("unexpected file type %#o", st.Mode&unix.S_IFMT))
	}
	var again unix.Stat_t
	if err := ops.Fstatat(cur, name, &again, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return refuse(fmt.Errorf("recheck the entry: %w", err))
	}
	if !sameStableStat(&st, &again) {
		return refuse(errors.New("the entry changed while it was sampled"))
	}
	return sample, nil
}

// rootedRelative reports whether rel is a nonempty clean relative path without a "." or ".." component.
func rootedRelative(rel string) bool {
	if rel == "" || path.IsAbs(rel) || path.Clean(rel) != rel || !filepath.IsLocal(rel) {
		return false
	}
	return !slices.ContainsFunc(strings.Split(rel, "/"), func(c string) bool { return c == "." || c == ".." })
}

// sameStableStat reports whether a and b name the same file with the same type, size, modification and change time.
func sameStableStat(a, b *unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Mode&unix.S_IFMT == b.Mode&unix.S_IFMT && a.Size == b.Size &&
		a.Mtim == b.Mtim && a.Ctim == b.Ctim
}

// readRootedRegular opens the regular file name below dirfd without following it, requires it to be the file st
// describes both when it is opened and after it was read, and returns the hex SHA-256 digest of its bytes and the
// bytes themselves when they are at most privateMaxObjectBytes. The descriptor it opens is closed once.
func readRootedRegular(ops rootedDirOps, dirfd int, name string, st *unix.Stat_t) (string, []byte, error) {
	if st.Size < 0 || st.Size > observeMaxBinaryFile {
		return "", nil, errors.New("the file is over its size limit")
	}
	// O_NONBLOCK keeps an entry replaced by a FIFO from blocking the open; it does not change a regular file.
	fd, err := ops.Openat(dirfd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", nil, fmt.Errorf("open the file: %w", err)
	}
	defer func() { _ = ops.Close(fd) }()
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		return "", nil, fmt.Errorf("stat the opened file: %w", err)
	}
	if !sameStableStat(st, &opened) {
		return "", nil, errors.New("the opened file is not the sampled entry")
	}
	h := sha256.New()
	var data bytes.Buffer
	chunk := make([]byte, readChunk)
	var total int64
	for {
		n, err := unix.Read(fd, chunk)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return "", nil, fmt.Errorf("read the file: %w", err)
		}
		if n == 0 {
			break
		}
		total += int64(n)
		if total > st.Size {
			return "", nil, errors.New("the file grew while it was read")
		}
		_, _ = h.Write(chunk[:n])
		if total <= privateMaxObjectBytes {
			data.Write(chunk[:n])
		}
	}
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		return "", nil, fmt.Errorf("stat the read file: %w", err)
	}
	if total != st.Size || !sameStableStat(st, &after) {
		return "", nil, errors.New("the file changed while it was read")
	}
	var kept []byte
	if total <= privateMaxObjectBytes {
		kept = data.Bytes()
		if kept == nil {
			kept = []byte{}
		}
	}
	return hex.EncodeToString(h.Sum(nil)), kept, nil
}

// rootedAlias is one sampled alias of an explicitly allowed same-root recipe path: the link entry itself, sampled
// without following it, and its target, sampled as a regular file whose digest is the hashed target bytes. The two
// samples stay separate; neither is evidence of custody.
type rootedAlias struct {
	Link   rootedSample
	Target rootedSample
}

// sampleRootedAlias samples the symlink entry link below the borrowed directory dirfd and hashes its target, which
// must be exactly allowed: the one clean relative path below the same dirfd that the recipe names for this alias. The
// link is sampled as sampleRooted does and never followed by a system call; its raw text, resolved against the link's
// own directory, must be exactly allowed, without leaving dirfd. Only then is allowed sampled with sampleRooted, and it
// must be a regular file. After the target is read the link is sampled again and must be unchanged. A link that is not
// a symlink, a text that names any other path or leaves dirfd, a target that is absent or not a regular file, and a
// changed link are path refusals; a target is never read for a link that names another path.
func sampleRootedAlias(ops rootedDirOps, dirfd int, link, allowed string) (rootedAlias, error) {
	refuse := func(err error) (rootedAlias, error) {
		return rootedAlias{}, asObserveRefusal("path", err)
	}
	if !rootedRelative(link) || !rootedRelative(allowed) {
		return refuse(errors.New("an alias path is not a clean relative path"))
	}
	first, err := sampleRooted(ops, dirfd, link)
	if err != nil {
		return refuse(err)
	}
	if first.Image.Kind != "symlink" || first.Image.Link == nil {
		return refuse(errors.New("the alias entry is not a symlink"))
	}
	text := *first.Image.Link
	if path.IsAbs(text) {
		return refuse(errors.New("the alias names an absolute path"))
	}
	if target := path.Join(path.Dir(link), text); !filepath.IsLocal(target) || target != allowed {
		return refuse(errors.New("the alias names another path than the allowed one"))
	}
	target, err := sampleRooted(ops, dirfd, allowed)
	if err != nil {
		return refuse(err)
	}
	if target.Image.Kind != "regular" {
		return refuse(errors.New("the alias target is not a regular file"))
	}
	again, err := sampleRooted(ops, dirfd, link)
	if err != nil {
		return refuse(err)
	}
	if again.Image.Kind != "symlink" || again.Image.Link == nil || *again.Image.Link != text ||
		again.Entry == nil || *again.Entry != *first.Entry {
		return refuse(errors.New("the alias changed while its target was read"))
	}
	return rootedAlias{Link: first, Target: target}, nil
}

// checkBackupLink requires the sampled backup entry got to be the prescribed inode want: a regular file with the same
// device and inode number. A link count, a size or a digest that merely agrees is not evidence; anything else is a path
// refusal.
func checkBackupLink(want privateNodeID, got rootedSample) error {
	if got.Image.Kind != "regular" || got.Entry == nil || got.Entry.ID != want {
		return newObserveRefusal("path", errors.New("the backup is not the prescribed inode"))
	}
	return nil
}

// procIdentity is one sample of a process's identity: PID, birth in clock ticks, real UID, unified cgroup path, and
// the device and inode of its network namespace and of its executable.
type procIdentity struct {
	PID    int32
	Birth  uint64
	UID    uint32
	Cgroup string
	Netns  privateNodeID
	Exe    privateNodeID
}

// procReadOps are the procfs operations of one process sample. Open opens /proc/PID as a directory; ReadAt reads a
// small file below it; StatAt stats an entry below it, following the entry (ns/net and exe name their namespace and
// executable); Close closes a descriptor Open returned. The observer uses the unix system calls; rows wrap them to
// change what a chosen read sees.
type procReadOps struct {
	Open   func(pid int) (int, error)
	ReadAt func(dirfd int, name string) ([]byte, error)
	StatAt func(dirfd int, name string) (privateNodeID, error)
	Close  func(fd int) error
}

// observerProcOps are the procfs operations the observer reads a process's cgroup and stat files with: Open opens
// /proc/PID as a directory, ReadAt reads a whole file below it, StatAt stats an entry below it following it, and Close
// closes a descriptor Open returned. Rows replace them for their own duration.
var observerProcOps = procReadOps{
	Open: func(pid int) (int, error) {
		return unix.Open("/proc/"+strconv.Itoa(pid), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	},
	ReadAt: func(dirfd int, name string) ([]byte, error) {
		fd, err := unix.Openat(dirfd, name, unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			return nil, err
		}
		f := os.NewFile(uintptr(fd), name)
		defer func() { _ = f.Close() }()
		data, err := io.ReadAll(io.LimitReader(f, observeMaxProcEntry+1))
		if err != nil {
			return nil, err
		}
		if len(data) > observeMaxProcEntry {
			return nil, errors.New("a procfs entry is over its limit")
		}
		return data, nil
	},
	StatAt: func(dirfd int, name string) (privateNodeID, error) {
		var st unix.Stat_t
		if err := unix.Fstatat(dirfd, name, &st, 0); err != nil {
			return privateNodeID{}, err
		}
		return privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino}, nil
	},
	Close: unix.Close,
}

// observeMaxProcEntry bounds one procfs file the observer reads, such as stat, status or cgroup.
const observeMaxProcEntry = 64 << 10

// readProcEntry reads the file name below /proc/pid through observerProcOps, closing the directory it opens.
func readProcEntry(pid int, name string) ([]byte, error) {
	dirfd, err := observerProcOps.Open(pid)
	if err != nil {
		return nil, err
	}
	defer func() { _ = observerProcOps.Close(dirfd) }()
	return observerProcOps.ReadAt(dirfd, name)
}

// sampleProcIdentity samples pid through one directory ops opens, so every field comes from the same process: birth
// is read from stat first and again last, and the two must agree. A process that does not exist, cannot be read, or
// is replaced while it is read is an identity refusal. The opened directory is closed exactly once.
func sampleProcIdentity(ops procReadOps, pid int) (procIdentity, error) {
	refuse := func(err error) (procIdentity, error) {
		return procIdentity{}, asObserveRefusal("identity", err)
	}
	if pid <= 0 {
		return refuse(errors.New("not a process id"))
	}
	dirfd, err := ops.Open(pid)
	if err != nil {
		return refuse(fmt.Errorf("open the process: %w", err))
	}
	defer func() { _ = ops.Close(dirfd) }()
	birth := func() (uint64, error) {
		data, err := ops.ReadAt(dirfd, "stat")
		if err != nil {
			return 0, fmt.Errorf("read the process stat: %w", err)
		}
		return parseProcStatBirth(data, pid)
	}
	first, err := birth()
	if err != nil {
		return refuse(err)
	}
	status, err := ops.ReadAt(dirfd, "status")
	if err != nil {
		return refuse(fmt.Errorf("read the process status: %w", err))
	}
	uid, err := parseProcStatusUID(status)
	if err != nil {
		return refuse(err)
	}
	cgroups, err := ops.ReadAt(dirfd, "cgroup")
	if err != nil {
		return refuse(fmt.Errorf("read the process cgroup: %w", err))
	}
	cgroup, err := parseUnifiedCgroup(cgroups)
	if err != nil {
		return refuse(err)
	}
	netns, err := ops.StatAt(dirfd, "ns/net")
	if err != nil {
		return refuse(fmt.Errorf("stat the network namespace: %w", err))
	}
	exe, err := ops.StatAt(dirfd, "exe")
	if err != nil {
		return refuse(fmt.Errorf("stat the executable: %w", err))
	}
	last, err := birth()
	if err != nil {
		return refuse(err)
	}
	if first != last {
		return refuse(errors.New("the process was replaced while it was sampled"))
	}
	return procIdentity{PID: int32(pid), Birth: first, UID: uid, Cgroup: cgroup, Netns: netns, Exe: exe}, nil
}

// parseProcStatBirth returns the start time, in clock ticks, of the /proc/PID/stat line data of process pid.
func parseProcStatBirth(data []byte, pid int) (uint64, error) {
	head, rest, ok := strings.Cut(string(data), " (")
	if !ok || head != strconv.Itoa(pid) {
		return 0, errors.New("the process stat names another process")
	}
	_, after, ok := strings.CutLast(rest, ")")
	if !ok {
		return 0, errors.New("malformed process stat")
	}
	fields := strings.Fields(after)
	if len(fields) < 20 {
		return 0, errors.New("short process stat")
	}
	birth, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return 0, errors.New("malformed process start time")
	}
	return birth, nil
}

// parseProcStatusUID returns the real UID of the /proc/PID/status data.
func parseProcStatusUID(data []byte) (uint32, error) {
	for line := range strings.SplitSeq(string(data), "\n") {
		rest, ok := strings.CutPrefix(line, "Uid:")
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			break
		}
		uid, err := strconv.ParseUint(fields[0], 10, 32)
		if err != nil {
			break
		}
		return uint32(uid), nil
	}
	return 0, errors.New("the process status has no real uid")
}

// parseUnifiedCgroup returns the one unified ("0::") cgroup path of the /proc/PID/cgroup data.
func parseUnifiedCgroup(data []byte) (string, error) {
	var found []string
	for line := range strings.SplitSeq(strings.TrimSuffix(string(data), "\n"), "\n") {
		if p, ok := strings.CutPrefix(line, "0::"); ok {
			found = append(found, p)
		}
	}
	if len(found) != 1 || !strings.HasPrefix(found[0], "/") || path.Clean(found[0]) != found[0] {
		return "", errors.New("no single canonical unified cgroup path")
	}
	return found[0], nil
}

// sampleUnitMembers samples every PID that the cgroup.procs bytes list, in order, with sample. procs must be
// LF-terminated lines of positive decimal PIDs, at most maxMembers of them, and each sample must name the PID it was
// asked for. A malformed list, too many members, or a listed member that sample cannot read or that comes back as
// another process is an identity refusal: a member is never dropped.
func sampleUnitMembers(procs []byte, maxMembers int, sample func(pid int) (procIdentity, error)) ([]procIdentity, error) {
	refuse := func(err error) ([]procIdentity, error) {
		return nil, asObserveRefusal("identity", err)
	}
	if len(procs) == 0 {
		return []procIdentity{}, nil
	}
	body, ok := bytes.CutSuffix(procs, []byte{'\n'})
	if !ok {
		return refuse(errors.New("the member list is not LF-terminated"))
	}
	// The member count is checked before the list is split or any member is sampled.
	if count := bytes.Count(body, []byte{'\n'}) + 1; count > maxMembers {
		return refuse(fmt.Errorf("the unit lists %d members, over its limit of %d", count, maxMembers))
	}
	lines := strings.Split(string(body), "\n")
	members := make([]procIdentity, 0, len(lines))
	for _, line := range lines {
		if line == "" || strings.Trim(line, "0123456789") != "" || line[0] == '0' {
			return refuse(errors.New("a member line is not a positive decimal pid"))
		}
		pid, err := strconv.Atoi(line)
		if err != nil {
			return refuse(errors.New("a member pid is out of range"))
		}
		id, err := sample(pid)
		if err != nil {
			return refuse(fmt.Errorf("sample a listed member: %w", err))
		}
		if int(id.PID) != pid {
			return refuse(errors.New("a member sample names another process"))
		}
		members = append(members, id)
	}
	return members, nil
}

// checkPinnedIdentity requires a later sample now of an already sampled process to equal pinned in PID, birth, UID,
// cgroup, network namespace and executable. It is a consistency recheck between samples, not an admission. Any
// difference is an identity refusal.
func checkPinnedIdentity(pinned, now procIdentity) error {
	if pinned != now {
		return newObserveRefusal("identity", errors.New("the process is not the pinned process"))
	}
	return nil
}

// imageFile is an opened executable image: its descriptor, for its stat, and positional reads of its bytes.
type imageFile interface {
	Fd() uintptr
	ReadAt(p []byte, off int64) (int, error)
}

// imageDigests measures executable images and reuses a digest only for an image whose identity is unchanged.
type imageDigests struct {
	mu      sync.Mutex
	digests map[imageIdentity]string
}

// imageIdentity is what an executable image's digest is reused for: its device, inode, size, modification time and
// change time.
type imageIdentity struct {
	dev, ino     uint64
	size         int64
	mtime, ctime unix.Timespec
}

// observeMaxImageDigests bounds the digest cache; a full cache is emptied before the next digest is kept.
const observeMaxImageDigests = 64

// newImageDigests returns an empty cache.
func newImageDigests() *imageDigests {
	return &imageDigests{digests: make(map[imageIdentity]string)}
}

// measure returns the hex SHA-256 digest of the executable image f, the image of process pid. An image larger than
// 512 MiB is an identity refusal before any byte is read. A digest is reused, without reading f, only when f's device,
// inode, size, modification time and change time equal those of the image it was measured on; it is never keyed by
// pid. An image whose stat changes while it is hashed is an identity refusal and is not cached.
func (c *imageDigests) measure(pid int, f imageFile) (string, error) {
	refuse := func(err error) (string, error) {
		return "", newObserveRefusal("identity", fmt.Errorf("image of process %d: %w", pid, err))
	}
	stat := func() (imageIdentity, error) {
		var st unix.Stat_t
		if err := unix.Fstat(int(f.Fd()), &st); err != nil {
			return imageIdentity{}, err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG {
			return imageIdentity{}, errors.New("not a regular file")
		}
		return imageIdentity{dev: uint64(st.Dev), ino: st.Ino, size: st.Size, mtime: st.Mtim, ctime: st.Ctim}, nil
	}
	id, err := stat()
	if err != nil {
		return refuse(err)
	}
	if id.size < 0 || id.size > observeMaxBinaryFile {
		return refuse(errors.New("the image is over its size limit"))
	}
	c.mu.Lock()
	digest, ok := c.digests[id]
	c.mu.Unlock()
	if ok {
		return digest, nil
	}
	h := sha256.New()
	buf := make([]byte, readChunk)
	var off int64
	for {
		n, err := f.ReadAt(buf, off)
		off += int64(n)
		if off > id.size {
			return refuse(errors.New("the image grew while it was hashed"))
		}
		_, _ = h.Write(buf[:n])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return refuse(err)
		}
		if n == 0 {
			return refuse(io.ErrNoProgress)
		}
	}
	again, err := stat()
	if err != nil {
		return refuse(err)
	}
	if off != id.size || again != id {
		return refuse(errors.New("the image changed while it was hashed"))
	}
	digest = hex.EncodeToString(h.Sum(nil))
	c.mu.Lock()
	if c.digests == nil || len(c.digests) >= observeMaxImageDigests {
		c.digests = make(map[imageIdentity]string)
	}
	c.digests[id] = digest
	c.mu.Unlock()
	return digest, nil
}
