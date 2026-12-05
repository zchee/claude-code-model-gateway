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
	"context"
	"io"
	"net"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// observerHealthDial opens the observer's health connection to 127.0.0.1:port inside the network namespace netnsFD
// names. The observer uses dialInNetns; rows that cannot enter a namespace replace it for their own duration.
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
	return healthProbe{}, errObserveNotImplemented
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
	return rootedSample{}, errObserveNotImplemented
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
	return rootedAlias{}, errObserveNotImplemented
}

// checkBackupLink requires the sampled backup entry got to be the prescribed inode want: a regular file with the same
// device and inode number. A link count, a size or a digest that merely agrees is not evidence; anything else is a path
// refusal.
func checkBackupLink(want privateNodeID, got rootedSample) error {
	return errObserveNotImplemented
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
		return io.ReadAll(f)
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
	return procIdentity{}, errObserveNotImplemented
}

// sampleUnitMembers samples every PID that the cgroup.procs bytes list, in order, with sample. procs must be
// LF-terminated lines of positive decimal PIDs, at most maxMembers of them, and each sample must name the PID it was
// asked for. A malformed list, too many members, or a listed member that sample cannot read or that comes back as
// another process is an identity refusal: a member is never dropped.
func sampleUnitMembers(procs []byte, maxMembers int, sample func(pid int) (procIdentity, error)) ([]procIdentity, error) {
	return nil, errObserveNotImplemented
}

// checkPinnedIdentity requires a later sample now of an already sampled process to equal pinned in PID, birth, UID,
// cgroup, network namespace and executable. It is a consistency recheck between samples, not an admission. Any
// difference is an identity refusal.
func checkPinnedIdentity(pinned, now procIdentity) error {
	return errObserveNotImplemented
}

// imageFile is an opened executable image: its descriptor, for its stat, and positional reads of its bytes.
type imageFile interface {
	Fd() uintptr
	ReadAt(p []byte, off int64) (int, error)
}

// imageDigests measures executable images and reuses a digest only for an image whose identity is unchanged.
type imageDigests struct{}

// newImageDigests returns an empty cache.
func newImageDigests() *imageDigests {
	return &imageDigests{}
}

// measure returns the hex SHA-256 digest of the executable image f, the image of process pid. An image larger than
// 512 MiB is an identity refusal before any byte is read. A digest is reused, without reading f, only when f's device,
// inode, size, modification time and change time equal those of the image it was measured on; it is never keyed by
// pid. An image whose stat changes while it is hashed is an identity refusal and is not cached.
func (c *imageDigests) measure(pid int, f imageFile) (string, error) {
	return "", errObserveNotImplemented
}
