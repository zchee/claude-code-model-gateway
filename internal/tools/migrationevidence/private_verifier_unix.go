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

//go:build linux || darwin

package main

import (
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

func loadPrivateObservation(source observationSource, expectedRevision string) (privateObservation, error) {
	var obs privateObservation
	if source.root == nil || !isGitID(source.revision) || source.revision != expectedRevision ||
		source.runID == 0 || source.attempt == 0 || source.stageIno == 0 || !isDigest(source.recipeDigest) {
		return obs, errors.New("invalid observation source context")
	}
	err := privateBorrow(source.root, func(dirfd int) error {
		var st unix.Stat_t
		if err := unix.Fstat(dirfd, &st); err != nil {
			return fmt.Errorf("examine observation root: %w", err)
		}
		if uint32(st.Mode)&unix.S_IFMT != unix.S_IFDIR || uint32(st.Mode)&0o7777 != 0o700 || st.Uid != source.observerUID {
			return errors.New("observation root custody check failed")
		}
		if err := listExactDirNames(dirfd, privateStreamFiles, ""); err != nil {
			return err
		}

		metaBudget := int64(privateMaxMetaBytes)
		origRaw, err := readOwnedRegularAt(dirfd, privateOriginalName, source.observerUID, int64(maxRecordBytes+1), &metaBudget)
		if err != nil {
			return err
		}
		obs.original, err = parsePrivateOriginal(origRaw)
		if err != nil {
			return err
		}
		switch {
		case obs.original.Revision != source.revision,
			obs.original.RunID != source.runID,
			obs.original.Attempt != source.attempt,
			obs.original.StageDev != source.stageDev,
			obs.original.StageIno != source.stageIno,
			obs.original.Recipe != source.recipeDigest:
			return errors.New("bootstrap original disagrees with observation source binding")
		}

		readStream := func(name string) ([]byte, error) {
			return readOwnedRegularAt(dirfd, name, source.observerUID, int64(privateMaxMetaBytes), &metaBudget)
		}
		var raw []byte
		if raw, err = readStream(privateSlotsName); err != nil {
			return err
		}
		if obs.slots, err = decodeObservationLines(raw, parsePrivateSlotRecord); err != nil {
			return err
		}
		if raw, err = readStream(privateOperationsName); err != nil {
			return err
		}
		if obs.operations, err = decodeObservationLines(raw, parsePrivateOperationRecord); err != nil {
			return err
		}
		if raw, err = readStream(privateImagesName); err != nil {
			return err
		}
		if obs.images, err = decodeObservationLines(raw, parsePrivateImageRecord); err != nil {
			return err
		}
		if raw, err = readStream(privateHooksName); err != nil {
			return err
		}
		if obs.hooks, err = decodeObservationLines(raw, parsePrivateHookRecord); err != nil {
			return err
		}
		if raw, err = readStream(privateEffectsName); err != nil {
			return err
		}
		if obs.effects, err = decodeObservationLines(raw, parsePrivateEffectRecord); err != nil {
			return err
		}
		if raw, err = readStream(privateStatesName); err != nil {
			return err
		}
		if obs.states, err = decodeObservationLines(raw, parsePrivateStateRecord); err != nil {
			return err
		}
		if raw, err = readOwnedRegularAt(dirfd, privateContainmentName, source.observerUID, int64(maxRecordBytes+1), &metaBudget); err != nil {
			return err
		}
		if obs.containment, err = parsePrivateContainmentRecord(raw); err != nil {
			return err
		}
		if obs.containment.Loss != 0 {
			return errors.New("nonzero containment observation loss")
		}
		if raw, err = readOwnedRegularAt(dirfd, privateProjectionName, source.observerUID, int64(maxRecordBytes+1), &metaBudget); err != nil {
			return err
		}
		if obs.projection, err = parsePrivateProjectionRecord(raw); err != nil {
			return err
		}
		if obs.projection.Loss != 0 {
			return errors.New("nonzero projection observation loss")
		}

		blobs, err := loadOwnedObjects(dirfd, source.observerUID)
		if err != nil {
			return err
		}
		obs.blobs = blobs
		refs := collectObservationRefs(obs.operations, obs.images, obs.hooks, obs.effects, obs.states)
		return checkPrivateObjects(refs, obs.blobs)
	})
	if err != nil {
		return privateObservation{}, err
	}
	return obs, nil
}

func loadOwnedObjects(rootFD int, owner uint32) (map[string][]byte, error) {
	objFD, err := openat(rootFD, privateObjectsDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open objects dir: %w", err)
	}
	defer func() { _ = unix.Close(objFD) }()

	var st unix.Stat_t
	if err := unix.Fstat(objFD, &st); err != nil {
		return nil, fmt.Errorf("stat objects dir: %w", err)
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFDIR || uint32(st.Mode)&0o7777 != 0o700 || st.Uid != owner {
		return nil, errors.New("objects dir custody check failed")
	}

	lfd, err := openat(objFD, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("list objects dir: %w", err)
	}
	list := os.NewFile(uintptr(lfd), "objects")
	defer func() { _ = list.Close() }()

	blobs := make(map[string][]byte)
	blobBudget := int64(privateMaxTotalBlobs)
	for {
		names, err := list.Readdirnames(listBatch)
		for _, digest := range names {
			if len(blobs) >= privateMaxObjects {
				return nil, errors.New("too many private objects")
			}
			if !isDigest(digest) {
				return nil, errors.New("unexpected non-digest entry in objects dir")
			}
			data, rerr := readOwnedRegularAt(objFD, digest, owner, int64(privateMaxObjectBytes), &blobBudget)
			if rerr != nil {
				return nil, rerr
			}
			blobs[digest] = data
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read objects dir: %w", err)
		}
	}
	return blobs, nil
}

func readOwnedRegularAt(dirfd int, name string, owner uint32, maxFileBytes int64, budget *int64) ([]byte, error) {
	fd, st, err := openRegularAt(dirfd, name)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	defer func() { _ = unix.Close(fd) }()

	mode := uint32(st.Mode)
	if st.Uid != owner || uint64(st.Nlink) != 1 || mode&0o7777 != 0o600 {
		return nil, fmt.Errorf("%s failed ownership, mode, or link check", name)
	}
	if st.Size < 0 || st.Size > maxFileBytes || st.Size > *budget {
		return nil, fmt.Errorf("%s size exceeds bound", name)
	}
	*budget -= st.Size

	data := make([]byte, 0, st.Size)
	chunk := make([]byte, min(readChunk, int(max(st.Size, 1))))
	remaining := st.Size
	for remaining > 0 {
		want := min(int64(len(chunk)), remaining)
		n, err := privateRetry(func() (int, error) { return unix.Read(fd, chunk[:want]) })
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		if n == 0 {
			return nil, fmt.Errorf("%s shorter than reported size", name)
		}
		data = append(data, chunk[:n]...)
		remaining -= int64(n)
	}
	var tail [1]byte
	n, err := privateRetry(func() (int, error) { return unix.Read(fd, tail[:]) })
	if err != nil {
		return nil, fmt.Errorf("read %s tail: %w", name, err)
	}
	if n != 0 {
		return nil, fmt.Errorf("%s grew during read", name)
	}
	return data, nil
}

func listExactDirNames(dirfd int, required []string, optional string) error {
	lfd, err := openat(dirfd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return errors.New("directory cannot be listed")
	}
	list := os.NewFile(uintptr(lfd), "dir")
	defer func() { _ = list.Close() }()

	seen := make(map[string]bool, len(required))
	for {
		names, err := list.Readdirnames(listBatch)
		for _, name := range names {
			switch {
			case slices.Contains(required, name):
				if seen[name] {
					return fmt.Errorf("duplicate entry %s", name)
				}
				seen[name] = true
			case optional != "" && name == optional:
			default:
				return fmt.Errorf("unexpected directory entry %s", name)
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return errors.New("directory listing failed")
		}
	}
	if len(seen) != len(required) {
		return errors.New("required entry missing from directory")
	}
	return nil
}

// The production bounds of one candidate file during verification.
const (
	candidateMaxFileBytes = 32 << 20
	candidateMaxFileRows  = 1 << 16
)

// defaultCandidateReadBounds returns the production bounds of each candidate file and the read(2) system call.
func defaultCandidateReadBounds() candidateReadBounds {
	return candidateReadBounds{fileBytes: candidateMaxFileBytes, fileRows: candidateMaxFileRows, read: unix.Read, nameID: candidateNameID}
}

// candidateNameID returns the device and inode of name below dirfd from fstatat(2) without following a link.
func candidateNameID(dirfd int, name string) (dev, ino uint64, err error) {
	var st unix.Stat_t
	if err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return 0, 0, err
	}
	return uint64(st.Dev), st.Ino, nil
}

// readCandidatesForVerify reads and checks the six candidates of evidenceDir, each through bounds, and returns the
// still open evidence directory, the decoded evidence and the digest of the go-test lines.
func readCandidatesForVerify(evidenceDir, revision string, bounds candidateReadBounds) (*os.File, *evidence, string, error) {
	if !cleanAbsolute(evidenceDir) || !isGitID(revision) {
		return nil, nil, "", errors.New("invalid evidence path or revision")
	}
	evfd, err := openDirectory(evidenceDir)
	if err != nil {
		return nil, nil, "", err
	}
	evFile := os.NewFile(uintptr(evfd), "evidence")
	keepOpen := false
	defer func() {
		if !keepOpen {
			_ = evFile.Close()
		}
	}()

	if err := checkPrivate(evfd); err != nil {
		return nil, nil, "", err
	}
	if err := listExactDirNames(evfd, candidateFiles[:], privateStatusName); err != nil {
		return nil, nil, "", err
	}

	ev := &evidence{}
	goTestHash := sha256.New()
	for _, name := range candidateFiles {
		if err := readCandidateBounded(evfd, name, bounds, func(n string, line int, data []byte) error {
			if n == goTestFile {
				_, _ = goTestHash.Write(data)
				_, _ = goTestHash.Write([]byte{'\n'})
			}
			return ev.add(n, line, data)
		}); err != nil {
			return nil, nil, "", err
		}
	}
	if err := ev.check(revision); err != nil {
		return nil, nil, "", err
	}
	keepOpen = true
	return evFile, ev, hex.EncodeToString(goTestHash.Sum(nil)), nil
}

// syncDirectory syncs the borrowed directory dir through ops.syncDir.
func syncDirectory(dir *os.File, ops privateStatusOps) error {
	return privateBorrow(dir, func(dirfd int) error {
		_, err := privateRetry(func() (int, error) { return 0, ops.syncDir(dirfd) })
		return err
	})
}

const (
	observerFDEnv = "MIGRATION_EVIDENCE_OBSERVATION_FD"
	oracleFDEnv   = "MIGRATION_EVIDENCE_ORACLE_FD"
)

// privateOraclePayload carries the out-of-band source binding and expected verification oracle from the host
// observer to verify over an inherited descriptor.
type privateOraclePayload struct {
	Schema               uint64 `json:"schema"`
	RunID                uint64 `json:"runId"`
	Attempt              uint64 `json:"attempt"`
	StageDev             uint64 `json:"stageDev"`
	StageIno             uint64 `json:"stageIno"`
	RecipeDigest         string `json:"recipeDigest"`
	ObserverUID          uint32 `json:"observerUid"`
	ExpectedServiceUID   uint32 `json:"expectedServiceUid"`
	ExpectedRunner       string `json:"expectedRunner"`
	ExpectedOS           string `json:"expectedOs"`
	ExpectedGo           string `json:"expectedGo"`
	ExpectedNode         string `json:"expectedNode"`
	ExpectedAjv          string `json:"expectedAjv"`
	ExpectedSourceCommit string `json:"expectedSourceCommit"`
	ExpectedSourceTree   string `json:"expectedSourceTree"`
	ExpectedPluginTree   string `json:"expectedPluginTree"`
	ExpectedPackage      string `json:"expectedPackage"`
	ExpectedUnit         string `json:"expectedUnit"`
	ExpectedFilterDigest string `json:"expectedFilterDigest"`
	MinProjectionRows    uint64 `json:"minProjectionRows"`
}

func runVerifyFromEnv(inv invocation, stderr io.Writer) int {
	obsEnv := os.Getenv(observerFDEnv)
	oracleEnv := os.Getenv(oracleFDEnv)
	if obsEnv == "" || oracleEnv == "" {
		refuse(stderr, "the independent checks of the stage are not available; nothing is verified")
		return statusRefused
	}
	obsFD, err1 := parseInheritedFD(obsEnv)
	oracleFD, err2 := parseInheritedFD(oracleEnv)
	if err1 != nil || err2 != nil || obsFD == oracleFD {
		refuse(stderr, "the independent checks of the stage are not available; nothing is verified")
		return statusRefused
	}
	return runVerifyWithDescriptors(inv, obsFD, oracleFD, stderr)
}

func parseInheritedFD(raw string) (int, error) {
	if raw == "" || !allDigits(raw) {
		return -1, errors.New("not a file descriptor")
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 3 {
		return -1, errors.New("file descriptor out of range")
	}
	return n, nil
}

// privateOracleTimeout is the production bound on the wait for the oracle payload and its end of file.
const privateOracleTimeout = 10 * time.Second

// oracleReadBound bounds the read of the verification oracle from its inherited descriptor.
type oracleReadBound struct {
	// limit is the largest payload accepted, in bytes.
	limit int
	// timeout is the longest wait for the payload and its end of file.
	timeout time.Duration
	// now reads the monotonic clock the wait is measured on; nil is the caller's default clock.
	now func() time.Time
	// waitReady waits at most remaining for fd to become readable and reports whether it did; nil is the caller's
	// default wait.
	waitReady func(fd int, remaining time.Duration) (bool, error)
}

// readOracle reads the oracle payload from fd, an owned duplicate of the inherited descriptor, through its end of
// file. One budget of bound.timeout, measured on bound.now from a single start taken before the first input
// operation (the discovery of a regular file's offset included), covers the whole read, and its deadline is
// exclusive. The time left is checked before every wait, and the deadline again when the wait returns, so readiness
// observed at or after it never starts a read; it is checked again when each read returns, before any progress or
// end of file is accepted. A wait that reports not ready is followed by another wait with only what remains, never by
// a read, and neither readiness, a read nor a partial payload renews the budget. It refuses an empty payload, more
// than bound.limit bytes, a read or wait error and a deadline reached before end of file is accepted, whatever it has
// read by then, a complete valid document included. Reaching the limit is not end of file. A nil bound.now or
// bound.waitReady is the monotonic clock or poll(2). The deadline bounds which observations are accepted, not how long
// a system call takes to return: a late wait or read is refused when it returns, and no reader is left behind to
// enforce a return time.
//
// The descriptor and its open file description belong to the caller: no file status flag is changed, and a regular
// file is read with pread(2) from the offset it had on entry, so the caller's offset is not moved either. Readiness
// of a regular file does not bound the file system's service time. A pipe is read with read(2) on a readiness answer;
// that read cannot block indefinitely only under conditions the caller establishes for the whole read (see
// runVerifyWithDescriptors).
func readOracle(fd int, regular bool, bound oracleReadBound) ([]byte, error) {
	now, waitReady := bound.now, bound.waitReady
	if now == nil {
		now = time.Now
	}
	if waitReady == nil {
		waitReady = pollReadable
	}
	if bound.limit <= 0 || bound.timeout <= 0 {
		return nil, errors.New("no oracle bound")
	}
	start := now()
	expired := func() bool { return now().Sub(start) >= bound.timeout }
	errDeadline := errors.New("oracle has no accepted end of file within its budget")
	var base int64
	if regular {
		off, err := unix.Seek(fd, 0, io.SeekCurrent)
		if err != nil {
			return nil, errors.New("oracle offset cannot be read")
		}
		if expired() {
			return nil, errDeadline
		}
		base = off
	}
	buf := make([]byte, bound.limit+1)
	got := 0
	for {
		remaining := bound.timeout - now().Sub(start)
		if remaining <= 0 {
			return nil, errDeadline
		}
		ready, err := waitReady(fd, remaining)
		if err != nil {
			return nil, errors.New("oracle readiness cannot be awaited")
		}
		if expired() {
			return nil, errDeadline
		}
		if !ready {
			continue
		}
		var n int
		if regular {
			n, err = unix.Pread(fd, buf[got:], base+int64(got))
		} else {
			n, err = unix.Read(fd, buf[got:])
		}
		if expired() {
			return nil, errDeadline
		}
		switch {
		case errors.Is(err, unix.EINTR), errors.Is(err, unix.EAGAIN):
			continue
		case err != nil:
			return nil, errors.New("oracle cannot be read")
		case n == 0:
			if got == 0 {
				return nil, errors.New("oracle is empty")
			}
			return buf[:got], nil
		}
		if got += n; got > bound.limit {
			return nil, errors.New("oracle exceeds its byte limit")
		}
	}
}

// pollReadable waits at most remaining for fd to become readable through poll(2). End of file and an error condition
// count as readable, since a read then returns at once. An interrupted wait reports not ready.
func pollReadable(fd int, remaining time.Duration) (bool, error) {
	ms := int((remaining + time.Millisecond - 1) / time.Millisecond)
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(fds, ms)
	if errors.Is(err, unix.EINTR) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if fds[0].Revents&unix.POLLNVAL != 0 {
		return false, errors.New("not an open descriptor")
	}
	return n > 0 && fds[0].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) != 0, nil
}

// runVerifyWithDescriptors verifies with the observation directory and the oracle handed over as the inherited
// descriptor numbers obsFD and oracleFD. It never closes, retains or changes the status flags of either number; it
// works only on close-on-exec duplicates of its own, closed on every return. The caller establishes, and this function
// does not check:
//   - both numbers are distinct and stay open, bound to the intended open file descriptions, until both duplicates are
//     acquired; a caller that cannot keep that lifetime must not hand them off;
//   - when the oracle is a pipe, that for the whole read this call is its single consumer, no new writer opens the
//     stream after its end of file, and nothing changes the descriptor's shared status flags; a caller that cannot
//     establish these conditions must not hand over a pipe;
//   - the publication precondition of verifyFullPrivate on the evidence directory.
func runVerifyWithDescriptors(inv invocation, obsFD, oracleFD int, stderr io.Writer) int {
	return runVerifyWithDescriptorsBounded(inv, obsFD, oracleFD, oracleReadBound{limit: collectOutputLimit, timeout: privateOracleTimeout}, stderr)
}

// runVerifyWithDescriptorsBounded is runVerifyWithDescriptors with the bound of the oracle read passed in.
func runVerifyWithDescriptorsBounded(inv invocation, obsFD, oracleFD int, bound oracleReadBound, stderr io.Writer) int {
	// The examination of the borrowed numbers decides only whether they are available. Both are examined before either
	// duplicate exists, so a duplicate cannot take a closed number and make it look available. The resources the
	// verification uses are validated on the duplicates below.
	var obsSt, orSt unix.Stat_t
	if err := unix.Fstat(obsFD, &obsSt); err != nil {
		refuse(stderr, "the independent checks of the stage are not available; nothing is verified")
		return statusRefused
	}
	if err := unix.Fstat(oracleFD, &orSt); err != nil {
		refuse(stderr, "the independent checks of the stage are not available; nothing is verified")
		return statusRefused
	}

	dupObs, err := unix.FcntlInt(uintptr(obsFD), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}
	obsRoot := os.NewFile(uintptr(dupObs), "observation")
	defer func() { _ = obsRoot.Close() }()

	dupOracle, err := unix.FcntlInt(uintptr(oracleFD), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}
	defer func() { _ = unix.Close(dupOracle) }()

	uid := uint32(os.Geteuid())
	if err := unix.Fstat(dupObs, &obsSt); err != nil ||
		uint32(obsSt.Mode)&unix.S_IFMT != unix.S_IFDIR || uint32(obsSt.Mode)&0o7777 != 0o700 || obsSt.Uid != uid {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}
	if err := unix.Fstat(dupOracle, &orSt); err != nil {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}
	orType := uint32(orSt.Mode) & unix.S_IFMT
	if (orType != unix.S_IFIFO && orType != unix.S_IFREG) || orSt.Uid != uid {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}

	rawOracle, err := readOracle(dupOracle, orType == unix.S_IFREG, bound)
	if err != nil {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}
	var payload privateOraclePayload
	if err := json.Unmarshal(rawOracle, &payload, json.RejectUnknownMembers(true)); err != nil {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}
	if payload.Schema != 1 || payload.RunID == 0 || payload.Attempt == 0 || payload.StageIno == 0 ||
		payload.ObserverUID != uid || payload.ExpectedServiceUID == 0 ||
		!isDigest(payload.RecipeDigest) || !isDigest(payload.ExpectedFilterDigest) ||
		!isGitID(payload.ExpectedSourceCommit) || !isGitID(payload.ExpectedSourceTree) || !isGitID(payload.ExpectedPluginTree) ||
		payload.ExpectedPackage != rehearsalPackage || payload.MinProjectionRows < privateMinFilterRows {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}

	stageFD, err := openDirectory(inv.stage)
	if err != nil {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}
	defer func() { _ = unix.Close(stageFD) }()
	var stageSt unix.Stat_t
	if err := unix.Fstat(stageFD, &stageSt); err != nil {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}
	if uint64(stageSt.Dev) != payload.StageDev || stageSt.Ino != payload.StageIno {
		refuse(stderr, privateClassInvalidSource)
		return statusRefused
	}

	source := observationSource{
		root:         obsRoot,
		revision:     inv.revision,
		runID:        payload.RunID,
		attempt:      payload.Attempt,
		stageDev:     payload.StageDev,
		stageIno:     payload.StageIno,
		recipeDigest: payload.RecipeDigest,
		observerUID:  payload.ObserverUID,
	}
	oracle := privateOracle{
		ExpectedServiceUID:   payload.ExpectedServiceUID,
		ExpectedRunner:       payload.ExpectedRunner,
		ExpectedOS:           payload.ExpectedOS,
		ExpectedGo:           payload.ExpectedGo,
		ExpectedNode:         payload.ExpectedNode,
		ExpectedAjv:          payload.ExpectedAjv,
		ExpectedSourceCommit: payload.ExpectedSourceCommit,
		ExpectedSourceTree:   payload.ExpectedSourceTree,
		ExpectedPluginTree:   payload.ExpectedPluginTree,
		ExpectedPackage:      payload.ExpectedPackage,
		ExpectedUnit:         payload.ExpectedUnit,
		ExpectedFilterDigest: payload.ExpectedFilterDigest,
		MinProjectionRows:    payload.MinProjectionRows,
	}
	return verifyFullPrivate([]string{operationVerify, inv.evidence, inv.revision, inv.stage}, source, oracle, io.Discard, stderr)
}
