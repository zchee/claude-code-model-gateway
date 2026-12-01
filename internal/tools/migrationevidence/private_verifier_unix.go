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
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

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

func readCandidatesForVerify(evidenceDir, revision string) (*os.File, *evidence, string, error) {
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
		if err := readCandidate(evfd, name, func(n string, line int, data []byte) error {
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

func syncDirectory(dir *os.File) error {
	return privateBorrow(dir, func(dirfd int) error {
		_, err := privateRetry(func() (int, error) { return 0, unix.Fsync(dirfd) })
		return err
	})
}
