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

//go:build process && linux

package login_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	loginProxyTLinuxChildrenRetries    = 5
	loginProxyTLinuxChildrenRetryPause = 10 * time.Millisecond
)

func loginProxyTDirectChildPIDs() ([]int, error) {
	var unstableErr error
	for attempt := range loginProxyTLinuxChildrenRetries {
		tids1, pids1, err := loginProxyTLinuxChildrenSnapshot()
		if err == nil {
			var tids2, pids2 []int
			tids2, pids2, err = loginProxyTLinuxChildrenSnapshot()
			if err == nil {
				switch {
				case !slices.Equal(tids1, tids2):
					unstableErr = errors.New("unstable thread set during direct child observation")
				case !slices.Equal(pids1, pids2):
					unstableErr = errors.New("unstable direct child set during observation")
				default:
					return pids1, nil
				}
			}
		}
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				return nil, err
			}
			unstableErr = fmt.Errorf("unstable thread set during direct child observation: %w", err)
		}
		if attempt+1 < loginProxyTLinuxChildrenRetries {
			timer := time.NewTimer(loginProxyTLinuxChildrenRetryPause)
			<-timer.C
			timer.Stop()
		}
	}
	return nil, unstableErr
}

func loginProxyTLinuxChildrenSnapshot() ([]int, []int, error) {
	entries, err := os.ReadDir("/proc/self/task")
	if err != nil {
		return nil, nil, err
	}
	if len(entries) == 0 {
		return nil, nil, errors.New("empty /proc/self/task listing")
	}
	tids := make([]int, 0, len(entries))
	tidSeen := make(map[int]struct{}, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		tid, err := strconv.Atoi(name)
		if err != nil || tid <= 0 || strconv.Itoa(tid) != name {
			return nil, nil, fmt.Errorf("malformed task entry %q in /proc/self/task", name)
		}
		if _, dup := tidSeen[tid]; dup {
			return nil, nil, fmt.Errorf("duplicate task entry %d in /proc/self/task", tid)
		}
		tidSeen[tid] = struct{}{}
		tids = append(tids, tid)
	}
	slices.Sort(tids)

	self := os.Getpid()
	pidSet := make(map[int]struct{})
	for _, tid := range tids {
		path := "/proc/self/task/" + strconv.Itoa(tid) + "/children"
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, nil, err
		}
		if bytes.IndexByte(data, 0) >= 0 {
			return nil, nil, fmt.Errorf("malformed NUL byte in %s", path)
		}
		for field := range strings.FieldsSeq(string(data)) {
			pid, err := strconv.Atoi(field)
			if err != nil || pid <= 0 || strconv.Itoa(pid) != field {
				return nil, nil, fmt.Errorf("malformed child PID %q in %s", field, path)
			}
			if pid == self {
				return nil, nil, fmt.Errorf("process %d listed itself as a child in %s", self, path)
			}
			pidSet[pid] = struct{}{}
		}
	}
	return tids, slices.Sorted(maps.Keys(pidSet)), nil
}
