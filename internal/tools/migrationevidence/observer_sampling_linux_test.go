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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"
)

// rehObsTHealth is a loopback health server of the row. Its handlers are tracked at a sealed registration boundary:
// once its abort sealed it, a new request runs no handler, and a connection that appears is closed at once, so the
// join never races a new registration. Its abort is registered before the server starts.
type rehObsTHealth struct {
	port        uint16
	ln          net.Listener
	release     chan struct{}
	releaseOnce sync.Once
	mu          sync.Mutex
	sealed      bool
	// sealedCh is closed by the abort's seal, so a join waiting for a handler's exit also wakes on the seal.
	sealedCh chan struct{}
	active   int
	exited   chan struct{}
	conns    map[net.Conn]struct{}
	requests []string
	// waiting is closed when the join, after Serve returned, first waits for a handler's exit or the seal.
	waiting     chan struct{}
	waitingOnce sync.Once
	// joined is closed once Serve returned and, after the seal, no handler is running.
	joined chan struct{}
	abort  func() rehObsTJoin
}

// rehObsTNewHealth serves handler on a loopback port of the test's own network namespace. The handler gets the
// release channel that only the abort, or a row's own release, closes.
func rehObsTNewHealth(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, release <-chan struct{})) *rehObsTHealth {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	h := &rehObsTHealth{
		port: uint16(ln.Addr().(*net.TCPAddr).Port), ln: ln, release: make(chan struct{}), sealedCh: make(chan struct{}),
		exited: make(chan struct{}, 1), conns: map[net.Conn]struct{}{}, waiting: make(chan struct{}), joined: make(chan struct{}),
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.mu.Lock()
			if h.sealed {
				h.mu.Unlock()
				return
			}
			h.active++
			h.requests = append(h.requests, r.Method+" "+r.URL.RequestURI())
			h.mu.Unlock()
			defer func() {
				h.mu.Lock()
				h.active--
				h.mu.Unlock()
				select {
				case h.exited <- struct{}{}:
				default:
				}
			}()
			handler(w, r, h.release)
		}),
		ConnState: func(c net.Conn, state http.ConnState) {
			h.mu.Lock()
			defer h.mu.Unlock()
			switch state {
			case http.StateNew:
				if h.sealed {
					_ = c.Close()
					return
				}
				h.conns[c] = struct{}{}
			case http.StateClosed, http.StateHijacked:
				delete(h.conns, c)
			}
		},
		ReadHeaderTimeout: rehObsTBound,
	}
	served := make(chan struct{})
	h.abort = sync.OnceValue(func() rehObsTJoin {
		h.mu.Lock()
		h.sealed = true
		close(h.sealedCh)
		conns := make([]net.Conn, 0, len(h.conns))
		for c := range h.conns {
			conns = append(conns, c)
		}
		h.mu.Unlock()
		h.releaseOnce.Do(func() { close(h.release) })
		_ = srv.Close()
		for _, c := range conns {
			_ = c.Close()
		}
		j := rehObsTJoin{Joined: rehObsTWaitBound(h.joined)}
		h.mu.Lock()
		j.InHandler = int32(h.active)
		h.mu.Unlock()
		if !j.Joined {
			rehObsTLeak(t)
		}
		return j
	})
	t.Cleanup(func() {
		if diff := gocmp.Diff(rehObsTJoin{Joined: true}, h.abort()); diff != "" {
			t.Errorf("the health fixture's abort left work running (-want +got):\n%s", diff)
		}
	})
	go func() {
		defer close(served)
		_ = srv.Serve(ln)
	}()
	go func() {
		<-served
		for {
			h.mu.Lock()
			sealed := h.sealed
			idle := sealed && h.active == 0
			h.mu.Unlock()
			if idle {
				close(h.joined)
				return
			}
			h.waitingOnce.Do(func() { close(h.waiting) })
			if sealed {
				<-h.exited
				continue
			}
			select {
			case <-h.exited:
			case <-h.sealedCh:
			}
		}
	}()
	return h
}

// log returns the requests the server received, each as "METHOD PATH".
func (h *rehObsTHealth) log() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.requests)
}

// rehObsTHealthServer serves handler on a loopback port of the test's own network namespace and returns the port
// and the log of the requests it received, each as "METHOD PATH". Cleanup runs the server's abort: it releases the
// handlers, closes the server and every connection, and joins the server and every handler within a bound.
func rehObsTHealthServer(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, release <-chan struct{})) (uint16, func() []string) {
	t.Helper()
	h := rehObsTNewHealth(t, handler)
	return h.port, h.log
}

// rehObsTAnswer answers every request with status and body.
func rehObsTAnswer(status int, body string) func(http.ResponseWriter, *http.Request, <-chan struct{}) {
	return func(w http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

// rehObsTSilentAfter returns a handler that reports each request on received and then never answers until the probe
// leaves or the row ends.
func rehObsTSilentAfter(received chan<- struct{}) func(http.ResponseWriter, *http.Request, <-chan struct{}) {
	return func(_ http.ResponseWriter, r *http.Request, release <-chan struct{}) {
		select {
		case received <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}
}

// rehObsTDialLog records the ports a health probe dials.
type rehObsTDialLog struct {
	mu    sync.Mutex
	ports []uint16
}

func (l *rehObsTDialLog) dial(ctx context.Context, port uint16) (net.Conn, error) {
	l.mu.Lock()
	l.ports = append(l.ports, port)
	l.mu.Unlock()
	return (&net.Dialer{}).DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))))
}

func (l *rehObsTDialLog) dialed() []uint16 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]uint16(nil), l.ports...)
}

func TestProbeStepHealth(t *testing.T) {
	valid := rehObsTHealthDoc(`"` + rehObsTGen + `"`)
	workerOnly := `{"ok":true,"generation":"` + rehObsTGen + `"}`
	received := make(chan struct{}, 1)
	tests := map[string]struct {
		prescribed func(http.ResponseWriter, *http.Request, <-chan struct{})
		// hint selects the step_end healthPort: "slot" is the slot's first port, "none" is zero and "outside" is a
		// valid health port that is not one of the slot's.
		hint string
		// cancelOnRequest cancels the probe's context once the prescribed server received its request.
		cancelOnRequest bool
		want            bool
	}{
		"success: the prescribed port's document is sampled with its exact bytes": {
			prescribed: rehObsTAnswer(http.StatusOK, valid), hint: "slot", want: true,
		},
		"error: a worker generation on the prescribed port is refused without probing another port": {
			prescribed: rehObsTAnswer(http.StatusOK, workerOnly), hint: "slot",
		},
		"error: a status other than 200 is refused": {
			prescribed: rehObsTAnswer(http.StatusServiceUnavailable, valid), hint: "slot",
		},
		"error: a body over the health limit is refused": {
			prescribed: rehObsTAnswer(http.StatusOK, rehObsTPaddedHealth(rehObsTHealthLimit+1)), hint: "slot",
		},
		"error: a step without a prescribed port is refused without dialing": {
			prescribed: rehObsTAnswer(http.StatusOK, valid), hint: "none",
		},
		"error: a prescribed port outside the slot is refused without dialing": {
			prescribed: rehObsTAnswer(http.StatusOK, valid), hint: "outside",
		},
		"error: a prescribed port that has the request but never answers is refused when the context ends": {
			prescribed: rehObsTSilentAfter(received), hint: "slot", cancelOnRequest: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			finished := make(chan struct{})
			// started is set on the row's goroutine right before the probe starts: a setup failure before it leaves no
			// probe to join.
			started := false
			// Registered before the servers, so it runs after their cleanup has released and closed them: a probe
			// blocked on a server is unblocked before it is joined.
			t.Cleanup(func() {
				cancel()
				if !started {
					return
				}
				select {
				case <-finished:
				case <-time.After(2 * rehObsTBound):
					rehObsTLeak(t)
					t.Error("probeStepHealth did not return after its context ended and the servers closed")
				}
			})
			// Every other port of the slot, and the port outside it, serves a valid document, so a probe that
			// falls back to any of them succeeds where the prescribed port must refuse.
			first, requests := rehObsTHealthServer(t, tt.prescribed)
			ports := []uint64{uint64(first)}
			for range 3 {
				port, _ := rehObsTHealthServer(t, rehObsTAnswer(http.StatusOK, valid))
				ports = append(ports, uint64(port))
			}
			outside, _ := rehObsTHealthServer(t, rehObsTAnswer(http.StatusOK, valid))
			hint := map[string]uint16{"slot": first, "none": 0, "outside": outside}[tt.hint]
			var log rehObsTDialLog
			type result struct {
				probe healthProbe
				err   error
			}
			done := make(chan result, 1)
			// Every probe has its own deadline, so a probe that never returns on its own still ends.
			pctx, pcancel := context.WithTimeout(ctx, rehObsTBound)
			started = true
			go func() {
				defer close(finished)
				defer pcancel()
				p, err := probeStepHealth(pctx, log.dial, ports, hint)
				done <- result{p, err}
			}()
			if tt.cancelOnRequest {
				select {
				case <-received:
				case <-time.After(rehObsTBound):
					t.Fatal("the prescribed server never received the health request")
				}
				select {
				case got := <-done:
					t.Fatalf("probeStepHealth returned %+v before the silent server answered or the context ended", got)
				default:
				}
				cancel()
			}
			var got result
			select {
			case got = <-done:
			case <-time.After(2 * rehObsTBound):
				t.Fatalf("probeStepHealth did not return within %v", 2*rehObsTBound)
			}
			wantDials, wantRequests := []uint16{first}, []string{"GET /healthz"}
			if tt.hint != "slot" {
				wantDials, wantRequests = []uint16{}, []string{}
			}
			if diff := gocmp.Diff(wantDials, append([]uint16{}, log.dialed()...)); diff != "" {
				t.Fatalf("dialed ports mismatch (-want +got):\n%s", diff)
			}
			if diff := gocmp.Diff(wantRequests, append([]string{}, requests()...)); diff != "" {
				t.Fatalf("requests the prescribed server received mismatch (-want +got):\n%s", diff)
			}
			if !tt.want {
				rehObsTRefused(t, got.err, "health")
				return
			}
			if got.err != nil {
				t.Fatalf("probeStepHealth: %v", got.err)
			}
			want := healthProbe{Port: first, Body: []byte(valid), Generation: rehObsTGen}
			if diff := gocmp.Diff(want, got.probe); diff != "" {
				t.Fatalf("health probe mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTStat is the no-follow stat of path as privateStat, read without the code under test.
func rehObsTStat(t *testing.T, path string) *privateStat {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	return &privateStat{
		ID:       privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino},
		Mode:     uint64(st.Mode),
		UID:      uint64(st.Uid),
		Nlink:    uint64(st.Nlink),
		MtimeSec: st.Mtim.Sec,
		MtimeNS:  uint64(st.Mtim.Nsec),
		CtimeSec: st.Ctim.Sec,
		CtimeNS:  uint64(st.Ctim.Nsec),
	}
}

// rehObsTStage builds a stage tree for rooted sampling and returns its path and an open descriptor of it:
//
//	a/b/file      regular, mode 0640, "hello\n"
//	a/b/link      symlink to "file"
//	a/b/dir/      directory
//	a/plain       regular file used as a directory component
//	a/linkdir     symlink to "b"
//	plain2        regular file used as the first component
func rehObsTStage(t *testing.T) (string, int) {
	t.Helper()
	stage := filepath.Join(rehEvTRoot(t), "stage")
	for _, dir := range []string{stage, filepath.Join(stage, "a"), filepath.Join(stage, "a", "b"), filepath.Join(stage, "a", "b", "dir")} {
		rehEvTMkdir(t, dir, 0o700)
	}
	rehEvTCreate(t, filepath.Join(stage, "a", "b"), "file", []byte("hello\n"), 0o640)
	rehEvTCreate(t, filepath.Join(stage, "a"), "plain", []byte("x"), 0o600)
	rehEvTCreate(t, stage, "plain2", []byte("x"), 0o600)
	for link, target := range map[string]string{filepath.Join(stage, "a", "b", "link"): "file", filepath.Join(stage, "a", "linkdir"): "b"} {
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("symlink %s: %v", link, err)
		}
	}
	fd, err := openDirectory(stage)
	if err != nil {
		t.Fatalf("open stage: %v", err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return stage, fd
}

// rehObsTFDLog counts the descriptors a rooted traversal opens and closes. A close of a descriptor that is not open
// is counted but not performed, so a double close in the code under test cannot close a descriptor of the test.
type rehObsTFDLog struct {
	mu     sync.Mutex
	opened map[int]int
	closed map[int]int
}

func newRehObsTFDLog() *rehObsTFDLog {
	return &rehObsTFDLog{opened: make(map[int]int), closed: make(map[int]int)}
}

func (l *rehObsTFDLog) ops() rootedDirOps {
	return rootedDirOps{
		Openat: func(dirfd int, name string, flags int, mode uint32) (int, error) {
			fd, err := unix.Openat(dirfd, name, flags, mode)
			if err == nil {
				l.mu.Lock()
				l.opened[fd]++
				l.mu.Unlock()
			}
			return fd, err
		},
		Fstatat: unix.Fstatat,
		Close: func(fd int) error {
			l.mu.Lock()
			l.closed[fd]++
			open := l.closed[fd] <= l.opened[fd]
			l.mu.Unlock()
			if !open {
				return unix.EBADF
			}
			return unix.Close(fd)
		},
	}
}

// release closes every descriptor the traversal opened and did not close, so a wrong body that leaks one leaks nothing
// past its row.
func (l *rehObsTFDLog) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for fd, n := range l.opened {
		for l.closed[fd] < n {
			l.closed[fd]++
			_ = unix.Close(fd)
		}
	}
}

// rehObsTNodeOf returns the device and inode of the open descriptor fd.
func rehObsTNodeOf(t *testing.T, fd int) privateNodeID {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatalf("fstat %d: %v", fd, err)
	}
	return privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino}
}

func TestSampleRooted(t *testing.T) {
	stage, base := rehObsTStage(t)
	sum := sha256.Sum256([]byte("hello\n"))
	digest := hex.EncodeToString(sum[:])
	tests := map[string]struct {
		rel  string
		want func(t *testing.T) *rootedSample
	}{
		"success: a regular file is sampled with its mode, digest, stat and bytes": {
			rel: "a/b/file",
			want: func(t *testing.T) *rootedSample {
				return &rootedSample{
					Image: privateImageRef{Kind: "regular", Mode: 0o640, SHA256: &digest},
					Entry: rehObsTStat(t, filepath.Join(stage, "a", "b", "file")),
					Data:  []byte("hello\n"),
				}
			},
		},
		"success: a symlink is recorded by its raw text and not followed": {
			rel: "a/b/link",
			want: func(t *testing.T) *rootedSample {
				return &rootedSample{
					Image: privateImageRef{Kind: "symlink", Mode: 0o777, Link: new("file")},
					Entry: rehObsTStat(t, filepath.Join(stage, "a", "b", "link")),
				}
			},
		},
		"success: a missing final entry is absent": {
			rel:  "a/b/missing",
			want: func(*testing.T) *rootedSample { return &rootedSample{Image: privateImageRef{Kind: "absent"}} },
		},
		"success: a missing directory component is absent": {
			rel:  "a/missing/file",
			want: func(*testing.T) *rootedSample { return &rootedSample{Image: privateImageRef{Kind: "absent"}} },
		},
		"error: a regular file used as a directory component is a path refusal, not absence": {
			rel:  "a/plain/x",
			want: func(*testing.T) *rootedSample { return nil },
		},
		"error: a symlinked directory component is a path refusal": {
			rel:  "a/linkdir/file",
			want: func(*testing.T) *rootedSample { return nil },
		},
		"error: a directory as the final entry is a path refusal": {
			rel:  "a/b/dir",
			want: func(*testing.T) *rootedSample { return nil },
		},
		"error: a dot-dot component is a path refusal": {
			rel:  "a/../../stage/a/b/file",
			want: func(*testing.T) *rootedSample { return nil },
		},
		"error: an absolute path is a path refusal": {
			rel:  filepath.Join(stage, "a", "b", "file"),
			want: func(*testing.T) *rootedSample { return nil },
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := sampleRooted(newRehObsTFDLog().ops(), base, tt.rel)
			want := tt.want(t)
			if want == nil {
				rehObsTRefused(t, err, "path")
				return
			}
			if err != nil {
				t.Fatalf("sampleRooted(%q): %v", tt.rel, err)
			}
			if diff := gocmp.Diff(*want, got); diff != "" {
				t.Fatalf("sample mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSampleRootedRecheck(t *testing.T) {
	tests := map[string]struct {
		replacement []byte
	}{
		"error: an entry replaced between its stat and its open is a path refusal": {
			replacement: []byte("replacement bytes\n"),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			stage, base := rehObsTStage(t)
			dir := filepath.Join(stage, "a", "b")
			rehEvTCreate(t, dir, "swap", tt.replacement, 0o640)
			ops := newRehObsTFDLog().ops()
			open, swapped := ops.Openat, false
			// The final regular file is replaced by another inode just before the traversal opens it.
			ops.Openat = func(dirfd int, name string, flags int, mode uint32) (int, error) {
				if name == "file" && flags&unix.O_DIRECTORY == 0 && !swapped {
					swapped = true
					if err := os.Rename(filepath.Join(dir, "swap"), filepath.Join(dir, "file")); err != nil {
						t.Errorf("replace the entry: %v", err)
					}
				}
				return open(dirfd, name, flags, mode)
			}
			_, err := sampleRooted(ops, base, "a/b/file")
			if !swapped {
				t.Fatalf("the traversal did not open the final entry through ops (error %v)", err)
			}
			rehObsTRefused(t, err, "path")
		})
	}
}

func TestSampleRootedDescriptors(t *testing.T) {
	_, base := rehObsTStage(t)
	tests := map[string]struct {
		rel     string
		refused bool
		// opens is the least number of descriptors the traversal must have opened through ops.
		opens int
	}{
		"success: a nested sample closes every descriptor it opened exactly once": {rel: "a/b/file", opens: 2},
		"success: an absent entry below opened directories closes each of them exactly once": {
			rel: "a/b/missing", opens: 2,
		},
		"error: a failure below two opened directories closes each of them exactly once": {
			rel: "a/b/file/x", refused: true, opens: 2,
		},
		"error: a failure at the first component closes nothing and keeps the borrowed directory": {
			rel: "plain2/x", refused: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			log := newRehObsTFDLog()
			t.Cleanup(log.release)
			baseNode := rehObsTNodeOf(t, base)
			_, err := sampleRooted(log.ops(), base, tt.rel)
			if tt.refused {
				rehObsTRefused(t, err, "path")
			} else if err != nil {
				t.Fatalf("sampleRooted(%q): %v", tt.rel, err)
			}
			log.mu.Lock()
			defer log.mu.Unlock()
			opens := 0
			for fd, n := range log.opened {
				opens += n
				if log.closed[fd] != n {
					t.Errorf("descriptor %d opened %d times and closed %d times", fd, n, log.closed[fd])
				}
			}
			for fd, n := range log.closed {
				if log.opened[fd] == 0 {
					t.Errorf("descriptor %d that the traversal did not open was closed %d times", fd, n)
				}
			}
			if opens < tt.opens {
				t.Errorf("the traversal opened %d descriptors through ops, want at least %d", opens, tt.opens)
			}
			// The borrowed descriptor still names the same stage directory, captured before the sample.
			var st unix.Stat_t
			if err := unix.Fstat(base, &st); err != nil {
				t.Errorf("the borrowed stage descriptor is no longer open: %v", err)
			} else if got := (privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino}); got != baseNode {
				t.Errorf("the borrowed stage descriptor now names %+v, want the stage directory %+v", got, baseNode)
			}
		})
	}
}

// TestSampleRootedAlias samples an explicitly allowed same-root alias: the link itself without following it, and its
// target as a regular file whose digest is the hash of the target bytes. A link that names any other path, or leaves
// the root, never has a target read; a link that changes before its recheck is refused.
func TestSampleRootedAlias(t *testing.T) {
	sum := sha256.Sum256([]byte("hello\n"))
	digest := hex.EncodeToString(sum[:])
	type view struct {
		LinkKind, LinkText string
		LinkEntry          privateNodeID
		TargetKind         string
		TargetMode         uint64
		TargetSHA256       string
		TargetEntry        privateNodeID
		TargetData         string
	}
	tests := map[string]struct {
		link, allowed string
		// prepare changes the stage before the sample; replaceOnTarget replaces the link when its target is opened.
		prepare         func(t *testing.T, stage string)
		replaceOnTarget bool
		refused         bool
		// noOpen is a final path component the sample must never open.
		noOpen string
	}{
		"success: the allowed target of a same-root link is hashed and the link is kept separate": {
			link: "a/b/link", allowed: "a/b/file",
		},
		"error: a link that names another path than the allowed one has no target read": {
			link: "a/b/link", allowed: "a/b/dir", refused: true, noOpen: "file",
		},
		"error: a link that leaves the root has no target read": {
			link: "a/b/up", allowed: "a/b/file", refused: true, noOpen: "file",
			prepare: func(t *testing.T, stage string) {
				rehObsTSymlink(t, "../../../outside/file", filepath.Join(stage, "a", "b", "up"))
			},
		},
		"error: an allowed target that is absent is refused": {
			link: "a/b/dangling", allowed: "a/b/gone", refused: true,
			prepare: func(t *testing.T, stage string) {
				rehObsTSymlink(t, "gone", filepath.Join(stage, "a", "b", "dangling"))
			},
		},
		"error: an allowed target that is itself a symlink is refused": {
			link: "a/b/chain", allowed: "a/b/link", refused: true,
			prepare: func(t *testing.T, stage string) { rehObsTSymlink(t, "link", filepath.Join(stage, "a", "b", "chain")) },
		},
		"error: an alias entry that is a regular file is refused": {
			link: "a/b/file", allowed: "a/b/file", refused: true,
		},
		"error: a link replaced by another link to the same target before its recheck is refused": {
			link: "a/b/link", allowed: "a/b/file", refused: true, replaceOnTarget: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			stage, base := rehObsTStage(t)
			if tt.prepare != nil {
				tt.prepare(t, stage)
			}
			log := newRehObsTFDLog()
			t.Cleanup(log.release)
			ops := log.ops()
			var mu sync.Mutex
			var opened []string
			inner := ops.Openat
			ops.Openat = func(dirfd int, name string, flags int, mode uint32) (int, error) {
				fd, err := inner(dirfd, name, flags, mode)
				mu.Lock()
				opened = append(opened, name)
				mu.Unlock()
				if err == nil && tt.replaceOnTarget && name == "file" {
					tmp := filepath.Join(stage, "a", "b", "link.new")
					rehObsTSymlink(t, "file", tmp)
					if rerr := os.Rename(tmp, filepath.Join(stage, "a", "b", "link")); rerr != nil {
						t.Errorf("replace the link: %v", rerr)
					}
				}
				return fd, err
			}
			got, err := sampleRootedAlias(ops, base, tt.link, tt.allowed)
			mu.Lock()
			names := slices.Clone(opened)
			mu.Unlock()
			if tt.noOpen != "" && slices.Contains(names, tt.noOpen) {
				t.Errorf("the sample opened %q although the link names another path: %q", tt.noOpen, names)
			}
			if tt.refused {
				rehObsTRefused(t, err, "path")
				return
			}
			if err != nil {
				t.Fatalf("sampleRootedAlias: %v", err)
			}
			var v view
			v.LinkKind = got.Link.Image.Kind
			if got.Link.Image.Link != nil {
				v.LinkText = *got.Link.Image.Link
			}
			if got.Link.Entry != nil {
				v.LinkEntry = got.Link.Entry.ID
			}
			v.TargetKind, v.TargetMode, v.TargetData = got.Target.Image.Kind, got.Target.Image.Mode, string(got.Target.Data)
			if got.Target.Image.SHA256 != nil {
				v.TargetSHA256 = *got.Target.Image.SHA256
			}
			if got.Target.Entry != nil {
				v.TargetEntry = got.Target.Entry.ID
			}
			want := view{
				LinkKind: "symlink", LinkText: "file", LinkEntry: rehObsTStat(t, filepath.Join(stage, "a", "b", "link")).ID,
				TargetKind: "regular", TargetMode: 0o640, TargetSHA256: digest,
				TargetEntry: rehObsTStat(t, filepath.Join(stage, "a", "b", "file")).ID, TargetData: "hello\n",
			}
			if diff := gocmp.Diff(want, v); diff != "" {
				t.Errorf("alias sample mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTSymlink creates the symlink link with the raw text target.
func rehObsTSymlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink %s: %v", link, err)
	}
}

func TestCheckBackupLink(t *testing.T) {
	dir := rehEvTRoot(t)
	for _, name := range []string{"stable", "other"} {
		rehEvTCreate(t, dir, name, []byte("same bytes\n"), 0o755)
		if err := os.Link(filepath.Join(dir, name), filepath.Join(dir, name+".backup")); err != nil {
			t.Fatalf("link %s: %v", name, err)
		}
	}
	sample := func(t *testing.T, name string) rootedSample {
		sum := sha256.Sum256([]byte("same bytes\n"))
		digest := hex.EncodeToString(sum[:])
		return rootedSample{
			Image: privateImageRef{Kind: "regular", Mode: 0o755, SHA256: &digest},
			Entry: rehObsTStat(t, filepath.Join(dir, name)),
			Data:  []byte("same bytes\n"),
		}
	}
	want := rehObsTStat(t, filepath.Join(dir, "stable")).ID
	tests := map[string]struct {
		got    func(t *testing.T) rootedSample
		refuse bool
	}{
		"success: a backup that is the prescribed inode is accepted": {
			got: func(t *testing.T) rootedSample { return sample(t, "stable.backup") },
		},
		"error: another inode with the same link count, size and bytes is refused": {
			got:    func(t *testing.T) rootedSample { return sample(t, "other.backup") },
			refuse: true,
		},
		"error: the prescribed inode number on another device is refused": {
			got: func(t *testing.T) rootedSample {
				s := sample(t, "stable.backup")
				s.Entry.ID.Dev++
				return s
			},
			refuse: true,
		},
		"error: an absent backup is refused": {
			got:    func(*testing.T) rootedSample { return rootedSample{Image: privateImageRef{Kind: "absent"}} },
			refuse: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := tt.got(t)
			if got.Entry != nil && got.Entry.Nlink != 2 {
				t.Fatalf("fixture link count = %d, want 2", got.Entry.Nlink)
			}
			err := checkBackupLink(want, got)
			if tt.refuse {
				rehObsTRefused(t, err, "path")
				return
			}
			if err != nil {
				t.Fatalf("checkBackupLink: %v", err)
			}
		})
	}
}

func TestSampleProcIdentity(t *testing.T) {
	self := rehObsTSelf(t)
	nodeID := func(t *testing.T, path string) privateNodeID {
		var st unix.Stat_t
		if err := unix.Stat(path, &st); err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		return privateNodeID{Dev: uint64(st.Dev), Ino: st.Ino}
	}
	pidMax, err := os.ReadFile("/proc/sys/kernel/pid_max")
	if err != nil {
		t.Fatalf("read pid_max: %v", err)
	}
	// PIDs run from 1 to pid_max-1, so pid_max itself names no process.
	absent, err := strconv.Atoi(strings.TrimSpace(string(pidMax)))
	if err != nil {
		t.Fatalf("parse pid_max: %v", err)
	}
	tests := map[string]struct {
		pid  int
		want *procIdentity
	}{
		"success: the test process is sampled with its own identity": {
			pid: os.Getpid(),
			want: &procIdentity{
				PID:    self.PID,
				Birth:  self.Birth,
				UID:    uint32(os.Getuid()),
				Cgroup: self.Cgroup,
				Netns:  nodeID(t, "/proc/self/ns/net"),
				Exe:    nodeID(t, "/proc/self/exe"),
			},
		},
		"error: a pid that names no process is an identity refusal": {pid: absent},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := sampleProcIdentity(rehObsTProcOps(), tt.pid)
			if tt.want == nil {
				rehObsTRefused(t, err, "identity")
				return
			}
			if err != nil {
				t.Fatalf("sampleProcIdentity: %v", err)
			}
			if diff := gocmp.Diff(*tt.want, got); diff != "" {
				t.Fatalf("identity mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// rehObsTProcOps are procfs operations made with the raw system calls, independently of the code under test.
func rehObsTProcOps() procReadOps {
	return procReadOps{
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
			return io.ReadAll(io.LimitReader(f, 64<<10))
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
}

func TestSampleUnitMembers(t *testing.T) {
	sample := func(pid int) (procIdentity, error) {
		if pid == 34 {
			return procIdentity{}, os.ErrNotExist
		}
		return procIdentity{PID: int32(pid), Birth: uint64(pid) * 10}, nil
	}
	tests := map[string]struct {
		procs string
		max   int
		want  []procIdentity
	}{
		"success: every listed member is sampled in order": {
			procs: "12\n56\n", max: 8,
			want: []procIdentity{{PID: 12, Birth: 120}, {PID: 56, Birth: 560}},
		},
		"success: exactly the member limit is sampled": {
			procs: "1\n2\n", max: 2,
			want: []procIdentity{{PID: 1, Birth: 10}, {PID: 2, Birth: 20}},
		},
		"error: an unreadable listed member is refused, not dropped": {procs: "12\n34\n", max: 8},
		"error: a line that is not a pid is refused":                 {procs: "12\nx\n", max: 8},
		"error: an unterminated list is refused":                     {procs: "12", max: 8},
		"error: a zero pid is refused":                               {procs: "0\n", max: 8},
		"error: more members than the limit are refused":             {procs: "1\n2\n3\n", max: 2},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := sampleUnitMembers([]byte(tt.procs), tt.max, sample)
			if tt.want == nil {
				rehObsTRefused(t, err, "identity")
				return
			}
			if err != nil {
				t.Fatalf("sampleUnitMembers: %v", err)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Fatalf("members mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCheckPinnedIdentity(t *testing.T) {
	pinned := procIdentity{
		PID: 4242, Birth: 77, UID: 1001, Cgroup: "/system.slice/mg-rehearsal-7-2.service",
		Netns: privateNodeID{Dev: 4, Ino: 4026532000}, Exe: privateNodeID{Dev: 2049, Ino: 131},
	}
	tests := map[string]struct {
		edit   func(*procIdentity)
		refuse bool
	}{
		"success: an unchanged sample is the pinned process":             {edit: func(*procIdentity) {}},
		"error: a reused pid with another birth is refused":              {edit: func(p *procIdentity) { p.Birth++ }, refuse: true},
		"error: another uid is refused":                                  {edit: func(p *procIdentity) { p.UID++ }, refuse: true},
		"error: another cgroup is refused":                               {edit: func(p *procIdentity) { p.Cgroup += "/payload" }, refuse: true},
		"error: another network namespace is refused":                    {edit: func(p *procIdentity) { p.Netns.Ino++ }, refuse: true},
		"error: another executable is refused":                           {edit: func(p *procIdentity) { p.Exe.Ino++ }, refuse: true},
		"error: another pid with the same birth and identity is refused": {edit: func(p *procIdentity) { p.PID++ }, refuse: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			now := pinned
			tt.edit(&now)
			err := checkPinnedIdentity(pinned, now)
			if tt.refuse {
				rehObsTRefused(t, err, "identity")
				return
			}
			if err != nil {
				t.Fatalf("checkPinnedIdentity: %v", err)
			}
		})
	}
}

func TestImageDigests(t *testing.T) {
	const pid = 4242
	digest := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return hex.EncodeToString(sum[:])
	}
	measure := func(t *testing.T, c *imageDigests, path, want string) {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		got, err := c.measure(pid, f)
		if err != nil {
			t.Fatalf("measure %s: %v", path, err)
		}
		if got != want {
			t.Fatalf("digest of %s = %s, want %s", path, got, want)
		}
	}
	tests := map[string]struct {
		run func(t *testing.T, c *imageDigests, dir string)
	}{
		"success: an unchanged image keeps its digest": {
			run: func(t *testing.T, c *imageDigests, dir string) {
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				measure(t, c, filepath.Join(dir, "image"), digest("first image\n"))
				measure(t, c, filepath.Join(dir, "image"), digest("first image\n"))
			},
		},
		"success: an image rewritten in place under the same pid is measured again": {
			run: func(t *testing.T, c *imageDigests, dir string) {
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				measure(t, c, filepath.Join(dir, "image"), digest("first image\n"))
				// A different length changes the identity even where timestamps are coarse.
				if err := os.WriteFile(filepath.Join(dir, "image"), []byte("second, longer image\n"), 0o755); err != nil {
					t.Fatal(err)
				}
				measure(t, c, filepath.Join(dir, "image"), digest("second, longer image\n"))
			},
		},
		"success: another image under the same pid is measured on its own": {
			run: func(t *testing.T, c *imageDigests, dir string) {
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				rehEvTCreate(t, dir, "other", []byte("other image\n"), 0o755)
				measure(t, c, filepath.Join(dir, "image"), digest("first image\n"))
				measure(t, c, filepath.Join(dir, "other"), digest("other image\n"))
			},
		},
		"success: an image replaced by a rename under the same pid is measured again": {
			run: func(t *testing.T, c *imageDigests, dir string) {
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				measure(t, c, filepath.Join(dir, "image"), digest("first image\n"))
				rehEvTCreate(t, dir, "staged", []byte("replacement image\n"), 0o755)
				if err := os.Rename(filepath.Join(dir, "staged"), filepath.Join(dir, "image")); err != nil {
					t.Fatal(err)
				}
				measure(t, c, filepath.Join(dir, "image"), digest("replacement image\n"))
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tt.run(t, newImageDigests(), rehEvTRoot(t))
		})
	}
}

func TestSampleRootedCustody(t *testing.T) {
	tests := map[string]struct {
		rel string
		// wrap changes the operations of the traversal at one chosen call; dir is a/b of the stage.
		wrap func(t *testing.T, ops *rootedDirOps, dir string) (fired func() bool)
	}{
		"error: a file whose bytes grow after it was opened is a path refusal": {
			rel: "a/b/file",
			wrap: func(t *testing.T, ops *rootedDirOps, dir string) func() bool {
				open, grown := ops.Openat, false
				ops.Openat = func(dirfd int, name string, flags int, mode uint32) (int, error) {
					fd, err := open(dirfd, name, flags, mode)
					if name == "file" && flags&unix.O_DIRECTORY == 0 && err == nil && !grown {
						grown = true
						f, oerr := os.OpenFile(filepath.Join(dir, "file"), os.O_WRONLY|os.O_APPEND, 0)
						if oerr != nil {
							t.Errorf("open the entry for append: %v", oerr)
							return fd, err
						}
						_, werr := f.WriteString("appended while sampled\n")
						if cerr := f.Close(); werr != nil || cerr != nil {
							t.Errorf("append to the entry: %v %v", werr, cerr)
						}
					}
					return fd, err
				}
				return func() bool { return grown }
			},
		},
		"error: an entry replaced after its bytes were read is a path refusal": {
			rel: "a/b/file",
			wrap: func(t *testing.T, ops *rootedDirOps, dir string) func() bool {
				rehEvTCreate(t, dir, "swap", []byte("hello\n"), 0o640)
				stat, calls, swapped := ops.Fstatat, 0, false
				// The second no-follow stat of the entry is the recheck after the sample: the entry is replaced by
				// another inode with the same bytes just before it.
				ops.Fstatat = func(dirfd int, name string, st *unix.Stat_t, flags int) error {
					if name == "file" {
						calls++
						if calls == 2 {
							swapped = true
							if err := os.Rename(filepath.Join(dir, "swap"), filepath.Join(dir, "file")); err != nil {
								t.Errorf("replace the entry: %v", err)
							}
						}
					}
					return stat(dirfd, name, st, flags)
				}
				return func() bool { return swapped }
			},
		},
		"error: a directory component the traversal may not open is a path refusal, not absence": {
			rel: "a/b/file",
			wrap: func(_ *testing.T, ops *rootedDirOps, _ string) func() bool {
				open, denied := ops.Openat, false
				ops.Openat = func(dirfd int, name string, flags int, mode uint32) (int, error) {
					if name == "b" {
						denied = true
						return -1, unix.EACCES
					}
					return open(dirfd, name, flags, mode)
				}
				return func() bool { return denied }
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			stage, base := rehObsTStage(t)
			ops := newRehObsTFDLog().ops()
			fired := tt.wrap(t, &ops, filepath.Join(stage, "a", "b"))
			_, err := sampleRooted(ops, base, tt.rel)
			if !fired() {
				t.Fatalf("the traversal never reached the changed call (error %v)", err)
			}
			rehObsTRefused(t, err, "path")
		})
	}
}

// rehObsTProcRun counts the calls of procfs operations and lets a row change what a chosen call returns.
type rehObsTProcRun struct {
	opened, closed []int
	statReads      int
}

func (r *rehObsTProcRun) ops(change func(call int, name string, data []byte, err error) ([]byte, error)) procReadOps {
	base := rehObsTProcOps()
	return procReadOps{
		Open: func(pid int) (int, error) {
			fd, err := base.Open(pid)
			if err == nil {
				r.opened = append(r.opened, fd)
			}
			return fd, err
		},
		ReadAt: func(dirfd int, name string) ([]byte, error) {
			data, err := base.ReadAt(dirfd, name)
			if name == "stat" {
				r.statReads++
			}
			if change != nil {
				return change(r.statReads, name, data, err)
			}
			return data, err
		},
		StatAt: base.StatAt,
		Close: func(fd int) error {
			r.closed = append(r.closed, fd)
			return base.Close(fd)
		},
	}
}

// rehObsTOtherBirth returns /proc/PID/stat data with its start time (field 22) replaced by another value.
func rehObsTOtherBirth(t *testing.T, stat []byte) []byte {
	t.Helper()
	end := bytes.LastIndexByte(stat, ')')
	fields := strings.Fields(string(stat[end+1:]))
	if end < 0 || len(fields) < 20 {
		t.Fatalf("malformed stat %q", stat)
	}
	birth, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		t.Fatalf("parse birth: %v", err)
	}
	fields[19] = strconv.FormatUint(birth+1, 10)
	return []byte(string(stat[:end+1]) + " " + strings.Join(fields, " ") + "\n")
}

func TestSampleProcIdentityConsistency(t *testing.T) {
	tests := map[string]struct {
		change func(t *testing.T) func(call int, name string, data []byte, err error) ([]byte, error)
	}{
		"error: a process whose birth differs between its first and last stat read is refused": {
			change: func(t *testing.T) func(int, string, []byte, error) ([]byte, error) {
				return func(call int, name string, data []byte, err error) ([]byte, error) {
					if name == "stat" && call >= 2 && err == nil {
						return rehObsTOtherBirth(t, data), nil
					}
					return data, err
				}
			},
		},
		"error: a process that is gone when its status is read is refused": {
			change: func(*testing.T) func(int, string, []byte, error) ([]byte, error) {
				return func(_ int, name string, data []byte, err error) ([]byte, error) {
					if name == "status" {
						return nil, unix.ESRCH
					}
					return data, err
				}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var run rehObsTProcRun
			_, err := sampleProcIdentity(run.ops(tt.change(t)), os.Getpid())
			rehObsTRefused(t, err, "identity")
			if diff := gocmp.Diff(run.opened, run.closed); diff != "" {
				t.Fatalf("descriptors closed mismatch the ones opened, each exactly once (-opened +closed):\n%s", diff)
			}
		})
	}
}

func TestSampleProcIdentityReadsBirthTwice(t *testing.T) {
	tests := map[string]struct {
		wantStatReads int
	}{
		"success: the test process is sampled with one opened directory, closed once, and two birth reads": {wantStatReads: 2},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var run rehObsTProcRun
			if _, err := sampleProcIdentity(run.ops(nil), os.Getpid()); err != nil {
				t.Fatalf("sampleProcIdentity: %v", err)
			}
			type reads struct {
				Opened, StatReads int
				Closed            []int
			}
			want := reads{Opened: 1, StatReads: tt.wantStatReads, Closed: run.opened}
			got := reads{Opened: len(run.opened), StatReads: run.statReads, Closed: run.closed}
			if diff := gocmp.Diff(want, got); diff != "" {
				t.Fatalf("procfs reads mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSampleUnitMembersIdentity(t *testing.T) {
	tests := map[string]struct {
		sample func(pid int) (procIdentity, error)
	}{
		"error: a member sample that comes back as another process is refused": {
			sample: func(pid int) (procIdentity, error) { return procIdentity{PID: int32(pid) + 1, Birth: 9}, nil },
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := sampleUnitMembers([]byte("12\n"), 8, tt.sample)
			rehObsTRefused(t, err, "identity")
		})
	}
}

// rehObsTImage is an executable image file that counts the bytes read from it and can act once before its first read.
type rehObsTImage struct {
	*os.File
	read   atomic.Int64
	before func()
	// fail is returned by the first read instead of any byte.
	fail error
}

func (f *rehObsTImage) ReadAt(p []byte, off int64) (int, error) {
	if f.fail != nil {
		err := f.fail
		f.fail = nil
		return 0, err
	}
	if f.before != nil {
		before := f.before
		f.before = nil
		before()
	}
	n, err := f.File.ReadAt(p, off)
	f.read.Add(int64(n))
	return n, err
}

func TestImageDigestsReads(t *testing.T) {
	const pid = 4242
	open := func(t *testing.T, path string) *rehObsTImage {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return &rehObsTImage{File: f}
	}
	digest := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return hex.EncodeToString(sum[:])
	}
	type measured struct {
		Digest  string
		Read    int64
		Refused string
	}
	run := func(c *imageDigests, f *rehObsTImage) measured {
		got, err := c.measure(pid, f)
		m := measured{Digest: got, Read: f.read.Load()}
		if err != nil {
			class, ok := observeRefusalOf(err)
			m.Refused = string(class)
			if !ok {
				m.Refused = "unclassified: " + err.Error()
			}
		}
		return m
	}
	tests := map[string]struct {
		run  func(t *testing.T, dir string) []measured
		want func() []measured
	}{
		"success: an unchanged image is measured once and then reused without a read": {
			run: func(t *testing.T, dir string) []measured {
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				c := newImageDigests()
				return []measured{run(c, open(t, filepath.Join(dir, "image"))), run(c, open(t, filepath.Join(dir, "image")))}
			},
			want: func() []measured {
				return []measured{{Digest: digest("first image\n"), Read: 12}, {Digest: digest("first image\n")}}
			},
		},
		"success: a same-size rewrite with another modification time is read again": {
			run: func(t *testing.T, dir string) []measured {
				path := filepath.Join(dir, "image")
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				if err := os.Chtimes(path, time.Unix(1_700_000_000, 0), time.Unix(1_700_000_000, 0)); err != nil {
					t.Fatal(err)
				}
				c := newImageDigests()
				first := run(c, open(t, path))
				if err := os.WriteFile(path, []byte("other image\n"), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(path, time.Unix(1_700_000_100, 0), time.Unix(1_700_000_100, 0)); err != nil {
					t.Fatal(err)
				}
				return []measured{first, run(c, open(t, path))}
			},
			want: func() []measured {
				return []measured{{Digest: digest("first image\n"), Read: 12}, {Digest: digest("other image\n"), Read: 12}}
			},
		},
		// Only the change time moves: the mode is changed and restored until the coarse file clock has ticked, while the
		// bytes, the size and the modification time stay as they were.
		"success: an image whose change time alone changed is read again": {
			run: func(t *testing.T, dir string) []measured {
				path := filepath.Join(dir, "image")
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				c := newImageDigests()
				first := run(c, open(t, path))
				before := rehObsTStat(t, path)
				deadline := time.Now().Add(rehObsTBound)
				for after := before; after.CtimeSec == before.CtimeSec && after.CtimeNS == before.CtimeNS; after = rehObsTStat(t, path) {
					if time.Now().After(deadline) {
						t.Fatalf("the change time did not move within %v", rehObsTBound)
					}
					for _, mode := range []os.FileMode{0o700, 0o755} {
						if err := os.Chmod(path, mode); err != nil {
							t.Fatal(err)
						}
					}
				}
				if after := rehObsTStat(t, path); after.MtimeSec != before.MtimeSec || after.MtimeNS != before.MtimeNS {
					t.Fatalf("the modification time moved from %d.%d to %d.%d", before.MtimeSec, before.MtimeNS, after.MtimeSec, after.MtimeNS)
				}
				return []measured{first, run(c, open(t, path))}
			},
			want: func() []measured {
				return []measured{{Digest: digest("first image\n"), Read: 12}, {Digest: digest("first image\n"), Read: 12}}
			},
		},
		"error: a measurement whose read failed keeps no digest for the unchanged image": {
			run: func(t *testing.T, dir string) []measured {
				path := filepath.Join(dir, "image")
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				c := newImageDigests()
				f := open(t, path)
				f.fail = errors.New("injected image read failure")
				return []measured{run(c, f), run(c, open(t, path))}
			},
			want: func() []measured {
				return []measured{{Refused: "identity"}, {Digest: digest("first image\n"), Read: 12}}
			},
		},
		"error: an image over 512 MiB is an identity refusal before any byte is read": {
			run: func(t *testing.T, dir string) []measured {
				path := filepath.Join(dir, "image")
				rehEvTCreate(t, dir, "image", nil, 0o755)
				if err := os.Truncate(path, 512<<20+1); err != nil {
					t.Fatal(err)
				}
				return []measured{run(newImageDigests(), open(t, path))}
			},
			want: func() []measured { return []measured{{Refused: "identity"}} },
		},
		"error: an image that grows while it is hashed is refused and its digest is not kept": {
			run: func(t *testing.T, dir string) []measured {
				path := filepath.Join(dir, "image")
				rehEvTCreate(t, dir, "image", []byte("first image\n"), 0o755)
				c := newImageDigests()
				f := open(t, path)
				f.before = func() {
					w, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
					if err != nil {
						t.Errorf("open the image for append: %v", err)
						return
					}
					_, werr := w.WriteString("grown\n")
					if cerr := w.Close(); werr != nil || cerr != nil {
						t.Errorf("append to the image: %v %v", werr, cerr)
					}
				}
				first := run(c, f)
				first.Read = 0
				return []measured{first, run(c, open(t, path))}
			},
			want: func() []measured {
				return []measured{{Refused: "identity"}, {Digest: digest("first image\ngrown\n"), Read: 18}}
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := tt.run(t, rehEvTRoot(t))
			if diff := gocmp.Diff(tt.want(), got); diff != "" {
				t.Fatalf("measurements mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
