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

package release

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

func TestMain(m *testing.M) {
	venue.Require()
	// An implementation that ignores Client.HTTP must fail here instead of reaching a real host.
	http.DefaultTransport = relTRefusingTransport{}
	os.Exit(m.Run())
}

type relTRefusingTransport struct{}

func (relTRefusingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("the default HTTP transport is disabled in the release tests")
}

const (
	relTMetadataURL      = "https://api.github.com/repos/raine/claude-code-proxy/releases/latest"
	relTAsset            = "claude-code-proxy-linux-amd64.tar.gz"
	relTChecksumAsset    = "claude-code-proxy-linux-amd64.sha256"
	relTArchiveURL       = "https://objects.githubusercontent.com/download/archive?X-Amz-Signature=fixture-signature"
	relTChecksumURL      = "https://objects.githubusercontent.com/download/checksum?X-Amz-Signature=fixture-signature"
	relTTag              = "v1.2.3"
	relTPayload          = "#!/bin/sh\necho fixture proxy\n"
	relTAccept           = "application/vnd.github+json"
	relTAgent            = "model-gateway"
	relTLogFetch         = "fetching latest release of raine/claude-code-proxy...\n"
	relTLogDownload      = "downloading claude-code-proxy-linux-amd64.tar.gz (v1.2.3)...\n"
	relTLogVerified      = "sha256 verified\n"
	relTLogSuccess       = relTLogFetch + relTLogDownload + relTLogVerified
	relTInvalidArchive   = "extract failed: invalid release archive"
	relTInvalidURL       = "invalid release download URL"
	relTStageInvalid     = "invalid proxy staging directory"
	relTStagedExists     = "staged proxy already exists"
	relTForeignContent   = "foreign replacement\n"
	relTProxyName        = "claude-code-proxy"
	relTWatchdog         = 60 * time.Second
	relTWatchdogDrain    = 15 * time.Second
	relTFixtureEpochSecs = 1700000000
)

// relTDefaultLimits are the production ceilings, spelled as the contract gives them.
var relTDefaultLimits = limits{metadata: 8 << 20, checksum: 4 << 10, archive: 512 << 20, expanded: 1 << 30, entries: 4096}

// relTMarkers are credential, signature and helper-output values planted by the fixtures. None may appear in a
// returned error or a log line, whatever else those contain.
var relTMarkers = []string{
	"fixture-gh-value", "fixture-github-value", "fixture-env-value", "fixture-decoy-value",
	"fixture-signature", "fixture-gh-stderr",
}

// The complete contractual progress lines of the linux/amd64 rows. A row forbids exactly these lines for each
// milestone it proves was not reached; any other line, such as a diagnostic that starts with the same words, stays
// allowed.
var (
	relTMilestoneFetch = []string{
		"fetching latest release of raine/claude-code-proxy...",
		"fetching latest release of raine/claude-code-proxy (authenticated via GH_TOKEN)...",
		"fetching latest release of raine/claude-code-proxy (authenticated via GITHUB_TOKEN)...",
		"fetching latest release of raine/claude-code-proxy (authenticated via gh auth token)...",
	}
	relTMilestoneDownload = []string{"downloading claude-code-proxy-linux-amd64.tar.gz (v1.2.3)..."}
	relTMilestoneVerified = []string{"sha256 verified"}
)

// relTUnreached lists the complete milestone lines that want does not reach, for a row whose want is exactly the
// progress the outcome proves.
func relTUnreached(want string) []string {
	var out []string
	if !strings.Contains(want, "fetching latest release") {
		out = append(out, relTMilestoneFetch...)
	}
	if !strings.Contains(want, "downloading ") {
		out = append(out, relTMilestoneDownload...)
	}
	if !strings.Contains(want, relTMilestoneVerified[0]) {
		out = append(out, relTMilestoneVerified...)
	}
	return out
}

// relTCreated holds the identity of every entry a fixture created, by absolute path, so that a check can tell an
// untouched entry from one removed and created again with the same contents.
var relTCreated sync.Map

// relTRegister records the identity of the entry now at path. For a file or a directory it also keeps a descriptor
// open until the row ends, so that the inode cannot be freed and handed to a replacement with the same number.
// The registration is removed when the row ends.
func relTRegister(t testing.TB, path string) {
	t.Helper()
	if err := relTHold(t, path); err != nil {
		t.Fatalf("fixture: %v", err)
	}
}

// relTHold is relTRegister for a goroutine other than the test's own: it reports instead of stopping the test.
func relTHold(t testing.TB, path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("lstat %s: %w", path, err)
	}
	if info.Mode().IsRegular() || info.IsDir() {
		ref, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if err != nil {
			return fmt.Errorf("hold %s: %w", path, err)
		}
		if held, err := ref.Stat(); err != nil || !os.SameFile(held, info) {
			_ = ref.Close()
			return fmt.Errorf("%s changed while it was registered", path)
		}
		t.Cleanup(func() { _ = ref.Close() })
	}
	relTCreated.Store(path, info)
	t.Cleanup(func() { relTCreated.Delete(path) })
	return nil
}

// relTID is the device and inode of a file.
type relTID struct{ dev, ino uint64 }

// relTIDOfStat returns the identity in a stat record.
func relTIDOfStat(st *unix.Stat_t) relTID {
	return relTID{dev: uint64(st.Dev), ino: st.Ino} //nolint:gosec // A device number is compared, never computed with.
}

// relTIDOfInfo returns the identity of an entry the fixture registered.
func relTIDOfInfo(info fs.FileInfo) (relTID, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return relTID{}, false
	}
	return relTID{dev: uint64(st.Dev), ino: st.Ino}, true //nolint:gosec // A device number is compared, never computed with.
}

// relTModeOf converts a stat mode the way os.Lstat does, so that a node read through a descriptor compares equal
// to one the fixture read back by path.
func relTModeOf(raw uint32) fs.FileMode {
	mode := fs.FileMode(raw & 0o777)
	switch raw & unix.S_IFMT {
	case unix.S_IFBLK:
		mode |= fs.ModeDevice
	case unix.S_IFCHR:
		mode |= fs.ModeDevice | fs.ModeCharDevice
	case unix.S_IFDIR:
		mode |= fs.ModeDir
	case unix.S_IFIFO:
		mode |= fs.ModeNamedPipe
	case unix.S_IFLNK:
		mode |= fs.ModeSymlink
	case unix.S_IFSOCK:
		mode |= fs.ModeSocket
	}
	if raw&unix.S_ISGID != 0 {
		mode |= fs.ModeSetgid
	}
	if raw&unix.S_ISUID != 0 {
		mode |= fs.ModeSetuid
	}
	if raw&unix.S_ISVTX != 0 {
		mode |= fs.ModeSticky
	}
	return mode
}

// relTReader reads a tree through held directory descriptors; see relTReadAt.
type relTReader struct {
	t     testing.TB
	want  map[string]relTNode
	ids   map[string]relTID
	nodes map[string]relTNode
	seen  map[string]relTID
}

// relTReadAt reads the tree under the held directory dir without following a link and without opening an entry
// before it is identified. want lists the expected entries by slash-separated relative path, and ids the identity
// an expected entry must have where the fixture knows it. An entry that want does not list, or whose type or
// identity differs from the expectation, is recorded by its mode alone and never opened; an expected regular file
// of unknown identity is opened only when it has a single link. A regular file is opened relative to its
// directory with O_NOFOLLOW, must be the inode just identified, and is read up to its expected length plus one
// byte; a directory is entered the same way. A nil want reads a tree no call has touched yet, each file up to its
// size plus one byte. It returns the entries and their identities.
func relTReadAt(t testing.TB, dir *os.File, want map[string]relTNode, ids map[string]relTID) (map[string]relTNode, map[string]relTID) {
	t.Helper()
	r := &relTReader{t: t, want: want, ids: ids, nodes: make(map[string]relTNode), seen: make(map[string]relTID)}
	r.read(int(dir.Fd()), "")
	return r.nodes, r.seen
}

func (r *relTReader) read(dirfd int, prefix string) {
	r.t.Helper()
	names, err := relTNamesAt(dirfd)
	if err != nil {
		r.t.Errorf("list %q through its held descriptor: %v", prefix, err)
		return
	}
	for _, name := range names {
		rel := name
		if prefix != "" {
			rel = prefix + "/" + name
		}
		var st unix.Stat_t
		if err := unix.Fstatat(dirfd, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			r.t.Errorf("fstatat %s: %v", rel, err)
			continue
		}
		node := relTNode{Mode: relTModeOf(uint32(st.Mode))}
		id := relTIDOfStat(&st)
		r.nodes[rel], r.seen[rel] = node, id
		limit, ok := r.trusted(rel, node.Mode, id, &st)
		if !ok {
			continue
		}
		switch {
		case node.Mode&fs.ModeSymlink != 0:
			buf := make([]byte, limit)
			n, err := unix.Readlinkat(dirfd, name, buf)
			if err != nil {
				r.t.Errorf("readlinkat %s: %v", rel, err)
				continue
			}
			node.Link = string(buf[:n])
		case node.Mode.IsRegular():
			data, err := relTReadFileAt(dirfd, name, id, limit)
			if err != nil {
				r.t.Errorf("%s: %v", rel, err)
				continue
			}
			node.Data = data
		case node.Mode.IsDir():
			fd, err := relTOpenAt(dirfd, name, unix.O_DIRECTORY, id)
			if err != nil {
				r.t.Errorf("%s: %v", rel, err)
				continue
			}
			r.read(fd, rel)
			_ = unix.Close(fd)
		}
		r.nodes[rel] = node
	}
}

// trusted decides whether an identified entry may be opened, and how many bytes a read of it may return.
func (r *relTReader) trusted(rel string, mode fs.FileMode, id relTID, st *unix.Stat_t) (int, bool) {
	r.t.Helper()
	if r.want == nil {
		return int(max(st.Size, 4095)) + 1, true
	}
	w, ok := r.want[rel]
	if !ok || w.Mode.Type() != mode.Type() {
		return 0, false
	}
	if wantID, known := r.ids[rel]; known {
		if wantID != id {
			r.t.Errorf("%s is not the entry the fixture created: it was removed and created again", rel)
			return 0, false
		}
	} else if mode.IsRegular() && st.Nlink != 1 {
		r.t.Errorf("%s has %d links; a file the fixture did not create is read only when it has one", rel, st.Nlink)
		return 0, false
	}
	return max(len(w.Data), len(w.Link)) + 1, true
}

// relTNamesAt lists the names in the directory held by dirfd, through a fresh descriptor of that same directory.
func relTNamesAt(dirfd int) ([]string, error) {
	fd, err := unix.Openat(dirfd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), ".")
	defer func() { _ = dir.Close() }()
	names, err := dir.Readdirnames(-1)
	slices.Sort(names)
	return names, err
}

// relTOpenAt opens name relative to dirfd without following a link and requires the opened file to be the inode
// identified before.
func relTOpenAt(dirfd int, name string, flags int, id relTID) (int, error) {
	fd, err := unix.Openat(dirfd, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC|flags, 0)
	if err != nil {
		return -1, fmt.Errorf("open relative to its directory: %w", err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("fstat the opened entry: %w", err)
	}
	if relTIDOfStat(&st) != id {
		_ = unix.Close(fd)
		return -1, errors.New("changed between identification and opening")
	}
	return fd, nil
}

// relTReadFileAt reads at most limit bytes of the regular file name, relative to dirfd, once it is the inode
// identified before.
func relTReadFileAt(dirfd int, name string, id relTID, limit int) (string, error) {
	fd, err := relTOpenAt(dirfd, name, 0, id)
	if err != nil {
		return "", err
	}
	file := os.NewFile(uintptr(fd), name)
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, int64(limit)))
	return string(data), err
}

// relTRegisteredIDs returns the identities the fixture registered for the expected entries under root.
func relTRegisteredIDs(root string, want map[string]relTNode) map[string]relTID {
	out := make(map[string]relTID)
	for rel := range want {
		if info, ok := relTCreated.Load(filepath.Join(root, filepath.FromSlash(rel))); ok {
			if id, ok := relTIDOfInfo(info.(fs.FileInfo)); ok {
				out[rel] = id
			}
		}
	}
	return out
}

// relTHosts are the only logical authorities the fixture transport routes; any other host is refused.
var relTHosts = map[string]bool{
	"api.github.com":                true,
	"objects.githubusercontent.com": true,
	"mirror.example.test":           true,
	"cdn.example.test":              true,
}

// relTAsksGitHubMedia reports whether an Accept value lists the media type application/vnd.github+json itself;
// other GitHub media types such as application/vnd.github.raw+json do not count.
func relTAsksGitHubMedia(accept string) bool {
	for _, part := range relTSplitOutsideQuotes(accept) {
		if mediaType, _, err := mime.ParseMediaType(strings.TrimSpace(part)); err == nil && mediaType == relTAccept {
			return true
		}
	}
	return false
}

// relTSplitOutsideQuotes splits an Accept value at the commas that are not inside a quoted string, so that a
// parameter such as note="a,b" stays with its media type.
func relTSplitOutsideQuotes(s string) []string {
	var parts []string
	quoted, escaped, start := false, false, 0
	for i := range len(s) {
		c := s[i]
		switch {
		case escaped:
			escaped = false
		case quoted && c == '\\':
			escaped = true
		case c == '"':
			quoted = !quoted
		case c == ',' && !quoted:
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	return append(parts, s[start:])
}

// relTRequest is one request as a fixture server received it. Authorization holds every value of the header (nil
// when absent). Accept is recorded only when it lists the GitHub metadata media type; any other Accept is left
// empty, because only the metadata request is told what to accept.
type relTRequest struct {
	Method        string
	URL           string
	Authorization []string
	Accept        string
	UserAgent     string
}

func relTAPI(url, authorization string) relTRequest {
	r := relTRequest{Method: http.MethodGet, URL: url, Accept: relTAccept, UserAgent: relTAgent}
	if authorization != "" {
		r.Authorization = []string{authorization}
	}
	return r
}

func relTDownload(url string) relTRequest {
	return relTRequest{Method: http.MethodGet, URL: url, UserAgent: relTAgent}
}

// relTWorld serves fixed logical HTTPS and HTTP authorities from local servers and records every request.
type relTWorld struct {
	mu       sync.Mutex
	routes   map[string]http.HandlerFunc
	requests []relTRequest
	secure   *httptest.Server
	plain    *httptest.Server
	// release is closed at cleanup so that every stalled handler returns before the servers close.
	release chan struct{}
}

func relTNewWorld(t testing.TB) *relTWorld {
	t.Helper()
	w := &relTWorld{routes: make(map[string]http.HandlerFunc), release: make(chan struct{})}
	w.secure = httptest.NewTLSServer(w.handler("https"))
	t.Cleanup(w.secure.Close)
	w.plain = httptest.NewServer(w.handler("http"))
	t.Cleanup(w.plain.Close)
	t.Cleanup(func() { close(w.release) })
	return w
}

func (w *relTWorld) handler(scheme string) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		host := r.Host
		// An explicit default port names the same origin; record it the way the route table spells it.
		if scheme == "https" {
			host = strings.TrimSuffix(host, ":443")
		} else {
			host = strings.TrimSuffix(host, ":80")
		}
		url := scheme + "://" + host + r.URL.RequestURI()
		accept := strings.Join(r.Header.Values("Accept"), ", ")
		if !relTAsksGitHubMedia(accept) {
			accept = ""
		}
		w.mu.Lock()
		w.requests = append(w.requests, relTRequest{
			Method:        r.Method,
			URL:           url,
			Authorization: slices.Clone(r.Header.Values("Authorization")),
			Accept:        accept,
			UserAgent:     strings.Join(r.Header.Values("User-Agent"), ", "),
		})
		route := w.routes[url]
		w.mu.Unlock()
		if route == nil {
			http.NotFound(rw, r)
			return
		}
		route(rw, r)
	})
}

func (w *relTWorld) route(url string, h http.HandlerFunc) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.routes[url] = h
}

func (w *relTWorld) seen() []relTRequest {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.requests)
}

func (w *relTWorld) seenURLs() []string {
	var urls []string
	for _, r := range w.seen() {
		urls = append(urls, r.URL)
	}
	return urls
}

// checkGets fails unless every recorded request used GET.
func (w *relTWorld) checkGets(t testing.TB) {
	t.Helper()
	for _, r := range w.seen() {
		if r.Method != http.MethodGet {
			t.Errorf("request %s used %s, want GET", r.URL, r.Method)
		}
	}
}

// wait blocks a handler until the test ends, the client goes away or d passes; it reports whether d passed.
func (w *relTWorld) wait(r *http.Request, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-w.release:
		return false
	case <-r.Context().Done():
		return false
	case <-timer.C:
		return true
	}
}

// client returns a Client whose transport routes the fixed logical authorities to the local servers.
// Ports 443 and 8443 reach the TLS server, port 80 the plain one; every other authority is refused.
func (w *relTWorld) client(t testing.TB, environ []string, log *relTLog) Client {
	t.Helper()
	base, ok := w.secure.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatal("fixture: the TLS test server has no *http.Transport")
	}
	transport := base.Clone()
	transport.TLSClientConfig.ServerName = "example.com"
	secureAddr, plainAddr := w.secure.Listener.Addr().String(), w.plain.Listener.Addr().String()
	var dialer net.Dialer
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		if !relTHosts[host] {
			return nil, fmt.Errorf("fixture transport refuses host %q", host)
		}
		switch port {
		case "443", "8443":
			return dialer.DialContext(ctx, network, secureAddr)
		case "80":
			return dialer.DialContext(ctx, network, plainAddr)
		}
		return nil, fmt.Errorf("fixture transport refuses port %q", port)
	}
	t.Cleanup(transport.CloseIdleConnections)
	return Client{HTTP: &http.Client{Transport: transport}, Environ: environ, Log: log}
}

// relTLog is a release log that may be written from any goroutine.
type relTLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *relTLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *relTLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// relTCheckMarkers fails when text carries any planted credential, signature or helper-output value.
func relTCheckMarkers(t testing.TB, what, text string) {
	t.Helper()
	for _, m := range relTMarkers {
		if strings.Contains(text, m) {
			t.Errorf("%s discloses %q: %q", what, m, text)
		}
	}
}

// relTCheckLog requires the lines of want, in that order, among the log's lines; other lines may sit between
// them. Every line ends in LF, no line carries a planted marker, and no line is one of the unreached milestone
// lines.
func relTCheckLog(t testing.TB, log, want string, unreached ...string) {
	t.Helper()
	if log != "" && !strings.HasSuffix(log, "\n") {
		t.Errorf("log does not end with a line feed: %q", log)
	}
	var got []string
	if log != "" {
		got = strings.Split(strings.TrimSuffix(log, "\n"), "\n")
	}
	for _, line := range got {
		relTCheckMarkers(t, "log line", line)
		for _, f := range unreached {
			if line == strings.TrimSuffix(f, "\n") {
				t.Errorf("log has the line %q, which this outcome must not report; log:\n%s", line, log)
			}
		}
	}
	if want == "" {
		return
	}
	next := 0
	for line := range strings.SplitSeq(strings.TrimSuffix(want, "\n"), "\n") {
		for next < len(got) && got[next] != line {
			next++
		}
		if next == len(got) {
			t.Errorf("log lacks %q in order; want the lines\n%s\ngot:\n%s", line, want, log)
			return
		}
		next++
	}
}

// relTEnviron returns a child environment whose PATH is an empty private directory, so no real gh can be found.
func relTEnviron(t testing.TB, extra ...string) []string {
	t.Helper()
	return append([]string{"PATH=" + relTPrivateDir(t)}, extra...)
}

func relTPrivateDir(t testing.TB) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("fixture: resolve temporary directory: %v", err)
	}
	return dir
}

// relTStage creates a clean absolute 0700 staging directory with no symlink at its entry, and holds, from before
// the call, a descriptor of its parent and one of the directory itself, so that the final check reads the binding
// of the staging name through the parent without following a link and the entries through the directory.
func relTStage(t testing.TB) string {
	t.Helper()
	stage := filepath.Join(relTPrivateDir(t), "stage")
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatalf("fixture: create staging directory: %v", err)
	}
	if err := os.Chmod(stage, 0o700); err != nil {
		t.Fatalf("fixture: chmod staging directory: %v", err)
	}
	relTRegister(t, stage)
	parent, err := os.Open(filepath.Dir(stage))
	if err != nil {
		t.Fatalf("fixture: hold the parent of the staging directory: %v", err)
	}
	t.Cleanup(func() { _ = parent.Close() })
	made, err := relTFstatat(parent, filepath.Base(stage))
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	fd, err := relTOpenAt(int(parent.Fd()), filepath.Base(stage), unix.O_DIRECTORY, relTIDOfStat(&made))
	if err != nil {
		t.Fatalf("fixture: hold the staging directory: %v", err)
	}
	dir := os.NewFile(uintptr(fd), stage)
	t.Cleanup(func() { _ = dir.Close() })
	relTStageParents.Store(stage, relTStageParent{dir: parent, stage: dir, made: made})
	t.Cleanup(func() { relTStageParents.Delete(stage) })
	return stage
}

// relTStageParent holds, from before the call, a descriptor of a staging directory's parent, one of the staging
// directory itself, and the binding the staging name had when the row made it.
type relTStageParent struct {
	dir   *os.File
	stage *os.File
	made  unix.Stat_t
}

// relTStageParents maps each staging path of a running row to its held descriptors.
var relTStageParents sync.Map

// relTHeld returns the descriptors held for stage.
func relTHeld(t testing.TB, stage string) relTStageParent {
	t.Helper()
	held, ok := relTStageParents.Load(stage)
	if !ok {
		t.Fatalf("fixture: %s has no held descriptors", stage)
	}
	return held.(relTStageParent)
}

// relTFstatat reads the binding of name in dir without following a symbolic link.
func relTFstatat(dir *os.File, name string) (unix.Stat_t, error) {
	var st unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return st, fmt.Errorf("fstatat %s: %w", name, err)
	}
	return st, nil
}

// relTSameBinding reports whether two bindings name the same inode.
func relTSameBinding(a, b unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino
}

// relTCheckBindingIdentity requires the staging name, read through the held parent without following links, to be
// still the directory the row made, whatever its mode. It reports whether it is.
func relTCheckBindingIdentity(t testing.TB, stage string) bool {
	t.Helper()
	p := relTHeld(t, stage)
	if now, err := relTFstatat(p.dir, filepath.Base(stage)); err != nil || !relTSameBinding(now, p.made) {
		t.Errorf("the staging name no longer refers to the directory the row made (%v)", err)
		return false
	}
	return true
}

// relTCheckBinding requires the staging name, read through the held parent without following links, to be still
// the 0700 directory the row made. It reports whether it is.
func relTCheckBinding(t testing.TB, stage string) bool {
	t.Helper()
	p := relTHeld(t, stage)
	now, err := relTFstatat(p.dir, filepath.Base(stage))
	if err != nil || !relTSameBinding(now, p.made) || now.Mode&unix.S_IFMT != unix.S_IFDIR || now.Mode&0o7777 != 0o700 {
		t.Errorf("the staging name no longer refers to the 0700 directory the row made (%v)", err)
		return false
	}
	return true
}

// relTNode is one directory entry as Lstat and a read see it.
type relTNode struct {
	Mode fs.FileMode
	Data string
	Link string
}

// relTLstatNode reads back an entry the fixture just created, so no mode is assumed for a symbolic link or for
// anything the umask touched.
func relTLstatNode(t testing.TB, path string) relTNode {
	t.Helper()
	relTRegister(t, path)
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("fixture: lstat %s: %v", path, err)
	}
	node := relTNode{Mode: info.Mode()}
	switch {
	case info.Mode()&fs.ModeSymlink != 0:
		if node.Link, err = os.Readlink(path); err != nil {
			t.Fatalf("fixture: readlink %s: %v", path, err)
		}
	case info.Mode().IsRegular():
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("fixture: read %s: %v", path, err)
		}
		node.Data = string(data)
	}
	return node
}

// relTWriteFile writes a fixture file with an explicit mode and returns its state as read back.
func relTWriteFile(t testing.TB, path, data string, mode fs.FileMode) relTNode {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatalf("fixture: write %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("fixture: chmod %s: %v", path, err)
	}
	return relTLstatNode(t, path)
}

// relTBystanders fills stage with entries the release client must leave exactly as they are, including a file
// that has the archive asset's own name, and returns their state as read back after creation.
func relTBystanders(t testing.TB, stage string) map[string]relTNode {
	t.Helper()
	notes := filepath.Join(stage, "notes")
	if err := os.Mkdir(notes, 0o700); err != nil {
		t.Fatalf("fixture: bystander directory: %v", err)
	}
	if err := os.Chmod(notes, 0o700); err != nil {
		t.Fatalf("fixture: bystander directory mode: %v", err)
	}
	if err := os.Symlink("missing-target", filepath.Join(stage, "stale-link")); err != nil {
		t.Fatalf("fixture: bystander symlink: %v", err)
	}
	return map[string]relTNode{
		"keep.txt":        relTWriteFile(t, filepath.Join(stage, "keep.txt"), "bystander\n", 0o600),
		relTAsset:         relTWriteFile(t, filepath.Join(stage, relTAsset), "bystander archive\n", 0o600),
		"notes":           relTLstatNode(t, notes),
		"notes/inner.txt": relTWriteFile(t, filepath.Join(notes, "inner.txt"), "inner\n", 0o600),
		"stale-link":      relTLstatNode(t, filepath.Join(stage, "stale-link")),
	}
}

// relTWith returns a copy of base with the extra entries added.
func relTWith(base, extra map[string]relTNode) map[string]relTNode {
	out := make(map[string]relTNode, len(base)+len(extra))
	maps.Copy(out, base)
	maps.Copy(out, extra)
	return out
}

// relTStagedNode is the expected state of a published proxy: mode exactly 0755 and the candidate's bytes.
func relTStagedNode(payload string) relTNode {
	return relTNode{Mode: 0o755, Data: payload}
}

// relTStaged is the published state of the ordinary candidate.
var relTStaged = relTStagedNode(relTPayload)

// relTCheckStage runs after the call returned. It requires the staging name to be still the directory the row
// made and stops there when it is not; otherwise it compares the entries, read through the staging directory's
// held descriptor, with want (the bystanders and any foreign entry the fixture inserted, unchanged, plus the
// verified proxy on success), and requires each registered entry to be the inode the fixture created.
func relTCheckStage(t testing.TB, stage string, want map[string]relTNode) {
	t.Helper()
	if !relTCheckBinding(t, stage) {
		return
	}
	relTCheckEntries(t, relTHeld(t, stage).stage, stage, want)
}

// relTCheckEntries compares the entries under the held directory dir, whose binding was already checked, with
// want, and requires each entry registered under root to be the inode the fixture created.
func relTCheckEntries(t testing.TB, dir *os.File, root string, want map[string]relTNode) {
	t.Helper()
	got, _ := relTReadAt(t, dir, want, relTRegisteredIDs(root, want))
	if diff := gocmp.Diff(want, got); diff != "" {
		t.Errorf("entries of %s (-want +got):\n%s", root, diff)
	}
}

// relTMember is one tar member of a fixture archive. A zero Type is a regular file.
type relTMember struct {
	Name string
	Type byte
	Body string
	Link string
	Mode int64
	PAX  map[string]string
}

// relTTar writes the members with archive/tar, then appends padding zero bytes after the end-of-archive blocks.
func relTTar(t testing.TB, members []relTMember, padding int) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, m := range members {
		typ := m.Type
		if typ == 0 {
			typ = tar.TypeReg
		}
		mode := m.Mode
		if mode == 0 {
			mode = 0o644
			if typ == tar.TypeDir {
				mode = 0o755
			}
		}
		hdr := &tar.Header{
			Typeflag:   typ,
			Name:       m.Name,
			Linkname:   m.Link,
			Mode:       mode,
			ModTime:    time.Unix(relTFixtureEpochSecs, 0),
			PAXRecords: m.PAX,
		}
		if typ == tar.TypeReg {
			hdr.Size = int64(len(m.Body))
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("fixture: tar header %q: %v", m.Name, err)
		}
		if typ == tar.TypeReg {
			if _, err := tw.Write([]byte(m.Body)); err != nil {
				t.Fatalf("fixture: tar body %q: %v", m.Name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("fixture: tar close: %v", err)
	}
	buf.Write(make([]byte, padding))
	return buf.Bytes()
}

func relTGzip(t testing.TB, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("fixture: gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("fixture: gzip close: %v", err)
	}
	return buf.Bytes()
}

// relTArchive is the ordinary archive: one regular claude-code-proxy at the root.
func relTArchive(t testing.TB) []byte {
	t.Helper()
	return relTGzip(t, relTTar(t, []relTMember{{Name: relTProxyName, Body: relTPayload, Mode: 0o755}}, 0))
}

// relTBinary is a deterministic binary candidate of n bytes, much larger than one read buffer, whose first and
// last bytes differ from each other and from the bytes around them.
func relTBinary(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((i*131 + i/251) % 249)
	}
	b[0], b[n-1] = 0xfa, 0xfe
	return string(b)
}

func relTHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// relTChecksum is the ordinary checksum file of archive for asset.
func relTChecksum(archive []byte, asset string) string {
	return relTHex(archive) + "  " + asset + "\n"
}

type relTAssetDoc struct {
	Name  string `json:"name"`
	URL   string `json:"browser_download_url"`
	Size  int    `json:"size"`
	State string `json:"state"`
}

type relTReleaseDoc struct {
	ID     int            `json:"id"`
	Tag    string         `json:"tag_name"`
	Draft  bool           `json:"draft"`
	Assets []relTAssetDoc `json:"assets"`
	Body   string         `json:"body"`
}

// relTMetadata encodes a release document; the fields other than tag_name and the asset name and URL stand for the
// many fields a real release carries, which the client must ignore.
func relTMetadata(t testing.TB, tag string, assets ...[2]string) []byte {
	t.Helper()
	return relTMetadataBody(t, tag, "", assets...)
}

func relTMetadataBody(t testing.TB, tag, body string, assets ...[2]string) []byte {
	t.Helper()
	doc := relTReleaseDoc{ID: 7, Tag: tag, Assets: []relTAssetDoc{}, Body: body}
	for _, a := range assets {
		doc.Assets = append(doc.Assets, relTAssetDoc{Name: a[0], URL: a[1], Size: 1, State: "uploaded"})
	}
	data, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("fixture: encode metadata: %v", err)
	}
	return data
}

// relTStandardAssets names the ordinary archive and checksum assets of linux/amd64.
var relTStandardAssets = [][2]string{{relTAsset, relTArchiveURL}, {relTChecksumAsset, relTChecksumURL}}

// serveRelease routes the ordinary metadata, checksum and archive of linux/amd64.
func (w *relTWorld) serveRelease(t testing.TB, archive []byte) {
	t.Helper()
	w.route(relTMetadataURL, relTBody(relTMetadata(t, relTTag, relTStandardAssets...)))
	w.route(relTChecksumURL, relTBody([]byte(relTChecksum(archive, relTAsset))))
	w.route(relTArchiveURL, relTBody(archive))
}

// relTStandardRequests are the three requests of an ordinary anonymous acquisition.
var relTStandardRequests = []relTRequest{relTAPI(relTMetadataURL, ""), relTDownload(relTChecksumURL), relTDownload(relTArchiveURL)}

// relTBody answers 200 with an explicit Content-Length.
func relTBody(body []byte) http.HandlerFunc {
	return func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Content-Length", strconv.Itoa(len(body)))
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write(body)
	}
}

// relTChunked answers 200 without a Content-Length: the body goes out in two flushed chunks.
func relTChunked(body []byte) http.HandlerFunc {
	return func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(http.StatusOK)
		half := len(body) / 2
		_, _ = rw.Write(body[:half])
		rw.(http.Flusher).Flush()
		_, _ = rw.Write(body[half:])
	}
}

// withheld answers 200 without a Content-Length, sends body and then withholds the end of the body until the
// client goes away or the test ends.
func (w *relTWorld) withheld(body []byte) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write(body)
		rw.(http.Flusher).Flush()
		w.wait(r, time.Hour)
	}
}

// relTCountingTransport hands the body of one URL to the client through body, which delivers a fixed number of
// bytes and records any read the client makes after them, without waiting for the server.
type relTCountingTransport struct {
	base http.RoundTripper
	url  string
	body *relTCountedBody
}

func (c relTCountingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := c.base.RoundTrip(r)
	if err != nil || r.URL.String() != c.url {
		return resp, err
	}
	c.body.mu.Lock()
	c.body.rc = resp.Body
	c.body.mu.Unlock()
	resp.Body = c.body
	return resp, nil
}

// relTCountedBody counts what the client has read of one response body; left is how many bytes it still delivers.
type relTCountedBody struct {
	mu       sync.Mutex
	rc       io.ReadCloser
	left     int64
	overread bool
}

// errRelTOverread is what a read past the decisive byte returns; it ends that read at once.
var errRelTOverread = errors.New("fixture: read past the byte that decides the limit")

func (b *relTCountedBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.left <= 0 {
		b.overread = true
		return 0, errRelTOverread
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.rc.Read(p)
	b.left -= int64(n)
	return n, err
}

func (b *relTCountedBody) Close() error {
	b.mu.Lock()
	rc := b.rc
	b.mu.Unlock()
	if rc == nil {
		return nil
	}
	return rc.Close()
}

func (b *relTCountedBody) readPast() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.overread
}

func relTStatus(code int) http.HandlerFunc {
	return func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(code)
	}
}

// relTRedirect answers code with exactly the given Location value, which may be empty.
func relTRedirect(code int, location string) http.HandlerFunc {
	return func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header()["Location"] = []string{location}
		rw.WriteHeader(code)
	}
}

// relTCall is one invocation of the unit. A nil max calls StageProxy; otherwise stageProxy with max and sync.
// An empty platform means linux/amd64 unless verbatim is set. A zero watchdog is relTWatchdog.
type relTCall struct {
	ctx          context.Context
	client       Client
	stage        string
	goos, goarch string
	verbatim     bool
	max          *limits
	sync         func(*os.File) error
	watchdog     time.Duration
}

type relTOutcome struct {
	path     string
	err      error
	panicked bool
	value    any
}

// relTRun runs the unit in its own goroutine, turns a panic into a failure of the calling row only, and bounds the
// call with a watchdog that cancels it; the watchdog only stops a hang, it proves nothing.
func relTRun(t testing.TB, call relTCall) (string, error) {
	t.Helper()
	if call.goos == "" && call.goarch == "" && !call.verbatim {
		call.goos, call.goarch = "linux", "amd64"
	}
	parent := call.ctx
	if parent == nil {
		parent = t.Context()
	}
	watchdog := call.watchdog
	if watchdog == 0 {
		watchdog = relTWatchdog
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	done := make(chan relTOutcome, 1)
	go func() {
		defer func() {
			if p := recover(); p != nil {
				done <- relTOutcome{panicked: true, value: p}
			}
		}()
		var out relTOutcome
		if call.max == nil {
			out.path, out.err = call.client.StageProxy(ctx, call.stage, call.goos, call.goarch)
		} else {
			out.path, out.err = call.client.stageProxy(ctx, call.stage, call.goos, call.goarch, *call.max, call.sync)
		}
		done <- out
	}()
	timer := time.NewTimer(watchdog)
	defer timer.Stop()
	var out relTOutcome
	select {
	case out = <-done:
	case <-timer.C:
		// A result that is already there is used; the watchdog is hang protection, not a timing check.
		select {
		case out = <-done:
		default:
			cancel()
			drain := time.NewTimer(relTWatchdogDrain)
			defer drain.Stop()
			select {
			case out = <-done:
				t.Fatalf("the release call did not return within %v; after cancellation it returned %q, %v", watchdog, out.path, out.err)
			case <-drain.C:
				t.Fatalf("the release call did not return within %v, nor %v after cancellation", watchdog, relTWatchdogDrain)
			}
		}
	}
	if out.panicked {
		t.Fatalf("the release call panicked: %v", out.value)
	}
	return out.path, out.err
}

// relTCheckResult compares the returned path and error with a success (wantErr "": the error must be nil) or a
// refusal (the error's text must equal wantErr), and searches the error for planted markers.
func relTCheckResult(t testing.TB, stage, path string, err error, wantErr string) {
	t.Helper()
	if wantErr == "" {
		if err != nil {
			t.Errorf("error = %#v (%q), want nil", err, err.Error())
		}
		if want := filepath.Join(stage, relTProxyName); path != want {
			t.Errorf("returned path = %q, want %q", path, want)
		}
		return
	}
	if err == nil {
		t.Errorf("error = nil, want %q", wantErr)
	} else {
		relTCheckMarkers(t, "error", err.Error())
		if diff := gocmp.Diff(wantErr, err.Error()); diff != "" {
			t.Errorf("error (-want +got):\n%s", diff)
		}
	}
	if path != "" {
		t.Errorf("returned path = %q, want empty", path)
	}
}

// relTReplace replaces every placeholder of a checksum template.
func relTReplace(template string, archive []byte) string {
	digest := relTHex(archive)
	return strings.NewReplacer("<hex63>", digest[:63], "<hex>", digest, "<HEX>", strings.ToUpper(digest), "<asset>", relTAsset).Replace(template)
}
