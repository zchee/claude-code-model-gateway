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

//go:build process && (darwin || linux)

package serveshim_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/gatewaytest"
	"github.com/zchee/claude-code-model-gateway/internal/venue"
)

// Process ownership in the proxy recovery rows. No test code signals or probes a process by its number.
//   - The supervisor: this test binary as the package's "supervisor" helper. The gatewaytest launcher alone starts it,
//     bounds it (hprTSupervisorLimit, killing it through its own handle) and reaps it. The row asks it to stop through
//     the fixture channel from the test function, before the test's context is cancelled.
//   - The owned fixture worker: started and reaped by the supervisor; it ends at its liveness pipe's end of file, which
//     the kernel delivers when the supervisor ends, however it ends.
//   - Stand-in proxies: byte copies of this test binary installed as <state>/bin/claude-code-proxy and started by the
//     supervisor under test, which reaps them; one whose supervisor died is reaped by the system. The package's
//     TestMain runs its venue guard, which bounds itself nominally (hprTGuardBound), and then sends a process whose
//     executable, resolved by the system and not taken from its argument list, is an installed copy to
//     hprTStandInMain, which never returns to the tests. Its first statement arms its exit timer for the row; it
//     then runs the venue guard again, accepts only "serve --no-monitor" or "--version", derives its row from where it
//     is installed and reads the row's set-up record there, and only then acquires the witness. A stand-in that is
//     refused exits without binding or writing anything.
//
// The witness is a FIFO inside a directory the row creates in its home before the supervisor starts; the row holds
// the home directory, the witness directory and the FIFO's read end open and pins both identities. Its set-up record,
// next to the witness, created exclusively and held open by the row through teardown, carries those identities, the
// configured port and the row's key; nothing of it comes from the supervisor's environment. The row's state root is
// created after the record, under a name that carries the record's device and inode, so a stand-in takes the
// record's expected identity from its own installed location and reads the record only when the file it opened is
// that one. A stand-in acquires the write end relative to the
// witness directory it opened, after checking the directory's and the FIFO's identity against the record, and checks
// the FIFO's identity again on the opened descriptor and on the name afterwards. Through it each stand-in reports,
// authenticated with the row's key, that it was asked for its version, that it is about to bind, that a bind was lost,
// that it accepted an exit request, and that it ignores SIGTERM from then on; nothing else is written to it. Teardown
// first lets the launcher reap the supervisor, then closes admission by removing the FIFO's name from the pinned
// directory after checking that the name
// is still the pinned FIFO: an open that has not happened yet finds no FIFO and the stand-in refuses, and a stand-in
// that opened it holds a writer the drain waits for. Only then is the witness drained to end of input, physically,
// with every report kept for validation after containment. End of input means that no stand-in of the row still holds
// the witness; it is containment, not proof that the supervisor reaped its descendants. When admission cannot be
// closed, or end of input cannot be read, the row fails and keeps its fixtures for the longest life of a stand-in.

const (
	// hprTProxyName is the installed proxy's file name.
	hprTProxyName = "claude-code-proxy"
	// hprTRowRecord is the row's set-up record, in the row's home next to the witness directory.
	hprTRowRecord = "stand-in-row.json"
	// hprTGuardBound nominally bounds the venue guard that the package's TestMain runs before a stand-in's own code:
	// three system queries, each bounded at 10 s plus a 1 s wait delay.
	hprTGuardBound = 33 * time.Second
	// hprTStandInLife is the default limit from the stand-in's first statement, whatever happens to its supervisor.
	hprTStandInLife = 30 * time.Second
	// hprTStandInReadyBound is the time a row gives a stand-in to answer and report its bind attempt.
	hprTStandInReadyBound = 12 * time.Second
	// hprTStandInExpired and hprTStandInRefused are a stand-in's exit statuses when its life ran out and when it refused
	// to serve.
	hprTStandInExpired = 7
	hprTStandInRefused = 2
	// hprTStandInVersion is what a stand-in prints for --version.
	hprTStandInVersion = "claude-code-proxy 9.8.7"
	// hprTContainLimit bounds teardown's first wait for end of input on the witness; the second waits up to
	// a full stand-in lifetime plus the guard that runs before its timer and a margin.
	hprTContainLimit = 10 * time.Second
	hprTMargin       = 5 * time.Second
	// hprTMaxAnswer bounds every answer body the test reads.
	hprTMaxAnswer = 4096
	// hprTMaxWitness bounds what the row reads from the witness.
	hprTMaxWitness = 64 << 10
	// hprTMaxReport bounds one report line on the witness, well below the size a FIFO writes atomically.
	hprTMaxReport = 256
)

// hprTStandInInvoked reports whether the executable this process runs, as the system resolves it, is an installed
// proxy copy: a file named claude-code-proxy in a bin directory. The argument list is not consulted. A process whose
// executable cannot be identified is neither an ordinary test binary nor a stand-in: it exits 2 here, before any
// worker or test dispatch.
func hprTStandInInvoked() bool {
	exe, err := hprTResolvedExecutable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot identify this test executable:", err)
		os.Exit(hprTStandInRefused)
	}
	return filepath.Base(exe) == hprTProxyName && filepath.Base(filepath.Dir(exe)) == "bin"
}

// hprTResolvedExecutable returns the path of the executable this process runs, with symbolic links resolved.
func hprTResolvedExecutable() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(exe)
}

// hprTStateName is the name of a restart row's state root: it carries the identity of the row's set-up record, so
// that a stand-in installed in <home>/<state>/bin takes the record's expected identity from its own location.
func hprTStateName(id hprTFileID) string { return fmt.Sprintf("state-%d-%d", id.Dev, id.Ino) }

// hprTMAC authenticates parts with the row's key.
func hprTMAC(key []byte, parts ...string) string {
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, strings.Join(parts, "\x00"))
	return hex.EncodeToString(mac.Sum(nil))
}

// hprTFileID is a file's identity: its device and inode.
type hprTFileID struct{ Dev, Ino uint64 }

func hprTIDOf(st *unix.Stat_t) hprTFileID { return hprTFileID{Dev: uint64(st.Dev), Ino: st.Ino} } //nolint:unconvert // Dev is narrower on macOS.

// hprTSetUp is the row's set-up record: the witness directory's and FIFO's identities, the configured proxy port and
// the row's key.
type hprTSetUp struct {
	DirDev   uint64 `json:"dirDev"`
	DirIno   uint64 `json:"dirIno"`
	FIFODev  uint64 `json:"fifoDev"`
	FIFOIno  uint64 `json:"fifoIno"`
	Port     int    `json:"port"`
	Key      string `json:"key"`
	Upstream string `json:"upstream,omitzero"`
}

// hprTStandInLifetime selects the timer and cleanup bound for a row.
func hprTStandInLifetime(stream bool) time.Duration {
	if !stream {
		return hprTStandInLife
	}
	// Allow the guard inside the timer, initial identity, worker readiness, and the stream request.
	// The margin covers final polls, whose checks may finish after their wait deadlines.
	return hprTGuardBound + hprTStandInReadyBound + recoveryStreamReadyBound + recoveryStreamRequestBound + 3*hprTRequestTimeout + hprTMargin
}

// hprTStandInMain is the stand-in proxy. It never returns.
func hprTStandInMain() {
	time.AfterFunc(hprTStandInLifetime(os.Getenv(realRecoveryWorkerKey) == "1"), func() { os.Exit(hprTStandInExpired) })
	venue.Require()
	serve := slices.Equal(os.Args[1:], []string{"serve", "--no-monitor"})
	auth := slices.Equal(os.Args[1:], []string{"codex", "auth", "status"})
	if !serve && !auth && !slices.Equal(os.Args[1:], []string{"--version"}) {
		os.Exit(hprTStandInRefused)
	}
	setUp, key, witness, ok := hprTStandInRow()
	if !ok {
		os.Exit(hprTStandInRefused)
	}
	nonce := rand.Text()
	// An empty PORT is reported as "-", so that every report has the same six fields.
	pid, port := strconv.Itoa(os.Getpid()), os.Getenv("PORT")
	if port == "" {
		port = "-"
	}
	report := func(kind, value string) {
		line := strings.Join([]string{kind, pid, port, nonce, value, hprTMAC(key, kind, pid, port, nonce, value)}, " ") + "\n"
		if len(line) > hprTMaxReport {
			os.Exit(hprTStandInRefused)
		}
		if n, err := unix.Write(witness, []byte(line)); err != nil || n != len(line) {
			os.Exit(hprTStandInRefused)
		}
	}
	if auth {
		if setUp.Upstream == "" {
			os.Exit(hprTStandInRefused)
		}
		fmt.Println("ChatGPT account")
		os.Exit(0)
	}
	if !serve {
		report("version", "-")
		fmt.Println(hprTStandInVersion)
		os.Exit(0)
	}
	report("serve", "-")
	if p, err := strconv.Atoi(port); err != nil || p != setUp.Port {
		os.Exit(hprTStandInRefused)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		report("lost-bind", "-")
		os.Exit(hprTStandInRefused)
	}
	mux := http.NewServeMux()
	if setUp.Upstream != "" && !mountRecoveryFixture(mux, setUp.Upstream, pid, nonce) {
		os.Exit(hprTStandInRefused)
	}
	if setUp.Upstream == "" {
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"ok":true}`)
		})
		mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"stand-in","object":"model"}]}`)
		})
	}
	mux.HandleFunc("GET /stand-in/identity", func(w http.ResponseWriter, r *http.Request) {
		challenge := r.URL.Query().Get("challenge")
		if len(challenge) != 64 {
			http.NotFound(w, r)
			return
		}
		id := hprTIdentity{PID: os.Getpid(), Parent: os.Getppid(), Nonce: nonce}
		id.MAC = hprTMAC(key, "identity", challenge, strconv.Itoa(id.PID), strconv.Itoa(id.Parent), id.Nonce)
		w.Header().Set("Content-Type", "application/json")
		_ = json.MarshalWrite(w, id)
	})
	mux.HandleFunc("GET /stand-in/exit", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		status, err := strconv.Atoi(q.Get("status"))
		want := hprTMAC(key, "exit", nonce, q.Get("status"))
		if err != nil || status < 0 || status > 125 || q.Get("nonce") != nonce || !hmac.Equal([]byte(q.Get("mac")), []byte(want)) {
			http.NotFound(w, r)
			return
		}
		// The acceptance is on the witness before the process exits; the HTTP answer may be cut off by the exit.
		report("exit", strconv.Itoa(status))
		w.Header().Set("Connection", "close")
		_, _ = io.WriteString(w, "exiting\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		os.Exit(status)
	})
	mux.HandleFunc("GET /stand-in/ignore-term", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("nonce") != nonce || !hmac.Equal([]byte(q.Get("mac")), []byte(hprTMAC(key, "ignore-term", nonce))) {
			http.NotFound(w, r)
			return
		}
		// The disposition is in force when Ignore returns, before the report: a SIGTERM from then on ends nothing, so
		// only a SIGKILL ends this lifetime before its own exit timer.
		signal.Ignore(syscall.SIGTERM)
		report("ignore-term", "-")
		_, _ = io.WriteString(w, "ignoring\n")
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: hprTRequestTimeout}
	_ = srv.Serve(ln)
	os.Exit(hprTStandInRefused)
}

// hprTStandInRow derives the row from where this executable is installed (<home>/state-<dev>-<ino>/bin/claude-code-proxy),
// takes the set-up record's expected identity from the state root's name, opens the record through the home directory
// it opened and reads it only when the opened file is that identity, and acquires the witness's write end
// relative to the witness directory, keeping it only when the directory and the FIFO are the recorded ones before the
// open, on the opened descriptor and on the name after it. The descriptor stays open for the rest of the process's
// life.
func hprTStandInRow() (hprTSetUp, []byte, int, bool) {
	var setUp hprTSetUp
	exe, err := hprTResolvedExecutable()
	if err != nil {
		return setUp, nil, -1, false
	}
	state := filepath.Dir(filepath.Dir(exe))
	var recordID hprTFileID
	if _, err := fmt.Sscanf(filepath.Base(state), "state-%d-%d", &recordID.Dev, &recordID.Ino); err != nil || hprTStateName(recordID) != filepath.Base(state) {
		return setUp, nil, -1, false
	}
	home := filepath.Dir(state)
	homefd, err := unix.Open(home, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return setUp, nil, -1, false
	}
	defer func() { _ = unix.Close(homefd) }()
	recfd, err := unix.Openat(homefd, hprTRowRecord, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return setUp, nil, -1, false
	}
	var st unix.Stat_t
	if unix.Fstat(recfd, &st) != nil || uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG || hprTIDOf(&st) != recordID || st.Size > hprTMaxAnswer { //nolint:unconvert // Mode is narrower on macOS.
		_ = unix.Close(recfd)
		return setUp, nil, -1, false
	}
	buf := make([]byte, hprTMaxAnswer+1)
	n, err := unix.Read(recfd, buf)
	_ = unix.Close(recfd)
	if err != nil || n > hprTMaxAnswer || json.Unmarshal(buf[:n], &setUp) != nil {
		return setUp, nil, -1, false
	}
	key, err := hex.DecodeString(setUp.Key)
	if err != nil || len(key) != 32 || !hprTValidPort(setUp.Port) {
		return setUp, nil, -1, false
	}
	dirfd, err := unix.Openat(homefd, "witness", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return setUp, nil, -1, false
	}
	defer func() { _ = unix.Close(dirfd) }()
	dirID, fifoID := hprTFileID{setUp.DirDev, setUp.DirIno}, hprTFileID{setUp.FIFODev, setUp.FIFOIno}
	if unix.Fstat(dirfd, &st) != nil || hprTIDOf(&st) != dirID {
		return setUp, nil, -1, false
	}
	named := func() bool {
		var entry unix.Stat_t
		return unix.Fstatat(dirfd, "fifo", &entry, unix.AT_SYMLINK_NOFOLLOW) == nil &&
			uint32(entry.Mode)&unix.S_IFMT == unix.S_IFIFO && hprTIDOf(&entry) == fifoID //nolint:unconvert // Mode is narrower on macOS.
	}
	if !named() {
		return setUp, nil, -1, false
	}
	fd, err := unix.Openat(dirfd, "fifo", unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return setUp, nil, -1, false
	}
	if unix.Fstat(fd, &st) != nil || hprTIDOf(&st) != fifoID || !named() {
		_ = unix.Close(fd)
		return setUp, nil, -1, false
	}
	return setUp, key, fd, true
}

// hprTIdentity is what a stand-in proxy reports about itself, authenticated for one challenge.
type hprTIdentity struct {
	PID    int    `json:"pid"`
	Parent int    `json:"parent"`
	Nonce  string `json:"nonce"`
	MAC    string `json:"mac"`
}

// hprTReport is one authenticated report a stand-in wrote on the witness.
type hprTReport struct {
	Kind, Port, Nonce, Value string
	PID                      int
}

// hprTChildRecord is a proxy lifecycle record with its child.
type hprTChildRecord struct {
	Event    string `json:"event"`
	Outcome  string `json:"outcome"`
	ExitCode *int   `json:"exitCode"`
	Child    struct {
		Component string `json:"component"`
		PID       int    `json:"pid"`
	} `json:"child"`
}

// hprTRestartRow is one recovery row: the shared row fixtures with the stand-in installed, the held home and witness
// directories, the witness's read end and what was read from it, and the row's key.
type hprTRestartRow struct {
	*hprTRow
	key                          []byte
	homeFD, dirFD, readFD, recFD int
	dirID, fifoID, recordID      hprTFileID
	pending                      []byte
	read                         int
	reports                      []hprTReport
	// evidenceErr is the first report that could not be validated; it is reported after containment.
	evidenceErr   error
	done          bool
	streamStandIn bool
}

// hprTNewRestartRow returns a row whose teardown the caller defers at once, before setup.
func hprTNewRestartRow() *hprTRestartRow {
	return &hprTRestartRow{hprTRow: hprTNewRow(), homeFD: -1, dirFD: -1, readFD: -1, recFD: -1}
}

// setup creates the row's fixtures in a fresh temporary home it holds open: a reserved ephemeral port; the witness
// directory and FIFO, pinned, with the FIFO's read end open; the row's key; the set-up record, created exclusively
// and held open through teardown; and then the state root, created exclusively under a name that carries the
// record's identity, with logs/lifecycle.jsonl and a byte copy of this test binary as bin/claude-code-proxy. The
// reserved port is released for the stand-in last.
func (r *hprTRestartRow) setup(t *testing.T) {
	t.Helper()
	r.setupAt(t, 0, "")
}

func (r *hprTRestartRow) setupAt(t *testing.T, port int, upstream string) {
	t.Helper()
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r.home = home
	t.Cleanup(r.release)
	t.Cleanup(r.releaseWitness)
	if r.homeFD, err = unix.Open(r.home, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0); err != nil {
		t.Fatal(err)
	}
	if port == 0 {
		var lc net.ListenConfig
		ln, err := gatewaytest.NewEnv(home, nil, nil, nil).Listen(t.Context(), "tcp4", "127.0.0.1:0", lc.Listen)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := ln.Close(); err != nil {
				t.Errorf("fixture: release the reserved proxy port %d: %v", r.proxyPort, err)
			}
		}()
		port = ln.Addr().(*net.TCPAddr).Port
	}
	r.proxyPort = port
	if !hprTValidPort(r.proxyPort) {
		t.Fatalf("the system handed out the reserved port %d", r.proxyPort)
	}
	if err := unix.Mkdirat(r.homeFD, "witness", 0o700); err != nil {
		t.Fatal(err)
	}
	if r.dirFD, err = unix.Openat(r.homeFD, "witness", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0); err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(r.dirFD, &st); err != nil {
		t.Fatal(err)
	}
	r.dirID = hprTIDOf(&st)
	if err := hprTMkfifoAt(r.dirFD, filepath.Join(r.home, "witness"), "fifo"); err != nil {
		t.Fatal(err)
	}
	if r.readFD, err = unix.Openat(r.dirFD, "fifo", unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0); err != nil {
		t.Fatal(err)
	}
	var opened, entry unix.Stat_t
	if unix.Fstat(r.readFD, &opened) != nil || uint32(opened.Mode)&unix.S_IFMT != unix.S_IFIFO || //nolint:unconvert // Mode is narrower on macOS.
		unix.Fstatat(r.dirFD, "fifo", &entry, unix.AT_SYMLINK_NOFOLLOW) != nil || hprTIDOf(&entry) != hprTIDOf(&opened) {
		t.Fatal("the witness entry is not the FIFO the row opened")
	}
	r.fifoID = hprTIDOf(&opened)
	r.key = make([]byte, 32)
	_, _ = rand.Read(r.key)
	record, err := json.Marshal(hprTSetUp{
		DirDev: r.dirID.Dev, DirIno: r.dirID.Ino, FIFODev: r.fifoID.Dev, FIFOIno: r.fifoID.Ino,
		Port: r.proxyPort, Key: hex.EncodeToString(r.key), Upstream: upstream,
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.recFD, err = unix.Openat(r.homeFD, hprTRowRecord, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600); err != nil {
		t.Fatal(err)
	}
	if n, err := unix.Write(r.recFD, record); err != nil || n != len(record) {
		t.Fatalf("write the row's set-up record: %d of %d bytes: %v", n, len(record), err)
	}
	if err := unix.Fstat(r.recFD, &st); err != nil {
		t.Fatal(err)
	}
	r.recordID = hprTIDOf(&st)
	name := hprTStateName(r.recordID)
	if err := unix.Mkdirat(r.homeFD, name, 0o700); err != nil {
		t.Fatal(err)
	}
	r.state = filepath.Join(r.home, name)
	if r.stateRoot, err = os.OpenRoot(r.state); err != nil {
		t.Fatal(err)
	}
	if err := unix.Fstatat(r.homeFD, name, &entry, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatal(err)
	}
	if info, err := r.stateRoot.Stat("."); err != nil || !hprTSameFile(info, hprTIDOf(&entry)) {
		t.Fatalf("the state root the row opened is not the directory it created: %v", err)
	}
	for _, dir := range []string{"logs", "bin"} {
		if err := r.stateRoot.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if r.journal, err = r.stateRoot.OpenFile(filepath.Join("logs", hprTJournalName), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600); err != nil {
		t.Fatal(err)
	}
	if r.journalInfo, err = r.journal.Stat(); err != nil {
		t.Fatal(err)
	}
	hprTInstallStandIn(t, r.stateRoot)
}

// hprTSameFile reports whether info describes the file with identity id.
func hprTSameFile(info fs.FileInfo, id hprTFileID) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && uint64(st.Dev) == id.Dev && st.Ino == id.Ino //nolint:unconvert // Dev is narrower on macOS.
}

// hprTInstallStandIn copies this test binary to bin/claude-code-proxy under root, exclusively and with the source's
// size checked before and after the bounded copy.
func hprTInstallStandIn(t *testing.T, root *os.Root) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(exe)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = src.Close() }()
	info, err := src.Stat()
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("test executable %s is not a regular file: %v", exe, err)
	}
	dst, err := root.OpenFile(filepath.Join("bin", hprTProxyName), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o700)
	if err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(dst, io.LimitReader(src, info.Size()+1))
	if closeErr := dst.Close(); err == nil {
		err = closeErr
	}
	if err != nil || n != info.Size() {
		t.Fatalf("copy the stand-in proxy: %d of %d bytes: %v", n, info.Size(), err)
	}
}

// releaseWitness closes the row's directory and witness descriptors after the row ended.
func (r *hprTRestartRow) releaseWitness() {
	for _, fd := range []*int{&r.readFD, &r.recFD, &r.dirFD, &r.homeFD} {
		if *fd >= 0 {
			_ = unix.Close(*fd)
			*fd = -1
		}
	}
}

// fill reads what the witness holds now, without waiting, into the pending bytes. It returns whether the witness
// reached end of input, which means that no stand-in holds it at this moment, and a read error, which means that end
// of input cannot be established. It never fails the test.
func (r *hprTRestartRow) fill() (bool, error) {
	var b [512]byte
	for {
		n, err := unix.Read(r.readFD, b[:])
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EAGAIN):
			return false, nil
		case err != nil:
			return false, err
		case n == 0:
			return true, nil
		}
		r.read += n
		if r.read <= hprTMaxWitness {
			r.pending = append(r.pending, b[:n]...)
		}
	}
}

// parse moves every complete line of the pending bytes into the reports. The first line that is not a report
// authenticated with the row's key, a witness longer than hprTMaxWitness, an unterminated line longer than one report
// and a lost bind are kept as the evidence error; parse never fails the test.
func (r *hprTRestartRow) parse() {
	keep := func(err error) {
		if r.evidenceErr == nil {
			r.evidenceErr = err
		}
	}
	if r.read > hprTMaxWitness {
		keep(fmt.Errorf("the witness carried more than %d bytes", hprTMaxWitness))
	}
	for {
		line, rest, ok := bytes.Cut(r.pending, []byte("\n"))
		if !ok {
			break
		}
		r.pending = rest
		f := strings.Fields(string(line))
		if len(f) != 6 || !hmac.Equal([]byte(f[5]), []byte(hprTMAC(r.key, f[0], f[1], f[2], f[3], f[4]))) {
			keep(fmt.Errorf("the witness carried a report that is not this row's: %q", line))
			continue
		}
		pid, err := strconv.Atoi(f[1])
		if err != nil || pid <= 0 {
			keep(fmt.Errorf("the witness carried a report without a process number: %q", line))
			continue
		}
		rep := hprTReport{Kind: f[0], PID: pid, Port: f[2], Nonce: f[3], Value: f[4]}
		if rep.Kind == "lost-bind" {
			keep(fmt.Errorf("inconclusive: stand-in %d lost the bind of port %s to another program", rep.PID, rep.Port))
		}
		r.reports = append(r.reports, rep)
	}
	if len(r.pending) > hprTMaxReport {
		keep(fmt.Errorf("the witness carried an unterminated report longer than %d bytes", hprTMaxReport))
	}
}

// poll reads and parses the witness while the row runs, before any teardown. A read error or an evidence error fails
// the row; its deferred teardown then still performs the whole containment.
func (r *hprTRestartRow) poll(t *testing.T) {
	t.Helper()
	if _, err := r.fill(); err != nil {
		t.Fatalf("read the witness: %v", err)
	}
	r.parse()
	if r.evidenceErr != nil {
		t.Fatal(r.evidenceErr)
	}
}

// find returns the first report of kind for the lifetime nonce.
func (r *hprTRestartRow) find(kind, nonce string) (hprTReport, bool) {
	i := slices.IndexFunc(r.reports, func(rep hprTReport) bool { return rep.Kind == kind && rep.Nonce == nonce })
	if i < 0 {
		return hprTReport{}, false
	}
	return r.reports[i], true
}

// teardown lets the launcher reap the supervisor, closes the witness's admission and drains the witness to end of
// input, and only then reports an evidence error. It runs once, from the test function, before the test's context
// is cancelled; on a failed start it returns as soon as the launcher has reaped what it started. After admission is
// closed, everything it waits for ends by one deadline: the initial containment wait plus the guard before the
// stand-in's timer, the timer's bound, and a margin.
func (r *hprTRestartRow) teardown(t *testing.T) {
	t.Helper()
	if r.done {
		return
	}
	r.done = true
	r.hprTRow.teardown()
	if r.readFD < 0 {
		return
	}
	longest := hprTGuardBound + hprTStandInLifetime(r.streamStandIn) + hprTMargin
	var st unix.Stat_t
	if err := unix.Fstatat(r.dirFD, "fifo", &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || hprTIDOf(&st) != r.fifoID {
		t.Errorf("the witness's name is no longer the pinned FIFO (%v); keeping the fixtures for a stand-in's whole life", err)
		time.Sleep(longest)
		return
	}
	if err := unix.Unlinkat(r.dirFD, "fifo", 0); err != nil {
		t.Errorf("close the witness's admission: %v; keeping the fixtures for a stand-in's whole life", err)
		time.Sleep(longest)
		return
	}
	// One absolute deadline bounds both waits and the fallback after a read error.
	final := time.Now().Add(hprTContainLimit + longest)
	eof, err := r.drain(time.Now().Add(hprTContainLimit))
	if !eof && err == nil {
		t.Errorf("a stand-in of this row still held the witness %v after its supervisor was reaped", hprTContainLimit)
		eof, err = r.drain(final)
		if !eof && err == nil {
			t.Errorf("a stand-in of this row outlived its own lifetime")
		}
	}
	if err != nil {
		t.Errorf("read the witness: %v; end of input cannot be established, keeping the fixtures until a stand-in's whole life has passed", err)
		time.Sleep(time.Until(final))
	}
	r.parse()
	if len(r.pending) > 0 && r.evidenceErr == nil {
		r.evidenceErr = fmt.Errorf("the witness ended in a partial report %q", r.pending)
	}
	if r.evidenceErr != nil {
		t.Error(r.evidenceErr)
	}
}

// drain reads the witness until end of input or a read error, and reports which happened by until. It reads once
// more when until has passed, so a state that is ready then is used.
func (r *hprTRestartRow) drain(until time.Time) (bool, error) {
	for {
		eof, err := r.fill()
		if eof || err != nil {
			return eof, err
		}
		if !time.Now().Before(until) {
			return r.fill()
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// hprTStandInConn is one connection to the row's proxy port whose peer proved, for a fresh challenge, that it is a
// stand-in of this row.
type hprTStandInConn struct {
	conn net.Conn
	br   *bufio.Reader
	host string
	id   hprTIdentity
}

// get sends one GET on the connection and returns the status and at most hprTMaxAnswer bytes of the body.
func (c *hprTStandInConn) get(target string) (int, []byte, error) {
	if err := c.conn.SetDeadline(time.Now().Add(hprTRequestTimeout)); err != nil {
		return 0, nil, err
	}
	if _, err := fmt.Fprintf(c.conn, "GET %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, c.host); err != nil {
		return 0, nil, err
	}
	resp, err := http.ReadResponse(c.br, nil)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, hprTMaxAnswer+1))
	if err == nil && len(body) > hprTMaxAnswer {
		err = errors.New("answer body longer than expected")
	}
	return resp.StatusCode, body, err
}

// identify connects to the row's proxy port and keeps the connection only when its peer answers a fresh challenge
// with an identity authenticated with the row's key. ok is false when no such identity was available.
func (r *hprTRestartRow) identify(ctx context.Context) (*hprTStandInConn, bool) {
	host := net.JoinHostPort("127.0.0.1", strconv.Itoa(r.proxyPort))
	dctx, cancel := context.WithTimeout(ctx, hprTRequestTimeout)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(dctx, "tcp4", host)
	if err != nil {
		return nil, false
	}
	c := &hprTStandInConn{conn: conn, br: bufio.NewReader(conn), host: host}
	var raw [32]byte
	_, _ = rand.Read(raw[:])
	challenge := hex.EncodeToString(raw[:])
	status, body, err := c.get("/stand-in/identity?challenge=" + challenge)
	if err == nil && status == http.StatusOK {
		err = json.Unmarshal(body, &c.id)
	}
	want := hprTMAC(r.key, "identity", challenge, strconv.Itoa(c.id.PID), strconv.Itoa(c.id.Parent), c.id.Nonce)
	if err != nil || status != http.StatusOK || c.id.PID <= 0 || !hmac.Equal([]byte(c.id.MAC), []byte(want)) {
		_ = conn.Close()
		return nil, false
	}
	return c, true
}

// awaitStandIn waits until a stand-in of this row whose lifetime nonce is none of the excluded ones answers on the
// proxy port, and its report that it was about to bind is on the witness. The connection is closed again.
func (r *hprTRestartRow) awaitStandIn(t *testing.T, s *hprTSupervisor, excluded ...string) hprTIdentity {
	t.Helper()
	var id hprTIdentity
	hprTWaitUntil(t, s, hprTStandInReadyBound, "a new stand-in of this row answered on the configured port", func() bool {
		r.poll(t)
		c, ok := r.identify(t.Context())
		if !ok {
			return false
		}
		_ = c.conn.Close()
		id = c.id
		_, reported := r.find("serve", id.Nonce)
		return !slices.Contains(excluded, id.Nonce) && reported
	})
	return id
}

// end asks the stand-in of lifetime id, on a connection whose peer proved again that it is that lifetime, to exit with
// status, and waits for its authenticated acceptance on the witness. The HTTP answer may be cut off by the exit.
func (r *hprTRestartRow) end(t *testing.T, s *hprTSupervisor, id hprTIdentity, status int) {
	t.Helper()
	c, ok := r.identify(t.Context())
	if !ok || c.id.Nonce != id.Nonce {
		if ok {
			_ = c.conn.Close()
		}
		t.Fatalf("inconclusive: the identity of stand-in %d was no longer available", id.PID)
	}
	code := strconv.Itoa(status)
	_, _, err := c.get("/stand-in/exit?nonce=" + id.Nonce + "&status=" + code + "&mac=" + hprTMAC(r.key, "exit", id.Nonce, code))
	_ = c.conn.Close()
	if err != nil {
		t.Logf("the exit request's answer was cut off (%v); the stand-in's acceptance decides", err)
	}
	hprTWaitUntil(t, s, 4*time.Second, fmt.Sprintf("stand-in %d accepted the exit request", id.PID), func() bool {
		r.poll(t)
		rep, ok := r.find("exit", id.Nonce)
		return ok && rep.Value == code
	})
}

// childRecords reads the journal with the shared row's checks and returns its records with their children.
func (r *hprTRestartRow) childRecords(t *testing.T, ended bool) []hprTChildRecord {
	t.Helper()
	n := len(r.records(t, ended))
	buf := make([]byte, hprTMaxJournal+1)
	m, err := r.journal.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read the lifecycle journal: %v", err)
	}
	var out []hprTChildRecord
	for line := range bytes.SplitSeq(buf[:min(m, hprTMaxJournal)], []byte("\n")) {
		if len(out) == n {
			break
		}
		var rec hprTChildRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			t.Fatalf("lifecycle journal line %q is not a record: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

// hprTIndex returns the index of the first record of event for the proxy pid after index from, or -1.
func hprTIndex(records []hprTChildRecord, from int, event string, pid int) int {
	for i := from + 1; i < len(records); i++ {
		if rec := records[i]; rec.Event == event && rec.Child.Component == "proxy" && rec.Child.PID == pid {
			return i
		}
	}
	return -1
}

// awaitRecord waits until the journal holds event for the proxy pid after index from, and returns its index.
func (r *hprTRestartRow) awaitRecord(t *testing.T, s *hprTSupervisor, from int, event string, pid int) (int, hprTChildRecord) {
	t.Helper()
	var at int
	var rec hprTChildRecord
	hprTWaitUntil(t, s, 8*time.Second, fmt.Sprintf("%s of proxy %d after record %d was journaled", event, pid, from), func() bool {
		records := r.childRecords(t, false)
		at = hprTIndex(records, from, event, pid)
		if at >= 0 {
			rec = records[at]
		}
		return at >= 0
	})
	return at, rec
}

// replace ends the committed lifetime id, whose proxy-started record is at index start, with status, and returns the
// replacement lifetime, the index of its proxy-started record and the index of id's proxy-exit record. It requires
// the stand-in's acceptance of the exit request and the supervisor's proxy-exit record with that status after both
// start and prevExit, the previous lifetime's exit record, so that no exit record is counted twice; then a lifetime
// none of seen whose start record follows start, whatever its process number. An exit record may come before or after
// its replacement's start.
func (r *hprTRestartRow) replace(t *testing.T, s *hprTSupervisor, id hprTIdentity, start, prevExit, status int, seen []string) (next hprTIdentity, nextStart, exitAt int) {
	t.Helper()
	r.end(t, s, id, status)
	exitAt, exit := r.awaitRecord(t, s, max(start, prevExit), "proxy-exit", id.PID)
	if exit.ExitCode == nil || *exit.ExitCode != status {
		t.Fatalf("the exit record of proxy %d (%+v) does not carry status %d", id.PID, exit, status)
	}
	next = r.awaitStandIn(t, s, seen...)
	nextStart, _ = r.awaitRecord(t, s, start, "proxy-started", next.PID)
	return next, nextStart, exitAt
}

// TestHealthProxyRecoveryRuns decides that a supervisor whose health says proxyRecovery: true runs proxy recovery
// with an isolated nonzero proxy port and the proxy executable installed in its own state root: it starts the proxy
// itself, on the configured port, and starts a replacement each time the proxy it started exits, cleanly or not. A
// start counts once its proxy-started record is journaled; an exit counts once the stand-in accepted the exit request
// and the supervisor's proxy-exit record carries the requested status. Every row ends with the supervisor's orderly
// stop, whose result must be nil.
func TestHealthProxyRecoveryRuns(t *testing.T) {
	const (
		checkHealth = iota
		checkParent
		checkPort
		checkRestart
	)
	tests := map[string]struct {
		check int
		// status is the exit status each ended proxy is asked for, and replacements how many replacements the
		// restart rows require.
		status, replacements int
	}{
		// Catches a supervisor whose public health document does not say that it runs proxy recovery, and a health
		// answer that is not this supervisor's.
		"success: the public health says proxyRecovery: true": {check: checkHealth},
		// Catches a proxy started through an intermediate process rather than by the supervisor itself.
		"success: the proxy is the supervisor's own child": {check: checkParent},
		// Catches a proxy started with a PORT other than the configured proxy port.
		"success: the proxy is given the configured port": {check: checkPort},
		// Catches a start whose exit report fires only for a failed exit, so a proxy that exited cleanly still counts
		// as running and is not replaced.
		"success: a proxy that exits with status 0 is replaced": {check: checkRestart, status: 0, replacements: 1},
		// Catches a start whose exit report fires only for a clean exit, an exit record that does not carry the
		// proxy's real status, a second exit that is not journaled, and a supervisor that replaces a dead proxy only
		// once.
		"success: a proxy that exits with status 1 is replaced each time": {check: checkRestart, status: 1, replacements: 2},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r := hprTNewRestartRow()
			defer r.teardown(t)
			r.setup(t)
			s := r.start(t, nil)

			var startIndex int
			var lifetimes []hprTIdentity
			switch tt.check {
			case checkHealth:
				var body []byte
				hprTWaitUntil(t, s, 10*time.Second, "the supervisor's health answered", func() bool {
					status, answer, err := hprTGetPublic(t.Context(), s.port, "/healthz?probe=1")
					body = answer
					return err == nil && status == http.StatusOK
				})
				var health map[string]any
				if err := json.Unmarshal(body, &health); err != nil {
					t.Fatalf("health document %q: %v", body, err)
				}
				got := map[string]any{"supervisorPid": health["supervisorPid"], "proxyRecovery": health["proxyRecovery"]}
				if diff := gocmp.Diff(map[string]any{"supervisorPid": float64(s.pid), "proxyRecovery": true}, got); diff != "" {
					t.Errorf("health identity and proxyRecovery (-want +got):\n%s\nhealth: %v", diff, health)
				}
			case checkParent:
				first := r.awaitStandIn(t, s)
				if first.Parent != s.pid {
					t.Errorf("the stand-in (pid %d) has parent %d, not the supervisor %d", first.PID, first.Parent, s.pid)
				}
			case checkPort:
				hprTWaitUntil(t, s, 12*time.Second, "a stand-in of this row reported that it was about to bind", func() bool {
					r.poll(t)
					return slices.ContainsFunc(r.reports, func(rep hprTReport) bool { return rep.Kind == "serve" })
				})
				i := slices.IndexFunc(r.reports, func(rep hprTReport) bool { return rep.Kind == "serve" })
				if diff := gocmp.Diff(strconv.Itoa(r.proxyPort), r.reports[i].Port); diff != "" {
					t.Errorf("PORT given to the proxy (-want +got):\n%s", diff)
				}
			case checkRestart:
				first := r.awaitStandIn(t, s)
				startIndex, _ = r.awaitRecord(t, s, -1, "proxy-started", first.PID)
				lifetimes = []hprTIdentity{first}
				current, lastExit := first, -1
				for range tt.replacements {
					seen := make([]string, 0, len(lifetimes))
					for _, l := range lifetimes {
						seen = append(seen, l.Nonce)
					}
					next, at, exitAt := r.replace(t, s, current, startIndex, lastExit, tt.status, seen)
					lifetimes = append(lifetimes, next)
					current, startIndex, lastExit = next, at, exitAt
				}
			}

			r.teardown(t)
			if s.result != nil {
				t.Errorf("orderly stop: %v; stderr=%s", s.result, &s.stderr)
			}
			if tt.check != checkRestart {
				return
			}
			// Each lifetime's start record follows the previous one's, whatever the process numbers.
			records, from := r.childRecords(t, true), -1
			for _, l := range lifetimes {
				if from = hprTIndex(records, from, "proxy-started", l.PID); from < 0 {
					t.Errorf("the start of proxy %d is not journaled after the previous lifetime's start", l.PID)
					return
				}
			}
		})
	}
}

// hprTGetPublic sends one GET to the supervisor's public port on a fresh connection and returns the status and at
// most hprTMaxAnswer bytes of the body.
func hprTGetPublic(ctx context.Context, port int, target string) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, hprTRequestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort("127.0.0.1", strconv.Itoa(port))+target, nil)
	if err != nil {
		return 0, nil, err
	}
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, hprTMaxAnswer+1))
	if err == nil && len(body) > hprTMaxAnswer {
		err = errors.New("answer body longer than expected")
	}
	return resp.StatusCode, body, err
}
