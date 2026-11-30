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

//go:build unix

package shimstate_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"go.uber.org/goleak"
	"golang.org/x/sys/unix"

	"github.com/zchee/claude-code-model-gateway/internal/ownership"
	"github.com/zchee/claude-code-model-gateway/internal/procinfo"
	"github.com/zchee/claude-code-model-gateway/internal/shimstate"
)

const (
	// probeBudgetTVariable is the documented variable that configures the ownership probe budget.
	probeBudgetTVariable = "CODEX_GATEWAY_PROBE_TIMEOUT_MS"
	// probeBudgetTRecordName is the record of the state root's supervisor.
	probeBudgetTRecordName = "guardian"
	// probeBudgetTLockFile is the record lock file every Store operation of a state root holds while it touches a
	// record.
	probeBudgetTLockFile = "process-records.lock"
	// probeBudgetTPID is the recorded supervisor, which does not hold the public port.
	probeBudgetTPID         = 900
	probeBudgetTPublicPort  = uint16(18764)
	probeBudgetTHealthPort  = uint16(1)
	probeBudgetTTokenA      = procinfo.StartToken("2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/880900")
	probeBudgetTTokenB      = procinfo.StartToken("2b1c0f9e-6d1a-4c0b-9a51-1f2e3d4c5b6a/990900")
	probeBudgetTSince       = "Wed Sep  9 23:24:12 2026"
	probeBudgetTExe         = "/opt/model-gateway/bin/model-gateway"
	probeBudgetTHealthyBody = `{"ok":true,"supervisorVersion":"0.50.0","proxyRecovery":true}`
	// probeBudgetTWatchdog only turns a wait that does not end into a failure; it proves nothing about the product.
	probeBudgetTWatchdog = 2 * time.Second
	// probeBudgetTJoinBound bounds a row's whole teardown, the release, the cancellation and the wait for the reading
	// together; a reading still running then stops the test binary.
	probeBudgetTJoinBound = 2 * time.Second
	// probeBudgetTReadLimit bounds a read of a record file the fixture has just seeded; later reads are bounded by the
	// seeded size.
	probeBudgetTReadLimit = 64 << 10
)

// probeBudgetTCallerKey marks the caller's context, so that the sampler can tell whether its context derives from
// the caller's.
type probeBudgetTCallerKey struct{}

// probeBudgetTProbe returns a constructed native probe whose configuration holds only the probe budget variable,
// set to value. These rows inject every source of evidence and read only its budget.
func probeBudgetTProbe(value string) *procinfo.Probe {
	p := procinfo.New(func(key string) (string, bool) {
		if key == probeBudgetTVariable {
			return value, true
		}
		return "", false
	})
	return &p
}

// probeBudgetTAbort stops the test binary from a goroutine of its own and never returns, so that the testing package
// runs no later cleanup, the restoration of the health dial included, and no later row while a reading a row
// started is still running.
func probeBudgetTAbort(why string) {
	go func() { panic("probe budget rows: " + why) }()
	select {}
}

// probeBudgetTCall is a call under test running on its own goroutine. finished closes once its result is stored.
type probeBudgetTCall[T any] struct {
	finished chan struct{}
	result   T
}

func probeBudgetTStart[T any](call func() T) *probeBudgetTCall[T] {
	c := &probeBudgetTCall[T]{finished: make(chan struct{})}
	go func() {
		defer close(c.finished)
		c.result = call()
	}()
	return c
}

// wait waits for the result up to d; a result that is ready when d has passed is still taken.
func (c *probeBudgetTCall[T]) wait(d time.Duration) (T, bool) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-c.finished:
		return c.result, true
	case <-timer.C:
		select {
		case <-c.finished:
			return c.result, true
		default:
			var zero T
			return zero, false
		}
	}
}

// join is a row's teardown. Its bound is armed before release runs, so that one bound covers the release, the
// cancellation and the wait for the call together; a call still running when it ends stops the test binary. It may
// run more than once; release must be idempotent.
func (c *probeBudgetTCall[T]) join(release func(), what string) T {
	bound := time.NewTimer(probeBudgetTJoinBound)
	defer bound.Stop()
	release()
	select {
	case <-c.finished:
	case <-bound.C:
		select {
		case <-c.finished:
		default:
			probeBudgetTAbort(fmt.Sprintf("%s did not return within %v of the start of its release", what, probeBudgetTJoinBound))
		}
	}
	return c.result
}

// probeBudgetTPort is the classification's evidence: nobody holds the public port. It notes its first call, when it
// came and the deadline of its context; it is never asked for an identity, a table or an existence check.
type probeBudgetTPort struct {
	once        sync.Once
	entered     chan struct{}
	enteredAt   time.Time
	deadline    time.Time
	hasDeadline bool
}

func (p *probeBudgetTPort) ListenerEvidence(ctx context.Context, _ uint16) (procinfo.Listener, error) {
	p.once.Do(func() {
		p.enteredAt = time.Now()
		p.deadline, p.hasDeadline = ctx.Deadline()
		close(p.entered)
	})
	return procinfo.Listener{State: procinfo.ListenerAbsent}, nil
}

func (*probeBudgetTPort) Identity(context.Context, int) (procinfo.Identity, error) {
	return procinfo.Identity{}, fmt.Errorf("%w: the classification samples no holder of an absent listener", procinfo.ErrUnknown)
}

func (*probeBudgetTPort) Table(context.Context) (map[int]procinfo.Identity, error) {
	return nil, fmt.Errorf("%w: the classification reads no table for an absent listener", procinfo.ErrUnknown)
}

func (*probeBudgetTPort) Alive(context.Context, int) (bool, error) {
	return false, fmt.Errorf("%w: the classification checks no existence for an absent listener", procinfo.ErrUnknown)
}

// probeBudgetTSampled is one identity sample of the recorded supervisor: when it was asked, its deadline, and whether
// its context derives from the caller's.
type probeBudgetTSampled struct {
	pid         int
	entry       time.Time
	deadline    time.Time
	hasDeadline bool
	fromCaller  bool
}

// probeBudgetTSampler is the reader's sampler of the recorded supervisor. It answers after delay, on the caller's
// goroutine, whatever its context says meanwhile, as a native read that cannot be interrupted would.
type probeBudgetTSampler struct {
	mu      sync.Mutex
	delay   time.Duration
	id      procinfo.Identity
	err     error
	samples []probeBudgetTSampled
}

func (s *probeBudgetTSampler) Identity(ctx context.Context, pid int) (procinfo.Identity, error) {
	deadline, ok := ctx.Deadline()
	s.mu.Lock()
	s.samples = append(s.samples, probeBudgetTSampled{pid: pid, entry: time.Now(), deadline: deadline, hasDeadline: ok, fromCaller: ctx.Value(probeBudgetTCallerKey{}) != nil})
	delay, id, err := s.delay, s.id, s.err
	s.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	return id, err
}

func (*probeBudgetTSampler) Table(context.Context) (map[int]procinfo.Identity, error) {
	return nil, fmt.Errorf("%w: the reader reads no table", procinfo.ErrUnknown)
}

func (*probeBudgetTSampler) Alive(context.Context, int) (bool, error) {
	return false, fmt.Errorf("%w: the reader checks no existence", procinfo.ErrUnknown)
}

func (*probeBudgetTSampler) ListenerEvidence(context.Context, uint16) (procinfo.Listener, error) {
	return procinfo.Listener{State: procinfo.ListenerUnknown}, fmt.Errorf("%w: the reader queries no listener", procinfo.ErrUnknown)
}

func (s *probeBudgetTSampler) recorded() []probeBudgetTSampled {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]probeBudgetTSampled(nil), s.samples...)
}

// probeBudgetTLive is a live sample of the recorded supervisor showing token.
func probeBudgetTLive(token procinfo.StartToken) procinfo.Identity {
	return procinfo.Identity{
		PID:        probeBudgetTPID,
		ParentPID:  1,
		Argv:       []string{probeBudgetTExe, "serve-shim"},
		Birth:      time.Date(2026, time.September, 9, 23, 24, 12, 0, time.Local),
		Image:      procinfo.ImageEvidence{Image: procinfo.Image{Path: probeBudgetTExe, Device: 64769, Inode: 4242}, DirectFromExecutable: true},
		StartToken: token,
	}
}

// probeBudgetTEntry is one record file as the fixture saw it: absent, or present with its identity and size and,
// when it is the regular file the fixture knows, its bytes.
type probeBudgetTEntry struct {
	Present bool
	// Replaced marks an entry whose type or identity is not the one the fixture knows; its content is not read.
	Replaced bool
	Data     string
	Size     int64
	Dev, Ino uint64
}

// probeBudgetTDescribe opens name relative to the state root dir pins, without following a link, and checks its type
// and identity before anything is read. Against known, only the known regular file is read, bounded by its known size
// plus one byte; anything else is described by identity only. Without known, which is the seeding, a regular file is
// read up to probeBudgetTReadLimit.
func probeBudgetTDescribe(dir int, name string, known *probeBudgetTEntry) (e probeBudgetTEntry, err error) {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	switch {
	case errors.Is(err, unix.ENOENT):
		return probeBudgetTEntry{}, nil
	case errors.Is(err, unix.ELOOP):
		// A symbolic link in place of a record file replaced it; it is not followed.
		return probeBudgetTEntry{Present: true, Replaced: true}, nil
	case err != nil:
		return probeBudgetTEntry{}, fmt.Errorf("open %s: %w", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close %s: %w", name, cerr))
		}
	}()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return probeBudgetTEntry{}, fmt.Errorf("examine %s: %w", name, err)
	}
	e = probeBudgetTEntry{Present: true, Size: st.Size, Dev: uint64(st.Dev), Ino: st.Ino}
	limit := int64(probeBudgetTReadLimit)
	switch {
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		e.Replaced = true
		return e, nil
	case known != nil && (!known.Present || known.Replaced || known.Dev != e.Dev || known.Ino != e.Ino):
		e.Replaced = true
		return e, nil
	case known != nil:
		limit = known.Size
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return probeBudgetTEntry{}, fmt.Errorf("read %s: %w", name, err)
	}
	if known == nil && int64(len(data)) > limit {
		return probeBudgetTEntry{}, fmt.Errorf("%s is larger than %d bytes", name, limit)
	}
	e.Data = string(data)
	return e, nil
}

// probeBudgetTWorld is one reading's state root, pinned by a descriptor opened and checked against its path before
// the record was seeded, with the supervisor's record in it, the identities the seeding left, the two evidence sources
// and the health exchange.
type probeBudgetTWorld struct {
	root    string
	dir     int
	known   map[string]probeBudgetTEntry
	port    *probeBudgetTPort
	sampler *probeBudgetTSampler
	warn    bytes.Buffer
	reader  shimstate.Reader
}

// probeBudgetTNewWorld pins a fresh state root and seeds the supervisor's record, with token A, in it.
func probeBudgetTNewWorld(t *testing.T, probe *procinfo.Probe) *probeBudgetTWorld {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("pin the state root %s: %v", root, err)
	}
	t.Cleanup(func() {
		if err := unix.Close(dir); err != nil {
			t.Errorf("close the pinned state root %s: %v", root, err)
		}
	})
	var pinned, named unix.Stat_t
	if err := errors.Join(unix.Fstat(dir, &pinned), unix.Lstat(root, &named)); err != nil {
		t.Fatalf("examine the state root %s: %v", root, err)
	}
	if pinned.Dev != named.Dev || pinned.Ino != named.Ino {
		t.Fatalf("the state root %s is not the directory the row pinned", root)
	}
	record := procinfo.Record{
		PID:        probeBudgetTPID,
		Command:    probeBudgetTExe + " serve-shim",
		StartedAt:  probeBudgetTSince,
		Role:       "supervisor",
		StateRoot:  root,
		Generation: "generation-1",
		Port:       probeBudgetTPublicPort,
		Version:    "0.50.0",
		Image:      procinfo.Image{Path: probeBudgetTExe, Device: 64769, Inode: 4242},
		StartToken: probeBudgetTTokenA,
	}
	if err := procinfo.WriteRecord(root, probeBudgetTRecordName, record); err != nil {
		t.Fatalf("seed the record: %v", err)
	}
	w := &probeBudgetTWorld{root: root, dir: dir, known: map[string]probeBudgetTEntry{}, port: &probeBudgetTPort{entered: make(chan struct{})}, sampler: &probeBudgetTSampler{}}
	for _, name := range []string{probeBudgetTRecordName + ".pid.json", probeBudgetTRecordName + ".pid"} {
		e, err := probeBudgetTDescribe(dir, name, nil)
		if err != nil || !e.Present || e.Replaced {
			t.Fatalf("the seeded %s is %+v, not a regular file: %v", name, e, err)
		}
		w.known[name] = e
	}
	w.reader = shimstate.Reader{
		Authority: ownership.Authority{
			Records:   ownership.Store{Root: root},
			Processes: w.port,
			Probe:     probe,
			Signal: func(context.Context, procinfo.Identity, os.Signal) error {
				return errors.New("a reading never signals")
			},
		},
		Processes:  w.sampler,
		PublicPort: probeBudgetTPublicPort,
		HealthPort: probeBudgetTHealthPort,
		Warn:       &w.warn,
	}
	return w
}

// files describes the record's two files as they are now, checked against the identities the seeding left; see
// probeBudgetTDescribe.
func (w *probeBudgetTWorld) files(t *testing.T) map[string]probeBudgetTEntry {
	t.Helper()
	s := make(map[string]probeBudgetTEntry, len(w.known))
	for name, k := range w.known {
		e, err := probeBudgetTDescribe(w.dir, name, &k)
		if err != nil {
			t.Fatal(err)
		}
		s[name] = e
	}
	return s
}

// probeBudgetTRefuseHealth makes every health dial fail at once, so that no health document is read and no socket is
// opened.
func probeBudgetTRefuseHealth(t *testing.T) {
	shimstate.ShimTSetDialHealth(t, func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("no health endpoint in this row")
	})
}

// probeBudgetTHealthPipe serves the health exchange on in-memory pipes inside the row's bubble: it reads the
// request and answers with a healthy document once answerAfter has passed on the fake clock. finish releases the
// answer, closes every pipe and joins every server goroutine; the row defers it before any assertion.
type probeBudgetTHealthPipe struct {
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    []net.Conn
	release  chan struct{}
	finished bool
}

func probeBudgetTServeHealth(t *testing.T, answerAfter time.Duration) *probeBudgetTHealthPipe {
	t.Helper()
	p := &probeBudgetTHealthPipe{release: make(chan struct{})}
	shimstate.ShimTSetDialHealth(t, func(ctx context.Context, network, address string) (net.Conn, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.finished {
			return nil, net.ErrClosed
		}
		client, server := net.Pipe()
		p.conns = append(p.conns, client, server)
		p.wg.Go(func() {
			defer func() { _ = server.Close() }()
			if _, err := http.ReadRequest(bufio.NewReader(server)); err != nil {
				return
			}
			timer := time.NewTimer(answerAfter)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-p.release:
				return
			}
			response := fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(probeBudgetTHealthyBody), probeBudgetTHealthyBody)
			_, _ = io.WriteString(server, response)
		})
		return client, nil
	})
	return p
}

func (p *probeBudgetTHealthPipe) finish() {
	p.mu.Lock()
	if !p.finished {
		p.finished = true
		close(p.release)
		for _, conn := range p.conns {
			_ = conn.Close()
		}
	}
	p.mu.Unlock()
	p.wg.Wait()
}

// probeBudgetTView is what these rows decide of a reading.
type probeBudgetTView struct {
	State shimstate.State
	PID   int
	Since string
}

// probeBudgetTStarting is the reading of a live recorded supervisor on an unowned port, or of one whose identity
// sample did not conclude: starting since its record's start.
var probeBudgetTStarting = probeBudgetTView{State: shimstate.Starting, PID: probeBudgetTPID, Since: probeBudgetTSince}

// TestProbeBudgetReaderSampleDeadline decides the deadlines of a reading under a configured probe budget of 40 ms
// when the health document arrives after 80 ms of fake time. Health keeps its own two-second budget and the earlier
// caller deadline, so the document survives the probe interval. The identity sample of the recorded supervisor of an
// unowned port starts only after the classification and the health exchange were joined and the record was read, and
// gets a fresh deadline under a context derived from the caller's: the configured budget from the sample's entry, or
// the caller's deadline when that is earlier and still live.
func TestProbeBudgetReaderSampleDeadline(t *testing.T) {
	const (
		healthAfter = 80 * time.Millisecond
		budget      = 40 * time.Millisecond
	)
	tests := map[string]struct {
		// parent, when positive, is the caller's own deadline from the reading's entry.
		parent time.Duration
		// checkHealth decides the health document; otherwise the sample's deadline is decided.
		checkHealth bool
		// sampleDeadline is the sample's deadline from the reading's entry; zero means the budget from the sample's
		// own entry.
		sampleDeadline time.Duration
	}{
		// Catches a probe budget put on the whole reading, which drops a health document that arrives after it.
		"success: the health document keeps its own budget past the configured probe interval": {checkHealth: true},
		// Catches a sample under the caller's unbounded context, one under the classification's already ended one, and
		// one under a context detached from the caller's.
		"error: the record identity sample gets the configured budget from its own entry": {},
		// Catches a sample whose fresh budget displaces the caller's earlier, still live deadline.
		"success: an earlier live caller deadline bounds the record identity sample": {parent: 100 * time.Millisecond, sampleDeadline: 100 * time.Millisecond},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pipe := probeBudgetTServeHealth(t, healthAfter)
				defer pipe.finish()
				w := probeBudgetTNewWorld(t, probeBudgetTProbe("40"))
				w.sampler.id = probeBudgetTLive(probeBudgetTTokenA)
				ctx := context.WithValue(t.Context(), probeBudgetTCallerKey{}, name)
				entry := time.Now()
				if tt.parent > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithDeadline(ctx, entry.Add(tt.parent))
					defer cancel()
				}
				got, ok := shimTRun(t, "Reader.Read", func() shimstate.Shim { return w.reader.Read(ctx) })
				pipe.finish()
				if !ok {
					return
				}
				samples := w.sampler.recorded()
				if diff := gocmp.Diff(probeBudgetTStarting, probeBudgetTView{got.State, got.PID, got.Since}); diff != "" {
					t.Errorf("reading (-want +got):\n%s", diff)
				}
				if tt.checkHealth {
					if got.Health == nil || !got.Health.OK {
						t.Errorf("the reading carries health %+v; want the healthy document that arrived after %v, within its own budget", got.Health, healthAfter)
					}
					return
				}
				if len(samples) != 1 {
					t.Fatalf("the recorded supervisor was sampled %d times; want once", len(samples))
				}
				s := samples[0]
				want := s.entry.Add(budget)
				if tt.sampleDeadline > 0 {
					want = entry.Add(tt.sampleDeadline)
				}
				switch {
				case !s.fromCaller:
					t.Errorf("the sample entered at +%v ran under a context that does not derive from the caller's", s.entry.Sub(entry))
				case !s.hasDeadline:
					t.Errorf("the sample entered at +%v ran without a deadline; want +%v", s.entry.Sub(entry), want.Sub(entry))
				case !s.deadline.Equal(want):
					t.Errorf("the sample entered at +%v ran under the deadline +%v; want +%v", s.entry.Sub(entry), s.deadline.Sub(entry), want.Sub(entry))
				}
			})
		})
	}
}

// TestProbeBudgetReaderLateSample decides that an answer of the identity sample that arrives after the sample's own
// deadline proves nothing: neither a late proof of absence nor a late sample of another lifetime retires the record.
// The reading shows the record's supervisor as starting, leaves both record files as they were, bytes and identity,
// and warns nothing.
func TestProbeBudgetReaderLateSample(t *testing.T) {
	const late = 41 * time.Millisecond
	tests := map[string]struct {
		id  procinfo.Identity
		err error
	}{
		// Catches a reader that accepts a proof of absence after the sample's budget ended.
		"error: a proof of absence after the sample's deadline keeps the record": {err: os.ErrNotExist},
		// Catches a reader that accepts another lifetime on the number after the sample's budget ended.
		"error: another lifetime reported after the sample's deadline keeps the record": {id: probeBudgetTLive(probeBudgetTTokenB)},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				probeBudgetTRefuseHealth(t)
				w := probeBudgetTNewWorld(t, probeBudgetTProbe("40"))
				w.sampler.delay, w.sampler.id, w.sampler.err = late, tt.id, tt.err
				before := w.files(t)
				got, ok := shimTRun(t, "Reader.Read", func() shimstate.Shim { return w.reader.Read(t.Context()) })
				if !ok {
					return
				}
				if diff := gocmp.Diff(probeBudgetTStarting, probeBudgetTView{got.State, got.PID, got.Since}); diff != "" {
					t.Errorf("reading (-want +got):\n%s", diff)
				}
				if diff := gocmp.Diff(before, w.files(t)); diff != "" {
					t.Errorf("the record files changed (-before +after):\n%s", diff)
				}
				if w.warn.Len() != 0 {
					t.Errorf("the reading warned %q; a late answer retires nothing", w.warn.String())
				}
				if n := len(w.sampler.recorded()); n != 1 {
					t.Errorf("the recorded supervisor was sampled %d times; want once", n)
				}
			})
		})
	}
}

// probeBudgetTRead is what one reading returned, or its panic, and when it returned.
type probeBudgetTRead struct {
	shim     shimstate.Shim
	panicked any
	at       time.Time
}

// probeBudgetTTimedOut reports a reading decided on a classification that ended as a timeout finding.
func probeBudgetTTimedOut(s shimstate.Shim) bool {
	return s.Owner.Class == ownership.Unknown && s.Owner.Cause == "timeout"
}

// TestProbeBudgetReaderWaitsForTheRecordLock decides that the probe budget bounds neither the whole reading nor its
// wait for the record lock: a live caller's reading of an unowned port is not over while another description holds
// the record lock, and the hold counts from the classification's first evidence call, for longer than the configured
// probe interval; once the lock is released the reading reads the record and samples its supervisor, only then. The
// clock is real; the row creates the lock file itself and takes the lock without waiting before the reading starts.
// The record lock acquisition itself is not observed, so how long it waited is decided by reading, not here. A timeout
// finding of the classification is left undecided only when the classification's own deadline was reached, or when
// its first evidence call was never observed and its budget may have expired before it; a timeout before the earliest
// moment the classification could expire fails.
func TestProbeBudgetReaderWaitsForTheRecordLock(t *testing.T) {
	tests := map[string]struct {
		budget string
		// capped is the configured budget, the least time from launch at which the classification can expire.
		capped time.Duration
		hold   time.Duration
	}{
		// Catches a probe budget put on the whole reading, a reading that returns while the record lock is held, a
		// sample taken before the record could be read, and a false timeout of the classification.
		"success: a live caller waits for the record lock past the configured probe interval": {budget: "200", capped: 200 * time.Millisecond, hold: time.Second},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// The health dial's restoration is registered first, so that it runs only after the row's teardown joined
			// the reading and contained what it started.
			probeBudgetTRefuseHealth(t)
			w := probeBudgetTNewWorld(t, probeBudgetTProbe(tt.budget))
			w.sampler.id = probeBudgetTLive(probeBudgetTTokenA)
			fd, err := unix.Openat(w.dir, probeBudgetTLockFile, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
			if err != nil {
				t.Fatalf("create the record lock: %v", err)
			}
			lock := os.NewFile(uintptr(fd), probeBudgetTLockFile)
			t.Cleanup(func() {
				if err := lock.Close(); err != nil {
					t.Errorf("close the record lock: %v", err)
				}
			})
			var created unix.Stat_t
			if err := unix.Fstat(fd, &created); err != nil {
				t.Fatalf("examine the record lock: %v", err)
			}
			if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
				t.Fatalf("take the record lock: %v", err)
			}
			var (
				mu         sync.Mutex
				released   bool
				releasedAt time.Time
				releaseErr error
			)
			releaseLock := func() {
				mu.Lock()
				defer mu.Unlock()
				if !released {
					released, releasedAt = true, time.Now()
					releaseErr = unix.Flock(fd, unix.LOCK_UN)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			baseline := goleak.IgnoreCurrent()
			launched := time.Now()
			call := probeBudgetTStart(func() (r probeBudgetTRead) {
				defer func() { r.panicked, r.at = recover(), time.Now() }()
				r.shim = w.reader.Read(ctx)
				return r
			})
			teardown := func() {
				releaseLock()
				cancel()
			}
			// The teardown joins the reading under one bound and then waits out every goroutine started since the
			// baseline, or stops the test binary, before the shared health dial is restored.
			finish := sync.OnceValue(func() probeBudgetTRead {
				r := call.join(teardown, "Reader.Read")
				if err := goleak.Find(baseline); err != nil {
					probeBudgetTAbort(fmt.Sprintf("goroutines started during the reading outlived it: %v", err))
				}
				return r
			})
			t.Cleanup(func() { finish() })

			// The first evidence call and the result are watched together.
			entered := false
			watchdog := time.NewTimer(probeBudgetTWatchdog)
			defer watchdog.Stop()
			select {
			case <-w.port.entered:
			case <-call.finished:
			case <-watchdog.C:
			}
			select {
			case <-w.port.entered:
				entered = true
			default:
			}
			returnedHeld := false
			if entered {
				_, returnedHeld = call.wait(tt.hold - time.Since(w.port.enteredAt))
			} else {
				_, returnedHeld = call.wait(0)
			}
			returned := returnedHeld
			if entered && !returnedHeld {
				releaseLock()
				_, returned = call.wait(probeBudgetTWatchdog)
			}
			r := finish()

			// The reading is joined and contained: fixture failures are collected and reported on every path from here.
			mu.Lock()
			from, releaseFailed := releasedAt, releaseErr
			mu.Unlock()
			var now unix.Stat_t
			fixtureErr := errors.Join(releaseFailed, unix.Fstatat(w.dir, probeBudgetTLockFile, &now, unix.AT_SYMLINK_NOFOLLOW))
			if fixtureErr == nil && (now.Dev != created.Dev || now.Ino != created.Ino) {
				fixtureErr = errors.New("the record lock file is no longer the one the row created, so the reading did not contend on the row's lock")
			}
			if fixtureErr != nil {
				t.Errorf("the record lock: %v", fixtureErr)
			}
			view := probeBudgetTView{r.shim.State, r.shim.PID, r.shim.Since}
			switch {
			case !entered && !returnedHeld:
				t.Fatalf("the reading neither asked for the port's listener nor returned within %v; it returned %+v (panic %v) only once released and cancelled", probeBudgetTWatchdog, view, r.panicked)
			case !returned:
				t.Fatalf("the reading did not return within %v of the lock's release; it returned %+v (panic %v) only once its caller was cancelled", probeBudgetTWatchdog, view, r.panicked)
			case fixtureErr != nil:
				t.FailNow()
			case r.panicked != nil:
				t.Fatalf("Reader.Read panicked: %v", r.panicked)
			}
			if probeBudgetTTimedOut(r.shim) {
				at := r.at.Sub(launched)
				switch {
				case at < tt.capped:
					t.Fatalf("the reading returned a timeout finding %v after launch with its caller live, before launch plus the %v budget, the earliest moment its classification could expire: %s", at, tt.capped, r.shim.Owner.Reason)
				case !entered:
					t.Logf("not decided on this system: the classification's first evidence call was not observed, and its %v budget may have expired before it; the reading returned a timeout finding %v after launch", tt.capped, at)
					return
				case !w.port.hasDeadline || r.at.Before(w.port.deadline):
					t.Fatalf("the reading returned a timeout finding %v after launch with its caller live, before the deadline its classification's first evidence call ran under (+%v, set %v): %s", at, w.port.deadline.Sub(launched), w.port.hasDeadline, r.shim.Owner.Reason)
				default:
					t.Logf("not decided on this system: the classification reached its own deadline, %v after launch, before it concluded", w.port.deadline.Sub(launched))
					return
				}
			}
			if returnedHeld {
				t.Fatalf("the reading returned %+v while the record lock was held, %v after its classification's first evidence call (entered %v); a live caller waits for the lock", view, r.at.Sub(w.port.enteredAt), entered)
			}
			if diff := gocmp.Diff(probeBudgetTStarting, view); diff != "" {
				t.Errorf("reading (-want +got):\n%s", diff)
			}
			samples := w.sampler.recorded()
			if len(samples) != 1 {
				t.Fatalf("the recorded supervisor was sampled %d times; want once, after the lock was released", len(samples))
			}
			if samples[0].entry.Before(from) {
				t.Errorf("the recorded supervisor was sampled %v before the record lock was released; the record cannot have been read under the held lock", from.Sub(samples[0].entry))
			}
		})
	}
}
