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

package shadow

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/worker/sentry"
)

var (
	errRecorderInvalidArg   = errors.New("invalid shadow recorder argument")
	errRecorderCorruptState = errors.New("corrupt shadow recorder state")
	errRecorderClosed       = errors.New("shadow recorder is closed")
	errRecorderFailed       = errors.New("shadow observation stream has failed")
)

// Recorder serializes durable observations for one exclusively owned shadow run.
type Recorder struct {
	root       *os.File
	logFile    *os.File
	run        string
	supervisor string
	key        []byte

	mu            sync.Mutex
	closed        bool
	streamFailed  bool
	currentClosed bool
	nextSeq       uint64
	nextOrder     uint64
	completions   uint64
	opened        map[string]bool
	openCount     uint64
	active        map[string]*recorderRequest
	workers       map[string]*recorderWorker
	generations   map[string]bool
	closedGens    map[string]bool
	intents       map[string]int
}

type recorderWorker struct {
	gen   string
	start uint64
	exit  uint64
	alive bool
}

type soakOrderWire struct {
	Run   string `json:"run"`
	Order uint64 `json:"order"`
}

func evidenceProcessGeneration(s string) bool {
	return evidenceHex(s, 32) || evidenceUUID(s)
}

func randomHex16() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func formatUTCNow() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func encodeSoakOrder(run string, order uint64) []byte {
	return fmt.Appendf(nil, "{\"run\":%q,\"order\":%d}\n", run, order)
}

func decodeSoakOrder(data []byte) (soakOrderWire, error) {
	if !bytes.HasSuffix(data, []byte{'\n'}) {
		return soakOrderWire{}, errRecorderCorruptState
	}
	body := data[:len(data)-1]
	if !evidenceSyntax(body) {
		return soakOrderWire{}, errRecorderCorruptState
	}
	if err := checkExactObjectKeyOrder(body, "run", "order"); err != nil {
		return soakOrderWire{}, errRecorderCorruptState
	}
	var out soakOrderWire
	if err := json.Unmarshal(body, &out, json.RejectUnknownMembers(true)); err != nil {
		return soakOrderWire{}, errRecorderCorruptState
	}
	if !evidenceHex(out.Run, 32) || out.Order == 0 {
		return soakOrderWire{}, errRecorderCorruptState
	}
	return out, nil
}

type recorderReplayOpen struct {
	gen   string
	order uint64
}

type recorderReplayState struct {
	run         string
	nextSeq     uint64
	maxOrder    uint64
	orders      reportOrders
	completions uint64
	opened      map[string]bool
	openReqs    map[string]recorderReplayOpen
	workers     map[string]*recorderWorker
	generations map[string]bool
	closedGens  map[string]bool
	lastSup     string
	intents     map[string]int
}

func newRecorderReplayState(run string) *recorderReplayState {
	return &recorderReplayState{
		run:         run,
		nextSeq:     1,
		opened:      make(map[string]bool),
		openReqs:    make(map[string]recorderReplayOpen),
		workers:     make(map[string]*recorderWorker),
		generations: make(map[string]bool),
		closedGens:  make(map[string]bool),
		intents:     make(map[string]int),
	}
}

func (s *recorderReplayState) setSupervisor(sup string) bool {
	if s.lastSup == sup {
		return !s.closedGens[sup]
	}
	if s.workers[sup] != nil || s.generations[sup] {
		return false
	}
	s.generations[sup] = true
	s.lastSup = sup
	s.intents = make(map[string]int)
	return true
}

func (s *recorderReplayState) apply(rec evidenceRecord) bool {
	if rec.seq != s.nextSeq || (rec.seq == 1) != (rec.lifecycle && rec.event == "run-open") {
		return false
	}
	s.nextSeq++
	if !s.setSupervisor(rec.supervisor) {
		return false
	}
	if rec.lifecycle {
		if rec.order <= s.maxOrder || !s.orders.add(rec.order) {
			return false
		}
		s.maxOrder = rec.order
		switch rec.event {
		case "run-open":
			if rec.order != 1 {
				return false
			}
		case "request-open":
			if s.opened[rec.id] {
				return false
			}
			s.opened[rec.id] = true
			s.openReqs[rec.id] = recorderReplayOpen{gen: rec.supervisor, order: rec.order}
		case "worker-start":
			if s.workers[*rec.worker] != nil || s.generations[*rec.worker] {
				return false
			}
			s.workers[*rec.worker] = &recorderWorker{gen: rec.supervisor, start: rec.order, alive: true}
		case "worker-exit":
			w := s.workers[*rec.worker]
			if w == nil || w.gen != rec.supervisor || !w.alive {
				return false
			}
			w.alive = false
			w.exit = rec.order
			if s.intents[*rec.worker] > 0 {
				s.intents[*rec.worker]--
			}
		case "stop-request", "restart-request":
			target := ""
			if rec.worker != nil {
				target = *rec.worker
				w := s.workers[target]
				if w == nil || w.gen != rec.supervisor || !w.alive {
					return false
				}
			}
			s.intents[target]++
		case "supervisor-exit":
			if s.intents[""] > 0 {
				s.intents[""]--
			}
			s.closedGens[rec.supervisor] = true
			if rec.requests != s.completions || rec.records != rec.seq || rec.open != uint64(len(s.openReqs)) {
				return false
			}
		}
		return true
	}

	req := rec.request
	o, ok := s.openReqs[req.id]
	if !ok || o.gen != rec.supervisor {
		return false
	}
	delete(s.openReqs, req.id)
	s.completions++

	prev := o.order
	for _, d := range req.deliveries {
		if d.order <= prev || !s.orders.add(d.order) {
			return false
		}
		prev = d.order
	}
	prev = o.order
	for _, sub := range req.submissions {
		if sub.order <= prev || !s.orders.add(sub.order) {
			return false
		}
		prev = sub.order
	}
	prev = o.order
	for _, ev := range req.sentry.events {
		if ev.order <= prev || !s.orders.add(ev.order) {
			return false
		}
		prev = ev.order
	}
	s.maxOrder = max(s.maxOrder, s.orders.max)
	return true
}

func replayExistingLog(f *os.File, size int64) (*recorderReplayState, error) {
	snapshot := &reportSnapshot{r: f, left: size}
	br := bufio.NewReaderSize(snapshot, 64<<10)
	var (
		line  []byte
		total int64
		ended = make(map[string]bool)
		state *recorderReplayState
	)
	for {
		chunk, err := br.ReadSlice('\n')
		total += int64(len(chunk))
		if len(line)+len(chunk) > reportMaxRecord+1 {
			return nil, errRecorderCorruptState
		}
		line = append(line, chunk...)
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if total == 0 || len(line) != 0 {
				return nil, errRecorderCorruptState
			}
			if state == nil {
				return nil, errRecorderCorruptState
			}
			return state, nil
		case err != nil:
			return nil, errRecorderCorruptState
		}
		raw := line[:len(line)-1]
		if !evidenceSyntax(raw) {
			return nil, errRecorderCorruptState
		}
		rec, ok := decodeEvidenceRecord(raw)
		if !ok {
			return nil, errRecorderCorruptState
		}
		if state == nil || rec.run != state.run {
			if state != nil {
				ended[state.run] = true
			}
			if ended[rec.run] {
				return nil, errRecorderCorruptState
			}
			state = newRecorderReplayState(rec.run)
		}
		if !state.apply(rec) {
			return nil, errRecorderCorruptState
		}
		line = line[:0]
	}
}

// OpenRecorder locks the validated state directory and opens or resumes its run.
func OpenRecorder(stateDir, supervisor string) (*Recorder, error) {
	if !evidenceProcessGeneration(supervisor) {
		return nil, errRecorderInvalidArg
	}
	root, err := recorderLockDir(stateDir)
	if err != nil {
		return nil, err
	}
	closeRoot := true
	defer func() {
		if closeRoot {
			_ = recorderUnlockDir(root)
		}
	}()

	orderBytes, hasOrder, err := recorderReadOrderAt(root)
	if err != nil {
		return nil, err
	}
	var savedOrder soakOrderWire
	if hasOrder {
		savedOrder, err = decodeSoakOrder(orderBytes)
		if err != nil {
			return nil, err
		}
	}

	inspectFile, logSize, hasLog, err := recorderInspectLogAt(root)
	if err != nil {
		return nil, err
	}
	if hasLog && logSize > 0 {
		defer func() { _ = inspectFile.Close() }()
		key, err := recorderReadExistingKey(root)
		if err != nil {
			return nil, err
		}
		state, err := replayExistingLog(inspectFile, logSize)
		if err != nil {
			return nil, err
		}
		if state.workers[supervisor] != nil || state.closedGens[supervisor] || (state.generations[supervisor] && state.lastSup != supervisor) {
			return nil, errRecorderCorruptState
		}
		state.generations[supervisor] = true
		if state.lastSup != supervisor {
			state.intents = make(map[string]int)
		}
		nextOrder := state.maxOrder
		if hasOrder {
			if savedOrder.Run != state.run || savedOrder.Order < state.maxOrder {
				return nil, errRecorderCorruptState
			}
			nextOrder = savedOrder.Order
		}
		logFile, err := recorderOpenLogAppendAt(root)
		if err != nil {
			return nil, err
		}
		closeRoot = false
		return &Recorder{
			root:        root,
			logFile:     logFile,
			run:         state.run,
			supervisor:  supervisor,
			key:         key,
			nextSeq:     state.nextSeq,
			nextOrder:   nextOrder,
			completions: state.completions,
			opened:      state.opened,
			openCount:   uint64(len(state.openReqs)),
			active:      make(map[string]*recorderRequest),
			workers:     state.workers,
			generations: state.generations,
			closedGens:  state.closedGens,
			intents:     state.intents,
		}, nil
	}
	if inspectFile != nil {
		_ = inspectFile.Close()
	}

	key, err := recorderReadExistingKey(root)
	if err != nil {
		if !recorderIsNotExist(err) {
			return nil, err
		}
		key, err = recorderCreateKeyAt(root)
		if err != nil {
			return nil, err
		}
	}

	var runID string
	if hasOrder {
		if savedOrder.Order != 1 {
			return nil, errRecorderCorruptState
		}
		runID = savedOrder.Run
	} else {
		runID, err = randomHex16()
		if err != nil {
			return nil, err
		}
		if err := recorderWriteOrderAt(root, encodeSoakOrder(runID, 1)); err != nil {
			return nil, err
		}
	}

	logFile, err := recorderOpenLogAppendAt(root)
	if err != nil {
		return nil, err
	}
	line, err := encodeLifecycleRecord(runID, supervisor, 1, formatUTCNow(), "run-open", nil, nil, 1, nil, nil, nil, nil)
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}
	if err := recorderAppendLine(logFile, append(line, '\n')); err != nil {
		_ = logFile.Close()
		return nil, err
	}

	closeRoot = false
	return &Recorder{
		root:        root,
		logFile:     logFile,
		run:         runID,
		supervisor:  supervisor,
		key:         key,
		nextSeq:     2,
		nextOrder:   1,
		opened:      make(map[string]bool),
		active:      make(map[string]*recorderRequest),
		workers:     make(map[string]*recorderWorker),
		generations: map[string]bool{supervisor: true},
		closedGens:  make(map[string]bool),
		intents:     make(map[string]int),
	}, nil
}

func (r *Recorder) allocOrderLocked() (uint64, error) {
	order := r.nextOrder + 1
	if err := recorderWriteOrderAt(r.root, encodeSoakOrder(r.run, order)); err != nil {
		r.streamFailed = true
		return 0, err
	}
	r.nextOrder = order
	return order, nil
}

func (r *Recorder) markStreamFailed() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.streamFailed = true
	r.mu.Unlock()
}

// OpenRequest mints the next opaque request ID and durably records admission.
func (r *Recorder) OpenRequest(ctx context.Context) (string, error) {
	if r == nil || ctx == nil {
		return "", errRecorderInvalidArg
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return "", errRecorderClosed
	}
	if r.streamFailed || r.currentClosed {
		return "", errRecorderFailed
	}

	var id string
	for {
		candidate, err := randomHex16()
		if err != nil {
			return "", err
		}
		if !r.opened[candidate] {
			id = candidate
			break
		}
	}

	order, err := r.allocOrderLocked()
	if err != nil {
		return "", err
	}
	line, err := encodeLifecycleRecord(r.run, r.supervisor, r.nextSeq, formatUTCNow(), "request-open", nil, nil, order, &id, nil, nil, nil)
	if err != nil {
		r.streamFailed = true
		return "", err
	}
	if err := recorderAppendLine(r.logFile, append(line, '\n')); err != nil {
		r.streamFailed = true
		return "", err
	}
	r.nextSeq++
	r.opened[id] = true
	r.openCount++
	r.active[id] = &recorderRequest{id: id, admittedOrder: order}
	return id, nil
}

// Attach performs the hello exchange on the supervisor end of a connected worker socketpair.
func (r *Recorder) Attach(ctx context.Context, worker string, socket *os.File) (*Channel, error) {
	return attachChannel(ctx, r, worker, socket)
}

// Record validates an observation and assigns its durable envelope under the writer lock.
func (r *Recorder) Record(ctx context.Context, record jsontext.Value) error {
	return r.recordObservation(ctx, record)
}

// Close releases the writer lock; it is not an implicit completion checkpoint.
func (r *Recorder) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	logFile := r.logFile
	root := r.root
	r.logFile = nil
	r.root = nil
	r.mu.Unlock()

	var firstErr error
	if logFile != nil {
		firstErr = logFile.Close()
	}
	if err := recorderUnlockDir(root); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// HashIdentifiers produces nullable session, agent and sentry-key digests at the input boundary.
func HashIdentifiers(stateDir, session string, agent *string, enabled bool) (sessionHash, agentHash, sentryHash *string, err error) {
	key, err := recorderReadKeyReadOnly(stateDir)
	if err != nil {
		return nil, nil, nil, err
	}
	sessionValid := session != "" && utf8.ValidString(session)
	if sessionValid {
		h := hmacDomainHex(key, "session", session)
		sessionHash = &h
	}
	agentValid := agent == nil || utf8.ValidString(*agent)
	if agent != nil && agentValid {
		h := hmacDomainHex(key, "agent", *agent)
		agentHash = &h
	}
	if enabled && sessionValid && agentValid {
		if sKey := sentry.SessionKey(true, session, agent); sKey != "" {
			h := hmacDomainHex(key, "sentry", sKey)
			sentryHash = &h
		}
	}
	return sessionHash, agentHash, sentryHash, nil
}

func hmacDomainHex(key []byte, domain, value string) string {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(domain))
	_, _ = mac.Write([]byte{0})
	_, _ = mac.Write([]byte(value))
	return hex.EncodeToString(mac.Sum(nil))
}
