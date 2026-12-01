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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

const (
	wireProtocolVersion = 1
	wireMaxPayloadBytes = 65536
	wireMaxQueueDepth   = 64
	wireExchangeTimeout = 2 * time.Second
)

var (
	errChannelClosed    = errors.New("shadow correlation channel is closed")
	errChannelInvalid   = errors.New("invalid shadow correlation channel state or argument")
	errChannelFrame     = errors.New("invalid shadow correlation frame")
	errChannelQueueFull = errors.New("shadow correlation queue exceeded 64 exchanges")
	errChannelTimeout   = errors.New("shadow correlation exchange timed out")
)

// Channel owns one validated worker association stream.
type Channel struct {
	socket   *os.File
	conn     net.Conn
	recorder *Recorder
	worker   string

	writeMu   sync.Mutex
	closeOnce sync.Once

	mu          sync.Mutex
	closed      bool
	failed      bool
	err         error
	nextOutSeq  uint64
	nextInSeq   uint64
	nextAckSeq  uint64
	queue       []*wireExchange
	awaiting    map[uint64]*wireExchange
	writeNotify chan struct{}
	assoc       map[peerTuple]string
	assocNotify chan struct{}

	wg sync.WaitGroup
}

type peerTuple struct {
	peerPort   uint16
	workerPort uint16
}

type wireAckResult struct {
	order uint64
	err   error
}

type wireExchange struct {
	seq      uint64
	frame    []byte
	deadline time.Time
	done     chan wireAckResult
}

type wireOutMessage struct {
	V    int            `json:"v"`
	N    uint64         `json:"n"`
	Op   string         `json:"op"`
	ID   *string        `json:"id"`
	Data jsontext.Value `json:"data"`
}

type wireOutAck struct {
	V     int    `json:"v"`
	Ack   uint64 `json:"ack"`
	Order uint64 `json:"order"`
}

type wireHelloData struct {
	Run        string `json:"run"`
	Supervisor string `json:"supervisor"`
	Worker     string `json:"worker"`
}

type wireTupleData struct {
	PeerPort   uint16 `json:"peerPort"`
	WorkerPort uint16 `json:"workerPort"`
}

type wireTupleInput struct {
	PeerPort   *int64 `json:"peerPort"`
	WorkerPort *int64 `json:"workerPort"`
}

type wireInMessage struct {
	V    *int           `json:"v"`
	N    *uint64        `json:"n"`
	Op   *string        `json:"op"`
	ID   jsontext.Value `json:"id"`
	Data jsontext.Value `json:"data"`
}

type wireInAck struct {
	V     *int    `json:"v"`
	Ack   *uint64 `json:"ack"`
	Order *uint64 `json:"order"`
}

func topLevelObjectKeys(raw []byte) ([]string, error) {
	if !evidenceSyntax(raw) {
		return nil, errChannelFrame
	}
	d := jsontext.NewDecoder(bytes.NewReader(raw))
	tok, err := d.ReadToken()
	if err != nil || tok.Kind() != '{' {
		return nil, errChannelFrame
	}
	var keys []string
	for {
		switch d.PeekKind() {
		case '}':
			_, _ = d.ReadToken()
			if _, err := d.ReadToken(); !errors.Is(err, io.EOF) {
				return nil, errChannelFrame
			}
			return keys, nil
		case '"':
			k, err := d.ReadToken()
			if err != nil {
				return nil, errChannelFrame
			}
			keys = append(keys, k.String())
			if err := d.SkipValue(); err != nil {
				return nil, errChannelFrame
			}
		default:
			return nil, errChannelFrame
		}
	}
}

func checkExactObjectKeyOrder(raw []byte, expected ...string) error {
	keys, err := topLevelObjectKeys(raw)
	if err != nil || len(keys) != len(expected) {
		return errChannelFrame
	}
	for i, want := range expected {
		if keys[i] != want {
			return errChannelFrame
		}
	}
	return nil
}

func encodeWireMessage(seq uint64, op string, id *string, data jsontext.Value) ([]byte, error) {
	if !evidenceSyntax(data) || len(data) == 0 || data[0] != '{' {
		return nil, errChannelFrame
	}
	payload, err := json.Marshal(wireOutMessage{
		V:    wireProtocolVersion,
		N:    seq,
		Op:   op,
		ID:   id,
		Data: data,
	})
	if err != nil || len(payload) == 0 || len(payload) > wireMaxPayloadBytes {
		return nil, errChannelFrame
	}
	return frameWirePayload(payload), nil
}

func encodeWireAck(ack, order uint64) ([]byte, error) {
	payload, err := json.Marshal(wireOutAck{
		V:     wireProtocolVersion,
		Ack:   ack,
		Order: order,
	})
	if err != nil || len(payload) == 0 || len(payload) > wireMaxPayloadBytes {
		return nil, errChannelFrame
	}
	return frameWirePayload(payload), nil
}

func frameWirePayload(payload []byte) []byte {
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)
	return frame
}

func readWirePayload(conn net.Conn, bodyDeadline time.Duration, initialDeadline time.Time) ([]byte, error) {
	if err := conn.SetReadDeadline(initialDeadline); err != nil {
		return nil, err
	}
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(hdr[:])
	if length == 0 || length > wireMaxPayloadBytes {
		return nil, errChannelFrame
	}
	if err := conn.SetReadDeadline(time.Now().Add(bodyDeadline)); err != nil {
		return nil, err
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, err
	}
	if !initialDeadline.IsZero() {
		return payload, nil
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return payload, nil
}

func writeAllConn(conn net.Conn, frame []byte, deadline time.Time) error {
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	for len(frame) > 0 {
		n, err := conn.Write(frame)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		frame = frame[n:]
	}
	return nil
}

func parseNullableHex32(raw jsontext.Value) (*string, error) {
	if !evidenceSyntax(raw) {
		return nil, errChannelFrame
	}
	if bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, errChannelFrame
	}
	if !evidenceHex(s, 32) {
		return nil, errChannelFrame
	}
	return &s, nil
}

func decodeIncomingMessage(payload []byte) (n uint64, op string, id *string, data jsontext.Value, err error) {
	if err := checkExactObjectKeyOrder(payload, "v", "n", "op", "id", "data"); err != nil {
		return 0, "", nil, nil, err
	}
	var msg wireInMessage
	if err := json.Unmarshal(payload, &msg, json.RejectUnknownMembers(true)); err != nil {
		return 0, "", nil, nil, errChannelFrame
	}
	if msg.V == nil || *msg.V != wireProtocolVersion || msg.N == nil || *msg.N == 0 || msg.Op == nil {
		return 0, "", nil, nil, errChannelFrame
	}
	parsedID, err := parseNullableHex32(msg.ID)
	if err != nil {
		return 0, "", nil, nil, err
	}
	if !evidenceSyntax(msg.Data) || len(msg.Data) == 0 || msg.Data[0] != '{' {
		return 0, "", nil, nil, errChannelFrame
	}
	return *msg.N, *msg.Op, parsedID, msg.Data, nil
}

func decodeIncomingAck(payload []byte) (ack, order uint64, err error) {
	if err := checkExactObjectKeyOrder(payload, "v", "ack", "order"); err != nil {
		return 0, 0, err
	}
	var a wireInAck
	if err := json.Unmarshal(payload, &a, json.RejectUnknownMembers(true)); err != nil {
		return 0, 0, errChannelFrame
	}
	if a.V == nil || *a.V != wireProtocolVersion || a.Ack == nil || *a.Ack == 0 || a.Order == nil {
		return 0, 0, errChannelFrame
	}
	return *a.Ack, *a.Order, nil
}

func attachChannel(ctx context.Context, r *Recorder, worker string, socket *os.File) (*Channel, error) {
	closeSock := true
	defer func() {
		if closeSock && socket != nil {
			_ = socket.Close()
		}
	}()
	if r == nil || ctx == nil {
		return nil, errChannelInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !evidenceHex(worker, 32) {
		return nil, errChannelInvalid
	}
	if err := recorderCheckSocket(socket); err != nil {
		return nil, err
	}

	r.mu.Lock()
	unavailable := r.closed || r.streamFailed || r.currentClosed
	runID := r.run
	supID := r.supervisor
	r.mu.Unlock()
	if unavailable {
		return nil, errRecorderFailed
	}

	conn, err := net.FileConn(socket)
	if err != nil {
		return nil, err
	}
	closeConn := true
	defer func() {
		if closeConn {
			_ = conn.Close()
		}
	}()

	helloData, err := json.Marshal(wireHelloData{
		Run:        runID,
		Supervisor: supID,
		Worker:     worker,
	})
	if err != nil {
		return nil, err
	}
	helloFrame, err := encodeWireMessage(1, "hello", nil, helloData)
	if err != nil {
		return nil, err
	}

	stopCancel := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	deadline := time.Now().Add(wireExchangeTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := writeAllConn(conn, helloFrame, deadline); err != nil {
		stopCancel()
		return nil, err
	}
	ackPayload, err := readWirePayload(conn, wireExchangeTimeout, deadline)
	stopCancel()
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ackSeq, ackOrder, err := decodeIncomingAck(ackPayload)
	if err != nil || ackSeq != 1 || ackOrder != 0 {
		return nil, errChannelFrame
	}

	ch := newChannel(socket, conn, r, worker, 2, 1, 2)
	closeConn = false
	closeSock = false
	return ch, nil
}

// Accept validates the worker end, reads the private hashing key and accepts the hello exchange.
func Accept(ctx context.Context, stateDir, worker string, socket *os.File) (*Channel, error) {
	closeSock := true
	defer func() {
		if closeSock && socket != nil {
			_ = socket.Close()
		}
	}()
	if ctx == nil {
		return nil, errChannelInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !evidenceHex(worker, 32) {
		return nil, errChannelInvalid
	}
	if _, err := recorderReadKeyReadOnly(stateDir); err != nil {
		return nil, err
	}
	if err := recorderCheckSocket(socket); err != nil {
		return nil, err
	}

	conn, err := net.FileConn(socket)
	if err != nil {
		return nil, err
	}
	closeConn := true
	defer func() {
		if closeConn {
			_ = conn.Close()
		}
	}()

	stopCancel := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	deadline := time.Now().Add(wireExchangeTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	helloPayload, err := readWirePayload(conn, wireExchangeTimeout, deadline)
	if err != nil {
		stopCancel()
		return nil, err
	}
	msgSeq, op, id, data, err := decodeIncomingMessage(helloPayload)
	if err != nil || msgSeq != 1 || op != "hello" || id != nil {
		stopCancel()
		return nil, errChannelFrame
	}
	if err := checkExactObjectKeyOrder(data, "run", "supervisor", "worker"); err != nil {
		stopCancel()
		return nil, errChannelFrame
	}
	var hello wireHelloData
	if err := json.Unmarshal(data, &hello, json.RejectUnknownMembers(true)); err != nil {
		stopCancel()
		return nil, errChannelFrame
	}
	if !evidenceHex(hello.Run, 32) || !evidenceProcessGeneration(hello.Supervisor) || hello.Worker != worker {
		stopCancel()
		return nil, errChannelFrame
	}
	ackFrame, err := encodeWireAck(1, 0)
	if err != nil {
		stopCancel()
		return nil, err
	}
	if err := writeAllConn(conn, ackFrame, deadline); err != nil {
		stopCancel()
		return nil, err
	}
	stopCancel()
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	ch := newChannel(socket, conn, nil, worker, 1, 2, 1)
	closeConn = false
	closeSock = false
	return ch, nil
}

func newChannel(socket *os.File, conn net.Conn, r *Recorder, worker string, nextOut, nextIn, nextAck uint64) *Channel {
	ch := &Channel{
		socket:      socket,
		conn:        conn,
		recorder:    r,
		worker:      worker,
		nextOutSeq:  nextOut,
		nextInSeq:   nextIn,
		nextAckSeq:  nextAck,
		awaiting:    make(map[uint64]*wireExchange),
		writeNotify: make(chan struct{}, 1),
		assoc:       make(map[peerTuple]string),
		assocNotify: make(chan struct{}),
	}
	ch.wg.Add(2)
	go ch.writeLoop()
	go ch.readLoop()
	return ch
}

// Associate registers a one-use TCP peer tuple with its worker.
func (c *Channel) Associate(ctx context.Context, id string, peerPort, workerPort uint16) error {
	if c == nil || c.recorder == nil || !evidenceHex(id, 32) || peerPort == 0 || workerPort == 0 {
		return errChannelInvalid
	}
	data, err := json.Marshal(wireTupleData{PeerPort: peerPort, WorkerPort: workerPort})
	if err != nil {
		return err
	}
	_, err = c.exchange(ctx, "associate", &id, data)
	return err
}

// Forget removes an unused tuple before its lease is recycled.
func (c *Channel) Forget(ctx context.Context, id string, peerPort, workerPort uint16) error {
	if c == nil || c.recorder == nil || !evidenceHex(id, 32) || peerPort == 0 || workerPort == 0 {
		return errChannelInvalid
	}
	data, err := json.Marshal(wireTupleData{PeerPort: peerPort, WorkerPort: workerPort})
	if err != nil {
		return err
	}
	_, err = c.exchange(ctx, "forget", &id, data)
	return err
}

// Consume obtains the one-use ID for an accepted worker connection.
func (c *Channel) Consume(ctx context.Context, peerPort, workerPort uint16) (string, error) {
	if c == nil || c.recorder != nil || ctx == nil || peerPort == 0 || workerPort == 0 {
		return "", errChannelInvalid
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	tuple := peerTuple{peerPort: peerPort, workerPort: workerPort}
	deadline := time.Now().Add(wireExchangeTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()

	for {
		c.mu.Lock()
		if id, ok := c.assoc[tuple]; ok {
			delete(c.assoc, tuple)
			c.mu.Unlock()
			return id, nil
		}
		if c.closed || c.failed {
			err := c.err
			if err == nil {
				err = errChannelClosed
			}
			c.mu.Unlock()
			return "", err
		}
		waitCh := c.assocNotify
		c.mu.Unlock()

		select {
		case <-waitCh:
		case <-timer.C:
			return "", errChannelTimeout
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// Observe sends a worker operation and returns the acknowledged order.
func (c *Channel) Observe(ctx context.Context, op, id string, data jsontext.Value) (uint64, error) {
	if c == nil || c.recorder != nil || !evidenceHex(id, 32) {
		return 0, errChannelInvalid
	}
	switch op {
	case "prepare-submission", "submission", "cancel-submission", "sentry", "finish":
	default:
		return 0, errChannelInvalid
	}
	if !evidenceSyntax(data) || len(data) == 0 || data[0] != '{' {
		return 0, errChannelInvalid
	}
	return c.exchange(ctx, op, &id, data)
}

func (c *Channel) exchange(ctx context.Context, op string, id *string, data jsontext.Value) (uint64, error) {
	if ctx == nil {
		return 0, errChannelInvalid
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	c.mu.Lock()
	if c.closed || c.failed {
		err := c.err
		if err == nil {
			err = errChannelClosed
		}
		c.mu.Unlock()
		return 0, err
	}
	if c.recorder != nil {
		c.recorder.mu.Lock()
		recGone := c.recorder.closed || c.recorder.streamFailed || c.recorder.currentClosed
		c.recorder.mu.Unlock()
		if recGone {
			c.mu.Unlock()
			c.fail(errRecorderFailed, false)
			return 0, errRecorderFailed
		}
	}
	if len(c.queue)+len(c.awaiting) >= wireMaxQueueDepth {
		conn := c.failLocked(errChannelQueueFull, true)
		c.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return 0, errChannelQueueFull
	}

	seq := c.nextOutSeq
	frame, err := encodeWireMessage(seq, op, id, data)
	if err != nil {
		c.mu.Unlock()
		return 0, err
	}
	c.nextOutSeq++
	deadline := time.Now().Add(wireExchangeTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	exch := &wireExchange{
		seq:      seq,
		frame:    frame,
		deadline: deadline,
		done:     make(chan wireAckResult, 1),
	}
	c.awaiting[seq] = exch
	c.queue = append(c.queue, exch)
	select {
	case c.writeNotify <- struct{}{}:
	default:
	}
	c.mu.Unlock()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()

	select {
	case res := <-exch.done:
		return res.order, res.err
	case <-timer.C:
		c.fail(errChannelTimeout, true)
		res := <-exch.done
		return res.order, res.err
	case <-ctx.Done():
		c.fail(ctx.Err(), true)
		res := <-exch.done
		return res.order, res.err
	}
}

func (c *Channel) writeLoop() {
	defer c.wg.Done()
	for {
		c.mu.Lock()
		for len(c.queue) == 0 && !c.closed && !c.failed {
			c.mu.Unlock()
			<-c.writeNotify
			c.mu.Lock()
		}
		if c.closed || c.failed {
			c.mu.Unlock()
			return
		}
		exch := c.queue[0]
		c.queue[0] = nil
		c.queue = c.queue[1:]
		if len(c.queue) == 0 {
			c.queue = c.queue[:0]
		}
		c.mu.Unlock()

		if err := c.writeRawFrame(exch.frame, exch.deadline); err != nil {
			c.fail(err, true)
			return
		}
	}
}

func (c *Channel) writeRawFrame(frame []byte, deadline time.Time) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return writeAllConn(c.conn, frame, deadline)
}

func (c *Channel) readLoop() {
	defer c.wg.Done()
	for {
		payload, err := readWirePayload(c.conn, wireExchangeTimeout, time.Time{})
		if err != nil {
			c.handleReadError(err)
			return
		}
		keys, err := topLevelObjectKeys(payload)
		if err != nil {
			c.fail(err, true)
			return
		}
		switch len(keys) {
		case 3:
			ackSeq, ackOrder, err := decodeIncomingAck(payload)
			if err != nil {
				c.fail(err, true)
				return
			}
			if err := c.handleIncomingAck(ackSeq, ackOrder); err != nil {
				c.fail(err, true)
				return
			}
		case 5:
			msgSeq, op, id, data, err := decodeIncomingMessage(payload)
			if err != nil {
				c.fail(err, true)
				return
			}
			if err := c.handleIncomingMessage(msgSeq, op, id, data); err != nil {
				c.fail(err, true)
				return
			}
		default:
			c.fail(errChannelFrame, true)
			return
		}
	}
}

func (c *Channel) handleReadError(err error) {
	c.mu.Lock()
	if c.closed || c.failed {
		conn := c.failLocked(errChannelClosed, false)
		c.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return
	}
	cleanEOF := errors.Is(err, io.EOF) && len(c.awaiting) == 0
	var conn net.Conn
	if cleanEOF {
		c.closed = true
		c.err = errChannelClosed
		c.wakeAssocLocked()
		select {
		case c.writeNotify <- struct{}{}:
		default:
		}
		conn = c.conn
	} else {
		conn = c.failLocked(err, true)
	}
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (c *Channel) handleIncomingAck(ackSeq, ackOrder uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.failed {
		return errChannelClosed
	}
	if ackSeq != c.nextAckSeq {
		return errChannelFrame
	}
	exch, ok := c.awaiting[ackSeq]
	if !ok {
		return errChannelFrame
	}
	delete(c.awaiting, ackSeq)
	c.nextAckSeq++
	exch.done <- wireAckResult{order: ackOrder}
	return nil
}

func (c *Channel) handleIncomingMessage(msgSeq uint64, op string, id *string, data jsontext.Value) error {
	c.mu.Lock()
	if c.closed || c.failed {
		c.mu.Unlock()
		return errChannelClosed
	}
	if msgSeq != c.nextInSeq {
		c.mu.Unlock()
		return errChannelFrame
	}
	c.nextInSeq++
	c.mu.Unlock()

	var ackOrder uint64
	if c.recorder != nil {
		if id == nil {
			return errChannelFrame
		}
		order, err := c.recorder.handleWorkerMessage(c.worker, op, *id, data)
		if err != nil {
			return err
		}
		ackOrder = order
	} else {
		if err := c.handleWorkerTupleOp(op, id, data); err != nil {
			return err
		}
	}

	ackFrame, err := encodeWireAck(msgSeq, ackOrder)
	if err != nil {
		return err
	}
	return c.writeRawFrame(ackFrame, time.Now().Add(wireExchangeTimeout))
}

func (c *Channel) handleWorkerTupleOp(op string, id *string, data jsontext.Value) error {
	if id == nil {
		return errChannelFrame
	}
	if op != "associate" && op != "forget" {
		return errChannelFrame
	}
	if err := checkExactObjectKeyOrder(data, "peerPort", "workerPort"); err != nil {
		return errChannelFrame
	}
	var raw wireTupleInput
	if err := json.Unmarshal(data, &raw, json.RejectUnknownMembers(true)); err != nil {
		return errChannelFrame
	}
	if raw.PeerPort == nil || *raw.PeerPort < 1 || *raw.PeerPort > 65535 ||
		raw.WorkerPort == nil || *raw.WorkerPort < 1 || *raw.WorkerPort > 65535 {
		return errChannelFrame
	}
	tuple := peerTuple{
		peerPort:   uint16(*raw.PeerPort),
		workerPort: uint16(*raw.WorkerPort),
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.failed {
		return errChannelClosed
	}
	switch op {
	case "associate":
		if _, exists := c.assoc[tuple]; exists {
			return errChannelFrame
		}
		c.assoc[tuple] = *id
		c.wakeAssocLocked()
	case "forget":
		if existing, exists := c.assoc[tuple]; exists {
			if existing != *id {
				return errChannelFrame
			}
			delete(c.assoc, tuple)
			c.wakeAssocLocked()
		}
	}
	return nil
}

func (c *Channel) wakeAssocLocked() {
	close(c.assocNotify)
	c.assocNotify = make(chan struct{})
}

func (c *Channel) fail(err error, poisonRecorder bool) {
	c.mu.Lock()
	conn := c.failLocked(err, poisonRecorder)
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (c *Channel) failLocked(err error, poisonRecorder bool) net.Conn {
	if err == nil {
		err = errChannelClosed
	}
	if !c.failed {
		c.failed = true
		if c.err == nil {
			c.err = err
		}
	}
	if poisonRecorder && c.recorder != nil {
		c.recorder.markStreamFailed()
	}
	for k, exch := range c.awaiting {
		exch.done <- wireAckResult{err: c.err}
		delete(c.awaiting, k)
	}
	clear(c.queue)
	c.queue = c.queue[:0]
	c.wakeAssocLocked()
	select {
	case c.writeNotify <- struct{}{}:
	default:
	}
	return c.conn
}

// Close ends the observation stream without creating a checkpoint.
func (c *Channel) Close() error {
	if c == nil {
		return nil
	}
	var closeErr error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		if c.err == nil {
			c.err = errChannelClosed
		}
		for k, exch := range c.awaiting {
			exch.done <- wireAckResult{err: c.err}
			delete(c.awaiting, k)
		}
		clear(c.queue)
		c.queue = c.queue[:0]
		c.wakeAssocLocked()
		select {
		case c.writeNotify <- struct{}{}:
		default:
		}
		conn := c.conn
		sock := c.socket
		c.mu.Unlock()

		if conn != nil {
			_ = conn.Close()
		}
		c.wg.Wait()
		if sock != nil {
			closeErr = sock.Close()
		}
	})
	return closeErr
}
