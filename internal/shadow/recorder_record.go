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
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/zchee/claude-code-model-gateway/internal/policy"
)

type recorderRequest struct {
	id            string
	admittedOrder uint64

	deliveries  []recorderDeliveryOut
	submissions []recorderSubmissionOut
	sentry      []recorderSentryEventOut

	currentDeliverySubs   int
	lastFinish            *recorderFinishState
	lastFinishOnCurrent   bool
	currentDeliveryEvents []recorderSentryEventOut

	prepared       bool
	preparedWorker string
	preparedCause  string
}

type recorderFinishState struct {
	session      *string
	agent        *string
	backend      string
	provider     *string
	model        *string
	phase        string
	status       *int
	outcome      string
	stopReason   *string
	inputTokens  *int64
	outputTokens *int64
	compaction   *string
	sentryKey    *string
	sentryMKey   *string
	sentryRoute  string
	sentryEnable bool
}

type recordEnvelopeInput struct {
	Op     *string        `json:"op"`
	ID     jsontext.Value `json:"id"`
	Worker jsontext.Value `json:"worker"`
	Data   jsontext.Value `json:"data"`
}

type recordLifecycleInput struct {
	Event *string `json:"event"`
	Cause *string `json:"cause"`
}

type recordPrepareInput struct {
	Cause *string `json:"cause"`
}

type recordSubmissionInput struct {
	Cause    *string `json:"cause"`
	Backend  *string `json:"backend"`
	Provider *string `json:"provider"`
	Model    *string `json:"model"`
}

type recordSentryInput struct {
	Key       *string  `json:"key"`
	ModelKey  *string  `json:"modelKey"`
	Route     *string  `json:"route"`
	Enabled   *bool    `json:"enabled"`
	Event     *string  `json:"event"`
	U         *float64 `json:"u"`
	Completed *bool    `json:"completed"`
	Trigger   *float64 `json:"trigger"`
	Before    *string  `json:"before"`
	After     *string  `json:"after"`
	Refused   *bool    `json:"refused"`
}

type recordFinishSentryInput struct {
	Key      *string  `json:"key"`
	ModelKey *string  `json:"modelKey"`
	Route    *string  `json:"route"`
	Enabled  *bool    `json:"enabled"`
	Trigger  *float64 `json:"trigger"`
	Before   *string  `json:"before"`
	After    *string  `json:"after"`
	Refused  *bool    `json:"refused"`
}

type recordFinishInput struct {
	Session      *string                  `json:"session"`
	Agent        *string                  `json:"agent"`
	Backend      *string                  `json:"backend"`
	Provider     *string                  `json:"provider"`
	Model        *string                  `json:"model"`
	Phase        *string                  `json:"phase"`
	Status       *int                     `json:"status"`
	Outcome      *string                  `json:"outcome"`
	StopReason   *string                  `json:"stopReason"`
	InputTokens  *int64                   `json:"inputTokens"`
	OutputTokens *int64                   `json:"outputTokens"`
	Compaction   *string                  `json:"compaction"`
	Sentry       *recordFinishSentryInput `json:"sentry"`
}

type recordTerminalInput struct {
	Outcome *string `json:"outcome"`
	Status  *int    `json:"status"`
}

type lifecycleWireOut struct {
	V          int     `json:"v"`
	Run        string  `json:"run"`
	Supervisor string  `json:"supervisor"`
	Seq        uint64  `json:"seq"`
	Time       string  `json:"time"`
	Kind       string  `json:"kind"`
	Event      string  `json:"event"`
	Worker     *string `json:"worker"`
	Cause      *string `json:"cause"`
	Order      uint64  `json:"order"`
}

type requestOpenWireOut struct {
	V          int     `json:"v"`
	Run        string  `json:"run"`
	Supervisor string  `json:"supervisor"`
	Seq        uint64  `json:"seq"`
	Time       string  `json:"time"`
	Kind       string  `json:"kind"`
	Event      string  `json:"event"`
	Worker     *string `json:"worker"`
	Cause      *string `json:"cause"`
	Order      uint64  `json:"order"`
	ID         string  `json:"id"`
}

type supervisorExitWireOut struct {
	V          int     `json:"v"`
	Run        string  `json:"run"`
	Supervisor string  `json:"supervisor"`
	Seq        uint64  `json:"seq"`
	Time       string  `json:"time"`
	Kind       string  `json:"kind"`
	Event      string  `json:"event"`
	Worker     *string `json:"worker"`
	Cause      *string `json:"cause"`
	Order      uint64  `json:"order"`
	Requests   uint64  `json:"requests"`
	Records    uint64  `json:"records"`
	Open       uint64  `json:"open"`
}

type recorderSentryEventOut struct {
	Order     uint64   `json:"order"`
	Worker    string   `json:"worker"`
	Key       *string  `json:"key"`
	ModelKey  *string  `json:"modelKey"`
	Route     string   `json:"route"`
	Enabled   bool     `json:"enabled"`
	Event     string   `json:"event"`
	U         *float64 `json:"u"`
	Completed bool     `json:"completed"`
	Trigger   *float64 `json:"trigger"`
	Before    string   `json:"before"`
	After     string   `json:"after"`
	Refused   bool     `json:"refused"`
}

type recorderSentrySummaryOut struct {
	Key      *string                  `json:"key"`
	ModelKey *string                  `json:"modelKey"`
	Route    string                   `json:"route"`
	Enabled  bool                     `json:"enabled"`
	Trigger  *float64                 `json:"trigger"`
	Before   string                   `json:"before"`
	After    string                   `json:"after"`
	Refused  bool                     `json:"refused"`
	Events   []recorderSentryEventOut `json:"events"`
}

type recorderDeliveryOut struct {
	Worker string `json:"worker"`
	Order  uint64 `json:"order"`
}

type recorderSubmissionOut struct {
	Worker   string  `json:"worker"`
	Order    uint64  `json:"order"`
	Cause    string  `json:"cause"`
	Backend  string  `json:"backend"`
	Provider *string `json:"provider"`
	Model    *string `json:"model"`
}

type requestWireOut struct {
	V            int                      `json:"v"`
	Run          string                   `json:"run"`
	Supervisor   string                   `json:"supervisor"`
	Seq          uint64                   `json:"seq"`
	Time         string                   `json:"time"`
	Kind         string                   `json:"kind"`
	ID           string                   `json:"id"`
	Session      *string                  `json:"session"`
	Agent        *string                  `json:"agent"`
	Backend      string                   `json:"backend"`
	Provider     *string                  `json:"provider"`
	Model        *string                  `json:"model"`
	Phase        string                   `json:"phase"`
	Status       *int                     `json:"status"`
	Outcome      string                   `json:"outcome"`
	StopReason   *string                  `json:"stopReason"`
	InputTokens  *int64                   `json:"inputTokens"`
	OutputTokens *int64                   `json:"outputTokens"`
	Compaction   *string                  `json:"compaction"`
	Sentry       recorderSentrySummaryOut `json:"sentry"`
	Deliveries   []recorderDeliveryOut    `json:"deliveries"`
	Submissions  []recorderSubmissionOut  `json:"submissions"`
}

var recorderStaticModels = sync.OnceValue(func() map[string]bool {
	set := make(map[string]bool)
	for _, row := range policy.Rows() {
		if row.BackendID != "" && row.BackendID != "default" {
			set[row.BackendID] = true
		}
		if row.PickerAlias != "" {
			set[row.PickerAlias] = true
		}
	}
	return set
})

func checkExactObjectKeySet(raw []byte, expected ...string) error {
	keys, err := topLevelObjectKeys(raw)
	if err != nil || len(keys) != len(expected) {
		return errRecorderInvalidArg
	}
	want := make(map[string]bool, len(expected))
	for _, k := range expected {
		want[k] = true
	}
	for _, k := range keys {
		if !want[k] {
			return errRecorderInvalidArg
		}
		delete(want, k)
	}
	if len(want) != 0 {
		return errRecorderInvalidArg
	}
	return nil
}

func sanitizeModel(model *string) *string {
	if model == nil || !evidenceIdentifier(*model) {
		return nil
	}
	if recorderStaticModels()[*model] || reportCodexModel(model) || (reportAnthropicModel(model) && isKnownAnthropicFamily(*model)) {
		s := *model
		return &s
	}
	return nil
}

func isKnownAnthropicFamily(model string) bool {
	rest, ok := strings.CutPrefix(model, "claude-")
	if !ok || rest == "" {
		return false
	}
	if rest[0] >= '0' && rest[0] <= '9' {
		return true
	}
	for _, family := range []string{"opus-", "sonnet-", "haiku-", "fable-", "instant-"} {
		if strings.HasPrefix(rest, family) {
			return true
		}
	}
	return false
}

func sanitizeModelKey(key *string) *string {
	if key == nil || !reportModelKey(*key) {
		return nil
	}
	s := *key
	return &s
}

func sanitizeStopReason(sr *string) *string {
	if sr == nil || *sr == "" {
		return nil
	}
	if slices.Contains(evidenceStopReasons, *sr) {
		s := *sr
		return &s
	}
	u := "unknown"
	return &u
}

func validFiniteFloat(v *float64) bool {
	return v == nil || (!math.IsNaN(*v) && !math.IsInf(*v, 0))
}

func validTrigger(t *float64) bool {
	return t == nil || (validFiniteFloat(t) && *t > 0)
}

func normalizeFiniteFloat(v *float64) *float64 {
	if v == nil {
		return nil
	}
	f := *v
	if f == 0 {
		f = 0
	}
	return &f
}

func validHTTPStatus(s *int) bool {
	return s == nil || (*s >= 100 && *s <= 599)
}

func encodeLifecycleRecord(run, sup string, seq uint64, ts, event string, worker, cause *string, order uint64, id *string, requests, records, open *uint64) ([]byte, error) {
	var (
		raw []byte
		err error
	)
	switch {
	case id != nil:
		raw, err = json.Marshal(requestOpenWireOut{
			V:          wireProtocolVersion,
			Run:        run,
			Supervisor: sup,
			Seq:        seq,
			Time:       ts,
			Kind:       "lifecycle",
			Event:      event,
			Worker:     worker,
			Cause:      cause,
			Order:      order,
			ID:         *id,
		})
	case requests != nil && records != nil && open != nil:
		raw, err = json.Marshal(supervisorExitWireOut{
			V:          wireProtocolVersion,
			Run:        run,
			Supervisor: sup,
			Seq:        seq,
			Time:       ts,
			Kind:       "lifecycle",
			Event:      event,
			Worker:     worker,
			Cause:      cause,
			Order:      order,
			Requests:   *requests,
			Records:    *records,
			Open:       *open,
		})
	default:
		raw, err = json.Marshal(lifecycleWireOut{
			V:          wireProtocolVersion,
			Run:        run,
			Supervisor: sup,
			Seq:        seq,
			Time:       ts,
			Kind:       "lifecycle",
			Event:      event,
			Worker:     worker,
			Cause:      cause,
			Order:      order,
		})
	}
	if err != nil || len(raw) > reportMaxRecord || !evidenceSyntax(raw) {
		return nil, errRecorderInvalidArg
	}
	return raw, nil
}

func (r *Recorder) recordObservation(ctx context.Context, raw jsontext.Value) error {
	if r == nil || ctx == nil {
		return errRecorderInvalidArg
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(raw) == 0 || len(raw) > reportMaxRecord || !evidenceSyntax(raw) {
		return errRecorderInvalidArg
	}
	if err := checkExactObjectKeySet(raw, "op", "id", "worker", "data"); err != nil {
		return errRecorderInvalidArg
	}
	var env recordEnvelopeInput
	if err := json.Unmarshal(raw, &env, json.RejectUnknownMembers(true)); err != nil {
		return errRecorderInvalidArg
	}
	if env.Op == nil {
		return errRecorderInvalidArg
	}
	id, err := parseNullableHex32(env.ID)
	if err != nil {
		return errRecorderInvalidArg
	}
	worker, err := parseNullableWorker(env.Worker)
	if err != nil {
		return errRecorderInvalidArg
	}
	if !evidenceSyntax(env.Data) || len(env.Data) == 0 || env.Data[0] != '{' {
		return errRecorderInvalidArg
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errRecorderClosed
	}
	if r.streamFailed || r.currentClosed {
		return errRecorderFailed
	}

	_, err = r.applyLocked(*env.Op, id, worker, env.Data, true)
	return err
}

func (r *Recorder) handleWorkerMessage(worker, op, id string, data jsontext.Value) (uint64, error) {
	switch op {
	case "prepare-submission", "submission", "cancel-submission", "sentry", "finish":
	default:
		return 0, errChannelFrame
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, errRecorderClosed
	}
	if r.streamFailed || r.currentClosed {
		return 0, errRecorderFailed
	}
	return r.applyLocked(op, &id, &worker, data, false)
}

func parseNullableWorker(raw jsontext.Value) (*string, error) {
	if !evidenceSyntax(raw) {
		return nil, errRecorderInvalidArg
	}
	if bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, errRecorderInvalidArg
	}
	if !evidenceProcessGeneration(s) {
		return nil, errRecorderInvalidArg
	}
	return &s, nil
}

func (r *Recorder) applyLocked(op string, id, worker *string, data jsontext.Value, fromSupervisor bool) (uint64, error) {
	switch op {
	case "lifecycle":
		if !fromSupervisor || id != nil {
			return 0, errRecorderInvalidArg
		}
		return r.applyLifecycleLocked(worker, data)
	case "delivery":
		if !fromSupervisor || id == nil || worker == nil {
			return 0, errRecorderInvalidArg
		}
		return r.applyDeliveryLocked(*id, *worker, data)
	case "prepare-submission":
		if id == nil || worker == nil {
			return 0, errRecorderInvalidArg
		}
		return 0, r.applyPrepareLocked(*id, *worker, data)
	case "submission":
		if id == nil || worker == nil {
			return 0, errRecorderInvalidArg
		}
		return r.applySubmissionLocked(*id, *worker, data)
	case "cancel-submission":
		if id == nil || worker == nil {
			return 0, errRecorderInvalidArg
		}
		return 0, r.applyCancelLocked(*id, *worker, data)
	case "sentry":
		if id == nil || worker == nil {
			return 0, errRecorderInvalidArg
		}
		return r.applySentryLocked(*id, *worker, data)
	case "finish":
		if id == nil || (!fromSupervisor && worker == nil) {
			return 0, errRecorderInvalidArg
		}
		return 0, r.applyFinishLocked(*id, worker, data)
	case "terminal":
		if !fromSupervisor || id == nil || worker != nil {
			return 0, errRecorderInvalidArg
		}
		return 0, r.applyTerminalLocked(*id, data)
	default:
		return 0, errRecorderInvalidArg
	}
}

func (r *Recorder) applyLifecycleLocked(worker *string, data jsontext.Value) (uint64, error) {
	if err := checkExactObjectKeySet(data, "event", "cause"); err != nil {
		return 0, err
	}
	var in recordLifecycleInput
	if err := json.Unmarshal(data, &in, json.RejectUnknownMembers(true)); err != nil || in.Event == nil {
		return 0, errRecorderInvalidArg
	}
	event := *in.Event
	switch event {
	case "worker-start":
		if worker == nil || in.Cause != nil {
			return 0, errRecorderInvalidArg
		}
		if r.workers[*worker] != nil || r.generations[*worker] {
			return 0, errRecorderInvalidArg
		}
		order, err := r.allocOrderLocked()
		if err != nil {
			return 0, err
		}
		if err := r.writeLifecycleLocked(event, worker, nil, order, nil, nil, nil); err != nil {
			return 0, err
		}
		r.workers[*worker] = &recorderWorker{gen: r.supervisor, start: order, alive: true}
		return order, nil
	case "worker-exit":
		if worker == nil || in.Cause == nil || !slices.Contains(evidenceExitCauses, *in.Cause) {
			return 0, errRecorderInvalidArg
		}
		w := r.workers[*worker]
		if w == nil || w.gen != r.supervisor || !w.alive {
			return 0, errRecorderInvalidArg
		}
		order, err := r.allocOrderLocked()
		if err != nil {
			return 0, err
		}
		if err := r.writeLifecycleLocked(event, worker, in.Cause, order, nil, nil, nil); err != nil {
			return 0, err
		}
		w.alive = false
		w.exit = order
		if r.intents[*worker] > 0 {
			r.intents[*worker]--
		}
		return order, nil
	case "stop-request", "restart-request":
		if in.Cause != nil {
			return 0, errRecorderInvalidArg
		}
		target := ""
		if worker != nil {
			target = *worker
			w := r.workers[target]
			if w == nil || w.gen != r.supervisor || !w.alive {
				return 0, errRecorderInvalidArg
			}
		}
		order, err := r.allocOrderLocked()
		if err != nil {
			return 0, err
		}
		if err := r.writeLifecycleLocked(event, worker, nil, order, nil, nil, nil); err != nil {
			return 0, err
		}
		r.intents[target]++
		return order, nil
	case "supervisor-exit":
		if worker != nil || in.Cause == nil || !slices.Contains(evidenceExitCauses, *in.Cause) {
			return 0, errRecorderInvalidArg
		}
		order, err := r.allocOrderLocked()
		if err != nil {
			return 0, err
		}
		seq := r.nextSeq
		reqs := r.completions
		open := r.openCount
		if err := r.writeLifecycleLocked(event, nil, in.Cause, order, &reqs, &seq, &open); err != nil {
			return 0, err
		}
		if r.intents[""] > 0 {
			r.intents[""]--
		}
		r.currentClosed = true
		r.closedGens[r.supervisor] = true
		return order, nil
	default:
		return 0, errRecorderInvalidArg
	}
}

func (r *Recorder) writeLifecycleLocked(event string, worker, cause *string, order uint64, requests, records, open *uint64) error {
	line, err := encodeLifecycleRecord(r.run, r.supervisor, r.nextSeq, formatUTCNow(), event, worker, cause, order, nil, requests, records, open)
	if err != nil {
		r.streamFailed = true
		return err
	}
	if err := recorderAppendLine(r.logFile, append(line, '\n')); err != nil {
		r.streamFailed = true
		return err
	}
	r.nextSeq++
	return nil
}

func (r *Recorder) liveWorkerLocked(worker string) bool {
	w := r.workers[worker]
	return w != nil && w.gen == r.supervisor && w.alive
}

func (r *Recorder) activeDeliveryForLocked(id, worker string) (*recorderRequest, bool) {
	req := r.active[id]
	if req == nil || !r.liveWorkerLocked(worker) || len(req.deliveries) == 0 {
		return nil, false
	}
	return req, req.deliveries[len(req.deliveries)-1].Worker == worker
}

func (r *Recorder) applyDeliveryLocked(id, worker string, data jsontext.Value) (uint64, error) {
	if !bytes.Equal(data, []byte("{}")) {
		return 0, errRecorderInvalidArg
	}
	req := r.active[id]
	if req == nil || !r.liveWorkerLocked(worker) || req.prepared {
		return 0, errRecorderInvalidArg
	}
	if len(req.deliveries) > 0 && req.deliveries[len(req.deliveries)-1].Worker == worker {
		return 0, errRecorderInvalidArg
	}
	order, err := r.allocOrderLocked()
	if err != nil {
		return 0, err
	}
	req.deliveries = append(req.deliveries, recorderDeliveryOut{Worker: worker, Order: order})
	req.currentDeliverySubs = 0
	req.lastFinishOnCurrent = false
	req.currentDeliveryEvents = nil
	return order, nil
}

func (r *Recorder) applyPrepareLocked(id, worker string, data jsontext.Value) error {
	if err := checkExactObjectKeySet(data, "cause"); err != nil {
		return err
	}
	var in recordPrepareInput
	if err := json.Unmarshal(data, &in, json.RejectUnknownMembers(true)); err != nil || in.Cause == nil {
		return errRecorderInvalidArg
	}
	switch *in.Cause {
	case "initial", "upgrade-retry", "compaction-retry":
	default:
		return errRecorderInvalidArg
	}
	req, ok := r.activeDeliveryForLocked(id, worker)
	if !ok || req.prepared {
		return errRecorderInvalidArg
	}
	if *in.Cause == "initial" {
		if req.currentDeliverySubs != 0 {
			return errRecorderInvalidArg
		}
	} else {
		if req.currentDeliverySubs == 0 {
			return errRecorderInvalidArg
		}
		if req.submissions[len(req.submissions)-1].Backend != "proxy" {
			return errRecorderInvalidArg
		}
	}
	req.prepared = true
	req.preparedWorker = worker
	req.preparedCause = *in.Cause
	return nil
}

func (r *Recorder) applySubmissionLocked(id, worker string, data jsontext.Value) (uint64, error) {
	if err := checkExactObjectKeySet(data, "cause", "backend", "provider", "model"); err != nil {
		return 0, err
	}
	var in recordSubmissionInput
	if err := json.Unmarshal(data, &in, json.RejectUnknownMembers(true)); err != nil || in.Cause == nil || in.Backend == nil {
		return 0, errRecorderInvalidArg
	}
	if !slices.Contains(evidenceBackends, *in.Backend) {
		return 0, errRecorderInvalidArg
	}
	if in.Provider != nil && !slices.Contains(evidenceProviders, *in.Provider) {
		return 0, errRecorderInvalidArg
	}
	req, ok := r.activeDeliveryForLocked(id, worker)
	if !ok || !req.prepared || req.preparedWorker != worker || req.preparedCause != *in.Cause {
		return 0, errRecorderInvalidArg
	}

	model := sanitizeModel(in.Model)
	var cause string
	switch *in.Cause {
	case "initial":
		if len(req.submissions) == 0 {
			cause = "first"
		} else {
			cause = "relay-resend"
		}
	case "upgrade-retry", "compaction-retry":
		prev := req.submissions[len(req.submissions)-1]
		if *in.Backend != "proxy" || prev.Backend != *in.Backend ||
			!reportSameString(prev.Provider, in.Provider) || !reportSameString(prev.Model, model) {
			return 0, errRecorderInvalidArg
		}
		cause = *in.Cause
	default:
		return 0, errRecorderInvalidArg
	}

	order, err := r.allocOrderLocked()
	if err != nil {
		return 0, err
	}
	req.prepared = false
	req.preparedWorker = ""
	req.preparedCause = ""
	req.currentDeliverySubs++
	req.submissions = append(req.submissions, recorderSubmissionOut{
		Worker:   worker,
		Order:    order,
		Cause:    cause,
		Backend:  *in.Backend,
		Provider: in.Provider,
		Model:    model,
	})
	return order, nil
}

func (r *Recorder) applyCancelLocked(id, worker string, data jsontext.Value) error {
	if !bytes.Equal(data, []byte("{}")) {
		return errRecorderInvalidArg
	}
	req, ok := r.activeDeliveryForLocked(id, worker)
	if !ok || !req.prepared || req.preparedWorker != worker {
		return errRecorderInvalidArg
	}
	req.prepared = false
	req.preparedWorker = ""
	req.preparedCause = ""
	return nil
}

func (r *Recorder) applySentryLocked(id, worker string, data jsontext.Value) (uint64, error) {
	if err := checkExactObjectKeySet(data, "key", "modelKey", "route", "enabled", "event", "u", "completed", "trigger", "before", "after", "refused"); err != nil {
		return 0, err
	}
	var in recordSentryInput
	if err := json.Unmarshal(data, &in, json.RejectUnknownMembers(true)); err != nil {
		return 0, errRecorderInvalidArg
	}
	if in.Route == nil || in.Enabled == nil || in.Event == nil || in.Completed == nil ||
		in.Before == nil || in.After == nil || in.Refused == nil {
		return 0, errRecorderInvalidArg
	}
	if in.Key != nil && !evidenceHex(*in.Key, 64) {
		return 0, errRecorderInvalidArg
	}
	if !slices.Contains(evidenceRoutes, *in.Route) ||
		!slices.Contains(evidenceSentryEvents, *in.Event) ||
		!slices.Contains(evidenceLatches, *in.Before) ||
		!slices.Contains(evidenceLatches, *in.After) {
		return 0, errRecorderInvalidArg
	}
	if !validFiniteFloat(in.U) {
		return 0, errRecorderInvalidArg
	}
	if *in.Event == "admission" && in.U != nil {
		return 0, errRecorderInvalidArg
	}
	if !validTrigger(in.Trigger) {
		return 0, errRecorderInvalidArg
	}
	req, ok := r.activeDeliveryForLocked(id, worker)
	if !ok {
		return 0, errRecorderInvalidArg
	}
	order, err := r.allocOrderLocked()
	if err != nil {
		return 0, err
	}
	ev := recorderSentryEventOut{
		Order:     order,
		Worker:    worker,
		Key:       in.Key,
		ModelKey:  sanitizeModelKey(in.ModelKey),
		Route:     *in.Route,
		Enabled:   *in.Enabled,
		Event:     *in.Event,
		U:         normalizeFiniteFloat(in.U),
		Completed: *in.Completed,
		Trigger:   normalizeFiniteFloat(in.Trigger),
		Before:    *in.Before,
		After:     *in.After,
		Refused:   *in.Refused,
	}
	req.sentry = append(req.sentry, ev)
	req.currentDeliveryEvents = append(req.currentDeliveryEvents, ev)
	return order, nil
}

func (r *Recorder) applyFinishLocked(id string, worker *string, data jsontext.Value) error {
	if err := checkExactObjectKeySet(data, "session", "agent", "backend", "provider", "model", "phase", "status", "outcome", "stopReason", "inputTokens", "outputTokens", "compaction", "sentry"); err != nil {
		return err
	}
	var in recordFinishInput
	if err := json.Unmarshal(data, &in, json.RejectUnknownMembers(true)); err != nil {
		return errRecorderInvalidArg
	}
	if in.Backend == nil || in.Phase == nil || in.Outcome == nil || in.Sentry == nil {
		return errRecorderInvalidArg
	}
	if in.Session != nil && !evidenceHex(*in.Session, 64) {
		return errRecorderInvalidArg
	}
	if in.Agent != nil && !evidenceHex(*in.Agent, 64) {
		return errRecorderInvalidArg
	}
	if !slices.Contains(evidenceBackends, *in.Backend) ||
		!slices.Contains(evidencePhases, *in.Phase) ||
		!slices.Contains(evidenceOutcomes, *in.Outcome) ||
		!validHTTPStatus(in.Status) {
		return errRecorderInvalidArg
	}
	if in.Provider != nil && !slices.Contains(evidenceProviders, *in.Provider) {
		return errRecorderInvalidArg
	}
	if in.Compaction != nil && !slices.Contains(evidenceCompactions, *in.Compaction) {
		return errRecorderInvalidArg
	}
	if (in.InputTokens != nil && *in.InputTokens < 0) || (in.OutputTokens != nil && *in.OutputTokens < 0) {
		return errRecorderInvalidArg
	}
	s := in.Sentry
	if s.Route == nil || s.Enabled == nil || s.Before == nil || s.After == nil || s.Refused == nil {
		return errRecorderInvalidArg
	}
	if s.Key != nil && !evidenceHex(*s.Key, 64) {
		return errRecorderInvalidArg
	}
	if !slices.Contains(evidenceRoutes, *s.Route) ||
		!slices.Contains(evidenceLatches, *s.Before) ||
		!slices.Contains(evidenceLatches, *s.After) ||
		!validTrigger(s.Trigger) {
		return errRecorderInvalidArg
	}

	req := r.active[id]
	if req == nil {
		return errRecorderInvalidArg
	}
	if worker != nil {
		if _, ok := r.activeDeliveryForLocked(id, *worker); !ok {
			return errRecorderInvalidArg
		}
	} else if len(req.deliveries) != 0 {
		return errRecorderInvalidArg
	}

	req.lastFinish = &recorderFinishState{
		session:      in.Session,
		agent:        in.Agent,
		backend:      *in.Backend,
		provider:     in.Provider,
		model:        sanitizeModel(in.Model),
		phase:        *in.Phase,
		status:       in.Status,
		outcome:      *in.Outcome,
		stopReason:   sanitizeStopReason(in.StopReason),
		inputTokens:  in.InputTokens,
		outputTokens: in.OutputTokens,
		compaction:   in.Compaction,
		sentryKey:    s.Key,
		sentryMKey:   sanitizeModelKey(s.ModelKey),
		sentryRoute:  *s.Route,
		sentryEnable: *s.Enabled,
	}
	req.lastFinishOnCurrent = true
	return nil
}

func (r *Recorder) applyTerminalLocked(id string, data jsontext.Value) error {
	if err := checkExactObjectKeySet(data, "outcome", "status"); err != nil {
		return err
	}
	var in recordTerminalInput
	if err := json.Unmarshal(data, &in, json.RejectUnknownMembers(true)); err != nil || in.Outcome == nil {
		return errRecorderInvalidArg
	}
	if !slices.Contains(evidenceOutcomes, *in.Outcome) || !validHTTPStatus(in.Status) {
		return errRecorderInvalidArg
	}
	req := r.active[id]
	if req == nil || req.prepared {
		return errRecorderInvalidArg
	}

	overrideOutcome := *in.Outcome == "client-abort" || *in.Outcome == "gateway-fault"
	if !req.lastFinishOnCurrent && !overrideOutcome {
		return errRecorderInvalidArg
	}

	out := buildFinalRequestRecord(r.run, r.supervisor, r.nextSeq, formatUTCNow(), req, *in.Outcome, in.Status, overrideOutcome)
	raw, err := json.Marshal(out)
	if err != nil || len(raw) > reportMaxRecord || !evidenceSyntax(raw) {
		r.streamFailed = true
		return errRecorderInvalidArg
	}
	if err := recorderAppendLine(r.logFile, append(raw, '\n')); err != nil {
		r.streamFailed = true
		return err
	}
	r.nextSeq++
	delete(r.active, id)
	r.openCount--
	r.completions++
	return nil
}

func buildFinalRequestRecord(run, sup string, seq uint64, ts string, req *recorderRequest, termOutcome string, termStatus *int, override bool) requestWireOut {
	var (
		session, agent, provider, model, stopReason, compaction *string
		status                                                  *int
		inputTokens, outputTokens                               *int64
		backend, phase, outcome                                 string
		sentryKey, sentryModelKey                               *string
		sentryRoute                                             = "other"
		sentryEnabled                                           bool
	)

	if f := req.lastFinish; f != nil {
		session, agent = f.session, f.agent
		backend, provider, model = f.backend, f.provider, f.model
		phase, status, outcome = f.phase, f.status, f.outcome
		stopReason, inputTokens, outputTokens, compaction = f.stopReason, f.inputTokens, f.outputTokens, f.compaction
	} else {
		phase = "ordinary"
		outcome = termOutcome
		status = termStatus
		if len(req.submissions) > 0 {
			lastSub := req.submissions[len(req.submissions)-1]
			backend, provider, model = lastSub.Backend, lastSub.Provider, lastSub.Model
		} else {
			backend = "local"
		}
	}
	if override {
		outcome = termOutcome
		status = termStatus
	}

	if req.lastFinishOnCurrent && req.lastFinish != nil {
		sentryKey = req.lastFinish.sentryKey
		sentryModelKey = req.lastFinish.sentryMKey
		sentryRoute = req.lastFinish.sentryRoute
		sentryEnabled = req.lastFinish.sentryEnable
	} else if n := len(req.currentDeliveryEvents); n > 0 {
		lastEv := req.currentDeliveryEvents[n-1]
		sentryKey = lastEv.Key
		sentryModelKey = lastEv.ModelKey
		sentryRoute = lastEv.Route
		sentryEnabled = lastEv.Enabled
	}

	var (
		trigger *float64
		before  = "absent"
		after   = "absent"
		refused bool
	)
	if len(req.sentry) > 0 {
		trigger = req.sentry[0].Trigger
		before = req.sentry[0].Before
		after = req.sentry[len(req.sentry)-1].After
		for _, ev := range req.sentry {
			if ev.Event == "admission" && ev.Refused {
				refused = true
				break
			}
		}
	}

	events := req.sentry
	if events == nil {
		events = make([]recorderSentryEventOut, 0)
	}
	deliveries := req.deliveries
	if deliveries == nil {
		deliveries = make([]recorderDeliveryOut, 0)
	}
	submissions := req.submissions
	if submissions == nil {
		submissions = make([]recorderSubmissionOut, 0)
	}

	return requestWireOut{
		V:            wireProtocolVersion,
		Run:          run,
		Supervisor:   sup,
		Seq:          seq,
		Time:         ts,
		Kind:         "request",
		ID:           req.id,
		Session:      session,
		Agent:        agent,
		Backend:      backend,
		Provider:     provider,
		Model:        model,
		Phase:        phase,
		Status:       status,
		Outcome:      outcome,
		StopReason:   stopReason,
		InputTokens:  inputTokens,
		OutputTokens: outputTokens,
		Compaction:   compaction,
		Sentry: recorderSentrySummaryOut{
			Key:      sentryKey,
			ModelKey: sentryModelKey,
			Route:    sentryRoute,
			Enabled:  sentryEnabled,
			Trigger:  trigger,
			Before:   before,
			After:    after,
			Refused:  refused,
			Events:   events,
		},
		Deliveries:  deliveries,
		Submissions: submissions,
	}
}
