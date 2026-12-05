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

package migrate

// EffectPhase names one checkpoint around a journaled effect.
type EffectPhase string

// The four checkpoints of a journaled effect, in the order the engine reaches them.
const (
	// PhasePrepared immediately precedes the append of the effect's intent line, once everything the step prepared
	// is durable and the intent line is not written: before the first intent, the published journal with no event;
	// before a reversal intent, every earlier line; before a restore intent, the restore's sidecar plan.
	PhasePrepared EffectPhase = "prepared"
	// PhaseIntentDurable follows the fsync of the effect's intent line in events.jsonl; the effect has not started.
	PhaseIntentDurable EffectPhase = "intent-durable"
	// PhaseEffectDone follows the effect, its verification and its durability barrier, or the decision that it is
	// a no-op or a no-write result; the result line has not been written. For reverse and reverse-auto the durable
	// intent is the effect, so this frame follows the intent-durable frame at the same journal position.
	PhaseEffectDone EffectPhase = "effect-done"
	// PhaseResultDurable follows the fsync of the effect's result line, before the engine does anything else.
	PhaseResultDurable EffectPhase = "result-durable"
)

// EffectFrame identifies the checkpoint the engine has reached.
//
// Every intent line the engine writes yields four frames with equal Mode, Op, Item and Seq, one per phase in the
// order prepared, intent-durable, effect-done, result-durable, also when the effect is a no-op (a protected or
// unchanged breadcrumb, a stop marker already as intended, an unchanged stable binary, a restore of an item already
// at its pre-image) or a no-write result.
//
// Fewer frames are emitted in two cases. An operation that fails emits only the frames it reached: prepared and
// intent-durable when its effect fails, prepared alone when its intent line cannot be written, and nothing after
// an effect-done when its result line cannot be written. An intent this run did not write, or wrote and then left
// open when its effect failed, whose result this run writes (a resumed run, or the compensation after an
// automatic reversal) emits only effect-done, once its resolution is decided, and result-durable, once its result
// line (its own operation, skip, or a restore receipt) is durable; those frames carry the open intent's Op, Item
// and Seq. No frame marks the point between the staging of a journal and its publication, nor a point inside the
// start effect.
type EffectFrame struct {
	// Mode is the command the engine runs: "start" or "keep-stopped" for Forward, including the automatic reversal
	// it triggers, and "rollback" for Rollback.
	Mode string `json:"mode"`
	// Op is the operation of the intent line: install, publish, settings, marker, start, commit, reverse,
	// reverse-auto, stop, restore or rolled-back.
	Op string `json:"op"`
	// Item is the manifest item id of the intent line, or 0 for an operation that names no item.
	Item uint64 `json:"item"`
	// Seq is the sequence number of the intent line in events.jsonl; in a prepared frame, the number that line takes.
	Seq uint64 `json:"seq"`
	// Phase is the checkpoint reached.
	Phase EffectPhase `json:"phase"`
}

// EffectObserver receives each checkpoint synchronously on the engine's goroutine; the engine writes no further
// journal line and performs no further effect until it returns.
type EffectObserver func(EffectFrame)

// WithEffectObserver returns a copy of fx whose Forward and Rollback runs report every checkpoint to observe. A nil
// observe reports nothing and leaves every run unchanged; Effects without an observer behave the same way.
func (fx Effects) WithEffectObserver(observe EffectObserver) Effects {
	fx.observer = observe
	return fx
}
