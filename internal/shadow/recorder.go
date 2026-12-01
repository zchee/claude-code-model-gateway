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
	"context"
	"encoding/json/jsontext"
	"os"
)

// Recorder serializes durable observations for one exclusively owned shadow run.
type Recorder struct {
	root *os.File //nolint:unused // Carrier stub field owned by the recorder implementation.
}

// OpenRecorder locks the validated state directory and opens or resumes its run.
func OpenRecorder(stateDir, supervisor string) (*Recorder, error) {
	panic("not implemented")
}

// OpenRequest mints the next opaque request ID and durably records admission.
func (r *Recorder) OpenRequest(ctx context.Context) (string, error) {
	panic("not implemented")
}

// Attach performs the hello exchange on the supervisor end of a connected worker socketpair.
func (r *Recorder) Attach(ctx context.Context, worker string, socket *os.File) (*Channel, error) {
	panic("not implemented")
}

// Accept validates the worker end, reads the private hashing key and accepts the hello exchange.
func Accept(ctx context.Context, stateDir, worker string, socket *os.File) (*Channel, error) {
	panic("not implemented")
}

// Channel owns one validated worker association stream.
type Channel struct {
	socket *os.File //nolint:unused // Carrier stub field owned by the channel implementation.
}

// Associate registers a one-use TCP peer tuple with its worker.
func (c *Channel) Associate(ctx context.Context, id string, peerPort, workerPort uint16) error {
	panic("not implemented")
}

// Forget removes an unused tuple before its lease is recycled.
func (c *Channel) Forget(ctx context.Context, id string, peerPort, workerPort uint16) error {
	panic("not implemented")
}

// Consume obtains the one-use ID for an accepted worker connection.
func (c *Channel) Consume(ctx context.Context, peerPort, workerPort uint16) (string, error) {
	panic("not implemented")
}

// Observe sends a worker operation and returns the acknowledged order.
func (c *Channel) Observe(ctx context.Context, op, id string, data jsontext.Value) (uint64, error) {
	panic("not implemented")
}

// Close ends the observation stream without creating a checkpoint.
func (c *Channel) Close() error {
	panic("not implemented")
}

// HashIdentifiers produces nullable session, agent and sentry-key digests at the input boundary.
func HashIdentifiers(stateDir, session string, agent *string, enabled bool) (sessionHash, agentHash, sentryHash *string, err error) {
	panic("not implemented")
}

// Record validates an observation and assigns its durable envelope under the writer lock.
func (r *Recorder) Record(ctx context.Context, record jsontext.Value) error {
	panic("not implemented")
}

// Close releases the writer lock; it is not an implicit completion checkpoint.
func (r *Recorder) Close() error {
	panic("not implemented")
}
