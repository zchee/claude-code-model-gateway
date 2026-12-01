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

package serveshim

import (
	"context"
	"time"

	"github.com/zchee/claude-code-model-gateway/internal/supervisor/workerproc"
)

// ProxyPublicationPhase names the side of a proxy publication result that the ProxyPublication hook observes.
type ProxyPublicationPhase = proxyPublicationPhase

const (
	ProxyPublicationReturning = proxyPublicationReturning
	ProxyPublicationFixed     = proxyPublicationFixed
)

// Hooks are the points at which a test holds or observes a supervisor that Run starts with the context WithHooks
// returns. A nil function does nothing.
type Hooks struct {
	// Launching runs at the start of every attempt to launch a worker, before anything is reserved or opened for it.
	Launching func()
	// Starting runs immediately before a worker's process is started, inside whatever serializes worker starts.
	Starting func()
	// Published runs once a worker's eligible pid record is written and before the worker becomes eligible.
	Published func(pid int)
	// ExitObserved runs once the system reported a worker's exit and before the supervisor acts on it; the
	// supervisor acts only once it returns.
	ExitObserved func(pid int)
	// StopInhibited runs once a stop has recorded that no further worker may start, before the stop disconnects or
	// waits for anything.
	StopInhibited func()
	// RelayLookup runs each time the relay actually asks the supervisor for a worker to deliver a request to, with
	// whether one was eligible. It reports lookups that happened, never required ones. It must not block.
	RelayLookup func(eligible bool)
	// LaunchEnded runs once each decision whether to start a worker, the first one or a replacement, has been carried
	// out, with whether a worker process was started.
	LaunchEnded func(started bool)
	// Acknowledging runs just before the supervisor writes its answer to a worker's drain notice; the answer is
	// written only once it returns.
	Acknowledging func()
	// Recording runs under publishMu, after the current-worker check, immediately before a worker's pid record is
	// written, with the worker's pid and the port the record will carry; the write happens only once it returns.
	Recording func(pid, port int)
	// ExitAwaiting runs in the exit watcher immediately before it calls the worker's Wait; holding it keeps an exited
	// worker unreaped.
	ExitAwaiting func(pid int)
	// ExitBarriers runs in the exit watcher once it has collected the barriers its exit record waits for, with their
	// number, before it waits for them.
	ExitBarriers func(pid, count int)
	// LivenessClosing runs immediately before the supervisor closes a worker's liveness pipe, once per worker.
	LivenessClosing func(pid int)
	// Waiting runs each time Run begins to wait for a reason to stop, before it waits.
	Waiting func()
	// Selected runs once Run has taken its reason to stop and before it concludes; Run concludes only once it returns.
	Selected func()
	// StopAnswered runs on the control route's goroutine once the winning control stop's answer was written or failed, before
	// Run is told; Run tears its listener down only after it returns.
	StopAnswered func()
	// AwaitingAnswer runs in Run when it begins to wait for the winning control stop's answer, before stopServe.
	AwaitingAnswer func()
	// Escalating runs with the worker's pid before the supervisor signals a worker that did not exit within its wait;
	// the signal is sent only once it returns.
	Escalating func(pid int)
	// ReportExpiring runs in the report timer's callback before it decides anything; it decides only once it returns.
	ReportExpiring func()
	// ServeEnded runs with the result of the public listener's serving loop, before Run can receive that result.
	ServeEnded func(err error)
	// Joining runs in a caller of the stop's completion that did not win, immediately before it starts to wait for the
	// winner's completion.
	Joining func()
	// DrainClaim runs in the pre-step of an authenticated public drain, with the pid of the worker its lease reached,
	// before the supervisor takes its lock to decide whether that worker takes the drain; it decides only once it
	// returns.
	DrainClaim func(pid int)
	// LaunchCheck runs in each start of a worker under the start fence, after the stop-marker check and before the
	// final inspection of the executable to be launched and the admission of the start; both happen only once it
	// returns.
	LaunchCheck func()
	// RestartChooser runs once, outside every lock, with the supervisor's own restart decision; it does not block,
	// forces no preparation and changes no scheduling. The function it is given makes the decision the restart route
	// makes on this supervisor, commits nothing, and ends with the supervisor's stop.
	RestartChooser func(choose func(ctx context.Context, body []byte) (workerproc.Launch, error))

	// SupervisorReady exposes the initialized supervisor before serving or launching a worker.
	SupervisorReady func(*shim)
	// PublicationAdmission runs with the worker's pid in every publication of a worker's pid record, the provisional
	// one and the eligible one, after its evidence was taken and before it takes publishMu and its final admission;
	// no lock is held while it runs, and the publication goes on only once it returns.
	PublicationAdmission func(pid int)
	// BirthRecorded runs with the worker's pid inside publishMu once the birth store reported that it published that
	// worker's birth record; the publication releases publishMu only once it returns.
	BirthRecorded func(pid int)
	// ExitHandled runs with the worker's pid when the worker's exit watcher returns.
	ExitHandled func(pid int)

	// ProxyExitDelivered runs after a successful reap and before the corresponding Done closes.
	ProxyExitDelivered func(pid int)
	// ProxyStarting runs after counting a Start and before opening a log or spawning its child.
	ProxyStarting func()
	// ProxyPublication observes the store result before fixation or the fixed result before the serving-version write.
	ProxyPublication func(phase ProxyPublicationPhase, pid int, committed bool, err error)
	// ProxyStopWindow exposes the actual prerequisite entry, deadline, worker release and late-effect completion.
	ProxyStopWindow func(entry, deadline time.Time, released, late <-chan struct{})
}

// WithHooks returns a context for Run under which the supervisor calls hooks.
func WithHooks(ctx context.Context, hooks Hooks) context.Context {
	return context.WithValue(ctx, hooksKey{}, testHooks{
		launching: hooks.Launching, starting: hooks.Starting, published: hooks.Published, exitObserved: hooks.ExitObserved,
		stopInhibited: hooks.StopInhibited, relayLookup: hooks.RelayLookup, launchEnded: hooks.LaunchEnded,
		acknowledging: hooks.Acknowledging,
		recording:     hooks.Recording, exitAwaiting: hooks.ExitAwaiting, exitBarriers: hooks.ExitBarriers,
		livenessClosing: hooks.LivenessClosing,
		waiting:         hooks.Waiting, selected: hooks.Selected, stopAnswered: hooks.StopAnswered, awaitingAnswer: hooks.AwaitingAnswer,
		escalating: hooks.Escalating, reportExpiring: hooks.ReportExpiring,
		launchCheck: hooks.LaunchCheck, restartChooser: hooks.RestartChooser,
		serveEnded: hooks.ServeEnded,
		joining:    hooks.Joining,
		drainClaim: hooks.DrainClaim,

		supervisorReady: hooks.SupervisorReady,

		publicationAdmission: hooks.PublicationAdmission, birthRecorded: hooks.BirthRecorded,
		exitHandled: hooks.ExitHandled,

		proxyExitDelivered: hooks.ProxyExitDelivered, proxyStarting: hooks.ProxyStarting,
		proxyPublication: hooks.ProxyPublication, proxyStopWindow: hooks.ProxyStopWindow,
	})
}
