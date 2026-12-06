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
	"context"
	"io"
	"net"
	"time"
)

// observerSocketLimits bounds the observer socket.
type observerSocketLimits struct {
	// MaxPeers is the number of connections served at once; a further connection is closed without a read.
	MaxPeers int
	// MaxLine is the largest frame in bytes, including its LF.
	MaxLine int
	// MaxStream is the number of bytes one connection may send in total; a byte past it is a stream refusal as soon as
	// it is read, never an end of stream and never a wait for the rest of its frame.
	MaxStream int64
	// IOTimeout is the deadline of the rest of a frame once its first byte arrived, and of each write of a reply.
	IOTimeout time.Duration
	// IdleTimeout is the idle window of an admitted connection: the time it has, from its admission and from the end
	// of each reply, to send the first byte of its next frame. A connection that sends none within it is closed as a
	// transport refusal; nothing is canceled by it.
	IdleTimeout time.Duration
}

// defaultObserverIdleTimeout is the IdleTimeout the observer serves its socket with.
const defaultObserverIdleTimeout = 30 * time.Second

// observerHandler answers one admitted frame line, LF included, from peer.
type observerHandler func(ctx context.Context, peer observerPeer, line []byte) fenceResponse

// listenObserverSocket creates the observer's Unix socket at path as a socket owned by uid and gid with mode exactly
// 0600, and returns its listener. The socket is never reachable with a wider mode.
func listenObserverSocket(ctx context.Context, path string, uid, gid uint32) (*net.UnixListener, error) {
	return nil, errObserveNotImplemented
}

// serveObserverSocket serves ln until ctx is canceled or ln fails, and owns ln. Each accepted connection must
// implement syscall.Conn; its peer is admitted with admitObserverPeer from its SO_PEERCRED credentials and procfs
// before the connection is read at all: a refused peer, or a connection over limits.MaxPeers, is closed without a read
// and never reaches handle; a refused peer is an admission refusal and a connection over limits.MaxPeers a transport
// refusal. An admitted connection is read as LF-terminated frames within limits; each frame is passed to handle and
// its reply written back as one JSON line. Waiting for the first byte of a frame is bounded by limits.IdleTimeout: an
// admitted connection idle for that long is closed as a transport refusal, without canceling ctx or any other
// connection. A failed admitted connection (an idle window or a deadline missed, an unterminated or oversized frame,
// bytes past MaxStream, a failed write) is closed at once.
//
// On cancellation of ctx it closes ln and every accepted connection, joins the accept loop and then every connection
// worker, and returns: nil after a deliberate stop when no connection was refused and none failed, and otherwise the
// first such refusal or failure, an admission refusal included. An accept failure that is not the deliberate stop is a
// transport refusal, returned after the same closes and joins. handle is never called after serveObserverSocket
// returns, and no accept or connection operation is still in progress then.
func serveObserverSocket(ctx context.Context, ln net.Listener, admit observerAdmission, limits observerSocketLimits, handle observerHandler) error {
	return errObserveNotImplemented
}

// fenceReply is the reply to a fence frame: {"ok":true} for a nil error, and otherwise ok false with the error's
// refusal class as the error text, or "fence" for an error without a class, never the error's own text.
func fenceReply(err error) fenceResponse {
	return fenceResponse{}
}

// launchIdentity is the validated identity of the confined unit: the exact transient service name, ending in
// ".service", and the nonroot account it runs as with that account's UID and GID.
type launchIdentity struct {
	Unit    string
	Account string
	UID     uint32
	GID     uint32
}

// accountLookup resolves an account name to its UID and primary GID.
type accountLookup func(name string) (uid, gid uint32, err error)

// validateLaunchIdentity validates the launch identity before any command starts. The policy limits are ratified
// operational policy: unit is a base name, optionally followed by exactly one ".service"; the base starts with an ASCII
// letter or digit and holds only ASCII letters, digits, '-' and '_'; the base with ".service" is at most 255 bytes.
// Any other unit type, such as ".scope", is refused. account is a portable POSIX user name of at most 32 bytes:
// lowercase letters, digits, '_' and '-', not starting with a digit or '-'. lookup must resolve account to exactly uid
// and gid, and neither may be zero. Every refusal is a launch refusal.
func validateLaunchIdentity(lookup accountLookup, unit, account string, uid, gid uint32) (launchIdentity, error) {
	return launchIdentity{}, errObserveNotImplemented
}

// launchCommand is one command the observer starts: an absolute program, its arguments after the program name, its
// complete environment (never inherited from the observer; empty, not nil, when nothing is passed), and the credential
// it runs with when SetCredential is true.
type launchCommand struct {
	Path          string
	Args          []string
	Env           []string
	SetCredential bool
	UID           uint32
	GID           uint32
}

// launchSpec is the complete input of the confined unit launch. Nothing in it is read from the observer's own
// environment: ServicePath is the PATH the unit's test process gets, given explicitly.
type launchSpec struct {
	Identity    launchIdentity
	StageDir    string
	EvidenceDir string
	ObsDir      string
	UploadDir   string
	Workspace   string
	GoBin       string
	NodeBin     string
	ServicePath string
	Socket      string
}

// buildLaunch returns the systemd-run command for spec: /usr/bin/systemd-run with an empty environment, the exact unit
// and account of spec.Identity, the confinement properties, and an inner command started through "/usr/bin/env -i"
// whose environment is fixed by spec, whose PATH is exactly spec.ServicePath and whose test2json program is the
// absolute spec.GoBin. Every directory and program of spec must be clean and absolute, and ServicePath a nonempty list
// of clean absolute directories; anything else is a launch refusal.
func buildLaunch(spec launchSpec) (launchCommand, error) {
	return launchCommand{}, errObserveNotImplemented
}

// verifyCommand returns the command that runs the verifier: self, the observer's own prebuilt executable, which must
// be clean and absolute, with args, an environment that names only the two inherited descriptors
// (MIGRATION_EVIDENCE_OBSERVATION_FD=3 and MIGRATION_EVIDENCE_ORACLE_FD=4), and the nonzero UID and GID of id.
func verifyCommand(self string, id launchIdentity, args []string) (launchCommand, error) {
	return launchCommand{}, errObserveNotImplemented
}

// launchProcess is a started command.
type launchProcess interface {
	// stdout is the command's standard output.
	stdout() io.Reader
	// wait waits for the command and returns its failure, including a nonzero exit.
	wait() error
	// kill ends the command's own process and closes stdout, so a blocked read and wait return.
	kill() error
}

// launchRunner starts fixed commands for the observer. The observer's runner uses os/exec with exactly the command's
// environment and credential and sends the command's standard error nowhere public.
type launchRunner interface {
	// start starts cmd.
	start(ctx context.Context, cmd launchCommand) (launchProcess, error)
	// output runs cmd to completion and returns its standard output.
	output(ctx context.Context, cmd launchCommand) ([]byte, error)
}

// superviseLaunch starts launch through run, passes its stdout to drain and waits for both. It returns nil only when
// drain returned nil and the client exited zero; then no stop is sent.
//
// On cancellation of ctx, a drain failure or a failed client (a nonzero exit included), it sends exactly one stop of
// exactly id.Unit, and nothing else, with "/usr/bin/systemctl stop", then asks
// "/usr/bin/systemctl show --property=ActiveState --value -- UNIT" again and again until the answer is inactive or
// failed. The stop and every query run under one fresh context with a deadline of cleanup, never under ctx. It kills
// the client when the client outlives the stop, and it returns only after both drain and the client's wait returned.
// Every such outcome, a stop or query that fails, and a teardown it cannot confirm within cleanup, is a unit refusal.
func superviseLaunch(ctx context.Context, run launchRunner, id launchIdentity, launch launchCommand, cleanup time.Duration, drain func(io.Reader) error) error {
	return errObserveNotImplemented
}

// unitControlGroup asks systemd, through run, for the exact unified cgroup path of the launched unit with
// "/usr/bin/systemctl show --property=ControlGroup --value -- UNIT". The answer must be one LF-terminated clean absolute
// path whose final component is exactly id.Unit; anything else, including an empty answer for a unit that is not
// running, is a unit refusal. The path is never derived from the unit name.
func unitControlGroup(ctx context.Context, run launchRunner, id launchIdentity) (string, error) {
	return "", errObserveNotImplemented
}

// streamLimits bounds the test2json stream of the confined unit.
type streamLimits struct {
	// MaxRecord is the largest record in bytes, including its LF.
	MaxRecord int
	// MaxTotal is the number of bytes the stream may hold in total.
	MaxTotal int64
	// MaxRows is the number of rows the projection may hold.
	MaxRows uint64
}

// test2jsonProjection is the filtered projection of one complete test2json stream.
type test2jsonProjection struct {
	// Raw is the hex SHA-256 digest of every byte read.
	Raw string
	// Filtered is the hex SHA-256 digest of Bytes.
	Filtered string
	// Bytes holds one LF-terminated {"action","package","test"} record per run, pass, fail or skip event, in order.
	Bytes []byte
	// Rows is the number of records in Bytes.
	Rows uint64
}

// projectTest2JSON reads r to its true end of file and returns the projection. Every record must be one JSON object
// with a string Action and Package and an optional string Test, ending in LF. An unterminated record, a record over
// limits.MaxRecord, more than limits.MaxTotal bytes or more than limits.MaxRows rows is a stream refusal as soon as the
// offending byte or row is read, without waiting for the record's LF or the end of file; so is a read error. The
// output of an event is never written anywhere.
func projectTest2JSON(r io.Reader, limits streamLimits) (test2jsonProjection, error) {
	return test2jsonProjection{}, errObserveNotImplemented
}
