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

package main

import (
	"bytes"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

const (
	privVerTDigestA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	privVerTDigestB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	privVerTDigestC = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	privVerTDigestD = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	privVerTGenUUID = "ad2a0d4d-e6cb-4e3e-8595-e4f7268c6859"
)

func privVerTRunSchema[T any](t *testing.T, tests map[string]struct {
	raw     string
	want    T
	wantErr bool
}, parse func([]byte) (T, error),
) {
	t.Helper()
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			in := []byte(tt.raw)
			orig := bytes.Clone(in)
			got, err := parse(in)
			if !bytes.Equal(in, orig) {
				t.Errorf("parser modified input slice")
			}
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr = %t", err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("parsed record (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPrivateVerifierSlotSchema(t *testing.T) {
	valid := `{"case":"hosts","branch":"start","slot":"main","purpose":"main","root":{"dev":11,"ino":22},"ports":[41001,41002,41003,41004],"epoch":1,"begin":10,"end":20}` + "\n"
	reordered := `{"end":20,"begin":10,"epoch":1,"ports":[41001,41002,41003,41004],"root":{"ino":22,"dev":11},"purpose":"main","slot":"main","branch":"start","case":"hosts"}` + "\n"
	want := privateSlotRecord{
		Case: "hosts", Branch: "start", Slot: "main", Purpose: "main",
		Root: privateNodeID{Dev: 11, Ino: 22}, Ports: []uint64{41001, 41002, 41003, 41004},
		Epoch: 1, Begin: 10, End: 20,
	}
	tests := map[string]struct {
		raw     string
		want    privateSlotRecord
		wantErr bool
	}{
		"success: compact slot record":                                   {raw: valid, want: want},
		"success: reordered keys accepted":                               {raw: reordered, want: want},
		"error: missing trailing line feed":                              {raw: strings.TrimSuffix(valid, "\n"), wantErr: true},
		"error: unknown purpose rejected":                                {raw: strings.Replace(valid, `"purpose":"main"`, `"purpose":"other"`, 1), wantErr: true},
		"error: span begin equal to end rejected":                        {raw: strings.Replace(valid, `"begin":10,"end":20`, `"begin":20,"end":20`, 1), wantErr: true},
		"error: duplicate port in slot rejected":                         {raw: strings.Replace(valid, `41001,41002`, `41001,41001`, 1), wantErr: true},
		"error: unknown key rejected":                                    {raw: strings.Replace(valid, `"epoch":1`, `"epoch":1,"extra":1`, 1), wantErr: true},
		"error: escaped duplicate key rejected":                          {raw: strings.Replace(valid, `"slot":"main"`, `"`+rehEvPrivTEsc("0073")+`lot":"main","slot":"main"`, 1), wantErr: true},
		"error: oversized slot line rejected prior to full JSON parsing": {raw: `{"slot":"` + strings.Repeat("s", maxRecordBytes+16) + `"}` + "\n", wantErr: true},
	}
	privVerTRunSchema(t, tests, parsePrivateSlotRecord)
}

func TestPrivateVerifierOperationAndHookSchema(t *testing.T) {
	ref := `{"kind":"stream","digest":"` + privVerTDigestA + `","size":0}`
	inv := `{"proc":{"pid":42,"birth":100,"exec":"` + privVerTDigestB + `","generation":null},"entry":"` + privVerTDigestC + `","args":"` + privVerTDigestD + `","env":{"kind":"env","digest":"` + privVerTDigestA + `","size":2},"stdin":{"kind":"stdin","digest":"` + privVerTDigestA + `","size":0},"wait":{"exit":0,"signal":null},"stdout":` + ref + `,"stderr":` + ref + `}`
	opValid := `{"key":{"case":"hosts","branch":"start","seq":1,"slot":"main"},"step":"doctor","ordinal":1,"operation":"doctor","cwd":"/tmp/proj","span":{"begin":10,"end":15},"invocation":` + inv + `,"fixtureResult":null}` + "\n"
	wantInv := &privateInvocation{
		Proc:   privateProc{PID: 42, Birth: 100, Exec: privVerTDigestB, Generation: nil},
		Entry:  privVerTDigestC,
		Args:   privVerTDigestD,
		Env:    privateObjectRef{Kind: "env", Digest: privVerTDigestA, Size: 2},
		Stdin:  privateObjectRef{Kind: "stdin", Digest: privVerTDigestA, Size: 0},
		Wait:   privateWait{Exit: new(uint64(0)), Signal: nil},
		Stdout: privateObjectRef{Kind: "stream", Digest: privVerTDigestA, Size: 0},
		Stderr: privateObjectRef{Kind: "stream", Digest: privVerTDigestA, Size: 0},
	}
	opWant := privateOperationRecord{
		Key:  privateKey{Case: "hosts", Branch: "start", Seq: 1, Slot: "main"},
		Step: "doctor", Ordinal: 1, Operation: "doctor", Cwd: "/tmp/proj",
		Span: privateSpan{Begin: 10, End: 15}, Invocation: wantInv, FixtureResult: nil,
	}
	opTests := map[string]struct {
		raw     string
		want    privateOperationRecord
		wantErr bool
	}{
		"success: valid operation record":                      {raw: opValid, want: opWant},
		"error: wait has both exit and signal non-null":        {raw: strings.Replace(opValid, `"wait":{"exit":0,"signal":null}`, `"wait":{"exit":0,"signal":9}`, 1), wantErr: true},
		"error: wait has both exit and signal null":            {raw: strings.Replace(opValid, `"wait":{"exit":0,"signal":null}`, `"wait":{"exit":null,"signal":null}`, 1), wantErr: true},
		"error: non-positive pid zero rejected":                {raw: strings.Replace(opValid, `"pid":42`, `"pid":0`, 1), wantErr: true},
		"error: uppercase hex digest in exec rejected":         {raw: strings.Replace(opValid, privVerTDigestB, strings.ToUpper(privVerTDigestB), 1), wantErr: true},
		"error: missing invocation key rejected even if null":  {raw: strings.Replace(opValid, `,"fixtureResult":null`, "", 1), wantErr: true},
		"error: control character in cwd rejected":             {raw: strings.Replace(opValid, `"/tmp/proj"`, `"/tmp/proj\u0001"`, 1), wantErr: true},
		"error: trailing extra token after line feed rejected": {raw: opValid + "{}\n", wantErr: true},
	}
	privVerTRunSchema(t, opTests, parsePrivateOperationRecord)

	hookValid := `{"key":{"case":"hosts","branch":"start","seq":2,"slot":"main"},"ordinal":1,"plugin":"go","event":"SessionStart","matcher":null,"trigger":"startup","disabled":false,"dispatched":true,"form":"shell","span":{"begin":20,"end":25},"invocation":` + inv + `}` + "\n"
	hookSuppressed := `{"key":{"case":"hosts","branch":"start","seq":3,"slot":"main"},"ordinal":1,"plugin":"settings","event":"SessionStart","matcher":"startup|resume","trigger":"clear","disabled":false,"dispatched":false,"form":"exec","span":{"begin":30,"end":31},"invocation":null}` + "\n"
	hookTests := map[string]struct {
		raw     string
		want    privateHookRecord
		wantErr bool
	}{
		"success: dispatched hook with invocation": {
			raw: hookValid,
			want: privateHookRecord{
				Key: privateKey{Case: "hosts", Branch: "start", Seq: 2, Slot: "main"}, Ordinal: 1,
				Plugin: "go", Event: "SessionStart", Trigger: new("startup"),
				Dispatched: true, Form: "shell", Span: privateSpan{Begin: 20, End: 25}, Invocation: wantInv,
			},
		},
		"success: suppressed clear hook with null invocation": {
			raw: hookSuppressed,
			want: privateHookRecord{
				Key: privateKey{Case: "hosts", Branch: "start", Seq: 3, Slot: "main"}, Ordinal: 1,
				Plugin: "settings", Event: "SessionStart", Matcher: new("startup|resume"), Trigger: new("clear"),
				Dispatched: false, Form: "exec", Span: privateSpan{Begin: 30, End: 31},
			},
		},
		"error: dispatched hook missing invocation rejected":  {raw: strings.Replace(hookValid, `"invocation":`+inv, `"invocation":null`, 1), wantErr: true},
		"error: suppressed hook carrying invocation rejected": {raw: strings.Replace(hookSuppressed, `"invocation":null`, `"invocation":`+inv, 1), wantErr: true},
		"error: invalid form enum rejected":                   {raw: strings.Replace(hookValid, `"form":"shell"`, `"form":"other"`, 1), wantErr: true},
	}
	privVerTRunSchema(t, hookTests, parsePrivateHookRecord)
}

func TestPrivateVerifierImageEffectAndStateSchema(t *testing.T) {
	imgValid := `{"key":{"case":"hosts","branch":"start","seq":1,"slot":"main"},"phase":"before","role":"stable","index":0,"image":{"kind":"regular","mode":493,"sha256":"` + privVerTDigestA + `","link":null},"entry":{"id":{"dev":1,"ino":2},"mode":33261,"uid":1001,"nlink":1,"mtimeSec":1700000000,"mtimeNS":0,"ctimeSec":1700000000,"ctimeNS":0},"target":{"id":{"dev":1,"ino":2},"mode":33261,"uid":1001,"nlink":1,"mtimeSec":1700000000,"mtimeNS":0,"ctimeSec":1700000000,"ctimeNS":0},"rawLink":null,"content":{"kind":"fixture-file","digest":"` + privVerTDigestA + `","size":12}}` + "\n"
	st := &privateStat{ID: privateNodeID{Dev: 1, Ino: 2}, Mode: 33261, UID: 1001, Nlink: 1, MtimeSec: 1700000000, CtimeSec: 1700000000}
	imgTests := map[string]struct {
		raw     string
		want    privateImageRecord
		wantErr bool
	}{
		"success: regular file image record": {
			raw: imgValid,
			want: privateImageRecord{
				Key:   privateKey{Case: "hosts", Branch: "start", Seq: 1, Slot: "main"},
				Phase: "before", Role: "stable", Index: 0,
				Image: privateImageRef{Kind: "regular", Mode: 493, SHA256: new(privVerTDigestA)},
				Entry: st, Target: st,
				Content: &privateObjectRef{Kind: "fixture-file", Digest: privVerTDigestA, Size: 12},
			},
		},
		"error: nanoseconds >= 1e9 rejected":         {raw: strings.Replace(imgValid, `"mtimeNS":0`, `"mtimeNS":1000000000`, 1), wantErr: true},
		"error: regular image with non-null rawLink": {raw: strings.Replace(imgValid, `"rawLink":null`, `"rawLink":"x"`, 1), wantErr: true},
		"error: unknown phase rejected":              {raw: strings.Replace(imgValid, `"phase":"before"`, `"phase":"during"`, 1), wantErr: true},
	}
	privVerTRunSchema(t, imgTests, parsePrivateImageRecord)

	effValid := `{"key":{"case":"hosts","branch":"start","seq":1,"slot":"main"},"ordinal":1,"at":12,"kind":"sync","target":0,"subject":{"pid":42,"birth":100,"exec":"` + privVerTDigestB + `","generation":null},"object":{"dev":1,"ino":55},"data":{"kind":"manifest","digest":"` + privVerTDigestC + `","size":64}}` + "\n"
	effTests := map[string]struct {
		raw     string
		want    privateEffectRecord
		wantErr bool
	}{
		"success: valid sync effect record": {
			raw: effValid,
			want: privateEffectRecord{
				Key: privateKey{Case: "hosts", Branch: "start", Seq: 1, Slot: "main"}, Ordinal: 1, At: 12,
				Kind: "sync", Target: 0,
				Subject: &privateProc{PID: 42, Birth: 100, Exec: privVerTDigestB},
				Object:  &privateNodeID{Dev: 1, Ino: 55},
				Data:    &privateObjectRef{Kind: "manifest", Digest: privVerTDigestC, Size: 64},
			},
		},
		"error: unknown effect kind rejected": {raw: strings.Replace(effValid, `"kind":"sync"`, `"kind":"unknown"`, 1), wantErr: true},
	}
	privVerTRunSchema(t, effTests, parsePrivateEffectRecord)

	stateValid := `{"key":{"case":"hosts","branch":"start","seq":1,"slot":"main"},"phase":"after","listener":"go","live":[{"pid":50,"birth":200,"exec":"` + privVerTDigestB + `","generation":"` + privVerTGenUUID + `"}],"owner":{"pid":50,"birth":200,"exec":"` + privVerTDigestB + `","generation":"` + privVerTGenUUID + `"},"primary":{"pid":50,"birth":200,"exec":"` + privVerTDigestB + `","generation":"` + privVerTGenUUID + `"},"listenerOwner":{"pid":50,"birth":200,"exec":"` + privVerTDigestB + `","generation":"` + privVerTGenUUID + `"},"health":{"sample":22,"owner":{"pid":50,"birth":200,"exec":"` + privVerTDigestB + `","generation":"` + privVerTGenUUID + `"},"port":41001,"generation":"` + privVerTGenUUID + `","body":{"kind":"health","digest":"` + privVerTDigestD + `","size":30}},"marker":false,"journal":{"root":{"dev":1,"ino":99},"entry":"start/` + privVerTGenUUID + `","manifest":{"kind":"manifest","digest":"` + privVerTDigestC + `","size":64},"events":{"kind":"events","digest":"` + privVerTDigestD + `","size":32},"eventCount":2,"endState":"started","pending":null,"committed":true,"rolledBack":false,"claimFree":false,"ownerPresent":true},"upstreamRequests":0}` + "\n"
	goProc := privateProc{PID: 50, Birth: 200, Exec: privVerTDigestB, Generation: new(privVerTGenUUID)}
	stateTests := map[string]struct {
		raw     string
		want    privateStateRecord
		wantErr bool
	}{
		"success: active go state record": {
			raw: stateValid,
			want: privateStateRecord{
				Key:   privateKey{Case: "hosts", Branch: "start", Seq: 1, Slot: "main"},
				Phase: "after", Listener: "go", Live: []privateProc{goProc},
				Owner: &goProc, Primary: &goProc, ListenerOwner: &goProc,
				Health: &privateHealthRecord{
					Sample: 22, Owner: goProc, Port: 41001, Generation: privVerTGenUUID,
					Body: privateObjectRef{Kind: "health", Digest: privVerTDigestD, Size: 30},
				},
				Marker: false,
				Journal: &privateJournalRecord{
					Root: privateNodeID{Dev: 1, Ino: 99}, Entry: "start/" + privVerTGenUUID,
					Manifest:   privateObjectRef{Kind: "manifest", Digest: privVerTDigestC, Size: 64},
					Events:     privateObjectRef{Kind: "events", Digest: privVerTDigestD, Size: 32},
					EventCount: 2, EndState: "started", Committed: true, OwnerPresent: true,
				},
			},
		},
		"error: non-positive eventCount rejected":   {raw: strings.Replace(stateValid, `"eventCount":2`, `"eventCount":0`, 1), wantErr: true},
		"error: malformed UUID generation rejected": {raw: strings.ReplaceAll(stateValid, privVerTGenUUID, strings.ToUpper(privVerTGenUUID)), wantErr: true},
	}
	privVerTRunSchema(t, stateTests, parsePrivateStateRecord)
}

func TestPrivateVerifierContainmentAndProjectionSchema(t *testing.T) {
	contValid := `{"schema":1,"unit":"mg-rehearsal-12345678901-2.service","uid":1001,"cgroup":{"dev":1,"ino":101},"netns":{"dev":1,"ino":102},"initial":5,"preReturn":90,"interfaces":["lo"],"initialFixture":[],"detached":{"pid":88,"birth":300,"exec":"` + privVerTDigestA + `","generation":null},"detachedAt":15,"detachedCgroup":{"dev":1,"ino":101},"finalFixture":[],"finalPorts":[],"unexpectedSignals":0,"outsideChanges":0,"loss":0,"egressDenied":true}` + "\n"
	contTests := map[string]struct {
		raw     string
		want    privateContainmentRecord
		wantErr bool
	}{
		"success: private containment record": {
			raw: contValid,
			want: privateContainmentRecord{
				Schema: 1, Unit: "mg-rehearsal-12345678901-2.service", UID: 1001,
				Cgroup: privateNodeID{Dev: 1, Ino: 101}, Netns: privateNodeID{Dev: 1, Ino: 102},
				Initial: 5, PreReturn: 90, Interfaces: []string{"lo"},
				InitialFixture: []privateProc{},
				Detached:       privateProc{PID: 88, Birth: 300, Exec: privVerTDigestA},
				DetachedAt:     15, DetachedCgroup: privateNodeID{Dev: 1, Ino: 101},
				FinalFixture: []privateProc{}, FinalPorts: []uint64{}, EgressDenied: true,
			},
		},
		"error: schema version != 1 rejected": {raw: strings.Replace(contValid, `"schema":1`, `"schema":2`, 1), wantErr: true},
		"error: uid zero rejected":            {raw: strings.Replace(contValid, `"uid":1001`, `"uid":0`, 1), wantErr: true},
	}
	privVerTRunSchema(t, contTests, parsePrivateContainmentRecord)

	projValid := `{"schema":1,"test":{"pid":12,"birth":50,"exec":"` + privVerTDigestB + `","generation":null},"span":{"begin":1,"end":100},"source":"` + privVerTDigestC + `","filtered":"` + privVerTDigestD + `","rows":27,"loss":0}` + "\n"
	projTests := map[string]struct {
		raw     string
		want    privateProjectionRecord
		wantErr bool
	}{
		"success: 27-row lossless projection record": {
			raw: projValid,
			want: privateProjectionRecord{
				Schema: 1, Test: privateProc{PID: 12, Birth: 50, Exec: privVerTDigestB},
				Span: privateSpan{Begin: 1, End: 100}, Source: privVerTDigestC, Filtered: privVerTDigestD, Rows: 27, Loss: 0,
			},
		},
		"error: non-canonical schema rejected": {raw: strings.Replace(projValid, `"schema":1`, `"schema":0`, 1), wantErr: true},
		"error: missing filtered field":        {raw: strings.Replace(projValid, `,"filtered":"`+privVerTDigestD+`"`, "", 1), wantErr: true},
	}
	privVerTRunSchema(t, projTests, parsePrivateProjectionRecord)
}
