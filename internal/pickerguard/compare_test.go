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

package pickerguard

import (
	"fmt"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/zchee/claude-code-model-gateway/internal/policy"
	"github.com/zchee/claude-code-model-gateway/internal/proxymodels"
	"github.com/zchee/claude-code-model-gateway/internal/worker/route"
)

// pickTNoRoutes is a route snapshot with no listed proxy routes. Codex (claude-gpt-*, claude-codex-*) and
// Grok (claude-grok-*) picker IDs are still gateway IDs under it; a Kimi ID is not.
func pickTNoRoutes() route.Snapshot { return route.NewSnapshot(policy.Resolver{}, "", nil, nil) }

// pickTKimiRoutes is a route snapshot whose listing adds the dynamic Kimi route kimi-k3, so that the picker ID
// claude-kimi-k3 becomes a gateway ID only under this snapshot.
func pickTKimiRoutes() route.Snapshot {
	table := proxymodels.NewTable([]proxymodels.Route{{ID: "kimi-k3", Provider: "kimi"}})
	return route.NewSnapshot(policy.NewResolver(policy.ResolverInputs{Routes: table}), "", nil, nil)
}

// pickTResultOptions treats nil and empty slices of an in-memory Result as equal. Only the recorded file fixes
// that verified empty lists are written as [].
var pickTResultOptions = gocmp.Options{cmpopts.EquateEmpty()}

// pickTCompare runs Compare and turns a panic into a failure of the calling row only.
func pickTCompare(t *testing.T, native, gateway []Row, routes route.Snapshot) (got Result, ok bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Compare panicked: %v", r)
			ok = false
		}
	}()
	return Compare(native, gateway, routes), true
}

// pickTLines runs Lines and turns a panic into a failure of the calling row only.
func pickTLines(t *testing.T, result Result, failuresOnly bool) (got []string, ok bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Lines panicked: %v", r)
			ok = false
		}
	}()
	return Lines(result, failuresOnly), true
}

// TestComparePickerRows decides how the two verified listings are compared: which native row gives a family's
// expected model, which gateway row gives the actual one, how a one-million-token suffix and the "(previous)"
// label are read, which rows are counted as served by the gateway, and the order and encoding of failures.
func TestComparePickerRows(t *testing.T) {
	tests := map[string]struct {
		native  []Row
		gateway []Row
		routes  route.Snapshot
		want    Result
	}{
		// Catches an implementation that reports a failure when every family agrees, or that counts rows by
		// something other than route membership of their value.
		"success: every family matches and Codex and Grok rows are counted": {
			native: []Row{
				{Value: "default", DisplayName: "Default (recommended)", ResolvedModel: new("claude-opus-5-5")},
				{Value: "fable", DisplayName: "Fable", ResolvedModel: new("claude-fable-5")},
				{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")},
				{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: new("claude-sonnet-5")},
			},
			gateway: []Row{
				{Value: "claude-fable-5", DisplayName: "Fable 5", ResolvedModel: new("claude-fable-5")},
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-sonnet-5", DisplayName: "Sonnet 5", ResolvedModel: new("claude-sonnet-5")},
				{Value: "claude-gpt-6-sol", DisplayName: "GPT-6 Sol (Codex)", ResolvedModel: new("claude-gpt-6-sol")},
				{Value: "claude-grok-4.7", DisplayName: "Grok 4.7 (Grok)", ResolvedModel: new("claude-grok-4.7")},
			},
			routes: pickTNoRoutes(),
			want:   Result{GatewayRows: 2},
		},
		// Catches alias matching applied to the gateway listing: the gateway row whose value is the alias "opus"
		// must be ignored, and the first row named Opus decides.
		"error: the gateway listing is matched by name only, never by an exact alias value": {
			native: []Row{{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")}},
			gateway: []Row{
				{Value: "opus", DisplayName: "Custom endpoint", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1", ResolvedModel: new("claude-opus-4-1")},
			},
			routes: pickTNoRoutes(),
			want:   Result{Failures: []Failure{{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-opus-4-1")}}},
		},
		// Catches name matching preferred over the exact alias on the native side: the earlier "Opus 4.1" row
		// would give an expected model the gateway does not run.
		"success: the native listing prefers the exact alias value over an earlier name match": {
			native: []Row{
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1", ResolvedModel: new("claude-opus-4-1")},
				{Value: "opus", DisplayName: "Default model", ResolvedModel: new("claude-opus-5-5")},
			},
			gateway: []Row{{Value: "claude-opus-5-5", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")}},
			routes:  pickTNoRoutes(),
			want:    Result{},
		},
		// Catches a native name fallback that accepts a "(previous)" row: the first Opus row is the older
		// server row and must be passed over for the second.
		"success: without an alias the native listing takes the first non-previous row of the family name": {
			native: []Row{
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1 (previous)", ResolvedModel: new("claude-opus-4-1")},
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
			},
			gateway: []Row{{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")}},
			routes:  pickTNoRoutes(),
			want:    Result{},
		},
		// Catches a gateway selection that accepts a "(previous)" row: that row runs the expected model, but
		// the row Claude Code actually shows for Opus runs another one.
		"error: the gateway listing passes over a previous row and reports the row that follows": {
			native: []Row{{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")}},
			gateway: []Row{
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1 (previous)", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-opus-4-5", DisplayName: "Opus 4.5", ResolvedModel: new("claude-opus-4-5")},
			},
			routes: pickTNoRoutes(),
			want: Result{
				Failures: []Failure{{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-opus-4-5")}},
				Previous: []string{"claude-opus-4-1"},
			},
		},
		// Catches a comparison that keeps the suffix, or that strips it case-sensitively: both sides name the
		// same models once one terminal [1m] or [1M] is removed.
		"success: one terminal one-million-token suffix is ignored in either case": {
			native: []Row{
				{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5[1m]")},
				{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: new("claude-sonnet-5")},
			},
			gateway: []Row{
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-sonnet-5[1m]", DisplayName: "Sonnet 5", ResolvedModel: new("claude-sonnet-5[1M]")},
			},
			routes: pickTNoRoutes(),
			want:   Result{},
		},
		// Catches stripping every repetition of the suffix, and reporting the expected or actual model with its
		// suffix: exactly one terminal [1m] is removed from each side before both are compared and reported.
		"error: only one terminal suffix is removed and the reported models carry none": {
			native: []Row{
				{Value: "fable", DisplayName: "Fable", ResolvedModel: new("claude-fable-5[1m][1m]")},
				{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5[1m]")},
			},
			gateway: []Row{
				{Value: "claude-fable-5", DisplayName: "Fable 5", ResolvedModel: new("claude-fable-5[1m]")},
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1", ResolvedModel: new("claude-opus-4-1[1M]")},
			},
			routes: pickTNoRoutes(),
			want: Result{Failures: []Failure{
				{Family: "fable", Expected: "claude-fable-5[1m]", Actual: new("claude-fable-5")},
				{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-opus-4-1")},
			}},
		},
		// Catches a family without a native expectation being reported, or a missing gateway row encoded as an
		// empty string rather than an absent actual model.
		"error: a family missing natively is skipped and a family missing behind the gateway has no actual model": {
			native: []Row{
				{Value: "fable", DisplayName: "Fable", ResolvedModel: new("claude-fable-5")},
				{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: nil},
			},
			gateway: []Row{{Value: "claude-gpt-6-sol", DisplayName: "GPT-6 Sol (Codex)", ResolvedModel: new("claude-gpt-6-sol")}},
			routes:  pickTNoRoutes(),
			want: Result{
				Failures:    []Failure{{Family: "fable", Expected: "claude-fable-5", Actual: nil}},
				GatewayRows: 1,
			},
		},
		// Catches a gateway row without a resolved model reported as an empty string.
		"error: a gateway row without a resolved model has no actual model": {
			native:  []Row{{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: new("claude-sonnet-5")}},
			gateway: []Row{{Value: "claude-sonnet-5", DisplayName: "Sonnet 5", ResolvedModel: nil}},
			routes:  pickTNoRoutes(),
			want:    Result{Failures: []Failure{{Family: "sonnet", Expected: "claude-sonnet-5", Actual: nil}}},
		},
		// Catches a comparison of values instead of resolved models: the Opus row's value agrees with the native
		// model while it runs a Codex model, and the Sonnet row's value disagrees while it runs the native model.
		"error: the selected rows are compared by resolved model, never by value": {
			native: []Row{
				{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")},
				{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: new("claude-sonnet-5")},
			},
			gateway: []Row{
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-gpt-6-sol")},
				{Value: "claude-gpt-6-sol", DisplayName: "Sonnet 5", ResolvedModel: new("claude-sonnet-5")},
			},
			routes: pickTNoRoutes(),
			want: Result{
				Failures:    []Failure{{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-gpt-6-sol")}},
				GatewayRows: 1,
			},
		},
		// Catches a first word taken with a whitespace splitter (strings.Fields or a trim): a tab after the
		// family name or a leading space leaves no row named Opus or Sonnet behind the gateway. Upper case
		// still matches because the display name is lowercased first.
		"error: the first word ends only at an ASCII space, so a tab or a leading space never matches": {
			native: []Row{
				{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")},
				{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: new("claude-sonnet-5")},
				{Value: "fable", DisplayName: "Fable", ResolvedModel: new("claude-fable-5")},
			},
			gateway: []Row{
				{Value: "claude-opus-5-5", DisplayName: "Opus\t5.5", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-sonnet-5", DisplayName: " Sonnet 5", ResolvedModel: new("claude-sonnet-5")},
				{Value: "claude-fable-5", DisplayName: "FABLE 5", ResolvedModel: new("claude-fable-5")},
			},
			routes: pickTNoRoutes(),
			want: Result{Failures: []Failure{
				{Family: "opus", Expected: "claude-opus-5-5", Actual: nil},
				{Family: "sonnet", Expected: "claude-sonnet-5", Actual: nil},
			}},
		},
		// Catches the same whitespace splitter on the native side: without an alias, a native row whose name
		// starts with a space or holds a tab gives no expectation, so the family is skipped.
		"success: a native name with a leading space or a tab gives no expectation": {
			native: []Row{
				{Value: "default", DisplayName: " Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-sonnet-5", DisplayName: "Sonnet\t5", ResolvedModel: new("claude-sonnet-5")},
			},
			gateway: []Row{{Value: "claude-opus-4-1", DisplayName: "Opus 4.1", ResolvedModel: new("claude-opus-4-1")}},
			routes:  pickTNoRoutes(),
			want:    Result{},
		},
		// Catches a label match that is not terminal or not case-sensitive, and a previous list that holds
		// display names, resolved models, native rows or a sorted order instead of gateway values in input order.
		"success: previous rows are labeled by a terminal case-sensitive (previous) and listed by value in order": {
			native: []Row{
				{Value: "claude-haiku-4-5", DisplayName: "Haiku 4.5 (previous)", ResolvedModel: new("claude-haiku-4-5")},
				{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")},
			},
			gateway: []Row{
				{Value: "claude-sonnet-4-5", DisplayName: "Sonnet 4.5 (previous)", ResolvedModel: new("claude-sonnet-4-5-20250929")},
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5 (Previous)", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1 (previous)", ResolvedModel: new("claude-opus-4-1")},
				{Value: "claude-fable-4", DisplayName: "Fable (previous) 4", ResolvedModel: new("claude-fable-4")},
				{Value: "claude-haiku-4", DisplayName: "Haiku 4 (previous)", ResolvedModel: new("claude-haiku-4")},
			},
			routes: pickTNoRoutes(),
			want:   Result{Previous: []string{"claude-sonnet-4-5", "claude-opus-4-1", "claude-haiku-4"}},
		},
		// Catches a count taken from a fixed table instead of the caller's snapshot: claude-kimi-k3 is a gateway
		// row only because this snapshot lists kimi-k3.
		"success: a route listed only in the caller's snapshot is counted": {
			gateway: []Row{
				{Value: "claude-kimi-k3", DisplayName: "kimi-k3 (Kimi)", ResolvedModel: new("claude-kimi-k3")},
				{Value: "claude-gpt-6-sol", DisplayName: "GPT-6 Sol (Codex)", ResolvedModel: new("claude-gpt-6-sol")},
				{Value: "claude-codex-auto", DisplayName: "Codex auto", ResolvedModel: new("claude-codex-auto")},
				{Value: "claude-grok-4.7", DisplayName: "Grok 4.7 (Grok)", ResolvedModel: new("claude-grok-4.7")},
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
			},
			routes: pickTKimiRoutes(),
			want:   Result{GatewayRows: 4},
		},
		// The same rows under a snapshot that does not list kimi-k3: the Kimi row is not counted.
		"success: the same route is not counted when the caller's snapshot does not list it": {
			gateway: []Row{
				{Value: "claude-kimi-k3", DisplayName: "kimi-k3 (Kimi)", ResolvedModel: new("claude-kimi-k3")},
				{Value: "claude-gpt-6-sol", DisplayName: "GPT-6 Sol (Codex)", ResolvedModel: new("claude-gpt-6-sol")},
				{Value: "claude-codex-auto", DisplayName: "Codex auto", ResolvedModel: new("claude-codex-auto")},
				{Value: "claude-grok-4.7", DisplayName: "Grok 4.7 (Grok)", ResolvedModel: new("claude-grok-4.7")},
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
			},
			routes: pickTNoRoutes(),
			want:   Result{GatewayRows: 3},
		},
		// Catches counting every row the model policy resolves: native Claude models resolve to the Anthropic
		// transport and are not served by the gateway, so a listing of only native rows counts zero.
		"success: native Claude rows count zero even though the policy resolves them": {
			native: []Row{{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")}},
			gateway: []Row{
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-sonnet-5", DisplayName: "Sonnet 5", ResolvedModel: new("claude-sonnet-5")},
				{Value: "claude-haiku-4-5", DisplayName: "Haiku 4.5", ResolvedModel: new("claude-haiku-4-5")},
			},
			routes: pickTKimiRoutes(),
			want:   Result{},
		},
		// Catches a count by resolved model instead of value: the first row runs a Codex model under a native
		// value and is not counted; the Codex and Grok values are counted although they run native models. By
		// resolved model the count would be one.
		"success: rows are counted by value, never by resolved model": {
			gateway: []Row{
				{Value: "claude-opus-5-5", DisplayName: "Custom", ResolvedModel: new("claude-gpt-6-sol")},
				{Value: "claude-gpt-6-sol", DisplayName: "Custom", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-grok-4.7", DisplayName: "Custom", ResolvedModel: new("claude-sonnet-5")},
			},
			routes: pickTNoRoutes(),
			want:   Result{GatewayRows: 2},
		},
		// Catches failures reported in native listing order or another order: the families are always visited
		// as fable, opus, sonnet.
		"error: failures are reported in the order fable, opus, sonnet": {
			native: []Row{
				{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: new("claude-sonnet-5")},
				{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")},
				{Value: "fable", DisplayName: "Fable", ResolvedModel: new("claude-fable-5")},
			},
			gateway: []Row{
				{Value: "claude-sonnet-4-5", DisplayName: "Sonnet 4.5", ResolvedModel: new("claude-sonnet-4-5")},
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1", ResolvedModel: new("claude-opus-4-1")},
				{Value: "claude-fable-4", DisplayName: "Fable 4", ResolvedModel: new("claude-fable-4")},
			},
			routes: pickTNoRoutes(),
			want: Result{Failures: []Failure{
				{Family: "fable", Expected: "claude-fable-5", Actual: new("claude-fable-4")},
				{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-opus-4-1")},
				{Family: "sonnet", Expected: "claude-sonnet-5", Actual: new("claude-sonnet-4-5")},
			}},
		},
		// Catches the last of several eligible rows taken instead of the first, on either side: natively the
		// first current Opus row runs claude-opus-5-5 and the last claude-opus-4-5; behind the gateway the first
		// runs claude-opus-5-5 and the last claude-opus-4-1.
		"success: of two current rows named for a family the first decides on each side": {
			native: []Row{
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-opus-4-5", DisplayName: "Opus 4.5", ResolvedModel: new("claude-opus-4-5")},
			},
			gateway: []Row{
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1", ResolvedModel: new("claude-opus-4-1")},
			},
			routes: pickTNoRoutes(),
			want:   Result{},
		},
		// Catches a count that deduplicates values or leaves out previous rows, and a previous list that
		// deduplicates: every row is counted and listed as often as it appears.
		"success: repeated values are counted and listed once per row, a previous gateway row included": {
			gateway: []Row{
				{Value: "claude-gpt-6-sol", DisplayName: "GPT-6 Sol (Codex)", ResolvedModel: new("claude-gpt-6-sol")},
				{Value: "claude-gpt-6-sol", DisplayName: "GPT-6 Sol (Codex)", ResolvedModel: new("claude-gpt-6-sol")},
				{Value: "claude-grok-4.7", DisplayName: "Grok 4.7 (previous)", ResolvedModel: new("claude-grok-4.7")},
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1 (previous)", ResolvedModel: new("claude-opus-4-1")},
				{Value: "claude-opus-4-1", DisplayName: "Opus 4.1 (previous)", ResolvedModel: new("claude-opus-4-1")},
			},
			routes: pickTNoRoutes(),
			want: Result{
				Previous:    []string{"claude-grok-4.7", "claude-opus-4-1", "claude-opus-4-1"},
				GatewayRows: 3,
			},
		},
		// Catches a present but empty resolved model behind the gateway reported as missing: the source keeps
		// it as an empty actual model, which differs from the expected one.
		"error: an empty resolved model behind the gateway is an empty actual model, not a missing one": {
			native:  []Row{{Value: "opus", DisplayName: "Opus", ResolvedModel: new("claude-opus-5-5")}},
			gateway: []Row{{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("[1m]")}},
			routes:  pickTNoRoutes(),
			want:    Result{Failures: []Failure{{Family: "opus", Expected: "claude-opus-5-5", Actual: new("")}}},
		},
		// Catches an expectation that is empty once the suffix is removed reported as a failure: the source
		// skips the family.
		"success: a native model that is empty after the suffix is removed gives no expectation": {
			native:  []Row{{Value: "sonnet", DisplayName: "Sonnet", ResolvedModel: new("[1M]")}},
			gateway: []Row{{Value: "claude-gpt-6-sol", DisplayName: "GPT-6 Sol (Codex)", ResolvedModel: new("claude-gpt-6-sol")}},
			routes:  pickTNoRoutes(),
			want:    Result{GatewayRows: 1},
		},
		// Catches the previous label applied to the native alias match: the exact alias is preferred even when
		// its row is labeled previous, so the expected Opus model is claude-opus-4-1.
		"success: the native exact alias is preferred even on a previous row": {
			native: []Row{
				{Value: "opus", DisplayName: "Opus 4.1 (previous)", ResolvedModel: new("claude-opus-4-1")},
				{Value: "claude-opus-5-5", DisplayName: "Opus 5.5", ResolvedModel: new("claude-opus-5-5")},
			},
			gateway: []Row{{Value: "claude-opus-4-1", DisplayName: "Opus 4.1", ResolvedModel: new("claude-opus-4-1")}},
			routes:  pickTNoRoutes(),
			want:    Result{},
		},
		// Catches an unverified result for empty listings: two verified empty listings are a verified result
		// with nothing to report.
		"success: two verified empty listings give a verified result without failures": {
			native:  []Row{},
			gateway: []Row{},
			routes:  pickTNoRoutes(),
			want:    Result{},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, ok := pickTCompare(t, tt.native, tt.gateway, tt.routes)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.want, got, pickTResultOptions); diff != "" {
				t.Errorf("Compare (-want +got):\n%s\nnative: %s\ngateway: %s", diff, pickTRowsString(tt.native), pickTRowsString(tt.gateway))
			}
		})
	}
}

// pickTRowsString renders rows with quoted fields, so that tabs and spaces are visible in a failure.
func pickTRowsString(rows []Row) string {
	s := "["
	for i, row := range rows {
		if i > 0 {
			s += ", "
		}
		resolved := "nil"
		if row.ResolvedModel != nil {
			resolved = fmt.Sprintf("%q", *row.ResolvedModel)
		}
		s += fmt.Sprintf("{%q %q %s}", row.Value, row.DisplayName, resolved)
	}
	return s + "]"
}

// TestPickerLines decides the report lines for a result: the failure-only form ensure prints and the full form
// doctor prints, compared as complete slices of lines without line endings.
func TestPickerLines(t *testing.T) {
	const unverified = "claude did not list its /model rows within 8000ms"
	mismatches := Result{Failures: []Failure{
		{Family: "fable", Expected: "claude-fable-5", Actual: nil},
		{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-opus-4-1")},
		{Family: "sonnet", Expected: "claude-sonnet-5", Actual: new("claude-gpt-6-sol")},
	}}
	mismatchLines := []string{
		`model-gateway: /model "Fable" row runs nothing (no row) behind the gateway, but Claude Code's own fable is claude-fable-5`,
		`model-gateway: /model "Opus" row runs claude-opus-4-1 behind the gateway, but Claude Code's own opus is claude-opus-5-5`,
		`model-gateway: /model "Sonnet" row runs claude-gpt-6-sol behind the gateway, but Claude Code's own sonnet is claude-sonnet-5`,
		`model-gateway: /model shows no Codex or Grok rows behind the gateway`,
	}
	tests := map[string]struct {
		result       Result
		failuresOnly bool
		want         []string
	}{
		// Catches an unverified result that also gets the zero-row notice (its row count is zero), or that is
		// reported without the fixed prefix.
		"error: an unverified result is its one line alone in the failure-only form": {
			result:       Result{Unverified: unverified},
			failuresOnly: true,
			want:         []string{"model-gateway: /model check UNVERIFIED: claude did not list its /model rows within 8000ms"},
		},
		// Catches a full report that treats an unverified result as a success.
		"error: an unverified result is its one line alone in the full form": {
			result:       Result{Unverified: unverified},
			failuresOnly: false,
			want:         []string{"model-gateway: /model check UNVERIFIED: claude did not list its /model rows within 8000ms"},
		},
		// Catches reordered or reworded family lines, a missing actual printed as an empty string, a lower-case
		// family label, and a zero-row notice that is missing or not last.
		"error: family mismatches in order, then the zero-row notice, in the failure-only form": {
			result:       mismatches,
			failuresOnly: true,
			want:         mismatchLines,
		},
		// Catches a full report that prints the success line, or drops failures, when there are failures.
		"error: family mismatches in order, then the zero-row notice, in the full form": {
			result:       mismatches,
			failuresOnly: false,
			want:         mismatchLines,
		},
		// Catches a zero-row notice printed when the gateway serves rows.
		"error: no zero-row notice when the gateway serves rows": {
			result: Result{
				Failures:    []Failure{{Family: "opus", Expected: "claude-opus-5-5", Actual: new("claude-opus-4-1")}},
				GatewayRows: 3,
			},
			failuresOnly: true,
			want:         []string{`model-gateway: /model "Opus" row runs claude-opus-4-1 behind the gateway, but Claude Code's own opus is claude-opus-5-5`},
		},
		// Catches a full report that prints the success line when only the zero-row notice applies.
		"error: the zero-row notice alone is a failure in the full form": {
			result:       Result{},
			failuresOnly: false,
			want:         []string{"model-gateway: /model shows no Codex or Grok rows behind the gateway"},
		},
		// Catches a present but empty actual model printed as an empty string instead of the no-row wording.
		"error: an empty actual model is printed as no row": {
			result: Result{
				Failures:    []Failure{{Family: "opus", Expected: "claude-opus-5-5", Actual: new("")}},
				GatewayRows: 1,
			},
			failuresOnly: true,
			want:         []string{`model-gateway: /model "Opus" row runs nothing (no row) behind the gateway, but Claude Code's own opus is claude-opus-5-5`},
		},
		// Catches previous rows reported alongside a failure: with any failure the full form is the failure
		// lines alone, without the ok line or its upstream note.
		"error: previous rows add nothing to a failure in the full form": {
			result: Result{
				Failures:    []Failure{{Family: "sonnet", Expected: "claude-sonnet-5", Actual: new("claude-sonnet-4-5")}},
				Previous:    []string{"claude-sonnet-4-5"},
				GatewayRows: 2,
			},
			failuresOnly: false,
			want:         []string{`model-gateway: /model "Sonnet" row runs claude-sonnet-4-5 behind the gateway, but Claude Code's own sonnet is claude-sonnet-5`},
		},
		// Catches a failure-only form that prints the success line, or anything at all, for a verified success.
		"success: a verified success prints nothing in the failure-only form": {
			result:       Result{Previous: []string{"claude-opus-4-1"}, GatewayRows: 2},
			failuresOnly: true,
			want:         nil,
		},
		// Catches a success line with a different wording or count, or an upstream note without previous rows.
		"success: a verified success without previous rows is the ok line alone in the full form": {
			result:       Result{GatewayRows: 2},
			failuresOnly: false,
			want:         []string{"model-gateway: /model check ok: Fable, Opus and Sonnet rows match Claude Code's own models; 2 Codex/Grok rows"},
		},
		// Catches previous IDs joined other than by comma and space, reordered, or reported on a line of their own.
		"success: a verified success names two previous rows joined by comma and space in the full form": {
			result:       Result{Previous: []string{"claude-sonnet-4-5", "claude-opus-4-1"}, GatewayRows: 3},
			failuresOnly: false,
			want: []string{
				`model-gateway: /model check ok: Fable, Opus and Sonnet rows match Claude Code's own models; 3 Codex/Grok rows; upstream: Claude Code still lists Anthropic's older server row(s) claude-sonnet-4-5, claude-opus-4-1, shown as "(previous)"`,
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, ok := pickTLines(t, tt.result, tt.failuresOnly)
			if !ok {
				return
			}
			if diff := gocmp.Diff(tt.want, got, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("Lines(failuresOnly=%t) (-want +got):\n%s", tt.failuresOnly, diff)
			}
		})
	}
}
