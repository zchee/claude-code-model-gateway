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

package wiring

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"unicode/utf8"

	"github.com/zchee/claude-code-model-gateway/internal/jsonx"
)

// RewriteReadinessHooks rewrites only owned readiness-hook entries in data to exec form.
func RewriteReadinessHooks(gatewayHome string, data []byte) ([]byte, error) {
	doc, err := parseDocument(data)
	if err != nil {
		return nil, err
	}
	if doc.root.Kind != '{' {
		return nil, errors.New("settings must be a JSON object")
	}
	forms, err := hookFormsForHome(gatewayHome)
	if err != nil {
		return nil, err
	}
	if !forms.hasAnyOwned(doc.root) {
		return bytes.Clone(data), nil
	}
	edits, err := forms.sync(doc.root, true)
	if err != nil {
		return nil, err
	}
	if len(edits) == 0 {
		return bytes.Clone(data), nil
	}
	if err := doc.edit(edits...); err != nil {
		return nil, err
	}
	return doc.data, nil
}

// RestoreReadinessHooks restores the hooks subtree from before when cur's hooks match after.
func RestoreReadinessHooks(gatewayHome string, cur, before, after []byte) ([]byte, bool, error) {
	_ = gatewayHome
	if bytes.Equal(cur, after) {
		return bytes.Clone(before), true, nil
	}
	curDoc, err := parseDocument(cur)
	if err != nil {
		return nil, false, err
	}
	beforeDoc, err := parseDocument(before)
	if err != nil {
		return nil, false, err
	}
	afterDoc, err := parseDocument(after)
	if err != nil {
		return nil, false, err
	}
	if curDoc.root.Kind != '{' || beforeDoc.root.Kind != '{' || afterDoc.root.Kind != '{' {
		return nil, false, errors.New("settings must be a JSON object")
	}
	curHooks, curHasHooks := member(curDoc.root, "hooks")
	afterHooks, afterHasHooks := member(afterDoc.root, "hooks")
	if curHasHooks != afterHasHooks || (curHasHooks && !sameValue(curHooks, afterHooks)) {
		return nil, false, nil
	}
	beforeHooks, beforeHasHooks := member(beforeDoc.root, "hooks")
	var edits []jsonx.Edit
	if beforeHasHooks {
		edit, err := set(beforeHooks, "hooks")
		if err != nil {
			return nil, false, err
		}
		edits = append(edits, edit)
	} else if curHasHooks {
		edits = append(edits, remove("hooks"))
	}
	if err := curDoc.edit(edits...); err != nil {
		return nil, false, err
	}
	return curDoc.data, true, nil
}

func hookFormsForHome(gatewayHome string) (hookForms, error) {
	if gatewayHome == "" {
		return hookForms{}, errors.New("gateway home is empty")
	}
	if !utf8.ValidString(gatewayHome) {
		return hookForms{}, fmt.Errorf("gateway home %q is not valid UTF-8", gatewayHome)
	}
	forms := hookForms{
		bin:    filepath.Join(gatewayHome, "bin", "model-gateway"),
		legacy: `node "` + filepath.Join(gatewayHome, "model-gateway.js") + `" ` + readinessArg,
	}
	if !filepath.IsAbs(forms.bin) {
		forms.noEmit = fmt.Errorf("gateway home %q is not absolute; the readiness hook must name the absolute gateway binary", gatewayHome)
	}
	return forms, nil
}
