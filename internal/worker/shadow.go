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

package worker

const (
	shadowCheckingMessage = "Checking the proxy /v1/models endpoint."
	shadowReadyMessage    = "Proxy /v1/models is answering; authentication was not checked."
	shadowDownMessage     = "Proxy /v1/models is unavailable; shadow mode does not start a proxy."
)

type shadowCodexReadiness struct {
	Ready   bool              `json:"ready"`
	State   string            `json:"state"`
	Message string            `json:"message"`
	Checks  shadowCodexChecks `json:"checks"`
}

type shadowCodexChecks struct {
	ProxyModels *bool  `json:"proxyModels"`
	CodexAuth   string `json:"codexAuth"`
}

type shadowErrorResponse struct {
	Error shadowErrorBody `json:"error"`
}

type shadowErrorBody struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

func shadowReadinessOf(state string) shadowCodexReadiness {
	switch state {
	case "checking":
		return shadowCodexReadiness{
			Ready:   false,
			State:   "checking",
			Message: shadowCheckingMessage,
			Checks:  shadowCodexChecks{ProxyModels: nil, CodexAuth: "unknown"},
		}
	case "ready":
		return shadowCodexReadiness{
			Ready:   true,
			State:   "ready",
			Message: shadowReadyMessage,
			Checks:  shadowCodexChecks{ProxyModels: new(true), CodexAuth: "unknown"},
		}
	default:
		// Any unrecognized or empty state fails closed as proxy-down.
		return shadowCodexReadiness{
			Ready:   false,
			State:   "proxy-down",
			Message: shadowDownMessage,
			Checks:  shadowCodexChecks{ProxyModels: new(false), CodexAuth: "unknown"},
		}
	}
}

// WithShadowReadiness installs the single passive-state source for health and proxy admission.
func WithShadowReadiness(opts Options, latest func() string) Options {
	if latest == nil {
		latest = func() string { return "proxy-down" }
	}
	opts.CodexReadiness = nil
	opts.shadowReadiness = latest
	return opts
}
