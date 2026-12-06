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

//go:build !linux && !darwin

package main

import (
	"errors"
	"os"
)

func loadPrivateObservation(observationSource, string) (privateObservation, error) {
	return privateObservation{}, errors.ErrUnsupported
}

func readCandidatesForVerify(string, string, candidateReadBounds) (*os.File, *evidence, string, error) {
	return nil, nil, "", errors.ErrUnsupported
}

func syncDirectory(*os.File, privateStatusOps) error {
	return errors.ErrUnsupported
}

// defaultCandidateReadBounds returns no bounds and no read: nothing is verified on these platforms.
func defaultCandidateReadBounds() candidateReadBounds {
	return candidateReadBounds{}
}
