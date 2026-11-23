// Copyright 2026 The Crater Project Team, RAIDS-Lab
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

package snapshotauth

import (
	"strings"
	"testing"
)

func TestAuthenticate(t *testing.T) {
	token := strings.Repeat("a", minimumTokenLength)
	tests := []struct {
		name     string
		header   string
		expected string
		want     bool
	}{
		{name: "valid", header: "Bearer " + token, expected: token, want: true},
		{name: "case-insensitive scheme", header: "bearer " + token, expected: token, want: true},
		{name: "surrounding spaces", header: "  Bearer   " + token + "  ", expected: token, want: true},
		{name: "missing", expected: token, want: false},
		{name: "wrong token", header: "Bearer " + strings.Repeat("b", minimumTokenLength), expected: token, want: false},
		{name: "wrong length", header: "Bearer short", expected: token, want: false},
		{name: "weak configured token is disabled", header: "Bearer short", expected: "short", want: false},
		{name: "wrong scheme", header: "Basic " + token, expected: token, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Authenticate(tt.header, tt.expected); got != tt.want {
				t.Fatalf("Authenticate() = %t, want %t", got, tt.want)
			}
		})
	}
}
