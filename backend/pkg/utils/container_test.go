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

package utils

import "testing"

func TestHashRuntimeContainerIDNormalizesRuntimeScheme(t *testing.T) {
	plain := HashRuntimeContainerID("container-id")
	if plain == "" || len(plain) != 64 {
		t.Fatalf("plain hash = %q, want a SHA-256 hex string", plain)
	}
	if got := HashRuntimeContainerID(" containerd://container-id "); got != plain {
		t.Fatalf("scheme-prefixed hash = %q, want %q", got, plain)
	}
	if got := HashRuntimeContainerID("  "); got != "" {
		t.Fatalf("empty hash = %q, want empty", got)
	}
}
