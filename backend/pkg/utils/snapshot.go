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

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// CanonicalSnapshotEventKey returns the stable idempotency key shared by snapshotd and Backend.
// The container ID uniquely identifies one container instance on containerd, so omitting ExitedAt
// keeps real-time nanosecond events and second-precision Kubernetes scan candidates identical.
func CanonicalSnapshotEventKey(
	namespace, podUID, containerName, containerIDHash string,
) string {
	parts := []string{
		strings.TrimSpace(namespace),
		strings.TrimSpace(podUID),
		strings.TrimSpace(containerName),
		strings.ToLower(strings.TrimSpace(containerIDHash)),
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:])
}
