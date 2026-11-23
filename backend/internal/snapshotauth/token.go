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
	"crypto/subtle"
	"strings"
)

const minimumTokenLength = 32

// Authenticate validates a Bearer credential without a data-dependent byte comparison.
func Authenticate(authorizationHeader, expectedToken string) bool {
	expectedToken = strings.TrimSpace(expectedToken)
	receivedToken := bearerToken(authorizationHeader)
	if len(expectedToken) < minimumTokenLength || len(receivedToken) != len(expectedToken) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(receivedToken), []byte(expectedToken)) == 1
}

func bearerToken(header string) string {
	parts := strings.Fields(header)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return parts[1]
}
