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

package snapshotagent

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const testInternalToken = "0123456789abcdef0123456789abcdef"

//nolint:gocyclo // One server verifies all dedicated Snapshot Backend client routes together.
func TestHTTPBackendClientRegistersAndReadsStatus(t *testing.T) {
	payload := testQueueRecord(strings.Repeat("a", 64)).Payload
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer "+testInternalToken {
			t.Errorf("Authorization header = %q", request.Header.Get("Authorization"))
		}
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/api/internal/v1/node-snapshots/register":
			if request.Method != http.MethodPost {
				t.Errorf("register method = %s", request.Method)
			}
			var got SnapshotRegisterPayload
			if err := json.NewDecoder(request.Body).Decode(&got); err != nil {
				t.Errorf("decode request: %v", err)
			}
			if got.IdempotencyKey != payload.IdempotencyKey {
				t.Errorf("idempotency key = %q", got.IdempotencyKey)
			}
			fmt.Fprint(writer, `{"code":0,"data":{"operationID":"autosnap-test","action":"queued","status":"Pending","localRetentionSeconds":3600},"msg":""}`)
		case "/api/internal/v1/node-snapshots/autosnap-test":
			fmt.Fprint(writer, `{"code":0,"data":{"operationID":"autosnap-test","stage":"Completed","status":"Finished","canDeleteLocal":true},"msg":""}`)
		case "/api/internal/v1/node-snapshot-agents/dell-66/heartbeat":
			if request.Method != http.MethodPut {
				t.Errorf("heartbeat method = %s", request.Method)
			}
			var got SnapshotAgentHeartbeatPayload
			if err := json.NewDecoder(request.Body).Decode(&got); err != nil {
				t.Errorf("decode heartbeat: %v", err)
			}
			if got.AgentVersion != "v1" || got.Mode != string(ModeCapture) {
				t.Errorf("heartbeat = %#v", got)
			}
			fmt.Fprint(writer, `{"code":0,"data":{"lastHeartbeatAt":"2026-11-18T12:00:00Z","heartbeatIntervalSeconds":30,"offlineAfterSeconds":90},"msg":""}`)
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	client, err := NewHTTPBackendClient(server.URL+"/api", testInternalToken, time.Second, server.Client())
	if err != nil {
		t.Fatalf("NewHTTPBackendClient() error = %v", err)
	}
	registration, err := client.Register(t.Context(), &payload)
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if registration.Action != RegistrationQueued || registration.OperationID != "autosnap-test" {
		t.Fatalf("Register() = %#v", registration)
	}
	status, err := client.Status(t.Context(), registration.OperationID)
	if err != nil {
		t.Fatalf("Status() error = %v", err)
	}
	if !status.CanDeleteLocal || status.Status != "Finished" {
		t.Fatalf("Status() = %#v", status)
	}
	ack, err := client.Heartbeat(t.Context(), "dell-66", &SnapshotAgentHeartbeatPayload{
		AgentVersion: "v1", Mode: string(ModeCapture),
	})
	if err != nil {
		t.Fatalf("Heartbeat() error = %v", err)
	}
	if ack.HeartbeatIntervalSeconds != 30 || ack.OfflineAfterSeconds != 90 {
		t.Fatalf("Heartbeat() = %#v", ack)
	}
}

func TestHTTPBackendClientDoesNotExposeTokenInErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		http.Error(writer, testInternalToken, http.StatusUnauthorized)
	}))
	defer server.Close()
	client, err := NewHTTPBackendClient(server.URL, testInternalToken, time.Second, server.Client())
	if err != nil {
		t.Fatalf("NewHTTPBackendClient() error = %v", err)
	}
	_, err = client.Register(t.Context(), &SnapshotRegisterPayload{})
	if err == nil || strings.Contains(err.Error(), testInternalToken) {
		t.Fatalf("Register() error = %q, want a redacted HTTP error", err)
	}
}

func TestHTTPBackendClientRejectsUnsafeConfigurationAndRedirects(t *testing.T) {
	if _, err := NewHTTPBackendClient(
		"https://user:password@example.invalid/api",
		testInternalToken,
		time.Second,
		nil,
	); err == nil {
		t.Fatal("NewHTTPBackendClient() accepted URL credentials")
	}
	if _, err := NewHTTPBackendClient(
		"https://example.invalid/api",
		"short",
		time.Second,
		nil,
	); err == nil {
		t.Fatal("NewHTTPBackendClient() accepted a short token")
	}

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, "https://example.invalid", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client, err := NewHTTPBackendClient(server.URL, testInternalToken, time.Second, server.Client())
	if err != nil {
		t.Fatalf("NewHTTPBackendClient() error = %v", err)
	}
	if _, err := client.Register(t.Context(), &SnapshotRegisterPayload{}); err == nil ||
		!strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("Register() error = %v, want redirect rejection", err)
	}
}
