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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFileQueuePersistsUpdatesAcrossRestart(t *testing.T) {
	directory := t.TempDir()
	queue, err := NewFileQueue(directory, 2)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("a", 64))
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	record.OperationID = "autosnap-test"
	record.Attempts = 2
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save(update) error = %v", err)
	}

	reopened, err := NewFileQueue(directory, 2)
	if err != nil {
		t.Fatalf("NewFileQueue(reopen) error = %v", err)
	}
	got, err := reopened.Get(record.Payload.IdempotencyKey)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.OperationID != record.OperationID || got.Attempts != 2 {
		t.Fatalf("persisted record = %#v", got)
	}
	info, err := os.Stat(filepath.Join(directory, record.Payload.IdempotencyKey+".json"))
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("queue record permissions = %o, want 600", info.Mode().Perm())
	}
}

func TestFileQueueEnforcesCapacityBeforeAddingRecord(t *testing.T) {
	queue, err := NewFileQueue(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	first := testQueueRecord(strings.Repeat("a", 64))
	second := testQueueRecord(strings.Repeat("b", 64))
	if err := queue.Save(&first); err != nil {
		t.Fatalf("Save(first) error = %v", err)
	}
	if err := queue.Save(&second); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Save(second) error = %v, want ErrQueueFull", err)
	}
	if length, err := queue.Len(); err != nil || length != 1 {
		t.Fatalf("Len() = %d, %v; want 1, nil", length, err)
	}
}

func TestFileQueueRejectsMismatchedRecordFilename(t *testing.T) {
	directory := t.TempDir()
	record := testQueueRecord(strings.Repeat("a", 64))
	record.Version = queueRecordVersion
	data := []byte(`{"version":1,"payload":{"idempotencyKey":"` +
		record.Payload.IdempotencyKey + `","localReference":"localhost/crater-snapshot:0123456789abcdef",` +
		`"capturedAt":"2026-11-18T00:00:00Z"},"expiresAt":"2026-11-18T01:00:00Z"}`)
	if err := os.WriteFile(filepath.Join(directory, strings.Repeat("b", 64)+".json"), data, 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	if _, err := NewFileQueue(directory, 2); err == nil {
		t.Fatal("NewFileQueue() accepted a mismatched record filename")
	}
}

func TestFileQueueRejectsNegativeAttemptsAndInvalidOperationID(t *testing.T) {
	queue, err := NewFileQueue(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("a", 64))
	record.Attempts = -1
	if err := queue.Save(&record); err == nil {
		t.Fatal("Save() accepted negative retry attempts")
	}
	record.Attempts = 0
	record.OperationID = "../unsafe"
	if err := queue.Save(&record); err == nil {
		t.Fatal("Save() accepted an invalid operation ID")
	}
}

func TestFileQueueRejectsCaptureBeforeExit(t *testing.T) {
	queue, err := NewFileQueue(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("a", 64))
	record.Payload.CapturedAt = record.Payload.ExitedAt.Add(-time.Second)
	if err := queue.Save(&record); err == nil {
		t.Fatal("Save() accepted a capture timestamp before the exit timestamp")
	}
}

func testQueueRecord(key string) QueueRecord {
	now := time.Date(2026, time.November, 18, 0, 0, 0, 0, time.UTC)
	return QueueRecord{
		Version: queueRecordVersion,
		Payload: SnapshotRegisterPayload{
			IdempotencyKey: key, NodeName: "node-a", Namespace: "crater-workspace",
			PodName: "pod", PodUID: "pod-uid", ContainerName: "worker",
			ContainerIDHash: strings.Repeat("d", 64),
			LocalReference:  "localhost/crater-snapshot:" + key[:16], ExitCode: 17,
			ExitedAt: now.Add(-time.Second), CapturedAt: now,
		},
		NextAttemptAt: now,
		ExpiresAt:     now.Add(time.Hour),
		UpdatedAt:     now,
	}
}
