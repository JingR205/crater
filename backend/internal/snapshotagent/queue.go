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
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"time"
)

const (
	queueRecordVersion  = 1
	maxQueueRecordBytes = 64 * 1024
	queueDirectoryMode  = os.FileMode(0o700)
	queueRecordMode     = os.FileMode(0o600)
)

var (
	ErrQueueFull          = errors.New("snapshot queue is full")
	errQueueRecordMissing = errors.New("snapshot queue record not found")
	queueKeyPattern       = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

// SnapshotRegisterPayload is the internal API payload persisted without a raw container ID.
type SnapshotRegisterPayload struct {
	IdempotencyKey  string    `json:"idempotencyKey"`
	NodeName        string    `json:"nodeName"`
	Namespace       string    `json:"namespace"`
	PodName         string    `json:"podName"`
	PodUID          string    `json:"podUID"`
	ContainerName   string    `json:"containerName"`
	ContainerIDHash string    `json:"containerIDHash"`
	LocalReference  string    `json:"localReference"`
	ExitCode        int32     `json:"exitCode"`
	ExitedAt        time.Time `json:"exitedAt"`
	ObservedReason  string    `json:"observedReason,omitempty"`
	CapturedAt      time.Time `json:"capturedAt"`
	AgentVersion    string    `json:"agentVersion,omitempty"`
}

// QueueRecord is the complete durable coordination state for one local capture.
type QueueRecord struct {
	Version       int                     `json:"version"`
	Payload       SnapshotRegisterPayload `json:"payload"`
	OperationID   string                  `json:"operationID,omitempty"`
	Attempts      int                     `json:"attempts"`
	NextAttemptAt time.Time               `json:"nextAttemptAt"`
	ExpiresAt     time.Time               `json:"expiresAt"`
	UpdatedAt     time.Time               `json:"updatedAt"`
}

// CaptureQueue persists captured images until Backend authorizes local cleanup.
type CaptureQueue interface {
	Get(key string) (*QueueRecord, error)
	List() ([]QueueRecord, error)
	Save(record *QueueRecord) error
	Delete(key string) error
	Len() (int, error)
	Capacity() int
}

// FileQueue stores one bounded JSON record per idempotency key using atomic renames.
type FileQueue struct {
	directory string
	maxItems  int
	mu        sync.Mutex
}

// NewFileQueue creates or opens a private state directory.
func NewFileQueue(directory string, maxItems int) (*FileQueue, error) {
	if !filepath.IsAbs(directory) {
		return nil, fmt.Errorf("snapshot queue directory must be absolute")
	}
	if maxItems <= 0 {
		return nil, fmt.Errorf("snapshot queue limit must be positive")
	}
	cleaned := filepath.Clean(directory)
	if err := os.MkdirAll(cleaned, queueDirectoryMode); err != nil {
		return nil, fmt.Errorf("create snapshot queue directory: %w", err)
	}
	if err := os.Chmod(cleaned, queueDirectoryMode); err != nil {
		return nil, fmt.Errorf("protect snapshot queue directory: %w", err)
	}
	queue := &FileQueue{directory: cleaned, maxItems: maxItems}
	if _, err := queue.listLocked(); err != nil {
		return nil, err
	}
	return queue, nil
}

func (q *FileQueue) Get(key string) (*QueueRecord, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.readLocked(key)
}

func (q *FileQueue) List() ([]QueueRecord, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.listLocked()
}

func (q *FileQueue) Save(record *QueueRecord) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := validateQueueRecord(record); err != nil {
		return err
	}
	path, err := q.recordPath(record.Payload.IdempotencyKey)
	if err != nil {
		return err
	}
	if err := q.ensureCapacityLocked(path); err != nil {
		return err
	}

	record.Version = queueRecordVersion
	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode snapshot queue record: %w", err)
	}
	if len(data) > maxQueueRecordBytes {
		return fmt.Errorf("snapshot queue record exceeds size limit")
	}
	return q.replaceRecordLocked(path, data)
}

func (q *FileQueue) ensureCapacityLocked(path string) error {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		records, listErr := q.listLocked()
		if listErr != nil {
			return listErr
		}
		if len(records) >= q.maxItems {
			return ErrQueueFull
		}
	} else if err != nil {
		return fmt.Errorf("inspect snapshot queue record: %w", err)
	}
	return nil
}

func (q *FileQueue) replaceRecordLocked(path string, data []byte) error {
	temporary, err := os.CreateTemp(q.directory, ".snapshot-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary snapshot queue record: %w", err)
	}
	temporaryPath := temporary.Name()
	defer func() { _ = os.Remove(temporaryPath) }()
	if err := temporary.Chmod(queueRecordMode); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("protect temporary snapshot queue record: %w", err)
	}
	if _, err := temporary.Write(data); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write temporary snapshot queue record: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("sync temporary snapshot queue record: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close temporary snapshot queue record: %w", err)
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return fmt.Errorf("replace snapshot queue record: %w", err)
	}
	return syncQueueDirectory(q.directory)
}

func (q *FileQueue) Delete(key string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	path, err := q.recordPath(key)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("delete snapshot queue record: %w", err)
	}
	return syncQueueDirectory(q.directory)
}

func (q *FileQueue) Len() (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	records, err := q.listLocked()
	return len(records), err
}

// Capacity returns the configured maximum number of durable captures.
func (q *FileQueue) Capacity() int {
	return q.maxItems
}

func (q *FileQueue) listLocked() ([]QueueRecord, error) {
	entries, err := os.ReadDir(q.directory)
	if err != nil {
		return nil, fmt.Errorf("list snapshot queue: %w", err)
	}
	records := make([]QueueRecord, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		key := entry.Name()[:len(entry.Name())-len(filepath.Ext(entry.Name()))]
		record, readErr := q.readLocked(key)
		if readErr != nil {
			return nil, readErr
		}
		records = append(records, *record)
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].Payload.CapturedAt.Before(records[j].Payload.CapturedAt)
	})
	return records, nil
}

func (q *FileQueue) readLocked(key string) (*QueueRecord, error) {
	path, err := q.recordPath(key)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, errQueueRecordMissing
	}
	if err != nil {
		return nil, fmt.Errorf("open snapshot queue record: %w", err)
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, maxQueueRecordBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read snapshot queue record %s: %w", key, err)
	}
	if len(data) > maxQueueRecordBytes {
		return nil, fmt.Errorf("snapshot queue record %s exceeds size limit", key)
	}
	var record QueueRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, fmt.Errorf("decode snapshot queue record %s: %w", key, err)
	}
	if record.Version != queueRecordVersion {
		return nil, fmt.Errorf("snapshot queue record %s uses unsupported version %d", key, record.Version)
	}
	if record.Payload.IdempotencyKey != key {
		return nil, fmt.Errorf("snapshot queue record %s has a mismatched key", key)
	}
	if err := validateQueueRecord(&record); err != nil {
		return nil, fmt.Errorf("invalid snapshot queue record %s: %w", key, err)
	}
	return &record, nil
}

func (q *FileQueue) recordPath(key string) (string, error) {
	if !queueKeyPattern.MatchString(key) {
		return "", fmt.Errorf("snapshot queue key must be a lowercase SHA-256 value")
	}
	return filepath.Join(q.directory, key+".json"), nil
}

func syncQueueDirectory(directory string) error {
	directoryHandle, err := os.Open(directory)
	if err != nil {
		return fmt.Errorf("open snapshot queue directory for sync: %w", err)
	}
	defer func() { _ = directoryHandle.Close() }()
	if err := directoryHandle.Sync(); err != nil {
		return fmt.Errorf("sync snapshot queue directory: %w", err)
	}
	return nil
}

func validateQueueRecord(record *QueueRecord) error {
	if record == nil {
		return fmt.Errorf("snapshot queue record is required")
	}
	if !queueKeyPattern.MatchString(record.Payload.IdempotencyKey) {
		return fmt.Errorf("snapshot queue key must be a lowercase SHA-256 value")
	}
	payload := &record.Payload
	if !completeQueuePayloadIdentity(payload) ||
		!queueKeyPattern.MatchString(payload.ContainerIDHash) ||
		!localReferencePattern.MatchString(payload.LocalReference) ||
		!validQueuePayloadTimes(payload) ||
		record.ExpiresAt.IsZero() || record.NextAttemptAt.IsZero() || record.UpdatedAt.IsZero() ||
		record.ExpiresAt.Before(payload.CapturedAt) || record.Attempts < 0 ||
		(record.OperationID != "" && !operationIDPattern.MatchString(record.OperationID)) {
		return fmt.Errorf("snapshot queue record is incomplete")
	}
	return nil
}

func completeQueuePayloadIdentity(payload *SnapshotRegisterPayload) bool {
	return payload.NodeName != "" && payload.Namespace != "" && payload.PodName != "" &&
		payload.PodUID != "" && payload.ContainerName != ""
}

func validQueuePayloadTimes(payload *SnapshotRegisterPayload) bool {
	return !payload.ExitedAt.IsZero() && !payload.CapturedAt.IsZero() &&
		!payload.CapturedAt.Before(payload.ExitedAt)
}
