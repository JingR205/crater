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

package snapshotd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/raids-lab/crater/pkg/utils"
)

type stubExitedLister struct {
	candidates []ExitedPodCandidate
}

func (s *stubExitedLister) ExitedCandidates() []ExitedPodCandidate {
	return s.candidates
}

type stubScannerMetadataLoader struct {
	metadata map[string]ContainerMetadata
}

func (s *stubScannerMetadataLoader) Load(_ context.Context, containerID string) (ContainerMetadata, error) {
	if m, ok := s.metadata[containerID]; ok {
		return m, nil
	}
	return ContainerMetadata{}, errors.New("not found")
}

type stubScannerProcessor struct {
	calls int
	err   error
}

func (s *stubScannerProcessor) Process(_ context.Context, _ ExitEvent, _ *ContainerMetadata) (CaptureResult, error) {
	s.calls++
	if s.err != nil {
		return CaptureResult{}, s.err
	}
	return CaptureResult{LocalReference: "localhost/crater-snapshot:0123456789abcdef"}, nil
}

func TestPeriodicScannerRecoversMissedExitAndHonorsDoneAndMaxAttempts(t *testing.T) {
	exitedAt := time.Date(2026, time.November, 18, 5, 0, 0, 0, time.UTC)
	now := exitedAt.Add(time.Minute)
	candidate := ExitedPodCandidate{
		Event: ExitEvent{
			ContainerID: "deadbeef1234", ProcessID: "deadbeef1234",
			ExitStatus: 137, ExitedAt: exitedAt,
		},
		Metadata: ContainerMetadata{
			PodNamespace: "crater-workspace", PodName: "job-pod", PodUID: "pod-uid", ContainerName: "worker",
		},
	}
	key := utils.CanonicalSnapshotEventKey(
		candidate.Metadata.PodNamespace, candidate.Metadata.PodUID,
		candidate.Metadata.ContainerName, utils.HashRuntimeContainerID(candidate.Event.ContainerID),
	)

	stateDir := t.TempDir()
	queue, err := NewFileQueue(stateDir, 10)
	if err != nil {
		t.Fatalf("NewFileQueue: %v", err)
	}
	loader := &stubScannerMetadataLoader{metadata: map[string]ContainerMetadata{
		candidate.Event.ContainerID: candidate.Metadata,
	}}
	processor := &stubScannerProcessor{err: ErrQueueFull}
	scanner, err := NewPeriodicScanner(&PeriodicScannerConfig{
		Lister:         &stubExitedLister{candidates: []ExitedPodCandidate{candidate}},
		MetadataLoader: loader,
		Processor:      processor,
		Queue:          queue,
		StateDirectory: stateDir,
		Interval:       time.Minute,
		MaxAttempts:    2,
		RetryDelay:     time.Minute,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewPeriodicScanner: %v", err)
	}

	// Queue full and transient disk pressure should defer without burning retry attempts.
	scanner.ScanOnce(t.Context())
	if processor.calls != 1 {
		t.Fatalf("calls after queue full = %d, want 1", processor.calls)
	}
	processor.err = ErrInsufficientDisk
	scanner.ScanOnce(t.Context())
	if processor.calls != 2 {
		t.Fatalf("calls after insufficient disk = %d, want 2", processor.calls)
	}
	processor.err = ErrNodeDiskPressure
	scanner.ScanOnce(t.Context())
	if processor.calls != 3 {
		t.Fatalf("calls after node disk pressure = %d, want 3", processor.calls)
	}

	// Non-resource capture failure increments attempts and backs off.
	processor.err = errors.New("commit timeout")
	scanner.ScanOnce(t.Context())
	if processor.calls != 4 {
		t.Fatalf("calls after first failure = %d, want 4", processor.calls)
	}
	// Before retry delay elapses, should skip.
	scanner.ScanOnce(t.Context())
	if processor.calls != 4 {
		t.Fatalf("calls during backoff = %d, want 4", processor.calls)
	}

	// After backoff, succeeds and MarkDone prevents future re-capture across restarts.
	now = now.Add(2 * time.Minute)
	processor.err = nil
	scanner.ScanOnce(t.Context())
	if processor.calls != 5 {
		t.Fatalf("calls after retry = %d, want 5", processor.calls)
	}
	scanner.MarkDone(key)

	reloaded, err := NewPeriodicScanner(&PeriodicScannerConfig{
		Lister:         &stubExitedLister{candidates: []ExitedPodCandidate{candidate}},
		MetadataLoader: loader,
		Processor:      processor,
		Queue:          queue,
		StateDirectory: stateDir,
		Interval:       time.Minute,
		MaxAttempts:    2,
		RetryDelay:     time.Minute,
		Clock:          func() time.Time { return now.Add(time.Hour) },
	})
	if err != nil {
		t.Fatalf("reload scanner: %v", err)
	}
	reloaded.ScanOnce(t.Context())
	if processor.calls != 5 {
		t.Fatalf("calls after MarkDone + reload = %d, want 5", processor.calls)
	}
}

func TestPeriodicScannerHistoryDoesNotPoisonSharedFileQueue(t *testing.T) {
	stateDir := t.TempDir()
	queue, err := NewFileQueue(stateDir, 10)
	if err != nil {
		t.Fatalf("NewFileQueue: %v", err)
	}
	scanner, err := NewPeriodicScanner(&PeriodicScannerConfig{
		Lister:         &stubExitedLister{},
		MetadataLoader: &stubScannerMetadataLoader{},
		Processor:      &stubScannerProcessor{},
		Queue:          queue,
		StateDirectory: stateDir,
		Interval:       time.Minute,
	})
	if err != nil {
		t.Fatalf("NewPeriodicScanner: %v", err)
	}

	key := utils.CanonicalSnapshotEventKey(
		"crater-workspace", "pod-uid", "worker", utils.HashRuntimeContainerID("deadbeef1234"),
	)
	scanner.MarkDone(key)

	if length, err := queue.Len(); err != nil || length != 0 {
		t.Fatalf("queue.Len() after scan history write = %d, %v; want 0, nil", length, err)
	}
	restartedQueue, err := NewFileQueue(stateDir, 10)
	if err != nil {
		t.Fatalf("NewFileQueue(stateDir) after scan history write = %v, want nil", err)
	}
	if records, err := restartedQueue.List(); err != nil || len(records) != 0 {
		t.Fatalf("restartedQueue.List() = %#v, %v; want empty, nil", records, err)
	}
}
