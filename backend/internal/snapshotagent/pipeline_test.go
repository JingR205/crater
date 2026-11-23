// Copyright 2026 The Crater Project Team, RAIDS-Lab
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package snapshotagent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type eligibilityFunc func(*ContainerMetadata) (bool, DecisionReason)

func (fn eligibilityFunc) Eligible(metadata *ContainerMetadata) (bool, DecisionReason) {
	return fn(metadata)
}

type cleanerFunc func(context.Context, string) error

func (fn cleanerFunc) Remove(ctx context.Context, reference string) error {
	return fn(ctx, reference)
}

type allowResourceGuard struct{}

func (allowResourceGuard) CheckBeforeCapture(context.Context, *ContainerMetadata) error { return nil }

func (allowResourceGuard) CheckAfterCapture() error { return nil }

type afterCaptureResourceGuard struct {
	err error
}

func (afterCaptureResourceGuard) CheckBeforeCapture(context.Context, *ContainerMetadata) error {
	return nil
}

func (g afterCaptureResourceGuard) CheckAfterCapture() error { return g.err }

//nolint:gocyclo // One flow verifies capture, persistence, wake ordering, deduplication, and redaction together.
func TestQueuedCaptureProcessorPersistsBeforeWakeAndDeduplicates(t *testing.T) {
	directory := t.TempDir()
	queue, err := NewFileQueue(directory, 10)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	now := time.Date(2026, time.November, 18, 1, 0, 0, 0, time.UTC)
	captureCalls := 0
	wakeCalls := 0
	processor, err := NewQueuedCaptureProcessor(&QueuedCaptureProcessorConfig{
		NodeName: "node-a", AgentVersion: "test-version", LocalRetention: time.Hour,
		Capturer: captureRunnerFunc(func(_ context.Context, request CaptureRequest) (CaptureResult, error) {
			captureCalls++
			return CaptureResult{LocalReference: buildLocalReference(request)}, nil
		}),
		Cleaner: cleanerFunc(func(context.Context, string) error { return nil }),
		Eligibility: eligibilityFunc(func(*ContainerMetadata) (bool, DecisionReason) {
			return true, ReasonCaptureCandidate
		}),
		Resources: allowResourceGuard{},
		Queue:     queue, Wake: func() { wakeCalls++ }, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewQueuedCaptureProcessor() error = %v", err)
	}
	event := ExitEvent{
		ContainerID: "raw-container-id-sensitive",
		ProcessID:   "raw-container-id-sensitive",
		ExitStatus:  17,
		ExitedAt:    now.Add(-time.Second),
	}
	metadata := ContainerMetadata{
		PodNamespace: "crater-workspace", PodName: "job-pod", PodUID: "pod-uid",
		ContainerName: "worker",
	}
	first, err := processor.Process(t.Context(), event, &metadata)
	if err != nil {
		t.Fatalf("Process(first) error = %v", err)
	}
	second, err := processor.Process(t.Context(), event, &metadata)
	if err != nil {
		t.Fatalf("Process(second) error = %v", err)
	}
	if captureCalls != 1 || wakeCalls != 1 || second.LocalReference != first.LocalReference {
		t.Fatalf("calls capture/wake = %d/%d, references = %q/%q", captureCalls, wakeCalls, first.LocalReference, second.LocalReference)
	}
	records, err := queue.List()
	if err != nil || len(records) != 1 {
		t.Fatalf("List() = %#v, %v", records, err)
	}
	if records[0].Payload.ContainerIDHash == "" || records[0].Payload.AgentVersion != "test-version" {
		t.Fatalf("queued payload = %#v", records[0].Payload)
	}
	files, err := filepath.Glob(filepath.Join(directory, "*.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("queue files = %v, %v", files, err)
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if strings.Contains(string(data), event.ContainerID) {
		t.Fatal("durable queue contains the raw container ID")
	}
}

func TestQueuedCaptureProcessorRejectsFullQueueBeforeCapture(t *testing.T) {
	queue, err := NewFileQueue(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("a", 64))
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	captureCalled := false
	processor, err := NewQueuedCaptureProcessor(&QueuedCaptureProcessorConfig{
		NodeName: "node-a", LocalRetention: time.Hour,
		Capturer: captureRunnerFunc(func(context.Context, CaptureRequest) (CaptureResult, error) {
			captureCalled = true
			return CaptureResult{}, nil
		}),
		Cleaner: cleanerFunc(func(context.Context, string) error { return nil }),
		Eligibility: eligibilityFunc(func(*ContainerMetadata) (bool, DecisionReason) {
			return true, ReasonCaptureCandidate
		}),
		Resources: allowResourceGuard{},
		Queue:     queue,
	})
	if err != nil {
		t.Fatalf("NewQueuedCaptureProcessor() error = %v", err)
	}
	_, err = processor.Process(t.Context(), ExitEvent{
		ContainerID: "another-container", ExitStatus: 1, ExitedAt: time.Now(),
	}, &ContainerMetadata{
		PodNamespace: "crater-workspace", PodName: "pod", PodUID: "uid", ContainerName: "worker",
	})
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Process() error = %v, want ErrQueueFull", err)
	}
	if captureCalled {
		t.Fatal("capture ran after the durable queue was full")
	}
}

func TestQueuedCaptureProcessorCleansPotentialPartialImageAfterCaptureFailure(t *testing.T) {
	now := time.Date(2026, time.November, 18, 3, 0, 0, 0, time.UTC)
	queue, err := NewFileQueue(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	removed := ""
	processor, err := NewQueuedCaptureProcessor(&QueuedCaptureProcessorConfig{
		NodeName: "node-a", LocalRetention: time.Hour,
		Capturer: captureRunnerFunc(func(context.Context, CaptureRequest) (CaptureResult, error) {
			return CaptureResult{LocalReference: testLocalReference},
				errors.New("commit failed after creating a local reference")
		}),
		Cleaner: cleanerFunc(func(_ context.Context, reference string) error {
			removed = reference
			return nil
		}),
		Eligibility: eligibilityFunc(func(*ContainerMetadata) (bool, DecisionReason) {
			return true, ReasonCaptureCandidate
		}),
		Resources: allowResourceGuard{},
		Queue:     queue,
		Clock:     func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewQueuedCaptureProcessor() error = %v", err)
	}

	_, err = processor.Process(t.Context(), ExitEvent{
		ContainerID: "container-a", ProcessID: "container-a", ExitStatus: 17, ExitedAt: now,
	}, &ContainerMetadata{
		PodNamespace: "crater-workspace", PodName: "job-pod", PodUID: "pod-uid",
		ContainerName: "worker",
	})
	if err == nil {
		t.Fatal("Process() error = nil, want capture failure")
	}
	if removed != testLocalReference {
		t.Fatalf("removed reference = %q", removed)
	}
	if length, lengthErr := queue.Len(); lengthErr != nil || length != 0 {
		t.Fatalf("queue.Len() = %d, %v; want 0, nil", length, lengthErr)
	}
}

func TestQueuedCaptureProcessorCleansImageWhenPostCaptureDiskCheckFails(t *testing.T) {
	queue, err := NewFileQueue(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	removed := ""
	processor, err := NewQueuedCaptureProcessor(&QueuedCaptureProcessorConfig{
		NodeName: "node-a", LocalRetention: time.Hour,
		Capturer: captureRunnerFunc(func(context.Context, CaptureRequest) (CaptureResult, error) {
			return CaptureResult{LocalReference: testLocalReference}, nil
		}),
		Cleaner: cleanerFunc(func(_ context.Context, reference string) error {
			removed = reference
			return nil
		}),
		Eligibility: eligibilityFunc(func(*ContainerMetadata) (bool, DecisionReason) {
			return true, ReasonCaptureCandidate
		}),
		Resources: afterCaptureResourceGuard{err: ErrInsufficientDisk},
		Queue:     queue,
	})
	if err != nil {
		t.Fatalf("NewQueuedCaptureProcessor() error = %v", err)
	}
	_, err = processor.Process(t.Context(), ExitEvent{
		ContainerID: "container-a", ExitStatus: 17, ExitedAt: time.Now(),
	}, &ContainerMetadata{
		PodNamespace: "crater-workspace", PodName: "job-pod", PodUID: "pod-uid",
		ContainerName: "worker", Snapshotter: "overlayfs", SnapshotKey: "snapshot-key",
	})
	if !errors.Is(err, ErrInsufficientDisk) {
		t.Fatalf("Process() error = %v, want ErrInsufficientDisk", err)
	}
	if removed != testLocalReference {
		t.Fatalf("removed reference = %q", removed)
	}
	if length, lengthErr := queue.Len(); lengthErr != nil || length != 0 {
		t.Fatalf("queue.Len() = %d, %v; want 0, nil", length, lengthErr)
	}
}
