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
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type backendFunc struct {
	register func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error)
	status   func(context.Context, string) (*SnapshotOperationStatus, error)
}

type inventoryFunc func(context.Context) ([]string, error)

func (f inventoryFunc) ListLocalReferences(ctx context.Context) ([]string, error) {
	return f(ctx)
}

func (f backendFunc) Register(
	ctx context.Context,
	payload *SnapshotRegisterPayload,
) (*SnapshotRegistration, error) {
	return f.register(ctx, payload)
}

func (f backendFunc) Status(ctx context.Context, operationID string) (*SnapshotOperationStatus, error) {
	return f.status(ctx, operationID)
}

func TestQueueCoordinatorWaitsForBackendCleanupAuthority(t *testing.T) {
	now := time.Date(2026, time.November, 18, 2, 0, 0, 0, time.UTC)
	queue, err := NewFileQueue(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("a", 64))
	record.Payload.CapturedAt = now
	record.NextAttemptAt = now
	record.ExpiresAt = now.Add(time.Hour)
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	registerCalls := 0
	statusCalls := 0
	removed := 0
	coordinator := newTestCoordinator(t, queue, backendFunc{
		register: func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error) {
			registerCalls++
			return &SnapshotRegistration{
				OperationID: "autosnap-test", Action: RegistrationQueued,
				LocalRetentionSeconds: 3600, RetryAfterSeconds: 10,
			}, nil
		},
		status: func(_ context.Context, operationID string) (*SnapshotOperationStatus, error) {
			statusCalls++
			return &SnapshotOperationStatus{
				OperationID: operationID, Status: "Finished", Stage: "Completed", CanDeleteLocal: true,
			}, nil
		},
	}, cleanerFunc(func(context.Context, string) error {
		removed++
		return nil
	}), func() time.Time { return now })

	if err := coordinator.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce(register) error = %v", err)
	}
	if removed != 0 || registerCalls != 1 || statusCalls != 0 {
		t.Fatalf("after register calls register/status/remove = %d/%d/%d", registerCalls, statusCalls, removed)
	}
	now = now.Add(10 * time.Second)
	if err := coordinator.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce(status) error = %v", err)
	}
	if removed != 1 || registerCalls != 1 || statusCalls != 1 {
		t.Fatalf("after status calls register/status/remove = %d/%d/%d", registerCalls, statusCalls, removed)
	}
	if length, err := queue.Len(); err != nil || length != 0 {
		t.Fatalf("Len() = %d, %v; want 0, nil", length, err)
	}
}

func TestQueueCoordinatorImmediatelyCleansUpPermanentBackendRejection(t *testing.T) {
	now := time.Date(2026, time.November, 18, 2, 0, 0, 0, time.UTC)
	queue, err := NewFileQueue(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	key := strings.Repeat("b", 64)
	record := testQueueRecord(key)
	record.NextAttemptAt = now
	record.ExpiresAt = now.Add(time.Hour)
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	removed := 0
	cleanedKey := ""
	coordinator, err := NewQueueCoordinator(&QueueCoordinatorConfig{
		Queue: queue,
		Backend: backendFunc{
			register: func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error) {
				return nil, &BackendHTTPStatusError{StatusCode: 404}
			},
			status: func(context.Context, string) (*SnapshotOperationStatus, error) {
				t.Fatal("Status() must not be called")
				return nil, nil
			},
		},
		Cleaner: cleanerFunc(func(context.Context, string) error {
			removed++
			return nil
		}),
		Inventory:    inventoryFunc(func(context.Context) ([]string, error) { return nil, nil }),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		PollInterval: time.Second,
		Clock:        func() time.Time { return now },
		OnCleanup:    func(k string) { cleanedKey = k },
	})
	if err != nil {
		t.Fatalf("NewQueueCoordinator() error = %v", err)
	}
	if err := coordinator.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if removed != 1 || cleanedKey != key {
		t.Fatalf("removed=%d cleanedKey=%q, want 1 and %q", removed, cleanedKey, key)
	}
	if length, err := queue.Len(); err != nil || length != 0 {
		t.Fatalf("queue Len() = %d, %v; want 0, nil", length, err)
	}
}

func TestQueueCoordinatorHandlesTerminalAndRetryRegistrationActions(t *testing.T) {
	now := time.Date(2026, time.November, 18, 2, 0, 0, 0, time.UTC)
	tests := []struct {
		name          string
		action        RegistrationAction
		wantRemoved   int
		wantRemaining int
		wantAttempts  int
	}{
		{name: "discard", action: RegistrationDiscard, wantRemoved: 1},
		{name: "already finished", action: RegistrationAlreadyFinished, wantRemoved: 1},
		{name: "retry", action: RegistrationRetry, wantRemaining: 1, wantAttempts: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			queue, err := NewFileQueue(t.TempDir(), 10)
			if err != nil {
				t.Fatalf("NewFileQueue() error = %v", err)
			}
			record := testQueueRecord(strings.Repeat("e", 64))
			record.NextAttemptAt = now
			record.ExpiresAt = now.Add(time.Hour)
			if err := queue.Save(&record); err != nil {
				t.Fatalf("Save() error = %v", err)
			}
			removed := 0
			coordinator := newTestCoordinator(t, queue, backendFunc{
				register: func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error) {
					return &SnapshotRegistration{Action: test.action, RetryAfterSeconds: 15}, nil
				},
				status: func(context.Context, string) (*SnapshotOperationStatus, error) {
					t.Fatal("Status() called before a queued registration")
					return nil, nil
				},
			}, cleanerFunc(func(context.Context, string) error {
				removed++
				return nil
			}), func() time.Time { return now })
			if err := coordinator.RunOnce(t.Context()); err != nil {
				t.Fatalf("RunOnce() error = %v", err)
			}
			length, err := queue.Len()
			if err != nil {
				t.Fatalf("Len() error = %v", err)
			}
			if removed != test.wantRemoved || length != test.wantRemaining {
				t.Fatalf("removed/remaining = %d/%d, want %d/%d", removed, length, test.wantRemoved, test.wantRemaining)
			}
			if test.wantRemaining > 0 {
				stored, getErr := queue.Get(record.Payload.IdempotencyKey)
				if getErr != nil {
					t.Fatalf("Get() error = %v", getErr)
				}
				if stored.Attempts != test.wantAttempts || !stored.NextAttemptAt.After(now) {
					t.Fatalf("stored retry = %#v", stored)
				}
			}
		})
	}
}

func TestQueueCoordinatorRetainsLocalReferenceAfterTerminalPushFailure(t *testing.T) {
	now := time.Date(2026, time.November, 18, 2, 0, 0, 0, time.UTC)
	queue, err := NewFileQueue(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("f", 64))
	record.OperationID = "autosnap-failed"
	record.NextAttemptAt = now
	record.ExpiresAt = now.Add(time.Hour)
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	removed := 0
	coordinator := newTestCoordinator(t, queue, backendFunc{
		register: func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error) {
			t.Fatal("Register() called for an existing operation")
			return nil, nil
		},
		status: func(_ context.Context, operationID string) (*SnapshotOperationStatus, error) {
			return &SnapshotOperationStatus{
				OperationID: operationID, Status: "Failed", Stage: "Failed", CanDeleteLocal: false,
				RetryAfterSeconds: 10,
			}, nil
		},
	}, cleanerFunc(func(context.Context, string) error {
		removed++
		return nil
	}), func() time.Time { return now })
	if err := coordinator.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if removed != 0 {
		t.Fatalf("removed = %d, want 0", removed)
	}
	stored, err := queue.Get(record.Payload.IdempotencyKey)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if stored.Attempts != 1 || !stored.NextAttemptAt.After(now) {
		t.Fatalf("stored retry = %#v", stored)
	}
}

func TestQueueCoordinatorRetainsCaptureWhenBackendIsUnavailable(t *testing.T) {
	now := time.Date(2026, time.November, 18, 2, 0, 0, 0, time.UTC)
	queue, err := NewFileQueue(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("b", 64))
	record.NextAttemptAt = now
	record.ExpiresAt = now.Add(time.Hour)
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	removed := 0
	coordinator := newTestCoordinator(t, queue, backendFunc{
		register: func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error) {
			return nil, errors.New("backend unavailable")
		},
		status: func(context.Context, string) (*SnapshotOperationStatus, error) {
			t.Fatal("Status() called before registration")
			return nil, nil
		},
	}, cleanerFunc(func(context.Context, string) error {
		removed++
		return nil
	}), func() time.Time { return now })

	if err := coordinator.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	stored, err := queue.Get(record.Payload.IdempotencyKey)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if stored.Attempts != 1 || !stored.NextAttemptAt.After(now) || removed != 0 {
		t.Fatalf("stored = %#v, removed=%d", stored, removed)
	}
}

func TestQueueCoordinatorCleansExpiredUnregisteredCapture(t *testing.T) {
	now := time.Date(2026, time.November, 18, 2, 0, 0, 0, time.UTC)
	queue, err := NewFileQueue(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("c", 64))
	record.NextAttemptAt = now.Add(-time.Minute)
	record.ExpiresAt = now
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	removed := 0
	coordinator := newTestCoordinator(t, queue, backendFunc{
		register: func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error) {
			t.Fatal("Register() called for expired capture")
			return nil, nil
		},
		status: func(context.Context, string) (*SnapshotOperationStatus, error) {
			t.Fatal("Status() called for expired capture")
			return nil, nil
		},
	}, cleanerFunc(func(context.Context, string) error {
		removed++
		return nil
	}), func() time.Time { return now })
	if err := coordinator.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}
}

func TestQueueCoordinatorReconcilesOnlyUntrackedReservedReferences(t *testing.T) {
	queue, err := NewFileQueue(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	record := testQueueRecord(strings.Repeat("d", 64))
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	orphan := "localhost/crater-snapshot:eeeeeeeeeeeeeeee"
	removed := []string{}
	coordinator, err := NewQueueCoordinator(&QueueCoordinatorConfig{
		Queue: queue,
		Backend: backendFunc{
			register: func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error) {
				return nil, nil
			},
			status: func(context.Context, string) (*SnapshotOperationStatus, error) { return nil, nil },
		},
		Cleaner: cleanerFunc(func(_ context.Context, reference string) error {
			removed = append(removed, reference)
			return nil
		}),
		Inventory: inventoryFunc(func(context.Context) ([]string, error) {
			return []string{record.Payload.LocalReference, orphan}, nil
		}),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		PollInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("NewQueueCoordinator() error = %v", err)
	}
	if err := coordinator.ReconcileLocalImages(t.Context()); err != nil {
		t.Fatalf("ReconcileLocalImages() error = %v", err)
	}
	if len(removed) != 1 || removed[0] != orphan {
		t.Fatalf("removed = %v, want only %q", removed, orphan)
	}
}

func TestQueueCoordinatorBoundsRetryValues(t *testing.T) {
	now := time.Date(2026, time.November, 18, 2, 0, 0, 0, time.UTC)
	coordinator := &QueueCoordinator{now: func() time.Time { return now }}
	record := testQueueRecord(strings.Repeat("f", 64))
	record.Attempts = int(^uint(0) >> 1)

	coordinator.scheduleRetry(&record, 0)

	if record.Attempts != int(^uint(0)>>1) {
		t.Fatalf("Attempts = %d, want saturated maximum", record.Attempts)
	}
	if want := now.Add(maximumCoordinatorRetry); !record.NextAttemptAt.Equal(want) {
		t.Fatalf("NextAttemptAt = %v, want %v", record.NextAttemptAt, want)
	}
	if got := secondsOrDefault(int64(^uint64(0) >> 1)); got != maximumCoordinatorRetry {
		t.Fatalf("secondsOrDefault(max int64) = %v, want %v", got, maximumCoordinatorRetry)
	}
	if got := retentionDuration(int64(^uint64(0) >> 1)); got <= 0 {
		t.Fatalf("retentionDuration(max int64) = %v, want a positive bounded duration", got)
	}
}

func TestQueueCoordinatorRetryDoesNotExtendLocalRetentionExpiry(t *testing.T) {
	now := time.Date(2026, time.November, 18, 2, 0, 0, 0, time.UTC)
	queue, err := NewFileQueue(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFileQueue() error = %v", err)
	}
	initialExpiry := now.Add(time.Hour)
	record := testQueueRecord(strings.Repeat("b", 64))
	record.NextAttemptAt = now
	record.ExpiresAt = initialExpiry
	if err := queue.Save(&record); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	removed := 0
	coordinator := newTestCoordinator(t, queue, backendFunc{
		register: func(context.Context, *SnapshotRegisterPayload) (*SnapshotRegistration, error) {
			return &SnapshotRegistration{
				Action:                RegistrationRetry,
				LocalRetentionSeconds: 3600,
				RetryAfterSeconds:     10,
			}, nil
		},
		status: func(context.Context, string) (*SnapshotOperationStatus, error) {
			t.Fatal("Status() called during registration retry")
			return nil, nil
		},
	}, cleanerFunc(func(context.Context, string) error {
		removed++
		return nil
	}), func() time.Time { return now })

	// Advance 30m and hit Retry: ExpiresAt must stay at initialExpiry, not shift to now+1h.
	now = now.Add(30 * time.Minute)
	if err := coordinator.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce(retry) error = %v", err)
	}
	stored, err := queue.Get(record.Payload.IdempotencyKey)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if !stored.ExpiresAt.Equal(initialExpiry) {
		t.Fatalf("ExpiresAt after RegistrationRetry = %v, want unchanged %v", stored.ExpiresAt, initialExpiry)
	}

	// Once initialExpiry passes, the capture must be cleaned up instead of retrying forever.
	now = initialExpiry.Add(time.Minute)
	if err := coordinator.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce(expired) error = %v", err)
	}
	if removed != 1 {
		t.Fatalf("removed = %d, want 1 after initial retention expiry", removed)
	}
}

func newTestCoordinator(
	t *testing.T,
	queue CaptureQueue,
	backend SnapshotBackend,
	cleaner LocalImageCleaner,
	clock func() time.Time,
) *QueueCoordinator {
	t.Helper()
	coordinator, err := NewQueueCoordinator(&QueueCoordinatorConfig{
		Queue: queue, Backend: backend, Cleaner: cleaner,
		Inventory:    inventoryFunc(func(context.Context) ([]string, error) { return nil, nil }),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		PollInterval: time.Second, Clock: clock,
	})
	if err != nil {
		t.Fatalf("NewQueueCoordinator() error = %v", err)
	}
	return coordinator
}
