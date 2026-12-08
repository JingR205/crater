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
	"fmt"
	"log/slog"
	"time"
)

const (
	defaultCoordinatorRetry = 10 * time.Second
	maximumCoordinatorRetry = 5 * time.Minute
	maximumBackoffShift     = 8
)

// QueueCoordinatorConfig defines the single worker that talks to Backend after local capture.
type QueueCoordinatorConfig struct {
	Queue        CaptureQueue
	Backend      SnapshotBackend
	Cleaner      LocalImageCleaner
	Inventory    LocalImageInventory
	Logger       *slog.Logger
	PollInterval time.Duration
	Clock        func() time.Time
	OnCleanup    func(idempotencyKey string)
}

// QueueCoordinator keeps local images until Backend explicitly authorizes deletion or retention expires.
type QueueCoordinator struct {
	queue        CaptureQueue
	backend      SnapshotBackend
	cleaner      LocalImageCleaner
	inventory    LocalImageInventory
	logger       *slog.Logger
	pollInterval time.Duration
	now          func() time.Time
	onCleanup    func(idempotencyKey string)
	wake         chan struct{}
}

// NewQueueCoordinator validates the durable queue worker dependencies.
func NewQueueCoordinator(config *QueueCoordinatorConfig) (*QueueCoordinator, error) {
	if config == nil || config.Queue == nil || config.Backend == nil || config.Cleaner == nil ||
		config.Inventory == nil {
		return nil, fmt.Errorf("snapshot queue coordinator dependencies are required")
	}
	if config.PollInterval <= 0 {
		return nil, fmt.Errorf("snapshot queue poll interval must be positive")
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	if config.Clock == nil {
		config.Clock = time.Now
	}
	return &QueueCoordinator{
		queue: config.Queue, backend: config.Backend, cleaner: config.Cleaner,
		inventory: config.Inventory,
		logger:    config.Logger, pollInterval: config.PollInterval, now: config.Clock,
		onCleanup: config.OnCleanup,
		wake:      make(chan struct{}, 1),
	}, nil
}

// ReconcileLocalImages removes reserved local references that have no durable queue record.
// It must run before the event/capture worker starts to avoid racing a new capture.
func (c *QueueCoordinator) ReconcileLocalImages(ctx context.Context) error {
	records, err := c.queue.List()
	if err != nil {
		return err
	}
	known := make(map[string]struct{}, len(records))
	for i := range records {
		known[records[i].Payload.LocalReference] = struct{}{}
	}
	references, err := c.inventory.ListLocalReferences(ctx)
	if err != nil {
		return err
	}
	var cleanupErrors []error
	for _, reference := range references {
		if _, found := known[reference]; found {
			continue
		}
		if err := c.cleaner.Remove(ctx, reference); err != nil {
			cleanupErrors = append(cleanupErrors, err)
			continue
		}
		c.logger.Info("orphaned local Snapshot capture removed", "snapshot", correlationID(reference))
	}
	return errors.Join(cleanupErrors...)
}

// Wake requests an immediate queue pass without blocking the capture path.
func (c *QueueCoordinator) Wake() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Run processes records serially and reloads them from disk after every restart.
func (c *QueueCoordinator) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()
	for {
		if err := c.RunOnce(ctx); err != nil && ctx.Err() == nil {
			c.logger.Error("Snapshot queue pass failed", "error", sanitizeError(err))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		case <-c.wake:
		}
	}
}

// RunOnce performs one deterministic queue pass for tests and the runtime worker.
func (c *QueueCoordinator) RunOnce(ctx context.Context) error {
	records, err := c.queue.List()
	if err != nil {
		return err
	}
	now := c.now().UTC()
	for i := range records {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		record := &records[i]
		if record.NextAttemptAt.After(now) {
			continue
		}
		if !record.ExpiresAt.After(now) {
			if err := c.cleanup(ctx, record, "retention_expired"); err != nil {
				c.scheduleRetry(record, defaultCoordinatorRetry)
				if saveErr := c.queue.Save(record); saveErr != nil {
					return saveErr
				}
			}
			continue
		}
		if err := c.processRecord(ctx, record); err != nil {
			c.logger.Warn("Snapshot coordination attempt failed",
				"snapshot", correlationID(record.Payload.IdempotencyKey),
				"error", sanitizeError(err, record.Payload.LocalReference),
			)
			c.scheduleRetry(record, 0)
			if saveErr := c.queue.Save(record); saveErr != nil {
				return saveErr
			}
		}
	}
	return nil
}

func (c *QueueCoordinator) processRecord(ctx context.Context, record *QueueRecord) error {
	if record.OperationID == "" {
		registration, err := c.backend.Register(ctx, &record.Payload)
		if err != nil {
			var statusErr *BackendHTTPStatusError
			if errors.As(err, &statusErr) && statusErr.IsPermanent() {
				return c.cleanup(ctx, record, fmt.Sprintf("backend_rejected_%d", statusErr.StatusCode))
			}
			return err
		}
		switch registration.Action {
		case RegistrationDiscard, RegistrationAlreadyFinished:
			return c.cleanup(ctx, record, string(registration.Action))
		case RegistrationQueued:
			if registration.OperationID == "" {
				return fmt.Errorf("snapshot Backend queued an empty operation ID")
			}
			if retention := retentionDuration(registration.LocalRetentionSeconds); retention > 0 {
				record.ExpiresAt = c.now().UTC().Add(retention)
			}
			record.OperationID = registration.OperationID
			c.scheduleRetry(record, secondsOrDefault(registration.RetryAfterSeconds))
			return c.queue.Save(record)
		case RegistrationRetry:
			c.scheduleRetry(record, secondsOrDefault(registration.RetryAfterSeconds))
			return c.queue.Save(record)
		default:
			return fmt.Errorf("snapshot Backend returned unsupported action %q", registration.Action)
		}
	}

	status, err := c.backend.Status(ctx, record.OperationID)
	if err != nil {
		var statusErr *BackendHTTPStatusError
		if errors.As(err, &statusErr) && statusErr.IsPermanent() {
			return c.cleanup(ctx, record, fmt.Sprintf("status_rejected_%d", statusErr.StatusCode))
		}
		return err
	}
	if status.CanDeleteLocal {
		return c.cleanup(ctx, record, status.Status)
	}
	c.scheduleRetry(record, secondsOrDefault(status.RetryAfterSeconds))
	return c.queue.Save(record)
}

func (c *QueueCoordinator) cleanup(ctx context.Context, record *QueueRecord, reason string) error {
	if err := c.cleaner.Remove(ctx, record.Payload.LocalReference); err != nil {
		return err
	}
	if err := c.queue.Delete(record.Payload.IdempotencyKey); err != nil {
		return err
	}
	if c.onCleanup != nil {
		c.onCleanup(record.Payload.IdempotencyKey)
	}
	c.logger.Info("local Snapshot capture removed",
		"snapshot", correlationID(record.Payload.IdempotencyKey),
		"reason", reason,
	)
	return nil
}

func (c *QueueCoordinator) scheduleRetry(record *QueueRecord, requested time.Duration) {
	maximumInt := int(^uint(0) >> 1)
	if record.Attempts < maximumInt {
		record.Attempts++
	}
	delay := requested
	if delay <= 0 {
		shift := min(max(record.Attempts-1, 0), maximumBackoffShift)
		delay = defaultCoordinatorRetry * time.Duration(1<<shift)
	}
	delay = min(delay, maximumCoordinatorRetry)
	now := c.now().UTC()
	record.NextAttemptAt = now.Add(delay)
	record.UpdatedAt = now
}

func secondsOrDefault(seconds int64) time.Duration {
	if seconds <= 0 {
		return defaultCoordinatorRetry
	}
	if seconds >= int64(maximumCoordinatorRetry/time.Second) {
		return maximumCoordinatorRetry
	}
	return time.Duration(seconds) * time.Second
}

func retentionDuration(seconds int64) time.Duration {
	if seconds <= 0 {
		return 0
	}
	maximumDuration := time.Duration(1<<63 - 1)
	if seconds > int64(maximumDuration/time.Second) {
		return maximumDuration
	}
	return time.Duration(seconds) * time.Second
}
