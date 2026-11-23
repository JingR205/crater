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
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/raids-lab/crater/pkg/utils"
)

// CaptureProcessor turns one classified TaskExit into a local image and durable queue record.
type CaptureProcessor interface {
	Process(ctx context.Context, event ExitEvent, metadata *ContainerMetadata) (CaptureResult, error)
}

type directCaptureProcessor struct {
	capturer CaptureRunner
}

func (p directCaptureProcessor) Process(
	ctx context.Context,
	event ExitEvent,
	_ *ContainerMetadata,
) (CaptureResult, error) {
	return p.capturer.Capture(ctx, CaptureRequest{ContainerID: event.ContainerID, ExitedAt: event.ExitedAt})
}

// QueuedCaptureProcessorConfig defines production capture and durable coordination metadata.
type QueuedCaptureProcessorConfig struct {
	NodeName       string
	AgentVersion   string
	LocalRetention time.Duration
	Capturer       CaptureRunner
	Cleaner        LocalImageCleaner
	Eligibility    CandidateEligibility
	Resources      CaptureResourceGuard
	Queue          CaptureQueue
	Wake           func()
	Clock          func() time.Time
}

// QueuedCaptureProcessor captures only cache-eligible candidates and atomically queues the result.
type QueuedCaptureProcessor struct {
	nodeName       string
	agentVersion   string
	localRetention time.Duration
	capturer       CaptureRunner
	cleaner        LocalImageCleaner
	eligibility    CandidateEligibility
	resources      CaptureResourceGuard
	queue          CaptureQueue
	wake           func()
	now            func() time.Time
}

// NewQueuedCaptureProcessor validates all dependencies before automatic capture is enabled.
func NewQueuedCaptureProcessor(config *QueuedCaptureProcessorConfig) (*QueuedCaptureProcessor, error) {
	if config == nil || config.Capturer == nil || config.Cleaner == nil ||
		config.Eligibility == nil || config.Resources == nil || config.Queue == nil {
		return nil, fmt.Errorf("queued capture dependencies are required")
	}
	config.NodeName = strings.TrimSpace(config.NodeName)
	config.AgentVersion = strings.TrimSpace(config.AgentVersion)
	if config.NodeName == "" || config.LocalRetention <= 0 {
		return nil, fmt.Errorf("queued capture node and retention are required")
	}
	if config.Clock == nil {
		config.Clock = time.Now
	}
	if config.Wake == nil {
		config.Wake = func() {}
	}
	return &QueuedCaptureProcessor{
		nodeName: config.NodeName, agentVersion: config.AgentVersion,
		localRetention: config.LocalRetention, capturer: config.Capturer, cleaner: config.Cleaner,
		eligibility: config.Eligibility, resources: config.Resources,
		queue: config.Queue, wake: config.Wake, now: config.Clock,
	}, nil
}

func (p *QueuedCaptureProcessor) Process(
	ctx context.Context,
	event ExitEvent,
	metadata *ContainerMetadata,
) (CaptureResult, error) {
	if metadata == nil {
		return CaptureResult{}, fmt.Errorf("container metadata is required")
	}
	if event.ExitedAt.IsZero() {
		return CaptureResult{}, fmt.Errorf("task exit timestamp is required")
	}
	if event.ExitStatus > math.MaxInt32 {
		return CaptureResult{}, fmt.Errorf("task exit status exceeds the supported range")
	}
	if eligible, reason := p.eligibility.Eligible(metadata); !eligible {
		return CaptureResult{}, fmt.Errorf("pod cache rejected Snapshot candidate: %s", reason)
	}
	containerIDHash := utils.HashRuntimeContainerID(event.ContainerID)
	key := utils.CanonicalSnapshotEventKey(
		metadata.PodNamespace,
		metadata.PodUID,
		metadata.ContainerName,
		containerIDHash,
		event.ExitedAt,
	)
	if existing, err := p.queue.Get(key); err == nil {
		return CaptureResult{LocalReference: existing.Payload.LocalReference}, nil
	} else if !errors.Is(err, errQueueRecordMissing) {
		return CaptureResult{}, fmt.Errorf("check durable Snapshot queue: %w", err)
	}
	queued, err := p.queue.Len()
	if err != nil {
		return CaptureResult{}, fmt.Errorf("count durable Snapshot queue: %w", err)
	}
	if queued >= p.queue.Capacity() {
		return CaptureResult{}, ErrQueueFull
	}
	if err := p.resources.CheckBeforeCapture(ctx, metadata); err != nil {
		return CaptureResult{}, fmt.Errorf("snapshot resource policy rejected capture: %w", err)
	}

	result, err := p.capturer.Capture(ctx, CaptureRequest{
		ContainerID: event.ContainerID,
		ExitedAt:    event.ExitedAt,
	})
	if err != nil {
		if result.LocalReference == "" {
			return result, err
		}
		cleanupErr := p.cleaner.Remove(context.WithoutCancel(ctx), result.LocalReference)
		return result, errors.Join(err, cleanupErr)
	}
	if err := p.resources.CheckAfterCapture(); err != nil {
		cleanupErr := p.cleaner.Remove(context.WithoutCancel(ctx), result.LocalReference)
		return result, errors.Join(fmt.Errorf("snapshot resource policy rejected captured image: %w", err), cleanupErr)
	}
	capturedAt := p.now().UTC()
	record := &QueueRecord{
		Version: queueRecordVersion,
		Payload: SnapshotRegisterPayload{
			IdempotencyKey: key, NodeName: p.nodeName,
			Namespace: metadata.PodNamespace, PodName: metadata.PodName, PodUID: metadata.PodUID,
			ContainerName: metadata.ContainerName, ContainerIDHash: containerIDHash,
			LocalReference: result.LocalReference, ExitCode: int32(event.ExitStatus),
			ExitedAt: event.ExitedAt.UTC(), ObservedReason: string(ReasonCaptureCandidate),
			CapturedAt: capturedAt, AgentVersion: p.agentVersion,
		},
		NextAttemptAt: capturedAt,
		ExpiresAt:     capturedAt.Add(p.localRetention),
		UpdatedAt:     capturedAt,
	}
	if err := p.queue.Save(record); err != nil {
		cleanupErr := p.cleaner.Remove(context.WithoutCancel(ctx), result.LocalReference)
		return result, errors.Join(fmt.Errorf("persist local Snapshot queue: %w", err), cleanupErr)
	}
	p.wake()
	return result, nil
}
