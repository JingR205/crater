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
	"strings"
	"time"
)

type HeartbeatReporterConfig struct {
	Backend       SnapshotHeartbeatBackend
	NodeName      string
	DaemonVersion string
	Mode          Mode
	Interval      time.Duration
	Logger        *slog.Logger
}

// HeartbeatReporter periodically reports Agent liveness without polling Pods or containers.
type HeartbeatReporter struct {
	backend       SnapshotHeartbeatBackend
	nodeName      string
	daemonVersion string
	mode          Mode
	interval      time.Duration
	logger        *slog.Logger
}

func NewHeartbeatReporter(config *HeartbeatReporterConfig) (*HeartbeatReporter, error) {
	if config == nil || config.Backend == nil {
		return nil, fmt.Errorf("heartbeat Backend is required")
	}
	config.NodeName = strings.TrimSpace(config.NodeName)
	config.DaemonVersion = strings.TrimSpace(config.DaemonVersion)
	if config.NodeName == "" || config.DaemonVersion == "" {
		return nil, fmt.Errorf("heartbeat node and Agent version are required")
	}
	if config.Mode != ModeObserve && config.Mode != ModeCapture {
		return nil, fmt.Errorf("heartbeat Agent mode is invalid")
	}
	if config.Interval <= 0 {
		return nil, fmt.Errorf("heartbeat interval must be positive")
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	return &HeartbeatReporter{
		backend: config.Backend, nodeName: config.NodeName, daemonVersion: config.DaemonVersion,
		mode: config.Mode, interval: config.Interval, logger: config.Logger,
	}, nil
}

// Run sends one heartbeat immediately and then at the configured interval until cancellation.
func (r *HeartbeatReporter) Run(ctx context.Context) error {
	r.send(ctx)
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			r.send(ctx)
		}
	}
}

func (r *HeartbeatReporter) send(ctx context.Context) {
	acknowledgement, err := r.backend.Heartbeat(ctx, r.nodeName, &SnapshotDaemonHeartbeatPayload{
		DaemonVersion: r.daemonVersion,
		Mode:          string(r.mode),
	})
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, context.Canceled) {
			r.logger.Warn("snapshot daemon heartbeat failed", "error", sanitizeError(err))
		}
		return
	}
	r.logger.Debug("snapshot daemon heartbeat acknowledged",
		"last_heartbeat_at", acknowledgement.LastHeartbeatAt.UTC().Format(time.RFC3339Nano),
	)
}
