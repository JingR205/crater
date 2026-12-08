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
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"
)

type heartbeatBackendStub struct {
	calls   int
	payload SnapshotDaemonHeartbeatPayload
	called  chan struct{}
}

func (s *heartbeatBackendStub) Heartbeat(
	_ context.Context,
	nodeName string,
	payload *SnapshotDaemonHeartbeatPayload,
) (*SnapshotDaemonHeartbeatAcknowledgement, error) {
	s.calls++
	if nodeName != "dell-66" || payload == nil {
		return nil, fmt.Errorf("unexpected heartbeat identity")
	}
	s.payload = *payload
	select {
	case s.called <- struct{}{}:
	default:
	}
	if s.calls == 1 {
		return nil, fmt.Errorf("temporary Backend failure")
	}
	return &SnapshotDaemonHeartbeatAcknowledgement{
		LastHeartbeatAt: time.Now(), HeartbeatIntervalSeconds: 30, OfflineAfterSeconds: 90,
	}, nil
}

func TestHeartbeatReporterSendsImmediatelyAndSurvivesFailure(t *testing.T) {
	backend := &heartbeatBackendStub{called: make(chan struct{}, 4)}
	reporter, err := NewHeartbeatReporter(&HeartbeatReporterConfig{
		Backend: backend, NodeName: "dell-66", DaemonVersion: "v1", Mode: ModeCapture,
		Interval: 5 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewHeartbeatReporter() error = %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- reporter.Run(ctx) }()
	for range 2 {
		select {
		case <-backend.called:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for heartbeat")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if backend.calls < 2 || backend.payload.DaemonVersion != "v1" || backend.payload.Mode != string(ModeCapture) {
		t.Fatalf("unexpected heartbeat calls: %d, payload: %#v", backend.calls, backend.payload)
	}
}

func TestHeartbeatReporterRejectsInvalidConfiguration(t *testing.T) {
	backend := &heartbeatBackendStub{called: make(chan struct{}, 1)}
	tests := []HeartbeatReporterConfig{
		{},
		{Backend: backend, DaemonVersion: "v1", Mode: ModeCapture, Interval: time.Second},
		{Backend: backend, NodeName: "node-a", DaemonVersion: "v1", Mode: Mode("invalid"), Interval: time.Second},
		{Backend: backend, NodeName: "node-a", DaemonVersion: "v1", Mode: ModeCapture},
	}
	for i := range tests {
		if _, err := NewHeartbeatReporter(&tests[i]); err == nil {
			t.Fatalf("invalid heartbeat config %d was accepted", i)
		}
	}
}
