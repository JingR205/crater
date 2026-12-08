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

package service

import (
	"testing"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"github.com/raids-lab/crater/dao/model"
)

//nolint:gocyclo // One flow verifies insert, expiry, upsert, and relisting together.
func TestSnapshotDaemonHeartbeatUpsertsAndTracksLiveness(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:snapshot_daemon_heartbeat?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.AutoMigrate(&model.SnapshotDaemonStatus{}); err != nil {
		t.Fatalf("migrate snapshot daemon status: %v", err)
	}
	service := NewSnapshotService(db, nil, nil, nil, "", "")
	now := time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC)
	service.clock = func() time.Time { return now }

	ack, err := service.Heartbeat(t.Context(), "dell-66", &SnapshotDaemonHeartbeatRequest{
		DaemonVersion: "v1", Mode: snapshotDaemonModeCapture,
	})
	if err != nil {
		t.Fatalf("record heartbeat: %v", err)
	}
	if !ack.LastHeartbeatAt.Equal(now) || ack.HeartbeatIntervalSeconds != 30 || ack.OfflineAfterSeconds != 90 {
		t.Fatalf("unexpected heartbeat acknowledgement: %+v", ack)
	}
	agents, err := service.AdminListDaemons(t.Context())
	if err != nil {
		t.Fatalf("list online Agent: %v", err)
	}
	if len(agents) != 1 || !agents[0].Online || agents[0].DaemonVersion != "v1" {
		t.Fatalf("unexpected online Agent: %+v", agents)
	}

	now = now.Add(SnapshotDaemonOfflineAfter)
	agents, err = service.AdminListDaemons(t.Context())
	if err != nil {
		t.Fatalf("list offline Agent: %v", err)
	}
	if len(agents) != 1 || agents[0].Online {
		t.Fatalf("Agent should be offline: %+v", agents)
	}

	if _, err := service.Heartbeat(t.Context(), "dell-66", &SnapshotDaemonHeartbeatRequest{
		DaemonVersion: "v2", Mode: snapshotDaemonModeObserve,
	}); err != nil {
		t.Fatalf("update heartbeat: %v", err)
	}
	var count int64
	if err := db.Model(&model.SnapshotDaemonStatus{}).Count(&count).Error; err != nil {
		t.Fatalf("count Agent rows: %v", err)
	}
	if count != 1 {
		t.Fatalf("Agent rows = %d, want 1", count)
	}
	agents, err = service.AdminListDaemons(t.Context())
	if err != nil {
		t.Fatalf("list updated Agent: %v", err)
	}
	if len(agents) != 1 || !agents[0].Online || agents[0].DaemonVersion != "v2" ||
		agents[0].Mode != snapshotDaemonModeObserve {
		t.Fatalf("unexpected updated Agent: %+v", agents)
	}
}

func TestSnapshotDaemonHeartbeatRejectsInvalidIdentity(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:snapshot_daemon_heartbeat_invalid?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	service := NewSnapshotService(db, nil, nil, nil, "", "")
	tests := []struct {
		name     string
		nodeName string
		request  *SnapshotDaemonHeartbeatRequest
	}{
		{name: "invalid node", nodeName: "INVALID_NODE", request: &SnapshotDaemonHeartbeatRequest{
			DaemonVersion: "v1", Mode: snapshotDaemonModeCapture,
		}},
		{name: "empty version", nodeName: "node-a", request: &SnapshotDaemonHeartbeatRequest{
			Mode: snapshotDaemonModeCapture,
		}},
		{name: "invalid mode", nodeName: "node-a", request: &SnapshotDaemonHeartbeatRequest{
			DaemonVersion: "v1", Mode: "invalid",
		}},
		{name: "missing request", nodeName: "node-a"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := service.Heartbeat(t.Context(), test.nodeName, test.request); err == nil {
				t.Fatal("invalid heartbeat was accepted")
			}
		})
	}
}
