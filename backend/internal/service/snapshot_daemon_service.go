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
	"context"
	"strings"
	"time"

	"gorm.io/gorm/clause"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
)

const (
	SnapshotDaemonHeartbeatInterval = 30 * time.Second
	SnapshotDaemonOfflineAfter      = 90 * time.Second

	snapshotDaemonModeObserve = "observe"
	snapshotDaemonModeCapture = "capture"
	maximumDaemonVersionBytes = 64
)

type SnapshotDaemonHeartbeatRequest struct {
	DaemonVersion string `json:"daemonVersion" binding:"required,max=64"`
	Mode          string `json:"mode" binding:"required,oneof=observe capture"`
}

type SnapshotDaemonHeartbeatAcknowledgement struct {
	LastHeartbeatAt          time.Time `json:"lastHeartbeatAt"`
	HeartbeatIntervalSeconds int64     `json:"heartbeatIntervalSeconds"`
	OfflineAfterSeconds      int64     `json:"offlineAfterSeconds"`
}

type SnapshotDaemonInfo struct {
	NodeName        string    `json:"nodeName"`
	DaemonVersion   string    `json:"daemonVersion"`
	Mode            string    `json:"mode"`
	LastHeartbeatAt time.Time `json:"lastHeartbeatAt"`
	Online          bool      `json:"online"`
}

func (s *SnapshotService) Heartbeat(
	ctx context.Context,
	nodeName string,
	req *SnapshotDaemonHeartbeatRequest,
) (*SnapshotDaemonHeartbeatAcknowledgement, error) {
	nodeName = strings.TrimSpace(nodeName)
	if problems := validation.IsDNS1123Subdomain(nodeName); len(problems) != 0 {
		return nil, bizerr.BadRequest.ParameterError.New("snapshot daemon node name is invalid")
	}
	if req == nil {
		return nil, bizerr.BadRequest.InvalidRequest.New("snapshot daemon heartbeat is required")
	}
	daemonVersion := strings.TrimSpace(req.DaemonVersion)
	if daemonVersion == "" || len(daemonVersion) > maximumDaemonVersionBytes {
		return nil, bizerr.BadRequest.ParameterError.New("snapshot daemon version is invalid")
	}
	mode := strings.TrimSpace(req.Mode)
	if mode != snapshotDaemonModeObserve && mode != snapshotDaemonModeCapture {
		return nil, bizerr.BadRequest.ParameterError.New("snapshot daemon mode is invalid")
	}

	now := s.clock().UTC()
	status := model.SnapshotDaemonStatus{
		NodeName: nodeName, DaemonVersion: daemonVersion, Mode: mode, LastHeartbeatAt: now,
	}
	updates := map[string]any{
		"daemon_version":    daemonVersion,
		"mode":              mode,
		"last_heartbeat_at": now,
		"updated_at":        now,
	}
	if err := s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "node_name"}},
		DoUpdates: clause.Assignments(updates),
	}).Create(&status).Error; err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to store snapshot daemon heartbeat")
	}
	return &SnapshotDaemonHeartbeatAcknowledgement{
		LastHeartbeatAt:          now,
		HeartbeatIntervalSeconds: int64(SnapshotDaemonHeartbeatInterval / time.Second),
		OfflineAfterSeconds:      int64(SnapshotDaemonOfflineAfter / time.Second),
	}, nil
}

func (s *SnapshotService) AdminListDaemons(ctx context.Context) ([]SnapshotDaemonInfo, error) {
	var statuses []model.SnapshotDaemonStatus
	if err := s.db.WithContext(ctx).Order("node_name ASC").Find(&statuses).Error; err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to list snapshot daemons")
	}
	now := s.clock().UTC()
	result := make([]SnapshotDaemonInfo, 0, len(statuses))
	for i := range statuses {
		lastHeartbeat := statuses[i].LastHeartbeatAt.UTC()
		result = append(result, SnapshotDaemonInfo{
			NodeName: statuses[i].NodeName, DaemonVersion: statuses[i].DaemonVersion,
			Mode: statuses[i].Mode, LastHeartbeatAt: lastHeartbeat,
			Online: !lastHeartbeat.IsZero() && now.Sub(lastHeartbeat) < SnapshotDaemonOfflineAfter,
		})
	}
	return result, nil
}
