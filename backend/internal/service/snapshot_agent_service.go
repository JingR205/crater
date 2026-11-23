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
	SnapshotAgentHeartbeatInterval = 30 * time.Second
	SnapshotAgentOfflineAfter      = 90 * time.Second

	snapshotAgentModeObserve = "observe"
	snapshotAgentModeCapture = "capture"
	maximumAgentVersionBytes = 64
)

type SnapshotAgentHeartbeatRequest struct {
	AgentVersion string `json:"agentVersion" binding:"required,max=64"`
	Mode         string `json:"mode" binding:"required,oneof=observe capture"`
}

type SnapshotAgentHeartbeatAcknowledgement struct {
	LastHeartbeatAt          time.Time `json:"lastHeartbeatAt"`
	HeartbeatIntervalSeconds int64     `json:"heartbeatIntervalSeconds"`
	OfflineAfterSeconds      int64     `json:"offlineAfterSeconds"`
}

type SnapshotAgentInfo struct {
	NodeName        string    `json:"nodeName"`
	AgentVersion    string    `json:"agentVersion"`
	Mode            string    `json:"mode"`
	LastHeartbeatAt time.Time `json:"lastHeartbeatAt"`
	Online          bool      `json:"online"`
}

func (s *SnapshotService) Heartbeat(
	ctx context.Context,
	nodeName string,
	req *SnapshotAgentHeartbeatRequest,
) (*SnapshotAgentHeartbeatAcknowledgement, error) {
	nodeName = strings.TrimSpace(nodeName)
	if problems := validation.IsDNS1123Subdomain(nodeName); len(problems) != 0 {
		return nil, bizerr.BadRequest.ParameterError.New("snapshot Agent node name is invalid")
	}
	if req == nil {
		return nil, bizerr.BadRequest.InvalidRequest.New("snapshot Agent heartbeat is required")
	}
	agentVersion := strings.TrimSpace(req.AgentVersion)
	if agentVersion == "" || len(agentVersion) > maximumAgentVersionBytes {
		return nil, bizerr.BadRequest.ParameterError.New("snapshot Agent version is invalid")
	}
	mode := strings.TrimSpace(req.Mode)
	if mode != snapshotAgentModeObserve && mode != snapshotAgentModeCapture {
		return nil, bizerr.BadRequest.ParameterError.New("snapshot Agent mode is invalid")
	}

	now := s.clock().UTC()
	status := model.SnapshotAgentStatus{
		NodeName: nodeName, AgentVersion: agentVersion, Mode: mode, LastHeartbeatAt: now,
	}
	updates := map[string]any{
		"agent_version":     agentVersion,
		"mode":              mode,
		"last_heartbeat_at": now,
		"updated_at":        now,
	}
	if err := s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "node_name"}},
		DoUpdates: clause.Assignments(updates),
	}).Create(&status).Error; err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to store snapshot Agent heartbeat")
	}
	return &SnapshotAgentHeartbeatAcknowledgement{
		LastHeartbeatAt:          now,
		HeartbeatIntervalSeconds: int64(SnapshotAgentHeartbeatInterval / time.Second),
		OfflineAfterSeconds:      int64(SnapshotAgentOfflineAfter / time.Second),
	}, nil
}

func (s *SnapshotService) AdminListAgents(ctx context.Context) ([]SnapshotAgentInfo, error) {
	var statuses []model.SnapshotAgentStatus
	if err := s.db.WithContext(ctx).Order("node_name ASC").Find(&statuses).Error; err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to list snapshot Agents")
	}
	now := s.clock().UTC()
	result := make([]SnapshotAgentInfo, 0, len(statuses))
	for i := range statuses {
		lastHeartbeat := statuses[i].LastHeartbeatAt.UTC()
		result = append(result, SnapshotAgentInfo{
			NodeName: statuses[i].NodeName, AgentVersion: statuses[i].AgentVersion,
			Mode: statuses[i].Mode, LastHeartbeatAt: lastHeartbeat,
			Online: !lastHeartbeat.IsZero() && now.Sub(lastHeartbeat) < SnapshotAgentOfflineAfter,
		})
	}
	return result, nil
}
