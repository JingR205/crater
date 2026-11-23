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

package model

import "time"

// SnapshotAgentStatus stores the latest Backend-observed heartbeat for one node Agent.
type SnapshotAgentStatus struct {
	NodeName        string    `gorm:"primaryKey;type:varchar(253);comment:Snapshot Agent 节点名称"`
	AgentVersion    string    `gorm:"type:varchar(64);not null;comment:Snapshot Agent 版本"`
	Mode            string    `gorm:"type:varchar(16);not null;comment:Snapshot Agent 运行模式"`
	LastHeartbeatAt time.Time `gorm:"not null;index;comment:Backend 收到最近心跳的时间"`
	CreatedAt       time.Time
	UpdatedAt       time.Time
}
