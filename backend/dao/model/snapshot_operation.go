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

import (
	"time"

	"gorm.io/datatypes"
	"gorm.io/gorm"
)

// SnapshotOperation stores automatic Snapshot state separately from image-build records.
// Completed records are bounded by the retention policy enforced by the cleanup job.
type SnapshotOperation struct {
	gorm.Model
	UserID                uint
	User                  User
	ImagePackName         string                       `gorm:"uniqueIndex;type:varchar(128);not null;comment:Snapshot push Job 名称"`
	ImageLink             string                       `gorm:"type:varchar(512);not null;comment:Snapshot 镜像链接"`
	NameSpace             string                       `gorm:"type:varchar(128);not null;comment:工作负载命名空间"`
	Status                BuildStatus                  `gorm:"not null;index:idx_snapshot_operations_retention,priority:1;comment:Snapshot 状态"`
	Description           *string                      `gorm:"type:varchar(512);comment:描述"`
	Size                  int64                        `gorm:"type:bigint;default:0;comment:镜像大小"`
	BuildSource           BuildSource                  `gorm:"type:varchar(32);not null;default:Snapshot;comment:构建来源"`
	Tags                  datatypes.JSONType[[]string] `gorm:"null;comment:镜像标签"`
	Archs                 datatypes.JSONType[[]string] `gorm:"null;comment:镜像架构"`
	SourceJobName         *string                      `gorm:"type:varchar(128);comment:来源作业名称"`
	SourceJobUID          *string                      `gorm:"type:varchar(64);comment:来源作业 UID"`
	SourceJobType         *JobType                     `gorm:"type:varchar(32);comment:来源作业类型"`
	SourcePodName         *string                      `gorm:"type:varchar(253);comment:来源 Pod 名称"`
	SourcePodUID          *string                      `gorm:"type:varchar(64);comment:来源 Pod UID"`
	SourceContainerName   *string                      `gorm:"type:varchar(128);comment:来源容器名称"`
	SourceContainerIDHash *string                      `gorm:"type:char(64);comment:来源容器 ID 哈希"`
	SourceNodeName        *string                      `gorm:"type:varchar(253);comment:来源节点名称"`
	SnapshotTrigger       *SnapshotTrigger             `gorm:"type:varchar(32);comment:Snapshot 触发方式"`
	SnapshotStage         *SnapshotStage               `gorm:"type:varchar(32);comment:Snapshot 当前阶段"`
	ExitCode              *int32                       `gorm:"comment:来源容器退出码"`
	TerminationReason     *string                      `gorm:"type:varchar(128);comment:来源容器终止原因"`
	FailureCode           *string                      `gorm:"type:varchar(64);comment:Snapshot 稳定失败码"`
	FailureMessage        *string                      `gorm:"type:text;comment:脱敏失败说明"`
	IdempotencyKey        *string                      `gorm:"uniqueIndex;type:char(64);comment:Snapshot 规范事件幂等键"`
	LocalReference        *string                      `gorm:"type:varchar(512);comment:节点本地镜像引用"`
	PushAttempts          int                          `gorm:"default:0;comment:Snapshot push 尝试次数"`
	CapturedAt            *time.Time                   `gorm:"comment:本地捕获完成时间"`
	CompletedAt           *time.Time                   `gorm:"index:idx_snapshot_operations_retention,priority:2;comment:最终完成时间"`
	ImageDigest           *string                      `gorm:"type:varchar(128);comment:Snapshot 镜像摘要"`
}
