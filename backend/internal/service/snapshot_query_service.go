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
	"errors"
	"math"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
)

const (
	defaultSnapshotPageSize = 20
	maximumSnapshotPageSize = 100
)

type SnapshotAccess struct {
	UserID          uint
	AccountID       uint
	IsPlatformAdmin bool
}

// SnapshotInfo deliberately omits the node-local image reference, idempotency key,
// and container ID hash from user-facing and administrator-facing APIs.
type SnapshotInfo struct {
	OperationID         string                 `json:"operationID"`
	UserID              uint                   `json:"userID"`
	Username            string                 `json:"username,omitempty"`
	ImageLink           string                 `json:"imageLink"`
	SourceJobName       *string                `json:"sourceJobName,omitempty"`
	SourceJobType       *model.JobType         `json:"sourceJobType,omitempty"`
	SourcePodName       *string                `json:"sourcePodName,omitempty"`
	SourceContainerName *string                `json:"sourceContainerName,omitempty"`
	SourceNodeName      *string                `json:"sourceNodeName,omitempty"`
	Trigger             *model.SnapshotTrigger `json:"trigger,omitempty"`
	Stage               model.SnapshotStage    `json:"stage,omitempty"`
	Status              model.BuildStatus      `json:"status"`
	ExitCode            *int32                 `json:"exitCode,omitempty"`
	TerminationReason   *string                `json:"terminationReason,omitempty"`
	FailureCode         *string                `json:"failureCode,omitempty"`
	FailureMessage      *string                `json:"failureMessage,omitempty"`
	PushAttempts        int                    `json:"pushAttempts"`
	Size                int64                  `json:"size"`
	ImageDigest         *string                `json:"imageDigest,omitempty"`
	CapturedAt          *time.Time             `json:"capturedAt,omitempty"`
	CompletedAt         *time.Time             `json:"completedAt,omitempty"`
	CreatedAt           time.Time              `json:"createdAt"`
	UpdatedAt           time.Time              `json:"updatedAt"`
}

type AdminSnapshotQuery struct {
	Page          int               `form:"page"`
	PageSize      int               `form:"pageSize"`
	UserID        uint              `form:"userID"`
	JobName       string            `form:"jobName"`
	NodeName      string            `form:"nodeName"`
	Status        model.BuildStatus `form:"status"`
	FailureCode   string            `form:"failureCode"`
	CreatedAfter  string            `form:"createdAfter"`
	CreatedBefore string            `form:"createdBefore"`
	createdAfter  *time.Time
	createdBefore *time.Time
}

type SnapshotPage struct {
	Items    []SnapshotInfo `json:"items"`
	Total    int64          `json:"total"`
	Page     int            `json:"page"`
	PageSize int            `json:"pageSize"`
}

func (s *SnapshotService) ListForJob(
	ctx context.Context,
	jobName string,
	access SnapshotAccess,
) ([]SnapshotInfo, error) {
	job, err := s.authorizeSnapshotJob(ctx, jobName, access)
	if err != nil {
		return nil, err
	}
	var operations []model.SnapshotOperation
	if err := s.db.WithContext(ctx).
		Preload("User").
		Where("build_source = ? AND source_job_name = ?", model.Snapshot, job.JobName).
		Order("created_at DESC").
		Find(&operations).Error; err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to list Snapshot operations")
	}
	return snapshotInfos(operations), nil
}

func (s *SnapshotService) GetForJob(
	ctx context.Context,
	jobName,
	operationID string,
	access SnapshotAccess,
) (*SnapshotInfo, error) {
	job, err := s.authorizeSnapshotJob(ctx, jobName, access)
	if err != nil {
		return nil, err
	}
	operationID = strings.TrimSpace(operationID)
	if operationID == "" {
		return nil, bizerr.BadRequest.MissingParameter.New("Snapshot operation ID is required")
	}
	var operation model.SnapshotOperation
	if err := s.db.WithContext(ctx).
		Preload("User").
		Where("build_source = ? AND source_job_name = ? AND image_pack_name = ?",
			model.Snapshot, job.JobName, operationID).
		First(&operation).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, bizerr.NotFound.DataBaseNotFound.Wrap(err, "Snapshot operation not found")
		}
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to read Snapshot operation")
	}
	info := snapshotInfo(&operation)
	return &info, nil
}

func (s *SnapshotService) AdminList(ctx context.Context, req *AdminSnapshotQuery) (*SnapshotPage, error) {
	if req == nil {
		return nil, bizerr.BadRequest.InvalidRequest.New("Snapshot query is required")
	}
	if err := normalizeAdminSnapshotQuery(req); err != nil {
		return nil, err
	}
	query := s.db.WithContext(ctx).Model(&model.SnapshotOperation{}).Where("build_source = ?", model.Snapshot)
	if req.UserID != 0 {
		query = query.Where("user_id = ?", req.UserID)
	}
	if req.JobName != "" {
		query = query.Where("source_job_name = ?", req.JobName)
	}
	if req.NodeName != "" {
		query = query.Where("source_node_name = ?", req.NodeName)
	}
	if req.Status != "" {
		query = query.Where("status = ?", req.Status)
	}
	if req.FailureCode != "" {
		query = query.Where("failure_code = ?", req.FailureCode)
	}
	if req.createdAfter != nil {
		query = query.Where("created_at >= ?", *req.createdAfter)
	}
	if req.createdBefore != nil {
		query = query.Where("created_at <= ?", *req.createdBefore)
	}
	var total int64
	if err := query.Count(&total).Error; err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to count Snapshot operations")
	}
	var operations []model.SnapshotOperation
	offset := (req.Page - 1) * req.PageSize
	if err := query.Preload("User").Order("created_at DESC").
		Offset(offset).Limit(req.PageSize).Find(&operations).Error; err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to list Snapshot operations")
	}
	return &SnapshotPage{
		Items: snapshotInfos(operations), Total: total, Page: req.Page, PageSize: req.PageSize,
	}, nil
}

func (s *SnapshotService) authorizeSnapshotJob(
	ctx context.Context,
	jobName string,
	access SnapshotAccess,
) (*model.Job, error) {
	jobName = strings.TrimSpace(jobName)
	if jobName == "" || access.UserID == 0 {
		return nil, bizerr.BadRequest.ParameterError.New("Snapshot job and user are required")
	}
	query := s.db.WithContext(ctx).Where("job_name = ?", jobName)
	if !access.IsPlatformAdmin {
		query = query.Where("user_id = ? AND account_id = ?", access.UserID, access.AccountID)
	}
	var job model.Job
	if err := query.First(&job).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, bizerr.NotFound.DataBaseNotFound.Wrap(err, "source job not found")
		}
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to authorize source job")
	}
	return &job, nil
}

func normalizeAdminSnapshotQuery(req *AdminSnapshotQuery) error {
	req.JobName = strings.TrimSpace(req.JobName)
	req.NodeName = strings.TrimSpace(req.NodeName)
	req.FailureCode = strings.TrimSpace(req.FailureCode)
	req.CreatedAfter = strings.TrimSpace(req.CreatedAfter)
	req.CreatedBefore = strings.TrimSpace(req.CreatedBefore)
	if req.Page <= 0 {
		req.Page = 1
	}
	if req.PageSize <= 0 {
		req.PageSize = defaultSnapshotPageSize
	}
	if req.PageSize > maximumSnapshotPageSize {
		req.PageSize = maximumSnapshotPageSize
	}
	if req.Page > math.MaxInt/req.PageSize {
		return bizerr.BadRequest.ParameterError.New("Snapshot page is too large")
	}
	if req.Status != "" && !knownBuildStatus(req.Status) {
		return bizerr.BadRequest.ParameterError.New("Snapshot status is invalid")
	}
	var err error
	if req.CreatedAfter != "" {
		req.createdAfter, err = parseSnapshotQueryTime(req.CreatedAfter)
		if err != nil {
			return err
		}
	}
	if req.CreatedBefore != "" {
		req.createdBefore, err = parseSnapshotQueryTime(req.CreatedBefore)
		if err != nil {
			return err
		}
	}
	if req.createdAfter != nil && req.createdBefore != nil && req.createdAfter.After(*req.createdBefore) {
		return bizerr.BadRequest.ParameterError.New("Snapshot createdAfter must not be later than createdBefore")
	}
	return nil
}

func parseSnapshotQueryTime(value string) (*time.Time, error) {
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return nil, bizerr.BadRequest.ParameterError.Wrap(err, "Snapshot time must use RFC3339")
	}
	parsed = parsed.UTC()
	return &parsed, nil
}

func knownBuildStatus(status model.BuildStatus) bool {
	switch status {
	case model.BuildJobInitial, model.BuildJobPending, model.BuildJobRunning,
		model.BuildJobFinished, model.BuildJobFailed, model.BuildJobCanceled:
		return true
	default:
		return false
	}
}

func snapshotInfos(operations []model.SnapshotOperation) []SnapshotInfo {
	items := make([]SnapshotInfo, 0, len(operations))
	for i := range operations {
		items = append(items, snapshotInfo(&operations[i]))
	}
	return items
}

func snapshotInfo(operation *model.SnapshotOperation) SnapshotInfo {
	return SnapshotInfo{
		OperationID: operation.ImagePackName, UserID: operation.UserID, Username: operation.User.Name,
		ImageLink: operation.ImageLink, SourceJobName: operation.SourceJobName,
		SourceJobType: operation.SourceJobType, SourcePodName: operation.SourcePodName,
		SourceContainerName: operation.SourceContainerName, SourceNodeName: operation.SourceNodeName,
		Trigger: operation.SnapshotTrigger, Stage: snapshotOperationStage(operation), Status: operation.Status,
		ExitCode: operation.ExitCode, TerminationReason: operation.TerminationReason,
		FailureCode: operation.FailureCode, FailureMessage: operation.FailureMessage,
		PushAttempts: operation.PushAttempts, Size: operation.Size, ImageDigest: operation.ImageDigest,
		CapturedAt: operation.CapturedAt, CompletedAt: operation.CompletedAt,
		CreatedAt: operation.CreatedAt, UpdatedAt: operation.UpdatedAt,
	}
}
