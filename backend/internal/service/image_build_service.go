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
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
	"github.com/raids-lab/crater/pkg/imageregistry"
)

type imageMetadataResolver interface {
	GetImageMetadata(ctx context.Context, fullImageName string) (imageregistry.ImageMetadata, error)
}

type ImageBuildService struct {
	db            *gorm.DB
	imageRegistry imageMetadataResolver
	now           func() time.Time
}

const (
	snapshotFailureRegistryPushCode    = "RegistryPushFailed"
	snapshotFailureRegistryPushMessage = "snapshot image push Job failed"
)

func NewImageBuildService(db *gorm.DB, imageRegistry imageMetadataResolver) *ImageBuildService {
	return &ImageBuildService{db: db, imageRegistry: imageRegistry, now: time.Now}
}

// Finalize creates the selectable Image record before marking the build operation finished.
// Automatic Snapshot state is stored in snapshot_operations. Kaniko remains the build-job
// record used by the existing image reconciler, but it no longer carries Snapshot fields.
func (s *ImageBuildService) Finalize(ctx context.Context, imagePackName string) (*model.Image, error) {
	imagePackName = strings.TrimSpace(imagePackName)
	if imagePackName == "" {
		return nil, bizerr.BadRequest.ParameterError.New("image pack name is required")
	}

	var snapshot model.SnapshotOperation
	snapshotErr := s.db.WithContext(ctx).Where("image_pack_name = ?", imagePackName).First(&snapshot).Error
	if snapshotErr == nil {
		return s.finalizeSnapshot(ctx, imagePackName)
	}
	if !errors.Is(snapshotErr, gorm.ErrRecordNotFound) {
		return nil, bizerr.Internal.DatabaseError.Wrap(snapshotErr, "failed to load snapshot operation")
	}

	var build model.Kaniko
	if err := s.db.WithContext(ctx).Where("image_pack_name = ?", imagePackName).First(&build).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, bizerr.NotFound.DataBaseNotFound.Wrap(err, "image build operation not found")
		}
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to load image build operation")
	}
	return s.finalizeBuild(ctx, &build)
}

func (s *ImageBuildService) finalizeBuild(ctx context.Context, operation *model.Kaniko) (*model.Image, error) {
	var existing model.Image
	err := s.db.WithContext(ctx).Unscoped().Where("image_pack_name = ?", operation.ImagePackName).First(&existing).Error
	if err == nil {
		if err := s.completeBuildOperation(ctx, operation, existing.Size); err != nil {
			return nil, err
		}
		return &existing, nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to check finalized image")
	}
	metadata, err := s.imageRegistry.GetImageMetadata(ctx, operation.ImageLink)
	if err != nil {
		return nil, bizerr.Internal.ThirdPartyApiError.Wrap(err, "failed to inspect image in registry")
	}
	var finalized model.Image
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current model.Kaniko
		if err := tx.Where("image_pack_name = ?", operation.ImagePackName).First(&current).Error; err != nil {
			return err
		}
		candidate := imageFromBuildOperation(&current, metadata.Size)
		conflict := clause.OnConflict{
			Columns:   []clause.Column{{Name: "image_pack_name"}},
			DoNothing: true,
		}
		if err := tx.Clauses(conflict).Create(candidate).Error; err != nil {
			return err
		}
		if err := tx.Unscoped().Where("image_pack_name = ?", operation.ImagePackName).First(&finalized).Error; err != nil {
			return err
		}
		return completeBuildOperationWithDB(tx, &current, finalized.Size)
	})
	if err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to finalize image build operation")
	}
	return &finalized, nil
}

func (s *ImageBuildService) finalizeSnapshot(ctx context.Context, imagePackName string) (*model.Image, error) {
	operation, err := s.loadSnapshotOperation(ctx, imagePackName)
	if err != nil {
		return nil, err
	}
	if err := validateSnapshotFinalizeTransition(operation); err != nil {
		return nil, err
	}
	var existing model.Image
	err = s.db.WithContext(ctx).Unscoped().Where("image_pack_name = ?", imagePackName).First(&existing).Error
	if err == nil {
		if err := s.completeSnapshotOperation(ctx, operation, existing.Size, valueOrEmpty(operation.ImageDigest)); err != nil {
			return nil, err
		}
		return &existing, nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to check finalized Snapshot image")
	}
	if err := s.markSnapshotFinalizing(ctx, operation); err != nil {
		return nil, err
	}
	metadata, err := s.imageRegistry.GetImageMetadata(ctx, operation.ImageLink)
	if err != nil {
		return nil, bizerr.Internal.ThirdPartyApiError.Wrap(err, "failed to inspect Snapshot image in registry")
	}
	var finalized model.Image
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current model.SnapshotOperation
		if err := tx.Where("image_pack_name = ?", imagePackName).First(&current).Error; err != nil {
			return err
		}
		if err := validateSnapshotFinalizeTransition(&current); err != nil {
			return err
		}
		candidate := imageFromSnapshotOperation(&current, metadata.Size)
		// images.image_pack_name has a unique index (including soft-deleted rows),
		// so OnConflict DoNothing + Unscoped lookup keeps finalization idempotent
		// without resurrecting user-deleted images.
		conflict := clause.OnConflict{
			Columns:   []clause.Column{{Name: "image_pack_name"}},
			DoNothing: true,
		}
		if err := tx.Clauses(conflict).Create(candidate).Error; err != nil {
			return err
		}
		if err := tx.Unscoped().Where("image_pack_name = ?", imagePackName).First(&finalized).Error; err != nil {
			return err
		}
		return s.completeSnapshotOperationWithDB(tx, &current, finalized.Size, metadata.Digest)
	})
	if err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to finalize Snapshot operation")
	}
	return &finalized, nil
}

func (s *ImageBuildService) MarkSnapshotPushFailed(ctx context.Context, imagePackName string) error {
	imagePackName = strings.TrimSpace(imagePackName)
	if imagePackName == "" {
		return bizerr.BadRequest.ParameterError.New("image pack name is required")
	}
	var operation model.SnapshotOperation
	if err := s.db.WithContext(ctx).Where("image_pack_name = ?", imagePackName).First(&operation).Error; err != nil {
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return bizerr.Internal.DatabaseError.Wrap(err, "failed to load snapshot operation")
		}
		return s.markLegacySnapshotPushFailed(ctx, imagePackName)
	}
	if !model.CanTransitionSnapshotBuildStatus(operation.Status, model.BuildJobFailed) {
		return bizerr.Conflict.ResourceStatusError.New(
			"snapshot build operation cannot transition from " + string(operation.Status) + " to Failed",
		)
	}
	if err := s.db.WithContext(ctx).Model(&model.SnapshotOperation{}).Where("id = ?", operation.ID).Updates(map[string]any{
		"status": model.BuildJobFailed, "failure_code": snapshotFailureRegistryPushCode,
		"failure_message": snapshotFailureRegistryPushMessage,
	}).Error; err != nil {
		return bizerr.Internal.DatabaseError.Wrap(err, "failed to mark snapshot push as failed")
	}
	return nil
}

// RecordSnapshotPushAttempts monotonically persists the number of Pods started by a Snapshot push Job.
func (s *ImageBuildService) RecordSnapshotPushAttempts(ctx context.Context, imagePackName string, attempts int32) error {
	imagePackName = strings.TrimSpace(imagePackName)
	if imagePackName == "" {
		return bizerr.BadRequest.ParameterError.New("image pack name is required")
	}
	if attempts <= 0 {
		return nil
	}
	result := s.db.WithContext(ctx).Model(&model.SnapshotOperation{}).
		Where("image_pack_name = ?", imagePackName).
		UpdateColumn("push_attempts", gorm.Expr("CASE WHEN push_attempts < ? THEN ? ELSE push_attempts END", attempts, attempts))
	if result.Error != nil {
		return bizerr.Internal.DatabaseError.Wrap(result.Error, "failed to record snapshot push attempts")
	}
	if result.RowsAffected == 0 {
		var legacy model.Kaniko
		query := s.db.WithContext(ctx).Where(
			"image_pack_name = ? AND build_source = ?", imagePackName, model.Snapshot,
		)
		if err := query.First(&legacy).Error; err == nil {
			return nil
		}
		return bizerr.NotFound.DataBaseNotFound.New("snapshot operation not found")
	}
	return nil
}

func (s *ImageBuildService) loadSnapshotOperation(ctx context.Context, imagePackName string) (*model.SnapshotOperation, error) {
	var operation model.SnapshotOperation
	if err := s.db.WithContext(ctx).Where("image_pack_name = ?", imagePackName).First(&operation).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, bizerr.NotFound.DataBaseNotFound.Wrap(err, "snapshot operation not found")
		}
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to load snapshot operation")
	}
	return &operation, nil
}

func (s *ImageBuildService) markLegacySnapshotPushFailed(ctx context.Context, imagePackName string) error {
	var operation model.Kaniko
	if err := s.db.WithContext(ctx).
		Where("image_pack_name = ? AND build_source = ?", imagePackName, model.Snapshot).
		First(&operation).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return bizerr.NotFound.DataBaseNotFound.Wrap(err, "snapshot operation not found")
		}
		return bizerr.Internal.DatabaseError.Wrap(err, "failed to load legacy Snapshot operation")
	}
	if !model.CanTransitionSnapshotBuildStatus(operation.Status, model.BuildJobFailed) {
		return bizerr.Conflict.ResourceStatusError.New(
			"snapshot build operation cannot transition from " + string(operation.Status) + " to Failed",
		)
	}
	return s.db.WithContext(ctx).Model(&model.Kaniko{}).Where("id = ?", operation.ID).
		Update("status", model.BuildJobFailed).Error
}

func (s *ImageBuildService) markSnapshotFinalizing(ctx context.Context, operation *model.SnapshotOperation) error {
	if operation.Status == model.BuildJobFinished {
		return nil
	}
	stage := snapshotOperationStage(operation)
	if !stage.CanTransitionTo(model.SnapshotStageFinalizing) ||
		!model.CanTransitionSnapshotBuildStatus(operation.Status, model.BuildJobRunning) {
		return bizerr.Conflict.ResourceStatusError.New("snapshot build operation cannot enter Finalizing")
	}
	if err := s.db.WithContext(ctx).Model(&model.SnapshotOperation{}).Where("id = ?", operation.ID).Updates(map[string]any{
		"status": model.BuildJobRunning, "snapshot_stage": model.SnapshotStageFinalizing,
	}).Error; err != nil {
		return bizerr.Internal.DatabaseError.Wrap(err, "failed to mark snapshot operation as finalizing")
	}
	operation.Status = model.BuildJobRunning
	finalizing := model.SnapshotStageFinalizing
	operation.SnapshotStage = &finalizing
	return nil
}

func (s *ImageBuildService) completeSnapshotOperation(
	ctx context.Context, operation *model.SnapshotOperation, size int64, digest string,
) error {
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current model.SnapshotOperation
		if err := tx.First(&current, operation.ID).Error; err != nil {
			return err
		}
		if err := validateSnapshotFinalizeTransition(&current); err != nil {
			return err
		}
		return s.completeSnapshotOperationWithDB(tx, &current, size, digest)
	}); err != nil {
		if errors.Is(err, bizerr.Conflict.Base) {
			return err
		}
		return bizerr.Internal.DatabaseError.Wrap(err, "failed to complete Snapshot operation")
	}
	return nil
}

func (s *ImageBuildService) completeSnapshotOperationWithDB(
	db *gorm.DB, operation *model.SnapshotOperation, size int64, digest string,
) error {
	updates := map[string]any{"size": size, "status": model.BuildJobFinished, "snapshot_stage": model.SnapshotStageCompleted}
	if strings.TrimSpace(digest) != "" {
		updates["image_digest"] = strings.TrimSpace(digest)
	}
	if operation.CompletedAt == nil {
		updates["completed_at"] = s.now().UTC()
	}
	return db.Model(&model.SnapshotOperation{}).Where("id = ?", operation.ID).Updates(updates).Error
}

func validateSnapshotFinalizeTransition(operation *model.SnapshotOperation) error {
	if model.CanTransitionSnapshotBuildStatus(operation.Status, model.BuildJobFinished) {
		return nil
	}
	return bizerr.Conflict.ResourceStatusError.New(
		"snapshot build operation cannot transition from " + string(operation.Status) + " to Finished",
	)
}

func (s *ImageBuildService) completeBuildOperation(ctx context.Context, operation *model.Kaniko, size int64) error {
	return s.db.WithContext(ctx).Model(&model.Kaniko{}).Where("id = ?", operation.ID).Updates(map[string]any{
		"size": size, "status": model.BuildJobFinished,
	}).Error
}

func completeBuildOperationWithDB(db *gorm.DB, operation *model.Kaniko, size int64) error {
	return db.Model(&model.Kaniko{}).Where("id = ?", operation.ID).Updates(map[string]any{
		"size": size, "status": model.BuildJobFinished,
	}).Error
}

func imageFromBuildOperation(operation *model.Kaniko, size int64) *model.Image {
	imagePackName := operation.ImagePackName
	taskType := model.JobTypeCustom
	if operation.BuildSource == model.Snapshot {
		taskType = model.JobTypeJupyter
	}
	return &model.Image{
		UserID: operation.UserID, ImageLink: operation.ImageLink, ImagePackName: &imagePackName,
		Description: operation.Description, IsPublic: false, TaskType: taskType,
		ImageSource: model.ImageCreateType, Size: size, Tags: operation.Tags, Archs: operation.Archs,
	}
}

func imageFromSnapshotOperation(operation *model.SnapshotOperation, size int64) *model.Image {
	imagePackName := operation.ImagePackName
	return &model.Image{
		UserID: operation.UserID, ImageLink: operation.ImageLink, ImagePackName: &imagePackName,
		Description: operation.Description, IsPublic: false, TaskType: imageTaskType(operation),
		ImageSource: model.ImageCreateType, Size: size, Tags: operation.Tags, Archs: operation.Archs,
	}
}

func imageTaskType(operation *model.SnapshotOperation) model.JobType {
	if operation.SourceJobType != nil && *operation.SourceJobType != "" {
		return *operation.SourceJobType
	}
	return model.JobTypeJupyter
}
