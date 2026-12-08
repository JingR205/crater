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
	"fmt"
	"sync"
	"testing"
	"time"

	"gorm.io/datatypes"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
	"github.com/raids-lab/crater/pkg/imageregistry"
)

type imageSizeResolverStub struct {
	mu     sync.Mutex
	size   int64
	digest string
	err    error
	calls  int
}

func (s *imageSizeResolverStub) GetImageMetadata(
	_ context.Context,
	_ string,
) (imageregistry.ImageMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return imageregistry.ImageMetadata{Size: s.size, Digest: s.digest}, s.err
}

func (s *imageSizeResolverStub) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

//nolint:gocyclo // One test verifies the complete idempotent finalization contract.
func TestImageBuildServiceFinalizeSnapshotIsIdempotent(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	jobType := model.JobTypeCustom
	stage := model.SnapshotStageFinalizing
	kaniko := newImageBuildTestKaniko("snapshot-custom")
	kaniko.SourceJobType = &jobType
	kaniko.SnapshotStage = &stage
	if err := db.Create(&kaniko).Error; err != nil {
		t.Fatalf("create kaniko: %v", err)
	}

	registry := &imageSizeResolverStub{size: 12345, digest: "sha256:0123456789abcdef"}
	completedAt := time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC)
	service := NewImageBuildService(db, registry)
	service.now = func() time.Time { return completedAt }

	first, err := service.Finalize(context.Background(), kaniko.ImagePackName)
	if err != nil {
		t.Fatalf("first finalize: %v", err)
	}
	second, err := service.Finalize(context.Background(), kaniko.ImagePackName)
	if err != nil {
		t.Fatalf("second finalize: %v", err)
	}
	if first.ID == 0 || second.ID != first.ID {
		t.Fatalf("finalized image IDs = %d and %d, want the same persisted image", first.ID, second.ID)
	}
	if registry.callCount() != 1 {
		t.Fatalf("registry size calls = %d, want 1", registry.callCount())
	}
	if first.TaskType != model.JobTypeCustom || first.Size != registry.size {
		t.Fatalf("finalized image = %+v, want custom task type and size %d", first, registry.size)
	}
	var imageCount int64
	if err := db.Model(&model.Image{}).Where("image_pack_name = ?", kaniko.ImagePackName).Count(&imageCount).Error; err != nil {
		t.Fatalf("count images: %v", err)
	}
	if imageCount != 1 {
		t.Fatalf("image count = %d, want 1", imageCount)
	}
	var updated model.SnapshotOperation
	if err := db.First(&updated, kaniko.ID).Error; err != nil {
		t.Fatalf("reload kaniko: %v", err)
	}
	if updated.Status != model.BuildJobFinished || updated.Size != registry.size {
		t.Fatalf("kaniko status/size = %s/%d, want Finished/%d", updated.Status, updated.Size, registry.size)
	}
	if updated.SnapshotStage == nil || *updated.SnapshotStage != model.SnapshotStageCompleted {
		t.Fatalf("snapshot stage = %v, want Completed", updated.SnapshotStage)
	}
	if updated.CompletedAt == nil || !updated.CompletedAt.Equal(completedAt) {
		t.Fatalf("completed at = %v, want %v", updated.CompletedAt, completedAt)
	}
	if updated.ImageDigest == nil || *updated.ImageDigest != registry.digest {
		t.Fatalf("image digest = %v, want %q", updated.ImageDigest, registry.digest)
	}
}

func TestImageBuildServiceFinalizeHistoricalSnapshotFallsBackToJupyter(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	kaniko := newImageBuildTestKaniko("snapshot-legacy")
	if err := db.Create(&kaniko).Error; err != nil {
		t.Fatalf("create kaniko: %v", err)
	}
	service := NewImageBuildService(db, &imageSizeResolverStub{size: 1})

	image, err := service.Finalize(context.Background(), kaniko.ImagePackName)
	if err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if image.TaskType != model.JobTypeJupyter {
		t.Fatalf("task type = %q, want historical jupyter fallback", image.TaskType)
	}
}

func TestImageBuildServiceFinalizeRegistryFailureKeepsOperationOpen(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	stage := model.SnapshotStagePushing
	kaniko := newImageBuildTestKaniko("snapshot-registry-failure")
	kaniko.SnapshotStage = &stage
	if err := db.Create(&kaniko).Error; err != nil {
		t.Fatalf("create kaniko: %v", err)
	}
	service := NewImageBuildService(db, &imageSizeResolverStub{
		err: bizerr.Internal.ThirdPartyApiError.New("registry unavailable"),
	})

	if _, err := service.Finalize(context.Background(), kaniko.ImagePackName); err == nil {
		t.Fatal("expected registry failure")
	}
	var imageCount int64
	if err := db.Model(&model.Image{}).Count(&imageCount).Error; err != nil {
		t.Fatalf("count images: %v", err)
	}
	if imageCount != 0 {
		t.Fatalf("image count = %d, want 0", imageCount)
	}
	var updated model.SnapshotOperation
	if err := db.First(&updated, kaniko.ID).Error; err != nil {
		t.Fatalf("reload kaniko: %v", err)
	}
	if updated.Status != model.BuildJobRunning || updated.SnapshotStage == nil ||
		*updated.SnapshotStage != model.SnapshotStageFinalizing {
		t.Fatalf("operation changed after registry failure: status=%s stage=%v", updated.Status, updated.SnapshotStage)
	}
}

func TestImageBuildServiceMarksSnapshotPushFailureWithStableMessage(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	stage := model.SnapshotStagePushing
	kaniko := newImageBuildTestKaniko("snapshot-push-failure")
	kaniko.SnapshotStage = &stage
	if err := db.Create(&kaniko).Error; err != nil {
		t.Fatalf("create kaniko: %v", err)
	}
	service := NewImageBuildService(db, &imageSizeResolverStub{})

	if err := service.MarkSnapshotPushFailed(t.Context(), kaniko.ImagePackName); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	if err := service.MarkSnapshotPushFailed(t.Context(), kaniko.ImagePackName); err != nil {
		t.Fatalf("repeat mark failed: %v", err)
	}
	var updated model.SnapshotOperation
	if err := db.First(&updated, kaniko.ID).Error; err != nil {
		t.Fatalf("reload kaniko: %v", err)
	}
	if updated.Status != model.BuildJobFailed || updated.FailureCode == nil ||
		*updated.FailureCode != snapshotFailureRegistryPushCode || updated.FailureMessage == nil ||
		*updated.FailureMessage != snapshotFailureRegistryPushMessage {
		t.Fatalf("failed operation = status:%s code:%v message:%v", updated.Status,
			updated.FailureCode, updated.FailureMessage)
	}
	if updated.SnapshotStage == nil || *updated.SnapshotStage != model.SnapshotStagePushing {
		t.Fatalf("failed stage = %v, want Pushing", updated.SnapshotStage)
	}
}

func TestImageBuildServiceRecordsSnapshotPushAttemptsMonotonically(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	kaniko := newImageBuildTestKaniko("snapshot-attempts")
	kaniko.PushAttempts = 1
	if err := db.Create(&kaniko).Error; err != nil {
		t.Fatalf("create kaniko: %v", err)
	}
	service := NewImageBuildService(db, &imageSizeResolverStub{})

	if err := service.RecordSnapshotPushAttempts(t.Context(), kaniko.ImagePackName, 3); err != nil {
		t.Fatalf("record three attempts: %v", err)
	}
	if err := service.RecordSnapshotPushAttempts(t.Context(), kaniko.ImagePackName, 2); err != nil {
		t.Fatalf("record stale attempt count: %v", err)
	}
	var updated model.SnapshotOperation
	if err := db.First(&updated, kaniko.ID).Error; err != nil {
		t.Fatalf("reload kaniko: %v", err)
	}
	if updated.PushAttempts != 3 {
		t.Fatalf("push attempts = %d, want 3", updated.PushAttempts)
	}
}

func TestImageBuildServiceFinalizeRepairsOperationFromExistingImage(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	stage := model.SnapshotStageFinalizing
	kaniko := newImageBuildTestKaniko("snapshot-existing")
	kaniko.SnapshotStage = &stage
	if err := db.Create(&kaniko).Error; err != nil {
		t.Fatalf("create kaniko: %v", err)
	}
	imagePackName := kaniko.ImagePackName
	existing := model.Image{
		UserID: kaniko.UserID, ImageLink: kaniko.ImageLink, ImagePackName: &imagePackName,
		TaskType: model.JobTypeJupyter, ImageSource: model.ImageCreateType, Size: 77,
	}
	if err := db.Create(&existing).Error; err != nil {
		t.Fatalf("create existing image: %v", err)
	}
	registry := &imageSizeResolverStub{err: bizerr.Internal.ThirdPartyApiError.New("must not be called")}
	service := NewImageBuildService(db, registry)

	image, err := service.Finalize(context.Background(), kaniko.ImagePackName)
	if err != nil {
		t.Fatalf("finalize existing image: %v", err)
	}
	if image.ID != existing.ID || registry.callCount() != 0 {
		t.Fatalf("existing image result = %d with %d registry calls, want ID %d and no registry call", image.ID, registry.callCount(), existing.ID)
	}
	var updated model.SnapshotOperation
	if err := db.First(&updated, kaniko.ID).Error; err != nil {
		t.Fatalf("reload kaniko: %v", err)
	}
	if updated.Status != model.BuildJobFinished || updated.Size != existing.Size {
		t.Fatalf("repaired operation = %s/%d, want Finished/%d", updated.Status, updated.Size, existing.Size)
	}
}

func TestImageBuildServiceFinalizeDoesNotReopenTerminalSnapshot(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	stage := model.SnapshotStageSkipped
	kaniko := newImageBuildTestKaniko("snapshot-skipped")
	kaniko.Status = model.BuildJobCanceled
	kaniko.SnapshotStage = &stage
	if err := db.Create(&kaniko).Error; err != nil {
		t.Fatalf("create kaniko: %v", err)
	}
	registry := &imageSizeResolverStub{size: 1}
	service := NewImageBuildService(db, registry)

	if _, err := service.Finalize(context.Background(), kaniko.ImagePackName); err == nil {
		t.Fatal("expected terminal-state conflict")
	}
	if registry.callCount() != 0 {
		t.Fatalf("registry size calls = %d, want 0", registry.callCount())
	}
	var imageCount int64
	if err := db.Model(&model.Image{}).Count(&imageCount).Error; err != nil {
		t.Fatalf("count images: %v", err)
	}
	if imageCount != 0 {
		t.Fatalf("image count = %d, want 0", imageCount)
	}
}

func TestImageBuildServiceFinalizeBuildRespectsSoftDeletedImage(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	if err := db.AutoMigrate(&model.Kaniko{}); err != nil {
		t.Fatalf("migrate kaniko: %v", err)
	}
	packName := "envd-soft-deleted"
	kaniko := model.Kaniko{
		UserID: 7, ImagePackName: packName, ImageLink: "registry.example/test/" + packName + ":latest",
		NameSpace: "images", Status: model.BuildJobRunning, BuildSource: model.EnvdRaw,
	}
	if err := db.Create(&kaniko).Error; err != nil {
		t.Fatalf("create kaniko: %v", err)
	}
	img := model.Image{
		UserID: 7, ImageLink: kaniko.ImageLink, ImagePackName: &packName,
		TaskType: model.JobTypeCustom, ImageSource: model.ImageCreateType, Size: 512,
	}
	if err := db.Create(&img).Error; err != nil {
		t.Fatalf("create image: %v", err)
	}
	if err := db.Delete(&img).Error; err != nil {
		t.Fatalf("soft-delete image: %v", err)
	}

	registry := &imageSizeResolverStub{err: bizerr.Internal.ThirdPartyApiError.New("must not be called")}
	svc := NewImageBuildService(db, registry)
	if _, err := svc.Finalize(context.Background(), packName); err != nil {
		t.Fatalf("finalize after soft delete failed: %v", err)
	}
	if registry.callCount() != 0 {
		t.Fatalf("registry calls = %d, want 0", registry.callCount())
	}
	var activeCount int64
	if err := db.Model(&model.Image{}).Where("image_pack_name = ?", packName).Count(&activeCount).Error; err != nil {
		t.Fatalf("count active images: %v", err)
	}
	if activeCount != 0 {
		t.Fatalf("active image count = %d, want 0 (must not resurrect soft-deleted image)", activeCount)
	}
}

func TestImageBuildServiceFinalizeSnapshotRespectsSoftDeletedImage(t *testing.T) {
	db := openImageBuildServiceTestDB(t)
	stage := model.SnapshotStageFinalizing
	op := newImageBuildTestKaniko("snapshot-soft-deleted")
	op.SnapshotStage = &stage
	if err := db.Create(&op).Error; err != nil {
		t.Fatalf("create snapshot op: %v", err)
	}
	packName := op.ImagePackName
	img := model.Image{
		UserID: 7, ImageLink: op.ImageLink, ImagePackName: &packName,
		TaskType: model.JobTypeJupyter, ImageSource: model.ImageCreateType, Size: 256,
	}
	if err := db.Create(&img).Error; err != nil {
		t.Fatalf("create image: %v", err)
	}
	if err := db.Delete(&img).Error; err != nil {
		t.Fatalf("soft-delete image: %v", err)
	}

	registry := &imageSizeResolverStub{err: bizerr.Internal.ThirdPartyApiError.New("must not be called")}
	svc := NewImageBuildService(db, registry)
	if _, err := svc.Finalize(context.Background(), packName); err != nil {
		t.Fatalf("finalize snapshot after soft delete failed: %v", err)
	}
	if registry.callCount() != 0 {
		t.Fatalf("registry calls = %d, want 0", registry.callCount())
	}
	var activeCount int64
	if err := db.Model(&model.Image{}).Where("image_pack_name = ?", packName).Count(&activeCount).Error; err != nil {
		t.Fatalf("count active images: %v", err)
	}
	if activeCount != 0 {
		t.Fatalf("active image count = %d, want 0", activeCount)
	}
}

func openImageBuildServiceTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", t.Name())
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{DisableForeignKeyConstraintWhenMigrating: true})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("get sql database: %v", err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&model.SnapshotOperation{}, &model.Image{}); err != nil {
		t.Fatalf("migrate image-build tables: %v", err)
	}
	return db
}

func newImageBuildTestKaniko(name string) model.SnapshotOperation {
	description := "test image"
	return model.SnapshotOperation{
		UserID: 7, ImagePackName: name, ImageLink: "registry.example/test/" + name + ":latest",
		NameSpace: "images", Status: model.BuildJobRunning, Description: &description,
		BuildSource: model.Snapshot, Tags: datatypes.NewJSONType([]string{"snapshot"}),
		Archs: datatypes.NewJSONType([]string{"amd64"}),
	}
}
