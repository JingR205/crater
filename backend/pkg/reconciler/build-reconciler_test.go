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

package reconciler

import (
	"context"
	"fmt"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/dao/query"
	"github.com/raids-lab/crater/pkg/packer"
)

type imageBuildFinalizerStub struct {
	calls       []string
	failedCalls []string
	attempts    map[string]int32
	err         error
}

func (s *imageBuildFinalizerStub) RecordSnapshotPushAttempts(
	_ context.Context,
	imagePackName string,
	attempts int32,
) error {
	if s.err != nil {
		return s.err
	}
	if s.attempts == nil {
		s.attempts = make(map[string]int32)
	}
	if attempts > s.attempts[imagePackName] {
		s.attempts[imagePackName] = attempts
	}
	return nil
}

func (s *imageBuildFinalizerStub) MarkSnapshotPushFailed(_ context.Context, imagePackName string) error {
	s.failedCalls = append(s.failedCalls, imagePackName)
	return s.err
}

func (s *imageBuildFinalizerStub) Finalize(_ context.Context, imagePackName string) (*model.Image, error) {
	s.calls = append(s.calls, imagePackName)
	if s.err != nil {
		return nil, s.err
	}
	return &model.Image{}, nil
}

func TestBuildKitReconcilerSuccessfulJobUsesFinalizerWithoutReopeningTerminalSnapshot(t *testing.T) {
	tests := []struct {
		name      string
		status    model.BuildStatus
		wantCalls int
	}{
		{name: "running operation finalizes", status: model.BuildJobRunning, wantCalls: 1},
		{name: "finished operation skips repeat finalize", status: model.BuildJobFinished, wantCalls: 0},
		{name: "failed operation remains terminal", status: model.BuildJobFailed, wantCalls: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := openBuildReconcilerTestDB(t)
			jobName := "snapshot-" + fmt.Sprint(tt.wantCalls) + "-" + string(tt.status)
			operation := model.Kaniko{
				UserID: 7, ImagePackName: jobName, ImageLink: "registry.example/" + jobName,
				NameSpace: "test-images", Status: tt.status, BuildSource: model.Snapshot,
			}
			if err := db.Create(&operation).Error; err != nil {
				t.Fatalf("create operation: %v", err)
			}
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name: jobName, Namespace: "test-images", Labels: map[string]string{"app": "image-create"},
				},
				Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
					Type: batchv1.JobComplete, Status: corev1.ConditionTrue,
				}}},
			}
			finalizer := &imageBuildFinalizerStub{}
			reconciler := newBuildReconcilerForTest(t, job, finalizer)

			if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{
				Name: job.Name, Namespace: job.Namespace,
			}}); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if len(finalizer.calls) != tt.wantCalls {
				t.Fatalf("finalizer calls = %v, want %d", finalizer.calls, tt.wantCalls)
			}
		})
	}
}

func TestBuildKitReconcilerAutoSnapshotUsesOnlySnapshotOperationsTable(t *testing.T) {
	db := openBuildReconcilerTestDB(t)
	stage := model.SnapshotStagePushing
	op := model.SnapshotOperation{
		UserID: 7, ImagePackName: "autosnap-single-source",
		ImageLink: "registry.example/autosnap-single-source", NameSpace: "test-images",
		Status: model.BuildJobRunning, BuildSource: model.Snapshot, SnapshotStage: &stage,
	}
	if err := db.Create(&op).Error; err != nil {
		t.Fatalf("create snapshot operation: %v", err)
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: op.ImagePackName, Namespace: op.NameSpace,
			Labels: map[string]string{
				"app":                         "image-create",
				packer.SnapshotOperationLabel: op.ImagePackName,
			},
			Annotations: map[string]string{
				packer.AnnotationKeyUserID:    "7",
				packer.AnnotationKeyImageLink: op.ImageLink,
				packer.AnnotationKeySource:    string(model.Snapshot),
			},
		},
		Status: batchv1.JobStatus{Succeeded: 1, Conditions: []batchv1.JobCondition{{
			Type: batchv1.JobComplete, Status: corev1.ConditionTrue,
		}}},
	}
	finalizer := &imageBuildFinalizerStub{}
	reconciler := newBuildReconcilerForTest(t, job, finalizer)

	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{
		Name: job.Name, Namespace: job.Namespace,
	}}); err != nil {
		t.Fatalf("reconcile complete auto snapshot: %v", err)
	}
	if len(finalizer.calls) != 1 || finalizer.calls[0] != op.ImagePackName {
		t.Fatalf("finalizer calls = %v, want [%s]", finalizer.calls, op.ImagePackName)
	}
	var kanikoCount int64
	if err := db.Model(&model.Kaniko{}).Where("image_pack_name = ?", op.ImagePackName).Count(&kanikoCount).Error; err != nil {
		t.Fatalf("count kanikos: %v", err)
	}
	if kanikoCount != 0 {
		t.Fatalf("kaniko count = %d, want 0 (automatic snapshot must not duplicate into kanikos)", kanikoCount)
	}

	// Simulate Finalize completing snapshot_operations, then 7-day TTL deleting the K8s Job.
	completedStage := model.SnapshotStageCompleted
	if err := db.Model(&model.SnapshotOperation{}).Where("id = ?", op.ID).Updates(map[string]any{
		"status": model.BuildJobFinished, "snapshot_stage": completedStage,
	}).Error; err != nil {
		t.Fatalf("mark finished: %v", err)
	}
	if err := reconciler.Delete(t.Context(), job); err != nil {
		t.Fatalf("delete Job: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{
		Name: job.Name, Namespace: job.Namespace,
	}}); err != nil {
		t.Fatalf("reconcile TTL-deleted Job: %v", err)
	}
	var reloaded model.SnapshotOperation
	if err := db.First(&reloaded, op.ID).Error; err != nil {
		t.Fatalf("reload snapshot operation: %v", err)
	}
	if reloaded.Status != model.BuildJobFinished {
		t.Fatalf("status after TTL cleanup = %s, want Finished", reloaded.Status)
	}
	if len(finalizer.calls) != 1 {
		t.Fatalf("finalizer calls after TTL cleanup = %v, want still 1", finalizer.calls)
	}
}

func TestBuildKitReconcilerPersistsSnapshotSourceAnnotations(t *testing.T) {
	db := openBuildReconcilerTestDB(t)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "snapshot-source", Namespace: "test-images", Labels: map[string]string{"app": "image-create"},
			Annotations: map[string]string{
				packer.AnnotationKeyUserID:                "7",
				packer.AnnotationKeyImageLink:             "registry.example/snapshot-source",
				packer.AnnotationKeyDescription:           "snapshot",
				packer.AnnotationKeyTags:                  "[]",
				packer.AnnotationKeySource:                string(model.Snapshot),
				packer.AnnotationKeyTemplate:              "",
				packer.AnnotationKeyArchs:                 "[]",
				packer.AnnotationKeySourceJobName:         "source-job",
				packer.AnnotationKeySourceJobUID:          "source-job-uid",
				packer.AnnotationKeySourceJobType:         string(model.JobTypeCustom),
				packer.AnnotationKeySourcePodName:         "source-pod",
				packer.AnnotationKeySourcePodUID:          "source-pod-uid",
				packer.AnnotationKeySourceContainerName:   "main",
				packer.AnnotationKeySourceContainerIDHash: "container-hash",
				packer.AnnotationKeySourceNodeName:        "node-a",
				packer.AnnotationKeySnapshotTrigger:       string(model.SnapshotTriggerManual),
				packer.AnnotationKeySnapshotStage:         string(model.SnapshotStagePushing),
			},
		},
	}
	reconciler := newBuildReconcilerForTest(t, job, &imageBuildFinalizerStub{})

	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{
		Name: job.Name, Namespace: job.Namespace,
	}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var operation model.Kaniko
	if err := db.Where("image_pack_name = ?", job.Name).First(&operation).Error; err != nil {
		t.Fatalf("load operation: %v", err)
	}
	if operation.BuildSource != model.Snapshot || operation.ImageLink != "registry.example/snapshot-source" {
		t.Fatalf("build record = %+v", operation)
	}
}

func TestBuildKitReconcilerRecordsSnapshotPushFailure(t *testing.T) {
	db := openBuildReconcilerTestDB(t)
	operation := model.Kaniko{
		UserID: 7, ImagePackName: "snapshot-push-failed", ImageLink: "registry.example/snapshot-push-failed",
		NameSpace: "test-images", Status: model.BuildJobRunning, BuildSource: model.Snapshot,
	}
	if err := db.Create(&operation).Error; err != nil {
		t.Fatalf("create operation: %v", err)
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: operation.ImagePackName, Namespace: operation.NameSpace,
			Labels: map[string]string{"app": "image-create"},
		},
		Status: batchv1.JobStatus{Failed: 3, Conditions: []batchv1.JobCondition{{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue,
		}}},
	}
	finalizer := &imageBuildFinalizerStub{}
	reconciler := newBuildReconcilerForTest(t, job, finalizer)

	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{
		Name: job.Name, Namespace: job.Namespace,
	}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(finalizer.failedCalls) != 1 || finalizer.failedCalls[0] != operation.ImagePackName {
		t.Fatalf("failed calls = %v", finalizer.failedCalls)
	}
	if len(finalizer.calls) != 0 {
		t.Fatalf("finalize calls = %v, want none", finalizer.calls)
	}
	if finalizer.attempts[operation.ImagePackName] != 3 {
		t.Fatalf("recorded attempts = %d, want 3", finalizer.attempts[operation.ImagePackName])
	}
}

func TestBuildKitReconcilerWaitsForTerminalJobFailure(t *testing.T) {
	reconciler := &BuildKitReconciler{}
	retrying := &batchv1.Job{Status: batchv1.JobStatus{Failed: 1}}
	if got := reconciler.getJobBuildStatus(t.Context(), retrying); got != model.BuildJobPending {
		t.Fatalf("status after one failed retry = %s, want Pending", got)
	}

	retrying.Status.Conditions = []batchv1.JobCondition{{
		Type: batchv1.JobFailed, Status: corev1.ConditionTrue,
	}}
	if got := reconciler.getJobBuildStatus(t.Context(), retrying); got != model.BuildJobFailed {
		t.Fatalf("status after terminal Job failure = %s, want Failed", got)
	}
}

func TestBuildKitReconcilerRecoversFinalizingSnapshotAfterJobDeletion(t *testing.T) {
	db := openBuildReconcilerTestDB(t)
	stage := model.SnapshotStageFinalizing
	operation := model.Kaniko{
		UserID: 7, ImagePackName: "snapshot-finalizing-job-gone",
		ImageLink: "registry.example/snapshot-finalizing-job-gone", NameSpace: "test-images",
		Status: model.BuildJobRunning, BuildSource: model.Snapshot,
	}
	if err := db.Create(&operation).Error; err != nil {
		t.Fatalf("create operation: %v", err)
	}
	snapshotOperation := model.SnapshotOperation{
		UserID: 7, ImagePackName: operation.ImagePackName, ImageLink: operation.ImageLink,
		NameSpace: operation.NameSpace, Status: model.BuildJobRunning,
		BuildSource: model.Snapshot, SnapshotStage: &stage,
	}
	if err := db.Create(&snapshotOperation).Error; err != nil {
		t.Fatalf("create Snapshot operation: %v", err)
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: operation.ImagePackName, Namespace: operation.NameSpace,
	}}
	finalizer := &imageBuildFinalizerStub{}
	reconciler := newBuildReconcilerForTest(t, job, finalizer)
	if err := reconciler.Delete(t.Context(), job); err != nil {
		t.Fatalf("delete Job: %v", err)
	}

	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{
		Name: job.Name, Namespace: job.Namespace,
	}}); err != nil {
		t.Fatalf("reconcile missing Job: %v", err)
	}
	if len(finalizer.calls) != 1 || finalizer.calls[0] != operation.ImagePackName {
		t.Fatalf("finalizer calls = %v, want recovery for %q", finalizer.calls, operation.ImagePackName)
	}
}

func openBuildReconcilerTestDB(t *testing.T) *gorm.DB {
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
	if err := db.AutoMigrate(&model.User{}, &model.Kaniko{}, &model.SnapshotOperation{}); err != nil {
		t.Fatalf("migrate tables: %v", err)
	}
	user := model.User{Model: gorm.Model{ID: 7}, Name: "snapshot-user", Space: "/snapshot-user"}
	if err := db.Create(&user).Error; err != nil {
		t.Fatalf("create user: %v", err)
	}
	query.SetDefault(db)
	return db
}

func newBuildReconcilerForTest(
	t *testing.T,
	job *batchv1.Job,
	finalizer imageBuildFinalizer,
) *BuildKitReconciler {
	t.Helper()
	originalImageSpace := ImageSpace
	ImageSpace = job.Namespace
	t.Cleanup(func() { ImageSpace = originalImageSpace })
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	if err := batchv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add batch scheme: %v", err)
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(job).Build()
	return NewBuildKitReconciler(client, scheme, finalizer)
}
