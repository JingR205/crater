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
	"fmt"
	"sync"
	"testing"
	"time"

	"gorm.io/datatypes"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	batch "volcano.sh/apis/pkg/apis/batch/v1alpha1"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
	"github.com/raids-lab/crater/pkg/packer"
	"github.com/raids-lab/crater/pkg/utils"
)

const snapshotTestNodeName = "node-a"

type snapshotRegistryStub struct {
	mu    sync.Mutex
	calls int
	err   error
}

func (s *snapshotRegistryStub) CheckOrCreateProjectForUser(_ context.Context, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.err
}

type snapshotPushCreatorStub struct {
	mu             sync.Mutex
	requests       map[string]packer.SnapshotPushReq
	manualRequests []packer.SnapshotReq
	totalCalls     int
	err            error
	onCreatePush   func(req *packer.SnapshotPushReq)
}

func (s *snapshotPushCreatorStub) CreateSnapshotPush(_ context.Context, req *packer.SnapshotPushReq) error {
	s.mu.Lock()
	s.totalCalls++
	if s.err != nil {
		err := s.err
		s.mu.Unlock()
		return err
	}
	if s.requests == nil {
		s.requests = make(map[string]packer.SnapshotPushReq)
	}
	s.requests[req.ImagePackName] = *req
	hook := s.onCreatePush
	s.mu.Unlock()
	if hook != nil {
		hook(req)
	}
	return nil
}

func (s *snapshotPushCreatorStub) CreateFromSnapshot(_ context.Context, req *packer.SnapshotReq) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.manualRequests = append(s.manualRequests, *req)
	return nil
}

func (s *snapshotPushCreatorStub) uniqueJobs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

func (s *snapshotPushCreatorStub) lastManualRequest() (packer.SnapshotReq, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.manualRequests) == 0 {
		return packer.SnapshotReq{}, false
	}
	return s.manualRequests[len(s.manualRequests)-1], true
}

func TestSnapshotServiceCreateManualUsesAuthoritativeMetadata(t *testing.T) {
	harness := newRunningSnapshotServiceTestHarness(t, model.JobTypeCustom)
	harness.service.manualImageLink = func(imageLink, username string) (string, error) {
		if imageLink != "registry.example/base:latest" || username != "alice" {
			t.Fatalf("image link input = %q/%q", imageLink, username)
		}
		return "registry.example/user-alice/base:test", nil
	}

	imageLink, err := harness.service.CreateManual(t.Context(), ManualSnapshotRequest{
		JobName: "source-job", UserID: 7, AccountID: 3,
	})
	if err != nil {
		t.Fatalf("create manual Snapshot: %v", err)
	}
	if imageLink != "registry.example/user-alice/base:test" {
		t.Fatalf("image link = %q", imageLink)
	}
	created, ok := harness.pushCreator.lastManualRequest()
	if !ok {
		t.Fatal("manual Snapshot request was not created")
	}
	if created.SourceJobName != "source-job" || created.SourceJobUID != "source-job-uid" ||
		created.SourceJobType != model.JobTypeCustom || created.SourcePodUID != "source-pod-uid" ||
		created.NodeName != snapshotTestNodeName || created.Trigger != model.SnapshotTriggerManual {
		t.Fatalf("manual Snapshot metadata = %+v", created)
	}
	wantHash := utils.HashRuntimeContainerID("container-id")
	if created.SourceContainerIDHash != wantHash {
		t.Fatalf("container hash = %q, want %q", created.SourceContainerIDHash, wantHash)
	}
	if len(created.Tolerations) != 2 {
		t.Fatalf("tolerations = %d, want 2", len(created.Tolerations))
	}
	if harness.registry.calls != 1 {
		t.Fatalf("registry calls = %d, want 1", harness.registry.calls)
	}
}

func TestSnapshotServiceCreateManualRejectsForeignAccount(t *testing.T) {
	harness := newRunningSnapshotServiceTestHarness(t, model.JobTypeJupyter)
	_, err := harness.service.CreateManual(t.Context(), ManualSnapshotRequest{
		JobName: "source-job", UserID: 7, AccountID: 99,
	})
	if !errors.Is(err, bizerr.NotFound.Base) {
		t.Fatalf("error = %v, want not found", err)
	}
	if _, ok := harness.pushCreator.lastManualRequest(); ok {
		t.Fatal("unauthorized request created a Snapshot job")
	}
}

//nolint:gocyclo // One test verifies the full persisted registration contract.
func TestSnapshotServiceRegisterIsIdempotentAndAuthoritative(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	req := harness.request()

	first, err := harness.service.Register(t.Context(), req)
	if err != nil {
		t.Fatalf("first register: %v", err)
	}
	second, err := harness.service.Register(t.Context(), req)
	if err != nil {
		t.Fatalf("second register: %v", err)
	}
	if first.OperationID == "" || second.OperationID != first.OperationID {
		t.Fatalf("operation IDs = %q/%q, want one stable ID", first.OperationID, second.OperationID)
	}
	if first.Action != SnapshotActionQueued || second.Action != SnapshotActionQueued {
		t.Fatalf("actions = %q/%q, want queued", first.Action, second.Action)
	}
	if harness.pushCreator.uniqueJobs() != 1 {
		t.Fatalf("unique push jobs = %d, want 1", harness.pushCreator.uniqueJobs())
	}
	var count int64
	if err := harness.db.Model(&model.SnapshotOperation{}).Count(&count).Error; err != nil {
		t.Fatalf("count operations: %v", err)
	}
	if count != 1 {
		t.Fatalf("operation count = %d, want 1", count)
	}
	var operation model.SnapshotOperation
	if err := harness.db.First(&operation).Error; err != nil {
		t.Fatalf("load operation: %v", err)
	}
	if operation.SourceJobType == nil || *operation.SourceJobType != model.JobTypeCustom ||
		operation.SnapshotStage == nil || *operation.SnapshotStage != model.SnapshotStagePushing ||
		operation.IdempotencyKey == nil || *operation.IdempotencyKey != req.IdempotencyKey {
		t.Fatalf("unexpected operation metadata: %+v", operation)
	}
	if operation.ImageLink == "" || len(operation.ImageLink) > maximumImageLinkLength {
		t.Fatalf("image link = %q, want a bounded deterministic target", operation.ImageLink)
	}
}

func TestSnapshotServiceRegistrationReplaySurvivesPodDeletion(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	req := harness.request()
	first, err := harness.service.Register(t.Context(), req)
	if err != nil {
		t.Fatalf("first register: %v", err)
	}
	if err := harness.kubeClient.Delete(t.Context(), harness.pod); err != nil {
		t.Fatalf("delete source Pod: %v", err)
	}

	replayed, err := harness.service.Register(t.Context(), req)
	if err != nil {
		t.Fatalf("replay after Pod deletion: %v", err)
	}
	if replayed.OperationID != first.OperationID {
		t.Fatalf("replayed operation = %q, want %q", replayed.OperationID, first.OperationID)
	}

	tampered := *req
	tampered.PodName = "different-pod"
	if _, err := harness.service.Register(t.Context(), &tampered); !errors.Is(err, bizerr.Conflict.Base) {
		t.Fatalf("tampered replay error = %v, want conflict", err)
	}
}

func TestSnapshotServiceRegisterDiscardsDeletingPodAndNonOOMCustomExit(t *testing.T) {
	t.Run("pod being deleted is discarded", func(t *testing.T) {
		harness := newSnapshotServiceTestHarness(t, model.JobTypeJupyter)
		deleting := harness.pod.DeepCopy()
		deleting.Finalizers = []string{"crater.raids.io/test-hold"}
		harness.replacePod(t, deleting)
		if err := harness.kubeClient.Delete(t.Context(), deleting); err != nil {
			t.Fatalf("delete pod with finalizer: %v", err)
		}

		result, err := harness.service.Register(t.Context(), harness.request())
		if err != nil {
			t.Fatalf("register deleting pod: %v", err)
		}
		if result.Action != SnapshotActionDiscard {
			t.Fatalf("action = %q, want discard", result.Action)
		}
		if harness.pushCreator.uniqueJobs() != 0 {
			t.Fatalf("push jobs = %d, want 0", harness.pushCreator.uniqueJobs())
		}
	})

	t.Run("custom job non-OOM exit is discarded", func(t *testing.T) {
		harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
		failed := harness.pod.DeepCopy()
		failed.Status.Phase = corev1.PodFailed
		failed.Status.ContainerStatuses[0].State.Terminated = &corev1.ContainerStateTerminated{
			ExitCode: 1,
			Reason:   "Error",
		}
		harness.replacePod(t, failed)

		req := harness.request()
		req.ExitCode = 1
		req.ObservedReason = "Error"
		req.IdempotencyKey = CanonicalSnapshotKey(req)
		result, err := harness.service.Register(t.Context(), req)
		if err != nil {
			t.Fatalf("register custom non-OOM: %v", err)
		}
		if result.Action != SnapshotActionDiscard {
			t.Fatalf("action = %q, want discard", result.Action)
		}
		if harness.pushCreator.uniqueJobs() != 0 {
			t.Fatalf("push jobs = %d, want 0", harness.pushCreator.uniqueJobs())
		}
	})
}

func TestSnapshotServiceConcurrentRegisterCreatesOneOperationAndPushJob(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeJupyter)
	req := harness.request()
	const workers = 8
	results := make(chan *SnapshotRegistration, workers)
	errorsCh := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := harness.service.Register(context.Background(), req)
			results <- result
			errorsCh <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errorsCh)

	for err := range errorsCh {
		if err != nil {
			t.Fatalf("concurrent register: %v", err)
		}
	}
	operationID := ""
	for result := range results {
		if result == nil {
			t.Fatal("concurrent register returned a nil result")
		}
		if operationID == "" {
			operationID = result.OperationID
		}
		if result.OperationID != operationID {
			t.Fatalf("operation ID = %q, want %q", result.OperationID, operationID)
		}
	}
	var count int64
	if err := harness.db.Model(&model.SnapshotOperation{}).Count(&count).Error; err != nil {
		t.Fatalf("count operations: %v", err)
	}
	if count != 1 || harness.pushCreator.uniqueJobs() != 1 {
		t.Fatalf("operations/push jobs = %d/%d, want 1/1", count, harness.pushCreator.uniqueJobs())
	}
}

func TestSnapshotServiceDiscardsExpectedAndUnsupportedCaptures(t *testing.T) {
	tests := []struct {
		name        string
		jobType     model.JobType
		mutate      func(*snapshotServiceTestHarness, *SnapshotRegisterRequest)
		failureCode string
	}{
		{
			name: "normal exit", jobType: model.JobTypeJupyter,
			mutate: func(h *snapshotServiceTestHarness, req *SnapshotRegisterRequest) {
				req.ExitCode = 0
				h.pod.Status.ContainerStatuses[0].State.Terminated.ExitCode = 0
				h.pod.Status.ContainerStatuses[0].State.Terminated.Reason = "Completed"
				h.replacePod(t, h.pod)
			},
			failureCode: SnapshotFailureExpectedTermination,
		},
		{
			name: "short-lived interactive exit", jobType: model.JobTypeJupyter,
			mutate: func(h *snapshotServiceTestHarness, req *SnapshotRegisterRequest) {
				req.ExitCode = 1
				req.ObservedReason = "Error"
				h.pod.Status.ContainerStatuses[0].State.Terminated = &corev1.ContainerStateTerminated{
					ContainerID: "containerd://container-id",
					ExitCode:    1,
					Reason:      "Error",
					StartedAt:   metav1.NewTime(req.ExitedAt.Add(-10 * time.Second)),
					FinishedAt:  metav1.NewTime(req.ExitedAt),
				}
				h.replacePod(t, h.pod)
			},
			failureCode: SnapshotFailureShortLivedExit,
		},
		{
			name: "unsupported job type", jobType: model.JobTypePytorch,
			failureCode: SnapshotFailureUnsupportedJobType,
		},
		{
			name: "multiple regular containers", jobType: model.JobTypeCustom,
			mutate: func(h *snapshotServiceTestHarness, _ *SnapshotRegisterRequest) {
				h.pod.Spec.Containers = append(h.pod.Spec.Containers, corev1.Container{Name: "sidecar"})
				h.replacePod(t, h.pod)
			},
			failureCode: SnapshotFailureUnsupportedJobTopology,
		},
		{
			name: "multiple pods", jobType: model.JobTypeCustom,
			mutate: func(h *snapshotServiceTestHarness, _ *SnapshotRegisterRequest) {
				second := h.pod.DeepCopy()
				second.Name = "source-pod-2"
				second.UID = types.UID("pod-uid-2")
				h.addPod(t, second)
			},
			failureCode: SnapshotFailureUnsupportedJobTopology,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			harness := newSnapshotServiceTestHarness(t, tt.jobType)
			req := harness.request()
			if tt.mutate != nil {
				tt.mutate(harness, req)
			}
			req.IdempotencyKey = CanonicalSnapshotKey(req)
			result, err := harness.service.Register(t.Context(), req)
			if err != nil {
				t.Fatalf("register: %v", err)
			}
			if result.Action != SnapshotActionDiscard || result.Status != model.BuildJobCanceled ||
				result.Stage != model.SnapshotStageSkipped {
				t.Fatalf("discard result = %+v", result)
			}
			if harness.pushCreator.uniqueJobs() != 0 {
				t.Fatalf("push jobs = %d, want 0", harness.pushCreator.uniqueJobs())
			}
			var operation model.SnapshotOperation
			if err := harness.db.First(&operation).Error; err != nil {
				t.Fatalf("load operation: %v", err)
			}
			if operation.FailureCode == nil || *operation.FailureCode != tt.failureCode {
				t.Fatalf("failure code = %v, want %q", operation.FailureCode, tt.failureCode)
			}
			status, err := harness.service.Status(t.Context(), operation.ImagePackName)
			if err != nil || !status.CanDeleteLocal {
				t.Fatalf("status = %+v, %v; want local deletion allowed", status, err)
			}
		})
	}
}

func TestSnapshotServiceRejectsIdentityMismatchBeforeCreatingOperation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*SnapshotRegisterRequest)
	}{
		{name: "pod UID", mutate: func(req *SnapshotRegisterRequest) { req.PodUID = "other-pod-uid" }},
		{name: "node", mutate: func(req *SnapshotRegisterRequest) { req.NodeName = "node-b" }},
		{name: "container hash", mutate: func(req *SnapshotRegisterRequest) {
			req.ContainerIDHash = utils.HashRuntimeContainerID("other-container")
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
			req := harness.request()
			tt.mutate(req)
			req.IdempotencyKey = CanonicalSnapshotKey(req)
			if _, err := harness.service.Register(t.Context(), req); err == nil {
				t.Fatal("expected identity mismatch")
			}
			var count int64
			if err := harness.db.Model(&model.SnapshotOperation{}).Count(&count).Error; err != nil {
				t.Fatalf("count operations: %v", err)
			}
			if count != 0 {
				t.Fatalf("operation count = %d, want 0", count)
			}
		})
	}
}

func TestSnapshotServiceRejectsExitCodeMismatchWhenKubeletHasTerminatedState(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	var current corev1.Pod
	if err := harness.kubeClient.Get(t.Context(), client.ObjectKeyFromObject(harness.pod), &current); err != nil {
		t.Fatalf("get source Pod: %v", err)
	}
	current.Status.ContainerStatuses[0].State.Terminated = &corev1.ContainerStateTerminated{ExitCode: 137}
	if err := harness.kubeClient.Status().Update(t.Context(), &current); err != nil {
		t.Fatalf("update source Pod status: %v", err)
	}
	req := harness.request()
	req.ExitCode = 42
	req.IdempotencyKey = CanonicalSnapshotKey(req)

	if _, err := harness.service.Register(t.Context(), req); !errors.Is(err, bizerr.Conflict.Base) {
		t.Fatalf("exit-code mismatch error = %v, want conflict", err)
	}
}

func TestSnapshotServiceRejectsNonControllingJobOwner(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	harness.pod.OwnerReferences[0].Controller = ptr.To(false)
	harness.replacePod(t, harness.pod)

	if _, err := harness.service.Register(t.Context(), harness.request()); !errors.Is(err, bizerr.Conflict.Base) {
		t.Fatalf("non-controlling owner error = %v, want conflict", err)
	}
}

func TestSnapshotServiceReturnsRetryWhenPushJobCannotBeCreated(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	harness.pushCreator.err = bizerr.Internal.K8sServiceError.New("temporary Kubernetes failure")
	result, err := harness.service.Register(t.Context(), harness.request())
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if result.Action != SnapshotActionRetry || result.RetryAfterSeconds == 0 {
		t.Fatalf("result = %+v, want retry", result)
	}
	var operation model.SnapshotOperation
	if err := harness.db.First(&operation).Error; err != nil {
		t.Fatalf("load operation: %v", err)
	}
	if operation.SnapshotStage == nil || *operation.SnapshotStage != model.SnapshotStageCaptured {
		t.Fatalf("stage = %v, want Captured", operation.SnapshotStage)
	}
}

func TestSnapshotServiceRetriesWhenKubeletTerminationStateNotYetPersisted(t *testing.T) {
	harness := newRunningSnapshotServiceTestHarness(t, model.JobTypeCustom)
	result, err := harness.service.Register(t.Context(), harness.request())
	if err != nil {
		t.Fatalf("register before kubelet terminated state: %v", err)
	}
	if result.Action != SnapshotActionRetry || result.RetryAfterSeconds == 0 {
		t.Fatalf("result = %+v, want retry", result)
	}
	if harness.pushCreator.uniqueJobs() != 0 {
		t.Fatalf("push jobs = %d, want 0", harness.pushCreator.uniqueJobs())
	}
	var count int64
	if err := harness.db.Model(&model.SnapshotOperation{}).Count(&count).Error; err != nil {
		t.Fatalf("count operations: %v", err)
	}
	if count != 0 {
		t.Fatalf("operation count = %d, want 0", count)
	}
}

func TestSnapshotServiceIgnoresTerminatingSiblingPodInTopologyCheck(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	terminating := harness.pod.DeepCopy()
	terminating.Name = "old-evicted-pod"
	terminating.UID = types.UID("old-evicted-pod-uid")
	terminating.Finalizers = []string{"crater.raids.io/test-hold"}
	harness.addPod(t, terminating)
	if err := harness.kubeClient.Delete(t.Context(), terminating); err != nil {
		t.Fatalf("mark sibling pod deleting: %v", err)
	}

	result, err := harness.service.Register(t.Context(), harness.request())
	if err != nil {
		t.Fatalf("register with terminating sibling pod: %v", err)
	}
	if result.Action != SnapshotActionQueued {
		t.Fatalf("action = %q, want queued", result.Action)
	}
	if harness.pushCreator.uniqueJobs() != 1 {
		t.Fatalf("push jobs = %d, want 1", harness.pushCreator.uniqueJobs())
	}
}

func TestSnapshotServiceAllowsLocalCleanupForTerminalFailedAndCanceledPush(t *testing.T) {
	for _, terminalStatus := range []model.BuildStatus{model.BuildJobFailed, model.BuildJobCanceled} {
		t.Run(string(terminalStatus), func(t *testing.T) {
			harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
			req := harness.request()
			first, err := harness.service.Register(t.Context(), req)
			if err != nil {
				t.Fatalf("register: %v", err)
			}
			if err := harness.db.Model(&model.SnapshotOperation{}).
				Where("image_pack_name = ?", first.OperationID).
				Update("status", terminalStatus).Error; err != nil {
				t.Fatalf("mark terminal status: %v", err)
			}

			status, err := harness.service.Status(t.Context(), first.OperationID)
			if err != nil {
				t.Fatalf("status: %v", err)
			}
			if !status.CanDeleteLocal {
				t.Fatalf("CanDeleteLocal = false for terminal status %s, want true", terminalStatus)
			}

			replay, err := harness.service.Register(t.Context(), req)
			if err != nil {
				t.Fatalf("replay register: %v", err)
			}
			if replay.Action != SnapshotActionDiscard {
				t.Fatalf("replay action = %q for terminal status %s, want discard", replay.Action, terminalStatus)
			}
		})
	}
}

func TestSnapshotServiceResumeRegistrationDoesNotRegressConcurrentFinalize(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	harness.pushCreator.onCreatePush = func(req *packer.SnapshotPushReq) {
		// Simulate BuildKitReconciler finalizing the operation before Register writes Pushing.
		if err := harness.db.Model(&model.SnapshotOperation{}).
			Where("image_pack_name = ?", req.ImagePackName).
			Updates(map[string]any{
				"status":         model.BuildJobFinished,
				"snapshot_stage": model.SnapshotStageCompleted,
			}).Error; err != nil {
			t.Errorf("simulate concurrent finalize: %v", err)
		}
	}

	result, err := harness.service.Register(t.Context(), harness.request())
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if result.Action != SnapshotActionAlreadyFinished || result.Status != model.BuildJobFinished ||
		result.Stage != model.SnapshotStageCompleted {
		t.Fatalf("registration result = %+v, want already_finished/Finished/Completed", result)
	}
	var operation model.SnapshotOperation
	if err := harness.db.First(&operation).Error; err != nil {
		t.Fatalf("load operation: %v", err)
	}
	if operation.Status != model.BuildJobFinished ||
		operation.SnapshotStage == nil || *operation.SnapshotStage != model.SnapshotStageCompleted {
		t.Fatalf("operation regressed after concurrent finalize: status=%s stage=%v", operation.Status, operation.SnapshotStage)
	}
}

type snapshotServiceTestHarness struct {
	service     *SnapshotService
	db          *gorm.DB
	kubeClient  client.Client
	registry    *snapshotRegistryStub
	pushCreator *snapshotPushCreatorStub
	pod         *corev1.Pod
}

type snapshotServiceTestJobRow struct {
	gorm.Model
	UserID     uint          `gorm:"not null"`
	AccountID  uint          `gorm:"not null"`
	JobName    string        `gorm:"uniqueIndex;not null"`
	JobType    model.JobType `gorm:"not null"`
	Nodes      datatypes.JSONType[[]string]
	Attributes datatypes.JSONType[*batch.Job]
}

func (snapshotServiceTestJobRow) TableName() string {
	return "jobs"
}

func newSnapshotServiceTestHarness(t *testing.T, jobType model.JobType) *snapshotServiceTestHarness {
	t.Helper()
	return newSnapshotServiceTestHarnessWithState(t, jobType, true)
}

func newRunningSnapshotServiceTestHarness(t *testing.T, jobType model.JobType) *snapshotServiceTestHarness {
	t.Helper()
	return newSnapshotServiceTestHarnessWithState(t, jobType, false)
}

func newSnapshotServiceTestHarnessWithState(
	t *testing.T,
	jobType model.JobType,
	terminated bool,
) *snapshotServiceTestHarness {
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
	if err := db.AutoMigrate(&model.User{}, &model.SnapshotOperation{}, &snapshotServiceTestJobRow{}); err != nil {
		t.Fatalf("migrate test tables: %v", err)
	}
	user := model.User{Model: gorm.Model{ID: 7}, Name: "alice", Space: "/alice"}
	if err := db.Omit(clause.Associations).Create(&user).Error; err != nil {
		t.Fatalf("create user: %v", err)
	}
	jobUID := types.UID("source-job-uid")
	liveJob := &batch.Job{ObjectMeta: metav1.ObjectMeta{
		Name: "source-job", Namespace: "crater-workspace", UID: jobUID,
		Labels: map[string]string{"crater.raids.io/base-url": "source-task"},
	}}
	job := snapshotServiceTestJobRow{
		Model: gorm.Model{ID: 11}, JobName: "source-job", UserID: user.ID, AccountID: 3,
		JobType: jobType, Nodes: datatypes.NewJSONType([]string{snapshotTestNodeName}),
		Attributes: datatypes.NewJSONType(liveJob),
	}
	if err := db.Omit(clause.Associations).Create(&job).Error; err != nil {
		t.Fatalf("create source job: %v", err)
	}
	exitedAt := time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC)
	containerStatus := corev1.ContainerStatus{
		Name: "main", ContainerID: "containerd://container-id",
	}
	podPhase := corev1.PodRunning
	if terminated {
		podPhase = corev1.PodFailed
		containerStatus.State.Terminated = &corev1.ContainerStateTerminated{
			ContainerID: "containerd://container-id",
			ExitCode:    137,
			Reason:      "OOMKilled",
			StartedAt:   metav1.NewTime(exitedAt.Add(-5 * time.Minute)),
			FinishedAt:  metav1.NewTime(exitedAt),
		}
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "source-pod", Namespace: "crater-workspace", UID: types.UID("source-pod-uid"),
			Labels: map[string]string{"crater.raids.io/base-url": "source-task"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch.volcano.sh/v1alpha1", Kind: "Job", Name: job.JobName,
				UID: jobUID, Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   snapshotTestNodeName,
			Containers: []corev1.Container{{Name: "main", Image: "registry.example/base:latest"}},
		},
		Status: corev1.PodStatus{
			Phase:             podPhase,
			ContainerStatuses: []corev1.ContainerStatus{containerStatus},
		},
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	registry := &snapshotRegistryStub{}
	pushCreator := &snapshotPushCreatorStub{}
	service := NewSnapshotService(
		db, kubeClient, registry, pushCreator, "crater-workspace", "registry.example",
	)
	return &snapshotServiceTestHarness{
		service: service, db: db, kubeClient: kubeClient,
		registry: registry, pushCreator: pushCreator, pod: pod.DeepCopy(),
	}
}

func (h *snapshotServiceTestHarness) request() *SnapshotRegisterRequest {
	exitedAt := time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC)
	req := SnapshotRegisterRequest{
		NodeName: snapshotTestNodeName, Namespace: "crater-workspace", PodName: h.pod.Name,
		PodUID: string(h.pod.UID), ContainerName: "main",
		ContainerIDHash: utils.HashRuntimeContainerID("container-id"),
		LocalReference:  "localhost/crater-snapshot:0123456789abcdef",
		ExitCode:        137, ExitedAt: exitedAt, ObservedReason: "OOMKilled",
		CapturedAt: exitedAt.Add(time.Second), DaemonVersion: "test",
	}
	req.IdempotencyKey = CanonicalSnapshotKey(&req)
	return &req
}

func (h *snapshotServiceTestHarness) replacePod(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	desiredStatus := pod.Status.DeepCopy()
	var current corev1.Pod
	if err := h.kubeClient.Get(t.Context(), client.ObjectKeyFromObject(pod), &current); err != nil {
		t.Fatalf("get current pod: %v", err)
	}
	pod.ResourceVersion = current.ResourceVersion
	if err := h.kubeClient.Update(t.Context(), pod); err != nil {
		t.Fatalf("update pod: %v", err)
	}
	pod.Status = *desiredStatus
	if err := h.kubeClient.Status().Update(t.Context(), pod); err != nil {
		t.Fatalf("update pod status: %v", err)
	}
}

func (h *snapshotServiceTestHarness) addPod(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	pod.ResourceVersion = ""
	if err := h.kubeClient.Create(t.Context(), pod); err != nil {
		t.Fatalf("create extra pod: %v", err)
	}
}
