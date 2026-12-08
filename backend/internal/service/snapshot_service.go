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
	"regexp"
	"strings"
	"time"

	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
	"github.com/raids-lab/crater/pkg/crclient"
	"github.com/raids-lab/crater/pkg/packer"
	"github.com/raids-lab/crater/pkg/utils"
)

const (
	SnapshotDaemonInternalTokenEnv = "CRATER_SNAPSHOT_DAEMON_INTERNAL_TOKEN" // #nosec G101 -- environment variable name only.

	SnapshotFailureExpectedTermination    = "ExpectedTermination"
	SnapshotFailureShortLivedExit         = "ShortLivedExit"
	SnapshotFailurePodDeleting            = "PodDeleting"
	SnapshotFailureNonOOMCustomExit       = "NonOOMCustomExit"
	SnapshotFailureUnsupportedJobTopology = "UnsupportedJobTopology"
	SnapshotFailureUnsupportedJobType     = "UnsupportedJobType"

	SnapshotActionQueued          SnapshotAction = "queued"
	SnapshotActionDiscard         SnapshotAction = "discard"
	SnapshotActionAlreadyFinished SnapshotAction = "already_finished"
	SnapshotActionRetry           SnapshotAction = "retry"

	defaultSnapshotRetention      = 90 * time.Minute
	defaultSnapshotRetry          = 10 * time.Second
	defaultSnapshotMinRunDuration = 30 * time.Second
	maximumImageLinkLength        = 128
	snapshotOperationRetention    = 90 * 24 * time.Hour
	maximumSnapshotOperations     = 10000
)

var (
	snapshotHashPattern           = regexp.MustCompile(`^[a-f0-9]{64}$`)
	snapshotLocalReferencePattern = regexp.MustCompile(`^localhost/crater-snapshot:[a-f0-9]{16,64}$`)
	snapshotRepositoryInvalid     = regexp.MustCompile(`[^a-z0-9._-]+`)
)

type SnapshotAction string

type SnapshotRegisterRequest struct {
	IdempotencyKey  string    `json:"idempotencyKey" binding:"required,len=64"`
	NodeName        string    `json:"nodeName" binding:"required,max=253"`
	Namespace       string    `json:"namespace" binding:"required,max=63"`
	PodName         string    `json:"podName" binding:"required,max=253"`
	PodUID          string    `json:"podUID" binding:"required,max=64"`
	ContainerName   string    `json:"containerName" binding:"required,max=63"`
	ContainerIDHash string    `json:"containerIDHash" binding:"required,len=64"`
	LocalReference  string    `json:"localReference" binding:"required,max=512"`
	ExitCode        int32     `json:"exitCode"`
	ExitedAt        time.Time `json:"exitedAt" binding:"required"`
	ObservedReason  string    `json:"observedReason" binding:"max=128"`
	CapturedAt      time.Time `json:"capturedAt" binding:"required"`
	DaemonVersion   string    `json:"daemonVersion" binding:"max=64"`
}

type SnapshotRegistration struct {
	OperationID           string              `json:"operationID"`
	Action                SnapshotAction      `json:"action"`
	Status                model.BuildStatus   `json:"status"`
	Stage                 model.SnapshotStage `json:"stage,omitempty"`
	LocalRetentionSeconds int64               `json:"localRetentionSeconds"`
	RetryAfterSeconds     int64               `json:"retryAfterSeconds,omitempty"`
}

type SnapshotOperationStatus struct {
	OperationID       string              `json:"operationID"`
	Stage             model.SnapshotStage `json:"stage,omitempty"`
	Status            model.BuildStatus   `json:"status"`
	CanDeleteLocal    bool                `json:"canDeleteLocal"`
	RetryAfterSeconds int64               `json:"retryAfterSeconds,omitempty"`
}

type ManualSnapshotRequest struct {
	JobName         string
	UserID          uint
	AccountID       uint
	IsPlatformAdmin bool
}

type snapshotProjectRegistry interface {
	CheckOrCreateProjectForUser(ctx context.Context, userName string) error
}

type snapshotPushCreator interface {
	CreateSnapshotPush(ctx context.Context, data *packer.SnapshotPushReq) error
	CreateFromSnapshot(ctx context.Context, data *packer.SnapshotReq) error
}

type SnapshotService struct {
	db                 *gorm.DB
	kubeClient         client.Client
	registry           snapshotProjectRegistry
	pushCreator        snapshotPushCreator
	workspaceNamespace string
	registryServer     string
	localRetention     time.Duration
	minRunDuration     time.Duration
	manualImageLink    func(imageLink, username string) (string, error)
	clock              func() time.Time
}

type authoritativeSnapshotSource struct {
	job          model.Job
	user         model.User
	jobUID       string
	retryPending bool
	skipCode     string
	skipMessage  string
}

func NewSnapshotService(
	db *gorm.DB,
	kubeClient client.Client,
	registry snapshotProjectRegistry,
	pushCreator snapshotPushCreator,
	workspaceNamespace,
	registryServer string,
) *SnapshotService {
	return &SnapshotService{
		db: db, kubeClient: kubeClient, registry: registry, pushCreator: pushCreator,
		workspaceNamespace: strings.TrimSpace(workspaceNamespace),
		registryServer:     strings.TrimSuffix(strings.TrimSpace(registryServer), "/"),
		localRetention:     defaultSnapshotRetention,
		minRunDuration:     defaultSnapshotMinRunDuration,
		clock:              time.Now,
		manualImageLink: func(imageLink, username string) (string, error) {
			return utils.GenerateNewImageLinkForDockerfileBuild(imageLink, username, "", "")
		},
	}
}

//nolint:gocyclo // Manual Snapshot validation intentionally fails closed at each authoritative boundary.
func (s *SnapshotService) CreateManual(ctx context.Context, req ManualSnapshotRequest) (string, error) {
	req.JobName = strings.TrimSpace(req.JobName)
	if req.JobName == "" || req.UserID == 0 {
		return "", bizerr.BadRequest.ParameterError.New("manual Snapshot job and user are required")
	}
	query := s.db.WithContext(ctx).Where("job_name = ?", req.JobName)
	if !req.IsPlatformAdmin {
		query = query.Where("user_id = ? AND account_id = ?", req.UserID, req.AccountID)
	}
	var job model.Job
	if err := query.First(&job).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "", bizerr.NotFound.DataBaseNotFound.Wrap(err, "source job not found")
		}
		return "", bizerr.Internal.DatabaseError.Wrap(err, "failed to read source job")
	}
	var user model.User
	if err := s.db.WithContext(ctx).First(&user, req.UserID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "", bizerr.NotFound.DataBaseNotFound.Wrap(err, "snapshot user not found")
		}
		return "", bizerr.Internal.DatabaseError.Wrap(err, "failed to read snapshot user")
	}
	vcjob := job.Attributes.Data()
	if vcjob == nil {
		return "", bizerr.Conflict.ResourceStatusError.New("source job metadata is missing")
	}
	nodes := job.Nodes.Data()
	if len(nodes) != 1 || strings.TrimSpace(nodes[0]) == "" {
		return "", bizerr.Conflict.ResourceStatusError.New("manual Snapshot requires exactly one node")
	}
	baseURL := vcjob.Labels[crclient.LabelKeyBaseURL]
	if baseURL == "" {
		return "", bizerr.Conflict.ResourceStatusError.New("source job selector is missing")
	}
	var pods corev1.PodList
	if err := s.kubeClient.List(
		ctx,
		&pods,
		client.InNamespace(vcjob.Namespace),
		client.MatchingLabels{crclient.LabelKeyBaseURL: baseURL},
	); err != nil {
		return "", bizerr.Internal.K8sServiceError.Wrap(err, "failed to list source job Pods")
	}
	if len(pods.Items) != 1 {
		return "", bizerr.Conflict.ResourceStatusError.New("manual Snapshot requires exactly one Pod")
	}
	pod := &pods.Items[0]
	if pod.Status.Phase != corev1.PodRunning {
		return "", bizerr.Conflict.ResourceStatusError.New("source Pod is not running")
	}
	if len(pod.Spec.Containers) != 1 {
		return "", bizerr.Conflict.ResourceStatusError.New("manual Snapshot requires exactly one regular container")
	}
	if err := s.registry.CheckOrCreateProjectForUser(ctx, user.Name); err != nil {
		return "", bizerr.Internal.ThirdPartyApiError.Wrap(err, "failed to prepare snapshot registry project")
	}
	imageLink, err := s.manualImageLink(pod.Spec.Containers[0].Image, user.Name)
	if err != nil {
		return "", bizerr.BadRequest.ParameterError.Wrap(err, "failed to generate snapshot image link")
	}
	if err := s.pushCreator.CreateFromSnapshot(ctx, &packer.SnapshotReq{
		UserID: req.UserID, IsAdmin: req.IsPlatformAdmin,
		Namespace: vcjob.Namespace, PodName: pod.Name,
		ContainerName: pod.Spec.Containers[0].Name, NodeName: nodes[0],
		Description: "Snapshot of " + job.JobName,
		ImageLink:   imageLink, BuildSource: model.Snapshot,
		SourceJobName: job.JobName, SourceJobUID: string(vcjob.UID), SourceJobType: job.JobType,
		SourcePodUID:          string(pod.UID),
		SourceContainerIDHash: hashContainerStatus(pod.Status.ContainerStatuses, pod.Spec.Containers[0].Name),
		Trigger:               model.SnapshotTriggerManual,
		Tolerations:           snapshotJobTolerations(),
	}); err != nil {
		return "", bizerr.Internal.K8sServiceError.Wrap(err, "failed to create manual Snapshot job")
	}
	return imageLink, nil
}

func hashContainerStatus(statuses []corev1.ContainerStatus, containerName string) string {
	for i := range statuses {
		if statuses[i].Name == containerName {
			return utils.HashRuntimeContainerID(statuses[i].ContainerID)
		}
	}
	return ""
}

func snapshotJobTolerations() []corev1.Toleration {
	return []corev1.Toleration{
		{
			Key:      "crater.raids.io/account",
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		},
		{
			Key:      "node.kubernetes.io/unschedulable",
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		},
	}
}

func (s *SnapshotService) Register(
	ctx context.Context,
	req *SnapshotRegisterRequest,
) (*SnapshotRegistration, error) {
	normalized, canonicalKey, err := s.normalizeRegisterRequest(req)
	if err != nil {
		return nil, err
	}

	existing, err := s.findByIdempotencyKey(ctx, canonicalKey)
	if err == nil {
		return s.resumeRegistration(ctx, existing, &normalized)
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to check snapshot idempotency key")
	}

	source, err := s.resolveAuthoritativeSource(ctx, &normalized)
	if err != nil {
		return nil, err
	}
	if source.retryPending {
		return &SnapshotRegistration{
			Action:                SnapshotActionRetry,
			Status:                model.BuildJobInitial,
			Stage:                 model.SnapshotStageCaptured,
			LocalRetentionSeconds: int64(s.localRetention / time.Second),
			RetryAfterSeconds:     int64(defaultSnapshotRetry / time.Second),
		}, nil
	}
	imageLink, err := s.buildTargetImageLink(source.user.Name, source.job.JobName, canonicalKey)
	if err != nil {
		return nil, err
	}
	operation := newAutomaticSnapshotOperation(&normalized, source, canonicalKey, imageLink, s.workspaceNamespace)
	stored, _, err := s.createOrGetOperation(ctx, operation)
	if err != nil {
		return nil, err
	}
	if err := s.pruneSnapshotOperations(ctx); err != nil {
		klog.ErrorS(err, "failed to prune completed Snapshot operations")
	}
	return s.resumeRegistration(ctx, stored, &normalized)
}

func (s *SnapshotService) Status(ctx context.Context, operationID string) (*SnapshotOperationStatus, error) {
	operationID = strings.TrimSpace(operationID)
	if operationID == "" {
		return nil, bizerr.BadRequest.MissingParameter.New("snapshot operation ID is required")
	}
	var operation model.SnapshotOperation
	if err := s.db.WithContext(ctx).
		Where("image_pack_name = ? AND build_source = ?", operationID, model.Snapshot).
		First(&operation).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, bizerr.NotFound.DataBaseNotFound.Wrap(err, "snapshot operation not found")
		}
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to load snapshot operation")
	}
	stage := snapshotOperationStage(&operation)
	canDelete := operation.Status.IsTerminal()
	response := &SnapshotOperationStatus{
		OperationID:    operation.ImagePackName,
		Stage:          stage,
		Status:         operation.Status,
		CanDeleteLocal: canDelete,
	}
	if !canDelete {
		response.RetryAfterSeconds = int64(defaultSnapshotRetry / time.Second)
	}
	return response, nil
}

func CanonicalSnapshotKey(req *SnapshotRegisterRequest) string {
	if req == nil {
		return ""
	}
	return utils.CanonicalSnapshotEventKey(
		req.Namespace,
		req.PodUID,
		req.ContainerName,
		req.ContainerIDHash,
	)
}

//nolint:gocyclo // Registration validation reports one precise error for each untrusted field group.
func (s *SnapshotService) normalizeRegisterRequest(
	req *SnapshotRegisterRequest,
) (SnapshotRegisterRequest, string, error) {
	if req == nil {
		return SnapshotRegisterRequest{}, "", bizerr.BadRequest.InvalidRequest.New("Snapshot registration is required")
	}
	normalized := *req
	req = &normalized
	req.IdempotencyKey = strings.ToLower(strings.TrimSpace(req.IdempotencyKey))
	req.NodeName = strings.TrimSpace(req.NodeName)
	req.Namespace = strings.TrimSpace(req.Namespace)
	req.PodName = strings.TrimSpace(req.PodName)
	req.PodUID = strings.TrimSpace(req.PodUID)
	req.ContainerName = strings.TrimSpace(req.ContainerName)
	req.ContainerIDHash = strings.ToLower(strings.TrimSpace(req.ContainerIDHash))
	req.LocalReference = strings.TrimSpace(req.LocalReference)
	req.ObservedReason = strings.TrimSpace(req.ObservedReason)
	req.DaemonVersion = strings.TrimSpace(req.DaemonVersion)
	req.ExitedAt = req.ExitedAt.UTC()
	req.CapturedAt = req.CapturedAt.UTC()

	if req.Namespace != s.workspaceNamespace {
		return *req, "", bizerr.BadRequest.ParameterError.New("snapshot namespace is not the configured workspace namespace")
	}
	for field, problems := range map[string][]string{
		"namespace":     validation.IsDNS1123Label(req.Namespace),
		"podName":       validation.IsDNS1123Subdomain(req.PodName),
		"nodeName":      validation.IsDNS1123Subdomain(req.NodeName),
		"containerName": validation.IsDNS1123Label(req.ContainerName),
	} {
		if len(problems) > 0 {
			return *req, "", bizerr.BadRequest.ParameterError.New(field + " is invalid")
		}
	}
	if req.PodUID == "" || len(req.PodUID) > 64 {
		return *req, "", bizerr.BadRequest.ParameterError.New("podUID is invalid")
	}
	if !snapshotHashPattern.MatchString(req.ContainerIDHash) {
		return *req, "", bizerr.BadRequest.ParameterError.New("containerIDHash must be a lowercase SHA-256 value")
	}
	if !snapshotLocalReferencePattern.MatchString(req.LocalReference) {
		return *req, "", bizerr.BadRequest.ParameterError.New("localReference is outside the snapshot repository")
	}
	if req.ExitedAt.IsZero() || req.CapturedAt.IsZero() || req.CapturedAt.Before(req.ExitedAt) {
		return *req, "", bizerr.BadRequest.ParameterError.New("snapshot timestamps are invalid")
	}
	if len(req.ObservedReason) > 128 || len(req.DaemonVersion) > 64 {
		return *req, "", bizerr.BadRequest.ParameterError.New("snapshot metadata exceeds its length limit")
	}
	canonicalKey := CanonicalSnapshotKey(req)
	if !snapshotHashPattern.MatchString(req.IdempotencyKey) || req.IdempotencyKey != canonicalKey {
		return *req, "", bizerr.Conflict.ResourceStatusError.New("snapshot idempotency key does not match the canonical event")
	}
	return *req, canonicalKey, nil
}

//nolint:gocyclo // Source authorization keeps each identity and topology check explicit.
func (s *SnapshotService) resolveAuthoritativeSource(
	ctx context.Context,
	req *SnapshotRegisterRequest,
) (*authoritativeSnapshotSource, error) {
	var pod corev1.Pod
	if err := s.kubeClient.Get(ctx, client.ObjectKey{Namespace: req.Namespace, Name: req.PodName}, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, bizerr.NotFound.K8sResourceNotFound.Wrap(err, "source Pod not found")
		}
		return nil, bizerr.Internal.K8sServiceError.Wrap(err, "failed to read source Pod")
	}
	if string(pod.UID) != req.PodUID || pod.Spec.NodeName != req.NodeName {
		return nil, bizerr.Conflict.ResourceStatusError.New("source Pod identity or node changed")
	}
	containerFound := false
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == req.ContainerName {
			containerFound = true
			break
		}
	}
	if !containerFound {
		return nil, bizerr.Conflict.ResourceStatusError.New("source container is not part of the Pod")
	}
	terminated, err := findTerminatedContainerState(&pod, req.ContainerName, req.ContainerIDHash, req.ExitCode)
	if err != nil {
		return nil, err
	}

	owner, err := snapshotJobOwner(&pod)
	if err != nil {
		return nil, err
	}
	var sourceJob model.Job
	if err := s.db.WithContext(ctx).Where("job_name = ?", owner.Name).First(&sourceJob).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, bizerr.NotFound.DataBaseNotFound.Wrap(err, "source Crater job not found")
		}
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to read source Crater job")
	}
	var sourceUser model.User
	if err := s.db.WithContext(ctx).First(&sourceUser, sourceJob.UserID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, bizerr.NotFound.DataBaseNotFound.Wrap(err, "source job user not found")
		}
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to read source job user")
	}
	jobUID := string(owner.UID)
	if liveJob := sourceJob.Attributes.Data(); liveJob != nil && liveJob.UID != "" {
		if jobUID != "" && liveJob.UID != owner.UID {
			return nil, bizerr.Conflict.ResourceStatusError.New("source Job UID changed")
		}
		jobUID = string(liveJob.UID)
	}
	if jobUID == "" {
		return nil, bizerr.Conflict.ResourceStatusError.New("source Job UID is missing")
	}

	source := &authoritativeSnapshotSource{job: sourceJob, user: sourceUser, jobUID: jobUID}
	if !pod.DeletionTimestamp.IsZero() {
		source.skipCode = SnapshotFailurePodDeleting
		source.skipMessage = "pods being deleted are not retained for automatic snapshots"
		return source, nil
	}
	if req.ExitCode == 0 {
		source.skipCode = SnapshotFailureExpectedTermination
		source.skipMessage = "normal container exit is not retained"
		return source, nil
	}
	if !supportsAutomaticSnapshot(sourceJob.JobType) {
		source.skipCode = SnapshotFailureUnsupportedJobType
		source.skipMessage = "the source job type does not support automatic snapshots"
		return source, nil
	}
	if terminated == nil {
		source.retryPending = true
		return source, nil
	}
	if isShortLivedInteractiveExit(sourceJob.JobType, terminated, req.ExitedAt, s.minRunDuration) {
		source.skipCode = SnapshotFailureShortLivedExit
		source.skipMessage = "interactive container ran shorter than the minimum snapshot duration"
		return source, nil
	}
	if sourceJob.JobType == model.JobTypeCustom && terminated.Reason != "OOMKilled" {
		source.skipCode = SnapshotFailureNonOOMCustomExit
		source.skipMessage = "custom jobs only retain automatic snapshots on OOMKilled"
		return source, nil
	}
	if len(pod.Spec.Containers) != 1 || !singleNodeJob(&sourceJob, req.NodeName) {
		source.skipCode = SnapshotFailureUnsupportedJobTopology
		source.skipMessage = "automatic snapshots require one Pod, one node, and one regular container"
		return source, nil
	}
	var pods corev1.PodList
	if err := s.kubeClient.List(ctx, &pods, client.InNamespace(req.Namespace)); err != nil {
		return nil, bizerr.Internal.K8sServiceError.Wrap(err, "failed to verify source job topology")
	}
	if countPodsForOwner(pods.Items, owner) != 1 {
		source.skipCode = SnapshotFailureUnsupportedJobTopology
		source.skipMessage = "automatic snapshots require one Pod, one node, and one regular container"
	}
	return source, nil
}

func findTerminatedContainerState(
	pod *corev1.Pod,
	containerName, expectedHash string,
	expectedExitCode int32,
) (*corev1.ContainerStateTerminated, error) {
	for i := range pod.Status.ContainerStatuses {
		status := &pod.Status.ContainerStatuses[i]
		if status.Name != containerName {
			continue
		}
		if terminated := status.State.Terminated; terminated != nil {
			cid := strings.TrimSpace(terminated.ContainerID)
			if cid == "" {
				cid = strings.TrimSpace(status.ContainerID)
			}
			if cid != "" && utils.HashRuntimeContainerID(cid) != expectedHash {
				return nil, bizerr.Conflict.ResourceStatusError.New("source container ID changed")
			}
			if terminated.ExitCode != expectedExitCode {
				return nil, bizerr.Conflict.ResourceStatusError.New("source container exit code changed")
			}
			return terminated, nil
		}
		if last := status.LastTerminationState.Terminated; last != nil {
			cid := strings.TrimSpace(last.ContainerID)
			if cid != "" && utils.HashRuntimeContainerID(cid) == expectedHash {
				if last.ExitCode != expectedExitCode {
					return nil, bizerr.Conflict.ResourceStatusError.New("source container exit code changed")
				}
				return last, nil
			}
		}
		if cid := strings.TrimSpace(status.ContainerID); cid != "" &&
			utils.HashRuntimeContainerID(cid) != expectedHash {
			return nil, bizerr.Conflict.ResourceStatusError.New("source container ID changed")
		}
		return nil, nil
	}
	return nil, nil
}

func isShortLivedInteractiveExit(
	jobType model.JobType,
	terminated *corev1.ContainerStateTerminated,
	exitedAt time.Time,
	minRunDuration time.Duration,
) bool {
	if (jobType != model.JobTypeJupyter && jobType != model.JobTypeWebIDE) ||
		minRunDuration <= 0 || terminated == nil || terminated.StartedAt.IsZero() {
		return false
	}
	finishedAt := terminated.FinishedAt.Time
	if finishedAt.IsZero() {
		finishedAt = exitedAt
	}
	if finishedAt.IsZero() {
		return false
	}
	return finishedAt.Sub(terminated.StartedAt.Time) < minRunDuration
}

func snapshotJobOwner(pod *corev1.Pod) (*metav1.OwnerReference, error) {
	for i := range pod.OwnerReferences {
		owner := &pod.OwnerReferences[i]
		if owner.Kind == "Job" && strings.HasPrefix(owner.APIVersion, "batch.volcano.sh/") &&
			owner.UID != "" && owner.Controller != nil && *owner.Controller {
			return owner, nil
		}
	}
	return nil, bizerr.Conflict.ResourceStatusError.New("source Pod has no controlling Volcano Job owner")
}

func supportsAutomaticSnapshot(jobType model.JobType) bool {
	return jobType == model.JobTypeJupyter || jobType == model.JobTypeWebIDE || jobType == model.JobTypeCustom
}

func singleNodeJob(job *model.Job, nodeName string) bool {
	if job == nil {
		return false
	}
	nodes := job.Nodes.Data()
	return len(nodes) == 1 && nodes[0] == nodeName
}

func countPodsForOwner(pods []corev1.Pod, owner *metav1.OwnerReference) int {
	count := 0
	for i := range pods {
		if !pods[i].DeletionTimestamp.IsZero() {
			continue
		}
		for j := range pods[i].OwnerReferences {
			candidate := pods[i].OwnerReferences[j]
			if candidate.Kind == owner.Kind && candidate.Name == owner.Name &&
				(owner.UID == "" || candidate.UID == owner.UID) {
				count++
				break
			}
		}
	}
	return count
}

func newAutomaticSnapshotOperation(
	req *SnapshotRegisterRequest,
	source *authoritativeSnapshotSource,
	idempotencyKey,
	imageLink,
	imageNamespace string,
) *model.SnapshotOperation {
	description := "Automatic snapshot of " + source.job.JobName
	jobName := source.job.JobName
	jobUID := source.jobUID
	jobType := source.job.JobType
	podName := req.PodName
	podUID := req.PodUID
	containerName := req.ContainerName
	containerIDHash := req.ContainerIDHash
	nodeName := req.NodeName
	trigger := model.SnapshotTriggerTaskExit
	localReference := req.LocalReference
	exitCode := req.ExitCode
	terminationReason := req.ObservedReason
	stage := model.SnapshotStageCaptured
	status := model.BuildJobPending
	var failureCode, failureMessage *string
	if source.skipCode != "" {
		stage = model.SnapshotStageSkipped
		status = model.BuildJobCanceled
		failureCode = &source.skipCode
		failureMessage = &source.skipMessage
	}
	return &model.SnapshotOperation{
		UserID: source.user.ID, ImagePackName: automaticSnapshotOperationID(idempotencyKey),
		ImageLink: imageLink, NameSpace: imageNamespace, Status: status,
		Description: &description, BuildSource: model.Snapshot,
		Tags:          datatypes.NewJSONType([]string{"automatic-snapshot"}),
		Archs:         datatypes.NewJSONType([]string{}),
		SourceJobName: &jobName, SourceJobUID: &jobUID, SourceJobType: &jobType,
		SourcePodName: &podName, SourcePodUID: &podUID,
		SourceContainerName: &containerName, SourceContainerIDHash: &containerIDHash,
		SourceNodeName: &nodeName, SnapshotTrigger: &trigger, SnapshotStage: &stage,
		ExitCode: &exitCode, TerminationReason: optionalString(terminationReason),
		FailureCode: failureCode, FailureMessage: failureMessage,
		IdempotencyKey: &idempotencyKey, LocalReference: &localReference,
		CapturedAt: &req.CapturedAt,
	}
}

func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func automaticSnapshotOperationID(idempotencyKey string) string {
	return "autosnap-" + idempotencyKey[:20]
}

func (s *SnapshotService) createOrGetOperation(
	ctx context.Context,
	operation *model.SnapshotOperation,
) (*model.SnapshotOperation, bool, error) {
	result := s.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "idempotency_key"}}, DoNothing: true,
	}).Create(operation)
	if result.Error != nil {
		return nil, false, bizerr.Internal.DatabaseError.Wrap(result.Error, "failed to create snapshot operation")
	}
	stored, err := s.findByIdempotencyKey(ctx, *operation.IdempotencyKey)
	if err != nil {
		return nil, false, bizerr.Internal.DatabaseError.Wrap(err, "failed to reload snapshot operation")
	}
	return stored, result.RowsAffected == 1, nil
}

func (s *SnapshotService) findByIdempotencyKey(ctx context.Context, key string) (*model.SnapshotOperation, error) {
	var operation model.SnapshotOperation
	err := s.db.WithContext(ctx).Where("idempotency_key = ?", key).First(&operation).Error
	return &operation, err
}

// pruneSnapshotOperations bounds completed history while preserving active operations.
func (s *SnapshotService) pruneSnapshotOperations(ctx context.Context) error {
	terminalStatuses := []model.BuildStatus{
		model.BuildJobFinished, model.BuildJobFailed, model.BuildJobCanceled,
	}
	cutoff := s.clock().UTC().Add(-snapshotOperationRetention)
	if err := s.db.WithContext(ctx).Unscoped().
		Where("status IN ? AND created_at < ?", terminalStatuses, cutoff).
		Delete(&model.SnapshotOperation{}).Error; err != nil {
		return err
	}

	var excess []model.SnapshotOperation
	if err := s.db.WithContext(ctx).
		Where("status IN ?", terminalStatuses).
		Order("created_at DESC").Offset(maximumSnapshotOperations).
		Find(&excess).Error; err != nil {
		return err
	}
	if len(excess) == 0 {
		return nil
	}
	ids := make([]uint, 0, len(excess))
	for i := range excess {
		ids = append(ids, excess[i].ID)
	}
	return s.db.WithContext(ctx).Unscoped().
		Where("id IN ? AND status IN ?", ids, terminalStatuses).
		Delete(&model.SnapshotOperation{}).Error
}

func (s *SnapshotService) resumeRegistration(
	ctx context.Context,
	operation *model.SnapshotOperation,
	req *SnapshotRegisterRequest,
) (*SnapshotRegistration, error) {
	if err := validateRegistrationReplay(operation, req); err != nil {
		return nil, err
	}
	stage := snapshotOperationStage(operation)
	if operation.Status == model.BuildJobFinished {
		return s.registrationResponse(operation, SnapshotActionAlreadyFinished), nil
	}
	if operation.Status.IsTerminal() {
		return s.registrationResponse(operation, SnapshotActionDiscard), nil
	}
	if stage == model.SnapshotStageFinalizing {
		return s.registrationResponse(operation, SnapshotActionQueued), nil
	}
	if err := s.ensureSnapshotProject(ctx, operation.UserID); err != nil {
		return nil, err
	}
	if err := s.pushCreator.CreateSnapshotPush(ctx, snapshotPushRequest(operation)); err != nil {
		klog.ErrorS(err, "failed to create snapshot push Job", "operation", operation.ImagePackName)
		return s.registrationResponse(operation, SnapshotActionRetry), nil
	}
	if stage.CanTransitionTo(model.SnapshotStagePushing) {
		terminalStatuses := []model.BuildStatus{
			model.BuildJobFinished, model.BuildJobFailed, model.BuildJobCanceled,
		}
		allowedStages := []model.SnapshotStage{
			"", model.SnapshotStageCapturing, model.SnapshotStageCaptured,
		}
		updates := map[string]any{
			"snapshot_stage": model.SnapshotStagePushing,
			"push_attempts":  gorm.Expr("CASE WHEN push_attempts < 1 THEN 1 ELSE push_attempts END"),
		}
		if operation.Status == model.BuildJobInitial {
			updates["status"] = model.BuildJobPending
		}
		if err := s.db.WithContext(ctx).Model(&model.SnapshotOperation{}).
			Where("id = ? AND status NOT IN ? AND (snapshot_stage IS NULL OR snapshot_stage IN ?)",
				operation.ID, terminalStatuses, allowedStages).
			Updates(updates).Error; err != nil {
			return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to update snapshot push stage")
		}
		if err := s.db.WithContext(ctx).First(operation, operation.ID).Error; err != nil {
			return nil, bizerr.Internal.DatabaseError.Wrap(err, "failed to reload snapshot push stage")
		}
		if operation.Status == model.BuildJobFinished {
			return s.registrationResponse(operation, SnapshotActionAlreadyFinished), nil
		}
		if operation.Status.IsTerminal() {
			return s.registrationResponse(operation, SnapshotActionDiscard), nil
		}
	}
	return s.registrationResponse(operation, SnapshotActionQueued), nil
}

//nolint:gocyclo // Replay validation compares every persisted identity field before reusing an operation.
func validateRegistrationReplay(operation *model.SnapshotOperation, req *SnapshotRegisterRequest) error {
	if operation.NameSpace != req.Namespace ||
		operation.SourcePodName == nil || *operation.SourcePodName != req.PodName ||
		operation.SourcePodUID == nil || *operation.SourcePodUID != req.PodUID ||
		operation.SourceContainerName == nil || *operation.SourceContainerName != req.ContainerName ||
		operation.SourceContainerIDHash == nil || *operation.SourceContainerIDHash != req.ContainerIDHash ||
		operation.SourceNodeName == nil || *operation.SourceNodeName != req.NodeName ||
		operation.LocalReference == nil || *operation.LocalReference != req.LocalReference ||
		operation.ExitCode == nil || *operation.ExitCode != req.ExitCode {
		return bizerr.Conflict.ResourceStatusError.New("snapshot replay metadata does not match the stored operation")
	}
	return nil
}

func (s *SnapshotService) ensureSnapshotProject(ctx context.Context, userID uint) error {
	var user model.User
	if err := s.db.WithContext(ctx).First(&user, userID).Error; err != nil {
		return bizerr.Internal.DatabaseError.Wrap(err, "failed to load snapshot owner")
	}
	if err := s.registry.CheckOrCreateProjectForUser(ctx, user.Name); err != nil {
		return bizerr.Internal.ThirdPartyApiError.Wrap(err, "failed to prepare snapshot registry project")
	}
	return nil
}

func snapshotPushRequest(operation *model.SnapshotOperation) *packer.SnapshotPushReq {
	return &packer.SnapshotPushReq{
		UserID:         operation.UserID,
		ImagePackName:  operation.ImagePackName,
		NodeName:       valueOrEmpty(operation.SourceNodeName),
		LocalReference: valueOrEmpty(operation.LocalReference),
		ImageLink:      operation.ImageLink,
		Tolerations: []corev1.Toleration{
			{Key: "crater.raids.io/account", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
			{Key: "node.kubernetes.io/unschedulable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		},
	}
}

func valueOrEmpty(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func snapshotOperationStage(operation *model.SnapshotOperation) model.SnapshotStage {
	if operation.SnapshotStage == nil {
		return ""
	}
	return *operation.SnapshotStage
}

func (s *SnapshotService) registrationResponse(
	operation *model.SnapshotOperation,
	action SnapshotAction,
) *SnapshotRegistration {
	response := &SnapshotRegistration{
		OperationID:           operation.ImagePackName,
		Action:                action,
		Status:                operation.Status,
		Stage:                 snapshotOperationStage(operation),
		LocalRetentionSeconds: int64(s.localRetention / time.Second),
	}
	if action == SnapshotActionRetry {
		response.RetryAfterSeconds = int64(defaultSnapshotRetry / time.Second)
	}
	return response
}

func (s *SnapshotService) buildTargetImageLink(username, jobName, idempotencyKey string) (string, error) {
	server := s.registryServer
	if server == "" || strings.Contains(server, "://") || strings.ContainsAny(server, " \t\r\n") {
		return "", bizerr.Internal.ServiceError.New("snapshot registry server is invalid")
	}
	username = strings.ToLower(strings.TrimSpace(username))
	if username == "" || snapshotRepositoryInvalid.MatchString(username) {
		return "", bizerr.Internal.ServiceError.New("snapshot registry username is invalid")
	}
	repository := strings.Trim(snapshotRepositoryInvalid.ReplaceAllString(strings.ToLower(jobName), "-"), ".-_")
	if repository == "" {
		repository = "job"
	}
	repository = "snapshot-" + repository
	tag := idempotencyKey[:16]
	project := "user-" + username
	maxRepositoryLength := maximumImageLinkLength - len(server) - len(project) - len(tag) - len("//:")
	if maxRepositoryLength < len("snapshot-job") {
		return "", bizerr.Internal.ServiceError.New("snapshot registry path exceeds the image-link limit")
	}
	if len(repository) > maxRepositoryLength {
		repository = strings.Trim(repository[:maxRepositoryLength], ".-_")
	}
	return fmt.Sprintf("%s/%s/%s:%s", server, project, repository, tag), nil
}
