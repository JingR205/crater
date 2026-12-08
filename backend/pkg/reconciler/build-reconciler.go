/*
Copyright 2023.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/go-logr/logr"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	batchv1 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/dao/query"
	"github.com/raids-lab/crater/pkg/config"
	"github.com/raids-lab/crater/pkg/packer"
)

type imageBuildFinalizer interface {
	Finalize(ctx context.Context, imagePackName string) (*model.Image, error)
	MarkSnapshotPushFailed(ctx context.Context, imagePackName string) error
	RecordSnapshotPushAttempts(ctx context.Context, imagePackName string, attempts int32) error
}

// BuildKitReconciler reconciles image-build Jobs with their database records.
type BuildKitReconciler struct {
	client.Client
	Scheme              *runtime.Scheme
	log                 logr.Logger
	imageBuildFinalizer imageBuildFinalizer
}

// NewBuildKitReconciler returns a new image-build reconciler.
func NewBuildKitReconciler(crClient client.Client, scheme *runtime.Scheme,
	imageBuildFinalizer imageBuildFinalizer) *BuildKitReconciler {
	return &BuildKitReconciler{
		Client:              crClient,
		Scheme:              scheme,
		log:                 ctrl.Log.WithName("BuildKit-reconciler"),
		imageBuildFinalizer: imageBuildFinalizer,
	}
}

// SetupWithManager sets up the controller with the Manager.
func (r *BuildKitReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("buildkit-reconciler").
		For(&batchv1.Job{}).
		Owns(&v1.Pod{}).
		WithOptions(controller.Options{}).
		Complete(r)
}

var (
	ImageSpace = config.GetConfig().Namespaces.Job
)

//nolint:lll // kubebuilder rbac declares
//+kubebuilder:rbac:groups=hsy.hsy.crd;"",resources=imagepacks;pods;secrets;persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=hsy.hsy.crd,resources=imagepacks/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=hsy.hsy.crd,resources=imagepacks/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the AIJob object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.13.0/pkg/reconcile

// Reconcile 主要用于同步 ImagePack 的状态到数据库中
//
//nolint:gocyclo // Reconcile keeps terminal-state and recovery branches explicit.
func (r *BuildKitReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	k := query.Kaniko

	// TODO(user): your logic here
	if req.Namespace != ImageSpace {
		return ctrl.Result{}, nil
	}

	var job batchv1.Job

	// 1. if job not found in k8s, maybe deleted by user or automatically deleted by k8s
	if err := r.Get(ctx, req.NamespacedName, &job); err != nil {
		if k8serrors.IsNotFound(err) {
			return r.handleJobNotFound(ctx, req.Name)
		} else {
			logger.Error(err, "unable to fetch job, maybe k8s api server is down")
			return ctrl.Result{Requeue: true}, err
		}
	}

	// 2. Check if this is an image-create job, ignore other jobs
	if job.Labels == nil || job.Labels["app"] != "image-create" {
		logger.V(1).Info("Ignoring job without app=image-create label", "job", job.Name)
		return ctrl.Result{}, nil
	}

	// 2b. Automatic Snapshot push Jobs are tracked solely in snapshot_operations,
	// never duplicating state into the legacy kanikos table.
	if isAutomaticSnapshotPushJob(&job) {
		return r.reconcileAutomaticSnapshotJob(ctx, &job)
	}

	// 3. fetch kaniko record from database
	kaniko, err := k.WithContext(ctx).Preload(k.User).Where(k.ImagePackName.Eq(job.Name)).First()
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// 4. if kaniko record not found, then create a new one.
			return r.handleRecordNotFound(ctx, &job)
		}
		// 5. if fetch failed, it may be caused by database connection error.
		logger.Error(err, "unable to fetch kaniko record in database")
		return ctrl.Result{Requeue: true}, err
	}

	// 6. get the job status from k8s job
	oldStatus := kaniko.Status
	jobStatus := r.getJobBuildStatus(ctx, &job)
	if kaniko.BuildSource == model.Snapshot {
		attempts := job.Status.Active + job.Status.Succeeded + job.Status.Failed
		if attempts > 0 {
			if err = r.imageBuildFinalizer.RecordSnapshotPushAttempts(ctx, kaniko.ImagePackName, attempts); err != nil {
				logger.Error(err, "failed to persist snapshot push attempts")
				return ctrl.Result{Requeue: true}, err
			}
		}
	}

	// 7. Finalize successful builds once; already-finished records stay untouched
	// so soft-deleted Images are never resurrected or retried on subsequent reconciles.
	if jobStatus == model.BuildJobFinished {
		if kaniko.Status == model.BuildJobFinished {
			return ctrl.Result{}, nil
		}
		if kaniko.BuildSource == model.Snapshot &&
			!model.CanTransitionSnapshotBuildStatus(kaniko.Status, jobStatus) {
			logger.Info("Ignoring invalid snapshot status transition",
				"job", job.Name, "current", kaniko.Status, "next", jobStatus)
			return ctrl.Result{}, nil
		}
		if _, err = r.imageBuildFinalizer.Finalize(ctx, kaniko.ImagePackName); err != nil {
			logger.Error(err, "image build finalization failed")
			return ctrl.Result{Requeue: true}, err
		}
		logger.Info("image build finalized", "job", job.Name, "previousStatus", oldStatus)
		return ctrl.Result{}, nil
	}

	if kaniko.BuildSource == model.Snapshot &&
		!model.CanTransitionSnapshotBuildStatus(kaniko.Status, jobStatus) {
		logger.Info("Ignoring invalid snapshot status transition",
			"job", job.Name, "current", kaniko.Status, "next", jobStatus)
		return ctrl.Result{}, nil
	}
	if kaniko.BuildSource == model.Snapshot && jobStatus == model.BuildJobFailed {
		if err = r.imageBuildFinalizer.MarkSnapshotPushFailed(ctx, kaniko.ImagePackName); err != nil {
			logger.Error(err, "failed to persist snapshot push failure")
			return ctrl.Result{Requeue: true}, err
		}
		return ctrl.Result{}, nil
	}

	if err = r.updateKanikoStatus(ctx, kaniko, jobStatus); err != nil {
		logger.Error(err, "kaniko record status updated failed")
		return ctrl.Result{Requeue: true}, err
	}
	logger.Info(fmt.Sprintf("buildkit pod: %s , now stage: %s, new stage: %s", job.Name, oldStatus, jobStatus))

	return ctrl.Result{}, nil
}

func isAutomaticSnapshotPushJob(job *batchv1.Job) bool {
	return job != nil && job.Labels != nil && job.Labels[packer.SnapshotOperationLabel] != ""
}

func (r *BuildKitReconciler) reconcileAutomaticSnapshotJob(
	ctx context.Context,
	job *batchv1.Job,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	db := query.Kaniko.WithContext(ctx).UnderlyingDB().Session(&gorm.Session{NewDB: true})
	var snapshot model.SnapshotOperation
	if err := db.Where("image_pack_name = ?", job.Name).First(&snapshot).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			logger.Info("snapshot operation record not found for push Job, ignoring", "job", job.Name)
			return ctrl.Result{}, nil
		}
		logger.Error(err, "unable to fetch snapshot operation in database")
		return ctrl.Result{Requeue: true}, err
	}

	attempts := job.Status.Active + job.Status.Succeeded + job.Status.Failed
	if attempts > 0 {
		if err := r.imageBuildFinalizer.RecordSnapshotPushAttempts(ctx, snapshot.ImagePackName, attempts); err != nil {
			logger.Error(err, "failed to persist snapshot push attempts")
			return ctrl.Result{Requeue: true}, err
		}
	}

	if snapshot.Status.IsTerminal() {
		return ctrl.Result{}, nil
	}

	jobStatus := r.getJobBuildStatus(ctx, job)
	if !model.CanTransitionSnapshotBuildStatus(snapshot.Status, jobStatus) {
		logger.Info("Ignoring invalid snapshot status transition",
			"job", job.Name, "current", snapshot.Status, "next", jobStatus)
		return ctrl.Result{}, nil
	}

	if jobStatus == model.BuildJobFinished {
		if _, err := r.imageBuildFinalizer.Finalize(ctx, snapshot.ImagePackName); err != nil {
			logger.Error(err, "automatic snapshot finalization failed")
			return ctrl.Result{Requeue: true}, err
		}
		logger.Info("automatic snapshot finalized", "job", job.Name, "previousStatus", snapshot.Status)
		return ctrl.Result{}, nil
	}

	if jobStatus == model.BuildJobFailed {
		if err := r.imageBuildFinalizer.MarkSnapshotPushFailed(ctx, snapshot.ImagePackName); err != nil {
			logger.Error(err, "failed to persist snapshot push failure")
			return ctrl.Result{Requeue: true}, err
		}
		return ctrl.Result{}, nil
	}

	if err := db.Model(&model.SnapshotOperation{}).
		Where("id = ?", snapshot.ID).
		Update("status", jobStatus).Error; err != nil {
		logger.Error(err, "snapshot operation status update failed")
		return ctrl.Result{Requeue: true}, err
	}
	return ctrl.Result{}, nil
}

func (r *BuildKitReconciler) handleJobNotFound(ctx context.Context, jobName string) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Job not found in k8s, maybe deleted by user or automatically deleted by k8s: " + jobName)

	k := query.Kaniko
	db := k.WithContext(ctx).UnderlyingDB().Session(&gorm.Session{NewDB: true})
	var snapshot model.SnapshotOperation
	if snapshotErr := db.Where("image_pack_name = ?", jobName).First(&snapshot).Error; snapshotErr == nil {
		if snapshot.Status.IsTerminal() {
			logger.Info("snapshot operation already in terminal state: " + string(snapshot.Status))
			return ctrl.Result{}, nil
		}
		if snapshotOperationStage(&snapshot) == model.SnapshotStageFinalizing {
			if _, err := r.imageBuildFinalizer.Finalize(ctx, snapshot.ImagePackName); err != nil {
				logger.Error(err, "failed to recover finalized snapshot after Job deletion")
				return ctrl.Result{Requeue: true}, err
			}
			return ctrl.Result{}, nil
		}
		if err := db.Model(&model.SnapshotOperation{}).
			Where("id = ?", snapshot.ID).
			Update("status", model.BuildJobCanceled).Error; err != nil {
			logger.Error(err, "failed to update snapshot operation status to canceled")
			return ctrl.Result{Requeue: true}, err
		}
		logger.Info("updated snapshot operation status to canceled: " + jobName)
		return ctrl.Result{}, nil
	} else if !errors.Is(snapshotErr, gorm.ErrRecordNotFound) {
		logger.Error(snapshotErr, "unable to fetch snapshot operation in database")
		return ctrl.Result{Requeue: true}, snapshotErr
	}

	kaniko, err := k.WithContext(ctx).Where(k.ImagePackName.Eq(jobName)).First()
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			logger.Info("kaniko record not found in database, maybe already deleted: " + jobName)
			return ctrl.Result{}, nil
		}
		// if fetch failed, it may be caused by database connection error
		logger.Error(err, "unable to fetch kaniko record in database")
		return ctrl.Result{Requeue: true}, err
	}

	// 如果数据库记录中，任务已经处于终止态，则无需更新状态
	if kaniko.Status == model.BuildJobFinished ||
		kaniko.Status == model.BuildJobFailed ||
		kaniko.Status == model.BuildJobCanceled {
		logger.Info("kaniko already in terminal state: " + string(kaniko.Status))
		return ctrl.Result{}, nil
	}

	// Job 被删除但数据库状态还未终止，更新为 Canceled 状态
	if err = r.updateKanikoStatus(ctx, kaniko, model.BuildJobCanceled); err != nil {
		logger.Error(err, "failed to update kaniko status to canceled")
		return ctrl.Result{Requeue: true}, err
	}

	logger.Info("updated kaniko status to canceled: " + jobName)
	return ctrl.Result{}, nil
}

func (r *BuildKitReconciler) handleRecordNotFound(ctx context.Context, job *batchv1.Job) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	k := query.Kaniko
	uID, _ := strconv.Atoi(job.Annotations[packer.AnnotationKeyUserID])
	//nolint:gosec // userID is very small, integer overflow conversion won't happen
	userID := uint(uID)
	description := job.Annotations[packer.AnnotationKeyDescription]
	script := job.Annotations[packer.AnnotationKeyScript]
	source := job.Annotations[packer.AnnotationKeySource]
	var tags []string
	_ = json.Unmarshal([]byte(job.Annotations[packer.AnnotationKeyTags]), &tags)
	var archs []string
	_ = json.Unmarshal([]byte(job.Annotations[packer.AnnotationKeyArchs]), &archs)
	u := query.User
	_, err := u.WithContext(ctx).Where(u.ID.Eq(userID)).First()
	if err != nil {
		klog.Errorf("get user failed, userID: %d, err: %v", userID, err)
		return ctrl.Result{}, err
	}
	kanikoRecord := model.Kaniko{
		UserID:        userID,
		ImagePackName: job.Name,
		ImageLink:     job.Annotations[packer.AnnotationKeyImageLink],
		NameSpace:     job.Namespace,
		Status:        model.BuildJobInitial,
		Dockerfile:    &script,
		Description:   &description,
		BuildSource:   model.BuildSource(source),
		Tags:          datatypes.NewJSONType(tags),
		Template:      job.Annotations[packer.AnnotationKeyTemplate],
		Archs:         datatypes.NewJSONType(archs),
	}
	if err := k.WithContext(ctx).Create(&kanikoRecord); err != nil {
		klog.Errorf("create imagepack record failed, params: %+v, %+v", kanikoRecord, err)
	} else {
		logger.Info("successfully created kaniko record")
	}
	return ctrl.Result{}, nil
}

func (r *BuildKitReconciler) updateKanikoStatus(ctx context.Context, kaniko *model.Kaniko, status model.BuildStatus) error {
	k := query.Kaniko
	_, err := k.WithContext(ctx).
		Where(k.ImagePackName.Eq(kaniko.ImagePackName)).
		Update(k.Status, status)
	return err
}

func snapshotOperationStage(operation *model.SnapshotOperation) model.SnapshotStage {
	if operation == nil || operation.SnapshotStage == nil {
		return ""
	}
	return *operation.SnapshotStage
}

func (r *BuildKitReconciler) getJobBuildStatus(ctx context.Context, job *batchv1.Job) model.BuildStatus {
	// Pod success/failure counters are not terminal when a Job allows retries.
	// Only the Job controller's terminal conditions may close the build operation.
	if jobConditionTrue(job, batchv1.JobComplete) {
		return model.BuildJobFinished
	} else if jobConditionTrue(job, batchv1.JobFailed) {
		return model.BuildJobFailed
	}

	// If job is terminating, return canceled status
	if job.Status.Terminating != nil && *job.Status.Terminating > 0 {
		return model.BuildJobCanceled
	}

	// If job is active, check pod status to determine if it's running or pending
	if job.Status.Active > 0 {
		podList := &v1.PodList{}
		labelSelector := client.MatchingLabels{
			"job-name": job.Name,
		}
		err := r.List(ctx, podList, client.InNamespace(job.Namespace), labelSelector)
		if err != nil {
			r.log.Error(err, "Failed to list pods for job", "job", job.Name)
			return model.BuildJobPending
		}

		// If any pod is running, the job is running
		for i := range podList.Items {
			if podList.Items[i].Status.Phase == v1.PodRunning {
				return model.BuildJobRunning
			}
		}

		// All pods are pending, so job is pending
		return model.BuildJobPending
	}

	return model.BuildJobPending
}

func jobConditionTrue(job *batchv1.Job, conditionType batchv1.JobConditionType) bool {
	for i := range job.Status.Conditions {
		condition := &job.Status.Conditions[i]
		if condition.Type == conditionType && condition.Status == v1.ConditionTrue {
			return true
		}
	}
	return false
}
