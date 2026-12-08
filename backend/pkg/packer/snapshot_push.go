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

package packer

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/pkg/config"
)

const (
	SnapshotOperationLabel  = "crater.raids.io/snapshot-operation"
	snapshotStateVolumeName = "nerdctl-state"
)

var snapshotPushBackoffLimit int32 = 2

func (b *imagePacker) CreateSnapshotPush(ctx context.Context, data *SnapshotPushReq) error {
	if err := validateSnapshotPushReq(data); err != nil {
		return err
	}
	cfg := config.GetConfig()
	agentImage := strings.TrimSpace(cfg.Registry.BuildTools.Images.SnapshotDaemon)
	if agentImage == "" {
		return fmt.Errorf("snapshot daemon image is not configured")
	}
	job := generateSnapshotPushJob(
		data,
		cfg.Namespaces.Job,
		agentImage,
		cfg.Secrets.ImagePullSecretName,
		cfg.SnapshotDaemonContainerdSocket(),
		cfg.SnapshotDaemonContainerdNamespace(),
	)
	return b.createSnapshotPushJob(ctx, job)
}

func (b *imagePacker) createSnapshotPushJob(ctx context.Context, job *batchv1.Job) error {
	if err := b.client.Create(ctx, job); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create snapshot push job: %w", err)
	}
	return nil
}

func validateSnapshotPushReq(data *SnapshotPushReq) error {
	if data == nil {
		return fmt.Errorf("snapshot push request is required")
	}
	for name, value := range map[string]string{
		"image pack name": data.ImagePackName,
		"node name":       data.NodeName,
		"local reference": data.LocalReference,
		"image link":      data.ImageLink,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	return nil
}

func generateSnapshotPushJob(
	data *SnapshotPushReq,
	namespace, agentImage, imagePullSecretName, containerdSocket, runtimeNamespace string,
) *batchv1.Job {
	socketMount := corev1.VolumeMount{Name: "containerd-sock", MountPath: containerdSocket}
	securityContext := &corev1.SecurityContext{
		RunAsUser:                ptr.To[int64](0),
		RunAsGroup:               ptr.To[int64](0),
		AllowPrivilegeEscalation: ptr.To(false),
		Privileged:               ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	pushContainer := corev1.Container{
		Name:    "push-snapshot",
		Image:   agentImage,
		Command: []string{"/usr/local/bin/snapshotd"},
		Args: snapshotdPushArgs(
			data.LocalReference, data.ImageLink, containerdSocket, runtimeNamespace,
		),
		VolumeMounts: []corev1.VolumeMount{
			socketMount,
			snapshotRegistrySecretMount(),
			{Name: snapshotStateVolumeName, MountPath: "/tmp"},
		},
		Env:             []corev1.EnvVar{{Name: "DOCKER_CONFIG", Value: "/.docker"}},
		SecurityContext: securityContext,
	}

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      data.ImagePackName,
			Namespace: namespace,
			Labels: map[string]string{
				"app":                  "image-create",
				SnapshotOperationLabel: data.ImagePackName,
			},
			Annotations: map[string]string{
				AnnotationKeyUserID:    strconv.FormatUint(uint64(data.UserID), 10),
				AnnotationKeyImageLink: data.ImageLink,
				AnnotationKeySource:    string(model.Snapshot),
			},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{SnapshotOperationLabel: data.ImagePackName},
				},
				Spec: corev1.PodSpec{
					Containers:                   []corev1.Container{pushContainer},
					Volumes:                      snapshotPushVolumes(containerdSocket),
					ImagePullSecrets:             snapshotDaemonImagePullSecrets(imagePullSecretName),
					RestartPolicy:                corev1.RestartPolicyNever,
					Tolerations:                  data.Tolerations,
					Affinity:                     requiredNodeAffinity(data.NodeName),
					EnableServiceLinks:           ptr.To(false),
					AutomountServiceAccountToken: ptr.To(false),
				},
			},
			BackoffLimit:            &snapshotPushBackoffLimit,
			TTLSecondsAfterFinished: &JobCleanTime,
		},
	}
}

func snapshotDaemonImagePullSecrets(name string) []corev1.LocalObjectReference {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil
	}
	return []corev1.LocalObjectReference{{Name: name}}
}

func snapshotdPushArgs(localReference, imageLink, containerdSocket, runtimeNamespace string) []string {
	return []string{
		"push",
		"--containerd-socket", containerdSocket,
		"--containerd-namespace", runtimeNamespace,
		"--local-reference", localReference,
		"--remote-reference", imageLink,
		"--timeout", "25m",
		"--max-attempts", "1",
	}
}

func snapshotRegistrySecretMount() corev1.VolumeMount {
	return corev1.VolumeMount{Name: "registry-secret", MountPath: "/.docker", ReadOnly: true}
}

func snapshotPushVolumes(containerdSocket string) []corev1.Volume {
	hostPathType := corev1.HostPathSocket
	stateLimit := resource.MustParse("64Mi")
	return []corev1.Volume{
		{
			Name: "containerd-sock",
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
				Path: containerdSocket, Type: &hostPathType,
			}},
		},
		{
			Name: "registry-secret",
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
				SecretName: harborCreditSecretName,
				Items:      []corev1.KeyToPath{{Key: ".dockerconfigjson", Path: "config.json"}},
			}},
		},
		{
			Name: snapshotStateVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{
				SizeLimit: &stateLimit,
			}},
		},
	}
}

func requiredNodeAffinity(nodeName string) *corev1.Affinity {
	return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key: "kubernetes.io/hostname", Operator: corev1.NodeSelectorOpIn, Values: []string{nodeName},
			}}}},
		},
	}}
}
