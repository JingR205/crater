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
	"reflect"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

//nolint:gocyclo // One manifest assertion keeps all credential, node pinning, and hardening invariants together.
func TestGenerateSnapshotPushJobIsPinnedAndCredentialScoped(t *testing.T) {
	req := &SnapshotPushReq{
		UserID:         42,
		ImagePackName:  "autosnap-1234",
		NodeName:       "node-a",
		LocalReference: "localhost/crater-snapshot:0123456789abcdef",
		ImageLink:      "registry.example/user-alice/snapshot-job:0123456789abcdef",
	}
	const (
		containerdSocket = "/run/custom/containerd.sock"
		runtimeNamespace = "custom-k8s"
	)
	job := generateSnapshotPushJob(
		req, "crater-workspace", "snapshot-agent:test", "registry-pull-secret",
		containerdSocket, runtimeNamespace,
	)

	if job.Name != req.ImagePackName || job.Namespace != "crater-workspace" ||
		job.Labels[SnapshotOperationLabel] != req.ImagePackName {
		t.Fatalf("unexpected job identity: %s/%s labels=%v", job.Namespace, job.Name, job.Labels)
	}
	if got := job.Annotations[AnnotationKeyUserID]; got != "42" {
		t.Fatalf("user ID annotation = %q, want 42", got)
	}
	podSpec := job.Spec.Template.Spec
	if len(podSpec.InitContainers) != 0 || len(podSpec.Containers) != 1 {
		t.Fatalf("init/main containers = %d/%d, want 0/1", len(podSpec.InitContainers), len(podSpec.Containers))
	}
	container := &podSpec.Containers[0]
	if !reflect.DeepEqual(container.Command, []string{"/usr/local/bin/node-snapshot-agent"}) {
		t.Fatalf("push command = %v", container.Command)
	}
	wantArgs := snapshotAgentPushArgs(
		req.LocalReference, req.ImageLink, containerdSocket, runtimeNamespace,
	)
	if !reflect.DeepEqual(container.Args, wantArgs) {
		t.Fatalf("push args = %v, want %v", container.Args, wantArgs)
	}
	if !hasVolumeMount(container, "registry-secret") {
		t.Fatal("push container is missing registry credentials")
	}
	if got := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.
		NodeSelectorTerms[0].MatchExpressions[0].Values; !reflect.DeepEqual(got, []string{req.NodeName}) {
		t.Fatalf("node affinity values = %v, want %q", got, req.NodeName)
	}
	if len(podSpec.Volumes) != 3 || podSpec.Volumes[1].Secret == nil ||
		podSpec.Volumes[1].Secret.SecretName != harborCreditSecretName {
		t.Fatalf("unexpected push volumes: %+v", podSpec.Volumes)
	}
	if podSpec.Volumes[2].EmptyDir == nil || podSpec.Volumes[2].EmptyDir.SizeLimit == nil ||
		podSpec.Volumes[2].EmptyDir.SizeLimit.String() != "64Mi" ||
		!hasVolumeMount(container, snapshotStateVolumeName) {
		t.Fatalf("nerdctl state volume/mount = %+v/%+v", podSpec.Volumes[2], container.VolumeMounts)
	}
	if podSpec.Volumes[0].HostPath == nil || podSpec.Volumes[0].HostPath.Path != containerdSocket ||
		container.VolumeMounts[0].MountPath != containerdSocket {
		t.Fatalf("containerd socket volume/mount = %+v/%+v", podSpec.Volumes[0], container.VolumeMounts[0])
	}
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Fatal("snapshot push Job must not mount a ServiceAccount token")
	}
	if len(podSpec.ImagePullSecrets) != 1 || podSpec.ImagePullSecrets[0].Name != "registry-pull-secret" {
		t.Fatalf("imagePullSecrets = %+v", podSpec.ImagePullSecrets)
	}
	security := container.SecurityContext
	if security == nil || security.Privileged == nil || *security.Privileged ||
		security.AllowPrivilegeEscalation == nil || *security.AllowPrivilegeEscalation ||
		security.ReadOnlyRootFilesystem == nil || !*security.ReadOnlyRootFilesystem ||
		security.RunAsUser == nil || *security.RunAsUser != 0 || security.RunAsGroup == nil || *security.RunAsGroup != 0 ||
		security.Capabilities == nil || !reflect.DeepEqual(security.Capabilities.Drop, []corev1.Capability{"ALL"}) ||
		security.SeccompProfile == nil || security.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("unexpected push security context: %+v", security)
	}
}

func TestCreateSnapshotPushJobIsIdempotent(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := batchv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add batch scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	packer := &imagePacker{client: fake.NewClientBuilder().WithScheme(scheme).Build()}
	job := generateSnapshotPushJob(&SnapshotPushReq{
		ImagePackName: "autosnap-idempotent", NodeName: "node-a",
		LocalReference: "localhost/crater-snapshot:0123456789abcdef",
		ImageLink:      "registry.example/user-alice/snapshot-job:0123456789abcdef",
	}, "crater-workspace", "snapshot-agent:test", "", "/run/containerd/containerd.sock", "k8s.io")

	if err := packer.createSnapshotPushJob(t.Context(), job); err != nil {
		t.Fatalf("first create: %v", err)
	}
	repeated := generateSnapshotPushJob(&SnapshotPushReq{
		ImagePackName: "autosnap-idempotent", NodeName: "node-a",
		LocalReference: "localhost/crater-snapshot:0123456789abcdef",
		ImageLink:      "registry.example/user-alice/snapshot-job:0123456789abcdef",
	}, "crater-workspace", "snapshot-agent:test", "", "/run/containerd/containerd.sock", "k8s.io")
	if err := packer.createSnapshotPushJob(t.Context(), repeated); err != nil {
		t.Fatalf("idempotent create: %v", err)
	}
	var jobs batchv1.JobList
	if err := packer.client.List(t.Context(), &jobs, client.InNamespace(job.Namespace)); err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("job count = %d, want 1", len(jobs.Items))
	}
}

func hasVolumeMount(container *corev1.Container, name string) bool {
	if container == nil {
		return false
	}
	for i := range container.VolumeMounts {
		if container.VolumeMounts[i].Name == name {
			return true
		}
	}
	return false
}
