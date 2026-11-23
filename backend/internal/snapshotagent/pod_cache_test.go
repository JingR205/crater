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

package snapshotagent

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func TestPodCacheStartSynchronizesPodAndNodeState(t *testing.T) {
	pod := testCachedPod()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse,
		}}},
	}
	cache, err := NewPodCache(&PodCacheConfig{
		Client: fake.NewSimpleClientset(pod, node), NodeName: "node-a",
		WorkspaceNamespace: "crater-workspace", TombstoneRetention: time.Minute,
	})
	if err != nil {
		t.Fatalf("NewPodCache() error = %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := cache.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	metadata := ContainerMetadata{
		PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
	}
	if eligible, reason := cache.Eligible(&metadata); !eligible || reason != ReasonCaptureCandidate {
		t.Fatalf("Eligible() = %v, %q; want synchronized capture candidate", eligible, reason)
	}
}

func TestPodCacheRequiresOnePreviouslyRunningRegularContainer(t *testing.T) {
	cache := newTestPodCache()
	pod := testCachedPod()
	cache.recordPod(pod, false)
	metadata := ContainerMetadata{
		PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
	}
	if eligible, reason := cache.Eligible(&metadata); !eligible || reason != ReasonCaptureCandidate {
		t.Fatalf("Eligible() = %v, %q; want true, capture_candidate", eligible, reason)
	}

	pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "sidecar"})
	cache.recordPod(pod, false)
	if eligible, reason := cache.Eligible(&metadata); eligible || reason != ReasonUnsupportedPodTopology {
		t.Fatalf("Eligible(multiple containers) = %v, %q", eligible, reason)
	}

	neverRunning := testCachedPod()
	neverRunning.UID = types.UID("never-running")
	neverRunning.Name = "never-running"
	neverRunning.Status = corev1.PodStatus{Phase: corev1.PodPending}
	cache.recordPod(neverRunning, false)
	metadata.PodUID = string(neverRunning.UID)
	metadata.PodName = neverRunning.Name
	if eligible, reason := cache.Eligible(&metadata); eligible || reason != ReasonPodNeverRunning {
		t.Fatalf("Eligible(never running) = %v, %q", eligible, reason)
	}
}

func TestPodCacheRetainsAndExpiresDeleteTombstone(t *testing.T) {
	now := time.Date(2026, time.November, 18, 3, 0, 0, 0, time.UTC)
	cache := newTestPodCache()
	cache.now = func() time.Time { return now }
	pod := testCachedPod()
	cache.recordPod(pod, false)
	cache.recordPod(pod, true)
	metadata := ContainerMetadata{
		PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
	}
	if eligible, _ := cache.Eligible(&metadata); !eligible {
		t.Fatal("Eligible() rejected a fresh Pod tombstone")
	}
	now = now.Add(cache.tombstoneRetention)
	if eligible, reason := cache.Eligible(&metadata); eligible || reason != ReasonPodNotCached {
		t.Fatalf("Eligible(expired tombstone) = %v, %q", eligible, reason)
	}
}

func TestPodCachePrunesExpiredTombstonesOnUnrelatedUpdate(t *testing.T) {
	now := time.Date(2026, time.November, 18, 3, 0, 0, 0, time.UTC)
	cache := newTestPodCache()
	cache.now = func() time.Time { return now }
	deleted := testCachedPod()
	cache.recordPod(deleted, false)
	cache.recordPod(deleted, true)

	now = now.Add(cache.tombstoneRetention)
	current := testCachedPod()
	current.UID = types.UID("current-pod-uid")
	current.Name = "current-pod"
	cache.recordPod(current, false)

	if _, found := cache.pods[string(deleted.UID)]; found {
		t.Fatal("expired Pod tombstone remained after an unrelated cache update")
	}
	if _, found := cache.pods[string(current.UID)]; !found {
		t.Fatal("current Pod was not added after pruning")
	}
}

func TestPodCacheRejectsDiskPressureAndUnknownNodeState(t *testing.T) {
	cache := newTestPodCache()
	pod := testCachedPod()
	cache.recordPod(pod, false)
	metadata := ContainerMetadata{
		PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type: corev1.NodeDiskPressure, Status: corev1.ConditionTrue,
		}}},
	}
	cache.recordNodeObject(node)
	if eligible, reason := cache.Eligible(&metadata); eligible || reason != ReasonNodeDiskPressure {
		t.Fatalf("Eligible(DiskPressure) = %v, %q", eligible, reason)
	}

	node.Status.Conditions[0].Status = corev1.ConditionFalse
	cache.recordNodeObject(node)
	if eligible, reason := cache.Eligible(&metadata); !eligible || reason != ReasonCaptureCandidate {
		t.Fatalf("Eligible(no DiskPressure) = %v, %q", eligible, reason)
	}

	cache.deleteNodeObject(node)
	if eligible, reason := cache.Eligible(&metadata); eligible || reason != ReasonNodeNotCached {
		t.Fatalf("Eligible(missing Node) = %v, %q", eligible, reason)
	}
}

func newTestPodCache() *PodCache {
	return &PodCache{
		nodeName: "node-a", workspaceNamespace: "crater-workspace",
		tombstoneRetention: time.Minute, pods: make(map[string]cachedPod),
		nodeObserved: true, now: time.Now,
	}
}

func testCachedPod() *corev1.Pod {
	controller := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "crater-workspace", Name: "job-pod", UID: types.UID("pod-uid"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch.volcano.sh/v1alpha1", Kind: "Job", Name: "job",
				UID: types.UID("job-uid"), Controller: &controller,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "worker"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "worker", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}
