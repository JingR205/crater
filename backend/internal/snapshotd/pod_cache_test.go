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

package snapshotd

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
	pod := testCachedPod(taskTypeJupyter)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type: corev1.NodeDiskPressure, Status: corev1.ConditionFalse,
		}}},
	}
	cache, err := NewPodCache(&PodCacheConfig{
		Client: fake.NewSimpleClientset(pod, node), NodeName: "node-a",
		WorkspaceNamespace: "crater-workspace", MinRunDuration: 30 * time.Second,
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
	event := ExitEvent{ExitStatus: 137, ExitedAt: time.Now().Add(time.Minute)}
	if decision := cache.Eligible(event, &metadata); !decision.Eligible || decision.Reason != ReasonCaptureCandidate {
		t.Fatalf("Eligible() = %+v; want synchronized capture candidate", decision)
	}
}

func TestPodCacheFiltersInteractiveAndDeletingPods(t *testing.T) {
	started := time.Date(2026, time.November, 18, 3, 0, 0, 0, time.UTC)
	cache := newTestPodCache()
	cache.minRunDuration = 30 * time.Second

	t.Run("jupyter running long enough is eligible", func(t *testing.T) {
		pod := testCachedPod(taskTypeJupyter)
		pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(started)
		cache.recordPod(pod)
		metadata := ContainerMetadata{
			PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
		}
		shortEvent := ExitEvent{ExitStatus: 1, ExitedAt: started.Add(10 * time.Second)}
		if d := cache.Eligible(shortEvent, &metadata); d.Eligible || d.Reason != ReasonShortLivedContainer {
			t.Fatalf("short run = %+v, want ReasonShortLivedContainer", d)
		}
		longEvent := ExitEvent{ExitStatus: 1, ExitedAt: started.Add(time.Minute)}
		if d := cache.Eligible(longEvent, &metadata); !d.Eligible || d.Reason != ReasonCaptureCandidate {
			t.Fatalf("long run = %+v, want eligible", d)
		}
	})

	t.Run("deleting pod and deleted pod are rejected immediately", func(t *testing.T) {
		pod := testCachedPod(taskTypeWebIDE)
		pod.UID = types.UID("deleting-uid")
		pod.Name = "deleting-pod"
		now := metav1.NewTime(started)
		pod.DeletionTimestamp = &now
		cache.recordPod(pod)
		metadata := ContainerMetadata{
			PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
		}
		if d := cache.Eligible(ExitEvent{ExitStatus: 137, ExitedAt: started.Add(time.Minute)}, &metadata); d.Eligible || d.Reason != ReasonPodDeleting {
			t.Fatalf("deleting pod = %+v, want ReasonPodDeleting", d)
		}
		cache.deleteObject(pod)
		if d := cache.Eligible(ExitEvent{ExitStatus: 137, ExitedAt: started.Add(time.Minute)}, &metadata); d.Eligible || d.Reason != ReasonPodNotCached {
			t.Fatalf("deleted pod = %+v, want ReasonPodNotCached", d)
		}
	})
}

func TestPodCacheFiltersCustomOOMAndDistributedJobs(t *testing.T) {
	started := time.Date(2026, time.November, 18, 3, 0, 0, 0, time.UTC)
	cache := newTestPodCache()

	t.Run("custom job only allows OOMKilled", func(t *testing.T) {
		pod := testCachedPod(taskTypeCustom)
		pod.UID = types.UID("custom-uid")
		pod.Name = "custom-pod"
		pod.Status.Phase = corev1.PodFailed
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{
				ExitCode:   1,
				Reason:     "Error",
				StartedAt:  metav1.NewTime(started),
				FinishedAt: metav1.NewTime(started.Add(time.Minute)),
			},
		}
		cache.recordPod(pod)
		metadata := ContainerMetadata{
			PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
		}
		if d := cache.Eligible(ExitEvent{ExitStatus: 1, ExitedAt: started.Add(time.Minute)}, &metadata); d.Eligible || d.Reason != ReasonNonOOMCustomExit {
			t.Fatalf("custom script error = %+v, want ReasonNonOOMCustomExit", d)
		}

		pod.Status.ContainerStatuses[0].State.Terminated.ExitCode = 137
		pod.Status.ContainerStatuses[0].State.Terminated.Reason = terminationReasonOOM
		pod.Status.ContainerStatuses[0].ContainerID = "containerd://abcdef123456"
		cache.recordPod(pod)
		if d := cache.Eligible(ExitEvent{ExitStatus: 137, ExitedAt: started.Add(time.Minute)}, &metadata); !d.Eligible || d.ObservedReason != terminationReasonOOM {
			t.Fatalf("custom OOM = %+v, want eligible with OOMKilled", d)
		}

		exited := cache.ExitedCandidates()
		if len(exited) != 1 || exited[0].Event.ContainerID != "abcdef123456" {
			t.Fatalf("ExitedCandidates() = %+v, want 1 custom OOM candidate", exited)
		}
	})

	t.Run("pytorch distributed job is rejected", func(t *testing.T) {
		pod := testCachedPod("pytorch")
		pod.UID = types.UID("pytorch-uid")
		pod.Name = "pytorch-worker-0"
		cache.recordPod(pod)
		metadata := ContainerMetadata{
			PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
		}
		if d := cache.Eligible(ExitEvent{ExitStatus: 137, ExitedAt: started.Add(time.Minute)}, &metadata); d.Eligible || d.Reason != ReasonUnsupportedJobType {
			t.Fatalf("pytorch pod = %+v, want ReasonUnsupportedJobType", d)
		}
	})
}

func TestPodCacheRejectsDiskPressureAndUnknownNodeState(t *testing.T) {
	cache := newTestPodCache()
	pod := testCachedPod(taskTypeJupyter)
	cache.recordPod(pod)
	metadata := ContainerMetadata{
		PodNamespace: pod.Namespace, PodName: pod.Name, PodUID: string(pod.UID), ContainerName: "worker",
	}
	event := ExitEvent{ExitStatus: 137, ExitedAt: time.Now().Add(time.Minute)}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type: corev1.NodeDiskPressure, Status: corev1.ConditionTrue,
		}}},
	}
	cache.recordNodeObject(node)
	if d := cache.Eligible(event, &metadata); d.Eligible || d.Reason != ReasonNodeDiskPressure {
		t.Fatalf("Eligible(DiskPressure) = %+v", d)
	}

	node.Status.Conditions[0].Status = corev1.ConditionFalse
	cache.recordNodeObject(node)
	if d := cache.Eligible(event, &metadata); !d.Eligible || d.Reason != ReasonCaptureCandidate {
		t.Fatalf("Eligible(no DiskPressure) = %+v", d)
	}

	cache.deleteNodeObject(node)
	if d := cache.Eligible(event, &metadata); d.Eligible || d.Reason != ReasonNodeNotCached {
		t.Fatalf("Eligible(missing Node) = %+v", d)
	}
}

func newTestPodCache() *PodCache {
	return &PodCache{
		nodeName: "node-a", workspaceNamespace: "crater-workspace",
		pods: make(map[string]*cachedPod), nodeObserved: true,
	}
}

func testCachedPod(taskType string) *corev1.Pod {
	controller := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "crater-workspace", Name: "job-pod", UID: types.UID("pod-uid"),
			Labels: map[string]string{labelKeyTaskType: taskType},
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
