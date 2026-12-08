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
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

const (
	labelKeyTaskType     = "crater.raids.io/task-type"
	taskTypeJupyter      = "jupyter"
	taskTypeWebIDE       = "webide"
	taskTypeCustom       = "custom"
	terminationReasonOOM = "OOMKilled"
)

// EligibilityDecision describes the node-local policy result for one exit event.
type EligibilityDecision struct {
	Eligible       bool
	Reason         DecisionReason
	ObservedReason string
}

// ExitedPodCandidate represents an eligible failed container discovered from PodCache.
type ExitedPodCandidate struct {
	Event    ExitEvent
	Metadata ContainerMetadata
}

// CandidateEligibility performs fast node-local checks before an overlay capture starts.
type CandidateEligibility interface {
	Eligible(event ExitEvent, metadata *ContainerMetadata) EligibilityDecision
}

type cachedPod struct {
	namespace        string
	name             string
	uid              string
	nodeName         string
	containerName    string
	taskType         string
	wasRunning       bool
	controlledJob    bool
	deleting         bool
	startedAt        time.Time
	terminated       bool
	terminatedID     string
	terminatedCode   int32
	terminatedReason string
	finishedAt       time.Time
}

// PodCache uses one namespaced, node-scoped informer and tracks live Pod eligibility without delete tombstones.
type PodCache struct {
	nodeName           string
	workspaceNamespace string
	minRunDuration     time.Duration
	factory            informers.SharedInformerFactory
	informer           cache.SharedIndexInformer
	nodeFactory        informers.SharedInformerFactory
	nodeInformer       cache.SharedIndexInformer

	mu               sync.RWMutex
	pods             map[string]*cachedPod
	nodeObserved     bool
	nodeDiskPressure bool
}

// PodCacheConfig limits the informer to one node and one workspace namespace.
type PodCacheConfig struct {
	Client             kubernetes.Interface
	NodeName           string
	WorkspaceNamespace string
	MinRunDuration     time.Duration
}

// NewPodCache creates the informer but does not contact Kubernetes until Start is called.
func NewPodCache(config *PodCacheConfig) (*PodCache, error) {
	if config == nil || config.Client == nil {
		return nil, fmt.Errorf("pod cache Kubernetes client is required")
	}
	config.NodeName = strings.TrimSpace(config.NodeName)
	config.WorkspaceNamespace = strings.TrimSpace(config.WorkspaceNamespace)
	if config.NodeName == "" || config.WorkspaceNamespace == "" {
		return nil, fmt.Errorf("pod cache node and namespace are required")
	}
	factory := informers.NewSharedInformerFactoryWithOptions(
		config.Client,
		0,
		informers.WithNamespace(config.WorkspaceNamespace),
		informers.WithTweakListOptions(func(options *metav1.ListOptions) {
			options.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", config.NodeName).String()
		}),
	)
	podInformer := factory.Core().V1().Pods().Informer()
	nodeFactory := informers.NewSharedInformerFactoryWithOptions(
		config.Client,
		0,
		informers.WithTweakListOptions(func(options *metav1.ListOptions) {
			options.FieldSelector = fields.OneTermEqualSelector("metadata.name", config.NodeName).String()
		}),
	)
	nodeInformer := nodeFactory.Core().V1().Nodes().Informer()
	result := &PodCache{
		nodeName: config.NodeName, workspaceNamespace: config.WorkspaceNamespace,
		minRunDuration: config.MinRunDuration, factory: factory, informer: podInformer,
		nodeFactory: nodeFactory, nodeInformer: nodeInformer,
		pods: make(map[string]*cachedPod),
	}
	if _, err := podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: result.recordObject,
		UpdateFunc: func(_, current any) {
			result.recordObject(current)
		},
		DeleteFunc: result.deleteObject,
	}); err != nil {
		return nil, fmt.Errorf("register Pod cache event handler: %w", err)
	}
	if _, err := nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: result.recordNodeObject,
		UpdateFunc: func(_, current any) {
			result.recordNodeObject(current)
		},
		DeleteFunc: result.deleteNodeObject,
	}); err != nil {
		return nil, fmt.Errorf("register Node cache event handler: %w", err)
	}
	return result, nil
}

// Start runs the Pod and Node informers and waits for both initial lists to become available.
func (c *PodCache) Start(ctx context.Context) error {
	c.factory.Start(ctx.Done())
	c.nodeFactory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), c.informer.HasSynced, c.nodeInformer.HasSynced) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("pod cache failed to synchronize")
	}
	return nil
}

// Eligible verifies that a candidate maps to an undeleted, eligible Volcano job container on this node.
func (c *PodCache) Eligible(event ExitEvent, metadata *ContainerMetadata) EligibilityDecision {
	if metadata == nil {
		return EligibilityDecision{Reason: ReasonMissingMetadata}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.nodeObserved {
		return EligibilityDecision{Reason: ReasonNodeNotCached}
	}
	if c.nodeDiskPressure {
		return EligibilityDecision{Reason: ReasonNodeDiskPressure}
	}
	record, found := c.pods[metadata.PodUID]
	if !found || record.namespace != metadata.PodNamespace || record.name != metadata.PodName ||
		record.uid != metadata.PodUID || record.nodeName != c.nodeName {
		return EligibilityDecision{Reason: ReasonPodNotCached}
	}
	return c.evaluateRecordLocked(record, event, metadata.ContainerName)
}

// ExitedCandidates returns all cached Pods on this node that exited abnormally and pass local policy.
func (c *PodCache) ExitedCandidates() []ExitedPodCandidate {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.nodeObserved || c.nodeDiskPressure {
		return nil
	}
	candidates := make([]ExitedPodCandidate, 0)
	for _, record := range c.pods {
		if !record.terminated || record.terminatedID == "" || record.terminatedCode <= 0 || record.finishedAt.IsZero() {
			continue
		}
		event := ExitEvent{
			ContainerID: record.terminatedID,
			ProcessID:   record.terminatedID,
			ExitStatus:  uint32(record.terminatedCode),
			ExitedAt:    record.finishedAt,
		}
		decision := c.evaluateRecordLocked(record, event, record.containerName)
		if !decision.Eligible {
			continue
		}
		candidates = append(candidates, ExitedPodCandidate{
			Event: event,
			Metadata: ContainerMetadata{
				PodNamespace:  record.namespace,
				PodName:       record.name,
				PodUID:        record.uid,
				ContainerName: record.containerName,
			},
		})
	}
	return candidates
}

func (c *PodCache) evaluateRecordLocked(
	record *cachedPod,
	event ExitEvent,
	containerName string,
) EligibilityDecision {
	if record.deleting {
		return EligibilityDecision{Reason: ReasonPodDeleting}
	}
	if record.containerName == "" || record.containerName != containerName {
		return EligibilityDecision{Reason: ReasonUnsupportedPodTopology}
	}
	if !record.controlledJob {
		return EligibilityDecision{Reason: ReasonUnsupportedPodTopology}
	}
	switch record.taskType {
	case taskTypeJupyter, taskTypeWebIDE:
		if !record.wasRunning {
			return EligibilityDecision{Reason: ReasonPodNeverRunning}
		}
		if c.minRunDuration > 0 && !record.startedAt.IsZero() && !event.ExitedAt.IsZero() &&
			event.ExitedAt.Sub(record.startedAt) < c.minRunDuration {
			return EligibilityDecision{Reason: ReasonShortLivedContainer}
		}
		observed := record.terminatedReason
		if observed == "" {
			observed = string(ReasonCaptureCandidate)
		}
		return EligibilityDecision{Eligible: true, Reason: ReasonCaptureCandidate, ObservedReason: observed}
	case taskTypeCustom:
		if !record.wasRunning {
			return EligibilityDecision{Reason: ReasonPodNeverRunning}
		}
		if record.terminatedReason != terminationReasonOOM {
			return EligibilityDecision{Reason: ReasonNonOOMCustomExit}
		}
		return EligibilityDecision{
			Eligible:       true,
			Reason:         ReasonCaptureCandidate,
			ObservedReason: terminationReasonOOM,
		}
	default:
		return EligibilityDecision{Reason: ReasonUnsupportedJobType}
	}
}

func (c *PodCache) recordObject(object any) {
	pod, ok := object.(*corev1.Pod)
	if !ok || pod == nil || pod.Namespace != c.workspaceNamespace || pod.Spec.NodeName != c.nodeName {
		return
	}
	c.recordPod(pod)
}

func (c *PodCache) deleteObject(object any) {
	pod, ok := object.(*corev1.Pod)
	if !ok {
		switch tombstone := object.(type) {
		case cache.DeletedFinalStateUnknown:
			pod, ok = tombstone.Obj.(*corev1.Pod)
		case *cache.DeletedFinalStateUnknown:
			pod, ok = tombstone.Obj.(*corev1.Pod)
		default:
			return
		}
	}
	if !ok || pod == nil || pod.Namespace != c.workspaceNamespace || pod.Spec.NodeName != c.nodeName {
		return
	}
	uid := string(pod.UID)
	if uid == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.pods, uid)
}

func (c *PodCache) recordPod(pod *corev1.Pod) {
	uid := string(pod.UID)
	if uid == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.pods[uid]
	var prevStartedAt time.Time
	var prevWasRunning bool
	if previous != nil {
		prevStartedAt = previous.startedAt
		prevWasRunning = previous.wasRunning
	}
	record := &cachedPod{
		namespace:     pod.Namespace,
		name:          pod.Name,
		uid:           uid,
		nodeName:      pod.Spec.NodeName,
		taskType:      strings.TrimSpace(pod.Labels[labelKeyTaskType]),
		controlledJob: controlledByVolcanoJob(pod.OwnerReferences),
		deleting:      !pod.DeletionTimestamp.IsZero(),
		startedAt:     prevStartedAt,
		wasRunning:    prevWasRunning || pod.Status.Phase == corev1.PodRunning,
	}
	if len(pod.Spec.Containers) == 1 {
		record.containerName = pod.Spec.Containers[0].Name
		populateContainerState(record, pod.Status.ContainerStatuses, record.containerName)
	}
	c.pods[uid] = record
}

func populateContainerState(record *cachedPod, statuses []corev1.ContainerStatus, containerName string) {
	for i := range statuses {
		status := &statuses[i]
		if status.Name != containerName {
			continue
		}
		if status.State.Running != nil {
			record.wasRunning = true
			if !status.State.Running.StartedAt.IsZero() {
				record.startedAt = status.State.Running.StartedAt.UTC()
			}
		}
		if status.State.Terminated != nil {
			terminated := status.State.Terminated
			if !terminated.StartedAt.IsZero() {
				record.wasRunning = true
				record.startedAt = terminated.StartedAt.UTC()
			}
			record.terminated = true
			record.terminatedID = stripRuntimeContainerPrefix(status.ContainerID)
			record.terminatedCode = terminated.ExitCode
			record.terminatedReason = strings.TrimSpace(terminated.Reason)
			if !terminated.FinishedAt.IsZero() {
				record.finishedAt = terminated.FinishedAt.UTC()
			}
		}
		return
	}
}

func stripRuntimeContainerPrefix(containerID string) string {
	containerID = strings.TrimSpace(containerID)
	if idx := strings.Index(containerID, "://"); idx >= 0 {
		return strings.TrimSpace(containerID[idx+3:])
	}
	return containerID
}

func (c *PodCache) recordNodeObject(object any) {
	node, ok := object.(*corev1.Node)
	if !ok || node == nil || node.Name != c.nodeName {
		return
	}
	pressureKnown := false
	diskPressure := true
	for i := range node.Status.Conditions {
		condition := node.Status.Conditions[i]
		if condition.Type == corev1.NodeDiskPressure {
			pressureKnown = true
			diskPressure = condition.Status != corev1.ConditionFalse
			break
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodeObserved = pressureKnown
	c.nodeDiskPressure = diskPressure
}

func (c *PodCache) deleteNodeObject(object any) {
	node, ok := object.(*corev1.Node)
	if !ok {
		switch tombstone := object.(type) {
		case cache.DeletedFinalStateUnknown:
			node, ok = tombstone.Obj.(*corev1.Node)
		case *cache.DeletedFinalStateUnknown:
			node, ok = tombstone.Obj.(*corev1.Node)
		default:
			return
		}
	}
	if !ok || node == nil || node.Name != c.nodeName {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nodeObserved = false
	c.nodeDiskPressure = true
}

func controlledByVolcanoJob(owners []metav1.OwnerReference) bool {
	for i := range owners {
		owner := owners[i]
		if owner.Kind == "Job" && strings.HasPrefix(owner.APIVersion, "batch.volcano.sh/") &&
			owner.Controller != nil && *owner.Controller && owner.UID != "" {
			return true
		}
	}
	return false
}
