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

const defaultPodTombstoneRetention = 5 * time.Minute

// CandidateEligibility performs fast node-local checks before an overlay capture starts.
type CandidateEligibility interface {
	Eligible(metadata *ContainerMetadata) (bool, DecisionReason)
}

type cachedPod struct {
	namespace      string
	name           string
	uid            string
	nodeName       string
	containerName  string
	wasRunning     bool
	controlledJob  bool
	tombstoneUntil time.Time
}

// PodCache uses one namespaced, node-scoped informer and retains short-lived delete tombstones.
type PodCache struct {
	nodeName           string
	workspaceNamespace string
	tombstoneRetention time.Duration
	factory            informers.SharedInformerFactory
	informer           cache.SharedIndexInformer
	nodeFactory        informers.SharedInformerFactory
	nodeInformer       cache.SharedIndexInformer

	mu               sync.RWMutex
	pods             map[string]cachedPod
	nodeObserved     bool
	nodeDiskPressure bool
	now              func() time.Time
}

// PodCacheConfig limits the informer to one node and one workspace namespace.
type PodCacheConfig struct {
	Client             kubernetes.Interface
	NodeName           string
	WorkspaceNamespace string
	TombstoneRetention time.Duration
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
	retention := config.TombstoneRetention
	if retention <= 0 {
		retention = defaultPodTombstoneRetention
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
		tombstoneRetention: retention, factory: factory, informer: podInformer,
		nodeFactory: nodeFactory, nodeInformer: nodeInformer,
		pods: make(map[string]cachedPod), now: time.Now,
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

// Eligible verifies that a candidate maps to one previously running regular container on this node.
func (c *PodCache) Eligible(metadata *ContainerMetadata) (bool, DecisionReason) {
	if metadata == nil {
		return false, ReasonMissingMetadata
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(c.now())
	if !c.nodeObserved {
		return false, ReasonNodeNotCached
	}
	if c.nodeDiskPressure {
		return false, ReasonNodeDiskPressure
	}
	record, found := c.pods[metadata.PodUID]
	if !found || record.namespace != metadata.PodNamespace || record.name != metadata.PodName ||
		record.uid != metadata.PodUID || record.nodeName != c.nodeName {
		return false, ReasonPodNotCached
	}
	if record.containerName == "" || record.containerName != metadata.ContainerName {
		return false, ReasonUnsupportedPodTopology
	}
	if !record.controlledJob {
		return false, ReasonUnsupportedPodTopology
	}
	if !record.wasRunning {
		return false, ReasonPodNeverRunning
	}
	return true, ReasonCaptureCandidate
}

func (c *PodCache) recordObject(object any) {
	pod, ok := object.(*corev1.Pod)
	if !ok || pod == nil || pod.Namespace != c.workspaceNamespace || pod.Spec.NodeName != c.nodeName {
		return
	}
	c.recordPod(pod, false)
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
	c.recordPod(pod, true)
}

func (c *PodCache) recordPod(pod *corev1.Pod, deleted bool) {
	uid := string(pod.UID)
	if uid == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.pruneExpiredLocked(now)
	previous := c.pods[uid]
	record := cachedPod{
		namespace: pod.Namespace,
		name:      pod.Name,
		uid:       uid,
		nodeName:  pod.Spec.NodeName,
		wasRunning: previous.wasRunning || pod.Status.Phase == corev1.PodRunning ||
			regularContainerRunning(pod.Status.ContainerStatuses),
		controlledJob: controlledByVolcanoJob(pod.OwnerReferences),
	}
	if len(pod.Spec.Containers) == 1 {
		record.containerName = pod.Spec.Containers[0].Name
	}
	if deleted {
		record.tombstoneUntil = now.Add(c.tombstoneRetention)
	}
	c.pods[uid] = record
}

func (c *PodCache) pruneExpiredLocked(now time.Time) {
	for uid, record := range c.pods {
		if !record.tombstoneUntil.IsZero() && !now.Before(record.tombstoneUntil) {
			delete(c.pods, uid)
		}
	}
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

func regularContainerRunning(statuses []corev1.ContainerStatus) bool {
	for i := range statuses {
		if statuses[i].State.Running != nil {
			return true
		}
	}
	return false
}
