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
	"fmt"
	"strings"
)

// Mode controls whether eligible exit events are only observed or captured.
type Mode string

const (
	ModeObserve Mode = "observe"
	ModeCapture Mode = "capture"
)

// DecisionReason describes why an exit event was accepted or skipped.
type DecisionReason string

const (
	ReasonObserveCandidate       DecisionReason = "observe_candidate"
	ReasonCaptureCandidate       DecisionReason = "capture_candidate"
	ReasonMissingContainer       DecisionReason = "missing_container_id"
	ReasonNonInitProcess         DecisionReason = "non_init_process"
	ReasonMissingMetadata        DecisionReason = "missing_cri_metadata"
	ReasonWrongNamespace         DecisionReason = "wrong_pod_namespace"
	ReasonSandboxContainer       DecisionReason = "sandbox_container"
	ReasonExpectedExit           DecisionReason = "expected_termination"
	ReasonPodUIDNotAllowed       DecisionReason = "pod_uid_not_allowed"
	ReasonContainerNotAllow      DecisionReason = "container_name_not_allowed"
	ReasonPodNotCached           DecisionReason = "pod_not_cached"
	ReasonNodeNotCached          DecisionReason = "node_not_cached"
	ReasonNodeDiskPressure       DecisionReason = "node_disk_pressure"
	ReasonPodNeverRunning        DecisionReason = "pod_never_running"
	ReasonPodDeleting            DecisionReason = "pod_deleting"
	ReasonUnsupportedPodTopology DecisionReason = "unsupported_pod_topology"
	ReasonUnsupportedJobType     DecisionReason = "unsupported_job_type"
	ReasonNonOOMCustomExit       DecisionReason = "non_oom_custom_exit"
	ReasonShortLivedContainer    DecisionReason = "short_lived_container"
)

// ClassifierConfig defines the exact scope an agent is allowed to observe or capture.
type ClassifierConfig struct {
	Mode                 Mode
	WorkspaceNamespace   string
	AllowedPodUID        string
	AllowedContainerName string
}

// Classifier applies the safety gates for runtime exit events.
type Classifier struct {
	config ClassifierConfig
}

// Decision is the result of classifying one container exit event.
type Decision struct {
	Candidate bool
	Capture   bool
	Reason    DecisionReason
}

// ParseMode validates an agent mode supplied by an operator.
func ParseMode(value string) (Mode, error) {
	mode := Mode(strings.ToLower(strings.TrimSpace(value)))
	if mode != ModeObserve && mode != ModeCapture {
		return "", fmt.Errorf("unsupported mode %q: expected observe or capture", value)
	}
	return mode, nil
}

// NewClassifier validates the namespace and capture allowlist before processing events.
func NewClassifier(config ClassifierConfig) (*Classifier, error) {
	config.WorkspaceNamespace = strings.TrimSpace(config.WorkspaceNamespace)
	config.AllowedPodUID = strings.TrimSpace(config.AllowedPodUID)
	config.AllowedContainerName = strings.TrimSpace(config.AllowedContainerName)

	if config.Mode != ModeObserve && config.Mode != ModeCapture {
		return nil, fmt.Errorf("unsupported classifier mode %q", config.Mode)
	}
	if config.WorkspaceNamespace == "" {
		return nil, fmt.Errorf("workspace namespace is required")
	}
	if (config.AllowedPodUID == "") != (config.AllowedContainerName == "") {
		return nil, fmt.Errorf("capture allowlist requires both an exact pod UID and container name")
	}

	return &Classifier{config: config}, nil
}

// Mode returns the validated operating mode.
func (c *Classifier) Mode() Mode {
	return c.config.Mode
}

// Classify decides whether an init-process exit belongs to the configured Crater scope.
func (c *Classifier) Classify(event ExitEvent, metadata *ContainerMetadata) Decision {
	if event.ContainerID == "" {
		return Decision{Reason: ReasonMissingContainer}
	}
	if event.ProcessID != event.ContainerID {
		return Decision{Reason: ReasonNonInitProcess}
	}
	if metadata == nil {
		return Decision{Reason: ReasonMissingMetadata}
	}
	if !completeContainerMetadata(metadata) {
		return Decision{Reason: ReasonMissingMetadata}
	}
	if metadata.PodNamespace != c.config.WorkspaceNamespace {
		return Decision{Reason: ReasonWrongNamespace}
	}
	if metadata.ContainerName == "POD" {
		return Decision{Reason: ReasonSandboxContainer}
	}
	if c.config.Mode == ModeObserve {
		return Decision{Candidate: true, Reason: ReasonObserveCandidate}
	}
	if event.ExitStatus == 0 {
		return Decision{Reason: ReasonExpectedExit}
	}
	if c.config.AllowedPodUID != "" && metadata.PodUID != c.config.AllowedPodUID {
		return Decision{Reason: ReasonPodUIDNotAllowed}
	}
	if c.config.AllowedContainerName != "" && metadata.ContainerName != c.config.AllowedContainerName {
		return Decision{Reason: ReasonContainerNotAllow}
	}

	return Decision{Candidate: true, Capture: true, Reason: ReasonCaptureCandidate}
}

func completeContainerMetadata(metadata *ContainerMetadata) bool {
	return metadata.PodNamespace != "" && metadata.PodName != "" && metadata.PodUID != "" &&
		metadata.ContainerName != ""
}
