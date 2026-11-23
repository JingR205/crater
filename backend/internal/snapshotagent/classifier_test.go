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

import "testing"

func TestNewClassifierRequiresCaptureAllowlist(t *testing.T) {
	_, err := NewClassifier(ClassifierConfig{
		Mode:               ModeCapture,
		WorkspaceNamespace: "crater-workspace",
		AllowedPodUID:      "pod-uid",
	})
	if err == nil {
		t.Fatal("NewClassifier() accepted capture mode without a container allowlist")
	}
}

func TestClassifierAppliesExactCaptureGates(t *testing.T) {
	classifier, err := NewClassifier(ClassifierConfig{
		Mode:                 ModeCapture,
		WorkspaceNamespace:   "crater-workspace",
		AllowedPodUID:        "pod-uid-1",
		AllowedContainerName: "worker",
	})
	if err != nil {
		t.Fatalf("NewClassifier() error = %v", err)
	}

	validEvent := ExitEvent{ContainerID: "container-1", ProcessID: "container-1", ExitStatus: 1}
	validMetadata := ContainerMetadata{
		PodNamespace:  "crater-workspace",
		PodName:       "job-1",
		PodUID:        "pod-uid-1",
		ContainerName: "worker",
	}
	tests := []struct {
		name     string
		event    ExitEvent
		metadata ContainerMetadata
		want     Decision
	}{
		{
			name:  "capture exact init process",
			event: validEvent, metadata: validMetadata,
			want: Decision{Candidate: true, Capture: true, Reason: ReasonCaptureCandidate},
		},
		{
			name:  "missing container ID",
			event: ExitEvent{}, metadata: validMetadata,
			want: Decision{Reason: ReasonMissingContainer},
		},
		{
			name:  "ignore exec process",
			event: ExitEvent{ContainerID: "container-1", ProcessID: "debug-shell"}, metadata: validMetadata,
			want: Decision{Reason: ReasonNonInitProcess},
		},
		{
			name:     "require complete CRI metadata",
			event:    validEvent,
			metadata: ContainerMetadata{PodNamespace: "crater-workspace", PodUID: "pod-uid-1", ContainerName: "worker"},
			want:     Decision{Reason: ReasonMissingMetadata},
		},
		{
			name:     "reject other namespace",
			event:    validEvent,
			metadata: ContainerMetadata{PodNamespace: "default", PodName: "job-1", PodUID: "pod-uid-1", ContainerName: "worker"},
			want:     Decision{Reason: ReasonWrongNamespace},
		},
		{
			name:     "reject sandbox",
			event:    validEvent,
			metadata: ContainerMetadata{PodNamespace: "crater-workspace", PodName: "job-1", PodUID: "pod-uid-1", ContainerName: "POD"},
			want:     Decision{Reason: ReasonSandboxContainer},
		},
		{
			name:     "reject Pod UID prefix",
			event:    validEvent,
			metadata: ContainerMetadata{PodNamespace: "crater-workspace", PodName: "job-1", PodUID: "pod-uid-1-extra", ContainerName: "worker"},
			want:     Decision{Reason: ReasonPodUIDNotAllowed},
		},
		{
			name:     "reject container name prefix",
			event:    validEvent,
			metadata: ContainerMetadata{PodNamespace: "crater-workspace", PodName: "job-1", PodUID: "pod-uid-1", ContainerName: "worker-extra"},
			want:     Decision{Reason: ReasonContainerNotAllow},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := classifier.Classify(test.event, &test.metadata); got != test.want {
				t.Fatalf("Classify() = %#v, want %#v", got, test.want)
			}
		})
	}
}

func TestClassifierObserveNeverRequestsCapture(t *testing.T) {
	classifier, err := NewClassifier(ClassifierConfig{
		Mode:               ModeObserve,
		WorkspaceNamespace: "crater-workspace",
	})
	if err != nil {
		t.Fatalf("NewClassifier() error = %v", err)
	}
	decision := classifier.Classify(
		ExitEvent{ContainerID: "container-1", ProcessID: "container-1"},
		&ContainerMetadata{
			PodNamespace:  "crater-workspace",
			PodName:       "job-1",
			PodUID:        "pod-uid-1",
			ContainerName: "worker",
		},
	)
	if !decision.Candidate || decision.Capture || decision.Reason != ReasonObserveCandidate {
		t.Fatalf("Classify() = %#v, want observe-only candidate", decision)
	}
}

func TestClassifierAutomaticCaptureSkipsExpectedExitWithoutStaticAllowlist(t *testing.T) {
	classifier, err := NewClassifier(ClassifierConfig{
		Mode:               ModeCapture,
		WorkspaceNamespace: "crater-workspace",
	})
	if err != nil {
		t.Fatalf("NewClassifier() error = %v", err)
	}
	metadata := &ContainerMetadata{
		PodNamespace: "crater-workspace", PodName: "job-1", PodUID: "pod-uid", ContainerName: "worker",
	}
	if decision := classifier.Classify(ExitEvent{
		ContainerID: "container", ProcessID: "container", ExitStatus: 0,
	}, metadata); decision.Capture || decision.Reason != ReasonExpectedExit {
		t.Fatalf("Classify(exit 0) = %#v", decision)
	}
	if decision := classifier.Classify(ExitEvent{
		ContainerID: "container", ProcessID: "container", ExitStatus: 17,
	}, metadata); !decision.Capture || decision.Reason != ReasonCaptureCandidate {
		t.Fatalf("Classify(exit 17) = %#v", decision)
	}
}
