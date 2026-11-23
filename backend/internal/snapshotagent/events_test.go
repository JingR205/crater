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
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	eventtypes "github.com/containerd/containerd/api/events"
	containersapi "github.com/containerd/containerd/api/services/containers/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type eventSourceFunc func(context.Context, ...string) (<-chan *EventEnvelope, <-chan error)

func (fn eventSourceFunc) Subscribe(
	ctx context.Context, filters ...string,
) (events <-chan *EventEnvelope, errs <-chan error) {
	return fn(ctx, filters...)
}

type metadataLoaderFunc func(context.Context, string) (ContainerMetadata, error)

func (fn metadataLoaderFunc) Load(ctx context.Context, containerID string) (ContainerMetadata, error) {
	return fn(ctx, containerID)
}

type captureRunnerFunc func(context.Context, CaptureRequest) (CaptureResult, error)

func (fn captureRunnerFunc) Capture(ctx context.Context, request CaptureRequest) (CaptureResult, error) {
	return fn(ctx, request)
}

type captureProcessorFunc func(context.Context, ExitEvent, *ContainerMetadata) (CaptureResult, error)

func (fn captureProcessorFunc) Process(
	ctx context.Context,
	event ExitEvent,
	metadata *ContainerMetadata,
) (CaptureResult, error) {
	return fn(ctx, event, metadata)
}

func TestDecodeEnvelopeNormalizesLifecycleEvents(t *testing.T) {
	exitedAt := time.Date(2026, time.November, 17, 1, 2, 3, 0, time.UTC)
	eventTime := exitedAt.Add(time.Second)
	tests := []struct {
		name    string
		payload proto.Message
		want    RuntimeEvent
	}{
		{
			name: "task exit",
			payload: &eventtypes.TaskExit{
				ContainerID: "container-1", ID: "container-1", ExitStatus: 137,
				ExitedAt: timestamppb.New(exitedAt),
			},
			want: RuntimeEvent{
				Kind: EventTaskExit, Timestamp: eventTime, ContainerID: "container-1",
				ProcessID: "container-1", ExitStatus: 137, ExitedAt: exitedAt,
			},
		},
		{
			name: "task delete",
			payload: &eventtypes.TaskDelete{
				ContainerID: "container-1", ID: "exec-1", ExitStatus: 1,
				ExitedAt: timestamppb.New(exitedAt),
			},
			want: RuntimeEvent{
				Kind: EventTaskDelete, Timestamp: eventTime, ContainerID: "container-1",
				ProcessID: "exec-1", ExitStatus: 1, ExitedAt: exitedAt,
			},
		},
		{
			name: "container delete", payload: &eventtypes.ContainerDelete{ID: "container-1"},
			want: RuntimeEvent{Kind: EventContainerDelete, Timestamp: eventTime, ContainerID: "container-1"},
		},
		{
			name: "snapshot remove", payload: &eventtypes.SnapshotRemove{Key: "snapshot-1"},
			want: RuntimeEvent{Kind: EventSnapshotRemove, Timestamp: eventTime, SnapshotKey: "snapshot-1"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			envelope := testEnvelope(t, eventTime, test.payload)
			got, err := DecodeEnvelope(envelope)
			if err != nil {
				t.Fatalf("DecodeEnvelope() error = %v", err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("DecodeEnvelope() = %#v, want %#v", got, test.want)
			}
		})
	}
}

func TestScopeSubscriptionFiltersRequiresRuntimeNamespace(t *testing.T) {
	filters := scopeSubscriptionFilters("k8s.io", []string{
		`topic=="/tasks/exit"`,
		`topic=="/containers/delete"`,
	})
	want := []string{
		`namespace=="k8s.io",topic=="/tasks/exit"`,
		`namespace=="k8s.io",topic=="/containers/delete"`,
	}
	if !reflect.DeepEqual(filters, want) {
		t.Fatalf("scopeSubscriptionFilters() = %#v, want %#v", filters, want)
	}
	if got := scopeSubscriptionFilters("k8s.io", nil); !reflect.DeepEqual(got, []string{`namespace=="k8s.io"`}) {
		t.Fatalf("scopeSubscriptionFilters() without topics = %#v", got)
	}
}

func TestMetadataFromContainerMapsCRILabels(t *testing.T) {
	metadata := metadataFromContainer(&containersapi.Container{
		Labels: map[string]string{
			criLabelPodNamespace:  "crater-workspace",
			criLabelPodName:       "job-1",
			criLabelPodUID:        "pod-uid-1",
			criLabelContainerName: "worker",
		},
		SnapshotKey: "snapshot-1",
		Snapshotter: "overlayfs",
	})
	want := ContainerMetadata{
		PodNamespace: "crater-workspace", PodName: "job-1", PodUID: "pod-uid-1",
		ContainerName: "worker", SnapshotKey: "snapshot-1", Snapshotter: "overlayfs",
	}
	if !reflect.DeepEqual(metadata, want) {
		t.Fatalf("metadataFromContainer() = %#v, want %#v", metadata, want)
	}
}

func TestObserveAgentNeverCallsCaptureAndRedactsIdentifiers(t *testing.T) {
	classifier, err := NewClassifier(ClassifierConfig{
		Mode: ModeObserve, WorkspaceNamespace: "crater-workspace",
	})
	if err != nil {
		t.Fatalf("NewClassifier() error = %v", err)
	}
	const containerID = "full-container-id-that-must-not-be-logged"
	const podName = "private-job-name-that-must-not-be-logged"
	captureCalls := 0
	var logs bytes.Buffer
	agent, err := NewAgent(&AgentConfig{
		Source: eventSourceFunc(func(context.Context, ...string) (<-chan *EventEnvelope, <-chan error) {
			return make(chan *EventEnvelope), make(chan error)
		}),
		MetadataLoader: metadataLoaderFunc(func(_ context.Context, gotContainerID string) (ContainerMetadata, error) {
			if gotContainerID != containerID {
				t.Fatalf("Load() container ID = %q", gotContainerID)
			}
			return ContainerMetadata{
				PodNamespace: "crater-workspace", PodName: podName, PodUID: "pod-uid-1",
				ContainerName: "worker", SnapshotKey: "snapshot-key-1", Snapshotter: "overlayfs",
			}, nil
		}),
		Classifier: classifier,
		Capturer: captureRunnerFunc(func(context.Context, CaptureRequest) (CaptureResult, error) {
			captureCalls++
			return CaptureResult{}, nil
		}),
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatalf("NewAgent() error = %v", err)
	}
	agent.handleEnvelope(t.Context(), testEnvelope(t, time.Now(), &eventtypes.TaskExit{
		ContainerID: containerID, ID: containerID, ExitStatus: 1,
		ExitedAt: timestamppb.Now(),
	}))
	if captureCalls != 0 {
		t.Fatalf("capture calls = %d, want 0", captureCalls)
	}
	if strings.Contains(logs.String(), containerID) || strings.Contains(logs.String(), podName) {
		t.Fatalf("structured log exposed a full identifier: %s", logs.String())
	}
	if !strings.Contains(logs.String(), correlationID(containerID)) {
		t.Fatalf("structured log lacks a safe container correlation ID: %s", logs.String())
	}
}

func TestCaptureDispatchUsesBoundedNonBlockingCandidateQueue(t *testing.T) {
	classifier, err := NewClassifier(ClassifierConfig{
		Mode: ModeCapture, WorkspaceNamespace: "crater-workspace",
	})
	if err != nil {
		t.Fatalf("NewClassifier() error = %v", err)
	}
	var logs bytes.Buffer
	agent, err := NewAgent(&AgentConfig{
		Source: eventSourceFunc(func(context.Context, ...string) (<-chan *EventEnvelope, <-chan error) {
			return make(chan *EventEnvelope), make(chan error)
		}),
		MetadataLoader: metadataLoaderFunc(func(context.Context, string) (ContainerMetadata, error) {
			return ContainerMetadata{
				PodNamespace: "crater-workspace", PodName: "pod", PodUID: "pod-uid", ContainerName: "worker",
			}, nil
		}),
		Classifier: classifier,
		Processor: captureProcessorFunc(func(context.Context, ExitEvent, *ContainerMetadata) (CaptureResult, error) {
			t.Fatal("capture processor ran without a worker")
			return CaptureResult{}, nil
		}),
		Logger:                 slog.New(slog.NewJSONHandler(&logs, nil)),
		MaximumPendingCaptures: 1,
	})
	if err != nil {
		t.Fatalf("NewAgent() error = %v", err)
	}
	envelope := testEnvelope(t, time.Now(), &eventtypes.TaskExit{
		ContainerID: "container", ID: "container", ExitStatus: 17, ExitedAt: timestamppb.Now(),
	})
	agent.dispatchEnvelope(t.Context(), envelope)
	agent.dispatchEnvelope(t.Context(), envelope)
	if len(agent.candidates) != 1 {
		t.Fatalf("candidate queue length = %d, want 1", len(agent.candidates))
	}
	if !strings.Contains(logs.String(), "Snapshot candidate queue is full") {
		t.Fatalf("queue-full log missing: %s", logs.String())
	}
}

func TestAgentReconnectBackoffIsBounded(t *testing.T) {
	classifier, err := NewClassifier(ClassifierConfig{
		Mode: ModeObserve, WorkspaceNamespace: "crater-workspace",
	})
	if err != nil {
		t.Fatalf("NewClassifier() error = %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	subscribeCalls := 0
	var observedFilters []string
	source := eventSourceFunc(func(_ context.Context, filters ...string) (<-chan *EventEnvelope, <-chan error) {
		subscribeCalls++
		observedFilters = append([]string(nil), filters...)
		events := make(chan *EventEnvelope)
		errorsChannel := make(chan error, 1)
		if subscribeCalls <= 3 {
			errorsChannel <- errors.New("temporary subscription failure")
			return events, errorsChannel
		}
		cancel()
		return events, errorsChannel
	})
	agent, err := NewAgent(&AgentConfig{
		Source: source,
		MetadataLoader: metadataLoaderFunc(func(context.Context, string) (ContainerMetadata, error) {
			return ContainerMetadata{}, errors.New("unexpected metadata lookup")
		}),
		Classifier:     classifier,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		InitialBackoff: time.Millisecond,
		MaximumBackoff: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewAgent() error = %v", err)
	}
	var delays []time.Duration
	agent.sleep = func(_ context.Context, delay time.Duration) error {
		delays = append(delays, delay)
		return nil
	}
	if err := agent.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if subscribeCalls != 4 {
		t.Fatalf("Subscribe() calls = %d, want 4", subscribeCalls)
	}
	if want := []time.Duration{time.Millisecond, 2 * time.Millisecond, 2 * time.Millisecond}; !reflect.DeepEqual(delays, want) {
		t.Fatalf("reconnect delays = %v, want %v", delays, want)
	}
	if !reflect.DeepEqual(observedFilters, subscriptionFilters) {
		t.Fatalf("subscription filters = %#v, want %#v", observedFilters, subscriptionFilters)
	}
}

func TestAgentReconnectsWhenEventChannelCloses(t *testing.T) {
	classifier, err := NewClassifier(ClassifierConfig{
		Mode: ModeObserve, WorkspaceNamespace: "crater-workspace",
	})
	if err != nil {
		t.Fatalf("NewClassifier() error = %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	subscribeCalls := 0
	source := eventSourceFunc(func(_ context.Context, _ ...string) (<-chan *EventEnvelope, <-chan error) {
		subscribeCalls++
		events := make(chan *EventEnvelope)
		errorsChannel := make(chan error)
		if subscribeCalls == 1 {
			close(events)
		} else {
			cancel()
		}
		return events, errorsChannel
	})
	agent, err := NewAgent(&AgentConfig{
		Source: source,
		MetadataLoader: metadataLoaderFunc(func(context.Context, string) (ContainerMetadata, error) {
			return ContainerMetadata{}, errors.New("unexpected metadata lookup")
		}),
		Classifier:     classifier,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		InitialBackoff: time.Millisecond,
		MaximumBackoff: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewAgent() error = %v", err)
	}
	agent.sleep = func(context.Context, time.Duration) error { return nil }
	if err := agent.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if subscribeCalls != 2 {
		t.Fatalf("Subscribe() calls = %d, want 2", subscribeCalls)
	}
}

func TestNextBackoffAvoidsDurationOverflow(t *testing.T) {
	maximum := time.Duration(1<<63 - 1)
	if got := nextBackoff(maximum-1, maximum); got != maximum {
		t.Fatalf("nextBackoff() = %v, want %v", got, maximum)
	}
}

func testEnvelope(t *testing.T, timestamp time.Time, payload proto.Message) *EventEnvelope {
	t.Helper()
	event, err := anypb.New(payload)
	if err != nil {
		t.Fatalf("anypb.New() error = %v", err)
	}
	return &EventEnvelope{Timestamp: timestamp, Namespace: "k8s.io", Event: event}
}
