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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	eventtypes "github.com/containerd/containerd/api/events"
	containersapi "github.com/containerd/containerd/api/services/containers/v1"
	eventsapi "github.com/containerd/containerd/api/services/events/v1"
	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpcmetadata "google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	topicTaskExit        = "/tasks/exit"
	topicTaskDelete      = "/tasks/delete"
	topicContainerDelete = "/containers/delete"
	topicSnapshotRemove  = "/snapshot/remove"

	criLabelPodName       = "io.kubernetes.pod.name"
	criLabelPodNamespace  = "io.kubernetes.pod.namespace"
	criLabelPodUID        = "io.kubernetes.pod.uid"
	criLabelContainerName = "io.kubernetes.container.name"

	maxLoggedErrorRunes       = 512
	containerdNamespaceHeader = "containerd-namespace"
	defaultPendingCaptures    = 10
)

var (
	errEventChannelClosed = errors.New("containerd event channel closed")
	errErrorChannelClosed = errors.New("containerd subscription error channel closed")
)

var subscriptionFilters = []string{
	`topic=="` + topicTaskExit + `"`,
	`topic=="` + topicTaskDelete + `"`,
	`topic=="` + topicContainerDelete + `"`,
	`topic=="` + topicSnapshotRemove + `"`,
}

var runtimeNamespacePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

// RuntimeEventKind identifies the supported containerd lifecycle events.
type RuntimeEventKind string

const (
	EventTaskExit        RuntimeEventKind = "task_exit"
	EventTaskDelete      RuntimeEventKind = "task_delete"
	EventContainerDelete RuntimeEventKind = "container_delete"
	EventSnapshotRemove  RuntimeEventKind = "snapshot_remove"
)

// RuntimeEvent is the normalized subset of a containerd event needed by the spike.
type RuntimeEvent struct {
	Kind        RuntimeEventKind
	Timestamp   time.Time
	ContainerID string
	ProcessID   string
	SnapshotKey string
	ExitStatus  uint32
	ExitedAt    time.Time
}

// ExitEvent is the classifier input for one task exit.
type ExitEvent struct {
	ContainerID string
	ProcessID   string
	ExitStatus  uint32
	ExitedAt    time.Time
}

// ContainerMetadata contains only the CRI identity and snapshot fields needed by the agent.
type ContainerMetadata struct {
	PodNamespace  string
	PodName       string
	PodUID        string
	ContainerName string
	SnapshotKey   string
	Snapshotter   string
}

// EventEnvelope is the runtime-neutral event data consumed by the agent.
type EventEnvelope struct {
	Timestamp time.Time
	Namespace string
	Topic     string
	Event     *anypb.Any
}

// EventSource subscribes to containerd runtime events.
type EventSource interface {
	Subscribe(ctx context.Context, filters ...string) (<-chan *EventEnvelope, <-chan error)
}

// MetadataLoader resolves a container ID to CRI metadata without contacting Kubernetes.
type MetadataLoader interface {
	Load(ctx context.Context, containerID string) (ContainerMetadata, error)
}

// RuntimeClient uses containerd's versioned gRPC API without importing its full daemon module.
type RuntimeClient struct {
	connection *grpc.ClientConn
	events     eventsapi.EventsClient
	containers containersapi.ContainersClient
	snapshots  snapshotsapi.SnapshotsClient
	namespace  string
}

// NewRuntimeClient creates a client for one absolute Unix socket and containerd namespace.
func NewRuntimeClient(socketPath, namespace string) (*RuntimeClient, error) {
	socketPath = strings.TrimSpace(socketPath)
	namespace = strings.TrimSpace(namespace)
	if !filepath.IsAbs(socketPath) {
		return nil, fmt.Errorf("containerd socket path must be absolute")
	}
	if !runtimeNamespacePattern.MatchString(namespace) {
		return nil, fmt.Errorf("containerd namespace contains unsupported characters")
	}

	connection, err := grpc.NewClient(
		"unix://"+filepath.ToSlash(socketPath),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("dial containerd socket: %w", err)
	}
	return &RuntimeClient{
		connection: connection,
		events:     eventsapi.NewEventsClient(connection),
		containers: containersapi.NewContainersClient(connection),
		snapshots:  snapshotsapi.NewSnapshotsClient(connection),
		namespace:  namespace,
	}, nil
}

// SnapshotUsage returns the exclusive writable-layer usage for one containerd snapshot.
func (c *RuntimeClient) SnapshotUsage(ctx context.Context, snapshotter, key string) (int64, error) {
	snapshotter = strings.TrimSpace(snapshotter)
	key = strings.TrimSpace(key)
	if snapshotter == "" || key == "" {
		return 0, fmt.Errorf("snapshotter and snapshot key are required")
	}
	response, err := c.snapshots.Usage(c.namespacedContext(ctx), &snapshotsapi.UsageRequest{
		Snapshotter: snapshotter,
		Key:         key,
	})
	if err != nil {
		return 0, fmt.Errorf("read container writable-layer usage: %w", err)
	}
	if response == nil || response.Size < 0 {
		return 0, fmt.Errorf("containerd returned invalid writable-layer usage")
	}
	return response.Size, nil
}

// Close releases the gRPC connection to containerd.
func (c *RuntimeClient) Close() error {
	return c.connection.Close()
}

// Subscribe streams the requested topics from only the configured containerd namespace.
func (c *RuntimeClient) Subscribe(
	ctx context.Context, filters ...string,
) (events <-chan *EventEnvelope, errs <-chan error) {
	eventChannel := make(chan *EventEnvelope)
	errorChannel := make(chan error, 1)
	stream, err := c.events.Subscribe(c.namespacedContext(ctx), &eventsapi.SubscribeRequest{
		Filters: scopeSubscriptionFilters(c.namespace, filters),
	})
	if err != nil {
		errorChannel <- err
		close(errorChannel)
		return eventChannel, errorChannel
	}

	go func() {
		defer close(errorChannel)
		for {
			envelope, receiveErr := stream.Recv()
			if receiveErr != nil {
				if ctx.Err() == nil {
					errorChannel <- receiveErr
				}
				return
			}
			event := &EventEnvelope{
				Namespace: envelope.Namespace,
				Topic:     envelope.Topic,
				Event:     envelope.Event,
			}
			if envelope.Timestamp != nil {
				event.Timestamp = envelope.Timestamp.AsTime()
			}
			select {
			case eventChannel <- event:
			case <-ctx.Done():
				return
			}
		}
	}()

	return eventChannel, errorChannel
}

// Load resolves CRI labels and snapshot identity for one exact container ID.
func (c *RuntimeClient) Load(ctx context.Context, containerID string) (ContainerMetadata, error) {
	response, err := c.containers.Get(c.namespacedContext(ctx), &containersapi.GetContainerRequest{ID: containerID})
	if err != nil {
		return ContainerMetadata{}, fmt.Errorf("load container metadata: %w", err)
	}
	if response.Container == nil {
		return ContainerMetadata{}, fmt.Errorf("load container metadata: empty container record")
	}
	return metadataFromContainer(response.Container), nil
}

func (c *RuntimeClient) namespacedContext(ctx context.Context) context.Context {
	return grpcmetadata.AppendToOutgoingContext(ctx, containerdNamespaceHeader, c.namespace)
}

func scopeSubscriptionFilters(namespace string, filters []string) []string {
	namespaceFilter := fmt.Sprintf(`namespace==%q`, namespace)
	if len(filters) == 0 {
		return []string{namespaceFilter}
	}
	scoped := make([]string, 0, len(filters))
	for _, filter := range filters {
		filter = strings.TrimSpace(filter)
		if filter == "" {
			scoped = append(scoped, namespaceFilter)
			continue
		}
		scoped = append(scoped, namespaceFilter+","+filter)
	}
	return scoped
}

func metadataFromContainer(container *containersapi.Container) ContainerMetadata {
	return ContainerMetadata{
		PodNamespace:  container.Labels[criLabelPodNamespace],
		PodName:       container.Labels[criLabelPodName],
		PodUID:        container.Labels[criLabelPodUID],
		ContainerName: container.Labels[criLabelContainerName],
		SnapshotKey:   container.SnapshotKey,
		Snapshotter:   container.Snapshotter,
	}
}

// DecodeEnvelope normalizes one supported containerd lifecycle event.
func DecodeEnvelope(envelope *EventEnvelope) (RuntimeEvent, error) {
	if envelope == nil || envelope.Event == nil {
		return RuntimeEvent{}, fmt.Errorf("containerd event envelope is empty")
	}
	decoded, err := envelope.Event.UnmarshalNew()
	if err != nil {
		return RuntimeEvent{}, fmt.Errorf("decode containerd event: %w", err)
	}

	event := RuntimeEvent{Timestamp: envelope.Timestamp}
	switch typed := decoded.(type) {
	case *eventtypes.TaskExit:
		event.Kind = EventTaskExit
		event.ContainerID = typed.ContainerID
		event.ProcessID = typed.ID
		event.ExitStatus = typed.ExitStatus
		if typed.ExitedAt != nil {
			event.ExitedAt = typed.ExitedAt.AsTime()
		}
	case *eventtypes.TaskDelete:
		event.Kind = EventTaskDelete
		event.ContainerID = typed.ContainerID
		event.ProcessID = typed.ID
		event.ExitStatus = typed.ExitStatus
		if typed.ExitedAt != nil {
			event.ExitedAt = typed.ExitedAt.AsTime()
		}
	case *eventtypes.ContainerDelete:
		event.Kind = EventContainerDelete
		event.ContainerID = typed.ID
	case *eventtypes.SnapshotRemove:
		event.Kind = EventSnapshotRemove
		event.SnapshotKey = typed.Key
	default:
		return RuntimeEvent{}, fmt.Errorf("unsupported containerd event type %T", decoded)
	}

	return event, nil
}

// AgentConfig wires runtime dependencies and bounded reconnect behavior.
type AgentConfig struct {
	Source                 EventSource
	MetadataLoader         MetadataLoader
	Classifier             *Classifier
	Capturer               CaptureRunner
	Processor              CaptureProcessor
	Logger                 *slog.Logger
	InitialBackoff         time.Duration
	MaximumBackoff         time.Duration
	MaximumPendingCaptures int
}

type captureCandidate struct {
	event    ExitEvent
	metadata *ContainerMetadata
}

// Agent observes containerd lifecycle events and captures only explicitly allowed exits.
type Agent struct {
	source         EventSource
	metadataLoader MetadataLoader
	classifier     *Classifier
	processor      CaptureProcessor
	logger         *slog.Logger
	initialBackoff time.Duration
	maximumBackoff time.Duration
	candidates     chan captureCandidate
	sleep          func(context.Context, time.Duration) error
}

// NewAgent validates dependencies before the event loop starts.
func NewAgent(config *AgentConfig) (*Agent, error) {
	if config == nil {
		return nil, fmt.Errorf("agent config is required")
	}
	if config.Source == nil {
		return nil, fmt.Errorf("event source is required")
	}
	if config.MetadataLoader == nil {
		return nil, fmt.Errorf("metadata loader is required")
	}
	if config.Classifier == nil {
		return nil, fmt.Errorf("classifier is required")
	}
	var processor CaptureProcessor
	if config.Classifier.Mode() == ModeCapture {
		processor = config.Processor
		if processor == nil && config.Capturer != nil {
			processor = directCaptureProcessor{capturer: config.Capturer}
		}
		if processor == nil {
			return nil, fmt.Errorf("capture mode requires a capture processor")
		}
		if config.MaximumPendingCaptures <= 0 {
			config.MaximumPendingCaptures = defaultPendingCaptures
		}
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	if config.InitialBackoff <= 0 {
		config.InitialBackoff = time.Second
	}
	if config.MaximumBackoff < config.InitialBackoff {
		config.MaximumBackoff = config.InitialBackoff
	}

	agent := &Agent{
		source:         config.Source,
		metadataLoader: config.MetadataLoader,
		classifier:     config.Classifier,
		processor:      processor,
		logger:         config.Logger,
		initialBackoff: config.InitialBackoff,
		maximumBackoff: config.MaximumBackoff,
		sleep:          sleepWithContext,
	}
	if processor != nil {
		agent.candidates = make(chan captureCandidate, config.MaximumPendingCaptures)
	}
	return agent, nil
}

// Run subscribes until the context is canceled and reconnects with bounded backoff.
func (a *Agent) Run(ctx context.Context) error {
	if a.processor != nil {
		workerContext, cancelWorker := context.WithCancel(ctx)
		workerDone := make(chan struct{})
		go func() {
			defer close(workerDone)
			a.captureWorker(workerContext)
		}()
		defer func() {
			cancelWorker()
			<-workerDone
		}()
	}
	return a.runSubscriptions(ctx)
}

func (a *Agent) runSubscriptions(ctx context.Context) error {
	backoff := a.initialBackoff
	for {
		if ctx.Err() != nil {
			return nil
		}

		processedEvent, err := a.consumeSubscription(ctx)
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return nil
		}
		if processedEvent {
			backoff = a.initialBackoff
		}
		a.logger.Warn("containerd event subscription interrupted",
			"error", sanitizeError(err),
			"retry_after", backoff.String(),
		)
		if err := a.sleep(ctx, backoff); err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("wait before containerd reconnect: %w", err)
		}
		backoff = nextBackoff(backoff, a.maximumBackoff)
	}
}

func (a *Agent) consumeSubscription(ctx context.Context) (bool, error) {
	eventChannel, errorChannel := a.source.Subscribe(ctx, subscriptionFilters...)
	processedEvent := false
	for {
		select {
		case <-ctx.Done():
			return processedEvent, ctx.Err()
		case err, ok := <-errorChannel:
			if !ok {
				return processedEvent, errErrorChannelClosed
			}
			if err == nil {
				return processedEvent, errErrorChannelClosed
			}
			return processedEvent, err
		case envelope, ok := <-eventChannel:
			if !ok {
				return processedEvent, errEventChannelClosed
			}
			processedEvent = true
			a.dispatchEnvelope(ctx, envelope)
		}
	}
}

func (a *Agent) handleEnvelope(ctx context.Context, envelope *EventEnvelope) {
	candidate := a.classifyEnvelope(ctx, envelope)
	if candidate != nil {
		a.processCapture(ctx, candidate)
	}
}

func (a *Agent) dispatchEnvelope(ctx context.Context, envelope *EventEnvelope) {
	candidate := a.classifyEnvelope(ctx, envelope)
	if candidate == nil {
		return
	}
	select {
	case a.candidates <- *candidate:
	default:
		a.logger.Warn("Snapshot candidate queue is full",
			"container", correlationID(candidate.event.ContainerID),
			"pod_uid", correlationID(candidate.metadata.PodUID),
		)
	}
}

func (a *Agent) classifyEnvelope(ctx context.Context, envelope *EventEnvelope) *captureCandidate {
	event, err := DecodeEnvelope(envelope)
	if err != nil {
		a.logger.Warn("ignored undecodable containerd event", "error", sanitizeError(err))
		return nil
	}
	if event.Kind != EventTaskExit {
		a.logger.Info("containerd cleanup event observed",
			"kind", event.Kind,
			"container", correlationID(event.ContainerID),
			"snapshot", correlationID(event.SnapshotKey),
			"event_time", formatEventTime(event.Timestamp),
		)
		return nil
	}

	containerMetadata, err := a.metadataLoader.Load(ctx, event.ContainerID)
	if err != nil {
		a.logger.Warn("container metadata unavailable after task exit",
			"container", correlationID(event.ContainerID),
			"error", sanitizeError(err, event.ContainerID),
		)
		return nil
	}

	exitEvent := ExitEvent{
		ContainerID: event.ContainerID,
		ProcessID:   event.ProcessID,
		ExitStatus:  event.ExitStatus,
		ExitedAt:    event.ExitedAt,
	}
	decision := a.classifier.Classify(exitEvent, &containerMetadata)
	a.logger.Info("container task exit classified",
		"container", correlationID(event.ContainerID),
		"pod_uid", correlationID(containerMetadata.PodUID),
		"pod_name", correlationID(containerMetadata.PodName),
		"pod_namespace", containerMetadata.PodNamespace,
		"container_name", containerMetadata.ContainerName,
		"snapshot", correlationID(containerMetadata.SnapshotKey),
		"snapshotter", containerMetadata.Snapshotter,
		"exit_status", event.ExitStatus,
		"exited_at", formatEventTime(event.ExitedAt),
		"reason", decision.Reason,
		"capture", decision.Capture,
	)
	if !decision.Capture {
		return nil
	}
	return &captureCandidate{event: exitEvent, metadata: &containerMetadata}
}

func (a *Agent) captureWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case candidate := <-a.candidates:
			a.processCapture(ctx, &candidate)
		}
	}
}

func (a *Agent) processCapture(ctx context.Context, candidate *captureCandidate) {
	result, err := a.processor.Process(ctx, candidate.event, candidate.metadata)
	if err != nil {
		a.logger.Error("local snapshot capture failed",
			"container", correlationID(candidate.event.ContainerID),
			"local_reference", result.LocalReference,
			"error", sanitizeError(err, candidate.event.ContainerID),
			"output_bytes", len(result.Output),
			"output_truncated", result.OutputTruncated,
		)
		return
	}
	a.logger.Info("local snapshot capture completed",
		"container", correlationID(candidate.event.ContainerID),
		"local_reference", result.LocalReference,
		"output_bytes", len(result.Output),
		"output_truncated", result.OutputTruncated,
	)
}

func correlationID(value string) string {
	if value == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:8])
}

func sanitizeError(err error, sensitiveValues ...string) string {
	if err == nil {
		return "unknown subscription error"
	}
	message := err.Error()
	for _, value := range sensitiveValues {
		if value != "" {
			message = strings.ReplaceAll(message, value, correlationID(value))
		}
	}
	runes := []rune(message)
	if len(runes) > maxLoggedErrorRunes {
		message = string(runes[:maxLoggedErrorRunes])
	}
	return message
}

func formatEventTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}

func sleepWithContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func nextBackoff(current, maximum time.Duration) time.Duration {
	if current >= maximum || current > maximum-current {
		return maximum
	}
	return current * 2
}
