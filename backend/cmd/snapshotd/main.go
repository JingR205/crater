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

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"path"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/raids-lab/crater/internal/snapshotd"
)

const (
	defaultContainerdSocket    = "/run/containerd/containerd.sock"
	defaultContainerdNamespace = "k8s.io"
	defaultWorkspaceNamespace  = "crater-workspace"
	defaultNerdctlDataRoot     = "/tmp/nerdctl"
	defaultStateDirectory      = "/var/lib/crater-snapshot-daemon"
	defaultTokenFile           = "/var/run/secrets/crater-snapshot-daemon/token" //nolint:gosec // Mounted file path, not a credential.
	defaultCaptureTimeout      = 25 * time.Minute
	defaultPushTimeout         = 25 * time.Minute
	defaultScanInterval        = 30 * time.Minute
	defaultMinRunDuration      = 30 * time.Second
	defaultInitialBackoff      = time.Second
	defaultMaximumBackoff      = 30 * time.Second
	defaultBackendTimeout      = 10 * time.Second
	defaultQueuePollInterval   = 2 * time.Second
	defaultHeartbeatInterval   = 30 * time.Second
	defaultLocalRetention      = 90 * time.Minute
	defaultMaximumQueueItems   = 10
	defaultMaxSnapshotSizeGiB  = int64(40)
	defaultMinFreeDiskGiB      = int64(10)
	defaultSnapshotFilesystem  = "/"
	defaultPushAttempts        = 3
	maximumTokenFileBytes      = 4096
	bytesPerGiB                = int64(1 << 30)
)

// DaemonVersion is injected by the build and reported only to the internal Backend API.
var DaemonVersion = "development"

type options struct {
	mode                 string
	containerdSocket     string
	containerdNamespace  string
	workspaceNamespace   string
	nodeName             string
	allowedPodUID        string
	allowedContainerName string
	nerdctlBinary        string
	nerdctlDataRoot      string
	captureTimeout       time.Duration
	scanInterval         time.Duration
	minRunDuration       time.Duration
	initialBackoff       time.Duration
	maximumBackoff       time.Duration
	backendURL           string
	backendTokenFile     string
	backendTimeout       time.Duration
	stateDirectory       string
	maximumQueueItems    int
	queuePollInterval    time.Duration
	heartbeatInterval    time.Duration
	localRetention       time.Duration
	maxSnapshotSizeGiB   int64
	minFreeDiskGiB       int64
	snapshotFilesystem   string
}

type pushOptions struct {
	containerdSocket    string
	containerdNamespace string
	nerdctlBinary       string
	nerdctlDataRoot     string
	localReference      string
	remoteReference     string
	timeout             time.Duration
	maxAttempts         int
	initialBackoff      time.Duration
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger, os.Args[1:]); err != nil {
		logger.Error("snapshot daemon (snapshotd) stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger, args []string) error {
	if len(args) > 0 && args[0] == "push" {
		return runPush(logger, args[1:])
	}
	return runAgent(logger, args)
}

func runAgent(logger *slog.Logger, args []string) error {
	config, err := parseAgentFlags(args)
	if err != nil {
		return err
	}
	mode, err := snapshotd.ParseMode(config.mode)
	if err != nil {
		return err
	}
	classifier, err := snapshotd.NewClassifier(snapshotd.ClassifierConfig{
		Mode: mode, WorkspaceNamespace: config.workspaceNamespace,
		AllowedPodUID: config.allowedPodUID, AllowedContainerName: config.allowedContainerName,
	})
	if err != nil {
		return fmt.Errorf("configure event classifier: %w", err)
	}

	var capturer *snapshotd.Capturer
	if mode == snapshotd.ModeCapture {
		capturer, err = snapshotd.NewCapturer(&snapshotd.CapturerConfig{
			Runner: snapshotd.NewExecCommandRunner(0), NerdctlBinary: config.nerdctlBinary,
			ContainerdSocket: config.containerdSocket, NerdctlDataRoot: config.nerdctlDataRoot,
			RuntimeNamespace: config.containerdNamespace, Timeout: config.captureTimeout,
		})
		if err != nil {
			return fmt.Errorf("configure local capture: %w", err)
		}
	}

	runtimeClient, err := snapshotd.NewRuntimeClient(config.containerdSocket, config.containerdNamespace)
	if err != nil {
		return fmt.Errorf("create containerd API client: %w", err)
	}
	defer func() { _ = runtimeClient.Close() }()

	baseContext, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	group, groupContext := errgroup.WithContext(baseContext)

	backendClient, heartbeat, err := configureBackendIntegration(&config, mode, logger)
	if err != nil {
		return err
	}
	processor, coordinator, scanner, err := configureCaptureMode(
		groupContext, logger, &config, mode, capturer, backendClient, runtimeClient,
	)
	if err != nil {
		return err
	}

	agent, err := snapshotd.NewAgent(&snapshotd.AgentConfig{
		Source: runtimeClient, MetadataLoader: runtimeClient, Classifier: classifier,
		Capturer: capturer, Processor: processor, Logger: logger,
		InitialBackoff: config.initialBackoff, MaximumBackoff: config.maximumBackoff,
		MaximumPendingCaptures: config.maximumQueueItems,
	})
	if err != nil {
		return fmt.Errorf("configure snapshot daemon: %w", err)
	}
	logger.Info("snapshot daemon (snapshotd) starting",
		"mode", mode,
		"runtime_namespace", config.containerdNamespace,
		"workspace_namespace", config.workspaceNamespace,
		"automatic", coordinator != nil,
	)
	group.Go(func() error { return agent.Run(groupContext) })
	if coordinator != nil {
		group.Go(func() error { return coordinator.Run(groupContext) })
	}
	if scanner != nil {
		group.Go(func() error { return scanner.Run(groupContext) })
	}
	if heartbeat != nil {
		group.Go(func() error { return heartbeat.Run(groupContext) })
	}
	return group.Wait()
}

func configureBackendIntegration(
	config *options,
	mode snapshotd.Mode,
	logger *slog.Logger,
) (*snapshotd.HTTPBackendClient, *snapshotd.HeartbeatReporter, error) {
	backendClient, err := configureBackendClient(config)
	if err != nil || backendClient == nil {
		return backendClient, nil, err
	}
	heartbeat, err := snapshotd.NewHeartbeatReporter(&snapshotd.HeartbeatReporterConfig{
		Backend: backendClient, NodeName: config.nodeName, DaemonVersion: DaemonVersion,
		Mode: mode, Interval: config.heartbeatInterval, Logger: logger,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("configure Snapshot Daemon heartbeat: %w", err)
	}
	return backendClient, heartbeat, nil
}

func configureCaptureMode(
	ctx context.Context,
	logger *slog.Logger,
	config *options,
	mode snapshotd.Mode,
	capturer *snapshotd.Capturer,
	backendClient *snapshotd.HTTPBackendClient,
	runtimeClient *snapshotd.RuntimeClient,
) (snapshotd.CaptureProcessor, *snapshotd.QueueCoordinator, *snapshotd.PeriodicScanner, error) {
	if mode != snapshotd.ModeCapture {
		return nil, nil, nil, nil
	}
	if backendClient != nil {
		return configureAutomaticCapture(ctx, logger, config, capturer, backendClient, runtimeClient)
	}
	if config.allowedPodUID == "" || config.allowedContainerName == "" {
		return nil, nil, nil, fmt.Errorf(
			"capture mode requires a Backend URL or an exact Pod UID and container name allowlist",
		)
	}
	return nil, nil, nil, nil
}

func configureBackendClient(config *options) (*snapshotd.HTTPBackendClient, error) {
	if strings.TrimSpace(config.backendURL) == "" {
		return nil, nil
	}
	if strings.TrimSpace(config.nodeName) == "" {
		return nil, fmt.Errorf("snapshot Backend integration requires NODE_NAME or --node-name")
	}
	token, err := readTokenFile(config.backendTokenFile)
	if err != nil {
		return nil, err
	}
	backendClient, err := snapshotd.NewHTTPBackendClient(
		config.backendURL,
		token,
		config.backendTimeout,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("configure Snapshot Backend client: %w", err)
	}
	return backendClient, nil
}

func configureAutomaticCapture(
	ctx context.Context,
	logger *slog.Logger,
	config *options,
	capturer *snapshotd.Capturer,
	backendClient *snapshotd.HTTPBackendClient,
	runtimeClient *snapshotd.RuntimeClient,
) (snapshotd.CaptureProcessor, *snapshotd.QueueCoordinator, *snapshotd.PeriodicScanner, error) {
	if strings.TrimSpace(config.nodeName) == "" {
		return nil, nil, nil, fmt.Errorf("automatic capture requires NODE_NAME or --node-name")
	}
	queue, err := snapshotd.NewFileQueue(config.stateDirectory, config.maximumQueueItems)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure durable Snapshot queue: %w", err)
	}
	inClusterConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("load in-cluster Pod cache config: %w", err)
	}
	kubeClient, err := kubernetes.NewForConfig(inClusterConfig)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create Pod cache client: %w", err)
	}
	podCache, err := snapshotd.NewPodCache(&snapshotd.PodCacheConfig{
		Client: kubeClient, NodeName: config.nodeName, WorkspaceNamespace: config.workspaceNamespace,
		MinRunDuration: config.minRunDuration,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure Pod cache: %w", err)
	}
	if err := podCache.Start(ctx); err != nil {
		return nil, nil, nil, fmt.Errorf("start Pod cache: %w", err)
	}
	maxSnapshotBytes, err := gibibytes(config.maxSnapshotSizeGiB)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure maximum Snapshot size: %w", err)
	}
	minFreeDiskBytes, err := gibibytes(config.minFreeDiskGiB)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure minimum free disk: %w", err)
	}
	resourceGuard, err := snapshotd.NewLocalCaptureResourceGuard(&snapshotd.CaptureResourceGuardConfig{
		UsageReader: runtimeClient, SpaceReader: snapshotd.NewFilesystemSpaceReader(),
		FilesystemPath:   config.snapshotFilesystem,
		MaxSnapshotBytes: maxSnapshotBytes, MinFreeDiskBytes: minFreeDiskBytes,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure Snapshot resource policy: %w", err)
	}
	var scanner *snapshotd.PeriodicScanner
	coordinator, err := snapshotd.NewQueueCoordinator(&snapshotd.QueueCoordinatorConfig{
		Queue: queue, Backend: backendClient, Cleaner: capturer, Inventory: capturer,
		Logger: logger, PollInterval: config.queuePollInterval,
		OnCleanup: func(key string) {
			if scanner != nil {
				scanner.MarkDone(key)
			}
		},
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure Snapshot queue coordinator: %w", err)
	}
	if err := coordinator.ReconcileLocalImages(ctx); err != nil {
		return nil, nil, nil, fmt.Errorf("reconcile local Snapshot images: %w", err)
	}
	processor, err := snapshotd.NewQueuedCaptureProcessor(&snapshotd.QueuedCaptureProcessorConfig{
		NodeName: config.nodeName, DaemonVersion: DaemonVersion, LocalRetention: config.localRetention,
		Capturer: capturer, Cleaner: capturer, Eligibility: podCache, Resources: resourceGuard,
		Queue: queue, Wake: coordinator.Wake,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure queued capture: %w", err)
	}
	scanner, err = snapshotd.NewPeriodicScanner(&snapshotd.PeriodicScannerConfig{
		Lister: podCache, MetadataLoader: runtimeClient, Processor: processor,
		Queue: queue, StateDirectory: config.stateDirectory, Interval: config.scanInterval,
		Logger: logger,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure periodic Snapshot scanner: %w", err)
	}
	return processor, coordinator, scanner, nil
}

func runPush(logger *slog.Logger, args []string) error {
	config, err := parsePushFlags(args)
	if err != nil {
		return err
	}
	pusher, err := snapshotd.NewPusher(&snapshotd.PusherConfig{
		Runner: snapshotd.NewExecCommandRunner(0), NerdctlBinary: config.nerdctlBinary,
		ContainerdSocket: config.containerdSocket, NerdctlDataRoot: config.nerdctlDataRoot,
		RuntimeNamespace: config.containerdNamespace, Timeout: config.timeout,
		MaxAttempts: config.maxAttempts, InitialBackoff: config.initialBackoff,
	})
	if err != nil {
		return fmt.Errorf("configure Snapshot push: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := pusher.Push(ctx, config.localReference, config.remoteReference); err != nil {
		return err
	}
	logger.Info("Snapshot image pushed")
	return nil
}

func parseAgentFlags(args []string) (options, error) {
	config := options{}
	flags := flag.NewFlagSet("snapshotd", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&config.mode, "mode", string(snapshotd.ModeObserve), "agent mode: observe or capture")
	flags.StringVar(&config.containerdSocket, "containerd-socket", defaultContainerdSocket, "containerd socket path")
	flags.StringVar(&config.containerdNamespace, "containerd-namespace", defaultContainerdNamespace, "containerd namespace")
	flags.StringVar(&config.workspaceNamespace, "workspace-namespace", defaultWorkspaceNamespace, "eligible Kubernetes namespace")
	flags.StringVar(&config.nodeName, "node-name", os.Getenv("NODE_NAME"), "current Kubernetes node name")
	flags.StringVar(&config.allowedPodUID, "allow-pod-uid", "", "optional exact Pod UID capture constraint")
	flags.StringVar(&config.allowedContainerName, "allow-container-name", "", "optional exact container name constraint")
	flags.StringVar(&config.nerdctlBinary, "nerdctl-binary", "nerdctl", "nerdctl binary or absolute path")
	flags.StringVar(&config.nerdctlDataRoot, "nerdctl-data-root", defaultNerdctlDataRoot, "absolute writable directory for nerdctl state")
	flags.DurationVar(&config.captureTimeout, "capture-timeout", defaultCaptureTimeout, "maximum duration of one local commit command")
	flags.DurationVar(&config.scanInterval, "scan-interval", defaultScanInterval, "periodic exited-container recovery scan interval")
	flags.DurationVar(
		&config.minRunDuration, "min-run-duration", defaultMinRunDuration,
		"minimum container run duration before interactive crash capture",
	)
	flags.DurationVar(&config.initialBackoff, "initial-backoff", defaultInitialBackoff, "initial containerd reconnect delay")
	flags.DurationVar(&config.maximumBackoff, "maximum-backoff", defaultMaximumBackoff, "maximum containerd reconnect delay")
	flags.StringVar(&config.backendURL, "backend-url", os.Getenv("CRATER_SNAPSHOT_BACKEND_URL"), "internal Backend API base URL")
	flags.StringVar(&config.backendTokenFile, "backend-token-file", defaultTokenFile, "file containing the internal Backend token")
	flags.DurationVar(&config.backendTimeout, "backend-timeout", defaultBackendTimeout, "timeout for one Backend request")
	flags.StringVar(&config.stateDirectory, "state-directory", defaultStateDirectory, "durable local queue directory")
	flags.IntVar(&config.maximumQueueItems, "max-queued-captures", defaultMaximumQueueItems, "maximum durable local captures")
	flags.DurationVar(&config.queuePollInterval, "queue-poll-interval", defaultQueuePollInterval, "Backend coordination interval")
	flags.DurationVar(&config.heartbeatInterval, "heartbeat-interval", defaultHeartbeatInterval, "daemon heartbeat interval")
	flags.DurationVar(&config.localRetention, "local-retention", defaultLocalRetention, "maximum unconfirmed local retention")
	flags.Int64Var(&config.maxSnapshotSizeGiB, "max-snapshot-size-gib", defaultMaxSnapshotSizeGiB, "maximum writable-layer size in GiB")
	flags.Int64Var(&config.minFreeDiskGiB, "min-free-disk-gib", defaultMinFreeDiskGiB, "minimum free disk reserve after capture in GiB")
	flags.StringVar(&config.snapshotFilesystem, "snapshot-filesystem", defaultSnapshotFilesystem, "filesystem path used for free-space checks")
	if err := flags.Parse(args); err != nil {
		return options{}, fmt.Errorf("parse snapshotd flags: %w", err)
	}
	if flags.NArg() != 0 {
		return options{}, fmt.Errorf("unexpected snapshotd arguments")
	}
	if config.heartbeatInterval <= 0 {
		return options{}, fmt.Errorf("heartbeat interval must be positive")
	}
	if config.scanInterval <= 0 {
		return options{}, fmt.Errorf("scan interval must be positive")
	}
	if config.minRunDuration < 0 {
		return options{}, fmt.Errorf("min run duration cannot be negative")
	}
	if _, err := gibibytes(config.maxSnapshotSizeGiB); err != nil {
		return options{}, fmt.Errorf("maximum Snapshot size: %w", err)
	}
	if _, err := gibibytes(config.minFreeDiskGiB); err != nil {
		return options{}, fmt.Errorf("minimum free disk: %w", err)
	}
	config.snapshotFilesystem = path.Clean(strings.TrimSpace(config.snapshotFilesystem))
	if !path.IsAbs(config.snapshotFilesystem) {
		return options{}, fmt.Errorf("snapshot filesystem path must be absolute")
	}
	return config, nil
}

func gibibytes(value int64) (int64, error) {
	if value <= 0 || value > math.MaxInt64/bytesPerGiB {
		return 0, fmt.Errorf("GiB value is outside the supported range")
	}
	return value * bytesPerGiB, nil
}

func parsePushFlags(args []string) (pushOptions, error) {
	config := pushOptions{}
	flags := flag.NewFlagSet("snapshotd push", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&config.containerdSocket, "containerd-socket", defaultContainerdSocket, "containerd socket path")
	flags.StringVar(&config.containerdNamespace, "containerd-namespace", defaultContainerdNamespace, "containerd namespace")
	flags.StringVar(&config.nerdctlBinary, "nerdctl-binary", "nerdctl", "nerdctl binary or absolute path")
	flags.StringVar(&config.nerdctlDataRoot, "nerdctl-data-root", defaultNerdctlDataRoot, "absolute writable directory for nerdctl state")
	flags.StringVar(&config.localReference, "local-reference", "", "exact node-local Snapshot reference")
	flags.StringVar(&config.remoteReference, "remote-reference", "", "exact target registry reference")
	flags.DurationVar(&config.timeout, "timeout", defaultPushTimeout, "timeout for one nerdctl push command")
	flags.IntVar(&config.maxAttempts, "max-attempts", defaultPushAttempts, "maximum registry push attempts")
	flags.DurationVar(&config.initialBackoff, "initial-backoff", defaultInitialBackoff, "initial push retry delay")
	if err := flags.Parse(args); err != nil {
		return pushOptions{}, fmt.Errorf("parse push flags: %w", err)
	}
	if flags.NArg() != 0 {
		return pushOptions{}, fmt.Errorf("unexpected push arguments")
	}
	return config, nil
}

func readTokenFile(filePath string) (string, error) {
	file, err := os.Open(strings.TrimSpace(filePath))
	if err != nil {
		return "", fmt.Errorf("open Snapshot Backend token file: %w", err)
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, maximumTokenFileBytes+1))
	if err != nil {
		return "", fmt.Errorf("read Snapshot Backend token file: %w", err)
	}
	if len(data) > maximumTokenFileBytes {
		return "", fmt.Errorf("snapshot Backend token file exceeds size limit")
	}
	return strings.TrimSpace(string(data)), nil
}
