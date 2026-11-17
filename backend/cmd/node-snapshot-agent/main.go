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
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/raids-lab/crater/internal/snapshotagent"
)

const (
	defaultContainerdSocket    = "/run/containerd/containerd.sock"
	defaultContainerdNamespace = "k8s.io"
	defaultWorkspaceNamespace  = "crater-workspace"
	defaultNerdctlDataRoot     = "/tmp/nerdctl"
	defaultCaptureTimeout      = 2 * time.Minute
	defaultInitialBackoff      = time.Second
	defaultMaximumBackoff      = 30 * time.Second
)

type options struct {
	mode                 string
	containerdSocket     string
	containerdNamespace  string
	workspaceNamespace   string
	allowedPodUID        string
	allowedContainerName string
	nerdctlBinary        string
	nerdctlDataRoot      string
	captureTimeout       time.Duration
	initialBackoff       time.Duration
	maximumBackoff       time.Duration
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("node snapshot agent stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	config := parseFlags()
	mode, err := snapshotagent.ParseMode(config.mode)
	if err != nil {
		return err
	}
	classifier, err := snapshotagent.NewClassifier(snapshotagent.ClassifierConfig{
		Mode:                 mode,
		WorkspaceNamespace:   config.workspaceNamespace,
		AllowedPodUID:        config.allowedPodUID,
		AllowedContainerName: config.allowedContainerName,
	})
	if err != nil {
		return fmt.Errorf("configure event classifier: %w", err)
	}

	var capturer snapshotagent.CaptureRunner
	if mode == snapshotagent.ModeCapture {
		capturer, err = snapshotagent.NewCapturer(&snapshotagent.CapturerConfig{
			Runner:           snapshotagent.NewExecCommandRunner(0),
			NerdctlBinary:    config.nerdctlBinary,
			ContainerdSocket: config.containerdSocket,
			NerdctlDataRoot:  config.nerdctlDataRoot,
			RuntimeNamespace: config.containerdNamespace,
			Timeout:          config.captureTimeout,
		})
		if err != nil {
			return fmt.Errorf("configure local capture: %w", err)
		}
	}

	runtimeClient, err := snapshotagent.NewRuntimeClient(config.containerdSocket, config.containerdNamespace)
	if err != nil {
		return fmt.Errorf("create containerd API client: %w", err)
	}
	defer func() {
		_ = runtimeClient.Close()
	}()

	agent, err := snapshotagent.NewAgent(&snapshotagent.AgentConfig{
		Source:         runtimeClient,
		MetadataLoader: runtimeClient,
		Classifier:     classifier,
		Capturer:       capturer,
		Logger:         logger,
		InitialBackoff: config.initialBackoff,
		MaximumBackoff: config.maximumBackoff,
	})
	if err != nil {
		return fmt.Errorf("configure snapshot agent: %w", err)
	}

	baseContext, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger.Info("node snapshot agent starting",
		"mode", mode,
		"runtime_namespace", config.containerdNamespace,
		"workspace_namespace", config.workspaceNamespace,
	)
	return agent.Run(baseContext)
}

func parseFlags() options {
	config := options{}
	flag.StringVar(&config.mode, "mode", string(snapshotagent.ModeObserve), "agent mode: observe or capture")
	flag.StringVar(&config.containerdSocket, "containerd-socket", defaultContainerdSocket, "containerd socket path")
	flag.StringVar(&config.containerdNamespace, "containerd-namespace", defaultContainerdNamespace, "containerd namespace")
	flag.StringVar(&config.workspaceNamespace, "workspace-namespace", defaultWorkspaceNamespace, "eligible Kubernetes namespace")
	flag.StringVar(&config.allowedPodUID, "allow-pod-uid", "", "exact Pod UID allowed in capture mode")
	flag.StringVar(&config.allowedContainerName, "allow-container-name", "", "exact container name allowed in capture mode")
	flag.StringVar(&config.nerdctlBinary, "nerdctl-binary", "nerdctl", "nerdctl binary or absolute path")
	flag.StringVar(&config.nerdctlDataRoot, "nerdctl-data-root", defaultNerdctlDataRoot, "absolute writable directory for nerdctl state")
	flag.DurationVar(&config.captureTimeout, "capture-timeout", defaultCaptureTimeout, "maximum duration of one local commit")
	flag.DurationVar(&config.initialBackoff, "initial-backoff", defaultInitialBackoff, "initial containerd reconnect delay")
	flag.DurationVar(&config.maximumBackoff, "maximum-backoff", defaultMaximumBackoff, "maximum containerd reconnect delay")
	flag.Parse()
	return config
}
