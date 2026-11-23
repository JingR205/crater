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
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

const maximumPushRetryBackoff = 30 * time.Second

// PusherConfig defines the short-lived push subcommand without registry credentials.
type PusherConfig struct {
	Runner           CommandRunner
	NerdctlBinary    string
	ContainerdSocket string
	NerdctlDataRoot  string
	RuntimeNamespace string
	Timeout          time.Duration
	MaxAttempts      int
	InitialBackoff   time.Duration
}

// Pusher tags and pushes a local image, then always removes only the remote alias.
type Pusher struct {
	runner           CommandRunner
	nerdctlBinary    string
	containerdSocket string
	nerdctlDataRoot  string
	runtimeNamespace string
	timeout          time.Duration
	maxAttempts      int
	initialBackoff   time.Duration
	sleep            func(context.Context, time.Duration) error
}

// NewPusher validates the command settings used by a Backend-created short-lived Job.
func NewPusher(config *PusherConfig) (*Pusher, error) {
	if config == nil {
		return nil, fmt.Errorf("pusher config is required")
	}
	validated := *config
	if validated.Runner == nil {
		return nil, fmt.Errorf("command runner is required")
	}
	validated.NerdctlBinary = strings.TrimSpace(validated.NerdctlBinary)
	validated.ContainerdSocket = strings.TrimSpace(validated.ContainerdSocket)
	validated.NerdctlDataRoot = strings.TrimSpace(validated.NerdctlDataRoot)
	validated.RuntimeNamespace = strings.TrimSpace(validated.RuntimeNamespace)
	if validated.NerdctlBinary == "" || !path.IsAbs(validated.ContainerdSocket) ||
		!path.IsAbs(validated.NerdctlDataRoot) || validated.RuntimeNamespace == "" {
		return nil, fmt.Errorf("pusher command settings are invalid")
	}
	if validated.Timeout <= 0 || validated.MaxAttempts <= 0 || validated.InitialBackoff <= 0 {
		return nil, fmt.Errorf("pusher retry settings must be positive")
	}
	return &Pusher{
		runner: validated.Runner, nerdctlBinary: validated.NerdctlBinary,
		containerdSocket: path.Clean(validated.ContainerdSocket),
		nerdctlDataRoot:  path.Clean(validated.NerdctlDataRoot),
		runtimeNamespace: validated.RuntimeNamespace, timeout: validated.Timeout,
		maxAttempts: validated.MaxAttempts, initialBackoff: validated.InitialBackoff,
		sleep: sleepWithContext,
	}, nil
}

// Push retries the registry upload while guaranteeing best-effort cleanup of the remote local alias.
func (p *Pusher) Push(ctx context.Context, localReference, remoteReference string) (returnErr error) {
	localReference = strings.TrimSpace(localReference)
	remoteReference = strings.TrimSpace(remoteReference)
	if !localReferencePattern.MatchString(localReference) {
		return fmt.Errorf("local Snapshot reference is invalid")
	}
	if !remoteReferencePattern.MatchString(remoteReference) {
		return fmt.Errorf("remote Snapshot reference is invalid")
	}
	defer func() {
		if cleanupErr := p.removeRemoteAlias(context.WithoutCancel(ctx), remoteReference); cleanupErr != nil {
			returnErr = errors.Join(returnErr, fmt.Errorf("remove pushed Snapshot alias: %w", cleanupErr))
		}
	}()
	if err := p.run(ctx, "tag", localReference, remoteReference); err != nil {
		return fmt.Errorf("tag local Snapshot: %w", err)
	}

	backoff := min(p.initialBackoff, maximumPushRetryBackoff)
	for attempt := 1; attempt <= p.maxAttempts; attempt++ {
		if err := p.run(ctx, "push", remoteReference); err == nil {
			return nil
		} else if attempt == p.maxAttempts {
			return fmt.Errorf("push Snapshot after %d attempts: %w", attempt, err)
		}
		if err := p.sleep(ctx, backoff); err != nil {
			return fmt.Errorf("wait before Snapshot push retry: %w", err)
		}
		backoff = nextBackoff(backoff, maximumPushRetryBackoff)
	}
	return fmt.Errorf("push Snapshot did not run")
}

func (p *Pusher) run(ctx context.Context, command string, args ...string) error {
	_, err := p.runCommand(ctx, command, args...)
	return err
}

func (p *Pusher) removeRemoteAlias(ctx context.Context, remoteReference string) error {
	result, err := p.runCommand(ctx, "rmi", remoteReference)
	if err != nil && commandReportsMissingImage(result.Output) {
		return nil
	}
	return err
}

func (p *Pusher) runCommand(
	ctx context.Context,
	command string,
	args ...string,
) (CommandResult, error) {
	commandCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	commandArgs := []string{
		"--address", p.containerdSocket,
		"--data-root", p.nerdctlDataRoot,
		"-n", p.runtimeNamespace,
		command,
	}
	result, err := p.runner.Run(commandCtx, p.nerdctlBinary, append(commandArgs, args...)...)
	if errors.Is(commandCtx.Err(), context.DeadlineExceeded) {
		return result, context.DeadlineExceeded
	}
	if errors.Is(commandCtx.Err(), context.Canceled) {
		return result, context.Canceled
	}
	if err != nil {
		return result, fmt.Errorf("nerdctl %s failed: %w", command, err)
	}
	return result, nil
}
