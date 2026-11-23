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
	"os/exec"
	"path"
	"sort"
	"strings"
	"time"
)

const localReferenceRepository = "localhost/crater-snapshot"

const defaultMaxCommandOutputBytes = 4 * 1024

// CommandResult contains bounded stdout and stderr from one command invocation.
type CommandResult struct {
	Output    string
	Truncated bool
}

// CommandRunner executes a binary directly without shell interpolation.
type CommandRunner interface {
	Run(ctx context.Context, name string, args ...string) (CommandResult, error)
}

// CaptureRunner creates a local image reference for one exact container.
type CaptureRunner interface {
	Capture(ctx context.Context, request CaptureRequest) (CaptureResult, error)
}

// LocalImageCleaner removes only an exact local Snapshot reference.
type LocalImageCleaner interface {
	Remove(ctx context.Context, localReference string) error
}

// LocalImageInventory lists only references in the Agent's reserved local repository.
type LocalImageInventory interface {
	ListLocalReferences(ctx context.Context) ([]string, error)
}

// CaptureRequest identifies the exact exited container selected by the classifier.
type CaptureRequest struct {
	ContainerID string
	ExitedAt    time.Time
}

// CaptureResult identifies a local-only image and bounded command output.
type CaptureResult struct {
	LocalReference  string
	Output          string
	OutputTruncated bool
}

// CapturerConfig configures the direct nerdctl invocation used by the spike.
type CapturerConfig struct {
	Runner           CommandRunner
	NerdctlBinary    string
	ContainerdSocket string
	NerdctlDataRoot  string
	RuntimeNamespace string
	Timeout          time.Duration
}

// Capturer commits an exited container to a fixed local-only image repository.
type Capturer struct {
	runner           CommandRunner
	nerdctlBinary    string
	containerdSocket string
	nerdctlDataRoot  string
	runtimeNamespace string
	timeout          time.Duration
}

// NewCapturer validates all command execution settings before capture can be enabled.
func NewCapturer(config *CapturerConfig) (*Capturer, error) {
	if config == nil {
		return nil, fmt.Errorf("capturer config is required")
	}
	validated := *config
	if validated.Runner == nil {
		return nil, fmt.Errorf("command runner is required")
	}
	validated.NerdctlBinary = strings.TrimSpace(validated.NerdctlBinary)
	validated.ContainerdSocket = strings.TrimSpace(validated.ContainerdSocket)
	validated.NerdctlDataRoot = strings.TrimSpace(validated.NerdctlDataRoot)
	validated.RuntimeNamespace = strings.TrimSpace(validated.RuntimeNamespace)
	if validated.NerdctlBinary == "" {
		return nil, fmt.Errorf("nerdctl binary is required")
	}
	if validated.ContainerdSocket == "" {
		return nil, fmt.Errorf("containerd socket is required")
	}
	if !path.IsAbs(validated.ContainerdSocket) {
		return nil, fmt.Errorf("containerd socket must be an absolute Linux path")
	}
	if validated.NerdctlDataRoot == "" {
		return nil, fmt.Errorf("nerdctl data root is required")
	}
	if !path.IsAbs(validated.NerdctlDataRoot) {
		return nil, fmt.Errorf("nerdctl data root must be an absolute Linux path")
	}
	if validated.RuntimeNamespace == "" {
		return nil, fmt.Errorf("containerd namespace is required")
	}
	if validated.Timeout <= 0 {
		return nil, fmt.Errorf("capture timeout must be positive")
	}

	return &Capturer{
		runner:           validated.Runner,
		nerdctlBinary:    validated.NerdctlBinary,
		containerdSocket: path.Clean(validated.ContainerdSocket),
		nerdctlDataRoot:  path.Clean(validated.NerdctlDataRoot),
		runtimeNamespace: validated.RuntimeNamespace,
		timeout:          validated.Timeout,
	}, nil
}

// Capture commits the exact container ID with task pausing disabled.
func (c *Capturer) Capture(ctx context.Context, request CaptureRequest) (CaptureResult, error) {
	if strings.TrimSpace(request.ContainerID) == "" {
		return CaptureResult{}, fmt.Errorf("container ID is required")
	}

	localReference := buildLocalReference(request)
	commandCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	commandResult, err := c.runner.Run(
		commandCtx,
		c.nerdctlBinary,
		"--address", c.containerdSocket,
		"--data-root", c.nerdctlDataRoot,
		"-n", c.runtimeNamespace,
		"commit",
		"--pause=false",
		request.ContainerID,
		localReference,
	)
	result := CaptureResult{
		LocalReference:  localReference,
		Output:          commandResult.Output,
		OutputTruncated: commandResult.Truncated,
	}
	if errors.Is(commandCtx.Err(), context.DeadlineExceeded) {
		return result, fmt.Errorf("nerdctl commit timed out: %w", context.DeadlineExceeded)
	}
	if errors.Is(commandCtx.Err(), context.Canceled) {
		return result, context.Canceled
	}
	if err != nil {
		return result, fmt.Errorf("nerdctl commit failed: %w", err)
	}

	return result, nil
}

// Remove deletes one exact local Snapshot reference and treats an already absent image as success.
func (c *Capturer) Remove(ctx context.Context, localReference string) error {
	localReference = strings.TrimSpace(localReference)
	if !localReferencePattern.MatchString(localReference) {
		return fmt.Errorf("local Snapshot reference is invalid")
	}
	commandCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	result, err := c.runner.Run(
		commandCtx,
		c.nerdctlBinary,
		"--address", c.containerdSocket,
		"--data-root", c.nerdctlDataRoot,
		"-n", c.runtimeNamespace,
		"rmi",
		localReference,
	)
	if errors.Is(commandCtx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("nerdctl rmi timed out: %w", context.DeadlineExceeded)
	}
	if errors.Is(commandCtx.Err(), context.Canceled) {
		return context.Canceled
	}
	if err != nil && !commandReportsMissingImage(result.Output) {
		return fmt.Errorf("nerdctl rmi failed: %w", err)
	}
	return nil
}

// ListLocalReferences returns only validated references from the reserved local repository.
func (c *Capturer) ListLocalReferences(ctx context.Context) ([]string, error) {
	commandCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	result, err := c.runner.Run(
		commandCtx,
		c.nerdctlBinary,
		"--address", c.containerdSocket,
		"--data-root", c.nerdctlDataRoot,
		"-n", c.runtimeNamespace,
		"images",
		"--filter", "reference="+localReferenceRepository+":*",
		"--format", "{{.Repository}}:{{.Tag}}",
	)
	if errors.Is(commandCtx.Err(), context.DeadlineExceeded) {
		return nil, fmt.Errorf("nerdctl images timed out: %w", context.DeadlineExceeded)
	}
	if errors.Is(commandCtx.Err(), context.Canceled) {
		return nil, context.Canceled
	}
	if err != nil {
		return nil, fmt.Errorf("nerdctl images failed: %w", err)
	}
	if result.Truncated {
		return nil, fmt.Errorf("nerdctl images output exceeds size limit")
	}
	references := make([]string, 0)
	seen := make(map[string]struct{})
	for _, line := range strings.Split(result.Output, "\n") {
		reference := strings.TrimSpace(line)
		if reference == "" {
			continue
		}
		if !localReferencePattern.MatchString(reference) {
			return nil, fmt.Errorf("nerdctl images returned an unexpected local reference")
		}
		if _, found := seen[reference]; found {
			continue
		}
		seen[reference] = struct{}{}
		references = append(references, reference)
	}
	sort.Strings(references)
	return references, nil
}

func buildLocalReference(request CaptureRequest) string {
	seed := request.ContainerID + "\x00" + request.ExitedAt.UTC().Format(time.RFC3339Nano)
	sum := sha256.Sum256([]byte(seed))
	tag := hex.EncodeToString(sum[:8])
	return localReferenceRepository + ":" + tag
}

func commandReportsMissingImage(output string) bool {
	lower := strings.ToLower(output)
	return strings.Contains(lower, "not found") || strings.Contains(lower, "no such image")
}

// ExecCommandRunner executes commands with a fixed in-memory output ceiling.
type ExecCommandRunner struct {
	maxOutputBytes int
}

// NewExecCommandRunner returns a direct command runner with bounded combined output.
func NewExecCommandRunner(maxOutputBytes int) *ExecCommandRunner {
	if maxOutputBytes <= 0 {
		maxOutputBytes = defaultMaxCommandOutputBytes
	}
	return &ExecCommandRunner{maxOutputBytes: maxOutputBytes}
}

// Run invokes one binary directly and captures bounded stdout and stderr.
func (r *ExecCommandRunner) Run(ctx context.Context, name string, args ...string) (CommandResult, error) {
	output := newLimitedWriter(r.maxOutputBytes)
	command := exec.CommandContext(ctx, name, args...)
	command.Stdout = output
	command.Stderr = output
	err := command.Run()
	return CommandResult{Output: output.String(), Truncated: output.Truncated()}, err
}

type limitedWriter struct {
	buffer    []byte
	limit     int
	truncated bool
}

func newLimitedWriter(limit int) *limitedWriter {
	return &limitedWriter{buffer: make([]byte, 0, limit), limit: limit}
}

func (w *limitedWriter) Write(data []byte) (int, error) {
	originalLength := len(data)
	remaining := w.limit - len(w.buffer)
	if remaining <= 0 {
		w.truncated = w.truncated || originalLength > 0
		return originalLength, nil
	}
	if len(data) > remaining {
		w.buffer = append(w.buffer, data[:remaining]...)
		w.truncated = true
		return originalLength, nil
	}
	w.buffer = append(w.buffer, data...)
	return originalLength, nil
}

func (w *limitedWriter) String() string {
	return string(w.buffer)
}

func (w *limitedWriter) Truncated() bool {
	return w.truncated
}
