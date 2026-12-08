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
	"errors"
	"fmt"
	"path"
	"strings"
)

var (
	ErrSnapshotTooLarge     = errors.New("snapshot writable layer exceeds the configured limit")
	ErrInsufficientDisk     = errors.New("snapshot would violate the minimum free disk reserve")
	ErrDiskSpaceUnavailable = errors.New("snapshot disk space is unavailable")
	ErrNodeDiskPressure     = errors.New("node is under disk pressure")
)

type SnapshotUsageReader interface {
	SnapshotUsage(ctx context.Context, snapshotter, key string) (int64, error)
}

type FilesystemSpaceReader interface {
	AvailableBytes(path string) (int64, error)
}

type CaptureResourceGuard interface {
	CheckBeforeCapture(ctx context.Context, metadata *ContainerMetadata) error
	CheckAfterCapture() error
}

type CaptureResourceGuardConfig struct {
	UsageReader      SnapshotUsageReader
	SpaceReader      FilesystemSpaceReader
	FilesystemPath   string
	MaxSnapshotBytes int64
	MinFreeDiskBytes int64
}

type LocalCaptureResourceGuard struct {
	usageReader      SnapshotUsageReader
	spaceReader      FilesystemSpaceReader
	filesystemPath   string
	maxSnapshotBytes int64
	minFreeDiskBytes int64
}

func NewLocalCaptureResourceGuard(config *CaptureResourceGuardConfig) (*LocalCaptureResourceGuard, error) {
	if config == nil || config.UsageReader == nil || config.SpaceReader == nil {
		return nil, fmt.Errorf("capture resource readers are required")
	}
	config.FilesystemPath = path.Clean(strings.TrimSpace(config.FilesystemPath))
	if !path.IsAbs(config.FilesystemPath) {
		return nil, fmt.Errorf("capture filesystem path must be absolute")
	}
	if config.MaxSnapshotBytes <= 0 || config.MinFreeDiskBytes <= 0 {
		return nil, fmt.Errorf("capture size and free disk limits must be positive")
	}
	return &LocalCaptureResourceGuard{
		usageReader: config.UsageReader, spaceReader: config.SpaceReader,
		filesystemPath: config.FilesystemPath, maxSnapshotBytes: config.MaxSnapshotBytes,
		minFreeDiskBytes: config.MinFreeDiskBytes,
	}, nil
}

func (g *LocalCaptureResourceGuard) CheckBeforeCapture(
	ctx context.Context,
	metadata *ContainerMetadata,
) error {
	if metadata == nil {
		return fmt.Errorf("container metadata is required")
	}
	usage, err := g.usageReader.SnapshotUsage(ctx, metadata.Snapshotter, metadata.SnapshotKey)
	if err != nil {
		return fmt.Errorf("measure snapshot writable layer: %w", err)
	}
	if usage < 0 {
		return fmt.Errorf("containerd returned a negative writable-layer size")
	}
	if usage > g.maxSnapshotBytes {
		return fmt.Errorf("%w: %d bytes exceeds %d bytes", ErrSnapshotTooLarge, usage, g.maxSnapshotBytes)
	}
	available, err := g.availableBytes()
	if err != nil {
		return err
	}
	if available < g.minFreeDiskBytes || usage > available-g.minFreeDiskBytes {
		return fmt.Errorf(
			"%w: %d bytes available, %d bytes required, %d bytes reserved",
			ErrInsufficientDisk,
			available,
			usage,
			g.minFreeDiskBytes,
		)
	}
	return nil
}

func (g *LocalCaptureResourceGuard) CheckAfterCapture() error {
	available, err := g.availableBytes()
	if err != nil {
		return err
	}
	if available < g.minFreeDiskBytes {
		return fmt.Errorf(
			"%w: %d bytes available after capture, %d bytes reserved",
			ErrInsufficientDisk,
			available,
			g.minFreeDiskBytes,
		)
	}
	return nil
}

func (g *LocalCaptureResourceGuard) availableBytes() (int64, error) {
	available, err := g.spaceReader.AvailableBytes(g.filesystemPath)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrDiskSpaceUnavailable, err)
	}
	if available < 0 {
		return 0, fmt.Errorf("%w: negative available bytes", ErrDiskSpaceUnavailable)
	}
	return available, nil
}
