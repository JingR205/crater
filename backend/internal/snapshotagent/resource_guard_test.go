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
	"testing"
)

const testGiB int64 = 1 << 30

type snapshotUsageReaderStub struct {
	usage int64
	err   error
}

func (s snapshotUsageReaderStub) SnapshotUsage(context.Context, string, string) (int64, error) {
	return s.usage, s.err
}

type filesystemSpaceReaderStub struct {
	available int64
	err       error
}

func (s *filesystemSpaceReaderStub) AvailableBytes(string) (int64, error) {
	return s.available, s.err
}

func TestCaptureResourceGuardEnforcesSizeAndPostCaptureReserve(t *testing.T) {
	space := &filesystemSpaceReaderStub{available: 50 * testGiB}
	guard, err := NewLocalCaptureResourceGuard(&CaptureResourceGuardConfig{
		UsageReader: snapshotUsageReaderStub{usage: 40 * testGiB}, SpaceReader: space,
		FilesystemPath: "/", MaxSnapshotBytes: 40 * testGiB, MinFreeDiskBytes: 10 * testGiB,
	})
	if err != nil {
		t.Fatalf("NewLocalCaptureResourceGuard() error = %v", err)
	}
	metadata := &ContainerMetadata{Snapshotter: "overlayfs", SnapshotKey: "snapshot-key"}
	if err := guard.CheckBeforeCapture(t.Context(), metadata); err != nil {
		t.Fatalf("CheckBeforeCapture() boundary error = %v", err)
	}
	space.available = 10 * testGiB
	if err := guard.CheckAfterCapture(); err != nil {
		t.Fatalf("CheckAfterCapture() boundary error = %v", err)
	}
	space.available = 10*testGiB - 1
	if err := guard.CheckAfterCapture(); !errors.Is(err, ErrInsufficientDisk) {
		t.Fatalf("CheckAfterCapture() error = %v, want ErrInsufficientDisk", err)
	}
}

func TestCaptureResourceGuardRejectsUnsafeOrUnknownResources(t *testing.T) {
	metadata := &ContainerMetadata{Snapshotter: "overlayfs", SnapshotKey: "snapshot-key"}
	tests := []struct {
		name      string
		usage     int64
		usageErr  error
		available int64
		spaceErr  error
		want      error
	}{
		{name: "too large", usage: 40*testGiB + 1, available: 100 * testGiB, want: ErrSnapshotTooLarge},
		{name: "insufficient projected reserve", usage: 40 * testGiB, available: 50*testGiB - 1, want: ErrInsufficientDisk},
		{name: "usage unavailable", usageErr: fmt.Errorf("usage failed")},
		{name: "space unavailable", usage: testGiB, spaceErr: fmt.Errorf("space failed"), want: ErrDiskSpaceUnavailable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			guard, err := NewLocalCaptureResourceGuard(&CaptureResourceGuardConfig{
				UsageReader:    snapshotUsageReaderStub{usage: test.usage, err: test.usageErr},
				SpaceReader:    &filesystemSpaceReaderStub{available: test.available, err: test.spaceErr},
				FilesystemPath: "/", MaxSnapshotBytes: 40 * testGiB, MinFreeDiskBytes: 10 * testGiB,
			})
			if err != nil {
				t.Fatalf("NewLocalCaptureResourceGuard() error = %v", err)
			}
			err = guard.CheckBeforeCapture(t.Context(), metadata)
			if err == nil {
				t.Fatal("unsafe capture was accepted")
			}
			if test.want != nil && !errors.Is(err, test.want) {
				t.Fatalf("CheckBeforeCapture() error = %v, want %v", err, test.want)
			}
		})
	}
}
