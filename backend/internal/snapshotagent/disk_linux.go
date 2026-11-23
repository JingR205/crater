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

//go:build linux

package snapshotagent

import (
	"fmt"
	"math"
	"syscall"
)

type LinuxFilesystemSpaceReader struct{}

func NewFilesystemSpaceReader() *LinuxFilesystemSpaceReader {
	return &LinuxFilesystemSpaceReader{}
}

func (*LinuxFilesystemSpaceReader) AvailableBytes(path string) (int64, error) {
	var stats syscall.Statfs_t
	if err := syscall.Statfs(path, &stats); err != nil {
		return 0, fmt.Errorf("statfs %q: %w", path, err)
	}
	if stats.Bsize <= 0 {
		return 0, fmt.Errorf("statfs %q returned an invalid block size", path)
	}
	blockSize := uint64(stats.Bsize)
	availableBlocks := stats.Bavail
	if availableBlocks > uint64(math.MaxInt64)/blockSize {
		return 0, fmt.Errorf("statfs %q available bytes overflow", path)
	}
	// #nosec G115 -- the multiplication is bounded by math.MaxInt64 above.
	return int64(availableBlocks * blockSize), nil
}
