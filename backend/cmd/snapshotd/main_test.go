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
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseAgentFlagsPreservesObserveDefaults(t *testing.T) {
	config, err := parseAgentFlags(nil)
	if err != nil {
		t.Fatalf("parseAgentFlags() error = %v", err)
	}
	if config.mode != "observe" || config.workspaceNamespace != "crater-workspace" ||
		config.maximumQueueItems != defaultMaximumQueueItems ||
		config.heartbeatInterval != defaultHeartbeatInterval ||
		config.captureTimeout != defaultCaptureTimeout ||
		config.scanInterval != defaultScanInterval ||
		config.minRunDuration != defaultMinRunDuration ||
		config.maxSnapshotSizeGiB != 40 || config.minFreeDiskGiB != 10 {
		t.Fatalf("parseAgentFlags() = %#v", config)
	}
}

func TestParseAgentFlagsRejectsUnsafeResourceLimits(t *testing.T) {
	for _, args := range [][]string{
		{"--heartbeat-interval", "0s"},
		{"--max-snapshot-size-gib", "0"},
		{"--min-free-disk-gib", "0"},
		{"--snapshot-filesystem", "relative/path"},
	} {
		if _, err := parseAgentFlags(args); err == nil {
			t.Fatalf("parseAgentFlags(%v) accepted invalid limits", args)
		}
	}
}

func TestParsePushFlagsSeparatesSubcommandArguments(t *testing.T) {
	config, err := parsePushFlags([]string{
		"--local-reference", "localhost/crater-snapshot:0123456789abcdef",
		"--remote-reference", "registry.example/project/image:tag",
	})
	if err != nil {
		t.Fatalf("parsePushFlags() error = %v", err)
	}
	if config.localReference == "" || config.remoteReference == "" {
		t.Fatalf("parsePushFlags() = %#v", config)
	}
}

func TestReadTokenFileTrimsAndBoundsInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("  "+testMainToken+"\n"), 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	if got, err := readTokenFile(path); err != nil || got != testMainToken {
		t.Fatalf("readTokenFile() = %q, %v", got, err)
	}
	if err := os.WriteFile(path, []byte(strings.Repeat("x", maximumTokenFileBytes+1)), 0o600); err != nil {
		t.Fatalf("WriteFile(large) error = %v", err)
	}
	if _, err := readTokenFile(path); err == nil {
		t.Fatal("readTokenFile() accepted an oversized file")
	}
}

const testMainToken = "0123456789abcdef0123456789abcdef"
