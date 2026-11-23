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

package config

import (
	"strings"
	"testing"
)

func TestSnapshotAgentContainerdSettingsUseDefaultsAndOverrides(t *testing.T) {
	config := &Config{}
	if got := config.SnapshotAgentContainerdSocket(); got != defaultSnapshotAgentContainerdSocket {
		t.Fatalf("default socket = %q", got)
	}
	if got := config.SnapshotAgentContainerdNamespace(); got != defaultSnapshotAgentContainerdNamespace {
		t.Fatalf("default namespace = %q", got)
	}

	config.Registry.BuildTools.SnapshotAgent.ContainerdSocket = " /run/custom/../custom/containerd.sock "
	config.Registry.BuildTools.SnapshotAgent.ContainerdNamespace = " custom-k8s "
	if got := config.SnapshotAgentContainerdSocket(); got != "/run/custom/containerd.sock" {
		t.Fatalf("custom socket = %q", got)
	}
	if got := config.SnapshotAgentContainerdNamespace(); got != "custom-k8s" {
		t.Fatalf("custom namespace = %q", got)
	}
}

func TestSnapshotAgentContainerdSettingsRejectUnsafeValues(t *testing.T) {
	config := &Config{}
	config.Registry.Enable = true
	config.Registry.BuildTools.SnapshotAgent.ContainerdSocket = "relative/containerd.sock"
	config.Registry.BuildTools.SnapshotAgent.ContainerdNamespace = "../unsafe"
	err := config.ValidateConfig()
	if err == nil {
		t.Fatal("ValidateConfig() accepted unsafe Snapshot Agent runtime settings")
	}
	message := err.Error()
	if !strings.Contains(message, "containerdSocket must be an absolute Linux path") ||
		!strings.Contains(message, "containerdNamespace contains unsupported characters") {
		t.Fatalf("ValidateConfig() error = %q", message)
	}
}
