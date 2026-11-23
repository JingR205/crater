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

package model

import "testing"

func TestCanTransitionSnapshotBuildStatus(t *testing.T) {
	tests := []struct {
		name    string
		current BuildStatus
		next    BuildStatus
		want    bool
	}{
		{name: "initial to pending", current: BuildJobInitial, next: BuildJobPending, want: true},
		{name: "initial to terminal", current: BuildJobInitial, next: BuildJobFailed, want: true},
		{name: "pending to running", current: BuildJobPending, next: BuildJobRunning, want: true},
		{name: "running to finished", current: BuildJobRunning, next: BuildJobFinished, want: true},
		{name: "same status is idempotent", current: BuildJobFailed, next: BuildJobFailed, want: true},
		{name: "terminal cannot reopen", current: BuildJobFinished, next: BuildJobRunning, want: false},
		{name: "running cannot move backward", current: BuildJobRunning, next: BuildJobPending, want: false},
		{name: "unknown current is rejected", current: BuildStatus("Unknown"), next: BuildJobPending, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := CanTransitionSnapshotBuildStatus(tt.current, tt.next); got != tt.want {
				t.Fatalf("CanTransitionSnapshotBuildStatus(%q, %q) = %t, want %t", tt.current, tt.next, got, tt.want)
			}
		})
	}
}

func TestSnapshotStageCanTransitionTo(t *testing.T) {
	tests := []struct {
		name    string
		current SnapshotStage
		next    SnapshotStage
		want    bool
	}{
		{name: "new operation may register captured", next: SnapshotStageCaptured, want: true},
		{name: "capturing to captured", current: SnapshotStageCapturing, next: SnapshotStageCaptured, want: true},
		{name: "captured to pushing", current: SnapshotStageCaptured, next: SnapshotStagePushing, want: true},
		{name: "pushing to finalizing", current: SnapshotStagePushing, next: SnapshotStageFinalizing, want: true},
		{name: "finalizing to completed", current: SnapshotStageFinalizing, next: SnapshotStageCompleted, want: true},
		{name: "policy may skip a candidate", current: SnapshotStageCaptured, next: SnapshotStageSkipped, want: true},
		{name: "same stage is idempotent", current: SnapshotStagePushing, next: SnapshotStagePushing, want: true},
		{name: "completed cannot reopen", current: SnapshotStageCompleted, next: SnapshotStageFinalizing, want: false},
		{name: "skipped cannot reopen", current: SnapshotStageSkipped, next: SnapshotStageCaptured, want: false},
		{name: "stage cannot move backward", current: SnapshotStagePushing, next: SnapshotStageCaptured, want: false},
		{name: "unknown next stage is rejected", current: SnapshotStageCaptured, next: SnapshotStage("Unknown"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.current.CanTransitionTo(tt.next); got != tt.want {
				t.Fatalf("SnapshotStage(%q).CanTransitionTo(%q) = %t, want %t", tt.current, tt.next, got, tt.want)
			}
		})
	}
}
