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

package packer

import (
	"testing"

	"github.com/raids-lab/crater/dao/model"
)

func TestSnapshotAnnotationsCarrySourceIdentity(t *testing.T) {
	req := &SnapshotReq{
		UserID: 7, ImageLink: "registry.example/user/image:tag", Description: "manual snapshot",
		BuildSource: model.Snapshot, SourceJobName: "job-1", SourceJobUID: "job-uid",
		SourceJobType: model.JobTypeCustom, PodName: "pod-1", SourcePodUID: "pod-uid",
		ContainerName: "main", SourceContainerIDHash: "container-hash", NodeName: "node-1",
		Trigger: model.SnapshotTriggerManual,
	}

	annotations := snapshotAnnotations(req)
	want := map[string]string{
		AnnotationKeyUserID:                "7",
		AnnotationKeyImageLink:             req.ImageLink,
		AnnotationKeySource:                string(model.Snapshot),
		AnnotationKeySourceJobName:         req.SourceJobName,
		AnnotationKeySourceJobUID:          req.SourceJobUID,
		AnnotationKeySourceJobType:         string(model.JobTypeCustom),
		AnnotationKeySourcePodName:         req.PodName,
		AnnotationKeySourcePodUID:          req.SourcePodUID,
		AnnotationKeySourceContainerName:   req.ContainerName,
		AnnotationKeySourceContainerIDHash: req.SourceContainerIDHash,
		AnnotationKeySourceNodeName:        req.NodeName,
		AnnotationKeySnapshotTrigger:       string(model.SnapshotTriggerManual),
		AnnotationKeySnapshotStage:         string(model.SnapshotStagePushing),
		AnnotationKeyTags:                  "[]",
		AnnotationKeyArchs:                 "[]",
	}
	for key, value := range want {
		if annotations[key] != value {
			t.Fatalf("annotation %q = %q, want %q", key, annotations[key], value)
		}
	}
}

func TestSnapshotAnnotationsDefaultToManualTrigger(t *testing.T) {
	annotations := snapshotAnnotations(&SnapshotReq{})
	if annotations[AnnotationKeySnapshotTrigger] != string(model.SnapshotTriggerManual) {
		t.Fatalf("snapshot trigger = %q, want Manual", annotations[AnnotationKeySnapshotTrigger])
	}
}
