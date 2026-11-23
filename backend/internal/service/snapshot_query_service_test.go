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

package service

import (
	"errors"
	"testing"
	"time"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
)

func TestSnapshotServiceUserQueriesEnforceJobOwnership(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	operation := createSnapshotQueryOperation(t, harness, "visible-snapshot", "source-job", model.BuildJobRunning)
	createSnapshotQueryOperation(t, harness, "other-job-snapshot", "other-job", model.BuildJobFinished)

	items, err := harness.service.ListForJob(t.Context(), "source-job", SnapshotAccess{
		UserID: 7, AccountID: 3,
	})
	if err != nil {
		t.Fatalf("list own snapshots: %v", err)
	}
	if len(items) != 1 || items[0].OperationID != operation.ImagePackName {
		t.Fatalf("items = %+v", items)
	}
	if items[0].Username != "alice" || items[0].SourceNodeName == nil || *items[0].SourceNodeName != "node-a" {
		t.Fatalf("safe metadata = %+v", items[0])
	}
	if _, err := harness.service.ListForJob(t.Context(), "source-job", SnapshotAccess{
		UserID: 7, AccountID: 99,
	}); !errors.Is(err, bizerr.NotFound.Base) {
		t.Fatalf("foreign account error = %v, want not found", err)
	}
}

func TestSnapshotServiceUserDetailCannotCrossJobBoundary(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeJupyter)
	createSnapshotQueryOperation(t, harness, "other-job-snapshot", "other-job", model.BuildJobFinished)

	_, err := harness.service.GetForJob(t.Context(), "source-job", "other-job-snapshot", SnapshotAccess{
		UserID: 7, AccountID: 3,
	})
	if !errors.Is(err, bizerr.NotFound.Base) {
		t.Fatalf("cross-job detail error = %v, want not found", err)
	}
}

func TestSnapshotServiceAdminListFiltersAndPaginates(t *testing.T) {
	harness := newSnapshotServiceTestHarness(t, model.JobTypeCustom)
	failed := createSnapshotQueryOperation(t, harness, "failed-snapshot", "source-job", model.BuildJobFailed)
	code := "RegistryPushFailed"
	if err := harness.db.Model(&model.SnapshotOperation{}).Where("id = ?", failed.ID).
		Updates(map[string]any{
			"failure_code": code,
			"created_at":   time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC),
		}).Error; err != nil {
		t.Fatalf("set failure code: %v", err)
	}
	createSnapshotQueryOperation(t, harness, "running-snapshot", "source-job", model.BuildJobRunning)

	page, err := harness.service.AdminList(t.Context(), &AdminSnapshotQuery{
		Page: 1, PageSize: 1, Status: model.BuildJobFailed, NodeName: "node-a",
		FailureCode: code, CreatedAfter: "2026-11-18T11:59:59Z", CreatedBefore: "2026-11-18T12:00:01Z",
	})
	if err != nil {
		t.Fatalf("admin list: %v", err)
	}
	if page.Total != 1 || page.Page != 1 || page.PageSize != 1 || len(page.Items) != 1 ||
		page.Items[0].OperationID != failed.ImagePackName {
		t.Fatalf("page = %+v", page)
	}
	if _, err := harness.service.AdminList(t.Context(), &AdminSnapshotQuery{
		Status: model.BuildStatus("NotAStatus"),
	}); !errors.Is(err, bizerr.BadRequest.Base) {
		t.Fatalf("invalid status error = %v, want bad request", err)
	}
	if _, err := harness.service.AdminList(t.Context(), &AdminSnapshotQuery{
		CreatedAfter: "not-a-time",
	}); !errors.Is(err, bizerr.BadRequest.Base) {
		t.Fatalf("invalid time error = %v, want bad request", err)
	}
	if _, err := harness.service.AdminList(t.Context(), &AdminSnapshotQuery{
		CreatedAfter: "2026-11-18T12:00:01Z", CreatedBefore: "2026-11-18T12:00:00Z",
	}); !errors.Is(err, bizerr.BadRequest.Base) {
		t.Fatalf("reversed time range error = %v, want bad request", err)
	}
}

func createSnapshotQueryOperation(
	t *testing.T,
	harness *snapshotServiceTestHarness,
	operationID,
	jobName string,
	status model.BuildStatus,
) model.SnapshotOperation {
	t.Helper()
	trigger := model.SnapshotTriggerTaskExit
	stage := model.SnapshotStagePushing
	nodeName := "node-a"
	operation := model.SnapshotOperation{
		UserID: 7, ImagePackName: operationID, ImageLink: "registry.example/user-alice/" + operationID + ":test",
		NameSpace: "crater-workspace", Status: status, BuildSource: model.Snapshot,
		SourceJobName: &jobName, SourceNodeName: &nodeName, SnapshotTrigger: &trigger, SnapshotStage: &stage,
	}
	if err := harness.db.Omit("User").Create(&operation).Error; err != nil {
		t.Fatalf("create Snapshot operation: %v", err)
	}
	return operation
}
