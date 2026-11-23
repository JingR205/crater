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

package vcjob

import (
	"github.com/gin-gonic/gin"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
	"github.com/raids-lab/crater/internal/resputil"
	"github.com/raids-lab/crater/internal/service"
	"github.com/raids-lab/crater/internal/util"
)

// ListSnapshots returns Snapshot operations for one job after ownership checks.
//
//	@Summary		List Snapshot operations for a job
//	@Tags			VolcanoJob
//	@Produce		json
//	@Security		Bearer
//	@Param			name	path		string	true	"Job Name"
//	@Success		200		{object}	resputil.Response[[]service.SnapshotInfo]
//	@Failure		404		{object}	resputil.Response[any]
//	@Router			/v1/vcjobs/{name}/snapshots [get]
func (mgr *VolcanojobMgr) ListSnapshots(c *gin.Context) {
	if mgr.snapshotService == nil {
		resputil.HandleError(c, bizerr.ServiceError.ServiceUnavailable.New("Snapshot service is unavailable"))
		return
	}
	token := util.GetToken(c)
	items, err := mgr.snapshotService.ListForJob(c.Request.Context(), c.Param("name"), service.SnapshotAccess{
		UserID: token.UserID, AccountID: token.AccountID, IsPlatformAdmin: token.RolePlatform == model.RoleAdmin,
	})
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, items)
}

// GetSnapshot returns one Snapshot operation for a job after ownership checks.
//
//	@Summary		Get a Snapshot operation for a job
//	@Tags			VolcanoJob
//	@Produce		json
//	@Security		Bearer
//	@Param			name			path		string	true	"Job Name"
//	@Param			operationID	path		string	true	"Snapshot operation ID"
//	@Success		200			{object}	resputil.Response[service.SnapshotInfo]
//	@Failure		404			{object}	resputil.Response[any]
//	@Router			/v1/vcjobs/{name}/snapshots/{operationID} [get]
func (mgr *VolcanojobMgr) GetSnapshot(c *gin.Context) {
	if mgr.snapshotService == nil {
		resputil.HandleError(c, bizerr.ServiceError.ServiceUnavailable.New("Snapshot service is unavailable"))
		return
	}
	token := util.GetToken(c)
	item, err := mgr.snapshotService.GetForJob(
		c.Request.Context(), c.Param("name"), c.Param("operationID"), service.SnapshotAccess{
			UserID: token.UserID, AccountID: token.AccountID, IsPlatformAdmin: token.RolePlatform == model.RoleAdmin,
		},
	)
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, item)
}
