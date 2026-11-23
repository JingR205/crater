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

package handler

import (
	"context"
	"os"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/raids-lab/crater/internal/bizerr"
	"github.com/raids-lab/crater/internal/resputil"
	"github.com/raids-lab/crater/internal/service"
	"github.com/raids-lab/crater/internal/snapshotauth"
)

//nolint:gochecknoinits // Managers register through the repository's standard init mechanism.
func init() {
	Registers = append(
		Registers,
		NewNodeSnapshotMgr,
		NewNodeSnapshotAgentMgr,
		NewSnapshotAdminMgr,
		NewSnapshotAgentAdminMgr,
	)
}

type nodeSnapshotService interface {
	Register(context.Context, *service.SnapshotRegisterRequest) (*service.SnapshotRegistration, error)
	Status(context.Context, string) (*service.SnapshotOperationStatus, error)
}

type NodeSnapshotMgr struct {
	name          string
	service       nodeSnapshotService
	internalToken string
}

func NewNodeSnapshotMgr(conf *RegisterConfig) Manager {
	return &NodeSnapshotMgr{
		name:          "internal/v1/node-snapshots",
		service:       conf.SnapshotService,
		internalToken: strings.TrimSpace(os.Getenv(service.SnapshotAgentInternalTokenEnv)),
	}
}

func (mgr *NodeSnapshotMgr) GetName() string { return mgr.name }

func (mgr *NodeSnapshotMgr) RegisterPublic(group *gin.RouterGroup) {
	group.POST("/register", mgr.RegisterCapture)
	group.GET("/:operationID", mgr.GetStatus)
}

func (mgr *NodeSnapshotMgr) RegisterProtected(_ *gin.RouterGroup) {}

func (mgr *NodeSnapshotMgr) RegisterAdmin(_ *gin.RouterGroup) {}

// RegisterCapture accepts one locally captured TaskExit candidate after Backend revalidation.
//
//	@Summary		Register a node-local automatic Snapshot capture
//	@Tags			Node Snapshot Internal
//	@Accept			json
//	@Produce		json
//	@Security		Bearer
//	@Param			request	body		service.SnapshotRegisterRequest	true	"Captured container identity"
//	@Success		200		{object}	resputil.Response[service.SnapshotRegistration]
//	@Failure		400		{object}	resputil.Response[any]
//	@Failure		401		{object}	resputil.Response[any]
//	@Failure		409		{object}	resputil.Response[any]
//	@Router			/internal/v1/node-snapshots/register [post]
func (mgr *NodeSnapshotMgr) RegisterCapture(c *gin.Context) {
	if !mgr.authenticate(c) {
		return
	}
	if mgr.service == nil {
		resputil.HandleError(c, bizerr.ServiceError.ServiceUnavailable.New("automatic Snapshot service is unavailable"))
		return
	}
	var req service.SnapshotRegisterRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		resputil.HandleError(c, bizerr.BadRequest.InvalidRequest.Wrap(err, "invalid Snapshot registration"))
		return
	}
	result, err := mgr.service.Register(c.Request.Context(), &req)
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, result)
}

// GetStatus returns Backend-authoritative completion and local-cleanup state.
//
//	@Summary		Get an automatic Snapshot operation status
//	@Tags			Node Snapshot Internal
//	@Produce		json
//	@Security		Bearer
//	@Param			operationID	path		string	true	"Snapshot operation ID"
//	@Success		200			{object}	resputil.Response[service.SnapshotOperationStatus]
//	@Failure		401			{object}	resputil.Response[any]
//	@Failure		404			{object}	resputil.Response[any]
//	@Router			/internal/v1/node-snapshots/{operationID} [get]
func (mgr *NodeSnapshotMgr) GetStatus(c *gin.Context) {
	if !mgr.authenticate(c) {
		return
	}
	if mgr.service == nil {
		resputil.HandleError(c, bizerr.ServiceError.ServiceUnavailable.New("automatic Snapshot service is unavailable"))
		return
	}
	result, err := mgr.service.Status(c.Request.Context(), c.Param("operationID"))
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, result)
}

func (mgr *NodeSnapshotMgr) authenticate(c *gin.Context) bool {
	return authenticateSnapshotAgent(c, mgr.internalToken)
}

type snapshotAgentHeartbeatService interface {
	Heartbeat(
		context.Context,
		string,
		*service.SnapshotAgentHeartbeatRequest,
	) (*service.SnapshotAgentHeartbeatAcknowledgement, error)
}

type NodeSnapshotAgentMgr struct {
	name          string
	service       snapshotAgentHeartbeatService
	internalToken string
}

func NewNodeSnapshotAgentMgr(conf *RegisterConfig) Manager {
	return &NodeSnapshotAgentMgr{
		name:          "internal/v1/node-snapshot-agents",
		service:       conf.SnapshotService,
		internalToken: strings.TrimSpace(os.Getenv(service.SnapshotAgentInternalTokenEnv)),
	}
}

func (mgr *NodeSnapshotAgentMgr) GetName() string { return mgr.name }

func (mgr *NodeSnapshotAgentMgr) RegisterPublic(group *gin.RouterGroup) {
	group.PUT("/:nodeName/heartbeat", mgr.Heartbeat)
}

func (mgr *NodeSnapshotAgentMgr) RegisterProtected(_ *gin.RouterGroup) {}

func (mgr *NodeSnapshotAgentMgr) RegisterAdmin(_ *gin.RouterGroup) {}

// Heartbeat records Backend-observed liveness for one node Snapshot Agent.
//
//	@Summary		Record a node Snapshot Agent heartbeat
//	@Tags			Node Snapshot Internal
//	@Accept			json
//	@Produce		json
//	@Security		Bearer
//	@Param			nodeName	path		string									true	"Kubernetes node name"
//	@Param			request		body		service.SnapshotAgentHeartbeatRequest	true	"Agent identity"
//	@Success		200			{object}	resputil.Response[service.SnapshotAgentHeartbeatAcknowledgement]
//	@Failure		400			{object}	resputil.Response[any]
//	@Failure		401			{object}	resputil.Response[any]
//	@Router			/internal/v1/node-snapshot-agents/{nodeName}/heartbeat [put]
func (mgr *NodeSnapshotAgentMgr) Heartbeat(c *gin.Context) {
	if !authenticateSnapshotAgent(c, mgr.internalToken) {
		return
	}
	if mgr.service == nil {
		resputil.HandleError(c, bizerr.ServiceError.ServiceUnavailable.New("snapshot Agent service is unavailable"))
		return
	}
	var req service.SnapshotAgentHeartbeatRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		resputil.HandleError(c, bizerr.BadRequest.InvalidRequest.Wrap(err, "invalid Snapshot Agent heartbeat"))
		return
	}
	result, err := mgr.service.Heartbeat(c.Request.Context(), c.Param("nodeName"), &req)
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, result)
}

func authenticateSnapshotAgent(c *gin.Context, internalToken string) bool {
	if snapshotauth.Authenticate(c.GetHeader("Authorization"), internalToken) {
		return true
	}
	resputil.HandleError(c, bizerr.Auth.TokenInvalid.New("invalid Snapshot Agent token"))
	c.Abort()
	return false
}

type snapshotAdminService interface {
	AdminList(context.Context, *service.AdminSnapshotQuery) (*service.SnapshotPage, error)
}

type SnapshotAdminMgr struct {
	name    string
	service snapshotAdminService
}

func NewSnapshotAdminMgr(conf *RegisterConfig) Manager {
	return &SnapshotAdminMgr{name: "snapshots", service: conf.SnapshotService}
}

func (mgr *SnapshotAdminMgr) GetName() string { return mgr.name }

func (mgr *SnapshotAdminMgr) RegisterPublic(_ *gin.RouterGroup) {}

func (mgr *SnapshotAdminMgr) RegisterProtected(_ *gin.RouterGroup) {}

func (mgr *SnapshotAdminMgr) RegisterAdmin(group *gin.RouterGroup) {
	group.GET("", mgr.List)
}

// List returns administrator-visible Snapshot operations without node-local references or credentials.
//
//	@Summary		List Snapshot operations as an administrator
//	@Tags			Snapshot Admin
//	@Produce		json
//	@Security		Bearer
//	@Param			page		query		int	false	"Page number"
//	@Param			pageSize	query		int	false	"Page size, maximum 100"
//	@Param			userID		query		int	false	"User ID"
//	@Param			jobName		query		string	false	"Source job name"
//	@Param			nodeName	query		string	false	"Source node name"
//	@Param			status		query		string	false	"Build status"
//	@Param			failureCode	query		string	false	"Stable failure code"
//	@Param			createdAfter	query		string	false	"Created at or after this RFC3339 timestamp"
//	@Param			createdBefore	query		string	false	"Created at or before this RFC3339 timestamp"
//	@Success		200			{object}	resputil.Response[service.SnapshotPage]
//	@Failure		400			{object}	resputil.Response[any]
//	@Router			/v1/admin/snapshots [get]
func (mgr *SnapshotAdminMgr) List(c *gin.Context) {
	if mgr.service == nil {
		resputil.HandleError(c, bizerr.ServiceError.ServiceUnavailable.New("Snapshot service is unavailable"))
		return
	}
	var req service.AdminSnapshotQuery
	if err := c.ShouldBindQuery(&req); err != nil {
		resputil.HandleError(c, bizerr.BadRequest.InvalidRequest.Wrap(err, "invalid Snapshot query"))
		return
	}
	page, err := mgr.service.AdminList(c.Request.Context(), &req)
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, page)
}

type snapshotAgentAdminService interface {
	AdminListAgents(context.Context) ([]service.SnapshotAgentInfo, error)
}

type SnapshotAgentAdminMgr struct {
	name    string
	service snapshotAgentAdminService
}

func NewSnapshotAgentAdminMgr(conf *RegisterConfig) Manager {
	return &SnapshotAgentAdminMgr{name: "snapshot-agents", service: conf.SnapshotService}
}

func (mgr *SnapshotAgentAdminMgr) GetName() string { return mgr.name }

func (mgr *SnapshotAgentAdminMgr) RegisterPublic(_ *gin.RouterGroup) {}

func (mgr *SnapshotAgentAdminMgr) RegisterProtected(_ *gin.RouterGroup) {}

func (mgr *SnapshotAgentAdminMgr) RegisterAdmin(group *gin.RouterGroup) {
	group.GET("", mgr.List)
}

// List returns the last Backend-observed heartbeat for every known Snapshot Agent.
//
//	@Summary	List node Snapshot Agents as an administrator
//	@Tags		Snapshot Admin
//	@Produce	json
//	@Security	Bearer
//	@Success	200	{object}	resputil.Response[[]service.SnapshotAgentInfo]
//	@Failure	500	{object}	resputil.Response[any]
//	@Router		/v1/admin/snapshot-agents [get]
func (mgr *SnapshotAgentAdminMgr) List(c *gin.Context) {
	if mgr.service == nil {
		resputil.HandleError(c, bizerr.ServiceError.ServiceUnavailable.New("snapshot Agent service is unavailable"))
		return
	}
	agents, err := mgr.service.AdminListAgents(c.Request.Context())
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, agents)
}
