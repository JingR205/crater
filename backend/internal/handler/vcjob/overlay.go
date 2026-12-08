package vcjob

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	batch "volcano.sh/apis/pkg/apis/batch/v1alpha1"

	"github.com/raids-lab/crater/dao/model"
	"github.com/raids-lab/crater/internal/bizerr"
	"github.com/raids-lab/crater/internal/handler"
	"github.com/raids-lab/crater/internal/resputil"
	"github.com/raids-lab/crater/internal/util"
	"github.com/raids-lab/crater/pkg/config"
	"github.com/raids-lab/crater/pkg/constants"
)

const overlayPodLabel = "app"
const overlayPodValue = "crater-snapshotd"

type overlayTarget struct {
	PodUID        string `json:"podUID"`
	PodNamespace  string `json:"podNamespace"`
	ContainerName string `json:"containerName"`
	ContainerID   string `json:"containerID"`
}

type overlayExportRequest struct {
	PodName       string   `json:"podName"`
	ContainerName string   `json:"containerName"`
	TargetSubPath string   `json:"targetSubPath"`
	SelectedPaths []string `json:"selectedPaths"`
	IncludeEnvTxt bool     `json:"includeEnvTxt"`
}

type overlayExportPayload struct {
	overlayTarget
	UserID        uint     `json:"userID"`
	JobName       string   `json:"jobName"`
	Node          string   `json:"node"`
	UserSpace     string   `json:"userSpace"`
	NBUID         int      `json:"nbUID"`
	NBGID         int      `json:"nbGID"`
	TargetSubPath string   `json:"targetSubPath"`
	SelectedPaths []string `json:"selectedPaths"`
	IncludeEnvTxt bool     `json:"includeEnvTxt"`
}

// OverlayPreview godoc
// @Summary Preview recoverable files from a terminated job container
// @Tags VolcanoJob
// @Security Bearer
// @Param name path string true "Job name"
// @Param podName query string false "Pod name (required when ambiguous)"
// @Param containerName query string false "Container name (required when ambiguous)"
// @Success 200 {object} resputil.Response[any]
// @Failure 409 {object} resputil.Response[any] "Container running"
// @Failure 410 {object} resputil.Response[any] "Pod or dead container gone"
// @Failure 429 {object} resputil.Response[any] "Node busy"
// @Failure 503 {object} resputil.Response[any] "Feature or node unavailable"
// @Router /v1/vcjobs/{name}/overlay/preview [get]
func (mgr *VolcanojobMgr) OverlayPreview(c *gin.Context) {
	_, pod, target, err := mgr.overlayContainer(c, c.Query("podName"), c.Query("containerName"))
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	data, err := mgr.callSnapshotd(c.Request.Context(), pod.Spec.NodeName, http.MethodPost, "/internal/v1/overlay/inspect", nil, target)
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, data)
}

// OverlayExport godoc
// @Summary Export selected writable-layer files to the job owner's user space
// @Tags VolcanoJob
// @Security Bearer
// @Param name path string true "Job name"
// @Param request body overlayExportRequest true "Export selection"
// @Success 200 {object} resputil.Response[any] "Task ID and node"
// @Failure 400 {object} resputil.Response[any] "Invalid selection"
// @Failure 409 {object} resputil.Response[any] "Container running or export active"
// @Failure 410 {object} resputil.Response[any] "Pod or dead container gone"
// @Failure 413 {object} resputil.Response[any] "Export too large"
// @Failure 429 {object} resputil.Response[any] "Node busy"
// @Failure 503 {object} resputil.Response[any] "Feature or node unavailable"
// @Failure 507 {object} resputil.Response[any] "User space full"
// @Router /v1/vcjobs/{name}/overlay/export [post]
func (mgr *VolcanojobMgr) OverlayExport(c *gin.Context) {
	var req overlayExportRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		resputil.HandleError(c, bizerr.BadRequest.ParameterError.New("invalid export request"))
		return
	}
	if !validTargetSubPath(req.TargetSubPath) {
		resputil.HandleError(c, bizerr.BadRequest.ParameterError.New("invalid targetSubPath"))
		return
	}
	for _, p := range req.SelectedPaths {
		if !validSelectedPath(p) {
			resputil.HandleError(c, bizerr.BadRequest.ParameterError.New("invalid selectedPaths"))
			return
		}
	}
	job, pod, target, err := mgr.overlayContainer(c, req.PodName, req.ContainerName)
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	uid, gid, err := ownerIDs(job.User.Attributes.Data())
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	if !validUserSpace(job.User.Space) {
		resputil.HandleError(c, bizerr.Internal.ServiceError.New("job owner has no configured user space"))
		return
	}
	payload := overlayExportPayload{overlayTarget: target, UserID: job.UserID, JobName: job.JobName,
		Node: pod.Spec.NodeName, UserSpace: job.User.Space, NBUID: uid, NBGID: gid,
		TargetSubPath: req.TargetSubPath, SelectedPaths: req.SelectedPaths, IncludeEnvTxt: req.IncludeEnvTxt}
	data, err := mgr.callSnapshotd(c.Request.Context(), pod.Spec.NodeName, http.MethodPost, "/internal/v1/overlay/export", nil, payload)
	if err != nil {
		auditOverlayExport(c, job, target, pod.Spec.NodeName, req.TargetSubPath, "", false)
		resputil.HandleError(c, err)
		return
	}
	var result map[string]any
	if err := json.Unmarshal(data, &result); err != nil || result["taskId"] == nil {
		auditOverlayExport(c, job, target, pod.Spec.NodeName, req.TargetSubPath, "", false)
		resputil.HandleError(c, bizerr.ServiceError.ServiceUnavailable.New("invalid snapshot service task response"))
		return
	}
	result["node"] = pod.Spec.NodeName
	taskID, _ := result["taskId"].(string)
	auditOverlayExport(c, job, target, pod.Spec.NodeName, req.TargetSubPath, taskID, true)
	resputil.Success(c, result)
}

func auditOverlayExport(c *gin.Context, job *model.Job, target overlayTarget, node, subPath, taskID string, success bool) {
	token := util.GetToken(c)
	if token.RolePlatform != model.RoleAdmin || token.UserID == job.UserID {
		return
	}
	status := constants.OpStatusFailed
	if success {
		status = constants.OpStatusSuccess
	}
	handler.RecordOperationLog(c, "AdminOverlayExport", job.JobName, status, "", map[string]any{
		"ownerUserID": job.UserID, "podUID": target.PodUID, "containerName": target.ContainerName,
		"node": node, "targetSubPath": subPath, "taskID": taskID,
	})
}

// OverlayExportStatus godoc
// @Summary Read an overlay export task status
// @Description node is returned by the export call; snapshotd verifies taskId against owner, job, and node.
// @Tags VolcanoJob
// @Security Bearer
// @Param name path string true "Job name"
// @Param taskId path string true "Opaque task ID"
// @Param node query string true "Node returned by export"
// @Success 200 {object} resputil.Response[any]
// @Failure 403 {object} resputil.Response[any] "Not owner or administrator"
// @Failure 410 {object} resputil.Response[any] "Task gone"
// @Failure 503 {object} resputil.Response[any] "Node unavailable"
// @Router /v1/vcjobs/{name}/overlay/export/{taskId} [get]
func (mgr *VolcanojobMgr) OverlayExportStatus(c *gin.Context) {
	if err := overlayEnabled(); err != nil {
		resputil.HandleError(c, err)
		return
	}
	job, err := overlayJob(c)
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	node, taskID := c.Query("node"), c.Param("taskId")
	if node == "" || taskID == "" || strings.ContainsAny(taskID, "/\\") {
		resputil.HandleError(c, bizerr.BadRequest.ParameterError.New("node and taskId are required"))
		return
	}
	q := url.Values{"userID": {strconv.FormatUint(uint64(job.UserID), 10)}, "jobName": {job.JobName}, "node": {node}}
	data, err := mgr.callSnapshotd(c.Request.Context(), node, http.MethodGet, "/internal/v1/overlay/tasks/"+url.PathEscape(taskID), q, nil)
	if err != nil {
		resputil.HandleError(c, err)
		return
	}
	resputil.Success(c, data)
}

func overlayEnabled() error {
	c := config.GetConfig().OverlayExport
	if !c.Enabled || c.Namespace == "" || overlayTokenFile() == "" || c.Port < 1 || c.Port > 65535 {
		return bizerr.ServiceError.ServiceUnavailable.New("overlay export is unavailable")
	}
	return nil
}

func overlayTokenFile() string {
	if file := config.GetConfig().OverlayExport.TokenFile; file != "" {
		return file
	}
	return os.Getenv("CRATER_SNAPSHOTD_TOKEN_FILE")
}

func overlayJob(c *gin.Context) (*model.Job, error) {
	job, err := getJob(c.Request.Context(), c.Param("name"), ptrToken(c))
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, bizerr.NotFound.DataBaseNotFound.New("job not found")
	}
	if err != nil {
		return nil, bizerr.Internal.DatabaseError.Wrap(err, "could not look up job")
	}
	return job, nil
}

func ptrToken(c *gin.Context) *util.JWTMessage { token := util.GetToken(c); return &token }

func (mgr *VolcanojobMgr) overlayContainer(c *gin.Context, podName, containerName string) (*model.Job, *v1.Pod, overlayTarget, error) {
	if err := overlayEnabled(); err != nil {
		return nil, nil, overlayTarget{}, err
	}
	job, err := overlayJob(c)
	if err != nil {
		return nil, nil, overlayTarget{}, err
	}
	stored := job.Attributes.Data()
	if stored == nil || stored.Namespace == "" {
		return nil, nil, overlayTarget{}, bizerr.Gone.ContainerGone.New("job Pod is no longer available")
	}
	pods := &v1.PodList{}
	if err := mgr.client.List(c.Request.Context(), pods, client.InNamespace(stored.Namespace), client.MatchingLabels{batch.JobNameKey: job.JobName}); err != nil {
		return nil, nil, overlayTarget{}, bizerr.Internal.K8sServiceError.Wrap(err, "could not locate job Pods")
	}
	pod, target, err := selectOverlayContainer(pods.Items, podName, containerName)
	return job, pod, target, err
}

func selectOverlayContainer(pods []v1.Pod, podName, containerName string) (*v1.Pod, overlayTarget, error) {
	var selected *v1.Pod
	var status *v1.ContainerStatus
	for i := range pods {
		pod := &pods[i]
		if podName != "" && pod.Name != podName {
			continue
		}
		for j := range pod.Status.ContainerStatuses {
			s := &pod.Status.ContainerStatuses[j]
			if containerName != "" && s.Name != containerName {
				continue
			}
			if selected != nil {
				return nil, overlayTarget{}, bizerr.BadRequest.ParameterError.New("specify podName and containerName")
			}
			selected = pod
			status = s
		}
	}
	if selected == nil {
		return nil, overlayTarget{}, bizerr.Gone.ContainerGone.New("terminated container is no longer available")
	}
	if status.State.Running != nil {
		return nil, overlayTarget{}, bizerr.Conflict.ResourceStatusError.New("container is still running")
	}
	if status.State.Terminated == nil || status.State.Terminated.ContainerID == "" || selected.UID == "" || selected.Spec.NodeName == "" {
		return nil, overlayTarget{}, bizerr.Gone.ContainerGone.New("terminated container is no longer available")
	}
	containerID := strings.TrimPrefix(status.State.Terminated.ContainerID, "containerd://")
	if containerID == status.State.Terminated.ContainerID || containerID == "" {
		return nil, overlayTarget{}, bizerr.Conflict.ResourceStatusError.New("container runtime is not supported for overlay export")
	}
	return selected, overlayTarget{PodUID: string(selected.UID), PodNamespace: selected.Namespace,
		ContainerName: status.Name, ContainerID: containerID}, nil
}

func ownerIDs(a model.UserAttribute) (int, int, error) {
	parse := func(raw *string) (int, error) {
		if raw == nil || *raw == "" {
			return 1001, nil
		}
		n, err := strconv.Atoi(*raw)
		if err != nil || n < 1 {
			return 0, bizerr.Internal.ServiceError.New("job owner has invalid filesystem identity")
		}
		return n, nil
	}
	uid, err := parse(a.UID)
	if err != nil {
		return 0, 0, err
	}
	gid, err := parse(a.GID)
	return uid, gid, err
}

func validTargetSubPath(p string) bool {
	if p == "" {
		return true
	}
	if !strings.HasPrefix(p, "/") || strings.Contains(p, "\\") {
		return false
	}
	for _, s := range strings.Split(p, "/") {
		if s == ".." || s == "." {
			return false
		}
	}
	return path.Clean(p) != "/"
}

func validSelectedPath(p string) bool {
	if p == "" || strings.HasPrefix(p, "/") || strings.Contains(p, "\\") {
		return false
	}
	for _, s := range strings.Split(p, "/") {
		if s == "" || s == "." || s == ".." {
			return false
		}
	}
	return true
}

func validUserSpace(p string) bool {
	if p == "" || strings.HasPrefix(p, "/") || strings.Contains(p, "\\") {
		return false
	}
	for _, segment := range strings.Split(p, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

func (mgr *VolcanojobMgr) snapshotdIP(ctx context.Context, node string) (string, error) {
	if node == "" {
		return "", bizerr.ServiceError.ServiceUnavailable.New("snapshot node unavailable")
	}
	pods := &v1.PodList{}
	if err := mgr.client.List(ctx, pods, client.InNamespace(config.GetConfig().OverlayExport.Namespace), client.MatchingLabels{overlayPodLabel: overlayPodValue}); err != nil {
		return "", bizerr.ServiceError.ServiceUnavailable.New("snapshot service unavailable")
	}
	var ip string
	for _, pod := range pods.Items {
		if pod.Spec.NodeName != node || pod.Status.Phase != v1.PodRunning || pod.DeletionTimestamp != nil || net.ParseIP(pod.Status.PodIP) == nil {
			continue
		}
		if ip != "" {
			return "", bizerr.ServiceError.ServiceUnavailable.New("ambiguous snapshot service on node")
		}
		ip = pod.Status.PodIP
	}
	if ip == "" {
		return "", bizerr.ServiceError.ServiceUnavailable.New("snapshot service unavailable on node")
	}
	return ip, nil
}

func (mgr *VolcanojobMgr) callSnapshotd(ctx context.Context, node, method, endpoint string, query url.Values, payload any) (json.RawMessage, error) {
	ip, err := mgr.snapshotdIP(ctx, node)
	if err != nil {
		return nil, err
	}
	cfg := config.GetConfig().OverlayExport
	info, err := os.Stat(overlayTokenFile())
	if err != nil || info.Mode().Perm() != 0400 {
		return nil, bizerr.ServiceError.ServiceUnavailable.New("snapshot service credentials unavailable")
	}
	token, err := os.ReadFile(overlayTokenFile())
	if err != nil || len(bytes.TrimSpace(token)) == 0 {
		return nil, bizerr.ServiceError.ServiceUnavailable.New("snapshot service credentials unavailable")
	}
	currentToken := strings.TrimSpace(strings.SplitN(string(token), "\n", 2)[0])
	if currentToken == "" || strings.ContainsAny(currentToken, "\r\n") {
		return nil, bizerr.ServiceError.ServiceUnavailable.New("snapshot service credentials unavailable")
	}
	var body io.Reader
	if payload != nil {
		raw, e := json.Marshal(payload)
		if e != nil {
			return nil, bizerr.Internal.ServiceError.Wrap(e, "invalid snapshot request")
		}
		body = bytes.NewReader(raw)
	}
	u := url.URL{Scheme: "http", Host: net.JoinHostPort(ip, strconv.Itoa(cfg.Port)), Path: endpoint, RawQuery: query.Encode()}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, bizerr.Internal.ServiceError.Wrap(err, "invalid snapshot request")
	}
	req.Header.Set("Authorization", "Bearer "+currentToken)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	httpClient := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, bizerr.ServiceError.ServiceUnavailable.New("snapshot service unavailable")
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, bizerr.ServiceError.ServiceUnavailable.New("snapshot service response unavailable")
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		return nil, overlayUpstreamError(resp.StatusCode)
	}
	if !json.Valid(data) {
		return nil, bizerr.ServiceError.ServiceUnavailable.New("invalid snapshot service response")
	}
	return data, nil
}

func overlayUpstreamError(status int) error {
	switch status {
	case http.StatusBadRequest:
		return bizerr.BadRequest.ParameterError.New("invalid export selection")
	case http.StatusForbidden:
		return bizerr.Forbidden.PermissionDenied.New("export task access denied")
	case http.StatusConflict:
		return bizerr.Conflict.ResourceStatusError.New("container is running or export already active")
	case http.StatusGone, http.StatusNotFound:
		return bizerr.Gone.ContainerGone.New("container or task has been reclaimed")
	case http.StatusRequestEntityTooLarge:
		return bizerr.PayloadTooLarge.PayloadTooLarge.New("export exceeds size limit")
	case http.StatusTooManyRequests:
		return bizerr.RateLimit.TooManyRequests.New("snapshot node is busy")
	case http.StatusInsufficientStorage:
		return bizerr.InsufficientStorage.SpaceExhausted.New("user space has insufficient capacity")
	default:
		return bizerr.ServiceError.ServiceUnavailable.New(fmt.Sprintf("snapshot service unavailable (%d)", status))
	}
}
