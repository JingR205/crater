package overlayexport

import (
	"os"
	"time"
)

type InspectRequest struct {
	PodUID        string `json:"podUID"`
	PodNamespace  string `json:"podNamespace"`
	ContainerName string `json:"containerName"`
	ContainerID   string `json:"containerID"`
}

type ExportRequest struct {
	InspectRequest
	UserID              uint     `json:"userID"`
	JobName             string   `json:"jobName"`
	Node                string   `json:"node"`
	UserSpace           string   `json:"userSpace"`
	NBUID               int      `json:"nbUID"`
	NBGID               int      `json:"nbGID"`
	TargetSubPath       string   `json:"targetSubPath"`
	SelectedPaths       []string `json:"selectedPaths"`
	IncludeEnvTxt       bool     `json:"includeEnvTxt"`
	QuotaRemainingBytes int64    `json:"quotaRemainingBytes,omitempty"`
}

type FileEntry struct {
	Path       string    `json:"path"`
	Size       int64     `json:"size"`
	Category   string    `json:"category"`
	ModifiedAt time.Time `json:"modifiedAt"`
	fileInfo   os.FileInfo
}

type InspectResponse struct {
	Available          bool        `json:"available"`
	Files              []FileEntry `json:"files"`
	SystemChangedCount int         `json:"systemChangedCount"`
	TotalBytes         int64       `json:"totalBytes"`
	Truncated          bool        `json:"truncated"`
	EnvironmentTxt     string      `json:"environmentTxt"`
	pipPackages        []string
}

type Task struct {
	TaskID      string `json:"taskId"`
	Status      string `json:"status"`
	CopiedBytes int64  `json:"copiedBytes"`
	TotalBytes  int64  `json:"totalBytes"`
	TargetPath  string `json:"targetPath"`
	Error       string `json:"error,omitempty"`
	ErrorCode   int    `json:"errorCode,omitempty"`
	UserID      uint   `json:"-"`
	JobName     string `json:"-"`
	Node        string `json:"-"`
	ContainerID string `json:"-"`
}
