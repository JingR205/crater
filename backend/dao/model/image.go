package model

import (
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

type BuildStatus string

const (
	BuildJobInitial  BuildStatus = "Initial"
	BuildJobPending  BuildStatus = "Pending"
	BuildJobRunning  BuildStatus = "Running"
	BuildJobFinished BuildStatus = "Finished"
	BuildJobFailed   BuildStatus = "Failed"
	BuildJobCanceled BuildStatus = "Canceled"
)

type BuildSource string

const (
	Dockerfile   BuildSource = "Dockerfile"
	PipApt       BuildSource = "PipApt"
	Snapshot     BuildSource = "Snapshot"
	EnvdAdvanced BuildSource = "EnvdAdvanced"
	EnvdRaw      BuildSource = "EnvdRaw"
)

type SnapshotTrigger string

const (
	SnapshotTriggerManual      SnapshotTrigger = "Manual"
	SnapshotTriggerTaskExit    SnapshotTrigger = "TaskExit"
	SnapshotTriggerStopAndSave SnapshotTrigger = "StopAndSave"
)

type SnapshotStage string

const (
	SnapshotStageCapturing  SnapshotStage = "Capturing"
	SnapshotStageCaptured   SnapshotStage = "Captured"
	SnapshotStagePushing    SnapshotStage = "Pushing"
	SnapshotStageFinalizing SnapshotStage = "Finalizing"
	SnapshotStageSkipped    SnapshotStage = "Skipped"
	SnapshotStageCompleted  SnapshotStage = "Completed"
)

const (
	snapshotStageCapturingRank = iota + 1
	snapshotStageCapturedRank
	snapshotStagePushingRank
	snapshotStageFinalizingRank
	snapshotStageCompletedRank
)

func (s BuildStatus) IsTerminal() bool {
	return s == BuildJobFinished || s == BuildJobFailed || s == BuildJobCanceled
}

func CanTransitionSnapshotBuildStatus(current, next BuildStatus) bool {
	if current == next {
		return current == BuildJobInitial || current == BuildJobPending || current == BuildJobRunning ||
			current.IsTerminal()
	}
	if current.IsTerminal() {
		return false
	}
	if next.IsTerminal() {
		return current == BuildJobInitial || current == BuildJobPending || current == BuildJobRunning
	}
	switch current {
	case BuildJobInitial:
		return next == BuildJobPending || next == BuildJobRunning
	case BuildJobPending:
		return next == BuildJobRunning
	default:
		return false
	}
}

func (s SnapshotStage) CanTransitionTo(next SnapshotStage) bool {
	if s == next {
		_, ok := snapshotStageRank(s)
		return ok || s == SnapshotStageSkipped
	}
	if s == SnapshotStageCompleted || s == SnapshotStageSkipped {
		return false
	}
	if next == SnapshotStageSkipped {
		_, currentKnown := snapshotStageRank(s)
		return s == "" || currentKnown
	}
	nextOrder, nextKnown := snapshotStageRank(next)
	if !nextKnown {
		return false
	}
	if s == "" {
		return true
	}
	currentOrder, currentKnown := snapshotStageRank(s)
	return currentKnown && nextOrder > currentOrder
}

func snapshotStageRank(stage SnapshotStage) (int, bool) {
	switch stage {
	case SnapshotStageCapturing:
		return snapshotStageCapturingRank, true
	case SnapshotStageCaptured:
		return snapshotStageCapturedRank, true
	case SnapshotStagePushing:
		return snapshotStagePushingRank, true
	case SnapshotStageFinalizing:
		return snapshotStageFinalizingRank, true
	case SnapshotStageCompleted:
		return snapshotStageCompletedRank, true
	default:
		return 0, false
	}
}

type ImageShareType string

const (
	Private      ImageShareType = "Private"
	Public       ImageShareType = "Public"
	UserShare    ImageShareType = "UserShare"
	AccountShare ImageShareType = "AccountShare"
)

type Kaniko struct {
	gorm.Model
	UserID        uint
	User          User
	ImagePackName string                       `gorm:"uniqueIndex;type:varchar(128);not null;comment:ImagePack CRD 名称"`
	ImageLink     string                       `gorm:"type:varchar(512);not null;comment:镜像链接"`
	NameSpace     string                       `gorm:"type:varchar(128);not null;comment:命名空间"`
	Status        BuildStatus                  `gorm:"not null;comment:构建状态"`
	Description   *string                      `gorm:"type:varchar(512);comment:描述"`
	Size          int64                        `gorm:"type:bigint;default:0;comment:镜像大小"`
	Dockerfile    *string                      `gorm:"type:text;comment:Dockerfile内容"`
	BuildSource   BuildSource                  `gorm:"type:varchar(32);not null;default:buildkit;comment:构建来源"`
	Tags          datatypes.JSONType[[]string] `gorm:"null;comment:镜像标签"`
	Template      string                       `gorm:"type:text;comment:镜像的模板配置"`
	Archs         datatypes.JSONType[[]string] `gorm:"null;comment:镜像架构"`
}

type Image struct {
	gorm.Model
	UserID        uint
	User          User
	ImageLink     string                       `gorm:"type:varchar(128);not null;comment:镜像链接"`
	ImagePackName *string                      `gorm:"uniqueIndex;type:varchar(128);null;comment:ImagePack CRD 名称"`
	Description   *string                      `gorm:"type:varchar(512);comment:描述"`
	IsPublic      bool                         `gorm:"type:boolean;default:false;comment:是否公共"`
	TaskType      JobType                      `gorm:"not null;comment:镜像任务类型"`
	ImageSource   ImageSourceType              `gorm:"not null;comment:镜像来源类型"`
	Size          int64                        `gorm:"type:bigint;default:0;comment:镜像大小"`
	Tags          datatypes.JSONType[[]string] `gorm:"null;comment:镜像标签"`
	Archs         datatypes.JSONType[[]string] `gorm:"null;comment:镜像架构"`
}

type ImageUser struct {
	gorm.Model
	ImageID uint
	Image   Image
	UserID  uint
	User    User
}

type ImageAccount struct {
	gorm.Model
	ImageID   uint
	Image     Image
	AccountID uint
	Account   Account
}

type CudaBaseImage struct {
	gorm.Model
	Label      string `gorm:"type:varchar(128);not null;comment:image label showed in UI"`
	ImageLabel string `gorm:"uniqueIndex;type:varchar(128);null;comment:image label for imagelink generate"`
	Value      string `gorm:"type:varchar(512);comment:Full Cuda Image Link"`
}
