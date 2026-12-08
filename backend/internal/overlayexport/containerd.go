package overlayexport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	containers "github.com/containerd/containerd/api/services/containers/v1"
	images "github.com/containerd/containerd/api/services/images/v1"
	snapshots "github.com/containerd/containerd/api/services/snapshots/v1"
	tasks "github.com/containerd/containerd/api/services/tasks/v1"
	tasktypes "github.com/containerd/containerd/api/types/task"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type layerInfo struct{ upperdir, image, digest string }

type layerResolver struct{ socket, snapshotterRoot, jobNamespacePrefix string }

func (r layerResolver) resolve(parent context.Context, req InspectRequest) (layerInfo, error) {
	var out layerInfo
	if req.PodUID == "" || req.PodNamespace == "" || req.ContainerName == "" || req.ContainerID == "" || req.PodNamespace != r.jobNamespacePrefix {
		return out, failure{400, "invalid container identity"}
	}
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("containerd-namespace", "k8s.io"))
	conn, err := grpc.NewClient("unix://"+r.socket, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", r.socket)
	}))
	if err != nil {
		return out, failure{503, "container runtime unavailable"}
	}
	defer conn.Close()
	c, err := containers.NewContainersClient(conn).Get(ctx, &containers.GetContainerRequest{ID: req.ContainerID})
	if status.Code(err) == codes.NotFound {
		return out, failure{410, "gc_reclaimed"}
	}
	if err != nil {
		return out, failure{503, "container runtime unavailable"}
	}
	container := c.GetContainer()
	if container == nil || container.GetLabels()["io.kubernetes.pod.uid"] != req.PodUID || container.GetLabels()["io.kubernetes.pod.namespace"] != req.PodNamespace || container.GetLabels()["io.kubernetes.container.name"] != req.ContainerName {
		return out, failure{403, "container identity mismatch"}
	}
	if container.GetSnapshotter() != "overlayfs" || container.GetSnapshotKey() == "" {
		return out, failure{409, "unsupported snapshotter"}
	}
	t, err := tasks.NewTasksClient(conn).Get(ctx, &tasks.GetRequest{ContainerID: req.ContainerID})
	if err != nil && status.Code(err) != codes.NotFound {
		return out, failure{503, "container runtime unavailable"}
	}
	if err == nil && t.GetProcess().GetStatus() != tasktypes.Status_STOPPED {
		return out, failure{409, "container is still running"}
	}
	img, err := images.NewImagesClient(conn).Get(ctx, &images.GetImageRequest{Name: container.GetImage()})
	if err != nil {
		return out, failure{410, "base image unavailable"}
	}
	mounts, err := snapshots.NewSnapshotsClient(conn).Mounts(ctx, &snapshots.MountsRequest{Snapshotter: "overlayfs", Key: container.GetSnapshotKey()})
	if status.Code(err) == codes.NotFound {
		return out, failure{410, "gc_reclaimed"}
	}
	if err != nil {
		return out, failure{503, "snapshot lookup unavailable"}
	}
	if len(mounts.GetMounts()) != 1 || mounts.GetMounts()[0].GetType() != "overlay" {
		return out, failure{409, "unsupported overlay mount"}
	}
	upperCount := 0
	for _, option := range mounts.GetMounts()[0].GetOptions() {
		if option == "metacopy" || option == "redirect_dir" || strings.HasPrefix(option, "metacopy=") && !strings.HasSuffix(option, "=off") || strings.HasPrefix(option, "redirect_dir=") && !strings.HasSuffix(option, "=off") {
			return out, failure{409, "unsupported overlay feature"}
		}
		if strings.HasPrefix(option, "upperdir=") {
			upperCount++
			out.upperdir = strings.TrimPrefix(option, "upperdir=")
		}
	}
	if upperCount != 1 {
		return out, failure{409, "invalid overlay upperdir"}
	}
	if err := validateUpperdir(r.snapshotterRoot, out.upperdir); err != nil {
		return out, failure{409, "unsafe overlay upperdir"}
	}
	upperInfo, err := os.Lstat(out.upperdir)
	if errors.Is(err, os.ErrNotExist) {
		return out, failure{410, "gc_reclaimed"}
	} else if err != nil {
		return out, failure{503, "overlay layer unavailable"}
	}
	if !upperInfo.IsDir() || upperInfo.Mode()&os.ModeSymlink != 0 {
		return out, failure{409, "unsafe overlay upperdir"}
	}
	out.image = container.GetImage()
	if img.GetImage().GetTarget() != nil {
		out.digest = img.GetImage().GetTarget().GetDigest()
	}
	if !strings.HasPrefix(out.digest, "sha256:") {
		return out, failure{409, "base image digest unavailable"}
	}
	return out, nil
}

func validateUpperdir(root, upper string) error {
	root = filepath.Clean(root)
	upper = filepath.Clean(upper)
	if !filepath.IsAbs(root) || !filepath.IsAbs(upper) {
		return fmt.Errorf("paths must be absolute")
	}
	rel, err := filepath.Rel(root, upper)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.Base(upper) != "fs" {
		return fmt.Errorf("upperdir outside snapshotter root")
	}
	parts := strings.Split(filepath.ToSlash(rel), "/")
	if len(parts) != 3 || parts[0] != "snapshots" || parts[1] == "" || parts[2] != "fs" {
		return fmt.Errorf("unexpected upperdir layout")
	}
	return nil
}

func overlayFeaturesAllowed() error {
	for _, name := range []string{"metacopy", "redirect_dir"} {
		data, err := os.ReadFile(filepath.Join("/sys/module/overlay/parameters", name))
		if err != nil {
			return err
		}
		value := strings.TrimSpace(string(data))
		if value != "N" && value != "0" && value != "off" {
			return fmt.Errorf("overlay %s enabled", name)
		}
	}
	return nil
}
