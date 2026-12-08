package vcjob

import (
	"encoding/json"
	"net/http"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/raids-lab/crater/internal/bizerr"
)

func TestSelectOverlayContainer(t *testing.T) {
	pods := []v1.Pod{{
		ObjectMeta: metav1.ObjectMeta{Name: "job-worker-0", Namespace: "jobs", UID: "uid-1"},
		Spec:       v1.PodSpec{NodeName: "node-1"},
		Status: v1.PodStatus{ContainerStatuses: []v1.ContainerStatus{
			{Name: "worker", State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ContainerID: "containerd://dead"}}},
			{Name: "sidecar", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}},
		}},
	}}
	pod, target, err := selectOverlayContainer(pods, "job-worker-0", "worker")
	if err != nil || pod == nil || target.PodUID != "uid-1" || target.PodNamespace != "jobs" || target.ContainerName != "worker" || target.ContainerID != "dead" {
		t.Fatalf("terminated target = (%v, %+v, %v)", pod, target, err)
	}
	_, _, err = selectOverlayContainer(pods, "job-worker-0", "sidecar")
	if !hasOverlayCode(err, bizerr.Conflict.ResourceStatusError) {
		t.Fatalf("running target error = %v", err)
	}
	_, _, err = selectOverlayContainer(pods, "job-worker-0", "")
	if !hasOverlayCode(err, bizerr.BadRequest.ParameterError) {
		t.Fatalf("multi-container target error = %v", err)
	}
	_, _, err = selectOverlayContainer(pods, "missing", "worker")
	if !hasOverlayCode(err, bizerr.Gone.ContainerGone) {
		t.Fatalf("missing target error = %v", err)
	}
	pods = append(pods, pods[0])
	pods[1].Name = "job-worker-1"
	_, _, err = selectOverlayContainer(pods, "", "worker")
	if !hasOverlayCode(err, bizerr.BadRequest.ParameterError) {
		t.Fatalf("ambiguous target error = %v", err)
	}
}

func hasOverlayCode(err error, code bizerr.BizCode) bool {
	actual, ok := bizerr.FromError(err)
	return ok && actual.Code == code
}

func TestOverlayPathsAndErrors(t *testing.T) {
	raw, err := json.Marshal(overlayExportPayload{overlayTarget: overlayTarget{PodUID: "pod-uid", PodNamespace: "jobs", ContainerName: "worker", ContainerID: "dead"}, UserID: 7})
	if err != nil || !json.Valid(raw) {
		t.Fatalf("marshal payload: %v", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil || fields["podUID"] != "pod-uid" || fields["containerID"] != "dead" {
		t.Fatalf("missing container identity in payload: %s (%v)", raw, err)
	}
	if !validUserSpace("alice-space") || validUserSpace("/alice-space") || validUserSpace("alice/../bob") {
		t.Fatal("user space validation accepted an unsafe path")
	}
	for _, p := range []string{"/recovery/x", "/recovery/x/"} {
		if !validTargetSubPath(p) {
			t.Errorf("rejected target %q", p)
		}
	}
	for _, p := range []string{"/", "relative", "/recovery/../x", "/recovery/./x", "/recovery\\x"} {
		if validTargetSubPath(p) {
			t.Errorf("accepted target %q", p)
		}
	}
	for _, p := range []string{"/etc/passwd", "a/../b", "a//b", "a\\b"} {
		if validSelectedPath(p) {
			t.Errorf("accepted selected path %q", p)
		}
	}
	for _, status := range []int{http.StatusConflict, http.StatusGone, http.StatusRequestEntityTooLarge, http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusInsufficientStorage} {
		if _, ok := bizerr.FromError(overlayUpstreamError(status)); !ok {
			t.Errorf("status %d not a business error", status)
		}
	}
}
