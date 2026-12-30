package crclient

import (
	"context"
	"testing"

	v1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/raids-lab/crater/pkg/config"
)

func TestWebIDETrialPath(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := networkingv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	cfg := &config.Config{}
	cfg.Namespaces.Job = "jobs"
	manager := &serviceManagerImpl{client: fakeClient, config: cfg}
	ctx := context.Background()
	port := &v1.ServicePort{Name: "webide", Port: 8888, TargetPort: intstr.FromInt(8888)}
	for _, job := range []string{"trial-a", "trial-b"} {
		selector := map[string]string{LabelKeyBaseURL: job}
		url, err := manager.CreateIngressWithPrefix(ctx, nil, selector, port, "crater.test", job, IngressOptions{WebIDEPath: true})
		if err != nil {
			t.Fatal(err)
		}
		publicPath := "/ingress/" + job + "/"
		if url != "https://crater.test"+publicPath {
			t.Fatalf("unexpected URL %q", url)
		}
		ingress := &networkingv1.Ingress{}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: "jobs", Name: "ing-" + job + "-webide"}, ingress); err != nil {
			t.Fatal(err)
		}
		rule := ingress.Spec.Rules[0]
		path := rule.HTTP.Paths[0]
		if rule.Host != "crater.test" || path.Path != publicPath || *path.PathType != networkingv1.PathTypePrefix ||
			ingress.Annotations[AnnotationKeyPublicPath] != publicPath || ingress.Annotations["nginx.ingress.kubernetes.io/rewrite-target"] != "" ||
			ingress.Annotations["nginx.ingress.kubernetes.io/use-regex"] != "" {
			t.Fatalf("unexpected route for %s", job)
		}
		service := &v1.Service{}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: "jobs", Name: path.Backend.Service.Name}, service); err != nil {
			t.Fatal(err)
		}
		if service.Spec.Selector[LabelKeyBaseURL] != job || path.Backend.Service.Port.Number != 8888 || service.Spec.Ports[0].TargetPort.IntValue() != 8888 {
			t.Fatalf("incorrect service for %s", job)
		}
	}
}
