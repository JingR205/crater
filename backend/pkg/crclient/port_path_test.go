package crclient

import (
	"context"
	"github.com/raids-lab/crater/pkg/config"
	"github.com/raids-lab/crater/pkg/portpath"
	v1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"strings"
	"testing"
)

func TestPortPath(t *testing.T) {
	t.Setenv("CRATER_DEV_PORT_PATH", "true")
	for _, kind := range []string{"webide", "jupyter"} {
		c := fake.NewClientBuilder().Build()
		cfg := &config.Config{}
		cfg.Namespaces.Job = "jobs"
		m := serviceManagerImpl{client: c, config: cfg}
		labels := map[string]string{LabelKeyBaseURL: "alice-123", LabelKeyTaskType: kind, LabelKeyTaskUser: "alice"}
		ctx := context.Background()
		create := func(p int32) (string, error) {
			return m.CreateIngress(ctx, []metav1.OwnerReference{{Kind: "Pod", UID: "abc"}}, labels, &v1.ServicePort{Name: "web", Port: p, TargetPort: intstr.FromInt32(p)}, "lab.test", "alice")
		}
		if _, err := create(8888); err == nil {
			t.Fatal("reserved port")
		}
		url, err := create(1111)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = create(1111); err == nil {
			t.Fatal("duplicate port")
		}
		route, ok := portpath.Parse(strings.TrimPrefix(url, "https://lab.test"))
		if !ok || route.Port != 1111 {
			t.Fatal(url)
		}
		var ings netv1.IngressList
		var grants netv1.NetworkPolicyList
		var services v1.ServiceList
		if c.List(ctx, &ings) != nil || c.List(ctx, &services) != nil || c.List(ctx, &grants) != nil || len(ings.Items) != 1 || len(grants.Items) != 1 || len(services.Items) != 1 {
			t.Fatal("registration incomplete")
		}
		ing := ings.Items[0]
		path := ing.Spec.Rules[0].HTTP.Paths[0]
		if *path.PathType != netv1.PathTypePrefix || path.Backend.Service.Name != portpath.ProxyService || ing.Annotations[PortTarget] != route.Service() || ing.Annotations["nginx.ingress.kubernetes.io/rewrite-target"] != "" {
			t.Fatal("wrong route")
		}
		if services.Items[0].Name != route.Service() || services.Items[0].Spec.Ports[0].TargetPort.IntVal != 1111 || grants.Items[0].Spec.Ingress[0].Ports[0].Port.IntVal != 1111 {
			t.Fatal("wrong target")
		}
	}
}
