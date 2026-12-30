package crclient

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	v1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/raids-lab/crater/pkg/portpath"
)

const PortTarget = "crater.raids.io/port-target"

func PathPortsEnabled(labels map[string]string) bool {
	kind := labels[LabelKeyTaskType]
	return os.Getenv("CRATER_DEV_PORT_PATH") == "true" && (kind == "webide" || kind == "jupyter")
}

func (s *serviceManagerImpl) createPortPath(ctx context.Context, owners []metav1.OwnerReference, selector map[string]string, port *v1.ServicePort, host string) (string, error) {
	job := selector[LabelKeyBaseURL]
	if port == nil || port.Port < 1 || port.Port > 65535 || port.Port == 8888 || (selector[LabelKeyTaskType] == "webide" && port.Port == 18888) || job == "" || selector[LabelKeyTaskUser] == "" || len(owners) != 1 || owners[0].UID == "" {
		return "", fmt.Errorf("invalid job or reserved port")
	}
	ns := s.config.Namespaces.Job
	labels := s.GenerateLabels(selector)
	existing := &v1.ServiceList{}
	if err := s.client.List(ctx, existing, client.InNamespace(ns), client.MatchingLabels(labels)); err != nil {
		return "", err
	}
	for _, svc := range existing.Items {
		if svc.Spec.Type != v1.ServiceTypeClusterIP {
			continue
		}
		for _, p := range svc.Spec.Ports {
			if p.TargetPort.IntVal == port.Port || p.Name == port.Name {
				return "", fmt.Errorf("forwarding name or port already in use")
			}
		}
	}
	route := portpath.Route{ID: strings.ReplaceAll(uuid.NewString(), "-", ""), Port: port.Port}
	name := route.Service()
	svc := &v1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels, OwnerReferences: owners, Annotations: map[string]string{PortTarget: name}},
		Spec: v1.ServiceSpec{Type: v1.ServiceTypeClusterIP, Selector: selector, Ports: []v1.ServicePort{{Name: port.Name, Protocol: v1.ProtocolTCP, Port: 80, TargetPort: intstr.FromInt32(port.Port)}}}}
	if err := s.client.Create(ctx, svc); err != nil {
		return "", err
	}
	// Keep the per-port network grant tied to the lifetime of its target Service.
	grant := &netv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(svc, v1.SchemeGroupVersion.WithKind("Service"))}},
		Spec: netv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: selector}, PolicyTypes: []netv1.PolicyType{netv1.PolicyTypeIngress},
			Ingress: []netv1.NetworkPolicyIngressRule{{From: []netv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": portpath.ProxyService}}}}, Ports: []netv1.NetworkPolicyPort{{Protocol: ptr.To(v1.ProtocolTCP), Port: ptr.To(intstr.FromInt32(port.Port))}}}}}}
	path := route.Prefix() + "/"
	ann := ingressAnnotations(port.Name, nil)
	ann[PortTarget] = name
	ing := &netv1.Ingress{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("fwd-%s-%d", job, port.Port), Namespace: ns, Labels: labels, OwnerReferences: owners, Annotations: ann},
		Spec: netv1.IngressSpec{IngressClassName: ptr.To("nginx"), TLS: []netv1.IngressTLS{{Hosts: []string{host}, SecretName: s.config.Secrets.TLSSecretName}},
			Rules: []netv1.IngressRule{{Host: host, IngressRuleValue: netv1.IngressRuleValue{HTTP: &netv1.HTTPIngressRuleValue{Paths: []netv1.HTTPIngressPath{{
				Path: path, PathType: ptr.To(netv1.PathTypePrefix), Backend: netv1.IngressBackend{Service: &netv1.IngressServiceBackend{Name: portpath.ProxyService, Port: netv1.ServiceBackendPort{Number: portpath.ProxyPort}}}}}}}}}}}
	err := s.client.Create(ctx, grant)
	if err == nil {
		err = s.client.Create(ctx, ing)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if e := client.IgnoreNotFound(s.client.Delete(cleanup, svc, client.Preconditions{UID: &svc.UID})); e != nil {
			return "", fmt.Errorf("create port: %w, cleanup: %v", err, e)
		}
		return "", err
	}
	return "https://" + host + path, nil
}
