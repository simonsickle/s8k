package yxorp

import (
	"testing"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRoute(t *testing.T) {
	be := func(n string) *networkingv1.IngressBackend {
		return &networkingv1.IngressBackend{Service: &networkingv1.IngressServiceBackend{Name: n}}
	}
	exact, prefix := networkingv1.PathTypeExact, networkingv1.PathTypePrefix
	path := func(p string, t networkingv1.PathType, to string) networkingv1.HTTPIngressPath {
		return networkingv1.HTTPIngressPath{Path: p, PathType: &t, Backend: *be(to)}
	}
	rule := func(host string, ps ...networkingv1.HTTPIngressPath) networkingv1.IngressRule {
		return networkingv1.IngressRule{Host: host, IngressRuleValue: networkingv1.IngressRuleValue{HTTP: &networkingv1.HTTPIngressRuleValue{Paths: ps}}}
	}
	ings := []*networkingv1.Ingress{
		{ObjectMeta: metav1.ObjectMeta{Name: "a"}, Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{
			rule("shop.example.com", path("/", prefix, "web"), path("/api", prefix, "api"), path("/api/v2", exact, "v2")),
			rule("*.example.com", path("/", prefix, "wild")),
		}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "b"}, Spec: networkingv1.IngressSpec{DefaultBackend: be("fallback")}},
	}
	for _, c := range []struct{ host, path, want string }{
		{"shop.example.com", "/", "web"},
		{"SHOP.example.com:80", "/x", "web"},
		{"shop.example.com", "/api", "api"},
		{"shop.example.com", "/api/", "api"},
		{"shop.example.com", "/apiary", "web"}, // prefixes match whole path elements
		{"shop.example.com", "/api/v2", "v2"},
		{"shop.example.com", "/api/v2/x", "api"},
		{"other.example.com", "/api", "wild"},
		{"a.b.example.com", "/", "fallback"}, // wildcards cover one label
		{"example.com", "/", "fallback"},
	} {
		_, got, _ := route(ings, c.host, c.path)
		if got == nil || got.Service.Name != c.want {
			t.Errorf("%s%s went to %v, want %s", c.host, c.path, got, c.want)
		}
	}
	if _, got, _ := route(ings[:1], "nope.org", "/"); got != nil {
		t.Errorf("unknown host went to %v", got)
	}
}
