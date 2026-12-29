package revresipa

import (
	"net/http"
	goruntime "runtime"
	"strings"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/simonsickle/s8k/internal/kinds"
)

var (
	goVersion = goruntime.Version()
	platform  = goruntime.GOOS + "/" + goruntime.GOARCH

	metricsGV = schema.GroupVersion{Group: "metrics.k8s.io", Version: "v1beta1"}
)

func groupList() *metav1.APIGroupList {
	l := &metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}}
	for _, gv := range append(kinds.GroupVersions(), metricsGV) {
		if gv.Group == "" {
			continue
		}
		v := metav1.GroupVersionForDiscovery{GroupVersion: gv.String(), Version: gv.Version}
		l.Groups = append(l.Groups, metav1.APIGroup{Name: gv.Group, Versions: []metav1.GroupVersionForDiscovery{v}, PreferredVersion: v})
	}
	return l
}

func resourceList(gv schema.GroupVersion) *metav1.APIResourceList {
	l := &metav1.APIResourceList{TypeMeta: metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}, GroupVersion: gv.String()}
	if gv == metricsGV {
		l.APIResources = []metav1.APIResource{
			{Name: "nodes", Kind: "NodeMetrics", Verbs: metav1.Verbs{"get", "list"}},
			{Name: "pods", Kind: "PodMetrics", Namespaced: true, Verbs: metav1.Verbs{"get", "list"}},
		}
		return l
	}
	for _, k := range kinds.All {
		if k.GV() != gv {
			continue
		}
		verbs := metav1.Verbs{"create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"}
		if k.Virtual {
			verbs = metav1.Verbs{"get", "list"}
		}
		l.APIResources = append(l.APIResources, metav1.APIResource{
			Name: k.Plural, SingularName: k.Singular, Kind: k.Kind, Namespaced: k.Namespaced,
			ShortNames: k.Short, Categories: k.Categories, Verbs: verbs,
		})
		if k.Status {
			l.APIResources = append(l.APIResources, metav1.APIResource{
				Name: k.Plural + "/status", Kind: k.Kind, Namespaced: k.Namespaced, Verbs: metav1.Verbs{"get", "patch", "update"},
			})
		}
		if k.Scale {
			l.APIResources = append(l.APIResources, metav1.APIResource{
				Name: k.Plural + "/scale", Group: "autoscaling", Version: "v1", Kind: "Scale", Namespaced: true, Verbs: metav1.Verbs{"get", "patch", "update"},
			})
		}
		if k.Kind == "Pod" {
			l.APIResources = append(l.APIResources,
				metav1.APIResource{Name: "pods/attach", Kind: "PodAttachOptions", Namespaced: true, Verbs: metav1.Verbs{"create", "get"}},
				metav1.APIResource{Name: "pods/exec", Kind: "PodExecOptions", Namespaced: true, Verbs: metav1.Verbs{"create", "get"}},
				metav1.APIResource{Name: "pods/portforward", Kind: "PodPortForwardOptions", Namespaced: true, Verbs: metav1.Verbs{"create", "get"}},
				metav1.APIResource{Name: "pods/log", Kind: "Pod", Namespaced: true, Verbs: metav1.Verbs{"get"}},
				metav1.APIResource{Name: "pods/eviction", Group: "policy", Version: "v1", Kind: "Eviction", Namespaced: true, Verbs: metav1.Verbs{"create"}},
			)
		}
	}
	if len(l.APIResources) == 0 {
		return nil
	}
	return l
}

// openapi serves the smallest OpenAPI v3 document that lets kubectl discover
// that validation happens on the server. The full Kubernetes document is about
// 90,000 lines long.
func (s *Server) openapi(w http.ResponseWriter, r *http.Request, seg []string) {
	if len(seg) == 0 || seg[0] != "v3" {
		notFound(w)
		return
	}
	if len(seg) == 1 {
		paths := map[string]any{}
		for _, gv := range kinds.GroupVersions() {
			p := "apis/" + gv.String()
			if gv.Group == "" {
				p = "api/" + gv.Version
			}
			paths[p] = map[string]string{"serverRelativeURL": "/openapi/v3/" + p}
		}
		writeJSON(w, http.StatusOK, map[string]any{"paths": paths})
		return
	}
	var gv schema.GroupVersion
	switch {
	case len(seg) == 3 && seg[1] == "api":
		gv = schema.GroupVersion{Version: seg[2]}
	case len(seg) == 4 && seg[1] == "apis":
		gv = schema.GroupVersion{Group: seg[2], Version: seg[3]}
	}
	paths := map[string]any{}
	for _, k := range kinds.All {
		if k.GV() != gv || k.Virtual {
			continue
		}
		p := "/" + strings.Join(seg[1:], "/")
		if k.Namespaced {
			p += "/namespaces/{namespace}"
		}
		gvk := map[string]string{"group": k.Group, "version": k.Version, "kind": k.Kind}
		params := []any{
			map[string]any{"name": "dryRun", "in": "query", "schema": map[string]any{"type": "string"}},
			map[string]any{"name": "fieldValidation", "in": "query", "schema": map[string]any{"type": "string"}},
		}
		ok := map[string]any{"200": map[string]any{"description": "OK"}}
		paths[p+"/"+k.Plural+"/{name}"] = map[string]any{
			"patch": map[string]any{"x-kubernetes-action": "patch", "x-kubernetes-group-version-kind": gvk, "parameters": params, "responses": ok},
		}
	}
	if len(paths) == 0 {
		notFound(w)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"openapi": "3.0.0",
		"info":    map[string]string{"title": "s8k", "version": "unversioned"},
		"paths":   paths,
	})
}

// selfReview answers `kubectl auth can-i` and `kubectl auth whoami`.
func (s *Server) selfReview(w http.ResponseWriter, r *http.Request, plural string) {
	if r.Method != http.MethodPost {
		notFound(w)
		return
	}
	switch plural {
	case "selfsubjectaccessreviews":
		out := &authorizationv1.SelfSubjectAccessReview{}
		if err := decodeInto(r, out); err != nil {
			writeError(w, err)
			return
		}
		out.TypeMeta = metav1.TypeMeta{Kind: "SelfSubjectAccessReview", APIVersion: "authorization.k8s.io/v1"}
		out.Status = authorizationv1.SubjectAccessReviewStatus{Allowed: true, Reason: "you have the kubeconfig"}
		writeJSON(w, http.StatusCreated, out)
	case "selfsubjectrulesreviews":
		out := &authorizationv1.SelfSubjectRulesReview{TypeMeta: metav1.TypeMeta{Kind: "SelfSubjectRulesReview", APIVersion: "authorization.k8s.io/v1"}}
		out.Status.ResourceRules = []authorizationv1.ResourceRule{{Verbs: []string{"*"}, APIGroups: []string{"*"}, Resources: []string{"*"}}}
		out.Status.NonResourceRules = []authorizationv1.NonResourceRule{{Verbs: []string{"*"}, NonResourceURLs: []string{"*"}}}
		writeJSON(w, http.StatusCreated, out)
	case "selfsubjectreviews":
		out := &authenticationv1.SelfSubjectReview{TypeMeta: metav1.TypeMeta{Kind: "SelfSubjectReview", APIVersion: "authentication.k8s.io/v1"}}
		out.Status.UserInfo = authenticationv1.UserInfo{Username: "you", Groups: []string{"system:masters", "everyone"}}
		writeJSON(w, http.StatusCreated, out)
	default:
		notFound(w)
	}
}

// virtual serves kinds that are computed on the spot.
func (q *request) virtual() {
	if q.r.Method != http.MethodGet {
		notFound(q.w)
		return
	}
	mk := func(name, msg string) corev1.ComponentStatus {
		return corev1.ComponentStatus{
			TypeMeta:   metav1.TypeMeta{Kind: "ComponentStatus", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Conditions: []corev1.ComponentCondition{{Type: corev1.ComponentHealthy, Status: corev1.ConditionTrue, Message: msg}},
		}
	}
	items := []corev1.ComponentStatus{
		mk("controller-manager", "ok (a for loop)"),
		mk("etcd-0", "ok (1/1 votes, unanimous)"),
		mk("scheduler", "ok (returns a constant)"),
	}
	if q.name != "" {
		for _, it := range items {
			if it.Name == q.name {
				q.respond(http.StatusOK, &it)
				return
			}
		}
		notFound(q.w)
		return
	}
	var objs []object
	for i := range items {
		objs = append(objs, &items[i])
	}
	q.respondList(objs, q.s.Store.ResourceVersion())
}
