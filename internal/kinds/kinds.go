// Package kinds is the list of every Kubernetes resource s8k has heard of.
//
// In Kubernetes this is a distributed, versioned, dynamically discoverable
// registry with conversion webhooks. Here it is a slice.
package kinds

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Kind describes one API resource.
type Kind struct {
	Group      string
	Version    string
	Plural     string
	Singular   string
	Kind       string
	Short      []string
	Categories []string
	Namespaced bool
	Status     bool // has a /status subresource
	Scale      bool // has a /scale subresource
	Virtual    bool // computed on read, never stored

	// Inert is non-empty for kinds that are stored faithfully and then
	// ignored. It is sent to the client as a warning so nobody is misled.
	Inert string
}

// All is every kind s8k serves.
var All = []*Kind{
	{Version: "v1", Plural: "pods", Singular: "pod", Kind: "Pod", Short: []string{"po"}, Categories: []string{"all"}, Namespaced: true, Status: true},
	{Version: "v1", Plural: "services", Singular: "service", Kind: "Service", Short: []string{"svc"}, Categories: []string{"all"}, Namespaced: true, Status: true},
	{Version: "v1", Plural: "endpoints", Singular: "endpoints", Kind: "Endpoints", Short: []string{"ep"}, Namespaced: true},
	{Version: "v1", Plural: "configmaps", Singular: "configmap", Kind: "ConfigMap", Short: []string{"cm"}, Namespaced: true},
	{Version: "v1", Plural: "secrets", Singular: "secret", Kind: "Secret", Namespaced: true},
	{Version: "v1", Plural: "namespaces", Singular: "namespace", Kind: "Namespace", Short: []string{"ns"}, Status: true},
	{Version: "v1", Plural: "nodes", Singular: "node", Kind: "Node", Short: []string{"no"}, Status: true},
	{Version: "v1", Plural: "events", Singular: "event", Kind: "Event", Short: []string{"ev"}, Namespaced: true},
	{Version: "v1", Plural: "persistentvolumeclaims", Singular: "persistentvolumeclaim", Kind: "PersistentVolumeClaim", Short: []string{"pvc"}, Namespaced: true, Status: true},
	{Version: "v1", Plural: "persistentvolumes", Singular: "persistentvolume", Kind: "PersistentVolume", Short: []string{"pv"}, Status: true},
	{Version: "v1", Plural: "serviceaccounts", Singular: "serviceaccount", Kind: "ServiceAccount", Short: []string{"sa"}, Namespaced: true},
	{Version: "v1", Plural: "limitranges", Singular: "limitrange", Kind: "LimitRange", Short: []string{"limits"}, Namespaced: true,
		Inert: "LimitRange is stored but not enforced; the range is one VM"},
	{Version: "v1", Plural: "resourcequotas", Singular: "resourcequota", Kind: "ResourceQuota", Short: []string{"quota"}, Namespaced: true, Status: true,
		Inert: "ResourceQuota is stored but not enforced; everyone's quota is whatever is left"},
	{Version: "v1", Plural: "componentstatuses", Singular: "componentstatus", Kind: "ComponentStatus", Short: []string{"cs"}, Virtual: true},

	{Group: "apps", Version: "v1", Plural: "deployments", Singular: "deployment", Kind: "Deployment", Short: []string{"deploy"}, Categories: []string{"all"}, Namespaced: true, Status: true, Scale: true},
	{Group: "apps", Version: "v1", Plural: "replicasets", Singular: "replicaset", Kind: "ReplicaSet", Short: []string{"rs"}, Categories: []string{"all"}, Namespaced: true, Status: true, Scale: true},
	{Group: "apps", Version: "v1", Plural: "statefulsets", Singular: "statefulset", Kind: "StatefulSet", Short: []string{"sts"}, Categories: []string{"all"}, Namespaced: true, Status: true, Scale: true},
	{Group: "apps", Version: "v1", Plural: "daemonsets", Singular: "daemonset", Kind: "DaemonSet", Short: []string{"ds"}, Categories: []string{"all"}, Namespaced: true, Status: true},

	{Group: "batch", Version: "v1", Plural: "jobs", Singular: "job", Kind: "Job", Categories: []string{"all"}, Namespaced: true, Status: true},
	{Group: "batch", Version: "v1", Plural: "cronjobs", Singular: "cronjob", Kind: "CronJob", Short: []string{"cj"}, Categories: []string{"all"}, Namespaced: true, Status: true},

	{Group: "networking.k8s.io", Version: "v1", Plural: "ingresses", Singular: "ingress", Kind: "Ingress", Short: []string{"ing"}, Namespaced: true, Status: true},
	{Group: "networking.k8s.io", Version: "v1", Plural: "ingressclasses", Singular: "ingressclass", Kind: "IngressClass"},
	{Group: "networking.k8s.io", Version: "v1", Plural: "networkpolicies", Singular: "networkpolicy", Kind: "NetworkPolicy", Short: []string{"netpol"}, Namespaced: true,
		Inert: "NetworkPolicy is stored but NOT ENFORCED: every pod on this VM can talk to every other pod"},

	{Group: "autoscaling", Version: "v2", Plural: "horizontalpodautoscalers", Singular: "horizontalpodautoscaler", Kind: "HorizontalPodAutoscaler", Short: []string{"hpa"}, Categories: []string{"all"}, Namespaced: true, Status: true},

	{Group: "policy", Version: "v1", Plural: "poddisruptionbudgets", Singular: "poddisruptionbudget", Kind: "PodDisruptionBudget", Short: []string{"pdb"}, Namespaced: true, Status: true,
		Inert: "PodDisruptionBudget is stored but not enforced; the budget has already been spent"},

	{Group: "discovery.k8s.io", Version: "v1", Plural: "endpointslices", Singular: "endpointslice", Kind: "EndpointSlice", Namespaced: true},

	{Group: "coordination.k8s.io", Version: "v1", Plural: "leases", Singular: "lease", Kind: "Lease", Namespaced: true},

	{Group: "storage.k8s.io", Version: "v1", Plural: "storageclasses", Singular: "storageclass", Kind: "StorageClass", Short: []string{"sc"}},

	{Group: "scheduling.k8s.io", Version: "v1", Plural: "priorityclasses", Singular: "priorityclass", Kind: "PriorityClass", Short: []string{"pc"},
		Inert: "PriorityClass is stored but not enforced; nobody is evicted because there is nowhere to be evicted to"},

	{Group: "rbac.authorization.k8s.io", Version: "v1", Plural: "roles", Singular: "role", Kind: "Role", Namespaced: true, Inert: rbacInert},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Plural: "rolebindings", Singular: "rolebinding", Kind: "RoleBinding", Namespaced: true, Inert: rbacInert},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Plural: "clusterroles", Singular: "clusterrole", Kind: "ClusterRole", Inert: rbacInert},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Plural: "clusterrolebindings", Singular: "clusterrolebinding", Kind: "ClusterRoleBinding", Inert: rbacInert},
}

const rbacInert = "RBAC is stored but not enforced; there is one user, and it is whoever has the kubeconfig"

// GVK returns the group/version/kind.
func (k *Kind) GVK() schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: k.Group, Version: k.Version, Kind: k.Kind}
}

// GV returns the group/version.
func (k *Kind) GV() schema.GroupVersion {
	return schema.GroupVersion{Group: k.Group, Version: k.Version}
}

// GR returns the group/resource, which is what API errors are phrased in.
func (k *Kind) GR() schema.GroupResource {
	return schema.GroupResource{Group: k.Group, Resource: k.Plural}
}

var (
	byResource = map[schema.GroupVersionResource]*Kind{}
	byKind     = map[schema.GroupKind]*Kind{}
	byPlural   = map[string]*Kind{}
)

func init() {
	for _, k := range All {
		byResource[k.GV().WithResource(k.Plural)] = k
		byKind[k.GVK().GroupKind()] = k
		byPlural[k.Plural] = k // plurals are unique across the groups we serve
	}
}

// ByResource finds a kind by its URL coordinates.
func ByResource(group, version, plural string) *Kind {
	return byResource[schema.GroupVersionResource{Group: group, Version: version, Resource: plural}]
}

// ByGroupKind finds a kind by what the YAML calls it.
func ByGroupKind(gk schema.GroupKind) *Kind { return byKind[gk] }

// ByPlural finds a kind by plural name alone.
func ByPlural(plural string) *Kind { return byPlural[plural] }

// GroupVersions lists the served group/versions, core first, in All order.
func GroupVersions() []schema.GroupVersion {
	var out []schema.GroupVersion
	seen := map[schema.GroupVersion]bool{}
	for _, k := range All {
		if gv := k.GV(); !seen[gv] {
			seen[gv] = true
			out = append(out, gv)
		}
	}
	return out
}
