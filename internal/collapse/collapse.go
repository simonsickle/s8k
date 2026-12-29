// Package collapse is the migration path. It reads a perfectly good cluster
// and writes down what would be left of it on one computer.
//
// It only ever reads from the source cluster. The original keeps running, in
// case you come to your senses.
package collapse

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/yaml"

	"github.com/simonsickle/s8k/internal/kinds"
)

// Options selects what to collapse.
type Options struct {
	Namespaces  []string // empty means all but the system ones
	SkipSecrets bool
}

// Result is a cluster, reduced.
type Result struct {
	Objects []*unstructured.Unstructured
	Before  Size
	After   Size
	Vague   int      // pods that do not say how much CPU or memory they need
	Notes   []string // things the user should know, in plain words
}

// Size measures a cluster.
type Size struct {
	Nodes  int
	Pods   int
	CPU    resource.Quantity // capacity before; requests after
	Memory resource.Quantity
}

// exported is what gets carried over, in the order it should be applied.
var exported = []string{
	"namespaces", "limitranges", "resourcequotas", "serviceaccounts", "configmaps", "secrets", "persistentvolumeclaims",
	"services", "endpoints", "networkpolicies", "poddisruptionbudgets",
	"deployments", "replicasets", "statefulsets", "daemonsets", "cronjobs", "jobs", "pods",
	"horizontalpodautoscalers", "ingresses",
}

var systemNamespaces = []string{"kube-system", "kube-public", "kube-node-lease"}

// Run reads the cluster and reduces it.
func Run(ctx context.Context, c dynamic.Interface, opt Options) (*Result, error) {
	r := &Result{}
	if err := r.measure(ctx, c); err != nil {
		return nil, err
	}
	wanted := func(ns string) bool {
		if len(opt.Namespaces) > 0 {
			return slices.Contains(opt.Namespaces, ns)
		}
		return !slices.Contains(systemNamespaces, ns)
	}

	services := map[string]bool{} // those that need their hand-written endpoints
	var claimed resource.Quantity
	var claims, secrets, adopted, netpols, rbac int
	for _, plural := range exported {
		k := kinds.ByPlural(plural)
		if plural == "secrets" && opt.SkipSecrets {
			r.Notes = append(r.Notes, "Secrets were left out, as requested. Pods that need them will wait for you to create them.")
			continue
		}
		items, err := list(ctx, c, k.GV().WithResource(k.Plural))
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apierrors.IsMethodNotSupported(err) {
			r.Notes = append(r.Notes, fmt.Sprintf("Could not read %s, so none were carried over: %v", plural, err))
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("listing %s: %w", plural, err)
		}
		for i := range items {
			o := &items[i]
			ns := o.GetNamespace()
			if plural == "namespaces" {
				ns = o.GetName()
			}
			if !wanted(ns) || o.GetDeletionTimestamp() != nil {
				continue
			}
			keep, orphan := owned(o)
			if !keep || !worthKeeping(plural, o, services) {
				continue
			}
			if orphan {
				adopted++
			}
			switch plural {
			case "persistentvolumeclaims":
				claims++
				if s, ok, _ := unstructured.NestedString(o.Object, "spec", "resources", "requests", "storage"); ok {
					if q, err := resource.ParseQuantity(s); err == nil {
						claimed.Add(q)
					}
				}
			case "secrets":
				secrets++
			case "networkpolicies":
				netpols++
			case "services":
				if sel, _, _ := unstructured.NestedMap(o.Object, "spec", "selector"); len(sel) == 0 {
					services[ns+"/"+o.GetName()] = true
				}
			}
			clean(plural, o)
			o.SetGroupVersionKind(k.GVK())
			r.count(plural, o)
			r.Objects = append(r.Objects, o)
		}
	}
	r.After.Nodes = 1

	if claims > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("PersistentVolumeClaims carried over WITHOUT THEIR DATA: %d (%s). The new volumes are empty directories; copy the data yourself before you turn anything off.", claims, claimed.String()))
	}
	if secrets > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("Secrets in the output: %d, in plain base64. Treat the file accordingly.", secrets))
	}
	if netpols > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("NetworkPolicies carried over: %d. s8k does NOT enforce them.", netpols))
	}
	if adopted > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("Objects that belong to an operator that is not coming along: %d. They were kept, and will no longer be operated.", adopted))
	}
	for _, p := range []string{"roles", "rolebindings", "clusterroles", "clusterrolebindings"} {
		k := kinds.ByPlural(p)
		if items, err := list(ctx, c, k.GV().WithResource(p)); err == nil {
			rbac += len(items)
		}
	}
	if rbac > 0 {
		r.Notes = append(r.Notes, fmt.Sprintf("RBAC objects left behind: %d. s8k has one user, and it is root.", rbac))
	}
	if crds, err := list(ctx, c, schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}); err == nil && len(crds) > 0 {
		names := make([]string, 0, len(crds))
		for _, d := range crds {
			kind, _, _ := unstructured.NestedString(d.Object, "spec", "names", "kind")
			names = append(names, kind)
		}
		sort.Strings(names)
		if len(names) > 8 {
			names = append(names[:8], fmt.Sprintf("and %d more", len(crds)-8))
		}
		r.Notes = append(r.Notes, fmt.Sprintf("CustomResourceDefinitions left behind, along with everything made from them: %d (%s).", len(crds), strings.Join(names, ", ")))
	}
	return r, nil
}

func list(ctx context.Context, c dynamic.Interface, gvr schema.GroupVersionResource) ([]unstructured.Unstructured, error) {
	var out []unstructured.Unstructured
	opts := metav1.ListOptions{Limit: 500}
	for {
		l, err := c.Resource(gvr).List(ctx, opts)
		if err != nil {
			return nil, err
		}
		out = append(out, l.Items...)
		if opts.Continue = l.GetContinue(); opts.Continue == "" {
			return out, nil
		}
	}
}

// measure takes the "before" picture.
func (r *Result) measure(ctx context.Context, c dynamic.Interface) error {
	core := schema.GroupVersion{Version: "v1"}
	nodes, err := list(ctx, c, core.WithResource("nodes"))
	if apierrors.IsForbidden(err) {
		r.Notes = append(r.Notes, "Not allowed to count the nodes. Assume there were too many.")
	} else if err != nil {
		return fmt.Errorf("listing nodes: %w", err)
	}
	r.Before.Nodes = len(nodes)
	for _, n := range nodes {
		for name, sum := range map[string]*resource.Quantity{"cpu": &r.Before.CPU, "memory": &r.Before.Memory} {
			if s, ok, _ := unstructured.NestedString(n.Object, "status", "capacity", name); ok {
				if q, err := resource.ParseQuantity(s); err == nil {
					sum.Add(q)
				}
			}
		}
	}
	pods, err := list(ctx, c, core.WithResource("pods"))
	if err != nil {
		if apierrors.IsForbidden(err) {
			return nil
		}
		return fmt.Errorf("listing pods: %w", err)
	}
	for _, p := range pods {
		if phase, _, _ := unstructured.NestedString(p.Object, "status", "phase"); phase != "Succeeded" && phase != "Failed" {
			r.Before.Pods++
		}
	}
	return nil
}

// owned decides what to do with an object that something else created. If the
// something is coming along too it will recreate the object; if it is a custom
// resource, it will not, and the object is all there is.
func owned(o *unstructured.Unstructured) (keep, orphan bool) {
	refs := o.GetOwnerReferences()
	for _, ref := range refs {
		gv, _ := schema.ParseGroupVersion(ref.APIVersion)
		if ref.Kind == "Node" || kinds.ByGroupKind(gv.WithKind(ref.Kind).GroupKind()) != nil {
			return false, false
		}
	}
	return true, len(refs) > 0
}

func worthKeeping(plural string, o *unstructured.Unstructured, services map[string]bool) bool {
	ns, name := o.GetNamespace(), o.GetName()
	switch plural {
	case "namespaces":
		return name != "default"
	case "serviceaccounts":
		return name != "default"
	case "configmaps":
		return name != "kube-root-ca.crt" && name != "openshift-service-ca.crt" && o.GetAnnotations()["control-plane.alpha.kubernetes.io/leader"] == ""
	case "secrets":
		t, _, _ := unstructured.NestedString(o.Object, "type")
		return t != string(corev1.SecretTypeServiceAccountToken) && t != "bootstrap.kubernetes.io/token"
	case "services":
		return ns != "default" || name != "kubernetes"
	case "endpoints": // the rest are recomputed
		return services[ns+"/"+name]
	case "replicasets", "jobs", "pods":
		// Finished work does not need to be done again.
		if plural == "pods" {
			phase, _, _ := unstructured.NestedString(o.Object, "status", "phase")
			return phase != "Succeeded" && phase != "Failed"
		}
		if plural == "jobs" {
			t, _, _ := unstructured.NestedString(o.Object, "status", "completionTime")
			conds, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
			for _, c := range conds {
				if m, ok := c.(map[string]any); ok && m["type"] == "Failed" && m["status"] == "True" {
					return false
				}
			}
			return t == ""
		}
	}
	return true
}

// clean removes everything that only meant something to the old cluster.
func clean(plural string, o *unstructured.Unstructured) {
	meta := map[string]any{"name": o.GetName()}
	if ns := o.GetNamespace(); ns != "" {
		meta["namespace"] = ns
	}
	labels := o.GetLabels()
	ann := o.GetAnnotations()
	for k := range ann {
		if dropAnnotation(k) {
			delete(ann, k)
		}
	}
	rm := func(path ...string) { unstructured.RemoveNestedField(o.Object, path...) }
	rm("status")
	switch plural {
	case "namespaces":
		rm("spec")
		delete(labels, corev1.LabelMetadataName)
	case "serviceaccounts":
		rm("secrets")
	case "persistentvolumeclaims":
		for _, f := range []string{"volumeName", "storageClassName", "dataSource", "dataSourceRef", "volumeAttributesClassName"} {
			rm("spec", f)
		}
	case "services":
		if ip, _, _ := unstructured.NestedString(o.Object, "spec", "clusterIP"); ip != corev1.ClusterIPNone {
			rm("spec", "clusterIP")
		}
		for _, f := range []string{"clusterIPs", "ipFamilies", "ipFamilyPolicy", "loadBalancerClass", "loadBalancerIP", "healthCheckNodePort", "externalIPs"} {
			rm("spec", f)
		}
		if t, _, _ := unstructured.NestedString(o.Object, "spec", "type"); t == string(corev1.ServiceTypeLoadBalancer) {
			each(o.Object, func(p map[string]any) { delete(p, "nodePort") }, "spec", "ports")
		}
	case "deployments", "replicasets", "statefulsets", "daemonsets":
		cleanPodSpec(o.Object, "spec", "template", "spec")
		each(o.Object, func(t map[string]any) {
			for _, f := range []string{"storageClassName", "volumeName", "dataSource", "dataSourceRef"} {
				unstructured.RemoveNestedField(t, "spec", f)
			}
			delete(t, "status")
		}, "spec", "volumeClaimTemplates")
	case "jobs":
		cleanJob(o.Object, "spec")
		for _, l := range jobLabels {
			delete(labels, l)
		}
	case "cronjobs":
		cleanJob(o.Object, "spec", "jobTemplate", "spec")
	case "pods":
		cleanPodSpec(o.Object, "spec")
	}
	if len(labels) > 0 {
		meta["labels"] = toAny(labels)
	}
	if len(ann) > 0 {
		meta["annotations"] = toAny(ann)
	}
	o.Object["metadata"] = meta
}

var jobLabels = []string{"controller-uid", "job-name", "batch.kubernetes.io/controller-uid", "batch.kubernetes.io/job-name"}

func cleanJob(obj map[string]any, path ...string) {
	at := func(more ...string) []string { return append(slices.Clone(path), more...) }
	if manual, _, _ := unstructured.NestedBool(obj, at("manualSelector")...); !manual {
		unstructured.RemoveNestedField(obj, at("selector")...)
		for _, l := range jobLabels {
			unstructured.RemoveNestedField(obj, at("template", "metadata", "labels", l)...)
		}
	}
	cleanPodSpec(obj, at("template", "spec")...)
}

// cleanPodSpec undoes what the scheduler and admission controllers added.
func cleanPodSpec(obj map[string]any, path ...string) {
	spec, ok, _ := unstructured.NestedFieldNoCopy(obj, path...)
	s, isMap := spec.(map[string]any)
	if !ok || !isMap {
		return
	}
	delete(s, "nodeName")
	delete(s, "priority")
	delete(s, "preemptionPolicy")
	delete(s, "serviceAccount")
	injected := map[string]bool{}
	if vols, ok := s["volumes"].([]any); ok {
		s["volumes"] = slices.DeleteFunc(vols, func(v any) bool {
			m, _ := v.(map[string]any)
			name, _ := m["name"].(string)
			injected[name] = strings.HasPrefix(name, "kube-api-access-")
			return injected[name]
		})
	}
	for _, list := range []string{"containers", "initContainers"} {
		cs, _ := s[list].([]any)
		for _, c := range cs {
			m, _ := c.(map[string]any)
			if mounts, ok := m["volumeMounts"].([]any); ok {
				m["volumeMounts"] = slices.DeleteFunc(mounts, func(v any) bool {
					mm, _ := v.(map[string]any)
					name, _ := mm["name"].(string)
					return injected[name]
				})
				if len(m["volumeMounts"].([]any)) == 0 {
					delete(m, "volumeMounts")
				}
			}
		}
	}
	if tols, ok := s["tolerations"].([]any); ok {
		s["tolerations"] = slices.DeleteFunc(tols, func(v any) bool {
			m, _ := v.(map[string]any)
			key, _ := m["key"].(string)
			_, timed := m["tolerationSeconds"]
			return timed && (key == corev1.TaintNodeNotReady || key == corev1.TaintNodeUnreachable)
		})
	}
	for _, k := range []string{"volumes", "tolerations"} {
		if l, ok := s[k].([]any); ok && len(l) == 0 {
			delete(s, k)
		}
	}
}

func each(obj map[string]any, fn func(map[string]any), path ...string) {
	v, _, _ := unstructured.NestedFieldNoCopy(obj, path...)
	l, _ := v.([]any)
	for _, e := range l {
		if m, ok := e.(map[string]any); ok {
			fn(m)
		}
	}
}

func dropAnnotation(k string) bool {
	switch k {
	case corev1.LastAppliedConfigAnnotation, "deployment.kubernetes.io/revision", "deployment.kubernetes.io/desired-replicas",
		"deployment.kubernetes.io/max-replicas", "deprecated.daemonset.template.generation", "batch.kubernetes.io/job-tracking",
		"endpoints.kubernetes.io/last-change-trigger-time":
		return true
	}
	for _, p := range []string{"pv.kubernetes.io/", "volume.kubernetes.io/", "volume.beta.kubernetes.io/", "autoscaling.alpha.kubernetes.io/", "cni.projectcalico.org/", "k8s.v1.cni.cncf.io/"} {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

func toAny(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// count adds a workload to the "after" picture, at one replica each.
func (r *Result) count(plural string, o *unstructured.Unstructured) {
	path := []string{"spec", "template", "spec"}
	switch plural {
	case "deployments", "replicasets", "statefulsets":
		if n, ok, _ := unstructured.NestedInt64(o.Object, "spec", "replicas"); ok && n == 0 {
			return
		}
	case "daemonsets", "jobs":
	case "pods":
		path = []string{"spec"}
	default:
		return
	}
	raw, _, _ := unstructured.NestedMap(o.Object, path...)
	var spec corev1.PodSpec
	if runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &spec) != nil {
		return
	}
	r.After.Pods++
	vague := true
	for _, c := range spec.Containers {
		for name, sum := range map[corev1.ResourceName]*resource.Quantity{corev1.ResourceCPU: &r.After.CPU, corev1.ResourceMemory: &r.After.Memory} {
			q, ok := c.Resources.Requests[name]
			if !ok {
				q, ok = c.Resources.Limits[name]
			}
			vague = vague && !ok
			sum.Add(q)
		}
	}
	if vague {
		r.Vague++
	}
}

// YAML writes the objects as one multi-document file.
func (r *Result) YAML(w io.Writer) error {
	for _, o := range r.Objects {
		j, err := json.Marshal(o.Object)
		if err != nil {
			return err
		}
		y, err := yaml.JSONToYAML(j)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "---\n%s", y); err != nil {
			return err
		}
	}
	return nil
}

// sizes are boat.dev's VM types, smallest first.
var sizes = []struct {
	name     string
	cpu, gib int64
}{{"small", 2, 4}, {"default", 4, 8}, {"large", 8, 16}, {"xlarge", 16, 32}}

// Fits names the smallest boat.dev VM whose size covers the requests, leaving
// half a gigabyte for the operating system and for us.
func (s Size) Fits() (string, bool) {
	mem := s.Memory.Value() + 512<<20
	for _, t := range sizes {
		if s.CPU.MilliValue() <= t.cpu*1000 && mem <= t.gib<<30 {
			return t.name, true
		}
	}
	return "", false
}

// Report prints the before and after pictures.
func (r *Result) Report(w io.Writer) {
	mem := func(q resource.Quantity) string {
		return fmt.Sprintf("%.1f GiB", float64(q.Value())/(1<<30))
	}
	cpu := func(q resource.Quantity) string {
		return strings.TrimSuffix(fmt.Sprintf("%.1f", float64(q.MilliValue())/1000), ".0")
	}
	row := func(a, b, c string) { fmt.Fprintf(w, "  %-14s %14s %14s\n", a, b, c) }
	row("", "before", "after")
	row("computers", fmt.Sprint(r.Before.Nodes), "1")
	row("pods", fmt.Sprint(r.Before.Pods), fmt.Sprint(r.After.Pods))
	row("CPUs", cpu(r.Before.CPU)+" owned", cpu(r.After.CPU)+" needed")
	row("memory", mem(r.Before.Memory), mem(r.After.Memory))
	redundancy := "some"
	if r.Before.Nodes == 1 {
		redundancy = "none"
	}
	row("redundancy", redundancy, "none")
	fmt.Fprintln(w)
	if t, ok := r.After.Fits(); ok {
		fmt.Fprintf(w, "By its own resource requests, all of this fits on one boat.dev VM of type %q.\n", t)
	} else {
		fmt.Fprintln(w, "By its own resource requests this does not fit on any boat.dev VM. s8k will run it anyway. It will be warm.")
	}
	if r.Vague > 0 {
		fmt.Fprintf(w, "But %d of the %d pods have no resource requests, so that is a guess.\n", r.Vague, r.After.Pods)
	}
	if len(r.Notes) > 0 {
		fmt.Fprintln(w, "\nBefore you celebrate:")
		for _, n := range r.Notes {
			fmt.Fprintf(w, "  - %s\n", n)
		}
	}
}
