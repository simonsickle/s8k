package revresipa

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"

	"github.com/simonsickle/s8k/internal/vm"
)

// wants reports whether the client asked for the given transformation, e.g.
// "Table" for kubectl get or "PartialObjectMetadata" for metadata informers.
func (q *request) wants(as string) bool {
	accept, _, _ := strings.Cut(q.r.Header.Get("Accept"), ",")
	for _, p := range strings.Split(accept, ";") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(p), "as="); ok {
			return v == as
		}
	}
	return false
}

func (q *request) respond(code int, obj object) {
	writeJSON(q.w, code, q.render(obj))
}

// render applies whatever transformation the client asked for to one object.
func (q *request) render(obj object) any {
	switch {
	case q.wants("Table"):
		acc, _ := meta.Accessor(obj)
		return q.table([]object{obj}, acc.GetResourceVersion())
	case q.wants("PartialObjectMetadata"):
		return partial(obj)
	}
	return obj
}

func (q *request) respondList(objs []object, rv uint64) {
	v := strconv.FormatUint(rv, 10)
	if q.wants("Table") {
		writeJSON(q.w, http.StatusOK, q.table(objs, v))
		return
	}
	kind, api := q.k.Kind+"List", q.k.GV().String()
	items := make([]any, len(objs))
	for i, o := range objs {
		items[i] = o
		if q.wants("PartialObjectMetadataList") {
			items[i] = partial(o)
			kind, api = "PartialObjectMetadataList", "meta.k8s.io/v1"
		}
	}
	writeJSON(q.w, http.StatusOK, map[string]any{
		"kind": kind, "apiVersion": api,
		"metadata": metav1.ListMeta{ResourceVersion: v}, "items": items,
	})
}

func partial(obj object) *metav1.PartialObjectMetadata {
	m := meta.AsPartialObjectMetadata(obj.(metav1.Object))
	m.TypeMeta = metav1.TypeMeta{Kind: "PartialObjectMetadata", APIVersion: "meta.k8s.io/v1"}
	return m
}

type column struct {
	name string
	wide bool
	get  func(object) any
}

func col[T object](name string, get func(T) any) column {
	return column{name: name, get: func(o object) any { return get(o.(T)) }}
}

func wide[T object](name string, get func(T) any) column {
	c := col(name, get)
	c.wide = true
	return c
}

func (q *request) table(objs []object, rv string) *metav1.Table {
	cols := columns[q.k.Kind]
	t := &metav1.Table{
		TypeMeta: metav1.TypeMeta{Kind: "Table", APIVersion: "meta.k8s.io/v1"},
		ListMeta: metav1.ListMeta{ResourceVersion: rv},
		Rows:     []metav1.TableRow{},
	}
	def := func(name string, w bool) {
		d := metav1.TableColumnDefinition{Name: name, Type: "string"}
		if name == "Name" {
			d.Format = "name"
		}
		if w {
			d.Priority = 1
		}
		t.ColumnDefinitions = append(t.ColumnDefinitions, d)
	}
	hasAge := q.k.Kind == "Event" // their names are noise, and Last Seen is their age
	named := !hasAge
	if named {
		def("Name", false)
	}
	for _, c := range cols {
		def(c.name, c.wide)
		hasAge = hasAge || c.name == "Age"
	}
	if !hasAge {
		def("Age", false)
	}
	include := q.q.Get("includeObject")
	for _, o := range objs {
		acc, _ := meta.Accessor(o)
		row := metav1.TableRow{Cells: []any{}}
		if named {
			row.Cells = append(row.Cells, acc.GetName())
		}
		for _, c := range cols {
			row.Cells = append(row.Cells, c.get(o))
		}
		if !hasAge {
			row.Cells = append(row.Cells, age(acc.GetCreationTimestamp()))
		}
		switch include {
		case "None":
		case "Object":
			raw, _ := json.Marshal(o)
			row.Object = runtime.RawExtension{Raw: raw}
		default:
			raw, _ := json.Marshal(partial(o))
			row.Object = runtime.RawExtension{Raw: raw}
		}
		t.Rows = append(t.Rows, row)
	}
	return t
}

func age(t metav1.Time) string {
	if t.IsZero() {
		return "<unknown>"
	}
	return duration.HumanDuration(time.Since(t.Time))
}

func ageOf[T metav1.Object](o T) any { return age(o.GetCreationTimestamp()) }

func deref(p *int32) int32 {
	if p == nil {
		return 0
	}
	return *p
}

func orNone(s string) string {
	if s == "" {
		return "<none>"
	}
	return s
}

func containersOf(s *corev1.PodSpec) (names, images string) {
	var ns, is []string
	for _, c := range s.Containers {
		ns, is = append(ns, c.Name), append(is, c.Image)
	}
	return strings.Join(ns, ","), strings.Join(is, ",")
}

func templateCols[T object](get func(T) (*corev1.PodSpec, *metav1.LabelSelector)) []column {
	return []column{
		wide("Containers", func(o T) any { s, _ := get(o); n, _ := containersOf(s); return n }),
		wide("Images", func(o T) any { s, _ := get(o); _, i := containersOf(s); return i }),
		wide("Selector", func(o T) any { _, s := get(o); return metav1.FormatLabelSelector(s) }),
	}
}

// dreams is the number of replicas the user asked for before reality set in.
func dreams[T interface {
	object
	metav1.Object
}](o T) any {
	if n := o.GetAnnotations()[vm.AnnotationWanted]; n != "" {
		return n
	}
	return "<none>"
}

var columns = map[string][]column{
	"Pod": {
		col("Ready", func(p *corev1.Pod) any {
			ready, total := 0, len(p.Spec.Containers)
			for _, c := range p.Status.ContainerStatuses {
				if c.Ready {
					ready++
				}
			}
			for _, c := range p.Spec.InitContainers {
				if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
					total++
					for _, st := range p.Status.InitContainerStatuses {
						if st.Name == c.Name && st.Ready {
							ready++
						}
					}
				}
			}
			return fmt.Sprintf("%d/%d", ready, total)
		}),
		col("Status", func(p *corev1.Pod) any { return podStatus(p) }),
		col("Restarts", func(p *corev1.Pod) any {
			var n int32
			var last metav1.Time
			for _, c := range append(append([]corev1.ContainerStatus(nil), p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...) {
				n += c.RestartCount
				if t := c.LastTerminationState.Terminated; t != nil && last.Before(&t.FinishedAt) {
					last = t.FinishedAt
				}
			}
			if n > 0 && !last.IsZero() {
				return fmt.Sprintf("%d (%s ago)", n, age(last))
			}
			return strconv.Itoa(int(n))
		}),
		col("Age", ageOf[*corev1.Pod]),
		wide("IP", func(p *corev1.Pod) any { return orNone(p.Status.PodIP) }),
		wide("Node", func(p *corev1.Pod) any { return orNone(p.Spec.NodeName) }),
		wide("Nominated Node", func(p *corev1.Pod) any { return orNone(p.Status.NominatedNodeName) }),
		wide("Readiness Gates", func(p *corev1.Pod) any { return "<none>" }),
	},
	"Service": {
		col("Type", func(s *corev1.Service) any { return string(s.Spec.Type) }),
		col("Cluster-IP", func(s *corev1.Service) any { return orNone(s.Spec.ClusterIP) }),
		col("External-IP", func(s *corev1.Service) any {
			switch s.Spec.Type {
			case corev1.ServiceTypeExternalName:
				return s.Spec.ExternalName
			case corev1.ServiceTypeLoadBalancer:
				var ips []string
				for _, i := range s.Status.LoadBalancer.Ingress {
					ips = append(ips, i.IP+i.Hostname)
				}
				if len(ips) == 0 {
					return "<pending>"
				}
				return strings.Join(ips, ",")
			}
			return orNone(strings.Join(s.Spec.ExternalIPs, ","))
		}),
		col("Port(s)", func(s *corev1.Service) any {
			var ps []string
			for _, p := range s.Spec.Ports {
				if p.NodePort > 0 {
					ps = append(ps, fmt.Sprintf("%d:%d/%s", p.Port, p.NodePort, p.Protocol))
				} else {
					ps = append(ps, fmt.Sprintf("%d/%s", p.Port, p.Protocol))
				}
			}
			return orNone(strings.Join(ps, ","))
		}),
		col("Age", ageOf[*corev1.Service]),
		wide("Selector", func(s *corev1.Service) any {
			return metav1.FormatLabelSelector(metav1.SetAsLabelSelector(s.Spec.Selector))
		}),
	},
	"Endpoints": {
		col("Endpoints", func(e *corev1.Endpoints) any {
			var out []string
			for _, s := range e.Subsets {
				for _, a := range s.Addresses {
					for _, p := range s.Ports {
						out = append(out, fmt.Sprintf("%s:%d", a.IP, p.Port))
					}
				}
			}
			return orNone(strings.Join(out, ","))
		}),
	},
	"EndpointSlice": {
		col("AddressType", func(e *discoveryv1.EndpointSlice) any { return string(e.AddressType) }),
		col("Ports", func(e *discoveryv1.EndpointSlice) any {
			var out []string
			for _, p := range e.Ports {
				out = append(out, strconv.Itoa(int(deref(p.Port))))
			}
			return orNone(strings.Join(out, ","))
		}),
		col("Endpoints", func(e *discoveryv1.EndpointSlice) any {
			var out []string
			for _, ep := range e.Endpoints {
				out = append(out, ep.Addresses...)
			}
			return orNone(strings.Join(out, ","))
		}),
	},
	"ConfigMap": {
		col("Data", func(c *corev1.ConfigMap) any { return len(c.Data) + len(c.BinaryData) }),
	},
	"Secret": {
		col("Type", func(s *corev1.Secret) any { return string(s.Type) }),
		col("Data", func(s *corev1.Secret) any { return len(s.Data) }),
	},
	"Namespace": {
		col("Status", func(n *corev1.Namespace) any { return string(n.Status.Phase) }),
	},
	"Node": {
		col("Status", func(n *corev1.Node) any {
			s := "NotReady"
			for _, c := range n.Status.Conditions {
				if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
					s = "Ready"
				}
			}
			if n.Spec.Unschedulable {
				s += ",SchedulingDisabled"
			}
			return s
		}),
		col("Roles", func(n *corev1.Node) any {
			var roles []string
			for l := range n.Labels {
				if r, ok := strings.CutPrefix(l, "node-role.kubernetes.io/"); ok && r != "" {
					roles = append(roles, r)
				}
			}
			sort.Strings(roles)
			return orNone(strings.Join(roles, ","))
		}),
		col("Age", ageOf[*corev1.Node]),
		col("Version", func(n *corev1.Node) any { return n.Status.NodeInfo.KubeletVersion }),
		wide("Internal-IP", func(n *corev1.Node) any { return nodeAddr(n, corev1.NodeInternalIP) }),
		wide("External-IP", func(n *corev1.Node) any { return nodeAddr(n, corev1.NodeExternalIP) }),
		wide("OS-Image", func(n *corev1.Node) any { return n.Status.NodeInfo.OSImage }),
		wide("Kernel-Version", func(n *corev1.Node) any { return n.Status.NodeInfo.KernelVersion }),
		wide("Container-Runtime", func(n *corev1.Node) any { return n.Status.NodeInfo.ContainerRuntimeVersion }),
	},
	"Event": {
		col("Last Seen", func(e *corev1.Event) any { return age(e.LastTimestamp) }),
		col("Type", func(e *corev1.Event) any { return e.Type }),
		col("Reason", func(e *corev1.Event) any { return e.Reason }),
		col("Object", func(e *corev1.Event) any {
			return strings.ToLower(e.InvolvedObject.Kind) + "/" + e.InvolvedObject.Name
		}),
		col("Message", func(e *corev1.Event) any { return strings.TrimSpace(e.Message) }),
		wide("First Seen", func(e *corev1.Event) any { return age(e.FirstTimestamp) }),
		wide("Count", func(e *corev1.Event) any { return e.Count }),
		wide("Name", func(e *corev1.Event) any { return e.Name }),
	},
	"PersistentVolumeClaim": {
		col("Status", func(p *corev1.PersistentVolumeClaim) any {
			if p.DeletionTimestamp != nil {
				return "Terminating"
			}
			return string(p.Status.Phase)
		}),
		col("Volume", func(p *corev1.PersistentVolumeClaim) any { return p.Spec.VolumeName }),
		col("Capacity", func(p *corev1.PersistentVolumeClaim) any { return quantity(p.Status.Capacity) }),
		col("Access Modes", func(p *corev1.PersistentVolumeClaim) any { return accessModes(p.Status.AccessModes) }),
		col("StorageClass", func(p *corev1.PersistentVolumeClaim) any {
			if p.Spec.StorageClassName == nil {
				return ""
			}
			return *p.Spec.StorageClassName
		}),
	},
	"PersistentVolume": {
		col("Capacity", func(p *corev1.PersistentVolume) any { return quantity(p.Spec.Capacity) }),
		col("Access Modes", func(p *corev1.PersistentVolume) any { return accessModes(p.Spec.AccessModes) }),
		col("Reclaim Policy", func(p *corev1.PersistentVolume) any { return string(p.Spec.PersistentVolumeReclaimPolicy) }),
		col("Status", func(p *corev1.PersistentVolume) any { return string(p.Status.Phase) }),
		col("Claim", func(p *corev1.PersistentVolume) any {
			if p.Spec.ClaimRef == nil {
				return ""
			}
			return p.Spec.ClaimRef.Namespace + "/" + p.Spec.ClaimRef.Name
		}),
		col("StorageClass", func(p *corev1.PersistentVolume) any { return p.Spec.StorageClassName }),
	},
	"StorageClass": {
		col("Provisioner", func(s *storagev1.StorageClass) any { return s.Provisioner }),
		col("ReclaimPolicy", func(s *storagev1.StorageClass) any { return string(*s.ReclaimPolicy) }),
		col("VolumeBindingMode", func(s *storagev1.StorageClass) any { return string(*s.VolumeBindingMode) }),
	},
	"ComponentStatus": {
		col("Status", func(c *corev1.ComponentStatus) any { return "Healthy" }),
		col("Message", func(c *corev1.ComponentStatus) any { return c.Conditions[0].Message }),
		col("Error", func(c *corev1.ComponentStatus) any { return "" }),
		{name: "Age", wide: true, get: func(object) any { return "" }},
	},
	"Deployment": append([]column{
		col("Ready", func(d *appsv1.Deployment) any {
			return fmt.Sprintf("%d/%d", d.Status.ReadyReplicas, deref(d.Spec.Replicas))
		}),
		col("Up-to-date", func(d *appsv1.Deployment) any { return d.Status.UpdatedReplicas }),
		col("Available", func(d *appsv1.Deployment) any { return d.Status.AvailableReplicas }),
		col("Age", ageOf[*appsv1.Deployment]),
		col("Dreams", dreams[*appsv1.Deployment]),
	}, templateCols(func(d *appsv1.Deployment) (*corev1.PodSpec, *metav1.LabelSelector) {
		return &d.Spec.Template.Spec, d.Spec.Selector
	})...),
	"ReplicaSet": append([]column{
		col("Desired", func(d *appsv1.ReplicaSet) any { return deref(d.Spec.Replicas) }),
		col("Current", func(d *appsv1.ReplicaSet) any { return d.Status.Replicas }),
		col("Ready", func(d *appsv1.ReplicaSet) any { return d.Status.ReadyReplicas }),
		col("Age", ageOf[*appsv1.ReplicaSet]),
	}, templateCols(func(d *appsv1.ReplicaSet) (*corev1.PodSpec, *metav1.LabelSelector) {
		return &d.Spec.Template.Spec, d.Spec.Selector
	})...),
	"StatefulSet": append([]column{
		col("Ready", func(d *appsv1.StatefulSet) any {
			return fmt.Sprintf("%d/%d", d.Status.ReadyReplicas, deref(d.Spec.Replicas))
		}),
		col("Age", ageOf[*appsv1.StatefulSet]),
		col("Dreams", dreams[*appsv1.StatefulSet]),
	}, templateCols(func(d *appsv1.StatefulSet) (*corev1.PodSpec, *metav1.LabelSelector) {
		return &d.Spec.Template.Spec, d.Spec.Selector
	})[:2]...),
	"DaemonSet": append([]column{
		col("Desired", func(d *appsv1.DaemonSet) any { return d.Status.DesiredNumberScheduled }),
		col("Current", func(d *appsv1.DaemonSet) any { return d.Status.CurrentNumberScheduled }),
		col("Ready", func(d *appsv1.DaemonSet) any { return d.Status.NumberReady }),
		col("Up-to-date", func(d *appsv1.DaemonSet) any { return d.Status.UpdatedNumberScheduled }),
		col("Available", func(d *appsv1.DaemonSet) any { return d.Status.NumberAvailable }),
		col("Node Selector", func(d *appsv1.DaemonSet) any {
			return metav1.FormatLabelSelector(metav1.SetAsLabelSelector(d.Spec.Template.Spec.NodeSelector))
		}),
		col("Age", ageOf[*appsv1.DaemonSet]),
	}, templateCols(func(d *appsv1.DaemonSet) (*corev1.PodSpec, *metav1.LabelSelector) {
		return &d.Spec.Template.Spec, d.Spec.Selector
	})...),
	"Job": {
		col("Status", func(j *batchv1.Job) any {
			for _, c := range j.Status.Conditions {
				if c.Status == corev1.ConditionTrue && c.Type != batchv1.JobSuccessCriteriaMet && c.Type != batchv1.JobFailureTarget {
					return string(c.Type)
				}
			}
			if j.DeletionTimestamp != nil {
				return "Terminating"
			}
			return "Running"
		}),
		col("Completions", func(j *batchv1.Job) any {
			if j.Spec.Completions != nil {
				return fmt.Sprintf("%d/%d", j.Status.Succeeded, *j.Spec.Completions)
			}
			return fmt.Sprintf("%d/1", j.Status.Succeeded)
		}),
		col("Duration", func(j *batchv1.Job) any {
			switch {
			case j.Status.StartTime == nil:
				return ""
			case j.Status.CompletionTime == nil:
				return duration.HumanDuration(time.Since(j.Status.StartTime.Time))
			}
			return duration.HumanDuration(j.Status.CompletionTime.Sub(j.Status.StartTime.Time))
		}),
		col("Age", ageOf[*batchv1.Job]),
	},
	"CronJob": {
		col("Schedule", func(c *batchv1.CronJob) any { return c.Spec.Schedule }),
		col("Timezone", func(c *batchv1.CronJob) any {
			if c.Spec.TimeZone == nil {
				return "<none>"
			}
			return *c.Spec.TimeZone
		}),
		col("Suspend", func(c *batchv1.CronJob) any {
			return strings.Title(strconv.FormatBool(c.Spec.Suspend != nil && *c.Spec.Suspend))
		}),
		col("Active", func(c *batchv1.CronJob) any { return len(c.Status.Active) }),
		col("Last Schedule", func(c *batchv1.CronJob) any {
			if c.Status.LastScheduleTime == nil {
				return "<none>"
			}
			return age(*c.Status.LastScheduleTime)
		}),
	},
	"Ingress": {
		col("Class", func(i *networkingv1.Ingress) any {
			if i.Spec.IngressClassName == nil {
				return "<none>"
			}
			return *i.Spec.IngressClassName
		}),
		col("Hosts", func(i *networkingv1.Ingress) any {
			var hosts []string
			for _, r := range i.Spec.Rules {
				if r.Host != "" {
					hosts = append(hosts, r.Host)
				}
			}
			if len(hosts) == 0 {
				return "*"
			}
			return strings.Join(hosts, ",")
		}),
		col("Address", func(i *networkingv1.Ingress) any {
			var ips []string
			for _, a := range i.Status.LoadBalancer.Ingress {
				ips = append(ips, a.IP+a.Hostname)
			}
			return strings.Join(ips, ",")
		}),
		col("Ports", func(i *networkingv1.Ingress) any {
			if len(i.Spec.TLS) > 0 {
				return "80, 443"
			}
			return "80"
		}),
	},
	"IngressClass": {
		col("Controller", func(i *networkingv1.IngressClass) any { return i.Spec.Controller }),
	},
	"HorizontalPodAutoscaler": {
		col("Reference", func(h *autoscalingv2.HorizontalPodAutoscaler) any {
			return h.Spec.ScaleTargetRef.Kind + "/" + h.Spec.ScaleTargetRef.Name
		}),
		col("Targets", func(h *autoscalingv2.HorizontalPodAutoscaler) any { return hpaTargets(h) }),
		col("MinPods", func(h *autoscalingv2.HorizontalPodAutoscaler) any { return deref(h.Spec.MinReplicas) }),
		col("MaxPods", func(h *autoscalingv2.HorizontalPodAutoscaler) any { return h.Spec.MaxReplicas }),
		col("Replicas", func(h *autoscalingv2.HorizontalPodAutoscaler) any { return h.Status.CurrentReplicas }),
	},
	"PodDisruptionBudget": {
		col("Min Available", func(p *policyv1.PodDisruptionBudget) any {
			if p.Spec.MinAvailable == nil {
				return "N/A"
			}
			return p.Spec.MinAvailable.String()
		}),
		col("Max Unavailable", func(p *policyv1.PodDisruptionBudget) any {
			if p.Spec.MaxUnavailable == nil {
				return "N/A"
			}
			return p.Spec.MaxUnavailable.String()
		}),
		col("Allowed Disruptions", func(p *policyv1.PodDisruptionBudget) any { return p.Status.DisruptionsAllowed }),
	},
	"ServiceAccount": {
		col("Secrets", func(s *corev1.ServiceAccount) any { return len(s.Secrets) }),
	},
}

func quantity(l corev1.ResourceList) string {
	q, ok := l[corev1.ResourceStorage]
	if !ok {
		return ""
	}
	return q.String()
}

func accessModes(ms []corev1.PersistentVolumeAccessMode) string {
	var out []string
	for _, m := range ms {
		out = append(out, map[corev1.PersistentVolumeAccessMode]string{
			corev1.ReadWriteOnce: "RWO", corev1.ReadOnlyMany: "ROX", corev1.ReadWriteMany: "RWX", corev1.ReadWriteOncePod: "RWOP",
		}[m])
	}
	return strings.Join(out, ",")
}

func nodeAddr(n *corev1.Node, t corev1.NodeAddressType) string {
	for _, a := range n.Status.Addresses {
		if a.Type == t {
			return a.Address
		}
	}
	return "<none>"
}

// podStatus reproduces the STATUS column, which is not a field, not documented,
// and what everybody actually looks at.
func podStatus(p *corev1.Pod) string {
	reason := string(p.Status.Phase)
	if p.Status.Reason != "" {
		reason = p.Status.Reason
	}
	sidecar := map[string]bool{}
	for _, c := range p.Spec.InitContainers {
		sidecar[c.Name] = c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
	}
	initializing := false
	for i, c := range p.Status.InitContainerStatuses {
		t, w := c.State.Terminated, c.State.Waiting
		switch {
		case t != nil && t.ExitCode == 0:
			continue
		case sidecar[c.Name] && c.Started != nil && *c.Started:
			continue
		case t != nil && t.Reason != "":
			reason = "Init:" + t.Reason
		case t != nil:
			reason = fmt.Sprintf("Init:ExitCode:%d", t.ExitCode)
		case w != nil && w.Reason != "" && w.Reason != "PodInitializing":
			reason = "Init:" + w.Reason
		default:
			reason = fmt.Sprintf("Init:%d/%d", i, len(p.Spec.InitContainers))
		}
		initializing = true
		break
	}
	if !initializing {
		running := false
		for i := len(p.Status.ContainerStatuses) - 1; i >= 0; i-- {
			c := p.Status.ContainerStatuses[i]
			switch {
			case c.State.Waiting != nil && c.State.Waiting.Reason != "":
				reason = c.State.Waiting.Reason
			case c.State.Terminated != nil && c.State.Terminated.Reason != "":
				reason = c.State.Terminated.Reason
			case c.State.Terminated != nil:
				reason = fmt.Sprintf("ExitCode:%d", c.State.Terminated.ExitCode)
			case c.Ready && c.State.Running != nil:
				running = true
			}
		}
		if reason == "Completed" && running {
			reason = "NotReady"
			for _, c := range p.Status.Conditions {
				if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
					reason = "Running"
				}
			}
		}
	}
	if p.DeletionTimestamp != nil {
		return "Terminating"
	}
	return reason
}

// hpaTargets renders "cpu: 606%/50%", in which the first number is real and the
// second is a suggestion.
func hpaTargets(h *autoscalingv2.HorizontalPodAutoscaler) string {
	var out []string
	for _, m := range h.Spec.Metrics {
		if m.Resource == nil {
			out = append(out, "<unsupported>")
			continue
		}
		cur, want := "<unknown>", ""
		for _, c := range h.Status.CurrentMetrics {
			if c.Resource == nil || c.Resource.Name != m.Resource.Name {
				continue
			}
			if u := c.Resource.Current.AverageUtilization; u != nil && m.Resource.Target.AverageUtilization != nil {
				cur = fmt.Sprintf("%d%%", *u)
			} else if v := c.Resource.Current.AverageValue; v != nil {
				cur = v.String()
			}
		}
		if u := m.Resource.Target.AverageUtilization; u != nil {
			want = fmt.Sprintf("%d%%", *u)
		} else if v := m.Resource.Target.AverageValue; v != nil {
			want = v.String()
		}
		out = append(out, fmt.Sprintf("%s: %s/%s", m.Resource.Name, cur, want))
	}
	return strings.Join(out, ", ")
}
