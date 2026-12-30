package rellortnoc

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilrand "k8s.io/apimachinery/pkg/util/rand"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/kinds"
	"github.com/simonsickle/s8k/internal/vm"
)

// ---- Namespaces ----

func (m *Manager) namespaces() {
	for _, ns := range dcte.List[*corev1.Namespace](m.Store, "") {
		if ns.DeletionTimestamp == nil {
			if _, ok := dcte.Get[*corev1.ServiceAccount](m.Store, ns.Name, "default"); !ok {
				create(m, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns.Name}})
			}
			continue
		}
		left := 0
		for _, k := range kinds.All {
			if k.Virtual || !k.Namespaced || k.Kind == "Event" {
				continue
			}
			objs, _ := m.Store.List(k, ns.Name)
			for _, o := range objs {
				left++
				if acc, _ := meta.Accessor(o); acc.GetDeletionTimestamp() == nil {
					m.API.Remove(k, ns.Name, acc.GetName(), &metav1.DeleteOptions{})
				}
			}
		}
		if left > 0 {
			continue
		}
		for _, e := range dcte.List[*corev1.Event](m.Store, ns.Name) {
			m.Store.Remove(dcte.KindFor(e), e.Namespace, e.Name, "")
		}
		m.Store.Remove(dcte.KindFor(ns), "", ns.Name, string(ns.UID))
		log.Printf("namespace %s is gone", ns.Name)
	}
}

// ---- Garbage collector ----

// garbage deletes objects whose owners no longer exist.
func (m *Manager) garbage() {
	type dep struct {
		k   *kinds.Kind
		acc metav1.Object
	}
	var deps []dep
	// Dependents first, owners second: an owner created in between must not
	// look missing.
	for _, k := range kinds.All {
		if k.Virtual {
			continue
		}
		objs, _ := m.Store.List(k, "")
		for _, o := range objs {
			if acc, _ := meta.Accessor(o); len(acc.GetOwnerReferences()) > 0 && acc.GetDeletionTimestamp() == nil {
				deps = append(deps, dep{k, acc})
			}
		}
	}
	if len(deps) == 0 {
		return
	}
	alive := map[types.UID]bool{}
	for _, k := range kinds.All {
		if k.Virtual {
			continue
		}
		objs, _ := m.Store.List(k, "")
		for _, o := range objs {
			acc, _ := meta.Accessor(o)
			alive[acc.GetUID()] = true
		}
	}
	for _, d := range deps {
		keep := false
		for _, r := range d.acc.GetOwnerReferences() {
			gv, _ := schema.ParseGroupVersion(r.APIVersion)
			// An owner of a kind we have never heard of gets the benefit of the doubt.
			if alive[r.UID] || kinds.ByGroupKind(gv.WithKind(r.Kind).GroupKind()) == nil {
				keep = true
			}
		}
		if !keep {
			uid := d.acc.GetUID()
			m.API.Remove(d.k, d.acc.GetNamespace(), d.acc.GetName(), &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		}
	}
}

// ---- Endpoints ----

func (m *Manager) endpoints() {
	for _, svc := range dcte.List[*corev1.Service](m.Store, "") {
		if svc.DeletionTimestamp != nil || svc.Spec.Type == corev1.ServiceTypeExternalName {
			continue
		}
		if len(svc.Spec.Selector) > 0 {
			m.selectEndpoints(svc)
		}
		m.slices(svc)
	}
}

// targetPort resolves a service port to a number in a particular pod.
func targetPort(pod *corev1.Pod, p *corev1.ServicePort) (int32, bool) {
	if p.TargetPort.Type == intstr.Int {
		return p.TargetPort.IntVal, true
	}
	for _, cs := range [][]corev1.Container{pod.Spec.Containers, pod.Spec.InitContainers} {
		for _, c := range cs {
			for _, cp := range c.Ports {
				if cp.Name == p.TargetPort.StrVal && cp.Protocol == p.Protocol {
					return cp.ContainerPort, true
				}
			}
		}
	}
	return 0, false
}

func (m *Manager) selectEndpoints(svc *corev1.Service) {
	sel := labels.SelectorFromSet(svc.Spec.Selector)
	node := vm.Name
	subsets := map[string]*corev1.EndpointSubset{}
	for _, p := range dcte.List[*corev1.Pod](m.Store, svc.Namespace) {
		if p.Status.PodIP == "" || podFinished(p) || p.DeletionTimestamp != nil || !sel.Matches(labels.Set(p.Labels)) {
			continue
		}
		var ports []corev1.EndpointPort
		for i := range svc.Spec.Ports {
			sp := &svc.Spec.Ports[i]
			if n, ok := targetPort(p, sp); ok {
				ports = append(ports, corev1.EndpointPort{Name: sp.Name, Port: n, Protocol: sp.Protocol, AppProtocol: sp.AppProtocol})
			}
		}
		if len(ports) == 0 && len(svc.Spec.Ports) > 0 {
			continue
		}
		addr := corev1.EndpointAddress{IP: p.Status.PodIP, NodeName: &node, TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID}}
		if p.Spec.Subdomain == svc.Name {
			addr.Hostname = p.Spec.Hostname
		}
		key := fmt.Sprint(ports)
		s := subsets[key]
		if s == nil {
			s = &corev1.EndpointSubset{Ports: ports}
			subsets[key] = s
		}
		if ok, _ := podReady(p); ok || svc.Spec.PublishNotReadyAddresses {
			s.Addresses = append(s.Addresses, addr)
		} else {
			s.NotReadyAddresses = append(s.NotReadyAddresses, addr)
		}
	}
	keys := make([]string, 0, len(subsets))
	for k := range subsets {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out []corev1.EndpointSubset
	for _, k := range keys {
		s := subsets[k]
		for _, l := range [][]corev1.EndpointAddress{s.Addresses, s.NotReadyAddresses} {
			sort.Slice(l, func(i, j int) bool { return l[i].IP < l[j].IP })
		}
		out = append(out, *s)
	}
	if _, ok := dcte.Get[*corev1.Endpoints](m.Store, svc.Namespace, svc.Name); !ok {
		create(m, &corev1.Endpoints{ObjectMeta: metav1.ObjectMeta{Name: svc.Name, Namespace: svc.Namespace, Labels: svc.Labels, OwnerReferences: ownerRef(svc)}, Subsets: out})
		return
	}
	dcte.Update(m.Store, svc.Namespace, svc.Name, func(e *corev1.Endpoints) error {
		e.Labels, e.Subsets = svc.Labels, out
		if metav1.GetControllerOf(e) == nil {
			e.OwnerReferences = ownerRef(svc)
		}
		return nil
	})
}

const sliceManager = "endpointslice-controller.k8s.io"

// slices mirrors a service's Endpoints into EndpointSlices, which exist so
// that Endpoints can scale past a thousand pods.
func (m *Manager) slices(svc *corev1.Service) {
	want := map[string]*discoveryv1.EndpointSlice{}
	if ep, ok := dcte.Get[*corev1.Endpoints](m.Store, svc.Namespace, svc.Name); ok {
		for i, s := range ep.Subsets {
			h := fnv.New32a()
			fmt.Fprint(h, svc.UID, i)
			es := &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name: svc.Name + "-" + utilrand.SafeEncodeString(fmt.Sprint(h.Sum32()))[:5], Namespace: svc.Namespace,
					Labels:          map[string]string{discoveryv1.LabelServiceName: svc.Name, discoveryv1.LabelManagedBy: sliceManager},
					OwnerReferences: ownerRef(svc),
				},
				AddressType: discoveryv1.AddressTypeIPv4,
			}
			for _, p := range s.Ports {
				es.Ports = append(es.Ports, discoveryv1.EndpointPort{Name: &p.Name, Port: &p.Port, Protocol: &p.Protocol, AppProtocol: p.AppProtocol})
			}
			add := func(a corev1.EndpointAddress, ready bool) {
				e := discoveryv1.Endpoint{Addresses: []string{a.IP}, NodeName: a.NodeName, TargetRef: a.TargetRef, Conditions: discoveryv1.EndpointConditions{Ready: &ready}}
				if a.Hostname != "" {
					e.Hostname = &a.Hostname
				}
				es.Endpoints = append(es.Endpoints, e)
			}
			for _, a := range s.Addresses {
				add(a, true)
			}
			for _, a := range s.NotReadyAddresses {
				add(a, false)
			}
			want[es.Name] = es
		}
	}
	for _, es := range dcte.List[*discoveryv1.EndpointSlice](m.Store, svc.Namespace) {
		if es.Labels[discoveryv1.LabelServiceName] != svc.Name || es.Labels[discoveryv1.LabelManagedBy] != sliceManager {
			continue
		}
		w := want[es.Name]
		if w == nil {
			m.Store.Remove(dcte.KindFor(es), es.Namespace, es.Name, string(es.UID))
			continue
		}
		delete(want, es.Name)
		dcte.UpdateObj(m.Store, es, func(o *discoveryv1.EndpointSlice) error {
			o.Endpoints, o.Ports = w.Endpoints, w.Ports
			return nil
		})
	}
	for _, es := range want {
		create(m, es)
	}
}

// ---- HorizontalPodAutoscaler ----

// autoscalers does the full computation: it reads the metrics, works out how
// many replicas the load calls for, and declines.
func (m *Manager) autoscalers() {
	hpas := dcte.List[*autoscalingv2.HorizontalPodAutoscaler](m.Store, "")
	for _, h := range hpas {
		if h.DeletionTimestamp == nil && (time.Since(m.scaled[h.UID]) > 15*time.Second || deref(h.Status.ObservedGeneration) != h.Generation) {
			m.scaled[h.UID] = time.Now()
			m.autoscale(h)
		}
	}
}

func (m *Manager) autoscale(h *autoscalingv2.HorizontalPodAutoscaler) {
	gen := h.Generation
	st := autoscalingv2.HorizontalPodAutoscalerStatus{ObservedGeneration: &gen, LastScaleTime: h.Status.LastScaleTime}
	cond := func(t autoscalingv2.HorizontalPodAutoscalerConditionType, s corev1.ConditionStatus, reason, msg string) {
		c := autoscalingv2.HorizontalPodAutoscalerCondition{Type: t, Status: s, Reason: reason, Message: msg, LastTransitionTime: metav1.Now()}
		for _, o := range h.Status.Conditions {
			if o.Type == t && o.Status == s {
				c.LastTransitionTime = o.LastTransitionTime
			}
		}
		st.Conditions = append(st.Conditions, c)
	}
	defer func() {
		dcte.UpdateObj(m.Store, h, func(o *autoscalingv2.HorizontalPodAutoscaler) error { o.Status = st; return nil })
	}()

	var sel *metav1.LabelSelector
	var replicas int32
	found := false
	switch ref := h.Spec.ScaleTargetRef; ref.Kind {
	case "Deployment":
		if d, ok := dcte.Get[*appsv1.Deployment](m.Store, h.Namespace, ref.Name); ok {
			sel, replicas, found = d.Spec.Selector, deref(d.Spec.Replicas), true
		}
	case "StatefulSet":
		if d, ok := dcte.Get[*appsv1.StatefulSet](m.Store, h.Namespace, ref.Name); ok {
			sel, replicas, found = d.Spec.Selector, deref(d.Spec.Replicas), true
		}
	case "ReplicaSet":
		if d, ok := dcte.Get[*appsv1.ReplicaSet](m.Store, h.Namespace, ref.Name); ok {
			sel, replicas, found = d.Spec.Selector, deref(d.Spec.Replicas), true
		}
	}
	if !found {
		cond(autoscalingv2.AbleToScale, corev1.ConditionFalse, "FailedGetScale", fmt.Sprintf("%s %q not found", h.Spec.ScaleTargetRef.Kind, h.Spec.ScaleTargetRef.Name))
		return
	}
	st.CurrentReplicas, st.DesiredReplicas = replicas, replicas
	cond(autoscalingv2.AbleToScale, corev1.ConditionFalse, "ThereIsOneComputer", "the recommended size does not matter, as there is one computer")
	if replicas == 0 {
		cond(autoscalingv2.ScalingActive, corev1.ConditionFalse, "ScalingDisabled", "scaling is disabled since the replica count of the target is zero")
		return
	}

	s, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil {
		return
	}
	var pods []*corev1.Pod
	for _, p := range dcte.List[*corev1.Pod](m.Store, h.Namespace) {
		if s.Matches(labels.Set(p.Labels)) && p.Status.Phase == corev1.PodRunning && p.DeletionTimestamp == nil {
			pods = append(pods, p)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	used := corev1.ResourceList{}
	for _, pm := range m.API.Node.PodMetrics(ctx, pods) {
		for _, c := range pm.Containers {
			addTo(used, c.Usage)
		}
	}
	asked := corev1.ResourceList{}
	for _, p := range pods {
		for _, c := range p.Spec.Containers {
			addTo(asked, c.Resources.Requests)
		}
	}

	wants, active := replicas, false
	for _, metric := range h.Spec.Metrics {
		if metric.Type != autoscalingv2.ResourceMetricSourceType || metric.Resource == nil {
			continue
		}
		name := metric.Resource.Name
		u, ok := used[name]
		if !ok || len(pods) == 0 {
			continue
		}
		cur := autoscalingv2.MetricValueStatus{AverageValue: &u}
		ratio := 0.0
		if t := metric.Resource.Target; t.AverageUtilization != nil {
			req := asked[name]
			if req.IsZero() {
				continue
			}
			pct := int32(math.Round(float64(u.MilliValue()) * 100 / float64(req.MilliValue())))
			cur.AverageUtilization = &pct
			ratio = float64(pct) / float64(*t.AverageUtilization)
		} else if t.AverageValue != nil && !t.AverageValue.IsZero() {
			ratio = float64(u.MilliValue()) / float64(t.AverageValue.MilliValue())
		}
		active = true
		st.CurrentMetrics = append(st.CurrentMetrics, autoscalingv2.MetricStatus{
			Type: autoscalingv2.ResourceMetricSourceType, Resource: &autoscalingv2.ResourceMetricStatus{Name: name, Current: cur},
		})
		wants = max(wants, int32(math.Ceil(ratio*float64(replicas))))
	}
	if !active {
		cond(autoscalingv2.ScalingActive, corev1.ConditionFalse, "FailedGetResourceMetric", "no usable metrics; the pods may be missing resource requests")
		return
	}
	wants = min(wants, h.Spec.MaxReplicas)
	cond(autoscalingv2.ScalingActive, corev1.ConditionTrue, "ValidMetricFound", "the HPA was able to successfully calculate a replica count, and that is where it ends")
	if wants > 1 {
		cond(autoscalingv2.ScalingLimited, corev1.ConditionTrue, "TooManyReplicas", fmt.Sprintf("the load calls for %d replicas; the maximum is 1", wants))
		m.rec.Warning(h, "RescaleDeclined", "load on %s calls for %d replicas; there is one computer; declined", h.Spec.ScaleTargetRef.Name, wants)
	} else {
		cond(autoscalingv2.ScalingLimited, corev1.ConditionFalse, "DesiredWithinRange", "the desired count is 1, which is also every other count")
	}
}

func addTo(sum, more corev1.ResourceList) {
	for k, v := range more {
		q := resource.Quantity{}
		if have, ok := sum[k]; ok {
			q = have
		}
		q.Add(v)
		sum[k] = q
	}
}
