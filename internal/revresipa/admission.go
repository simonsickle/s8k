package revresipa

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/simonsickle/s8k/internal/kinds"
	"github.com/simonsickle/s8k/internal/vm"
)

// The RedundancyDenier admission controller.
//
// Kubernetes admission controllers may mutate objects on the way in and may
// attach warnings that every client is required to display. s8k uses this
// carefully designed extension point to take your replicas away and tell you
// about it.
func admit(k *kinds.Kind, obj, old runtime.Object, warn func(string)) {
	if k.Inert != "" && old == nil {
		warn(k.Inert)
	}
	switch o := obj.(type) {
	case *appsv1.Deployment:
		if p, ok := old.(*appsv1.Deployment); ok {
			denyRedundancy(o, o.Spec.Replicas, p, p.Spec.Replicas, warn)
		} else {
			denyRedundancy(o, o.Spec.Replicas, nil, nil, warn)
		}
		admitPodSpec(&o.Spec.Template.Spec, old == nil, warn)
	case *appsv1.ReplicaSet:
		if p, ok := old.(*appsv1.ReplicaSet); ok {
			denyRedundancy(o, o.Spec.Replicas, p, p.Spec.Replicas, warn)
		} else {
			denyRedundancy(o, o.Spec.Replicas, nil, nil, warn)
		}
		admitPodSpec(&o.Spec.Template.Spec, old == nil, warn)
	case *appsv1.StatefulSet:
		if p, ok := old.(*appsv1.StatefulSet); ok {
			denyRedundancy(o, o.Spec.Replicas, p, p.Spec.Replicas, warn)
		} else {
			denyRedundancy(o, o.Spec.Replicas, nil, nil, warn)
		}
		admitPodSpec(&o.Spec.Template.Spec, old == nil, warn)
	case *appsv1.DaemonSet:
		// One pod per node. This is the only workload controller whose
		// behaviour on s8k is exactly what the documentation says.
		admitPodSpec(&o.Spec.Template.Spec, old == nil, warn)
	case *batchv1.Job:
		if s := o.Spec; old == nil && (s.PodFailurePolicy != nil || s.SuccessPolicy != nil || s.BackoffLimitPerIndex != nil) {
			warn("podFailurePolicy, successPolicy and backoffLimitPerIndex are ignored; failure is handled by trying again until backoffLimit")
		}
		if p := o.Spec.Parallelism; p != nil && *p > 1 {
			warn(fmt.Sprintf("%s: spec.parallelism: %d is now 1; the work will be done one at a time, by one computer, in order", o.Name, *p))
			*p = 1
		}
		admitPodSpec(&o.Spec.Template.Spec, old == nil, warn)
	case *batchv1.CronJob:
		if p := o.Spec.JobTemplate.Spec.Parallelism; p != nil && *p > 1 {
			warn(fmt.Sprintf("%s: spec.jobTemplate.spec.parallelism: %d is now 1", o.Name, *p))
			*p = 1
		}
		admitPodSpec(&o.Spec.JobTemplate.Spec.Template.Spec, old == nil, warn)
	case *corev1.Pod:
		if o.Annotations[vm.AnnotationGoroutine] == "" {
			admitPodSpec(&o.Spec, old == nil, warn)
		}
	case *autoscalingv2.HorizontalPodAutoscaler:
		if old == nil {
			warn(fmt.Sprintf("this HorizontalPodAutoscaler will scale %s between 1 and 1; for vertical autoscaling, buy a bigger computer", o.Spec.ScaleTargetRef.Name))
		}
	case *networkingv1.Ingress:
		// Some of these are access control, so this one is not a joke.
		if ignored := ignoredAnnotations(o.Annotations); len(ignored) > 0 {
			if p, ok := old.(*networkingv1.Ingress); !ok || !slices.Equal(ignored, ignoredAnnotations(p.Annotations)) {
				warn(fmt.Sprintf("%s: these Ingress annotations are IGNORED, including any that restrict access: %s", o.Name, strings.Join(ignored, ", ")))
			}
		}
	case *corev1.PersistentVolumeClaim:
		if old == nil {
			o.Finalizers = addString(o.Finalizers, "kubernetes.io/pvc-protection")
			if o.Spec.StorageClassName == nil {
				sc := StorageClassName
				o.Spec.StorageClassName = &sc
			}
		}
	case *corev1.PersistentVolume:
		if old == nil {
			o.Finalizers = addString(o.Finalizers, "kubernetes.io/pv-protection")
		}
	case *storagev1.StorageClass:
		if old == nil && o.Provisioner != Provisioner {
			warn(fmt.Sprintf("provisioner %q is not here; claims of class %q will be directories on the disk", o.Provisioner, o.Name))
		}
	}
}

const (
	// StorageClassName is the default class. All classes are this class.
	StorageClassName = "the-disk"
	// Provisioner is what provisions it.
	Provisioner = "s8k.dev/mkdir"
)

// ignoredAnnotations lists instructions to other ingress controllers that ours
// does not follow.
func ignoredAnnotations(ann map[string]string) []string {
	var out []string
	for k := range ann {
		prefix, _, _ := strings.Cut(k, "/")
		if k == "nginx.ingress.kubernetes.io/ssl-redirect" {
			continue // the one we do
		}
		for _, p := range []string{"ingress.kubernetes.io", "traefik.io", "haproxy.org", "konghq.com"} {
			if prefix == p || strings.HasSuffix(prefix, "."+p) {
				out = append(out, k)
				break
			}
		}
	}
	slices.Sort(out)
	return out
}

func addString(ss []string, s string) []string {
	for _, x := range ss {
		if x == s {
			return ss
		}
	}
	return append(ss, s)
}

// denyRedundancy caps replicas at one and remembers what was asked for.
func denyRedundancy(o metav1.Object, replicas *int32, old metav1.Object, was *int32, warn func(string)) {
	if replicas == nil {
		return
	}
	ann := o.GetAnnotations()
	switch {
	case *replicas > 1:
		n := *replicas
		s := "the other one is"
		if n > 2 {
			s = fmt.Sprintf("the other %d are", n-1)
		}
		warn(fmt.Sprintf("%s: spec.replicas: %d is now 1; there is one computer, and %s in our thoughts", o.GetName(), n, s))
		if ann == nil {
			ann = map[string]string{}
		}
		ann[vm.AnnotationWanted] = strconv.Itoa(int(n))
		*replicas = 1
	case (was != nil && *was != *replicas) || lastAppliedReplicas(ann) == int(*replicas):
		// Expectations have been lowered. Good.
		delete(ann, vm.AnnotationWanted)
	case old != nil && old.GetAnnotations()[vm.AnnotationWanted] != "" && ann[vm.AnnotationWanted] == "":
		// kubectl rollout undo rewrites annotations, but dreams persist.
		if ann == nil {
			ann = map[string]string{}
		}
		ann[vm.AnnotationWanted] = old.GetAnnotations()[vm.AnnotationWanted]
	}
	o.SetAnnotations(ann)
}

// lastAppliedReplicas digs spec.replicas out of kubectl's bookkeeping, because
// applying "replicas: 1" over a capped "replicas: 3" sends no replicas at all.
func lastAppliedReplicas(ann map[string]string) int {
	var last struct {
		Spec struct {
			Replicas *int `json:"replicas"`
		} `json:"spec"`
	}
	if json.Unmarshal([]byte(ann[corev1.LastAppliedConfigAnnotation]), &last) != nil || last.Spec.Replicas == nil {
		return -1
	}
	return *last.Spec.Replicas
}

func admitPodSpec(s *corev1.PodSpec, isNew bool, warn func(string)) {
	if !isNew {
		return
	}
	if a := s.Affinity; a != nil {
		if a.PodAntiAffinity != nil {
			warn("podAntiAffinity: pods will be spread evenly across the node")
		}
		if a.NodeAffinity != nil {
			warn("nodeAffinity ignored: the node knows you had other nodes in mind")
		}
	}
	if len(s.TopologySpreadConstraints) > 0 {
		warn("topologySpreadConstraints: maxSkew is 0 in every zone, because there is one zone")
	}
	if len(s.NodeSelector) > 0 {
		warn("nodeSelector ignored: the node has been selected")
	}
	if s.RuntimeClassName != nil {
		warn(fmt.Sprintf("runtimeClassName %q is NOT HONOURED: pods run under Docker's default runtime, with no extra sandboxing", *s.RuntimeClassName))
	}
	token := s.AutomountServiceAccountToken != nil && *s.AutomountServiceAccountToken
	for _, v := range s.Volumes {
		if v.Projected != nil {
			for _, src := range v.Projected.Sources {
				token = token || src.ServiceAccountToken != nil
			}
		}
	}
	if token {
		warn("service account tokens are not issued: pods on s8k cannot call the API, because RBAC is not enforced and that would make every pod root")
	}
}
