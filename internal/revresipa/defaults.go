package revresipa

import (
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	networkingv1 "k8s.io/api/networking/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// setDefault fills *p with v if it is nil.
func setDefault[T any](p **T, v T) {
	if *p == nil {
		*p = &v
	}
}

// setZero fills *p with v if it is the zero value.
func setZero[T comparable](p *T, v T) {
	var zero T
	if *p == zero {
		*p = v
	}
}

// Default fills in what the user left out, the way kube-apiserver would.
func Default(obj runtime.Object) {
	switch o := obj.(type) {
	case *corev1.Pod:
		defaultPodSpec(&o.Spec)
		if o.Spec.EnableServiceLinks == nil {
			setDefault(&o.Spec.EnableServiceLinks, true)
		}
	case *appsv1.Deployment:
		defaultTemplate(&o.Spec.Template)
		setDefault(&o.Spec.Replicas, 1)
		setDefault(&o.Spec.RevisionHistoryLimit, 10)
		setDefault(&o.Spec.ProgressDeadlineSeconds, 600)
		setZero(&o.Spec.Strategy.Type, appsv1.RollingUpdateDeploymentStrategyType)
		if o.Spec.Strategy.Type == appsv1.RollingUpdateDeploymentStrategyType {
			setDefault(&o.Spec.Strategy.RollingUpdate, appsv1.RollingUpdateDeployment{})
			setDefault(&o.Spec.Strategy.RollingUpdate.MaxSurge, intstr.FromString("25%"))
			setDefault(&o.Spec.Strategy.RollingUpdate.MaxUnavailable, intstr.FromString("25%"))
		}
	case *appsv1.ReplicaSet:
		defaultTemplate(&o.Spec.Template)
		setDefault(&o.Spec.Replicas, 1)
	case *appsv1.StatefulSet:
		defaultTemplate(&o.Spec.Template)
		setDefault(&o.Spec.Replicas, 1)
		setDefault(&o.Spec.RevisionHistoryLimit, 10)
		setZero(&o.Spec.PodManagementPolicy, appsv1.OrderedReadyPodManagement)
		setZero(&o.Spec.UpdateStrategy.Type, appsv1.RollingUpdateStatefulSetStrategyType)
		if o.Spec.UpdateStrategy.Type == appsv1.RollingUpdateStatefulSetStrategyType {
			setDefault(&o.Spec.UpdateStrategy.RollingUpdate, appsv1.RollingUpdateStatefulSetStrategy{})
			setDefault(&o.Spec.UpdateStrategy.RollingUpdate.Partition, 0)
		}
		for i := range o.Spec.VolumeClaimTemplates {
			c := &o.Spec.VolumeClaimTemplates[i]
			c.TypeMeta = metav1.TypeMeta{Kind: "PersistentVolumeClaim", APIVersion: "v1"}
			defaultPVC(c)
		}
	case *appsv1.DaemonSet:
		defaultTemplate(&o.Spec.Template)
		setDefault(&o.Spec.RevisionHistoryLimit, 10)
		setZero(&o.Spec.UpdateStrategy.Type, appsv1.RollingUpdateDaemonSetStrategyType)
		if o.Spec.UpdateStrategy.Type == appsv1.RollingUpdateDaemonSetStrategyType {
			setDefault(&o.Spec.UpdateStrategy.RollingUpdate, appsv1.RollingUpdateDaemonSet{})
			setDefault(&o.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable, intstr.FromInt32(1))
			setDefault(&o.Spec.UpdateStrategy.RollingUpdate.MaxSurge, intstr.FromInt32(0))
		}
	case *batchv1.Job:
		defaultJobSpec(&o.Spec)
	case *batchv1.CronJob:
		defaultJobSpec(&o.Spec.JobTemplate.Spec)
		setZero(&o.Spec.ConcurrencyPolicy, batchv1.AllowConcurrent)
		setDefault(&o.Spec.Suspend, false)
		setDefault(&o.Spec.SuccessfulJobsHistoryLimit, 3)
		setDefault(&o.Spec.FailedJobsHistoryLimit, 1)
	case *corev1.Service:
		defaultService(o)
	case *corev1.Endpoints:
		for i := range o.Subsets {
			for j := range o.Subsets[i].Ports {
				setZero(&o.Subsets[i].Ports[j].Protocol, corev1.ProtocolTCP)
			}
		}
	case *discoveryv1.EndpointSlice:
		for i := range o.Ports {
			setDefault(&o.Ports[i].Protocol, corev1.ProtocolTCP)
			setDefault(&o.Ports[i].Name, "")
		}
	case *corev1.PersistentVolumeClaim:
		defaultPVC(o)
	case *corev1.PersistentVolume:
		setDefault(&o.Spec.VolumeMode, corev1.PersistentVolumeFilesystem)
		setZero(&o.Spec.PersistentVolumeReclaimPolicy, corev1.PersistentVolumeReclaimRetain)
	case *corev1.Secret:
		for k, v := range o.StringData { // write-only convenience; it is all data in the end
			if o.Data == nil {
				o.Data = map[string][]byte{}
			}
			o.Data[k] = []byte(v)
		}
		o.StringData = nil
		setZero(&o.Type, corev1.SecretTypeOpaque)
	case *corev1.Namespace:
		if o.Labels == nil {
			o.Labels = map[string]string{}
		}
		o.Labels[corev1.LabelMetadataName] = o.Name
		setZero(&o.Status.Phase, corev1.NamespaceActive)
		if len(o.Spec.Finalizers) == 0 {
			o.Spec.Finalizers = []corev1.FinalizerName{corev1.FinalizerKubernetes}
		}
	case *networkingv1.Ingress:
		for i := range o.Spec.Rules {
			if h := o.Spec.Rules[i].HTTP; h != nil {
				for j := range h.Paths {
					setDefault(&h.Paths[j].PathType, networkingv1.PathTypeImplementationSpecific)
				}
			}
		}
	case *networkingv1.NetworkPolicy:
		if len(o.Spec.PolicyTypes) == 0 {
			o.Spec.PolicyTypes = []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}
			if len(o.Spec.Egress) > 0 {
				o.Spec.PolicyTypes = append(o.Spec.PolicyTypes, networkingv1.PolicyTypeEgress)
			}
		}
	case *autoscalingv2.HorizontalPodAutoscaler:
		setDefault(&o.Spec.MinReplicas, 1)
		if len(o.Spec.Metrics) == 0 {
			eighty := int32(80)
			o.Spec.Metrics = []autoscalingv2.MetricSpec{{
				Type: autoscalingv2.ResourceMetricSourceType,
				Resource: &autoscalingv2.ResourceMetricSource{
					Name:   corev1.ResourceCPU,
					Target: autoscalingv2.MetricTarget{Type: autoscalingv2.UtilizationMetricType, AverageUtilization: &eighty},
				},
			}}
		}
	case *storagev1.StorageClass:
		setDefault(&o.ReclaimPolicy, corev1.PersistentVolumeReclaimDelete)
		setDefault(&o.VolumeBindingMode, storagev1.VolumeBindingImmediate)
	}
}

func defaultJobSpec(s *batchv1.JobSpec) {
	defaultTemplate(&s.Template)
	setDefault(&s.Parallelism, 1)
	if s.Completions == nil && *s.Parallelism <= 1 {
		setDefault(&s.Completions, 1)
	}
	setDefault(&s.BackoffLimit, 6)
	setDefault(&s.CompletionMode, batchv1.NonIndexedCompletion)
	setDefault(&s.Suspend, false)
}

func defaultPVC(c *corev1.PersistentVolumeClaim) {
	setDefault(&c.Spec.VolumeMode, corev1.PersistentVolumeFilesystem)
	setZero(&c.Status.Phase, corev1.ClaimPending)
}

func defaultService(o *corev1.Service) {
	setZero(&o.Spec.Type, corev1.ServiceTypeClusterIP)
	setZero(&o.Spec.SessionAffinity, corev1.ServiceAffinityNone)
	for i := range o.Spec.Ports {
		p := &o.Spec.Ports[i]
		setZero(&p.Protocol, corev1.ProtocolTCP)
		if p.TargetPort == (intstr.IntOrString{}) || p.TargetPort == intstr.FromString("") {
			p.TargetPort = intstr.FromInt32(p.Port)
		}
	}
	if o.Spec.Type == corev1.ServiceTypeNodePort || o.Spec.Type == corev1.ServiceTypeLoadBalancer {
		setZero(&o.Spec.ExternalTrafficPolicy, corev1.ServiceExternalTrafficPolicyCluster)
	}
	if o.Spec.Type == corev1.ServiceTypeLoadBalancer {
		setDefault(&o.Spec.AllocateLoadBalancerNodePorts, true)
	}
	if o.Spec.Type != corev1.ServiceTypeExternalName {
		setDefault(&o.Spec.InternalTrafficPolicy, corev1.ServiceInternalTrafficPolicyCluster)
		setDefault(&o.Spec.IPFamilyPolicy, corev1.IPFamilyPolicySingleStack)
		if len(o.Spec.IPFamilies) == 0 {
			o.Spec.IPFamilies = []corev1.IPFamily{corev1.IPv4Protocol}
		}
	}
}

func defaultTemplate(t *corev1.PodTemplateSpec) { defaultPodSpec(&t.Spec) }

func defaultPodSpec(s *corev1.PodSpec) {
	setZero(&s.RestartPolicy, corev1.RestartPolicyAlways)
	setZero(&s.DNSPolicy, corev1.DNSClusterFirst)
	setZero(&s.SchedulerName, corev1.DefaultSchedulerName)
	setDefault(&s.TerminationGracePeriodSeconds, corev1.DefaultTerminationGracePeriodSeconds)
	setDefault(&s.SecurityContext, corev1.PodSecurityContext{})
	if s.DeprecatedServiceAccount != "" && s.ServiceAccountName == "" {
		s.ServiceAccountName = s.DeprecatedServiceAccount
	}
	for i := range s.InitContainers {
		defaultContainer(&s.InitContainers[i], s.HostNetwork)
	}
	for i := range s.Containers {
		defaultContainer(&s.Containers[i], s.HostNetwork)
	}
	for i := range s.Volumes {
		v := &s.Volumes[i]
		if v.VolumeSource == (corev1.VolumeSource{}) {
			v.EmptyDir = &corev1.EmptyDirVolumeSource{}
		}
		const mode = int32(0o644)
		switch {
		case v.ConfigMap != nil:
			setDefault(&v.ConfigMap.DefaultMode, mode)
		case v.Secret != nil:
			setDefault(&v.Secret.DefaultMode, mode)
		case v.DownwardAPI != nil:
			setDefault(&v.DownwardAPI.DefaultMode, mode)
			for j := range v.DownwardAPI.Items {
				defaultFieldRef(v.DownwardAPI.Items[j].FieldRef)
			}
		case v.Projected != nil:
			setDefault(&v.Projected.DefaultMode, mode)
			for _, src := range v.Projected.Sources {
				if src.DownwardAPI != nil {
					for j := range src.DownwardAPI.Items {
						defaultFieldRef(src.DownwardAPI.Items[j].FieldRef)
					}
				}
			}
		case v.HostPath != nil:
			setDefault(&v.HostPath.Type, corev1.HostPathUnset)
		}
	}
}

func defaultFieldRef(r *corev1.ObjectFieldSelector) {
	if r != nil {
		setZero(&r.APIVersion, "v1")
	}
}

func defaultContainer(c *corev1.Container, hostNetwork bool) {
	setZero(&c.TerminationMessagePath, corev1.TerminationMessagePathDefault)
	setZero(&c.TerminationMessagePolicy, corev1.TerminationMessageReadFile)
	if c.ImagePullPolicy == "" {
		c.ImagePullPolicy = corev1.PullIfNotPresent
		if imageIsLatest(c.Image) {
			c.ImagePullPolicy = corev1.PullAlways
		}
	}
	for i := range c.Ports {
		setZero(&c.Ports[i].Protocol, corev1.ProtocolTCP)
		if hostNetwork {
			setZero(&c.Ports[i].HostPort, c.Ports[i].ContainerPort)
		}
	}
	for i := range c.Env {
		if vf := c.Env[i].ValueFrom; vf != nil {
			defaultFieldRef(vf.FieldRef)
		}
	}
	for name, q := range c.Resources.Limits {
		if _, ok := c.Resources.Requests[name]; !ok {
			if c.Resources.Requests == nil {
				c.Resources.Requests = corev1.ResourceList{}
			}
			c.Resources.Requests[name] = q.DeepCopy()
		}
	}
	for _, p := range []*corev1.Probe{c.LivenessProbe, c.ReadinessProbe, c.StartupProbe} {
		if p == nil {
			continue
		}
		setZero(&p.TimeoutSeconds, 1)
		setZero(&p.PeriodSeconds, 10)
		setZero(&p.SuccessThreshold, 1)
		setZero(&p.FailureThreshold, 3)
		defaultHTTPGet(p.HTTPGet)
	}
	if l := c.Lifecycle; l != nil {
		if l.PostStart != nil {
			defaultHTTPGet(l.PostStart.HTTPGet)
		}
		if l.PreStop != nil {
			defaultHTTPGet(l.PreStop.HTTPGet)
		}
	}
}

func defaultHTTPGet(h *corev1.HTTPGetAction) {
	if h != nil {
		setZero(&h.Path, "/")
		setZero(&h.Scheme, corev1.URISchemeHTTP)
	}
}

// imageIsLatest reports whether an image reference has no tag, or :latest.
func imageIsLatest(ref string) bool {
	if strings.Contains(ref, "@") {
		return false
	}
	last := ref[strings.LastIndex(ref, "/")+1:]
	_, tag, ok := strings.Cut(last, ":")
	return !ok || tag == "latest"
}

// Prepare fills in what depends on a new object's identity. Call it after the
// UID and name have been decided, and again if they change.
func Prepare(obj runtime.Object) {
	j, ok := obj.(*batchv1.Job)
	if !ok || (j.Spec.ManualSelector != nil && *j.Spec.ManualSelector) {
		return
	}
	if j.Spec.Template.Labels == nil {
		j.Spec.Template.Labels = map[string]string{}
	}
	l := j.Spec.Template.Labels
	l["controller-uid"], l[batchv1.ControllerUidLabel] = string(j.UID), string(j.UID)
	l["job-name"], l[batchv1.JobNameLabel] = j.Name, j.Name
	j.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{batchv1.ControllerUidLabel: string(j.UID)}}
	if len(j.Labels) == 0 || j.Labels["controller-uid"] == string(j.UID) {
		j.Labels = map[string]string{}
		for k, v := range l {
			j.Labels[k] = v
		}
	}
}
