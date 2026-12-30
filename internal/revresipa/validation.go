package revresipa

import (
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/simonsickle/s8k/internal/kinds"
)

// validate checks an object about to be stored. It covers what would make s8k
// misbehave plus the mistakes people actually make, not all of Kubernetes.
func validate(k *kinds.Kind, obj, old runtime.Object) field.ErrorList {
	var errs field.ErrorList
	acc, err := meta.Accessor(obj)
	if err != nil {
		return field.ErrorList{field.InternalError(nil, err)}
	}
	mp := field.NewPath("metadata")
	var bad []string
	switch k.Plural {
	case "roles", "rolebindings", "clusterroles", "clusterrolebindings":
		if strings.ContainsAny(acc.GetName(), "/%") || acc.GetName() == "." || acc.GetName() == ".." {
			bad = []string{"may not contain '/' or '%'"}
		}
	case "services", "namespaces":
		bad = validation.IsDNS1123Label(acc.GetName())
	default:
		bad = validation.IsDNS1123Subdomain(acc.GetName())
	}
	if acc.GetName() == "" {
		errs = append(errs, field.Required(mp.Child("name"), "name or generateName is required"))
	} else {
		for _, m := range bad {
			errs = append(errs, field.Invalid(mp.Child("name"), acc.GetName(), m))
		}
	}
	errs = append(errs, metav1validation.ValidateLabels(acc.GetLabels(), mp.Child("labels"))...)
	for key := range acc.GetAnnotations() {
		for _, m := range validation.IsQualifiedName(strings.ToLower(key)) {
			errs = append(errs, field.Invalid(mp.Child("annotations"), key, m))
		}
	}

	sp := field.NewPath("spec")
	tp := sp.Child("template")
	switch o := obj.(type) {
	case *corev1.Pod:
		errs = append(errs, validatePodSpec(&o.Spec, sp)...)
		if p, ok := old.(*corev1.Pod); ok && p != nil {
			errs = append(errs, validatePodUpdate(o, p)...)
		}
	case *appsv1.Deployment:
		errs = append(errs, validateWorkload(o.Spec.Selector, &o.Spec.Template, sp, corev1.RestartPolicyAlways)...)
		if p, ok := old.(*appsv1.Deployment); ok && p != nil {
			errs = append(errs, immutable(o.Spec.Selector, p.Spec.Selector, sp.Child("selector"))...)
		}
	case *appsv1.ReplicaSet:
		errs = append(errs, validateWorkload(o.Spec.Selector, &o.Spec.Template, sp, corev1.RestartPolicyAlways)...)
		if p, ok := old.(*appsv1.ReplicaSet); ok && p != nil {
			errs = append(errs, immutable(o.Spec.Selector, p.Spec.Selector, sp.Child("selector"))...)
		}
	case *appsv1.DaemonSet:
		errs = append(errs, validateWorkload(o.Spec.Selector, &o.Spec.Template, sp, corev1.RestartPolicyAlways)...)
		if p, ok := old.(*appsv1.DaemonSet); ok && p != nil {
			errs = append(errs, immutable(o.Spec.Selector, p.Spec.Selector, sp.Child("selector"))...)
		}
	case *appsv1.StatefulSet:
		errs = append(errs, validateStatefulSet(o, sp)...)
		if p, ok := old.(*appsv1.StatefulSet); ok && p != nil {
			errs = append(errs, immutable(o.Spec.Selector, p.Spec.Selector, sp.Child("selector"))...)
			errs = append(errs, immutable(o.Spec.VolumeClaimTemplates, p.Spec.VolumeClaimTemplates, sp.Child("volumeClaimTemplates"))...)
		}
	case *batchv1.Job:
		errs = append(errs, validateJobSpec(&o.Spec, sp)...)
		if p, ok := old.(*batchv1.Job); ok && p != nil {
			errs = append(errs, immutable(o.Spec.Template, p.Spec.Template, tp)...)
		}
	case *batchv1.CronJob:
		errs = append(errs, validateJobSpec(&o.Spec.JobTemplate.Spec, sp.Child("jobTemplate", "spec"))...)
		if _, err := ParseSchedule(o); err != nil {
			errs = append(errs, field.Invalid(sp.Child("schedule"), o.Spec.Schedule, err.Error()))
		}
	case *corev1.Service:
		errs = append(errs, validateService(o, sp)...)
		if p, ok := old.(*corev1.Service); ok && p != nil && p.Spec.ClusterIP != "" &&
			o.Spec.Type != corev1.ServiceTypeExternalName && p.Spec.Type != corev1.ServiceTypeExternalName {
			errs = append(errs, immutable(o.Spec.ClusterIP, p.Spec.ClusterIP, sp.Child("clusterIP"))...)
		}
	case *corev1.PersistentVolumeClaim:
		if len(o.Spec.AccessModes) == 0 {
			errs = append(errs, field.Required(sp.Child("accessModes"), "at least 1 access mode is required"))
		}
		if q, ok := o.Spec.Resources.Requests[corev1.ResourceStorage]; !ok || q.Sign() <= 0 {
			errs = append(errs, field.Required(sp.Child("resources").Key("storage"), "must be more than nothing"))
		}
	case *corev1.Secret:
		size := 0
		for key, v := range o.Data {
			size += len(v)
			for _, m := range validation.IsConfigMapKey(key) {
				errs = append(errs, field.Invalid(field.NewPath("data").Key(key), key, m))
			}
		}
		if size > corev1.MaxSecretSize {
			errs = append(errs, field.TooLong(field.NewPath("data"), "", corev1.MaxSecretSize))
		}
		if p, ok := old.(*corev1.Secret); ok && p != nil && p.Immutable != nil && *p.Immutable {
			errs = append(errs, immutable(o.Data, p.Data, field.NewPath("data"))...)
		}
	case *corev1.ConfigMap:
		for key := range o.Data {
			for _, m := range validation.IsConfigMapKey(key) {
				errs = append(errs, field.Invalid(field.NewPath("data").Key(key), key, m))
			}
		}
		if p, ok := old.(*corev1.ConfigMap); ok && p != nil && p.Immutable != nil && *p.Immutable {
			errs = append(errs, immutable(o.Data, p.Data, field.NewPath("data"))...)
			errs = append(errs, immutable(o.BinaryData, p.BinaryData, field.NewPath("binaryData"))...)
		}
	case *networkingv1.Ingress:
		if o.Spec.DefaultBackend == nil && len(o.Spec.Rules) == 0 {
			errs = append(errs, field.Invalid(sp, "", "either `defaultBackend` or `rules` must be specified"))
		}
		for i, r := range o.Spec.Rules {
			if r.HTTP == nil {
				continue
			}
			for j, p := range r.HTTP.Paths {
				pp := sp.Child("rules").Index(i).Child("http", "paths").Index(j)
				if p.Backend.Service == nil {
					errs = append(errs, field.Required(pp.Child("backend", "service"), "resource backends are not supported"))
				}
				if *p.PathType != networkingv1.PathTypeImplementationSpecific && !strings.HasPrefix(p.Path, "/") {
					errs = append(errs, field.Invalid(pp.Child("path"), p.Path, "must be an absolute path"))
				}
			}
		}
	}
	return errs
}

func immutable(now, was any, p *field.Path) field.ErrorList {
	if apiequality.Semantic.DeepEqual(now, was) {
		return nil
	}
	return field.ErrorList{field.Invalid(p, field.OmitValueType{}, "field is immutable")}
}

func validateWorkload(sel *metav1.LabelSelector, t *corev1.PodTemplateSpec, sp *field.Path, restart ...corev1.RestartPolicy) field.ErrorList {
	var errs field.ErrorList
	if sel == nil {
		errs = append(errs, field.Required(sp.Child("selector"), ""))
	} else if s, err := metav1.LabelSelectorAsSelector(sel); err != nil {
		errs = append(errs, field.Invalid(sp.Child("selector"), sel, err.Error()))
	} else if s.Empty() {
		errs = append(errs, field.Invalid(sp.Child("selector"), sel, "empty selector is invalid"))
	} else if !s.Matches(labels.Set(t.Labels)) {
		errs = append(errs, field.Invalid(sp.Child("template", "metadata", "labels"), t.Labels, "`selector` does not match template `labels`"))
	}
	return append(errs, validateTemplate(t, sp, restart...)...)
}

func validateTemplate(t *corev1.PodTemplateSpec, sp *field.Path, restart ...corev1.RestartPolicy) field.ErrorList {
	tp := sp.Child("template", "spec")
	errs := validatePodSpec(&t.Spec, tp)
	for _, r := range restart {
		if t.Spec.RestartPolicy == r {
			return errs
		}
	}
	var ok []string
	for _, r := range restart {
		ok = append(ok, string(r))
	}
	return append(errs, field.NotSupported(tp.Child("restartPolicy"), string(t.Spec.RestartPolicy), ok))
}

// validateStatefulSet lets the pod template mention volumes that come from
// volumeClaimTemplates.
func validateStatefulSet(o *appsv1.StatefulSet, sp *field.Path) field.ErrorList {
	t := o.Spec.Template.DeepCopy()
	for _, c := range o.Spec.VolumeClaimTemplates {
		found := false
		for _, v := range t.Spec.Volumes {
			found = found || v.Name == c.Name
		}
		if !found {
			t.Spec.Volumes = append(t.Spec.Volumes, corev1.Volume{Name: c.Name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
		}
	}
	return validateWorkload(o.Spec.Selector, t, sp, corev1.RestartPolicyAlways)
}

func validateJobSpec(s *batchv1.JobSpec, sp *field.Path) field.ErrorList {
	errs := validateTemplate(&s.Template, sp, corev1.RestartPolicyOnFailure, corev1.RestartPolicyNever)
	if s.CompletionMode != nil && *s.CompletionMode == batchv1.IndexedCompletion && s.Completions == nil {
		errs = append(errs, field.Required(sp.Child("completions"), "when completion mode is Indexed"))
	}
	return errs
}

func validatePodSpec(s *corev1.PodSpec, sp *field.Path) field.ErrorList {
	var errs field.ErrorList
	if len(s.Containers) == 0 {
		errs = append(errs, field.Required(sp.Child("containers"), "a pod with no containers is just a wish"))
	}
	vols := sets.New[string]()
	for i, v := range s.Volumes {
		for _, m := range validation.IsDNS1123Label(v.Name) {
			errs = append(errs, field.Invalid(sp.Child("volumes").Index(i).Child("name"), v.Name, m))
		}
		if vols.Has(v.Name) {
			errs = append(errs, field.Duplicate(sp.Child("volumes").Index(i).Child("name"), v.Name))
		}
		vols.Insert(v.Name)
	}
	names := sets.New[string]()
	check := func(cs []corev1.Container, p *field.Path) {
		for i, c := range cs {
			cp := p.Index(i)
			if c.Name == "" {
				errs = append(errs, field.Required(cp.Child("name"), ""))
			}
			for _, m := range validation.IsDNS1123Label(c.Name) {
				errs = append(errs, field.Invalid(cp.Child("name"), c.Name, m))
			}
			if names.Has(c.Name) {
				errs = append(errs, field.Duplicate(cp.Child("name"), c.Name))
			}
			names.Insert(c.Name)
			if strings.TrimSpace(c.Image) == "" {
				errs = append(errs, field.Required(cp.Child("image"), ""))
			}
			for j, m := range c.VolumeMounts {
				mp := cp.Child("volumeMounts").Index(j)
				if !vols.Has(m.Name) {
					errs = append(errs, field.NotFound(mp.Child("name"), m.Name))
				}
				if m.MountPath == "" {
					errs = append(errs, field.Required(mp.Child("mountPath"), ""))
				}
				if strings.HasPrefix(m.SubPath, "/") || strings.Contains("/"+m.SubPath+"/", "/../") {
					errs = append(errs, field.Invalid(mp.Child("subPath"), m.SubPath, "must be a relative path without '..'"))
				}
			}
			for j, e := range c.Env {
				if e.Name == "" || strings.Contains(e.Name, "=") {
					errs = append(errs, field.Invalid(cp.Child("env").Index(j).Child("name"), e.Name, "a valid environment variable name must not be empty or contain '='"))
				}
			}
			for j, port := range c.Ports {
				if port.ContainerPort < 1 || port.ContainerPort > 65535 {
					errs = append(errs, field.Invalid(cp.Child("ports").Index(j).Child("containerPort"), port.ContainerPort, "must be between 1 and 65535, inclusive"))
				}
			}
			for name, limit := range c.Resources.Limits {
				if req, ok := c.Resources.Requests[name]; ok && req.Cmp(limit) > 0 {
					errs = append(errs, field.Invalid(cp.Child("resources", "requests"), req.String(), fmt.Sprintf("must be less than or equal to %s limit of %s", name, limit.String())))
				}
			}
		}
	}
	check(s.InitContainers, sp.Child("initContainers"))
	check(s.Containers, sp.Child("containers"))
	return errs
}

func validatePodUpdate(now, was *corev1.Pod) field.ErrorList {
	n, w := now.Spec.DeepCopy(), was.Spec.DeepCopy()
	blank := func(s *corev1.PodSpec) {
		for i := range s.Containers {
			s.Containers[i].Image = ""
		}
		for i := range s.InitContainers {
			s.InitContainers[i].Image = ""
		}
		s.ActiveDeadlineSeconds, s.TerminationGracePeriodSeconds, s.Tolerations = nil, nil, nil
	}
	blank(n)
	blank(w)
	if apiequality.Semantic.DeepEqual(n, w) {
		return nil
	}
	return field.ErrorList{field.Forbidden(field.NewPath("spec"), "pod updates may not change fields other than `spec.containers[*].image`,`spec.initContainers[*].image`,`spec.activeDeadlineSeconds`,`spec.tolerations`,`spec.terminationGracePeriodSeconds`")}
}

func validateService(o *corev1.Service, sp *field.Path) field.ErrorList {
	var errs field.ErrorList
	if o.Spec.Type == corev1.ServiceTypeExternalName {
		if o.Spec.ExternalName == "" {
			errs = append(errs, field.Required(sp.Child("externalName"), ""))
		}
		return errs
	}
	if len(o.Spec.Ports) == 0 && o.Spec.ClusterIP != corev1.ClusterIPNone {
		errs = append(errs, field.Required(sp.Child("ports"), ""))
	}
	names := sets.New[string]()
	for i, p := range o.Spec.Ports {
		pp := sp.Child("ports").Index(i)
		if p.Port < 1 || p.Port > 65535 {
			errs = append(errs, field.Invalid(pp.Child("port"), p.Port, "must be between 1 and 65535, inclusive"))
		}
		if p.Name == "" && len(o.Spec.Ports) > 1 {
			errs = append(errs, field.Required(pp.Child("name"), ""))
		}
		if names.Has(p.Name) {
			errs = append(errs, field.Duplicate(pp.Child("name"), p.Name))
		}
		names.Insert(p.Name)
	}
	return errs
}

// ParseSchedule parses a CronJob's schedule in its time zone.
func ParseSchedule(o *batchv1.CronJob) (cron.Schedule, error) {
	spec := o.Spec.Schedule
	if strings.Contains(spec, "TZ=") {
		return nil, fmt.Errorf("use spec.timeZone, not TZ or CRON_TZ in schedule")
	}
	if tz := o.Spec.TimeZone; tz != nil {
		if _, err := time.LoadLocation(*tz); err != nil {
			return nil, err
		}
		spec = "CRON_TZ=" + *tz + " " + spec
	}
	return cron.ParseStandard(spec)
}
