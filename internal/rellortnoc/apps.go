package rellortnoc

import (
	"fmt"
	"maps"
	"sort"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/simonsickle/s8k/internal/dcte"
)

const (
	annRevision    = "deployment.kubernetes.io/revision"
	annChangeCause = "kubernetes.io/change-cause"
)

func revision(o metav1.Object) int {
	n, _ := strconv.Atoi(o.GetAnnotations()[annRevision])
	return n
}

func (m *Manager) deployments() {
	for _, d := range dcte.List[*appsv1.Deployment](m.Store, "") {
		if d.DeletionTimestamp == nil {
			m.deployment(d)
		}
	}
}

func (m *Manager) deployment(d *appsv1.Deployment) {
	all := owned[*appsv1.ReplicaSet](m, d, d.Spec.Selector)
	sort.Slice(all, func(i, j int) bool { return revision(all[i]) < revision(all[j]) })
	want := deref(d.Spec.Replicas)

	var cur *appsv1.ReplicaSet
	var old []*appsv1.ReplicaSet
	last := 0
	for _, rs := range all {
		last = max(last, revision(rs))
		if cur == nil && sameTemplate(&rs.Spec.Template, &d.Spec.Template, appsv1.DefaultDeploymentUniqueLabelKey) {
			cur = rs
		} else {
			old = append(old, rs)
		}
	}
	collisions := d.Status.CollisionCount
	if cur == nil && !d.Spec.Paused {
		rs, err := m.newReplicaSet(d, last+1)
		if err != nil {
			// The name is taken by a different template with the same hash.
			n := deref(collisions) + 1
			dcte.UpdateObj(m.Store, d, func(d *appsv1.Deployment) error { d.Status.CollisionCount = &n; return nil })
			return
		}
		cur, last = rs, last+1
	} else if cur != nil && revision(cur) < last {
		// Rolling back makes an old ReplicaSet the newest one again.
		last++
		if rs, err := dcte.UpdateObj(m.Store, cur, func(rs *appsv1.ReplicaSet) error { setRevision(rs, last); return nil }); err == nil {
			cur = rs
		}
	}

	if !d.Spec.Paused {
		m.roll(d, cur, old, want)
	} else if cur != nil && deref(cur.Spec.Replicas) > want {
		m.scale(d, cur, want)
	}
	m.trimHistory(d, old)

	// Report.
	var st appsv1.DeploymentStatus
	st.CollisionCount = collisions
	st.ObservedGeneration = d.Generation
	if cur != nil {
		st.UpdatedReplicas = cur.Status.Replicas
	}
	for _, rs := range all {
		st.Replicas += rs.Status.Replicas
		st.ReadyReplicas += rs.Status.ReadyReplicas
		st.AvailableReplicas += rs.Status.AvailableReplicas
	}
	st.UnavailableReplicas = max(want-st.AvailableReplicas, 0)
	st.Conditions = m.deploymentConditions(d, cur, &st, want)
	dcte.UpdateObj(m.Store, d, func(o *appsv1.Deployment) error {
		if o.UID != d.UID || o.Generation != d.Generation {
			return dcte.ErrNoChange
		}
		if last > 0 {
			setRevision(o, last)
		}
		o.Status = st
		return nil
	})
}

func setRevision(o metav1.Object, n int) {
	a := maps.Clone(o.GetAnnotations())
	if a == nil {
		a = map[string]string{}
	}
	a[annRevision] = strconv.Itoa(n)
	o.SetAnnotations(a)
}

func (m *Manager) newReplicaSet(d *appsv1.Deployment, rev int) (*appsv1.ReplicaSet, error) {
	hash := hashOf(&d.Spec.Template, d.Status.CollisionCount)
	t := d.Spec.Template.DeepCopy()
	if t.Labels == nil {
		t.Labels = map[string]string{}
	}
	t.Labels[appsv1.DefaultDeploymentUniqueLabelKey] = hash
	sel := d.Spec.Selector.DeepCopy()
	if sel.MatchLabels == nil {
		sel.MatchLabels = map[string]string{}
	}
	sel.MatchLabels[appsv1.DefaultDeploymentUniqueLabelKey] = hash
	zero := int32(0)
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: d.Name + "-" + hash, Namespace: d.Namespace, Labels: maps.Clone(t.Labels), OwnerReferences: ownerRef(d)},
		Spec:       appsv1.ReplicaSetSpec{Replicas: &zero, MinReadySeconds: d.Spec.MinReadySeconds, Selector: sel, Template: *t},
	}
	if c := d.Annotations[annChangeCause]; c != "" {
		rs.Annotations = map[string]string{annChangeCause: c}
	}
	setRevision(rs, rev)
	return create(m, rs)
}

// roll moves the deployment towards its current template.
//
// A rolling update of a single replica starts the new pod before stopping the
// old one. For those few seconds the application is redundant. This is an
// accident, it is logged as one, and it is corrected as soon as possible.
func (m *Manager) roll(d *appsv1.Deployment, cur *appsv1.ReplicaSet, old []*appsv1.ReplicaSet, want int32) {
	surge := d.Spec.Strategy.Type == appsv1.RollingUpdateDeploymentStrategyType
	if surge && d.Spec.Strategy.RollingUpdate != nil {
		n, err := intstr.GetScaledValueFromIntOrPercent(d.Spec.Strategy.RollingUpdate.MaxSurge, int(want), true)
		surge = err == nil && n > 0
	}
	if want == 0 || !surge {
		busy := false
		for _, rs := range old {
			m.scale(d, rs, 0)
			busy = busy || len(m.podsOf(rs)) > 0
		}
		if !busy || want == 0 {
			m.scale(d, cur, want)
		}
		return
	}
	m.scale(d, cur, want)
	done := cur.Status.AvailableReplicas >= want && cur.Status.ObservedGeneration == cur.Generation
	for _, rs := range old {
		switch {
		case deref(rs.Spec.Replicas) == 0:
		case done, rs.Status.ReadyReplicas == 0: // nothing to lose by stopping a pod that does not work
			m.scale(d, rs, 0)
		default:
			m.rec.Warning(d, "AccidentalRedundancy", "%d pods are running during this rollout; the extra one will be dealt with shortly", want+rs.Status.Replicas)
		}
	}
}

func (m *Manager) podsOf(rs *appsv1.ReplicaSet) []*corev1.Pod {
	var out []*corev1.Pod
	for _, p := range dcte.List[*corev1.Pod](m.Store, rs.Namespace) {
		if ownedBy(p, rs) && !podFinished(p) {
			out = append(out, p)
		}
	}
	return out
}

func (m *Manager) scale(d *appsv1.Deployment, rs *appsv1.ReplicaSet, n int32) {
	was := deref(rs.Spec.Replicas)
	if was == n {
		return
	}
	if _, err := dcte.UpdateObj(m.Store, rs, func(rs *appsv1.ReplicaSet) error {
		rs.Spec.Replicas = &n
		rs.Generation++
		return nil
	}); err == nil {
		dir := "up"
		if n < was {
			dir = "down"
		}
		m.rec.Normal(d, "ScalingReplicaSet", "Scaled %s replica set %s from %d to %d", dir, rs.Name, was, n)
	}
}

func (m *Manager) trimHistory(d *appsv1.Deployment, old []*appsv1.ReplicaSet) {
	keep := 10
	if d.Spec.RevisionHistoryLimit != nil {
		keep = int(*d.Spec.RevisionHistoryLimit)
	}
	var idle []*appsv1.ReplicaSet // oldest first
	for _, rs := range old {
		if deref(rs.Spec.Replicas) == 0 && rs.Status.Replicas == 0 && rs.DeletionTimestamp == nil {
			idle = append(idle, rs)
		}
	}
	for i := 0; i < len(idle)-keep; i++ {
		m.remove(idle[i])
	}
}

func (m *Manager) deploymentConditions(d *appsv1.Deployment, cur *appsv1.ReplicaSet, st *appsv1.DeploymentStatus, want int32) []appsv1.DeploymentCondition {
	now := metav1.Now()
	find := func(t appsv1.DeploymentConditionType) *appsv1.DeploymentCondition {
		for i := range d.Status.Conditions {
			if d.Status.Conditions[i].Type == t {
				return &d.Status.Conditions[i]
			}
		}
		return nil
	}
	mk := func(t appsv1.DeploymentConditionType, s corev1.ConditionStatus, reason, msg string) appsv1.DeploymentCondition {
		c := appsv1.DeploymentCondition{Type: t, Status: s, Reason: reason, Message: msg, LastUpdateTime: now, LastTransitionTime: now}
		if o := find(t); o != nil && o.Status == s {
			c.LastTransitionTime = o.LastTransitionTime
			if o.Reason == reason && o.Message == msg {
				c.LastUpdateTime = o.LastUpdateTime
			}
		}
		return c
	}
	out := make([]appsv1.DeploymentCondition, 0, 2)
	if st.AvailableReplicas >= want {
		out = append(out, mk(appsv1.DeploymentAvailable, corev1.ConditionTrue, "MinimumReplicasAvailable", "Deployment has minimum availability."))
	} else {
		out = append(out, mk(appsv1.DeploymentAvailable, corev1.ConditionFalse, "MinimumReplicasUnavailable", "Deployment does not have minimum availability."))
	}
	if cur == nil || d.Spec.Paused {
		return append(out, mk(appsv1.DeploymentProgressing, corev1.ConditionUnknown, "DeploymentPaused", "Deployment is paused"))
	}
	prog := find(appsv1.DeploymentProgressing)
	switch {
	case st.UpdatedReplicas >= want && st.Replicas == st.UpdatedReplicas && st.AvailableReplicas >= want:
		out = append(out, mk(appsv1.DeploymentProgressing, corev1.ConditionTrue, "NewReplicaSetAvailable", fmt.Sprintf("ReplicaSet %q has successfully progressed.", cur.Name)))
	case prog != nil && d.Status.ObservedGeneration == d.Generation && prog.Message == deadlineMessage(cur):
		out = append(out, *prog) // it already failed; nothing has changed since
	case prog != nil && d.Status.ObservedGeneration == d.Generation && prog.Reason == "ReplicaSetUpdated" && prog.Message == progressMessage(cur, st) &&
		now.Sub(prog.LastUpdateTime.Time) > time.Duration(deref(d.Spec.ProgressDeadlineSeconds))*time.Second:
		out = append(out, mk(appsv1.DeploymentProgressing, corev1.ConditionFalse, "ProgressDeadlineExceeded", deadlineMessage(cur)))
	default:
		out = append(out, mk(appsv1.DeploymentProgressing, corev1.ConditionTrue, "ReplicaSetUpdated", progressMessage(cur, st)))
	}
	return out
}

func progressMessage(rs *appsv1.ReplicaSet, st *appsv1.DeploymentStatus) string {
	return fmt.Sprintf("ReplicaSet %q is progressing (%d updated, %d available).", rs.Name, st.UpdatedReplicas, st.AvailableReplicas)
}

func deadlineMessage(rs *appsv1.ReplicaSet) string {
	return fmt.Sprintf("ReplicaSet %q has timed out progressing.", rs.Name)
}

// ---- ReplicaSet ----

func (m *Manager) replicaSets() {
	for _, rs := range dcte.List[*appsv1.ReplicaSet](m.Store, "") {
		if rs.DeletionTimestamp != nil {
			continue
		}
		want := int(deref(rs.Spec.Replicas))
		var active []*corev1.Pod
		for _, p := range owned[*corev1.Pod](m, rs, rs.Spec.Selector) {
			switch {
			case p.DeletionTimestamp != nil:
			case podFinished(p):
				m.remove(p)
			default:
				active = append(active, p)
			}
		}
		if len(active) < want {
			p, err := create(m, podFrom(&rs.Spec.Template, rs))
			if err != nil {
				m.rec.Warning(rs, "FailedCreate", "Error creating: %v", err)
			} else {
				m.rec.Normal(rs, "SuccessfulCreate", "Created pod: %s", p.Name)
				active = append(active, p)
			}
		}
		if len(active) > want { // keep the ones that work, then the oldest
			sort.SliceStable(active, func(i, j int) bool {
				a, _ := podReady(active[i])
				b, _ := podReady(active[j])
				if a != b {
					return a
				}
				return active[i].CreationTimestamp.Before(&active[j].CreationTimestamp)
			})
			for _, p := range active[want:] {
				m.remove(p)
				m.rec.Normal(rs, "SuccessfulDelete", "Deleted pod: %s", p.Name)
			}
			active = active[:want]
		}
		st := appsv1.ReplicaSetStatus{Replicas: int32(len(active)), FullyLabeledReplicas: int32(len(active)), ObservedGeneration: rs.Generation}
		for _, p := range active {
			if ok, _ := podReady(p); ok {
				st.ReadyReplicas++
			}
			if podAvailable(p, rs.Spec.MinReadySeconds) {
				st.AvailableReplicas++
			}
		}
		dcte.UpdateObj(m.Store, rs, func(o *appsv1.ReplicaSet) error {
			if o.UID == rs.UID && o.Generation == rs.Generation {
				o.Status = st
			}
			return nil
		})
	}
}

// ---- StatefulSet ----

func (m *Manager) statefulSets() {
	for _, s := range dcte.List[*appsv1.StatefulSet](m.Store, "") {
		if s.DeletionTimestamp == nil {
			m.statefulSet(s)
		}
	}
}

// statefulSet runs pod zero. Pods one and up are left as an exercise.
func (m *Manager) statefulSet(s *appsv1.StatefulSet) {
	want := deref(s.Spec.Replicas)
	ordinal := 0
	if s.Spec.Ordinals != nil {
		ordinal = int(s.Spec.Ordinals.Start)
	}
	name := fmt.Sprintf("%s-%d", s.Name, ordinal)
	rev := s.Name + "-" + hashOf(&s.Spec.Template, nil)

	var pod *corev1.Pod
	for _, p := range owned[*corev1.Pod](m, s, s.Spec.Selector) {
		if p.Name == name && want > 0 {
			pod = p
		} else if p.DeletionTimestamp == nil {
			m.remove(p)
			m.rec.Normal(s, "SuccessfulDelete", "delete Pod %s in StatefulSet %s successful", p.Name, s.Name)
		}
	}
	switch {
	case want == 0:
	case pod == nil:
		if !m.claims(s, ordinal) {
			return
		}
		p := podFrom(&s.Spec.Template, s)
		p.Name, p.GenerateName = name, ""
		if p.Labels == nil {
			p.Labels = map[string]string{}
		}
		p.Labels[appsv1.StatefulSetPodNameLabel] = name
		p.Labels[appsv1.PodIndexLabel] = strconv.Itoa(ordinal)
		p.Labels[appsv1.ControllerRevisionHashLabelKey] = rev
		p.Spec.Hostname, p.Spec.Subdomain = name, s.Spec.ServiceName
		for _, t := range s.Spec.VolumeClaimTemplates {
			v := corev1.Volume{Name: t.Name, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: t.Name + "-" + name}}}
			replaced := false
			for i := range p.Spec.Volumes {
				if p.Spec.Volumes[i].Name == t.Name {
					p.Spec.Volumes[i], replaced = v, true
				}
			}
			if !replaced {
				p.Spec.Volumes = append(p.Spec.Volumes, v)
			}
		}
		if created, err := create(m, p); err == nil {
			m.rec.Normal(s, "SuccessfulCreate", "create Pod %s in StatefulSet %s successful", name, s.Name)
			pod = created
		}
	case pod.DeletionTimestamp != nil:
	case podFinished(pod):
		m.remove(pod)
	case pod.Labels[appsv1.ControllerRevisionHashLabelKey] != rev && s.Spec.UpdateStrategy.Type == appsv1.RollingUpdateStatefulSetStrategyType &&
		(s.Spec.UpdateStrategy.RollingUpdate == nil || int(deref(s.Spec.UpdateStrategy.RollingUpdate.Partition)) <= ordinal):
		m.remove(pod)
		m.rec.Normal(s, "SuccessfulDelete", "delete Pod %s in StatefulSet %s successful", name, s.Name)
	}

	st := appsv1.StatefulSetStatus{ObservedGeneration: s.Generation, UpdateRevision: rev, CurrentRevision: s.Status.CurrentRevision}
	if st.CurrentRevision == "" {
		st.CurrentRevision = rev
	}
	if pod != nil && pod.DeletionTimestamp == nil {
		st.Replicas = 1
		ready, _ := podReady(pod)
		if ready {
			st.ReadyReplicas = 1
		}
		if podAvailable(pod, s.Spec.MinReadySeconds) {
			st.AvailableReplicas = 1
		}
		if pod.Labels[appsv1.ControllerRevisionHashLabelKey] == rev {
			st.UpdatedReplicas = 1
			if ready {
				st.CurrentRevision = rev
			}
		}
		if pod.Labels[appsv1.ControllerRevisionHashLabelKey] == st.CurrentRevision {
			st.CurrentReplicas = 1
		}
	} else if want == 0 {
		st.CurrentRevision = rev
	}
	dcte.UpdateObj(m.Store, s, func(o *appsv1.StatefulSet) error {
		if o.UID == s.UID && o.Generation == s.Generation {
			o.Status = st
		}
		return nil
	})
}

// claims makes sure the PVCs of a StatefulSet's pod exist.
func (m *Manager) claims(s *appsv1.StatefulSet, ordinal int) bool {
	for _, t := range s.Spec.VolumeClaimTemplates {
		name := fmt.Sprintf("%s-%s-%d", t.Name, s.Name, ordinal)
		if c, ok := dcte.Get[*corev1.PersistentVolumeClaim](m.Store, s.Namespace, name); ok {
			if c.DeletionTimestamp != nil {
				return false
			}
			continue
		}
		c := t.DeepCopy()
		c.ObjectMeta = metav1.ObjectMeta{Name: name, Namespace: s.Namespace, Labels: maps.Clone(t.Labels), Annotations: maps.Clone(t.Annotations)}
		if c.Labels == nil {
			c.Labels = map[string]string{}
		}
		maps.Copy(c.Labels, s.Spec.Selector.MatchLabels)
		if _, err := m.newClaim(c); err != nil {
			m.rec.Warning(s, "FailedCreate", "create Claim %s failed: %v", name, err)
			return false
		}
		m.rec.Normal(s, "SuccessfulCreate", "create Claim %s Pod %s-%d in StatefulSet %s success", name, s.Name, ordinal, s.Name)
	}
	return true
}

// ---- DaemonSet ----

// daemonSets runs one pod per node, exactly as documented.
func (m *Manager) daemonSets() {
	for _, d := range dcte.List[*appsv1.DaemonSet](m.Store, "") {
		if d.DeletionTimestamp != nil {
			continue
		}
		rev := hashOf(&d.Spec.Template, nil)
		var pod *corev1.Pod
		leaving := false
		for _, p := range owned[*corev1.Pod](m, d, d.Spec.Selector) {
			switch {
			case p.DeletionTimestamp != nil:
				leaving = true
			case podFinished(p), pod != nil,
				p.Labels[appsv1.ControllerRevisionHashLabelKey] != rev && d.Spec.UpdateStrategy.Type == appsv1.RollingUpdateDaemonSetStrategyType:
				m.remove(p)
				m.rec.Normal(d, "SuccessfulDelete", "Deleted pod: %s", p.Name)
				leaving = true
			default:
				pod = p
			}
		}
		if pod == nil && !leaving {
			p := podFrom(&d.Spec.Template, d)
			if p.Labels == nil {
				p.Labels = map[string]string{}
			}
			p.Labels[appsv1.ControllerRevisionHashLabelKey] = rev
			if created, err := create(m, p); err == nil {
				m.rec.Normal(d, "SuccessfulCreate", "Created pod: %s", created.Name)
				pod = created
			}
		}
		st := appsv1.DaemonSetStatus{DesiredNumberScheduled: 1, ObservedGeneration: d.Generation, NumberUnavailable: 1}
		if pod != nil {
			st.CurrentNumberScheduled = 1
			if ok, _ := podReady(pod); ok {
				st.NumberReady = 1
			}
			if podAvailable(pod, d.Spec.MinReadySeconds) {
				st.NumberAvailable, st.NumberUnavailable = 1, 0
			}
			if pod.Labels[appsv1.ControllerRevisionHashLabelKey] == rev {
				st.UpdatedNumberScheduled = 1
			}
		}
		dcte.UpdateObj(m.Store, d, func(o *appsv1.DaemonSet) error {
			if o.UID == d.UID && o.Generation == d.Generation {
				o.Status = st
			}
			return nil
		})
	}
}
