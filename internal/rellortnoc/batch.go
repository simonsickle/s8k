package rellortnoc

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/revresipa"
)

// annCounted marks a finished pod whose result is already in its Job's status.
const annCounted = "s8k.dev/counted"

func (m *Manager) jobs() {
	for _, j := range dcte.List[*batchv1.Job](m.Store, "") {
		if j.DeletionTimestamp == nil {
			m.job(j)
		}
	}
}

func jobCondition(j *batchv1.Job, t batchv1.JobConditionType) *batchv1.JobCondition {
	for i := range j.Status.Conditions {
		if j.Status.Conditions[i].Type == t && j.Status.Conditions[i].Status == corev1.ConditionTrue {
			return &j.Status.Conditions[i]
		}
	}
	return nil
}

func jobDone(j *batchv1.Job) *batchv1.JobCondition {
	if c := jobCondition(j, batchv1.JobComplete); c != nil {
		return c
	}
	return jobCondition(j, batchv1.JobFailed)
}

func (m *Manager) job(j *batchv1.Job) {
	if c := jobDone(j); c != nil {
		if ttl := j.Spec.TTLSecondsAfterFinished; ttl != nil && time.Since(c.LastTransitionTime.Time) >= time.Duration(*ttl)*time.Second {
			m.remove(j)
		}
		return
	}

	indexed := deref(j.Spec.CompletionMode) == batchv1.IndexedCompletion
	st := j.Status.DeepCopy()
	done := parseIndexes(st.CompletedIndexes)
	var active []*corev1.Pod
	var restarts, ready, leaving int32
	var counted []*corev1.Pod
	pods := owned[*corev1.Pod](m, j, j.Spec.Selector)
	seen := map[types.UID]*corev1.Pod{}
	lastFailure := time.Time{}

	un := st.UncountedTerminatedPods
	if un == nil {
		un = &batchv1.UncountedTerminatedPods{}
	}
	// Results are counted exactly once: note the pod's UID in the Job along
	// with the new total, then mark the pod, then forget the UID.
	for _, p := range pods {
		seen[p.UID] = p
		switch {
		case podFinished(p):
			if p.Status.Phase == corev1.PodFailed {
				if at := finishedAt(p); at.After(lastFailure) {
					lastFailure = at
				}
			}
			if p.Annotations[annCounted] != "" || slices.Contains(un.Succeeded, p.UID) || slices.Contains(un.Failed, p.UID) {
				if p.Annotations[annCounted] == "" {
					counted = append(counted, p)
				}
				continue
			}
			if p.Status.Phase == corev1.PodSucceeded {
				if indexed {
					if i, err := strconv.Atoi(p.Annotations[batchv1.JobCompletionIndexAnnotation]); err == nil {
						done[i] = true
					}
				} else {
					st.Succeeded++
				}
				un.Succeeded = append(un.Succeeded, p.UID)
			} else {
				st.Failed++
				un.Failed = append(un.Failed, p.UID)
			}
			counted = append(counted, p)
		case p.DeletionTimestamp != nil:
			leaving++
		default:
			active = append(active, p)
			if ok, _ := podReady(p); ok {
				ready++
			}
			for _, c := range append(slices.Clone(p.Status.InitContainerStatuses), p.Status.ContainerStatuses...) {
				restarts += c.RestartCount
			}
		}
	}
	settled := func(uid types.UID) bool { p := seen[uid]; return p == nil || p.Annotations[annCounted] != "" }
	un.Succeeded = slices.DeleteFunc(un.Succeeded, settled)
	un.Failed = slices.DeleteFunc(un.Failed, settled)
	st.UncountedTerminatedPods = un
	if indexed {
		st.CompletedIndexes = formatIndexes(done)
		st.Succeeded = int32(len(done))
	}

	now := metav1.Now()
	suspended := deref(j.Spec.Suspend)
	if !suspended && st.StartTime == nil {
		st.StartTime = &now
	}
	finish := func(t batchv1.JobConditionType, reason, msg string) {
		pre := batchv1.JobSuccessCriteriaMet
		if t == batchv1.JobFailed {
			pre = batchv1.JobFailureTarget
		} else {
			st.CompletionTime = &now
		}
		for _, t := range []batchv1.JobConditionType{pre, t} {
			st.Conditions = append(st.Conditions, batchv1.JobCondition{Type: t, Status: corev1.ConditionTrue, Reason: reason, Message: msg, LastProbeTime: now, LastTransitionTime: now})
		}
		for _, p := range active {
			m.remove(p)
		}
		active, ready = nil, 0
		if t == batchv1.JobFailed {
			m.rec.Warning(j, reason, "%s", msg)
		} else {
			m.rec.Normal(j, "Completed", "Job completed")
		}
	}
	limit := deref(j.Spec.BackoffLimit)
	onFailure := j.Spec.Template.Spec.RestartPolicy == corev1.RestartPolicyOnFailure
	want := j.Spec.Completions
	switch {
	case want != nil && st.Succeeded >= *want, want == nil && st.Succeeded > 0 && len(active) == 0:
		finish(batchv1.JobComplete, batchv1.JobReasonCompletionsReached, "Reached expected number of succeeded pods")
	case st.Failed > limit, onFailure && restarts > 0 && restarts >= limit:
		finish(batchv1.JobFailed, batchv1.JobReasonBackoffLimitExceeded, "Job has reached the specified backoff limit")
	case !suspended && j.Spec.ActiveDeadlineSeconds != nil && now.Sub(st.StartTime.Time) >= time.Duration(*j.Spec.ActiveDeadlineSeconds)*time.Second:
		finish(batchv1.JobFailed, batchv1.JobReasonDeadlineExceeded, "Job was active longer than specified deadline")
	case suspended:
		for _, p := range active {
			m.remove(p)
		}
		active, ready = nil, 0
		st.StartTime = nil
		st.Conditions = setSuspended(st.Conditions, corev1.ConditionTrue, now)
	default:
		if jobCondition(j, batchv1.JobSuspended) != nil {
			st.Conditions = setSuspended(st.Conditions, corev1.ConditionFalse, now)
		}
		if len(active) > 0 || leaving > 0 || deref(j.Spec.Parallelism) == 0 || (want == nil && st.Succeeded > 0) {
			break
		}
		if st.Failed > 0 && !lastFailure.IsZero() {
			delay := min(10*time.Second<<min(st.Failed-1, 6), 6*time.Minute)
			if time.Since(lastFailure) < delay {
				break
			}
		}
		if p, err := create(m, jobPod(j, indexed, done)); err != nil {
			m.rec.Warning(j, "FailedCreate", "Error creating: %v", err)
		} else {
			m.rec.Normal(j, "SuccessfulCreate", "Created pod: %s", p.Name)
			active = append(active, p)
		}
	}
	st.Active = int32(len(active))
	st.Ready, st.Terminating = &ready, &leaving

	if _, err := dcte.UpdateObj(m.Store, j, func(o *batchv1.Job) error {
		if o.UID != j.UID {
			return dcte.ErrNoChange
		}
		o.Status = *st
		return nil
	}); err != nil {
		return
	}
	for _, p := range counted {
		dcte.UpdateObj(m.Store, p, func(p *corev1.Pod) error {
			if p.Annotations == nil {
				p.Annotations = map[string]string{}
			}
			p.Annotations[annCounted] = "true"
			return nil
		})
	}
}

func setSuspended(cs []batchv1.JobCondition, s corev1.ConditionStatus, now metav1.Time) []batchv1.JobCondition {
	c := batchv1.JobCondition{Type: batchv1.JobSuspended, Status: s, Reason: "JobSuspended", Message: "Job suspended", LastProbeTime: now, LastTransitionTime: now}
	if s == corev1.ConditionFalse {
		c.Reason, c.Message = "JobResumed", "Job resumed"
	}
	for i := range cs {
		if cs[i].Type == c.Type {
			if cs[i].Status != s {
				cs[i] = c
			}
			return cs
		}
	}
	return append(cs, c)
}

func finishedAt(p *corev1.Pod) time.Time {
	at := p.CreationTimestamp.Time
	for _, c := range p.Status.ContainerStatuses {
		if t := c.State.Terminated; t != nil && t.FinishedAt.After(at) {
			at = t.FinishedAt.Time
		}
	}
	return at
}

func jobPod(j *batchv1.Job, indexed bool, done map[int]bool) *corev1.Pod {
	p := podFrom(&j.Spec.Template, j)
	if !indexed {
		return p
	}
	i := 0
	for done[i] {
		i++
	}
	idx := strconv.Itoa(i)
	if p.Annotations == nil {
		p.Annotations = map[string]string{}
	}
	if p.Labels == nil {
		p.Labels = map[string]string{}
	}
	p.Annotations[batchv1.JobCompletionIndexAnnotation] = idx
	p.Labels[batchv1.JobCompletionIndexAnnotation] = idx
	p.GenerateName = truncate(j.Name, 50) + "-" + idx + "-"
	p.Spec.Hostname = truncate(j.Name, 50) + "-" + idx
	for _, cs := range [][]corev1.Container{p.Spec.InitContainers, p.Spec.Containers} {
		for k := range cs {
			cs[k].Env = append(cs[k].Env, corev1.EnvVar{Name: "JOB_COMPLETION_INDEX", Value: idx})
		}
	}
	return p
}

// parseIndexes reads the "0-2,5" notation of status.completedIndexes.
func parseIndexes(s string) map[int]bool {
	out := map[int]bool{}
	for _, r := range strings.Split(s, ",") {
		a, b, ranged := strings.Cut(r, "-")
		lo, err := strconv.Atoi(a)
		if err != nil {
			continue
		}
		hi := lo
		if ranged {
			hi, _ = strconv.Atoi(b)
		}
		for ; lo <= hi; lo++ {
			out[lo] = true
		}
	}
	return out
}

func formatIndexes(done map[int]bool) string {
	all := slices.Sorted(maps.Keys(done))
	var parts []string
	for i := 0; i < len(all); {
		j := i
		for j+1 < len(all) && all[j+1] == all[j]+1 {
			j++
		}
		if i == j {
			parts = append(parts, strconv.Itoa(all[i]))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", all[i], all[j]))
		}
		i = j + 1
	}
	return strings.Join(parts, ",")
}

// ---- CronJob ----

// cronJobs is cron.
func (m *Manager) cronJobs() {
	for _, c := range dcte.List[*batchv1.CronJob](m.Store, "") {
		if c.DeletionTimestamp == nil {
			m.cronJob(c, time.Now())
		}
	}
}

func (m *Manager) cronJob(c *batchv1.CronJob, now time.Time) {
	var active, good, bad []*batchv1.Job
	for _, j := range owned[*batchv1.Job](m, c, nil) {
		switch done := jobDone(j); {
		case j.DeletionTimestamp != nil:
		case done == nil:
			active = append(active, j)
		case done.Type == batchv1.JobComplete:
			good = append(good, j)
		default:
			bad = append(bad, j)
		}
	}
	trim := func(js []*batchv1.Job, keep int) {
		sort.Slice(js, func(a, b int) bool { return js[a].CreationTimestamp.Before(&js[b].CreationTimestamp) })
		for i := 0; i < len(js)-keep; i++ {
			m.remove(js[i])
		}
	}
	trim(good, int(deref(c.Spec.SuccessfulJobsHistoryLimit)))
	trim(bad, int(deref(c.Spec.FailedJobsHistoryLimit)))

	st := c.Status.DeepCopy()
	for _, j := range good {
		if t := j.Status.CompletionTime; t != nil && (st.LastSuccessfulTime == nil || st.LastSuccessfulTime.Before(t)) {
			st.LastSuccessfulTime = t
		}
	}
	if due, ok := missedRun(c, now); ok && !deref(c.Spec.Suspend) {
		run := true
		if len(active) > 0 {
			switch c.Spec.ConcurrencyPolicy {
			case batchv1.ForbidConcurrent:
				m.rec.Normal(c, "JobAlreadyActive", "Not starting job because prior execution is running and concurrency policy is Forbid")
				run = false
			case batchv1.ReplaceConcurrent:
				for _, j := range active {
					m.remove(j)
				}
				active = nil
			}
		}
		if run {
			j := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("%s-%d", c.Name, due.Unix()/60), Namespace: c.Namespace,
					Labels: maps.Clone(c.Spec.JobTemplate.Labels), Annotations: maps.Clone(c.Spec.JobTemplate.Annotations), OwnerReferences: ownerRef(c),
				},
				Spec: *c.Spec.JobTemplate.Spec.DeepCopy(),
			}
			if j.Annotations == nil {
				j.Annotations = map[string]string{}
			}
			j.Annotations[batchv1.CronJobScheduledTimestampAnnotation] = due.Format(time.RFC3339)
			if created, err := create(m, j); err == nil {
				m.rec.Normal(c, "SuccessfulCreate", "Created job %s", created.Name)
				active = append(active, created)
			}
			at := metav1.NewTime(due)
			st.LastScheduleTime = &at
		}
	}
	st.Active = nil
	for _, j := range active {
		st.Active = append(st.Active, corev1.ObjectReference{Kind: "Job", APIVersion: "batch/v1", Namespace: j.Namespace, Name: j.Name, UID: j.UID, ResourceVersion: j.ResourceVersion})
	}
	dcte.UpdateObj(m.Store, c, func(o *batchv1.CronJob) error {
		if o.UID == c.UID {
			o.Status = *st
		}
		return nil
	})
}

// missedRun returns the latest time the CronJob should have run but has not.
func missedRun(c *batchv1.CronJob, now time.Time) (time.Time, bool) {
	sched, err := revresipa.ParseSchedule(c)
	if err != nil {
		return time.Time{}, false
	}
	from := c.CreationTimestamp.Time
	if t := c.Status.LastScheduleTime; t != nil {
		from = t.Time
	}
	if d := c.Spec.StartingDeadlineSeconds; d != nil {
		if e := now.Add(-time.Duration(*d) * time.Second); e.After(from) {
			from = e
		}
	}
	var due time.Time
	for t := sched.Next(from); !t.IsZero() && !t.After(now); t = sched.Next(t) {
		due = t
	}
	return due, !due.IsZero()
}
