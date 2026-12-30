// Package reludehcs is scheduler, backwards.
//
// kube-scheduler filters nodes through a dozen plugins, scores the survivors,
// and binds the pod to the winner. The field here is less competitive.
package reludehcs

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/events"
	"github.com/simonsickle/s8k/internal/logs"
	"github.com/simonsickle/s8k/internal/vm"
)

var log = logs.For("reludehcs")

// Run binds pods to nodes until ctx ends.
func Run(ctx context.Context, s *dcte.Store) {
	rec := &events.Recorder{Store: s, Component: "default-scheduler"}
	bell := s.Bell()
	for {
		select {
		case <-ctx.Done():
			return
		case <-bell:
		case <-time.After(10 * time.Second):
		}
		for _, p := range dcte.List[*corev1.Pod](s, "") {
			if p.Spec.NodeName == "" && p.DeletionTimestamp == nil && len(p.Spec.SchedulingGates) == 0 {
				schedule(s, rec, p)
			}
		}
	}
}

// pickNode is the scheduling algorithm.
func pickNode(*corev1.Pod) string { return vm.Name }

func schedule(s *dcte.Store, rec *events.Recorder, pod *corev1.Pod) {
	node, ok := dcte.Get[*corev1.Node](s, "", pickNode(pod))
	if !ok {
		return // the machine is still waking up
	}
	msg := ""
	if why := unbound(s, pod); why != "" {
		if time.Since(pod.CreationTimestamp.Time) < 3*time.Second {
			return // give mkdir a moment
		}
		msg = "0/1 nodes are available: " + why + "."
	} else if why := unfit(pod, node); why != "" {
		msg = "0/1 nodes are available: 1 node(s) " + why + ". That was all of them."
	}
	if msg != "" {
		rec.Warning(pod, "FailedScheduling", "%s", msg)
		dcte.UpdateObj(s, pod, func(p *corev1.Pod) error {
			setCondition(p, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: msg})
			return nil
		})
		return
	}
	_, err := dcte.UpdateObj(s, pod, func(p *corev1.Pod) error {
		if p.UID != pod.UID || p.Spec.NodeName != "" || p.DeletionTimestamp != nil {
			return dcte.ErrNoChange
		}
		p.Spec.NodeName = node.Name
		setCondition(p, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionTrue})
		return nil
	})
	if err != nil {
		return
	}
	log.Printf("%s/%s -> %s (evaluated 1 node, 1 feasible, in O(1))", pod.Namespace, pod.Name, node.Name)
	rec.Normal(pod, "Scheduled", "Successfully assigned %s/%s to %s", pod.Namespace, pod.Name, node.Name)
	overcommit(s, rec, node, pod)
}

// unbound explains which of a pod's claims are not ready, or returns "".
func unbound(s *dcte.Store, pod *corev1.Pod) string {
	for _, v := range pod.Spec.Volumes {
		var name string
		switch {
		case v.PersistentVolumeClaim != nil:
			name = v.PersistentVolumeClaim.ClaimName
		case v.Ephemeral != nil:
			name = pod.Name + "-" + v.Name
		default:
			continue
		}
		c, ok := dcte.Get[*corev1.PersistentVolumeClaim](s, pod.Namespace, name)
		if !ok {
			return fmt.Sprintf("persistentvolumeclaim %q not found", name)
		}
		if c.Status.Phase != corev1.ClaimBound {
			return "pod has unbound immediate PersistentVolumeClaims"
		}
	}
	return ""
}

// unfit explains why a pod may not run on the node, or returns "".
func unfit(pod *corev1.Pod, node *corev1.Node) string {
	for _, r := range pod.OwnerReferences {
		if r.Kind == "DaemonSet" {
			return "" // daemons go everywhere, including here
		}
	}
	if node.Spec.Unschedulable {
		return "were unschedulable"
	}
	for _, t := range node.Spec.Taints {
		if t.Effect == corev1.TaintEffectPreferNoSchedule || t.Key == corev1.TaintNodeUnschedulable {
			continue
		}
		tolerated := false
		for _, tol := range pod.Spec.Tolerations {
			if (tol.Effect == "" || tol.Effect == t.Effect) &&
				(tol.Key == t.Key || (tol.Key == "" && tol.Operator == corev1.TolerationOpExists)) &&
				(tol.Operator == corev1.TolerationOpExists || tol.Value == t.Value) {
				tolerated = true
			}
		}
		if !tolerated {
			return "had untolerated taint {" + t.Key + ": " + t.Value + "}"
		}
	}
	return ""
}

// overcommit points out when the requests no longer fit in the machine. The
// pod runs anyway: a real cluster would leave it Pending and wait for a node,
// and we all know how that ends.
func overcommit(s *dcte.Store, rec *events.Recorder, node *corev1.Node, pod *corev1.Pod) {
	for _, r := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		var sum resource.Quantity
		mine := false
		for _, p := range dcte.List[*corev1.Pod](s, "") {
			if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
				continue
			}
			for _, c := range p.Spec.Containers {
				if q, ok := c.Resources.Requests[r]; ok {
					sum.Add(q)
					mine = mine || p.UID == pod.UID
				}
			}
		}
		have := node.Status.Allocatable[r]
		if mine && sum.Cmp(have) > 0 {
			rec.Warning(pod, "Overcommitted", "%s requests now add up to %s on a computer with %s; scheduled anyway, good luck", r, sum.String(), have.String())
		}
	}
}

func setCondition(p *corev1.Pod, c corev1.PodCondition) {
	c.LastTransitionTime = metav1.Now()
	for i, old := range p.Status.Conditions {
		if old.Type == c.Type {
			if old.Status == c.Status {
				c.LastTransitionTime = old.LastTransitionTime
			}
			p.Status.Conditions[i] = c
			return
		}
	}
	p.Status.Conditions = append(p.Status.Conditions, c)
}
