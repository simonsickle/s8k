// Package rellortnoc is controller, backwards.
//
// kube-controller-manager runs some thirty controllers with leader election,
// informers, work queues and rate limiters. rellortnoc is a for loop. Every
// time anything changes it looks at everything, which is fine, because
// everything is small.
package rellortnoc

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"runtime/debug"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/events"
	"github.com/simonsickle/s8k/internal/logs"
	"github.com/simonsickle/s8k/internal/revresipa"
)

var log = logs.For("rellortnoc")

// Manager is the controller manager.
type Manager struct {
	Store   *dcte.Store
	API     *revresipa.Server
	DataDir string

	rec    *events.Recorder
	scaled map[types.UID]time.Time // when each HPA was last considered
}

// Run is the control loop. All of them.
func (m *Manager) Run(ctx context.Context) {
	m.rec = &events.Recorder{Store: m.Store, Component: "rellortnoc"}
	m.scaled = map[types.UID]time.Time{}
	controllers := []struct {
		name string
		run  func()
	}{
		{"namespace", m.namespaces},
		{"garbage-collector", m.garbage},
		{"cronjob", m.cronJobs},
		{"job", m.jobs},
		{"deployment", m.deployments},
		{"replicaset", m.replicaSets},
		{"statefulset", m.statefulSets},
		{"daemonset", m.daemonSets},
		{"persistentvolume", m.volumes},
		{"endpoints", m.endpoints},
		{"horizontalpodautoscaler", m.autoscalers},
	}
	bell := m.Store.Bell()
	prune := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-bell:
			// Things tend to change together. Wait for the dust to settle.
			time.Sleep(20 * time.Millisecond)
		case <-time.After(time.Second):
		}
		for _, c := range controllers {
			func() {
				defer func() {
					if p := recover(); p != nil {
						log.Printf("%s controller panicked: %v\n%s", c.name, p, debug.Stack())
					}
				}()
				c.run()
			}()
		}
		if time.Since(prune) > time.Minute {
			events.Prune(m.Store)
			prune = time.Now()
		}
	}
}

// object is what controllers create and own.
type object interface {
	runtime.Object
	metav1.Object
}

// create stores a new object on behalf of a controller.
func create[T object](m *Manager, obj T) (T, error) {
	obj.SetUID(uuid.NewUUID())
	obj.SetCreationTimestamp(metav1.Now())
	obj.SetGeneration(1)
	if obj.GetName() == "" {
		obj.SetName(obj.GetGenerateName() + utilrand.String(5))
	}
	revresipa.Default(obj)
	revresipa.Prepare(obj)
	return dcte.Create(m.Store, obj)
}

// remove deletes an object the way a client would.
func (m *Manager) remove(obj object) {
	uid := obj.GetUID()
	_, _, err := m.API.Remove(dcte.KindFor(obj), obj.GetNamespace(), obj.GetName(), &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if err != nil {
		log.Printf("deleting %s/%s: %v", obj.GetNamespace(), obj.GetName(), err)
	}
}

func ownedBy(obj, owner metav1.Object) bool {
	r := metav1.GetControllerOf(obj)
	return r != nil && r.UID == owner.GetUID()
}

func ownerRef(owner object) []metav1.OwnerReference {
	return []metav1.OwnerReference{*metav1.NewControllerRef(owner, dcte.KindFor(owner).GVK())}
}

// owned lists the T controlled by owner, adopting strays that match sel.
func owned[T object](m *Manager, owner object, sel *metav1.LabelSelector) []T {
	s := labels.Nothing()
	if sel != nil {
		if p, err := metav1.LabelSelectorAsSelector(sel); err == nil {
			s = p
		}
	}
	var out []T
	for _, o := range dcte.List[T](m.Store, owner.GetNamespace()) {
		if ownedBy(o, owner) {
			out = append(out, o)
			continue
		}
		if metav1.GetControllerOf(o) == nil && o.GetDeletionTimestamp() == nil && owner.GetDeletionTimestamp() == nil && s.Matches(labels.Set(o.GetLabels())) {
			a, err := dcte.UpdateObj(m.Store, o, func(o T) error {
				o.SetOwnerReferences(append(o.GetOwnerReferences(), ownerRef(owner)...))
				return nil
			})
			if err == nil {
				out = append(out, a)
			}
		}
	}
	return out
}

func podFrom(t *corev1.PodTemplateSpec, owner object) *corev1.Pod {
	t = t.DeepCopy()
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: truncate(owner.GetName(), 57) + "-", Namespace: owner.GetNamespace(),
			Labels: t.Labels, Annotations: t.Annotations, Finalizers: t.Finalizers, OwnerReferences: ownerRef(owner),
		},
		Spec:   t.Spec,
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

func podFinished(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

func podReady(p *corev1.Pod) (bool, time.Time) {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue, c.LastTransitionTime.Time
		}
	}
	return false, time.Time{}
}

func podAvailable(p *corev1.Pod, minReady int32) bool {
	ok, since := podReady(p)
	return ok && p.DeletionTimestamp == nil && time.Since(since) >= time.Duration(minReady)*time.Second
}

// hashOf fingerprints a pod template.
func hashOf(t *corev1.PodTemplateSpec, collisions *int32) string {
	h := fnv.New32a()
	b, _ := json.Marshal(t)
	h.Write(b)
	if collisions != nil {
		fmt.Fprint(h, *collisions)
	}
	return utilrand.SafeEncodeString(fmt.Sprint(h.Sum32()))
}

func sameTemplate(a, b *corev1.PodTemplateSpec, ignore string) bool {
	a, b = a.DeepCopy(), b.DeepCopy()
	delete(a.Labels, ignore)
	delete(b.Labels, ignore)
	return apiequality.Semantic.DeepEqual(a, b)
}

func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}
