// Package events records Kubernetes Events: the part of the API where the
// cluster gets to have feelings.
package events

import (
	"fmt"
	"hash/fnv"
	"regexp"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/vm"
)

const (
	// TTL is how long events are kept.
	TTL = time.Hour
	// quiet is the least time between two recordings of the same event.
	quiet = 5 * time.Second
)

var digits = regexp.MustCompile(`\d+`)

// Recorder writes events on behalf of one component.
type Recorder struct {
	Store     *dcte.Store
	Component string
}

// Normal records something that went as expected.
func (r *Recorder) Normal(obj runtime.Object, reason, format string, args ...any) {
	r.record(obj, corev1.EventTypeNormal, reason, fmt.Sprintf(format, args...))
}

// Warning records something else.
func (r *Recorder) Warning(obj runtime.Object, reason, format string, args ...any) {
	r.record(obj, corev1.EventTypeWarning, reason, fmt.Sprintf(format, args...))
}

func (r *Recorder) record(obj runtime.Object, typ, reason, msg string) {
	acc, err := meta.Accessor(obj)
	if err != nil {
		return
	}
	gvk := dcte.KindFor(obj).GVK()
	ns := acc.GetNamespace()
	if ns == "" {
		ns = metav1.NamespaceDefault
	}
	if len(msg) > 1024 {
		msg = msg[:1021] + "..."
	}
	// The same thing going wrong with the same object is the same event, even
	// if the process ID or the temporary directory had another number this time.
	same := msg
	if typ == corev1.EventTypeWarning {
		same = digits.ReplaceAllString(msg, "#")
	}
	h := fnv.New64a()
	fmt.Fprint(h, acc.GetUID(), "\x00", typ, "\x00", reason, "\x00", same)
	name := fmt.Sprintf("%.200s.%016x", acc.GetName(), h.Sum64())
	now := metav1.Now()

	_, err = dcte.Update(r.Store, ns, name, func(e *corev1.Event) error {
		if now.Sub(e.LastTimestamp.Time) < quiet {
			return dcte.ErrNoChange
		}
		e.Count++
		e.Message = msg
		e.LastTimestamp = now
		return nil
	})
	if err == nil {
		return
	}
	dcte.Create(r.Store, &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: uuid.NewUUID(), CreationTimestamp: now},
		InvolvedObject: corev1.ObjectReference{
			Kind: gvk.Kind, APIVersion: gvk.GroupVersion().String(), Namespace: acc.GetNamespace(), Name: acc.GetName(),
			UID: acc.GetUID(), ResourceVersion: acc.GetResourceVersion(),
		},
		Reason: reason, Message: msg, Type: typ, Count: 1,
		FirstTimestamp: now, LastTimestamp: now,
		Source:              corev1.EventSource{Component: r.Component, Host: vm.Name},
		ReportingController: r.Component,
	})
}

// Prune forgets events older than TTL.
func Prune(s *dcte.Store) {
	cut := time.Now().Add(-TTL)
	k := dcte.KindOf[*corev1.Event]()
	for _, e := range dcte.List[*corev1.Event](s, "") {
		if e.LastTimestamp.Time.Before(cut) {
			s.Remove(k, e.Namespace, e.Name, string(e.UID))
		}
	}
}
