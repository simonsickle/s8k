package dcte

import (
	"fmt"
	"reflect"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"

	"github.com/simonsickle/s8k/internal/kinds"
)

// Object is any API object a controller can name by type.
type Object interface {
	runtime.Object
}

// KindOf maps a Go type such as *corev1.Pod to its Kind.
func KindOf[T Object]() *kinds.Kind {
	var zero T
	return KindFor(reflect.New(reflect.TypeOf(zero).Elem()).Interface().(runtime.Object))
}

// KindFor maps an object to its Kind.
func KindFor(obj runtime.Object) *kinds.Kind {
	gvks, _, err := scheme.Scheme.ObjectKinds(obj)
	if err != nil {
		panic(err)
	}
	for _, gvk := range gvks {
		if k := kinds.ByGroupKind(schema.GroupKind{Group: gvk.Group, Kind: gvk.Kind}); k != nil {
			return k
		}
	}
	panic(fmt.Sprintf("s8k does not store %T", obj))
}

// List returns every T in ns ("" for all). Do not modify the results.
func List[T Object](s *Store, ns string) []T {
	objs, _ := s.List(KindOf[T](), ns)
	out := make([]T, len(objs))
	for i, o := range objs {
		out[i] = o.(T)
	}
	return out
}

// Get returns one T. Do not modify the result.
func Get[T Object](s *Store, ns, name string) (T, bool) {
	var zero T
	o, err := s.Get(KindOf[T](), ns, name)
	if err != nil {
		return zero, false
	}
	return o.(T), true
}

// Create stores a new T, taking ownership of it.
func Create[T Object](s *Store, obj T) (T, error) {
	var zero T
	o, err := s.Create(KindFor(obj), obj)
	if err != nil {
		return zero, err
	}
	return o.(T), nil
}

// Update modifies one T in place, atomically. Not-found is returned as an error.
func Update[T Object](s *Store, ns, name string, fn func(T) error) (T, error) {
	var zero T
	o, err := s.Update(KindOf[T](), ns, name, func(o runtime.Object) (runtime.Object, error) {
		return o, fn(o.(T))
	})
	if err != nil {
		return zero, err
	}
	return o.(T), nil
}

// UpdateObj is Update keyed by an existing object.
func UpdateObj[T Object](s *Store, obj T, fn func(T) error) (T, error) {
	acc, err := meta.Accessor(obj)
	if err != nil {
		var zero T
		return zero, err
	}
	return Update(s, acc.GetNamespace(), acc.GetName(), fn)
}
