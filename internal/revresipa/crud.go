package revresipa

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/yaml"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/kinds"
	"github.com/simonsickle/s8k/internal/vm"
)

type object = runtime.Object

// maxBody matches the limit kube-apiserver puts on request bodies.
const maxBody = 3 << 20

// request is one API call being handled.
type request struct {
	s    *Server
	w    http.ResponseWriter
	r    *http.Request
	k    *kinds.Kind
	ns   string
	name string
	sub  string
	q    url.Values

	warned map[string]bool
}

func (q *request) warn(msg string) {
	if q.warned[msg] {
		return
	}
	if q.warned == nil {
		q.warned = map[string]bool{}
	}
	q.warned[msg] = true
	addWarning(q.w, msg)
}

func (q *request) fail(err error) { writeError(q.w, err) }

func (q *request) dryRun() bool { return len(q.q["dryRun"]) > 0 }

var (
	strictCodecs  = serializer.NewCodecFactory(scheme.Scheme, serializer.EnableStrict)
	lenientDecode = scheme.Codecs.UniversalDeserializer()
	strictDecode  = strictCodecs.UniversalDeserializer()
)

func readBody(r *http.Request) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		return nil, apierrors.NewBadRequest(err.Error())
	}
	if len(b) > maxBody {
		return nil, apierrors.NewRequestEntityTooLargeError(fmt.Sprintf("limit is %d", maxBody))
	}
	return b, nil
}

func decodeInto(r *http.Request, into object) error {
	b, err := readBody(r)
	if err != nil {
		return err
	}
	if len(b) == 0 {
		return nil
	}
	if _, _, err := lenientDecode.Decode(b, nil, into); err != nil {
		return apierrors.NewBadRequest(err.Error())
	}
	return nil
}

// decode turns a request body into a typed object of the request's kind,
// honouring the fieldValidation parameter.
func (q *request) decode(b []byte) (object, error) {
	gvk := q.k.GVK()
	obj, got, err := lenientDecode.Decode(b, &gvk, nil)
	if err != nil {
		return nil, apierrors.NewBadRequest(err.Error())
	}
	if *got != gvk {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("the API version or kind in the data (%s) does not match the expected one (%s)", got, gvk))
	}
	if v := q.q.Get("fieldValidation"); v != "Ignore" {
		if _, _, err := strictDecode.Decode(b, &gvk, nil); err != nil && runtime.IsStrictDecodingError(err) {
			if v == "Strict" {
				return nil, apierrors.NewBadRequest(fmt.Sprintf("%s in version %q cannot be handled as a %s: %v", q.k.Kind, q.k.Version, q.k.Kind, err))
			}
			if sde, ok := runtime.AsStrictDecodingError(err); ok {
				for _, e := range sde.Errors() {
					q.warn(e.Error())
				}
			}
		}
	}
	obj.GetObjectKind().SetGroupVersionKind(gvk)
	return obj, nil
}

// ---- reading ----

type filter struct {
	labels labels.Selector
	fields fields.Selector
}

func (q *request) filter() (filter, error) {
	f := filter{labels.Everything(), fields.Everything()}
	var err error
	if v := q.q.Get("labelSelector"); v != "" {
		if f.labels, err = labels.Parse(v); err != nil {
			return f, apierrors.NewBadRequest(err.Error())
		}
	}
	if v := q.q.Get("fieldSelector"); v != "" {
		if f.fields, err = fields.ParseSelector(v); err != nil {
			return f, apierrors.NewBadRequest(err.Error())
		}
	}
	if q.name != "" {
		f.fields = fields.AndSelectors(f.fields, fields.OneTermEqualSelector("metadata.name", q.name))
	}
	return f, nil
}

func (f filter) match(obj object) bool {
	if obj == nil {
		return false
	}
	acc, err := meta.Accessor(obj)
	if err != nil || !f.labels.Matches(labels.Set(acc.GetLabels())) {
		return false
	}
	reqs := f.fields.Requirements()
	if len(reqs) == 0 {
		return true
	}
	set := fields.Set{}
	var tree map[string]any
	for _, r := range reqs {
		switch r.Field {
		case "metadata.name":
			set[r.Field] = acc.GetName()
		case "metadata.namespace":
			set[r.Field] = acc.GetNamespace()
		default:
			// Any field is selectable. Indexes are for people with data.
			if tree == nil {
				if tree, err = runtime.DefaultUnstructuredConverter.ToUnstructured(obj); err != nil {
					return false
				}
			}
			var cur any = tree
			for _, seg := range strings.Split(r.Field, ".") {
				m, _ := cur.(map[string]any)
				cur = m[seg]
			}
			if cur != nil {
				set[r.Field] = fmt.Sprint(cur)
			}
		}
	}
	return f.fields.Matches(set)
}

func (q *request) get() {
	obj, err := q.s.Store.Get(q.k, q.ns, q.name)
	if err != nil {
		q.fail(err)
		return
	}
	q.respond(http.StatusOK, obj)
}

func (q *request) list() {
	f, err := q.filter()
	if err != nil {
		q.fail(err)
		return
	}
	objs, rv := q.s.Store.List(q.k, q.ns)
	out := make([]object, 0, len(objs))
	for _, o := range objs {
		if f.match(o) {
			out = append(out, o)
		}
	}
	q.respondList(out, rv)
}

// watch streams changes until the client gets bored.
func (q *request) watch() {
	f, err := q.filter()
	if err != nil {
		q.fail(err)
		return
	}
	var rv uint64
	if v := q.q.Get("resourceVersion"); v != "" {
		if rv, err = strconv.ParseUint(v, 10, 64); err != nil {
			q.fail(apierrors.NewBadRequest("invalid resourceVersion " + v))
			return
		}
	}
	sendInitial := isTrue(q.q.Get("sendInitialEvents"))
	if sendInitial {
		rv = 0
	}
	wt, initial, at, err := q.s.Store.Watch(q.k, q.ns, rv)
	if err != nil {
		q.fail(err)
		return
	}
	defer wt.Stop()

	q.w.Header().Set("Content-Type", "application/json")
	q.w.WriteHeader(http.StatusOK)
	flush := func() {
		if fl, ok := q.w.(http.Flusher); ok {
			fl.Flush()
		}
	}
	flush()
	enc := json.NewEncoder(q.w)
	send := func(t watch.EventType, obj object) bool {
		return enc.Encode(map[string]any{"type": t, "object": q.render(obj)}) == nil
	}
	for _, o := range initial {
		if f.match(o) && !send(watch.Added, o) {
			return
		}
	}
	if sendInitial {
		bm := q.zero()
		acc, _ := meta.Accessor(bm)
		acc.SetResourceVersion(strconv.FormatUint(at, 10))
		acc.SetAnnotations(map[string]string{metav1.InitialEventsAnnotationKey: "true"})
		if enc.Encode(map[string]any{"type": watch.Bookmark, "object": bm}) != nil {
			return
		}
	}
	flush()

	timeout := 30 * time.Minute
	if n, err := strconv.Atoi(q.q.Get("timeoutSeconds")); err == nil && n > 0 {
		timeout = time.Duration(n) * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-q.r.Context().Done():
			return
		case <-timer.C:
			return
		case ev, ok := <-wt.Events():
			if !ok {
				return
			}
			now, was := f.match(ev.Obj), f.match(ev.Old)
			t := ev.Type
			switch {
			case t == watch.Modified && now && !was:
				t = watch.Added
			case t == watch.Modified && !now && was:
				t = watch.Deleted
			case t == watch.Deleted && was:
			case !now:
				continue
			}
			if !send(t, ev.Obj) {
				return
			}
			flush()
		}
	}
}

func (q *request) zero() object {
	obj, err := scheme.Scheme.New(q.k.GVK())
	if err != nil {
		panic(err)
	}
	obj.GetObjectKind().SetGroupVersionKind(q.k.GVK())
	return obj
}

// ---- writing ----

func (q *request) create() {
	b, err := readBody(q.r)
	if err != nil {
		q.fail(err)
		return
	}
	obj, err := q.decode(b)
	if err != nil {
		q.fail(err)
		return
	}
	out, err := q.createObj(obj)
	if err != nil {
		q.fail(err)
		return
	}
	q.respond(http.StatusCreated, out)
}

func (q *request) createObj(obj object) (object, error) {
	if q.k.Kind == "Node" {
		return nil, apierrors.NewForbidden(q.k.GR(), "", errors.New("the cluster is full (1/1 nodes)"))
	}
	acc, err := meta.Accessor(obj)
	if err != nil {
		return nil, apierrors.NewBadRequest(err.Error())
	}
	if err := q.setNamespace(acc); err != nil {
		return nil, err
	}
	generated := acc.GetName() == "" && acc.GetGenerateName() != ""
	acc.SetUID(uuid.NewUUID())
	acc.SetCreationTimestamp(metav1.Now())
	acc.SetDeletionTimestamp(nil)
	acc.SetDeletionGracePeriodSeconds(nil)
	acc.SetResourceVersion("")
	acc.SetSelfLink("")
	acc.SetManagedFields(nil)
	acc.SetGeneration(0)
	if part(obj, "Spec").IsValid() {
		acc.SetGeneration(1)
	}
	if st := part(obj, "Status"); st.IsValid() {
		st.SetZero()
	}
	Default(obj)

	q.s.createMu.Lock()
	defer q.s.createMu.Unlock()
	for try := 0; ; try++ {
		if generated {
			acc.SetName(acc.GetGenerateName() + utilrand.String(5))
		}
		Prepare(obj)
		if svc, ok := obj.(*corev1.Service); ok {
			if err := q.s.allocateService(svc, nil); err != nil {
				return nil, err
			}
		}
		if try == 0 {
			admit(q.k, obj, nil, q.warn)
		}
		if errs := validate(q.k, obj, nil); len(errs) > 0 {
			return nil, apierrors.NewInvalid(q.k.GVK().GroupKind(), acc.GetName(), errs)
		}
		if q.dryRun() {
			if _, err := q.s.Store.Get(q.k, acc.GetNamespace(), acc.GetName()); err == nil {
				return nil, apierrors.NewAlreadyExists(q.k.GR(), acc.GetName())
			}
			return obj, nil
		}
		out, err := q.s.Store.Create(q.k, obj)
		if generated && apierrors.IsAlreadyExists(err) && try < 8 {
			continue
		}
		if err != nil {
			return nil, err
		}
		return out, q.s.Store.Sync()
	}
}

func (q *request) setNamespace(acc metav1.Object) error {
	if !q.k.Namespaced {
		acc.SetNamespace("")
		return nil
	}
	if q.ns == "" {
		q.ns = metav1.NamespaceDefault
	}
	if acc.GetNamespace() == "" {
		acc.SetNamespace(q.ns)
	}
	if acc.GetNamespace() != q.ns {
		return apierrors.NewBadRequest(fmt.Sprintf("the namespace of the provided object does not match the namespace sent on the request (%s != %s)", acc.GetNamespace(), q.ns))
	}
	ns, ok := dcte.Get[*corev1.Namespace](q.s.Store, "", q.ns)
	if !ok {
		return apierrors.NewNotFound(corev1.Resource("namespaces"), q.ns)
	}
	if ns.DeletionTimestamp != nil {
		return apierrors.NewForbidden(q.k.GR(), acc.GetName(), fmt.Errorf("unable to create new content in namespace %s because it is being terminated", q.ns))
	}
	return nil
}

// part returns a settable view of a top-level struct field, or a zero Value.
func part(obj object, name string) reflect.Value {
	return reflect.ValueOf(obj).Elem().FieldByName(name)
}

// errRace means a controller got to the object between our read and our write.
var errRace = errors.New("lost a race against a goroutine in the same process")

// change is the read-modify-write path shared by PUT, PATCH and /scale.
// fn receives a copy of the live object and returns the desired one.
func (q *request) change(sub string, fn func(cur object) (object, error)) (object, error) {
	q.s.createMu.Lock()
	defer q.s.createMu.Unlock()
	for {
		live, err := q.s.Store.Get(q.k, q.ns, q.name)
		if err != nil {
			return nil, err
		}
		obj, err := fn(live.DeepCopyObject())
		if err != nil {
			return nil, err
		}
		if err := q.prepareUpdate(sub, obj, live); err != nil {
			return nil, err
		}
		if q.dryRun() {
			return obj, nil
		}
		liveAcc, _ := meta.Accessor(live)
		out, err := q.s.Store.Update(q.k, q.ns, q.name, func(cur object) (object, error) {
			if acc, _ := meta.Accessor(cur); acc.GetResourceVersion() != liveAcc.GetResourceVersion() {
				return nil, errRace
			}
			return obj, nil
		})
		if errors.Is(err, errRace) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return out, q.s.Store.Sync()
	}
}

// prepareUpdate checks obj against the live object it is about to replace, and
// carries over everything a client is not allowed to change.
func (q *request) prepareUpdate(sub string, obj, live object) error {
	acc, err := meta.Accessor(obj)
	if err != nil {
		return err
	}
	liveAcc, err := meta.Accessor(live)
	if err != nil {
		return err
	}
	if n := acc.GetName(); n != "" && n != q.name {
		return apierrors.NewBadRequest(fmt.Sprintf("the name of the object (%s) does not match the name on the URL (%s)", n, q.name))
	}
	if rv := acc.GetResourceVersion(); rv != "" && rv != liveAcc.GetResourceVersion() {
		return apierrors.NewConflict(q.k.GR(), q.name, errors.New("the object has been modified; please apply your changes to the latest version and try again"))
	}
	if uid := acc.GetUID(); uid != "" && uid != liveAcc.GetUID() {
		return apierrors.NewConflict(q.k.GR(), q.name, fmt.Errorf("Precondition failed: UID in precondition: %v, UID in object meta: %v", uid, liveAcc.GetUID()))
	}
	was := live.DeepCopyObject()
	if sub == "status" { // only the status changes
		status := reflect.ValueOf(part(obj, "Status").Interface())
		reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(was).Elem())
		part(obj, "Status").Set(status)
		return nil
	}
	if q.k.Status {
		part(obj, "Status").Set(part(was, "Status"))
	}
	acc.SetName(q.name)
	acc.SetNamespace(liveAcc.GetNamespace())
	acc.SetUID(liveAcc.GetUID())
	acc.SetCreationTimestamp(liveAcc.GetCreationTimestamp())
	acc.SetDeletionTimestamp(liveAcc.GetDeletionTimestamp())
	acc.SetDeletionGracePeriodSeconds(liveAcc.GetDeletionGracePeriodSeconds())
	acc.SetManagedFields(nil)
	acc.SetSelfLink("")
	Default(obj)
	if svc, ok := obj.(*corev1.Service); ok {
		if err := q.s.allocateService(svc, live.(*corev1.Service)); err != nil {
			return err
		}
	}
	admit(q.k, obj, live, q.warn)
	if errs := validate(q.k, obj, live); len(errs) > 0 {
		return apierrors.NewInvalid(q.k.GVK().GroupKind(), q.name, errs)
	}
	acc.SetGeneration(liveAcc.GetGeneration())
	if sp := part(obj, "Spec"); sp.IsValid() && !apiequality.Semantic.DeepEqual(sp.Interface(), part(live, "Spec").Interface()) {
		acc.SetGeneration(liveAcc.GetGeneration() + 1)
	}
	return nil
}

func (q *request) update(sub string) {
	b, err := readBody(q.r)
	if err != nil {
		q.fail(err)
		return
	}
	obj, err := q.decode(b)
	if err != nil {
		q.fail(err)
		return
	}
	out, err := q.change(sub, func(object) (object, error) { return obj.DeepCopyObject(), nil })
	if err != nil {
		q.fail(err)
		return
	}
	q.respond(http.StatusOK, out)
}

func (q *request) patch(sub string) {
	b, err := readBody(q.r)
	if err != nil {
		q.fail(err)
		return
	}
	ct, _, _ := strings.Cut(q.r.Header.Get("Content-Type"), ";")
	if types.PatchType(ct) == types.ApplyYAMLPatchType {
		q.apply(sub, b)
		return
	}
	out, err := q.change(sub, func(cur object) (object, error) { return q.patched(cur, types.PatchType(ct), b) })
	if err != nil {
		q.fail(err)
		return
	}
	q.respond(http.StatusOK, out)
}

func (q *request) patched(cur object, t types.PatchType, patch []byte) (object, error) {
	orig, err := json.Marshal(cur)
	if err != nil {
		return nil, err
	}
	var res []byte
	switch t {
	case types.StrategicMergePatchType:
		res, err = strategicpatch.StrategicMergePatch(orig, patch, cur)
	case types.MergePatchType:
		res, err = jsonpatch.MergePatch(orig, patch)
	case types.JSONPatchType:
		var p jsonpatch.Patch
		if p, err = jsonpatch.DecodePatch(patch); err == nil {
			res, err = p.Apply(orig)
		}
	default:
		return nil, apierrors.NewGenericServerResponse(http.StatusUnsupportedMediaType, "patch", q.k.GR(), q.name, "unsupported patch type "+string(t), 0, false)
	}
	if err != nil {
		return nil, apierrors.NewBadRequest(err.Error())
	}
	return q.decode(res)
}

// apply is server-side apply, minus the part where fields have owners. You own
// all the fields. There is nobody else.
func (q *request) apply(sub string, b []byte) {
	js, err := yaml.YAMLToJSON(b)
	if err != nil {
		q.fail(apierrors.NewBadRequest(err.Error()))
		return
	}
	out, err := q.change(sub, func(cur object) (object, error) {
		return q.patched(cur, types.StrategicMergePatchType, js)
	})
	if apierrors.IsNotFound(err) && sub == "" {
		var obj object
		if obj, err = q.decode(js); err == nil {
			out, err = q.createObj(obj)
			if err == nil {
				q.respond(http.StatusCreated, out)
				return
			}
		}
	}
	if err != nil {
		q.fail(err)
		return
	}
	q.respond(http.StatusOK, out)
}

// ---- deleting ----

func (q *request) deleteOptions() (*metav1.DeleteOptions, error) {
	opts := &metav1.DeleteOptions{}
	b, err := readBody(q.r)
	if err != nil {
		return nil, err
	}
	if len(b) > 0 {
		gvk := corev1.SchemeGroupVersion.WithKind("DeleteOptions")
		if _, _, err := lenientDecode.Decode(b, &gvk, opts); err != nil {
			return nil, apierrors.NewBadRequest(err.Error())
		}
	}
	if v := q.q.Get("gracePeriodSeconds"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, apierrors.NewBadRequest(err.Error())
		}
		opts.GracePeriodSeconds = &n
	}
	if v := q.q.Get("propagationPolicy"); v != "" {
		p := metav1.DeletionPropagation(v)
		opts.PropagationPolicy = &p
	}
	if q.dryRun() {
		opts.DryRun = []string{"All"}
	}
	return opts, nil
}

func (q *request) delete() {
	opts, err := q.deleteOptions()
	if err != nil {
		q.fail(err)
		return
	}
	obj, gone, err := q.s.Remove(q.k, q.ns, q.name, opts)
	if err != nil {
		q.fail(err)
		return
	}
	if !gone {
		q.respond(http.StatusOK, obj)
		return
	}
	acc, _ := meta.Accessor(obj)
	writeJSON(q.w, http.StatusOK, &metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusSuccess,
		Details: &metav1.StatusDetails{Name: q.name, Group: q.k.Group, Kind: q.k.Plural, UID: acc.GetUID()},
	})
}

func (q *request) deleteCollection() {
	f, err := q.filter()
	if err != nil {
		q.fail(err)
		return
	}
	opts, err := q.deleteOptions()
	if err != nil {
		q.fail(err)
		return
	}
	objs, rv := q.s.Store.List(q.k, q.ns)
	var out []object
	for _, o := range objs {
		if !f.match(o) {
			continue
		}
		acc, _ := meta.Accessor(o)
		if _, _, err := q.s.Remove(q.k, acc.GetNamespace(), acc.GetName(), opts); err != nil && !apierrors.IsNotFound(err) {
			q.fail(err)
			return
		}
		out = append(out, o)
	}
	q.respondList(out, rv)
}

// Remove deletes an object, or starts deleting it if that takes a while.
func (s *Server) Remove(k *kinds.Kind, ns, name string, opts *metav1.DeleteOptions) (obj object, gone bool, err error) {
	cur, err := s.Store.Get(k, ns, name)
	if err != nil {
		return nil, false, err
	}
	acc, _ := meta.Accessor(cur)
	if p := opts.Preconditions; p != nil {
		if p.UID != nil && *p.UID != acc.GetUID() {
			return nil, false, apierrors.NewConflict(k.GR(), name, fmt.Errorf("Precondition failed: UID in precondition: %v, UID in object meta: %v", *p.UID, acc.GetUID()))
		}
		if p.ResourceVersion != nil && *p.ResourceVersion != acc.GetResourceVersion() {
			return nil, false, apierrors.NewConflict(k.GR(), name, fmt.Errorf("Precondition failed: ResourceVersion in precondition: %v, ResourceVersion in object meta: %v", *p.ResourceVersion, acc.GetResourceVersion()))
		}
	}
	switch o := cur.(type) {
	case *corev1.Node:
		return nil, false, apierrors.NewForbidden(k.GR(), name, errors.New("that is the entire cluster"))
	case *corev1.Namespace:
		switch name {
		case metav1.NamespaceDefault, metav1.NamespaceSystem:
			return nil, false, apierrors.NewForbidden(k.GR(), name, errors.New("this namespace may not be deleted"))
		}
	case *corev1.Pod:
		if o.Annotations[vm.AnnotationGoroutine] != "" {
			return nil, false, apierrors.NewForbidden(k.GR(), name, errors.New("this pod is a goroutine; it stops when everything stops"))
		}
	}
	if len(opts.DryRun) > 0 {
		return cur, true, nil
	}
	if opts.PropagationPolicy != nil && *opts.PropagationPolicy == metav1.DeletePropagationOrphan {
		s.orphan(acc)
	}

	now := metav1.Now()
	if pod, ok := cur.(*corev1.Pod); ok {
		grace := int64(corev1.DefaultTerminationGracePeriodSeconds)
		if g := pod.Spec.TerminationGracePeriodSeconds; g != nil {
			grace = *g
		}
		if g := opts.GracePeriodSeconds; g != nil {
			grace = max(*g, 0)
		}
		// Never started, so there is nothing to be graceful about.
		if pod.Spec.NodeName == "" {
			grace = 0
		}
		if grace > 0 {
			obj, err = dcte.Update(s.Store, ns, name, func(p *corev1.Pod) error {
				if p.DeletionGracePeriodSeconds != nil && *p.DeletionGracePeriodSeconds <= grace {
					return dcte.ErrNoChange
				}
				at := metav1.NewTime(now.Add(time.Duration(grace) * time.Second))
				p.DeletionTimestamp, p.DeletionGracePeriodSeconds = &at, &grace
				return nil
			})
			if err != nil {
				return nil, false, err
			}
			return obj, false, s.Store.Sync()
		}
	}
	if ns, ok := cur.(*corev1.Namespace); ok {
		obj, err = dcte.Update(s.Store, "", ns.Name, func(n *corev1.Namespace) error {
			if n.DeletionTimestamp == nil {
				n.DeletionTimestamp = &now
				n.Status.Phase = corev1.NamespaceTerminating
			}
			return nil
		})
		return obj, false, err
	}
	if len(acc.GetFinalizers()) > 0 {
		obj, err = s.Store.Update(k, ns, name, func(o object) (object, error) {
			a, err := meta.Accessor(o)
			if err == nil && a.GetDeletionTimestamp() == nil {
				a.SetDeletionTimestamp(&now)
			}
			return o, err
		})
		return obj, false, err
	}
	if obj, err = s.Store.Remove(k, ns, name, string(acc.GetUID())); err != nil {
		return nil, false, err
	}
	return obj, true, s.Store.Sync()
}

// orphan cuts the dependents of an object loose before it goes.
func (s *Server) orphan(owner metav1.Object) {
	for _, k := range kinds.All {
		if k.Virtual || !k.Namespaced {
			continue
		}
		objs, _ := s.Store.List(k, owner.GetNamespace())
		for _, o := range objs {
			acc, _ := meta.Accessor(o)
			mine := false
			for _, r := range acc.GetOwnerReferences() {
				mine = mine || r.UID == owner.GetUID()
			}
			if !mine {
				continue
			}
			s.Store.Update(k, acc.GetNamespace(), acc.GetName(), func(o object) (object, error) {
				a, err := meta.Accessor(o)
				if err != nil {
					return nil, err
				}
				var keep []metav1.OwnerReference
				for _, r := range a.GetOwnerReferences() {
					if r.UID != owner.GetUID() {
						keep = append(keep, r)
					}
				}
				a.SetOwnerReferences(keep)
				return o, nil
			})
		}
	}
}

// ---- subresources ----

func (q *request) subresource() {
	switch {
	case q.sub == "status" && q.k.Status, q.sub == "finalize" && q.k.Kind == "Namespace":
		switch q.r.Method {
		case http.MethodGet:
			q.get()
		case http.MethodPut:
			q.update(q.sub)
		case http.MethodPatch:
			q.patch(q.sub)
		default:
			notFound(q.w)
		}
	case q.sub == "scale" && q.k.Scale:
		q.scale()
	case q.k.Kind == "Pod":
		q.podSubresource()
	default:
		notFound(q.w)
	}
}

func (q *request) scaleOf(obj object) *autoscalingv1.Scale {
	acc, _ := meta.Accessor(obj)
	sc := &autoscalingv1.Scale{
		TypeMeta: metav1.TypeMeta{Kind: "Scale", APIVersion: "autoscaling/v1"},
		ObjectMeta: metav1.ObjectMeta{
			Name: acc.GetName(), Namespace: acc.GetNamespace(), UID: acc.GetUID(),
			ResourceVersion: acc.GetResourceVersion(), CreationTimestamp: acc.GetCreationTimestamp(),
		},
	}
	if r := part(obj, "Spec").FieldByName("Replicas"); !r.IsNil() {
		sc.Spec.Replicas = int32(r.Elem().Int())
	}
	sc.Status.Replicas = int32(part(obj, "Status").FieldByName("Replicas").Int())
	if sel, ok := part(obj, "Spec").FieldByName("Selector").Interface().(*metav1.LabelSelector); ok {
		sc.Status.Selector = metav1.FormatLabelSelector(sel)
	}
	return sc
}

func (q *request) scale() {
	set := func(cur object, sc *autoscalingv1.Scale) (object, error) {
		if sc.Spec.Replicas < 0 {
			return nil, apierrors.NewBadRequest("replicas must not be negative; one is as low as it goes, except zero")
		}
		if rv := sc.ResourceVersion; rv != "" {
			acc, _ := meta.Accessor(cur)
			if rv != acc.GetResourceVersion() {
				return nil, apierrors.NewConflict(q.k.GR(), q.name, errors.New("the object has been modified; please apply your changes to the latest version and try again"))
			}
		}
		n := sc.Spec.Replicas
		part(cur, "Spec").FieldByName("Replicas").Set(reflect.ValueOf(&n))
		return cur, nil
	}
	var out object
	var err error
	switch q.r.Method {
	case http.MethodGet:
		out, err = q.s.Store.Get(q.k, q.ns, q.name)
	case http.MethodPut:
		sc := &autoscalingv1.Scale{}
		if err = decodeInto(q.r, sc); err == nil {
			out, err = q.change("scale", func(cur object) (object, error) { return set(cur, sc) })
		}
	case http.MethodPatch:
		var b []byte
		if b, err = readBody(q.r); err != nil {
			break
		}
		out, err = q.change("scale", func(cur object) (object, error) {
			orig, err := json.Marshal(q.scaleOf(cur))
			if err != nil {
				return nil, err
			}
			res, err := jsonpatch.MergePatch(orig, b)
			if ct, _, _ := strings.Cut(q.r.Header.Get("Content-Type"), ";"); types.PatchType(ct) == types.JSONPatchType {
				var p jsonpatch.Patch
				if p, err = jsonpatch.DecodePatch(b); err == nil {
					res, err = p.Apply(orig)
				}
			}
			if err != nil {
				return nil, apierrors.NewBadRequest(err.Error())
			}
			sc := &autoscalingv1.Scale{}
			if err := json.Unmarshal(res, sc); err != nil {
				return nil, apierrors.NewBadRequest(err.Error())
			}
			return set(cur, sc)
		})
	default:
		notFound(q.w)
		return
	}
	if err != nil {
		q.fail(err)
		return
	}
	writeJSON(q.w, http.StatusOK, q.scaleOf(out))
}

// evict deletes a pod politely. On a real cluster it would come back somewhere
// else. Here it comes back.
func (q *request) evict() {
	ev := &policyv1.Eviction{}
	if err := decodeInto(q.r, ev); err != nil {
		q.fail(err)
		return
	}
	opts := ev.DeleteOptions
	if opts == nil {
		opts = &metav1.DeleteOptions{}
	}
	if q.dryRun() {
		opts.DryRun = []string{"All"}
	}
	if _, _, err := q.s.Remove(q.k, q.ns, q.name, opts); err != nil {
		q.fail(err)
		return
	}
	writeJSON(q.w, http.StatusCreated, &metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusSuccess})
}
