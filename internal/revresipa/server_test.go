package revresipa

import (
	"context"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/vm"
)

type warnings struct {
	sync.Mutex
	all []string
}

func (w *warnings) HandleWarningHeader(_ int, _, text string) {
	w.Lock()
	defer w.Unlock()
	w.all = append(w.all, text)
}

func (w *warnings) has(s string) bool {
	w.Lock()
	defer w.Unlock()
	return slices.ContainsFunc(w.all, func(x string) bool { return strings.Contains(x, s) })
}

// server starts an API server and returns the official client for it.
func server(t *testing.T) (kubernetes.Interface, *warnings) {
	t.Helper()
	store, err := dcte.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	srv := httptest.NewServer(&Server{Store: store, Token: "hunter2", ServiceCIDR: "10.96.0.0/16"})
	t.Cleanup(srv.Close)
	w := &warnings{}
	c, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL, BearerToken: "hunter2", WarningHandler: w})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CoreV1().Namespaces().Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return c, w
}

func deployment(replicas int32) *appsv1.Deployment {
	l := map[string]string{"app": "web"}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: l},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: l}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}}},
		},
	}
}

func TestRedundancyIsDenied(t *testing.T) {
	c, w := server(t)
	ctx := t.Context()
	d, err := c.AppsV1().Deployments("default").Create(ctx, deployment(50), metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if *d.Spec.Replicas != 1 || d.Annotations[vm.AnnotationWanted] != "50" {
		t.Errorf("replicas = %d, wanted = %q", *d.Spec.Replicas, d.Annotations[vm.AnnotationWanted])
	}
	if !w.has("the other 49 are in our thoughts") {
		t.Errorf("no condolences in %q", w.all)
	}

	// The scale subresource is not a way around it.
	sc, err := c.AppsV1().Deployments("default").GetScale(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sc.Spec.Replicas = 7
	if _, err := c.AppsV1().Deployments("default").UpdateScale(ctx, "web", sc, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if d, _ = c.AppsV1().Deployments("default").Get(ctx, "web", metav1.GetOptions{}); *d.Spec.Replicas != 1 {
		t.Errorf("scaled to %d", *d.Spec.Replicas)
	}

	// Zero is allowed. It is the only number less redundant than one.
	d, err = c.AppsV1().Deployments("default").Patch(ctx, "web", types.StrategicMergePatchType, []byte(`{"spec":{"replicas":0}}`), metav1.PatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if *d.Spec.Replicas != 0 || d.Annotations[vm.AnnotationWanted] != "" {
		t.Errorf("after scaling to zero: replicas = %d, annotations = %v", *d.Spec.Replicas, d.Annotations)
	}
}

func TestAuthentication(t *testing.T) {
	store, err := dcte.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	srv := httptest.NewServer(&Server{Store: store, Token: "hunter2", ServiceCIDR: "10.96.0.0/16"})
	defer srv.Close()
	for _, token := range []string{"", "hunter", "hunter22"} {
		c := kubernetes.NewForConfigOrDie(&rest.Config{Host: srv.URL, BearerToken: token})
		if _, err := c.CoreV1().Secrets("").List(t.Context(), metav1.ListOptions{}); !apierrors.IsUnauthorized(err) {
			t.Errorf("token %q: err = %v", token, err)
		}
	}
}

func TestConflictAndValidation(t *testing.T) {
	c, _ := server(t)
	ctx := t.Context()
	cms := c.CoreV1().ConfigMaps("default")
	cm, err := cms.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "a"}, Data: map[string]string{"k": "1"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stale := cm.DeepCopy()
	cm.Data["k"] = "2"
	if _, err := cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := cms.Update(ctx, stale, metav1.UpdateOptions{}); !apierrors.IsConflict(err) {
		t.Errorf("stale update: err = %v", err)
	}
	if _, err := cms.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "a"}}, metav1.CreateOptions{}); !apierrors.IsAlreadyExists(err) {
		t.Errorf("second create: err = %v", err)
	}
	if _, err := cms.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "../../etc/passwd"}}, metav1.CreateOptions{}); !apierrors.IsInvalid(err) {
		t.Errorf("creative name: err = %v", err)
	}
	if _, err := c.CoreV1().ConfigMaps("nowhere").Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "a"}}, metav1.CreateOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("missing namespace: err = %v", err)
	}
}

func TestWatch(t *testing.T) {
	c, _ := server(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cms := c.CoreV1().ConfigMaps("default")
	l, err := cms.List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Things that happen between the list and the watch are not missed.
	mk := func(name, app string) {
		if _, err := cms.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app": app}}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	mk("early", "x")
	mk("other", "y")
	w, err := cms.Watch(ctx, metav1.ListOptions{ResourceVersion: l.ResourceVersion, LabelSelector: "app=x"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	mk("late", "x")
	// Leaving the selector looks like a deletion.
	if _, err := cms.Patch(ctx, "early", types.MergePatchType, []byte(`{"metadata":{"labels":{"app":"y"}}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct {
		typ  watch.EventType
		name string
	}{{watch.Added, "early"}, {watch.Added, "late"}, {watch.Deleted, "early"}} {
		select {
		case ev := <-w.ResultChan():
			cm, ok := ev.Object.(*corev1.ConfigMap)
			if !ok || ev.Type != want.typ || cm.Name != want.name {
				t.Fatalf("got %v %+v, want %v", ev.Type, ev.Object, want)
			}
		case <-ctx.Done():
			t.Fatalf("nothing happened; expected %v", want)
		}
	}
}

func TestServicesGetAddresses(t *testing.T) {
	c, _ := server(t)
	ctx := t.Context()
	seen := map[string]bool{}
	for _, name := range []string{"a", "b", "c"} {
		s, err := c.CoreV1().Services("default").Create(ctx, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeNodePort, Ports: []corev1.ServicePort{{Port: 80}}},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		np := s.Spec.Ports[0].NodePort
		if !strings.HasPrefix(s.Spec.ClusterIP, "10.96.") || np < 30000 || np > 32767 || seen[s.Spec.ClusterIP] {
			t.Errorf("%s: ClusterIP %s, NodePort %d", name, s.Spec.ClusterIP, np)
		}
		seen[s.Spec.ClusterIP] = true
	}
}

func TestIgnoredIngressAnnotationsAreConfessed(t *testing.T) {
	c, w := server(t)
	_, err := c.NetworkingV1().Ingresses("default").Create(t.Context(), &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "admin", Annotations: map[string]string{
			"nginx.ingress.kubernetes.io/whitelist-source-range": "10.0.0.0/8",
			"nginx.ingress.kubernetes.io/ssl-redirect":           "false",
			"example.com/mine": "x",
		}},
		Spec: networkingv1.IngressSpec{DefaultBackend: &networkingv1.IngressBackend{Service: &networkingv1.IngressServiceBackend{Name: "a", Port: networkingv1.ServiceBackendPort{Number: 80}}}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !w.has("whitelist-source-range") || w.has("ssl-redirect") || w.has("example.com") {
		t.Errorf("warnings = %q", w.all)
	}
}

func TestSecretStringData(t *testing.T) {
	c, _ := server(t)
	s, err := c.CoreV1().Secrets("default").Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s"}, StringData: map[string]string{"a": "b"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if string(s.Data["a"]) != "b" || s.StringData != nil {
		t.Errorf("data = %q, stringData = %v", s.Data, s.StringData)
	}
}
