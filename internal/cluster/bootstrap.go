package cluster

import (
	"strconv"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/revresipa"
	"github.com/simonsickle/s8k/internal/vm"
)

// goroutines are the components that would each be a pod, and in a sense are.
var goroutines = []string{"dcte", "revresipa", "rellortnoc", "reludehcs", "telebuk", "yxorp", "snderoc"}

// bootstrap creates what every cluster is expected to contain.
func bootstrap(s *dcte.Store, apiIP, dnsIP, port string) error {
	apiPort, err := strconv.Atoi(port)
	if err != nil {
		return err
	}
	yes := map[string]string{"storageclass.kubernetes.io/is-default-class": "true"}
	reclaim, binding, expand := corev1.PersistentVolumeReclaimDelete, storagev1.VolumeBindingImmediate, true
	objs := []interface {
		runtime.Object
		metav1.Object
	}{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-public"}},
		&storagev1.StorageClass{
			ObjectMeta: metav1.ObjectMeta{Name: revresipa.StorageClassName, Annotations: yes}, Provisioner: revresipa.Provisioner,
			ReclaimPolicy: &reclaim, VolumeBindingMode: &binding, AllowVolumeExpansion: &expand,
		},
		&networkingv1.IngressClass{
			ObjectMeta: metav1.ObjectMeta{Name: "yxorp", Annotations: map[string]string{networkingv1.AnnotationIsDefaultIngressClass: "true"}},
			Spec:       networkingv1.IngressClassSpec{Controller: "s8k.dev/yxorp"},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "kubernetes", Namespace: "default", Labels: map[string]string{"component": "revresipa", "provider": "kubernetes"}},
			Spec: corev1.ServiceSpec{ClusterIP: apiIP, ClusterIPs: []string{apiIP}, Ports: []corev1.ServicePort{
				{Name: "https", Port: 443, TargetPort: intstr.FromInt(apiPort)},
			}},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: "kube-dns", Namespace: "kube-system", Labels: map[string]string{"k8s-app": "kube-dns", "kubernetes.io/name": "snderoc"},
				Annotations: map[string]string{vm.AnnotationGoroutine: "snderoc"},
			},
			Spec: corev1.ServiceSpec{ClusterIP: dnsIP, ClusterIPs: []string{dnsIP}, Ports: []corev1.ServicePort{
				{Name: "dns", Port: 53, Protocol: corev1.ProtocolUDP}, {Name: "dns-tcp", Port: 53, Protocol: corev1.ProtocolTCP},
			}},
		},
	}
	for _, o := range objs {
		o.SetUID(uuid.NewUUID())
		o.SetCreationTimestamp(metav1.Now())
		revresipa.Default(o)
		if _, err := s.Create(dcte.KindFor(o), o); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}

	// The API server's own endpoint. The port may differ from last time.
	subsets := []corev1.EndpointSubset{{Addresses: []corev1.EndpointAddress{{IP: "127.0.0.1"}}, Ports: []corev1.EndpointPort{{Name: "https", Port: int32(apiPort), Protocol: corev1.ProtocolTCP}}}}
	if _, err := dcte.Update(s, "default", "kubernetes", func(e *corev1.Endpoints) error { e.Subsets = subsets; return nil }); err != nil {
		if _, err := dcte.Create(s, &corev1.Endpoints{ObjectMeta: metav1.ObjectMeta{Name: "kubernetes", Namespace: "default", UID: uuid.NewUUID(), CreationTimestamp: metav1.Now()}, Subsets: subsets}); err != nil {
			return err
		}
	}
	for _, name := range goroutines {
		if err := mirrorGoroutine(s, name); err != nil {
			return err
		}
	}
	return nil
}

// mirrorGoroutine maintains a pod object for a component, so that
// `kubectl get pods -n kube-system` looks the way people expect it to.
// RESTARTS counts how often s8k itself has been restarted.
func mirrorGoroutine(s *dcte.Store, component string) error {
	name := component + "-" + vm.Name
	now, yes := metav1.Now(), true
	set := func(p *corev1.Pod, restarts int32) {
		cond := func(t corev1.PodConditionType) corev1.PodCondition {
			return corev1.PodCondition{Type: t, Status: corev1.ConditionTrue, LastTransitionTime: now}
		}
		p.Status = corev1.PodStatus{
			Phase: corev1.PodRunning, StartTime: &now, HostIP: vm.IP(), PodIP: vm.IP(), PodIPs: []corev1.PodIP{{IP: vm.IP()}}, QOSClass: corev1.PodQOSBestEffort,
			Conditions: []corev1.PodCondition{cond(corev1.PodScheduled), cond(corev1.PodInitialized), cond(corev1.ContainersReady), cond(corev1.PodReady)},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: component, Image: p.Spec.Containers[0].Image, Ready: true, Started: &yes, RestartCount: restarts,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}},
			}},
		}
	}
	if old, ok := dcte.Get[*corev1.Pod](s, "kube-system", name); ok {
		_, err := dcte.UpdateObj(s, old, func(p *corev1.Pod) error {
			set(p, p.Status.ContainerStatuses[0].RestartCount+1)
			return nil
		})
		return err
	}
	critical := int32(2000001000)
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "kube-system", UID: uuid.NewUUID(), CreationTimestamp: now, Generation: 1,
			Labels:      map[string]string{"component": component, "tier": "control-plane"},
			Annotations: map[string]string{vm.AnnotationGoroutine: component, corev1.MirrorPodAnnotationKey: component},
		},
		Spec: corev1.PodSpec{
			NodeName: vm.Name, HostNetwork: true, PriorityClassName: "system-node-critical", Priority: &critical,
			Containers: []corev1.Container{{Name: component, Image: "s8k.dev/goroutine:" + component, Command: []string{"go", component + ".Run(ctx)"}, ImagePullPolicy: corev1.PullNever}},
		},
	}
	revresipa.Default(p)
	set(p, 0)
	_, err := dcte.Create(s, p)
	return err
}
