// Package telebuk is kubelet, backwards.
//
// It is the only part of Kubernetes that ever did any work, and that remains
// true here. It turns Pods into Docker containers: one pause container per pod
// to hold the network namespace, plus whatever the YAML asked for.
package telebuk

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/events"
	"github.com/simonsickle/s8k/internal/logs"
	"github.com/simonsickle/s8k/internal/vm"
)

var log = logs.For("telebuk")

const (
	labelInstance  = "s8k.dev/instance"
	labelUID       = "s8k.dev/pod-uid"
	labelNamespace = "s8k.dev/pod-namespace"
	labelPod       = "s8k.dev/pod-name"
	labelContainer = "s8k.dev/container"
	labelAttempt   = "s8k.dev/attempt"
	labelSandbox   = "s8k.dev/sandbox"
	labelImage     = "s8k.dev/image"

	sandboxName = "POD"

	resync = 15 * time.Second
)

// Config is everything there is to configure.
type Config struct {
	DataDir    string
	PodCIDR    string // subnet of the Docker network pods live on
	DNSIP      string // where snderoc listens
	PauseImage string
	Network    string // name of the Docker network
	Bridge     string // name of the bridge interface
}

// Kubelet runs pods.
type Kubelet struct {
	Config
	store  *dcte.Store
	docker *client.Client
	rec    *events.Recorder
	images *puller

	oomScore   atomic.Int32 // oom_score_adj of pause containers
	complained atomic.Int64 // when we last logged that Docker was away

	mu      sync.Mutex
	workers map[types.UID]*worker
}

// New connects to Docker.
func New(cfg Config, store *dcte.Store) (*Kubelet, error) {
	d, err := client.New(client.FromEnv)
	if err != nil {
		return nil, err
	}
	k := &Kubelet{
		Config: cfg, store: store, docker: d,
		rec:     &events.Recorder{Store: store, Component: "telebuk"},
		workers: map[types.UID]*worker{},
	}
	k.images = newPuller(d)
	k.oomScore.Store(-998)
	return k, nil
}

// Setup prepares the machine: a Docker network and a Node object.
func (k *Kubelet) Setup(ctx context.Context) error {
	if _, err := k.docker.Ping(ctx, client.PingOptions{NegotiateAPIVersion: true}); err != nil {
		return fmt.Errorf("docker is not answering, and there is no other machine to try: %w", err)
	}
	if err := k.ensureNetwork(ctx); err != nil {
		return err
	}
	return k.updateNode(ctx)
}

func (k *Kubelet) ensureNetwork(ctx context.Context) error {
	if _, err := k.docker.NetworkInspect(ctx, k.Network, client.NetworkInspectOptions{}); err == nil {
		return nil
	}
	subnet, err := netip.ParsePrefix(k.PodCIDR)
	if err != nil {
		return fmt.Errorf("pod CIDR: %w", err)
	}
	_, err = k.docker.NetworkCreate(ctx, k.Network, client.NetworkCreateOptions{
		Driver:  "bridge",
		IPAM:    &network.IPAM{Config: []network.IPAMConfig{{Subnet: subnet.Masked(), Gateway: subnet.Masked().Addr().Next()}}},
		Options: map[string]string{"com.docker.network.bridge.name": k.Bridge},
		Labels:  map[string]string{labelInstance: k.DataDir},
	})
	if err != nil {
		return fmt.Errorf("creating the pod network: %w", err)
	}
	log.Printf("created pod network %s (%s); the mesh has one hop", k.Network, subnet)
	return nil
}

// Run syncs pods until ctx ends. Containers are left running.
func (k *Kubelet) Run(ctx context.Context) {
	go k.watchDocker(ctx)
	go k.watchConfig(ctx)
	go func() {
		for t := time.NewTicker(20 * time.Second); ; {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := k.updateNode(ctx); err != nil {
					log.Printf("node status: %v", err)
				}
				k.cleanOrphans(ctx)
			}
		}
	}()
	k.cleanOrphans(ctx)

	pk := dcte.KindOf[*corev1.Pod]()
	for ctx.Err() == nil {
		w, initial, _, err := k.store.Watch(pk, "", 0)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}
		for _, o := range initial {
			k.dispatch(ctx, o.(*corev1.Pod), nil)
		}
	stream:
		for {
			select {
			case <-ctx.Done():
				w.Stop()
				break stream
			case ev, ok := <-w.Events():
				if !ok {
					break stream
				}
				old, _ := ev.Old.(*corev1.Pod)
				k.dispatch(ctx, ev.Obj.(*corev1.Pod), old)
			}
		}
	}
}

// dispatch hands a pod change to the pod's worker, hiring one if needed.
func (k *Kubelet) dispatch(ctx context.Context, pod, old *corev1.Pod) {
	if pod.Spec.NodeName != vm.Name || pod.Annotations[vm.AnnotationGoroutine] != "" {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	w := k.workers[pod.UID]
	if w == nil {
		if cur, ok := dcte.Get[*corev1.Pod](k.store, pod.Namespace, pod.Name); !ok || cur.UID != pod.UID {
			return // already gone; cleanOrphans will sweep up
		}
		w = newWorker(k, pod)
		k.workers[pod.UID] = w
		go w.run(ctx)
		return
	}
	if cur, ok := dcte.Get[*corev1.Pod](k.store, pod.Namespace, pod.Name); !ok || cur.UID != pod.UID {
		w.abandon()
		return
	}
	// Ignore echoes of our own status updates.
	if old == nil || old.Generation != pod.Generation || (old.DeletionTimestamp == nil) != (pod.DeletionTimestamp == nil) ||
		!apiequality.Semantic.DeepEqual(old.Labels, pod.Labels) || !apiequality.Semantic.DeepEqual(old.Annotations, pod.Annotations) {
		w.poke()
	}
}

// dockerDown complains that Docker is not answering, but not constantly.
func (k *Kubelet) dockerDown(err error) {
	now := time.Now().Unix()
	if last := k.complained.Load(); now-last > 30 && k.complained.CompareAndSwap(last, now) {
		log.Printf("docker: %v; retrying", err)
	}
}

// watchDocker pokes workers when their containers die.
func (k *Kubelet) watchDocker(ctx context.Context) {
	for ctx.Err() == nil {
		res := k.docker.Events(ctx, client.EventsListOptions{Filters: client.Filters{}.
			Add("type", "container").Add("event", "die", "oom", "start").Add("label", labelInstance+"="+k.DataDir)})
	loop:
		for {
			select {
			case m := <-res.Messages:
				k.mu.Lock()
				if w := k.workers[types.UID(m.Actor.Attributes[labelUID])]; w != nil {
					w.poke()
				}
				k.mu.Unlock()
			case err := <-res.Err:
				if ctx.Err() == nil {
					k.dockerDown(err)
				}
				break loop
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

// watchConfig pokes the pods of a namespace when its ConfigMaps, Secrets or
// claims change, so that waiting pods start and mounted files refresh.
func (k *Kubelet) watchConfig(ctx context.Context) {
	poke := func(ns string) {
		k.mu.Lock()
		defer k.mu.Unlock()
		for _, w := range k.workers {
			if w.ns == ns {
				w.poke()
			}
		}
	}
	for _, kind := range []string{"configmaps", "secrets", "persistentvolumeclaims"} {
		go func() {
			for ctx.Err() == nil {
				w, _, _, err := k.store.Watch(kindByPlural(kind), "", k.store.ResourceVersion())
				if err != nil {
					time.Sleep(time.Second)
					continue
				}
			loop:
				for {
					select {
					case <-ctx.Done():
						w.Stop()
						return
					case ev, ok := <-w.Events():
						if !ok {
							break loop
						}
						poke(ev.Obj.(metav1.Object).GetNamespace())
					}
				}
			}
		}()
	}
}

// cleanOrphans removes containers and directories of pods nobody remembers.
func (k *Kubelet) cleanOrphans(ctx context.Context) {
	known := map[string]bool{}
	k.mu.Lock()
	for uid := range k.workers {
		known[string(uid)] = true
	}
	k.mu.Unlock()
	// Read the store after the workers: a pod missing from both is gone.
	for _, p := range dcte.List[*corev1.Pod](k.store, "") {
		known[string(p.UID)] = true
	}
	l, err := k.docker.ContainerList(ctx, client.ContainerListOptions{All: true, Filters: client.Filters{}.Add("label", labelInstance+"="+k.DataDir)})
	if err != nil {
		return
	}
	for _, c := range l.Items {
		if uid := c.Labels[labelUID]; !known[uid] {
			log.Printf("removing orphaned container %.12s of %s/%s", c.ID, c.Labels[labelNamespace], c.Labels[labelPod])
			k.docker.ContainerRemove(ctx, c.ID, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
		}
	}
	dirs, _ := os.ReadDir(filepath.Join(k.DataDir, "pods"))
	for _, d := range dirs {
		if !known[d.Name()] {
			removePodDir(filepath.Join(k.DataDir, "pods", d.Name()))
		}
	}
}

// updateNode reports on the health of the machine this is running on. If the
// machine were unhealthy it would not be able to report that, so it is fine.
func (k *Kubelet) updateNode(ctx context.Context) error {
	info, err := k.docker.Info(ctx, client.InfoOptions{})
	runtime := "docker://" + info.Info.ServerVersion
	dockerOK := err == nil

	total, avail := vm.Memory()
	disk, free := vm.Disk(k.DataDir)
	now := metav1.Now()
	res := corev1.ResourceList{
		corev1.ResourceCPU:              *resource.NewQuantity(int64(vm.CPUs()), resource.DecimalSI),
		corev1.ResourceMemory:           *resource.NewQuantity(total/1024*1024, resource.BinarySI),
		corev1.ResourceEphemeralStorage: *resource.NewQuantity(disk/1024*1024, resource.BinarySI),
		corev1.ResourcePods:             *resource.NewQuantity(110, resource.DecimalSI),
	}
	cond := func(t corev1.NodeConditionType, bad bool, reason, msg string) corev1.NodeCondition {
		s := corev1.ConditionFalse
		if bad {
			s = corev1.ConditionTrue
		}
		return corev1.NodeCondition{Type: t, Status: s, Reason: reason, Message: msg, LastHeartbeatTime: now, LastTransitionTime: now}
	}
	conds := []corev1.NodeCondition{
		cond("Redundancy", false, "ThereIsOnlyOne", "there is one node, and you are looking at it"),
	}
	if total > 0 && avail*100/total < 5 {
		conds = append(conds, cond(corev1.NodeMemoryPressure, true, "KubeletHasInsufficientMemory", "less than 5% of memory is available, and nothing can be moved elsewhere"))
	} else {
		conds = append(conds, cond(corev1.NodeMemoryPressure, false, "KubeletHasSufficientMemory", "kubelet has sufficient memory available"))
	}
	if disk > 0 && free*100/disk < 10 {
		conds = append(conds, cond(corev1.NodeDiskPressure, true, "KubeletHasDiskPressure", "less than 10% of the disk is free"))
	} else {
		conds = append(conds, cond(corev1.NodeDiskPressure, false, "KubeletHasNoDiskPressure", "kubelet has no disk pressure"))
	}
	conds = append(conds, cond(corev1.NodePIDPressure, false, "KubeletHasSufficientPID", "kubelet has sufficient PID available"))
	if dockerOK {
		conds = append(conds, cond(corev1.NodeReady, true, "KubeletReady", "kubelet is posting ready status to itself"))
	} else {
		conds = append(conds, cond(corev1.NodeReady, false, "DockerDown", err.Error()))
	}

	set := func(n *corev1.Node) {
		if n.Labels == nil {
			n.Labels = map[string]string{}
		}
		for l, v := range map[string]string{
			corev1.LabelHostname: vm.Name, corev1.LabelOSStable: "linux", corev1.LabelArchStable: arch,
			"node-role.kubernetes.io/control-plane": "", "node-role.kubernetes.io/worker": "",
			"node-role.kubernetes.io/etcd": "", "node-role.kubernetes.io/everything": "",
		} {
			if _, ok := n.Labels[l]; !ok {
				n.Labels[l] = v
			}
		}
		n.Spec.PodCIDR, n.Spec.PodCIDRs = k.PodCIDR, []string{k.PodCIDR}
		for i := range conds {
			for _, old := range n.Status.Conditions {
				if old.Type == conds[i].Type && old.Status == conds[i].Status {
					conds[i].LastTransitionTime = old.LastTransitionTime
				}
			}
		}
		n.Status = corev1.NodeStatus{
			Capacity: res, Allocatable: res, Conditions: conds,
			Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: vm.IP()}, {Type: corev1.NodeHostName, Address: vm.Name}},
			NodeInfo: corev1.NodeSystemInfo{
				MachineID: vm.MachineID(), SystemUUID: vm.MachineID(), BootID: vm.BootID(),
				KernelVersion: vm.Kernel(), OSImage: vm.OS(), ContainerRuntimeVersion: runtime,
				KubeletVersion: vm.Version, OperatingSystem: "linux", Architecture: arch,
			},
		}
	}
	if _, ok := dcte.Get[*corev1.Node](k.store, "", vm.Name); ok {
		_, err := dcte.Update(k.store, "", vm.Name, func(n *corev1.Node) error { set(n); return nil })
		return err
	}
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: vm.Name, UID: uuid.NewUUID(), CreationTimestamp: now}}
	set(n)
	_, err = dcte.Create(k.store, n)
	return err
}
