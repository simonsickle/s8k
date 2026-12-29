package telebuk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/kinds"
)

const arch = runtime.GOARCH

func kindByPlural(p string) *kinds.Kind { return kinds.ByPlural(p) }

const (
	restartBackoffMin   = 10 * time.Second
	restartBackoffMax   = 5 * time.Minute
	restartBackoffReset = 10 * time.Minute
)

// worker owns one pod. All state changes happen on its own goroutine.
type worker struct {
	k    *Kubelet
	ns   string
	name string
	uid  types.UID
	dir  string

	wake  chan struct{}
	gone  chan struct{} // closed when the pod vanished from the store
	leave sync.Once

	pod     *corev1.Pod // as of the current sync
	rt      *podRuntime
	waiting map[string]corev1.ContainerStateWaiting
	backoff map[string]*restartBackoff
	probes  map[string]*prober // by container ID
	pulled  map[string]bool    // containers whose image is ready for the next start
	mounts  map[string]string  // volume name → host path
	ready   bool               // volumes are mounted
	pullCtx context.Context
	noPulls context.CancelFunc
}

type restartBackoff struct {
	attempt int           // the attempt whose exit was last accounted for
	delay   time.Duration // before the next start
	until   time.Time
}

func newWorker(k *Kubelet, pod *corev1.Pod) *worker {
	return &worker{
		k: k, ns: pod.Namespace, name: pod.Name, uid: pod.UID,
		dir:     filepath.Join(k.DataDir, "pods", string(pod.UID)),
		wake:    make(chan struct{}, 1),
		gone:    make(chan struct{}),
		waiting: map[string]corev1.ContainerStateWaiting{},
		backoff: map[string]*restartBackoff{},
		probes:  map[string]*prober{},
		pulled:  map[string]bool{},
	}
}

func (w *worker) poke() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// abandon tells the worker its pod was deleted without ceremony.
func (w *worker) abandon() {
	w.leave.Do(func() { close(w.gone) })
	w.poke()
}

func (w *worker) run(ctx context.Context) {
	w.pullCtx, w.noPulls = context.WithCancel(ctx)
	defer w.noPulls()
	defer func() {
		for _, p := range w.probes {
			p.stop()
		}
		w.k.mu.Lock()
		delete(w.k.workers, w.uid)
		w.k.mu.Unlock()
	}()
	for {
		next, done := w.sync(ctx)
		if done || ctx.Err() != nil {
			return
		}
		if next <= 0 || next > resync {
			next = resync
		}
		t := time.NewTimer(next)
		select {
		case <-ctx.Done():
		case <-w.wake:
		case <-t.C:
		}
		t.Stop()
	}
}

// sync takes one step from what is towards what was asked for.
func (w *worker) sync(ctx context.Context) (next time.Duration, done bool) {
	pod, ok := dcte.Get[*corev1.Pod](w.k.store, w.ns, w.name)
	if !ok || pod.UID != w.uid {
		w.noPulls()
		w.destroy(ctx, 0)
		return 0, true
	}
	w.pod = pod.DeepCopy()
	if pod.DeletionTimestamp != nil {
		w.noPulls()
		w.terminate(ctx)
		return 0, true
	}
	rt, err := w.observe(ctx)
	if err != nil {
		w.k.dockerDown(err)
		return time.Second, false
	}
	w.rt = rt
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		w.stopProbes(nil)
		if rt.sandbox != nil {
			// Sidecars get to say goodbye; then the status gets its last update.
			w.stopAll(ctx, *w.pod.Spec.TerminationGracePeriodSeconds)
			if w.rt, err = w.observe(ctx); err != nil {
				return time.Second, false
			}
			w.publish("")
		}
		return 0, false
	}
	if d := pod.Spec.ActiveDeadlineSeconds; d != nil && pod.Status.StartTime != nil {
		left := time.Until(pod.Status.StartTime.Add(time.Duration(*d) * time.Second))
		if left <= 0 {
			w.k.rec.Normal(w.pod, "DeadlineExceeded", "Pod was active on the node longer than the specified deadline")
			w.stopAll(ctx, *w.pod.Spec.TerminationGracePeriodSeconds)
			if w.rt, err = w.observe(ctx); err != nil {
				return time.Second, false
			}
			w.publish("DeadlineExceeded")
			return 0, false
		}
		next = left
	}
	step := w.step(ctx)
	if step > 0 && (next == 0 || step < next) {
		next = step
	}
	// Look again before reporting: step may have started things.
	if rt, err := w.observe(ctx); err == nil {
		w.rt = rt
	}
	w.manageProbes()
	if w.publish("") && w.rt.sandbox != nil {
		w.poke() // finished; come straight back to put the sidecars away
	}
	return next, false
}

// podRuntime is what Docker says about a pod.
type podRuntime struct {
	sandbox    *container.InspectResponse             // the running pause container, if any
	dead       []string                               // sandboxes that are no longer running
	containers map[string][]container.InspectResponse // by name, newest attempt first
}

func attemptOf(c *container.InspectResponse) int {
	n, _ := strconv.Atoi(c.Config.Labels[labelAttempt])
	return n
}

func (rt *podRuntime) latest(name string) *container.InspectResponse {
	if cs := rt.containers[name]; len(cs) > 0 {
		return &cs[0]
	}
	return nil
}

func isRunning(c *container.InspectResponse) bool {
	return c != nil && c.State != nil && c.State.Running
}

// inCurrentSandbox reports whether c belongs to the live network namespace.
func (rt *podRuntime) inCurrentSandbox(c *container.InspectResponse) bool {
	return rt.sandbox != nil && c.Config.Labels[labelSandbox] == rt.sandbox.ID
}

func (w *worker) observe(ctx context.Context) (*podRuntime, error) {
	l, err := w.k.docker.ContainerList(ctx, client.ContainerListOptions{All: true, Filters: client.Filters{}.Add("label", labelUID+"="+string(w.uid))})
	if err != nil {
		return nil, err
	}
	rt := &podRuntime{containers: map[string][]container.InspectResponse{}}
	for _, s := range l.Items {
		in, err := w.k.docker.ContainerInspect(ctx, s.ID, client.ContainerInspectOptions{})
		if err != nil {
			continue // removed between the two calls
		}
		c := in.Container
		name := c.Config.Labels[labelContainer]
		if name == sandboxName {
			if isRunning(&c) && rt.sandbox == nil {
				rt.sandbox = &c
			} else {
				rt.dead = append(rt.dead, c.ID)
			}
			continue
		}
		rt.containers[name] = append(rt.containers[name], c)
	}
	for _, cs := range rt.containers {
		sort.Slice(cs, func(i, j int) bool { return attemptOf(&cs[i]) > attemptOf(&cs[j]) })
	}
	return rt, nil
}

// needsWork reports whether any container still has to run, which decides
// whether a pod without a sandbox deserves a new one.
func (w *worker) needsWork() bool {
	for i := range w.pod.Spec.Containers {
		c := w.rt.latest(w.pod.Spec.Containers[i].Name)
		if c == nil || isRunning(c) || shouldRestart(w.pod.Spec.RestartPolicy, c) {
			return true
		}
	}
	return false
}

func shouldRestart(policy corev1.RestartPolicy, c *container.InspectResponse) bool {
	switch policy {
	case corev1.RestartPolicyNever:
		// A container that was created but never started has not had its turn.
		return c.State.Status == container.StateCreated && c.State.Error == ""
	case corev1.RestartPolicyOnFailure:
		return c.State.ExitCode != 0 || c.State.Status == container.StateCreated
	}
	return true
}

// step does whatever can be done now and says when to come back.
func (w *worker) step(ctx context.Context) (next time.Duration) {
	soon := func(d time.Duration) {
		if d > 0 && (next == 0 || d < next) {
			next = d
		}
	}
	clear(w.waiting)
	wait := func(cs []corev1.Container, reason, msg string) {
		for _, c := range cs {
			if _, ok := w.waiting[c.Name]; !ok {
				w.waiting[c.Name] = corev1.ContainerStateWaiting{Reason: reason, Message: msg}
			}
		}
	}

	// Volumes. Mounted once, refreshed on every sync after that.
	mounts, err := w.k.setupVolumes(w.pod, w.dir, w.podIP(), !w.ready)
	if err != nil && !w.ready {
		w.k.rec.Warning(w.pod, "FailedMount", "%v", err)
		wait(w.pod.Spec.InitContainers, "PodInitializing", "")
		wait(w.pod.Spec.Containers, "ContainerCreating", "")
		return 2 * time.Second
	}
	if err == nil {
		w.mounts, w.ready = mounts, true
	}

	// The sandbox.
	if w.rt.sandbox == nil {
		if !w.needsWork() {
			return 0
		}
		retry, err := w.startSandbox(ctx)
		if err != nil {
			if !errors.Is(err, errPulling) {
				w.k.rec.Warning(w.pod, "FailedCreatePodSandBox", "Failed to create pod sandbox: %v", err)
			}
			wait(w.pod.Spec.InitContainers, "PodInitializing", "")
			wait(w.pod.Spec.Containers, "ContainerCreating", "")
			return retry
		}
		// The IP is new, and downward API files may mention it.
		if m, err := w.k.setupVolumes(w.pod, w.dir, w.podIP(), false); err == nil {
			w.mounts = m
		}
	}

	// Containers left over from a previous network namespace are deaf.
	for name, cs := range w.rt.containers {
		for i := range cs {
			if isRunning(&cs[i]) && !w.rt.inCurrentSandbox(&cs[i]) {
				w.k.docker.ContainerKill(ctx, cs[i].ID, client.ContainerKillOptions{Signal: "KILL"})
				w.poke()
				log.Printf("%s/%s: killed %s, which outlived its sandbox", w.ns, w.name, name)
				return time.Second
			}
		}
	}

	// Init containers, in order, unless the pod is past that.
	initialized := false
	for i := range w.pod.Spec.Containers {
		if c := w.rt.latest(w.pod.Spec.Containers[i].Name); c != nil && w.rt.inCurrentSandbox(c) {
			initialized = true
		}
	}
	for i := range w.pod.Spec.InitContainers {
		c := &w.pod.Spec.InitContainers[i]
		cur := w.rt.latest(c.Name)
		if isSidecar(c) {
			if !isRunning(cur) {
				soon(w.ensureStarted(ctx, c, cur, corev1.RestartPolicyAlways))
				cur = w.rt.latest(c.Name)
			}
			if !initialized && !w.sidecarStarted(c, cur) {
				wait(w.pod.Spec.InitContainers[i+1:], "PodInitializing", "")
				wait(w.pod.Spec.Containers, "PodInitializing", "")
				soon(time.Second)
				return next
			}
			continue
		}
		if initialized || (cur != nil && w.rt.inCurrentSandbox(cur) && cur.State.Status == container.StateExited && cur.State.ExitCode == 0) {
			continue
		}
		wait(w.pod.Spec.InitContainers[i+1:], "PodInitializing", "")
		wait(w.pod.Spec.Containers, "PodInitializing", "")
		if isRunning(cur) {
			return next
		}
		policy := w.pod.Spec.RestartPolicy
		if policy == corev1.RestartPolicyAlways || cur == nil || !w.rt.inCurrentSandbox(cur) {
			policy = corev1.RestartPolicyOnFailure
			if cur != nil && !w.rt.inCurrentSandbox(cur) {
				policy = corev1.RestartPolicyAlways // new sandbox: initialize again
			}
		}
		soon(w.ensureStarted(ctx, c, cur, policy))
		return next
	}

	for i := range w.pod.Spec.Containers {
		c := &w.pod.Spec.Containers[i]
		cur := w.rt.latest(c.Name)
		if isRunning(cur) {
			if cur.Config.Labels[labelImage] != c.Image {
				w.k.rec.Normal(w.pod, "Killing", "Container %s definition changed, will be restarted", c.Name)
				w.stopContainer(ctx, c, cur, *w.pod.Spec.TerminationGracePeriodSeconds)
				w.backoff[c.Name] = &restartBackoff{attempt: attemptOf(cur)}
				if rt, err := w.observe(ctx); err == nil {
					w.rt = rt
				}
				cur = w.rt.latest(c.Name)
			} else {
				continue
			}
		}
		soon(w.ensureStarted(ctx, c, cur, w.pod.Spec.RestartPolicy))
	}
	return next
}

func isSidecar(c *corev1.Container) bool {
	return c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
}

func (w *worker) sidecarStarted(c *corev1.Container, cur *container.InspectResponse) bool {
	if !isRunning(cur) {
		return false
	}
	if c.StartupProbe == nil {
		return true
	}
	p := w.probes[cur.ID]
	return p != nil && p.started.Load()
}

// ensureStarted starts a container that is not running, unless it should stay
// down or it is too soon. It returns how long to wait, if waiting is the plan.
func (w *worker) ensureStarted(ctx context.Context, c *corev1.Container, cur *container.InspectResponse, policy corev1.RestartPolicy) time.Duration {
	attempt := 0
	if cur != nil {
		if !shouldRestart(policy, cur) {
			return 0
		}
		attempt = attemptOf(cur) + 1
		if wait := w.restartDelay(c.Name, cur); wait > 0 {
			w.waiting[c.Name] = corev1.ContainerStateWaiting{
				Reason:  "CrashLoopBackOff",
				Message: fmt.Sprintf("back-off %s restarting failed container=%s pod=%s_%s(%s)", w.backoff[c.Name].delay, c.Name, w.name, w.ns, w.uid),
			}
			w.k.rec.Warning(w.pod, "BackOff", "Back-off restarting failed container %s in pod %s_%s(%s)", c.Name, w.name, w.ns, w.uid)
			return wait
		}
	}
	if !w.pulled[c.Name] {
		if retry, ok := w.ensureImage(ctx, c); !ok {
			return retry
		}
		w.pulled[c.Name] = true
	}
	id, err := w.createContainer(ctx, c, attempt)
	if err != nil {
		w.k.rec.Warning(w.pod, "Failed", "Error: %v", err)
		w.waiting[c.Name] = corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError", Message: err.Error()}
		return 5 * time.Second
	}
	w.k.rec.Normal(w.pod, "Created", "Container created: %s", c.Name)
	delete(w.pulled, c.Name) // the next start checks again
	if _, err := w.k.docker.ContainerStart(ctx, id, client.ContainerStartOptions{}); err != nil {
		w.k.rec.Warning(w.pod, "Failed", "Error: failed to start container %q: %v", c.Name, err)
		w.poke()
		return time.Second
	}
	w.k.rec.Normal(w.pod, "Started", "Container started: %s", c.Name)
	w.postStart(ctx, c, id)
	w.prune(ctx, c.Name)
	if in, err := w.k.docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{}); err == nil {
		w.rt.containers[c.Name] = append([]container.InspectResponse{in.Container}, w.rt.containers[c.Name]...)
	}
	return 0
}

// restartDelay implements CrashLoopBackOff: free, 10s, 20s, 40s ... 5m.
func (w *worker) restartDelay(name string, cur *container.InspectResponse) time.Duration {
	b := w.backoff[name]
	n := attemptOf(cur)
	if b == nil {
		b = &restartBackoff{attempt: -1}
		if n > 0 {
			b.delay = restartBackoffMin // s8k restarted; assume the worst
		}
		w.backoff[name] = b
	}
	if b.attempt != n {
		first := b.attempt == -1 && n == 0
		b.attempt = n
		started, finished := dockerTime(cur.State.StartedAt), dockerTime(cur.State.FinishedAt)
		if finished.IsZero() {
			finished = time.Now()
		}
		switch {
		case first, !started.IsZero() && finished.Sub(started) >= restartBackoffReset:
			b.delay = 0
		default:
			b.delay = min(max(b.delay*2, restartBackoffMin), restartBackoffMax)
		}
		b.until = finished.Add(b.delay)
	}
	return time.Until(b.until)
}

// prune keeps the current container and the one before it, for --previous.
func (w *worker) prune(ctx context.Context, name string) {
	cs := w.rt.containers[name] // newest first, not including the one just started
	for i := 1; i < len(cs); i++ {
		w.k.docker.ContainerRemove(ctx, cs[i].ID, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	}
	if len(cs) > 1 {
		w.rt.containers[name] = cs[:1]
	}
}

func (w *worker) ensureImage(ctx context.Context, c *corev1.Container) (retry time.Duration, ok bool) {
	present := w.k.images.present(ctx, c.Image)
	if c.ImagePullPolicy == corev1.PullNever || (c.ImagePullPolicy == corev1.PullIfNotPresent && present) {
		if !present {
			w.waiting[c.Name] = corev1.ContainerStateWaiting{Reason: "ErrImageNeverPull", Message: fmt.Sprintf("Container image %q is not present with pull policy of Never", c.Image)}
			w.k.rec.Warning(w.pod, "ErrImageNeverPull", "Container image %q is not present with pull policy of Never", c.Image)
			return 10 * time.Second, false
		}
		w.k.rec.Normal(w.pod, "Pulled", "Container image %q already present on machine", c.Image)
		return 0, true
	}
	pod := w.pod
	key := string(w.uid) + "/" + c.Name
	retry, err := w.k.images.ensure(w.pullCtx, key, c.Image, w.k.credentials(pod, c.Image), w.poke, func(err error, took time.Duration) {
		if err == nil {
			w.k.rec.Normal(pod, "Pulled", "Successfully pulled image %q in %s", c.Image, took.Round(time.Millisecond))
		} else if w.pullCtx.Err() == nil {
			w.k.rec.Warning(pod, "Failed", "Failed to pull image %q: %v", c.Image, err)
		}
	})
	switch {
	case err == nil:
		return 0, true
	case errors.Is(err, errPulling):
		w.k.rec.Normal(pod, "Pulling", "Pulling image %q", c.Image)
		w.waiting[c.Name] = corev1.ContainerStateWaiting{Reason: "ContainerCreating"}
		return 0, false
	case present:
		// Pull policy Always, and the registry said no, but the image is right
		// here on the only computer it could possibly be needed on.
		w.k.images.forget(key)
		w.k.rec.Warning(pod, "UsingLocalImage", "Could not refresh image %q; using the copy already on this machine", c.Image)
		return 0, true
	}
	w.waiting[c.Name] = corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: err.Error()}
	w.k.rec.Normal(pod, "BackOff", "Back-off pulling image %q", c.Image)
	return retry, false
}

// ---- stopping ----

// terminate shuts a pod down gracefully and lets the API forget it.
func (w *worker) terminate(ctx context.Context) {
	grace := int64(corev1.DefaultTerminationGracePeriodSeconds)
	if g := w.pod.DeletionGracePeriodSeconds; g != nil {
		grace = *g
	}
	// If s8k was restarted halfway through, only the rest of the grace is left.
	if left := int64(time.Until(w.pod.DeletionTimestamp.Time).Seconds()); left < grace {
		grace = max(left, 1)
	}
	w.destroy(ctx, grace)
	if ctx.Err() != nil {
		return
	}
	k := dcte.KindOf[*corev1.Pod]()
	w.k.store.Remove(k, w.ns, w.name, string(w.uid))
}

// destroy removes every trace of the pod from the machine.
func (w *worker) destroy(ctx context.Context, grace int64) {
	rt, err := w.observe(ctx)
	if err != nil {
		log.Printf("%s/%s: %v", w.ns, w.name, err)
		return // cleanOrphans will try again
	}
	w.rt = rt
	w.stopProbes(nil)
	w.stopAll(ctx, grace)
	for _, cs := range rt.containers {
		for i := range cs {
			w.k.docker.ContainerRemove(ctx, cs[i].ID, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
		}
	}
	if rt.sandbox != nil {
		rt.dead = append(rt.dead, rt.sandbox.ID)
	}
	for _, id := range rt.dead {
		w.k.docker.ContainerRemove(ctx, id, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	}
	removePodDir(w.dir)
}

// stopAll stops the pod's containers (sidecars last), then the sandbox.
func (w *worker) stopAll(ctx context.Context, grace int64) {
	deadline := time.Now().Add(time.Duration(grace) * time.Second)
	stop := func(cs []corev1.Container, want func(*corev1.Container) bool) {
		var wg sync.WaitGroup
		for i := range cs {
			c := &cs[i]
			cur := w.rt.latest(c.Name)
			if !want(c) || !isRunning(cur) {
				continue
			}
			if w.pod != nil {
				w.k.rec.Normal(w.pod, "Killing", "Stopping container %s", c.Name)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				left := int64(0)
				if grace > 0 {
					left = max(int64(time.Until(deadline).Seconds()+0.5), 1)
				}
				w.stopContainer(ctx, c, cur, left)
			}()
		}
		wg.Wait()
	}
	if w.pod != nil {
		stop(w.pod.Spec.Containers, func(*corev1.Container) bool { return true })
		stop(w.pod.Spec.InitContainers, func(c *corev1.Container) bool { return !isSidecar(c) })
		stop(w.pod.Spec.InitContainers, isSidecar)
	}
	if w.rt.sandbox != nil {
		w.k.docker.ContainerKill(ctx, w.rt.sandbox.ID, client.ContainerKillOptions{Signal: "KILL"})
	}
}

// stopContainer runs preStop, asks nicely, waits, and stops asking.
func (w *worker) stopContainer(ctx context.Context, c *corev1.Container, cur *container.InspectResponse, grace int64) {
	w.stopProbes(cur)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { // a forced delete cuts the goodbyes short
		select {
		case <-w.gone:
			cancel()
		case <-ctx.Done():
		}
	}()
	start := time.Now()
	if grace > 0 && c.Lifecycle != nil && c.Lifecycle.PreStop != nil {
		hctx, hcancel := context.WithTimeout(ctx, time.Duration(grace)*time.Second)
		if err := w.k.runHook(hctx, c.Lifecycle.PreStop, cur.ID, w.podIP(), c); err != nil && ctx.Err() == nil {
			w.k.rec.Warning(w.pod, "FailedPreStopHook", "PreStopHook failed: %v", err)
		}
		hcancel()
	}
	left := int(max(grace-int64(time.Since(start).Seconds()), 0))
	if grace > 0 {
		left = max(left, 2) // the same two seconds kubelet gives you
	}
	if _, err := w.k.docker.ContainerStop(ctx, cur.ID, client.ContainerStopOptions{Timeout: &left}); err != nil {
		kctx, kcancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer kcancel()
		w.k.docker.ContainerKill(kctx, cur.ID, client.ContainerKillOptions{Signal: "KILL"})
	}
}

func (w *worker) postStart(ctx context.Context, c *corev1.Container, id string) {
	if c.Lifecycle == nil || c.Lifecycle.PostStart == nil {
		return
	}
	pod, ip, c := w.pod, w.podIP(), c.DeepCopy()
	go func() {
		if err := w.k.runHook(ctx, c.Lifecycle.PostStart, id, ip, c); err != nil && ctx.Err() == nil {
			w.k.rec.Warning(pod, "FailedPostStartHook", "PostStartHook failed: %v", err)
			w.k.docker.ContainerStop(ctx, id, client.ContainerStopOptions{})
		}
	}()
}

// ---- status ----

func (w *worker) podIP() string {
	if w.pod.Spec.HostNetwork {
		return hostIP()
	}
	if w.rt == nil || w.rt.sandbox == nil || w.rt.sandbox.NetworkSettings == nil {
		return ""
	}
	if n := w.rt.sandbox.NetworkSettings.Networks[w.k.Network]; n != nil && n.IPAddress.IsValid() {
		return n.IPAddress.String()
	}
	return ""
}

// publish writes the pod's status, if it changed. A non-empty failed reason
// marks the pod as failed regardless of its containers. It reports whether the
// pod has finished for good.
func (w *worker) publish(failed string) bool {
	st := w.status(failed)
	dcte.Update(w.k.store, w.ns, w.name, func(p *corev1.Pod) error {
		if p.UID != w.uid {
			return dcte.ErrNoChange
		}
		for i := range st.Conditions {
			for _, old := range p.Status.Conditions {
				if old.Type == st.Conditions[i].Type && old.Status == st.Conditions[i].Status {
					st.Conditions[i].LastTransitionTime = old.LastTransitionTime
				}
			}
		}
		if p.Status.StartTime != nil {
			st.StartTime = p.Status.StartTime
		}
		if was := p.Status.Phase; was == corev1.PodSucceeded || was == corev1.PodFailed { // there is no way back
			st.Phase, st.Reason, st.Message = was, p.Status.Reason, p.Status.Message
			st.PodIP, st.PodIPs = p.Status.PodIP, p.Status.PodIPs
		}
		p.Status = *st
		return nil
	})
	return st.Phase == corev1.PodSucceeded || st.Phase == corev1.PodFailed
}

func (w *worker) status(failed string) *corev1.PodStatus {
	now := metav1.Now()
	ip := w.podIP()
	st := &corev1.PodStatus{
		HostIP: hostIP(), HostIPs: []corev1.HostIP{{IP: hostIP()}}, PodIP: ip, StartTime: &now,
		QOSClass: qosClass(&w.pod.Spec), ObservedGeneration: w.pod.Generation,
	}
	if ip != "" {
		st.PodIPs = []corev1.PodIP{{IP: ip}}
	}

	// Has the pod got past its init containers?
	initialized, initFailed := true, false
	for i := range w.pod.Spec.InitContainers {
		c := &w.pod.Spec.InitContainers[i]
		cs := w.containerStatus(c)
		cur := w.rt.latest(c.Name)
		if isSidecar(c) {
			initialized = initialized && w.sidecarStarted(c, cur)
		} else {
			doneNow := cur != nil && cur.State.Status == container.StateExited && cur.State.ExitCode == 0
			cs.Ready = doneNow
			initialized = initialized && doneNow
			if t := cs.State.Terminated; t != nil && t.ExitCode != 0 && w.pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
				initFailed = true
			}
		}
		st.InitContainerStatuses = append(st.InitContainerStatuses, *cs)
	}

	var running, succeeded, failedN, pending int
	allReady := true
	for i := range w.pod.Spec.Containers {
		c := &w.pod.Spec.Containers[i]
		cs := w.containerStatus(c)
		allReady = allReady && cs.Ready
		term := cs.State.Terminated
		switch {
		case cs.State.Running != nil:
			running++
			initialized = true
		case term != nil && !shouldRestart(w.pod.Spec.RestartPolicy, w.rt.latest(c.Name)):
			if term.ExitCode == 0 {
				succeeded++
			} else {
				failedN++
			}
		case term != nil || cs.LastTerminationState.Terminated != nil:
			running++ // between restarts still counts as Running
		default:
			pending++
		}
		st.ContainerStatuses = append(st.ContainerStatuses, *cs)
	}
	switch {
	case failed != "":
		st.Phase, st.Reason, st.Message = corev1.PodFailed, failed, "Pod was active on the node longer than the specified deadline"
	case initFailed:
		st.Phase = corev1.PodFailed
	case !initialized || pending > 0:
		st.Phase = corev1.PodPending
	case running > 0:
		st.Phase = corev1.PodRunning
	case failedN > 0:
		st.Phase = corev1.PodFailed
	default:
		st.Phase = corev1.PodSucceeded
	}
	finished := st.Phase == corev1.PodSucceeded || st.Phase == corev1.PodFailed

	cond := func(t corev1.PodConditionType, ok bool, reason, msg string) {
		c := corev1.PodCondition{Type: t, Status: corev1.ConditionTrue, LastTransitionTime: now, ObservedGeneration: w.pod.Generation}
		if !ok {
			c.Status, c.Reason, c.Message = corev1.ConditionFalse, reason, msg
		}
		st.Conditions = append(st.Conditions, c)
	}
	var unready []string
	for _, cs := range st.ContainerStatuses {
		if !cs.Ready {
			unready = append(unready, cs.Name)
		}
	}
	why, msg := "ContainersNotReady", fmt.Sprintf("containers with unready status: %v", unready)
	if finished {
		why, msg = "PodCompleted", ""
	}
	cond(corev1.PodReadyToStartContainers, w.rt.sandbox != nil, "", "")
	cond(corev1.PodInitialized, initialized, "ContainersNotInitialized", "containers with incomplete status")
	cond(corev1.PodReady, allReady && initialized && !finished, why, msg)
	cond(corev1.ContainersReady, allReady && initialized && !finished, why, msg)
	cond(corev1.PodScheduled, true, "", "")
	return st
}

// containerStatus describes one container, current and previous.
func (w *worker) containerStatus(c *corev1.Container) *corev1.ContainerStatus {
	cs := &corev1.ContainerStatus{Name: c.Name, Image: c.Image}
	no := false
	cs.Started = &no
	all := w.rt.containers[c.Name]
	if len(all) == 0 {
		wt, ok := w.waiting[c.Name]
		if !ok {
			wt = corev1.ContainerStateWaiting{Reason: "ContainerCreating"}
		}
		cs.State.Waiting = &wt
		return cs
	}
	cur := &all[0]
	cs.ContainerID, cs.ImageID = "docker://"+cur.ID, cur.Image
	cs.RestartCount = int32(attemptOf(cur))
	if isRunning(cur) {
		cs.State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(dockerTime(cur.State.StartedAt))}
		if p := w.probes[cur.ID]; p != nil {
			started := p.started.Load()
			cs.Started, cs.Ready = &started, started && p.ready.Load()
		}
	} else if wt, ok := w.waiting[c.Name]; ok {
		cs.State.Waiting = &wt
		cs.LastTerminationState.Terminated = w.terminated(c, cur)
		return cs
	} else {
		cs.State.Terminated = w.terminated(c, cur)
	}
	if len(all) > 1 {
		cs.LastTerminationState.Terminated = w.terminated(c, &all[1])
	}
	return cs
}

func (w *worker) terminated(c *corev1.Container, cur *container.InspectResponse) *corev1.ContainerStateTerminated {
	t := &corev1.ContainerStateTerminated{
		ExitCode: int32(cur.State.ExitCode), ContainerID: "docker://" + cur.ID,
		StartedAt:  metav1.NewTime(dockerTime(cur.State.StartedAt)),
		FinishedAt: metav1.NewTime(dockerTime(cur.State.FinishedAt)),
	}
	switch {
	case cur.State.OOMKilled:
		t.Reason = "OOMKilled"
	case cur.State.Status == container.StateCreated:
		t.Reason, t.Message = "StartError", cur.State.Error
		if t.ExitCode == 0 {
			t.ExitCode = 128
		}
	case t.ExitCode == 0:
		t.Reason = "Completed"
	default:
		t.Reason = "Error"
	}
	if t.Message == "" {
		if b, err := os.ReadFile(w.terminationLog(c, attemptOf(cur))); err == nil && len(b) > 0 {
			t.Message = string(b[:min(len(b), 4096)])
		} else if t.ExitCode != 0 && c.TerminationMessagePolicy == corev1.TerminationMessageFallbackToLogsOnError {
			t.Message = w.k.lastWords(cur)
		}
	}
	return t
}

func dockerTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || t.Year() < 2000 {
		return time.Time{}
	}
	return t
}

func qosClass(s *corev1.PodSpec) corev1.PodQOSClass {
	any, guaranteed := false, true
	for _, c := range s.Containers {
		for _, r := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
			req, hasReq := c.Resources.Requests[r]
			lim, hasLim := c.Resources.Limits[r]
			any = any || hasReq || hasLim
			guaranteed = guaranteed && hasLim && (!hasReq || req.Cmp(lim) == 0)
		}
	}
	switch {
	case !any:
		return corev1.PodQOSBestEffort
	case guaranteed:
		return corev1.PodQOSGuaranteed
	}
	return corev1.PodQOSBurstable
}
