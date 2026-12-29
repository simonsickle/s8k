package telebuk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	"github.com/vishvananda/netns"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/cri-streaming/pkg/streaming/remotecommand"
	metricsv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"

	"github.com/simonsickle/s8k/internal/vm"
)

// exitError reports a command's exit code to the streaming server.
type exitError struct{ code int }

func (e exitError) Error() string { return fmt.Sprintf("exit status %d", e.code) }

// ExitCode implements remotecommand.ExitError.
func (e exitError) ExitCode() int { return e.code }

// find returns the newest container of that name in the pod (or the one before
// it), without going through the pod's worker.
func (k *Kubelet) find(ctx context.Context, pod *corev1.Pod, name string, previous bool) (*container.InspectResponse, error) {
	w := &worker{k: k, uid: pod.UID}
	rt, err := w.observe(ctx)
	if err != nil {
		return nil, err
	}
	cs := rt.containers[name]
	if previous {
		if len(cs) < 2 {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("previous terminated container %q in pod %q not found", name, pod.Name))
		}
		return &cs[1], nil
	}
	if len(cs) == 0 {
		why := "ContainerCreating"
		for _, st := range append(append([]corev1.ContainerStatus(nil), pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...) {
			if st.Name == name && st.State.Waiting != nil {
				why = st.State.Waiting.Reason
			}
		}
		return nil, apierrors.NewBadRequest(fmt.Sprintf("container %q in pod %q is waiting to start: %s", name, pod.Name, why))
	}
	return &cs[0], nil
}

// Logs streams a container's output.
func (k *Kubelet) Logs(ctx context.Context, pod *corev1.Pod, o *corev1.PodLogOptions, w io.Writer) error {
	c, err := k.find(ctx, pod, o.Container, o.Previous)
	if err != nil {
		return err
	}
	opts := client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true, Follow: o.Follow, Timestamps: o.Timestamps}
	if o.Stream != nil {
		opts.ShowStdout = *o.Stream != corev1.LogStreamStderr
		opts.ShowStderr = *o.Stream != corev1.LogStreamStdout
	}
	if o.TailLines != nil {
		opts.Tail = strconv.FormatInt(*o.TailLines, 10)
	}
	switch {
	case o.SinceSeconds != nil:
		opts.Since = time.Now().Add(-time.Duration(*o.SinceSeconds) * time.Second).Format(time.RFC3339Nano)
	case o.SinceTime != nil:
		opts.Since = o.SinceTime.Format(time.RFC3339Nano)
	}
	r, err := k.docker.ContainerLogs(ctx, c.ID, opts)
	if err != nil {
		return err
	}
	defer r.Close()
	if o.LimitBytes != nil {
		w = &limitWriter{w, *o.LimitBytes}
	}
	if c.Config.Tty {
		_, err = io.Copy(w, r)
	} else {
		_, err = stdcopy.StdCopy(w, w, r)
	}
	if errors.Is(err, errLimit) {
		return nil
	}
	return err
}

var errLimit = errors.New("that is enough")

type limitWriter struct {
	w    io.Writer
	left int64
}

func (l *limitWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > l.left {
		n, _ := l.w.Write(p[:l.left])
		l.left = 0
		return n, errLimit
	}
	l.left -= int64(len(p))
	return l.w.Write(p)
}

// lastWords returns the end of a container's log, for termination messages.
func (k *Kubelet) lastWords(c *container.InspectResponse) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := k.docker.ContainerLogs(ctx, c.ID, client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true, Tail: "80"})
	if err != nil {
		return ""
	}
	defer r.Close()
	t := &strings.Builder{}
	if c.Config.Tty {
		io.Copy(t, r)
	} else {
		stdcopy.StdCopy(t, t, r)
	}
	s := t.String()
	return s[max(0, len(s)-2048):]
}

// running finds a container that can be talked to.
func (k *Kubelet) running(ctx context.Context, pod *corev1.Pod, name string) (*container.InspectResponse, error) {
	c, err := k.find(ctx, pod, name, false)
	if err != nil {
		return nil, err
	}
	if !isRunning(c) {
		return nil, fmt.Errorf("container %q is not running", name)
	}
	return c, nil
}

// Exec runs a command in a container.
func (k *Kubelet) Exec(ctx context.Context, pod *corev1.Pod, name string, cmd []string, in io.Reader, out, errw io.WriteCloser, tty bool, resize <-chan remotecommand.TerminalSize) error {
	c, err := k.running(ctx, pod, name)
	if err != nil {
		return err
	}
	return k.exec(ctx, c.ID, cmd, in, out, errw, tty, resize)
}

func (k *Kubelet) exec(ctx context.Context, id string, cmd []string, in io.Reader, out, errw io.Writer, tty bool, resize <-chan remotecommand.TerminalSize) error {
	ex, err := k.docker.ExecCreate(ctx, id, client.ExecCreateOptions{
		Cmd: cmd, TTY: tty, AttachStdin: in != nil, AttachStdout: true, AttachStderr: true,
	})
	if err != nil {
		return err
	}
	at, err := k.docker.ExecAttach(ctx, ex.ID, client.ExecAttachOptions{TTY: tty})
	if err != nil {
		return err
	}
	defer at.Close()
	go forwardResize(ctx, resize, func(h, w uint) {
		k.docker.ExecResize(ctx, ex.ID, client.ExecResizeOptions{Height: h, Width: w})
	})
	if err := pump(ctx, at.HijackedResponse, in, out, errw, tty); err != nil {
		return err
	}
	// The stream can end a moment before Docker notices the process has.
	for try := 0; ; try++ {
		st, err := k.docker.ExecInspect(ctx, ex.ID, client.ExecInspectOptions{})
		if err != nil {
			return err
		}
		if st.Running && try < 50 {
			if !sleep(ctx, 20*time.Millisecond) {
				return ctx.Err()
			}
			continue
		}
		if st.ExitCode != 0 {
			return exitError{st.ExitCode}
		}
		return nil
	}
}

// Attach connects to a container's main process.
func (k *Kubelet) Attach(ctx context.Context, pod *corev1.Pod, name string, in io.Reader, out, errw io.WriteCloser, tty bool, resize <-chan remotecommand.TerminalSize) error {
	c, err := k.running(ctx, pod, name)
	if err != nil {
		return err
	}
	at, err := k.docker.ContainerAttach(ctx, c.ID, client.ContainerAttachOptions{Stream: true, Stdin: in != nil, Stdout: true, Stderr: true})
	if err != nil {
		return err
	}
	defer at.Close()
	go forwardResize(ctx, resize, func(h, w uint) {
		k.docker.ContainerResize(ctx, c.ID, client.ContainerResizeOptions{Height: h, Width: w})
	})
	return pump(ctx, at.HijackedResponse, in, out, errw, c.Config.Tty)
}

func forwardResize(ctx context.Context, sizes <-chan remotecommand.TerminalSize, set func(h, w uint)) {
	if sizes == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case s, ok := <-sizes:
			if !ok {
				return
			}
			if s.Height > 0 && s.Width > 0 {
				set(uint(s.Height), uint(s.Width))
			}
		}
	}
}

// pump copies between a hijacked Docker connection and a client's streams
// until the process closes its end.
func pump(ctx context.Context, at client.HijackedResponse, in io.Reader, out, errw io.Writer, tty bool) error {
	stop := context.AfterFunc(ctx, at.Close)
	defer stop()
	if in != nil {
		go func() {
			io.Copy(at.Conn, in)
			at.CloseWrite()
		}()
	}
	if out == nil {
		out = io.Discard
	}
	if errw == nil {
		errw = io.Discard
	}
	var err error
	if tty {
		_, err = io.Copy(out, at.Reader)
	} else {
		_, err = stdcopy.StdCopy(out, errw, at.Reader)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// PortForward connects a stream to a port inside the pod, including ports that
// only listen on the pod's loopback.
func (k *Kubelet) PortForward(ctx context.Context, pod *corev1.Pod, port int32, stream io.ReadWriteCloser) error {
	w := &worker{k: k, uid: pod.UID, pod: pod}
	rt, err := w.observe(ctx)
	if err != nil {
		return err
	}
	if rt.sandbox == nil {
		return errors.New("pod is not running")
	}
	conn, err := dialInside(rt.sandbox.State.Pid, int(port))
	if err != nil {
		return err
	}
	defer conn.Close()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		io.Copy(conn, stream)
		if c, ok := conn.(*net.TCPConn); ok {
			c.CloseWrite()
		}
	}()
	io.Copy(stream, conn)
	stream.Close()
	conn.Close()
	wg.Wait()
	return nil
}

// dialInside dials localhost from inside a process's network namespace. The
// socket stays in the namespace; the thread that made it comes back.
func dialInside(pid, port int) (net.Conn, error) {
	type result struct {
		c   net.Conn
		err error
	}
	ch := make(chan result, 1)
	go func() {
		runtime.LockOSThread()
		home, err := netns.Get()
		if err != nil {
			runtime.UnlockOSThread()
			ch <- result{nil, err}
			return
		}
		defer home.Close()
		there, err := netns.GetFromPid(pid)
		if err != nil {
			runtime.UnlockOSThread()
			ch <- result{nil, err}
			return
		}
		defer there.Close()
		if err := netns.Set(there); err != nil {
			runtime.UnlockOSThread()
			ch <- result{nil, err}
			return
		}
		c, err := net.DialTimeout("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 10*time.Second)
		if err != nil {
			if c6, err6 := net.DialTimeout("tcp6", net.JoinHostPort("::1", strconv.Itoa(port)), 10*time.Second); err6 == nil {
				c, err = c6, nil
			}
		}
		// If the thread cannot come home, leave it locked and it dies with
		// this goroutine instead of confusing somebody else.
		if netns.Set(home) == nil {
			runtime.UnlockOSThread()
		}
		ch <- result{c, err}
	}()
	r := <-ch
	return r.c, r.err
}

// stopNow stops a container from outside its worker.
func (k *Kubelet) stopNow(ctx context.Context, id string, grace int64) {
	left := int(grace)
	k.docker.ContainerStop(context.WithoutCancel(ctx), id, client.ContainerStopOptions{Timeout: &left})
}

// ---- metrics ----

// PodMetrics measures pods, for kubectl top.
func (k *Kubelet) PodMetrics(ctx context.Context, pods []*corev1.Pod) []metricsv1beta1.PodMetrics {
	l, err := k.docker.ContainerList(ctx, client.ContainerListOptions{Filters: client.Filters{}.Add("label", labelInstance+"="+k.DataDir)})
	if err != nil {
		return nil
	}
	byUID := map[string]int{}
	out := make([]metricsv1beta1.PodMetrics, 0, len(pods))
	for _, p := range pods {
		byUID[string(p.UID)] = len(out)
		out = append(out, metricsv1beta1.PodMetrics{
			TypeMeta:   metav1.TypeMeta{Kind: "PodMetrics", APIVersion: "metrics.k8s.io/v1beta1"},
			ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace, Labels: p.Labels},
			Timestamp:  metav1.Now(), Window: metav1.Duration{Duration: time.Second},
			Containers: []metricsv1beta1.ContainerMetrics{},
		})
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, c := range l.Items {
		i, ok := byUID[c.Labels[labelUID]]
		if !ok || c.Labels[labelContainer] == sandboxName {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			use, err := k.usage(ctx, c.ID)
			if err != nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			out[i].Containers = append(out[i].Containers, metricsv1beta1.ContainerMetrics{Name: c.Labels[labelContainer], Usage: use})
		}()
	}
	wg.Wait()
	kept := out[:0]
	for _, m := range out {
		if len(m.Containers) > 0 {
			kept = append(kept, m)
		}
	}
	return kept
}

func (k *Kubelet) usage(ctx context.Context, id string) (corev1.ResourceList, error) {
	res, err := k.docker.ContainerStats(ctx, id, client.ContainerStatsOptions{IncludePreviousSample: true})
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var s container.StatsResponse
	if err := json.NewDecoder(res.Body).Decode(&s); err != nil {
		return nil, err
	}
	var nano int64
	if dt := s.Read.Sub(s.PreRead); dt > 0 && s.CPUStats.CPUUsage.TotalUsage >= s.PreCPUStats.CPUUsage.TotalUsage {
		nano = int64(float64(s.CPUStats.CPUUsage.TotalUsage-s.PreCPUStats.CPUUsage.TotalUsage) / dt.Seconds())
	}
	mem := s.MemoryStats.Usage
	for _, key := range []string{"total_inactive_file", "inactive_file"} { // cgroup v1, v2
		if v, ok := s.MemoryStats.Stats[key]; ok && v < mem {
			mem -= v
			break
		}
	}
	return corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewScaledQuantity(nano, resource.Nano),
		corev1.ResourceMemory: *resource.NewQuantity(int64(mem), resource.BinarySI),
	}, nil
}

// NodeMetrics measures the machine. The sum over all nodes is the same number.
func (k *Kubelet) NodeMetrics(ctx context.Context) metricsv1beta1.NodeMetrics {
	b0, t0 := vm.CPUTimes()
	sleep(ctx, 300*time.Millisecond)
	b1, t1 := vm.CPUTimes()
	var nano int64
	if t1 > t0 {
		nano = int64(float64(b1-b0) / float64(t1-t0) * float64(vm.CPUs()) * 1e9)
	}
	total, avail := vm.Memory()
	return metricsv1beta1.NodeMetrics{
		TypeMeta:   metav1.TypeMeta{Kind: "NodeMetrics", APIVersion: "metrics.k8s.io/v1beta1"},
		ObjectMeta: metav1.ObjectMeta{Name: vm.Name},
		Timestamp:  metav1.Now(), Window: metav1.Duration{Duration: 300 * time.Millisecond},
		Usage: corev1.ResourceList{
			corev1.ResourceCPU:    *resource.NewScaledQuantity(nano, resource.Nano),
			corev1.ResourceMemory: *resource.NewQuantity(total-avail, resource.BinarySI),
		},
	}
}
