package revresipa

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/cri-streaming/pkg/streaming/portforward"
	"k8s.io/cri-streaming/pkg/streaming/remotecommand"
	metricsv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/logs"
	"github.com/simonsickle/s8k/internal/vm"
)

const (
	streamIdle   = 4 * time.Hour
	streamCreate = 30 * time.Second
)

func (q *request) podSubresource() {
	pod, ok := dcte.Get[*corev1.Pod](q.s.Store, q.ns, q.name)
	if !ok {
		q.fail(apierrors.NewNotFound(q.k.GR(), q.name))
		return
	}
	switch q.sub {
	case "eviction":
		if q.r.Method != http.MethodPost {
			notFound(q.w)
			return
		}
		q.evict()
	case "log":
		q.podLogs(pod)
	case "exec", "attach":
		q.podExec(pod)
	case "portforward":
		if q.websocket() {
			return
		}
		if pod.Status.Phase != corev1.PodRunning {
			q.fail(apierrors.NewBadRequest(fmt.Sprintf("unable to forward port because pod is not running. Current status=%s", pod.Status.Phase)))
			return
		}
		opts, err := portforward.NewV4Options(q.r)
		if err != nil {
			q.fail(apierrors.NewBadRequest(err.Error()))
			return
		}
		portforward.ServePortForward(q.w, q.r, podStreams{q.s.Node, pod}, pod.Name, string(pod.UID), opts, streamIdle, streamCreate, portforward.SupportedProtocols)
	default:
		notFound(q.w)
	}
}

// websocket turns down websocket upgrades. Clients try websockets first and
// fall back to SPDY, a protocol deprecated in 2015, which we do support.
func (q *request) websocket() bool {
	if q.r.Header.Get("Upgrade") != "websocket" {
		return false
	}
	q.fail(apierrors.NewBadRequest("websockets are not supported; please fall back to SPDY"))
	return true
}

// pickContainer resolves which container a request means.
func pickContainer(pod *corev1.Pod, name string) (string, error) {
	if name == "" {
		name = pod.Annotations["kubectl.kubernetes.io/default-container"]
	}
	if name == "" {
		if len(pod.Spec.Containers) > 1 {
			var all []string
			for _, c := range pod.Spec.Containers {
				all = append(all, c.Name)
			}
			return "", apierrors.NewBadRequest(fmt.Sprintf("a container name must be specified for pod %s, choose one of: %v", pod.Name, all))
		}
		return pod.Spec.Containers[0].Name, nil
	}
	for _, c := range append(append([]corev1.Container(nil), pod.Spec.InitContainers...), pod.Spec.Containers...) {
		if c.Name == name {
			return name, nil
		}
	}
	return "", apierrors.NewBadRequest(fmt.Sprintf("container %s is not valid for pod %s", name, pod.Name))
}

func (q *request) podExec(pod *corev1.Pod) {
	if q.websocket() {
		return
	}
	container, err := pickContainer(pod, q.q.Get("container"))
	if err != nil {
		q.fail(err)
		return
	}
	if pod.Annotations[vm.AnnotationGoroutine] != "" {
		q.fail(apierrors.NewBadRequest("cannot exec into a goroutine"))
		return
	}
	opts := &remotecommand.Options{
		Stdin: isTrue(q.q.Get("stdin")), Stdout: isTrue(q.q.Get("stdout")),
		Stderr: isTrue(q.q.Get("stderr")), TTY: isTrue(q.q.Get("tty")),
	}
	if opts.TTY {
		opts.Stderr = false
	}
	if !opts.Stdin && !opts.Stdout && !opts.Stderr {
		q.fail(apierrors.NewBadRequest("you must specify at least 1 of stdin, stdout, stderr"))
		return
	}
	st := podStreams{q.s.Node, pod}
	if q.sub == "attach" {
		remotecommand.ServeAttach(q.w, q.r, st, pod.Name, string(pod.UID), container, opts, streamIdle, streamCreate, remotecommand.SupportedStreamingProtocols)
		return
	}
	cmd := q.q["command"]
	if len(cmd) == 0 {
		q.fail(apierrors.NewBadRequest("you must specify at least one command for the container"))
		return
	}
	remotecommand.ServeExec(q.w, q.r, st, pod.Name, string(pod.UID), container, cmd, opts, streamIdle, streamCreate, remotecommand.SupportedStreamingProtocols)
}

// podStreams adapts Node to the kubelet's own streaming server.
type podStreams struct {
	node Node
	pod  *corev1.Pod
}

func (p podStreams) ExecInContainer(ctx context.Context, _, _, container string, cmd []string, in io.Reader, out, err io.WriteCloser, tty bool, resize <-chan remotecommand.TerminalSize, _ time.Duration) error {
	return p.node.Exec(ctx, p.pod, container, cmd, in, out, err, tty, resize)
}

func (p podStreams) AttachContainer(ctx context.Context, _, _, container string, in io.Reader, out, err io.WriteCloser, tty bool, resize <-chan remotecommand.TerminalSize) error {
	return p.node.Attach(ctx, p.pod, container, in, out, err, tty, resize)
}

func (p podStreams) PortForward(ctx context.Context, _, _ string, port int32, stream io.ReadWriteCloser) error {
	return p.node.PortForward(ctx, p.pod, port, stream)
}

// flushWriter pushes every write to the client immediately.
type flushWriter struct {
	w     http.ResponseWriter
	wrote bool
}

func (f *flushWriter) Write(b []byte) (int, error) {
	f.wrote = true
	n, err := f.w.Write(b)
	if fl, ok := f.w.(http.Flusher); ok {
		fl.Flush()
	}
	return n, err
}

// logOptions decodes the query of a log request.
func logOptions(v url.Values) (*corev1.PodLogOptions, error) {
	o := &corev1.PodLogOptions{
		Container: v.Get("container"), Follow: isTrue(v.Get("follow")), Previous: isTrue(v.Get("previous")), Timestamps: isTrue(v.Get("timestamps")),
	}
	for name, dst := range map[string]**int64{"sinceSeconds": &o.SinceSeconds, "tailLines": &o.TailLines, "limitBytes": &o.LimitBytes} {
		if s := v.Get(name); s != "" {
			n, err := strconv.ParseInt(s, 10, 64)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("%s: %q is not a number of the right kind", name, s)
			}
			*dst = &n
		}
	}
	if s := v.Get("sinceTime"); s != "" {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return nil, fmt.Errorf("sinceTime: %w", err)
		}
		at := metav1.NewTime(t)
		o.SinceTime = &at
	}
	if s := v.Get("stream"); s != "" {
		o.Stream = &s
	}
	return o, nil
}

func (q *request) podLogs(pod *corev1.Pod) {
	opts, err := logOptions(q.q)
	if err != nil {
		q.fail(apierrors.NewBadRequest(err.Error()))
		return
	}
	if opts.Container, err = pickContainer(pod, opts.Container); err != nil {
		q.fail(err)
		return
	}
	q.w.Header().Set("Content-Type", "text/plain")
	fw := &flushWriter{w: q.w}
	if name := pod.Annotations[vm.AnnotationGoroutine]; name != "" {
		goroutineLogs(q.r.Context(), name, opts, fw)
		return
	}
	if err := q.s.Node.Logs(q.r.Context(), pod, opts, fw); err != nil && q.r.Context().Err() == nil {
		if !fw.wrote {
			q.fail(err)
			return
		}
		log.Printf("logs of %s/%s: %v", pod.Namespace, pod.Name, err)
	}
}

// goroutineLogs serves the logs of the control plane "pods".
func goroutineLogs(ctx context.Context, name string, opts *corev1.PodLogOptions, w io.Writer) {
	l, ok := logs.Lookup(name)
	if !ok {
		return
	}
	lines, more, stop := l.Follow()
	defer stop()
	if n := opts.TailLines; n != nil && int64(len(lines)) > *n {
		lines = lines[int64(len(lines))-*n:]
	}
	var since time.Time
	if opts.SinceSeconds != nil {
		since = time.Now().Add(-time.Duration(*opts.SinceSeconds) * time.Second)
	} else if opts.SinceTime != nil {
		since = opts.SinceTime.Time
	}
	put := func(ln logs.Line) {
		if ln.At.Before(since) {
			return
		}
		if opts.Timestamps {
			fmt.Fprintf(w, "%s ", ln.At.Format(time.RFC3339Nano))
		}
		fmt.Fprintln(w, ln.Text)
	}
	for _, ln := range lines {
		put(ln)
	}
	for opts.Follow {
		select {
		case <-ctx.Done():
			return
		case ln := <-more:
			put(ln)
		}
	}
}

// metrics serves metrics.k8s.io, for kubectl top.
func (s *Server) metrics(w http.ResponseWriter, r *http.Request, seg []string) {
	if r.Method != http.MethodGet {
		notFound(w)
		return
	}
	f, err := (&request{q: r.URL.Query()}).filter()
	if err != nil {
		writeError(w, err)
		return
	}
	ns := ""
	if len(seg) >= 3 && seg[0] == "namespaces" {
		ns, seg = seg[1], seg[2:]
	}
	switch seg[0] {
	case "nodes":
		m := s.Node.NodeMetrics(r.Context())
		if len(seg) > 1 {
			writeJSON(w, http.StatusOK, &m)
			return
		}
		writeJSON(w, http.StatusOK, &metricsv1beta1.NodeMetricsList{
			TypeMeta: metav1.TypeMeta{Kind: "NodeMetricsList", APIVersion: metricsGV.String()},
			Items:    []metricsv1beta1.NodeMetrics{m},
		})
	case "pods":
		var pods []*corev1.Pod
		for _, p := range dcte.List[*corev1.Pod](s.Store, ns) {
			if f.match(p) && p.Status.Phase == corev1.PodRunning && (len(seg) == 1 || p.Name == seg[1]) {
				pods = append(pods, p)
			}
		}
		items := s.Node.PodMetrics(r.Context(), pods)
		if len(seg) > 1 {
			if len(items) == 0 {
				writeError(w, apierrors.NewNotFound(metricsGV.WithResource("pods").GroupResource(), seg[1]))
				return
			}
			writeJSON(w, http.StatusOK, &items[0])
			return
		}
		if items == nil {
			items = []metricsv1beta1.PodMetrics{}
		}
		writeJSON(w, http.StatusOK, &metricsv1beta1.PodMetricsList{
			TypeMeta: metav1.TypeMeta{Kind: "PodMetricsList", APIVersion: metricsGV.String()}, Items: items,
		})
	default:
		notFound(w)
	}
}
