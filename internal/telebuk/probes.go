package telebuk

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/moby/moby/api/types/container"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// prober asks one container how it is doing until it stops answering.
type prober struct {
	cancel  context.CancelFunc
	started atomic.Bool
	ready   atomic.Bool
}

func (p *prober) stop() {
	p.ready.Store(false)
	p.cancel()
}

// stopProbes stops probing one container, or all of them.
func (w *worker) stopProbes(c *container.InspectResponse) {
	for id, p := range w.probes {
		if c == nil || c.ID == id {
			p.stop()
			delete(w.probes, id)
		}
	}
}

// manageProbes gives every running container a prober, and nobody else.
func (w *worker) manageProbes() {
	live := map[string]bool{}
	for _, cs := range [][]corev1.Container{w.pod.Spec.InitContainers, w.pod.Spec.Containers} {
		for i := range cs {
			c := &cs[i]
			cur := w.rt.latest(c.Name)
			if !isRunning(cur) {
				continue
			}
			live[cur.ID] = true
			if w.probes[cur.ID] == nil {
				ctx, cancel := context.WithCancel(w.pullCtx)
				p := &prober{cancel: cancel}
				p.started.Store(c.StartupProbe == nil)
				p.ready.Store(c.ReadinessProbe == nil)
				w.probes[cur.ID] = p
				if c.StartupProbe != nil || c.ReadinessProbe != nil || c.LivenessProbe != nil {
					go w.probe(ctx, p, w.pod, c.DeepCopy(), *cur, w.podIP())
				}
			}
		}
	}
	for id, p := range w.probes {
		if !live[id] {
			p.stop()
			delete(w.probes, id)
		}
	}
}

func (w *worker) probe(ctx context.Context, p *prober, pod *corev1.Pod, c *corev1.Container, cur container.InspectResponse, ip string) {
	kill := func(kind string, probe *corev1.Probe) {
		w.k.rec.Normal(pod, "Killing", "Container %s failed %s probe, will be restarted", c.Name, kind)
		grace := int64(corev1.DefaultTerminationGracePeriodSeconds)
		if g := pod.Spec.TerminationGracePeriodSeconds; g != nil {
			grace = *g
		}
		if g := probe.TerminationGracePeriodSeconds; g != nil {
			grace = *g
		}
		p.ready.Store(false)
		w.poke()
		// Not stopContainer: that belongs to the worker's goroutine.
		w.k.stopNow(ctx, cur.ID, grace)
	}
	if s := c.StartupProbe; s != nil {
		if !w.loop(ctx, pod, c, cur.ID, ip, "Startup", s, func(ok bool) bool { return ok }) {
			if ctx.Err() == nil {
				kill("startup", s)
			}
			return
		}
		p.started.Store(true)
		w.poke()
	}
	if r := c.ReadinessProbe; r != nil {
		go w.loop(ctx, pod, c, cur.ID, ip, "Readiness", r, func(ok bool) bool {
			if ctx.Err() == nil && p.ready.Swap(ok) != ok {
				w.poke()
			}
			return false
		})
	}
	if l := c.LivenessProbe; l != nil {
		if !w.loop(ctx, pod, c, cur.ID, ip, "Liveness", l, func(bool) bool { return false }) && ctx.Err() == nil {
			kill("liveness", l)
		}
	}
}

// loop runs one probe periodically, calling settle whenever enough consecutive
// results agree. It returns true once settle does, and false when the context
// ends or, for startup and liveness probes, when the failure threshold is hit.
func (w *worker) loop(ctx context.Context, pod *corev1.Pod, c *corev1.Container, id, ip, kind string, p *corev1.Probe, settle func(ok bool) bool) bool {
	period := time.Duration(max(p.PeriodSeconds, 1)) * time.Second
	timeout := time.Duration(max(p.TimeoutSeconds, 1)) * time.Second
	if !sleep(ctx, time.Duration(p.InitialDelaySeconds)*time.Second) {
		return false
	}
	good, bad := int32(0), int32(0)
	for {
		pctx, cancel := context.WithTimeout(ctx, timeout)
		err := w.k.check(pctx, &p.ProbeHandler, id, ip, c)
		cancel()
		if ctx.Err() != nil {
			return false
		}
		if err == nil {
			good, bad = good+1, 0
			if good >= max(p.SuccessThreshold, 1) && settle(true) {
				return true
			}
		} else {
			good, bad = 0, bad+1
			w.k.rec.Warning(pod, "Unhealthy", "%s probe failed: %v", kind, err)
			if bad >= max(p.FailureThreshold, 1) {
				settle(false)
				if kind != "Readiness" {
					return false
				}
			}
		}
		if !sleep(ctx, period) {
			return false
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// probeClient trusts everybody, like kubelet's, and never uses a proxy.
var probeClient = &http.Client{
	Transport: &http.Transport{
		TLSClientConfig:   &tls.Config{InsecureSkipVerify: true},
		DisableKeepAlives: true,
		Proxy:             nil,
	},
	CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if r.URL.Hostname() != via[0].URL.Hostname() || len(via) >= 10 {
			return http.ErrUseLastResponse
		}
		return nil
	},
}

func (k *Kubelet) check(ctx context.Context, h *corev1.ProbeHandler, id, ip string, c *corev1.Container) error {
	switch {
	case h.Exec != nil:
		out := &tail{max: 1024}
		if err := k.exec(ctx, id, h.Exec.Command, nil, nopCloser{out}, nopCloser{out}, false, nil); err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("command timed out: %q", h.Exec.Command)
			}
			var ee exitError
			if errors.As(err, &ee) {
				return errors.New(strings.TrimSpace(out.String()))
			}
			return err
		}
		return nil
	case h.HTTPGet != nil:
		return httpGet(ctx, h.HTTPGet, ip, c)
	case h.TCPSocket != nil:
		port, err := resolvePort(h.TCPSocket.Port, c)
		if err != nil {
			return err
		}
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort(orDefault(h.TCPSocket.Host, ip), strconv.Itoa(port)))
		if err != nil {
			return err
		}
		return conn.Close()
	case h.GRPC != nil:
		conn, err := grpc.NewClient("passthrough:///"+net.JoinHostPort(ip, strconv.Itoa(int(h.GRPC.Port))),
			grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy())
		if err != nil {
			return err
		}
		defer conn.Close()
		req := &grpc_health_v1.HealthCheckRequest{}
		if h.GRPC.Service != nil {
			req.Service = *h.GRPC.Service
		}
		res, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, req)
		if err != nil {
			return err
		}
		if res.Status != grpc_health_v1.HealthCheckResponse_SERVING {
			return fmt.Errorf("service unhealthy (responded with %q)", res.Status)
		}
		return nil
	}
	return errors.New("probe has no handler")
}

func httpGet(ctx context.Context, g *corev1.HTTPGetAction, ip string, c *corev1.Container) error {
	port, err := resolvePort(g.Port, c)
	if err != nil {
		return err
	}
	url := strings.ToLower(string(g.Scheme)) + "://" + net.JoinHostPort(orDefault(g.Host, ip), strconv.Itoa(port)) + "/" + strings.TrimPrefix(g.Path, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "kube-probe/1.38")
	req.Header.Set("Accept", "*/*")
	for _, h := range g.HTTPHeaders {
		if strings.EqualFold(h.Name, "Host") {
			req.Host = h.Value
		} else {
			req.Header.Add(h.Name, h.Value)
		}
	}
	res, err := probeClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	io.Copy(io.Discard, io.LimitReader(res.Body, 10<<10))
	if res.StatusCode < 200 || res.StatusCode >= 400 {
		return fmt.Errorf("HTTP probe failed with statuscode: %d", res.StatusCode)
	}
	return nil
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

func resolvePort(p intstr.IntOrString, c *corev1.Container) (int, error) {
	if p.Type == intstr.Int {
		return p.IntValue(), nil
	}
	for _, cp := range c.Ports {
		if cp.Name == p.StrVal {
			return int(cp.ContainerPort), nil
		}
	}
	if n, err := strconv.Atoi(p.StrVal); err == nil {
		return n, nil
	}
	return 0, fmt.Errorf("container %s has no port named %q", c.Name, p.StrVal)
}

// runHook runs a postStart or preStop hook.
func (k *Kubelet) runHook(ctx context.Context, h *corev1.LifecycleHandler, id, ip string, c *corev1.Container) error {
	if h.Sleep != nil {
		sleep(ctx, time.Duration(h.Sleep.Seconds)*time.Second)
		return nil
	}
	return k.check(ctx, &corev1.ProbeHandler{Exec: h.Exec, HTTPGet: h.HTTPGet, TCPSocket: h.TCPSocket}, id, ip, c)
}

// tail remembers the first max bytes written to it.
type tail struct {
	b   []byte
	max int
}

func (t *tail) Write(p []byte) (int, error) {
	t.b = append(t.b, p[:min(len(p), t.max-len(t.b))]...)
	return len(p), nil
}

func (t *tail) String() string { return string(t.b) }

type nopCloser struct{ io.Writer }

func (nopCloser) Close() error { return nil }
