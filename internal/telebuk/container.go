package telebuk

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/vm"
)

func hostIP() string { return vm.IP() }

func (w *worker) labels(name string, attempt int) map[string]string {
	return map[string]string{
		labelInstance: w.k.DataDir, labelUID: string(w.uid), labelNamespace: w.ns, labelPod: w.name,
		labelContainer: name, labelAttempt: strconv.Itoa(attempt),
	}
}

func (w *worker) containerName(name string, attempt int) string {
	// The same naming scheme dockershim used, rest its soul.
	return fmt.Sprintf("s8k_%s_%s_%s_%s_%d", name, w.name, w.ns, w.uid, attempt)
}

// logConfig keeps one chatty pod from filling the only disk.
var logConfig = container.LogConfig{Type: "json-file", Config: map[string]string{"max-size": "10m", "max-file": "3"}}

func (w *worker) startSandbox(ctx context.Context) (time.Duration, error) {
	for _, id := range w.rt.dead {
		w.k.docker.ContainerRemove(ctx, id, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	}
	w.rt.dead = nil
	if !w.k.images.present(ctx, w.k.PauseImage) {
		pod := w.pod
		retry, err := w.k.images.ensure(w.pullCtx, string(w.uid)+"/"+sandboxName, w.k.PauseImage, nil, w.poke, func(err error, _ time.Duration) {
			if err != nil && w.pullCtx.Err() == nil {
				w.k.rec.Warning(pod, "FailedCreatePodSandBox", "Failed to pull the pause image %q: %v", w.k.PauseImage, err)
			}
		})
		if errors.Is(err, errPulling) {
			return 0, err
		}
		if err != nil {
			return retry, err
		}
	}
	sp := &w.pod.Spec
	hostname := sp.Hostname
	if hostname == "" {
		hostname = w.name
	}
	if len(hostname) > 63 {
		hostname = strings.TrimRight(hostname[:63], "-.")
	}
	cfg := &container.Config{Image: w.k.PauseImage, Labels: w.labels(sandboxName, 0), ExposedPorts: network.PortSet{}, Healthcheck: noHealthcheck}
	hc := &container.HostConfig{LogConfig: logConfig, IpcMode: container.IPCModeShareable, OomScoreAdj: int(w.k.oomScore.Load()), PortBindings: network.PortMap{}}
	if sp.HostIPC {
		hc.IpcMode = "host"
	}
	if sp.HostPID {
		hc.PidMode = "host"
	}
	if sp.HostNetwork {
		hc.NetworkMode = "host"
	} else {
		cfg.Hostname = hostname
		hc.NetworkMode = container.NetworkMode(w.k.Network)
		for _, cs := range [][]corev1.Container{sp.InitContainers, sp.Containers} {
			for _, c := range cs {
				for _, p := range c.Ports {
					if p.HostPort == 0 {
						continue
					}
					port, ok := network.PortFrom(uint16(p.ContainerPort), network.IPProtocol(strings.ToLower(string(p.Protocol))))
					if !ok {
						continue
					}
					b := network.PortBinding{HostPort: strconv.Itoa(int(p.HostPort))}
					if p.HostIP != "" {
						ip, err := netip.ParseAddr(p.HostIP)
						if err != nil {
							return 30 * time.Second, fmt.Errorf("hostIP: %w", err)
						}
						b.HostIP = ip
					}
					cfg.ExposedPorts[port] = struct{}{}
					hc.PortBindings[port] = append(hc.PortBindings[port], b)
				}
			}
		}
	}
	if sc := sp.SecurityContext; sc != nil && len(sc.Sysctls) > 0 {
		hc.Sysctls = map[string]string{}
		for _, s := range sc.Sysctls {
			hc.Sysctls[s.Name] = s.Value
		}
	}
	for _, a := range sp.HostAliases {
		for _, h := range a.Hostnames {
			hc.ExtraHosts = append(hc.ExtraHosts, h+":"+a.IP)
		}
	}
	// A leftover with our name can only be a half-made one.
	name := w.containerName(sandboxName, 0)
	w.k.docker.ContainerRemove(ctx, name, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	res, err := w.k.docker.ContainerCreate(ctx, client.ContainerCreateOptions{Name: name, Config: cfg, HostConfig: hc})
	if err != nil {
		return 5 * time.Second, err
	}
	if _, err := w.k.docker.ContainerStart(ctx, res.ID, client.ContainerStartOptions{}); err != nil {
		w.k.docker.ContainerRemove(ctx, res.ID, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
		// Every version of runc has its own words for not being allowed to set
		// oom_score_adj, and some only say EOF. So on any complaint from it, ask
		// for less.
		if strings.Contains(err.Error(), "OCI runtime create failed") && hc.OomScoreAdj != 0 {
			if w.k.oomScore.Swap(0) != 0 {
				log.Printf("this VM may not let us protect pause containers from the OOM killer (%v); they will have to take their chances", err)
			}
			return w.startSandbox(ctx)
		}
		return 5 * time.Second, err
	}
	in, err := w.k.docker.ContainerInspect(ctx, res.ID, client.ContainerInspectOptions{})
	if err != nil {
		return time.Second, err
	}
	w.rt.sandbox = &in.Container
	return 0, nil
}

// noHealthcheck disables the image's HEALTHCHECK. We have probes at home.
var noHealthcheck = &container.HealthConfig{Test: []string{"NONE"}}

func (w *worker) terminationLog(c *corev1.Container, attempt int) string {
	return filepath.Join(w.dir, "termination", fmt.Sprintf("%s-%d", c.Name, attempt))
}

func (w *worker) createContainer(ctx context.Context, c *corev1.Container, attempt int) (string, error) {
	sp := &w.pod.Spec
	env, err := w.k.environment(w.pod, c, w.podIP())
	if err != nil {
		return "", err
	}
	vars := map[string]string{}
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		vars[k] = v
	}
	cfg := &container.Config{
		Image: c.Image, Env: env, WorkingDir: c.WorkingDir,
		Tty: c.TTY, OpenStdin: c.Stdin, StdinOnce: c.StdinOnce,
		Labels: w.labels(c.Name, attempt), Healthcheck: noHealthcheck,
	}
	cfg.Labels[labelSandbox] = w.rt.sandbox.ID
	cfg.Labels[labelImage] = c.Image
	for _, a := range c.Command {
		cfg.Entrypoint = append(cfg.Entrypoint, expand(a, vars))
	}
	for _, a := range c.Args {
		cfg.Cmd = append(cfg.Cmd, expand(a, vars))
	}
	if l := c.Lifecycle; l != nil && l.StopSignal != nil {
		cfg.StopSignal = string(*l.StopSignal)
	}

	sandbox := "container:" + w.rt.sandbox.ID
	hc := &container.HostConfig{
		LogConfig: logConfig, NetworkMode: container.NetworkMode(sandbox), IpcMode: container.IpcMode(sandbox),
		RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled},
	}
	switch {
	case sp.HostPID:
		hc.PidMode = "host"
	case sp.ShareProcessNamespace != nil && *sp.ShareProcessNamespace:
		hc.PidMode = container.PidMode(sandbox)
	}
	if err := w.security(ctx, c, cfg, hc); err != nil {
		return "", err
	}
	limits(c, hc)
	if err := w.binds(c, attempt, vars, hc); err != nil {
		return "", err
	}

	name := w.containerName(c.Name, attempt)
	w.k.docker.ContainerRemove(ctx, name, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	res, err := w.k.docker.ContainerCreate(ctx, client.ContainerCreateOptions{Name: name, Config: cfg, HostConfig: hc})
	if err != nil {
		return "", err
	}
	return res.ID, nil
}

// limits translates resources. Requests become CPU shares; limits larger than
// the machine become the machine.
func limits(c *corev1.Container, hc *container.HostConfig) {
	if q, ok := c.Resources.Requests[corev1.ResourceCPU]; ok {
		hc.CPUShares = max(q.MilliValue()*1024/1000, 2)
	}
	if q, ok := c.Resources.Limits[corev1.ResourceCPU]; ok && q.Sign() > 0 {
		hc.NanoCPUs = min(max(q.MilliValue(), 10), int64(vm.CPUs())*1000) * 1e6
	}
	if q, ok := c.Resources.Limits[corev1.ResourceMemory]; ok && q.Sign() > 0 {
		hc.Memory = max(q.Value(), 6<<20) // Docker refuses less than 6 MiB
		hc.MemorySwap = hc.Memory
	}
}

func (w *worker) security(ctx context.Context, c *corev1.Container, cfg *container.Config, hc *container.HostConfig) error {
	psc := w.pod.Spec.SecurityContext
	if psc == nil {
		psc = &corev1.PodSecurityContext{}
	}
	sc := c.SecurityContext
	if sc == nil {
		sc = &corev1.SecurityContext{}
	}
	pick := func(a, b *int64) *int64 {
		if a != nil {
			return a
		}
		return b
	}
	uid, gid := pick(sc.RunAsUser, psc.RunAsUser), pick(sc.RunAsGroup, psc.RunAsGroup)
	var imageUser string
	if in, err := w.k.docker.ImageInspect(ctx, c.Image); err == nil && in.Config != nil {
		imageUser = in.Config.User
	}
	if uid != nil {
		cfg.User = strconv.FormatInt(*uid, 10)
	}
	if gid != nil {
		if cfg.User == "" {
			cfg.User, _, _ = strings.Cut(imageUser, ":")
			if cfg.User == "" {
				cfg.User = "0"
			}
		}
		cfg.User += ":" + strconv.FormatInt(*gid, 10)
	}
	nonRoot := sc.RunAsNonRoot
	if nonRoot == nil {
		nonRoot = psc.RunAsNonRoot
	}
	if nonRoot != nil && *nonRoot {
		u, _, _ := strings.Cut(imageUser, ":")
		switch {
		case uid != nil && *uid == 0:
			return errors.New("container's runAsUser breaks non-root policy")
		case uid == nil && (u == "" || u == "0" || u == "root"):
			return errors.New("container has runAsNonRoot and image will run as root")
		case uid == nil:
			if _, err := strconv.Atoi(u); err != nil {
				return fmt.Errorf("container has runAsNonRoot and image has non-numeric user (%s), cannot verify user is non-root", u)
			}
		}
	}
	if psc.FSGroup != nil {
		hc.GroupAdd = append(hc.GroupAdd, strconv.FormatInt(*psc.FSGroup, 10))
	}
	for _, g := range psc.SupplementalGroups {
		hc.GroupAdd = append(hc.GroupAdd, strconv.FormatInt(g, 10))
	}
	hc.Privileged = sc.Privileged != nil && *sc.Privileged
	hc.ReadonlyRootfs = sc.ReadOnlyRootFilesystem != nil && *sc.ReadOnlyRootFilesystem
	if sc.AllowPrivilegeEscalation != nil && !*sc.AllowPrivilegeEscalation {
		hc.SecurityOpt = append(hc.SecurityOpt, "no-new-privileges")
	}
	if sc.Capabilities != nil {
		for _, a := range sc.Capabilities.Add {
			hc.CapAdd = append(hc.CapAdd, string(a))
		}
		for _, d := range sc.Capabilities.Drop {
			hc.CapDrop = append(hc.CapDrop, string(d))
		}
	}
	seccomp := sc.SeccompProfile
	if seccomp == nil {
		seccomp = psc.SeccompProfile
	}
	if seccomp != nil {
		switch seccomp.Type {
		case corev1.SeccompProfileTypeUnconfined:
			hc.SecurityOpt = append(hc.SecurityOpt, "seccomp=unconfined")
		case corev1.SeccompProfileTypeLocalhost:
			return errors.New("localhost seccomp profiles are not supported; refusing to run without the one you asked for")
		}
	}
	armor := sc.AppArmorProfile
	if armor == nil {
		armor = psc.AppArmorProfile
	}
	if armor != nil {
		switch armor.Type {
		case corev1.AppArmorProfileTypeUnconfined:
			hc.SecurityOpt = append(hc.SecurityOpt, "apparmor=unconfined")
		case corev1.AppArmorProfileTypeLocalhost:
			if armor.LocalhostProfile != nil {
				hc.SecurityOpt = append(hc.SecurityOpt, "apparmor="+*armor.LocalhostProfile)
			}
		}
	}
	return nil
}

func (w *worker) binds(c *corev1.Container, attempt int, vars map[string]string, hc *container.HostConfig) error {
	hasResolv := false
	for _, m := range c.VolumeMounts {
		src, ok := w.mounts[m.Name]
		if !ok {
			return fmt.Errorf("volume %q is not mounted", m.Name)
		}
		readOnly := m.ReadOnly
		for _, v := range w.pod.Spec.Volumes {
			if v.Name == m.Name && (v.ConfigMap != nil || v.Secret != nil || v.Projected != nil || v.DownwardAPI != nil ||
				(v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ReadOnly)) {
				readOnly = true
			}
		}
		sub := m.SubPath
		if m.SubPathExpr != "" {
			sub = expand(m.SubPathExpr, vars)
		}
		if sub != "" {
			var err error
			if src, err = subPath(src, sub); err != nil {
				return fmt.Errorf("volume %q subPath %q: %w", m.Name, sub, err)
			}
		}
		target := m.MountPath
		if !strings.HasPrefix(target, "/") {
			target = "/" + target
		}
		hasResolv = hasResolv || target == "/etc/resolv.conf"
		bo := &mount.BindOptions{}
		if m.MountPropagation != nil {
			switch *m.MountPropagation {
			case corev1.MountPropagationHostToContainer:
				bo.Propagation = mount.PropagationRSlave
			case corev1.MountPropagationBidirectional:
				bo.Propagation = mount.PropagationRShared
			}
		}
		hc.Mounts = append(hc.Mounts, mount.Mount{Type: mount.TypeBind, Source: src, Target: target, ReadOnly: readOnly, BindOptions: bo})
	}
	if !hasResolv {
		path := filepath.Join(w.dir, "resolv.conf")
		if err := os.WriteFile(path, []byte(w.k.resolvConf(w.pod)), 0o644); err != nil {
			return err
		}
		hc.Mounts = append(hc.Mounts, mount.Mount{Type: mount.TypeBind, Source: path, Target: "/etc/resolv.conf"})
	}
	if c.TerminationMessagePath != "" {
		path := w.terminationLog(c, attempt)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, nil, 0o666); err != nil {
			return err
		}
		os.Chmod(path, 0o666) // whatever the umask says; any user may have last words
		hc.Mounts = append(hc.Mounts, mount.Mount{Type: mount.TypeBind, Source: path, Target: c.TerminationMessagePath})
	}
	return nil
}

func (k *Kubelet) resolvConf(pod *corev1.Pod) string {
	var servers, search, options []string
	host := func() {
		b, err := os.ReadFile("/run/systemd/resolve/resolv.conf") // the real servers, not the stub
		if err != nil {
			b, _ = os.ReadFile("/etc/resolv.conf")
		}
		for _, line := range strings.Split(string(b), "\n") {
			f := strings.Fields(line)
			if len(f) < 2 {
				continue
			}
			switch f[0] {
			case "nameserver":
				servers = append(servers, f[1])
			case "search", "domain":
				search = append(search, f[1:]...)
			}
		}
	}
	switch {
	case pod.Spec.DNSPolicy == corev1.DNSNone:
	case pod.Spec.DNSPolicy == corev1.DNSDefault, pod.Spec.HostNetwork && pod.Spec.DNSPolicy == corev1.DNSClusterFirst:
		host()
	default:
		servers = []string{k.DNSIP}
		search = []string{pod.Namespace + ".svc.cluster.local", "svc.cluster.local", "cluster.local"}
		options = []string{"ndots:5"}
	}
	if d := pod.Spec.DNSConfig; d != nil {
		servers = append(servers, d.Nameservers...)
		search = append(search, d.Searches...)
		for _, o := range d.Options {
			if o.Value != nil {
				options = append(options, o.Name+":"+*o.Value)
			} else {
				options = append(options, o.Name)
			}
		}
	}
	var b strings.Builder
	if len(search) > 0 {
		fmt.Fprintf(&b, "search %s\n", strings.Join(search, " "))
	}
	for _, s := range servers {
		fmt.Fprintf(&b, "nameserver %s\n", s)
	}
	if len(options) > 0 {
		fmt.Fprintf(&b, "options %s\n", strings.Join(options, " "))
	}
	return b.String()
}

// ---- environment ----

// environment assembles a container's variables in the order kubelet does:
// service links, envFrom, then env, later entries winning.
func (k *Kubelet) environment(pod *corev1.Pod, c *corev1.Container, ip string) ([]string, error) {
	vals := map[string]string{}
	if pod.Spec.EnableServiceLinks == nil || *pod.Spec.EnableServiceLinks {
		// KUBERNETES_SERVICE_HOST is deliberately absent: programs take it as
		// a sign that they may call the API, and here they may not.
		for _, s := range dcte.List[*corev1.Service](k.store, pod.Namespace) {
			serviceLinks(s, vals)
		}
	}
	for _, f := range c.EnvFrom {
		switch {
		case f.ConfigMapRef != nil:
			cm, ok := dcte.Get[*corev1.ConfigMap](k.store, pod.Namespace, f.ConfigMapRef.Name)
			if !ok {
				if f.ConfigMapRef.Optional != nil && *f.ConfigMapRef.Optional {
					continue
				}
				return nil, fmt.Errorf("configmap %q not found", f.ConfigMapRef.Name)
			}
			for key, v := range cm.Data {
				vals[f.Prefix+key] = v
			}
		case f.SecretRef != nil:
			s, ok := dcte.Get[*corev1.Secret](k.store, pod.Namespace, f.SecretRef.Name)
			if !ok {
				if f.SecretRef.Optional != nil && *f.SecretRef.Optional {
					continue
				}
				return nil, fmt.Errorf("secret %q not found", f.SecretRef.Name)
			}
			for key, v := range s.Data {
				vals[f.Prefix+key] = string(v)
			}
		}
	}
	for _, e := range c.Env {
		if e.ValueFrom == nil {
			vals[e.Name] = expand(e.Value, vals)
			continue
		}
		v, ok, err := k.valueFrom(pod, c, e.ValueFrom, ip)
		if err != nil {
			return nil, err
		}
		if ok {
			vals[e.Name] = v
		}
	}
	out := make([]string, 0, len(vals))
	for name, v := range vals {
		out = append(out, name+"="+v)
	}
	sort.Strings(out)
	return out, nil
}

func serviceLinks(s *corev1.Service, vals map[string]string) {
	if s.Spec.ClusterIP == "" || s.Spec.ClusterIP == corev1.ClusterIPNone || len(s.Spec.Ports) == 0 {
		return
	}
	p := strings.ToUpper(strings.ReplaceAll(s.Name, "-", "_"))
	if p == "KUBERNETES" {
		return
	}
	first := strconv.Itoa(int(s.Spec.Ports[0].Port))
	vals[p+"_SERVICE_HOST"] = s.Spec.ClusterIP
	vals[p+"_SERVICE_PORT"] = first
	for i, sp := range s.Spec.Ports {
		n, proto := strconv.Itoa(int(sp.Port)), strings.ToLower(string(sp.Protocol))
		url := proto + "://" + s.Spec.ClusterIP + ":" + n
		if i == 0 {
			vals[p+"_PORT"] = url
		}
		if sp.Name != "" {
			vals[p+"_SERVICE_PORT_"+strings.ToUpper(strings.ReplaceAll(sp.Name, "-", "_"))] = n
		}
		pre := p + "_PORT_" + n + "_" + strings.ToUpper(proto)
		vals[pre], vals[pre+"_PROTO"], vals[pre+"_PORT"], vals[pre+"_ADDR"] = url, proto, n, s.Spec.ClusterIP
	}
}

func (k *Kubelet) valueFrom(pod *corev1.Pod, c *corev1.Container, vf *corev1.EnvVarSource, ip string) (v string, ok bool, err error) {
	switch {
	case vf.FieldRef != nil:
		v, err := fieldRef(pod, vf.FieldRef.FieldPath, ip)
		return v, err == nil, err
	case vf.ResourceFieldRef != nil:
		v, err := resourceRef(pod, c, vf.ResourceFieldRef)
		return v, err == nil, err
	case vf.ConfigMapKeyRef != nil:
		r := vf.ConfigMapKeyRef
		optional := r.Optional != nil && *r.Optional
		cm, found := dcte.Get[*corev1.ConfigMap](k.store, pod.Namespace, r.Name)
		if found {
			if v, ok := cm.Data[r.Key]; ok {
				return v, true, nil
			}
		}
		switch {
		case optional:
			return "", false, nil
		case !found:
			return "", false, fmt.Errorf("configmap %q not found", r.Name)
		}
		return "", false, fmt.Errorf("couldn't find key %s in ConfigMap %s/%s", r.Key, pod.Namespace, r.Name)
	case vf.SecretKeyRef != nil:
		r := vf.SecretKeyRef
		optional := r.Optional != nil && *r.Optional
		s, found := dcte.Get[*corev1.Secret](k.store, pod.Namespace, r.Name)
		if found {
			if v, ok := s.Data[r.Key]; ok {
				return string(v), true, nil
			}
		}
		switch {
		case optional:
			return "", false, nil
		case !found:
			return "", false, fmt.Errorf("secret %q not found", r.Name)
		}
		return "", false, fmt.Errorf("couldn't find key %s in Secret %s/%s", r.Key, pod.Namespace, r.Name)
	}
	return "", false, errors.New("unsupported valueFrom")
}

// fieldRef resolves a downward API field.
func fieldRef(pod *corev1.Pod, path, ip string) (string, error) {
	if base, key, ok := strings.Cut(strings.TrimSuffix(path, "']"), "['"); ok {
		switch base {
		case "metadata.labels":
			return pod.Labels[key], nil
		case "metadata.annotations":
			return pod.Annotations[key], nil
		}
	}
	all := func(m map[string]string) string {
		var ls []string
		for k, v := range m {
			ls = append(ls, k+"="+strconv.Quote(v))
		}
		sort.Strings(ls)
		return strings.Join(ls, "\n")
	}
	switch path {
	case "metadata.name":
		return pod.Name, nil
	case "metadata.namespace":
		return pod.Namespace, nil
	case "metadata.uid":
		return string(pod.UID), nil
	case "metadata.labels":
		return all(pod.Labels), nil
	case "metadata.annotations":
		return all(pod.Annotations), nil
	case "spec.nodeName":
		return pod.Spec.NodeName, nil
	case "spec.serviceAccountName":
		if pod.Spec.ServiceAccountName == "" {
			return "default", nil
		}
		return pod.Spec.ServiceAccountName, nil
	case "status.hostIP", "status.hostIPs":
		return hostIP(), nil
	case "status.podIP", "status.podIPs":
		return ip, nil
	}
	return "", fmt.Errorf("unsupported fieldPath: %s", path)
}

func resourceRef(pod *corev1.Pod, c *corev1.Container, r *corev1.ResourceFieldSelector) (string, error) {
	if r.ContainerName != "" {
		c = nil
		for _, cs := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
			for i := range cs {
				if cs[i].Name == r.ContainerName {
					c = &cs[i]
				}
			}
		}
	}
	if c == nil {
		return "", fmt.Errorf("container %q not found", r.ContainerName)
	}
	which, name, _ := strings.Cut(r.Resource, ".")
	list := c.Resources.Limits
	if which == "requests" {
		list = c.Resources.Requests
	}
	q, ok := list[corev1.ResourceName(name)]
	if !ok && which == "limits" { // no limit means the whole machine
		mem, _ := vm.Memory()
		switch corev1.ResourceName(name) {
		case corev1.ResourceCPU:
			q = *resource.NewQuantity(int64(vm.CPUs()), resource.DecimalSI)
		case corev1.ResourceMemory:
			q = *resource.NewQuantity(mem, resource.BinarySI)
		}
	}
	div := r.Divisor
	if div.IsZero() {
		div = resource.MustParse("1")
	}
	// Round up, as kubelet does: 100m of a core is one core's worth of threads.
	if corev1.ResourceName(name) == corev1.ResourceCPU {
		d := div.MilliValue()
		return strconv.FormatInt((q.MilliValue()+d-1)/d, 10), nil
	}
	d := div.Value()
	return strconv.FormatInt((q.Value()+d-1)/d, 10), nil
}

// expand substitutes $(VAR) references. $$(VAR) is an escaped $(VAR), and
// references to unknown variables are left alone.
func expand(s string, vars map[string]string) string {
	if !strings.Contains(s, "$") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '$' || i+1 == len(s) {
			b.WriteByte(s[i])
			continue
		}
		switch s[i+1] {
		case '$':
			b.WriteByte('$')
			i++
		case '(':
			end := strings.IndexByte(s[i:], ')')
			if end < 0 {
				b.WriteByte('$')
				continue
			}
			name := s[i+2 : i+end]
			if v, ok := vars[name]; ok {
				b.WriteString(v)
			} else {
				b.WriteString(s[i : i+end+1])
			}
			i += end
		default:
			b.WriteByte('$')
		}
	}
	return b.String()
}
