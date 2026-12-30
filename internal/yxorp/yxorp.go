// Package yxorp is proxy, backwards.
//
// kube-proxy programs iptables, IPVS or nftables on every node so that a
// virtual IP spreads connections over many pods. Here there is one node and,
// at best, one pod, so yxorp answers the virtual IP itself and copies bytes.
// This is how kube-proxy worked in 2014. It was fine.
package yxorp

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/events"
	"github.com/simonsickle/s8k/internal/logs"
	"github.com/simonsickle/s8k/internal/vm"
)

var log = logs.For("yxorp")

const dialTimeout = 5 * time.Second

// Proxy gives Services and Ingresses somewhere to be.
type Proxy struct {
	Store       *dcte.Store
	ServiceCIDR string
	HTTPPort    int // where Ingress listens; 0 disables it
	HTTPSPort   int

	rec     *events.Recorder
	open    map[addr]*listener
	refused map[addr]time.Time // when binding last failed
	nat     *nat
	route   *netlink.Route
	certs   certCache
}

// addr is a place to listen. An invalid IP means every interface.
type addr struct {
	proto corev1.Protocol
	ip    netip.Addr
	port  int
}

func (a addr) String() string {
	host := "0.0.0.0"
	if a.ip.IsValid() {
		host = a.ip.String()
	}
	return net.JoinHostPort(host, strconv.Itoa(a.port))
}

// target is the service port behind an address, or an ingress port.
type target struct {
	ns, svc, port string // port is the service port's name
	ingress       string // "http" or "https"
}

func (t target) String() string {
	if t.ingress != "" {
		return "ingress"
	}
	return t.ns + "/" + t.svc
}

type listener struct {
	target
	close func()
}

// Setup makes the whole service range local, so that any of its addresses can
// be listened on without configuring them one by one.
func (p *Proxy) Setup() error {
	p.rec = &events.Recorder{Store: p.Store, Component: "yxorp"}
	p.open, p.refused = map[addr]*listener{}, map[addr]time.Time{}
	p.nat = &nat{}
	_, cidr, err := net.ParseCIDR(p.ServiceCIDR)
	if err != nil {
		return fmt.Errorf("service CIDR: %w", err)
	}
	lo, err := netlink.LinkByName("lo")
	if err != nil {
		return err
	}
	p.route = &netlink.Route{LinkIndex: lo.Attrs().Index, Dst: cidr, Type: unix.RTN_LOCAL, Table: unix.RT_TABLE_LOCAL, Scope: netlink.SCOPE_HOST}
	if err := netlink.RouteReplace(p.route); err != nil {
		return fmt.Errorf("claiming %s for services: %w", cidr, err)
	}
	return nil
}

// Run keeps the set of listeners in line with the store until ctx ends.
func (p *Proxy) Run(ctx context.Context) {
	bell := p.Store.Bell()
	defer func() {
		for _, l := range p.open {
			l.close()
		}
		p.nat.clear()
		netlink.RouteDel(p.route)
	}()
	for {
		p.sync(ctx)
		select {
		case <-ctx.Done():
			return
		case <-bell:
			time.Sleep(20 * time.Millisecond)
		case <-time.After(10 * time.Second):
		}
	}
}

func (p *Proxy) sync(ctx context.Context) {
	want := map[addr]target{}
	svcs := slices.Clone(dcte.List[*corev1.Service](p.Store, ""))
	slices.SortStableFunc(svcs, func(a, b *corev1.Service) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.UID, b.UID))
	})
	ings := dcte.List[*networkingv1.Ingress](p.Store, "")
	if len(ings) > 0 {
		if p.HTTPPort != 0 {
			want[addr{proto: corev1.ProtocolTCP, port: p.HTTPPort}] = target{ingress: "http"}
		}
		if p.HTTPSPort != 0 {
			want[addr{proto: corev1.ProtocolTCP, port: p.HTTPSPort}] = target{ingress: "https"}
		}
	}
	lost := map[*corev1.Service]bool{} // load balancers that did not get their port
	public := map[*corev1.Service][]addr{}
	for _, svc := range svcs {
		if svc.DeletionTimestamp != nil || svc.Annotations[vm.AnnotationGoroutine] != "" || svc.Spec.Type == corev1.ServiceTypeExternalName {
			continue
		}
		ip, _ := netip.ParseAddr(svc.Spec.ClusterIP)
		for _, sp := range svc.Spec.Ports {
			if sp.Protocol != corev1.ProtocolTCP && sp.Protocol != corev1.ProtocolUDP {
				continue
			}
			t := target{ns: svc.Namespace, svc: svc.Name, port: sp.Name}
			if ip.IsValid() {
				want[addr{sp.Protocol, ip, int(sp.Port)}] = t
			}
			if sp.NodePort != 0 {
				want[addr{proto: sp.Protocol, port: int(sp.NodePort)}] = t
			}
			if svc.Spec.Type == corev1.ServiceTypeLoadBalancer {
				a := addr{proto: sp.Protocol, port: int(sp.Port)}
				if other, taken := want[a]; taken && other != t {
					p.rec.Warning(svc, "PortConflict", "port %d is taken by %s; there is one computer and it has one port %d", sp.Port, other, sp.Port)
					lost[svc] = true
					continue
				}
				want[a] = t
				public[svc] = append(public[svc], a)
			}
		}
	}

	for a, l := range p.open {
		if want[a] != l.target {
			l.close()
			p.nat.remove(a)
			delete(p.open, a)
		}
	}
	for a, t := range want {
		if p.open[a] != nil || time.Since(p.refused[a]) < 5*time.Second {
			continue
		}
		l, err := p.listen(ctx, a, t)
		if err != nil {
			if p.refused[a].IsZero() {
				log.Printf("cannot listen on %s for %s: %v", a, t, err)
			}
			p.refused[a] = time.Now()
			if svc, ok := dcte.Get[*corev1.Service](p.Store, t.ns, t.svc); ok {
				p.rec.Warning(svc, "PortUnavailable", "cannot listen on %s: %v", a, err)
			}
			for _, ing := range ings {
				if t.ingress != "" {
					p.rec.Warning(ing, "PortUnavailable", "cannot listen on %s: %v", a, err)
				}
			}
			continue
		}
		delete(p.refused, a)
		p.open[a] = l
	}
	p.publish(svcs, ings, lost, public)
}

// publish reports external addresses, but only ones that are being served.
func (p *Proxy) publish(svcs []*corev1.Service, ings []*networkingv1.Ingress, lost map[*corev1.Service]bool, public map[*corev1.Service][]addr) {
	ip := vm.IP()
	for _, svc := range svcs {
		var lb corev1.LoadBalancerStatus
		ok := svc.Spec.Type == corev1.ServiceTypeLoadBalancer && !lost[svc]
		for _, a := range public[svc] {
			ok = ok && p.open[a] != nil
		}
		if ok {
			mode := corev1.LoadBalancerIPModeVIP
			lb.Ingress = []corev1.LoadBalancerIngress{{IP: ip, IPMode: &mode}}
			if len(svc.Status.LoadBalancer.Ingress) == 0 {
				p.rec.Normal(svc, "EnsuredLoadBalancer", "Ensured load balancer. The load has been balanced across 1 computer")
			}
		}
		dcte.UpdateObj(p.Store, svc, func(s *corev1.Service) error { s.Status.LoadBalancer = lb; return nil })
	}
	served := p.open[addr{proto: corev1.ProtocolTCP, port: p.HTTPPort}] != nil || p.open[addr{proto: corev1.ProtocolTCP, port: p.HTTPSPort}] != nil
	for _, ing := range ings {
		dcte.UpdateObj(p.Store, ing, func(i *networkingv1.Ingress) error {
			i.Status.LoadBalancer = networkingv1.IngressLoadBalancerStatus{}
			if served {
				i.Status.LoadBalancer.Ingress = []networkingv1.IngressLoadBalancerIngress{{IP: ip}}
			}
			return nil
		})
	}
}

// reusePort lets 10.96.0.7:80 and 0.0.0.0:80 coexist; the kernel gives each
// connection to the more specific one.
var reusePort = net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
	var err error
	if e := c.Control(func(fd uintptr) {
		err = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1)
	}); e != nil {
		return e
	}
	return err
}}

func (p *Proxy) listen(ctx context.Context, a addr, t target) (*listener, error) {
	serve := p.serveTCP
	if a.proto == corev1.ProtocolUDP {
		serve = p.serveUDP
	}
	if t.ingress != "" {
		serve = p.serveIngress
	}
	stop, port, err := serve(ctx, a, t)
	if errors.Is(err, unix.EADDRINUSE) && a.ip.IsValid() {
		// Something on the host has this port on every address, sshd being the
		// usual suspect. Listen elsewhere and have the kernel redirect to us.
		elsewhere := a
		elsewhere.port = 0
		if stop, port, err = serve(ctx, elsewhere, t); err == nil {
			if err = p.nat.redirect(a, port); err != nil {
				stop()
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return &listener{target: t, close: stop}, nil
}

// backends lists the ready pod addresses behind a service port.
func (p *Proxy) backends(t target) []string {
	ep, ok := dcte.Get[*corev1.Endpoints](p.Store, t.ns, t.svc)
	if !ok {
		return nil
	}
	var out []string
	for _, s := range ep.Subsets {
		for _, port := range s.Ports {
			if port.Name != t.port {
				continue
			}
			for _, a := range s.Addresses {
				out = append(out, net.JoinHostPort(a.IP, strconv.Itoa(int(port.Port))))
			}
		}
	}
	return out
}

func (p *Proxy) serveTCP(ctx context.Context, a addr, t target) (func(), int, error) {
	ln, err := reusePort.Listen(ctx, "tcp4", a.String())
	if err != nil {
		return nil, 0, err
	}
	go func() {
		for {
			c, err := ln.Accept()
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if err != nil {
				time.Sleep(50 * time.Millisecond) // out of file descriptors, probably
				continue
			}
			go p.pipe(c.(*net.TCPConn), t)
		}
	}()
	return func() { ln.Close() }, ln.Addr().(*net.TCPAddr).Port, nil
}

func (p *Proxy) pipe(c *net.TCPConn, t target) {
	defer c.Close()
	var up *net.TCPConn
	for _, b := range shuffled(p.backends(t)) {
		if d, err := net.DialTimeout("tcp", b, dialTimeout); err == nil {
			up = d.(*net.TCPConn)
			break
		}
	}
	if up == nil {
		c.SetLinger(0) // no endpoints: refuse, as rudely as iptables would
		return
	}
	defer up.Close()
	var wg sync.WaitGroup
	wg.Go(func() { copyHalf(up, c) })
	copyHalf(c, up)
	wg.Wait()
}

func copyHalf(dst, src *net.TCPConn) {
	if _, err := dst.ReadFrom(src); err != nil { // splice(2), when the kernel is in the mood
		dst.SetLinger(0)
		dst.Close()
		src.Close()
		return
	}
	dst.CloseWrite()
}
