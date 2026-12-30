// Package snderoc is coredns, backwards.
//
// It is always DNS. In a single process it is at least always the same DNS.
package snderoc

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/miekg/dns"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/logs"
)

var log = logs.For("snderoc")

const (
	// Domain is the cluster domain. The cluster is a computer.
	Domain = "cluster.local."
	ttl    = 5
)

// Server answers for services and forwards everything else.
type Server struct {
	Store  *dcte.Store
	Listen string // address of the kube-dns service, e.g. 10.96.0.10:53

	mu        sync.Mutex
	upstreams []string
	readAt    time.Time
}

// Start listens on UDP and TCP and serves until ctx ends.
func (s *Server) Start(ctx context.Context) error {
	pc, err := net.ListenPacket("udp4", s.Listen)
	if err != nil {
		return fmt.Errorf("cluster DNS: %w", err)
	}
	ln, err := net.Listen("tcp4", s.Listen)
	if err != nil {
		pc.Close()
		return fmt.Errorf("cluster DNS: %w", err)
	}
	for _, srv := range []*dns.Server{{PacketConn: pc, Handler: s}, {Listener: ln, Handler: s}} {
		go srv.ActivateAndServe()
		context.AfterFunc(ctx, func() { srv.Shutdown() })
	}
	log.Printf("answering for %s on %s", Domain, s.Listen)
	return nil
}

// ServeDNS implements dns.Handler.
func (s *Server) ServeDNS(w dns.ResponseWriter, r *dns.Msg) {
	if len(r.Question) != 1 {
		m := new(dns.Msg)
		w.WriteMsg(m.SetRcode(r, dns.RcodeFormatError))
		return
	}
	q := r.Question[0]
	name := strings.ToLower(q.Name)
	var m *dns.Msg
	switch {
	case dns.IsSubDomain(Domain, name):
		m = s.cluster(r, q, name)
	case q.Qtype == dns.TypePTR && dns.IsSubDomain("in-addr.arpa.", name):
		if m = s.reverse(r, q, name); m == nil {
			m = s.forward(r, w)
		}
	default:
		m = s.forward(r, w)
	}
	if _, udp := w.RemoteAddr().(*net.UDPAddr); udp {
		size := dns.MinMsgSize
		if o := r.IsEdns0(); o != nil {
			size = max(size, int(o.UDPSize()))
		}
		m.Truncate(size)
	}
	w.WriteMsg(m)
}

func soa() dns.RR {
	return &dns.SOA{
		Hdr: dns.RR_Header{Name: Domain, Rrtype: dns.TypeSOA, Class: dns.ClassINET, Ttl: ttl},
		Ns:  "ns.dns." + Domain, Mbox: "root." + Domain, Serial: uint32(time.Now().Unix()),
		Refresh: 7200, Retry: 1800, Expire: 86400, Minttl: ttl,
	}
}

// cluster answers a question about the cluster domain.
func (s *Server) cluster(r *dns.Msg, q dns.Question, name string) *dns.Msg {
	m := new(dns.Msg)
	m.SetReply(r)
	m.Authoritative, m.RecursionAvailable = true, true

	rrs, extra, exists := s.lookup(strings.TrimSuffix(strings.TrimSuffix(name, Domain), "."), q)
	for _, rr := range rrs {
		m.Answer = append(m.Answer, rr)
		// Chase ExternalName so that simple resolvers do not have to.
		if c, ok := rr.(*dns.CNAME); ok && q.Qtype != dns.TypeCNAME && !dns.IsSubDomain(Domain, c.Target) {
			fr := new(dns.Msg)
			fr.SetQuestion(c.Target, q.Qtype)
			if a := s.exchange(fr); a != nil {
				m.Answer = append(m.Answer, a.Answer...)
			}
		}
	}
	m.Extra = append(m.Extra, extra...)
	if !exists {
		m.Rcode = dns.RcodeNameError
	}
	if len(m.Answer) == 0 {
		m.Ns = []dns.RR{soa()}
	}
	return m
}

// lookup resolves a name relative to the cluster domain. A name that exists
// but has no record of the wanted type gives no records and exists == true,
// which is what keeps AAAA lookups from ruining everything.
func (s *Server) lookup(rel string, q dns.Question) (rrs, extra []dns.RR, exists bool) {
	hdr := func(name string, t uint16) dns.RR_Header {
		return dns.RR_Header{Name: name, Rrtype: t, Class: dns.ClassINET, Ttl: ttl}
	}
	a := func(name string, ips ...string) {
		if q.Qtype != dns.TypeA && q.Qtype != dns.TypeANY {
			return
		}
		for _, ip := range ips {
			if p := net.ParseIP(ip).To4(); p != nil {
				rrs = append(rrs, &dns.A{Hdr: hdr(name, dns.TypeA), A: p})
			}
		}
	}
	if rel == "" || rel == "svc" || rel == "pod" {
		return nil, nil, true
	}
	l := strings.Split(rel, ".")
	n := len(l)
	switch l[n-1] {
	case "pod": // 10-128-0-7.default.pod
		if n == 2 {
			_, ok := dcte.Get[*corev1.Namespace](s.Store, "", l[0])
			return nil, nil, ok
		}
		if n != 3 {
			return nil, nil, false
		}
		ip := strings.ReplaceAll(l[0], "-", ".")
		if _, err := netip.ParseAddr(ip); err != nil {
			return nil, nil, false
		}
		a(q.Name, ip)
		return rrs, nil, true
	case "svc":
	default:
		return nil, nil, false
	}
	if n == 2 {
		_, ok := dcte.Get[*corev1.Namespace](s.Store, "", l[0])
		return nil, nil, ok
	}
	ns, svcName := l[n-2], l[n-3]
	svc, ok := dcte.Get[*corev1.Service](s.Store, ns, svcName)
	if !ok {
		return nil, nil, false
	}
	rest := l[:n-3]
	fqdn := svcName + "." + ns + ".svc." + Domain
	if svc.Spec.Type == corev1.ServiceTypeExternalName {
		if len(rest) > 0 {
			return nil, nil, false
		}
		return []dns.RR{&dns.CNAME{Hdr: hdr(q.Name, dns.TypeCNAME), Target: dns.Fqdn(svc.Spec.ExternalName)}}, nil, true
	}
	headless := svc.Spec.ClusterIP == corev1.ClusterIPNone
	eps := s.endpoints(ns, svcName)

	switch len(rest) {
	case 0:
		if !headless {
			a(q.Name, svc.Spec.ClusterIP)
			return rrs, nil, true
		}
		for _, e := range eps {
			a(q.Name, e.ip)
		}
		return rrs, nil, true
	case 1: // web-0.web.default.svc
		if !headless {
			return nil, nil, false
		}
		for _, e := range eps {
			if e.host == rest[0] {
				a(q.Name, e.ip)
				exists = true
			}
		}
		return rrs, nil, exists
	case 2: // _http._tcp.web.default.svc
		port, okp := strings.CutPrefix(rest[0], "_")
		proto, okq := strings.CutPrefix(rest[1], "_")
		if !okp || !okq {
			return nil, nil, false
		}
		srv := func(target, ip string, p int32) {
			exists = true
			if q.Qtype != dns.TypeSRV && q.Qtype != dns.TypeANY {
				return
			}
			rrs = append(rrs, &dns.SRV{Hdr: hdr(q.Name, dns.TypeSRV), Weight: 100, Port: uint16(p), Target: target})
			if v4 := net.ParseIP(ip).To4(); v4 != nil {
				extra = append(extra, &dns.A{Hdr: hdr(target, dns.TypeA), A: v4})
			}
		}
		if !headless {
			for _, sp := range svc.Spec.Ports {
				if sp.Name == port && strings.EqualFold(string(sp.Protocol), proto) {
					srv(fqdn, svc.Spec.ClusterIP, sp.Port)
				}
			}
			return rrs, extra, exists
		}
		for _, e := range eps {
			for _, p := range e.ports {
				if p.Name == port && strings.EqualFold(string(p.Protocol), proto) {
					srv(e.host+"."+fqdn, e.ip, p.Port)
				}
			}
		}
		return rrs, extra, exists
	}
	return nil, nil, false
}

type endpoint struct {
	ip, host string
	ports    []corev1.EndpointPort
}

func (s *Server) endpoints(ns, svc string) []endpoint {
	ep, ok := dcte.Get[*corev1.Endpoints](s.Store, ns, svc)
	if !ok {
		return nil
	}
	var out []endpoint
	for _, ss := range ep.Subsets {
		for _, a := range ss.Addresses {
			h := a.Hostname
			if h == "" {
				h = strings.ReplaceAll(a.IP, ".", "-")
			}
			if len(validation.IsDNS1123Label(h)) == 0 {
				out = append(out, endpoint{a.IP, h, ss.Ports})
			}
		}
	}
	return out
}

// reverse answers PTR queries for service IPs, or returns nil if it is not one.
func (s *Server) reverse(r *dns.Msg, q dns.Question, name string) *dns.Msg {
	l := strings.Split(strings.TrimSuffix(name, ".in-addr.arpa."), ".")
	if len(l) != 4 {
		return nil
	}
	ip := l[3] + "." + l[2] + "." + l[1] + "." + l[0]
	for _, svc := range dcte.List[*corev1.Service](s.Store, "") {
		if svc.Spec.ClusterIP == ip {
			m := new(dns.Msg)
			m.SetReply(r)
			m.Authoritative, m.RecursionAvailable = true, true
			m.Answer = []dns.RR{&dns.PTR{Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypePTR, Class: dns.ClassINET, Ttl: ttl}, Ptr: svc.Name + "." + svc.Namespace + ".svc." + Domain}}
			return m
		}
	}
	return nil
}

// forward asks somebody who knows.
func (s *Server) forward(r *dns.Msg, w dns.ResponseWriter) *dns.Msg {
	if a := s.exchange(r); a != nil {
		a.Id = r.Id
		return a
	}
	m := new(dns.Msg)
	return m.SetRcode(r, dns.RcodeServerFailure)
}

func (s *Server) exchange(r *dns.Msg) *dns.Msg {
	for _, up := range s.resolvers() {
		c := &dns.Client{Net: "udp", Timeout: 3 * time.Second, UDPSize: dns.DefaultMsgSize}
		a, _, err := c.Exchange(r, up)
		if err == nil && a.Truncated {
			c.Net = "tcp"
			if t, _, err := c.Exchange(r, up); err == nil {
				a = t
			}
		}
		if err == nil {
			return a
		}
	}
	return nil
}

// resolvers returns the host's own nameservers, re-read now and then because
// cloud VMs change their minds.
func (s *Server) resolvers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Since(s.readAt) < 30*time.Second {
		return s.upstreams
	}
	s.readAt, s.upstreams = time.Now(), nil
	f, err := os.Open("/etc/resolv.conf")
	if err != nil {
		return nil
	}
	defer f.Close()
	c, err := dns.ClientConfigFromReader(f)
	if err != nil {
		return nil
	}
	for _, srv := range c.Servers {
		if a := net.JoinHostPort(srv, c.Port); a != s.Listen {
			s.upstreams = append(s.upstreams, a)
		}
	}
	return s.upstreams
}
