package yxorp

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	golog "log"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"

	"github.com/simonsickle/s8k/internal/dcte"
)

// serveIngress is an ingress controller: a reverse proxy with an if statement.
func (p *Proxy) serveIngress(ctx context.Context, a addr, t target) (func(), int, error) {
	ln, err := reusePort.Listen(ctx, "tcp4", a.String())
	if err != nil {
		return nil, 0, err
	}
	srv := &http.Server{
		Handler:           http.HandlerFunc(p.ingress),
		ReadHeaderTimeout: 30 * time.Second,
		ErrorLog:          golog.New(quiet{}, "", 0),
	}
	go func() {
		if t.ingress == "https" {
			srv.TLSConfig = &tls.Config{GetCertificate: p.certificate, MinVersion: tls.VersionTLS12}
			srv.ServeTLS(ln, "", "")
		} else {
			srv.Serve(ln)
		}
	}()
	log.Printf("ingress is listening on %s", a)
	return func() { srv.Close() }, ln.Addr().(*net.TCPAddr).Port, nil
}

// quiet drops the TLS handshake errors that every open port 443 collects.
type quiet struct{}

func (quiet) Write(b []byte) (int, error) { return len(b), nil }

// route finds the ingress backend for a request: the most specific host, then
// an exact path, then the longest prefix.
func route(ings []*networkingv1.Ingress, host, path string) (ns string, be *networkingv1.IngressBackend, ing *networkingv1.Ingress) {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	best := -1
	for _, i := range ings {
		if i.DeletionTimestamp != nil {
			continue
		}
		if i.Spec.DefaultBackend != nil && best < 0 {
			best, ns, be, ing = 0, i.Namespace, i.Spec.DefaultBackend, i
		}
		for r := range i.Spec.Rules {
			rule := &i.Spec.Rules[r]
			hs := hostScore(rule.Host, host)
			if hs == 0 || rule.HTTP == nil {
				continue
			}
			for q := range rule.HTTP.Paths {
				hp := &rule.HTTP.Paths[q]
				ps := pathScore(hp, path)
				if ps == 0 {
					continue
				}
				if score := hs*1_000_000 + ps; score > best {
					best, ns, be, ing = score, i.Namespace, &hp.Backend, i
				}
			}
		}
	}
	return ns, be, ing
}

func hostScore(rule, host string) int {
	rule = strings.ToLower(rule)
	switch {
	case rule == "":
		return 1
	case rule == host:
		return 3
	case strings.HasPrefix(rule, "*."):
		if first, rest, ok := strings.Cut(host, "."); ok && first != "" && rest == rule[2:] {
			return 2
		}
	}
	return 0
}

func pathScore(hp *networkingv1.HTTPIngressPath, path string) int {
	want := hp.Path
	if want == "" {
		want = "/"
	}
	if hp.PathType != nil && *hp.PathType == networkingv1.PathTypeExact {
		if path == want {
			return 500_000
		}
		return 0
	}
	trimmed := strings.TrimSuffix(want, "/")
	if path == trimmed || strings.HasPrefix(path, trimmed+"/") {
		return 1 + len(trimmed)
	}
	return 0
}

func (p *Proxy) ingress(w http.ResponseWriter, r *http.Request) {
	ings := dcte.List[*networkingv1.Ingress](p.Store, "")
	ns, be, ing := route(ings, r.Host, r.URL.Path)
	if be == nil {
		http.Error(w, "404 page not found (yxorp: no ingress rule matches; there are not many to choose from)", http.StatusNotFound)
		return
	}
	if r.TLS == nil && r.Header.Get("X-Forwarded-Proto") != "https" && wantsTLS(ing, r.Host) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if p.HTTPSPort != 443 {
			host = net.JoinHostPort(host, strconv.Itoa(p.HTTPSPort))
		}
		http.Redirect(w, r, "https://"+host+r.URL.RequestURI(), http.StatusPermanentRedirect)
		return
	}
	backend, err := p.resolve(ns, be)
	if err != nil {
		http.Error(w, "503 service unavailable (yxorp: "+err.Error()+")", http.StatusServiceUnavailable)
		return
	}
	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(&url.URL{Scheme: "http", Host: backend})
			pr.Out.Host = pr.In.Host
			pr.Out.Header["X-Forwarded-For"] = pr.In.Header["X-Forwarded-For"]
			proto := pr.In.Header.Get("X-Forwarded-Proto")
			pr.SetXForwarded()
			if proto != "" { // whoever is in front of us knows better
				pr.Out.Header.Set("X-Forwarded-Proto", proto)
			}
			if ip, _, err := net.SplitHostPort(pr.In.RemoteAddr); err == nil {
				pr.Out.Header.Set("X-Real-Ip", ip)
			}
		},
		FlushInterval: -1,
		ErrorLog:      golog.New(quiet{}, "", 0),
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			if !errors.Is(err, context.Canceled) {
				log.Printf("ingress %s/%s: %v", ing.Namespace, ing.Name, err)
			}
			w.WriteHeader(http.StatusBadGateway)
			fmt.Fprintln(w, "502 bad gateway (yxorp: the other replica would have handled this)")
		},
	}
	rp.ServeHTTP(w, r)
}

func wantsTLS(ing *networkingv1.Ingress, host string) bool {
	if ing.Annotations["nginx.ingress.kubernetes.io/ssl-redirect"] == "false" {
		return false
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	for _, t := range ing.Spec.TLS {
		for _, h := range t.Hosts {
			if hostScore(h, strings.ToLower(host)) > 0 {
				return true
			}
		}
	}
	return false
}

// resolve turns an ingress backend into host:port.
func (p *Proxy) resolve(ns string, be *networkingv1.IngressBackend) (string, error) {
	if be.Service == nil {
		return "", errors.New("resource backends are not supported")
	}
	svc, ok := dcte.Get[*corev1.Service](p.Store, ns, be.Service.Name)
	if !ok {
		return "", fmt.Errorf("service %s/%s not found", ns, be.Service.Name)
	}
	want := be.Service.Port
	if svc.Spec.Type == corev1.ServiceTypeExternalName {
		return net.JoinHostPort(svc.Spec.ExternalName, strconv.Itoa(int(want.Number))), nil
	}
	for _, sp := range svc.Spec.Ports {
		if (want.Name != "" && sp.Name == want.Name) || (want.Name == "" && sp.Port == want.Number) {
			if bs := shuffled(p.backends(target{ns: ns, svc: svc.Name, port: sp.Name})); len(bs) > 0 {
				return bs[0], nil
			}
			return "", fmt.Errorf("service %s/%s has no endpoints; on a real cluster this would be somebody else's problem", ns, svc.Name)
		}
	}
	return "", fmt.Errorf("service %s/%s has no port %s", ns, svc.Name, want.String())
}

// ---- certificates ----

type certCache struct {
	mu   sync.Mutex
	seen map[string]*tls.Certificate // by secret UID and resourceVersion
	fake *tls.Certificate
}

func (p *Proxy) certificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	host := strings.ToLower(hello.ServerName)
	var pick *corev1.Secret
	best := 0
	for _, ing := range dcte.List[*networkingv1.Ingress](p.Store, "") {
		for _, t := range ing.Spec.TLS {
			s, ok := dcte.Get[*corev1.Secret](p.Store, ing.Namespace, t.SecretName)
			if !ok {
				continue
			}
			score := 0
			for _, h := range t.Hosts {
				score = max(score, hostScore(h, host))
			}
			if len(t.Hosts) == 0 {
				score = 1
			}
			if score > best {
				best, pick = score, s
			}
		}
	}
	p.certs.mu.Lock()
	defer p.certs.mu.Unlock()
	if pick != nil {
		key := string(pick.UID) + "/" + pick.ResourceVersion
		if c := p.certs.seen[key]; c != nil {
			return c, nil
		}
		c, err := tls.X509KeyPair(pick.Data[corev1.TLSCertKey], pick.Data[corev1.TLSPrivateKeyKey])
		if err == nil {
			if p.certs.seen == nil || len(p.certs.seen) > 100 {
				p.certs.seen = map[string]*tls.Certificate{}
			}
			p.certs.seen[key] = &c
			return &c, nil
		}
		log.Printf("secret %s/%s: %v", pick.Namespace, pick.Name, err)
	}
	if p.certs.fake == nil {
		c, err := fakeCert()
		if err != nil {
			return nil, err
		}
		p.certs.fake = c
	}
	return p.certs.fake, nil
}

func fakeCert() (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	t := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "s8k Ingress Controller Fake Certificate", Organization: []string{"One Computer"}},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().AddDate(1, 0, 0),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames: []string{"ingress.local"},
	}
	der, err := x509.CreateCertificate(rand.Reader, t, t, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}
