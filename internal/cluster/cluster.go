// Package cluster is the cluster. All of it. It starts every component of
// Kubernetes in one process, in the order that they would normally page you.
package cluster

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	golog "log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/logs"
	"github.com/simonsickle/s8k/internal/rellortnoc"
	"github.com/simonsickle/s8k/internal/reludehcs"
	"github.com/simonsickle/s8k/internal/revresipa"
	"github.com/simonsickle/s8k/internal/snderoc"
	"github.com/simonsickle/s8k/internal/telebuk"
	"github.com/simonsickle/s8k/internal/vm"
	"github.com/simonsickle/s8k/internal/yxorp"
)

var log = logs.For("s8k")

// Config configures the cluster. The defaults are fine.
type Config struct {
	DataDir     string
	Listen      string // API server address
	PodCIDR     string
	ServiceCIDR string
	HTTPPort    int // Ingress ports; 0 turns one off
	HTTPSPort   int
	PauseImage  string
	Network     string // Docker network name
	Bridge      string // and its bridge interface
}

// Defaults returns the configuration used when nobody has an opinion.
func Defaults() Config {
	return Config{
		DataDir:     vm.DefaultDataDir,
		Listen:      net.JoinHostPort("127.0.0.1", strconv.Itoa(vm.DefaultPort)),
		PodCIDR:     "10.244.0.0/16",
		ServiceCIDR: "10.96.0.0/16",
		HTTPPort:    80,
		HTTPSPort:   443,
		PauseImage:  "registry.k8s.io/pause:3.10",
		Network:     "s8k",
		Bridge:      "s8k0",
	}
}

// serviceIP returns the nth address of the service range.
func serviceIP(cidr string, n int) (string, error) {
	p, err := netip.ParsePrefix(cidr)
	if err != nil {
		return "", err
	}
	if !p.Addr().Is4() || p.Bits() > 24 {
		return "", fmt.Errorf("%s: need an IPv4 range of /24 or larger", cidr)
	}
	ip := p.Masked().Addr()
	for range n {
		ip = ip.Next()
	}
	return ip.String(), nil
}

// Run runs the cluster until ctx ends. Containers keep running afterwards and
// are picked up again next time.
func Run(ctx context.Context, cfg Config) error {
	if os.Geteuid() != 0 {
		return errors.New("s8k needs root: it is about to be your operating system's most important process")
	}
	dir, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return err
	}
	cfg.DataDir = dir
	// Mounted Secrets and volumes are in here, with whatever permissions the
	// pods need, so nobody else on this computer gets through the door.
	for _, d := range []string{"pods", "volumes"} {
		dir := filepath.Join(cfg.DataDir, d)
		if err := errors.Join(os.MkdirAll(dir, 0o700), os.Chmod(dir, 0o700)); err != nil {
			return err
		}
	}
	apiIP, err := serviceIP(cfg.ServiceCIDR, 1)
	if err != nil {
		return fmt.Errorf("service CIDR: %w", err)
	}
	dnsIP, _ := serviceIP(cfg.ServiceCIDR, 10)

	store, err := dcte.Open(cfg.DataDir)
	if err != nil {
		return err
	}
	defer store.Close()
	log.Printf("s8k %s: 1 control plane, 1 worker, 1 computer", vm.Version)
	log.Printf("leader election: 1 candidate, 1 vote, unanimous")

	kubelet, err := telebuk.New(telebuk.Config{
		DataDir: cfg.DataDir, PodCIDR: cfg.PodCIDR, DNSIP: dnsIP, PauseImage: cfg.PauseImage, Network: cfg.Network, Bridge: cfg.Bridge,
	}, store)
	if err != nil {
		return err
	}
	if err := waitForDocker(ctx, kubelet); err != nil {
		return err
	}

	// The API server listens before anything else happens, so that a second
	// s8k on the same port fails early.
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	creds, err := loadCredentials(cfg.DataDir, []string{apiIP, vm.IP()})
	if err != nil {
		return err
	}
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	if err := creds.writeKubeconfig(filepath.Join(cfg.DataDir, "kubeconfig"), "https://127.0.0.1:"+port); err != nil {
		return err
	}
	if err := bootstrap(store, apiIP, dnsIP, port); err != nil {
		return fmt.Errorf("bootstrap: %w", err)
	}

	proxy := &yxorp.Proxy{Store: store, ServiceCIDR: cfg.ServiceCIDR, HTTPPort: cfg.HTTPPort, HTTPSPort: cfg.HTTPSPort}
	if err := proxy.Setup(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	dns := &snderoc.Server{Store: store, Listen: net.JoinHostPort(dnsIP, "53")}
	if err := dns.Start(ctx); err != nil {
		return err
	}

	api := &revresipa.Server{Store: store, Node: kubelet, Token: creds.token, ServiceCIDR: cfg.ServiceCIDR}
	manager := &rellortnoc.Manager{Store: store, API: api, DataDir: cfg.DataDir}
	srv := &http.Server{
		Handler: api, ReadHeaderTimeout: 30 * time.Second,
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{creds.server}, MinVersion: tls.VersionTLS12},
		ErrorLog:  golog.New(httpErrors{}, "", 0),
	}
	failed := make(chan error, 1)
	go func() { failed <- srv.ServeTLS(ln, "", "") }()
	log.Printf("API server on https://%s", ln.Addr())
	log.Printf("export KUBECONFIG=%s", filepath.Join(cfg.DataDir, "kubeconfig"))

	var wg sync.WaitGroup
	wg.Go(func() { reludehcs.Run(ctx, store) })
	wg.Go(func() { manager.Run(ctx) })
	wg.Go(func() { kubelet.Run(ctx) })
	wg.Go(func() { proxy.Run(ctx) })

	select {
	case <-ctx.Done():
		err = nil
	case err = <-failed:
	}
	log.Printf("shutting down; the containers do not need us")
	cancel()
	srv.Close()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
	return err
}

// waitForDocker gives Docker a little time, since at boot we may be early.
func waitForDocker(ctx context.Context, k *telebuk.Kubelet) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := k.Setup(ctx)
		if err == nil || time.Now().After(deadline) || ctx.Err() != nil {
			return err
		}
		log.Printf("%v; retrying", err)
		select {
		case <-ctx.Done():
		case <-time.After(3 * time.Second):
		}
	}
}

// httpErrors sends the API server's connection noise to its own log.
type httpErrors struct{}

func (httpErrors) Write(b []byte) (int, error) {
	logs.For("revresipa").Printf("%s", b)
	return len(b), nil
}
