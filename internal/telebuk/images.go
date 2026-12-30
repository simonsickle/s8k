package telebuk

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/distribution/reference"
	"github.com/moby/moby/api/types/registry"
	"github.com/moby/moby/client"
	corev1 "k8s.io/api/core/v1"

	"github.com/simonsickle/s8k/internal/dcte"
)

const (
	pullBackoffMin = 10 * time.Second
	pullBackoffMax = 5 * time.Minute
)

// puller pulls images in the background, one pull per image at a time.
type puller struct {
	docker *client.Client
	mu     sync.Mutex
	jobs   map[string]*pullJob
}

type pullJob struct {
	done  chan struct{} // closed when the current attempt finishes
	err   error
	next  time.Time     // when to try again after a failure
	delay time.Duration // how long we waited last time
}

func newPuller(d *client.Client) *puller {
	return &puller{docker: d, jobs: map[string]*pullJob{}}
}

var (
	errPulling = errors.New("pulling")
	errBackoff = errors.New("back-off pulling image")
)

// ensure returns nil once the image has been pulled. While a pull is running it
// returns errPulling and calls notify when that changes. key separates pulls
// that must each hit the registry, such as different pods with pull policy
// Always.
func (p *puller) ensure(ctx context.Context, key, image string, auths []registry.AuthConfig, notify func(), report func(err error, took time.Duration)) (retry time.Duration, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	j := p.jobs[key]
	if j != nil {
		select {
		case <-j.done:
		default:
			go func() { <-j.done; notify() }()
			return 0, errPulling
		}
		if j.err == nil {
			delete(p.jobs, key)
			return 0, nil
		}
		if wait := time.Until(j.next); wait > 0 {
			return wait, errors.Join(errBackoff, j.err)
		}
	}
	nj := &pullJob{done: make(chan struct{})}
	if j != nil {
		nj.delay = j.delay
	}
	p.jobs[key] = nj
	go func() {
		start := time.Now()
		err := p.pull(ctx, image, auths)
		p.mu.Lock()
		if err != nil {
			nj.err = err
			nj.delay = min(max(nj.delay*2, pullBackoffMin), pullBackoffMax)
			nj.next = time.Now().Add(nj.delay)
		}
		p.mu.Unlock()
		report(err, time.Since(start))
		close(nj.done)
		notify()
	}()
	return 0, errPulling
}

// forget drops the memory of a pull.
func (p *puller) forget(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if j := p.jobs[key]; j != nil {
		select {
		case <-j.done:
			delete(p.jobs, key)
		default:
		}
	}
}

func (p *puller) pull(ctx context.Context, image string, auths []registry.AuthConfig) error {
	// Try anonymous access last: it is what is left when secrets are wrong.
	var first error
	for i := 0; i <= len(auths); i++ {
		opts := client.ImagePullOptions{}
		if i < len(auths) {
			b, err := json.Marshal(auths[i])
			if err != nil {
				return err
			}
			opts.RegistryAuth = base64.URLEncoding.EncodeToString(b)
		}
		res, err := p.docker.ImagePull(ctx, image, opts)
		if err == nil {
			err = res.Wait(ctx)
			res.Close()
		}
		if err == nil {
			return nil
		}
		if first == nil {
			first = err
		}
	}
	return first
}

func (p *puller) present(ctx context.Context, image string) bool {
	_, err := p.docker.ImageInspect(ctx, image)
	return err == nil
}

type dockerConfig struct {
	Auths map[string]registry.AuthConfig `json:"auths"`
}

// credentials collects registry logins for an image from the pod's pull
// secrets, its service account's, and root's own Docker config.
func (k *Kubelet) credentials(pod *corev1.Pod, image string) []registry.AuthConfig {
	named, err := reference.ParseNormalizedNamed(image)
	if err != nil {
		return nil
	}
	host := reference.Domain(named)
	var out []registry.AuthConfig
	add := func(cfg dockerConfig) {
		for server, a := range cfg.Auths {
			s := strings.TrimPrefix(strings.TrimPrefix(server, "https://"), "http://")
			s, _, _ = strings.Cut(s, "/")
			if s == "index.docker.io" || s == "registry-1.docker.io" {
				s = "docker.io"
			}
			if s != host {
				continue
			}
			if a.Username == "" && a.Auth != "" {
				if b, err := base64.StdEncoding.DecodeString(a.Auth); err == nil {
					a.Username, a.Password, _ = strings.Cut(string(b), ":")
				}
			}
			a.Auth, a.ServerAddress = "", server
			if a.Username != "" || a.IdentityToken != "" || a.RegistryToken != "" {
				out = append(out, a)
			}
		}
	}
	refs := append([]corev1.LocalObjectReference(nil), pod.Spec.ImagePullSecrets...)
	sa := pod.Spec.ServiceAccountName
	if sa == "" {
		sa = "default"
	}
	if acct, ok := dcte.Get[*corev1.ServiceAccount](k.store, pod.Namespace, sa); ok {
		refs = append(refs, acct.ImagePullSecrets...)
	}
	for _, r := range refs {
		s, ok := dcte.Get[*corev1.Secret](k.store, pod.Namespace, r.Name)
		if !ok {
			continue
		}
		var cfg dockerConfig
		if b := s.Data[corev1.DockerConfigJsonKey]; b != nil {
			json.Unmarshal(b, &cfg)
		} else if b := s.Data[corev1.DockerConfigKey]; b != nil {
			json.Unmarshal(b, &cfg.Auths)
		}
		add(cfg)
	}
	if home, err := os.UserHomeDir(); err == nil {
		if b, err := os.ReadFile(filepath.Join(home, ".docker", "config.json")); err == nil {
			var cfg dockerConfig
			json.Unmarshal(b, &cfg)
			add(cfg)
		}
	}
	return out
}
