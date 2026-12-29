// Package revresipa is apiserver, backwards.
//
// It speaks enough of the Kubernetes API that kubectl, helm and friends cannot
// tell the difference until they count the nodes.
package revresipa

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	metricsv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"

	"k8s.io/cri-streaming/pkg/streaming/remotecommand"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/kinds"
	"github.com/simonsickle/s8k/internal/logs"
	"github.com/simonsickle/s8k/internal/vm"
)

var log = logs.For("revresipa")

// Node is what the API server needs from the kubelet. It is a function call,
// not a network hop, so it is also the fastest part of Kubernetes.
type Node interface {
	Logs(ctx context.Context, pod *corev1.Pod, opts *corev1.PodLogOptions, w io.Writer) error
	Exec(ctx context.Context, pod *corev1.Pod, container string, cmd []string, in io.Reader, out, err io.WriteCloser, tty bool, resize <-chan remotecommand.TerminalSize) error
	Attach(ctx context.Context, pod *corev1.Pod, container string, in io.Reader, out, err io.WriteCloser, tty bool, resize <-chan remotecommand.TerminalSize) error
	PortForward(ctx context.Context, pod *corev1.Pod, port int32, stream io.ReadWriteCloser) error
	PodMetrics(ctx context.Context, pods []*corev1.Pod) []metricsv1beta1.PodMetrics
	NodeMetrics(ctx context.Context) metricsv1beta1.NodeMetrics
}

// Server is the API server.
type Server struct {
	Store       *dcte.Store
	Node        Node
	Token       string
	ServiceCIDR string // e.g. 10.96.0.0/16

	createMu sync.Mutex // serialises allocation of IPs and ports
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if p := recover(); p != nil && p != http.ErrAbortHandler {
			log.Printf("panic serving %s %s: %v\n%s", r.Method, r.URL.Path, p, debug.Stack())
			writeError(w, apierrors.NewInternalError(fmt.Errorf("%v", p)))
		}
	}()
	path := strings.Trim(r.URL.Path, "/")
	switch path {
	case "healthz", "livez", "readyz":
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "ok")
		return
	}
	if !s.authorized(r) {
		writeError(w, apierrors.NewUnauthorized("who are you? there is only supposed to be one of you"))
		return
	}
	start := time.Now()
	s.route(w, r, path)
	if d := time.Since(start); r.Method != http.MethodGet {
		log.Printf("%s %s (%s)", r.Method, r.URL.Path, d.Round(time.Millisecond))
	}
}

// authorized is the authentication, authorization and audit pipeline.
func (s *Server) authorized(r *http.Request) bool {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ok && s.Token != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(s.Token)) == 1
}

func (s *Server) route(w http.ResponseWriter, r *http.Request, path string) {
	seg := strings.Split(path, "/")
	switch seg[0] {
	case "":
		var paths []string
		paths = append(paths, "/api", "/api/v1", "/apis")
		for _, gv := range kinds.GroupVersions() {
			if gv.Group != "" {
				paths = append(paths, "/apis/"+gv.String())
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"paths": append(paths, "/healthz", "/livez", "/openapi/v3", "/readyz", "/version")})
		return
	case "version":
		writeVersion(w)
		return
	case "openapi":
		s.openapi(w, r, seg[1:])
		return
	case "api":
		if len(seg) == 1 {
			writeJSON(w, http.StatusOK, &metav1.APIVersions{TypeMeta: metav1.TypeMeta{Kind: "APIVersions"}, Versions: []string{"v1"}})
			return
		}
		if len(seg) == 2 && seg[1] == "v1" {
			writeJSON(w, http.StatusOK, resourceList(schema.GroupVersion{Version: "v1"}))
			return
		}
		if seg[1] == "v1" {
			s.resource(w, r, "", "v1", seg[2:])
			return
		}
	case "apis":
		if len(seg) == 1 {
			writeJSON(w, http.StatusOK, groupList())
			return
		}
		if len(seg) == 2 {
			for _, g := range groupList().Groups {
				if g.Name == seg[1] {
					g.TypeMeta = metav1.TypeMeta{Kind: "APIGroup", APIVersion: "v1"}
					writeJSON(w, http.StatusOK, g)
					return
				}
			}
			break
		}
		if len(seg) == 3 {
			if l := resourceList(schema.GroupVersion{Group: seg[1], Version: seg[2]}); l != nil {
				writeJSON(w, http.StatusOK, l)
				return
			}
			break
		}
		switch seg[1] {
		case "metrics.k8s.io":
			s.metrics(w, r, seg[3:])
			return
		case "authorization.k8s.io", "authentication.k8s.io":
			s.selfReview(w, r, seg[3])
			return
		}
		s.resource(w, r, seg[1], seg[2], seg[3:])
		return
	}
	notFound(w)
}

// resource routes everything below a group/version.
func (s *Server) resource(w http.ResponseWriter, r *http.Request, group, version string, seg []string) {
	var ns string
	if len(seg) >= 3 && seg[0] == "namespaces" && kinds.ByResource(group, version, seg[2]) != nil {
		ns, seg = seg[1], seg[2:]
	}
	k := kinds.ByResource(group, version, seg[0])
	if k == nil {
		notFound(w)
		return
	}
	req := &request{s: s, w: w, r: r, k: k, ns: ns, q: r.URL.Query()}
	if len(seg) > 1 {
		req.name = seg[1]
	}
	if len(seg) > 2 {
		req.sub = strings.Join(seg[2:], "/")
	}
	if k.Namespaced && ns == "" && req.name != "" {
		notFound(w)
		return
	}
	if k.Virtual {
		req.virtual()
		return
	}
	if req.sub != "" {
		req.subresource()
		return
	}
	switch {
	case r.Method == http.MethodGet && req.name == "":
		if isTrue(req.q.Get("watch")) {
			req.watch()
		} else {
			req.list()
		}
	case r.Method == http.MethodGet:
		req.get()
	case r.Method == http.MethodPost && req.name == "":
		req.create()
	case r.Method == http.MethodPut && req.name != "":
		req.update("")
	case r.Method == http.MethodPatch && req.name != "":
		req.patch("")
	case r.Method == http.MethodDelete && req.name != "":
		req.delete()
	case r.Method == http.MethodDelete:
		req.deleteCollection()
	default:
		writeError(w, apierrors.NewMethodNotSupported(k.GR(), strings.ToLower(r.Method)))
	}
}

func isTrue(v string) bool { return v == "true" || v == "1" }

func notFound(w http.ResponseWriter) {
	writeError(w, apierrors.NewGenericServerResponse(http.StatusNotFound, "", schema.GroupResource{}, "", "404 page not found; have you tried a real cluster", 0, true))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(append(b, '\n'))
}

func writeError(w http.ResponseWriter, err error) {
	var st metav1.Status
	if se, ok := err.(apierrors.APIStatus); ok {
		st = se.Status()
	} else {
		st = apierrors.NewInternalError(err).Status()
	}
	st.TypeMeta = metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}
	if st.Code == 0 {
		st.Code = http.StatusInternalServerError
	}
	writeJSON(w, int(st.Code), &st)
}

func writeVersion(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, map[string]string{
		"major": vm.Major, "minor": vm.Minor, "gitVersion": vm.Version,
		"gitCommit": "", "gitTreeState": "clean", "buildDate": "",
		"goVersion": goVersion, "compiler": "gc", "platform": platform,
	})
}

// addWarning attaches an RFC 9111 warning header, which kubectl prints in
// yellow. This is the entire user interface of the RedundancyDenier.
func addWarning(w http.ResponseWriter, msg string) {
	msg = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, msg)
	msg = strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(msg)
	w.Header().Add("Warning", `299 - "`+msg+`"`)
}
