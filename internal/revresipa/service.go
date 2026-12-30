package revresipa

import (
	"fmt"
	"net/netip"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/simonsickle/s8k/internal/dcte"
)

const (
	nodePortMin = 30000
	nodePortMax = 32767
)

// allocateService hands out cluster IPs and node ports. Callers hold createMu.
func (s *Server) allocateService(svc, old *corev1.Service) error {
	if svc.Spec.Type == corev1.ServiceTypeExternalName {
		svc.Spec.ClusterIP, svc.Spec.ClusterIPs = "", nil
		return nil
	}
	if old != nil && svc.Spec.ClusterIP == "" {
		svc.Spec.ClusterIP = old.Spec.ClusterIP
	}
	usedIP, usedPort := map[string]bool{}, map[int32]bool{}
	for _, o := range dcte.List[*corev1.Service](s.Store, "") {
		if o.Namespace == svc.Namespace && o.Name == svc.Name {
			continue
		}
		usedIP[o.Spec.ClusterIP] = true
		for _, p := range o.Spec.Ports {
			usedPort[p.NodePort] = true
		}
	}

	switch {
	case svc.Spec.ClusterIP == corev1.ClusterIPNone:
	case svc.Spec.ClusterIP == "":
		prefix, err := netip.ParsePrefix(s.ServiceCIDR)
		if err != nil {
			return apierrors.NewInternalError(err)
		}
		ip := prefix.Masked().Addr()
		for range 100 { // the first hundred are spoken for: .1 is the API, .10 is DNS
			ip = ip.Next()
		}
		for ip = ip.Next(); prefix.Contains(ip); ip = ip.Next() {
			if !usedIP[ip.String()] {
				svc.Spec.ClusterIP = ip.String()
				break
			}
		}
		if svc.Spec.ClusterIP == "" {
			return apierrors.NewInternalError(fmt.Errorf("out of cluster IPs; there are 65,000 services on this computer"))
		}
	default:
		if a, err := netip.ParseAddr(svc.Spec.ClusterIP); err != nil || !netip.MustParsePrefix(s.ServiceCIDR).Contains(a) {
			return apierrors.NewBadRequest(fmt.Sprintf("spec.clusterIP %q is not in the service range %s", svc.Spec.ClusterIP, s.ServiceCIDR))
		}
		if usedIP[svc.Spec.ClusterIP] {
			return apierrors.NewBadRequest(fmt.Sprintf("spec.clusterIP: provided IP is already allocated: %s", svc.Spec.ClusterIP))
		}
	}
	svc.Spec.ClusterIPs = []string{svc.Spec.ClusterIP}

	if svc.Spec.Type != corev1.ServiceTypeNodePort && svc.Spec.Type != corev1.ServiceTypeLoadBalancer {
		for i := range svc.Spec.Ports {
			svc.Spec.Ports[i].NodePort = 0
		}
		return nil
	}
	if svc.Spec.Type == corev1.ServiceTypeLoadBalancer && !*svc.Spec.AllocateLoadBalancerNodePorts {
		return nil
	}
	if old != nil { // keep the ports we already gave out
		for i := range svc.Spec.Ports {
			p := &svc.Spec.Ports[i]
			for _, op := range old.Spec.Ports {
				if p.NodePort == 0 && op.Port == p.Port && op.Protocol == p.Protocol {
					p.NodePort = op.NodePort
				}
			}
		}
	}
	for i, p := range svc.Spec.Ports {
		if p.NodePort != 0 {
			if usedPort[p.NodePort] {
				return apierrors.NewBadRequest(fmt.Sprintf("spec.ports[%d].nodePort: provided port is already allocated: %d", i, p.NodePort))
			}
			if p.NodePort < nodePortMin || p.NodePort > nodePortMax {
				return apierrors.NewBadRequest(fmt.Sprintf("spec.ports[%d].nodePort: %d is not in the valid range %d-%d", i, p.NodePort, nodePortMin, nodePortMax))
			}
			usedPort[p.NodePort] = true
		}
	}
	for i := range svc.Spec.Ports {
		p := &svc.Spec.Ports[i]
		for n := int32(nodePortMin); p.NodePort == 0 && n <= nodePortMax; n++ {
			if !usedPort[n] {
				p.NodePort, usedPort[n] = n, true
			}
		}
	}
	return nil
}
