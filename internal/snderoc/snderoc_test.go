package snderoc

import (
	"testing"

	"github.com/miekg/dns"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/simonsickle/s8k/internal/dcte"
)

func TestCluster(t *testing.T) {
	store, err := dcte.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	s := &Server{Store: store}
	port := []corev1.ServicePort{{Name: "http", Port: 80, Protocol: corev1.ProtocolTCP}}
	for _, svc := range []corev1.Service{
		{ObjectMeta: metav1.ObjectMeta{Name: "web"}, Spec: corev1.ServiceSpec{ClusterIP: "10.96.0.7", Ports: port}},
		{ObjectMeta: metav1.ObjectMeta{Name: "db"}, Spec: corev1.ServiceSpec{ClusterIP: "None", Ports: port}},
		{ObjectMeta: metav1.ObjectMeta{Name: "ext"}, Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeExternalName, ExternalName: "example.com"}},
	} {
		svc.Namespace = "shop"
		if _, err := dcte.Create(store, &svc); err != nil {
			t.Fatal(err)
		}
	}
	yes, host, name, num, tcp := true, "db-0", "http", int32(80), corev1.ProtocolTCP
	for _, err := range []error{
		second(dcte.Create(store, &corev1.Endpoints{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "shop"},
			Subsets: []corev1.EndpointSubset{{Addresses: []corev1.EndpointAddress{{IP: "10.244.0.9", Hostname: host}}, Ports: []corev1.EndpointPort{{Name: name, Port: num, Protocol: tcp}}}}})),
		second(dcte.Create(store, &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "shop", Labels: map[string]string{discoveryv1.LabelServiceName: "db"}}, AddressType: discoveryv1.AddressTypeIPv4,
			Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"10.244.0.9"}, Hostname: &host, Conditions: discoveryv1.EndpointConditions{Ready: &yes}}},
			Ports:     []discoveryv1.EndpointPort{{Name: &name, Port: &num, Protocol: &tcp}}})),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, c := range []struct {
		name  string
		typ   uint16
		rcode int
		want  string // the answer's data; empty for no answer
	}{
		{"web.shop.svc.cluster.local.", dns.TypeA, dns.RcodeSuccess, "10.96.0.7"},
		{"web.shop.svc.cluster.local.", dns.TypeAAAA, dns.RcodeSuccess, ""}, // exists, but not like that
		{"nope.shop.svc.cluster.local.", dns.TypeA, dns.RcodeNameError, ""},
		{"db.shop.svc.cluster.local.", dns.TypeA, dns.RcodeSuccess, "10.244.0.9"},
		{"db-0.db.shop.svc.cluster.local.", dns.TypeA, dns.RcodeSuccess, "10.244.0.9"},
		{"db-1.db.shop.svc.cluster.local.", dns.TypeA, dns.RcodeNameError, ""},
		{"ext.shop.svc.cluster.local.", dns.TypeCNAME, dns.RcodeSuccess, "example.com."},
		{"_http._tcp.web.shop.svc.cluster.local.", dns.TypeSRV, dns.RcodeSuccess, "0 100 80 web.shop.svc.cluster.local."},
	} {
		r := new(dns.Msg).SetQuestion(c.name, c.typ)
		m := s.cluster(r, r.Question[0], c.name)
		got := ""
		if len(m.Answer) > 0 {
			got = m.Answer[0].String()[len(m.Answer[0].Header().String()):]
		}
		if m.Rcode != c.rcode || got != c.want {
			t.Errorf("%s %s: %s %q, want %s %q", c.name, dns.TypeToString[c.typ], dns.RcodeToString[m.Rcode], got, dns.RcodeToString[c.rcode], c.want)
		}
	}
}

func second[T any](_ T, err error) error { return err }
