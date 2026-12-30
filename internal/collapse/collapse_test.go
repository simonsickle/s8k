package collapse

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	"sigs.k8s.io/yaml"

	"github.com/simonsickle/s8k/internal/kinds"
)

const production = `
{apiVersion: v1, kind: Node, metadata: {name: n1}, status: {capacity: {cpu: "16", memory: 64Gi}}}
---
{apiVersion: v1, kind: Node, metadata: {name: n2}, status: {capacity: {cpu: "16", memory: 64Gi}}}
---
{apiVersion: v1, kind: Namespace, metadata: {name: default}}
---
{apiVersion: v1, kind: Namespace, metadata: {name: kube-system}}
---
{apiVersion: v1, kind: Namespace, metadata: {name: shop, uid: x, labels: {kubernetes.io/metadata.name: shop, team: a}}, spec: {finalizers: [kubernetes]}, status: {phase: Active}}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: web, namespace: shop, uid: d1, resourceVersion: "9", generation: 4, annotations: {deployment.kubernetes.io/revision: "3", keep: me}}
spec:
  replicas: 12
  template:
    spec:
      nodeName: n1
      tolerations: [{key: node.kubernetes.io/not-ready, operator: Exists, effect: NoExecute, tolerationSeconds: 300}]
      containers: [{name: c, image: nginx, resources: {requests: {cpu: 1500m, memory: 3Gi}}}]
status: {replicas: 12}
---
{apiVersion: apps/v1, kind: ReplicaSet, metadata: {name: web-1, namespace: shop, uid: r1, ownerReferences: [{apiVersion: apps/v1, kind: Deployment, name: web, uid: d1}]}}
---
{apiVersion: v1, kind: Pod, metadata: {name: web-1-a, namespace: shop, ownerReferences: [{apiVersion: apps/v1, kind: ReplicaSet, name: web-1, uid: r1}]}, status: {phase: Running}}
---
apiVersion: v1
kind: Pod
metadata: {name: lonely, namespace: shop}
spec:
  nodeName: n2
  volumes: [{name: kube-api-access-abc, projected: {}}]
  containers: [{name: c, image: busybox, volumeMounts: [{name: kube-api-access-abc, mountPath: /var/run/secrets}]}]
status: {phase: Running}
---
{apiVersion: v1, kind: Pod, metadata: {name: finished, namespace: shop}, status: {phase: Succeeded}}
---
{apiVersion: v1, kind: ConfigMap, metadata: {name: cache-config, namespace: shop, ownerReferences: [{apiVersion: cache.example.com/v1, kind: RedisCluster, name: r, uid: z}]}, data: {a: b}}
---
{apiVersion: v1, kind: ConfigMap, metadata: {name: kube-root-ca.crt, namespace: shop}}
---
{apiVersion: v1, kind: Secret, metadata: {name: creds, namespace: shop}, type: Opaque, data: {p: aHVudGVyMg==}}
---
{apiVersion: v1, kind: Secret, metadata: {name: robot-token, namespace: shop}, type: kubernetes.io/service-account-token}
---
{apiVersion: v1, kind: Secret, metadata: {name: cloud, namespace: kube-system}, type: Opaque}
---
{apiVersion: v1, kind: Service, metadata: {name: web, namespace: shop}, spec: {type: LoadBalancer, clusterIP: 10.0.0.7, clusterIPs: [10.0.0.7], selector: {app: web}, ports: [{port: 80, nodePort: 31234}]}, status: {loadBalancer: {}}}
---
{apiVersion: v1, kind: Service, metadata: {name: db, namespace: shop}, spec: {clusterIP: None, selector: {app: db}}}
---
{apiVersion: v1, kind: Service, metadata: {name: kubernetes, namespace: default}, spec: {clusterIP: 10.0.0.1}}
---
{apiVersion: v1, kind: Endpoints, metadata: {name: web, namespace: shop}}
---
{apiVersion: v1, kind: PersistentVolumeClaim, metadata: {name: data, namespace: shop, annotations: {pv.kubernetes.io/bind-completed: "yes"}, finalizers: [kubernetes.io/pvc-protection]}, spec: {storageClassName: gp3, volumeName: pvc-1, resources: {requests: {storage: 100Gi}}}}
`

func TestCollapse(t *testing.T) {
	lists := map[schema.GroupVersionResource]string{{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}: "CustomResourceDefinitionList"}
	for _, p := range append(slices.Clone(exported), "nodes", "roles", "rolebindings", "clusterroles", "clusterrolebindings") {
		k := kinds.ByPlural(p)
		if k == nil {
			t.Fatalf("no kind for %s", p)
		}
		lists[k.GV().WithResource(k.Plural)] = k.Kind + "List"
	}
	c := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), lists)
	for _, doc := range strings.Split(production, "\n---\n") {
		o := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(doc), &o.Object); err != nil {
			t.Fatal(err)
		}
		gvk := o.GroupVersionKind()
		k := kinds.ByGroupKind(gvk.GroupKind())
		if err := c.Tracker().Create(k.GV().WithResource(k.Plural), o, o.GetNamespace()); err != nil {
			t.Fatal(err)
		}
	}
	c.ClearActions()

	r, err := Run(t.Context(), c, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range c.Actions() {
		if a.GetVerb() != "list" {
			t.Errorf("did %s to somebody's production %s", a.GetVerb(), a.GetResource().Resource)
		}
	}

	var got []string
	byName := map[string]*unstructured.Unstructured{}
	for _, o := range r.Objects {
		n := o.GetKind() + "/" + o.GetName()
		got = append(got, n)
		byName[n] = o
	}
	want := []string{"Namespace/shop", "ConfigMap/cache-config", "Secret/creds", "PersistentVolumeClaim/data", "Service/db", "Service/web", "Deployment/web", "Pod/lonely"}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("kept %v\nwant %v", got, want)
	}

	if r.Before.Nodes != 2 || r.Before.CPU.String() != "32" || r.After.Pods != 2 || r.After.CPU.String() != "1500m" || r.Vague != 1 {
		t.Errorf("before %+v, after %+v, vague %d", r.Before, r.After, r.Vague)
	}
	if s, ok := r.After.Fits(); s != "small" || !ok {
		t.Errorf("fits %q", s)
	}
	if notes := strings.Join(r.Notes, "\n"); !strings.Contains(notes, "WITHOUT THEIR DATA: 1 (100Gi)") || !strings.Contains(notes, "Secrets in the output: 1") {
		t.Errorf("did not confess: %s", notes)
	}

	var buf bytes.Buffer
	if err := r.YAML(&buf); err != nil {
		t.Fatal(err)
	}
	for _, no := range []string{"uid", "resourceVersion", "generation", "status:", "ownerReferences", "nodeName", "nodePort", "10.0.0.7", "gp3", "volumeName", "finalizers",
		"kube-api-access", "not-ready", "bind-completed", "deployment.kubernetes.io/revision", "kubernetes.io/metadata.name"} {
		if strings.Contains(buf.String(), no) {
			t.Errorf("%q came along", no)
		}
	}
	for _, yes := range []string{"replicas: 12", "keep: me", "team: a", "clusterIP: None"} {
		if !strings.Contains(buf.String(), yes) {
			t.Errorf("%q was lost", yes)
		}
	}
}
