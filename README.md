# s8k

**Kubernetes in reverse.**

Kubernetes takes many computers and makes them look like one. s8k takes one
computer and makes it look like Kubernetes.

- Your YAML works, unmodified.
- The official `kubectl` works, unmodified. So does Helm.
- There is one node. There is no redundancy. If you ask for some, it is denied.

This is worse. That is the idea. It does, however, actually run your workloads.

```console
$ kubectl apply -f examples/shop.yaml
namespace/shop created
Warning: web: spec.replicas: 12 is now 1; there is one computer, and the other 11 are in our thoughts
Warning: topologySpreadConstraints: maxSkew is 0 in every zone, because there is one zone
deployment.apps/web created
...
Warning: this HorizontalPodAutoscaler will scale web between 1 and 1; for vertical autoscaling, buy a bigger computer
Warning: PodDisruptionBudget is stored but not enforced; the budget has already been spent

$ kubectl -n shop get deploy
NAME   READY   UP-TO-DATE   AVAILABLE   AGE   DREAMS
api    1/1     1            1           11s   8
web    1/1     1            1           11s   12

$ curl localhost:8080/api
the API says hello, from api-744f5fb7b6-vjhvd

$ kubectl drain the-node && kubectl -n shop get events
...  FailedScheduling  0/1 nodes are available: 1 node(s) were unschedulable. That was all of them.

$ s8k join 10.0.0.2:6443
error: the cluster is full (1/1 nodes)

$ s8k serve --high-availability
error: no
```

## Migrating off Kubernetes

`s8k collapse` reads a cluster and writes down what is left of it once the
redundancy is gone. It only ever reads; your cluster keeps running, in case you
come to your senses.

```console
$ s8k collapse --context production -o production.yaml
                         before          after
  computers                  12              1
  pods                       36              4
  CPUs                192 owned     1.9 needed
  memory              768.0 GiB        1.8 GiB
  redundancy               some           none

By its own resource requests, all of this fits on one boat.dev VM of type "small".

Before you celebrate:
  - PersistentVolumeClaims carried over WITHOUT THEIR DATA: 3 (300Gi). ...
```

Then put it on a VM, which can be a new one from [boat.dev](https://boat.dev):

```sh
s8k up --boat --type small -f production.yaml
```

or any Linux machine with systemd that you can reach over ssh:

```sh
s8k up --ssh root@203.0.113.7 --install-docker -f production.yaml
```

`up` copies s8k over, installs it as a systemd service, applies your manifests,
and saves a kubeconfig in `~/.s8k/`. The API server listens on the VM's loopback
only, so it also prints the tunnel command you need. The cluster comes back by
itself after a reboot, which is the whole disaster recovery plan.

> [!NOTE]
> The boat.dev path is written from [their documentation](https://docs.boat.dev)
> and tested against a stand-in for their CLI, not against the real service.
> The ssh path was tested for real, against a systemd container.

## Running it here

You need Linux, Docker, root and Go 1.27.

```sh
CGO_ENABLED=0 go build ./cmd/s8k
sudo ./s8k install          # systemd service; run again to upgrade
sudo ltcebuk get nodes
sudo ltcebuk apply -f examples/shop.yaml
sudo s8k uninstall --purge  # deletes the volumes too
```

Without systemd, run `sudo ./s8k serve` and keep it alive however you like. On a
Mac, build it for yourself and for the VM, and use `s8k up`:

```sh
go build ./cmd/s8k
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o s8k-linux-amd64 ./cmd/s8k
```

## Architecture

Every component of Kubernetes, as goroutines in one process. When it crashes,
it crashes together.

| Kubernetes         | s8k          | Notes                                                             |
| ------------------ | ------------ | ----------------------------------------------------------------- |
| etcd               | `dcte`       | A JSON file. Quorum is one of one.                                |
| kube-apiserver     | `revresipa`  | The real API: watch, patch, server-side apply, tables, exec       |
| kube-scheduler     | `reludehcs`  | Evaluates one node, in O(1)                                       |
| controller-manager | `rellortnoc` | Deployments, StatefulSets, Jobs, CronJobs, GC, and so on          |
| kubelet            | `telebuk`    | Pods are Docker containers sharing a network namespace            |
| kube-proxy         | `yxorp`      | A userspace TCP and UDP proxy, and an Ingress controller          |
| CoreDNS            | `snderoc`    | Services, headless pods, SRV, PTR                                 |
| kubectl            | `ltcebuk`    | The official kubectl, compiled in                                 |
| CNI                | `docker0`'s sibling | A bridge                                                   |
| CSI                | `mkdir`      | StorageClass `the-disk`                                           |

`ltcebuk` also accepts its arguments backwards (`ltcebuk sdop teg`), and reads
`.lmay` files, which are YAML files facing the other way. See
[examples/hello.lmay](examples/hello.lmay).

Pods belong to Docker, not to s8k, so restarting or upgrading s8k does not
restart them. The control plane can be down for maintenance without anybody
noticing. This is, technically, a feature of Kubernetes that we kept.

## What works

Deployments (rolling updates, history, undo), ReplicaSets, StatefulSets,
DaemonSets, Jobs (including indexed), CronJobs with time zones; init containers
and sidecars; liveness, readiness and startup probes; CPU and memory limits;
ConfigMaps, Secrets, projected and downward API volumes, `subPath`, `emptyDir`,
`hostPath`, PersistentVolumeClaims; ClusterIP, NodePort, LoadBalancer, headless
and ExternalName Services; Ingress with TLS; cluster DNS; `logs`, `exec`,
`attach`, `cp`, `port-forward`, `top`, `drain`, `diff`, `wait`; garbage
collection; Helm install, upgrade, rollback, test and uninstall.

## What does not

These are not jokes. Read them before you point it at anything you care about.

- **NetworkPolicy is not enforced.** Every pod can reach every other pod.
- **RBAC does not exist.** There is one user. Anyone with the kubeconfig is root
  on the VM. Pods get no service account token, so operators and anything else
  that talks to the API server from a pod will not work.
- **Ingress annotations are ignored**, except nginx's `ssl-redirect`. If yours do
  authentication or IP allowlists, that protection is gone. s8k warns when it
  sees one.
- **Secrets are stored in plain text**, in a file only root can read.
- **Volume sizes are not enforced**, and `collapse` does not copy volume data.
- No CustomResourceDefinitions, admission webhooks, ephemeral containers
  (`kubectl debug`) or `kubectl explain`. ResourceQuotas, LimitRanges,
  PriorityClasses and PodDisruptionBudgets are stored and ignored.
- No redundancy. You were told.

Should you use this in production? You would be running your production on one
computer, with extra steps. On the other hand, you may already be doing that,
with more of them.

## Development

```sh
go test ./...
sudo ./s8k install && sudo hack/e2e.sh
```
