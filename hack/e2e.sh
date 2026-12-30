#!/bin/bash
# End-to-end test. Runs against a live s8k through $KUBECTL (default: ltcebuk),
# as root, on the computer. Everything it creates is in namespaces it deletes.
set -euo pipefail
cd "$(dirname "$0")/.."
K=${KUBECTL:-ltcebuk}

step() { echo; echo "=== $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
want() { # want <description> <substring> <actual>
  [[ "$3" == *"$2"* ]] || fail "$1: wanted '$2', got '$3'"
  echo "ok: $1"
}
eventually() { # eventually <seconds> <command...>
  local end=$((SECONDS + $1)); shift
  until "$@" >/dev/null 2>&1; do ((SECONDS < end)) || fail "timed out: $*"; sleep 1; done
}
diagnose() {
  local rc=$?
  ((rc == 0)) && return
  echo "--- state at failure"
  $K get nodes,pods -A -o wide || true
  for ns in shop e2e; do $K -n $ns get events --field-selector type=Warning || true; done
}
cleanup() { diagnose; $K delete ns shop e2e --ignore-not-found --timeout=60s >/dev/null 2>&1 || true; $K delete pod hello --ignore-not-found >/dev/null 2>&1 || true; }
trap cleanup EXIT

step "a cluster of one"
want "the node is ready" "the-node Ready" "$($K get nodes --no-headers | tr -s ' ')"
want "joining is refused" "1/1 nodes" "$(s8k join 192.0.2.1:6443 2>&1 || true)"

step "production"
out=$($K apply -f examples/shop.yaml 2>&1); echo "$out"
want "redundancy is denied" "the other 11 are in our thoughts" "$out"
for w in deploy/web deploy/api sts/redis; do $K -n shop rollout status "$w" --timeout=180s; done
want "one replica runs, twelve were wanted" "1/1 1 1 12" "$($K -n shop get deploy web --no-headers | awk '{print $2,$3,$4,$6}')"
want "LoadBalancer" "shop frontend" "$(curl -fsS localhost:8080)"
want "cluster DNS and ClusterIP, through nginx" "the API says hello" "$(curl -fsS localhost:8080/api)"
want "Ingress" "shop frontend" "$(curl -fsS -H 'Host: shop.example.com' localhost)"
want "autoscaler stands its ground" "1 and 1" "$out"

step "storage"
$K -n shop exec redis-0 -- redis-cli set greeting hello >/dev/null
$K -n shop delete pod redis-0 >/dev/null
$K -n shop rollout status sts/redis --timeout=60s
want "data outlives the pod" "hello" "$($K -n shop exec redis-0 -- redis-cli get greeting)"

step "kubectl"
want "logs" "GET /" "$($K -n shop logs deploy/web)"
$K -n shop exec deploy/web -- sh -c 'exit 7' 2>/dev/null && fail "exec lost the exit code" || want "exec passes on exit codes" 7 $?
want "exec -i" "42" "$(echo 'echo $((6*7))' | $K -n shop exec -i deploy/web -- sh)"
$K -n shop port-forward svc/api 18080:80 >/dev/null & pf=$!
eventually 10 curl -fsS localhost:18080
want "port-forward" "hello" "$(curl -fsS localhost:18080)"; kill $pf
eventually 60 $K -n shop top pod
$K -n shop set env deploy/api X=1 >/dev/null
$K -n shop rollout status deploy/api --timeout=60s
$K -n shop rollout undo deploy/api >/dev/null
$K -n shop rollout status deploy/api --timeout=60s

step "jobs, probes and limits"
$K create ns e2e >/dev/null
$K -n e2e create job ok --image=busybox:1.36 -- echo done >/dev/null
$K -n e2e wait --for=condition=complete job/ok --timeout=60s
want "job logs" "done" "$($K -n e2e logs job/ok)"
$K apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: sick, namespace: e2e}
spec:
  terminationGracePeriodSeconds: 1
  containers:
    - name: c
      image: busybox:1.36
      command: [sh, -c, "touch /ok; sleep 5; rm /ok; sleep 600"]
      livenessProbe: {exec: {command: [cat, /ok]}, periodSeconds: 1, failureThreshold: 2}
---
apiVersion: v1
kind: Pod
metadata: {name: hungry, namespace: e2e}
spec:
  restartPolicy: Never
  containers:
    - name: c
      image: busybox:1.36
      command: [sh, -c, "x=a; while :; do x=\$x\$x; done"]
      resources: {limits: {memory: 20Mi}}
YAML
eventually 60 sh -c "$K -n e2e get pod sick -o jsonpath='{.status.containerStatuses[0].restartCount}' | grep -v '^0'"
echo "ok: failing liveness probe restarts the container"
eventually 60 sh -c "$K -n e2e get pod hungry -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}' | grep 137"
echo "ok: memory limits are enforced" # whether the reason says OOMKilled is up to Docker, which misses some on cgroup v1

step "maintenance"
$K drain the-node --ignore-daemonsets --delete-emptydir-data --force --timeout=60s >/dev/null 2>&1
want "draining the only node takes everything down" "Pending" "$(sleep 1; $K -n shop get pods --no-headers -l app=web)"
$K uncordon the-node
$K -n shop rollout status deploy/web --timeout=60s

step "backwards"
ltcebuk apply -f examples/hello.lmay
eventually 60 sh -c "$K get pod hello -o jsonpath='{.status.phase}' | grep Succeeded"
want "a pod from a .lmay file" "hello world" "$(ltcebuk logs hello)"
want "ltcebuk, backwards" "hello" "$(ltcebuk olleh dop teg)"

step "collapse"
s8k collapse --kubeconfig "${KUBECONFIG:-/var/lib/s8k/kubeconfig}" -n shop -o /tmp/s8k-e2e.yaml
$K delete ns shop --timeout=60s
$K apply -f /tmp/s8k-e2e.yaml 2>/dev/null; rm /tmp/s8k-e2e.yaml
$K -n shop rollout status deploy/web --timeout=60s
want "a collapsed cluster can be collapsed again" "shop frontend" "$(curl -fsS localhost:8080)"

echo; echo "It works. We are as surprised as you are."
