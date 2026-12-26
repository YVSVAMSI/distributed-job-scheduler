# Smoke test on an existing kind cluster

The [recorded deployment](evidence/k8s-smoke.txt) reused scheduler-lab. Its control-plane container had been stopped. After restart the first node readiness query returned Forbidden. A retry succeeded without changing permissions. The API smoke test passed. The transcript retains both readiness queries.

Use a dedicated existing local cluster and its isolated kubeconfig. The script checks for scheduler-lab, then builds the application, imports platform-specific images, applies the [manifest](../deploy/kind.yaml), waits for migration and rollouts, lists pods and runs the HTTP test through a temporary port forward. A revision-specific namespace and image tag avoid reusing a prior revision's migration Job and data. The namespace and its volume remain available for inspection. This script does not create a cluster.

```sh
export KUBECONFIG="$PWD/.local/kubeconfig"
kind get clusters
kubectl --context kind-scheduler-lab get nodes
bash scripts/kind-smoke.sh
python3 scripts/check-smoke.py k8s
```
