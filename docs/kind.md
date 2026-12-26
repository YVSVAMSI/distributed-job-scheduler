# Local deployment on kind

Use a dedicated cluster. The [manifest](../deploy/kind.yaml) includes a PostgreSQL volume, ephemeral etcd, a migration Job, API and three replicas per execution role. Compose supplies the full observability stack. The commands below use an isolated kubeconfig and the platform-specific archive for Apple Silicon. Use linux/amd64 for x86 hosts.

```sh
mkdir -p .local
export KUBECONFIG="$PWD/.local/kubeconfig"
kind create cluster --name scheduler-lab --wait 90s
docker compose build api
docker compose pull postgres etcd
docker save --platform linux/arm64 local/scheduler:dev postgres:16-alpine quay.io/coreos/etcd:v3.6.5 -o .local/images.tar
kind load image-archive .local/images.tar --name scheduler-lab
kubectl --context kind-scheduler-lab apply -f deploy/kind.yaml
kubectl --context kind-scheduler-lab -n scheduler wait --for=condition=complete job/migrate --timeout=150s
kubectl --context kind-scheduler-lab -n scheduler rollout status deployment/api
kubectl --context kind-scheduler-lab -n scheduler port-forward svc/api 18080:8080
# In another terminal
python3 scripts/smoke.py http://localhost:18080
```
