#!/usr/bin/env bash
# Only use an existing local cluster. Isolate persistent data and migration jobs.
set -euo pipefail
exec >>docs/evidence/k8s-smoke.txt 2>&1
export KUBECONFIG="$PWD/.local/kubeconfig"
revision=$(git rev-parse --short HEAD)
ns="scheduler-check-$revision"
ctx=kind-scheduler-lab
echo "BEGIN SMOKE $(git rev-parse HEAD)"
set -x
kind get clusters | grep -x scheduler-lab
kubectl --context "$ctx" wait --for=condition=Ready node --all --timeout=90s
docker compose build api
docker compose pull postgres etcd
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
docker tag local/scheduler:dev "local/scheduler:$revision"
docker save --platform "$platform" "local/scheduler:$revision" postgres:16-alpine quay.io/coreos/etcd:v3.6.5 -o .local/smoke-images.tar
kind load image-archive .local/smoke-images.tar --name scheduler-lab
sed -e "s/namespace: scheduler}/namespace: $ns}/g" \
    -e "s/^metadata: {name: scheduler}$/metadata: {name: $ns}/" \
    -e "s/local\/scheduler:dev/local\/scheduler:$revision/g" deploy/kind.yaml |
  kubectl --context "$ctx" apply -f -
kubectl --context "$ctx" -n "$ns" wait --for=condition=complete job/migrate --timeout=150s
for role in api scheduler worker; do
  kubectl --context "$ctx" -n "$ns" rollout status "deployment/$role" --timeout=120s
done
kubectl --context "$ctx" -n "$ns" get pods -o wide
kubectl --context "$ctx" -n "$ns" port-forward svc/api 18080:8080 &
forward=$!
trap 'kill -TERM "$forward" 2>/dev/null || true; wait "$forward" || true' EXIT
sleep 2
kill -0 "$forward"
curl -fsS --retry 10 --retry-delay 1 --retry-connrefused http://localhost:18080/metrics
python3 scripts/smoke.py http://localhost:18080
echo 'Exit status: 0'
