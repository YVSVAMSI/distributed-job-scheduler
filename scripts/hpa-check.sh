#!/usr/bin/env bash
# Validate with the existing local kind API only. Restore the prior power state.
set -euo pipefail
echo "bash scripts/hpa-check.sh $(git rev-parse HEAD)"
node=scheduler-lab-control-plane
kind get clusters | grep -x scheduler-lab
tmp=$(mktemp -d)
started=false
cleanup(){
  if $started; then docker stop "$node"; fi
  python3 -c 'import shutil,sys; shutil.rmtree(sys.argv[1])' "$tmp"
}
trap cleanup EXIT
if [[ $(docker inspect "$node" --format '{{.State.Status}}') == exited ]]; then
  docker start "$node"
  started=true
fi
export KUBECONFIG="$tmp/config"
kind get kubeconfig --name scheduler-lab > "$KUBECONFIG"
for i in {1..60}; do
  if kubectl --context kind-scheduler-lab get --raw=/readyz 2>/dev/null; then break; fi
  sleep 2
done
echo
kubectl --context kind-scheduler-lab get apiservice -o name
sed 's/namespace: scheduler}/namespace: default}/' deploy/worker-hpa.yaml |
  kubectl --context kind-scheduler-lab create --dry-run=server -f -
