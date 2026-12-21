# Kubernetes deployment

## Demo stack (mock workers)

The control-plane image bundles `infermesh-mock-worker.jar`; in the manifest it
runs with the local/process orchestrator, spawning mock worker JVMs inside its
pod. This exercises model deploy / scale / reconciliation against a real
Kubernetes cluster without requiring GPUs.

```bash
# Build images on a machine that has built the jars
./scripts/build.ps1 -SkipTests
docker build -t infermesh/control-plane:0.1.0 -f deploy/docker/control-plane.Dockerfile .
docker build -t infermesh/gateway:0.1.0 -f deploy/docker/gateway.Dockerfile .

kubectl apply -f deploy/kubernetes/00-namespace.yaml
kubectl apply -f deploy/kubernetes/20-control-plane.yaml   # includes Secret used by infra
kubectl apply -f deploy/kubernetes/10-infra.yaml
kubectl apply -f deploy/kubernetes/30-gateway.yaml

kubectl -n infermesh port-forward svc/infermesh-gateway 18080:18080 &
kubectl -n infermesh port-forward svc/infermesh-control-plane 18081:18081 &
```

Then open <http://localhost:18081> and register/deploy a model, or run:

```bash
python scripts/verify_platform.py
```

> The Secret in `20-control-plane.yaml` contains local demo credentials; replace
> them for any shared cluster. The Postgres/Redis manifests are dev-only
> single-replica deployments.

## Real vLLM workers

1. Ensure the cluster has NVIDIA GPU nodes + GPU Operator / Device Plugin.
2. Apply `40-vllm-worker.yaml` (adjust model/image/probes).
3. Register each worker's Service endpoint with the control plane via
   `POST /admin/workers` (see the comment in the manifest). The control plane
   health-checks the endpoint and publishes it to Redis; the gateway schedules
   traffic to it using real vLLM metrics.

Kubernetes-native lifecycle management through Fabric8 (creating Deployments
from the admin API) is the planned next step; the gateway, scheduler, registry,
Redis lease, and external-worker registration paths are the same in both modes.
