# KEDA Event-Driven Scale-to-Zero Pipeline on Kubernetes

An event-driven job processing pipeline built on Kubernetes (Kind), Redis, FastAPI, Python, KEDA, Prometheus, and Grafana. Worker pods scale dynamically from `0 → 10 → 0` based on live Redis queue depth rather than lagging CPU/memory metrics.

![KEDA Scale-to-Zero Grafana Dashboard](docs/grafana-dashboard.png)

## Architecture

```mermaid
flowchart LR
    Client[Load Generator<br/>burst.py] -->|POST /jobs| Producer[FastAPI Producer<br/>1 Replica]
    Producer -->|RPUSH job_queue| Redis[(Redis 7<br/>List Broker)]
    KEDA[KEDA Operator &<br/>Metrics Server] -->|Poll LLEN every 5s| Redis
    KEDA -->|Activate 0 ↔ 1 &<br/>Drive HPA 1 ↔ 10| Workers[Python Workers<br/>0–10 Replicas]
    Workers -->|BLPOP job_queue| Redis
    Prom[Prometheus +<br/>kube-state-metrics] -->|Scrape| KEDA
    Grafana[Grafana Dashboard] -->|Query| Prom
    Engineering Highlights
True Scale-to-Zero (0 → 10 → 0): KEDA activates the worker Deployment from 0 replicas within 5 seconds of jobs entering job_queue, scales up to 10 pods (listLength: "5" target per pod), and scales back to 0 after a 30-second cooldown.

Zero-Drop Graceful Shutdown (SIGTERM): Workers block-pop with a 2-second timeout (BLPOP) and trap SIGTERM so in-flight jobs finish processing and commit jobs_processed counters before pod termination.

Secret-Backed Scaler Auth: Uses KEDA TriggerAuthentication referencing a Kubernetes Secret rather than plaintext Redis credentials in the ScaledObject.

Service-Link Collision Prevention: Sets enableServiceLinks: false and explicit REDIS_PORT=6379 on workloads to prevent Kubernetes from injecting REDIS_PORT=tcp://<ip>:6379 into container environments.

End-to-End Observability: Pre-provisioned Grafana dashboard graphing keda_scaler_metrics_value, keda_scaler_active, and kube_deployment_spec_replicas.



# 1. Create local Kind cluster and install KEDA
kind create cluster --name keda-lab --wait 3m
helm repo add kedacore [https://kedacore.github.io/charts](https://kedacore.github.io/charts) && helm repo update
helm upgrade --install keda kedacore/keda --namespace keda --create-namespace --version 2.21.1 --wait

# 2. Build and load local container images
docker build -t keda-producer:v1 ./producer
docker build -t keda-worker:v1 ./worker
kind load docker-image keda-producer:v1 keda-worker:v1 --name keda-lab

# 3. Deploy Redis, Producer, Worker, KEDA ScaledObject, and Monitoring
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/producer.yaml
kubectl apply -f k8s/worker.yaml
kubectl apply -f k8s/keda-scaledobject.yaml
kubectl apply -f k8s/monitoring.yaml

# 4. Port-forward Producer and Grafana
kubectl port-forward -n pipeline svc/producer 8000:8000 &
kubectl port-forward -n monitoring svc/grafana 3000:3000 &

# 5. Trigger a 200-job burst and verify zero dropped jobs
python3 loadtest/burst.py --total 200 --batch-size 20
curl -s http://localhost:8000/queue



### 3. Commit to Git and Tear Down the Cluster
Once you drop your Grafana screenshot into `docs/grafana-dashboard.png` and push to GitHub, delete the Kind cluster so Docker isn't running idle control-plane containers in the background:

```bash
git init
git add .
git commit -m "feat: add KEDA event-driven scale-to-zero pipeline with Grafana observability"

kind delete cluster --name keda-lab