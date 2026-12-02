#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p evidence
date -Iseconds | tee evidence/k8s-tests-start.txt
{ nproc; free -m; uname -a; kubectl get nodes -o wide; } > evidence/k8s-environment.txt
setsid bash -c 'kubectl -n highload get hpa go-service -w | while read -r line;do echo "$(date -Iseconds) $line";done' > evidence/k8s-hpa-watch.log 2>&1 &
HPA_PID=$!
trap 'kill -- -"$HPA_PID" 2>/dev/null || true' EXIT
SVC=$(kubectl -n highload get svc go-service -o jsonpath='{.spec.clusterIP}')
env GOMAXPROCS=1 ./load-linux -url "http://${SVC}/healthz" -method GET -rate 5 -duration 630s -workers 2 > evidence/k8s-availability.log 2>&1 &
HEALTH_PID=$!
date -Iseconds > evidence/k8s-final-start.txt
TASKS_PER_SECOND=10 LOCUST_RESULT_JSON=evidence/k8s-final-locust-500.json locust -f load/locustfile.py --headless --only-summary -u 60 -r 60 -t 5m --stop-timeout 5 --host "http://${SVC}" --csv evidence/k8s-final-locust-500 --csv-full-history > evidence/k8s-final-locust-500.log 2>&1
date -Iseconds > evidence/k8s-final-end.txt
env GOMAXPROCS=1 ./load-linux -url "http://${SVC}/ingest" -rate 1050 -duration 300s -out evidence/k8s-load-1050.json | tee evidence/k8s-load-1050.log || true
wait "$HEALTH_PID" || true
date -Iseconds | tee evidence/k8s-tests-end.txt
kubectl -n highload get pods,hpa -o wide > evidence/k8s-after-full-tests.txt
kubectl -n highload get servicemonitor go-service
date -Iseconds > evidence/k8s-load-complete.txt
tail -15 evidence/k8s-final-locust-500.log
