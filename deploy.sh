#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
for attempt in $(seq 1 40);do
 if kubectl get nodes --request-timeout=3s >/dev/null 2>&1;then break;fi
 sleep 3
done
mkdir -p evidence
exec > >(tee evidence/deploy-native.log) 2>&1
DOCKER_BUILDKIT=0 docker build -f Dockerfile.offline -t go-service:1.5 .
DOCKER_BUILDKIT=0 docker build -f cmd/load/Dockerfile.offline -t highload-load:1.2 .
kubectl create namespace highload --dry-run=client -o yaml | kubectl apply -f -
minikube addons enable metrics-server
kubectl -n kube-system set image deployment/metrics-server metrics-server=registry.k8s.io/metrics-server/metrics-server:v0.7.2
kubectl -n kube-system patch deployment metrics-server --type=json -p='[{"op":"replace","path":"/spec/template/spec/containers/0/imagePullPolicy","value":"IfNotPresent"}]'
kubectl apply -f k8s/ingress-nginx.yaml
kubectl -n ingress-nginx rollout status deployment/ingress-nginx-controller --timeout=5m
helm upgrade --install redis charts/redis-20.11.3.tgz -n highload -f k8s/redis-values.yaml --wait --timeout 5m
kubectl apply -f k8s/app.yaml
kubectl -n ingress-nginx patch configmap ingress-nginx-controller --type=merge -p '{"data":{"worker-processes":"1","upstream-keepalive-connections":"128","keep-alive-requests":"10000"}}'
helm upgrade --install monitoring charts/kube-prometheus-stack-69.8.2.tgz -n highload -f k8s/monitoring-values.yaml --wait --timeout 10m
kubectl apply -f k8s/monitoring.yaml
kubectl apply -f k8s/dashboards.json
kubectl -n highload rollout status deployment/go-service --timeout=5m
kubectl -n ingress-nginx rollout status deployment/ingress-nginx-controller --timeout=5m
kubectl -n highload get pods,hpa
