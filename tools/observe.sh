#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
pkill -f '^kubectl -n highload port-forward service/monitoring-' || true
for spec in 'monitoring-kube-prometheus-prometheus 19090:9090' 'monitoring-grafana 13000:80' 'monitoring-kube-prometheus-alertmanager 19093:9093';do
 set -- $spec
 nohup kubectl -n highload port-forward "service/$1" "$2" >/tmp/highload-observe-${1}.log 2>&1 </dev/null &
done
sleep 3
{
 echo '$ POST through Ingress'
 curl -isS -H 'Host: service.local' -H 'Content-Type: application/json' -X POST http://127.0.0.1:30080/ingest -d '{"timestamp":1796039000,"cpu":45,"rps":900}'
 echo;echo '$ GET /analyze through Ingress'
 curl -isS -H 'Host: service.local' http://127.0.0.1:30080/analyze
} > evidence/api.txt
curl -fsS http://127.0.0.1:19090/api/v1/targets > evidence/prometheus-targets.json
curl -fsS http://127.0.0.1:19093/api/v2/alerts > evidence/alerts.json
{
 echo 'Application scrape targets:'
 jq -r '.data.activeTargets[] | select(.labels.service=="go-service") | (.health + " " + .scrapeUrl)' evidence/prometheus-targets.json
 echo;echo 'Grafana health:'
 curl -fsS http://127.0.0.1:13000/api/health
 echo;echo;echo 'HighAnomalyRate alerts:'
 jq -r '.[] | select(.labels.alertname=="HighAnomalyRate") | (.labels.alertname+" state="+.status.state)' evidence/alerts.json
} > evidence/monitoring-summary.txt
cat evidence/monitoring-summary.txt
