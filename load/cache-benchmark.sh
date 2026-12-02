set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/.."
chmod +x ./load-linux
POD_IP=$(kubectl -n highload get pods -l app=go-service --sort-by=.metadata.creationTimestamp -o jsonpath='{.items[0].status.podIP}')
mkdir -p evidence
echo "Native Minikube none; same Pod IP: $POD_IP; 3 pairs, 50 GET/s, 20 s each" > evidence/k8s-cache-method.txt
warm() {
 env GOMAXPROCS=1 ./load-linux -url "http://${POD_IP}:8080/ingest" -rate 100 -duration 1s -workers 4 >/dev/null
}
for run in 1 2 3;do
 for mode in $(if test "$run" = 2;then echo 'on off';else echo 'off on';fi);do
  warm
  sleep 1
  QUERY=''
  if test "$mode" = off;then QUERY='?cache=off';fi
  env GOMAXPROCS=1 ./load-linux -url "http://${POD_IP}:8080/analyze${QUERY}" -method GET -rate 50 -duration 20s -workers 8 | tee "evidence/k8s-cache-${mode}-${run}.log"
 done
done
