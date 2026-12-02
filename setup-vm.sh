#!/usr/bin/env bash
# Dedicated Ubuntu 24.04 lab VM. Downloads tools and base images on first use.
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive LC_ALL=C
test "$(id -u)" = 0 || { echo "Run sudo bash setup-vm.sh"; exit 1; }
mkdir -p /opt/highload-tools /root/highload-tmp
apt-get update -qq
apt-get -o DPkg::Lock::Timeout=120 install -y -qq docker.io golang-go gcc curl ca-certificates jq git conntrack socat containernetworking-plugins python3-locust
systemctl enable --now docker
cd /opt/highload-tools
curl -fL --connect-timeout 15 --retry 3 https://github.com/kubernetes/minikube/releases/download/v1.35.0/minikube-linux-amd64 -o /usr/local/bin/minikube
chmod +x /usr/local/bin/minikube
curl -fL --connect-timeout 15 --retry 3 https://dl.k8s.io/release/v1.32.0/bin/linux/amd64/kubectl -o /usr/local/bin/kubectl
chmod +x /usr/local/bin/kubectl
curl -fL --connect-timeout 15 --retry 3 https://get.helm.sh/helm-v3.17.3-linux-amd64.tar.gz -o helm.tar.gz
tar -xzf helm.tar.gz
install linux-amd64/helm /usr/local/bin/helm
curl -fL --connect-timeout 15 --retry 3 https://github.com/kubernetes-sigs/cri-tools/releases/download/v1.32.0/crictl-v1.32.0-linux-amd64.tar.gz -o crictl.tar.gz
tar -xzf crictl.tar.gz -C /usr/local/bin
curl -fL --connect-timeout 15 --retry 3 https://github.com/Mirantis/cri-dockerd/releases/download/v0.3.16/cri-dockerd-0.3.16.amd64.tgz -o cri-dockerd.tgz
tar -xzf cri-dockerd.tgz
install cri-dockerd/cri-dockerd /usr/local/bin/cri-dockerd
modprobe br_netfilter
echo br_netfilter > /etc/modules-load.d/highload-kubernetes.conf
printf '%s\n' 'net.bridge.bridge-nf-call-iptables=1' 'net.ipv4.ip_forward=1' > /etc/sysctl.d/99-highload-kubernetes.conf
sysctl -w net.bridge.bridge-nf-call-iptables=1 net.ipv4.ip_forward=1
swapoff -a
go version
docker version
minikube version
mkdir -p /opt/cni/bin
cp -a /usr/lib/cni/. /opt/cni/bin/
cat > /etc/systemd/system/cri-docker.service <<'EOF'
[Unit]
Description=CRI interface for Docker Engine
After=network-online.target docker.service
Wants=network-online.target
Requires=cri-docker.socket docker.service
[Service]
Type=notify
ExecStart=/usr/local/bin/cri-dockerd --container-runtime-endpoint fd:// --network-plugin=cni --cni-bin-dir=/opt/cni/bin --pod-infra-container-image=registry.k8s.io/pause:3.10
Restart=always
RestartSec=2
Delegate=yes
KillMode=process
[Install]
WantedBy=multi-user.target
EOF
cat > /etc/systemd/system/cri-docker.socket <<'EOF'
[Unit]
Description=CRI Docker API socket
PartOf=cri-docker.service
[Socket]
ListenStream=%t/cri-dockerd.sock
SocketMode=0660
SocketUser=root
SocketGroup=docker
[Install]
WantedBy=sockets.target
EOF
cat > /etc/crictl.yaml <<'EOF'
runtime-endpoint: unix:///var/run/cri-dockerd.sock
image-endpoint: unix:///var/run/cri-dockerd.sock
timeout: 10
debug: false
EOF
modprobe br_netfilter
echo br_netfilter > /etc/modules-load.d/highload-kubernetes.conf
sysctl -w net.bridge.bridge-nf-call-iptables=1 net.ipv4.ip_forward=1
swapoff -a
systemctl daemon-reload
systemctl enable --now cri-docker.socket cri-docker.service
mkdir -p /root/highload-tmp
export TMPDIR=/root/highload-tmp
minikube start --driver=none --container-runtime=docker --cri-socket=/var/run/cri-dockerd.sock --kubernetes-version=v1.32.0 --cni=bridge --install-addons=false --extra-config=kubelet.resolv-conf=/run/systemd/resolve/resolv.conf
kubectl get nodes -o wide
systemctl enable --now kubelet
