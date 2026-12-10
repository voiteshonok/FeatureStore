#!/bin/bash
# EC2 user data for featurestore-prod. Runs once, as root, on the first boot.
# Log: /var/log/cloud-init-output.log (Session Manager: sudo tail -f /var/log/cloud-init-output.log)
#
# Installs Docker Engine + Compose plugin, AWS CLI, git and make, adds 4 GiB swap,
# clones the repo and runs deploy.sh. GIT_REF, DOMAIN and the secrets must already be
# in Parameter Store (put-params.sh).
# REPO_URL and APP_DIR repeat infra/aws/config.sh: the repo is not cloned yet here.
set -Eeuo pipefail

REPO_URL="https://github.com/voiteshonok/FeatureStore.git"
APP_DIR="/opt/featurestore"

export DEBIAN_FRONTEND=noninteractive
APT=(apt-get -y -q -o DPkg::Lock::Timeout=600) # unattended-upgrades holds the lock on first boot

echo "== swap"
if ! swapon --show=NAME --noheadings | grep -qx /swapfile; then
  fallocate -l 4G /swapfile
  chmod 600 /swapfile
  mkswap /swapfile
  swapon /swapfile
  grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' >>/etc/fstab
fi
echo 'vm.swappiness=10' >/etc/sysctl.d/99-featurestore.conf
sysctl -q --system

echo "== packages"
"${APT[@]}" update
"${APT[@]}" install ca-certificates curl git make

echo "== docker"
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
# shellcheck disable=SC1091
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
  >/etc/apt/sources.list.d/docker.list
"${APT[@]}" update
"${APT[@]}" install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
systemctl enable --now docker

echo "== aws cli"
snap wait system seed.loaded
snap list aws-cli >/dev/null 2>&1 || snap install aws-cli --classic
export PATH="$PATH:/snap/bin"
aws --version

echo "== repo"
[[ -d "$APP_DIR/.git" ]] || git clone --quiet "$REPO_URL" "$APP_DIR"

echo "== deploy"
if bash "$APP_DIR/infra/aws/deploy.sh"; then
  echo "== first deploy done"
else
  echo "== first deploy FAILED. Fix the cause, then: sudo bash $APP_DIR/infra/aws/deploy.sh"
fi
