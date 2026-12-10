#!/usr/bin/env bash
# Deploy a git ref on the instance. Runs as root: from user-data on the first boot,
# then from Run Command (remote-deploy.sh) or a Session Manager shell.
#
#   sudo bash /opt/featurestore/infra/aws/deploy.sh            # ref from GIT_REF in Parameter Store
#   sudo bash /opt/featurestore/infra/aws/deploy.sh v0.6.0     # explicit branch, tag or commit
#
# Stage 1 checks out the ref, then hands over to deploy.sh from that commit (stage 2),
# so a deploy always runs the script version it deploys.
# Stage 2: fetch-env -> systemd units -> build -> data services -> topics + retention
# -> all services -> operator passwords -> HTTPS check -> prune.
# Long command output goes to /var/log/featurestore/deploy-*.log; on failure the tail
# of that log is printed.
set -Eeuo pipefail

main() {
  local script_dir
  script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  # shellcheck source=config.sh
  . "$script_dir/config.sh"

  [[ $EUID -eq 0 ]] || die "run as root: sudo bash $0 $*"
  mkdir -p /var/log/featurestore /var/lib/featurestore
  exec 9>/var/lock/featurestore-deploy.lock
  flock -n 9 || die "another deploy is running"
  cd "$APP_DIR"

  if [[ "${1:-}" != "--checked-out" ]]; then
    checkout "${1:-}"
    exec bash "$APP_DIR/infra/aws/deploy.sh" --checked-out
  fi

  LOG="/var/log/featurestore/deploy-$(date -u +%Y%m%dT%H%M%SZ).log"
  IMAGE_TAG="$(git describe --tags --always --dirty)"
  export IMAGE_TAG
  log "deploying $IMAGE_TAG ($(git rev-parse --short HEAD)); log: $LOG"

  bash "$APP_DIR/infra/aws/fetch-env.sh"
  install_units

  step "compose config" "${COMPOSE[@]}" config --quiet
  step "build images" "${COMPOSE[@]}" build
  step "start kafka, postgres, redis, clickhouse" \
    "${COMPOSE[@]}" up -d --wait kafka postgres redis clickhouse
  step "create topics" make -C "$APP_DIR" topics
  set_retention
  step "start all services" "${COMPOSE[@]}" up -d --wait --remove-orphans
  bash "$APP_DIR/infra/aws/set-operator-passwords.sh"

  check_dns
  check_https

  docker image prune -f >>"$LOG" 2>&1 || true
  docker builder prune -f --filter until=168h >>"$LOG" 2>&1 || true
  # shellcheck disable=SC2012
  ls -1t /var/log/featurestore/deploy-*.log 2>/dev/null | tail -n +21 | xargs -r rm -f

  printf '%s %s %s\n' "$(date -u +%FT%TZ)" "$(git rev-parse HEAD)" "$IMAGE_TAG" \
    >>/var/lib/featurestore/deploys
  log "deployed $IMAGE_TAG: https://$(env_get DOMAIN)"
}

checkout() {
  local ref="$1" commit
  if [[ -z "$ref" ]]; then
    ref="$(aws ssm get-parameter --name "$PARAM_PREFIX/GIT_REF" \
      --query Parameter.Value --output text)" || die "cannot read $PARAM_PREFIX/GIT_REF"
  fi
  [[ "$ref" =~ ^[A-Za-z0-9._/-]+$ ]] || die "bad git ref: $ref"

  git fetch --quiet --force --prune --tags origin '+refs/heads/*:refs/remotes/origin/*'
  if commit="$(git rev-parse -q --verify "refs/remotes/origin/$ref^{commit}")"; then :
  elif commit="$(git rev-parse -q --verify "refs/tags/$ref^{commit}")"; then :
  elif commit="$(git rev-parse -q --verify "$ref^{commit}")"; then :
  else die "unknown git ref: $ref"; fi

  # --force: the server has no local edits to keep. infra/.env and secrets/ are untracked.
  git checkout --quiet --force --detach "$commit"
  log "checked out $ref -> $(git rev-parse --short HEAD)"
}

step() { # step "<name>" cmd...
  local name="$1"
  shift
  log "$name"
  printf '\n### %s: %s\n' "$(date -u +%T)" "$name" >>"$LOG"
  if ! "$@" >>"$LOG" 2>&1; then
    tail -n 80 "$LOG" >&2
    die "$name failed (full log: $LOG)"
  fi
}

install_units() {
  local unit changed=0
  for unit in featurestore-backup.service featurestore-backup.timer; do
    if ! cmp -s "$APP_DIR/infra/aws/$unit" "/etc/systemd/system/$unit"; then
      install -m 0644 "$APP_DIR/infra/aws/$unit" "/etc/systemd/system/$unit"
      changed=1
    fi
  done
  if [[ $changed -eq 1 ]]; then
    systemctl daemon-reload
    log "systemd units updated"
  fi
  systemctl enable --now featurestore-backup.timer >/dev/null 2>&1
}

# `make topics` creates missing topics only; existing ones keep their retention,
# so the prod values are applied explicitly on every deploy.
set_retention() {
  local topic ms
  for topic in transactions.raw features.updates; do
    case "$topic" in
      transactions.raw) ms="$(env_get RAW_RETENTION_MS)" ;;
      features.updates) ms="$(env_get UPDATES_RETENTION_MS)" ;;
    esac
    [[ -n "$ms" ]] || continue
    step "retention.ms=$ms on $topic" "${COMPOSE[@]}" exec -T kafka \
      /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter \
      --entity-type topics --entity-name "$topic" --add-config "retention.ms=$ms"
  done
}

check_dns() {
  local domain token public resolved
  domain="$(env_get DOMAIN)"
  token="$(curl -fsS -X PUT http://169.254.169.254/latest/api/token \
    -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null)" || return 0
  public="$(curl -fsS -H "X-aws-ec2-metadata-token: $token" \
    http://169.254.169.254/latest/meta-data/public-ipv4 2>/dev/null)" || return 0
  resolved="$(getent ahostsv4 "$domain" | awk 'NR==1 {print $1}')"
  if [[ "$resolved" != "$public" ]]; then
    log "warning: $domain resolves to '${resolved:-nothing}', this instance is $public." \
      "Caddy cannot get a certificate until the A record points here."
  fi
}

check_https() {
  local domain
  domain="$(env_get DOMAIN)"
  log "checking https://$domain/api/ready (the first certificate can take a minute)"
  if ! curl -fsS -o /dev/null --retry 24 --retry-delay 5 --retry-all-errors --max-time 10 \
    "https://$domain/api/ready"; then
    "${COMPOSE[@]}" ps >&2 || true
    "${COMPOSE[@]}" logs --tail 30 caddy >&2 || true
    die "the stack is up but https://$domain/api/ready does not answer: check DNS and port 80/443"
  fi
}

main "$@"
