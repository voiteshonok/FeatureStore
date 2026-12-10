#!/usr/bin/env bash
# shellcheck disable=SC2016  # $POSTGRES_* expand inside the container
# Restore Postgres from a dump made by backup.sh. Runs on the instance as root.
#
#   sudo bash infra/aws/restore.sh latest
#   sudo bash infra/aws/restore.sh postgres/20261215T030000Z.dump --yes
#
# Stops the services that use Postgres, runs pg_restore --clean in one transaction,
# and starts them again (also on failure).
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.sh
. "$SCRIPT_DIR/config.sh"

[[ $EUID -eq 0 ]] || die "run as root"
key="${1:-}"
[[ -n "$key" ]] || die "usage: restore.sh <s3 key|latest> [--yes]"
yes="${2:-}"

bucket="$(env_get BACKUP_BUCKET)"
[[ -n "$bucket" ]] || die "BACKUP_BUCKET is not in infra/.env"

if [[ "$key" == "latest" ]]; then
  key="$(aws s3api list-objects-v2 --bucket "$bucket" --prefix postgres/ \
    --query 'sort_by(Contents, &Key)[-1].Key' --output text)"
  [[ -n "$key" && "$key" != "None" ]] || die "no dumps in s3://$bucket/postgres/"
fi
aws s3api head-object --bucket "$bucket" --key "$key" >/dev/null || die "not found: s3://$bucket/$key"

if [[ "$yes" != "--yes" ]]; then
  read -r -p "Replace the current Postgres data with s3://$bucket/$key? Type 'restore': " answer
  [[ "$answer" == "restore" ]] || die "cancelled"
fi

# Everything with a DATABASE_URL, plus the load generator.
SERVICES=(simulator-live gateway detection features-api ingestion)

log "stopping: ${SERVICES[*]}"
"${COMPOSE[@]}" stop "${SERVICES[@]}"
trap 'log "starting: ${SERVICES[*]}"; "${COMPOSE[@]}" up -d --wait "${SERVICES[@]}"' EXIT

log "pg_restore <- s3://$bucket/$key"
aws s3 cp "s3://$bucket/$key" - --only-show-errors |
  "${COMPOSE[@]}" exec -T postgres sh -c \
    'pg_restore -U "$POSTGRES_USER" -d "$POSTGRES_DB" --clean --if-exists --single-transaction --exit-on-error'
log "restored"
