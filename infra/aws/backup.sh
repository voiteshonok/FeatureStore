#!/usr/bin/env bash
# shellcheck disable=SC2016  # $POSTGRES_* expand inside the container
# Dump Postgres to S3: s3://$BACKUP_BUCKET/postgres/<UTC time>.dump (pg_dump -Fc).
# Runs on the instance as root, daily from featurestore-backup.timer or by hand:
#   sudo systemctl start featurestore-backup.service
# The dump streams through a pipe: no temporary file on the disk.
# Kafka, Redis and ClickHouse are not backed up: they are rebuilt from transactions.raw
# (stage 6). baseline.* holds experiment data only, so its rows are skipped.
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.sh
. "$SCRIPT_DIR/config.sh"

[[ $EUID -eq 0 ]] || die "run as root"

bucket="$(env_get BACKUP_BUCKET)"
[[ -n "$bucket" ]] || die "BACKUP_BUCKET is not in infra/.env (run fetch-env.sh)"
key="postgres/$(date -u +%Y%m%dT%H%M%SZ).dump"

log "pg_dump -> s3://$bucket/$key"
if ! "${COMPOSE[@]}" exec -T postgres sh -c \
  'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc --exclude-table-data="baseline.*"' |
  aws s3 cp - "s3://$bucket/$key" --only-show-errors; then
  # A failed pg_dump still leaves a truncated object behind.
  aws s3 rm "s3://$bucket/$key" --only-show-errors || true
  die "backup failed"
fi

size="$(aws s3api head-object --bucket "$bucket" --key "$key" --query ContentLength --output text)"
[[ "$size" -gt 0 ]] || die "empty dump: s3://$bucket/$key"
log "ok: s3://$bucket/$key ($size bytes)"
