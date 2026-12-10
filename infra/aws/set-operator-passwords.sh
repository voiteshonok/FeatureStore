#!/usr/bin/env bash
# shellcheck disable=SC2016  # $POSTGRES_* expand inside the container
# Replace the demo passwords of the seeded dashboard operators (infra/postgres/20-seed.sql)
# with OPERATOR_*_PASSWORD from Parameter Store. Runs on the instance as root; deploy.sh
# calls it on every deploy, so Parameter Store stays the source of truth.
# Hashing matches the seed: pgcrypto crypt(..., gen_salt('bf')), checked by bcrypt in the gateway.
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.sh
. "$SCRIPT_DIR/config.sh"

[[ $EUID -eq 0 ]] || die "run as root"

set_one() { # set_one EMAIL PARAM_KEY
  local email="$1" key="$2" pw out
  if ! pw="$(aws ssm get-parameter --name "$PARAM_PREFIX/$key" --with-decryption \
    --query Parameter.Value --output text 2>/dev/null)"; then
    log "skip $email: $PARAM_PREFIX/$key not found"
    return 0
  fi
  # Restricted alphabet: the value is inlined into a psql \set below.
  [[ "$pw" =~ ^[A-Za-z0-9._~-]{12,}$ ]] || die "$key: use 12+ characters from [A-Za-z0-9._~-]"

  # SQL goes through stdin, so the password is not in any process argv.
  out="$("${COMPOSE[@]}" exec -T postgres sh -c \
    'psql -X -q -t -A -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<SQL
\set email '$email'
\set pw '$pw'
UPDATE ops.operators SET password_hash = crypt(:'pw', gen_salt('bf'))
WHERE email = :'email'
RETURNING 'updated';
SQL
  )"
  if grep -qx updated <<<"$out"; then
    log "password set: $email"
  else
    log "warning: operator $email not found"
  fi
}

set_one admin@featurestore.local OPERATOR_ADMIN_PASSWORD
set_one analyst@featurestore.local OPERATOR_ANALYST_PASSWORD
set_one viewer@featurestore.local OPERATOR_VIEWER_PASSWORD
