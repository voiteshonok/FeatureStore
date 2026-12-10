#!/usr/bin/env bash
# shellcheck disable=SC2013,SC2086,SC2116  # word lists are intentional
# Fill SSM Parameter Store under /featurestore/prod/. Runs on the laptop.
#
#   infra/aws/put-params.sh --set DOMAIN=fs.example.com --set GIT_REF=main   # first run
#   infra/aws/put-params.sh --set GIT_REF=v0.6.0       # change a plain value
#   infra/aws/put-params.sh --rotate JWT_SECRET        # new random secret
#   infra/aws/put-params.sh --dry-run                  # show the plan, write nothing
#
# Keys: everything in infra/.env.example (except IMAGE_TAG) plus the extra keys below.
# Secrets are generated and stored as SecureString (aws/ssm key); other keys are String
# with a prod default. A parameter that already exists is never overwritten, unless it
# is named in --set or --rotate. Values are never printed.
#
# Needs: AWS CLI v2, openssl, a profile with SSM write access (AWS_PROFILE, default
# featurestore). Works with the bash 3.2 that ships with macOS.
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
# shellcheck source=config.sh
. "$SCRIPT_DIR/config.sh"
export AWS_PROFILE="${AWS_PROFILE:-featurestore}"

ENV_EXAMPLE="$REPO_ROOT/infra/.env.example"

# Generated on first run, stored as SecureString.
SECRET_KEYS="REDIS_PASSWORD POSTGRES_PASSWORD CLICKHOUSE_PASSWORD
  SVC_INGESTION_PASSWORD SVC_FEATURES_PASSWORD SVC_DETECTION_PASSWORD
  SVC_GATEWAY_PASSWORD SVC_BASELINE_PASSWORD SVC_OFFLINE_PASSWORD
  SVC_FEATURES_READ_PASSWORD
  HMAC_KEY JWT_SECRET GATEWAY_API_KEYS
  OPERATOR_ADMIN_PASSWORD OPERATOR_ANALYST_PASSWORD OPERATOR_VIEWER_PASSWORD"

# Secrets that are safe to replace on a running stack. Database passwords are set once,
# when the volume is initialised; a new HMAC key changes every card token.
ROTATABLE_KEYS="JWT_SECRET GATEWAY_API_KEYS
  OPERATOR_ADMIN_PASSWORD OPERATOR_ANALYST_PASSWORD OPERATOR_VIEWER_PASSWORD"

# String keys that are not in .env.example.
EXTRA_KEYS="DOMAIN GIT_REF BACKUP_BUCKET SIM_TPS FEATURES_API_WORKERS
  RAW_RETENTION_MS UPDATES_RETENTION_MS"

# No default: the first run must pass them with --set.
REQUIRED_SET_KEYS="DOMAIN GIT_REF"

# deploy.sh sets it from `git describe`.
SKIP_KEYS="IMAGE_TAG"

usage() { awk 'NR > 2 && /^#/ { sub(/^# ?/, ""); print; next } NR > 2 { exit }' "${BASH_SOURCE[0]}"; }

has_word() { # has_word "<list>" WORD
  local w
  for w in $1; do [[ "$w" == "$2" ]] && return 0; done
  return 1
}

example_value() { sed -n "s/^$1=//p" "$ENV_EXAMPLE" | head -n 1; }

prod_default() {
  case "$1" in
    GATEWAY_COOKIE_SECURE) echo "true" ;;
    GATEWAY_RATE_LIMIT) echo "100/second" ;;
    SIM_TPS) echo "20" ;;
    FEATURES_API_WORKERS) echo "1" ;;
    RAW_RETENTION_MS) echo "259200000" ;;     # 3 days
    UPDATES_RETENTION_MS) echo "172800000" ;; # 2 days
    BACKUP_BUCKET) echo "featurestore-${ACCOUNT_ID}-backups" ;;
    DOMAIN | GIT_REF) echo "" ;;
    *) example_value "$1" ;;
  esac
}

gen_secret() {
  case "$1" in
    HMAC_KEY | JWT_SECRET) openssl rand -hex 32 ;; # 32 bytes as hex, ADR-009 / ADR-020
    GATEWAY_API_KEYS) printf 'scoring:%s' "$(openssl rand -hex 24)" ;;
    OPERATOR_*) openssl rand -base64 48 | LC_ALL=C tr -dc 'A-Za-z0-9' | cut -c1-20 ;;
    *) openssl rand -hex 24 ;; # hex: safe inside DATABASE_URL / REDIS_URL
  esac
}

# --- arguments ---------------------------------------------------------------

DRY_RUN=0
SET_KEYS=()
SET_VALUES=()
ROTATE=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --set)
      [[ $# -ge 2 && "$2" == *=* ]] || die "--set needs KEY=VALUE"
      k="${2%%=*}"
      v="${2#*=}"
      [[ "$k" =~ ^[A-Z0-9_]+$ ]] || die "bad key: $k"
      [[ -n "$v" ]] || die "--set $k: empty value"
      SET_KEYS+=("$k")
      SET_VALUES+=("$v")
      shift 2
      ;;
    --rotate)
      [[ $# -ge 2 ]] || die "--rotate needs KEY"
      has_word "$ROTATABLE_KEYS" "$2" || die "--rotate $2: allowed only for: $(echo $ROTATABLE_KEYS)"
      ROTATE="$ROTATE $2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *) die "unknown argument: $1 (see --help)" ;;
  esac
done

set_value() { # set_value KEY -> value given with --set, exit 1 if none
  local i
  for ((i = 0; i < ${#SET_KEYS[@]}; i++)); do
    if [[ "${SET_KEYS[$i]}" == "$1" ]]; then
      printf '%s' "${SET_VALUES[$i]}"
      return 0
    fi
  done
  return 1
}

for ((i = 0; i < ${#SET_KEYS[@]}; i++)); do
  case "${SET_KEYS[$i]}" in
    DOMAIN) [[ "${SET_VALUES[$i]}" =~ ^[a-z0-9.-]+\.[a-z]{2,}$ ]] || die "DOMAIN: host name only, no scheme or path" ;;
    GIT_REF) [[ "${SET_VALUES[$i]}" =~ ^[A-Za-z0-9._/-]+$ ]] || die "GIT_REF: branch, tag or commit" ;;
  esac
  if has_word "$SECRET_KEYS" "${SET_KEYS[$i]}" && ! has_word "$ROTATABLE_KEYS" "${SET_KEYS[$i]}"; then
    log "warning: ${SET_KEYS[$i]} is fixed once the data volumes exist; changing it breaks the running stack"
  fi
done

[[ -f "$ENV_EXAMPLE" ]] || die "not found: $ENV_EXAMPLE"
command -v aws >/dev/null || die "AWS CLI v2 is required"
command -v openssl >/dev/null || die "openssl is required"

# --- current state -----------------------------------------------------------

ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)" ||
  die "AWS credentials for profile '$AWS_PROFILE' do not work"
log "account $ACCOUNT_ID, region $AWS_REGION, prefix $PARAM_PREFIX"

EXISTING=" $(aws ssm get-parameters-by-path --path "$PARAM_PREFIX" --recursive \
  --query 'Parameters[].Name' --output text | tr '\t' ' ') "

exists() { [[ "$EXISTING" == *" $PARAM_PREFIX/$1 "* ]]; }

# Fail before writing anything if a required key has no value.
MISSING=""
for k in $REQUIRED_SET_KEYS; do
  set_value "$k" >/dev/null || exists "$k" || MISSING="$MISSING --set $k=..."
done
[[ -z "$MISSING" ]] || die "required keys have no value. Run again with:$MISSING"

# Ordered, unique key list.
ALL_KEYS=""
add_key() { has_word "$ALL_KEYS" "$1" || has_word "$SKIP_KEYS" "$1" || ALL_KEYS="$ALL_KEYS $1"; }
for k in $(sed -n 's/^\([A-Z0-9_]*\)=.*/\1/p' "$ENV_EXAMPLE"); do add_key "$k"; done
for k in $EXTRA_KEYS $SECRET_KEYS; do add_key "$k"; done
for k in ${SET_KEYS[@]+"${SET_KEYS[@]}"}; do add_key "$k"; done

# --- write -------------------------------------------------------------------

TMP_DIR="$(mktemp -d)"
chmod 700 "$TMP_DIR"
trap 'rm -rf "$TMP_DIR"' EXIT

put_param() { # put_param KEY VALUE TYPE overwrite|create
  local key="$1" value="$2" type="$3" mode="$4" file="$TMP_DIR/value" err
  # The value goes through a file so it never appears in argv or in shell history.
  printf '%s' "$value" >"$file"
  local args=(ssm put-parameter --name "$PARAM_PREFIX/$key" --type "$type"
    --value "file://$file" --tier Standard)
  [[ "$type" == "SecureString" ]] && args+=(--key-id alias/aws/ssm)
  if [[ "$mode" == "overwrite" ]]; then
    args+=(--overwrite)
  else
    args+=(--tags "Key=Project,Value=$PROJECT_TAG")
  fi
  if ! err="$(aws "${args[@]}" 2>&1 >/dev/null)"; then
    rm -f "$file"
    die "$key: $err"
  fi
  rm -f "$file"
}

printf '%-28s %-13s %s\n' KEY TYPE ACTION
for key in $ALL_KEYS; do
  if has_word "$SECRET_KEYS" "$key"; then type=SecureString; else type=String; fi
  value=""
  action=""
  mode=""

  if value="$(set_value "$key")"; then
    action="set"
    mode="overwrite"
  elif has_word "$ROTATE" "$key"; then
    value="$(gen_secret "$key")"
    action="rotated"
    mode="overwrite"
  elif exists "$key"; then
    action="kept"
  elif [[ "$type" == "SecureString" ]]; then
    value="$(gen_secret "$key")"
    action="generated"
    mode="create"
  else
    value="$(prod_default "$key")"
    if [[ -z "$value" ]]; then
      action="skipped: no default"
    else
      action="default"
      mode="create"
    fi
  fi

  if [[ -n "$mode" && "$DRY_RUN" -eq 0 ]]; then
    put_param "$key" "$value" "$type" "$mode"
  fi
  [[ "$DRY_RUN" -eq 1 && -n "$mode" ]] && action="$action (dry run)"
  printf '%-28s %-13s %s\n' "$key" "$type" "$action"
done

case " $ROTATE " in
  *" JWT_SECRET "* | *" GATEWAY_API_KEYS "* | *" OPERATOR_"*)
    log "rotated values take effect after the next deploy (make aws-deploy TAG=...)"
    ;;
esac
log "done"
