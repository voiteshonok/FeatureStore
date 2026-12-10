# Shared settings for infra/aws/*.sh. Sourced, never executed.
# Every value can be overridden from the environment.
# shellcheck shell=bash
# shellcheck disable=SC2034  # used by the scripts that source this file

export AWS_REGION="${AWS_REGION:-eu-north-1}"

# Older CLI builds read only AWS_DEFAULT_REGION, and it overrides ~/.aws/config.
export AWS_DEFAULT_REGION="$AWS_REGION"

PARAM_PREFIX="${PARAM_PREFIX:-/featurestore/prod}"
PROJECT_TAG="${PROJECT_TAG:-featurestore}"

# Resource names (provision.sh, teardown.sh, remote-deploy.sh).
INSTANCE_NAME="${INSTANCE_NAME:-featurestore-prod}"
INSTANCE_TYPE="${INSTANCE_TYPE:-t3.xlarge}"
VOLUME_GB="${VOLUME_GB:-80}"
ROLE_NAME="${ROLE_NAME:-featurestore-ec2}"
INLINE_POLICY_NAME="${INLINE_POLICY_NAME:-featurestore-app}"
SG_NAME="${SG_NAME:-featurestore-web}"
BUDGET_NAME="${BUDGET_NAME:-featurestore-monthly}"

# Instance side. user-data.sh repeats REPO_URL and APP_DIR: keep them in sync.
REPO_URL="${REPO_URL:-https://github.com/voiteshonok/FeatureStore.git}"
APP_DIR="${APP_DIR:-/opt/featurestore}"
# uid of the `app` user in the service images; it must be able to read secrets/.
APP_UID=10001

COMPOSE=(docker compose -f "$APP_DIR/infra/docker-compose.yml" -f "$APP_DIR/infra/compose.prod.yml")

# The AWS CLI is a snap on the instance; systemd and Run Command do not add /snap/bin.
case ":$PATH:" in
  *:/snap/bin:*) ;;
  *) PATH="$PATH:/snap/bin" ;;
esac

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }
die() {
  log "ERROR: $*"
  exit 1
}

# Value of KEY in infra/.env (written by fetch-env.sh). Empty if absent.
env_get() { sed -n "s/^$1=//p" "$APP_DIR/infra/.env" 2>/dev/null | tail -n 1; }
