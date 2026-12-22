#!/usr/bin/env bash
# Deploy a git ref to featurestore-prod from the laptop or GitHub Actions, without SSH:
# sets GIT_REF in Parameter Store, runs deploy.sh through SSM Run Command, waits,
# prints the output and exits with the deploy's exit code.
#
#   infra/aws/remote-deploy.sh v0.6.0      # or: make aws-deploy TAG=v0.6.0
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.sh
. "$SCRIPT_DIR/config.sh"
# Laptop: named profile. CI: temporary OIDC credentials are already in the environment,
# and a profile that does not exist on the runner would make every aws call fail.
if [[ -z "${AWS_ACCESS_KEY_ID:-}" ]]; then
  export AWS_PROFILE="${AWS_PROFILE:-featurestore}"
fi

REF="${1:-}"
[[ -n "$REF" ]] || die "usage: remote-deploy.sh <branch|tag|commit>"
[[ "$REF" =~ ^[A-Za-z0-9._/-]+$ ]] || die "bad git ref: $REF"

INSTANCE_ID="$(aws ec2 describe-instances \
  --filters "Name=tag:Name,Values=$INSTANCE_NAME" "Name=instance-state-name,Values=running" \
  --query 'Reservations[].Instances[].InstanceId' --output text)"
[[ -n "$INSTANCE_ID" ]] || die "no running instance named $INSTANCE_NAME"
[[ "$INSTANCE_ID" != *[[:space:]]* ]] || die "several instances named $INSTANCE_NAME: $INSTANCE_ID"

aws ssm put-parameter --name "$PARAM_PREFIX/GIT_REF" --type String --value "$REF" \
  --overwrite >/dev/null
log "GIT_REF=$REF; running deploy.sh on $INSTANCE_ID"

COMMAND_ID="$(aws ssm send-command \
  --instance-ids "$INSTANCE_ID" \
  --document-name AWS-RunShellScript \
  --comment "featurestore deploy $REF" \
  --parameters "{\"commands\":[\"bash $APP_DIR/infra/aws/deploy.sh $REF\"],\"executionTimeout\":[\"3600\"]}" \
  --timeout-seconds 600 \
  --query Command.CommandId --output text)"
log "command $COMMAND_ID (Systems Manager > Run Command > Command history)"

deadline=$(($(date +%s) + 3900))
while :; do
  status="$(aws ssm get-command-invocation --command-id "$COMMAND_ID" --instance-id "$INSTANCE_ID" \
    --query Status --output text 2>/dev/null || echo Pending)"
  case "$status" in
    Pending | InProgress | Delayed) ;;
    *) break ;;
  esac
  [[ $(date +%s) -lt $deadline ]] || die "still $status after 65 min"
  sleep 10
done

# Run Command keeps at most 24,000 characters of output; deploy.sh prints only step
# names and, on failure, the tail of its log.
aws ssm get-command-invocation --command-id "$COMMAND_ID" --instance-id "$INSTANCE_ID" \
  --query '[StandardOutputContent, StandardErrorContent]' --output text

[[ "$status" == "Success" ]] || die "deploy $REF: $status"
log "deploy $REF: Success"
