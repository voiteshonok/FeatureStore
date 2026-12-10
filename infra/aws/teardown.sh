#!/usr/bin/env bash
# Delete what provision.sh created. Runs on the laptop.
#
#   infra/aws/teardown.sh                    # instance, Elastic IP, security group, IAM role
#   infra/aws/teardown.sh --delete-backups   # + the S3 bucket with all dumps
#   infra/aws/teardown.sh --delete-params    # + every parameter under /featurestore/prod
#
# Data volumes go with the instance (DeleteOnTermination). The budget is free and stays.
# Recreating params after --delete-params generates new passwords: only do it together
# with deleting the instance.
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.sh
. "$SCRIPT_DIR/config.sh"
export AWS_PROFILE="${AWS_PROFILE:-featurestore}"

DELETE_BACKUPS=0
DELETE_PARAMS=0
YES=0
for arg in "$@"; do
  case "$arg" in
    --delete-backups) DELETE_BACKUPS=1 ;;
    --delete-params) DELETE_PARAMS=1 ;;
    --yes) YES=1 ;;
    *) die "unknown argument: $arg" ;;
  esac
done

ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
BUCKET="featurestore-${ACCOUNT_ID}-backups"

if [[ $YES -ne 1 ]]; then
  echo "Account $ACCOUNT_ID, region $AWS_REGION. This deletes $INSTANCE_NAME and its data."
  [[ $DELETE_BACKUPS -eq 1 ]] && echo "Also deletes s3://$BUCKET and every dump in it."
  [[ $DELETE_PARAMS -eq 1 ]] && echo "Also deletes every parameter under $PARAM_PREFIX."
  read -r -p "Type the instance name to continue: " answer
  [[ "$answer" == "$INSTANCE_NAME" ]] || die "cancelled"
fi

INSTANCE_IDS="$(aws ec2 describe-instances \
  --filters "Name=tag:Name,Values=$INSTANCE_NAME" \
  "Name=instance-state-name,Values=pending,running,stopping,stopped" \
  --query 'Reservations[].Instances[].InstanceId' --output text)"
if [[ -n "$INSTANCE_IDS" ]]; then
  log "terminating $INSTANCE_IDS"
  # shellcheck disable=SC2086
  aws ec2 terminate-instances --instance-ids $INSTANCE_IDS >/dev/null
  # shellcheck disable=SC2086
  aws ec2 wait instance-terminated --instance-ids $INSTANCE_IDS
fi

for alloc in $(aws ec2 describe-addresses --filters "Name=tag:Name,Values=$INSTANCE_NAME" \
  --query 'Addresses[].AllocationId' --output text); do
  log "releasing Elastic IP $alloc"
  aws ec2 release-address --allocation-id "$alloc"
done

SG_ID="$(aws ec2 describe-security-groups --filters "Name=group-name,Values=$SG_NAME" \
  --query 'SecurityGroups[0].GroupId' --output text)"
if [[ "$SG_ID" != "None" ]]; then
  log "deleting security group $SG_ID"
  # The network interface of a terminated instance can take a moment to go.
  for _ in 1 2 3 4 5 6; do
    aws ec2 delete-security-group --group-id "$SG_ID" 2>/dev/null && break
    sleep 10
  done
fi

if aws iam get-role --role-name "$ROLE_NAME" >/dev/null 2>&1; then
  log "deleting IAM role and instance profile $ROLE_NAME"
  aws iam remove-role-from-instance-profile --instance-profile-name "$ROLE_NAME" \
    --role-name "$ROLE_NAME" 2>/dev/null || true
  aws iam delete-instance-profile --instance-profile-name "$ROLE_NAME" 2>/dev/null || true
  aws iam delete-role-policy --role-name "$ROLE_NAME" --policy-name "$INLINE_POLICY_NAME" 2>/dev/null || true
  aws iam detach-role-policy --role-name "$ROLE_NAME" \
    --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore 2>/dev/null || true
  aws iam delete-role --role-name "$ROLE_NAME"
fi

if [[ $DELETE_BACKUPS -eq 1 ]] && aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  log "deleting s3://$BUCKET"
  aws s3 rb "s3://$BUCKET" --force >/dev/null
fi

if [[ $DELETE_PARAMS -eq 1 ]]; then
  names="$(aws ssm get-parameters-by-path --path "$PARAM_PREFIX" --recursive \
    --query 'Parameters[].Name' --output text)"
  # shellcheck disable=SC2086
  set -- $names
  while [[ $# -gt 0 ]]; do
    batch=("${@:1:10}") # delete-parameters takes at most 10 names
    aws ssm delete-parameters --names "${batch[@]}" >/dev/null
    shift "${#batch[@]}"
  done
  log "deleted parameters under $PARAM_PREFIX"
fi

log "done. Check Billing > Bills next day: only S3/params (if kept) should remain."
