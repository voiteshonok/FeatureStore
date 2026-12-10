#!/usr/bin/env bash
# Create the AWS resources for featurestore-prod. Runs on the laptop; safe to re-run
# (each resource is looked up first and only created if absent).
#
#   infra/aws/put-params.sh --set DOMAIN=fs.example.com --set GIT_REF=main   # first
#   BUDGET_EMAIL=me@example.com infra/aws/provision.sh
#
# Creates: S3 backup bucket (private, SSE-S3, 14-day lifecycle), IAM role + instance
# profile (SSM core + inline least-privilege policy), security group (80/443 only),
# EC2 instance (Ubuntu 24.04, gp3 encrypted, IMDSv2 only, no key pair, user-data),
# Elastic IP, and a monthly cost budget if BUDGET_EMAIL is set.
# Everything is tagged Project=featurestore.
#
# Settings (env): INSTANCE_TYPE (t3.xlarge), VOLUME_GB (80), BUDGET_EMAIL, BUDGET_USD (150).
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.sh
. "$SCRIPT_DIR/config.sh"
export AWS_PROFILE="${AWS_PROFILE:-featurestore}"
BUDGET_USD="${BUDGET_USD:-150}"
BUDGET_EMAIL="${BUDGET_EMAIL:-}"

ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
BUCKET="featurestore-${ACCOUNT_ID}-backups"
TAG_SPEC="{Key=Project,Value=$PROJECT_TAG},{Key=Name,Value=$INSTANCE_NAME}"
log "account $ACCOUNT_ID, region $AWS_REGION"

aws ssm get-parameter --name "$PARAM_PREFIX/DOMAIN" >/dev/null 2>&1 ||
  die "$PARAM_PREFIX/DOMAIN is missing: run infra/aws/put-params.sh first"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

# --- S3 ----------------------------------------------------------------------

if aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  log "bucket $BUCKET exists"
else
  log "creating bucket $BUCKET"
  aws s3api create-bucket --bucket "$BUCKET" \
    --create-bucket-configuration "LocationConstraint=$AWS_REGION" >/dev/null
fi
aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET" --lifecycle-configuration \
  '{"Rules":[{"ID":"expire-14d","Status":"Enabled","Filter":{"Prefix":""},"Expiration":{"Days":14},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}}]}'
aws s3api put-bucket-tagging --bucket "$BUCKET" \
  --tagging "TagSet=[{Key=Project,Value=$PROJECT_TAG}]"

# --- IAM ---------------------------------------------------------------------

cat >"$TMP_DIR/trust.json" <<'JSON'
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Principal": { "Service": "ec2.amazonaws.com" }, "Action": "sts:AssumeRole" }
  ]
}
JSON

cat >"$TMP_DIR/app-policy.json" <<JSON
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadOwnParameters",
      "Effect": "Allow",
      "Action": ["ssm:GetParametersByPath", "ssm:GetParameter", "ssm:GetParameters"],
      "Resource": "arn:aws:ssm:${AWS_REGION}:${ACCOUNT_ID}:parameter${PARAM_PREFIX}*"
    },
    {
      "Sid": "WriteBackups",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::${BUCKET}/*"
    },
    {
      "Sid": "ListBackups",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::${BUCKET}"
    }
  ]
}
JSON

if aws iam get-role --role-name "$ROLE_NAME" >/dev/null 2>&1; then
  log "role $ROLE_NAME exists"
else
  log "creating role $ROLE_NAME"
  aws iam create-role --role-name "$ROLE_NAME" \
    --assume-role-policy-document "file://$TMP_DIR/trust.json" \
    --tags "Key=Project,Value=$PROJECT_TAG" >/dev/null
fi
aws iam attach-role-policy --role-name "$ROLE_NAME" \
  --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
aws iam put-role-policy --role-name "$ROLE_NAME" --policy-name "$INLINE_POLICY_NAME" \
  --policy-document "file://$TMP_DIR/app-policy.json"

if aws iam get-instance-profile --instance-profile-name "$ROLE_NAME" >/dev/null 2>&1; then
  log "instance profile $ROLE_NAME exists"
else
  log "creating instance profile $ROLE_NAME"
  aws iam create-instance-profile --instance-profile-name "$ROLE_NAME" >/dev/null
  aws iam add-role-to-instance-profile --instance-profile-name "$ROLE_NAME" --role-name "$ROLE_NAME"
  log "waiting 15 s for IAM propagation"
  sleep 15
fi

# --- security group ----------------------------------------------------------

VPC_ID="$(aws ec2 describe-vpcs --filters Name=is-default,Values=true \
  --query 'Vpcs[0].VpcId' --output text)"
[[ "$VPC_ID" != "None" ]] || die "no default VPC in $AWS_REGION"

SG_ID="$(aws ec2 describe-security-groups \
  --filters "Name=group-name,Values=$SG_NAME" "Name=vpc-id,Values=$VPC_ID" \
  --query 'SecurityGroups[0].GroupId' --output text)"
if [[ "$SG_ID" == "None" ]]; then
  log "creating security group $SG_NAME"
  SG_ID="$(aws ec2 create-security-group --group-name "$SG_NAME" \
    --description "FeatureStore: HTTP and HTTPS only" --vpc-id "$VPC_ID" \
    --tag-specifications "ResourceType=security-group,Tags=[{Key=Project,Value=$PROJECT_TAG}]" \
    --query GroupId --output text)"
  aws ec2 authorize-security-group-ingress --group-id "$SG_ID" --ip-permissions \
    'IpProtocol=tcp,FromPort=80,ToPort=80,IpRanges=[{CidrIp=0.0.0.0/0,Description=http-acme-redirect}]' \
    'IpProtocol=tcp,FromPort=443,ToPort=443,IpRanges=[{CidrIp=0.0.0.0/0,Description=https}]' \
    >/dev/null
else
  log "security group $SG_NAME exists ($SG_ID)"
fi

# --- EC2 ---------------------------------------------------------------------

INSTANCE_ID="$(aws ec2 describe-instances \
  --filters "Name=tag:Name,Values=$INSTANCE_NAME" \
  "Name=instance-state-name,Values=pending,running,stopping,stopped" \
  --query 'Reservations[].Instances[].InstanceId' --output text)"

if [[ -n "$INSTANCE_ID" ]]; then
  log "instance $INSTANCE_NAME exists ($INSTANCE_ID)"
else
  AMI_ID="$(aws ssm get-parameter \
    --name /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id \
    --query Parameter.Value --output text)"
  log "launching $INSTANCE_TYPE from $AMI_ID (Ubuntu 24.04)"
  credit_args=()
  [[ "$INSTANCE_TYPE" == t* ]] && credit_args=(--credit-specification CpuCredits=unlimited)
  INSTANCE_ID="$(aws ec2 run-instances \
    --image-id "$AMI_ID" \
    --instance-type "$INSTANCE_TYPE" \
    --iam-instance-profile "Name=$ROLE_NAME" \
    --security-group-ids "$SG_ID" \
    --metadata-options HttpTokens=required,HttpEndpoint=enabled,HttpPutResponseHopLimit=1 \
    --block-device-mappings "[{\"DeviceName\":\"/dev/sda1\",\"Ebs\":{\"VolumeSize\":$VOLUME_GB,\"VolumeType\":\"gp3\",\"Encrypted\":true,\"DeleteOnTermination\":true}}]" \
    --user-data "file://$SCRIPT_DIR/user-data.sh" \
    --tag-specifications "ResourceType=instance,Tags=[$TAG_SPEC]" "ResourceType=volume,Tags=[$TAG_SPEC]" \
    ${credit_args[@]+"${credit_args[@]}"} \
    --query 'Instances[0].InstanceId' --output text)"
  log "waiting for $INSTANCE_ID to run"
  aws ec2 wait instance-running --instance-ids "$INSTANCE_ID"
fi

# --- Elastic IP --------------------------------------------------------------

ALLOC_ID="$(aws ec2 describe-addresses --filters "Name=tag:Name,Values=$INSTANCE_NAME" \
  --query 'Addresses[0].AllocationId' --output text)"
if [[ "$ALLOC_ID" == "None" ]]; then
  log "allocating Elastic IP"
  ALLOC_ID="$(aws ec2 allocate-address --domain vpc \
    --tag-specifications "ResourceType=elastic-ip,Tags=[$TAG_SPEC]" \
    --query AllocationId --output text)"
fi
aws ec2 associate-address --instance-id "$INSTANCE_ID" --allocation-id "$ALLOC_ID" \
  --allow-reassociation >/dev/null
PUBLIC_IP="$(aws ec2 describe-addresses --allocation-ids "$ALLOC_ID" \
  --query 'Addresses[0].PublicIp' --output text)"

# --- budget ------------------------------------------------------------------

if [[ -n "$BUDGET_EMAIL" ]]; then
  if aws budgets describe-budget --account-id "$ACCOUNT_ID" --budget-name "$BUDGET_NAME" >/dev/null 2>&1; then
    log "budget $BUDGET_NAME exists"
  else
    log "creating budget $BUDGET_NAME: \$$BUDGET_USD/month, alerts to $BUDGET_EMAIL"
    notif() { # notif ACTUAL|FORECASTED THRESHOLD
      printf '{"Notification":{"NotificationType":"%s","ComparisonOperator":"GREATER_THAN","Threshold":%s,"ThresholdType":"PERCENTAGE"},"Subscribers":[{"SubscriptionType":"EMAIL","Address":"%s"}]}' \
        "$1" "$2" "$BUDGET_EMAIL"
    }
    aws budgets create-budget --account-id "$ACCOUNT_ID" \
      --budget "{\"BudgetName\":\"$BUDGET_NAME\",\"BudgetLimit\":{\"Amount\":\"$BUDGET_USD\",\"Unit\":\"USD\"},\"TimeUnit\":\"MONTHLY\",\"BudgetType\":\"COST\"}" \
      --notifications-with-subscribers "[$(notif ACTUAL 50),$(notif ACTUAL 80),$(notif FORECASTED 100)]"
  fi
else
  log "BUDGET_EMAIL not set: skipping the budget (create it in the console, CL7)"
fi

DOMAIN="$(aws ssm get-parameter --name "$PARAM_PREFIX/DOMAIN" --query Parameter.Value --output text)"
cat <<EOF

Instance:   $INSTANCE_ID ($INSTANCE_TYPE)
Elastic IP: $PUBLIC_IP
Bucket:     s3://$BUCKET

Next:
  1. DNS: A record $DOMAIN -> $PUBLIC_IP
  2. First boot takes 10-15 min. Follow it:
       aws ssm start-session --target $INSTANCE_ID
       sudo tail -f /var/log/cloud-init-output.log
  3. https://$DOMAIN
EOF
