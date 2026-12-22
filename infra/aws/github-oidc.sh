#!/usr/bin/env bash
# Let GitHub Actions deploy without stored AWS keys. Runs on the laptop; safe to re-run.
# Creates the GitHub OIDC provider and a role that only a job in the GitHub environment
# `production` of this repository can assume, and that can only run a deploy.
#
#   infra/aws/github-oidc.sh        # needs: aws profile featurestore, gh auth login
#
# GITHUB_SUB_PREFIX overrides the subject prefix. Repositories created after 2026-07-15
# have numeric ids in it: repo:<owner>@<owner id>/<repo>@<repo id>
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.sh
. "$SCRIPT_DIR/config.sh"
export AWS_PROFILE="${AWS_PROFILE:-featurestore}"

GITHUB_REPO="${GITHUB_REPO:-voiteshonok/FeatureStore}"
GITHUB_ENVIRONMENT="${GITHUB_ENVIRONMENT:-production}"
DEPLOY_ROLE_NAME="${DEPLOY_ROLE_NAME:-featurestore-github-deploy}"
ISSUER="token.actions.githubusercontent.com"

SUB_PREFIX="${GITHUB_SUB_PREFIX:-$(gh api "repos/$GITHUB_REPO/actions/oidc/customization/sub" \
  --jq '.sub_claim_prefix // empty')}"
[[ "$SUB_PREFIX" == repo:* ]] || die "no subject prefix from GitHub: set GITHUB_SUB_PREFIX"
SUBJECT="$SUB_PREFIX:environment:$GITHUB_ENVIRONMENT"

ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
PROVIDER_ARN="arn:aws:iam::$ACCOUNT_ID:oidc-provider/$ISSUER"
log "account $ACCOUNT_ID, trusted subject: $SUBJECT"

if aws iam get-open-id-connect-provider --open-id-connect-provider-arn "$PROVIDER_ARN" >/dev/null 2>&1; then
  log "OIDC provider exists"
else
  log "creating OIDC provider"
  aws iam create-open-id-connect-provider --url "https://$ISSUER" \
    --client-id-list sts.amazonaws.com >/dev/null
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

cat >"$TMP_DIR/trust.json" <<JSON
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Federated": "$PROVIDER_ARN" },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "$ISSUER:aud": "sts.amazonaws.com",
          "$ISSUER:sub": "$SUBJECT"
        }
      }
    }
  ]
}
JSON

# Only what remote-deploy.sh calls. The two "*" actions do not support resource scoping.
cat >"$TMP_DIR/policy.json" <<JSON
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FindInstanceAndReadResult",
      "Effect": "Allow",
      "Action": ["ec2:DescribeInstances", "ssm:GetCommandInvocation"],
      "Resource": "*"
    },
    {
      "Sid": "SetGitRef",
      "Effect": "Allow",
      "Action": "ssm:PutParameter",
      "Resource": "arn:aws:ssm:$AWS_REGION:$ACCOUNT_ID:parameter$PARAM_PREFIX/GIT_REF"
    },
    {
      "Sid": "RunShellDocument",
      "Effect": "Allow",
      "Action": "ssm:SendCommand",
      "Resource": "arn:aws:ssm:$AWS_REGION::document/AWS-RunShellScript"
    },
    {
      "Sid": "OnlyOnThisInstance",
      "Effect": "Allow",
      "Action": "ssm:SendCommand",
      "Resource": "arn:aws:ec2:$AWS_REGION:$ACCOUNT_ID:instance/*",
      "Condition": { "StringEquals": { "ssm:resourceTag/Name": "$INSTANCE_NAME" } }
    }
  ]
}
JSON

if aws iam get-role --role-name "$DEPLOY_ROLE_NAME" >/dev/null 2>&1; then
  log "role $DEPLOY_ROLE_NAME exists: updating trust policy"
  aws iam update-assume-role-policy --role-name "$DEPLOY_ROLE_NAME" \
    --policy-document "file://$TMP_DIR/trust.json"
else
  log "creating role $DEPLOY_ROLE_NAME"
  aws iam create-role --role-name "$DEPLOY_ROLE_NAME" \
    --assume-role-policy-document "file://$TMP_DIR/trust.json" \
    --tags "Key=Project,Value=$PROJECT_TAG" >/dev/null
fi
aws iam put-role-policy --role-name "$DEPLOY_ROLE_NAME" --policy-name featurestore-deploy \
  --policy-document "file://$TMP_DIR/policy.json"

log "GitHub -> Settings -> Environments -> $GITHUB_ENVIRONMENT -> variable AWS_DEPLOY_ROLE_ARN:"
echo "arn:aws:iam::$ACCOUNT_ID:role/$DEPLOY_ROLE_NAME"
