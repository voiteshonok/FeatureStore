# Deploy to AWS

How to deploy the whole stack to one EC2 instance in `eu-north-1`, operate it
and remove it. Architecture, resources and the reasoning behind them:
[docs/criteria/cloud.md](../criteria/cloud.md). Script reference:
[infra/aws/README.md](../../infra/aws/README.md).

Two ways to create the AWS resources give the same result: **scripted**
(`provision.sh`, one command) or **console** (step by step, below). Deploys and
operations are the same for both.

## Where each script runs

| Runs on | Scripts | Credentials |
| --- | --- | --- |
| Laptop | `put-params.sh`, `provision.sh`, `remote-deploy.sh`, `teardown.sh` | AWS CLI profile `featurestore` (IAM user) |
| Instance, as root | `deploy.sh`, `fetch-env.sh`, `backup.sh`, `restore.sh`, `set-operator-passwords.sh` | Instance role only; no `~/.aws` on the server |

## 1. Prerequisites

- AWS account on the **Paid** plan (the Free plan allows only small instance
  types). Do not join or create an AWS Organization or IAM Identity Center:
  that ends Free Tier credits.
- Root user with MFA, used only for billing settings. An IAM user (here `admin`)
  with `AdministratorAccess`, MFA and an access key for the CLI.
- Laptop: AWS CLI v2, the Session Manager plugin, `openssl`, `git`.
- A domain name you control (here a free DuckDNS subdomain).

```bash
aws configure --profile featurestore        # access key of the IAM user, region eu-north-1
aws sts get-caller-identity --profile featurestore
```

## 2. Cost guardrails

1. Billing and Cost Management → Budgets → Create budget → *Monthly cost budget*
   → name `featurestore-monthly`, amount about the expected monthly cost
   (~$150) → e-mail recipients.
2. Billing → Cost allocation tags → activate `Project`.

`provision.sh` can create the budget instead when `BUDGET_EMAIL` is set.

## 3. Configuration in Parameter Store

From the repository root on the laptop:

```bash
bash infra/aws/put-params.sh --set DOMAIN=featurestore-vv.duckdns.org --set GIT_REF=main
bash infra/aws/put-params.sh --dry-run        # review: KEY  TYPE  ACTION, never values
```

The script creates every key of `infra/.env.example` plus the production keys
under `/featurestore/prod/`: generated secrets as `SecureString`, plain
settings as `String` with production defaults (`SIM_TPS=20`,
`FEATURES_API_WORKERS=1`, Kafka retention 3 days / 2 days, `GATEWAY_COOKIE_SECURE=true`).
Existing parameters are never overwritten unless named in `--set` or `--rotate`.

## 4a. Create resources with the script

```bash
BUDGET_EMAIL=you@example.com bash infra/aws/provision.sh
```

Creates, or finds if they already exist: the S3 backup bucket, the IAM role and
instance profile, the security group, the instance with `user-data.sh`, the
Elastic IP. It prints the instance id and the Elastic IP at the end.

## 4b. Create resources in the console

Region **eu-north-1** for everything; tag every resource `Project=featurestore`.

**S3 bucket**
1. S3 → Create bucket → General purpose → name `featurestore-<account-id>-backups`.
2. ACLs disabled, **Block all public access** on, versioning off, default
   encryption SSE-S3 → Create.
3. Bucket → Management → Create lifecycle rule `expire-14d` → all objects →
   expire current versions after 14 days.

**IAM role**
1. IAM → Roles → Create role → AWS service → EC2.
2. Attach `AmazonSSMManagedInstanceCore` → name `featurestore-ec2` → Create.
3. Role → Add permissions → Create inline policy → JSON (replace `<ACCOUNT_ID>`)
   → name `featurestore-app`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow",
      "Action": ["ssm:GetParametersByPath", "ssm:GetParameter", "ssm:GetParameters"],
      "Resource": "arn:aws:ssm:eu-north-1:<ACCOUNT_ID>:parameter/featurestore/prod*" },
    { "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::featurestore-<ACCOUNT_ID>-backups/*" },
    { "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::featurestore-<ACCOUNT_ID>-backups" }
  ]
}
```

**Security group**
EC2 → Security Groups → Create → `featurestore-web` in the default VPC →
inbound **HTTP 80** and **HTTPS 443** from Anywhere-IPv4. No SSH.

**Elastic IP — before the instance**
EC2 → Elastic IPs → Allocate. Point the domain's A record at this address now
(DuckDNS: set *current ip* to the Elastic IP), so the certificate can be issued
during the first boot.

**Instance**
1. EC2 → Launch instances → name `featurestore-prod`.
2. AMI **Ubuntu Server 24.04 LTS** (x86), type **t3.xlarge**.
3. Key pair: *Proceed without a key pair*.
4. Network: default VPC, auto-assign public IP on, security group `featurestore-web`.
5. Storage: **80 GiB gp3, encrypted**.
6. Advanced details: IAM instance profile `featurestore-ec2`; metadata version
   **V2 only**; credit specification **Unlimited**; user data = contents of
   `infra/aws/user-data.sh`.
7. Launch, then **immediately** EC2 → Elastic IPs → Actions → Associate →
   `featurestore-prod`.

## 5. First boot

`user-data.sh` installs Docker Engine with the Compose plugin, the AWS CLI, git
and make, adds 4 GB swap, clones the repository to `/opt/featurestore` and runs
`deploy.sh`. It takes 10–15 minutes. Follow it:

```bash
aws ssm start-session --profile featurestore --target <instance-id>
sudo -i                                   # Session Manager starts as ssm-user in /usr/bin
tail -f /var/log/cloud-init-output.log
```

Check:

```bash
dig +short featurestore-vv.duckdns.org                         # = Elastic IP
curl -fsS https://featurestore-vv.duckdns.org/api/ready        # 200
curl -sI http://featurestore-vv.duckdns.org | head -1          # redirect to https
```

Dashboard logins: `admin@featurestore.local`, `analyst@…`, `viewer@…`. Passwords
are **not** the demo ones from the seed; read them from Parameter Store:

```bash
aws ssm get-parameter --profile featurestore --name /featurestore/prod/OPERATOR_VIEWER_PASSWORD \
  --with-decryption --query Parameter.Value --output text
```

## 6. Deploying a new version

**From GitHub:** merge a pull request `main` -> `release`. `.github/workflows/deploy.yml`
runs the full CI and, if it passes, deploys that commit. One-time setup:
`infra/aws/github-oidc.sh`, then the GitHub environment `production` (deployment branch
`release` only) with the variable `AWS_DEPLOY_ROLE_ARN`.
Rollback: Actions -> Deploy -> Run workflow -> branch `release`, `ref` = previous tag or
commit (skips CI). Database schema changes are not rolled back.

**From the laptop:**

```bash
bash infra/aws/remote-deploy.sh <branch|tag|commit>
```

Sets `GIT_REF` in Parameter Store, runs `deploy.sh` on the instance through Run
Command, waits and prints the output. Without the CLI: Systems Manager → Run
Command → `AWS-RunShellScript` → `bash /opt/featurestore/infra/aws/deploy.sh <ref>`
→ target `featurestore-prod`.

`deploy.sh` stops at the first failed step and prints the tail of
`/var/log/featurestore/deploy-<time>.log`.

## 7. Operations

| Task | Command (on the instance, after `sudo -i`, in `/opt/featurestore`) |
| --- | --- |
| Compose alias | `C="docker compose -f infra/docker-compose.yml -f infra/compose.prod.yml"` |
| Status | `$C ps` |
| Logs of one service | `$C logs --tail 100 -f <service>` |
| Backup now | `systemctl start featurestore-backup.service`; schedule: `systemctl list-timers \| grep featurestore` |
| Restore | `bash infra/aws/restore.sh latest` |
| Reset operator passwords from Parameter Store | `bash infra/aws/set-operator-passwords.sh` |
| Rotate a secret | laptop: `put-params.sh --rotate JWT_SECRET` (or `GATEWAY_API_KEYS`, `OPERATOR_*`), then deploy |
| Stop the whole stack | `$C down --remove-orphans` (both files; never `-v` unless the data should go) |
| Pause costs between evaluations | EC2 → Instance state → Stop; ~$10/month remains for the volume and the IP |

## 8. Teardown

```bash
bash infra/aws/teardown.sh                    # instance, Elastic IP, security group, IAM role
bash infra/aws/teardown.sh --delete-backups --delete-params   # everything
```

The next day, Billing → Bills should show no running EC2 charges.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `fetch-env.sh`: `missing in Parameter Store`, `read 0 parameters` | Wrong region or path, other credentials in `/root/.aws`, or an old script version | `aws sts get-caller-identity` must show `assumed-role/featurestore-ec2`; remove `/root/.aws`; `unset AWS_REGION PARAM_PREFIX` |
| `credentials for profile 'featurestore' do not work` on the instance | `put-params.sh` is a laptop script | Run it on the laptop |
| `deploy.sh` warns that the domain resolves elsewhere | Elastic IP not associated, or DNS points to another address | Associate the Elastic IP; update the A record |
| Caddy: `too many failed authorizations` | Let's Encrypt limit after DNS errors | Wait an hour; Caddy retries itself |
| `features-api`: `Child process died` in a loop | Uvicorn kills workers that start slower than 5 s | `FEATURES_API_WORKERS=1` (default in production) |
| Kafka `unhealthy` with health exit code `-1` | Healthcheck JVM too slow | Healthcheck in `compose.prod.yml` with its own small heap |
| `Network … is still in use` on `down` | `down` without the production file leaves `caddy`, `simulator-live` | Use both compose files, `--remove-orphans` |
| Login loops back to the login page | Opened over `http://` or by IP: the session cookie is `Secure` | Use `https://<domain>` |
