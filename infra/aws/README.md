# infra/aws

Deploy of the whole Compose stack to one EC2 instance (eu-north-1). Step-by-step guide
with console screens: `docs/guides/deploy-aws.md`.

| File | Runs on | What it does |
| --- | --- | --- |
| `config.sh` | both | Shared names and settings; sourced by every script |
| `put-params.sh` | laptop | Fills `/featurestore/prod/*` in Parameter Store; generates secrets once |
| `provision.sh` | laptop | Bucket, IAM role, security group, instance, Elastic IP, budget |
| `remote-deploy.sh` | laptop, GitHub Actions | Sets `GIT_REF`, runs `deploy.sh` through Run Command, waits |
| `github-oidc.sh` | laptop | OIDC provider and the deploy role for GitHub Actions (`.github/workflows/deploy.yml`) |
| `teardown.sh` | laptop | Deletes what `provision.sh` created |
| `user-data.sh` | instance | First boot: Docker, AWS CLI, swap, clone, first deploy |
| `deploy.sh` | instance | Checkout, `fetch-env.sh`, build, start, topics, passwords, HTTPS check |
| `fetch-env.sh` | instance | Parameter Store -> `infra/.env` + `secrets/` |
| `set-operator-passwords.sh` | instance | Replaces the seeded demo passwords of the dashboard operators |
| `backup.sh`, `restore.sh` | instance | `pg_dump` to S3 and back |
| `featurestore-backup.{service,timer}` | instance | Daily backup at 03:00 UTC |

Also used: `infra/compose.prod.yml` (Caddy, prod limits, `simulator-live`) and `infra/Caddyfile`.

## First deploy

```bash
aws configure --profile featurestore     # IAM user, not root
make aws-params ARGS="--set DOMAIN=<your domain> --set GIT_REF=main"
BUDGET_EMAIL=<you@example.com> make aws-provision
# A record <your domain> -> the Elastic IP printed at the end; first boot takes 10-15 min
```

## Everyday

```bash
make aws-deploy TAG=v0.6.0                              # deploy a tag or branch
make aws-params ARGS="--rotate OPERATOR_VIEWER_PASSWORD" # then aws-deploy
aws ssm start-session --target <instance-id>            # shell, no SSH
aws ssm get-parameter --name /featurestore/prod/OPERATOR_ADMIN_PASSWORD \
  --with-decryption --query Parameter.Value --output text   # dashboard admin password
```

Database passwords and `HMAC_KEY` are fixed once the volumes exist: `put-params.sh`
refuses to rotate them.
