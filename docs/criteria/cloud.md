# Criterion: Cloud

## Architecture Decision Record

### Status

Status: Accepted · Date: 2026-12-10 · Category: **Single-VM container deployment on AWS with managed configuration, storage and access**

### Context

The system is a Docker Compose stack of 12 long-running containers (Kafka,
Redis, ClickHouse, PostgreSQL, six Python services, the dashboard, Prometheus)
plus a TLS proxy and a traffic generator in production. Experts and the
pre-defense need a public HTTPS address that stays up for weeks, shows live
traffic, and can be rebuilt from the repository. Constraints:

- **Budget** of a student project: one bill, predictable, with alerts.
- **Fault-tolerance experiments** stop and kill single containers, so the
  production stack must stay the same Compose stack that is tested locally and
  in CI, not a different topology.
- **No secrets in the repository** and no long-lived credentials on the server.
- **Short timeline:** about four weeks between deployment and pre-defense.

### Decision

- **Compute:** one EC2 instance in `eu-north-1` (Stockholm) running the full
  Compose stack with a production override (`infra/compose.prod.yml`): Caddy for
  TLS, production memory limits, a 24/7 traffic generator.
- **Configuration and secrets:** AWS Systems Manager **Parameter Store**,
  `SecureString` encrypted with the AWS-managed KMS key; the instance reads them
  through its **IAM role** at deploy time. Nothing secret is in git or in images.
- **Backups:** daily `pg_dump` to **Amazon S3** (private, encrypted, 14-day
  lifecycle), restore script included.
- **Access and operations:** **Session Manager** for a shell and **Run Command**
  for deploys; no SSH key, port 22 closed.
- **Cost control:** **AWS Budgets** with e-mail alerts, `Project=featurestore`
  cost allocation tag on every resource, a teardown script.
- **Reproducibility:** shell scripts on top of the AWS CLI provision every
  resource (`infra/aws/provision.sh`), deploy any git ref (`deploy.sh`,
  `remote-deploy.sh`) and delete everything (`teardown.sh`).

### Alternatives considered

| Alternative | Pros | Cons | Why not chosen |
| --- | --- | --- | --- |
| Managed services for every store: MSK, ElastiCache, RDS, ClickHouse Cloud | Multi-AZ, patching, backups out of the box | Four separate bills, the smallest MSK cluster alone costs more than the whole VM; failure experiments (`docker pause`, `kill -9`) are impossible on managed services | Cost and experiment design |
| ECS Fargate | No VM to manage, per-task scaling | 12 task definitions, service discovery and EFS for state; per-vCPU pricing above one VM for an always-on stack | Effort and cost for the timeline |
| EKS / Kubernetes | Real orchestration, auto-scaling | Control plane billed hourly; manifests and storage classes for one node | Out of scope |
| Lightsail | Cheapest fixed price | No IAM instance roles; Parameter Store and Session Manager need extra wiring | IAM-based access to secrets is the point |
| SSH + `.env` copied by hand | Simplest | Secrets on a laptop and on disk, open port 22, no audit trail | Rejected on security |
| Terraform / CloudFormation | Declarative IaC, drift detection | Another tool and state file for 6 resources | Scripted AWS CLI is reproducible enough at this size; listed as next step |

### Consequences

Positive: the deployed stack is exactly the tested Compose stack; one command
rebuilds it from git; secrets never leave AWS except into a root-only file on the
instance; operating it needs no SSH key. Negative: one instance in one
Availability Zone is a single point of failure; there is no auto-scaling.
Neutral: the server builds images itself instead of pulling them from a
registry, so a deploy takes 2–3 minutes after code changes.

## Architecture

```mermaid
flowchart LR
  user([Expert / browser]) -- "HTTPS 443" --> dns["featurestore-vv.duckdns.org<br/>A → Elastic IP"]
  dns --> sg

  subgraph aws["AWS eu-north-1"]
    subgraph vpc["Default VPC"]
      sg["Security group featurestore-web<br/>inbound 80, 443 only"] --> ec2
      subgraph ec2["EC2 featurestore-prod · Ubuntu 24.04 · gp3 80 GB encrypted"]
        caddy["Caddy<br/>Let's Encrypt TLS"] --> dash["dashboard (nginx)"] --> gw["gateway"]
        caddy --> gw
        gw --> svc["features-api · detection · ingestion"]
        sim["simulator-live 20 ev/s"] --> svc
        svc --> stores[("Kafka · Redis · ClickHouse · PostgreSQL")]
      end
    end
    ssm["Systems Manager<br/>Parameter Store (SecureString)<br/>Session Manager · Run Command"]
    s3[("S3 featurestore-&lt;account&gt;-backups<br/>SSE-S3, lifecycle 14 d")]
    iam["IAM role featurestore-ec2<br/>least privilege"]
    budget["AWS Budgets<br/>monthly cost alerts"]
  end

  ec2 -. "instance role" .-> iam
  ec2 -- "GetParametersByPath /featurestore/prod" --> ssm
  ec2 -- "daily pg_dump" --> s3
  laptop([Developer laptop<br/>IAM user admin + MFA]) -- "put-params · provision · remote-deploy" --> ssm
  laptop -. "Session Manager shell" .-> ec2
```

## Deployed resources

| Resource | Name | Configuration | Purpose | Approx. cost / month |
| --- | --- | --- | --- | --- |
| EC2 instance | `featurestore-prod` | t3.xlarge (4 vCPU, 16 GB), Ubuntu 24.04, IMDSv2 only, no key pair, CPU credits unlimited | Runs the Compose stack | ~$126 |
| EBS volume | root of `featurestore-prod` | 80 GB gp3, encrypted, deleted with the instance | OS, images, volumes | ~$6.4 |
| Elastic IP | `featurestore-prod` | Associated with the instance | Stable address for DNS | ~$3.7 |
| Security group | `featurestore-web` | Inbound TCP 80, 443 from anywhere; no 22 | Firewall | free |
| IAM role + instance profile | `featurestore-ec2` | `AmazonSSMManagedInstanceCore` + inline `featurestore-app` | Instance identity | free |
| SSM parameters | `/featurestore/prod/*` (29) | Standard tier; passwords and keys `SecureString` (`alias/aws/ssm`) | Configuration and secrets | free |
| S3 bucket | `featurestore-<account-id>-backups` | Block all public access, SSE-S3, ACLs disabled, expire after 14 days | Postgres backups | < $0.1 |
| AWS Budget | `featurestore-monthly` | Monthly cost budget with e-mail alerts | Cost control | free |
| DNS | `featurestore-vv.duckdns.org` | A record → Elastic IP (DuckDNS, outside AWS) | Public name for TLS | free |

Total ≈ **$136 / month** on-demand. Prices are eu-north-1 on-demand rates at
the time of writing; the first month is covered by AWS Free Tier credits.
Every AWS resource carries the tag `Project=featurestore`.

## Managed services used

| Service | What it does here | Why managed |
| --- | --- | --- |
| **Systems Manager Parameter Store** | 29 parameters; secrets as `SecureString` encrypted with KMS; read by `infra/aws/fetch-env.sh` at deploy | No secrets in git or on a laptop; rotation without rebuilding images; access audited by IAM |
| **Amazon S3** | Daily Postgres dumps (`infra/aws/backup.sh`, systemd timer 03:00 UTC) | Durable storage outside the instance, survives instance loss |
| **Systems Manager Session Manager / Run Command** | Shell and deploys without SSH (`infra/aws/remote-deploy.sh`) | Port 22 closed, no key to leak, every session and command logged |
| **AWS KMS** (AWS-managed key `aws/ssm`) | Encrypts `SecureString` parameters | Key management without own key policy |
| **AWS Budgets** | Monthly cost budget with e-mail alerts on actual and forecasted spend | Cost guardrail |

## Configuration and secrets

- Source of truth: `/featurestore/prod/*` in Parameter Store, filled by
  `infra/aws/put-params.sh` from the keys of `infra/.env.example`. Passwords,
  `HMAC_KEY`, `JWT_SECRET`, `GATEWAY_API_KEYS` and operator passwords are
  generated once (`openssl rand`) and stored as `SecureString`; plain settings
  (`DOMAIN`, `GIT_REF`, `SIM_TPS`, retention, workers) as `String`. Values are
  never printed; database passwords and `HMAC_KEY` are refused for rotation
  because they are fixed when the volumes are initialised.
- On every deploy `fetch-env.sh` writes `infra/.env` (mode 0600, root) and
  `secrets/hmac_key`, `secrets/jwt_secret` (mode 0400, owned by the container
  user) and mounts the latter as Docker secrets.
- `set-operator-passwords.sh` replaces the seeded demo passwords of the dashboard
  operators with the values from Parameter Store on every deploy.
- The repository contains no credentials: `infra/.env` and `secrets/` are
  gitignored and dockerignored.

## Security

| Area | Measure |
| --- | --- |
| Account | Root user with MFA and unused; daily work through IAM user `admin` with MFA; no IAM Identity Center / Organizations |
| Instance identity | IAM role instead of access keys; inline policy limited to `ssm:GetParameter*` on `parameter/featurestore/prod*` and `s3:PutObject/GetObject/DeleteObject/ListBucket` on the backup bucket |
| Instance metadata | IMDSv2 required, hop limit 1: containers cannot reach the metadata service |
| Network | Security group opens only 80 (ACME challenge, redirect) and 443; no SSH; all stores and internal services bind to `127.0.0.1` or Docker networks |
| Transport | TLS by Caddy (Let's Encrypt, auto-renewal), HSTS, `Server` header removed; session cookie `Secure`, `HttpOnly` |
| Data at rest | EBS encrypted, S3 SSE-S3, Parameter Store KMS |
| Application | Default dashboard passwords replaced from Parameter Store; no fallback API key in production (`${GATEWAY_API_KEYS:?}`); PAN tokenised before Kafka |
| Operations | Shell and deploys only through Session Manager / Run Command, logged by AWS |

## Deployment and operations

Full step-by-step guide with console screens and commands:
[docs/guides/deploy-aws.md](../guides/deploy-aws.md). Summary:

```bash
# laptop, profile featurestore (IAM user admin)
bash infra/aws/put-params.sh --set DOMAIN=<domain> --set GIT_REF=main
BUDGET_EMAIL=<e-mail> bash infra/aws/provision.sh     # or the console steps in the guide
# DNS: A record <domain> -> Elastic IP; first boot runs user-data.sh -> deploy.sh

bash infra/aws/remote-deploy.sh <git-ref>             # later deploys via Run Command
bash infra/aws/teardown.sh                            # remove everything
```

`deploy.sh` (on the instance): check out the ref → `fetch-env.sh` → build images
→ start stores → create topics and set production retention → start all services
with `--wait` on healthchecks → set operator passwords → check DNS and
`https://<domain>/api/ready`.

## Reliability

| Mechanism | Detail |
| --- | --- |
| Automatic restart | `restart: unless-stopped` on every long-running container; Docker starts on boot, so the stack comes back after an instance reboot |
| Health-gated start | `depends_on: service_healthy`; `deploy.sh` waits for every healthcheck and fails loudly with the log tail |
| Backups | Daily `pg_dump` to S3, `Persistent=true` timer (runs after downtime), `restore.sh latest` |
| Data that is not backed up | Kafka, Redis, ClickHouse: rebuilt from the replayable Kafka log by design (`make rebuild`, [ADR-024](../adr/024-online-store-rebuild.md)); production retention 3 days for `transactions.raw` |
| Fault-tolerance tests | Component failure experiments (K3) run on the same Compose stack; see [ADR-023](../adr/023-fallback-serving.md) and the stage 5 results |

## Problems found during deployment

| Problem | Cause | Fix |
| --- | --- | --- |
| `fetch-env.sh` reported every parameter as missing | The AWS CLI snap on Ubuntu returned an empty result when its stdout was a file under `/run`; manual checks through a pipe worked | Read the CLI output through a pipe; pass `--region` explicitly and export `AWS_DEFAULT_REGION` |
| Domain unreachable after the first deploy | Elastic IP allocated and written to DNS but not associated with the instance | Associate the Elastic IP; `deploy.sh` now compares DNS with the instance's public IP and warns |
| Kafka intermittently `unhealthy` | The healthcheck runs `kafka-topics.sh`, a second JVM that inherited the broker's `KAFKA_HEAP_OPTS` inside a 1.5 GB limit and timed out | Healthcheck JVM with its own 128 MB heap, longer timeout, 2 GB limit |
| `features-api` workers restarted endlessly, no traceback | Uvicorn ≥ 0.30 kills a worker that does not answer its supervisor ping within 5 s; on a busy t3 the app import took longer | One worker in production (`FEATURES_API_WORKERS=1`), enough for 20 events/s |
| Dashboard login with seeded passwords failed | By design: deploy replaces demo passwords with the ones in Parameter Store | Documented in the guide |

## Requirements checklist (rubric: minimum)

| # | Requirement | Status | Evidence |
| --- | --- | --- | --- |
| 1 | At least one component deployed, public URL | ✅ | Full stack at `https://featurestore-vv.duckdns.org` |
| 2 | Documentation of all deployment steps and how to reproduce | ✅ | [deploy-aws.md](../guides/deploy-aws.md), `infra/aws/README.md`, this document |
| 3 | At least one managed cloud service | ✅ | Parameter Store, S3, Session Manager / Run Command, KMS, Budgets |
| 4 | Secrets stored with a cloud-native mechanism, none in the repository | ✅ | Parameter Store `SecureString`; Configuration and secrets |
| 5 | Git history; cloud architecture and all resources documented | ✅ | Architecture, Deployed resources |
| 6 | Consistently reachable; firewall / security groups configured | ✅ | Security group 80/443 only; restart policies; Elastic IP |
| 7 | No unnecessary paid resources | ✅ | One instance, one volume, one IP; budget alerts; `teardown.sh` |

### Penalty checks

| Issue | Status |
| --- | --- |
| Application not reachable via cloud URL | ✅ reachable over HTTPS |
| No managed cloud service | ✅ five used |
| Missing cloud setup description | ✅ this document and the guide |
| Credentials exposed in repository | ✅ none; `.env` and `secrets/` gitignored |
| Legacy or unsupported services | ✅ current services, Ubuntu 24.04 LTS, IMDSv2 |
| Application fails after restart or deployment | ✅ restart policies, health-gated deploy |
| Hardcoded local paths, no environment variables | ✅ all settings from Parameter Store → `.env` |
| Unnecessary resources | ✅ see Deployed resources |

## Maximum requirements

| Item | Status | Evidence |
| --- | --- | --- |
| Full stack in containers | ✅ | 14 containers under Compose with a production override |
| CI/CD | ⚠️ | CI on every push (`.github/workflows/ci.yml`, nightly `e2e.yml`); delivery is a one-command deploy (`remote-deploy.sh` via Run Command), not triggered from CI |
| At least two managed services | ✅ | Parameter Store, S3, Session Manager / Run Command, KMS, Budgets |
| Infrastructure as Code | ⚠️ | Scripted AWS CLI provisioning and teardown (`provision.sh`, `teardown.sh`); no Terraform / CloudFormation |
| Cloud-native monitoring and logging | ❌ | Monitoring is Prometheus inside the stack; no CloudWatch metrics or logs |
| Automated restarts / auto-scaling | ⚠️ | Automated restarts yes; no auto-scaling (single instance) |
| Fault-tolerance testing | ⚠️ | K3 component failures on the same stack locally; instance reboot recovery |
| IAM roles, least privilege, security documented | ✅ | Security |
| Cost considerations | ✅ | Deployed resources, budget, tags, teardown |
| Screenshots of the cloud environment with secrets hidden | ⚠️ | Not added yet |
| Scripts for full reproducibility | ✅ | `infra/aws/` |
| Screenshots of the cloud environment with secrets hidden | ✅ | ; [aws-resources](../assets/) |


## Evidence
| Screenshot | Shows |
| --- | --- |
| ![EC2](../assets/ec2.png) | Instance |
| ![IAM](../assets/iam.png) | Instance role with SSM core and inline least-privilege policy |
| ![Parameters](../assets/parameter-store.png) | Parameters as SecureString, values hidden |
| ![S3](../assets/s3.png) | Daily Postgres dumps |

## Known limitations

| Limitation | Impact | Potential solution |
| --- | --- | --- |
| Single instance, single AZ | Instance or AZ failure takes the stand down; recovery = `provision.sh` + `deploy.sh` (~15 min), Postgres from the last S3 dump | Multi-AZ with managed stores, or a standby instance |
| Images built on the server | Deploy depends on PyPI / npm availability; 2–3 min per deploy | Build in CI, push to Amazon ECR, pull on deploy |
| No cloud-native monitoring | Host-level metrics and logs only through Session Manager | CloudWatch agent for host metrics and container logs, alarms on instance status |
| No IaC tool | Drift between console and scripts is possible | Terraform module for the same resources |
| Deploy not triggered by CI | Manual step after merge | GitHub Actions job with OIDC role calling Run Command |
| DNS outside AWS (DuckDNS) | Depends on a free third-party service | Route 53 hosted zone with an own domain |
| Login rate limit counts proxy IPs | All users behind Caddy share one client address for login throttling | Uvicorn `--proxy-headers` with trusted proxy addresses |

## References

- [infra/aws/](../../infra/aws/) — scripts, [README](../../infra/aws/README.md)
- [infra/compose.prod.yml](../../infra/compose.prod.yml), [infra/Caddyfile](../../infra/Caddyfile)
- [docs/guides/deploy-aws.md](../guides/deploy-aws.md)
- [docs/criteria/containerization.md](containerization.md)
