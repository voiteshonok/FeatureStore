COMPOSE := docker compose -f infra/docker-compose.yml
# `up` does not enable profiles. `down` must, or those containers keep the network.
PROFILES := --profile baseline --profile sim --profile tools
KAFKA_BOOTSTRAP := localhost:9092
KAFKA_TOPICS := /opt/kafka/bin/kafka-topics.sh

.PHONY: up down logs ps topics secret lint typecheck test test-int test-e2e clean openapi docs-lint docs-build docs-mock pan-scan audit obs-up baseline-up backfill seed-log rebuild demo demo-up demo-burst demo-reset demo-check exp-k1k2 exp-k1k2-short exp-ladder exp-failure exp-failures-all exp-parity exp-rebuild exp-restart exp-alert-latency exp-final chaos-redis-stop chaos-redis-start chaos-redis-flush

up:
	$(COMPOSE) up -d --wait kafka postgres redis clickhouse
	$(MAKE) topics
	$(COMPOSE) up -d --wait ingestion features-worker features-offline features-api detection prometheus gateway dashboard

obs-up:
	$(COMPOSE) up -d --wait prometheus

baseline-up:
	$(COMPOSE) --profile baseline up -d --wait baseline-writer baseline-api

# One-shot history fill. Does not start with --profile sim.
# 3m at 200 TPS is 36,000 primary events: about 5 minutes at ~130 posts/s.
backfill:
	$(COMPOSE) --profile sim run --build --rm simulator \
		--backfill $(or $(BACKFILL),3m) \
		--tps $(or $(TPS),200) \
		--send-rate $(or $(SEND_RATE),2000) \
		--seed $(or $(SEED),42) \
		--run-id $(or $(RUN_ID),warm) \
		--url http://ingestion:8000

# Direct Kafka seed for K5 / large parity (bypasses HTTP ingestion).
# Default is a fast local fill; K5 uses EVENTS=1000000 HOURS=23.
seed-log:   ## EVENTS=100000 HOURS=1 SEED=42 RUN_ID=k5
	PYTHONPATH=tools uv run python -m seed_log \
		--events $(or $(EVENTS),100000) \
		--hours $(or $(HOURS),1) \
		--seed $(or $(SEED),42) \
		--run-id $(or $(RUN_ID),k5) \
		--bootstrap $(or $(BOOTSTRAP),localhost:29092) \
		--hmac-key $(or $(HMAC_KEY),secrets/hmac_key)

# Operator rebuild of the online Redis store from Kafka (ADR-024).
rebuild:   ## REBUILD_OUT=path/to/rebuild.json (optional)
	$(COMPOSE) stop features-worker
	$(COMPOSE) --profile tools run --rm features-rebuild --flush $(REBUILD_ARGS) | tee $(or $(REBUILD_OUT),/dev/null)
	$(COMPOSE) up -d --no-deps features-worker

# Live demo traffic with anomaly scenarios (card burst + bad merchants).
demo: up
	$(COMPOSE) --profile sim run --build --rm simulator \
		--tps 50 \
		--duration 5m \
		--seed 42 \
		--anomalies \
		--url http://ingestion:8000

# Thin wrappers for the preddefense demo script (docs/guides/demo.md).
demo-up: up
	@echo "stack up; dashboard http://localhost:8081"

demo-burst:
	$(COMPOSE) --profile sim run --rm simulator \
		burst --card-index $(or $(CARD),0) --count $(or $(COUNT),12) \
		--seed $(or $(SEED),42) --url http://ingestion:8000

demo-reset: chaos-redis-start
	@echo "Redis started; worker/api restarted"

demo-check:
	@bash docs/guides/scripts/demo-check.sh

# Diploma KPI table + charts from pinned packs (experiments/final/packs.yaml).
exp-final:
	PYTHONPATH=experiments uv run python -m final.build
	@echo "Optional: refresh pan-scan with the stand up:"
	@echo "  make pan-scan | tee experiments/results/final/pan-scan.txt"

# First K1/K2 + Redis memory pack → experiments/results/<date>-k1-k2/
# Default warm-up BACKFILL=30s (fast catch-up). Override BACKFILL=3m or 23h as needed.
exp-k1k2:
	set -a && . infra/.env && set +a && \
	PATH="$(HOME)/.local/bin:$(PATH)" PYTHONPATH=experiments/k1_k2 \
		uv run python experiments/k1_k2/run.py

exp-k1k2-short:
	set -a && . infra/.env && set +a && \
	PATH="$(HOME)/.local/bin:$(PATH)" MODE=short PYTHONPATH=experiments/k1_k2 \
		uv run python experiments/k1_k2/run.py

# Direct-only read ladder 20/50/100/200 × 2m → experiments/results/<date>-ladder/
exp-ladder:
	PATH="$(HOME)/.local/bin:$(PATH)" PYTHONPATH=experiments/k1_k2 \
		uv run python experiments/k1_k2/ladder.py

# T5.10 failure experiment. Fast defaults: 10s / 20s / 10s (~10 min for core matrix).
# Formal pack: DURATION=600 BASELINE_S=120 RECOVERY_S=180 make exp-failure C=redis F=stop
exp-failure:
	@test -n "$(C)" || (echo "set C=redis|clickhouse|kafka|online-writer" >&2; exit 1)
	@test -n "$(F)" || (echo "set F=stop|pause|delay" >&2; exit 1)
	set -a && . infra/.env && set +a && \
	PATH="$(HOME)/.local/bin:$(PATH)" PYTHONPATH=experiments \
		uv run python -m failures.run \
		--component "$(C)" --fault "$(F)" \
		--rps $(or $(RPS),50) \
		--duration $(or $(DURATION),20) \
		--baseline $(or $(BASELINE_S),10) \
		--recovery $(or $(RECOVERY_S),10) \
		--seed $(or $(SEED),42)

exp-failures-all:
	set -a && . infra/.env && set +a && \
	PATH="$(HOME)/.local/bin:$(PATH)" PYTHONPATH=experiments \
		uv run python -m failures.run --all --core \
		--rps $(or $(RPS),50) \
		--duration $(or $(DURATION),20) \
		--baseline $(or $(BASELINE_S),10) \
		--recovery $(or $(RECOVERY_S),10) \
		--seed $(or $(SEED),42)

# Online/offline stream-feature parity (K4 / ADR-005). Simulator must be stopped.
exp-parity:  ## SEED=42 CARDS=8000 MERCHANTS=2000 LABEL= THRESHOLD=0.999
	set -a && . infra/.env && set +a && \
	PYTHONPATH=experiments uv run python -m parity.run \
		--seed $(or $(SEED),42) \
		--cards $(or $(CARDS),8000) \
		--merchants $(or $(MERCHANTS),2000) \
		--threshold $(or $(THRESHOLD),0.999) \
		$(if $(LABEL),--label $(LABEL),)

# K5 rebuild → post-parity (US-4.3). Default seed 1M / 23h; SKIP_SEED=1 reuses stand.
exp-rebuild:  ## RUNS=3 EVENTS=1000000 SEED=42 SKIP_SEED= PARITY_TIMEOUT_S=3600
	set -a && . infra/.env && set +a && \
	PYTHONPATH=experiments uv run python -m rebuild.run \
		--runs $(or $(RUNS),3) \
		--events $(or $(EVENTS),1000000) \
		--seed $(or $(SEED),42) \
		--hours $(or $(HOURS),23) \
		--cards $(or $(CARDS),8000) \
		--merchants $(or $(MERCHANTS),2000) \
		--parity-timeout-s $(or $(PARITY_TIMEOUT_S),3600) \
		$(if $(filter 1,$(SKIP_SEED)),--skip-seed,) \
		$(if $(BOTTLENECK_NOTE),--bottleneck-note "$(BOTTLENECK_NOTE)",)

# NFR-3: event → operator SSE alert latency (idle + 200 TPS load).
exp-alert-latency:  ## REPEATS=20 SEED=42 TPS=200
	set -a && . infra/.env && set +a && \
	PYTHONPATH=experiments uv run python -m alert_latency.run \
		--repeats $(or $(REPEATS),20) \
		--seed $(or $(SEED),42) \
		--tps $(or $(TPS),200)

# NFR-5: kill -9 writers under simulator load; full counts + parity 100%.
exp-restart:  ## TARGET=online|offline|both TPS=200 DURATION=300 KILLS=3 INTERVAL=60 SEED=42
	@test -n "$(TARGET)" || (echo "set TARGET=online|offline|both" >&2; exit 1)
	set -a && . infra/.env && set +a && \
	PYTHONPATH=experiments uv run python -m restart.run \
		--target $(TARGET) \
		--tps $(or $(TPS),200) \
		--duration $(or $(DURATION),300) \
		--kills $(or $(KILLS),3) \
		--interval $(or $(INTERVAL),60) \
		--seed $(or $(SEED),42) \
		--cards $(or $(CARDS),2000) \
		--merchants $(or $(MERCHANTS),500) \
		$(if $(filter 1,$(SKIP_SETUP)),--skip-setup,)

down:
	$(COMPOSE) $(PROFILES) down

logs:
	$(COMPOSE) $(PROFILES) logs -f --tail=100

ps:
	$(COMPOSE) $(PROFILES) ps

topics:
	$(COMPOSE) exec -T kafka $(KAFKA_TOPICS) --bootstrap-server $(KAFKA_BOOTSTRAP) \
		--create --if-not-exists --topic transactions.raw --partitions 4 --replication-factor 1 \
		--config retention.ms=-1
	$(COMPOSE) exec -T kafka $(KAFKA_TOPICS) --bootstrap-server $(KAFKA_BOOTSTRAP) \
		--create --if-not-exists --topic features.updates --partitions 4 --replication-factor 1 \
		--config retention.ms=604800000

# ADR-009 / ADR-020: HMAC and JWT secrets, plus infra/.env passwords.
# Do not overwrite existing files.
secret:
	mkdir -p secrets
	test -f secrets/hmac_key || openssl rand -hex 32 > secrets/hmac_key
	test -f secrets/jwt_secret || openssl rand -hex 32 > secrets/jwt_secret
	if [ ! -f infra/.env ]; then \
		cp infra/.env.example infra/.env; \
		for key in REDIS_PASSWORD CLICKHOUSE_PASSWORD POSTGRES_PASSWORD \
			SVC_INGESTION_PASSWORD SVC_FEATURES_PASSWORD SVC_DETECTION_PASSWORD \
			SVC_GATEWAY_PASSWORD SVC_BASELINE_PASSWORD SVC_OFFLINE_PASSWORD \
			SVC_FEATURES_READ_PASSWORD; do \
			val=$$(openssl rand -hex 24); \
			if grep -q "^$$key=" infra/.env; then \
				sed -i "s|^$$key=.*|$$key=$$val|" infra/.env; \
			else \
				echo "$$key=$$val" >> infra/.env; \
			fi; \
		done; \
	fi

lint:
	uv run ruff check .

typecheck:
	uv run mypy .

test:
	uv run pytest -m "not integration and not e2e"

test-int:
	uv run pytest -m integration

test-e2e:
	# FLUSHALL suite is destructive; nightly runs it last with E2E_FLUSHALL_DOWN=1.
	uv run pytest -m e2e --no-cov --ignore=tests/e2e/test_zz_stage5_flushall.py

openapi:
	uv run python -c "from ingestion.app import export_openapi; export_openapi('docs/openapi/ingestion.json')"
	uv run python -c "from features.api import export_openapi; export_openapi('docs/openapi/features.json')"
	uv run python -c "from detection.api import export_openapi; export_openapi('docs/openapi/detection.json')"
	uv run python -c "from gateway.api import export_openapi; export_openapi('docs/openapi/gateway.json')"

docs-lint:
	npx --yes @redocly/cli lint docs/openapi/*.json
	npx --yes @stoplight/spectral-cli lint docs/asyncapi/*.yaml

docs-build:
	npx --yes @redocly/cli build-docs docs/openapi/gateway.json -o docs/site/index.html

docs-mock:
	npx --yes @stoplight/prism-cli mock docs/openapi/gateway.json -p 4010

pan-scan:
	set -a && . infra/.env && set +a && \
	CLICKHOUSE_USER=svc_offline \
	CLICKHOUSE_PASSWORD="$$SVC_OFFLINE_PASSWORD" \
	PYTHONPATH=tools uv run python -m pan_scan

audit:
	uv export --frozen --no-dev --no-emit-workspace -o /tmp/featurestore-reqs.txt
	uvx pip-audit -r /tmp/featurestore-reqs.txt

# Stage-5 degradation demo (T5.11). Dashboard shows Fallback mode within ~10 s.
chaos-redis-stop:
	$(COMPOSE) stop redis

chaos-redis-start:
	$(COMPOSE) start redis
	$(COMPOSE) up -d --no-deps features-worker features-api

chaos-redis-flush:
	set -a && . infra/.env && set +a && \
	$(COMPOSE) exec -T redis redis-cli -a "$$REDIS_PASSWORD" --no-auth-warning FLUSHALL

clean:
	$(COMPOSE) $(PROFILES) down -v

# AWS (docs/guides/deploy-aws.md). All of them run on the laptop.
AWS_PROFILE ?= featurestore

aws-params:   ## make aws-params ARGS="--set DOMAIN=fs.example.com --set GIT_REF=main"
	AWS_PROFILE=$(AWS_PROFILE) bash infra/aws/put-params.sh $(ARGS)

aws-provision:   ## BUDGET_EMAIL=me@example.com make aws-provision
	AWS_PROFILE=$(AWS_PROFILE) bash infra/aws/provision.sh

aws-deploy:   ## make aws-deploy TAG=v0.6.0
	@test -n "$(TAG)" || (echo "set TAG=<branch|tag|commit>" >&2; exit 1)
	AWS_PROFILE=$(AWS_PROFILE) bash infra/aws/remote-deploy.sh "$(TAG)"

aws-teardown:   ## make aws-teardown ARGS=--delete-backups
	AWS_PROFILE=$(AWS_PROFILE) bash infra/aws/teardown.sh $(ARGS)

# Local check of the prod override: self-signed certificate from Caddy's internal CA.
prod-local:
	DOMAIN=localhost docker compose -f infra/docker-compose.yml -f infra/compose.prod.yml up -d --wait
