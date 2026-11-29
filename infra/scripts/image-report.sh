#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

COMPOSE="docker compose -f infra/docker-compose.yml"
BUILD_SERVICES=(
  ingestion
  features-worker
  features-offline
  features-api
  detection
  gateway
  dashboard
  baseline-writer
  baseline-api
  simulator
)

BACKEND_IMAGES=(
  featurestore/ingestion
  featurestore/features-worker
  featurestore/features-offline
  featurestore/features-api
  featurestore/detection
  featurestore/gateway
  featurestore/baseline-writer
  featurestore/baseline-api
  featurestore/simulator
)

seconds_now() {
  date +%s
}

measure_seconds() {
  local start end
  start="$(seconds_now)"
  "$@" >&2
  end="$(seconds_now)"
  echo $((end - start))
}

echo "== image-report =="
echo

echo "## build-times"
echo "Running cold build (--no-cache) for target services..."
cold_s="$(measure_seconds $COMPOSE --profile baseline --profile sim build --no-cache "${BUILD_SERVICES[@]}")"
echo "Running warm build (cache expected) for target services..."
warm_s="$(measure_seconds $COMPOSE --profile baseline --profile sim build "${BUILD_SERVICES[@]}")"
echo "cold_build_seconds=${cold_s}"
echo "warm_build_seconds=${warm_s}"
echo

echo "## image-sizes"
docker images --format '{{.Repository}}:{{.Tag}}\t{{.Size}}' \
  | awk -F '\t' '/^featurestore\// {print $1 "\t" $2}' \
  | sort
echo

echo "## make-up-time"
echo "Refreshing stack for consistent startup timing..."
$COMPOSE --profile baseline --profile sim down -v >/dev/null
make secret >/dev/null
up_s="$(measure_seconds make up)"
echo "make_up_seconds=${up_s}"
echo

echo "## size-threshold-check"
backend_over_limit=0
for repo in "${BACKEND_IMAGES[@]}"; do
  bytes="$(docker image inspect "${repo}:dev" --format '{{.Size}}' 2>/dev/null || echo 0)"
  if [[ "$bytes" -gt 1000000000 ]]; then
    backend_over_limit=1
    echo "backend_over_1gb=${repo}:dev (${bytes} bytes)"
    echo "history for ${repo}:dev"
    docker history "${repo}:dev"
    echo
  fi
done

dashboard_bytes="$(docker image inspect featurestore/dashboard:dev --format '{{.Size}}' 2>/dev/null || echo 0)"
echo "dashboard_size_bytes=${dashboard_bytes}"
if [[ "$dashboard_bytes" -gt 500000000 ]]; then
  echo "dashboard_over_500mb=featurestore/dashboard:dev (${dashboard_bytes} bytes)"
fi
if [[ "$backend_over_limit" -eq 0 ]]; then
  echo "backend_over_1gb=none"
fi
