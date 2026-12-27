#!/usr/bin/env bash
# Preddefense demo readiness check (docs/guides/demo.md).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/infra/docker-compose.yml")
fail=0

need() {
  local name="$1" url="$2"
  if curl -fsS --max-time 3 "$url" >/dev/null; then
    echo "ok  $name"
  else
    echo "FAIL $name ($url)"
    fail=1
  fi
}

echo "demo-check: compose services"
if ! "${COMPOSE[@]}" ps --status running --services 2>/dev/null | grep -qx gateway; then
  echo "FAIL gateway container is not running (make secret up)"
  fail=1
else
  echo "ok  gateway container"
fi

need "gateway /health" "http://127.0.0.1:8080/health"
need "dashboard" "http://127.0.0.1:8081/"
need "features-api /ready" "http://127.0.0.1:8001/ready"

echo "demo-check: operator login"
login_code="$(
  curl -sS -o /tmp/demo-check-login.json -w '%{http_code}' --max-time 5 \
    -H 'Content-Type: application/json' \
    -d '{"email":"analyst@featurestore.local","password":"demo-analyst-pass"}' \
    http://127.0.0.1:8080/v1/auth/login || true
)"
if [[ "$login_code" == "200" ]]; then
  echo "ok  operator login"
else
  echo "FAIL operator login (HTTP ${login_code:-none}); expected analyst@featurestore.local / demo-analyst-pass"
  fail=1
fi

echo "demo-check: simulator service defined"
if "${COMPOSE[@]}" --profile sim config --services 2>/dev/null | grep -qx simulator; then
  echo "ok  simulator service"
else
  echo "FAIL simulator service missing from compose profile sim"
  fail=1
fi

if [[ "$fail" -ne 0 ]]; then
  echo "demo-check: NOT READY"
  exit 1
fi
echo "demo-check: READY"
exit 0
