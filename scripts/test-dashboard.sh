#!/usr/bin/env sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
compose() { docker compose -p quarry-e2e -f deploy/docker-compose.yml --profile dashboard "$@"; }
if [ -n "$(docker ps -aq --filter label=com.docker.compose.project=quarry-e2e)" ] ||
   [ -n "$(docker volume ls -q --filter label=com.docker.compose.project=quarry-e2e)" ]; then
  printf 'The quarry-e2e project already exists. Remove or rename that test project before running this suite.\n' >&2
  exit 1
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/quarry-e2e.XXXXXX")
export QUARRY_VERSION=e2e
export QUARRY_RUNNER_PREFIX=e2e-
export QUARRY_PORT="127.0.0.1:${QUARRY_E2E_API_PORT:-18181}"
export QUARRY_DASHBOARD_PORT="${QUARRY_E2E_WEB_PORT:-18182}"
export QUARRY_E2E_API="http://127.0.0.1:${QUARRY_E2E_API_PORT:-18181}"
export QUARRY_E2E_DASHBOARD="http://127.0.0.1:$QUARRY_DASHBOARD_PORT"
export QUARRY_API_TOKEN=$(openssl rand -hex 24)
export QUARRY_DASHBOARD_PASSWORD=$(openssl rand -hex 24)
export QUARRY_DB="/tmp/$(basename "$work").db"
export QUARRY_LEASE_TTL=30s
export QUARRY_POLL_INTERVAL=250ms
export QUARRY_HEARTBEAT_INTERVAL=5s
export QUARRY_ARTIFACT_BACKEND=local

cleanup() {
  rc=$?
  trap - EXIT
  if [ "$rc" -ne 0 ]; then
    compose logs --tail 100 >&2 || true
  fi
  compose down --volumes || true
  rmdir "$work" || true
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

compose build server
compose build runner-1
compose build dashboard
compose up -d --no-build --wait --wait-timeout 90
docker pull -q alpine:3.20
if [ "$#" -eq 0 ]; then
  set -- --project=chromium
fi
pnpm --dir web e2e "$@"
