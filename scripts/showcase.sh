#!/usr/bin/env sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
runtime="${XDG_STATE_HOME:-$HOME/.local/state}/quarry"
umask 077
mkdir -p "$runtime"

secret() {
  file=$runtime/$1
  if [ ! -s "$file" ]; then
    (set -C; openssl rand -hex 24 > "$file")
  fi
  cat "$file"
}
export QUARRY_API_TOKEN="${QUARRY_API_TOKEN:-$(secret api-token)}"
export QUARRY_DASHBOARD_PASSWORD="${QUARRY_DASHBOARD_PASSWORD:-$(secret dashboard-password)}"
export QUARRY_TOKEN="$QUARRY_API_TOKEN"
export QUARRY_PORT="${QUARRY_PORT:-127.0.0.1:8080}"
export QUARRY_SERVER="${QUARRY_SERVER:-http://127.0.0.1:${QUARRY_PORT##*:}}"
export QUARRY_API_ORIGIN="$QUARRY_SERVER"
export QUARRY_DASHBOARD_PORT="${QUARRY_DASHBOARD_PORT:-8081}"

compose() { docker compose -f deploy/docker-compose.yml "$@"; }

mode=${1:-compose}
case "$mode" in
  compose|--dev)
    compose build server
    compose build runner-1
    if [ "$mode" = compose ]; then
      compose --profile dashboard build dashboard
      compose --profile dashboard up -d --no-build --wait
      printf 'Dashboard: http://127.0.0.1:%s\n' "$QUARRY_DASHBOARD_PORT"
      printf 'Sign in as quarry. The local password file is %s/dashboard-password\n' "$runtime"
    else
      compose up -d --no-build --wait
    fi
    ;;
  --seed-only) ;;
  *) printf 'usage: sh scripts/showcase.sh [--dev|--seed-only]\n' >&2; exit 2 ;;
esac

fail=""
if [ -s "$runtime/showcase.seeded" ]; then
  fail=$(sed -n '3p' "$runtime/showcase.seeded")
fi
if [ "$mode" = --seed-only ] || [ -z "$fail" ] ||
  ! curl -fsS -o /dev/null -H "Authorization: Bearer $QUARRY_API_TOKEN" "$QUARRY_SERVER/api/runs/$fail"; then
  make build
  docker pull -q alpine:3.20
  fixtures=$(mktemp -d "$runtime/pipelines.XXXXXX")
  seed() {
    name=$1
    check=$2
    extra=$3
    cat > "$fixtures/pipeline.yml" <<PIPELINE
name: $name
jobs:
  - name: build
    image: alpine:3.20
    steps:
      - echo "Assembling release bundle"
      - |
        mkdir -p dist; printf 'manifest: verified\\n' > dist/manifest.txt
    artifacts: [dist/manifest.txt]
  - name: unit-tests
    image: alpine:3.20
    needs: [build]
    steps:
      - echo "Running unit checks"
      - $check
      - echo "Unit checks passed"
  - name: lint
    image: alpine:3.20
    needs: [build]
    steps:
      - echo "Checking source and configuration"
  - name: publish
    image: alpine:3.20
    needs: [unit-tests, lint]
    steps:
      - echo "Release checks passed"
      - $extra
PIPELINE
    bin/quarry run -C "$fixtures" -f "$fixtures/pipeline.yml"
  }
  one=$(seed "Publish toolchain" true true)
  two=$(seed "Verify main branch" true true)
  fail=$(seed "Release candidate" 'test "$QUARRY_ATTEMPT" -gt 1 || { echo "Unit check failed on attempt one"; exit 7; }' true)
  four=$(seed "Package Linux release" true 'sleep 12')
  printf '%s\n' "$one" "$two" "$fail" "$four" > "$runtime/showcase.seeded"
fi
printf 'Walkthrough: Overview, Pipeline runs, Release candidate (%s), unit-tests, Retry job, Logs, Workers.\n' "$fail"

if [ "$mode" = --dev ]; then
  pnpm --dir web install --frozen-lockfile
  printf 'Sign in as quarry. The local password file is %s/dashboard-password\n' "$runtime"
  exec pnpm --dir web dev --port "${QUARRY_DEV_PORT:-5173}"
fi
