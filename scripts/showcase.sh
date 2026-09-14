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
legacy_db="${QUARRY_SHOWCASE_SOURCE_DB:-${QUARRY_DB:-/var/lib/quarry/quarry.db}}"
export QUARRY_DB="${QUARRY_SHOWCASE_DB:-/var/lib/quarry/showcase.db}"
export QUARRY_SHOWCASE_CLOCK="2026-09-14T10:12:00-07:00"
if [ "$QUARRY_DB" = "$legacy_db" ]; then
  printf 'The showcase requires a separate SQLite database.\n' >&2
  exit 1
fi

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

mkdir -p "$runtime/showcase-september"
go build -o bin/quarry ./cmd/quarry

seed() {
  fixtures=$(mktemp -d "$runtime/pipelines.XXXXXX")
  cat > "$fixtures/pipeline.yml" <<PIPELINE
name: $1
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
      - $2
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
      - $3
PIPELINE
  bin/quarry run -C "$fixtures" -f "$fixtures/pipeline.yml"
}

date_run() {
  compose exec -T server server showcase-run "$@"
}

save_run() {
  printf '%s\n' "$2" > "${1}.$$"
  mv -f "${1}.$$" "$1"
}

place_fixture() {
  slot=$1
  created_at=$2
  outcome=$3
  shift 3
  marker="$runtime/showcase-september/$slot"

  if [ "$mode" != --seed-only ]; then
    if [ -s "$marker" ]; then
      run=$(cat "$marker")
      # A prior invocation may have left this fixture running.
      bin/quarry watch "$run" >/dev/null || true
      if date_run "$run" "$created_at" "$outcome"; then
        printf '%s\n' "$run"
        return
      else
        status=$?
        [ "$status" -eq 2 ] || return "$status"
      fi
    elif [ -s "$runtime/showcase.seeded" ]; then
      run=$(sed -n "${slot}p" "$runtime/showcase.seeded")
      if [ -n "$run" ]; then
        if date_run "$run" "$created_at" "$outcome" "$legacy_db"; then
          save_run "$marker" "$run"
          printf '%s\n' "$run"
          return
        else
          status=$?
          [ "$status" -eq 2 ] || return "$status"
        fi
      fi
    fi
  fi

  docker image inspect alpine:3.20 >/dev/null 2>&1 || docker pull -q alpine:3.20 >&2
  run=$(seed "$@")
  save_run "$marker" "$run"
  bin/quarry watch "$run" >/dev/null || true
  date_run "$run" "$created_at" "$outcome"
  printf '%s\n' "$run"
}

place_fixture 1 2026-09-12T10:00:00-07:00 succeeded "Publish toolchain" true true >/dev/null
place_fixture 2 2026-09-13T14:25:00-07:00 succeeded "Verify main branch" true true >/dev/null
fail=$(place_fixture 3 2026-09-14T10:02:00-07:00 failed "Release candidate" \
  'test "$QUARRY_ATTEMPT" -gt 1 || { echo "Unit check failed on attempt one"; exit 7; }' true)
place_fixture 4 2026-09-14T10:07:00-07:00 succeeded "Package Linux release" true 'sleep 12' >/dev/null
printf 'Walkthrough: Overview, Pipeline runs, Release candidate (%s), unit-tests, Retry job, Logs, Workers.\n' "$fail"

if [ "$mode" = --dev ]; then
  pnpm --dir web install --frozen-lockfile
  printf 'Sign in as quarry. The local password file is %s/dashboard-password\n' "$runtime"
  exec pnpm --dir web dev --port "${QUARRY_DEV_PORT:-5173}"
fi
