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
export QUARRY_FIXTURE_START="2026-09-12T10:00:00-07:00"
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
  compose exec -T server server showcase-fixtures "$1" > "$fixtures/pipeline.yml"
  git init -q -b "$2" "$fixtures"
  git -C "$fixtures" add pipeline.yml
  git -C "$fixtures" -c user.name="Quarry fixture" -c user.email="quarry@localhost" \
    -c commit.gpgSign=false commit -qm "Prepare showcase fixture"
  bin/quarry run -C "$fixtures" -f "$fixtures/pipeline.yml"
}

place_run() {
  compose exec -T server server showcase-run "$@"
}

save_run() {
  printf '%s\n' "$2" "$3" > "${1}.$$"
  mv -f "${1}.$$" "$1"
}

place_fixture() {
  slot=$1
  branch=$2
  marker="$runtime/showcase-september/$slot"
  previous=""

  if [ "$mode" != --seed-only ]; then
    if [ -s "$marker" ]; then
      run=$(sed -n '1p' "$marker")
      previous=$(sed -n '2p' "$marker")
      bin/quarry watch "$run" >/dev/null || true
      if place_run "$slot" "$run" "" "$previous"; then
        save_run "$marker" "$run" ""
        printf '%s\n' "$run"
        return
      else
        status=$?
        [ "$status" -eq 2 ] || return "$status"
        previous="${previous:-$run}"
      fi
    elif [ -s "$runtime/showcase.seeded" ]; then
      run=$(sed -n "${slot}p" "$runtime/showcase.seeded")
      if [ -n "$run" ]; then
        if place_run "$slot" "$run" "$legacy_db"; then
          save_run "$marker" "$run" ""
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
  run=$(seed "$slot" "$branch")
  save_run "$marker" "$run" "$previous"
  bin/quarry watch "$run" >/dev/null || true
  place_run "$slot" "$run" "" "$previous"
  save_run "$marker" "$run" ""
  printf '%s\n' "$run"
}

plan=$(compose exec -T server server showcase-fixtures)
fail=""
while read -r slot branch; do
  placed=$(place_fixture "$slot" "$branch" </dev/null)
  if [ "$slot" -eq 3 ]; then
    fail=$placed
  fi
done <<PLAN
$plan
PLAN
if [ -z "$fail" ]; then
  printf 'Release candidate fixture is missing.\n' >&2
  exit 1
fi
printf 'Walkthrough: Overview, Pipeline runs, Release candidate (%s), unit-tests, Retry job, Logs, Workers.\n' "$fail"

if [ "$mode" = --dev ]; then
  pnpm --dir web install --frozen-lockfile
  printf 'Sign in as quarry. The local password file is %s/dashboard-password\n' "$runtime"
  exec pnpm --dir web dev --port "${QUARRY_DEV_PORT:-5173}"
fi
