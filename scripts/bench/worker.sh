#!/usr/bin/env sh
set -eu
. "$(dirname -- "$0")/common.sh"
service=${2#"${QUARRY_RUNNER_PREFIX:-}"}
case "$service" in runner-1|runner-2|runner-3) ;; *) exit 2 ;; esac

case "$1" in
  kill)
    container=$($compose ps -q "$service")
    test -n "$container"
    $compose kill "$service" >&2
    docker inspect --format '{{.State.FinishedAt}}' "$container"
    ;;
  restore) $compose start --wait "$service" ;;
  *) exit 2 ;;
esac
