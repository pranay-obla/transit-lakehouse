#!/usr/bin/env bash
# Block until the named compose services report healthy.
#
# `docker compose up -d` returns as soon as containers are *started*, which
# is well before Nessie has bound its port or Trino has finished loading
# catalogs. Every "connection refused" in this stack traces back to acting
# on started-but-not-ready, so the Makefile waits here instead.
set -uo pipefail

TIMEOUT="${WAIT_TIMEOUT:-180}"
services=("$@")
[ ${#services[@]} -eq 0 ] && { echo "usage: wait_healthy.sh <service>..."; exit 2; }

GRN=$'\033[32m'; RED=$'\033[31m'; DIM=$'\033[2m'; OFF=$'\033[0m'
printf '\n  \033[1mwaiting for services\033[0m %s(timeout %ss)%s\n' "$DIM" "$TIMEOUT" "$OFF"

deadline=$(( $(date +%s) + TIMEOUT ))
for svc in "${services[@]}"; do
  printf '    %-12s ' "$svc"
  while :; do
    cid=$(docker compose ps -q "$svc" 2>/dev/null)
    if [ -n "$cid" ]; then
      status=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null)
      case "$status" in
        healthy|running) printf '%s%s%s\n' "$GRN" "$status" "$OFF"; break ;;
        exited|dead)     printf '%s%s%s\n' "$RED" "$status" "$OFF"
                         echo "      last logs:"; docker logs --tail 25 "$cid" 2>&1 | sed 's/^/      /'
                         exit 1 ;;
      esac
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      printf '%stimeout%s\n' "$RED" "$OFF"
      [ -n "${cid:-}" ] && docker logs --tail 40 "$cid" 2>&1 | sed 's/^/      /'
      exit 1
    fi
    sleep 3
  done
done
printf '\n'
