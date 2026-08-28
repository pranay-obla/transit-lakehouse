#!/usr/bin/env bash
# Pre-flight checks. This stack is sized for a laptop and the two things
# that actually bite are Docker's memory allocation and free disk, so
# check them loudly before anyone waits five minutes for a failed boot.
set -uo pipefail

RED=$'\033[31m'; YEL=$'\033[33m'; GRN=$'\033[32m'; DIM=$'\033[2m'; OFF=$'\033[0m'
fail=0

say()  { printf '  %-34s %s\n' "$1" "$2"; }
ok()   { say "$1" "${GRN}ok${OFF} ${DIM}$2${OFF}"; }
warn() { say "$1" "${YEL}warn${OFF} $2"; }
bad()  { say "$1" "${RED}FAIL${OFF} $2"; fail=1; }

printf '\n  \033[1mpre-flight\033[0m\n'

# ── docker ──────────────────────────────────────────────────────────────
if ! command -v docker >/dev/null 2>&1; then
  bad "docker installed" "not on PATH"
elif ! docker info >/dev/null 2>&1; then
  bad "docker daemon" "not running — start Docker Desktop and retry"
else
  ok "docker daemon" "$(docker version --format '{{.Server.Version}}' 2>/dev/null)"

  # Memory. The default profile caps out at ~7.0 GiB.
  mem_bytes=$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)
  mem_gib=$(awk -v b="$mem_bytes" 'BEGIN{printf "%.1f", b/1073741824}')
  if awk -v g="$mem_gib" 'BEGIN{exit !(g < 6.5)}'; then
    bad "docker memory" "${mem_gib} GiB — need >= 7 GiB. Raise it in Docker Desktop > Settings > Resources."
  elif awk -v g="$mem_gib" 'BEGIN{exit !(g < 10)}'; then
    warn "docker memory" "${mem_gib} GiB — enough for the core stack, but not core + lineage + orchestration together."
  else
    ok "docker memory" "${mem_gib} GiB"
  fi

  cpus=$(docker info --format '{{.NCPU}}' 2>/dev/null || echo 0)
  if [ "$cpus" -lt 4 ]; then
    warn "docker cpus" "$cpus — Spark will be slow"
  else
    ok "docker cpus" "$cpus"
  fi
fi

# ── disk ────────────────────────────────────────────────────────────────
free_gib=$(df -g / 2>/dev/null | awk 'NR==2{print $4}')
# The ~8 GiB of images only need downloading once. Requiring headroom for
# them on a machine that already has them built turns a healthy stack into
# a hard failure, so the threshold depends on whether the build is done.
built=0
docker image inspect transit-lakehouse/spark:"${SPARK_VERSION:-3.5.9}" >/dev/null 2>&1 && built=1
if [ -n "${free_gib:-}" ]; then
  if [ "$built" -eq 0 ] && [ "$free_gib" -lt 12 ]; then
    bad "free disk" "${free_gib} GiB — the images still to pull need ~8 GiB"
  elif [ "$free_gib" -lt 5 ]; then
    bad "free disk" "${free_gib} GiB — too low to write new Iceberg snapshots safely"
  elif [ "$free_gib" -lt 20 ]; then
    warn "free disk" "${free_gib} GiB — run 'make compact' regularly, and 'make clean' to drop volumes"
  else
    ok "free disk" "${free_gib} GiB"
  fi
fi

# ── config ──────────────────────────────────────────────────────────────
if [ -f .env ]; then
  ok ".env present" ""
else
  bad ".env present" "run: cp .env.example .env"
fi

# ── iCloud / synced-folder guard ────────────────────────────────────────
case "$PWD" in
  *"Mobile Documents"*|*"Dropbox"*|*"Google Drive"*|*"OneDrive"*)
    warn "repo location" "inside a synced folder — sync churn and file eviction will break streaming checkpoints. Move to ~/Projects." ;;
  *) ok "repo location" "not in a synced folder" ;;
esac

# ── host port conflicts ─────────────────────────────────────────────────
# A bind failure surfaces as "Created" containers with no logs, which is
# a genuinely confusing way to learn that AirPlay owns port 5000.
# Ports held by this project's own running containers are not conflicts;
# without excluding them, doctor reports a conflict on every port the
# moment the stack is up, which is exactly when people run it.
ours=$(docker compose ps -q 2>/dev/null | xargs -r docker inspect \
        --format '{{range $p, $c := .NetworkSettings.Ports}}{{range $c}}{{.HostPort}} {{end}}{{end}}' \
        2>/dev/null | tr ' ' '\n' | sort -u)
busy=""
for p in 8080 8501 9000 9001 19092 19120 5010 3070 8081; do
  if lsof -nP -iTCP:"$p" -sTCP:LISTEN >/dev/null 2>&1; then
    echo "$ours" | grep -qx "$p" || busy="$busy $p"
  fi
done
if [ -n "$busy" ]; then
  warn "host ports" "held by something else:$busy — stop the owner or remap in docker-compose.yml"
else
  ok "host ports" "no conflicts (ports held by this stack are fine)"
fi

# ── upstream feed ───────────────────────────────────────────────────────
if [ -f .env ]; then
  # shellcheck disable=SC1091
  url=$(grep -E '^GTFS_RT_VEHICLE_POSITIONS_URL=' .env | cut -d= -f2-)
  if [ -n "${url:-}" ]; then
    code=$(curl -sS -o /dev/null -w '%{http_code}' --max-time 12 -I -L "$url" 2>/dev/null || echo 000)
    if [ "$code" = "200" ]; then ok "gtfs-rt feed reachable" "$code"
    else warn "gtfs-rt feed reachable" "http=$code at $url"; fi
  fi
fi

printf '\n'
if [ "$fail" -ne 0 ]; then
  printf '  %spre-flight failed — fix the FAIL rows above.%s\n\n' "$RED" "$OFF"
  exit 1
fi
exit 0
