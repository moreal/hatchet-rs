#!/usr/bin/env bash
# e2e/run.sh: the hatchet-rs end-to-end check under Docker Compose.
#
#   bash e2e/run.sh [--engine vX.Y.Z] [--no-build] [--keep]
#
# Builds the e2e image (skipped with --no-build, e.g. when CI built it),
# starts Postgres, hatchet-lite (--engine, else HATCHET_LITE_VERSION, else
# v0.107.0), the token issuer and the worker; runs e2e-check against them
# in the foreground; then stops the worker with SIGTERM and requires a clean
# shutdown. Exits 0 only if all of that passed. The worker's log goes to
# e2e/logs/<engine>-<UTC timestamp>/worker.log and e2e-check's output to
# check.log there; on failure, the logs of every service still up go to
# compose.log next to them and the tail is printed.
#
# The stack (volumes included) is removed on every exit, unless --keep is
# given; then look around with
#   docker compose -p <project> -f e2e/compose.yaml ps | logs | exec hatchet sh
# and remove it with
#   docker compose -p <project> -f e2e/compose.yaml --profile check down -v
#
# E2E_FORCE_FAIL=<scenario> turns that scenario's result into a failure, to
# see the failure path end to end.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
engine="${HATCHET_LITE_VERSION:-v0.107.0}"
build=1
keep=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --engine) engine="${2:?--engine needs a version, e.g. v0.107.0}"; shift 2 ;;
    --engine=*) engine="${1#*=}"; shift ;;
    --no-build) build=0; shift ;;
    --keep) keep=1; shift ;;
    -h | --help) sed -n '/^set -euo/q; 2,$p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) echo "run.sh: unknown argument: $1" >&2; exit 2 ;;
  esac
done
export HATCHET_LITE_VERSION="$engine"

# One compose project per engine version, so two versions can run side by
# side (no host port is published).
project="hatchet-rs-e2e-$(printf '%s' "$engine" | tr -c 'a-z0-9' '-')"
logs="$here/logs/$engine-$(date -u +%Y%m%dT%H%M%SZ)"
compose=(docker compose -p "$project" -f "$here/compose.yaml")
mkdir -p "$logs"

finish() {
  local status=$?
  if [ "$status" -ne 0 ]; then
    "${compose[@]}" --profile check logs --no-color --timestamps > "$logs/compose.log" 2>&1 || true
    echo
    echo "---- the last 150 lines of $logs/compose.log ----"
    tail -n 150 "$logs/compose.log" || true
  fi
  if [ "$keep" -eq 1 ]; then
    echo "run.sh: --keep: project $project is still up"
  else
    "${compose[@]}" --profile check down -v --remove-orphans > /dev/null 2>&1 || true
  fi
  if [ "$status" -eq 0 ]; then
    echo "run.sh: PASS against hatchet-lite $engine"
  else
    echo "run.sh: FAIL against hatchet-lite $engine (exit $status)"
  fi
  exit "$status"
}
trap finish EXIT

step() { printf '\n==> %s\n' "$*"; }

# What an interrupted run of the same project left behind would hand this
# one a used database.
"${compose[@]}" --profile check down -v --remove-orphans > /dev/null 2>&1 || true

if [ "$build" -eq 1 ]; then
  step "building the e2e image"
  SECONDS=0
  "${compose[@]}" build worker
  echo "run.sh: the build took ${SECONDS}s"
fi
size=$(docker image inspect hatchet-rs-e2e:local --format '{{.Size}}')
echo "run.sh: hatchet-rs-e2e:local is $((size / 1000000)) MB"

step "starting postgres, hatchet-lite $engine, the token issuer and the worker"
SECONDS=0
"${compose[@]}" up -d --no-build worker
echo "run.sh: the stack was up in ${SECONDS}s"

step "running e2e-check"
check_status=0
# `run --rm` removes the container, and its logs with it, before a
# failure could collect them, so its output is kept as it goes by.
"${compose[@]}" run --rm -T check 2>&1 | tee "$logs/check.log" || check_status=$?

step "stopping the worker with SIGTERM"
"${compose[@]}" stop -t 30 worker
worker_container=$("${compose[@]}" ps -a -q worker)
worker_exit=$(docker inspect -f '{{.State.ExitCode}}' "$worker_container")
"${compose[@]}" logs --no-color worker > "$logs/worker.log" 2>&1
if [ "$worker_exit" -ne 0 ] || ! grep -q 'e2e-worker: shut down cleanly' "$logs/worker.log"; then
  echo "run.sh: the worker exited with $worker_exit and without a clean shutdown; see $logs/worker.log" >&2
  exit 1
fi
echo "run.sh: the worker shut down cleanly (exit 0)"

if [ "$check_status" -ne 0 ]; then
  echo "run.sh: e2e-check failed (exit $check_status)" >&2
  exit 1
fi
