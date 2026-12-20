#!/usr/bin/env bash
# A fresh project owns the test volume; cleanup never selects the shared E2E project.
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/obsetync-e2e-XXXXXXXXXX")
project="obsetync-e2e-$(basename "$tmp" | sed 's/^obsetync-e2e-//' | tr '[:upper:]' '[:lower:]')"
rmdir -- "$tmp"
docker_cmd=(docker --host unix:///var/run/docker.sock)
compose=("${docker_cmd[@]}" compose --project-directory "$root" -p "$project" -f "$root/docker-compose.e2e.yml")
# Refuse even a very unlikely collision, including an orphaned volume.
"${docker_cmd[@]}" info >/dev/null
existing=$("${compose[@]}" ps -aq)
[[ -z $existing ]] || { echo "E2E project already exists." >&2; exit 2; }
volumes=$("${docker_cmd[@]}" volume ls --filter "name=^${project}_obsetync-e2e-data$" --format '{{.Name}}')
if [[ -n $volumes ]]; then
  echo "E2E volume already exists." >&2; exit 2
fi
status=0
trap 'status=130; exit "$status"' INT
trap 'status=143; exit "$status"' TERM
cleanup() {
  if [[ -n ${OBSETYNC_E2E_KEEP:-} ]]; then
    echo "E2E project retained: $project. Its volume contains test data."
    echo "Inspect and remove this exact project with docker --host unix:///var/run/docker.sock compose -p $project -f docker-compose.e2e.yml down -v."
  else
    cleanup_status=0
    "${compose[@]}" down -v --remove-orphans || cleanup_status=$?
    (( status != 0 )) || status=$cleanup_status
  fi
  exit "$status"
}
trap cleanup EXIT
"${compose[@]}" up -d || status=$?
if (( status == 0 )); then bash "$root/scripts/wait-e2e-health.sh" || status=$?; fi
if (( status == 0 )); then cargo test -p e2e-tests --features e2e -- --test-threads=1 --nocapture || status=$?; fi
exit "$status"
