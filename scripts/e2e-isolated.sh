#!/usr/bin/env bash
# A fresh project owns the test volume; cleanup never selects the shared E2E project.
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
cd -- "$root"
# just may have loaded a deployment .env. Use only the local Compose test
# endpoints and the synthetic credential built into the E2E harness.
unset OBSETYNC_E2E_BASE OBSETYNC_E2E_ADMIN OBSETYNC_E2E_ADMIN_PASSWORD OBSETYNC_ADMIN_PASSWORD
unset OBSETYNC_SERVER_IMAGE OBSETYNC_E2E_IMAGE DOCKER_CONTEXT DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH BUILDX_BUILDER BUILDKIT_HOST
export NO_PROXY="127.0.0.1,localhost${NO_PROXY:+,$NO_PROXY}" no_proxy="127.0.0.1,localhost${no_proxy:+,$no_proxy}"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/obsetync-e2e-XXXXXXXXXX")
project="obsetync-e2e-$(basename "$tmp" | sed 's/^obsetync-e2e-//' | tr '[:upper:]' '[:lower:]')"
rmdir -- "$tmp"
uid=$(id -u)
rootless_socket="/run/user/$uid/docker.sock"
docker_host=unix:///var/run/docker.sock
# Only discover the current user's conventional local rootless socket. Never
# inherit DOCKER_HOST/DOCKER_CONTEXT from a deployment dotenv or shell.
if [[ $(LC_ALL=C stat -Lc '%F %u' -- "$rootless_socket" 2>/dev/null || true) == "socket $uid" ]]; then
  docker_host="unix://$rootless_socket"
fi
docker_cmd=(docker --host "$docker_host")
image="obsetync/server:$project"
compose=(env "OBSETYNC_E2E_IMAGE=$image" "${docker_cmd[@]}" compose --env-file /dev/null --project-directory "$root" -p "$project" -f "$root/docker-compose.e2e.yml")
# Refuse even a very unlikely collision, including an orphaned volume.
"${docker_cmd[@]}" info >/dev/null
existing=$("${compose[@]}" ps -aq)
[[ -z $existing ]] || { echo "E2E project already exists." >&2; exit 2; }
volumes=$("${docker_cmd[@]}" volume ls --filter "name=^${project}_obsetync-e2e-data$" --format '{{.Name}}')
if [[ -n $volumes ]]; then
  echo "E2E volume already exists." >&2; exit 2
fi
existing_image=$("${docker_cmd[@]}" image ls --format '{{.Repository}}:{{.Tag}}' "$image")
if [[ -n $existing_image ]]; then
  echo "E2E image tag already exists." >&2; exit 2
fi
"${docker_cmd[@]}" build --target server --tag "$image" "$root"
status=0
trap 'status=130; exit "$status"' INT
trap 'status=143; exit "$status"' TERM
cleanup() {
  if [[ -n ${OBSETYNC_E2E_KEEP:-} ]]; then
    echo "E2E project retained: $project. Its volume contains test data."
    echo "Image retained: $image"
    echo "Inspect and remove this exact project with OBSETYNC_E2E_IMAGE=$image docker --host $docker_host compose --env-file /dev/null -p $project -f docker-compose.e2e.yml down -v."
  else
    cleanup_status=0
    "${compose[@]}" down -v --remove-orphans || cleanup_status=$?
    if (( cleanup_status == 0 )); then
      "${docker_cmd[@]}" image rm "$image" || cleanup_status=$?
    fi
    (( status != 0 )) || status=$cleanup_status
  fi
  exit "$status"
}
trap cleanup EXIT
"${compose[@]}" up -d --pull never || status=$?
if (( status == 0 )); then bash "$root/scripts/wait-e2e-health.sh" || status=$?; fi
if (( status == 0 )); then cargo test -p e2e-tests --features e2e --locked -- --test-threads=1 --nocapture || status=$?; fi
exit "$status"
