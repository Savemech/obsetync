#!/usr/bin/env bash
# Destructive operations are opt-in and tied to an explicit local target.
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
docker_cmd=(docker --host unix:///var/run/docker.sock)
confirmation=${2:-}
case ${1:-} in
  clean-server)
    project=${OBSETYNC_PROJECT:-}
    target="$root/data"
    token="clean-server:$project:$target"
    printf '%s\n' "Plan: stop server, erase vault data under $target, restart server." \
      "Identity and device registrations remain. Other processes must not use this directory." \
      "Set OBSETYNC_PROJECT to the exact Compose project, OBSETYNC_BACKUP to a separate stopped copy," \
      "and pass clean-server:<project>:$target as the only argument to just clean-server after verifying a restore."
    [[ -n $confirmation ]] || exit 0
    [[ $project =~ ^[a-z0-9][a-z0-9_-]*$ && $confirmation == "$token" ]] || { echo "Confirmation or project mismatch; no action." >&2; exit 2; }
    [[ -d $target && ! -L $target && -n ${OBSETYNC_BACKUP:-} && -d $OBSETYNC_BACKUP && ! -L $OBSETYNC_BACKUP ]] || { echo "Data and backup must be real directories." >&2; exit 2; }
    backup=$(cd -- "$OBSETYNC_BACKUP" && pwd -P)
    [[ $target != *','* && $backup != *','* && $target != *$'\n'* && $backup != *$'\n'* ]] || { echo "Unsupported bind-mount path." >&2; exit 2; }
    case "$backup/" in "$target/"*|"$root/"*) echo "Backup must be outside the checkout and data directory." >&2; exit 2;; esac
    case "$target/" in "$backup/"*) echo "Backup cannot contain the live data directory." >&2; exit 2;; esac
    # Verify the exact existing container and mount without printing inspect data.
    image=$("${docker_cmd[@]}" inspect obsetync-server | node -e '
      let s=""; process.stdin.setEncoding("utf8").on("data",x=>s+=x); process.stdin.on("end",()=>{
        try {
          const a=JSON.parse(s);
          if(!Array.isArray(a) || a.length!==1) process.exit(2);
          const c=a[0], labels=c.Config.Labels, cmd=c.Config.Cmd;
          if(c.Name!=="/obsetync-server" || labels["com.docker.compose.project"]!==process.argv[1] ||
             labels["com.docker.compose.service"]!=="server" || !["False","false"].includes(labels["com.docker.compose.oneoff"]) ||
             !Array.isArray(cmd) || cmd[0]!=="run" || cmd[1]!=="--data-dir" || cmd[2]!=="/data" ||
             !/^sha256:[a-f0-9]{64}$/.test(c.Image) || !Array.isArray(c.Mounts)) process.exit(2);
          // A nested volume could hide different data from the standalone cleanup container.
          // Docker may report the standard /tmp tmpfs separately in HostConfig.
          const data=c.Mounts.filter(x=>x.Type==="bind" && x.Destination==="/data" && x.Source===process.argv[2] && x.RW===true);
          const tmp=c.Mounts.filter(x=>x.Type==="tmpfs" && x.Destination==="/tmp");
          const tmpfs=c.HostConfig.Tmpfs ?? {};
          if(data.length!==1 || tmp.length>1 || c.Mounts.length!==1+tmp.length ||
             typeof tmpfs!=="object" || Array.isArray(tmpfs) || Object.keys(tmpfs).some(k=>k!=="/tmp")) process.exit(2);
          process.stdout.write(c.Image);
        } catch { process.exit(2); }
      });' "$project" "$target") || { echo "Container project, image or data mount does not match; no action." >&2; exit 2; }
    echo "Inspecting the isolated backup read-only; a restore test is still required."
    check=("${docker_cmd[@]}" run --rm --network none --read-only --mount "type=bind,src=$backup,dst=/backup,readonly")
    "${check[@]}" "$image" inspect-backup --data-dir /backup >/dev/null
    export OBSETYNC_SERVER_IMAGE="$image" COMPOSE_PROFILES=
    compose=("${docker_cmd[@]}" compose --project-directory "$root" -p "$project" -f "$root/docker-compose.yml")
    "${compose[@]}" config --format json | node -e '
      let s=""; process.stdin.setEncoding("utf8").on("data",x=>s+=x); process.stdin.on("end",()=>{
        try { const c=JSON.parse(s).services.server; const mounts=c.volumes.filter(x=>x.target==="/data");
          if(c.image!==process.argv[2] || c.container_name!=="obsetync-server" || c.volumes.length!==1 || mounts.length!==1 ||
             mounts[0].type!=="bind" || mounts[0].source!==process.argv[1]) process.exit(2);
        } catch { process.exit(2); }
      });' "$target" "$image" || { echo "Compose data mount or image changed; no action." >&2; exit 2; }
    "${compose[@]}" stop server
    "${check[@]}" --mount "type=bind,src=$target,dst=/data" "$image" clear-vault-data --data-dir /data --backup-dir /backup --confirm-clear /data
    "${compose[@]}" start server
    echo "Server vault data cleared."
    ;;
  e2e-down)
    echo "Plan: stop Compose project obsetync-e2e and remove its volumes and orphans."
    echo "Pass e2e-down:obsetync-e2e as the only argument to just e2e-down to run."
    [[ -n $confirmation ]] || exit 0
    [[ $confirmation == e2e-down:obsetync-e2e ]] || { echo "Confirmation mismatch; no action." >&2; exit 2; }
    "${docker_cmd[@]}" compose --project-directory "$root" -p obsetync-e2e -f "$root/docker-compose.e2e.yml" down -v --remove-orphans
    ;;
  *) echo "Usage: housekeeping.sh clean-server|e2e-down" >&2; exit 2;;
esac
