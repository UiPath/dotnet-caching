#!/usr/bin/env bash
# Starts and stops the Redis servers of the key move tests, the same on CI and on a developer machine.
#
#   eng/keymove-kit.sh up cluster [--base 17100]   three masters and three replicas on base to base+5
#   eng/keymove-kit.sh up replica [--base 17110]   a primary on base and its replica on base+1
#   eng/keymove-kit.sh up pair [--base 17120]      two primaries for an instance move: the source on base, the destination on base+1
#   eng/keymove-kit.sh up replicated-pair [--base 17130]   the same pair, append-only, with a replica of each on base+2 and base+3
#   eng/keymove-kit.sh down [--base N]             removes the containers of that base
#
# Every container runs on the host network with restart=always, so SHUTDOWN NOSAVE starts a new Redis process.
# DEBUG is enabled for the fault tests. Each server starts by the full path of its binary, which DEBUG CRASH-AND-RECOVER needs to start it again.
# "up" prints the variables the tests read, ready for eval.
# KEYMOVE_KIT_IMAGE picks another image; KEYMOVE_KIT_SERVER and KEYMOVE_KIT_CLI name its binaries, such as valkey-server and valkey-cli.
set -euo pipefail

image=${KEYMOVE_KIT_IMAGE:-public.ecr.aws/docker/library/redis:7.4}
server=${KEYMOVE_KIT_SERVER:-redis-server}
cli=${KEYMOVE_KIT_CLI:-redis-cli}
command=${1:-}
topology=""
base=""
[[ $# -gt 0 ]] && shift
if [[ "$command" = "up" ]] && [[ $# -gt 0 ]]; then
  topology=$1
  shift
fi

while [[ $# -gt 0 ]]; do
  case "$1" in
    --base) base=${2:?--base needs a port}; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

replicas=0

prefix() { echo "keymove-kit-$1"; }

# One pull before any node starts, retried with backoff: anonymous registries throttle by address, and runners share addresses.
# Without an override, the Docker Hub mirror at mirror.gcr.io is the last resort, tagged as the image the nodes run.
ensure_image() {
  local delay=5 attempt
  docker image inspect "$image" >/dev/null 2>&1 && return 0
  for attempt in 1 2 3 4 5; do
    docker pull -q "$image" >&2 && return 0
    echo "pulling $image failed (attempt $attempt), retrying in ${delay}s" >&2
    sleep "$delay"
    delay=$((delay * 2))
  done
  if [[ -z "${KEYMOVE_KIT_IMAGE:-}" ]]; then
    local mirror="mirror.gcr.io/library/redis:${image##*:}"
    docker pull -q "$mirror" >&2 && docker tag "$mirror" "$image" && return 0
  fi
  echo "could not pull $image" >&2
  exit 1
}

start() {
  local port=$1
  shift
  # The path is looked up inside the container, so no shell on the host can rewrite it.
  # A server waits 5 seconds by default before it copies its data to a replica that comes back.
  # shellcheck disable=SC2016 # expanded by the shell in the container
  docker run -d --name "$(prefix "$base")-$port" --network host --restart always --entrypoint sh "$image" \
    -c 'exec "$(command -v "$0")" "$@"' "$server" --port "$port" --save "" --appendonly no --enable-debug-command yes --repl-diskless-sync-delay 0 "$@" >/dev/null
}

wait_ping() {
  local port=$1 tries=0
  until docker exec "$(prefix "$base")-$port" "$cli" -p "$port" ping 2>/dev/null | grep -q PONG; do
    tries=$((tries + 1))
    if [[ "$tries" -gt 60 ]]; then
      echo "the server on $port did not answer" >&2
      exit 1
    fi
    sleep 1
  done
}

cluster_settled() {
  local port name info replication
  for port in $(seq "$base" $((base + 5))); do
    name="$(prefix "$base")-$port"
    info=$(docker exec "$name" "$cli" -p "$port" cluster info) || return 1
    [[ "$info" == *$'cluster_state:ok\r'* ]] || return 1

    replication=$(docker exec "$name" "$cli" -p "$port" info replication) || return 1
    if [[ "$replication" == *$'role:master\r'* ]]; then
      [[ "$replication" =~ connected_slaves:[1-9][0-9]*$'\r' ]] || return 1
    else
      [[ "$replication" == *$'master_link_status:up\r'* && "$replication" == *$'master_sync_in_progress:0\r'* ]] || return 1
    fi
  done
}

up_cluster() {
  base=${base:-17100}
  local nodes=() port
  for port in $(seq "$base" $((base + 5))); do
    start "$port" --cluster-enabled yes --cluster-config-file nodes.conf --cluster-node-timeout 2000
    nodes+=("127.0.0.1:$port")
  done

  for port in $(seq "$base" $((base + 5))); do
    wait_ping "$port"
  done

  docker exec "$(prefix "$base")-$base" "$cli" --cluster create "${nodes[@]}" --cluster-replicas 1 --cluster-yes >/dev/null

  local tries=0
  until cluster_settled; do
    tries=$((tries + 1))
    if [[ "$tries" -gt 60 ]]; then
      echo "the cluster on $base did not settle" >&2
      exit 1
    fi
    sleep 1
  done

  local masters
  masters=$(IFS=,; echo "${nodes[*]:0:3}")
  echo "export REDIS_CLUSTER_CONNECTION_STRING='$masters'"
  echo "export REDIS_CLUSTER_REPLICAS=1"
}

wait_link() {
  local port=$1 tries=0
  until docker exec "$(prefix "$base")-$port" "$cli" -p "$port" info replication | grep -q master_link_status:up; do
    tries=$((tries + 1))
    if [[ "$tries" -gt 60 ]]; then
      echo "the replica on $port did not link" >&2
      exit 1
    fi
    sleep 1
  done
}

up_replica() {
  base=${base:-17110}
  start "$base"
  start $((base + 1)) --replicaof 127.0.0.1 "$base"
  wait_ping "$base"
  wait_ping $((base + 1))
  wait_link $((base + 1))

  echo "export REDIS_CONNECTION_STRING='127.0.0.1:$base'"
  echo "export REDIS_REPLICA_CONNECTION_STRING='127.0.0.1:$((base + 1))'"
  echo "export CLAIM_REPLICA_CONNECTION_STRING='127.0.0.1:$((base + 1))'"
}

up_pair() {
  base=${base:-17120}
  # A WAIT that no replica answers ends at the server's next timer tick, and by default there are only 10 a second.
  start "$base" --hz 100 "$@"
  start $((base + 1)) --hz 100 "$@"
  wait_ping "$base"
  wait_ping $((base + 1))

  echo "export TWO_SERVER_SRC='127.0.0.1:$base'"
  echo "export TWO_SERVER_DST='127.0.0.1:$((base + 1))'"
  echo "export TWO_SERVER_REPLICAS=$replicas"
}

up_replicated_pair() {
  base=${base:-17130}
  replicas=1
  # A durable cache moves only between servers with an append-only file.
  up_pair --appendonly yes
  start $((base + 2)) --replicaof 127.0.0.1 "$base"
  start $((base + 3)) --replicaof 127.0.0.1 $((base + 1))
  wait_ping $((base + 2))
  wait_ping $((base + 3))
  wait_link $((base + 2))
  wait_link $((base + 3))
}

down() {
  local filter="name=^keymove-kit-"
  if [[ -n "$base" ]]; then
    filter="name=^$(prefix "$base")-"
  fi

  local ids
  ids=$(docker ps -aq --filter "$filter")
  if [[ -n "$ids" ]]; then
    # shellcheck disable=SC2086 # one id per word
    docker rm -f $ids >/dev/null
  fi
}

case "$command" in
  up)
    ensure_image
    case "$topology" in
      cluster) up_cluster ;;
      replica) up_replica ;;
      pair) up_pair ;;
      replicated-pair) up_replicated_pair ;;
      *) echo "usage: $0 up cluster|replica|pair|replicated-pair [--base N]" >&2; exit 2 ;;
    esac
    ;;
  down)
    down
    ;;
  *)
    echo "usage: $0 up cluster|replica|pair|replicated-pair [--base N] | down [--base N]" >&2
    exit 2
    ;;
esac
