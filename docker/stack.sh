#!/usr/bin/env bash
# Glue for the Compose stack's one-shot crawl -> index flow. Mounted read-only
# at /opt/scout/stack.sh and run as the entrypoint of two services, using the
# same scout image as every other role.
#
#   stack.sh coordinator   Run `scout coordinator`, then stop it once the crawl
#                          has completed, so the capture spool is closed before
#                          it is materialized (same order as
#                          scripts/distributed-local.sh stop -> materialize).
#   stack.sh worker        Run `scout worker` against the coordinator, or exit 0
#                          if the crawl has already completed (a restart).
#   stack.sh index         Materialize the finished crawl into a snapshot, build
#                          an index Generation (keyword-only unless
#                          SCOUT_INDEX_MODE says otherwise), activate and
#                          verify it. A no-op once this run is indexed, so
#                          `docker compose up` is safe to repeat; a new run
#                          replaces the active Generation.
#   stack.sh kafka-relay   Optional (Compose `kafka` profile, chart kafka.enabled): copy the run's
#                          outbox into Kafka until its snapshot is published (ADR 0003).
#   stack.sh kafka-reduce  Optional: rebuild the run's snapshot from Kafka alone into its own
#                          data directory and exit 0 only if it equals the live snapshot.
#
# Settings come from the environment (see compose.yaml); nothing is hard-coded.
set -euo pipefail

DATA=${SCOUT_DATA_DIR:-/data}
CONFIG=${SCOUT_SOURCES_CONFIG:-/etc/scout/sources.toml}
PROFILE=${SCOUT_INDEX_PROFILE:-/etc/scout/index-profile.toml}
RUN_ID=${SCOUT_CRAWL_RUN_ID:?SCOUT_CRAWL_RUN_ID must be run- plus 64 hex characters}
PORT=${SCOUT_COORDINATOR_PORT:-50051}
# Where workers reach the coordinator. The chaos suite points it at a Toxiproxy
# in front of the coordinator (scripts/chaos/compose.chaos.yaml).
COORDINATOR_HOST=${SCOUT_COORDINATOR_HOST:-coordinator}
EVENT_LOG="$DATA/logs/$RUN_ID.jsonl"

log() { printf 'stack: %s\n' "$*" >&2; }

crawl_completed() { grep -qs '"event":"crawl.completed"' "$EVENT_LOG"; }

# The coordinator's last event, written as it stops after crawl.completed. Materializing needs the
# log to end with it, so a coordinator killed between the two has to run once more.
crawl_log_ended() { tail -n 1 "$EVENT_LOG" 2>/dev/null | grep -q '"event":"crawl.concurrency"'; }

coordinator() {
  if crawl_completed && crawl_log_ended; then
    log "crawl $RUN_ID already completed; nothing to crawl"
    return 0
  fi
  # The coordinator refuses non-private bind addresses, so 0.0.0.0 is out:
  # bind the container's own address on the Compose network. It has no
  # authentication, so compose.yaml never publishes this port. Kubernetes
  # passes the pod IP (SCOUT_COORDINATOR_BIND_IP, from the downward API).
  local ip=${SCOUT_COORDINATOR_BIND_IP:-}
  [ -n "$ip" ] || ip=$(hostname -i | awk '{print $1}')
  case $ip in *:*) ip="[$ip]" ;; esac # IPv6 needs brackets in host:port
  scout coordinator --config "$CONFIG" --data-dir "$DATA" --run-id "$RUN_ID" \
    --bind "$ip:$PORT" &
  local pid=$!
  # `docker compose stop` sends SIGINT here (stop_signal); pass it on.
  trap 'kill -INT "$pid" 2>/dev/null || true' INT TERM
  # Repeat the signal until it exits. A coordinator restarted to end the log of a completed crawl
  # is still starting up here, and a background job ignores SIGINT until it installs a handler.
  # (Sleep first: before the job has executed scout, the signal would kill it.)
  local told=
  while sleep 1 && kill -0 "$pid" 2>/dev/null; do
    crawl_completed || continue
    [ -n "$told" ] || log "crawl $RUN_ID completed; stopping the coordinator"
    told=1
    kill -INT "$pid" 2>/dev/null || true
  done
  wait "$pid"
}

worker() {
  # compose.yaml cannot wait for a healthy coordinator: on a restart the crawl
  # is already complete, so the coordinator exits 0 before it ever turns
  # healthy. Wait for its port instead, and leave quietly if the crawl is done.
  # Check for completion before every probe: a proxy in front of the coordinator
  # (Toxiproxy in the chaos suite) accepts connections after the coordinator has
  # exited, so a reachable port does not mean there is still a crawl to join.
  while :; do
    if crawl_completed; then
      log "crawl $RUN_ID already completed; no work for this worker"
      return 0
    fi
    (exec 3<>"/dev/tcp/$COORDINATOR_HOST/$PORT") 2>/dev/null && break
    sleep 1
  done
  exec scout worker --coordinator "http://$COORDINATOR_HOST:$PORT" --data-dir /tmp/scout-worker
}

# Whether an active Generation was built from this run's snapshot.
built_from_this_run() { # <generation ID>
  local snapshot
  snapshot=$(sed -n 's/^ *"snapshot_id": "\(snapshot-[0-9a-f]*\)".*/\1/p' \
    "$DATA/crawls/$RUN_ID/crawl-manifest.json" 2>/dev/null) || return 1
  [ -n "$snapshot" ] &&
    grep -qs "\"corpus_snapshot_id\": \"$snapshot\"" "$DATA/generations/$1/generation-manifest.json"
}

index() {
  # The run this step last indexed. The active Generation alone does not tell: it may be an earlier
  # run's, or one an operator went back to.
  local record="$DATA/config/indexed-run" active out snapshot generation staged kept=
  if active=$(scout index verify --data-dir "$DATA" 2>/dev/null); then
    active=${active#generation verified: }
    # A volume from before this record has none; there the snapshots tell.
    if [ "$(cat "$record" 2>/dev/null)" = "$RUN_ID" ] ||
      { [ ! -e "$record" ] && built_from_this_run "$active"; }; then
      log "crawl $RUN_ID is already indexed; Generation $active stays active"
      return 0
    fi
  fi

  # From here every step can be repeated, so an interrupted one starts over.
  out=$(scout crawl --config "$CONFIG" --data-dir "$DATA" --materialize-spool "$RUN_ID")
  printf '%s\n' "$out"
  snapshot=$(sed -n 's/^crawl materialization complete: .*snapshot_id=\([^ ]*\).*/\1/p' <<<"$out")
  [ -n "$snapshot" ] || { log "could not read the snapshot ID from the materialize output"; return 1; }

  mkdir -p "$DATA/config"
  sed "s|@SNAPSHOT_ID@|$snapshot|" "$PROFILE" >"$DATA/config/index.toml"

  out=$(scout index build --corpus "$snapshot" --data-dir "$DATA" \
    --mode "${SCOUT_INDEX_MODE:-keyword-only}")
  printf '%s\n' "$out"
  generation=$(sed -n 's/^index build complete: generation_id=\([^ ]*\).*/\1/p' <<<"$out")
  [ -n "$generation" ] || { log "could not read the Generation ID from the build output"; return 1; }
  # A step interrupted before activating left the same Generation staged as well. The ID covers the
  # content, so keep only the newest copy, or none if an earlier run with the same content sealed it.
  [ ! -d "$DATA/generations/$generation" ] || kept=1
  ls -dt "$DATA"/generations/.staging/*/ | while read -r staged; do
    grep -qs "\"generation_id\": \"$generation\"" "$staged/generation-manifest.json" || continue
    [ -z "$kept" ] || rm -r "$staged"
    kept=1
  done

  scout index activate --generation "$generation" --data-dir "$DATA"
  scout index verify --data-dir "$DATA"
  printf '%s\n' "$RUN_ID" >"$record"
  log "ready: snapshot=$snapshot generation=$generation"
}

kafka_relay() {
  # Follows the outbox from the start of the crawl and exits once the run's published snapshot
  # (its last outbox event) is in Kafka. Bodies are read from the coordinator's data directory.
  exec scout kafka relay --run-id "$RUN_ID" --data-dir "$DATA" --follow \
    --bootstrap "${SCOUT_KAFKA_BOOTSTRAP:?SCOUT_KAFKA_BOOTSTRAP must name the Kafka broker}"
}

kafka_reduce() {
  # SCOUT_KAFKA_RECORD_DELAY_MS slows the reducer down on purpose (backpressure demo).
  exec scout kafka reduce --run-id "$RUN_ID" --config "$CONFIG" \
    --data-dir "${SCOUT_REPLICA_DIR:-$DATA}" --follow \
    --record-delay-ms "${SCOUT_KAFKA_RECORD_DELAY_MS:-0}" \
    --bootstrap "${SCOUT_KAFKA_BOOTSTRAP:?SCOUT_KAFKA_BOOTSTRAP must name the Kafka broker}"
}

case "${1:-}" in
  coordinator) coordinator ;;
  worker) worker ;;
  index) index ;;
  kafka-relay) kafka_relay ;;
  kafka-reduce) kafka_reduce ;;
  *) echo "usage: stack.sh coordinator|worker|index|kafka-relay|kafka-reduce" >&2; exit 2 ;;
esac
