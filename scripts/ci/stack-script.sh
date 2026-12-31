#!/usr/bin/env bash
# Drives docker/stack.sh, the entrypoint Compose and the Helm chart share, with a stub `scout` on
# PATH: no image, no Postgres, a few seconds. The stub logs its calls and keeps just enough state
# in the data directory for the script to act on.
# Usage: scripts/ci/stack-script.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin"
export PATH="$work/bin:$PATH" CALLS="$work/calls" SCOUT_COORDINATOR_BIND_IP=127.0.0.1

pass() { echo "stack-script: ok: $*"; }
fail() { echo "stack-script: FAIL: $*" >&2; sed 's/^/stack-script:   /' "$work/out" >&2; exit 1; }

cat >"$work/bin/scout" <<'STUB'
#!/usr/bin/env python3
"""A stub `scout`: `coordinator` as docker/stack.sh sees it."""
import os, signal, sys, time

args = sys.argv[1:]
with open(os.environ["CALLS"], "a") as calls:
    print(*args, file=calls)
data = args[args.index("--data-dir") + 1]


def event(name):
    with open(f"{data}/logs/{os.environ['SCOUT_CRAWL_RUN_ID']}.jsonl", "a") as log:
        print('{"event":"%s"}' % name, file=log)


if args[0] == "coordinator":
    # Like the real one, it starts up for a moment before it listens for signals. Until then the
    # shell's background job ignores SIGINT.
    time.sleep(1.5)
    stopped = []
    signal.signal(signal.SIGINT, lambda *_: stopped.append(True))
    event("coordinator.started")
    log = open(f"{data}/logs/{os.environ['SCOUT_CRAWL_RUN_ID']}.jsonl").read()
    if "crawl.completed" not in log:
        event("crawl.completed")
    deadline = time.time() + 10
    while not stopped:
        if time.time() > deadline:
            sys.exit("the stub coordinator was never told to stop")
        time.sleep(0.05)
    event("crawl.concurrency")
STUB
chmod +x "$work/bin/scout"

run() { # <data dir> <run id> <role>: output in $work/out, scout's calls in $CALLS
  : >"$CALLS"
  SCOUT_DATA_DIR=$1 SCOUT_CRAWL_RUN_ID=$2 timeout 30 bash docker/stack.sh "$3" >"$work/out" 2>&1
}
last_event() { tail -n 1 "$1/logs/$2.jsonl"; }

# --- coordinator ---
data="$work/coordinator"
mkdir -p "$data/logs"
run "$data" run-a coordinator || fail "the coordinator role exited $?"
[ "$(last_event "$data" run-a)" = '{"event":"crawl.concurrency"}' ] || fail "the crawl log does not end with crawl.concurrency"
pass "a crawl is stopped after crawl.completed and its log ends with crawl.concurrency"

run "$data" run-a coordinator || fail "a restart after a finished crawl exited $?"
[ ! -s "$CALLS" ] || fail "a restart after a finished crawl ran scout again"
pass "a finished crawl is not run again"

# Killed after crawl.completed and before crawl.concurrency: `scout crawl --materialize-spool`
# refuses this log, so the coordinator has to run once more to end it.
printf '{"event":"crawl.started"}\n{"event":"crawl.completed"}\n' >"$data/logs/run-b.jsonl"
run "$data" run-b coordinator || fail "a restart after a crash at the end of a crawl exited $?"
[ "$(last_event "$data" run-b)" = '{"event":"crawl.concurrency"}' ] || fail "a crash at the end of a crawl leaves a log that never ends"
pass "a crash between crawl.completed and crawl.concurrency is repaired by a restart"

echo "stack-script: PASS"
