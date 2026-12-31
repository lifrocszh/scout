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
export SCOUT_INDEX_PROFILE=docker/index-profile.toml

pass() { echo "stack-script: ok: $*"; }
fail() { echo "stack-script: FAIL: $*" >&2; sed 's/^/stack-script:   /' "$work/out" >&2; exit 1; }

cat >"$work/bin/scout" <<'STUB'
#!/usr/bin/env python3
"""A stub `scout`: `coordinator`, `crawl --materialize-spool` and `index` as docker/stack.sh sees
them. A run's snapshot is $SNAPSHOT; the step named in $FAIL_AT fails."""
import json, os, signal, sys, time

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
    sys.exit()

step = "materialize" if args[0] == "crawl" else args[1]
generations, current = f"{data}/generations", f"{data}/CURRENT"
if step == os.environ.get("FAIL_AT"):
    sys.exit(f"stub: {step} fails")
if step == "materialize":
    snapshot, crawl = os.environ["SNAPSHOT"], f"{data}/crawls/{args[-1]}"
    os.makedirs(crawl, exist_ok=True)
    with open(f"{crawl}/crawl-manifest.json", "w") as manifest:
        json.dump({"run_id": args[-1], "snapshot_id": snapshot}, manifest, indent=2)
    print(f"crawl materialization complete: run_id={args[-1]} snapshot_id={snapshot} pages=1")
elif step == "build":
    snapshot = args[args.index("--corpus") + 1]
    generation = f"generation-of-{snapshot}"
    os.makedirs(f"{generations}/.staging", exist_ok=True)
    staged = f"{generations}/.staging/{time.time_ns()}"
    os.mkdir(staged)
    with open(f"{staged}/generation-manifest.json", "w") as manifest:
        json.dump({"generation_id": generation, "corpus_snapshot_id": snapshot}, manifest, indent=2)
    print(f"index build complete: generation_id={generation} pages=1")
elif step == "activate":
    generation = args[args.index("--generation") + 1]
    if not os.path.isdir(f"{generations}/{generation}"):
        staged = [
            path
            for path in (f"{generations}/.staging/{n}" for n in os.listdir(f"{generations}/.staging"))
            if json.load(open(f"{path}/generation-manifest.json"))["generation_id"] == generation
        ]
        if len(staged) != 1:
            # As the real one: "Generation ... is ambiguous".
            sys.exit(f"stub: {generation} has {len(staged)} unsealed copies")
        os.rename(staged[0], f"{generations}/{generation}")
    with open(current, "w") as pointer:
        pointer.write(generation)
elif step == "verify":
    if not os.path.exists(current):
        sys.exit("stub: no active Generation")
    print(f"generation verified: {open(current).read()}")
STUB
chmod +x "$work/bin/scout"

run() { # <data dir> <run id> <role>: output in $work/out, scout's calls in $CALLS
  : >"$CALLS"
  SCOUT_DATA_DIR=$1 SCOUT_CRAWL_RUN_ID=$2 timeout 30 bash docker/stack.sh "$3" >"$work/out" 2>&1
}
steps() { awk '{ print $1 == "crawl" ? "materialize" : $2 }' "$CALLS" | paste -sd' ' -; }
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

# --- index ---
data="$work/index"
mkdir -p "$data/logs"
full="materialize build activate verify"
index() { # <run id> <snapshot id> [step that fails]
  SNAPSHOT=$2 FAIL_AT=${3:-} run "$data" "$1" index
}
active() { [ "$(cat "$data/CURRENT")" = "generation-of-$1" ] || fail "$(cat "$data/CURRENT") is active, not $1's"; }

index run-a snapshot-a1 || fail "the first index step exited $?"
active snapshot-a1
index run-a snapshot-a1 || fail "a repeated index step exited $?"
[ "$(steps)" = verify ] || fail "a repeated index step ran: $(steps)"
pass "a run is indexed once"

index run-b snapshot-b2 || fail "the index step of a second run exited $?"
active snapshot-b2
pass "a new run on the same volume replaces the active Generation"

# The old Generation stays active while the step of the next run is interrupted.
if index run-c snapshot-c3 build; then fail "a failed build went unnoticed"; fi
active snapshot-b2
index run-c snapshot-c3 || fail "the index step after a failed build exited $?"
active snapshot-c3
if index run-d snapshot-d4 activate; then fail "a failed activation went unnoticed"; fi
index run-d snapshot-d4 || fail "the index step after a failed activation exited $?"
active snapshot-d4
# Killed as the build ended: its Generation is staged, but the step never read the ID. A second
# copy must not make the activation ambiguous.
mkdir -p "$data/generations/.staging/killed"
printf '{\n  "generation_id": "generation-of-snapshot-d6",\n  "corpus_snapshot_id": "snapshot-d6"\n}\n' \
  >"$data/generations/.staging/killed/generation-manifest.json"
touch -d '1 minute ago' "$data/generations/.staging/killed"
index run-h snapshot-d6 || fail "the index step after a build killed at its end exited $?"
active snapshot-d6
if index run-e snapshot-e5 verify; then fail "a failed verification went unnoticed"; fi
index run-e snapshot-e5 || fail "the index step after a failed verification exited $?"
active snapshot-e5
index run-e snapshot-e5 || fail "a repeated index step exited $?"
[ "$(steps)" = verify ] || fail "a repeated index step ran: $(steps)"
pass "an interrupted index step is completed by the next one"

# An operator may activate an older Generation; repeating the step must not undo that.
printf generation-of-snapshot-d4 >"$data/CURRENT"
index run-e snapshot-e5 || fail "the index step after a rollback exited $?"
active snapshot-d4
pass "a rollback survives a repeated index step"

# Same content, new run: the snapshot is the same, but the run still has to publish it.
index run-f snapshot-e5 || fail "the index step of an unchanged recrawl exited $?"
[[ "$(steps)" = *"$full" ]] || fail "an unchanged recrawl ran only: $(steps)"
[ -z "$(ls "$data/generations/.staging")" ] || fail "an unchanged recrawl left its build staged"
pass "an unchanged recrawl is still materialized"

# A volume from before the step kept a record of the run it indexed.
rm "$data/config/indexed-run"
index run-f snapshot-e5 || fail "the index step on an older volume exited $?"
[ "$(steps)" = verify ] || fail "an older volume was indexed again: $(steps)"
rm -f "$data/config/indexed-run"
index run-g snapshot-a7 || fail "a new run on an older volume exited $?"
active snapshot-a7
pass "a volume without a record is indexed only for a new run"

echo "stack-script: PASS"
