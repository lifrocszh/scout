#!/usr/bin/env bash
# Checks what the Helm chart (deploy/helm/scout) renders, where a schema check cannot tell right from
# wrong. Needs helm, and no cluster.
# Usage: scripts/ci/helm-chart.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

pass() { echo "helm-chart: ok: $*"; }
fail() { echo "helm-chart: FAIL: $*" >&2; exit 1; }

render() { # <template> [helm flags]: the rendered template
  local template=$1
  shift
  helm template scout deploy/helm/scout --show-only "templates/$template" "$@" 2>/dev/null
}
name_of() { sed -n 's/^  name: //p' <<<"$1"; }
without_name() { sed '/^  name: /d' <<<"$1"; }

# --- index Job ---
# Kubernetes refuses to change a Job's pod template, so every value that changes it has to change
# the Job's name too, or `helm upgrade` fails.
job=$(render index-job.yaml)
[ "$(name_of "$job")" = "$(name_of "$(render index-job.yaml)")" ] || fail "the index Job's name changes between two equal renders"
for flags in \
  "--set crawl.runId=run-$(printf 'a%.0s' {1..64})" \
  "--set index.mode=hybrid" \
  "--set kafka.enabled=true" \
  "--set index.resources.limits.memory=2Gi" \
  "--set image.pullPolicy=Always" \
  "--set imagePullSecrets[0].name=registry" \
  "--set persistence.accessMode=ReadWriteMany" \
  "--set nodeSelector.disk=ssd" \
  "--set tolerations[0].key=crawl"; do
  # shellcheck disable=SC2086 # the flags are words
  changed=$(render index-job.yaml $flags)
  [ "$(without_name "$changed")" != "$(without_name "$job")" ] || fail "$flags does not reach the index Job"
  [ "$(name_of "$changed")" != "$(name_of "$job")" ] || fail "$flags changes the index Job but not its name"
done
[ "$(name_of "$(render index-job.yaml --set crawl.sources=other)")" != "$(name_of "$job")" ] ||
  fail "a changed sources.toml does not change the index Job's name"
pass "every setting of the index Job is in its name"

# The time limit is for the index step; a crawl may take longer than that. This runs the rendered
# command on local paths, with a limit of 2 seconds.
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/data/logs" "$work/scout"
render index-job.yaml --set index.activeDeadlineSeconds=2 |
  sed -n '/^ *- |$/,/^ *env:$/p' | sed "1d;\$d;s|/data/|$work/data/|;s|/etc/scout/|$work/scout/|" >"$work/command"
grep -q 'stack.sh index' "$work/command" || fail "could not find the index Job's command"
! grep -q activeDeadlineSeconds <<<"$job" || fail "the index Job has a deadline that includes waiting for the crawl"
echo "touch $work/indexed" >"$work/scout/stack.sh"
(sleep 4; echo '{"event":"crawl.concurrency"}' >"$work/data/logs/run-a.jsonl") &
SCOUT_CRAWL_RUN_ID=run-a timeout 20 bash "$work/command" || fail "the index Job fails after a crawl longer than its limit"
[ -e "$work/indexed" ] || fail "the index Job ends without running the index step"
echo "sleep 15" >"$work/scout/stack.sh"
started=$SECONDS
if SCOUT_CRAWL_RUN_ID=run-a bash "$work/command"; then fail "an index step over the limit passes"; fi
[ $((SECONDS - started)) -lt 10 ] || fail "an index step over the limit is not stopped"
pass "the index Job's time limit starts when the crawl has finished"

# --- coordinator ---
# ScoutCoordinatorDown (deploy/prometheus/alerts.yml) tells a finished coordinator from a lost one by
# its last task count, so the final count has to be sampled and scraped before the process ends.
coordinator=$(render coordinator.yaml)
seconds() { grep -A1 "name: $1\$" <<<"$coordinator" | sed -n 's/.*value: "\([0-9]*\)"/\1/p'; }
scrape=$(sed -n 's/^  scrape_interval: \([0-9]*\)s$/\1/p' deploy/prometheus/prometheus-k8s.yml)
[ "$(seconds SCOUT_METRICS_LINGER_SECS)" -gt $(($(seconds SCOUT_METRICS_SAMPLE_SECS) + scrape)) ] ||
  fail "a finished coordinator stops serving /metrics before its final task count is scraped"
pass "a finished coordinator serves /metrics until its final task count is scraped"

# --- Postgres Secret ---
# `helm uninstall` leaves the claim of the Postgres StatefulSet. A new password would not
# open that database, so the generated one has to stay as well.
grep -q '^ *helm.sh/resource-policy: keep$' <<<"$(render secret.yaml)" ||
  fail "helm uninstall deletes the generated Postgres password but not the database"
pass "the generated Postgres password outlives helm uninstall, as the database does"

echo "helm-chart: PASS"
