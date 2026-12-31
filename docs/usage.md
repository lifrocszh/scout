# Using Scout

The [README](../README.md) has the overview and the quick start. This page is the reference for running
crawls, searching, and the Compose stack.

- [Build and run from source](#build-and-run-from-source)
- [Search API](#search-api)
- [Distributed crawling](#distributed-crawling)
- [Run with Docker](#run-with-docker)
- [Kafka ingestion log](#kafka-ingestion-log-optional)
- [Local demo](#local-demo)
- [Development](#development)

## Build and run from source

Requires Rust/Cargo. Crawling needs network access. Semantic and hybrid indexing downloads and
caches the BGE Small embedding model on first use.

1. Build Scout:

   ```bash
   cargo build --release
   ```

2. Create a `sources.toml` file that lists the sites Scout may crawl. Each source needs seeds,
   allowed origins, and path prefixes. See [`data/configs/sources-500.toml`](../data/configs/sources-500.toml)
   for an example. Scout respects `robots.txt` and stays within the configured URL boundaries.

   Set request budgets in the same TOML. Top-level `origin_concurrency` and
   `min_start_spacing_ms` apply to every allowed origin unless `[[origins]]` overrides them:

   ```toml
   global_concurrency = 8
   origin_concurrency = 1
   min_start_spacing_ms = 500

   [[origins]]
   origin = "https://doc.rust-lang.org"
   origin_concurrency = 2
   min_start_spacing_ms = 1000

   [[origins]]
   origin = "https://docs.python.org"
   min_start_spacing_ms = 750
   ```

   Omitted top-level spacing defaults to 500 ms (at most two starts per second per
   origin); set `min_start_spacing_ms = 0` explicitly to disable spacing.
   Concurrency caps simultaneous requests independently of start spacing. Each
   `origin` must match an allowed scheme, host, and port. Omitted fields inherit
   top-level values. `global_concurrency` caps all requests. Budgets cover page,
   `robots.txt`, sitemap, redirect, and retry requests. Sources sharing a
   `politeness_group` use the strictest member spacing for group starts. Local
   crawls also cap combined requests in that group at top-level
   `origin_concurrency`; distributed crawls cap concurrency per origin.

3. Crawl, build an index, activate it, and start the API:

   ```bash
   BIN=target/release/scout
   DATA=./data

   $BIN crawl --config sources.toml --data-dir "$DATA"
   # Copy data/eval/index-profile.toml to data/config/index.toml and set snapshot_id
   # to the ID that crawl printed.
   $BIN index build --corpus <snapshot-id> --data-dir "$DATA" --mode hybrid
   $BIN index activate --generation <generation-id> --data-dir "$DATA"
   $BIN serve --data-dir "$DATA" --bind 127.0.0.1:8080
   ```

The index profile is required and pins the snapshot, extraction settings, and model. Builds default
to `keyword-only`; choose `--mode hybrid` to enable semantic search too.

## Search API

```bash
curl -X POST http://127.0.0.1:8080/v1/search \
  -H 'content-type: application/json' \
  -d '{"query":"ownership and borrowing","mode":"hybrid","limit":10}'
```

Modes are `keyword`, `semantic`, and `hybrid`. Results group matching passages by page and include
the page URL, title, heading, and snippet. Other endpoints: `GET /v1/healthz`, `GET /v1/readyz`,
and `GET /v1/generation`.

`serve` answers one request at a time and lets one more wait; the next gets `503` with the code
`overloaded` and should be retried. `/v1/healthz` and `/v1/readyz` do not count and answer at any
load. A client has 5 seconds to send its request and 10 seconds to read the response. Each answered
request adds one line to the process's event log in `<data-dir>/logs`, except health checks. That
file is not rotated.

### Keyword queries

The query is plain text. `keyword` search, and the keyword half of `hybrid`, match its words
against the page title, heading and body, rank by BM25 with the Generation's field boosts, and
rank a page higher the more of the words it contains. Nothing in the text is an operator, so no
query is rejected as a syntax error: `std::fs`, `--verbose`, `foo:bar`, `Vec::retain` and an
unbalanced `"` all search for their words.

- A word with punctuation inside it (`std::fs`, `rust-analyzer`) matches its parts as a phrase:
  adjacent and in order.
- Double quotes mark a phrase: `"consumer group" rebalance`. An unterminated quote runs to the end
  of the query. This is the only syntax.
- `AND`, `OR`, `NOT`, `IN`, `+word`, `-word`, `field:word`, `*`, `~`, ranges and regular
  expressions are ordinary text. `rust AND python` matches pages with `rust` or `python` (or the
  word `and`), `-word` does not exclude, and `title:rust` does not filter by field. Use the
  `source` request field to filter by Source.
- Text without any word (`---`, `::`) matches nothing in keyword search: an empty `results` list,
  status 200.

The `semantic` half of `hybrid` embeds the text as written.

## Distributed crawling

For a local menu-driven workflow, run `scripts/distributed-local-ui.sh`. For direct local setup and
control, see `scripts/distributed-local.sh`. Distributed crawling requires PostgreSQL; bind the
coordinator to a trusted private interface and restrict worker access.
The same sources TOML drives `scout crawl` locally and `scout coordinator` with `scout worker`
for distributed crawls. The `distributed-local` scripts start coordinator and workers on one
machine.

Crawl-quality behaviour ([details](crawl-behaviour.md)):

- **Near-duplicates.** Materializing a Corpus writes `crawls/<run>/near-duplicates.json`: SimHash
  near-duplicate and exact-duplicate counts per origin. Near-duplicate Pages are reported, not
  removed.
- **Dead letters.** A task that uses up its attempts becomes a dead letter. Inspect and requeue
  them with `scout dlq list --run-id <run>` and `scout dlq requeue --run-id <run> (--all | --task-id <id>...)`
  (needs `SCOUT_DATABASE_URL`; only an active run can be requeued).
- **Adaptive rate limits.** A 429 or 503 doubles an origin's extra start spacing (1 s to 60 s)
  and holds it for that long or for `Retry-After` (capped at 5 min); each healthy response takes
  an eighth off. Both `scout crawl` and the coordinator apply it.

## Run with Docker

The [quick start](../README.md#quick-start) starts this stack. One image runs every role; the subcommand picks it
(`coordinator`, `worker`, `serve`, `crawl`, `index ...`). Leave out `-d` to follow the logs.

The core stack starts Postgres, a static fixture site, a coordinator with three workers, a
one-shot index build, and the search API. It crawls the fixture site (11 pages, plus a
`robots.txt`-disallowed page it must skip and a page only the sitemap lists), builds and activates
a keyword-only index, and then serves it.

- **Keyword only.** `mode` must be `keyword`: the default `hybrid` fails on a keyword-only index.
  `SCOUT_INDEX_MODE=hybrid docker compose up` builds embeddings too. The BGE Small model is not in
  the image; it downloads on first use into the `scout-models` volume (`/data/models`) and is reused
  by later builds and by `serve`. Hybrid builds are not covered by CI and need more memory than the
  keyword-only stack.
- **State.** `scout-data` (`/data`) holds the crawl spool, snapshots, index Generations and event
  logs. `pgdata` holds the crawl frontier. `docker compose down -v` deletes all three volumes.
  `docker compose down` keeps them, and the next `up` skips work that is already done.
- **Network.** The search API binds `127.0.0.1` only and has no TLS or authentication. The
  coordinator's gRPC port and Postgres are reachable only inside the Compose network.
- **Other crawls.** Copy `docker/sources.fixture.toml`, point `SCOUT_SOURCES_CONFIG_FILE` at the
  copy and set a new `SCOUT_CRAWL_RUN_ID` (see `.env.example`). On an existing volume the new
  crawl's Generation replaces the active one once it is built.
- **Published image.** The [quick start](../README.md#quick-start) shows the command. The image is `linux/amd64` only and is
  built from `main` (tags: commit SHA and `latest`) and from `v*` tags.
- **Smoke test.** `scripts/ci/compose-smoke.sh 3` is what CI runs. It starts the `obs` profile too
  and checks the metrics (see [Observability](observability.md)).
- **Failures.** The coordinator and workers restart on failure and pick the crawl up where it was.
  `scripts/chaos/run.sh` kills workers and the coordinator, pauses Postgres and cuts or slows the
  network (Toxiproxy) mid-crawl, and checks that the snapshot still matches a clean run. The
  [runbook](runbook.md) maps each failure to its symptoms, diagnosis and measured recovery time.

## Kafka ingestion log (optional)

The `kafka` profile adds Apache Kafka (official `apache/kafka` image, KRaft mode, one node), the
outbox relay and a reducer. The core stack does not change and never waits for them. The `data`
profile (every data-plane service) includes the same three.

```bash
docker compose --profile kafka up -d --scale worker=3
docker compose logs kafka-reducer | tail -n 1   # JSON summary: "parity": true, replica == live snapshot
```

- **Relay** (`scout kafka relay --follow`): reads the run's outbox in order and writes each
  accepted capture (body plus metadata) to `scout.crawl-results`, keyed by URL, and every outbox
  event to `scout.crawl-events`, keyed by run. It acknowledges an event only after Kafka did, and
  exits once the published snapshot is in Kafka. It needs Postgres and the coordinator's volume.
- **Reducer** (`scout kafka reduce --follow`): rebuilds the capture spool and the snapshot from
  Kafka alone (no Postgres, no fetches) into the `kafka-replica` volume. It exits 0 when the
  snapshot equals the live one, 1 when it does not. Offsets are stored with its output, so a
  restart resumes; a fresh `--data-dir` replays from the oldest record the log still holds.
- **Backpressure.** `SCOUT_KAFKA_RECORD_DELAY_MS=700 docker compose --profile kafka --profile obs up`
  slows the reducer down; the "Kafka ingestion log" row in Grafana shows its lag rising and
  draining while the crawl finishes at full speed.
- **Guarantees.** At least once on both hops, idempotent on `event_id`; see
  [design notes](design.md#4-kafka-behind-the-outbox-not-in-front-of-postgres). CI crashes
  the relay and the reducer mid-delivery (`tests/kafka_log.rs`) and runs this profile end to end
  (`scripts/ci/compose-kafka-checks.sh`).
- **Pruning.** To keep `scout events prune` from deleting events the relay has not sent, register
  it as a required consumer: `scout events consumer-register --consumer-id kafka-relay --required`.
  An event the relay has sent no longer waits for it; the other
  [pruning conditions](databricks/analytics-pruning.md) still apply.

## Local demo

[`demo/`](../demo/) runs the full flow — crawl, snapshot, keyword index build, activate and verify,
serve, search — behind a localhost UI. See [`demo/README.md`](../demo/README.md) for detail. Its
`--data-dir` is any data directory with an active Generation, such as the one that the
[quick start without Docker](../README.md#quick-start) leaves in `/tmp/scout-demo`:

```bash
python3 demo/server.py --data-dir /tmp/scout-demo --bind 127.0.0.1:8765
```

Then open `http://127.0.0.1:8765`. The demo uses the Python 3 standard library only, adds no
dependencies, and binds to loopback. Keyword search mode must be sent explicitly.

Smoke test: `python3 demo/smoke_test.py`

## Development

Run the test suite with `cargo test --offline`.

The Python (the lakehouse, `scripts/`, the demo and the tests) is linted and formatted with
[Ruff](https://docs.astral.sh/ruff/), configured in `ruff.toml` and pinned in the `python` CI job:
`pip install ruff==0.16.9`, then `ruff check .` and `ruff format --check .` (`ruff format .` fixes the
formatting). `python3 scripts/ci/check_md_links.py` checks the relative links in the Markdown files.

The HTTP server has no TLS or authentication. Bind it to a trusted interface or put it behind a
trusted proxy.
