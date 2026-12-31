# Scout

[![CI](https://github.com/lifrocszh/scout/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lifrocszh/scout/actions/workflows/ci.yml)
[![Chaos](https://github.com/lifrocszh/scout/actions/workflows/chaos.yml/badge.svg?branch=main)](https://github.com/lifrocszh/scout/actions/workflows/chaos.yml)
[![Kubernetes (kind)](https://github.com/lifrocszh/scout/actions/workflows/e2e-kind.yml/badge.svg?branch=main)](https://github.com/lifrocszh/scout/actions/workflows/e2e-kind.yml)

**A distributed web crawler and search engine for technical documentation, written in Rust and built
to survive crashes.** Workers fetch pages in parallel under one shared politeness budget. You can kill
a worker or the coordinator, freeze the database or cut the network mid-crawl, and the finished
snapshot still has the same pages and content as an undisturbed run. A nightly
[failure-injection suite](docs/runbook.md) checks exactly that.

- **Distributed crawl:** gRPC coordinator and workers, a PostgreSQL frontier, leases with fencing
  tokens, `robots.txt`, per-origin rate limits and adaptive backoff.
- **Search:** BM25 (Tantivy), embeddings (BGE Small in a USearch index) and a hybrid of both, over
  immutable index versions that are swapped atomically.
- **Operations:** Docker Compose, a Helm chart, Prometheus metrics and alerts, a Grafana dashboard and
  a [runbook](docs/runbook.md) with measured recovery times.

## How it works

```mermaid
flowchart TB
    subgraph crawl ["Crawl: one coordinator, N workers"]
        direction LR
        sites(["Allowlisted<br/>sites"])
        workers["Workers<br/>fetch + extract"]
        coord["Coordinator<br/>schedules tasks,<br/>accepts results"]
        pg[("PostgreSQL<br/>frontier, leases,<br/>budgets, outbox")]
        files[("Page bodies +<br/>SQLite spool")]
        sites -->|pages| workers
        workers <-->|gRPC| coord
        coord <-->|SQL| pg
        coord -->|accepted captures| files
    end
    subgraph search ["Index and search"]
        direction LR
        snap["Corpus snapshot<br/>immutable"]
        gen["Index Generation<br/>BM25 + vectors"]
        serve["scout serve<br/>HTTP API"]
        snap -->|index build| gen
        gen -->|activate| serve
    end
    extra["Optional: Kafka log,<br/>Delta lakehouse"]
    crawl -->|"materialize the spool"| search
    crawl -.->|"outbox events"| extra
```

1. The coordinator leases one URL at a time to each free worker. A worker also needs a permit from the
   shared budget before every request it sends.
2. A result, the links it found and its outbox event commit in one transaction. A worker that lost its
   lease is refused, so no page is lost or stored twice.
3. A finished crawl becomes an immutable snapshot whose ID is a hash of its contents. An index is built
   from the snapshot, validated, and then activated by replacing one pointer file.

## Quick start

Needs Docker with Compose v2. CI runs this same stack on every pull request.

```bash
git clone https://github.com/lifrocszh/scout.git && cd scout
cp .env.example .env                       # the example password is fine for a local run
docker compose up -d --scale worker=3      # crawl, index and serve a small bundled site
curl --retry 40 --retry-delay 3 --retry-all-errors -fsS http://127.0.0.1:8080/v1/readyz
curl -X POST http://127.0.0.1:8080/v1/search -H 'content-type: application/json' \
  -d '{"query":"rebalance consumer group","mode":"keyword"}'
```

The first hit is "Tutorial: scaling consumers". The first run builds the image, which takes about 5
minutes on 4 cores; to skip that, put `SCOUT_IMAGE=ghcr.io/lifrocszh/scout:latest` before
`docker compose up -d --no-build --scale worker=3` (`linux/amd64` only). `docker compose down -v`
removes everything.

<details>
<summary><b>Without Docker</b> (Rust, Python 3 and a C++ compiler; one process, no PostgreSQL)</summary>

```bash
cargo build --release && export PATH="$PWD/target/release:$PATH"
python3 -m http.server 18099 --bind 127.0.0.1 --directory data/eval/corpus >/dev/null 2>&1 &

# Crawl the 64 bundled pages into a snapshot, index it, and activate the index.
export DATA=/tmp/scout-demo && mkdir -p "$DATA/config"
SNAPSHOT=$(scout crawl --config data/eval/sources.toml --data-dir "$DATA" 2>/dev/null | grep -o 'snapshot-[0-9a-f]*' | head -1)
sed "s|@SNAPSHOT_ID@|$SNAPSHOT|" data/eval/index-profile.toml >"$DATA/config/index.toml"
GENERATION=$(scout index build --corpus "$SNAPSHOT" --data-dir "$DATA" 2>/dev/null | grep -o 'generation-[0-9a-f]*' | head -1)
scout index activate --generation "$GENERATION" --data-dir "$DATA" 2>/dev/null

scout serve --data-dir "$DATA" --bind 127.0.0.1:8080 2>/dev/null &
sleep 1
curl -X POST http://127.0.0.1:8080/v1/search -H 'content-type: application/json' \
  -d '{"query":"remove items from a vector","mode":"keyword","limit":3}'
```

`kill %1 %2` stops the web server and the search API.

</details>

[docs/usage.md](docs/usage.md) covers crawling your own sites, the search API, distributed crawls
without containers, and the Compose options.

## Results

Each measured on one 4-vCPU machine, except the ranking. [docs/BENCHMARKS.md](docs/BENCHMARKS.md) has the
hardware, the commands and what was not measured.

| | Result |
| --- | --- |
| Crawl throughput | 7.4 pages/s with 1 worker, 56.4 with 8 (7.7x), 88.6 with 16 (12x), from sites that take 100 ms to answer |
| Keyword search | about 6.3 ms at the median and under 10 ms at p99, over 2,759 pages of Rust documentation |
| Recovery | 4 s after a worker is killed, 8 s after the coordinator is, under 1 s after a database pause or network cut (with a 4 s lease; the default is 60 s) |
| Ranking | nDCG@10 of 0.417 for hybrid and 0.303 for keyword search, on 10,000 real pages with labels graded by an LLM |

## Design decisions

| Decision | Why | What it costs |
| --- | --- | --- |
| Leases with fencing tokens; workers hold no locks | A stalled worker cannot overwrite its replacement, and a crash needs no cleanup | A page can be fetched twice |
| PostgreSQL as the queue, not a broker | Deduplication, per-origin politeness and "result + new links + event" commit atomically | One run's scheduling decisions serialize on a few rows |
| At-least-once delivery, idempotent effects | Every hop can be retried, and every crash point can be tested | Every receiver has to deduplicate |
| One coordinator per run | Scheduling and rate limits stay simple and exact | It is a single point of failure, but restarts resume the run |
| Immutable, content-addressed snapshots and indexes | A failed build never reaches users, and going back is a pointer change | Each version takes its own disk space |
| Kafka behind the outbox, never in front of PostgreSQL | The log holds only accepted results, and an outage cannot stop a crawl | Kafka consumers see events slightly later |

[docs/design.md](docs/design.md) has the reasoning, and the [ADRs](docs/adr) record the decisions.

## Limitations

- **One coordinator and one PostgreSQL per crawl.** Both recover from a restart; neither is highly
  available.
- **No authentication or TLS** on the search API, the coordinator or `/metrics`. Keep them on a private
  network or behind a proxy.
- **The search API computes one answer at a time.** One more request waits and any further ones get a
  503, so concurrent load needs replicas.
- **Static HTML only.** Scout runs no JavaScript and skips PDFs.
- **Search quality rests on labels graded by an LLM.** No one graded real pages independently. The CI
  gate uses a synthetic corpus, where hybrid search scores slightly below semantic search alone.
- **Benchmarks ran on single machines** with synthetic sites, not across hosts or against the open web.

## Documentation

| Topic | |
| --- | --- |
| Usage: crawls, search API, Compose, Kafka, development | [docs/usage.md](docs/usage.md) |
| Design notes, and the decision records | [docs/design.md](docs/design.md), [docs/adr](docs/adr) |
| Benchmarks and how to repeat them | [docs/BENCHMARKS.md](docs/BENCHMARKS.md) |
| Metrics, dashboard, settings | [docs/observability.md](docs/observability.md) |
| Failures, alerts, recovery | [docs/runbook.md](docs/runbook.md) |
| Kubernetes and Helm | [docs/kubernetes.md](docs/kubernetes.md) |
| Crawl behaviour: near-duplicates, dead letters, rate limits | [docs/crawl-behaviour.md](docs/crawl-behaviour.md) |
| Search-quality gate | [docs/search-quality-gate.md](docs/search-quality-gate.md) |
| Lakehouse, Databricks pipeline | [docs/lakehouse.md](docs/lakehouse.md), [docs/phase2.md](docs/phase2.md) |

Scout is released under the [MIT License](LICENSE).
