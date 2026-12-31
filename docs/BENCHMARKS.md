# Benchmarks

What Scout does on one machine, how each number was measured, and how to repeat it. Every number on
this page comes from a run; nothing is estimated. What was not measured is [listed](#not-measured).

| Question | Answer | Where |
| --- | --- | --- |
| How fast does it crawl? | 7.4 pages/s with 1 worker, 56.4 with 8, 88.6 with 16, from sites that take 100 ms to answer | [One 4-vCPU machine](#crawl-throughput) |
| How fast is a keyword search? | about 6.3 ms at the median and under 10 ms at p99, over 2,759 pages | [Same machine](#search-latency) |
| How fast does a crawl recover from a fault? | 0.2 to 8.4 s, with the snapshot unchanged | [CI runner](#recovery-from-faults) |
| How good is the ranking? | hybrid nDCG@10 0.417 against 0.303 for keyword on 10,000 real pages, graded by an LLM | [Search quality](#search-quality) |

## Crawl throughput

Measured on 2026-12-31 at commit `052f932`: a release build as plain processes on a virtual machine with
4 vCPUs (Intel Xeon, 2.10 GHz) and 15.7 GiB, Linux 6.18, PostgreSQL 16.16 with `fsync` on.

| workers | pages/s (mean) | each run | speedup | efficiency | CPU cores used, whole machine |
| ---: | ---: | --- | ---: | ---: | ---: |
| 1 | 7.4 | 7.3, 7.2, 7.5 | 1.00x | 100% | 0.37 |
| 2 | 14.7 | 14.7, 14.7, 14.8 | 2.00x | 100% | 0.60 |
| 4 | 28.3 | 28.5, 28.0, 28.3 | 3.84x | 96% | 0.97 |
| 8 | 56.4 | 56.7, 55.9, 56.6 | 7.66x | 96% | 1.78 |
| 16 | 88.6 | 96.2, 87.1, 82.6 | 12.03x | 75% | 2.40 |

- **Workload.** 32 synthetic origins with 125 pages each, every response after 100 ms. Each run crawls
  1,500 pages with a new run ID; no task failed. A worker handles one page at a time, so one worker
  could reach 10 pages/s at most.
- **Politeness is out of the way** (4 requests at once per origin, no spacing), so this measures the
  coordinator, PostgreSQL and the workers.
- **Window.** From the moment the last worker got its first page to the end of the crawl. Worker counts
  ran in the order 1 to 16, 16 to 1, 1 to 16.
- **At 16 workers** a run lasts about 17 s and the results spread by 15%, so read that row as a range.
- **An earlier version** (commit `3f76286`, same machine, day and settings) reached 6.9, 55.1 and 86.9
  pages/s with 1, 8 and 16 workers. The fixes in between made no clear difference.

```bash
cargo build --release
createdb scout_bench
python3 scripts/benchmark-local.py crawl --output bench-crawl \
  --database-url postgres://postgres@localhost:5432/scout_bench   # about 20 minutes
```

### On Kubernetes

The Helm chart on a one-node [kind](https://kind.sigs.k8s.io) cluster (GitHub `ubuntu-24.04` runner,
4 vCPU, 16 GiB), 2026-11-18, at an earlier commit. Same origins, 3,000 pages per run, 3 runs per point.

| workers | pages/s (mean) | min-max | speedup | efficiency |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 8.0 | 7.9-8.1 | 1.00x | 100% |
| 2 | 15.1 | 15.0-15.3 | 1.90x | 95% |
| 4 | 28.8 | 28.5-29.2 | 3.61x | 90% |
| 8 | 51.3 | 49.4-52.4 | 6.44x | 80% |

[![Pages per second against workers, and CPU by role](runs/reports/kubernetes-scaling-2026-11-18.svg)](runs/reports/kubernetes-scaling-2026-11-18.md)

The [report](runs/reports/kubernetes-scaling-2026-11-18.md) has the CPU, the lock waits and the time of
each RPC. To repeat it (about an hour; needs Docker, kind, kubectl and helm):

```bash
kind create cluster --config deploy/kind/cluster.yaml
docker build -t scout:kind . && kind load docker-image scout:kind --name scout
python3 scripts/benchmark-distributed-kubernetes.py --output benchmark-results \
  --workers 1 2 4 8 --repetitions 3 --pages 3000 --diagnostics
python3 scripts/analyze-distributed-scaling.py benchmark-results/results.json --markdown --svg chart.svg
```

## Search latency

Keyword queries over the HTML documentation that ships with Rust 1.97 (`std`, the Book, the Reference and
11 other parts, without `core`), crawled by Scout from a local web server. Same machine, day and commit as
the [crawl](#crawl-throughput).

| Pages | Passages | Crawl and snapshot | Index build | Index on disk | `serve` memory |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2,759 | 26,134 | 24 s | 3 s | 54 MiB | 173 MiB |

| run | requests | p50 | p95 | p99 | max |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,000 | 6.5 ms | 8.2 ms | 9.5 ms | 11.2 ms |
| 2 | 1,000 | 6.3 ms | 8.2 ms | 9.6 ms | 12.7 ms |
| 3 | 1,000 | 6.3 ms | 7.7 ms | 9.0 ms | 10.0 ms |

- **Queries.** 40 hand-written ones such as `HashMap entry or_insert` and `E0382`, 25 times each, with 10
  results. All of them found something.
- **Timing.** At the client, one request after another, each on its own connection, after 1,000 requests
  to warm up.

```bash
curl -fsSO https://static.rust-lang.org/dist/rust-docs-1.97.0-x86_64-unknown-linux-gnu.tar.xz
tar xf rust-docs-1.97.0-x86_64-unknown-linux-gnu.tar.xz
python3 scripts/benchmark-local.py search --output bench-search \
  --docs rust-docs-1.97.0-x86_64-unknown-linux-gnu/rust-docs/share/doc/rust/html
```

## Recovery from faults

From the [failure-injection suite](runs/reports/chaos-suite-2026-11-18.md) (`scripts/chaos/run.sh`,
nightly in CI): 160 pages, 3 workers, one fault in the middle of the crawl, on a GitHub `ubuntu-24.04`
runner, 2026-11-18. After each fault the snapshot had to equal that of an undisturbed crawl, and did.

| Fault | Recovery |
| --- | --- |
| Worker killed | 4.2 s until another worker had its page |
| Worker stalled for 10 s | 3.7 s until another worker had its page; the late result was refused |
| Coordinator killed | 8.4 s until the next new page |
| PostgreSQL paused for 10 s | 0.2 s after it resumed |
| Network cut for 10 s | 0.8 s after it was back |

These runs use a 4 s lease. With the default 60 s lease, a killed or stalled worker's page waits about
15 times longer. [runbook.md](runbook.md#measured-recovery) has every scenario and its counts.

## Search quality

**CI gate.** 64 labelled queries over a synthetic corpus of 64 pages. Its labels were written together
with the pages, so it catches regressions and says nothing about real documentation. CI fails when a
metric falls more than 0.02 below this baseline ([details](search-quality-gate.md)).

| Mode | nDCG@10 | Recall@10 | MRR |
| --- | ---: | ---: | ---: |
| keyword | 0.8284 | 0.9531 | 0.8298 |
| semantic | 0.9122 | 0.9922 | 0.9062 |
| hybrid | 0.8974 | 0.9766 | 0.8971 |

```bash
cargo build --locked && scripts/ci/search-quality.sh   # downloads the embedding model
```

**Real documentation.** 10,000 pages of the Rust, Python, Kubernetes and PostgreSQL documentation, on
2026-10-01. An LLM graded the results and the project owner reviewed its grades; nobody graded them
independently, and there is only about one graded page per query. The corpus and the package of queries
are not in the repository, so this run cannot be repeated from a clone
([report](runs/run-22-ticket-23-evaluation-freeze-2026-10-01.md)).

| Mode | nDCG@10 | MRR@10 | Recall@100 |
| --- | ---: | ---: | ---: |
| keyword | 0.3028 | 0.2715 | 0.3958 |
| semantic | 0.3614 | 0.3010 | 0.5417 |
| hybrid | 0.4170 | 0.3501 | 0.6250 |

Hybrid beat semantic by 0.056 nDCG@10 here (95% interval 0.013 to 0.101). On an earlier corpus of
2,000 pages its lead was 0.019, which is within the noise.

## Not measured

- **More than one machine.** Workers, coordinator, PostgreSQL and the crawled sites always shared one
  host, so no page crossed a real network.
- **Real sites at speed.** The throughput origins are synthetic, answer after a fixed 100 ms and allow
  four requests at a time. A polite crawl of a real site is limited by its request spacing (500 ms per
  origin by default), not by Scout.
- **Semantic and hybrid latency.** The embedding model could not be downloaded on the machine that ran
  the search benchmark.
- **Concurrent search load.** `serve` computes one answer at a time by design.
