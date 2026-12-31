# Observability

The coordinator, workers and `serve` expose Prometheus metrics at `/metrics`. The endpoint is off
unless you give it an address, with `--metrics-bind <addr:port>` or `SCOUT_METRICS_BIND`; the flag
wins. It is plain text with no authentication or TLS, so bind it to a private interface. The same
listener answers `GET /healthz` (200 while the process is up) and `GET /readyz` (the coordinator: serving
RPCs; a worker: its coordinator answers a heartbeat), which the Kubernetes probes use.

```bash
scout serve --data-dir data/x --bind 127.0.0.1:8080 --metrics-bind 127.0.0.1:9103
curl http://127.0.0.1:9103/metrics
```

**Prometheus and Grafana under Compose.** The `obs` profile adds both; the core stack is unchanged
without it. The processes always serve `/metrics` on ports inside the Compose network
(`coordinator:9101`, `worker:9102`, `serve:9103`), and nothing publishes them.

```bash
docker compose --profile obs up --scale worker=3
# Grafana     http://127.0.0.1:3000   dashboard "Scout overview", anonymous viewer
#                                     (admin login: GRAFANA_ADMIN_PASSWORD, default "admin")
# Prometheus  http://127.0.0.1:9090
```

The default fixture crawl ends in a few seconds. To watch a crawl live, slow it down and start on
fresh volumes (a finished crawl is not repeated):

```bash
docker compose --profile obs down -v
SCOUT_SOURCES_CONFIG_FILE=./docker/sources.fixture-slow.toml docker compose --profile obs up --scale worker=3
```

The coordinator and workers exit when the crawl ends, and Prometheus then marks their series stale.
Grafana still draws the history; instant queries do not see them, so use `max_over_time(...)`
(the dashboard's tiles do). The coordinator keeps serving for 8 seconds after the crawl, so that its
final task counts are scraped; `SCOUT_METRICS_LINGER_SECS=10` sets this for the coordinator and the
workers, so a short crawl still gets a last scrape of both. The smoke test sets it.

The dashboard (`deploy/grafana/dashboards/scout.json`) shows throughput, frontier depth by status,
lease expirations and renewals, fencing rejections, crawl quality (dead letters, throttling,
adaptive backoff, near-duplicate rate per origin), DB pool wait, search latency and, with the
`kafka` profile, relay lag, consumer lag per partition and replay parity. Grafana loads
it, and the Prometheus data source, from `deploy/grafana/provisioning/` on start. Prometheus
(Apache-2.0) and Grafana OSS (AGPL-3.0) run as unmodified upstream images, pinned in `compose.yaml`.

Prometheus also loads the alert rules in `deploy/prometheus/alerts.yml` (stalled crawl, dead-letter
queue growing, workers missing, coordinator or search API down, search errors, Kafka relay lag). They
show on its Alerts page, http://127.0.0.1:9090/alerts; Scout ships no Alertmanager. What each alert
means and what to do about it is in [docs/runbook.md](runbook.md#alerts).

| Metric | Type | Process | Meaning |
| --- | --- | --- | --- |
| `scout_pages_fetched_total{outcome}` | counter | worker | Page fetches: `success`, `http_error`, `transport_error`, `body_error` |
| `scout_task_claims_total` | counter | coordinator | Tasks leased to workers |
| `scout_task_completions_total{outcome}` | counter | coordinator | Results: `accepted`, `duplicate`, `stale` |
| `scout_task_failures_total{outcome}` | counter | coordinator | Reported failures: `retry` (requeued), `failed` (attempts used up) |
| `scout_lease_renewals_total{outcome}` | counter | coordinator | `renewed`, `rejected` |
| `scout_lease_expirations_total` | counter | coordinator | Expired leases taken over by a later claim |
| `scout_stale_results_total{rpc}` | counter | coordinator | Calls refused by lease fencing, by RPC |
| `scout_origin_requests_total{origin,kind}` | counter | coordinator | Request permits granted per Source origin (`page`, `robots`, `sitemap`) |
| `scout_frontier_tasks{status}` | gauge | coordinator | Tasks by status, sampled from Postgres |
| `scout_frontier_expired_leases` | gauge | coordinator | Leased tasks past their deadline, not yet reclaimed |
| `scout_frontier_dead_letter_requeues` | gauge | coordinator | Dead letters moved back to `pending` by `scout dlq requeue` (the queue itself is `scout_frontier_tasks{status="failed"}`) |
| `scout_origin_throttle_responses_total{origin}` | counter | coordinator | 429/503 responses that slowed an origin down |
| `scout_origin_backoff_milliseconds{origin}` | gauge | coordinator | Adaptive extra start spacing per origin |
| `scout_db_pool_wait_seconds` | histogram | coordinator | Wait for a free Postgres connection |
| `scout_db_pool_connections`, `scout_db_pool_connections_in_use` | gauge | coordinator | General pool size and use |
| `scout_search_duration_seconds{mode}` | histogram | serve | Search time per mode |
| `scout_search_requests_total{mode,outcome}` | counter | serve | Searches: `ok`, `error` |
| `scout_http_requests_total{route,status}` | counter | serve | Responses per route (unknown paths count as `other`) |
| `scout_corpus_pages{origin}`, `scout_corpus_near_duplicate_pages{origin}`, `scout_corpus_exact_duplicate_aliases{origin}` | gauge | serve | Duplicate counts of the active Generation's Corpus, from its `near-duplicates.json` (set when a search first loads the Generation) |
| `scout_kafka_relay_pending_events` | gauge | kafka-relay | Outbox events of the run not yet written to Kafka (relay lag) |
| `scout_kafka_relayed_records_total{topic}`, `scout_kafka_relay_failures_total` | counter | kafka-relay | Records written per topic; failed attempts that will be retried |
| `scout_kafka_consumer_lag_records{topic,partition}` | gauge | kafka-reducer | High watermark minus the reducer's next offset |
| `scout_kafka_consumed_records_total{topic,outcome}` | counter | kafka-reducer | Records read: `applied`, `duplicate` (skipped by event ID), `other_run` |
| `scout_kafka_snapshot_parity` | gauge | kafka-reducer | 1 when the replayed snapshot equals the live one, 0 when not |
| `scout_build_info{role,version}` | gauge | all | Always 1 |

Labels are bounded: origins come from the configured Sources, and a family holds at most 512
series (more fold into `overflow`). URLs and task IDs are never labels.

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `SCOUT_METRICS_BIND` | unset (off) | `/metrics` address; `--metrics-bind` overrides it |
| `SCOUT_METRICS_LINGER_SECS` | `0` (coordinator: Compose `8`, chart `12`) | Keep serving this long after the process finishes |
| `SCOUT_METRICS_SAMPLE_SECS` | `5` (Compose: `2`) | Coordinator: how often to sample frontier depth |
| `SCOUT_WORKER_DRAIN_SECS` | `20` | Worker: seconds an in-flight task may run after SIGTERM/SIGINT before its lease is released |
| `SCOUT_WORKER_IDLE_WHEN_DONE` | unset | Worker: when `1`/`true`, wait to be stopped after the crawl ends instead of exiting |
| `SCOUT_KAFKA_BOOTSTRAP` | unset | `scout kafka relay` and `reduce`: Kafka brokers (`host:port,...`); `--bootstrap` overrides it |
| `SCOUT_FAULT_KAFKA_ABORT` | unset | Kafka relay/reducer, tests only: `relay-after-produce:<n>` or `reduce-after-apply:<n>` aborts the process the n-th time it gets there (`tests/kafka_log.rs`) |
| `SCOUT_FAULT_STALL_FIRST_LEASE_SECS` | unset | Worker, tests only: hold the first result this long without renewing its lease, so fencing must reject it (`scripts/chaos`) |

With `/metrics` on, the coordinator opens one extra Postgres connection, outside its pool, and
runs one grouped count over the run's tasks every sample interval for the frontier gauges. Scrapes
never wait on the database.
