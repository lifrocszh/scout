//! PostgreSQL contract for the dead-letter queue and adaptive origin pacing.
//! Each test owns and deletes its run. Pacing assertions read persisted state, and the only
//! timing they rely on is a hold of a second or more, so a slow CI host cannot flip them.
use super::dead_letters::DeadLetterSelection;
use super::*;
use crate::crawl::throttle::{MIN_BACKOFF_MS, backoff_after_healthy};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct TestRun {
    database_url: String,
    run_id: String,
}

impl TestRun {
    fn new(label: &str) -> (Self, FrontierStore) {
        let database_url = std::env::var("SCOUT_TEST_DATABASE_URL")
            .expect("set SCOUT_TEST_DATABASE_URL to a disposable PostgreSQL database");
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let run = Self {
            database_url,
            run_id: format!("behaviour-{label}-{}-{stamp}", std::process::id()),
        };
        let mut store = FrontierStore::connect(&run.database_url).unwrap();
        store.apply_migrations().unwrap();
        (run, store)
    }

    fn configure(&self, store: &mut FrontierStore, spacing: Duration) {
        let limits = RequestPolicyLimits {
            global_concurrency: 4,
            origin_concurrency: 1,
            min_start_spacing: spacing,
            request_timeout: Duration::from_secs(30),
            permit_safety_margin: Duration::from_secs(5),
            robots_cache_ttl: Duration::from_secs(60),
            max_total_attempts: 100,
            max_pending_requests: 32,
        };
        let digest = sha256_hex(self.run_id.as_bytes());
        store
            .configure_run(&self.run_id, &digest, limits, &[])
            .unwrap();
    }

    fn acquire(&self, store: &mut FrontierStore, request_id: &str, origin: &str) -> PermitDecision {
        store
            .try_acquire_request_permit(&self.run_id, "w", request_id, origin, origin, "page")
            .unwrap()
    }

    fn release(
        &self,
        store: &mut FrontierStore,
        decision: PermitDecision,
        outcome: &str,
        retry_after_ms: Option<u64>,
    ) {
        let PermitDecision::Acquired(grant) = decision else {
            panic!("expected a request permit, got {decision:?}");
        };
        assert!(
            store
                .report_request_outcome(&self.run_id, "w", grant.permit_id, outcome, retry_after_ms)
                .unwrap()
        );
    }

    fn hold_ms(&self, store: &mut FrontierStore, origin: &str) -> i64 {
        store
            .client
            .query_one(
                "SELECT COALESCE(ceil(extract(epoch FROM max(next_allowed_at) - clock_timestamp())
                                 * 1000), 0)::BIGINT
                 FROM scout_crawl_request_spacing WHERE crawl_run_id = $1 AND schedule_key = $2",
                &[&self.run_id, &origin],
            )
            .unwrap()
            .get(0)
    }

    /// Let the next request start without waiting out a spacing hold.
    fn clear_hold(&self, store: &mut FrontierStore) {
        store
            .client
            .execute(
                "UPDATE scout_crawl_request_spacing SET next_allowed_at = clock_timestamp()
                 WHERE crawl_run_id = $1",
                &[&self.run_id],
            )
            .unwrap();
    }
}

impl Drop for TestRun {
    fn drop(&mut self) {
        if let Ok(mut client) = Client::connect(&self.database_url, postgres::NoTls) {
            let _ = client.execute(
                "DELETE FROM scout_crawl_runs WHERE crawl_run_id = $1",
                &[&self.run_id],
            );
        }
    }
}

fn lease() -> LeaseTiming {
    LeaseTiming::for_request_timeout(Duration::from_secs(30)).unwrap()
}

#[test]
#[ignore = "requires a disposable PostgreSQL database in SCOUT_TEST_DATABASE_URL"]
fn postgres_retry_exhausted_tasks_dead_letter_and_requeue_with_a_fresh_budget() {
    let (run, mut store) = TestRun::new("dlq");
    store
        .ensure_run(&run.run_id, &sha256_hex(run.run_id.as_bytes()))
        .unwrap();
    let broken = "https://broken.example/missing";
    let healthy = "https://broken.example/ok";
    store.enqueue_url(&run.run_id, "docs", healthy, 2).unwrap();
    let task = store.claim_one(&run.run_id, "w", lease()).unwrap().unwrap();
    assert_eq!(task.normalized_url, healthy);
    assert!(store.complete_task(&task).unwrap());
    store.enqueue_url(&run.run_id, "docs", broken, 2).unwrap();

    // Two failed attempts exhaust the broken URL; the first is only a retry.
    let mut dead_task_id = None;
    for expected in [TaskStatus::Pending, TaskStatus::Failed] {
        store
            .client
            .execute(
                "UPDATE scout_crawl_tasks SET retry_at = clock_timestamp()
                 WHERE crawl_run_id = $1 AND status = 'pending'",
                &[&run.run_id],
            )
            .unwrap();
        let task = store.claim_one(&run.run_id, "w", lease()).unwrap().unwrap();
        assert_eq!(task.normalized_url, broken);
        let status = store
            .fail_task(&task, "HTTP 500 from fixture", Duration::from_millis(1))
            .unwrap();
        assert_eq!(status, Some(expected));
        dead_task_id = Some(task.task_id);
    }
    let dead_task_id = dead_task_id.unwrap();

    let listing = store.list_dead_letters(&run.run_id, 10).unwrap();
    assert_eq!(listing.run_status, "active");
    assert_eq!(listing.total, 1);
    let entry = &listing.entries[0];
    assert_eq!(entry.task_id, dead_task_id);
    assert_eq!(entry.normalized_url, broken);
    assert_eq!(entry.origin, "https://broken.example");
    assert_eq!((entry.task_attempt_count, entry.max_task_attempts), (2, 2));
    assert_eq!(entry.last_error.as_deref(), Some("HTTP 500 from fixture"));
    assert!(entry.dead_lettered_at_unix_ms > 0);
    assert_eq!(entry.dead_letter_requeues, 0);
    assert_eq!(store.task_status_counts(&run.run_id).unwrap().failed, 1);

    // Unknown IDs are reported back, never silently ignored.
    let outcome = store
        .requeue_dead_letters(
            &run.run_id,
            &DeadLetterSelection::Tasks(vec![dead_task_id, 999_999_999]),
        )
        .unwrap();
    assert_eq!(outcome.requeued_task_ids, vec![dead_task_id]);
    assert_eq!(outcome.skipped_task_ids, vec![999_999_999]);
    assert_eq!(store.list_dead_letters(&run.run_id, 10).unwrap().total, 0);
    assert_eq!(store.dead_letter_requeue_count(&run.run_id).unwrap(), 1);

    // The requeued task is due now and has its whole attempt budget back.
    let again = store
        .claim_one(&run.run_id, "w2", lease())
        .unwrap()
        .unwrap();
    assert_eq!(again.task_id, dead_task_id);
    assert_eq!(again.task_attempt_count, 1);
    assert!(store.complete_task(&again).unwrap());

    // Requeueing again finds nothing, and a run that is no longer active refuses.
    let outcome = store
        .requeue_dead_letters(&run.run_id, &DeadLetterSelection::All)
        .unwrap();
    assert!(outcome.requeued_task_ids.is_empty());
    store
        .client
        .execute(
            "UPDATE scout_crawl_runs SET status = 'completed' WHERE crawl_run_id = $1",
            &[&run.run_id],
        )
        .unwrap();
    let error = store
        .requeue_dead_letters(&run.run_id, &DeadLetterSelection::All)
        .unwrap_err();
    assert!(
        error.message.contains("only an active run"),
        "{}",
        error.message
    );
    assert!(store.list_dead_letters("no-such-run", 10).is_err());
}

#[test]
#[ignore = "requires a disposable PostgreSQL database in SCOUT_TEST_DATABASE_URL"]
fn postgres_lease_expiry_on_the_final_attempt_dead_letters_the_task() {
    let (run, mut store) = TestRun::new("dlq-lease");
    store
        .ensure_run(&run.run_id, &sha256_hex(run.run_id.as_bytes()))
        .unwrap();
    let url = "https://stall.example/page";
    store.enqueue_url(&run.run_id, "docs", url, 1).unwrap();
    let task = store.claim_one(&run.run_id, "w", lease()).unwrap().unwrap();
    // Expire the lease in the database rather than by waiting for it.
    store
        .client
        .execute(
            "UPDATE scout_crawl_tasks SET lease_deadline = clock_timestamp() - interval '1 second'
             WHERE task_id = $1",
            &[&task.task_id],
        )
        .unwrap();
    assert!(
        store
            .claim_one(&run.run_id, "w2", lease())
            .unwrap()
            .is_none()
    );
    let listing = store.list_dead_letters(&run.run_id, 10).unwrap();
    assert_eq!(listing.total, 1);
    assert_eq!(listing.entries[0].task_id, task.task_id);
    assert_eq!(
        listing.entries[0].last_error.as_deref(),
        Some("lease expired after final task attempt")
    );
}

#[test]
#[ignore = "requires a disposable PostgreSQL database in SCOUT_TEST_DATABASE_URL"]
fn postgres_throttled_origin_backs_off_and_recovers_while_others_keep_going() {
    let (run, mut store) = TestRun::new("throttle");
    run.configure(&mut store, Duration::ZERO);
    let slow = "https://slow.example";
    let fast = "https://fast.example";

    // Healthy responses on a fresh origin write no pacing state at all.
    let decision = run.acquire(&mut store, "fast-0", fast);
    run.release(&mut store, decision, "success", None);
    assert_eq!(store.origin_throttle(&run.run_id, fast).unwrap(), None);

    // A 429 sets the floor backoff and holds the origin; other origins are unaffected.
    let decision = run.acquire(&mut store, "slow-0", slow);
    run.release(&mut store, decision, "http_429", None);
    let throttle = store.origin_throttle(&run.run_id, slow).unwrap().unwrap();
    assert_eq!(throttle.backoff_ms, MIN_BACKOFF_MS as i64);
    assert_eq!(throttle.throttle_responses, 1);
    assert!(run.hold_ms(&mut store, slow) > 0);
    assert!(matches!(
        run.acquire(&mut store, "slow-1", slow),
        PermitDecision::Waiting(_)
    ));
    let decision = run.acquire(&mut store, "fast-1", fast);
    run.release(&mut store, decision, "success", None);
    // The queued slow request must not block a later fast one either.
    assert!(
        store
            .cancel_request_wait(&run.run_id, "w", "slow-1")
            .unwrap()
    );

    // Retry-After wins when it is longer than the backoff, and 503 counts like 429.
    run.clear_hold(&mut store);
    let decision = run.acquire(&mut store, "slow-2", slow);
    run.release(&mut store, decision, "http_503", Some(60_000));
    let throttle = store.origin_throttle(&run.run_id, slow).unwrap().unwrap();
    assert_eq!(throttle.backoff_ms, 2 * MIN_BACKOFF_MS as i64);
    assert_eq!(throttle.throttle_responses, 2);
    assert!(run.hold_ms(&mut store, slow) > 30_000);

    // A granted request spaces the next start by the backoff even without a new 429.
    run.clear_hold(&mut store);
    let decision = run.acquire(&mut store, "slow-3", slow);
    assert!(run.hold_ms(&mut store, slow) > 1_000);
    // Healthy responses decay the backoff; other server errors leave it alone.
    run.release(&mut store, decision, "http_500", None);
    assert_eq!(
        store
            .origin_throttle(&run.run_id, slow)
            .unwrap()
            .unwrap()
            .backoff_ms,
        2 * MIN_BACKOFF_MS as i64
    );
    run.clear_hold(&mut store);
    let decision = run.acquire(&mut store, "slow-4", slow);
    run.release(&mut store, decision, "success", None);
    assert_eq!(
        store
            .origin_throttle(&run.run_id, slow)
            .unwrap()
            .unwrap()
            .backoff_ms,
        backoff_after_healthy(2 * MIN_BACKOFF_MS) as i64
    );

    // A duplicate release of the same permit does not apply the outcome twice.
    run.clear_hold(&mut store);
    let PermitDecision::Acquired(grant) = run.acquire(&mut store, "slow-5", slow) else {
        panic!("expected a permit");
    };
    for _ in 0..2 {
        assert!(
            store
                .report_request_outcome(&run.run_id, "w", grant.permit_id, "http_429", None)
                .unwrap()
        );
    }
    assert_eq!(
        store
            .origin_throttle(&run.run_id, slow)
            .unwrap()
            .unwrap()
            .throttle_responses,
        3
    );
}

/// Task rows read by the scans of an `EXPLAIN ANALYZE` text plan, kept or filtered out.
fn task_rows_read(plan: &[String]) -> f64 {
    let number_after = |line: &str, label: &str| -> Option<f64> {
        let rest = &line[line.rfind(label)? + label.len()..];
        rest.split([' ', ')']).next()?.parse().ok()
    };
    let mut rows = 0.0;
    let mut in_task_scan = false;
    for line in plan {
        if line.contains("(cost=") {
            in_task_scan = line.contains("Scan") && line.contains(" on scout_crawl_tasks");
            if in_task_scan {
                rows += number_after(line, " rows=").unwrap_or(0.0)
                    * number_after(line, "loops=").unwrap_or(0.0);
            }
        } else if in_task_scan {
            rows += number_after(line, "Rows Removed by Filter: ").unwrap_or(0.0);
        }
    }
    rows
}

#[test]
#[ignore = "requires a disposable PostgreSQL database in SCOUT_TEST_DATABASE_URL"]
fn postgres_claim_reads_a_few_rows_of_a_large_frontier_in_rotation_order() {
    let (run, mut store) = TestRun::new("claim-plan");
    store
        .ensure_run(&run.run_id, &sha256_hex(run.run_id.as_bytes()))
        .unwrap();
    let keys = [
        "https://a.example",
        "https://b.example",
        "https://c.example",
    ];
    // Hosts whose tasks all wait for a retry, or belong to a Source that met its quota, come up
    // in every rotation.
    for (key, source, due) in [
        ("https://aa.example", "docs", false),
        ("https://bb.example", "met", true),
    ] {
        store
            .client
            .execute(
                "INSERT INTO scout_crawl_tasks(crawl_run_id, source_id, origin, schedule_key,
                     normalized_url, max_task_attempts, idempotency_key, retry_at)
                 SELECT $1, $3, $2, $2, $2 || '/' || page, 2,
                        encode(sha256(($1 || $2 || page)::BYTEA), 'hex'),
                        clock_timestamp() + CASE WHEN $4 THEN interval '-1 hour'
                                                 ELSE interval '1 hour' END
                 FROM generate_series(1, 7000) AS page",
                &[&run.run_id, &key, &source, &due],
            )
            .unwrap();
    }
    for (index, key) in keys.iter().enumerate() {
        // The lowest task IDs of each key are not claimable yet.
        store
            .client
            .execute(
                "INSERT INTO scout_crawl_tasks(crawl_run_id, source_id, origin, schedule_key,
                     normalized_url, max_task_attempts, idempotency_key, retry_at)
                 SELECT $1, 'docs', $2, $2, $2 || '/' || page, 2,
                        encode(sha256(($1 || $2 || page)::BYTEA), 'hex'),
                        clock_timestamp() + CASE WHEN page <= 3 THEN interval '1 hour'
                                                 ELSE interval '-1 hour' END
                 FROM generate_series(1, $3::INTEGER) AS page",
                &[&run.run_id, key, &(7_000 - index as i32)],
            )
            .unwrap();
    }

    // Two keys lie ahead of the cursor, then it wraps around past the last one.
    for (step, expected) in [0, 1, 2, 0, 1, 2, 0].into_iter().enumerate() {
        let lease_ms = 60_000_i64;
        let excluded = ["met".to_owned()];
        let mut tx = store.client.transaction().unwrap();
        let plan = tx
            .query(
                &format!("EXPLAIN (ANALYZE, TIMING OFF) {CLAIM_ONE_TASK}"),
                &[&run.run_id, &"planner", &lease_ms, &&excluded[..]],
            )
            .unwrap()
            .iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>();
        tx.rollback().unwrap();
        let text = plan.join("\n");
        let rows = task_rows_read(&plan);
        assert!(
            (1.0..50.0).contains(&rows),
            "claim {step} read {rows} task rows:\n{text}"
        );

        let task = store
            .claim_one_excluding(&run.run_id, "w", lease(), &excluded)
            .unwrap()
            .unwrap();
        assert_eq!(
            task.normalized_url,
            format!("{}/{}", keys[expected], 4 + step / keys.len())
        );
    }
}

#[test]
#[ignore = "requires a disposable PostgreSQL database in SCOUT_TEST_DATABASE_URL"]
fn postgres_discoveries_count_the_frontier_only_near_the_cap() {
    let (run, mut store) = TestRun::new("frontier-bound");
    store
        .ensure_run(&run.run_id, &sha256_hex(run.run_id.as_bytes()))
        .unwrap();
    for seed in 0..4 {
        store
            .enqueue_url(
                &run.run_id,
                "docs",
                &format!("https://a.example/seed-{seed}"),
                2,
            )
            .unwrap();
    }
    let mut page = 0;
    // Completes one task that found `links` new URLs; returns how many were accepted.
    let mut complete = |store: &mut FrontierStore, links: usize| {
        let task = store.claim_one(&run.run_id, "w", lease()).unwrap().unwrap();
        let discovered = (0..links)
            .map(|_| {
                page += 1;
                DiscoveredTask {
                    source_id: "docs".into(),
                    normalized_url: format!("https://a.example/{page}"),
                    schedule_key: "https://a.example".into(),
                }
            })
            .collect::<Vec<_>>();
        match store
            .accept_task_result(
                &task,
                &sha256_hex(task.normalized_url.as_bytes()),
                None,
                "http_404",
                &discovered,
                0,
                2,
                8,
            )
            .unwrap()
        {
            CompletionAcceptance::Accepted {
                accepted_discovered_count,
                ..
            } => accepted_discovered_count,
            other => panic!("unexpected acceptance {other:?}"),
        }
    };
    let bound = |store: &mut FrontierStore| -> Option<i64> {
        store
            .client
            .query_one(
                "SELECT unfinished_upper_bound FROM scout_crawl_task_scheduler
                 WHERE crawl_run_id=$1",
                &[&run.run_id],
            )
            .unwrap()
            .get(0)
    };

    assert_eq!(bound(&mut store), None);
    assert_eq!(complete(&mut store, 2), 2);
    assert_eq!(bound(&mut store), Some(6), "four seeds and two pages");
    // The completed tasks have left the frontier, but nothing had to count it.
    assert_eq!(complete(&mut store, 1), 1);
    assert_eq!(complete(&mut store, 1), 1);
    assert_eq!(bound(&mut store), Some(8));
    // 8 + 4 passes the cap of 8, so this one counts: 5 are left, and 3 more fit.
    assert_eq!(complete(&mut store, 4), 3);
    assert_eq!(bound(&mut store), Some(8));
    assert_eq!(complete(&mut store, 3), 1, "the cap still holds");

    // A requeued dead letter is unfinished again.
    let task = store.claim_one(&run.run_id, "w", lease()).unwrap().unwrap();
    store
        .client
        .execute(
            "UPDATE scout_crawl_tasks SET status='failed', dead_lettered_at=clock_timestamp(),
                 lease_owner=NULL, lease_deadline=NULL WHERE task_id=$1",
            &[&task.task_id],
        )
        .unwrap();
    assert_eq!(
        store
            .requeue_dead_letters(&run.run_id, &DeadLetterSelection::Tasks(vec![task.task_id]))
            .unwrap()
            .requeued_task_ids,
        [task.task_id]
    );
    assert_eq!(bound(&mut store), None);
    assert_eq!(complete(&mut store, 2), 1, "the requeued task counts");
}

#[test]
#[ignore = "requires a disposable PostgreSQL database in SCOUT_TEST_DATABASE_URL"]
fn postgres_dispatch_checks_do_not_walk_a_large_frontier() {
    let (run, mut store) = TestRun::new("dispatch-plan");
    store
        .ensure_run(&run.run_id, &sha256_hex(run.run_id.as_bytes()))
        .unwrap();
    assert!(!store.has_unfinished_tasks(&run.run_id).unwrap());
    store
        .client
        .execute(
            "INSERT INTO scout_crawl_tasks(crawl_run_id, source_id, origin, schedule_key,
                 normalized_url, max_task_attempts, idempotency_key, retry_at)
             SELECT $1, 'docs', 'https://a.example', 'https://a.example',
                    'https://a.example/' || page, 2,
                    encode(sha256(($1 || page)::BYTEA), 'hex'),
                    clock_timestamp() + page * interval '1 minute'
             FROM generate_series(1, 7000) AS page",
            &[&run.run_id],
        )
        .unwrap();
    assert!(store.has_unfinished_tasks(&run.run_id).unwrap());

    let excluded: &[String] = &[];
    let reference = store.dispatch_clock_ms().unwrap();
    let checks: [(&str, &[&(dyn postgres::types::ToSql + Sync)]); 2] = [
        (tasks::HAS_UNFINISHED_TASK, &[&run.run_id]),
        (
            request_policy::NEXT_DISPATCH_DEADLINE,
            &[&run.run_id, &true, &true, &excluded, &3600_i64, &reference],
        ),
    ];
    for (statement, parameters) in checks {
        let plan = store
            .client
            .query(
                &format!("EXPLAIN (ANALYZE, TIMING OFF) {statement}"),
                parameters,
            )
            .unwrap()
            .iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>();
        let rows = task_rows_read(&plan);
        assert!(rows < 50.0, "read {rows} task rows:\n{}", plan.join("\n"));
    }
    let delay = store
        .next_dispatch_delay(&run.run_id, true, true, excluded, 3600, reference)
        .unwrap()
        .unwrap();
    assert!((Duration::from_secs(50)..=Duration::from_secs(61)).contains(&delay));
}
