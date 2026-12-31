use super::{
    CLAIM_ONE_TASK, ClaimedTask, FrontierStore, LeaseTiming, TaskStatus, duration_millis,
    validate_digest, validate_schedule_key,
};
use crate::error::Error;
use crate::observability::metrics;
use crate::storage::sha256_hex;
use crate::url::{normalize_url, origin_key};
use ::url::Url;
use std::time::Duration;

pub(super) const HAS_UNFINISHED_TASK: &str = "SELECT EXISTS (
    SELECT 1 FROM scout_crawl_tasks
    WHERE crawl_run_id = $1 AND status IN ('pending', 'leased'))";

impl FrontierStore {
    pub(crate) fn live_leased_task_count_excluding(
        &mut self,
        run_id: &str,
        excluded_source_ids: &[String],
    ) -> Result<usize, Error> {
        let count: i64 = self
            .client
            .query_one(
                "SELECT count(*) FROM scout_crawl_tasks
                 WHERE crawl_run_id=$1 AND status='leased'
                   AND lease_deadline > clock_timestamp()
                   AND NOT (source_id = ANY($2::TEXT[]))",
                &[&run_id, &excluded_source_ids],
            )
            .map_err(|error| Error::database("count live leased crawl tasks", &error))?
            .get(0);
        usize::try_from(count).map_err(|_| Error::storage("live task count does not fit memory"))
    }

    /// Time until the next live lease runs out; `None` without one.
    pub(crate) fn next_lease_expiry(&mut self, run_id: &str) -> Result<Option<Duration>, Error> {
        let millis: Option<i64> = self
            .client
            .query_one(
                "SELECT ceil(extract(epoch FROM min(lease_deadline) - clock_timestamp()) * 1000)::BIGINT
                 FROM scout_crawl_tasks
                 WHERE crawl_run_id = $1 AND status = 'leased'
                   AND lease_deadline > statement_timestamp()",
                &[&run_id],
            )
            .map_err(|error| Error::database("read next lease deadline", &error))?
            .get(0);
        Ok(millis.map(|millis| Duration::from_millis(millis.max(1) as u64)))
    }

    pub(crate) fn mark_run_failed(&mut self, run_id: &str) -> Result<(), Error> {
        self.client
            .execute(
                "UPDATE scout_crawl_runs SET status = 'failed' WHERE crawl_run_id = $1",
                &[&run_id],
            )
            .map_err(|error| Error::database("mark crawl run failed", &error))?;
        Ok(())
    }

    /// The stop reason of a completed run; `None` while it has not completed.
    pub(crate) fn completed_run_stop_reason(
        &mut self,
        run_id: &str,
    ) -> Result<Option<String>, Error> {
        self.client
            .query_opt(
                "SELECT stop_reason FROM scout_crawl_runs
                 WHERE crawl_run_id = $1 AND status = 'completed'",
                &[&run_id],
            )
            .map(|row| row.and_then(|row| row.get(0)))
            .map_err(|error| Error::database("read crawl stop reason", &error))
    }

    pub(crate) fn run_is_completed(&mut self, run_id: &str) -> Result<bool, Error> {
        self.client
            .query_opt(
                "SELECT 1 FROM scout_crawl_runs
                 WHERE crawl_run_id = $1 AND status = 'completed'",
                &[&run_id],
            )
            .map(|row| row.is_some())
            .map_err(|error| Error::database("read crawl run status", &error))
    }

    #[expect(dead_code, reason = "not yet wired into scheduled-run cleanup")]
    pub(crate) fn discard_unstarted_run(&mut self, run_id: &str) -> Result<(), Error> {
        self.client.execute(
            "DELETE FROM scout_crawl_runs AS run
             WHERE run.crawl_run_id=$1 AND run.status='active'
               AND NOT EXISTS (SELECT 1 FROM scout_crawl_tasks WHERE crawl_run_id=run.crawl_run_id)
               AND NOT EXISTS (SELECT 1 FROM scout_crawl_events WHERE crawl_run_id=run.crawl_run_id)",
            &[&run_id],
        ).map_err(|error| Error::database("discard empty scheduled crawl run", &error))?;
        Ok(())
    }

    /// Insert a run once; an existing ID is resumable only with the original digest.
    pub(crate) fn ensure_run(&mut self, run_id: &str, config_digest: &str) -> Result<bool, Error> {
        validate_digest(config_digest, "crawl config digest")?;
        if run_id.trim().is_empty() {
            return Err(Error::invalid("crawl_run_id must not be empty"));
        }
        let inserted = self
            .client
            .execute(
                "INSERT INTO scout_crawl_runs(crawl_run_id, config_digest)
                 VALUES ($1, $2)
                 ON CONFLICT (crawl_run_id) DO NOTHING",
                &[&run_id, &config_digest],
            )
            .map_err(|error| Error::database("persist crawl run identity", &error))?
            > 0;
        let stored = self
            .client
            .query_one(
                "SELECT config_digest,status FROM scout_crawl_runs WHERE crawl_run_id = $1",
                &[&run_id],
            )
            .map_err(|error| Error::database("read crawl run identity", &error))?;
        let stored_digest: String = stored.get(0);
        if stored.get::<_, String>(1) == "failed" {
            return Err(Error::invalid(
                "failed crawl run cannot resume; start a new run after repairing storage",
            ));
        }
        if stored_digest != config_digest {
            return Err(Error::invalid(format!(
                "crawl run {run_id:?} has config digest {stored_digest}; refusing resume with {config_digest}"
            )));
        }
        self.client
            .execute(
                "INSERT INTO scout_crawl_task_scheduler(crawl_run_id)
                 VALUES ($1) ON CONFLICT (crawl_run_id) DO NOTHING",
                &[&run_id],
            )
            .map_err(|error| Error::database("initialize task schedule cursor", &error))?;
        Ok(inserted)
    }

    /// Keep the configured crawl duration anchored to the persisted run creation time,
    /// including when a coordinator resumes after a restart.
    pub(crate) fn run_duration_exceeded(
        &mut self,
        run_id: &str,
        max_duration: Duration,
    ) -> Result<bool, Error> {
        let max_seconds = i64::try_from(max_duration.as_secs())
            .map_err(|_| Error::invalid("max crawl duration is too large"))?;
        self.client
            .query_opt(
                "SELECT created_at + ($2::BIGINT * interval '1 second') <= clock_timestamp()
                 FROM scout_crawl_runs WHERE crawl_run_id = $1",
                &[&run_id, &max_seconds],
            )
            .map_err(|error| Error::database("check crawl duration", &error))?
            .map(|row| row.get(0))
            .ok_or_else(|| Error::storage(format!("crawl run {run_id:?} does not exist")))
    }

    /// Add one logical URL task. Re-enqueueing the same run/source/URL is harmless.
    #[cfg(test)]
    pub(crate) fn enqueue_url(
        &mut self,
        run_id: &str,
        source_id: &str,
        normalized_url: &str,
        max_task_attempts: i32,
    ) -> Result<bool, Error> {
        self.enqueue_url_with_schedule(run_id, source_id, normalized_url, max_task_attempts, None)
    }

    pub(crate) fn enqueue_scheduled_url(
        &mut self,
        run_id: &str,
        source_id: &str,
        normalized_url: &str,
        max_task_attempts: i32,
        schedule_key: &str,
    ) -> Result<bool, Error> {
        self.enqueue_url_with_schedule(
            run_id,
            source_id,
            normalized_url,
            max_task_attempts,
            Some(schedule_key),
        )
    }

    fn enqueue_url_with_schedule(
        &mut self,
        run_id: &str,
        source_id: &str,
        normalized_url: &str,
        max_task_attempts: i32,
        schedule_key: Option<&str>,
    ) -> Result<bool, Error> {
        if source_id.trim().is_empty() || max_task_attempts <= 0 {
            return Err(Error::invalid(
                "source_id and max_task_attempts must be positive",
            ));
        }
        let parsed = Url::parse(normalized_url)
            .map_err(|error| Error::invalid(format!("invalid frontier URL: {error}")))?;
        let normalized = normalize_url(parsed.clone()).map_err(Error::invalid)?;
        if normalized != normalized_url {
            return Err(Error::invalid("frontier URL must already be normalized"));
        }
        let origin = origin_key(&parsed);
        let schedule_key = schedule_key.unwrap_or(&origin);
        validate_schedule_key(schedule_key)?;
        let idempotency_key = sha256_hex(
            format!("scout.crawl-task.v1\0{run_id}\0{source_id}\0{normalized_url}").as_bytes(),
        );
        self.client
            .query_opt(
                "WITH added AS (
                     INSERT INTO scout_crawl_tasks(
                         crawl_run_id, source_id, origin, normalized_url, schedule_key,
                         max_task_attempts, idempotency_key
                     )
                     VALUES ($1, $2, $3, $4, $5, $6, $7)
                     ON CONFLICT (crawl_run_id, source_id, normalized_url) DO NOTHING
                     RETURNING crawl_run_id
                 ), recount AS (
                     UPDATE scout_crawl_task_scheduler AS scheduler
                     SET unfinished_upper_bound = NULL
                     FROM added WHERE scheduler.crawl_run_id = added.crawl_run_id
                 )
                 SELECT crawl_run_id FROM added",
                &[
                    &run_id,
                    &source_id,
                    &origin,
                    &normalized_url,
                    &schedule_key,
                    &max_task_attempts,
                    &idempotency_key,
                ],
            )
            .map(|added| added.is_some())
            .map_err(|error| Error::database("enqueue crawl URL", &error))
    }

    /// Claim exactly one due task; row locking coordinates independent PostgreSQL clients.
    #[cfg(test)]
    pub(crate) fn claim_one(
        &mut self,
        run_id: &str,
        worker_id: &str,
        timing: LeaseTiming,
    ) -> Result<Option<ClaimedTask>, Error> {
        self.claim_one_excluding(run_id, worker_id, timing, &[])
    }

    pub(crate) fn claim_one_excluding(
        &mut self,
        run_id: &str,
        worker_id: &str,
        timing: LeaseTiming,
        excluded_source_ids: &[String],
    ) -> Result<Option<ClaimedTask>, Error> {
        if worker_id.trim().is_empty() {
            return Err(Error::invalid("worker_id must not be empty"));
        }
        let lease_ms = duration_millis(timing.lease_for)?;
        let _measurement = crate::distributed::metrics::DatabaseScope::new("claim_one_autocommit");
        self.client
            .query_opt(
                CLAIM_ONE_TASK,
                &[&run_id, &worker_id, &lease_ms, &excluded_source_ids],
            )
            .map(|row| {
                row.map(|row| {
                    metrics::TASK_CLAIMS.inc(&[]);
                    if row.get::<_, bool>("reclaimed_expired") {
                        metrics::LEASE_EXPIRATIONS.inc(&[]);
                    }
                    claimed_task(row)
                })
            })
            .map_err(|error| Error::database("claim crawl task", &error))
    }

    pub(crate) fn renew_lease(
        &mut self,
        task: &ClaimedTask,
        timing: LeaseTiming,
    ) -> Result<bool, Error> {
        let lease_ms = duration_millis(timing.lease_for)?;
        let _measurement = crate::distributed::metrics::DatabaseScope::new("renew_lease");
        let mut tx = self
            .client
            .transaction()
            .map_err(|error| Error::database("begin crawl task lease renewal", &error))?;
        if !super::lock_live_task(&mut tx, task)? {
            metrics::LEASE_RENEWALS.inc(&["rejected"]);
            return Ok(false);
        }
        let changed = tx
            .execute(
                "UPDATE scout_crawl_tasks
                 SET lease_deadline = clock_timestamp() + ($4::BIGINT * interval '1 millisecond'),
                     updated_at = clock_timestamp()
                 WHERE task_id = $1 AND status = 'leased'
                   AND lease_owner = $2 AND lease_epoch = $3
                   AND lease_deadline > clock_timestamp()
                   AND crawl_run_id = $5 AND source_id = $6 AND origin = $7
                   AND normalized_url = $8 AND schedule_key = $9 AND idempotency_key = $10",
                &[
                    &task.task_id,
                    &task.lease_owner,
                    &task.lease_epoch,
                    &lease_ms,
                    &task.crawl_run_id,
                    &task.source_id,
                    &task.origin,
                    &task.normalized_url,
                    &task.schedule_key,
                    &task.idempotency_key,
                ],
            )
            .map_err(|error| Error::database("renew crawl task lease", &error))?;
        tx.commit()
            .map_err(|error| Error::database("commit crawl task lease renewal", &error))?;
        metrics::LEASE_RENEWALS.inc(&[if changed == 1 { "renewed" } else { "rejected" }]);
        Ok(changed == 1)
    }

    #[cfg(test)]
    pub(crate) fn complete_task(&mut self, task: &ClaimedTask) -> Result<bool, Error> {
        self.client
            .execute(
                "UPDATE scout_crawl_tasks
                 SET status = 'succeeded', lease_owner = NULL, lease_deadline = NULL,
                     updated_at = clock_timestamp()
                 WHERE task_id = $1 AND status = 'leased'
                   AND lease_owner = $2 AND lease_epoch = $3
                   AND lease_deadline > clock_timestamp()
                   AND crawl_run_id = $4 AND source_id = $5 AND origin = $6
                   AND normalized_url = $7 AND schedule_key = $8 AND idempotency_key = $9",
                &[
                    &task.task_id,
                    &task.lease_owner,
                    &task.lease_epoch,
                    &task.crawl_run_id,
                    &task.source_id,
                    &task.origin,
                    &task.normalized_url,
                    &task.schedule_key,
                    &task.idempotency_key,
                ],
            )
            .map(|count| count == 1)
            .map_err(|error| Error::database("complete crawl task", &error))
    }

    /// Persist a bounded task retry or terminal failure. HTTP retry counts stay separate.
    pub(crate) fn fail_task(
        &mut self,
        task: &ClaimedTask,
        error_message: &str,
        retry_delay: Duration,
    ) -> Result<Option<TaskStatus>, Error> {
        let delay_ms = duration_millis(retry_delay)?;
        let mut tx = self
            .client
            .transaction()
            .map_err(|error| Error::database("begin crawl task failure", &error))?;
        if !super::lock_live_task(&mut tx, task)? {
            metrics::STALE_RESULTS.inc(&["fail_task"]);
            return Ok(None);
        }
        let row = tx
            .query_opt(
                "UPDATE scout_crawl_tasks
                 SET status = CASE
                         WHEN task_attempt_count >= max_task_attempts THEN 'failed'
                         ELSE 'pending'
                     END,
                     retry_at = CASE
                         WHEN task_attempt_count >= max_task_attempts THEN retry_at
                         ELSE clock_timestamp() + ($4::BIGINT * interval '1 millisecond')
                     END,
                     dead_lettered_at = CASE
                         WHEN task_attempt_count >= max_task_attempts THEN clock_timestamp()
                     END,
                     lease_owner = NULL,
                     lease_deadline = NULL,
                     last_error = $5,
                     updated_at = clock_timestamp()
                 WHERE task_id = $1 AND status = 'leased'
                   AND lease_owner = $2 AND lease_epoch = $3
                   AND lease_deadline > clock_timestamp()
                   AND crawl_run_id = $6 AND source_id = $7 AND origin = $8
                   AND normalized_url = $9 AND schedule_key = $10 AND idempotency_key = $11
                 RETURNING status",
                &[
                    &task.task_id,
                    &task.lease_owner,
                    &task.lease_epoch,
                    &delay_ms,
                    &error_message,
                    &task.crawl_run_id,
                    &task.source_id,
                    &task.origin,
                    &task.normalized_url,
                    &task.schedule_key,
                    &task.idempotency_key,
                ],
            )
            .map_err(|error| Error::database("record crawl task failure", &error))?;
        let result = row
            .map(|row| TaskStatus::parse(row.get::<_, &str>(0)))
            .transpose()?;
        tx.commit()
            .map_err(|error| Error::database("commit crawl task failure", &error))?;
        match result {
            Some(TaskStatus::Failed) => metrics::TASK_FAILURES.inc(&["failed"]),
            Some(_) => metrics::TASK_FAILURES.inc(&["retry"]),
            None => metrics::STALE_RESULTS.inc(&["fail_task"]),
        }
        Ok(result)
    }

    pub(crate) fn lease_is_live(&mut self, task: &ClaimedTask) -> Result<bool, Error> {
        self.client
            .query_opt(
                "SELECT task_id FROM scout_crawl_tasks
                 WHERE task_id = $1 AND crawl_run_id = $2 AND source_id = $3 AND origin = $4
                   AND normalized_url = $5 AND schedule_key = $6 AND idempotency_key = $7
                   AND status = 'leased' AND lease_owner = $8 AND lease_epoch = $9
                   AND lease_deadline > clock_timestamp()",
                &[
                    &task.task_id,
                    &task.crawl_run_id,
                    &task.source_id,
                    &task.origin,
                    &task.normalized_url,
                    &task.schedule_key,
                    &task.idempotency_key,
                    &task.lease_owner,
                    &task.lease_epoch,
                ],
            )
            .map(|row| row.is_some())
            .map_err(|error| Error::database("validate crawl task lease", &error))
    }

    /// Task counts by status for the frontier-depth gauges. One grouped scan of the run's tasks.
    pub(crate) fn task_status_counts(&mut self, run_id: &str) -> Result<TaskStatusCounts, Error> {
        let rows = self
            .client
            .query(
                "SELECT status, count(*),
                        count(*) FILTER (WHERE status = 'leased' AND lease_deadline <= clock_timestamp())
                 FROM scout_crawl_tasks WHERE crawl_run_id = $1 GROUP BY status",
                &[&run_id],
            )
            .map_err(|error| Error::database("count crawl tasks by status", &error))?;
        let mut counts = TaskStatusCounts::default();
        for row in rows {
            let (total, expired): (i64, i64) = (row.get(1), row.get(2));
            match TaskStatus::parse(row.get::<_, &str>(0))? {
                TaskStatus::Pending => counts.pending = total,
                TaskStatus::Leased => {
                    counts.leased = total;
                    counts.expired_leases = expired;
                }
                TaskStatus::Succeeded => counts.succeeded = total,
                TaskStatus::Failed => counts.failed = total,
            }
        }
        Ok(counts)
    }

    /// Whether any task is still pending or leased. The dispatcher asks on every pass, so this
    /// must not count the frontier.
    pub(crate) fn has_unfinished_tasks(&mut self, run_id: &str) -> Result<bool, Error> {
        self.client
            .query_one(HAS_UNFINISHED_TASK, &[&run_id])
            .map(|row| row.get(0))
            .map_err(|error| Error::database("check unfinished crawl tasks", &error))
    }

    pub(crate) fn unfinished_task_count_for_source(
        &mut self,
        run_id: &str,
        source_id: &str,
    ) -> Result<usize, Error> {
        let count: i64 = self
            .client
            .query_one(
                "SELECT count(*) FROM scout_crawl_tasks
                 WHERE crawl_run_id=$1 AND source_id=$2
                   AND status IN ('pending','leased')",
                &[&run_id, &source_id],
            )
            .map_err(|error| Error::database("count unfinished Source tasks", &error))?
            .get(0);
        usize::try_from(count)
            .map_err(|_| Error::storage("unfinished Source task count does not fit memory"))
    }
}

/// How many of a run's tasks are in each status; `expired_leases` is the part of `leased`
/// whose deadline has passed and that no claim has reclaimed yet.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TaskStatusCounts {
    pub(crate) pending: i64,
    pub(crate) leased: i64,
    pub(crate) succeeded: i64,
    pub(crate) failed: i64,
    pub(crate) expired_leases: i64,
}

fn claimed_task(row: postgres::Row) -> ClaimedTask {
    ClaimedTask {
        task_id: row.get("task_id"),
        crawl_run_id: row.get("crawl_run_id"),
        source_id: row.get("source_id"),
        origin: row.get("origin"),
        normalized_url: row.get("normalized_url"),
        schedule_key: row.get("schedule_key"),
        task_attempt_count: row.get("task_attempt_count"),
        lease_owner: row.get("lease_owner"),
        lease_epoch: row.get("lease_epoch"),
        lease_deadline_unix_ms: row.get("lease_deadline_unix_ms"),
        idempotency_key: row.get("idempotency_key"),
    }
}
