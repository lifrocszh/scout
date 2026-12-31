use super::{
    FrontierStore, OriginPolicyLimit, PermitDecision, RequestPermitGrant, RequestPolicyLimits,
    duration_millis, validate_request_identity, validate_schedule_key,
};
use crate::error::Error;
use crate::url::normalize_origin;
use std::time::Duration;

/// The earliest moment at which a waiting claim or permit could be served.
pub(super) const NEXT_DISPATCH_DEADLINE: &str = "SELECT ceil(extract(epoch FROM (min(due)-clock_timestamp()))*1000)::BIGINT FROM (
               (SELECT retry_at AS due FROM scout_crawl_tasks WHERE $2 AND crawl_run_id=$1 AND status='pending' AND retry_at>to_timestamp($6::BIGINT/1000.0) AND NOT(source_id=ANY($4::TEXT[])) ORDER BY retry_at LIMIT 1)
               UNION ALL SELECT lease_deadline FROM scout_crawl_tasks WHERE $2 AND crawl_run_id=$1 AND status='leased' AND lease_deadline>to_timestamp($6::BIGINT/1000.0)
               UNION ALL SELECT expires_at FROM scout_crawl_request_permits WHERE $3 AND crawl_run_id=$1 AND status='active' AND expires_at>to_timestamp($6::BIGINT/1000.0)
               UNION ALL SELECT pending_deadline FROM scout_crawl_request_permits WHERE $3 AND crawl_run_id=$1 AND status='pending'
               UNION ALL SELECT spacing.next_allowed_at FROM scout_crawl_request_spacing AS spacing WHERE $3 AND spacing.crawl_run_id=$1 AND spacing.next_allowed_at>to_timestamp($6::BIGINT/1000.0) AND EXISTS(SELECT 1 FROM scout_crawl_request_permits AS request WHERE request.crawl_run_id=$1 AND request.status='pending' AND spacing.schedule_key IN (request.origin,request.schedule_key))
               UNION ALL SELECT created_at+($5::BIGINT*interval '1 second') FROM scout_crawl_runs WHERE $2 AND crawl_run_id=$1
             ) deadlines";

impl FrontierStore {
    /// Persist run identity and immutable shared policy limits before workers start.
    pub(crate) fn configure_run(
        &mut self,
        run_id: &str,
        config_digest: &str,
        limits: RequestPolicyLimits,
        origin_policies: &[OriginPolicyLimit],
    ) -> Result<bool, Error> {
        let persisted = request_policy_values(limits)?;
        let mut origins = origin_policies
            .iter()
            .map(|policy| {
                if normalize_origin(&policy.origin)? != policy.origin {
                    return Err(Error::invalid(
                        "configured request origin must be normalized",
                    ));
                }
                validate_schedule_key(&policy.schedule_key)?;
                if policy.origin_concurrency == 0 {
                    return Err(Error::invalid("origin_concurrency must be positive"));
                }
                Ok(PersistedOriginPolicy {
                    origin: policy.origin.clone(),
                    schedule_key: policy.schedule_key.clone(),
                    origin_concurrency: i32::try_from(policy.origin_concurrency)
                        .map_err(|_| Error::invalid("origin_concurrency is too large"))?,
                    min_start_spacing_ms: i64::try_from(policy.min_start_spacing_ms)
                        .map_err(|_| Error::invalid("min_start_spacing_ms is too large"))?,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        origins.sort_by(|left, right| left.origin.cmp(&right.origin));
        if origins
            .windows(2)
            .any(|pair| pair[0].origin == pair[1].origin)
        {
            return Err(Error::invalid("duplicate configured request origin"));
        }
        let inserted = self.ensure_run(run_id, config_digest)?;
        self.client
            .execute(
                "INSERT INTO scout_crawl_request_policy(
                     crawl_run_id, global_concurrency, origin_concurrency,
                     min_start_spacing_ms, request_timeout_ms,
                     permit_safety_margin_ms, robots_cache_ms,
                     max_total_attempts, max_pending_requests
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 ON CONFLICT (crawl_run_id) DO NOTHING",
                &[
                    &run_id,
                    &persisted.global_concurrency,
                    &persisted.origin_concurrency,
                    &persisted.min_start_spacing_ms,
                    &persisted.request_timeout_ms,
                    &persisted.permit_safety_margin_ms,
                    &persisted.robots_cache_ms,
                    &persisted.max_total_attempts,
                    &persisted.max_pending_requests,
                ],
            )
            .map_err(|error| Error::database("persist shared request policy", &error))?;
        let row = self
            .client
            .query_one(
                "SELECT global_concurrency, origin_concurrency,
                        min_start_spacing_ms, request_timeout_ms,
                        permit_safety_margin_ms, robots_cache_ms,
                        max_total_attempts, max_pending_requests
                 FROM scout_crawl_request_policy WHERE crawl_run_id = $1",
                &[&run_id],
            )
            .map_err(|error| Error::database("read shared request policy", &error))?;
        let stored = PersistedRequestPolicy {
            global_concurrency: row.get(0),
            origin_concurrency: row.get(1),
            min_start_spacing_ms: row.get(2),
            request_timeout_ms: row.get(3),
            permit_safety_margin_ms: row.get(4),
            robots_cache_ms: row.get(5),
            max_total_attempts: row.get(6),
            max_pending_requests: row.get(7),
        };
        if stored != persisted {
            return Err(Error::invalid(format!(
                "crawl run {run_id:?} already has different shared request policy limits"
            )));
        }
        let mut tx = self
            .client
            .transaction()
            .map_err(|error| Error::database("begin origin request policy transaction", &error))?;
        let configured: bool = tx.query_one(
            "SELECT origin_policy_configured FROM scout_crawl_request_policy WHERE crawl_run_id=$1 FOR UPDATE",
            &[&run_id],
        )
        .map_err(|error| Error::database("lock origin request policy", &error))?
        .get(0);
        let stored_origins = tx
            .query(
                "SELECT origin,schedule_key,origin_concurrency,min_start_spacing_ms
             FROM scout_crawl_origin_request_policy WHERE crawl_run_id=$1 ORDER BY origin",
                &[&run_id],
            )
            .map_err(|error| Error::database("read origin request policy", &error))?
            .into_iter()
            .map(|row| PersistedOriginPolicy {
                origin: row.get(0),
                schedule_key: row.get(1),
                origin_concurrency: row.get(2),
                min_start_spacing_ms: row.get(3),
            })
            .collect::<Vec<_>>();
        if (configured || !stored_origins.is_empty()) && stored_origins != origins {
            return Err(Error::invalid(format!(
                "crawl run {run_id:?} already has different origin request policy limits"
            )));
        }
        if !configured {
            for policy in &origins {
                tx.execute(
                    "INSERT INTO scout_crawl_origin_request_policy
                     (crawl_run_id, origin, schedule_key, origin_concurrency, min_start_spacing_ms)
                     VALUES ($1,$2,$3,$4,$5) ON CONFLICT (crawl_run_id,origin) DO NOTHING",
                    &[
                        &run_id,
                        &policy.origin,
                        &policy.schedule_key,
                        &policy.origin_concurrency,
                        &policy.min_start_spacing_ms,
                    ],
                )
                .map_err(|error| Error::database("persist origin request policy", &error))?;
            }
            tx.execute(
                "UPDATE scout_crawl_request_policy SET origin_policy_configured=TRUE WHERE crawl_run_id=$1",
                &[&run_id],
            )
            .map_err(|error| Error::database("finalize origin request policy", &error))?;
        }
        tx.commit()
            .map_err(|error| Error::database("commit origin request policy", &error))?;
        Ok(inserted)
    }

    /// Queue one outbound request and grant only when DB-wide limits and fairness permit it.
    /// Acquired marks the shared start time; caller must dispatch HTTP immediately.
    #[cfg(test)]
    pub(crate) fn try_acquire_request_permit(
        &mut self,
        run_id: &str,
        worker_id: &str,
        request_id: &str,
        schedule_key: &str,
        origin: &str,
        request_kind: &str,
    ) -> Result<PermitDecision, Error> {
        self.try_acquire_request_permit_inner(
            None,
            false,
            run_id,
            worker_id,
            request_id,
            schedule_key,
            origin,
            request_kind,
        )?
        .ok_or_else(|| Error::storage("request permit acquisition unexpectedly skipped"))
    }

    /// Validate the durable worker lease while holding the policy transaction that grants HTTP.
    pub(crate) fn try_acquire_request_permit_for_task(
        &mut self,
        task: &super::ClaimedTask,
        worker_id: &str,
        request_id: &str,
        schedule_key: &str,
        origin: &str,
        request_kind: &str,
    ) -> Result<PermitDecision, Error> {
        self.try_acquire_request_permit_inner(
            Some(task),
            false,
            &task.crawl_run_id,
            worker_id,
            request_id,
            schedule_key,
            origin,
            request_kind,
        )?
        .ok_or_else(|| Error::storage("request permit acquisition unexpectedly skipped"))
    }

    /// Grant only an existing pending row; cancellation may delete it while the dispatcher waits.
    pub(crate) fn grant_pending_request_permit_for_task(
        &mut self,
        task: &super::ClaimedTask,
        worker_id: &str,
        request_id: &str,
        schedule_key: &str,
        origin: &str,
        request_kind: &str,
    ) -> Result<Option<PermitDecision>, Error> {
        self.try_acquire_request_permit_inner(
            Some(task),
            true,
            &task.crawl_run_id,
            worker_id,
            request_id,
            schedule_key,
            origin,
            request_kind,
        )
    }

    fn try_acquire_request_permit_inner(
        &mut self,
        task: Option<&super::ClaimedTask>,
        pending_only: bool,
        run_id: &str,
        worker_id: &str,
        request_id: &str,
        schedule_key: &str,
        origin: &str,
        request_kind: &str,
    ) -> Result<Option<PermitDecision>, Error> {
        // ponytail: per-run row lock keeps permit counts atomic; shard only if this becomes a throughput limit.
        validate_request_identity(worker_id, "worker_id")?;
        validate_request_identity(request_id, "request_id")?;
        validate_schedule_key(schedule_key)?;
        validate_request_identity(request_kind, "request_kind")?;
        let normalized_origin = normalize_origin(origin)?;
        if normalized_origin != origin {
            return Err(Error::invalid("request origin must already be normalized"));
        }
        let _measurement =
            crate::distributed::metrics::DatabaseScope::new("acquire_request_permit");
        let mut tx = self
            .client
            .transaction()
            .map_err(|error| Error::database("begin request permit transaction", &error))?;
        let limits = tx
            .query_opt(
                "SELECT global_concurrency, origin_concurrency,
                        min_start_spacing_ms, request_timeout_ms,
                        permit_safety_margin_ms, max_total_attempts,
                        max_pending_requests, total_attempts, last_schedule_key
                 FROM scout_crawl_request_policy
                 WHERE crawl_run_id = $1 FOR UPDATE",
                &[&run_id],
            )
            .map_err(|error| Error::database("lock shared request policy", &error))?
            .ok_or_else(|| Error::invalid(format!("crawl run {run_id:?} has no request policy")))?;
        let global_limit: i32 = limits.get(0);
        let default_origin_limit: i32 = limits.get(1);
        let global_limit_db = i64::from(global_limit);
        let default_spacing_ms: i64 = limits.get(2);
        let timeout_ms: i64 = limits.get(3);
        let safety_ms: i64 = limits.get(4);
        let max_attempts: i64 = limits.get(5);
        let max_pending: i32 = limits.get(6);
        let total_attempts: i64 = limits.get(7);
        let last_schedule_key: Option<String> = limits.get(8);
        let permit_lifetime_ms = timeout_ms
            .checked_add(safety_ms)
            .ok_or_else(|| Error::invalid("request permit lifetime is too large"))?;

        if let Some(task) = task {
            if task.crawl_run_id != run_id || task.lease_owner != worker_id {
                return Err(Error::stale_lease("task lease is stale or unknown"));
            }
            let live = super::lock_live_task(&mut tx, task)?;
            if !live {
                return Err(Error::stale_lease("task lease is stale or unknown"));
            }
        }

        tx.execute(
            "UPDATE scout_crawl_request_permits
             SET status = 'expired', finished_at = clock_timestamp(), outcome = 'permit_timeout'
             WHERE crawl_run_id = $1 AND status = 'active'
               AND expires_at <= clock_timestamp()",
            &[&run_id],
        )
        .map_err(|error| Error::database("reclaim expired request permits", &error))?;
        tx.execute(
            "DELETE FROM scout_crawl_request_permits
             WHERE crawl_run_id = $1 AND status = 'pending'
               AND pending_deadline <= clock_timestamp()",
            &[&run_id],
        )
        .map_err(|error| Error::database("expire pending request permits", &error))?;

        let prior = tx
            .query_opt(
                "SELECT permit_id, worker_id, schedule_key, origin, request_kind, status,
                        (extract(epoch FROM expires_at) * 1000)::BIGINT AS expires_at_unix_ms
                 FROM scout_crawl_request_permits
                 WHERE crawl_run_id = $1 AND request_id = $2",
                &[&run_id, &request_id],
            )
            .map_err(|error| Error::database("read request permit", &error))?;
        if pending_only && prior.is_none() {
            tx.commit().map_err(|error| {
                Error::database("commit cancelled request grant lookup", &error)
            })?;
            return Ok(None);
        }
        if let Some(row) = prior {
            let metadata_matches = row.get::<_, String>(1) == worker_id
                && row.get::<_, String>(2) == schedule_key
                && row.get::<_, String>(3) == origin
                && row.get::<_, String>(4) == request_kind;
            if !metadata_matches {
                return Err(Error::invalid(
                    "request_id was reused with different permit metadata",
                ));
            }
            let permit_id: i64 = row.get(0);
            let status: String = row.get(5);
            if pending_only && status != "pending" {
                tx.commit().map_err(|error| {
                    Error::database("commit inactive request grant lookup", &error)
                })?;
                return Ok(None);
            }
            match status.as_str() {
                "active" => {
                    let grant = request_permit_grant(
                        &mut tx,
                        run_id,
                        permit_id,
                        request_id,
                        origin,
                        row.get(6),
                    )?;
                    tx.commit().map_err(|error| {
                        Error::database("commit existing request permit", &error)
                    })?;
                    return Ok(Some(PermitDecision::Acquired(grant)));
                }
                "completed" => {
                    tx.commit().map_err(|error| {
                        Error::database("commit completed request lookup", &error)
                    })?;
                    return Ok(Some(PermitDecision::AlreadyCompleted));
                }
                "expired" => {
                    return Err(Error::safety(
                        "request permit expired; do not resume HTTP request",
                    ));
                }
                "pending" => {
                    tx.execute(
                        "UPDATE scout_crawl_request_permits
                         SET pending_deadline = clock_timestamp() + ($3::BIGINT * interval '1 millisecond')
                         WHERE crawl_run_id = $1 AND request_id = $2 AND status = 'pending'",
                        &[&run_id, &request_id, &permit_lifetime_ms],
                    )
                    .map_err(|error| {
                        Error::database("renew pending request permit", &error)
                    })?;
                }
                "cancelled" => return Err(Error::safety("request permit was cancelled")),
                other => {
                    return Err(Error::storage(format!(
                        "unknown request permit status from PostgreSQL: {other}"
                    )));
                }
            }
        } else {
            let pending: i64 = tx
                .query_one(
                    "SELECT count(*) FROM scout_crawl_request_permits
                     WHERE crawl_run_id = $1 AND status = 'pending'",
                    &[&run_id],
                )
                .map_err(|error| Error::database("count pending request permits", &error))?
                .get(0);
            if pending >= i64::from(max_pending) {
                return Err(Error::safety("pending request limit exceeded"));
            }
            tx.execute(
                "INSERT INTO scout_crawl_request_permits(
                     crawl_run_id, request_id, worker_id, schedule_key, origin,
                     request_kind, status, pending_deadline
                 ) VALUES ($1, $2, $3, $4, $5, $6, 'pending',
                           clock_timestamp() + ($7::BIGINT * interval '1 millisecond'))",
                &[
                    &run_id,
                    &request_id,
                    &worker_id,
                    &schedule_key,
                    &origin,
                    &request_kind,
                    &permit_lifetime_ms,
                ],
            )
            .map_err(|error| Error::database("queue request permit", &error))?;
        }

        if let Some(task) = task {
            tx.execute(
                "UPDATE scout_crawl_request_permits AS request
                 SET pending_deadline=task.lease_deadline
                 FROM scout_crawl_tasks AS task
                 WHERE request.crawl_run_id=$1 AND request.request_id=$2
                   AND request.status='pending' AND task.task_id=$3
                   AND task.status='leased' AND task.lease_owner=$4 AND task.lease_epoch=$5
                   AND task.lease_deadline>clock_timestamp()",
                &[
                    &run_id,
                    &request_id,
                    &task.task_id,
                    &task.lease_owner,
                    &task.lease_epoch,
                ],
            )
            .map_err(|error| Error::database("bind request wait to task lease", &error))?;
        }

        if total_attempts >= max_attempts {
            tx.execute(
                "DELETE FROM scout_crawl_request_permits
                 WHERE crawl_run_id = $1 AND request_id = $2 AND status = 'pending'",
                &[&run_id, &request_id],
            )
            .map_err(|error| Error::database("remove request beyond attempt cap", &error))?;
            tx.commit()
                .map_err(|error| Error::database("commit request attempt limit cleanup", &error))?;
            return Err(Error::safety("request attempt limit exceeded"));
        }

        let candidate = tx
            .query_opt(
                "SELECT request.request_id, request.schedule_key, request.origin,
                        COALESCE(origin_policy.origin_concurrency, $3::INTEGER),
                        COALESCE(origin_policy.min_start_spacing_ms, $4::BIGINT)
                 FROM scout_crawl_request_permits AS request
                 LEFT JOIN scout_crawl_origin_request_policy AS origin_policy
                   ON origin_policy.crawl_run_id=request.crawl_run_id
                  AND origin_policy.origin=request.origin
                 WHERE request.crawl_run_id = $1 AND request.status = 'pending'
                   AND request.pending_deadline > clock_timestamp()
                   AND (SELECT count(*) FROM scout_crawl_request_permits AS active
                        WHERE active.crawl_run_id = $1 AND active.status = 'active') < $2::BIGINT
                   AND (SELECT count(*) FROM scout_crawl_request_permits AS active
                        WHERE active.crawl_run_id = $1 AND active.status = 'active'
                          AND active.origin = request.origin)
                       < COALESCE(origin_policy.origin_concurrency, $3::INTEGER)
                   AND NOT EXISTS (
                       SELECT 1 FROM scout_crawl_request_spacing AS spacing
                       WHERE spacing.crawl_run_id = $1
                         AND spacing.schedule_key IN (request.origin, request.schedule_key)
                         AND spacing.next_allowed_at > clock_timestamp()
                   )
                 ORDER BY CASE
                     WHEN $5::TEXT IS NULL OR request.schedule_key > $5 THEN 0 ELSE 1
                 END, request.schedule_key, request.queued_at, request.request_id
                 LIMIT 1",
                &[
                    &run_id,
                    &global_limit_db,
                    &default_origin_limit,
                    &default_spacing_ms,
                    &last_schedule_key,
                ],
            )
            .map_err(|error| Error::database("select fair request permit", &error))?;
        let Some(candidate) = candidate else {
            tx.commit()
                .map_err(|error| Error::database("commit queued request permit", &error))?;
            return Ok(Some(PermitDecision::Waiting(Duration::from_millis(25))));
        };
        let selected_id: String = candidate.get(0);
        if selected_id != request_id {
            tx.commit()
                .map_err(|error| Error::database("commit waiting request permit", &error))?;
            return Ok(Some(PermitDecision::Waiting(Duration::from_millis(25))));
        }
        let selected_key: String = candidate.get(1);
        let selected_origin: String = candidate.get(2);
        let selected_origin_limit: i32 = candidate.get(3);
        let origin_spacing_ms: i64 = candidate.get(4);
        let origin_spacing_ms = origin_spacing_ms.saturating_add(
            super::throttle::origin_backoff_ms(&mut tx, run_id, &selected_origin)?,
        );
        let active_origin: i64 = tx
            .query_one(
                "SELECT count(*) FROM scout_crawl_request_permits
                 WHERE crawl_run_id = $1 AND status = 'active' AND origin = $2",
                &[&run_id, &selected_origin],
            )
            .map_err(|error| Error::database("count active origin requests", &error))?
            .get(0);
        tx.execute(
            "UPDATE scout_crawl_request_permits
             SET status = 'active', pending_deadline = NULL, acquired_at = clock_timestamp(),
                 expires_at = clock_timestamp() + ($3::BIGINT * interval '1 millisecond')
             WHERE crawl_run_id = $1 AND request_id = $2 AND status = 'pending'",
            &[&run_id, &request_id, &permit_lifetime_ms],
        )
        .map_err(|error| Error::database("activate request permit", &error))?;
        tx.execute(
            "UPDATE scout_crawl_request_policy
             SET total_attempts = total_attempts + 1, last_schedule_key = $2
             WHERE crawl_run_id = $1",
            &[&run_id, &selected_key],
        )
        .map_err(|error| Error::database("advance request scheduler", &error))?;
        tx.execute(
            "INSERT INTO scout_crawl_request_spacing(crawl_run_id, schedule_key, next_allowed_at)
             VALUES ($1, $2, clock_timestamp() + ($3::BIGINT * interval '1 millisecond'))
             ON CONFLICT (crawl_run_id, schedule_key) DO UPDATE
             SET next_allowed_at = EXCLUDED.next_allowed_at",
            &[&run_id, &selected_origin, &origin_spacing_ms],
        )
        .map_err(|error| Error::database("persist origin start spacing", &error))?;
        if selected_key != selected_origin {
            let group_spacing_ms: i64 = tx
                .query_one(
                    "SELECT COALESCE(max(min_start_spacing_ms), $3::BIGINT)
                 FROM scout_crawl_origin_request_policy
                 WHERE crawl_run_id=$1 AND schedule_key=$2",
                    &[&run_id, &selected_key, &default_spacing_ms],
                )
                .map_err(|error| Error::database("read politeness group spacing", &error))?
                .get(0);
            tx.execute(
                "INSERT INTO scout_crawl_request_spacing(crawl_run_id, schedule_key, next_allowed_at)
                 VALUES ($1, $2, clock_timestamp() + ($3::BIGINT * interval '1 millisecond'))
                 ON CONFLICT (crawl_run_id, schedule_key) DO UPDATE
                 SET next_allowed_at = EXCLUDED.next_allowed_at",
                &[&run_id, &selected_key, &group_spacing_ms],
            )
            .map_err(|error| Error::database("persist politeness group spacing", &error))?;
        }
        let permit_id: i64 = tx
            .query_one(
                "SELECT permit_id FROM scout_crawl_request_permits
                 WHERE crawl_run_id = $1 AND request_id = $2",
                &[&run_id, &request_id],
            )
            .map_err(|error| Error::database("read activated request permit", &error))?
            .get(0);
        let row = tx
            .query_one(
                "SELECT (extract(epoch FROM expires_at) * 1000)::BIGINT
                 FROM scout_crawl_request_permits WHERE permit_id = $1",
                &[&permit_id],
            )
            .map_err(|error| Error::database("read request permit expiry", &error))?;
        let grant = request_permit_grant(
            &mut tx,
            run_id,
            permit_id,
            request_id,
            &selected_origin,
            Some(row.get(0)),
        )?;
        debug_assert!(active_origin < i64::from(selected_origin_limit));
        tx.commit()
            .map_err(|error| Error::database("commit request permit", &error))?;
        // Origins are limited to the configured Sources and kinds to page/robots/sitemap.
        crate::observability::metrics::ORIGIN_REQUESTS.inc(&[&selected_origin, request_kind]);
        Ok(Some(PermitDecision::Acquired(grant)))
    }

    /// RPC waiters vanish on coordinator restart. Never clear active HTTP permits here.
    pub(crate) fn clear_pending_request_waits(&mut self, run_id: &str) -> Result<(), Error> {
        self.client.execute("DELETE FROM scout_crawl_request_permits WHERE crawl_run_id=$1 AND status='pending'", &[&run_id])
            .map_err(|error| Error::database("clear disconnected request waits", &error))?;
        Ok(())
    }

    /// Queue lifetime follows the renewable task lease, rather than requiring request polling.
    pub(crate) fn bind_request_waits_to_lease(
        &mut self,
        task: &super::ClaimedTask,
        request_ids: &[String],
    ) -> Result<(), Error> {
        if request_ids.is_empty() {
            return Ok(());
        }
        self.client.execute(
            "UPDATE scout_crawl_request_permits AS request
             SET pending_deadline=GREATEST(request.pending_deadline, task.lease_deadline)
             FROM scout_crawl_tasks AS task WHERE request.crawl_run_id=$1 AND request.request_id=ANY($2::TEXT[])
               AND request.status='pending' AND task.task_id=$3 AND task.crawl_run_id=$1
               AND task.status='leased' AND task.lease_owner=$4 AND task.lease_epoch=$5",
            &[&task.crawl_run_id, &request_ids, &task.task_id, &task.lease_owner, &task.lease_epoch])
            .map_err(|error| Error::database("bind queued requests to task lease", &error))?;
        Ok(())
    }

    /// Repair an expired in-memory wait after lease renewal committed but its bind job has not.
    pub(crate) fn refresh_pending_request_wait_for_task(
        &mut self,
        task: &super::ClaimedTask,
        request_id: &str,
    ) -> Result<bool, Error> {
        let mut tx = self
            .client
            .transaction()
            .map_err(|error| Error::database("begin pending request lease refresh", &error))?;
        if !super::lock_live_task(&mut tx, task)? {
            return Ok(false);
        }
        let request = tx
            .query_opt(
                "SELECT request_id FROM scout_crawl_request_permits
                 WHERE crawl_run_id=$1 AND request_id=$2 AND worker_id=$3 AND status='pending'
                 FOR UPDATE",
                &[&task.crawl_run_id, &request_id, &task.lease_owner],
            )
            .map_err(|error| Error::database("lock pending request wait", &error))?;
        if request.is_none() || !super::task_lease_is_live_locked(&mut tx, task)? {
            return Ok(false);
        }
        let changed = tx
            .execute(
                "UPDATE scout_crawl_request_permits AS request
                 SET pending_deadline=GREATEST(request.pending_deadline, task.lease_deadline)
                 FROM scout_crawl_tasks AS task
                 WHERE request.crawl_run_id=$1 AND request.request_id=$2
                   AND request.worker_id=$3 AND request.status='pending'
                   AND request.pending_deadline<=clock_timestamp()
                   AND task.task_id=$4 AND task.crawl_run_id=$1
                   AND task.status='leased' AND task.lease_owner=$3 AND task.lease_epoch=$5
                   AND task.lease_deadline>clock_timestamp()",
                &[
                    &task.crawl_run_id,
                    &request_id,
                    &task.lease_owner,
                    &task.task_id,
                    &task.lease_epoch,
                ],
            )
            .map_err(|error| Error::database("refresh pending request lease", &error))?;
        tx.commit()
            .map_err(|error| Error::database("commit pending request lease refresh", &error))?;
        Ok(changed == 1)
    }

    pub(crate) fn expired_request_waits(
        &mut self,
        run_id: &str,
        request_ids: &[String],
    ) -> Result<Vec<String>, Error> {
        self.client.query("SELECT ids.id FROM unnest($2::TEXT[]) AS ids(id) LEFT JOIN scout_crawl_request_permits AS request ON request.crawl_run_id=$1 AND request.request_id=ids.id WHERE request.request_id IS NULL OR (request.status='pending' AND request.pending_deadline<=clock_timestamp())", &[&run_id, &request_ids])
            .map(|rows| rows.into_iter().map(|row| row.get(0)).collect())
            .map_err(|error| Error::database("read expired request waits", &error))
    }

    /// One eligible request, using exactly the durable round-robin ordering of permit grants.
    pub(crate) fn ready_request_id(&mut self, run_id: &str) -> Result<Option<String>, Error> {
        self.client.query_opt(
            "SELECT request.request_id FROM scout_crawl_request_permits AS request
             JOIN scout_crawl_request_policy AS policy USING(crawl_run_id)
             LEFT JOIN scout_crawl_origin_request_policy AS origin_policy
               ON origin_policy.crawl_run_id=request.crawl_run_id
              AND origin_policy.origin=request.origin
             WHERE request.crawl_run_id=$1 AND request.status='pending' AND request.pending_deadline>clock_timestamp()
               AND (policy.total_attempts>=policy.max_total_attempts OR (
                 (SELECT count(*) FROM scout_crawl_request_permits AS active WHERE active.crawl_run_id=$1 AND active.status='active' AND active.expires_at>clock_timestamp())<policy.global_concurrency
                 AND (SELECT count(*) FROM scout_crawl_request_permits AS active WHERE active.crawl_run_id=$1 AND active.status='active' AND active.origin=request.origin AND active.expires_at>clock_timestamp())<COALESCE(origin_policy.origin_concurrency,policy.origin_concurrency)
                 AND NOT EXISTS (SELECT 1 FROM scout_crawl_request_spacing AS spacing WHERE spacing.crawl_run_id=$1 AND spacing.schedule_key IN (request.origin,request.schedule_key) AND spacing.next_allowed_at>clock_timestamp())))
             ORDER BY CASE WHEN policy.last_schedule_key IS NULL OR request.schedule_key>policy.last_schedule_key THEN 0 ELSE 1 END,
                      request.schedule_key, request.queued_at, request.request_id LIMIT 1",
            &[&run_id])
            .map(|row| row.map(|row| row.get(0)))
            .map_err(|error| Error::database("select queued request notification", &error))
    }

    pub(crate) fn dispatch_clock_ms(&mut self) -> Result<i64, Error> {
        self.client
            .query_one(
                "SELECT floor(extract(epoch FROM clock_timestamp())*1000)::BIGINT",
                &[],
            )
            .map(|row| row.get(0))
            .map_err(|error| Error::database("read dispatcher clock", &error))
    }

    /// Deadline-driven dispatcher wakeup. Events handle earlier completions and new work.
    pub(crate) fn next_dispatch_delay(
        &mut self,
        run_id: &str,
        claims: bool,
        permits: bool,
        excluded_sources: &[String],
        max_duration_seconds: u64,
        reference_unix_ms: i64,
    ) -> Result<Option<Duration>, Error> {
        let duration = i64::try_from(max_duration_seconds)
            .map_err(|_| Error::invalid("crawl duration too large"))?;
        self.client
            .query_one(
                NEXT_DISPATCH_DEADLINE,
                &[
                    &run_id,
                    &claims,
                    &permits,
                    &excluded_sources,
                    &duration,
                    &reference_unix_ms,
                ],
            )
            .map(|row| {
                row.get::<_, Option<i64>>(0)
                    .map(|millis| Duration::from_millis(millis.max(1) as u64))
            })
            .map_err(|error| Error::database("read scheduling deadline", &error))
    }

    /// Remove a queued request after worker cancellation; active permits require report/recovery.
    pub(crate) fn cancel_request_wait(
        &mut self,
        run_id: &str,
        worker_id: &str,
        request_id: &str,
    ) -> Result<bool, Error> {
        let _measurement = crate::distributed::metrics::DatabaseScope::new("cancel_request_wait");
        let mut tx = self
            .client
            .transaction()
            .map_err(|error| Error::database("begin pending request cancellation", &error))?;
        tx.query_opt(
            "SELECT crawl_run_id FROM scout_crawl_request_policy
             WHERE crawl_run_id = $1 FOR UPDATE",
            &[&run_id],
        )
        .map_err(|error| Error::database("lock shared request policy", &error))?
        .ok_or_else(|| Error::invalid(format!("crawl run {run_id:?} has no request policy")))?;
        let changed = tx
            .execute(
                "DELETE FROM scout_crawl_request_permits
                 WHERE crawl_run_id = $1 AND worker_id = $2 AND request_id = $3
                   AND status = 'pending'",
                &[&run_id, &worker_id, &request_id],
            )
            .map_err(|error| Error::database("cancel queued request permit", &error))?;
        tx.commit()
            .map_err(|error| Error::database("commit pending request cancellation", &error))?;
        Ok(changed == 1)
    }

    /// Remove a queued request that no connected RPC waits for. A repeated RPC queues it again.
    pub(crate) fn discard_orphaned_request_wait(
        &mut self,
        run_id: &str,
        request_id: &str,
    ) -> Result<(), Error> {
        self.client
            .execute(
                "DELETE FROM scout_crawl_request_permits
                 WHERE crawl_run_id = $1 AND request_id = $2 AND status = 'pending'",
                &[&run_id, &request_id],
            )
            .map(|_| ())
            .map_err(|error| Error::database("discard orphaned request wait", &error))
    }

    #[cfg(test)]
    pub(crate) fn release_request_permit(
        &mut self,
        run_id: &str,
        worker_id: &str,
        permit_id: i64,
        outcome: &str,
    ) -> Result<bool, Error> {
        self.report_request_outcome(run_id, worker_id, permit_id, outcome, None)
    }

    /// Report request result after response body handling; permits remain active until this call.
    /// The outcome (and any `Retry-After`) also feeds the origin's adaptive pacing, once.
    pub(crate) fn report_request_outcome(
        &mut self,
        run_id: &str,
        worker_id: &str,
        permit_id: i64,
        outcome: &str,
        retry_after_ms: Option<u64>,
    ) -> Result<bool, Error> {
        validate_request_identity(outcome, "request outcome")?;
        let _measurement =
            crate::distributed::metrics::DatabaseScope::new("release_request_permit");
        let mut tx = self
            .client
            .transaction()
            .map_err(|error| Error::database("begin request release transaction", &error))?;
        tx.query_opt(
            "SELECT crawl_run_id FROM scout_crawl_request_policy
             WHERE crawl_run_id = $1 FOR UPDATE",
            &[&run_id],
        )
        .map_err(|error| Error::database("lock shared request policy", &error))?
        .ok_or_else(|| Error::invalid(format!("crawl run {run_id:?} has no request policy")))?;
        tx.execute(
            "UPDATE scout_crawl_request_permits
             SET status = 'expired', finished_at = clock_timestamp(), outcome = 'permit_timeout'
             WHERE crawl_run_id = $1 AND status = 'active'
               AND expires_at <= clock_timestamp()",
            &[&run_id],
        )
        .map_err(|error| Error::database("reclaim expired request permits", &error))?;
        let released = tx
            .query_opt(
                "UPDATE scout_crawl_request_permits
                 SET status = 'completed', finished_at = clock_timestamp(), outcome = $4
                 WHERE crawl_run_id = $1 AND worker_id = $2 AND permit_id = $3
                   AND status = 'active' AND expires_at > clock_timestamp()
                 RETURNING origin",
                &[&run_id, &worker_id, &permit_id, &outcome],
            )
            .map_err(|error| Error::database("release request permit", &error))?;
        if let Some(row) = released {
            let origin: String = row.get(0);
            super::throttle::record_outcome(&mut tx, run_id, &origin, outcome, retry_after_ms)?;
            tx.commit()
                .map_err(|error| Error::database("commit request release", &error))?;
            return Ok(true);
        }
        let already_reported = tx
            .query_opt(
                "SELECT outcome FROM scout_crawl_request_permits
                 WHERE crawl_run_id = $1 AND worker_id = $2 AND permit_id = $3
                   AND status = 'completed'",
                &[&run_id, &worker_id, &permit_id],
            )
            .map_err(|error| Error::database("read released request permit", &error))?
            .is_some_and(|row| row.get::<_, Option<String>>(0).as_deref() == Some(outcome));
        tx.commit()
            .map_err(|error| Error::database("commit duplicate request release", &error))?;
        Ok(already_reported)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct PersistedRequestPolicy {
    global_concurrency: i32,
    origin_concurrency: i32,
    min_start_spacing_ms: i64,
    request_timeout_ms: i64,
    permit_safety_margin_ms: i64,
    robots_cache_ms: i64,
    max_total_attempts: i64,
    max_pending_requests: i32,
}

#[derive(Debug, PartialEq, Eq)]
struct PersistedOriginPolicy {
    origin: String,
    schedule_key: String,
    origin_concurrency: i32,
    min_start_spacing_ms: i64,
}

fn request_policy_values(limits: RequestPolicyLimits) -> Result<PersistedRequestPolicy, Error> {
    let spacing_ms = duration_millis_allow_zero(limits.min_start_spacing)?;
    let timeout_ms = duration_millis(limits.request_timeout)?;
    let safety_ms = duration_millis(limits.permit_safety_margin)?;
    let cache_ms = duration_millis(limits.robots_cache_ttl)?;
    let max_attempts = i64::try_from(limits.max_total_attempts)
        .map_err(|_| Error::invalid("max_total_attempts is too large"))?;
    let max_pending = i32::try_from(limits.max_pending_requests)
        .map_err(|_| Error::invalid("max_pending_requests is too large"))?;
    if limits.global_concurrency == 0
        || limits.origin_concurrency == 0
        || max_attempts <= 0
        || max_pending <= 0
    {
        return Err(Error::invalid("shared request limits must be positive"));
    }
    Ok(PersistedRequestPolicy {
        global_concurrency: i32::try_from(limits.global_concurrency)
            .map_err(|_| Error::invalid("global_concurrency is too large"))?,
        origin_concurrency: i32::try_from(limits.origin_concurrency)
            .map_err(|_| Error::invalid("origin_concurrency is too large"))?,
        min_start_spacing_ms: spacing_ms,
        request_timeout_ms: timeout_ms,
        permit_safety_margin_ms: safety_ms,
        robots_cache_ms: cache_ms,
        max_total_attempts: max_attempts,
        max_pending_requests: max_pending,
    })
}

fn duration_millis_allow_zero(duration: Duration) -> Result<i64, Error> {
    let millis = duration.as_nanos().div_ceil(1_000_000);
    i64::try_from(millis)
        .map_err(|_| Error::invalid("duration is too large for PostgreSQL policy state"))
}

fn request_permit_grant(
    tx: &mut postgres::Transaction<'_>,
    run_id: &str,
    permit_id: i64,
    request_id: &str,
    origin: &str,
    expires_at_unix_ms: Option<i64>,
) -> Result<RequestPermitGrant, Error> {
    let expires_at_unix_ms =
        expires_at_unix_ms.ok_or_else(|| Error::storage("active request permit has no expiry"))?;
    let active_global: i64 = tx
        .query_one(
            "SELECT count(*) FROM scout_crawl_request_permits
             WHERE crawl_run_id = $1 AND status = 'active'",
            &[&run_id],
        )
        .map_err(|error| Error::database("count active requests", &error))?
        .get(0);
    let active_origin: i64 = tx
        .query_one(
            "SELECT count(*) FROM scout_crawl_request_permits
             WHERE crawl_run_id = $1 AND status = 'active' AND origin = $2",
            &[&run_id, &origin],
        )
        .map_err(|error| Error::database("count active origin requests", &error))?
        .get(0);
    Ok(RequestPermitGrant {
        permit_id,
        request_id: request_id.into(),
        expires_at_unix_ms,
        active_global: usize::try_from(active_global)
            .map_err(|_| Error::storage("active request count does not fit memory"))?,
        active_origin: usize::try_from(active_origin)
            .map_err(|_| Error::storage("active origin request count does not fit memory"))?,
    })
}
