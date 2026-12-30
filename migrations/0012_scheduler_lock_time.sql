-- The claim visits each schedule key and Source once and reads only its due tasks. With the
-- old key order it had to walk past every task that was not due or whose Source met its quota.
CREATE INDEX scout_crawl_tasks_schedule_due
    ON scout_crawl_tasks(crawl_run_id, schedule_key, source_id, retry_at, task_id)
    WHERE status IN ('pending', 'leased');
DROP INDEX scout_crawl_tasks_schedule_claimable;

-- Never below the number of unfinished tasks, so that admitting discoveries counts the frontier
-- only when this reaches the cap. NULL means unknown: count. Whoever makes a task unfinished
-- raises it or resets it to NULL; finishing a task leaves it alone.
ALTER TABLE scout_crawl_task_scheduler
    ADD COLUMN unfinished_upper_bound BIGINT CHECK (unfinished_upper_bound >= 0);
