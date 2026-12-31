-- `acknowledged_at` means only that a consumer is done with the outbox row: `scout events export`
-- sets it once a batch is on local disk, before anything downstream has it. `delivered_at` is set
-- by a consumer that hands each event to its destination itself and waits for the destination to
-- confirm (the Kafka relay). Pruning accepts it in place of a batch ingestion receipt.
ALTER TABLE scout_crawl_event_checkpoints ADD COLUMN delivered_at TIMESTAMPTZ;

-- Before this column the relay acknowledged an event only after Kafka did. Relays under another
-- consumer ID cannot be told from exporters, so their earlier events stay undelivered here.
UPDATE scout_crawl_event_checkpoints SET delivered_at = acknowledged_at
WHERE consumer_id = 'kafka-relay' AND acknowledged_at IS NOT NULL;
