-- S1: one active record per external ID, optionally compacted after body retirement, one immutable binary body.
-- Both kinds of publication use the same ID domain. No block or item bitmap.
BEGIN;
CREATE TABLE IF NOT EXISTS aq.s1_job (
    shard integer NOT NULL,
    lane_id bigint NOT NULL REFERENCES aq.lane,
    event_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    scheduled_at timestamptz,
    expires_at timestamptz,
    slot timestamptz NOT NULL,
    issued_at timestamptz,
    ack_due_at timestamptz,
    receipt uuid,
    acked_at timestamptz,
    failed_at timestamptz,
    expired boolean NOT NULL DEFAULT false,
    trimmed boolean NOT NULL DEFAULT false,
    signature bytea NOT NULL,
    error_text text,
    archived bytea,
    PRIMARY KEY(event_id),
    CHECK (shard BETWEEN 0 AND 15),
    CHECK (slot='infinity' OR (expires_at IS NOT NULL AND slot=expires_at)),
    CHECK ((receipt IS NULL)=(issued_at IS NULL) AND (receipt IS NULL)=(ack_due_at IS NULL)),
    CHECK (acked_at IS NULL OR (receipt IS NOT NULL AND failed_at IS NULL)),
    CHECK (failed_at IS NULL OR receipt IS NOT NULL)
) WITH (fillfactor=70);
-- Scheduling, eligibility and timeouts are based on DB time, never producer time.
-- Nothing in the indexes below changes on ACK. Finished rows stay out of the ready index.
ALTER TABLE aq.s1_job ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS s1_job_sleeping ON aq.s1_job(lane_id) WHERE hibernated;
CREATE INDEX IF NOT EXISTS s1_ready ON aq.s1_job
    (lane_id,shard,coalesce(expires_at,'infinity'::timestamptz),created_at)
    WHERE scheduled_at IS NULL AND receipt IS NULL AND NOT expired AND NOT trimmed AND NOT hibernated;
CREATE INDEX IF NOT EXISTS s1_scheduled ON aq.s1_job(lane_id,shard,scheduled_at)
    WHERE scheduled_at IS NOT NULL AND receipt IS NULL AND NOT expired AND NOT trimmed AND NOT hibernated;
CREATE INDEX IF NOT EXISTS s1_retention ON aq.s1_job USING brin(slot) WITH(pages_per_range=32);
-- Unprepared hours and TTL-free traffic alone need individual pruning.
CREATE INDEX IF NOT EXISTS s1_cold_jobs ON aq.s1_job (event_id)
    WHERE slot='infinity' AND NOT trimmed;
CREATE TABLE IF NOT EXISTS aq.s1_body(
    slot timestamptz NOT NULL,event_id uuid NOT NULL,payload bytea NOT NULL,
    PRIMARY KEY(event_id,slot)
) PARTITION BY RANGE(slot);
ALTER TABLE aq.s1_body ALTER COLUMN payload SET STORAGE EXTERNAL;
CREATE TABLE IF NOT EXISTS aq.s1_cold PARTITION OF aq.s1_body
    FOR VALUES FROM ('infinity') TO (MAXVALUE);
CREATE TABLE IF NOT EXISTS aq.s1_hour(
    starts_at timestamptz PRIMARY KEY,part regclass UNIQUE NOT NULL,
    CHECK (starts_at=date_trunc('hour',starts_at,'UTC'))
);
REVOKE ALL ON TABLE aq.s1_job,aq.s1_body,aq.s1_hour,aq.s1_cold FROM PUBLIC;
COMMIT;
