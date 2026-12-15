-- Optional single-message admission with bounded, per-lane permit reservations.
-- Install after queue.sql. All participating lanes must use the same writer.
BEGIN;

CREATE TABLE IF NOT EXISTS aq.lane_reserve (
    lane_id bigint PRIMARY KEY REFERENCES aq.lane ON DELETE CASCADE,
    block_size integer NOT NULL CHECK (block_size BETWEEN 1 AND 1024),
    quota_keys text[] NOT NULL,
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining >= 0 AND remaining <= block_size),
    valid_from timestamptz,
    valid_until timestamptz
) WITH (fillfactor = 70);

-- Only the holder of this lane's row lock writes a denial. It commits or
-- rolls back with the corresponding quota charge. While this timestamp is
-- in the future and no reservation remains, at least one dimension cannot
-- reopen. Key changes and reservation reconfiguration invalidate the cache.
ALTER TABLE aq.lane_reserve ADD COLUMN IF NOT EXISTS retry_at timestamptz;

-- Administrative operations follow lane -> reserve order. A policy change
-- discards unused permits without adding them back to a shared counter.
CREATE OR REPLACE FUNCTION aq._reset_reserve() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    UPDATE aq.lane_reserve SET quota_keys = NEW.quota_keys, remaining = 0,
        valid_from = NULL, valid_until = NULL, retry_at = NULL WHERE lane_id = NEW.lane_id;
    RETURN NULL;
END
$$;
CREATE OR REPLACE TRIGGER reset_reserve_after_policy_change AFTER UPDATE OF quota_keys ON aq.lane
FOR EACH ROW WHEN (OLD.quota_keys IS DISTINCT FROM NEW.quota_keys)
EXECUTE FUNCTION aq._reset_reserve();

CREATE OR REPLACE FUNCTION aq.configure_reserve(p_lane bigint, p_block_size integer) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    keys text[];
BEGIN
    IF p_block_size IS NULL OR p_block_size NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'reserve block size must be 1..1024' USING ERRCODE = '22023';
    END IF;
    -- Serialize first provisioning with group policy changes. A newly
    -- created cache cannot be missed by an in-progress pause or rate edit.
    PERFORM pg_advisory_xact_lock(1634828657,7);
    SELECT l.quota_keys INTO STRICT keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR NO KEY UPDATE;
    INSERT INTO aq.lane_reserve(lane_id, block_size, quota_keys) VALUES(p_lane, p_block_size, keys)
    ON CONFLICT (lane_id) DO UPDATE SET block_size = excluded.block_size,
        quota_keys = excluded.quota_keys, remaining = 0, valid_from = NULL, valid_until = NULL, retry_at = NULL
    WHERE aq.lane_reserve.block_size <> excluded.block_size OR aq.lane_reserve.quota_keys <> excluded.quota_keys;
END
$$;

-- Returns no rows for an unconfigured lane. Both queue modes lock their
-- candidate first and use the same reservation accounting in this transaction.
CREATE OR REPLACE FUNCTION aq._reserve_one(p_lane bigint, expiry timestamptz)
RETURNS TABLE(allowed boolean, retry_at timestamptz, admitted_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    s aq.lane_reserve%ROWTYPE;
    t timestamptz;
    n integer;
    next_time timestamptz;
BEGIN
    SELECT r.* INTO s FROM aq.lane_reserve AS r WHERE r.lane_id = p_lane FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    t := clock_timestamp();
    admitted_at := t;
    allowed := false;
    IF expiry <= t THEN RETURN NEXT; RETURN; END IF;

    IF cardinality(s.quota_keys) = 0 THEN
        allowed := true;
    ELSIF s.remaining > 0 AND t >= s.valid_from AND t < s.valid_until THEN
        -- A live reservation never needs a global quota read. Check the TTL
        -- after the row lock, even on a cache hit.
        UPDATE aq.lane_reserve SET remaining = s.remaining - 1 WHERE lane_id = p_lane;
        allowed := true;
    ELSIF t < s.retry_at THEN
        -- A partial grant may have supplied the last permits of a long
        -- window. A shorter window expiring cannot replenish that budget.
        IF s.remaining > 0 AND t >= s.valid_until THEN
            UPDATE aq.lane_reserve SET remaining = 0 WHERE lane_id = p_lane;
        END IF;
        retry_at := s.retry_at;
    ELSE
        PERFORM aq.lock_quota_keys(s.quota_keys);
        t := clock_timestamp();
        admitted_at := t;
        IF expiry <= t THEN RETURN NEXT; RETURN; END IF;
        SELECT q.granted, q.retry_at INTO STRICT n, next_time
        FROM aq._take_locked_quota_at(s.quota_keys, s.block_size, t) AS q;
        IF n = 0 THEN
            UPDATE aq.lane_reserve SET remaining = 0, valid_from = NULL,
                valid_until = NULL, retry_at = next_time WHERE lane_id = p_lane;
            retry_at := next_time;
        ELSE
            -- The first permit is spent at the same instant used for TTL and
            -- quota. Remaining permits are valid only in the intersection.
            SELECT max(q.window_start), min(q.window_start + make_interval(secs => q.window_seconds))
            INTO s.valid_from, s.valid_until FROM aq.quota AS q WHERE q.quota_key = ANY(s.quota_keys);
            UPDATE aq.lane_reserve SET remaining = n - 1, valid_from = s.valid_from,
                valid_until = s.valid_until, retry_at = next_time WHERE lane_id = p_lane;
            allowed := true;
        END IF;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION aq._reserve_one(bigint,timestamptz) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.claim_reserved(p_lane bigint, p_lease interval DEFAULT interval '30 seconds')
RETURNS TABLE(job_id bigint, generation bigint, payload text, expires_at timestamptz, lease_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    id bigint;
    expiry timestamptz;
    t timestamptz := clock_timestamp();
    allowed boolean;
    next_time timestamptz;
BEGIN
    IF p_lease IS NULL THEN RAISE EXCEPTION 'lease is required' USING ERRCODE = '22023'; END IF;
    PERFORM aq._deadline(t, p_lease);
    SELECT j.job_id, j.expires_at INTO id, expiry FROM aq.job AS j
    WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.visible_at <= t AND (j.expires_at IS NULL OR j.expires_at > t)
    ORDER BY j.visible_at, j.job_id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;

    SELECT r.allowed, r.retry_at, r.admitted_at INTO STRICT allowed, next_time, t
    FROM aq._reserve_one(p_lane, expiry) AS r;
    IF NOT allowed THEN
        IF next_time IS NOT NULL THEN
            UPDATE aq.job AS j SET visible_at = next_time
            WHERE j.lane_id = p_lane AND j.job_id = id AND NOT (SELECT aq._has_groups(p_lane));
        END IF;
        RETURN;
    END IF;
    RETURN QUERY UPDATE aq.job AS j SET visible_at = aq._deadline(t, p_lease), generation = j.generation + 1
    WHERE j.lane_id = p_lane AND j.job_id = id
    RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
END
$$;

REVOKE ALL ON TABLE aq.lane_reserve FROM PUBLIC;
REVOKE ALL ON FUNCTION aq._reset_reserve(), aq.configure_reserve(bigint,integer),
    aq.claim_reserved(bigint,interval) FROM PUBLIC;
COMMIT;
