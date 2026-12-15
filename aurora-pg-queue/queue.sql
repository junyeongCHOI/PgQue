-- Grant specific functions to trusted services. Lane IDs do not enforce tenant isolation.
BEGIN;

CREATE TABLE aq.lane (
    lane_id bigint PRIMARY KEY,
    quota_keys text[] NOT NULL DEFAULT ARRAY[]::text[]
);

-- A lease permits redelivery until ACK removes the job.
CREATE TABLE aq.job (
    lane_id bigint NOT NULL REFERENCES aq.lane,
    job_id bigint GENERATED ALWAYS AS IDENTITY (CACHE 256),
    payload text NOT NULL,
    expires_at timestamptz,
    visible_at timestamptz NOT NULL,
    generation bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (lane_id, job_id)
) PARTITION BY HASH (lane_id);

DO $$
BEGIN
    FOR i IN 0..15 LOOP
        EXECUTE format(
            'CREATE TABLE aq.%I PARTITION OF aq.job FOR VALUES WITH (modulus 16, remainder %s)',
            'job_' || i, i
        );
    END LOOP;
END
$$;

ALTER TABLE aq.job ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS job_sleeping ON aq.job(lane_id) WHERE hibernated;
CREATE INDEX job_due ON aq.job (lane_id, visible_at, job_id) WHERE NOT hibernated;
CREATE INDEX job_expiry ON aq.job (lane_id, expires_at) WHERE expires_at IS NOT NULL;

CREATE FUNCTION aq._deadline(p_now timestamptz, p_duration interval)
RETURNS timestamptz LANGUAGE plpgsql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    deadline timestamptz;
BEGIN
    IF NOT isfinite(p_duration) THEN
        RAISE EXCEPTION 'duration must be finite' USING ERRCODE = '22023';
    END IF;
    deadline := p_now + p_duration;
    IF deadline <= p_now THEN
        RAISE EXCEPTION 'duration must end in the future' USING ERRCODE = '22023';
    END IF;
    RETURN deadline;
END
$$;

CREATE OR REPLACE FUNCTION aq.enqueue(p_lane bigint, p_payload text, p_ttl interval DEFAULT NULL)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane); id bigint;
BEGIN
    INSERT INTO aq.job (hibernated,lane_id, payload, visible_at, expires_at)
    VALUES (cold,p_lane, p_payload, statement_timestamp(), aq._deadline(statement_timestamp(), p_ttl))
    RETURNING job_id INTO id;
    RETURN id;
END
$$;

CREATE OR REPLACE FUNCTION aq.enqueue_batch(p_lane bigint, p_payloads text[], p_ttl interval DEFAULT NULL)
RETURNS SETOF bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    expires timestamptz := aq._deadline(statement_timestamp(), p_ttl);
BEGIN
    IF p_payloads IS NULL OR array_ndims(p_payloads) > 1 THEN
        RAISE EXCEPTION 'provide a one-dimensional payload array' USING ERRCODE = '22023';
    END IF;
    RETURN QUERY INSERT INTO aq.job (hibernated,lane_id, payload, visible_at, expires_at)
        SELECT cold,p_lane, p, statement_timestamp(), expires FROM unnest(p_payloads) AS u(p)
        RETURNING job_id;
END
$$;

-- Each lease consumes new quota. Check expiry before starting delayed external work.
CREATE OR REPLACE FUNCTION aq.claim(p_lane bigint, p_limit integer DEFAULT 1,
                         p_lease interval DEFAULT interval '30 seconds')
RETURNS TABLE(job_id bigint, generation bigint, payload text,
              expires_at timestamptz, lease_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    keys text[];
    cutoff timestamptz := clock_timestamp();
    lease_end timestamptz;
    ids bigint[];
    one_id bigint;
    one_expiry timestamptz;
    grant_count integer;
    next_time timestamptz;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 OR p_lease IS NULL THEN
        RAISE EXCEPTION 'claim needs a limit of 1..10000 and a finite positive lease'
            USING ERRCODE = '22023';
    END IF;
    lease_end := aq._deadline(cutoff, p_lease);
    IF p_limit = 1 THEN
        -- Preserve the missing-lane error, including an otherwise empty poll.
        -- The candidate lock keeps its expiration and ownership stable until commit.
        SELECT l.quota_keys, c.job_id, c.expires_at INTO STRICT keys, one_id, one_expiry
        FROM aq.lane AS l LEFT JOIN LATERAL (
            SELECT j.job_id, j.expires_at FROM aq.job AS j
            WHERE NOT j.hibernated AND j.lane_id = l.lane_id AND j.lane_id = p_lane
              AND j.visible_at <= cutoff AND (j.expires_at IS NULL OR j.expires_at > cutoff)
            ORDER BY j.visible_at, j.job_id LIMIT 1 FOR NO KEY UPDATE OF j SKIP LOCKED
        ) AS c ON true WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
        IF one_id IS NULL THEN RETURN; END IF;

        IF cardinality(keys) > 0 THEN PERFORM aq.lock_quota_keys(keys); END IF;
        cutoff := clock_timestamp();
        IF one_expiry <= cutoff THEN RETURN; END IF;
        IF cardinality(keys) > 0 THEN
            SELECT q.granted, q.retry_at INTO STRICT grant_count, next_time
            FROM aq._take_locked_quota(keys, 1) AS q;
            IF grant_count = 0 THEN
                UPDATE aq.job AS j SET visible_at = next_time
                WHERE j.lane_id = p_lane AND j.job_id = one_id AND NOT (SELECT aq._has_groups(p_lane));
                RETURN;
            END IF;
        END IF;
        lease_end := aq._deadline(cutoff, p_lease);
        RETURN QUERY UPDATE aq.job AS j SET visible_at = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = one_id
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
        RETURN;
    END IF;
    SELECT l.quota_keys INTO STRICT keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;

    -- Lock candidates before touching quota. Empty polls do not acquire a global
    -- counter lock. Each call acquires exactly one lane's sorted set of quota locks.
    SELECT array_agg(p.job_id ORDER BY p.visible_at, p.job_id) INTO ids
    FROM (
        SELECT j.job_id, j.visible_at FROM aq.job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.visible_at <= cutoff
          AND (j.expires_at IS NULL OR j.expires_at > cutoff)
        ORDER BY j.visible_at, j.job_id LIMIT p_limit FOR UPDATE SKIP LOCKED
    ) AS p;
    IF ids IS NULL THEN RETURN; END IF;

    IF cardinality(keys) = 0 THEN
        -- Direct primary-key lookups avoid a generic UPDATE...FROM plan that
        -- can compare a whole backlogged lane against each candidate in turn.
        cutoff := clock_timestamp();
        lease_end := aq._deadline(cutoff, p_lease);
        RETURN QUERY UPDATE aq.job AS j SET visible_at = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids)
          AND (j.expires_at IS NULL OR j.expires_at > cutoff)
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
        RETURN;
    END IF;

    PERFORM aq.lock_quota_keys(keys);
    cutoff := clock_timestamp();
    lease_end := aq._deadline(cutoff, p_lease);
    -- Time can advance while a different lane holds a shared quota row.
    SELECT array_agg(u.id ORDER BY u.ord) INTO ids
    FROM unnest(ids) WITH ORDINALITY AS u(id, ord)
    JOIN aq.job AS j ON j.lane_id = p_lane AND j.job_id = u.id
    WHERE j.expires_at IS NULL OR j.expires_at > cutoff;
    IF ids IS NULL THEN RETURN; END IF;

    SELECT q.granted, q.retry_at INTO STRICT grant_count, next_time
    FROM aq._take_locked_quota(keys, cardinality(ids)) AS q;
    IF grant_count < cardinality(ids) THEN
        UPDATE aq.job AS j SET visible_at = next_time
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids[grant_count+1:cardinality(ids)]) AND NOT (SELECT aq._has_groups(p_lane));
    END IF;
    IF grant_count > 0 THEN
        RETURN QUERY
        UPDATE aq.job AS j SET visible_at = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids[1:grant_count])
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
    END IF;
END
$$;

-- Only the latest generation may ACK. Repeating an ACK after deletion returns false.
CREATE FUNCTION aq.ack(p_lane bigint, p_job_id bigint, p_generation bigint)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    WITH done AS (
        DELETE FROM aq.job AS j
        WHERE j.lane_id = p_lane AND j.job_id = p_job_id
          AND j.generation = p_generation AND p_generation > 0
        RETURNING 1
    )
    SELECT EXISTS (SELECT FROM done)
$$;

CREATE FUNCTION aq.ack_batch(p_lane bigint, p_ids bigint[], p_generations bigint[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    completed integer;
BEGIN
    IF p_ids IS NULL OR p_generations IS NULL OR array_ndims(p_ids) > 1
       OR array_ndims(p_generations) > 1 OR cardinality(p_ids) <> cardinality(p_generations) THEN
        RAISE EXCEPTION 'provide equally sized one-dimensional id and generation arrays'
            USING ERRCODE = '22023';
    END IF;
    DELETE FROM aq.job AS j USING unnest(p_ids, p_generations) AS u(id, gen)
    WHERE j.lane_id = p_lane AND j.job_id = u.id AND j.generation = u.gen AND u.gen > 0;
    GET DIAGNOSTICS completed = ROW_COUNT;
    RETURN completed;
END
$$;

-- A live lease protects an expired job. Generation zero has no worker.
CREATE FUNCTION aq.prune_expired(p_lane bigint, p_limit integer DEFAULT 1000)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cutoff timestamptz := clock_timestamp();
    pruned integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'prune limit must be 1..10000' USING ERRCODE = '22023';
    END IF;
    WITH picked AS (
        SELECT j.job_id FROM aq.job AS j
        WHERE j.lane_id = p_lane AND j.expires_at <= cutoff
          AND (j.visible_at <= cutoff OR j.generation = 0)
        ORDER BY j.expires_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    DELETE FROM aq.job AS j USING picked AS p WHERE j.lane_id = p_lane AND j.job_id = p.job_id;
    GET DIAGNOSTICS pruned = ROW_COUNT;
    RETURN pruned;
END
$$;

REVOKE ALL ON FUNCTION aq._deadline(timestamptz, interval),
    aq.enqueue(bigint,text,interval), aq.enqueue_batch(bigint,text[],interval),
    aq.claim(bigint,integer,interval), aq.ack(bigint,bigint,bigint),
    aq.ack_batch(bigint,bigint[],bigint[]), aq.prune_expired(bigint,integer)
    FROM PUBLIC;
COMMIT;
