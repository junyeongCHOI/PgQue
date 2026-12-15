-- One completed job per ACK, and at most one next job. Install after reserve.sql.
BEGIN;

CREATE OR REPLACE FUNCTION aq.ack_and_claim(
    p_lane bigint,
    p_done_id bigint,
    p_done_generation bigint,
    p_lease interval DEFAULT interval '30 seconds'
) RETURNS TABLE(
    acknowledged boolean,
    job_id bigint,
    generation bigint,
    payload text,
    expires_at timestamptz,
    lease_until timestamptz
) LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR p_done_id IS NULL OR p_done_generation IS NULL THEN
        RAISE EXCEPTION 'lane and previously issued job ID and generation are required'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := aq.ack(p_lane, p_done_id, p_done_generation);
    IF acknowledged THEN
        -- Both changes commit together. A replay of an already committed call
        -- must not claim a second item. An unseen lease can expire and be reissued.
        SELECT c.job_id, c.generation, c.payload, c.expires_at, c.lease_until
        INTO job_id, generation, payload, expires_at, lease_until
        FROM aq.claim(p_lane, 1, p_lease) AS c;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION aq.ack_and_claim(bigint, bigint, bigint, interval) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.ack_and_claim_reserved(
    p_lane bigint,
    p_done_id bigint,
    p_done_generation bigint,
    p_lease interval DEFAULT interval '30 seconds'
) RETURNS TABLE(
    acknowledged boolean,
    job_id bigint,
    generation bigint,
    payload text,
    expires_at timestamptz,
    lease_until timestamptz
) LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR p_done_id IS NULL OR p_done_generation IS NULL THEN
        RAISE EXCEPTION 'lane and previously issued job ID and generation are required'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := aq.ack(p_lane, p_done_id, p_done_generation);
    IF acknowledged THEN
        SELECT c.job_id, c.generation, c.payload, c.expires_at, c.lease_until
        INTO job_id, generation, payload, expires_at, lease_until
        FROM aq.claim_reserved(p_lane, p_lease) AS c;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION aq.ack_and_claim_reserved(bigint, bigint, bigint, interval) FROM PUBLIC;
COMMIT;
