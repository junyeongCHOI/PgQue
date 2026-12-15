-- All administrative calls run as the owner, in separate READ COMMITTED
-- transactions. Copy only issued and unresolved items, never the ACK history.
BEGIN;
CREATE OR REPLACE FUNCTION aq.retire_ttl_hour(p_keep_hours integer, p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz, preserved integer, dropped boolean, bytes_released bigint)
LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp SET TimeZone = 'UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h aq.ttl_hour%ROWTYPE;
    hi timestamptz;
    n integer;
    tab text;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,101) THEN RETURN; END IF;
    SELECT t.* INTO h FROM aq.ttl_hour AS t
    WHERE t.starts_at + make_interval(hours => 1+p_keep_hours) <= clock_timestamp()
    ORDER BY t.starts_at LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := starts_at + interval '1 hour';
    dropped := false;
    bytes_released := 0;
    -- In-flight and failed messages retain their original receipts. Under
    -- concurrent ACK the locked row either disappears from this predicate
    -- or ACK runs after the archive operation and clears the inline body.
    WITH todo AS MATERIALIZED (
        SELECT j.event_id,j.expires_at FROM aq.once_job j WHERE j.hourly
        AND j.receipt IS NOT NULL AND j.acked_at IS NULL
        AND j.expires_at>=h.starts_at AND j.expires_at<hi
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.once_job j SET hourly=false,payload=d.payload
    FROM todo t JOIN aq.ttl_payload d ON d.expires_at>=h.starts_at AND d.expires_at<hi AND d.expires_at=t.expires_at AND d.id=t.event_id AND NOT d.is_block
    WHERE j.event_id=t.event_id;
    GET DIAGNOSTICS preserved = ROW_COUNT;
    IF preserved < p_limit THEN
        WITH todo AS MATERIALIZED (
            SELECT b.block_id,b.expires_at,b.next_offset FROM aq.once_block b WHERE b.hourly
            AND b.ack_count<b.next_offset AND b.expires_at>=h.starts_at AND b.expires_at<hi
            LIMIT (p_limit-preserved) FOR NO KEY UPDATE SKIP LOCKED
        ), kept AS (
            INSERT INTO aq.block_body(block_id,bodies)
            SELECT t.block_id,d.bodies[1:t.next_offset]
            FROM todo t JOIN aq.ttl_payload d ON d.expires_at>=h.starts_at AND d.expires_at<hi AND d.expires_at=t.expires_at AND d.id=t.block_id AND d.is_block
            RETURNING block_id
        )
        UPDATE aq.once_block b SET hourly=false,trimmed=true FROM kept k WHERE b.block_id=k.block_id;
        GET DIAGNOSTICS n = ROW_COUNT;
        preserved := preserved + n;
    END IF;
    -- Commit the copies before attempting DDL. Queue for at most 15ms on
    -- the parent, so continuous short queries cannot starve maintenance.
    IF preserved > 0 THEN RETURN NEXT; RETURN; END IF;
    tab := 'payload_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    IF to_regclass(format('aq.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
        SELECT FROM pg_inherits WHERE inhparent='aq.ttl_payload'::regclass AND inhrelid=h.part
    ) THEN RAISE EXCEPTION 'unrecognized TTL partition'; END IF;
    BEGIN
        LOCK TABLE ONLY aq.ttl_payload IN ACCESS EXCLUSIVE MODE;
        EXECUTE format('LOCK TABLE aq.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF EXISTS (SELECT FROM aq.once_job j WHERE j.hourly AND j.receipt IS NOT NULL AND j.acked_at IS NULL
                   AND j.expires_at>=h.starts_at AND j.expires_at<hi)
           OR EXISTS (SELECT FROM aq.once_block b WHERE b.hourly AND b.ack_count<b.next_offset
                      AND b.expires_at>=h.starts_at AND b.expires_at<hi) THEN
            RAISE lock_not_available;
        END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE aq.%I',tab);
        DELETE FROM aq.ttl_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;
-- Old installations and out-of-coverage TTLs have inline bodies. Touch
-- only those rows, never all the historical ownership or hourly records.
CREATE OR REPLACE FUNCTION aq.prune_inline_ttl(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp AS $$
DECLARE
    cutoff timestamptz;
    singles integer;
    blocks integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    cutoff := date_trunc('hour',clock_timestamp(),'UTC') - make_interval(hours=>p_keep_hours);
    WITH old AS MATERIALIZED (
        SELECT event_id FROM aq.once_job WHERE NOT hourly AND NOT trimmed
        AND receipt IS NULL AND expires_at<cutoff ORDER BY expires_at
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.once_job a SET trimmed=true,payload=NULL FROM old WHERE a.event_id=old.event_id;
    GET DIAGNOSTICS singles = ROW_COUNT;
    WITH old AS MATERIALIZED (
        SELECT block_id,next_offset,ack_count FROM aq.once_block WHERE scheduled_at IS NULL AND NOT hourly AND NOT trimmed
        AND next_offset<item_count AND expires_at<cutoff ORDER BY expires_at
        LIMIT (p_limit-singles) FOR NO KEY UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM aq.block_body d USING old WHERE d.block_id=old.block_id
        AND old.next_offset=old.ack_count
    ), kept AS (
        UPDATE aq.block_body d SET bodies=d.bodies[1:old.next_offset]
        FROM old WHERE d.block_id=old.block_id AND old.next_offset>old.ack_count
    )
    UPDATE aq.once_block b SET trimmed=true FROM old WHERE b.block_id=old.block_id;
    GET DIAGNOSTICS blocks = ROW_COUNT;
    RETURN singles+blocks;
END
$$;
REVOKE ALL ON FUNCTION aq.retire_ttl_hour(integer,integer),aq.prune_inline_ttl(integer,integer) FROM PUBLIC;
COMMIT;
