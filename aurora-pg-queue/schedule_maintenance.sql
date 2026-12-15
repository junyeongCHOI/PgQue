-- Payload cleanup never makes work eligible. Run in short, autocommitted
-- READ COMMITTED calls on the writer. Lifetime of ownership is independent.
BEGIN;

-- Only expired, undelivered state rows need this change. It removes an old
-- prefix from the two due indexes without deleting any payload or receipt.
CREATE OR REPLACE FUNCTION aq.expire_schedule_index(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    touched integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN
        RAISE EXCEPTION 'expected 1..50000 rows' USING ERRCODE='22023';
    END IF;
    WITH stale AS MATERIALIZED (
        SELECT b.block_id FROM aq.once_block b WHERE b.scheduled_at IS NOT NULL
          AND NOT b.schedule_expired AND NOT b.trimmed AND b.next_offset<b.item_count
          AND b.expires_at<=statement_timestamp()
        ORDER BY b.expires_at LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.once_block b SET schedule_expired=true FROM stale s WHERE s.block_id=b.block_id;
    GET DIAGNOSTICS touched=ROW_COUNT;
    RETURN touched;
END
$$;

-- Skip a bucket with live undelivered jobs, even if only one slot remains.
-- A TTL-free backlog holds its own hour open, never subsequent hours.
CREATE OR REPLACE FUNCTION aq.retire_schedule_hour(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz,preserved integer,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h aq.schedule_hour%ROWTYPE;
    hi timestamptz;
    cutoff timestamptz;
    tab text;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,102) THEN RETURN; END IF;
    cutoff := date_trunc('hour',clock_timestamp())-make_interval(hours=>p_keep_hours);
    SELECT t.* INTO h FROM aq.schedule_hour t WHERE t.starts_at<cutoff
    AND NOT EXISTS (
        SELECT FROM aq.once_block b WHERE b.scheduled_at IS NOT NULL
        AND date_bin(interval '1 hour',b.scheduled_at,timestamptz 'epoch')=t.starts_at
        AND NOT b.trimmed AND b.next_offset<b.item_count
        AND coalesce(b.expires_at,'infinity'::timestamptz)>=cutoff
    ) ORDER BY t.starts_at LIMIT 1 FOR UPDATE OF t SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := starts_at+interval '1 hour';
    dropped := false;
    bytes_released := 0;

    -- A concurrent registration can target this same past hour. Check the
    -- suffix on the locked row as well as in the final exclusive section.
    BEGIN
        WITH todo AS MATERIALIZED (
            SELECT b.block_id,b.scheduled_at,b.next_offset FROM aq.once_block b
            WHERE b.scheduled_at>=h.starts_at AND b.scheduled_at<hi
              AND NOT b.trimmed AND b.ack_count<b.item_count AND b.ack_count<b.next_offset
              AND (b.next_offset=b.item_count OR b.expires_at<cutoff)
            LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
        ), kept AS (
            INSERT INTO aq.block_body(block_id,bodies)
            SELECT t.block_id,d.bodies[1:t.next_offset]
            FROM todo t JOIN aq.schedule_payload d
            ON d.scheduled_at>=h.starts_at AND d.scheduled_at<hi
            AND d.scheduled_at=t.scheduled_at AND d.block_id=t.block_id
            RETURNING block_id
        )
        UPDATE aq.once_block b SET trimmed=true FROM kept k WHERE b.block_id=k.block_id;
        GET DIAGNOSTICS preserved=ROW_COUNT;
    EXCEPTION WHEN lock_not_available THEN
        preserved := 0;
        RETURN NEXT; RETURN;
    END;
    IF preserved>0 THEN RETURN NEXT; RETURN; END IF;

    tab := 'scheduled_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    IF to_regclass(format('aq.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
        SELECT FROM pg_inherits WHERE inhparent='aq.schedule_payload'::regclass AND inhrelid=h.part
    ) THEN RAISE EXCEPTION 'unrecognized schedule partition'; END IF;
    BEGIN
        LOCK TABLE ONLY aq.schedule_payload IN ACCESS EXCLUSIVE MODE;
        EXECUTE format('LOCK TABLE aq.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF EXISTS (
            SELECT FROM aq.once_block b WHERE b.scheduled_at>=h.starts_at AND b.scheduled_at<hi
            AND NOT b.trimmed AND b.ack_count<b.next_offset
        ) OR EXISTS (
            SELECT FROM aq.once_block b WHERE b.scheduled_at IS NOT NULL
            AND date_bin(interval '1 hour',b.scheduled_at,timestamptz 'epoch')=h.starts_at
            AND NOT b.trimmed AND b.next_offset<b.item_count
            AND coalesce(b.expires_at,'infinity'::timestamptz)>=cutoff
        ) THEN
            RAISE lock_not_available;
        END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE aq.%I',tab);
        DELETE FROM aq.schedule_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION aq.expire_schedule_index(integer),aq.retire_schedule_hour(integer,integer) FROM PUBLIC;
COMMIT;
