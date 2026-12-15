-- Administrative functions. Run independently, autocommit, on the writer.
-- One partition per UTC expiry hour for both immediate and scheduled jobs.
BEGIN;

CREATE OR REPLACE FUNCTION aq.prepare_s1_hours(
    p_start timestamptz DEFAULT clock_timestamp(), p_hours integer DEFAULT 6
) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    tab text;
    made integer := 0;
BEGIN
    IF p_start IS NULL OR NOT isfinite(p_start) OR p_hours IS NULL OR p_hours NOT BETWEEN 1 AND 168 THEN
        RAISE EXCEPTION 'finite start and 1..168 hours required' USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(170525,103);
    lo := date_trunc('hour',p_start);
    FOR n IN 1..p_hours LOOP
        hi := lo + interval '1 hour';
        IF NOT EXISTS (SELECT FROM aq.s1_hour WHERE starts_at=lo) THEN
            tab := 's1_h' || (extract(epoch FROM lo)::bigint / 3600)::text;
            EXECUTE format('CREATE TABLE aq.%I (LIKE aq.s1_body INCLUDING ALL,
                CHECK (slot >= %L AND slot < %L))',tab,lo,hi);
            EXECUTE format('ALTER TABLE aq.s1_body ATTACH PARTITION aq.%I FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE aq.%I FROM PUBLIC',tab);
            INSERT INTO aq.s1_hour(starts_at,part) VALUES (lo,format('aq.%I',tab)::regclass);
            made := made+1;
        END IF;
        lo := hi;
    END LOOP;
    RETURN made;
END
$$;

-- Timeout and explicit failure preserve the receipt but never display it.
-- Unissued expired items remain visible only while a retained body exists.
CREATE OR REPLACE VIEW aq.s1_dlq AS
SELECT j.lane_id,j.event_id,coalesce(j.archived,d.payload) AS payload,
       j.created_at,j.scheduled_at,j.expires_at,j.issued_at,j.ack_due_at,j.error_text,
       CASE WHEN j.receipt IS NULL THEN j.expires_at ELSE coalesce(j.failed_at,j.ack_due_at) END AS dead_at,
       CASE WHEN j.receipt IS NULL THEN 'expired'
            WHEN j.failed_at IS NOT NULL THEN 'failed' ELSE 'ack_timeout' END AS reason
FROM aq.s1_job j LEFT JOIN aq.s1_body d ON d.slot=j.slot AND d.event_id=j.event_id
WHERE j.acked_at IS NULL AND (
       (j.receipt IS NULL AND (j.expired OR j.expires_at<=statement_timestamp()) AND d.event_id IS NOT NULL)
    OR (j.receipt IS NOT NULL AND (j.failed_at IS NOT NULL OR j.ack_due_at<=statement_timestamp()))
);

CREATE OR REPLACE FUNCTION aq.retire_s1_hour(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz,preserved integer,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h aq.s1_hour%ROWTYPE;
    hi timestamptz;
    tab text;
    n integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,103) THEN RETURN; END IF;
    SELECT t.* INTO h FROM aq.s1_hour t
    WHERE t.starts_at < date_trunc('hour',clock_timestamp()) - make_interval(hours=>p_keep_hours)
    ORDER BY t.starts_at LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := h.starts_at+interval '1 hour';
    dropped := false;
    bytes_released := 0;

    -- Copy only issued, unresolved bodies. A concurrent ACK either wins
    -- before the copy or clears the archived body afterwards.
    WITH todo AS MATERIALIZED (
        SELECT j.shard,j.event_id,j.slot FROM aq.s1_job j
        WHERE j.slot>=h.starts_at AND j.slot<hi AND j.receipt IS NOT NULL
          AND j.acked_at IS NULL AND j.archived IS NULL
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.s1_job j SET archived=d.payload,trimmed=true
    FROM todo t JOIN aq.s1_body d ON d.slot=t.slot AND d.event_id=t.event_id
        AND d.slot>=h.starts_at AND d.slot<hi
    WHERE j.shard=t.shard AND j.event_id=t.event_id;
    GET DIAGNOSTICS preserved=ROW_COUNT;
    IF preserved>0 THEN RETURN NEXT; RETURN; END IF;

    -- Finalize abandoned ready entries without touching ACKed history.
    -- A worker that already locked such an entry prevents DROP below.
    WITH stale AS MATERIALIZED (
        SELECT j.shard,j.event_id FROM aq.s1_job j
        WHERE j.slot>=h.starts_at AND j.slot<hi AND j.receipt IS NULL AND NOT j.expired
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.s1_job j SET expired=true FROM stale t
    WHERE j.shard=t.shard AND j.event_id=t.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n=p_limit THEN RETURN NEXT; RETURN; END IF;

    tab := 's1_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    BEGIN
        LOCK TABLE ONLY aq.s1_body IN ACCESS EXCLUSIVE MODE;
        IF to_regclass(format('aq.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
            SELECT FROM pg_inherits WHERE inhparent='aq.s1_body'::regclass AND inhrelid=h.part
        ) THEN RAISE EXCEPTION 'unrecognized single-message partition'; END IF;
        EXECUTE format('LOCK TABLE aq.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF hi>date_trunc('hour',clock_timestamp())-make_interval(hours=>p_keep_hours)
           OR EXISTS (
            SELECT FROM aq.s1_job j WHERE j.slot>=h.starts_at AND j.slot<hi AND
            ((j.receipt IS NULL AND NOT j.expired) OR
             (j.receipt IS NOT NULL AND j.acked_at IS NULL AND j.archived IS NULL))
        ) THEN RAISE lock_not_available; END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE aq.%I',tab);
        DELETE FROM aq.s1_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;

-- Only out-of-coverage and TTL-free jobs use this branch. A TTL-free
-- unresolved body never expires. Confirmed bodies respect the grace period.
CREATE OR REPLACE FUNCTION aq.prune_s1_cold(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    cutoff timestamptz;
    n integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    cutoff := date_trunc('hour',clock_timestamp(),'UTC')-make_interval(hours=>p_keep_hours);
    WITH todo AS MATERIALIZED (
        SELECT j.shard,j.event_id,j.receipt IS NOT NULL AND j.acked_at IS NULL AS keep_body
        FROM aq.s1_job j WHERE j.slot='infinity' AND NOT j.trimmed
          AND coalesce(j.expires_at,j.acked_at)<cutoff
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM aq.s1_body d USING todo t WHERE d.slot='infinity' AND d.event_id=t.event_id
        RETURNING t.shard,t.event_id,t.keep_body,d.payload
    )
    UPDATE aq.s1_job j SET trimmed=true,expired=(j.receipt IS NULL),
           archived=CASE WHEN r.keep_body THEN r.payload END
    FROM removed r WHERE j.shard=r.shard AND j.event_id=r.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

REVOKE ALL ON aq.s1_dlq FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.prepare_s1_hours(timestamptz,integer),
    aq.retire_s1_hour(integer,integer),aq.prune_s1_cold(integer,integer) FROM PUBLIC;
SELECT aq.prepare_s1_hours();
COMMIT;
