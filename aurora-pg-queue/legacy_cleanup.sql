-- Optional full-schema history maintenance. No trigger on enqueue, claim or ACK.
-- Every successful once_job ACK has its own time. A block allows late ACKs and
-- has no such timestamp, so start its protection at the first *observation* of
-- a complete block, never at the issue time or the (possibly earlier) timeout.
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;

ALTER TABLE aq.once_block ADD COLUMN IF NOT EXISTS history_at timestamptz;
CREATE INDEX IF NOT EXISTS once_ack_history ON aq.once_job(acked_at) WHERE acked_at IS NOT NULL;
-- The original once_expiry index already covers never-issued singles.
CREATE INDEX IF NOT EXISTS block_history_pending ON aq.once_block
    ((CASE WHEN next_offset=item_count THEN '-infinity'::timestamptz ELSE expires_at END))
    WHERE history_at IS NULL AND next_offset>0 AND next_offset=ack_count AND (next_offset=item_count OR expires_at IS NOT NULL);
-- A never-issued expiration has a known finish time. Directly index it
-- alongside observed completions to avoid rewriting an expiring row.
CREATE INDEX IF NOT EXISTS block_history_closed ON aq.once_block
    (coalesce(history_at,greatest(created_at,expires_at)))
    WHERE history_at IS NOT NULL OR (next_offset=0 AND expires_at IS NOT NULL);
-- All UUIDs in an automatic batch are retired in the same transaction.
CREATE INDEX IF NOT EXISTS buffered_event_owner ON aq.buffered_event(block_id);

-- Use only small, separately committed calls by the maintenance role. Never
-- treat failed or unconfirmed deliveries as complete, including late ACKs.
CREATE OR REPLACE FUNCTION aq.prune_legacy_history(
    p_history_hours integer DEFAULT 24, p_keep_hours integer DEFAULT 1, p_limit integer DEFAULT 5000
) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    t timestamptz := clock_timestamp();
    history_cutoff timestamptz;
    body_cutoff timestamptz;
    n integer := 0;
    m integer;
    ids uuid[];
    hr_ids uuid[];
    hr_times timestamptz[];
    buffered_ids uuid[];
    scheduled_ids uuid[];
    scheduled_times timestamptz[];
    normal_ids uuid[];
    r record;
    items integer := 0;
BEGIN
    IF p_history_hours IS NULL OR (p_history_hours<>0 AND p_history_hours NOT BETWEEN 24 AND 876000)
        OR p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000
        OR current_setting('transaction_isolation')<>'read committed' THEN
        RAISE invalid_parameter_value;
    END IF;
    IF p_history_hours=0 OR NOT pg_try_advisory_xact_lock(170525,112) THEN RETURN 0; END IF;
    history_cutoff:=t-make_interval(hours=>p_history_hours);
    body_cutoff:=date_trunc('hour',t)-make_interval(hours=>p_keep_hours);

    -- Protect both the retention grace and the dedup interval. Never-issued
    -- messages expire according to their original TTL, even if still sleeping.
    WITH done AS MATERIALIZED (
        SELECT j.ctid AS pos FROM aq.once_job j
        WHERE j.acked_at<=history_cutoff AND (NOT j.hourly OR j.expires_at<body_cutoff)
        ORDER BY j.acked_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), expired AS MATERIALIZED (
        SELECT j.ctid AS pos FROM aq.once_job j
        WHERE j.receipt IS NULL AND j.expires_at IS NOT NULL AND j.created_at<=history_cutoff
          AND j.expires_at<=history_cutoff AND j.expires_at<body_cutoff
        ORDER BY j.expires_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), gone AS (
        DELETE FROM aq.once_job j USING (SELECT pos FROM done UNION ALL SELECT pos FROM expired) s
        WHERE j.ctid=s.pos RETURNING j.event_id,j.hourly,j.expires_at
    )
    SELECT count(*),array_agg(event_id) FILTER (WHERE hourly),array_agg(expires_at) FILTER (WHERE hourly)
    INTO n,hr_ids,hr_times FROM gone;
    -- Ordinarily the whole payload hour was already dropped. Only visit the
    -- payload parent when a due hour still exists, e.g. after a cron outage.
    IF hr_ids IS NOT NULL AND EXISTS (
        SELECT FROM aq.ttl_hour h WHERE h.starts_at<body_cutoff
        AND h.starts_at IN (SELECT date_trunc('hour',x) FROM unnest(hr_times) x)
    ) THEN
        DELETE FROM aq.ttl_payload p USING unnest(hr_ids,hr_times) v(id,expiry)
        WHERE p.expires_at=v.expiry AND p.id=v.id AND NOT p.is_block;
    END IF;

    -- Stage only complete blocks or blocks whose unissued suffix has expired.
    -- The lock ensures that an in-progress claim or ACK wins or is skipped.
    WITH eligible AS MATERIALIZED (
        SELECT b.ctid AS pos FROM aq.once_block b
        WHERE b.history_at IS NULL AND b.next_offset>0 AND b.next_offset=b.ack_count
          AND (b.next_offset=b.item_count OR b.expires_at IS NOT NULL)
          AND (CASE WHEN b.next_offset=b.item_count THEN '-infinity'::timestamptz ELSE b.expires_at END)<=t
        ORDER BY CASE WHEN b.next_offset=b.item_count THEN '-infinity'::timestamptz ELSE b.expires_at END
        LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    UPDATE aq.once_block b SET history_at=t
    FROM eligible e WHERE b.ctid=e.pos;
    GET DIAGNOSTICS m=ROW_COUNT;
    n:=n+m;

    -- Bound the work by individual messages, not just blocks. Keep all the
    -- receipts for a range together even when it exceeds the remaining slice.
    hr_ids:=NULL;
    hr_times:=NULL;
    FOR r IN SELECT b.block_id,b.item_count,b.buffered,b.hourly,b.scheduled_at,b.expires_at,b.trimmed
        FROM aq.once_block b
        WHERE (b.history_at IS NOT NULL OR (b.next_offset=0 AND b.expires_at IS NOT NULL))
           AND coalesce(b.history_at,greatest(b.created_at,b.expires_at))<=history_cutoff
           AND b.next_offset=b.ack_count
           AND (b.next_offset=b.item_count OR (b.expires_at<=history_cutoff AND b.expires_at<body_cutoff))
           AND (b.scheduled_at IS NULL OR b.scheduled_at<body_cutoff)
           AND (NOT b.hourly OR b.expires_at<body_cutoff)
        ORDER BY coalesce(b.history_at,greatest(b.created_at,b.expires_at)) LIMIT p_limit FOR UPDATE SKIP LOCKED
    LOOP
        ids:=array_append(ids,r.block_id);
        IF r.buffered THEN buffered_ids:=array_append(buffered_ids,r.block_id); END IF;
        IF r.scheduled_at IS NOT NULL THEN
            scheduled_ids:=array_append(scheduled_ids,r.block_id);
            scheduled_times:=array_append(scheduled_times,r.scheduled_at);
        ELSIF r.hourly THEN
            hr_ids:=array_append(hr_ids,r.block_id);
            hr_times:=array_append(hr_times,r.expires_at);
        END IF;
        IF r.trimmed OR (r.scheduled_at IS NULL AND NOT r.hourly) THEN
            normal_ids:=array_append(normal_ids,r.block_id);
        END IF;
        items:=items+r.item_count;
        EXIT WHEN items>=p_limit;
    END LOOP;
    IF ids IS NULL THEN RETURN n; END IF;
    -- A different non-expiring message can pin a scheduled hour indefinitely.
    -- Remove only these completed bodies, before allowing the same IDs again.
    IF scheduled_ids IS NOT NULL AND EXISTS (
        SELECT FROM aq.schedule_hour h WHERE h.starts_at<body_cutoff
        AND h.starts_at IN (SELECT date_trunc('hour',x) FROM unnest(scheduled_times) x)
    ) THEN
        DELETE FROM aq.schedule_payload d USING unnest(scheduled_ids,scheduled_times) v(id,at_time)
        WHERE d.scheduled_at=v.at_time AND d.block_id=v.id;
    END IF;
    IF hr_ids IS NOT NULL AND EXISTS (
        SELECT FROM aq.ttl_hour h WHERE h.starts_at<body_cutoff
        AND h.starts_at IN (SELECT date_trunc('hour',x) FROM unnest(hr_times) x)
    ) THEN
        DELETE FROM aq.ttl_payload p USING unnest(hr_ids,hr_times) v(id,expiry)
        WHERE p.expires_at=v.expiry AND p.id=v.id AND p.is_block;
    END IF;
    IF buffered_ids IS NOT NULL THEN
        DELETE FROM aq.buffered_event WHERE block_id=ANY(buffered_ids);
    END IF;
    IF normal_ids IS NOT NULL THEN
        DELETE FROM aq.block_body WHERE block_id=ANY(normal_ids);
    END IF;
    DELETE FROM aq.block_issue WHERE block_id=ANY(ids);
    DELETE FROM aq.once_block WHERE block_id=ANY(ids);
    RETURN n+items;
END
$$;

CREATE OR REPLACE PROCEDURE aq.run_legacy_cleanup(
    p_history_hours integer DEFAULT 24,p_keep_hours integer DEFAULT 1
) LANGUAGE plpgsql AS $$
DECLARE stop_at timestamptz:=clock_timestamp()+interval '10 seconds'; n integer;
BEGIN
    LOOP
        n:=aq.prune_legacy_history(p_history_hours,p_keep_hours,5000);
        COMMIT;
        EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
        PERFORM pg_catalog.pg_sleep(0.002);
    END LOOP;
END
$$;
REVOKE ALL ON FUNCTION aq.prune_legacy_history(integer,integer,integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE aq.run_legacy_cleanup(integer,integer) FROM PUBLIC;
COMMIT;
